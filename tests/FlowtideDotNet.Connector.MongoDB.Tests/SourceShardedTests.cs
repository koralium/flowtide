// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//  
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using FlowtideDotNet.AcceptanceTests.Internal;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Engine;
using MongoDB.Bson;
using MongoDB.Driver;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    [Collection("MongoDB Tests")]
    public class SourceShardedTests : IClassFixture<MongoDbShardedFixture>
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);
        private readonly MongoDbShardedFixture mongoDBFixture;

        public SourceShardedTests(MongoDbShardedFixture mongoDBFixture)
        {
            this.mongoDBFixture = mongoDBFixture;
        }

        [Theory]
        [InlineData("sharded", false)]
        [InlineData("sharded_row_store", true)]
        public async Task AnUpdateOfTheShardKeyIsRead(string collectionName, bool rowStore)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = await CreateCollection(mongoClient, collectionName, 2);
            await using var stream = await StartStream(collectionName, rowStore);
            stream.AssertCurrentDataEqual(new[] { new { name = "name0" }, new { name = "name1" } });

            await collection.UpdateOneAsync(new BsonDocument { { "_id", 0 }, { "region", "old" } }, new BsonDocument("$set", new BsonDocument { { "region", "new" }, { "name", "changed" } }));
            await stream.WaitForUpdate().WaitAsync(Timeout);
            stream.AssertCurrentDataEqual(new[] { new { name = "changed" }, new { name = "name1" } });

            await collection.DeleteOneAsync(new BsonDocument { { "_id", 0 }, { "region", "new" } });
            await stream.WaitForUpdate().WaitAsync(Timeout);
            stream.AssertCurrentDataEqual(new[] { new { name = "name1" } });

            // Deleted before the update is read, so its document can't be found
            await stream.StopStream().WaitAsync(Timeout);
            await collection.InsertOneAsync(new BsonDocument { { "_id", 2 }, { "region", "old" }, { "name", "name2" } });
            await collection.UpdateOneAsync(new BsonDocument { { "_id", 1 }, { "region", "old" } }, new BsonDocument("$set", new BsonDocument("region", "new")));
            await collection.DeleteOneAsync(new BsonDocument { { "_id", 1 }, { "region", "new" } });
            await stream.StartStream();
            await stream.WaitForUpdate().WaitAsync(Timeout);
            // The insert can come in a batch of its own
            while (stream.GetActualRowsAsVectors().Count > 1)
            {
                await stream.WaitForUpdate().WaitAsync(Timeout);
            }
            stream.AssertCurrentDataEqual(new[] { new { name = "name2" } });
        }

        [Theory]
        [InlineData("moved", false, true, true)]
        [InlineData("moved_row_store", true, true, true)]
        [InlineData("moved_delete_first", false, true, false)]
        [InlineData("moved_no_region", false, false, true)]
        [InlineData("moved_no_region_row_store", true, false, true)]
        public async Task ADocumentThatMovesToAnotherShardIsKept(string collectionName, bool rowStore, bool hasRegion, bool insertFirst)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            using var firstShard = mongoDBFixture.ConnectToFirstShard();
            using var secondShard = mongoDBFixture.ConnectToSecondShard();
            var collection = await CreateCollection(mongoClient, collectionName, 3);
            await PlaceNewRegionOnSecondShard(mongoClient, collectionName);
            if (!hasRegion)
            {
                await RemoveRegion(collection, 0);
            }
            await using var stream = await StartStream(collectionName, rowStore);

            using (var changes = await collection.WatchAsync())
            {
                // The shard that commits last has the last change
                var read = new List<ChangeStreamDocument<BsonDocument>>();
                Task move;
                await using (var commit = await MongoDbShardedFixture.HoldCommits(insertFirst ? firstShard : secondShard))
                {
                    move = MoveToSecondShard(collection, 0, hasRegion);
                    await commit.WaitUntilHit();
                    await ReadChanges(changes, read, 1);
                }
                await move.WaitAsync(Timeout);
                await ReadChanges(changes, read, 2);
                Assert.Equal(insertFirst, read[0].OperationType == ChangeStreamOperationType.Insert);
                var delete = read[insertFirst ? 1 : 0];
                Assert.Equal(ChangeStreamOperationType.Delete, delete.OperationType);
                Assert.Equal(hasRegion, delete.DocumentKey.Contains("region"));
            }

            // Comes after the move, so both its changes have been read when it is there
            await SetName(collection, 1, "last");
            await WaitForName(stream, "last");
            stream.AssertCurrentDataEqual(new[] { new { name = "moved" }, new { name = "last" }, new { name = "name2" } });
        }

        [Theory]
        [InlineData("deleted", false)]
        [InlineData("deleted_row_store", true)]
        public async Task ADeletedDocumentIsGoneUntilItIsInsertedAgain(string collectionName, bool rowStore)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            using var firstShard = mongoDBFixture.ConnectToFirstShard();
            var collection = await CreateCollection(mongoClient, collectionName, 3);
            await PlaceNewRegionOnSecondShard(mongoClient, collectionName);
            await using var stream = await StartStream(collectionName, rowStore);

            var finds = await MongoDBFixture.CountFinds(firstShard, collectionName);
            await collection.DeleteOneAsync(new BsonDocument { { "_id", 0 }, { "region", "old" } });
            await WaitForCount(stream, 2);
            stream.AssertCurrentDataEqual(new[] { new { name = "name1" }, new { name = "name2" } });
            await collection.InsertOneAsync(new BsonDocument { { "_id", 0 }, { "region", "old" }, { "name", "inserted" } });
            await WaitForCount(stream, 3);
            stream.AssertCurrentDataEqual(new[] { new { name = "inserted" }, new { name = "name1" }, new { name = "name2" } });
            Assert.Equal(finds, await MongoDBFixture.CountFinds(firstShard, collectionName));

            // In a transaction a delete can be a move, so its document is looked up
            using var session = await mongoClient.StartSessionAsync();
            session.StartTransaction();
            await collection.DeleteOneAsync(session, new BsonDocument { { "_id", 0 }, { "region", "old" } });
            await collection.DeleteOneAsync(session, new BsonDocument { { "_id", 1 }, { "region", "old" } });
            await collection.DeleteOneAsync(session, new BsonDocument { { "_id", 2 }, { "region", "old" } });
            await collection.InsertOneAsync(session, new BsonDocument { { "_id", 2 }, { "region", "new" }, { "name", "again" } });
            await session.CommitTransactionAsync();
            await WaitForName(stream, "again");
            await WaitForCount(stream, 1);
            stream.AssertCurrentDataEqual(new[] { new { name = "again" } });
            Assert.True(await MongoDBFixture.CountFinds(firstShard, collectionName) > finds);
        }

        [Theory]
        [InlineData("moved_restore", false, false)]
        [InlineData("moved_restore_row_store", true, false)]
        [InlineData("moved_restore_direct", true, true)]
        public async Task ADocumentIsKeptAfterARestoreInTheMiddleOfItsMove(string collectionName, bool rowStore, bool directConnection)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            using var firstShard = mongoDBFixture.ConnectToFirstShard();
            var collection = await CreateCollection(mongoClient, collectionName, 2);
            await PlaceNewRegionOnSecondShard(mongoClient, collectionName);
            await RemoveRegion(collection, 0);
            var stateFiles = new KeepAliveMemoryFileProvider();

            // The insert is read before the restore, the delete after it
            Task move;
            await using (var first = await StartStream(collectionName, rowStore, stateFiles, directConnection))
            await using (var commit = await MongoDbShardedFixture.HoldCommits(firstShard))
            {
                move = MoveToSecondShard(collection, 0, false);
                await commit.WaitUntilHit();
                await WaitForName(first, "moved");
                await first.StopStream().WaitAsync(Timeout);
            }
            await move.WaitAsync(Timeout);

            await using var restored = CreateStream(collectionName, rowStore, stateFiles, directConnection);
            await restored.StartStream(Sql(collectionName));
            await SetName(collection, 1, "last");
            await restored.WaitForUpdate().WaitAsync(Timeout);
            await WaitForName(restored, "last");
            restored.AssertCurrentDataEqual(new[] { new { name = "moved" }, new { name = "last" } });
        }

        [Theory]
        [InlineData("moved_full_load", false, false, false)]
        [InlineData("moved_full_load_row_store", true, false, false)]
        [InlineData("moved_full_load_no_stats", false, true, false)]
        [InlineData("moved_full_load_direct", false, false, true)]
        public async Task ADocumentIsKeptWhenAFullLoadStartsInTheMiddleOfItsMove(string collectionName, bool rowStore, bool refuseStats, bool directConnection)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            using var firstShard = mongoDBFixture.ConnectToFirstShard();
            // As for a user that may not run the command
            await using var refused = refuseStats ? await MongoDbSmallOplogFixture.FailCommands(mongoClient, 13, null, "collStats") : null;
            var collection = await CreateCollection(mongoClient, collectionName, 2);
            await PlaceNewRegionOnSecondShard(mongoClient, collectionName);
            await RemoveRegion(collection, 0);
            using var changes = await collection.WatchAsync();
            await using var stream = CreateStream(collectionName, rowStore, directConnection: directConnection);

            Task move;
            Task loaded;
            await using (var commit = await MongoDbShardedFixture.HoldCommits(firstShard))
            {
                move = MoveToSecondShard(collection, 0, false);
                await commit.WaitUntilHit();
                await ReadChanges(changes, new List<ChangeStreamDocument<BsonDocument>>(), 1);
                // The change stream is open when the data is read, and starts between the insert and the delete
                await using var find = await MongoDbSmallOplogFixture.HoldFinds(firstShard, collectionName);
                await stream.StartStream(Sql(collectionName));
                loaded = stream.WaitForUpdate();
                await find.WaitUntilHit();
            }
            await move.WaitAsync(Timeout);
            await loaded.WaitAsync(Timeout);

            await SetName(collection, 1, "last");
            await WaitForName(stream, "last");
            stream.AssertCurrentDataEqual(new[] { new { name = "moved" }, new { name = "last" } });
            if (refused != null)
            {
                // The source asked and was refused
                await refused.WaitUntilHit();
            }
        }

        [Fact]
        public async Task ADocumentIsKeptWhenItsCollectionIsShardedAfterTheStreamStarted()
        {
            const string collectionName = "sharded_later";
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            using var firstShard = mongoDBFixture.ConnectToFirstShard();
            var collection = mongoClient.GetDatabase("test").GetCollection<BsonDocument>(collectionName);
            await InsertDocuments(collection, 2);
            await RemoveRegion(collection, 0);
            await collection.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(new BsonDocument("region", 1)));
            await using var stream = await StartStream(collectionName, false);
            await SetName(collection, 1, "not sharded");
            await WaitForName(stream, "not sharded");

            await ShardCollection(mongoClient, collectionName);
            await PlaceNewRegionOnSecondShard(mongoClient, collectionName);
            using (var changes = await collection.WatchAsync())
            {
                Task move;
                await using (var commit = await MongoDbShardedFixture.HoldCommits(firstShard))
                {
                    move = MoveToSecondShard(collection, 0, false);
                    await commit.WaitUntilHit();
                    await ReadChanges(changes, new List<ChangeStreamDocument<BsonDocument>>(), 1);
                }
                await move.WaitAsync(Timeout);
            }

            await SetName(collection, 1, "last");
            await WaitForName(stream, "last");
            stream.AssertCurrentDataEqual(new[] { new { name = "moved" }, new { name = "last" } });
        }

        [Theory]
        [InlineData("many_in_transaction", false, false)]
        [InlineData("many_in_transaction_row_store", true, false)]
        [InlineData("many_in_transaction_failed", false, true)]
        public async Task ManyDocumentsDeletedOrMovedInATransactionAreRead(string collectionName, bool rowStore, bool failLookup)
        {
            const int OperationFailed = 96;
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            using var firstShard = mongoDBFixture.ConnectToFirstShard();
            var collection = await CreateCollection(mongoClient, collectionName, 41);
            await PlaceNewRegionOnSecondShard(mongoClient, collectionName);
            await using var stream = await StartStream(collectionName, rowStore);
            stream.ExpectedFailure = e => failLookup && e.GetBaseException() is MongoCommandException { Code: OperationFailed };

            using var session = await mongoClient.StartSessionAsync();
            session.StartTransaction();
            await collection.DeleteManyAsync(session, new BsonDocument("_id", new BsonDocument("$lt", 40)));
            await collection.InsertManyAsync(session, Enumerable.Range(0, 20).Select(i => new BsonDocument { { "_id", i }, { "region", "new" }, { "name", $"moved{i}" } }));
            await using (var failed = failLookup ? await MongoDbShardedFixture.FailFindsAfterTheFirst(mongoClient, OperationFailed) : null)
            {
                Task commit;
                await using (var held = await MongoDbShardedFixture.HoldCommits(firstShard))
                {
                    commit = session.CommitTransactionAsync();
                    await held.WaitUntilHit();
                    await WaitForName(stream, "moved19");
                }
                await commit.WaitAsync(Timeout);
                using var cancel = new CancellationTokenSource(Timeout);
                while (failLookup && stream.FailureNotificationCount == 0)
                {
                    await stream.SchedulerTick();
                    await Task.Delay(10, cancel.Token);
                }
            }

            await SetName(collection, 40, "last");
            await WaitForName(stream, "last");
            stream.AssertCurrentDataEqual(Enumerable.Range(0, 20).Select(i => new { name = $"moved{i}" }).Append(new { name = "last" }));

            var lookups = await MongoDbShardedFixture.GetLookups(firstShard, collectionName);
            Assert.All(lookups, x => Assert.InRange(x.Count, 1, 16));
            Assert.Equal(40, lookups.SelectMany(x => x).Distinct().Count());
        }

        [Theory]
        [InlineData("restored_between_lookups", false)]
        [InlineData("restored_between_lookups_row_store", true)]
        public async Task LookupsThatWereSavedAreNotMadeAgainAfterARestore(string collectionName, bool rowStore)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            using var firstShard = mongoDBFixture.ConnectToFirstShard();
            var collection = await CreateCollection(mongoClient, collectionName, 41);
            var stateFiles = new KeepAliveMemoryFileProvider();
            await using (var first = await StartStream(collectionName, rowStore, stateFiles))
            await using (await MongoDbSmallOplogFixture.HoldFinds(firstShard, collectionName, skip: 1))
            {
                using var session = await mongoClient.StartSessionAsync();
                session.StartTransaction();
                await collection.DeleteManyAsync(session, new BsonDocument("_id", new BsonDocument("$lt", 40)));
                await session.CommitTransactionAsync();
                // The rows are seen at a checkpoint, so the first 16 deletes are saved while the second lookup waits
                await WaitForCount(first, 25);
                await first.StopStream().WaitAsync(Timeout);
            }

            await using var restored = CreateStream(collectionName, rowStore, stateFiles);
            await restored.StartStream(Sql(collectionName));
            await SetName(collection, 40, "last");
            await restored.WaitForUpdate().WaitAsync(Timeout);
            await WaitForName(restored, "last");
            restored.AssertCurrentDataEqual(new[] { new { name = "last" } });

            var lookups = await MongoDbShardedFixture.GetLookups(firstShard, collectionName);
            Assert.Equal(40, lookups.SelectMany(x => x).Distinct().Count());
            Assert.Single(lookups, x => x.Contains(lookups[0][0]));
        }

        [Fact]
        public async Task ManyMovedDocumentsAreRead()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = await CreateCollection(mongoClient, "many_moved", 50);
            await PlaceNewRegionOnSecondShard(mongoClient, "many_moved");
            await using var stream = await StartStream("many_moved", false);
            await stream.StopStream().WaitAsync(Timeout);

            // Half of them stay on the shard
            await Task.WhenAll(Enumerable.Range(0, 50).Select(i => collection.UpdateOneAsync(
                new BsonDocument { { "_id", i }, { "region", "old" } },
                new BsonDocument("$set", new BsonDocument { { "region", i % 2 == 0 ? "new" : "older" }, { "name", $"changed{i}" } }))));
            await collection.InsertOneAsync(new BsonDocument { { "_id", 50 }, { "region", "old" }, { "name", "last" } });
            await stream.StartStream();
            await WaitForName(stream, "last");
            stream.AssertCurrentDataEqual(Enumerable.Range(0, 50).Select(i => new { name = $"changed{i}" }).Append(new { name = "last" }));
        }

        [Theory]
        [InlineData("not_sharded", false)]
        [InlineData("no_longer_sharded", true)]
        public async Task ACollectionThatIsNotShardedIsReadWithoutExtraQueries(string collectionName, bool wasSharded)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            using var firstShard = mongoDBFixture.ConnectToFirstShard();
            var collection = mongoClient.GetDatabase("test").GetCollection<BsonDocument>(collectionName);
            if (wasSharded)
            {
                await CreateCollection(mongoClient, collectionName, 2);
            }
            else
            {
                await InsertDocuments(collection, 2);
            }
            await using var stream = await StartStream(collectionName, false);
            if (wasSharded)
            {
                await SetName(collection, 1, "sharded");
                await WaitForName(stream, "sharded");
                await stream.StopStream().WaitAsync(Timeout);
                await collection.Database.DropCollectionAsync(collectionName);
                await InsertDocuments(collection, 2);
                // The position is lost, so the drop is never read
                await using var lost = await MongoDbSmallOplogFixture.FailCommands(mongoClient, 286, 1, "aggregate");
                await stream.StartStream();
                await WaitForName(stream, "name1");
            }
            var finds = await MongoDBFixture.CountFinds(firstShard, collectionName);

            using var session = await mongoClient.StartSessionAsync();
            session.StartTransaction();
            await collection.DeleteOneAsync(session, new BsonDocument("_id", 0));
            await session.CommitTransactionAsync();
            await WaitForCount(stream, 1);
            stream.AssertCurrentDataEqual(new[] { new { name = "name1" } });
            Assert.Equal(finds, await MongoDBFixture.CountFinds(firstShard, collectionName));
        }

        private static async Task<IMongoCollection<BsonDocument>> CreateCollection(MongoClient mongoClient, string collectionName, int count)
        {
            await ShardCollection(mongoClient, collectionName);
            var collection = mongoClient.GetDatabase("test").GetCollection<BsonDocument>(collectionName);
            await InsertDocuments(collection, count);
            return collection;
        }

        private static Task ShardCollection(MongoClient mongoClient, string collectionName)
        {
            return mongoClient.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument
            {
                { "shardCollection", $"test.{collectionName}" },
                { "key", new BsonDocument("region", 1) }
            });
        }

        private static Task InsertDocuments(IMongoCollection<BsonDocument> collection, int count)
        {
            return collection.InsertManyAsync(Enumerable.Range(0, count).Select(i => new BsonDocument { { "_id", i }, { "region", "old" }, { "name", $"name{i}" } }));
        }

        // Documents without a region stay on the first shard, as the ones with the old region
        private static async Task PlaceNewRegionOnSecondShard(MongoClient mongoClient, string collectionName)
        {
            var admin = mongoClient.GetDatabase("admin");
            foreach (var region in new[] { "a", "old" })
            {
                await admin.RunCommandAsync<BsonDocument>(new BsonDocument { { "split", $"test.{collectionName}" }, { "middle", new BsonDocument("region", region) } });
            }
            await admin.RunCommandAsync<BsonDocument>(new BsonDocument { { "moveChunk", $"test.{collectionName}" }, { "find", new BsonDocument("region", "new") }, { "to", "shard1" } });
        }

        private static Task RemoveRegion(IMongoCollection<BsonDocument> collection, int id)
        {
            return collection.UpdateOneAsync(new BsonDocument { { "_id", id }, { "region", "old" } }, new BsonDocument("$unset", new BsonDocument("region", "")));
        }

        private static Task MoveToSecondShard(IMongoCollection<BsonDocument> collection, int id, bool hasRegion)
        {
            return collection.UpdateOneAsync(
                new BsonDocument { { "_id", id }, { "region", hasRegion ? "old" : BsonNull.Value } },
                new BsonDocument("$set", new BsonDocument { { "region", "new" }, { "name", "moved" } }));
        }

        private static Task SetName(IMongoCollection<BsonDocument> collection, int id, string name)
        {
            return collection.UpdateOneAsync(new BsonDocument { { "_id", id }, { "region", "old" } }, new BsonDocument("$set", new BsonDocument("name", name)));
        }

        // With a direct connection the driver says that the router is a single server
        private MongoDBTestStream CreateStream(string collectionName, bool rowStore, KeepAliveMemoryFileProvider? stateFiles = null, bool directConnection = false)
        {
            var connectionString = directConnection ? $"{mongoDBFixture.GetConnectionString()}/?directConnection=true" : null;
            return new MongoDBTestStream(mongoDBFixture, "test", collectionName, new List<string> { "id" }, $"{nameof(SourceShardedTests)}_{collectionName}", addSource: true, stateFiles: stateFiles, fullReloadInterval: TimeSpan.FromMinutes(10), connectionString: connectionString)
            {
                LateMaterialization = rowStore ? LateMaterializationMode.ForceOn : LateMaterializationMode.Off
            };
        }

        private static string Sql(string collectionName) => $@"
            CREATE TABLE test.{collectionName} (
                name
            );

            INSERT INTO output
            SELECT name FROM test.{collectionName}
            ";

        private async Task<MongoDBTestStream> StartStream(string collectionName, bool rowStore, KeepAliveMemoryFileProvider? stateFiles = null, bool directConnection = false)
        {
            var stream = CreateStream(collectionName, rowStore, stateFiles, directConnection);
            await stream.StartStream(Sql(collectionName));
            await stream.WaitForUpdate().WaitAsync(Timeout);
            return stream;
        }

        // Reads until there are as many changes as the count
        private static async Task ReadChanges(IChangeStreamCursor<ChangeStreamDocument<BsonDocument>> changes, List<ChangeStreamDocument<BsonDocument>> read, int count)
        {
            using var cancel = new CancellationTokenSource(Timeout);
            while (read.Count < count && await changes.MoveNextAsync(cancel.Token))
            {
                read.AddRange(changes.Current);
            }
            Assert.Equal(count, read.Count);
        }

        private static Task WaitForName(MongoDBTestStream stream, string name)
        {
            return WaitForRows(stream, rows => Enumerable.Range(0, rows.Count).Any(i => rows.Columns[0].GetValueAt(i, default).ToString() == name));
        }

        private static Task WaitForCount(MongoDBTestStream stream, int count)
        {
            return WaitForRows(stream, rows => rows.Count == count);
        }

        private static async Task WaitForRows(MongoDBTestStream stream, Func<EventBatchData, bool> condition)
        {
            using var cancel = new CancellationTokenSource(Timeout);
            while (!condition(stream.GetActualRowsAsVectors()))
            {
                await stream.WaitForUpdate().WaitAsync(cancel.Token);
            }
        }
    }
}
