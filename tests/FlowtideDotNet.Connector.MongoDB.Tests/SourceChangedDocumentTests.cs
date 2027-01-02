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

using FlowtideDotNet.AcceptanceTests.Entities;
using FlowtideDotNet.AcceptanceTests.Internal;
using FlowtideDotNet.Core.Engine;
using MongoDB.Bson;
using MongoDB.Driver;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    [Collection("MongoDB Tests")]
    public class SourceChangedDocumentTests : IClassFixture<MongoDBFixture>
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);
        private readonly MongoDBFixture mongoDBFixture;

        public SourceChangedDocumentTests(MongoDBFixture mongoDBFixture)
        {
            this.mongoDBFixture = mongoDBFixture;
        }

        [Theory]
        [InlineData("updated", false, false)]
        [InlineData("replaced", true, false)]
        [InlineData("updated_row_store", false, true)]
        [InlineData("replaced_row_store", true, true)]
        public async Task AChangedDocumentIsRead(string collectionName, bool replace, bool rowStore)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            await using var stream = CreateStream(collectionName, rowStore: rowStore);
            await LoadUsers(stream, collection);
            Assert.Equal(rowStore, stream.GetDiagnosticsGraph().Nodes.Values.Any(x => x.DisplayName == "Fetch required columns"));

            var user = stream.Users[0];
            // The second change comes on top of the first one
            foreach (var name in new[] { "first", "second" })
            {
                user.FirstName = name;
                var filter = Builders<User>.Filter.Eq(x => x.UserKey, user.UserKey);
                if (replace)
                {
                    await collection.ReplaceOneAsync(filter, user);
                }
                else
                {
                    await collection.UpdateOneAsync(filter, Builders<User>.Update.Set(x => x.FirstName, name));
                }
                await stream.WaitForUpdate().WaitAsync(Timeout);
                AssertUsers(stream, stream);
            }
            Assert.Equal(1, await MongoDBFixture.CountFinds(mongoClient, collectionName));
        }

        [Fact]
        public async Task ChangesMadeWhileStoppedAreReadAfterARestore()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("changed_while_stopped");
            var stateFiles = new KeepAliveMemoryFileProvider();
            await using var first = CreateStream("changed_while_stopped", stateFiles);
            await LoadUsers(first, collection);
            await first.StopStream().WaitAsync(Timeout);
            await first.DisposeAsync();

            var updated = first.Users[0];
            var deleted = first.Users[1];
            updated.FirstName = "changed";
            foreach (var user in new[] { updated, deleted })
            {
                await collection.UpdateOneAsync(x => x.UserKey == user.UserKey, Builders<User>.Update.Set(x => x.FirstName, "changed"));
            }
            // There is no document left to look up for its update
            first.DeleteUser(deleted);
            await collection.DeleteOneAsync(x => x.UserKey == deleted.UserKey);

            await using var restored = CreateStream("changed_while_stopped", stateFiles);
            await restored.StartStream(Sql("changed_while_stopped"));
            await restored.WaitForUpdate().WaitAsync(Timeout);
            AssertUsers(first, restored);
            Assert.Equal(1, await MongoDBFixture.CountFinds(mongoClient, "changed_while_stopped"));
        }

        [Fact]
        public async Task ADeleteInATransactionIsReadWithoutAQuery()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("deleted_in_transaction");
            await using var stream = CreateStream("deleted_in_transaction");
            await LoadUsers(stream, collection);

            var deleted = stream.Users[0];
            stream.DeleteUser(deleted);
            using var session = await mongoClient.StartSessionAsync();
            session.StartTransaction();
            await collection.DeleteOneAsync(session, x => x.UserKey == deleted.UserKey);
            await session.CommitTransactionAsync();
            await stream.WaitForUpdate().WaitAsync(Timeout);
            AssertUsers(stream, stream);
            Assert.Equal(1, await MongoDBFixture.CountFinds(mongoClient, "deleted_in_transaction"));
        }

        [Theory]
        [InlineData(BsonType.ObjectId)]
        [InlineData(BsonType.String)]
        [InlineData(BsonType.Int32)]
        [InlineData(BsonType.Int64)]
        [InlineData(BsonType.Binary)]
        [InlineData(BsonType.Document)]
        public async Task ChangesAndDeletesAreReadForEveryTypeOfId(BsonType idType)
        {
            var collectionName = $"id_{idType}";
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<BsonDocument>(collectionName);
            await collection.InsertManyAsync(Enumerable.Range(0, 3).Select(i => new BsonDocument { { "_id", CreateId(idType, i) }, { "name", $"name{i}" } }));
            await using var stream = CreateStream(collectionName);
            await stream.StartStream($@"
            CREATE TABLE test.{collectionName} (
                name
            );

            INSERT INTO output
            SELECT name FROM test.{collectionName}
            ");
            await stream.WaitForUpdate().WaitAsync(Timeout);
            stream.AssertCurrentDataEqual(new[] { new { name = "name0" }, new { name = "name1" }, new { name = "name2" } });

            await collection.DeleteOneAsync(new BsonDocument("name", "name1"));
            await stream.WaitForUpdate().WaitAsync(Timeout);
            stream.AssertCurrentDataEqual(new[] { new { name = "name0" }, new { name = "name2" } });

            await collection.UpdateOneAsync(new BsonDocument("name", "name0"), new BsonDocument("$set", new BsonDocument("name", "changed")));
            await stream.WaitForUpdate().WaitAsync(Timeout);
            stream.AssertCurrentDataEqual(new[] { new { name = "changed" }, new { name = "name2" } });
        }

        [Fact]
        public async Task ChangesWrittenByTheSinkAreRead()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            await using var writer = new MongoDBTestStream(mongoDBFixture, "test", "from_sink", new List<string> { "UserKey" }, $"{nameof(ChangesWrittenByTheSinkAreRead)}_writer", addSink: true);
            writer.Generate(100);
            await writer.StartStream(@"
            INSERT INTO testindex
            SELECT UserKey, FirstName, LastName FROM users
            ");
            // The reader finds its table only when the collection exists
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("from_sink");
            using var cancel = new CancellationTokenSource(Timeout);
            while (await collection.CountDocumentsAsync(FilterDefinition<User>.Empty) < writer.Users.Count)
            {
                await writer.SchedulerTick();
                await Task.Delay(10, cancel.Token);
            }
            await using var reader = CreateStream("from_sink");
            await reader.StartStream(Sql("from_sink"));
            await RunUntilEqual(writer, reader);

            var user = writer.Users[0];
            user.FirstName = "changed";
            writer.AddOrUpdateUser(user);
            await RunUntilEqual(writer, reader);

            writer.DeleteUser(writer.Users[1]);
            await RunUntilEqual(writer, reader);
        }

        [Fact]
        public async Task AnUpdateTooLargeForTheChangeStreamIsRead()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<BsonDocument>("large");
            // The event has the new value twice, more than the 16 MB it can be
            var large = new string('x', 9 * 1024 * 1024);
            await collection.InsertOneAsync(new BsonDocument { { "name", "name" }, { "large", large } });
            await using var stream = CreateStream("large");
            await stream.StartStream(@"
            CREATE TABLE test.large (
                name
            );

            INSERT INTO output
            SELECT name FROM test.large
            ");
            await stream.WaitForUpdate().WaitAsync(Timeout);

            foreach (var name in new[] { "first", "second" })
            {
                await collection.UpdateOneAsync(new BsonDocument(), Builders<BsonDocument>.Update.Set("name", name).Set("large", large + name));
                await stream.WaitForUpdate().WaitAsync(Timeout);
                stream.AssertCurrentDataEqual(new[] { new { name } });
            }
        }

        private static BsonValue CreateId(BsonType type, int number) => type switch
        {
            BsonType.ObjectId => ObjectId.GenerateNewId(),
            BsonType.String => $"id{number}",
            BsonType.Int32 => number,
            BsonType.Int64 => (long)number,
            BsonType.Binary => new BsonBinaryData(new[] { (byte)number }),
            BsonType.Document => new BsonDocument("number", number),
            _ => throw new NotSupportedException()
        };

        // The reload interval is too long to bring in any change
        private MongoDBTestStream CreateStream(string collectionName, KeepAliveMemoryFileProvider? stateFiles = null, bool rowStore = false)
        {
            return new MongoDBTestStream(mongoDBFixture, "test", collectionName, new List<string> { "id" }, $"{nameof(SourceChangedDocumentTests)}_{collectionName}", addSource: true, stateFiles: stateFiles, fullReloadInterval: TimeSpan.FromMinutes(10))
            {
                LateMaterialization = rowStore ? LateMaterializationMode.ForceOn : LateMaterializationMode.Off
            };
        }

        private static string Sql(string collectionName) => $@"
            CREATE TABLE test.{collectionName} (
                UserKey,
                FirstName,
                LastName
            );

            INSERT INTO output
            SELECT UserKey, FirstName, LastName
            FROM test.{collectionName}
            ";

        private static async Task LoadUsers(MongoDBTestStream stream, IMongoCollection<User> collection)
        {
            stream.Generate(100);
            await collection.InsertManyAsync(stream.Users);
            await stream.StartStream(Sql(collection.CollectionNamespace.CollectionName));
            await stream.WaitForUpdate().WaitAsync(Timeout);
            AssertUsers(stream, stream);
        }

        // Runs both streams until the reader has what the writer was given
        private static async Task RunUntilEqual(MongoDBTestStream writer, MongoDBTestStream reader)
        {
            using var cancel = new CancellationTokenSource(Timeout);
            while (true)
            {
                await writer.SchedulerTick();
                await reader.SchedulerTick();
                try
                {
                    AssertUsers(writer, reader);
                    return;
                }
                catch (Exception e) when (e is Xunit.Sdk.XunitException or NullReferenceException && !cancel.IsCancellationRequested)
                {
                    await Task.Delay(10);
                }
            }
        }

        private static void AssertUsers(MongoDBTestStream users, MongoDBTestStream stream)
        {
            stream.AssertCurrentDataEqual(users.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));
        }
    }
}
