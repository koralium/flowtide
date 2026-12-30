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
using System.Diagnostics;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    [Collection("MongoDB Tests")]
    public class SourceChangeStreamErrorTests : IClassFixture<MongoDbSmallOplogFixture>
    {
        private const int Unauthorized = 13;
        private const int CappedPositionLost = 136;
        private const int ChangeStreamHistoryLost = 286;
        private const int InterruptedDueToReplStateChange = 11602;
        private const int FailedToSatisfyReadPreference = 133;
        private const int ChangeStreamsNotSupported = 40573;

        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);
        private readonly MongoDbSmallOplogFixture mongoDBFixture;

        public SourceChangeStreamErrorTests(MongoDbSmallOplogFixture mongoDBFixture)
        {
            this.mongoDBFixture = mongoDBFixture;
        }

        [Theory]
        [InlineData("lost_token", true, true, false, false)]
        [InlineData("lost_operation_time", false, true, false, false)]
        [InlineData("lost_token_no_operation_time", true, true, false, true)]
        [InlineData("lost_token_no_reload", true, false, false, false)]
        [InlineData("lost_token_row_store", true, true, true, false)]
        public async Task ANewChangeStreamIsOpenedWhenThePositionIsGone(string collectionName, bool hasResumeToken, bool enableFullReload, bool rowStore, bool disableOperationTime)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            var stateFiles = new KeepAliveMemoryFileProvider();

            await using var first = CreateStream(collectionName, stateFiles, enableFullReload, rowStore, disableOperationTime);
            await LoadUsers(first, collection);
            if (hasResumeToken)
            {
                await InsertAndWait(first, first, collection);
            }
            await first.StopStream().WaitAsync(Timeout);
            await first.DisposeAsync();

            await DeleteUser(first, collection);
            await InsertUser(first, collection);
            await ExpireOplog(mongoClient);

            await using var restored = CreateStream(collectionName, stateFiles, enableFullReload, rowStore, disableOperationTime);
            // These are both loaded and in the new change stream
            await using (var held = await MongoDbSmallOplogFixture.HoldFinds(mongoClient, collectionName))
            {
                await restored.StartStream(Sql(collectionName));
                await WaitUntilHit(held, restored);
                await DeleteUser(first, collection);
                await InsertUser(first, collection);
            }
            await restored.WaitForUpdate().WaitAsync(Timeout);
            AssertUsers(first, restored);
            Assert.Equal(rowStore, restored.GetDiagnosticsGraph().Nodes.Values.Any(x => x.DisplayName == "Fetch required columns"));

            await InsertAndWait(first, restored, collection);
            // The first load and one reload, the last change came from the change stream
            Assert.Equal(2, await MongoDBFixture.CountFinds(mongoClient, collectionName));
        }

        [Theory]
        [InlineData("lost_running", ChangeStreamHistoryLost, true)]
        [InlineData("lost_running_capped", CappedPositionLost, true)]
        [InlineData("lost_running_no_reload", ChangeStreamHistoryLost, false)]
        public async Task ANewChangeStreamIsOpenedWhenThePositionIsLostWhileRunning(string collectionName, int errorCode, bool enableFullReload)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            await using var stream = CreateStream(collectionName, null, enableFullReload);
            await LoadUsers(stream, collection);

            await using (var failed = await MongoDbSmallOplogFixture.FailCommands(mongoClient, errorCode, 1, "getMore"))
            {
                await WaitUntilHit(failed, stream);
            }
            await InsertAndWait(stream, stream, collection);
            await InsertAndWait(stream, stream, collection);
            Assert.Equal(2, await MongoDBFixture.CountFinds(mongoClient, collectionName));
        }

        [Theory]
        [InlineData("lost_again", true)]
        [InlineData("lost_again_no_reload", false)]
        public async Task ChangeStreamsAreStillUsedWhenTheNewPositionIsAlsoLost(string collectionName, bool enableFullReload)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            var stateFiles = new KeepAliveMemoryFileProvider();
            await using var first = CreateStream(collectionName, stateFiles, enableFullReload);
            await LoadUsers(first, collection);
            await first.StopStream().WaitAsync(Timeout);
            await first.DisposeAsync();
            await InsertUser(first, collection);

            await using var restored = CreateStream(collectionName, stateFiles, enableFullReload);
            restored.ExpectedFailure = e => ServerError(e)?.Code == ChangeStreamHistoryLost;
            // The saved position, the new one, and the saved one again after the failure
            await using (var failed = await MongoDbSmallOplogFixture.FailCommands(mongoClient, ChangeStreamHistoryLost, 3, "aggregate"))
            {
                await restored.StartStream(Sql(collectionName));
                await restored.WaitForUpdate().WaitAsync(Timeout);
            }
            AssertUsers(first, restored);
            await InsertAndWait(first, restored, collection);
            Assert.Equal(2, await MongoDBFixture.CountFinds(mongoClient, collectionName));
        }

        [Fact]
        public async Task ThePositionAfterAReloadIsSavedWhenNothingChanged()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("lost_unchanged");
            var stateFiles = new KeepAliveMemoryFileProvider();
            await using var first = CreateStream("lost_unchanged", stateFiles);
            await LoadUsers(first, collection);
            // Leaves a resume token, the new position must replace it
            await InsertAndWait(first, first, collection);
            await first.StopStream().WaitAsync(Timeout);
            await first.DisposeAsync();
            await ExpireOplog(mongoClient);

            // Not stopped, a stop would save the position
            await using var restored = CreateStream("lost_unchanged", stateFiles);
            restored.WaitForUpdateDoesNotRequireDataChange();
            await restored.StartStream(Sql("lost_unchanged"));
            await restored.WaitForUpdate().WaitAsync(Timeout);
            await restored.DisposeAsync();

            await using var second = CreateStream("lost_unchanged", stateFiles);
            await second.StartStream(Sql("lost_unchanged"));
            await InsertUser(first, collection);
            await second.WaitForUpdate().WaitAsync(Timeout);
            AssertUsers(first, second);
            Assert.Equal(2, await MongoDBFixture.CountFinds(mongoClient, "lost_unchanged"));
        }

        [Theory]
        [InlineData("temporary_reload", true, InterruptedDueToReplStateChange, true)]
        [InlineData("temporary_no_reload", false, InterruptedDueToReplStateChange, true)]
        [InlineData("temporary_no_label", false, FailedToSatisfyReadPreference, false)]
        public async Task TheChangeStreamIsUsedAfterATemporaryErrorInTheFirstLoad(string collectionName, bool enableFullReload, int errorCode, bool hasLabel)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            await using var stream = CreateStream(collectionName, null, enableFullReload);
            stream.ExpectedFailure = e => ServerError(e)?.Code == errorCode;

            // The driver tries twice
            await using (var failed = hasLabel
                ? await MongoDbSmallOplogFixture.FailCommands(mongoClient, errorCode, 2, "aggregate")
                : await MongoDbSmallOplogFixture.FailCommandsWithoutLabels(mongoClient, errorCode, 2, "aggregate"))
            {
                await LoadUsers(stream, collection);
            }
            Assert.True(stream.FailureNotificationCount > 0);
            await InsertAndWait(stream, stream, collection);
            Assert.Equal(1, await MongoDBFixture.CountFinds(mongoClient, collectionName));
        }

        [Fact]
        public async Task ThePositionIsKeptAfterATemporaryErrorWhileRunning()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("temporary_running");
            await using var stream = CreateStream("temporary_running", null);
            stream.ExpectedFailure = IsTemporaryError;
            await LoadUsers(stream, collection);
            await using (var failed = await MongoDbSmallOplogFixture.FailCommands(mongoClient, InterruptedDueToReplStateChange, 2, "getMore"))
            {
                await WaitUntilHit(failed, stream);
                await InsertAndWait(stream, stream, collection);
            }
            Assert.True(stream.FailureNotificationCount > 0);
            Assert.Equal(1, await MongoDBFixture.CountFinds(mongoClient, "temporary_running"));
        }

        [Fact]
        public async Task ChangeStreamsAreTriedAgainAtTheNextStart()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("tried_again");
            await using var stream = CreateStream("tried_again", null, enableFullReload: false);
            await using (var failed = await MongoDbSmallOplogFixture.FailCommands(mongoClient, ChangeStreamsNotSupported, null, "aggregate"))
            {
                await LoadUsers(stream, collection);
                await stream.StopStream().WaitAsync(Timeout);
            }

            await stream.StartStream();
            // Read twice, the first one can come from the load at the restart
            await InsertAndWait(stream, stream, collection);
            await InsertAndWait(stream, stream, collection);
            Assert.Equal(2, await MongoDBFixture.CountFinds(mongoClient, "tried_again"));
        }

        [Fact]
        public async Task ThePositionIsKeptAfterATemporaryError()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("temporary_restore");
            var stateFiles = new KeepAliveMemoryFileProvider();
            await using var first = CreateStream("temporary_restore", stateFiles);
            await LoadUsers(first, collection);
            await InsertAndWait(first, first, collection);
            await first.StopStream().WaitAsync(Timeout);
            await first.DisposeAsync();
            await InsertUser(first, collection);

            await using var restored = CreateStream("temporary_restore", stateFiles);
            restored.ExpectedFailure = IsTemporaryError;
            await using (var failed = await MongoDbSmallOplogFixture.FailCommands(mongoClient, InterruptedDueToReplStateChange, 2, "aggregate"))
            {
                await restored.StartStream(Sql("temporary_restore"));
                await restored.WaitForUpdate().WaitAsync(Timeout);
            }
            AssertUsers(first, restored);
            Assert.True(restored.FailureNotificationCount > 0);
            Assert.Equal(1, await MongoDBFixture.CountFinds(mongoClient, "temporary_restore"));
        }

        [Theory]
        [InlineData("stopped_working", false)]
        [InlineData("stopped_working_drop", true)]
        public async Task FullLoadsKeepTheirIntervalWhenChangeStreamsStopWorking(string collectionName, bool drop)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            var interval = TimeSpan.FromMilliseconds(200);
            await using var stream = CreateStream(collectionName, null, fullReloadInterval: interval);
            stream.ExpectedFailure = e => ServerError(e)?.Code == ChangeStreamsNotSupported;
            // Few enough for a full load to need no getMore, that fails here
            await LoadUsers(stream, collection, 50);

            string[] commands = drop ? ["aggregate"] : ["getMore", "aggregate"];
            await using var failed = await MongoDbSmallOplogFixture.FailCommands(mongoClient, ChangeStreamsNotSupported, null, commands);
            if (drop)
            {
                // The change stream ends without an error, the next one can't be opened
                stream.DeleteUsers(stream.Users.ToList());
                await collection.Database.DropCollectionAsync(collectionName);
            }
            await WaitUntilHit(failed, stream);
            await InsertAndWait(stream, stream, collection);
            // Read twice, the first one can come from the load at the restart
            await InsertAndWait(stream, stream, collection);
            var time = Stopwatch.StartNew();
            var findsBefore = await MongoDBFixture.CountFinds(mongoClient, collectionName);
            await stream.HealthyFor(TimeSpan.FromMilliseconds(500));
            Assert.InRange(await MongoDBFixture.CountFinds(mongoClient, collectionName) - findsBefore, 1, time.Elapsed / interval + 1);
        }

        [Fact]
        public async Task AnErrorThatKeepsComingBackDoesNotReloadAtTheTriggerRate()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("persistent_error");
            await using var stream = CreateStream("persistent_error", null);
            stream.ExpectedFailure = e => ServerError(e)?.Code == Unauthorized;
            // Few enough for a full load to need no getMore
            await LoadUsers(stream, collection, 50);

            // Not a lost position, a new change stream gets it too
            await using (var failed = await MongoDbSmallOplogFixture.FailCommands(mongoClient, Unauthorized, null, "getMore"))
            {
                await WaitUntilHit(failed, stream);
                var time = Stopwatch.StartNew();
                while (time.Elapsed < TimeSpan.FromMilliseconds(500))
                {
                    await stream.SchedulerTick();
                    await Task.Delay(10);
                }
            }
            await InsertAndWait(stream, stream, collection);
            Assert.Equal(1, await MongoDBFixture.CountFinds(mongoClient, "persistent_error"));
        }

        private static bool IsTemporaryError(Exception e) => ServerError(e)?.Code == InterruptedDueToReplStateChange;

        private static MongoCommandException? ServerError(Exception e) => e.GetBaseException() as MongoCommandException;

        // The default reload interval is too long to bring in any change
        private MongoDBTestStream CreateStream(string collectionName, KeepAliveMemoryFileProvider? stateFiles, bool enableFullReload = true, bool rowStore = false, bool disableOperationTime = false, TimeSpan? fullReloadInterval = null)
        {
            return new MongoDBTestStream(mongoDBFixture, "test", collectionName, new List<string> { "id" }, $"{nameof(SourceChangeStreamErrorTests)}_{collectionName}", addSource: true, disableOperationTime: disableOperationTime, stateFiles: stateFiles, fullReloadInterval: fullReloadInterval ?? TimeSpan.FromMinutes(10), enableFullReload: enableFullReload)
            {
                LateMaterialization = rowStore ? LateMaterializationMode.ForceOn : LateMaterializationMode.Off
            };
        }

        private static string Sql(string collectionName) => $@"
            CREATE TABLE test.{collectionName} (
                id,
                UserKey,
                FirstName,
                LastName
            );

            INSERT INTO output
            SELECT UserKey, FirstName, LastName
            FROM test.{collectionName}
            ";

        private static async Task LoadUsers(MongoDBTestStream stream, IMongoCollection<User> collection, int count = 100)
        {
            stream.Generate(count);
            await collection.InsertManyAsync(stream.Users);
            await stream.StartStream(Sql(collection.CollectionNamespace.CollectionName));
            await stream.WaitForUpdate().WaitAsync(Timeout);
            AssertUsers(stream, stream);
        }

        private static Task InsertUser(MongoDBTestStream users, IMongoCollection<User> collection)
        {
            users.GenerateUsers(1);
            return collection.InsertOneAsync(users.Users[^1]);
        }

        private static Task DeleteUser(MongoDBTestStream users, IMongoCollection<User> collection)
        {
            var user = users.Users[0];
            users.DeleteUser(user);
            return collection.DeleteOneAsync(Builders<User>.Filter.Eq("UserKey", user.UserKey));
        }

        private static async Task InsertAndWait(MongoDBTestStream users, MongoDBTestStream stream, IMongoCollection<User> collection)
        {
            await InsertUser(users, collection);
            do
            {
                // Changes that were also loaded give an update of their own
                await stream.WaitForUpdate().WaitAsync(Timeout);
            }
            while (stream.GetActualRowsAsVectors().Count < users.Users.Count);
            AssertUsers(users, stream);
        }

        // The stream only reads while its scheduler runs
        private static async Task WaitUntilHit(MongoDbSmallOplogFixture.FailPoint failPoint, MongoDBTestStream stream)
        {
            var hit = failPoint.WaitUntilHit();
            while (!hit.IsCompleted)
            {
                await stream.SchedulerTick();
                await Task.WhenAny(hit, Task.Delay(10));
            }
            await hit;
        }

        private static void AssertUsers(MongoDBTestStream users, MongoDBTestStream stream)
        {
            stream.AssertCurrentDataEqual(users.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));
        }

        // Writes until everything in the oplog so far is gone
        private static async Task ExpireOplog(MongoClient client)
        {
            using var cancel = new CancellationTokenSource(Timeout);
            var hello = await client.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument("hello", 1));
            var last = hello["operationTime"].AsBsonTimestamp;
            var oplog = client.GetDatabase("local").GetCollection<BsonDocument>("oplog.rs");
            var filler = client.GetDatabase("filler").GetCollection<BsonDocument>("filler");
            var data = new string('x', 200_000);
            while ((await oplog.Find(FilterDefinition<BsonDocument>.Empty).Sort(new BsonDocument("$natural", 1)).FirstAsync(cancel.Token))["ts"].AsBsonTimestamp <= last)
            {
                await filler.InsertOneAsync(new BsonDocument("data", data), cancellationToken: cancel.Token);
            }
        }
    }
}
