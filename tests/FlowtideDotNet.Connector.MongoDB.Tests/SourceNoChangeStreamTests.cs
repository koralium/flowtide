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
using MongoDB.Driver;
using System.Diagnostics;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    [Collection("MongoDB Tests")]
    public class SourceNoChangeStreamTests : IClassFixture<MongoDbNoChangeStreamFixture>
    {
        private readonly MongoDbNoChangeStreamFixture mongoDBFixture;

        public SourceNoChangeStreamTests(MongoDbNoChangeStreamFixture mongoDbNoChangeStreamFixture)
        {
            mongoDBFixture = mongoDbNoChangeStreamFixture;
        }

        [Fact]
        public async Task TestSourceWithNoChangeStream()
        {
            var stream = new MongoDBTestStream(mongoDBFixture, "test", "test", new List<string> { "id" }, "TestSourceWithNoChangeStream", addSource: true);

            stream.Generate(100);

            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var database = mongoClient.GetDatabase("test");
            var collection = database.GetCollection<User>("test");

            await collection.InsertManyAsync(stream.Users);

            await stream.StartStream(@"
            CREATE TABLE test.test (
                id,
                UserKey,
                FirstName,
                LastName
            );

            INSERT INTO output
            SELECT UserKey, FirstName, LastName
            FROM test.test
            ");

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

            stream.GenerateUsers(100);

            await collection.InsertManyAsync(stream.Users.Skip(100));

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

            var firstuser = stream.Users.First();
            stream.DeleteUser(firstuser);

            collection.DeleteMany(Builders<User>.Filter.Eq("UserKey", firstuser.UserKey));

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));
        }

        [Fact]
        public async Task FullReloadsContinueAfterARestoreInANewStream()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("restored");
            var stateFiles = new KeepAliveMemoryFileProvider();
            MongoDBTestStream CreateStream() => new MongoDBTestStream(mongoDBFixture, "test", "restored", new List<string> { "id" }, nameof(FullReloadsContinueAfterARestoreInANewStream), addSource: true, stateFiles: stateFiles);

            await using var first = CreateStream();
            await RunFirstStream(first, collection, "restored");

            await using var restored = CreateStream();
            for (int i = 0; i < 2; i++)
            {
                first.GenerateUsers(1);
                await collection.InsertOneAsync(first.Users[^1]);
                if (i == 0)
                {
                    await restored.StartStream(Sql("restored"));
                }
                await restored.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
                restored.AssertCurrentDataEqual(first.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));
            }
        }

        [Theory]
        [InlineData("restored_reload", true)]
        [InlineData("restored_no_reload", false)]
        public async Task ARestoredStreamDoesNotReloadBeforeTheInterval(string collectionName, bool enableFullReload)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            var stateFiles = new KeepAliveMemoryFileProvider();
            // Without reloads a short interval must not bring them back
            MongoDBTestStream CreateStream() => new MongoDBTestStream(mongoDBFixture, "test", collectionName, new List<string> { "id" }, $"{nameof(ARestoredStreamDoesNotReloadBeforeTheInterval)}_{collectionName}", addSource: true, stateFiles: stateFiles, fullReloadInterval: enableFullReload ? TimeSpan.FromMinutes(10) : TimeSpan.FromMilliseconds(50), enableFullReload: enableFullReload);

            await using var first = CreateStream();
            await RunFirstStream(first, collection, collectionName);

            await using var restored = CreateStream();
            first.GenerateUsers(1);
            await collection.InsertOneAsync(first.Users[^1]);
            await restored.StartStream(Sql(collectionName));
            await restored.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
            restored.AssertCurrentDataEqual(first.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

            var findsBefore = await MongoDBFixture.CountFinds(mongoClient, collectionName);
            await restored.HealthyFor(TimeSpan.FromMilliseconds(500));
            Assert.Equal(findsBefore, await MongoDBFixture.CountFinds(mongoClient, collectionName));
        }

        [Theory]
        [InlineData("restarted_reload", true)]
        [InlineData("restarted_no_reload", false)]
        public async Task ARestartedStreamReloadsOnce(string collectionName, bool enableFullReload)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            await using var stream = new MongoDBTestStream(mongoDBFixture, "test", collectionName, new List<string> { "id" }, $"{nameof(ARestartedStreamReloadsOnce)}_{collectionName}", addSource: true, fullReloadInterval: TimeSpan.FromMinutes(10), enableFullReload: enableFullReload);
            stream.Generate(100);
            await collection.InsertManyAsync(stream.Users);
            await stream.StartStream(Sql(collectionName));
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
            await stream.StopStream().WaitAsync(TimeSpan.FromSeconds(30));

            stream.GenerateUsers(1);
            await collection.InsertOneAsync(stream.Users[^1]);
            await stream.StartStream();
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));
            Assert.Equal(2, await MongoDBFixture.CountFinds(mongoClient, collectionName));
        }

        [Fact]
        public async Task FullReloadsKeepTheirIntervalAfterRestarts()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("restarted_interval");
            var interval = TimeSpan.FromSeconds(1);
            await using var stream = new MongoDBTestStream(mongoDBFixture, "test", "restarted_interval", new List<string> { "id" }, nameof(FullReloadsKeepTheirIntervalAfterRestarts), addSource: true, fullReloadInterval: interval);
            stream.Generate(10);
            await collection.InsertManyAsync(stream.Users);
            await stream.StartStream(Sql("restarted_interval"));
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
            // Each start registers the trigger again
            for (int i = 0; i < 4; i++)
            {
                await stream.StopStream().WaitAsync(TimeSpan.FromSeconds(30));
                stream.GenerateUsers(1);
                await collection.InsertOneAsync(stream.Users[^1]);
                await stream.StartStream();
                await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
            }

            var time = Stopwatch.StartNew();
            var findsBefore = await MongoDBFixture.CountFinds(mongoClient, "restarted_interval");
            await stream.HealthyFor(TimeSpan.FromSeconds(2.5));
            Assert.InRange(await MongoDBFixture.CountFinds(mongoClient, "restarted_interval") - findsBefore, 1, time.Elapsed / interval + 1);
        }

        [Fact]
        public async Task NoFullReloadsWhenTheyAreDisabled()
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>("disabled_reload");
            await using var stream = new MongoDBTestStream(mongoDBFixture, "test", "disabled_reload", new List<string> { "id" }, nameof(NoFullReloadsWhenTheyAreDisabled), addSource: true, enableFullReload: false);
            stream.Generate(100);
            await collection.InsertManyAsync(stream.Users);
            await stream.StartStream(Sql("disabled_reload"));
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));

            var findsBefore = await MongoDBFixture.CountFinds(mongoClient, "disabled_reload");
            await stream.HealthyFor(TimeSpan.FromMilliseconds(500));
            Assert.Equal(findsBefore, await MongoDBFixture.CountFinds(mongoClient, "disabled_reload"));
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

        private static async Task RunFirstStream(MongoDBTestStream stream, IMongoCollection<User> collection, string collectionName)
        {
            stream.Generate(100);
            await collection.InsertManyAsync(stream.Users);
            await stream.StartStream(Sql(collectionName));
            await stream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
            await stream.StopStream().WaitAsync(TimeSpan.FromSeconds(30));
            await stream.DisposeAsync();
        }
    }
}
