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
using MongoDB.Bson;
using MongoDB.Driver;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    [Collection("MongoDB Tests")]
    public class SourceTests : IClassFixture<MongoDBFixture>
    {
        private readonly MongoDBFixture mongoDBFixture;

        public SourceTests(MongoDBFixture mongoDBFixture)
        {
            this.mongoDBFixture = mongoDBFixture;

            // Reset the database
            var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var database = mongoClient.GetDatabase("test");
            var collection = database.GetCollection<User>("test");
            collection.DeleteMany(new BsonDocument());
        }

        [Fact]
        public async Task TestSource()
        {
            var stream = new MongoDBTestStream(mongoDBFixture, "test", "test", new List<string> { "id" }, "TestSource", addSource: true);

            stream.Generate(100);

            var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var database = mongoClient.GetDatabase("test");
            var collection = database.GetCollection<User>("test");

            await collection.InsertManyAsync(stream.Users);

            await stream.StartStream(@"
            CREATE TABLE test.test (
                id,
                UserKey,
                FirstName,
                LastName,
                BirthDate
            );

            INSERT INTO output
            SELECT UserKey, FirstName, LastName, BirthDate
            FROM test.test
            ");

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName, birthDate = x.BirthDate!.Value.ToUniversalTime() }));

            stream.GenerateUsers(100);

            await collection.InsertManyAsync(stream.Users.Skip(100));

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName, birthDate = x.BirthDate!.Value.ToUniversalTime() }));

            var firstuser = stream.Users.First();
            stream.DeleteUser(firstuser);

            collection.DeleteMany(Builders<User>.Filter.Eq("UserKey", firstuser.UserKey));

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName, birthDate = x.BirthDate!.Value.ToUniversalTime() }));
        }

        [Fact]
        public async Task TestStreamStopStart()
        {
            var stream = new MongoDBTestStream(mongoDBFixture, "test", "test", new List<string> { "id" }, "TestStreamStopStart", addSource: true);

            stream.Generate(100);

            var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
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

            await stream.StopStream();

            stream.Generate(100);

            await collection.InsertManyAsync(stream.Users.Skip(100));

            var firstUser = stream.Users.First();
            stream.DeleteUser(firstUser);

            collection.DeleteMany(Builders<User>.Filter.Eq("UserKey", firstUser.UserKey));

            await stream.StartStream();
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

            stream.GenerateUsers(100);

            collection.InsertMany(stream.Users.Skip(199));

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

        }

        /// <summary>
        /// Test that the stream can be stopped and started without operation time.
        /// This is a special case in comsosdb mongodb vcore which does not support operation time, only resume tokens.
        /// </summary>
        /// <returns></returns>
        [Fact]
        public async Task TestStreamStopStartWithoutOperationTime()
        {
            var stream = new MongoDBTestStream(mongoDBFixture, "test", "test", new List<string> { "id" }, "TestStreamStopStartWithoutOperationTime", addSource: true, disableOperationTime: true);

            stream.Generate(100);

            var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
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

            await stream.StopStream();

            stream.Generate(100);

            await collection.InsertManyAsync(stream.Users.Skip(100));

            var firstUser = stream.Users.First();
            stream.DeleteUser(firstUser);

            collection.DeleteMany(Builders<User>.Filter.Eq("UserKey", firstUser.UserKey));

            await stream.StartStream();
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

            stream.GenerateUsers(100);

            collection.InsertMany(stream.Users.Skip(199));

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

        }

        [Theory]
        [InlineData("restored", false)]
        [InlineData("restored_no_operation_time", true)]
        public async Task ChangesAreReadAfterARestoreInANewStream(string collectionName, bool disableOperationTime)
        {
            using var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = mongoClient.GetDatabase("test").GetCollection<User>(collectionName);
            var stateFiles = new KeepAliveMemoryFileProvider();
            MongoDBTestStream CreateStream() => new MongoDBTestStream(mongoDBFixture, "test", collectionName, new List<string> { "id" }, $"{nameof(ChangesAreReadAfterARestoreInANewStream)}_{collectionName}", addSource: true, disableOperationTime: disableOperationTime, stateFiles: stateFiles);
            var sql = $@"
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

            await using var first = CreateStream();
            first.Generate(100);
            await collection.InsertManyAsync(first.Users);
            await first.StartStream(sql);
            await first.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
            await first.StopStream().WaitAsync(TimeSpan.FromSeconds(30));
            await first.DisposeAsync();

            // The first restore has no resume token, the second one has
            for (int i = 0; i < 2; i++)
            {
                await using var restored = CreateStream();

                first.GenerateUsers(1);
                await collection.InsertOneAsync(first.Users[^1]);
                await restored.StartStream(sql);
                await restored.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
                restored.AssertCurrentDataEqual(first.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

                first.GenerateUsers(1);
                await collection.InsertOneAsync(first.Users[^1]);
                await restored.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(30));
                restored.AssertCurrentDataEqual(first.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

                await restored.StopStream().WaitAsync(TimeSpan.FromSeconds(30));
            }
            // Only a restore with no position at all loads everything again
            Assert.Equal(disableOperationTime ? 2 : 1, await MongoDBFixture.CountFinds(mongoClient, collectionName));
        }

        [Fact]
        public async Task TestMongoDbDropCollection()
        {
            var stream = new MongoDBTestStream(mongoDBFixture, "test", "test", new List<string> { "id" }, "TestMongoDbDropCollection", addSource: true);

            stream.Generate(100);

            var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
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

            collection.Database.DropCollection("test");

            await stream.WaitForUpdate();

            while (stream.Users.Count > 0)
            {
                stream.DeleteUser(stream.Users.First());
            }

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));

            stream.GenerateUsers(100);

            collection.InsertMany(stream.Users);

            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName }));
        }

        [Fact]
        public async Task TestSelectUsingDoc()
        {
            var stream = new MongoDBTestStream(mongoDBFixture, "test", "test", new List<string> { "id" }, "TestSelectUsingDoc", addSource: true);

            stream.Generate(100);

            var mongoClient = new MongoClient(mongoDBFixture.GetConnectionString());
            var database = mongoClient.GetDatabase("test");
            var collection = database.GetCollection<User>("test");

            await collection.InsertManyAsync(stream.Users);

            await stream.StartStream(@"
            INSERT INTO output
            SELECT _doc.UserKey, _doc.FirstName, _doc.LastName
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
    }
}
