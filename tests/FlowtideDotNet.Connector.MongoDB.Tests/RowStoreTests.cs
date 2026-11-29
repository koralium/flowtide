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
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using MongoDB.Bson;
using MongoDB.Driver;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    [Collection("MongoDB Tests")]
    public class RowStoreTests : IClassFixture<MongoDBFixture>
    {
        private readonly MongoDBFixture mongoDBFixture;

        public RowStoreTests(MongoDBFixture mongoDBFixture)
        {
            this.mongoDBFixture = mongoDBFixture;
            using var client = new MongoClient(mongoDBFixture.GetConnectionString());
            client.GetDatabase("test").GetCollection<BsonDocument>("rowstore").DeleteMany(new BsonDocument());
        }

        private static decimal Gauge(MongoDBTestStream stream, string displayName, string gauge)
        {
            return stream.GetDiagnosticsGraph().Nodes.Values
                .Where(n => n.DisplayName == displayName)
                .SelectMany(n => n.Gauges).Where(g => g.Name.EndsWith(gauge))
                .SelectMany(g => g.Dimensions.Values).Select(d => d.Value).DefaultIfEmpty(0).Max();
        }

        [Fact]
        public void TheSinkSaysWhereItsKeyColumnsAre()
        {
            var connectors = new ConnectorManager();
            connectors.AddMongoDbSink("*", new FlowtideMongoDBSinkOptions()
            {
                Collection = "c",
                Database = "d",
                ConnectionString = "mongodb://localhost",
                PrimaryKeys = ["userkey", "Tenant"]
            });
            List<string> columns = ["tenant", "name", "UserKey"];
            var write = new WriteRelation()
            {
                Input = new ReadRelation() { NamedTable = new NamedTable() { Names = ["t"] }, BaseSchema = new NamedStruct() { Names = columns } },
                NamedObject = new NamedTable() { Names = ["c"] },
                TableSchema = new NamedStruct() { Names = columns }
            };

            Assert.Equal([2, 0], connectors.GetSinkFactory(write).GetRowStoreFetchKeyColumns(write));
        }

        [Fact]
        public async Task TheSourceKeepsItsColumnsInARowStore()
        {
            var stream = new MongoDBTestStream(mongoDBFixture, "test", "rowstore", new List<string> { "id" }, "RowStoreSource", addSource: true)
            {
                LateMaterialization = LateMaterializationMode.ForceOn
            };
            stream.Generate(100);
            using var client = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = client.GetDatabase("test").GetCollection<User>("rowstore");
            await collection.InsertManyAsync(stream.Users);

            await stream.StartStream(@"
            CREATE TABLE test.rowstore (
                id,
                UserKey,
                FirstName,
                LastName,
                BirthDate
            );

            INSERT INTO output
            SELECT UserKey, FirstName, LastName, BirthDate
            FROM test.rowstore
            ");
            await stream.WaitForUpdate();
            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName, birthDate = x.BirthDate!.Value.ToUniversalTime() }));
            Assert.Contains(stream.GetDiagnosticsGraph().Nodes.Values, x => x.DisplayName == "Fetch required columns");

            stream.GenerateUsers(100);
            await collection.InsertManyAsync(stream.Users.Skip(100));
            await stream.WaitForUpdate();
            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName, birthDate = x.BirthDate!.Value.ToUniversalTime() }));

            var first = stream.Users.First();
            stream.DeleteUser(first);
            collection.DeleteMany(Builders<User>.Filter.Eq("UserKey", first.UserKey));
            await stream.WaitForUpdate();
            stream.AssertCurrentDataEqual(stream.Users.Select(x => new { x.UserKey, x.FirstName, x.LastName, birthDate = x.BirthDate!.Value.ToUniversalTime() }));
            await stream.DisposeAsync();
        }

        [Fact]
        public async Task TheSinkFetchesTheStoredColumnsItself()
        {
            int users = 500;
            var stream = new MongoDBTestStream(mongoDBFixture, "test", "rowstore", new List<string>() { "UserKey" }, "RowStoreSink", addSink: true)
            {
                LateMaterialization = LateMaterializationMode.ForceOn
            };
            stream.Generate(users);
            await stream.StartStream(@"
            INSERT INTO testindex
            SELECT
                UserKey,
                FirstName,
                LastName
            FROM users
            ");

            using var client = new MongoClient(mongoDBFixture.GetConnectionString());
            var collection = client.GetDatabase("test").GetCollection<BsonDocument>("rowstore");
            var until = DateTime.UtcNow.AddSeconds(60);
            while (await collection.CountDocumentsAsync(new BsonDocument()) != users && DateTime.UtcNow < until)
            {
                await stream.SchedulerTick();
                await Task.Delay(100);
            }
            Assert.Equal(users, await collection.CountDocumentsAsync(new BsonDocument()));
            foreach (var user in stream.Users.Take(20))
            {
                var stored = collection.Find(Builders<BsonDocument>.Filter.Eq("UserKey", new BsonInt64(user.UserKey))).Single();
                Assert.Equal(user.FirstName, stored.GetElement("FirstName").Value.AsString);
                Assert.Equal(user.LastName, stored.GetElement("LastName").Value.AsString);
            }
            Assert.DoesNotContain(stream.GetDiagnosticsGraph().Nodes.Values, x => x.DisplayName == "Fetch required columns");
            Assert.True(Gauge(stream, "MongoDB Sink", "fetched_rows") >= users);

            var changed = stream.Users.First();
            changed.FirstName = "updated";
            stream.AddOrUpdateUser(changed);
            until = DateTime.UtcNow.AddSeconds(60);
            string? name = null;
            while (name != "updated" && DateTime.UtcNow < until)
            {
                await stream.SchedulerTick();
                await Task.Delay(100);
                name = collection.Find(Builders<BsonDocument>.Filter.Eq("UserKey", new BsonInt64(changed.UserKey))).FirstOrDefault()?.GetElement("FirstName").Value.AsString;
            }
            Assert.Equal("updated", name);

            stream.DeleteUser(changed);
            until = DateTime.UtcNow.AddSeconds(60);
            while (await collection.CountDocumentsAsync(new BsonDocument()) != users - 1 && DateTime.UtcNow < until)
            {
                await stream.SchedulerTick();
                await Task.Delay(100);
            }
            Assert.Equal(users - 1, await collection.CountDocumentsAsync(new BsonDocument()));
            Assert.Empty(collection.Find(Builders<BsonDocument>.Filter.Eq("UserKey", new BsonInt64(changed.UserKey))).ToList());
            await stream.DisposeAsync();
        }
    }
}
