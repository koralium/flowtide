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
            await mongoClient.GetDatabase("admin").RunCommandAsync<BsonDocument>(new BsonDocument
            {
                { "shardCollection", $"test.{collectionName}" },
                { "key", new BsonDocument("region", 1) }
            });
            var collection = mongoClient.GetDatabase("test").GetCollection<BsonDocument>(collectionName);
            await collection.InsertManyAsync(Enumerable.Range(0, 2).Select(i => new BsonDocument { { "_id", i }, { "region", "old" }, { "name", $"name{i}" } }));
            await using var stream = new MongoDBTestStream(mongoDBFixture, "test", collectionName, new List<string> { "id" }, $"{nameof(SourceShardedTests)}_{collectionName}", addSource: true, fullReloadInterval: TimeSpan.FromMinutes(10))
            {
                LateMaterialization = rowStore ? LateMaterializationMode.ForceOn : LateMaterializationMode.Off
            };
            await stream.StartStream($@"
            CREATE TABLE test.{collectionName} (
                name
            );

            INSERT INTO output
            SELECT name FROM test.{collectionName}
            ");
            await stream.WaitForUpdate().WaitAsync(Timeout);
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
    }
}
