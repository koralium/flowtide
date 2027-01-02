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

using MongoDB.Bson;
using MongoDB.Driver;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    public class MongoDbShardedFixture : MongoDBFixture
    {
        private const int FirstShardPort = 27102;
        private const int SecondShardPort = 27103;

        // Two shards, a config server and the router that clients connect to. A change is held back until an idle shard writes its no-op.
        private const string StartScript = """
            mkdir -p /data/config /data/shard0 /data/shard1
            shard="--shardsvr --bind_ip_all --fork --profile 2 --setParameter periodicNoopIntervalSecs=1 --setParameter enableTestCommands=1"
            mongod --configsvr --replSet config --port 27101 --dbpath /data/config --fork --logpath /data/config.log
            mongod $shard --replSet shard0 --port 27102 --dbpath /data/shard0 --logpath /data/shard0.log
            mongod $shard --replSet shard1 --port 27103 --dbpath /data/shard1 --logpath /data/shard1.log
            mongosh --port 27101 --quiet --eval 'rs.initiate({_id:"config",configsvr:true,members:[{_id:0,host:"localhost:27101"}]})'
            mongosh --port 27102 --quiet --eval 'rs.initiate({_id:"shard0",members:[{_id:0,host:"localhost:27102"}]})'
            mongosh --port 27103 --quiet --eval 'rs.initiate({_id:"shard1",members:[{_id:0,host:"localhost:27103"}]})'
            exec mongos --configdb config/localhost:27101 --bind_ip_all --port 27020 --setParameter enableTestCommands=1
            """;

        // New collections are on the first shard
        private const string SetupScript = """
            mongosh --port 27020 --quiet --eval 'sh.addShard("shard0/localhost:27102"); sh.addShard("shard1/localhost:27103"); sh.enableSharding("test", "shard0")'
            """;

        public MongoDbShardedFixture()
            : base(27020, ["bash", "-c", StartScript.ReplaceLineEndings("\n")], SetupScript, FirstShardPort, SecondShardPort)
        {

        }

        public MongoClient ConnectToFirstShard()
        {
            return new MongoClient($"{GetConnectionString(FirstShardPort)}/?directConnection=true");
        }

        public MongoClient ConnectToSecondShard()
        {
            return new MongoClient($"{GetConnectionString(SecondShardPort)}/?directConnection=true");
        }

        // The ids of each lookup that the shard got from the source
        public static async Task<List<BsonArray>> GetLookups(MongoClient shardClient, string collectionName)
        {
            var finds = await shardClient.GetDatabase("test").GetCollection<BsonDocument>("system.profile").Find(new BsonDocument { { "ns", $"test.{collectionName}" }, { "op", "query" } }).ToListAsync();
            return finds.Select(x => x["command"].AsBsonDocument.GetValue("filter", new BsonDocument()).AsBsonDocument).Where(x => x.Contains("_id")).Select(x => x["_id"]["$in"].AsBsonArray).ToList();
        }

        // Transactions wait on the shard before they are committed there, until it is turned off
        public static Task<MongoDbSmallOplogFixture.FailPoint> HoldCommits(MongoClient shardClient)
        {
            return MongoDbSmallOplogFixture.FailPoint.Start(shardClient, "hangBeforeCommitingTxn", null, new BsonDocument());
        }

        // Finds through the router fail after the first one, until it is turned off
        public static Task<MongoDbSmallOplogFixture.FailPoint> FailFindsAfterTheFirst(MongoClient client, int errorCode)
        {
            return MongoDbSmallOplogFixture.FailPoint.Start(client, "failCommand", null, new BsonDocument { { "failCommands", new BsonArray { "find" } }, { "errorCode", errorCode } }, skip: 1);
        }
    }
}
