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
    public class MongoDbSmallOplogFixture : MongoDBFixture
    {
        // The oplog is only cut at a disk sync, so it syncs every second. Test commands allow the fail point.
        public MongoDbSmallOplogFixture()
            : base(false, 27019, "--oplogSize", "1", "--syncdelay", "1", "--setParameter", "enableTestCommands=1")
        {

        }

        // The next calls of the commands fail, no count means until it is turned off
        public static Task<FailPoint> FailCommands(MongoClient client, int errorCode, int? times, params string[] commands)
        {
            return FailPoint.Start(client, "failCommand", times, new BsonDocument { { "failCommands", new BsonArray(commands) }, { "errorCode", errorCode } });
        }

        // As a server older than 4.4, which doesn't tell that a change stream can continue after the error
        public static Task<FailPoint> FailCommandsWithoutLabels(MongoClient client, int errorCode, int? times, params string[] commands)
        {
            return FailPoint.Start(client, "failCommand", times, new BsonDocument { { "failCommands", new BsonArray(commands) }, { "errorCode", errorCode }, { "errorLabels", new BsonArray() } });
        }

        // Finds on the collection wait before they read, until it is turned off
        public static Task<FailPoint> HoldFinds(MongoClient client, string collectionName, int skip = 0)
        {
            return FailPoint.Start(client, "waitInFindBeforeMakingBatch", null, new BsonDocument("nss", $"test.{collectionName}"), skip);
        }

        public sealed class FailPoint : IAsyncDisposable
        {
            private readonly IMongoDatabase admin;
            private readonly string name;
            private readonly long enteredBefore;

            private FailPoint(IMongoDatabase admin, string name, long enteredBefore)
            {
                this.admin = admin;
                this.name = name;
                this.enteredBefore = enteredBefore;
            }

            internal static async Task<FailPoint> Start(MongoClient client, string name, int? times, BsonDocument data, int skip = 0)
            {
                var admin = client.GetDatabase("admin");
                var result = await admin.RunCommandAsync<BsonDocument>(new BsonDocument
                {
                    { "configureFailPoint", name },
                    { "mode", times.HasValue ? new BsonDocument("times", times.Value) : skip > 0 ? new BsonDocument("skip", skip) : "alwaysOn" },
                    { "data", data }
                });
                return new FailPoint(admin, name, result["count"].ToInt64());
            }

            public Task WaitUntilHit()
            {
                return admin.RunCommandAsync<BsonDocument>(new BsonDocument { { "waitForFailPoint", name }, { "timesEntered", enteredBefore + 1 }, { "maxTimeMS", 30_000 } });
            }

            public async ValueTask DisposeAsync()
            {
                await admin.RunCommandAsync<BsonDocument>(new BsonDocument { { "configureFailPoint", name }, { "mode", "off" } });
            }
        }
    }
}
