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
using FlowtideDotNet.Core;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using MongoDB.Bson;
using MongoDB.Driver;

namespace FlowtideDotNet.Connector.MongoDB.Tests
{
    internal class MongoDBTestStream : FlowtideTestStream
    {
        private readonly MongoDBFixture mongoDBFixture;
        private readonly string databaseName;
        private readonly string collection;
        private readonly List<string> primaryKeys;
        private readonly Action<BsonDocument>? transform;
        private readonly Func<IMongoCollection<BsonDocument>, Task>? onInitialDataSent;
        private readonly bool addSink;
        private readonly bool addSource;
        private readonly bool disableOperationTime;
        private readonly KeepAliveMemoryFileProvider? stateFiles;
        private readonly TimeSpan fullReloadInterval;
        private readonly bool enableFullReload;
        private readonly string? connectionString;

        public MongoDBTestStream(MongoDBFixture mongoDBFixture,
            string databaseName,
            string collection,
            List<string> primaryKeys,
            string testName,
            Action<BsonDocument>? transform = null,
            Func<IMongoCollection<BsonDocument>, Task>? onInitialDataSent = null,
            bool addSink = false,
            bool addSource = false,
            bool disableOperationTime = false,
            KeepAliveMemoryFileProvider? stateFiles = null,
            TimeSpan? fullReloadInterval = null,
            bool enableFullReload = true,
            string? connectionString = null) : base(testName)
        {
            this.mongoDBFixture = mongoDBFixture;
            this.databaseName = databaseName;
            this.collection = collection;
            this.primaryKeys = primaryKeys;
            this.transform = transform;
            this.onInitialDataSent = onInitialDataSent;
            this.addSink = addSink;
            this.addSource = addSource;
            this.disableOperationTime = disableOperationTime;
            this.stateFiles = stateFiles;
            this.fullReloadInterval = fullReloadInterval ?? TimeSpan.FromMilliseconds(50);
            this.enableFullReload = enableFullReload;
            this.connectionString = connectionString;
        }

        protected override IPersistentStorage CreatePersistentStorage(string testName, bool ignoreSameDataCheck)
        {
            return stateFiles != null
                ? new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = stateFiles })
                : base.CreatePersistentStorage(testName, ignoreSameDataCheck);
        }

        protected override void AddReadResolvers(IConnectorManager connectorManger)
        {
            if (addSource)
            {
                connectorManger.AddMongoDbSource(new FlowtideMongoDbSourceOptions()
                {
                    ConnectionString = connectionString ?? mongoDBFixture.GetConnectionString(),
                    DisableOperationTime = disableOperationTime,
                    EnableFullReloadForNonReplicaSets = enableFullReload,
                    FullReloadIntervalForNonReplicaSets = fullReloadInterval
                });
            }
            else
            {
                base.AddReadResolvers(connectorManger);
            }
        }

        protected override void AddWriteResolvers(IConnectorManager factory)
        {
            if (addSink)
            {
                factory.AddMongoDbSink("*", new FlowtideMongoDBSinkOptions()
                {
                    Collection = collection,
                    Database = databaseName,
                    ConnectionString = mongoDBFixture.GetConnectionString(),
                    PrimaryKeys = primaryKeys,
                    TransformDocument = transform,
                    OnInitialDataSent = onInitialDataSent
                });
            }
            else
            {
                base.AddWriteResolvers(factory);
            }
        }
    }
}
