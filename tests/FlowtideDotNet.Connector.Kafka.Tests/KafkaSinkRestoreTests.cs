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

using Confluent.Kafka;
using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Connector.Kafka.Tests
{
    public sealed class KafkaSinkRestoreTests
    {
        private sealed class TestVertexHandler(
            string streamName,
            string operatorId,
            IStateManagerClient stateClient,
            IOperatorMemoryManager memoryManager,
            IMeter metrics) : IVertexHandler
        {
            public string OperatorId => operatorId;
            public string StreamName => streamName;
            public IMeter Metrics => metrics;
            public IStateManagerClient StateClient => stateClient;
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => memoryManager;
            public void ScheduleCheckpoint(TimeSpan time, long? providedCheckpointToken) { }
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
            public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
        }

        private static async IAsyncEnumerable<ColumnWriteOperation> SingleUpsertRow(EventBatchData batch)
        {
            yield return new ColumnWriteOperation { EventBatchData = batch, Index = 0, IsDeleted = false };
            await Task.CompletedTask;
        }

        [Fact]
        public async Task UploadChanges_AfterCheckpointRestoreWithFetchExistingData_DoesNotThrowUninitializedComparer()
        {
            var writeRelation = new WriteRelation
            {
                NamedObject = new NamedTable { Names = ["test_topic"] },
                TableSchema = new NamedStruct
                {
                    Names = ["_key", "val"],
                    Struct = new Struct { Types = [new StringType(), new StringType()] }
                },
                Input = new ReadRelation
                {
                    NamedTable = new NamedTable { Names = ["src"] },
                    BaseSchema = new NamedStruct
                    {
                        Names = ["_key", "val"],
                        Struct = new Struct { Types = [new StringType(), new StringType()] }
                    }
                }
            };

            var captured = new List<KeyValuePair<byte[], byte[]?>>();
            var options = new FlowtideKafkaSinkOptions
            {
                ProducerConfig = new ProducerConfig { BootstrapServers = "localhost:9092" },
                KeySerializer = new FlowtideKafkaStringKeySerializer(),
                ValueSerializer = new FlowtideKafkaUpsertJsonSerializer(),
                FetchExistingConfig = new ConsumerConfig { BootstrapServers = "localhost:9092", GroupId = "restore_test" },
                FetchExistingKeyDeserializer = new FlowtidekafkaStringKeyDeserializer(),
                FetchExistingValueDeserializer = new FlowtideKafkaUpsertJsonDeserializer(),
                EventProcessor = events =>
                {
                    captured.AddRange(events);
                    events.Clear();
                    return Task.CompletedTask;
                }
            };

            var connectorManager = new ConnectorManager();
            connectorManager.AddKafkaSink("*", options);
            var sink = connectorManager.GetSinkFactory(writeRelation)
                .CreateSink(writeRelation, null!, new ExecutionDataflowBlockOptions());

            using var memory = new StreamMemoryManager("kafka_sink_restore_test");
            using var provider = new MemoryFileProvider();
            using var meter = new Meter("kafka_sink_restore_test");
            using var streamMetrics = new StreamMetrics("stream");
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider });
            using var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64 },
                NullLoggerFactory.Instance,
                meter,
                "kafka_sink_restore_test",
                memory);

            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("kafka_sink");

            // Simulate state persisted after initial data has already been sent.
            var initialSent = await client.GetOrCreateObjectStateAsync<bool>("initialDataSent");
            initialSent.Value = true;
            await initialSent.Commit();
            await manager.CheckpointAsync();

            var allocator = memory.CreateOperatorMemoryManager("kafka_sink");
            var handler = new TestVertexHandler("stream", "kafka_sink", client, allocator, streamMetrics.GetOrCreateVertexMeter("kafka_sink", () => "Kafka Sink"));
            sink.Setup("stream", "kafka_sink");
            sink.CreateBlock();
            await sink.Initialize("kafka_sink", 1, 1, handler, null);

            var keyCol = Column.Create(allocator);
            keyCol.Add(new StringValue("k1"));
            var valCol = Column.Create(allocator);
            valCol.Add(new StringValue("v1"));
            using var batch = new EventBatchData([keyCol, valCol]);

            var uploadChanges = sink.GetType().GetMethod("UploadChanges", BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(uploadChanges);

            var task = (Task)uploadChanges!.Invoke(sink, [SingleUpsertRow(batch), new Watermark("test_topic", LongWatermarkValue.Create(2)), false, CancellationToken.None])!;
            await task;

            Assert.Single(captured);
        }
    }
}
