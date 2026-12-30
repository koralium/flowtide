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
using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Cluster.Orleans.Interfaces;
using FlowtideDotNet.Cluster.Orleans.Internal;
using FlowtideDotNet.Cluster.Orleans.Messages;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Cluster.Orleans.Tests
{
    public class PullExchangeReadWatermarkTests
    {
        public class FakeProxy : DispatchProxy
        {
            public Func<MethodInfo, object?>? Call { get; set; }

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args) => Call!(targetMethod!);
        }

        private static T Fake<T>(Func<MethodInfo, object?> call) where T : class
        {
            var proxy = DispatchProxy.Create<T, FakeProxy>();
            ((FakeProxy)(object)proxy).Call = call;
            return proxy;
        }

        private static StreamMessage<StreamEventBatch> Data()
        {
            var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance) { 1 };
            var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance) { 0 };
            var column = Column.Create(GlobalMemoryManager.Instance);
            column.Add(new Int64Value(1));
            return new StreamMessage<StreamEventBatch>(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData([column]))), 1);
        }

        private static Watermark SourceWatermark(long batchId)
        {
            return new Watermark("source", new LongWatermarkValue(5) { BatchID = batchId });
        }

        /// <summary>
        /// The same watermark can also reach a join over a path without this read.
        /// </summary>
        [Fact]
        public async Task WatermarkFromAnotherSubstreamKeepsItsBatchId()
        {
            var events = new List<IStreamEvent> { Data(), SourceWatermark(3), Data(), SourceWatermark(3), Data(), SourceWatermark(4) };
            var grain = Fake<ISubStreamGrain>(method =>
            {
                Assert.Equal(nameof(ISubStreamGrain.GetEventsAsync), method.Name);
                return Task.FromResult(new GetEventsResponse(1, Interlocked.Exchange(ref events, []), false));
            });
            var reader = new PullExchangeReadOperator("stream", new PullExchangeReferenceRelation { SubStreamName = "b", ExchangeTargetId = 1 }, Fake<IGrainFactory>(_ => grain), new DataflowBlockOptions());
            var received = new BufferBlock<IStreamEvent>();
            reader.LinkTo(received, new DataflowLinkOptions());
            reader.Setup("stream", "1");
            reader.CreateBlock();
            reader.Link();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions { PersistentStorage = storage }, NullLoggerFactory.Instance, new Meter("stream"), "stream", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            var handler = new VertexHandler(
                "stream",
                "1",
                (time, version) => { },
                (p1, p2, t) => Task.CompletedTask,
                new StreamMetrics("stream").GetOrCreateVertexMeter("1", () => ""),
                stateManager.GetOrCreateClient("1"),
                new LoggerFactory(),
                null!,
                (exception, version) => Task.CompletedTask);
            await reader.Initialize("1", 0, 0, handler, null);
            try
            {
                reader.DoLockingEvent(new InitWatermarksEvent());

                var batchIds = new List<long>();
                while (batchIds.Count < 3)
                {
                    var ev = await received.ReceiveAsync(TimeSpan.FromSeconds(30));
                    if (ev is Watermark watermark)
                    {
                        batchIds.Add(watermark.Watermarks["source"].BatchID);
                    }
                    else if (ev is StreamMessage<StreamEventBatch> message)
                    {
                        message.Data.Return();
                    }
                }
                Assert.Equal([3L, 3L, 4L], batchIds);
            }
            finally
            {
                reader.Complete();
                try { await reader.Completion.WaitAsync(TimeSpan.FromSeconds(10)); }
                catch (OperationCanceledException) { }
                await reader.DisposeAsync();
            }
        }
    }
}
