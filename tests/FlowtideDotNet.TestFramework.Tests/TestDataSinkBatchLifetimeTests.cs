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
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using FlowtideDotNet.TestFramework.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.TestFramework.Tests
{
    /// <summary>
    /// A test reads the rows of the sink on its own thread, while the stream goes on and publishes new ones.
    /// </summary>
    public class TestDataSinkBatchLifetimeTests
    {
        private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(30);

        // Holds the one who reads the row count, until released
        private sealed class HeldColumn() : Column(GlobalMemoryManager.Instance), IColumn
        {
            public readonly ManualResetEventSlim CountEntered = new();
            public readonly ManualResetEventSlim ReleaseCount = new();

            int IColumn.Count
            {
                get
                {
                    CountEntered.Set();
                    Assert.True(ReleaseCount.Wait(WaitLimit), "The read was not released");
                    return Count;
                }
            }
        }

        // Runs the sink on its own, so a test decides when a watermark and a checkpoint come
        private sealed class SinkHandler(IStateManagerClient stateClient) : IVertexHandler, IOperatorMemoryManager
        {
            private readonly StreamMetrics _metrics = new("sinkbatchlifetime");
            private long _bytesInUse;

            public long BytesInUse => Interlocked.Read(ref _bytesInUse);
            public string OperatorId => "1";
            public string StreamName => "sinkbatchlifetime";
            public IMeter Metrics => _metrics.GetOrCreateVertexMeter("1", () => "sink");
            public IStateManagerClient StateClient => stateClient;
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => this;

            public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
            public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;

            public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref _bytesInUse, size);
            public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref _bytesInUse, -size);
        }

        private sealed class SteppedSink(Action<EventBatchData> onDataChange) : TestDataSinkImpl(WriteOneColumn, new ExecutionDataflowBlockOptions(), onDataChange)
        {
            public Task Receive(StreamEventBatch rows) => OnRecieve(rows, 0);
            public Task Watermark() => OnWatermark(new Watermark("input", new LongWatermarkValue(1)));
            public Task Checkpoint() => OnCheckpoint(0);
        }

        private static readonly WriteRelation WriteOneColumn = new()
        {
            Input = new ReadRelation { NamedTable = new NamedTable { Names = ["input"] }, BaseSchema = new NamedStruct { Names = ["value"] } },
            TableSchema = new NamedStruct { Names = ["value"] },
            NamedObject = new NamedTable { Names = ["output"] }
        };

        private static EventBatchData Batch(long value, Column? column = null)
        {
            column ??= new Column(GlobalMemoryManager.Instance);
            column.Add(new Int64Value(value));
            return new EventBatchData([column]);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task RowsATestHoldsSurviveTheNextPublish(bool fromWaitForUpdate)
        {
            var source = TestDataTable.Create(new TestDataSourceEmitTests.Event { Id = 1, Owner = "a" });
            var sink = new TestDataSink();

            await TestDataSourceEmitTests.RunAsync("INSERT INTO output SELECT Id, Owner FROM input", source, sink, async monitor =>
            {
                using var limit = new CancellationTokenSource(WaitLimit);
                await monitor.WaitForCheckpoint(limit.Token);
                var rows = fromWaitForUpdate ? await sink.WaitForUpdate(limit.Token) : sink.CurrentData;

                source.AddRows(new TestDataSourceEmitTests.Event { Id = 2, Owner = "b" });
                while (!sink.IsCurrentDataEqual(new[] { new { Id = 1L, Owner = "a" }, new { Id = 2L, Owner = "b" } }))
                {
                    await monitor.WaitForCheckpoint(limit.Token);
                }

                Assert.NotNull(rows);
                Assert.Single(rows);
                Assert.Equal("a", rows.Columns[1].GetValueAt(0, default).AsString.ToString());
                GC.KeepAlive(rows);
            });
        }

        [Theory]
        [InlineData(1, true)]
        [InlineData(9, false)]
        public async Task APublishWaitsForACompareOfTheLastRows(long expected, bool equal)
        {
            var sink = new TestDataSink();
            var column = new HeldColumn();
            var compared = Batch(1, column);
            var next = Batch(2);
            sink.OnDataUpdate(compared);
            var compare = Task.Run(() => sink.IsCurrentDataEqual(new[] { new { Value = expected } }));
            var publisher = new Thread(() => sink.OnDataUpdate(next)) { IsBackground = true };
            try
            {
                Assert.True(column.CountEntered.Wait(WaitLimit), "The compare did not read the rows");
                publisher.Start();
                Assert.True(SpinWait.SpinUntil(() => (publisher.ThreadState & (ThreadState.WaitSleepJoin | ThreadState.Stopped)) != 0, WaitLimit), "The publish neither waited nor ended");
                Assert.True(publisher.IsAlive, "The publish did not wait for the compare");
                Assert.NotNull(compared.Columns[0]);
            }
            finally
            {
                column.ReleaseCount.Set();
            }

            Assert.Equal(equal, await compare.WaitAsync(WaitLimit));
            Assert.True(publisher.Join(WaitLimit), "The publish did not end");
            Assert.Null(compared.Columns[0]);
            Assert.True(sink.IsCurrentDataEqual(new[] { new { Value = 2L } }));
        }

        [Fact]
        public async Task RowsFromAPendingWaitSurviveTheNextPublish()
        {
            var sink = new TestDataSink();
            var wait = sink.WaitForUpdate();
            Assert.False(wait.IsCompleted);

            sink.OnDataUpdate(Batch(1));
            var rows = await wait.WaitAsync(WaitLimit);
            sink.OnDataUpdate(Batch(2));

            Assert.Single(rows);
        }

        [Fact]
        public async Task APendingWaitEndsWhenItIsCancelledOrTheStreamFails()
        {
            var sink = new TestDataSink();
            using var cancel = new CancellationTokenSource();
            var cancelled = sink.WaitForUpdate(cancel.Token);
            var failed = sink.WaitForUpdate();

            cancel.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelled.WaitAsync(WaitLimit));
            sink.OnError(new InvalidOperationException("failed"));
            await Assert.ThrowsAsync<InvalidOperationException>(() => failed.WaitAsync(WaitLimit));
        }

        [Fact]
        public async Task RowsOfACheckpointWithoutAWatermarkAreNotPublishedButDisposed()
        {
            using var stateManager = new StateManagerSync<StreamState>(new StateManagerOptions(), NullLoggerFactory.Instance, new Meter("sinkbatchlifetime"), "sinkbatchlifetime", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            var handler = new SinkHandler(stateManager.GetOrCreateClient("1"));
            var published = new List<EventBatchData>();
            var sink = new SteppedSink(published.Add);
            sink.Setup("sinkbatchlifetime", "1");
            sink.CreateBlock();
            await sink.Initialize("1", 0, 0, handler, null);

            await sink.Receive(new StreamEventBatch(new EventBatchWeighted(
                new PrimitiveList<int>(GlobalMemoryManager.Instance) { 1 }, new PrimitiveList<uint>(GlobalMemoryManager.Instance) { 0 }, Batch(1))));
            await sink.Watermark();
            await sink.Checkpoint();
            var rows = Assert.Single(published);
            await sink.Checkpoint();

            var bytesInUse = handler.BytesInUse;
            await sink.Checkpoint();

            Assert.Equal(bytesInUse, handler.BytesInUse);
            Assert.Single(published);
            Assert.Single(rows);
        }

        [Fact]
        public async Task OnlyRowsATestWasGivenAreLeftToTheGarbageCollector()
        {
            var sink = new TestDataSink();
            var compared = Batch(1);
            var current = Batch(2);
            var waitedFor = Batch(3);
            var unread = Batch(4);

            sink.OnDataUpdate(compared);
            Assert.True(sink.IsCurrentDataEqual(new[] { new { Value = 1L } }));
            sink.OnDataUpdate(current);
            Assert.Null(compared.Columns[0]);

            Assert.Same(current, sink.CurrentData);
            sink.OnDataUpdate(waitedFor);
            Assert.Single(current);

            Assert.Same(waitedFor, await sink.WaitForUpdate().WaitAsync(WaitLimit));
            sink.OnDataUpdate(unread);
            Assert.Single(waitedFor);

            sink.OnDataUpdate(Batch(5));
            Assert.Null(unread.Columns[0]);
        }
    }
}
