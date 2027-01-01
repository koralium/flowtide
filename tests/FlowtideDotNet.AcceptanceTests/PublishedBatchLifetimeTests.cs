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
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.AcceptanceTests
{
    /// <summary>
    /// A test reads the rows of the sink on its own thread, while the stream goes on and publishes new ones.
    /// </summary>
    public class PublishedBatchLifetimeTests
    {
        private static readonly TimeSpan WaitLimit = TimeSpan.FromSeconds(30);
        private const string Sql = "INSERT INTO output SELECT userkey, firstName FROM users";

        private sealed class HeldPublishTestStream(string testName) : FlowtideTestStream(testName)
        {
            private int _publishCount;
            public readonly TaskCompletionSource SecondPublishEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource ReleaseSecondPublish = new(TaskCreationOptions.RunContinuationsAsynchronously);

            protected override void OnDataUpdate(EventBatchData actualData)
            {
                if (Interlocked.Increment(ref _publishCount) == 2)
                {
                    SecondPublishEntered.TrySetResult();
                    ReleaseSecondPublish.Task.Wait(WaitLimit);
                }
                base.OnDataUpdate(actualData);
            }

            public void PublishNow(EventBatchData data) => base.OnDataUpdate(data);

            public async Task WaitForSecondPublish()
            {
                var watch = Stopwatch.StartNew();
                while (!SecondPublishEntered.Task.IsCompleted)
                {
                    Assert.True(watch.Elapsed < WaitLimit, "The second publish was not reached");
                    await SchedulerTick();
                    await Task.Delay(10);
                }
            }
        }

        private sealed class PublicationStream(string testName) : FlowtideTestStream(testName)
        {
            public void Publish(EventBatchData data) => OnDataUpdate(data);
        }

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

        private sealed class SteppedSink(Action<EventBatchData> onDataChange) : MockDataSink(WriteOneColumn, new ExecutionDataflowBlockOptions(), onDataChange, 0, _ => { })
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

        [Fact]
        public async Task RowsATestHoldsSurviveTheNextPublish()
        {
            await using var stream = new FlowtideTestStream("PublishedBatchLifetime/held");
            stream.AddUser(new User { UserKey = 1, FirstName = "Alice" });
            await stream.StartStream(Sql);
            await stream.WaitForCurrentData();
            var rows = stream.GetActualRowsAsVectors();

            stream.AddUser(new User { UserKey = 2, FirstName = "Bob" });
            await stream.WaitForCurrentData();

            Assert.Equal(2, stream.GetActualRowsAsVectors().Count);
            Assert.Single(rows);
            Assert.Equal("Alice", rows.Columns[1].GetValueAt(0, default).AsString.ToString());
            GC.KeepAlive(rows);
        }

        [Fact]
        public async Task TheLastRowsCanBeAssertedWhileTheNextAreBeingPublished()
        {
            await using var stream = new HeldPublishTestStream("PublishedBatchLifetime/publishing");
            try
            {
                stream.AddUser(new User { UserKey = 1, FirstName = "Alice" });
                await stream.StartStream(Sql);
                await stream.WaitForCurrentData();

                stream.AddUser(new User { UserKey = 2, FirstName = "Bob" });
                await stream.WaitForSecondPublish();

                stream.AssertCurrentDataEqual(new[] { new { UserKey = 1, FirstName = "Alice" } });
            }
            finally
            {
                stream.ReleaseSecondPublish.TrySetResult();
            }
        }

        [Theory]
        [InlineData(1, true)]
        [InlineData(9, false)]
        public async Task APublishWaitsForAnAssertOfTheLastRows(long expected, bool equal)
        {
            await using var stream = new PublicationStream("PublishedBatchLifetime/asserting");
            var column = new HeldColumn();
            var asserted = Batch(1, column);
            var next = Batch(2);
            stream.Publish(asserted);
            var assert = Task.Run(() => Record.Exception(() => stream.AssertCurrentDataEqual(new[] { new { Value = expected } })));
            var publisher = new Thread(() => stream.Publish(next)) { IsBackground = true };
            try
            {
                Assert.True(column.CountEntered.Wait(WaitLimit), "The assert did not read the rows");
                publisher.Start();
                Assert.True(SpinWait.SpinUntil(() => (publisher.ThreadState & (System.Threading.ThreadState.WaitSleepJoin | System.Threading.ThreadState.Stopped)) != 0, WaitLimit), "The publish neither waited nor ended");
                Assert.True(publisher.IsAlive, "The publish did not wait for the assert");
                Assert.NotNull(asserted.Columns[0]);
            }
            finally
            {
                column.ReleaseCount.Set();
            }

            Assert.Equal(equal, await assert.WaitAsync(WaitLimit) is null);
            Assert.True(publisher.Join(WaitLimit), "The publish did not end");
            Assert.Null(asserted.Columns[0]);
            stream.AssertCurrentDataEqual(new[] { new { Value = 2L } });
        }

        [Fact]
        public async Task TheStreamStopsWhenAPublishWaitsForAnAssert()
        {
            await using var stream = new HeldPublishTestStream("PublishedBatchLifetime/stopping");
            var column = new HeldColumn();
            try
            {
                stream.AddUser(new User { UserKey = 1, FirstName = "Alice" });
                await stream.StartStream(Sql);
                await stream.WaitForCurrentData();
                var rows = stream.GetActualRowsAsVectors();
                stream.AddUser(new User { UserKey = 2, FirstName = "Bob" });
                await stream.WaitForSecondPublish();

                stream.PublishNow(Batch(1, column));
                var assert = Task.Run(() => stream.AssertCurrentDataEqual(new[] { new { Value = 1L } }));
                Assert.True(column.CountEntered.Wait(WaitLimit), "The assert did not read the rows");
                stream.ReleaseSecondPublish.TrySetResult();
                var stop = stream.StopStream();
                column.ReleaseCount.Set();

                await assert.WaitAsync(WaitLimit);
                await stop.WaitAsync(WaitLimit);
                Assert.Equal("Alice", rows.Columns[1].GetValueAt(0, default).AsString.ToString());
                GC.KeepAlive(rows);
            }
            finally
            {
                stream.ReleaseSecondPublish.TrySetResult();
                column.ReleaseCount.Set();
            }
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
        public async Task OnlyRowsATestHasReadAreLeftToTheGarbageCollector()
        {
            await using var stream = new PublicationStream("PublishedBatchLifetime/freed");
            var asserted = Batch(1);
            var read = Batch(2);

            stream.Publish(asserted);
            stream.AssertCurrentDataEqual(new[] { new { Value = 1L } });
            stream.Publish(read);
            Assert.Null(asserted.Columns[0]);

            Assert.Same(read, stream.GetActualRowsAsVectors());
            var unread = Batch(3);
            stream.Publish(unread);
            Assert.Single(read);

            stream.Publish(Batch(4));
            Assert.Null(unread.Columns[0]);
        }
    }
}
