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
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using System.Collections.Immutable;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class IngressOutputWatermarkTests
    {
        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => throw new NotImplementedException();
            public IMeter Metrics => throw new NotImplementedException();
            public IStateManagerClient StateClient => throw new NotImplementedException();
            public ILoggerFactory LoggerFactory => throw new NotImplementedException();
            public IOperatorMemoryManager MemoryManager => throw new NotImplementedException();
            public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) => throw new NotImplementedException();
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => throw new NotImplementedException();
            public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => throw new NotImplementedException();
        }

        private readonly BufferBlock<IStreamEvent> _received = new BufferBlock<IStreamEvent>();

        private sealed class UncomparableValue : AbstractWatermarkValue
        {
            public override int TypeId => 1000;

            public override int Compare(AbstractWatermarkValue? other) => throw new InvalidOperationException("Not comparable");
        }

        private readonly SemaphoreSlim _checkpointLock = new SemaphoreSlim(0, 1);

        private IngressOutput<string> CreateOutput()
        {
            return new IngressOutput<string>(new IngressState<string>
            {
                _checkpointLock = _checkpointLock,
                _tokenSource = new CancellationTokenSource(),
                _vertexHandler = new StubVertexHandler()
            }, _received);
        }

        private IngressOutput<string> CreateLaterRun(IngressOutput<string> earlierRun)
        {
            var output = CreateOutput();
            output.RestoreSentWatermarks(earlierRun.GetSentWatermarks());
            return output;
        }

        private static Watermark Create(params (string Name, long Value, long BatchId)[] values)
        {
            return new Watermark(values.ToImmutableDictionary(x => x.Name, x => (AbstractWatermarkValue)new LongWatermarkValue(x.Value) { BatchID = x.BatchId }));
        }

        private string[] ReceivedWatermarks()
        {
            Assert.True(_received.TryReceiveAll(out var events));
            return events.OfType<Watermark>()
                .Select(x => string.Join(" ", x.Watermarks.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key}:{((LongWatermarkValue)kv.Value).Value}#{kv.Value.BatchID}")))
                .ToArray();
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task SameValueAfterDataGetsNextBatchId(bool inCheckpointLock)
        {
            using var output = CreateOutput();
            if (!inCheckpointLock)
            {
                output.ExitCheckpointLock();
            }

            for (int i = 0; i < 3; i++)
            {
                await output.SendAsync("data");
                await output.SendWatermark(Create(("a", 5, 0)));
            }
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 6, 0)));

            Assert.Equal(["a:5#0", "a:5#1", "a:5#2", "a:6#0"], ReceivedWatermarks());
        }

        [Fact]
        public async Task SameValueWithoutDataStaysEqual()
        {
            using var output = CreateOutput();

            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0)));
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0)));
            await output.SendWatermark(Create(("a", 5, 0)));

            Assert.Equal(["a:5#0", "a:5#1", "a:5#1"], ReceivedWatermarks());
        }

        [Fact]
        public async Task OneAdvancedValueKeepsBatchIdOfTheOthers()
        {
            using var output = CreateOutput();

            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0), ("b", 7, 0)));
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0), ("b", 7, 0)));
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0), ("b", 8, 0)));

            Assert.Equal(["a:5#0 b:7#0", "a:5#1 b:7#1", "a:5#1 b:8#0"], ReceivedWatermarks());
        }

        [Fact]
        public async Task ValueLeftOutOfAWatermarkKeepsItsBatchId()
        {
            using var output = CreateOutput();

            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0), ("b", 7, 0)));
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0), ("b", 7, 0)));
            await output.SendAsync("data");
            await output.SendWatermark(Create(("b", 8, 0)));
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0)));

            Assert.Equal(["a:5#0 b:7#0", "a:5#1 b:7#1", "b:8#0", "a:5#2"], ReceivedWatermarks());
        }

        [Fact]
        public async Task MissingValueDoesNotStopTheNumbering()
        {
            using var output = CreateOutput();
            var watermark = new Watermark(Create(("a", 5, 0)).Watermarks.Add("b", null!));

            await output.SendAsync("data");
            await output.SendWatermark(watermark);
            await output.SendAsync("data");
            await output.SendWatermark(watermark);

            Assert.True(_received.TryReceiveAll(out var events));
            Assert.Equal([0L, 1L], events.OfType<Watermark>().Select(x => x.Watermarks["a"].BatchID));
            Assert.All(events.OfType<Watermark>(), x => Assert.Null(x.Watermarks["b"]));
        }

        [Fact]
        public async Task EmptyWatermarkDoesNotCoverTheDataBeforeIt()
        {
            using var output = CreateOutput();

            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0)));
            await output.SendAsync("data");
            await output.SendWatermark(Create());
            await output.SendWatermark(Create(("a", 5, 0)));

            Assert.Equal(["a:5#0", "", "a:5#1"], ReceivedWatermarks());
        }

        [Fact]
        public async Task ChangedWatermarkIsSentAsItIs()
        {
            using var output = CreateOutput();
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0), ("b", 7, 0)));
            var changed = Create(("a", 6, 0), ("b", 8, 0));

            await output.SendAsync("data");
            await output.SendWatermark(changed);

            Assert.True(_received.TryReceiveAll(out var events));
            Assert.Same(changed, events[^1]);
        }

        [Fact]
        public async Task NumberedWatermarkIsACopyWithTheSameStartTimeAndSource()
        {
            using var output = CreateOutput();
            var startTime = new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.Zero);
            var watermark = new Watermark("a", LongWatermarkValue.Create(5), startTime);

            await output.SendWatermark(watermark);
            await output.SendAsync("data");
            await output.SendWatermark(watermark);

            Assert.True(_received.TryReceiveAll(out var events));
            var numbered = Assert.IsType<Watermark>(events[^1]);
            Assert.Equal(1, numbered.Watermarks["a"].BatchID);
            Assert.Equal(startTime, numbered.StartTime);
            Assert.Equal("op", numbered.SourceOperatorId);
            Assert.Equal(0, watermark.Watermarks["a"].BatchID);
        }

        /// <summary>
        /// Operators in another substream keep the watermarks of the earlier run.
        /// </summary>
        [Fact]
        public async Task RepeatedValueInALaterRunIsAboveTheEarlierRun()
        {
            var output = CreateOutput();
            for (int run = 0; run < 3; run++)
            {
                for (int batch = 0; batch < 2; batch++)
                {
                    await output.SendAsync("data");
                    await output.SendWatermark(Create(("a", 5, 0)));
                }
                output.Dispose();
                output = CreateLaterRun(output);
            }

            Assert.Equal(["a:5#0", "a:5#1", "a:5#2", "a:5#3", "a:5#4", "a:5#5"], ReceivedWatermarks());
        }

        [Fact]
        public async Task NameNotSentInARunKeepsItsSavedBatchId()
        {
            using var first = CreateOutput();
            await first.SendWatermark(Create(("a", 5, 3), ("b", 7, 0)));
            using var second = CreateLaterRun(first);
            await second.SendWatermark(Create(("b", 7, 0)));
            using var third = CreateLaterRun(second);

            await third.SendAsync("data");
            await third.SendWatermark(Create(("a", 5, 0)));

            Assert.Equal(["a:5#3 b:7#0", "b:7#0", "a:5#4"], ReceivedWatermarks());
        }

        [Fact]
        public async Task BatchIdsOfTheSourceStillAdvanceInALaterRun()
        {
            using var firstRun = CreateOutput();
            await firstRun.SendWatermark(Create(("a", 5, 0)));
            await firstRun.SendAsync("data");
            await firstRun.SendWatermark(Create(("a", 5, 2)));
            using var output = CreateLaterRun(firstRun);

            foreach (var batchId in new[] { 0, 1, 2 })
            {
                await output.SendAsync("data");
                await output.SendWatermark(Create(("a", 5, batchId)));
            }
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 6, 0)));

            Assert.Equal(["a:5#0", "a:5#2", "a:5#3", "a:5#4", "a:5#5", "a:6#0"], ReceivedWatermarks());
        }

        [Fact]
        public async Task ValueWithoutASerializerIsNotSaved()
        {
            using var first = CreateOutput();
            await first.SendWatermark(new Watermark(Create(("a", 5, 3)).Watermarks.Add("b", new UncomparableValue())));

            var saved = Assert.Single(first.GetSentWatermarks().Values);

            Assert.Equal("a", saved.Key);
            Assert.Equal(3, saved.Value.BatchId);
        }

        [Fact]
        public async Task BatchWithoutRowsGetsNextBatchId()
        {
            using var output = CreateOutput();

            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0)));
            output.MarkBatch();
            await output.SendWatermark(Create(("a", 5, 0)));

            Assert.Equal(["a:5#0", "a:5#1"], ReceivedWatermarks());
        }

        [Fact]
        public async Task SkippedWatermarkIsCounted()
        {
            using var output = CreateOutput();

            await output.SendAsync("data");
            output.SkipWatermark(Create(("a", 5, 0)));
            await output.SendAsync("data");
            var skipped = output.SkipWatermark(Create(("a", 5, 0)));
            await output.SendWatermark(skipped);
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0)));

            Assert.Equal(["a:5#1", "a:5#2"], ReceivedWatermarks());
        }

        [Fact]
        public async Task PausedWatermarkIsNumberedOnceWhenResumed()
        {
            using var output = CreateOutput();
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0)));
            await output.SendAsync("data");

            output.Pause();
            var paused = output.SendWatermark(Create(("a", 5, 0)));
            Assert.False(paused.IsCompleted);
            output.Resume();
            await paused;
            await output.SendAsync("data");
            await output.SendWatermark(Create(("a", 5, 0)));

            Assert.Equal(["a:5#0", "a:5#1", "a:5#2"], ReceivedWatermarks());
        }

        [Fact]
        public async Task CheckpointLockIsReleasedWhenAWatermarkFails()
        {
            using var output = CreateOutput();
            output.ExitCheckpointLock();
            await output.SendWatermark(new Watermark("a", new UncomparableValue()));

            await Assert.ThrowsAsync<InvalidOperationException>(() => output.SendWatermark(new Watermark("a", new UncomparableValue())));

            Assert.Equal(1, _checkpointLock.CurrentCount);
        }

        [Theory]
        [InlineData(true, false)]
        [InlineData(true, true)]
        [InlineData(false, false)]
        [InlineData(false, true)]
        public async Task ForwardedWatermarkIsNotNumbered(bool inCheckpointLock, bool paused)
        {
            using var output = CreateOutput();
            if (!inCheckpointLock)
            {
                output.ExitCheckpointLock();
            }

            await output.SendAsync("data");
            await output.ForwardWatermark(Create(("a", 5, 3)));
            await output.SendAsync("data");
            if (paused)
            {
                output.Pause();
            }
            var second = output.ForwardWatermark(Create(("a", 5, 3)));
            Assert.Equal(paused, !second.IsCompleted);
            output.Resume();
            await second;

            Assert.Equal(["a:5#3", "a:5#3"], ReceivedWatermarks());
        }
    }
}
