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
using FlowtideDotNet.Base.Metrics.Internal;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class VertexOutputBackpressureTests
    {
        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("bp-test"), new TagList(), () => "test");
            public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => null!;
            public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
            public Task FailAndRollback(Exception? exception = null, long? restoreVersion = default) => Task.CompletedTask;
        }

        private sealed class TrackedPayload : IRentable
        {
            public int Id { get; }
            private int _refCount;
            private int _totalRents;
            private int _totalReturns;
            private int _underflow;

            public TrackedPayload(int id)
            {
                Id = id;
            }

            public int RefCount => Volatile.Read(ref _refCount);
            public int TotalRents => Volatile.Read(ref _totalRents);
            public int TotalReturns => Volatile.Read(ref _totalReturns);
            public bool HadUnderflow => Volatile.Read(ref _underflow) != 0;

            public void Rent(int count)
            {
                Interlocked.Add(ref _totalRents, count);
                Interlocked.Add(ref _refCount, count);
            }

            public void Return()
            {
                Interlocked.Increment(ref _totalReturns);
                if (Interlocked.Decrement(ref _refCount) < 0)
                {
                    Interlocked.Exchange(ref _underflow, 1);
                }
            }
        }

        public enum EmitMode
        {
            CheckpointFlush,
            Watermark,
            LockingPrepare,
            Receive,
            Trigger,
            Round
        }

        private sealed class BackpressureUnaryVertex : UnaryVertex<TrackedPayload>
        {
            private readonly int _emitCount;
            public readonly ConcurrentBag<TrackedPayload> Created = new();
            public int EmittedCount;
            public int CheckpointCalls;
            public int EnumeratorDisposed;
            public int? FailAfterEmit;
            public bool ThrowSyncOnReceive;
            public bool UseSingleOnReceive;
            public readonly TaskCompletionSource EnteredReceive = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public int NotifyAtEmit = int.MaxValue;
            public readonly TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public BackpressureUnaryVertex(int boundedCapacity, int emitCount)
                : base(new ExecutionDataflowBlockOptions { BoundedCapacity = boundedCapacity, MaxDegreeOfParallelism = 1 })
            {
                _emitCount = emitCount;
            }

            public override string DisplayName => "bp-unary";

            private async IAsyncEnumerable<TrackedPayload> EmitMany()
            {
                try
                {
                    for (int i = 0; i < _emitCount; i++)
                    {
                        if (FailAfterEmit.HasValue && i == FailAfterEmit.Value)
                        {
                            throw new InvalidOperationException("injected emit failure");
                        }
                        var p = new TrackedPayload(i);
                        Created.Add(p);
                        int count = Interlocked.Increment(ref EmittedCount);
                        if (count == NotifyAtEmit)
                        {
                            ReachedNotify.TrySetResult();
                        }
                        yield return p;
                    }
                    await Task.CompletedTask;
                }
                finally
                {
                    Interlocked.Increment(ref EnumeratorDisposed);
                }
            }

            public override IAsyncEnumerable<TrackedPayload> OnRecieve(TrackedPayload msg, long time)
            {
                EnteredReceive.TrySetResult();
                if (ThrowSyncOnReceive)
                {
                    throw new InvalidOperationException("sync receive failure");
                }
                if (UseSingleOnReceive)
                {
                    var p = new TrackedPayload(msg.Id + 1000);
                    Created.Add(p);
                    int count = Interlocked.Increment(ref EmittedCount);
                    if (count == NotifyAtEmit)
                    {
                        ReachedNotify.TrySetResult();
                    }
                    return new SingleAsyncEnumerable<TrackedPayload>(p);
                }
                return EmitMany();
            }

            protected override IAsyncEnumerable<TrackedPayload> OnCheckpointFlush() => EmitMany();
            protected override IAsyncEnumerable<TrackedPayload> OnWatermark(Watermark watermark) => EmitMany();
            protected override IAsyncEnumerable<TrackedPayload> OnLockingEventPrepare() => EmitMany();
            public override IAsyncEnumerable<TrackedPayload> OnTrigger(string name, object? state) => EmitMany();

            public override Task OnCheckpoint()
            {
                Interlocked.Increment(ref CheckpointCalls);
                return Task.CompletedTask;
            }

            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class BackpressureMultiVertex : MultipleInputVertex<TrackedPayload>
        {
            private readonly int _emitCount;
            public readonly ConcurrentBag<TrackedPayload> Created = new();
            public int EmittedCount;
            public int CheckpointCalls;
            public int EnumeratorDisposed;
            public int NotifyAtEmit = int.MaxValue;
            public readonly TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public BackpressureMultiVertex(int boundedCapacity, int emitCount, int targetCount = 2)
                : base(targetCount, new ExecutionDataflowBlockOptions { BoundedCapacity = boundedCapacity, MaxDegreeOfParallelism = 1 })
            {
                _emitCount = emitCount;
            }

            public override string DisplayName => "bp-multi";

            private async IAsyncEnumerable<TrackedPayload> EmitMany()
            {
                try
                {
                    for (int i = 0; i < _emitCount; i++)
                    {
                        var p = new TrackedPayload(i);
                        Created.Add(p);
                        int count = Interlocked.Increment(ref EmittedCount);
                        if (count == NotifyAtEmit)
                        {
                            ReachedNotify.TrySetResult();
                        }
                        yield return p;
                    }
                    await Task.CompletedTask;
                }
                finally
                {
                    Interlocked.Increment(ref EnumeratorDisposed);
                }
            }

            public override IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time) => EmitMany();
            protected override IAsyncEnumerable<TrackedPayload> OnCheckpointFlush() => EmitMany();
            protected override IAsyncEnumerable<TrackedPayload> OnWatermark(Watermark watermark) => EmitMany();
            protected override IAsyncEnumerable<TrackedPayload> OnLockingEventPrepare() => EmitMany();

            public override Task OnCheckpoint()
            {
                Interlocked.Increment(ref CheckpointCalls);
                return Task.CompletedTask;
            }

            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class BackpressureMultiRoundVertex : MultipleInputRoundVertex<TrackedPayload>
        {
            private readonly int _emitCount;
            private readonly int _maxRound;
            public readonly ConcurrentBag<TrackedPayload> Created = new();
            public int EmittedCount;
            public int CheckpointCalls;
            public int EnumeratorDisposed;
            public int RoundCalls;
            public int NotifyAtEmit = int.MaxValue;
            public readonly TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource EnteredFirst = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource? HoldFirst;

            public BackpressureMultiRoundVertex(int boundedCapacity, int emitCount, int maxRound = 1)
                : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = boundedCapacity, MaxDegreeOfParallelism = 1 })
            {
                _emitCount = emitCount;
                _maxRound = maxRound;
            }

            public override string DisplayName => "bp-multi-round";
            protected override int MaxRoundMessages => _maxRound;

            private async IAsyncEnumerable<TrackedPayload> EmitMany()
            {
                try
                {
                    for (int i = 0; i < _emitCount; i++)
                    {
                        var p = new TrackedPayload(i);
                        Created.Add(p);
                        int count = Interlocked.Increment(ref EmittedCount);
                        if (count == NotifyAtEmit)
                        {
                            ReachedNotify.TrySetResult();
                        }
                        yield return p;
                    }
                    await Task.CompletedTask;
                }
                finally
                {
                    Interlocked.Increment(ref EnumeratorDisposed);
                }
            }

            public override async IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
            {
                if (HoldFirst != null && !EnteredFirst.Task.IsCompleted)
                {
                    EnteredFirst.TrySetResult();
                    await HoldFirst.Task;
                    yield break;
                }
                await foreach (var item in EmitMany())
                {
                    yield return item;
                }
            }

            public override async IAsyncEnumerable<TrackedPayload> OnRecieveRound(IReadOnlyList<RoundMessage<TrackedPayload>> messages, long time)
            {
                Interlocked.Increment(ref RoundCalls);
                await foreach (var item in EmitMany())
                {
                    yield return item;
                }
            }

            protected override IAsyncEnumerable<TrackedPayload> OnCheckpointFlush() => EmitMany();
            protected override IAsyncEnumerable<TrackedPayload> OnWatermark(Watermark watermark) => EmitMany();
            protected override IAsyncEnumerable<TrackedPayload> OnLockingEventPrepare() => EmitMany();

            public override Task OnCheckpoint()
            {
                Interlocked.Increment(ref CheckpointCalls);
                return Task.CompletedTask;
            }

            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private static async Task<BufferBlock<IStreamEvent>> WireBoundedAsync<TVertex>(TVertex vertex, int downstreamCap)
            where TVertex : IStreamVertex, ISourceBlock<IStreamEvent>
        {
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = downstreamCap });
            vertex.Setup("stream", "op");
            // Keep PropagateCompletion off so fault tests can still drain and return already-delivered downstream items.
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);
            return downstream;
        }

        private static async Task WaitUntilAsync(Func<bool> condition, string message)
        {
            var sw = Stopwatch.StartNew();
            while (!condition())
            {
                Assert.True(sw.Elapsed < TimeSpan.FromSeconds(10), message);
                await Task.Delay(5);
            }
        }

        private static void AssertAllReturnedCleanly(IEnumerable<TrackedPayload> payloads)
        {
            foreach (var p in payloads)
            {
                Assert.False(p.HadUnderflow, $"Payload {p.Id} had refcount underflow (rents={p.TotalRents}, returns={p.TotalReturns}).");
                Assert.Equal(0, p.RefCount);
                Assert.Equal(p.TotalRents, p.TotalReturns);
            }
        }

        [Theory]
        [InlineData(EmitMode.CheckpointFlush)]
        [InlineData(EmitMode.Watermark)]
        [InlineData(EmitMode.LockingPrepare)]
        [InlineData(EmitMode.Receive)]
        [InlineData(EmitMode.Trigger)]
        public async Task UnaryVertex_BoundsOutputOnEveryEmitPath_AndResumesWhenDrained(EmitMode mode)
        {
            const int bound = 3;
            const int downstreamCap = 2;
            const int totalEmit = 25;
            // Max in-flight while downstream is full: downstreamCap + bound + 1 item currently suspended in SendSlowAsync.
            int maxAllowedWhileStalled = downstreamCap + bound + 1;

            var vertex = new BackpressureUnaryVertex(bound, totalEmit) { NotifyAtEmit = maxAllowedWhileStalled };
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            TrackedPayload? input = null;
            switch (mode)
            {
                case EmitMode.CheckpointFlush:
                    await vertex.SendAsync(new Checkpoint(0, 1, 1));
                    break;
                case EmitMode.Watermark:
                    await vertex.SendAsync(new Watermark("w", LongWatermarkValue.Create(1)));
                    break;
                case EmitMode.LockingPrepare:
                    await vertex.SendAsync(new LockingEventPrepare(new Checkpoint(0, 1, 1), isInitEvent: true));
                    break;
                case EmitMode.Receive:
                    input = new TrackedPayload(-1);
                    input.Rent(1);
                    await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                    break;
                case EmitMode.Trigger:
                    await vertex.QueueTrigger(new TriggerEvent("t", null));
                    break;
            }

            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            // Give the producer time to verify it truly stays parked under backpressure.
            await Task.Delay(50);
            int emittedWhileStalled = Volatile.Read(ref vertex.EmittedCount);
            Assert.True(emittedWhileStalled <= maxAllowedWhileStalled,
                $"Expected producer to pause at <= {maxAllowedWhileStalled} emitted items, got {emittedWhileStalled}.");

            // Drain all items + trailing control event (if any) and verify exact FIFO ordering.
            for (int i = 0; i < totalEmit; i++)
            {
                var ev = await downstream.ReceiveAsync(TimeSpan.FromSeconds(10));
                var sm = Assert.IsType<StreamMessage<TrackedPayload>>(ev);
                Assert.Equal(i, sm.Data.Id);
                sm.Data.Return();
            }

            if (mode == EmitMode.CheckpointFlush)
            {
                Assert.IsAssignableFrom<ICheckpointEvent>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(1, vertex.CheckpointCalls);
            }
            else if (mode == EmitMode.Watermark)
            {
                Assert.IsType<Watermark>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
            }
            else if (mode == EmitMode.LockingPrepare)
            {
                Assert.IsType<LockingEventPrepare>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
            }

            vertex.Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            if (input != null)
            {
                Assert.Equal(0, input.RefCount);
                Assert.False(input.HadUnderflow);
            }
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Theory]
        [InlineData(EmitMode.CheckpointFlush)]
        [InlineData(EmitMode.Watermark)]
        [InlineData(EmitMode.LockingPrepare)]
        [InlineData(EmitMode.Receive)]
        public async Task MultipleInputVertex_BoundsOutputOnEveryEmitPath_AndResumesWhenDrained(EmitMode mode)
        {
            const int bound = 3;
            const int downstreamCap = 2;
            const int totalEmit = 25;
            int maxAllowedWhileStalled = downstreamCap + bound + 1;

            var vertex = new BackpressureMultiVertex(bound, totalEmit) { NotifyAtEmit = maxAllowedWhileStalled };
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            // Initialize watermarks if testing Watermark path.
            if (mode == EmitMode.Watermark)
            {
                var init = new InitWatermarksEvent(new HashSet<string> { "w" });
                await vertex.Targets[0].SendAsync(init);
                await vertex.Targets[1].SendAsync(init);
                Assert.IsType<InitWatermarksEvent>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
            }

            TrackedPayload? input = null;
            switch (mode)
            {
                case EmitMode.CheckpointFlush:
                    await vertex.Targets[0].SendAsync(new Checkpoint(0, 1, 1));
                    await vertex.Targets[1].SendAsync(new Checkpoint(0, 1, 1));
                    break;
                case EmitMode.Watermark:
                    var wm = new Watermark("w", LongWatermarkValue.Create(1));
                    await vertex.Targets[0].SendAsync(wm);
                    await vertex.Targets[1].SendAsync(wm);
                    break;
                case EmitMode.LockingPrepare:
                    await vertex.Targets[0].SendAsync(new LockingEventPrepare(new Checkpoint(0, 1, 1), isInitEvent: true));
                    break;
                case EmitMode.Receive:
                    input = new TrackedPayload(-1);
                    input.Rent(1);
                    await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                    break;
            }

            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(50);
            int emittedWhileStalled = Volatile.Read(ref vertex.EmittedCount);
            Assert.True(emittedWhileStalled <= maxAllowedWhileStalled,
                $"Expected producer to pause at <= {maxAllowedWhileStalled} emitted items, got {emittedWhileStalled}.");

            for (int i = 0; i < totalEmit; i++)
            {
                var ev = await downstream.ReceiveAsync(TimeSpan.FromSeconds(10));
                var sm = Assert.IsType<StreamMessage<TrackedPayload>>(ev);
                Assert.Equal(i, sm.Data.Id);
                sm.Data.Return();
            }

            if (mode == EmitMode.CheckpointFlush)
            {
                Assert.IsAssignableFrom<ICheckpointEvent>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(1, vertex.CheckpointCalls);
            }
            else if (mode == EmitMode.Watermark)
            {
                Assert.IsType<Watermark>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
            }
            else if (mode == EmitMode.LockingPrepare)
            {
                Assert.IsType<LockingEventPrepare>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
            }

            vertex.Targets[0].Complete();
            vertex.Targets[1].Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            if (input != null)
            {
                Assert.Equal(0, input.RefCount);
                Assert.False(input.HadUnderflow);
            }
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Theory]
        [InlineData(EmitMode.CheckpointFlush)]
        [InlineData(EmitMode.Watermark)]
        [InlineData(EmitMode.Round)]
        public async Task MultipleInputRoundVertex_BoundsOutputOnCheckpointWatermarkAndRound(EmitMode mode)
        {
            const int bound = 3;
            const int downstreamCap = 2;
            const int totalEmit = 25;
            int maxAllowedWhileStalled = downstreamCap + bound + 1;

            var holdFirst = mode == EmitMode.Round ? new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) : null;
            var vertex = new BackpressureMultiRoundVertex(bound, totalEmit, maxRound: mode == EmitMode.Round ? 8 : 1)
            {
                NotifyAtEmit = maxAllowedWhileStalled,
                HoldFirst = holdFirst
            };
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            if (mode == EmitMode.Watermark)
            {
                var init = new InitWatermarksEvent(new HashSet<string> { "w" });
                await vertex.Targets[0].SendAsync(init);
                await vertex.Targets[1].SendAsync(init);
                Assert.IsType<InitWatermarksEvent>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
            }

            var roundInputs = new List<TrackedPayload>();
            if (mode == EmitMode.CheckpointFlush)
            {
                await vertex.Targets[0].SendAsync(new Checkpoint(0, 1, 1));
                await vertex.Targets[1].SendAsync(new Checkpoint(0, 1, 1));
            }
            else if (mode == EmitMode.Watermark)
            {
                var wm = new Watermark("w", LongWatermarkValue.Create(1));
                await vertex.Targets[0].SendAsync(wm);
                await vertex.Targets[1].SendAsync(wm);
            }
            else
            {
                var first = new TrackedPayload(-1);
                first.Rent(1);
                roundInputs.Add(first);
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(first, 1));
                await vertex.EnteredFirst.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var r0 = new TrackedPayload(-2); r0.Rent(1); roundInputs.Add(r0);
                var r1 = new TrackedPayload(-3); r1.Rent(1); roundInputs.Add(r1);
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(r0, 1));
                await vertex.Targets[1].SendAsync(new StreamMessage<TrackedPayload>(r1, 1));
                await WaitUntilAsync(() => vertex.Created.Count == 0 && downstream.Count == 0, "idle");
                // Wait until both round inputs reach the funnel so TakeRound forms a multi-message round.
                var funnel = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<TrackedPayload>)
                    .GetField("_funnel", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(vertex)!;
                await WaitUntilAsync(() => funnel.Count == 2, "round inputs did not reach funnel");
                holdFirst!.SetResult();
            }

            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(50);
            int emittedWhileStalled = Volatile.Read(ref vertex.EmittedCount);
            Assert.True(emittedWhileStalled <= maxAllowedWhileStalled,
                $"Expected producer to pause at <= {maxAllowedWhileStalled} emitted items, got {emittedWhileStalled}.");

            for (int i = 0; i < totalEmit; i++)
            {
                var ev = await downstream.ReceiveAsync(TimeSpan.FromSeconds(10));
                var sm = Assert.IsType<StreamMessage<TrackedPayload>>(ev);
                Assert.Equal(i, sm.Data.Id);
                sm.Data.Return();
            }

            if (mode == EmitMode.CheckpointFlush)
            {
                Assert.IsAssignableFrom<ICheckpointEvent>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(1, vertex.CheckpointCalls);
            }
            else if (mode == EmitMode.Watermark)
            {
                Assert.IsType<Watermark>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
            }
            else
            {
                Assert.Equal(1, vertex.RoundCalls);
            }

            vertex.Targets[0].Complete();
            vertex.Targets[1].Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            AssertAllReturnedCleanly(roundInputs);
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task UnaryVertex_FaultWhileBackpressuredInCheckpointFlush_SkipsCheckpointAndReturnsAllRentables()
        {
            const int bound = 2;
            const int downstreamCap = 1;
            var vertex = new BackpressureUnaryVertex(bound, 50) { NotifyAtEmit = downstreamCap + bound + 1 };
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            await vertex.SendAsync(new Checkpoint(0, 1, 1));
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(30);

            var stop = new InvalidOperationException("stop during checkpoint backpressure");
            vertex.Fault(stop);

            var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(stop, thrown);
            Assert.Equal(0, vertex.CheckpointCalls);
            Assert.Equal(1, Volatile.Read(ref vertex.EnumeratorDisposed));

            // Drain whatever downstream already accepted before Fault.
            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }

            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task MultipleInputRoundVertex_UpstreamTargetFaultWhileBackpressured_UnblocksWithoutDeadlockAndReturnsAllRentables()
        {
            const int bound = 2;
            const int downstreamCap = 1;
            var vertex = new BackpressureMultiRoundVertex(bound, 50) { NotifyAtEmit = downstreamCap + bound + 1 };
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            var input0 = new TrackedPayload(-1);
            input0.Rent(1);
            var queuedFunnel = new TrackedPayload(-2);
            queuedFunnel.Rent(1);

            await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input0, 1));
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await vertex.Targets[1].SendAsync(new StreamMessage<TrackedPayload>(queuedFunnel, 1));

            var funnel = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<TrackedPayload>)
                .GetField("_funnel", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(vertex)!;
            await WaitUntilAsync(() => funnel.Count == 1, "queued input did not reach funnel");

            // Upstream target faults WITHOUT calling vertex.Fault() — must wake SendSlowAsync and surface target fault (not hang!).
            var upstreamFault = new InvalidOperationException("upstream target crashed");
            vertex.Targets[0].Fault(upstreamFault);

            var thrown = await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Contains("upstream target crashed", thrown.ToString());
            Assert.False(vertex.Completion.IsCanceled);
            Assert.Equal(1, Volatile.Read(ref vertex.EnumeratorDisposed));

            await vertex.DisposeAsync();
            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }

            AssertAllReturnedCleanly(new[] { input0, queuedFunnel });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task MultipleInputVertex_UpstreamTargetFaultWhileBackpressured_UnblocksWithoutDeadlockAndReturnsAllRentables()
        {
            const int bound = 2;
            const int downstreamCap = 1;
            var vertex = new BackpressureMultiVertex(bound, 50) { NotifyAtEmit = downstreamCap + bound + 1 };
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            var input = new TrackedPayload(-1);
            input.Rent(1);
            await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));

            vertex.Targets[0].Fault(new InvalidOperationException("multi upstream crashed"));

            var thrown = await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Contains("multi upstream crashed", thrown.ToString());
            Assert.False(vertex.Completion.IsCanceled);
            Assert.Equal(1, Volatile.Read(ref vertex.EnumeratorDisposed));

            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }

            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task UnaryVertex_MidStreamExceptionAndSyncThrow_ReturnsInputAndBufferedOutputRentables()
        {
            // 1. Mid-stream exception after emitting 3 items while downstream is stalled (2 in output + 1 in downstream).
            var vertex = new BackpressureUnaryVertex(boundedCapacity: 5, emitCount: 10) { FailAfterEmit = 3 };
            var downstream = await WireBoundedAsync(vertex, downstreamCap: 1);

            var input1 = new TrackedPayload(-1);
            input1.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input1, 1));

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal("injected emit failure", ex.Message);

            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }
            AssertAllReturnedCleanly(new[] { input1 });
            AssertAllReturnedCleanly(vertex.Created);

            // 2. Recreate after fault + sync throw from OnRecieve returns input rentable cleanly.
            vertex.FailAfterEmit = null;
            vertex.ThrowSyncOnReceive = true;
            var downstream2 = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            vertex.CreateBlock();
            vertex.Link();

            var input2 = new TrackedPayload(-2);
            input2.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input2, 1));
            var ex2 = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal("sync receive failure", ex2.Message);
            AssertAllReturnedCleanly(new[] { input2 });
            _ = downstream2;
        }

        [Fact]
        public async Task UnaryVertex_SingleAsyncSlowPathAndPauseFault_ReturnsAllRentables()
        {
            // SingleAsyncEnumerable hitting backpressure slow path when downstream + output are full, then Fault().
            var vertex = new BackpressureUnaryVertex(boundedCapacity: 1, emitCount: 1) { UseSingleOnReceive = true };
            var downstream = await WireBoundedAsync(vertex, downstreamCap: 1);

            var p1 = new TrackedPayload(1); p1.Rent(1);
            var p2 = new TrackedPayload(2); p2.Rent(1);
            var p3 = new TrackedPayload(3); p3.Rent(1);
            vertex.NotifyAtEmit = 3;

            await vertex.SendAsync(new StreamMessage<TrackedPayload>(p1, 1));
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(p2, 1));
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(p3, 1));
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(30);

            var stop = new InvalidOperationException("stop single slow");
            vertex.Fault(stop);
            var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(stop, thrown);

            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }
            AssertAllReturnedCleanly(new[] { p1, p2, p3 });
            AssertAllReturnedCleanly(vertex.Created);

            // Pause then Fault must park before invoking OnRecieve, wake cleanly, and return the paused input rentable.
            var pausedVertex = new BackpressureUnaryVertex(boundedCapacity: 2, emitCount: 1) { UseSingleOnReceive = true };
            await WireBoundedAsync(pausedVertex, downstreamCap: 2);
            pausedVertex.Pause();

            var pausedAction = (DropAwareActionBlock<IStreamEvent>)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_actionBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(pausedVertex)!;

            var pausedInput = new TrackedPayload(99);
            pausedInput.Rent(1);
            await pausedVertex.SendAsync(new StreamMessage<TrackedPayload>(pausedInput, 1));
            await WaitUntilAsync(() => pausedAction.InputCount == 0, "Paused message was not dequeued by ActionBlock.");
            Assert.False(pausedVertex.EnteredReceive.Task.IsCompleted);

            var pauseStop = new InvalidOperationException("fault while paused");
            pausedVertex.Fault(pauseStop);
            var pauseThrown = await Assert.ThrowsAsync<InvalidOperationException>(() => pausedVertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(pauseStop, pauseThrown);
            Assert.False(pausedVertex.EnteredReceive.Task.IsCompleted);
            AssertAllReturnedCleanly(new[] { pausedInput });
        }

        [Fact]
        public async Task UnaryVertex_MultiLinkFanOutWithGuaranteedBroadcast_PropagatesBackpressureAndDeliversAllCopies()
        {
            const int bound = 2;
            const int totalEmit = 30;
            const int stallCheckEmit = bound + 2;
            var vertex = new BackpressureUnaryVertex(bound, totalEmit) { NotifyAtEmit = stallCheckEmit };
            var fast = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 2 });
            var slow = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 2 });

            vertex.Setup("stream", "op");
            vertex.LinkTo(fast, new DataflowLinkOptions { PropagateCompletion = true });
            vertex.LinkTo(slow, new DataflowLinkOptions { PropagateCompletion = true });
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var fastReceived = new List<int>();
            var slowReceived = new List<int>();
            // Actively drain fast while slow remains completely stalled.
            var drainFast = Task.Run(async () =>
            {
                while (true)
                {
                    var ev = await fast.ReceiveAsync(TimeSpan.FromSeconds(10));
                    if (ev is StreamMessage<TrackedPayload> sm)
                    {
                        fastReceived.Add(sm.Data.Id);
                        sm.Data.Return();
                    }
                    else if (ev is ICheckpointEvent)
                    {
                        break;
                    }
                }
            });

            await vertex.SendAsync(new Checkpoint(0, 1, 1));
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await WaitUntilAsync(() => slow.Count == 2, "Slow downstream link did not fill to capacity.");

            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
            await WaitUntilAsync(() => outputBlock.Count == bound, "Vertex output did not fill to backpressure bound while slow link stalled.");

            // Producer must have progressed past the lower bound yet remain strictly below totalEmit while slow is stalled.
            int emittedWhileStalled = Volatile.Read(ref vertex.EmittedCount);
            Assert.InRange(emittedWhileStalled, stallCheckEmit, totalEmit - 1);
            Assert.Equal(0, vertex.CheckpointCalls);

            var drainSlow = Task.Run(async () =>
            {
                while (true)
                {
                    var ev = await slow.ReceiveAsync(TimeSpan.FromSeconds(10));
                    if (ev is StreamMessage<TrackedPayload> sm)
                    {
                        slowReceived.Add(sm.Data.Id);
                        sm.Data.Return();
                    }
                    else if (ev is ICheckpointEvent)
                    {
                        break;
                    }
                }
            });

            await Task.WhenAll(drainFast, drainSlow);
            Assert.Equal(Enumerable.Range(0, totalEmit), fastReceived);
            Assert.Equal(Enumerable.Range(0, totalEmit), slowReceived);

            vertex.Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task MultipleInputRoundVertex_CancelPendingOperationsDuringCheckpointFlush_AbortsWithoutCommit()
        {
            const int bound = 2;
            const int downstreamCap = 1;
            var vertex = new BackpressureMultiRoundVertex(bound, 50) { NotifyAtEmit = downstreamCap + bound + 1 };
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            await vertex.Targets[0].SendAsync(new Checkpoint(0, 1, 1));
            await vertex.Targets[1].SendAsync(new Checkpoint(0, 1, 1));
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(30);

            await ((IStreamVertexCancellation)vertex).CancelPendingOperations();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(0, vertex.CheckpointCalls);
            Assert.Equal(1, Volatile.Read(ref vertex.EnumeratorDisposed));

            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task UnaryVertex_UnboundedCapacity_EmitsAllWithoutBlocking()
        {
            const int totalEmit = 40;
            var vertex = new BackpressureUnaryVertex(DataflowBlockOptions.Unbounded, totalEmit);
            // Keep downstream stalled at capacity 1 so Unbounded vertex output must buffer all 40 items + checkpoint without blocking.
            var downstream = await WireBoundedAsync(vertex, downstreamCap: 1);

            await vertex.SendAsync(new Checkpoint(0, 1, 1));
            await WaitUntilAsync(() => Volatile.Read(ref vertex.CheckpointCalls) == 1, "Unbounded vertex blocked before finishing flush and checkpoint.");
            Assert.Equal(totalEmit, Volatile.Read(ref vertex.EmittedCount));
            Assert.Equal(1, downstream.Count);

            for (int i = 0; i < totalEmit; i++)
            {
                var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(i, sm.Data.Id);
                sm.Data.Return();
            }
            Assert.IsAssignableFrom<ICheckpointEvent>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(10)));

            vertex.Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            AssertAllReturnedCleanly(vertex.Created);
        }

        private sealed class ThrowingOfferTarget : ITargetBlock<IStreamEvent>
        {
            private readonly int _throwOnCount;
            private int _received;

            public ThrowingOfferTarget(int throwOnCount) => _throwOnCount = throwOnCount;
            public int ReceivedCalls => Volatile.Read(ref _received);

            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }

            public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, IStreamEvent messageValue, ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
            {
                int n = Interlocked.Increment(ref _received);
                if (n >= _throwOnCount)
                {
                    throw new InvalidOperationException("downstream-offer-boom");
                }
                if (messageValue is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
                return DataflowMessageStatus.Accepted;
            }
        }

        [Fact]
        public async Task UnaryVertex_DownstreamOfferMessageThrows_FaultsVertexAndReturnsRentables()
        {
            var vertex = new BackpressureUnaryVertex(4, 20);
            var target = new ThrowingOfferTarget(throwOnCount: 2);
            vertex.LinkTo(target, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("test", 0, 1, new StubVertexHandler(), null);

            await vertex.SendAsync(new Checkpoint(0, 1, 1));
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal("downstream-offer-boom", ex.Message);
            Assert.Single(vertex.Completion.Exception!.InnerExceptions);
            Assert.Equal(2, target.ReceivedCalls);
            Assert.Equal(0, vertex.CheckpointCalls);
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task UnaryVertex_FaultAfterInputCompletedWhileOutputBackpressured_FaultsAndReturnsRentables()
        {
            const int bound = 4;
            const int downstreamCap = 1;
            var vertex = new BackpressureUnaryVertex(bound, 3);
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            var actionBlock = (IDataflowBlock)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_actionBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;

            var input = new TrackedPayload(999);
            input.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            vertex.Complete();

            // Establish deterministic ordering: input completed, LinkCompletion marked _inputCompleted, and output remains buffered behind full downstream.
            await actionBlock.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            await WaitUntilAsync(() => outputBlock.IsInputCompleted && downstream.Count == downstreamCap,
                "Input completion and downstream saturation were not observed before late fault.");
            Assert.False(vertex.Completion.IsCompleted);

            vertex.Fault(new InvalidOperationException("late-fault"));
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal("late-fault", ex.Message);
            Assert.Single(vertex.Completion.Exception!.InnerExceptions);

            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }
            Assert.Equal(0, input.RefCount);
            Assert.Equal(1, input.TotalReturns);
            Assert.False(input.HadUnderflow);
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task MultipleInputVertex_ThreeInputs_OneCompletedOneFaultedWhileBackpressured_NoDeadlock()
        {
            const int bound = 2;
            const int downstreamCap = 1;
            var vertex = new BackpressureMultiVertex(bound, 50, targetCount: 3) { NotifyAtEmit = downstreamCap + bound + 1 };
            var downstream = await WireBoundedAsync(vertex, downstreamCap);

            var input = new TrackedPayload(100);
            input.Rent(1);
            await vertex.Targets[1].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(30);

            // Target 0 completes normally so Task.WhenAny finishes before Target 1 faults while Target 2 stays open.
            vertex.Targets[0].Complete();
            await vertex.Targets[0].Completion.WaitAsync(TimeSpan.FromSeconds(10));
            await Task.Delay(20);

            vertex.Targets[1].Fault(new InvalidOperationException("mid-target-fault"));
            await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));

            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }
            Assert.Equal(0, input.RefCount);
            Assert.Equal(1, input.TotalReturns);
            Assert.False(input.HadUnderflow);
            AssertAllReturnedCleanly(vertex.Created);
        }
    }
}
