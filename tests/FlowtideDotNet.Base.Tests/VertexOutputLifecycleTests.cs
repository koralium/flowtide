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
    public class VertexOutputLifecycleTests
    {
        private sealed class StubVertexHandler : IVertexHandler
        {
            public Meter RawMeter { get; }
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; }
            public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => null!;

            public StubVertexHandler(string meterName = "lifecycle-test")
            {
                RawMeter = new Meter(meterName);
                Metrics = new FlowtideMeter(RawMeter, new TagList(), () => "test");
            }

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
            private int _disposed;

            public TrackedPayload(int id = 0) => Id = id;
            public int RefCount => Volatile.Read(ref _refCount);
            public int TotalRents => Volatile.Read(ref _totalRents);
            public int TotalReturns => Volatile.Read(ref _totalReturns);
            public bool HadUnderflow => Volatile.Read(ref _underflow) != 0;
            public bool IsDisposed => Volatile.Read(ref _disposed) != 0;

            public void Rent(int count)
            {
                Interlocked.Add(ref _totalRents, count);
                Interlocked.Add(ref _refCount, count);
            }

            public void Return()
            {
                Interlocked.Increment(ref _totalReturns);
                int remaining = Interlocked.Decrement(ref _refCount);
                if (remaining < 0)
                {
                    Interlocked.Exchange(ref _underflow, 1);
                }
                if (remaining <= 0)
                {
                    Interlocked.Exchange(ref _disposed, 1);
                }
            }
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
                Assert.False(p.HadUnderflow, $"Payload {p.Id} underflowed (rents={p.TotalRents}, returns={p.TotalReturns}).");
                Assert.Equal(0, p.RefCount);
                Assert.Equal(p.TotalRents, p.TotalReturns);
            }
        }

        private static void DrainDownstream(BufferBlock<IStreamEvent> downstream)
        {
            while (downstream.TryReceive(out var ev))
            {
                if (ev is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
            }
        }

        private sealed class CountingThrowingTarget : ITargetBlock<IStreamEvent>
        {
            private readonly int _throwOnCall;
            private readonly int _spinThreshold;
            public int OfferCalls;
            public readonly TaskCompletionSource FirstThrown = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource ReachedSpinThreshold = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public CountingThrowingTarget(int throwOnCall = 1, int spinThreshold = 5)
            {
                _throwOnCall = throwOnCall;
                _spinThreshold = spinThreshold;
            }

            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }

            public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, IStreamEvent messageValue, ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
            {
                int n = Interlocked.Increment(ref OfferCalls);
                if (n >= _spinThreshold)
                {
                    ReachedSpinThreshold.TrySetResult();
                }
                if (n >= _throwOnCall)
                {
                    FirstThrown.TrySetResult();
                    throw new InvalidOperationException($"downstream-boom-{n}");
                }
                if (messageValue is StreamMessage<TrackedPayload> sm)
                {
                    sm.Data.Return();
                }
                return DataflowMessageStatus.Accepted;
            }
        }

        private sealed class ReservingTarget : ITargetBlock<IStreamEvent>
        {
            public readonly TaskCompletionSource Reserved = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private ISourceBlock<IStreamEvent>? _source;
            private DataflowMessageHeader _header;

            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }

            public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, IStreamEvent messageValue, ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
            {
                if (_source == null && source != null && source.ReserveMessage(messageHeader, this))
                {
                    _source = source;
                    _header = messageHeader;
                    Reserved.TrySetResult();
                    return DataflowMessageStatus.Postponed;
                }
                return DataflowMessageStatus.Declined;
            }

            public void Release()
            {
                _source?.ReleaseReservation(_header, this);
            }
        }

        private sealed class RejectingTaskScheduler : TaskScheduler
        {
            protected override IEnumerable<Task>? GetScheduledTasks() => null;
            protected override void QueueTask(Task task) => throw new InvalidOperationException("scheduler-rejected");
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        private sealed class RejectSecondTaskScheduler : TaskScheduler
        {
            private int _queued;
            public readonly TaskCompletionSource OutputTaskRejected = new(TaskCreationOptions.RunContinuationsAsynchronously);

            protected override IEnumerable<Task>? GetScheduledTasks() => null;
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;

            protected override void QueueTask(Task task)
            {
                if (Interlocked.Increment(ref _queued) == 2)
                {
                    OutputTaskRejected.TrySetResult();
                    throw new InvalidOperationException("reject-source-output-task");
                }
                ThreadPool.QueueUserWorkItem(_ => TryExecuteTask(task));
            }
        }

        private sealed class AuditUnaryVertex : UnaryVertex<TrackedPayload>
        {
            public readonly ConcurrentBag<TrackedPayload> Created = new();
            public int EmitCount = 1;
            public int EmittedCount;
            public int CheckpointCalls;
            public int ReceiveCalls;
            public int EnumeratorDisposed;
            public int NotifyAtEmit = int.MaxValue;
            public bool ReturnNullOnReceive;
            public TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource? HoldAfterFirstEmit;
            public readonly TaskCompletionSource CheckpointReached = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public AuditUnaryVertex(ExecutionDataflowBlockOptions options) : base(options) { }
            public override string DisplayName => "audit-unary";

            public override IAsyncEnumerable<TrackedPayload> OnRecieve(TrackedPayload msg, long time)
            {
                Interlocked.Increment(ref ReceiveCalls);
                if (ReturnNullOnReceive)
                {
                    return null!;
                }
                return EmitMany();
            }

            private async IAsyncEnumerable<TrackedPayload> EmitMany()
            {
                try
                {
                    for (int i = 0; i < EmitCount; i++)
                    {
                        var p = new TrackedPayload(i);
                        Created.Add(p);
                        int c = Interlocked.Increment(ref EmittedCount);
                        if (c == NotifyAtEmit)
                        {
                            ReachedNotify.TrySetResult();
                        }
                        yield return p;
                        if (i == 0 && HoldAfterFirstEmit != null)
                        {
                            await HoldAfterFirstEmit.Task;
                        }
                    }
                    await Task.CompletedTask;
                }
                finally
                {
                    Interlocked.Increment(ref EnumeratorDisposed);
                }
            }

            protected override IAsyncEnumerable<TrackedPayload> OnCheckpointFlush() => EmitMany();
            public override Task OnCheckpoint()
            {
                Interlocked.Increment(ref CheckpointCalls);
                CheckpointReached.TrySetResult();
                return Task.CompletedTask;
            }

            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class AuditMultiVertex : MultipleInputVertex<TrackedPayload>
        {
            public readonly ConcurrentBag<TrackedPayload> Created = new();
            public int EmitCount;
            public int EmittedCount;
            public int ReceiveCalls;
            public int EnumeratorDisposed;
            public int NotifyAtEmit = int.MaxValue;
            public TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public AuditMultiVertex(int boundedCapacity, int emitCount, int targetCount = 2)
                : base(targetCount, new ExecutionDataflowBlockOptions { BoundedCapacity = boundedCapacity, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = emitCount;
            }

            public override string DisplayName => "audit-multi";

            public override IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
            {
                Interlocked.Increment(ref ReceiveCalls);
                return EmitMany();
            }

            protected override IAsyncEnumerable<TrackedPayload> OnWatermark(Watermark watermark) => EmitMany();
            public override IAsyncEnumerable<TrackedPayload> OnTrigger(string name, object? state) => EmitMany();

            private async IAsyncEnumerable<TrackedPayload> EmitMany()
            {
                try
                {
                    for (int i = 0; i < EmitCount; i++)
                    {
                        var p = new TrackedPayload(i);
                        Created.Add(p);
                        int c = Interlocked.Increment(ref EmittedCount);
                        if (c == NotifyAtEmit)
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

            public override Task OnCheckpoint() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class AuditMultiRoundVertex : MultipleInputRoundVertex<TrackedPayload>
        {
            public readonly ConcurrentBag<TrackedPayload> Created = new();
            public int EmitCount;
            public int EmittedCount;
            public int ReceiveCalls;
            public int RoundCalls;
            public int EnumeratorDisposed;
            public int NotifyAtEmit = int.MaxValue;
            public int? FailRoundAfterEmit;
            public bool ThrowSyncInRound;
            public TaskCompletionSource? HoldSingleReceive;
            public readonly TaskCompletionSource EnteredSingleReceive = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly int _maxRound;

            public AuditMultiRoundVertex(int boundedCapacity, int emitCount, int maxRound = 8, int targetCount = 2)
                : base(targetCount, new ExecutionDataflowBlockOptions { BoundedCapacity = boundedCapacity, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = emitCount;
                _maxRound = maxRound;
            }

            protected override int MaxRoundMessages => _maxRound;
            public override string DisplayName => "audit-multi-round";

            public override IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
            {
                Interlocked.Increment(ref ReceiveCalls);
                if (HoldSingleReceive != null)
                {
                    return HoldReceiveAsync(HoldSingleReceive);
                }
                return EmitMany(failAfter: null);
            }

            private async IAsyncEnumerable<TrackedPayload> HoldReceiveAsync(TaskCompletionSource hold)
            {
                EnteredSingleReceive.TrySetResult();
                await hold.Task;
                yield break;
            }

            public override IAsyncEnumerable<TrackedPayload> OnRecieveRound(IReadOnlyList<RoundMessage<TrackedPayload>> messages, long time)
            {
                Interlocked.Increment(ref RoundCalls);
                if (ThrowSyncInRound)
                {
                    throw new InvalidOperationException("round-sync-boom");
                }
                return EmitMany(FailRoundAfterEmit);
            }

            protected override IAsyncEnumerable<TrackedPayload> OnWatermark(Watermark watermark) => EmitMany(null);
            public override IAsyncEnumerable<TrackedPayload> OnTrigger(string name, object? state) => EmitMany(null);

            private async IAsyncEnumerable<TrackedPayload> EmitMany(int? failAfter)
            {
                try
                {
                    for (int i = 0; i < EmitCount; i++)
                    {
                        if (failAfter.HasValue && i == failAfter.Value)
                        {
                            throw new InvalidOperationException("round-async-boom");
                        }
                        var p = new TrackedPayload(i);
                        Created.Add(p);
                        int c = Interlocked.Increment(ref EmittedCount);
                        if (c == NotifyAtEmit)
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

            public override Task OnCheckpoint() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        [Fact]
        public async Task OnSourceException_WhileInputBusy_MustNotSpinOfferLoopAndGrowExceptionsUnboundedly()
        {
            var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = 2,
                HoldAfterFirstEmit = hold
            };
            var target = new CountingThrowingTarget(throwOnCall: 1, spinThreshold: 5);
            vertex.Setup("stream", "op");
            vertex.LinkTo(target, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var input = new TrackedPayload(1);
            input.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            await target.FirstThrown.Task.WaitAsync(TimeSpan.FromSeconds(5));

            await Task.WhenAny(target.ReachedSpinThreshold.Task, Task.Delay(100));
            hold.TrySetResult();

            await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(1, Volatile.Read(ref target.OfferCalls));
            Assert.Single(vertex.Completion.Exception!.InnerExceptions);
            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task OnSourceException_QueuedCheckpointAfterOutputFault_MustNotExecuteOnCheckpoint()
        {
            var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = 1,
                HoldAfterFirstEmit = hold
            };
            var target = new CountingThrowingTarget(throwOnCall: 1, spinThreshold: 1000);
            vertex.Setup("stream", "op");
            vertex.LinkTo(target, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;

            var input = new TrackedPayload(1);
            input.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            await vertex.SendAsync(new Checkpoint(0, 1, 1));
            await target.FirstThrown.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => outputBlock.SourceFaulted, "OnSourceException did not mark SourceFaulted before releasing hold.");
            hold.TrySetResult();

            await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal(0, Volatile.Read(ref vertex.CheckpointCalls));
            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task OnSourceException_WhenPausedWithQueuedMessage_MustNotDeadlockCompletion()
        {
            var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = 1,
                HoldAfterFirstEmit = hold
            };
            var target = new CountingThrowingTarget(throwOnCall: 1, spinThreshold: 1000);
            vertex.Setup("stream", "op");
            vertex.LinkTo(target, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;

            var input1 = new TrackedPayload(1);
            input1.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input1, 1));
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(new TrackedPayload(2), 1));
            await target.FirstThrown.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => outputBlock.SourceFaulted, "OnSourceException did not mark SourceFaulted before releasing hold.");
            vertex.Pause();
            hold.TrySetResult();

            try
            {
                var completed = await Task.WhenAny(vertex.Completion, Task.Delay(2000));
                Assert.True(completed == vertex.Completion, "Vertex deadlocked on PauseGate after OnSourceException.");
                Assert.True(vertex.Completion.IsFaulted);
            }
            finally
            {
                vertex.Resume();
            }
            AssertAllReturnedCleanly(new[] { input1 });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task MultipleInputVertex_CancelPendingOperationsAfterInputCompletedWhileOutputBackpressured_MustNotHang()
        {
            var vertex = new AuditMultiVertex(boundedCapacity: 4, emitCount: 3, targetCount: 2);
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var actionBlock = (IDataflowBlock)typeof(MultipleInputVertex<TrackedPayload>)
                .GetField("_actionBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
            var outputBlock = (BoundedOutputSource)typeof(MultipleInputVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;

            var input = new TrackedPayload(1);
            input.Rent(1);
            await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            vertex.Targets[0].Complete();
            vertex.Targets[1].Complete();

            await actionBlock.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => outputBlock.IsInputCompleted && downstream.Count == 1, "Input completion not observed before late cancel.");
            Assert.False(vertex.Completion.IsCompleted);

            await ((IStreamVertexCancellation)vertex).CancelPendingOperations();

            try
            {
                var finished = await Task.WhenAny(vertex.Completion, Task.Delay(2000));
                Assert.True(finished == vertex.Completion, "Vertex completion hung after CancelPendingOperations while output remained backpressured.");
                Assert.True(vertex.Completion.IsCanceled);
            }
            finally
            {
                DrainDownstream(downstream);
            }
            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task MultipleInputRoundVertex_CompleteAfterInputCompletedWhileOutputBackpressured_CancelsAndReturnsRentables()
        {
            var vertex = new AuditMultiRoundVertex(boundedCapacity: 4, emitCount: 3, maxRound: 1, targetCount: 2);
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var actionBlock = (IDataflowBlock)typeof(MultipleInputRoundVertex<TrackedPayload>)
                .GetField("_transformBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
            var outputBlock = (BoundedOutputSource)typeof(MultipleInputRoundVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;

            var input = new TrackedPayload(1);
            input.Rent(1);
            await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            vertex.Targets[0].Complete();
            vertex.Targets[1].Complete();

            await actionBlock.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => outputBlock.IsInputCompleted && downstream.Count == 1, "Round input completion not observed before Complete().");
            Assert.False(vertex.Completion.IsCompleted);

            vertex.Complete();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(vertex.Completion.IsCanceled);

            DrainDownstream(downstream);
            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task UnaryVertex_ExternalOptionsCancellationAfterInputCompletedWhileOutputBackpressured_CancelsAndReturnsRentables()
        {
            using var externalCts = new CancellationTokenSource();
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1,
                CancellationToken = externalCts.Token
            })
            {
                EmitCount = 3
            };
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var actionBlock = (IDataflowBlock)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_actionBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;

            var input = new TrackedPayload(1);
            input.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            vertex.Complete();

            await actionBlock.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => outputBlock.IsInputCompleted && downstream.Count == 1, "Unary input completion not observed.");
            Assert.False(vertex.Completion.IsCompleted);

            await externalCts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(vertex.Completion.IsCanceled);

            DrainDownstream(downstream);
            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task UnaryVertex_CancelPendingOperationsWhileBackpressuredWithQueuedCheckpoint_MustNotExecuteOnCheckpoint()
        {
            const int bound = 2;
            const int downstreamCap = 1;
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = bound, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = 20,
                NotifyAtEmit = downstreamCap + bound + 1
            };
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = downstreamCap });
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;

            var input = new TrackedPayload(1);
            input.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            await vertex.SendAsync(new Checkpoint(0, 1, 1));
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => downstream.Count == downstreamCap && outputBlock.Count == bound, "Producer did not saturate output.");

            await ((IStreamVertexCancellation)vertex).CancelPendingOperations();
            await Task.WhenAny(vertex.CheckpointReached.Task, Task.Delay(150));

            vertex.Fault(new InvalidOperationException("teardown"));
            await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));

            Assert.Equal(0, Volatile.Read(ref vertex.CheckpointCalls));
            DrainDownstream(downstream);
            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task PausedSingleOutputCancellation_ReleasesAlreadyCreatedOutputResources()
        {
            using var cancellation = new CancellationTokenSource();
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 1 }, cancellation.Token, () => 1);
            var pauseGate = new PauseGate();
            pauseGate.Pause();
            var input = new TrackedPayload(1);
            input.Rent(1);
            var produced = new TrackedPayload(2);
            var source = new SingleAsyncEnumerable<TrackedPayload>(produced);

            try
            {
                var emission = VertexOutput.EmitDataAsync(source, output, input, 1, 0, pauseGate, cancellation.Token);
                Assert.False(emission.IsCompleted);
                await cancellation.CancelAsync();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => emission);

                Assert.True(input.IsDisposed);
                Assert.Equal(0, input.RefCount);
                Assert.False(input.HadUnderflow);
                Assert.True(produced.IsDisposed, "The output allocated before the pause was abandoned without resource cleanup.");
                Assert.Equal(0, produced.RefCount);
                Assert.False(produced.HadUnderflow);
            }
            finally
            {
                output.Complete();
                await output.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            }
        }

        [Theory]
        [InlineData("unary")]
        [InlineData("multi")]
        [InlineData("multi-round")]
        public async Task PausedVertices_DoNotInvokeOnRecieveBeforeResume_AndReturnInputOnCancel(string kind)
        {
            var input = new TrackedPayload(10);
            input.Rent(1);

            if (kind == "unary")
            {
                var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 });
                var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 2 });
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var action = (DropAwareActionBlock<IStreamEvent>)typeof(UnaryVertex<TrackedPayload>)
                    .GetField("_actionBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
                vertex.Pause();
                await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await WaitUntilAsync(() => action.InputCount == 0, "Unary did not dequeue paused message.");
                Assert.Equal(0, Volatile.Read(ref vertex.ReceiveCalls));

                vertex.Fault(new InvalidOperationException("cancel-paused"));
                await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal(0, Volatile.Read(ref vertex.ReceiveCalls));
                Assert.Empty(vertex.Created);
                AssertAllReturnedCleanly(new[] { input });
            }
            else if (kind == "multi")
            {
                var vertex = new AuditMultiVertex(boundedCapacity: 2, emitCount: 1);
                var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 2 });
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var sentData = (bool[])typeof(MultipleInputVertex<TrackedPayload>)
                    .GetField("_targetSentDataSinceLastWatermark", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
                sentData[0] = false;
                vertex.Pause();
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await WaitUntilAsync(() => Volatile.Read(ref sentData[0]), "Multi did not reach PauseGate in ProcessEventSingleAsync.");
                Assert.Equal(0, Volatile.Read(ref vertex.ReceiveCalls));

                await ((IStreamVertexCancellation)vertex).CancelPendingOperations();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal(0, Volatile.Read(ref vertex.ReceiveCalls));
                Assert.Empty(vertex.Created);
                AssertAllReturnedCleanly(new[] { input });
            }
            else
            {
                var vertex = new AuditMultiRoundVertex(boundedCapacity: 2, emitCount: 1, maxRound: 1);
                var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 2 });
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var sentData = (bool[])typeof(MultipleInputRoundVertex<TrackedPayload>)
                    .GetField("_targetSentDataSinceLastWatermark", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
                sentData[0] = false;
                vertex.Pause();
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await WaitUntilAsync(() => Volatile.Read(ref sentData[0]), "MultiRound did not reach PauseGate in ProcessEventSingleAsync.");
                Assert.Equal(0, Volatile.Read(ref vertex.ReceiveCalls));

                await ((IStreamVertexCancellation)vertex).CancelPendingOperations();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                await vertex.DisposeAsync();
                Assert.Equal(0, Volatile.Read(ref vertex.ReceiveCalls));
                Assert.Empty(vertex.Created);
                AssertAllReturnedCleanly(new[] { input });
            }
        }

        [Fact]
        public async Task UnaryVertex_DuplicateLateFaultAfterInputCompleted_MustNotAddDuplicateExceptions()
        {
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = 2
            };
            var target = new ReservingTarget();
            vertex.Setup("stream", "op");
            vertex.LinkTo(target, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var input = new TrackedPayload(1);
            input.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            await target.Reserved.Task.WaitAsync(TimeSpan.FromSeconds(5));
            vertex.Complete();

            var actionBlock = (IDataflowBlock)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_actionBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
            await actionBlock.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => outputBlock.IsInputCompleted, "Input completion was not marked.");
            Assert.False(vertex.Completion.IsCompleted);

            var fault = new InvalidOperationException("late-fault-dup");
            vertex.Fault(fault);
            vertex.Fault(fault);
            target.Release();

            await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Single(vertex.Completion.Exception!.InnerExceptions);
            // Reserved messages must also be returned when SourceCore clears its buffer upon reservation release.
            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Fact]
        public async Task LateFaultRacingSuccessfulInputCompletion_DrainsBeforeSourceClearsMessages()
        {
            var dropEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseDrop = new ManualResetEventSlim();
            var output = new BoundedOutputSource(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 1 },
                CancellationToken.None,
                dropped =>
                {
                    dropEntered.TrySetResult();
                    releaseDrop.Wait();
                    VertexOutput.ReturnMessages<TrackedPayload>(dropped, 1);
                });
            var produced = new TrackedPayload(1);
            produced.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<TrackedPayload>(produced, 0)));

            Assert.False(output.MarkInputCompleted(Task.CompletedTask, out var pendingFault));
            Assert.Null(pendingFault);
            var fault = new InvalidOperationException("late-fault-race");
            output.RecordFault(fault);

            try
            {
                await dropEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                // Competing CompleteFromInput must not resolve Completion before SourceCore's drop cleanup completes.
                output.CompleteFromInput();
                Assert.False(output.Completion.IsCompleted);

                releaseDrop.Set();
                var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => output.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Same(fault, observed);
                Assert.Equal(0, produced.RefCount);
                Assert.True(produced.IsDisposed);
            }
            finally
            {
                releaseDrop.Set();
            }
        }

        [Fact]
        public async Task CancelBeforeInputCompletes_CancelsUndrainedOutput()
        {
            using var cts = new CancellationTokenSource();
            var input = new ActionBlock<int>(_ => { });
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 1, CancellationToken = cts.Token }, cts.Token, () => 1);
            VertexOutput.LinkCompletion(input, output);
            var produced = new TrackedPayload(1);
            produced.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<TrackedPayload>(produced, 0)));

            cts.Cancel();
            input.Complete();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => output.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            AssertAllReturnedCleanly(new[] { produced });
        }

        [Fact]
        public async Task FaultRecordedBeforeInputCompletes_MustNotBeLost()
        {
            var input = new ActionBlock<int>(_ => { });
            var output = new BoundedOutputSource(new ExecutionDataflowBlockOptions(), CancellationToken.None);
            VertexOutput.LinkCompletion(input, output);
            var error = new InvalidOperationException("real error");

            // FaultVertex records first, the input can complete in between.
            output.RecordFault(error);
            input.Complete();

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => output.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(error, observed);
        }

        [Fact]
        public async Task LateFaultAfterCompleteFromInput_VertexOutputDropHook_DrainsBufferedRentablesWithoutLeak()
        {
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 2 }, CancellationToken.None, () => 1);
            var p1 = new TrackedPayload(1); p1.Rent(1);
            var p2 = new TrackedPayload(2); p2.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<TrackedPayload>(p1, 0)));
            Assert.True(output.TryPost(new StreamMessage<TrackedPayload>(p2, 0)));

            Assert.False(output.MarkInputCompleted(Task.CompletedTask, out _));
            output.CompleteFromInput();
            Assert.False(output.Completion.IsCompleted);

            var fault = new InvalidOperationException("late-fault-after-complete");
            output.RecordFault(fault);

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => output.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(fault, observed);
            AssertAllReturnedCleanly(new[] { p1, p2 });
        }

        [Fact]
        public async Task BoundedOutputSource_TaskSchedulerFailure_MustStopProducerAndNotDeadlock()
        {
            using var cts = new CancellationTokenSource();
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 2,
                MaxDegreeOfParallelism = 1,
                TaskScheduler = new RejectingTaskScheduler()
            };
            var p0 = new TrackedPayload(0); p0.Rent(1);
            var output = VertexOutput.CreateOutput<TrackedPayload>(options, cts.Token, () => 1);
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            output.LinkTo(downstream, new DataflowLinkOptions());

            output.TryPost(new StreamMessage<TrackedPayload>(p0, 1));
            await Assert.ThrowsAnyAsync<Exception>(() => output.Completion.WaitAsync(TimeSpan.FromSeconds(5)));

            Assert.False(output.TryPost(new StreamMessage<TrackedPayload>(new TrackedPayload(1), 1)));
            var sendTask = output.SendSlowAsync(new StreamMessage<TrackedPayload>(new TrackedPayload(2), 1)).AsTask();
            cts.Cancel();

            var finished = await Task.WhenAny(sendTask, Task.Delay(2000));
            Assert.True(finished == sendTask, "SendSlowAsync deadlocked permanently after SourceCore TaskScheduler failure.");
            Assert.False(await sendTask);
            AssertAllReturnedCleanly(new[] { p0 });
        }

        [Fact]
        public async Task RejectedOutputTaskStopsProducerAndReturnsInputAndBufferedOutputRents()
        {
            var scheduler = new RejectSecondTaskScheduler();
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 1,
                MaxDegreeOfParallelism = 1,
                TaskScheduler = scheduler
            })
            {
                EmitCount = 2
            };
            var target = new BufferBlock<IStreamEvent>();
            vertex.Setup("stream", "operator");
            vertex.LinkTo(target, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("operator", 0, 0, new StubVertexHandler(), null);

            var action = (DropAwareActionBlock<IStreamEvent>)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_actionBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
            var input = new TrackedPayload(99);
            input.Rent(1);

            try
            {
                Assert.True(await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 0)));
                await scheduler.OutputTaskRejected.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var exception = await Assert.ThrowsAsync<TaskSchedulerException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Contains("reject-source-output-task", exception.ToString());

                var producerError = await Record.ExceptionAsync(() => action.Completion.WaitAsync(TimeSpan.FromSeconds(2)));
                Assert.IsNotType<TimeoutException>(producerError);
                Assert.True(action.Completion.IsCompleted);
                Assert.Equal(1, Volatile.Read(ref vertex.EnumeratorDisposed));
                AssertAllReturnedCleanly(new[] { input });
                AssertAllReturnedCleanly(vertex.Created);
                Assert.Equal(0, target.Count);
            }
            finally
            {
                vertex.Fault(new InvalidOperationException("test cleanup"));
                await vertex.DisposeAsync();
            }
        }

        [Theory]
        [InlineData("fault")]
        [InlineData("cancel")]
        [InlineData("sync-throw")]
        [InlineData("async-throw")]
        [InlineData("pause-fault")]
        public async Task MultipleInputRoundVertex_OnRecieveRoundFailurePaths_ReturnsAllRoundRentables(string mode)
        {
            const int bound = 3;
            const int downstreamCap = 1;
            var holdGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var vertex = new AuditMultiRoundVertex(bound, emitCount: 20, maxRound: 8)
            {
                NotifyAtEmit = downstreamCap + bound + 1,
                ThrowSyncInRound = mode == "sync-throw",
                FailRoundAfterEmit = mode == "async-throw" ? 2 : null,
                HoldSingleReceive = holdGate
            };
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = downstreamCap });
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var inputs = new[] { new TrackedPayload(1), new TrackedPayload(2), new TrackedPayload(3) };
            foreach (var p in inputs)
            {
                p.Rent(1);
            }

            var funnelBlock = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<TrackedPayload>)
                .GetField("_funnel", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
            var actionBlock = (DropAwareActionBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<TrackedPayload>)
                .GetField("_transformBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;

            // Hold a gate message in OnRecieve so all 3 round inputs queue together in _funnel and form one OnRecieveRound batch.
            var gateInput = new TrackedPayload(0);
            gateInput.Rent(1);
            await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(gateInput, 1));
            await vertex.EnteredSingleReceive.Task.WaitAsync(TimeSpan.FromSeconds(5));

            foreach (var p in inputs)
            {
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(p, 1));
            }
            await WaitUntilAsync(() => funnelBlock.Count == 3, "Expected all 3 round inputs queued in _funnel.");

            vertex.HoldSingleReceive = null;
            if (mode == "pause-fault")
            {
                vertex.Pause();
                holdGate.TrySetResult();
                await WaitUntilAsync(() => funnelBlock.Count == 0 && actionBlock.InputCount == 0, "Round batch did not enter RunRoundSingleAsync and park at PauseGate.");
                Assert.Equal(0, Volatile.Read(ref vertex.RoundCalls));

                var expected = new InvalidOperationException("round-pause-fault");
                vertex.Fault(expected);
                var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Same(expected, observed);
                Assert.True(vertex.Completion.IsFaulted);
                await vertex.DisposeAsync();
                AssertAllReturnedCleanly(new[] { gateInput }.Concat(inputs));
                Assert.Empty(vertex.Created);
                return;
            }

            holdGate.TrySetResult();

            if (mode == "sync-throw")
            {
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal("round-sync-boom", ex.Message);
            }
            else if (mode == "async-throw")
            {
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal("round-async-boom", ex.Message);
            }
            else
            {
                await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
                var outputBlock = (BoundedOutputSource)typeof(MultipleInputRoundVertex<TrackedPayload>)
                    .GetField("_outputBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
                await WaitUntilAsync(() => downstream.Count == downstreamCap && outputBlock.Count == bound, "Round did not saturate output.");

                if (mode == "fault")
                {
                    var expected = new InvalidOperationException("round-fault");
                    vertex.Fault(expected);
                    var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.Same(expected, observed);
                    Assert.True(vertex.Completion.IsFaulted);
                }
                else
                {
                    await ((IStreamVertexCancellation)vertex).CancelPendingOperations();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.True(vertex.Completion.IsCanceled);
                }
            }

            await vertex.DisposeAsync();
            DrainDownstream(downstream);
            AssertAllReturnedCleanly(new[] { gateInput }.Concat(inputs));
            AssertAllReturnedCleanly(vertex.Created);
        }

        [Theory]
        [InlineData("unary")]
        [InlineData("multi")]
        [InlineData("multi-round")]
        public async Task AllThreeVertices_PauseThenResumeWhileBackpressured_CompletesAndDeliversAll(string kind)
        {
            const int bound = 2;
            const int downstreamCap = 1;
            const int emitCount = 10;
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = downstreamCap });
            var input = new TrackedPayload(77);
            input.Rent(1);

            if (kind == "unary")
            {
                var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = bound, MaxDegreeOfParallelism = 1 })
                {
                    EmitCount = emitCount
                };
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var action = (DropAwareActionBlock<IStreamEvent>)typeof(UnaryVertex<TrackedPayload>)
                    .GetField("_actionBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
                vertex.Pause();
                await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await WaitUntilAsync(() => action.InputCount == 0, "Unary did not park at PauseGate.");
                Assert.Equal(0, Volatile.Read(ref vertex.ReceiveCalls));

                vertex.Resume();
                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    Assert.Equal(i, sm.Data.Id);
                    sm.Data.Return();
                }
                vertex.Complete();
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                AssertAllReturnedCleanly(new[] { input });
                AssertAllReturnedCleanly(vertex.Created);
            }
            else if (kind == "multi")
            {
                var vertex = new AuditMultiVertex(bound, emitCount);
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var sentData = (bool[])typeof(MultipleInputVertex<TrackedPayload>)
                    .GetField("_targetSentDataSinceLastWatermark", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
                sentData[0] = false;
                vertex.Pause();
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await WaitUntilAsync(() => Volatile.Read(ref sentData[0]), "Multi did not park at PauseGate.");
                Assert.Equal(0, Volatile.Read(ref vertex.ReceiveCalls));

                vertex.Resume();
                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    Assert.Equal(i, sm.Data.Id);
                    sm.Data.Return();
                }
                vertex.Targets[0].Complete();
                vertex.Targets[1].Complete();
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                AssertAllReturnedCleanly(new[] { input });
                AssertAllReturnedCleanly(vertex.Created);
            }
            else
            {
                var holdGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var vertex = new AuditMultiRoundVertex(bound, emitCount, maxRound: 4) { HoldSingleReceive = holdGate };
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var funnelBlock = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<TrackedPayload>)
                    .GetField("_funnel", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
                var actionBlock = (DropAwareActionBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<TrackedPayload>)
                    .GetField("_transformBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;

                var gate = new TrackedPayload(76); gate.Rent(1);
                var input2 = new TrackedPayload(78); input2.Rent(1);
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(gate, 1));
                await vertex.EnteredSingleReceive.Task.WaitAsync(TimeSpan.FromSeconds(5));

                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await vertex.Targets[1].SendAsync(new StreamMessage<TrackedPayload>(input2, 1));
                await WaitUntilAsync(() => funnelBlock.Count == 2, "Round messages did not queue in _funnel.");

                // Release gate while paused so RunRoundSingleAsync forms the 2-message round and parks before OnRecieveRound.
                vertex.HoldSingleReceive = null;
                vertex.Pause();
                holdGate.TrySetResult();
                await WaitUntilAsync(() => funnelBlock.Count == 0 && actionBlock.InputCount == 0, "Round batch did not park at PauseGate.");
                Assert.Equal(0, Volatile.Read(ref vertex.RoundCalls));

                vertex.Resume();
                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    Assert.Equal(i, sm.Data.Id);
                    sm.Data.Return();
                }
                Assert.Equal(1, Volatile.Read(ref vertex.RoundCalls));
                vertex.Targets[0].Complete();
                vertex.Targets[1].Complete();
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                AssertAllReturnedCleanly(new[] { gate, input, input2 });
                AssertAllReturnedCleanly(vertex.Created);
            }
        }

        [Theory]
        [InlineData("unary")]
        [InlineData("multi")]
        [InlineData("multi-round")]
        public async Task AllThreeVertices_CreateBlockRestartAfterFault_ProcessesAndBoundsSubsequentTraffic(string kind)
        {
            const int bound = 2;
            const int downstreamCap = 1;
            const int emitCount = 12;
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = downstreamCap });

            if (kind == "unary")
            {
                var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = bound, MaxDegreeOfParallelism = 1 })
                {
                    EmitCount = emitCount,
                    NotifyAtEmit = downstreamCap + bound + 1
                };
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                vertex.Fault(new InvalidOperationException("first-run-fault"));
                await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));

                // Second run after CreateBlock() + Link() must work cleanly and enforce backpressure.
                vertex.EmittedCount = 0;
                vertex.ReachedNotify = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                vertex.CreateBlock();
                vertex.Link();

                var input = new TrackedPayload(1);
                input.Rent(1);
                await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref vertex.EmittedCount) < emitCount);

                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    Assert.Equal(i, sm.Data.Id);
                    sm.Data.Return();
                }
                vertex.Complete();
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                AssertAllReturnedCleanly(new[] { input });
                AssertAllReturnedCleanly(vertex.Created);
            }
            else if (kind == "multi")
            {
                var vertex = new AuditMultiVertex(bound, emitCount) { NotifyAtEmit = downstreamCap + bound + 1 };
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var firstFault = new InvalidOperationException("first-run-fault");
                vertex.Fault(firstFault);
                var observedFirst = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Same(firstFault, observedFirst);

                vertex.EmittedCount = 0;
                vertex.ReachedNotify = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                vertex.CreateBlock();
                vertex.Link();

                var input = new TrackedPayload(1);
                input.Rent(1);
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref vertex.EmittedCount) < emitCount);

                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    Assert.Equal(i, sm.Data.Id);
                    sm.Data.Return();
                }
                vertex.Targets[0].Complete();
                vertex.Targets[1].Complete();
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                AssertAllReturnedCleanly(new[] { input });
                AssertAllReturnedCleanly(vertex.Created);
            }
            else
            {
                var vertex = new AuditMultiRoundVertex(bound, emitCount, maxRound: 1) { NotifyAtEmit = downstreamCap + bound + 1 };
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var firstFault = new InvalidOperationException("first-run-fault");
                vertex.Fault(firstFault);
                var observedFirst = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Same(firstFault, observedFirst);

                vertex.EmittedCount = 0;
                vertex.ReachedNotify = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                vertex.CreateBlock();
                vertex.Link();

                var input = new TrackedPayload(1);
                input.Rent(1);
                await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1));
                await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref vertex.EmittedCount) < emitCount);

                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    Assert.Equal(i, sm.Data.Id);
                    sm.Data.Return();
                }
                vertex.Targets[0].Complete();
                vertex.Targets[1].Complete();
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                AssertAllReturnedCleanly(new[] { input });
                AssertAllReturnedCleanly(vertex.Created);
            }
        }

        [Fact]
        public async Task AllThreeVertices_ConcurrentMetricsScrapeDuringCreateBlockRestart_NeverThrows()
        {
            string meterName = $"restart-metrics-{Guid.NewGuid():N}";
            var handler = new StubVertexHandler(meterName);
            var unary = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 });
            var multi = new AuditMultiVertex(4, 1);
            var round = new AuditMultiRoundVertex(4, 1);
            IStreamVertex[] vertices = new IStreamVertex[] { unary, multi, round };

            foreach (var v in vertices)
            {
                v.Setup("stream", "op");
                v.CreateBlock();
                v.Link();
                await v.Initialize("op", 0, 0, handler, null);
            }

            int measurementCount = 0;
            int scrapeCount = 0;
            var scraperStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Meter.Name == meterName)
                {
                    meterListener.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<float>((_, _, _, _) => Interlocked.Increment(ref measurementCount));
            listener.SetMeasurementEventCallback<int>((_, _, _, _) => Interlocked.Increment(ref measurementCount));
            listener.Start();

            using var stop = new CancellationTokenSource();
            var scraper = Task.Run(() =>
            {
                while (!stop.IsCancellationRequested)
                {
                    listener.RecordObservableInstruments();
                    if (Interlocked.Increment(ref scrapeCount) == 1)
                    {
                        scraperStarted.TrySetResult();
                    }
                }
            });

            await scraperStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            int scrapesBeforeLoop = Volatile.Read(ref scrapeCount);
            for (int i = 0; i < 40; i++)
            {
                foreach (var v in vertices)
                {
                    v.CreateBlock();
                }
                if (i == 20)
                {
                    int targetScrapes = Volatile.Read(ref scrapeCount) + 1;
                    await WaitUntilAsync(() => Volatile.Read(ref scrapeCount) >= targetScrapes, "Metrics scraper did not advance during block recreation.");
                }
            }

            stop.Cancel();
            await scraper.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(Volatile.Read(ref scrapeCount) > scrapesBeforeLoop, "Expected active scrapes during CreateBlock restart loop.");
            Assert.True(Volatile.Read(ref measurementCount) > 0, "Expected observable gauge measurements to be recorded.");

            foreach (var v in vertices)
            {
                await v.DisposeAsync();
            }
        }

        [Fact]
        public async Task UnaryVertex_AbandonUncompletedBlockOnDisposeAsync_CompletesInternalOutputAndUnregisters()
        {
            using var externalCts = new CancellationTokenSource();
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1,
                CancellationToken = externalCts.Token
            });
            vertex.Setup("stream", "op");
            vertex.CreateBlock();
            var completion = vertex.Completion;
            Assert.False(completion.IsCompleted);

            await vertex.DisposeAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(completion.IsCanceled);
        }

        [Fact]
        public async Task BoundedOutputSource_DirectCompleteAndFaultWhileAttached_RouteThroughInputSafely()
        {
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = 2
            };
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 4 });
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;

            var input = new TrackedPayload(1);
            input.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            // Calling Complete() directly on BoundedOutputSource must route through _inputBlock rather than racing TryPost.
            outputBlock.Complete();

            for (int i = 0; i < 2; i++)
            {
                var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                sm.Data.Return();
            }
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            AssertAllReturnedCleanly(new[] { input });
            AssertAllReturnedCleanly(vertex.Created);

            // Calling Fault() directly on BoundedOutputSource while backpressured must also route through _inputBlock safely.
            var faultVertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 })
            {
                EmitCount = 20,
                NotifyAtEmit = 4
            };
            var slowDownstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            faultVertex.Setup("stream", "op");
            faultVertex.LinkTo(slowDownstream, new DataflowLinkOptions());
            faultVertex.CreateBlock();
            faultVertex.Link();
            await faultVertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var faultOutput = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(faultVertex)!;
            var faultInput = new TrackedPayload(2);
            faultInput.Rent(1);
            await faultVertex.SendAsync(new StreamMessage<TrackedPayload>(faultInput, 1));
            await faultVertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
            await WaitUntilAsync(() => slowDownstream.Count == 1 && faultOutput.Count == 2, "Producer did not saturate output before direct Fault().");

            var directFault = new InvalidOperationException("direct-output-fault");
            faultOutput.Fault(directFault);
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => faultVertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(directFault, observed);
            DrainDownstream(slowDownstream);
            AssertAllReturnedCleanly(new[] { faultInput });
            AssertAllReturnedCleanly(faultVertex.Created);
        }

        private sealed class ThrowingCancellationUnaryVertex : UnaryVertex<int>
        {
            public ThrowingCancellationUnaryVertex()
                : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 }) { }

            public readonly TaskCompletionSource CallbackInvoked = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public CancellationTokenRegistration Registration;
            public override string DisplayName => "throwing-cancellation";

            public override IAsyncEnumerable<int> OnRecieve(int msg, long time)
            {
                Registration = CancellationToken.Register(() =>
                {
                    CallbackInvoked.TrySetResult();
                    throw new InvalidOperationException("cancellation-callback-failure");
                });
                return new SingleAsyncEnumerable<int>(msg);
            }

            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class ThrowingDownstreamTarget : ITargetBlock<IStreamEvent>
        {
            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }

            public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, IStreamEvent messageValue,
                ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
            {
                throw new InvalidOperationException("downstream-failure");
            }
        }

        [Fact]
        public async Task DownstreamFailure_ThrowingCancellationRegistration_MustStillFaultInputAndCompleteOutput()
        {
            var vertex = new ThrowingCancellationUnaryVertex();
            vertex.Setup("stream", "op");
            vertex.LinkTo(new ThrowingDownstreamTarget(), new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);
            var input = (DropAwareActionBlock<IStreamEvent>)typeof(UnaryVertex<int>)
                .GetField("_actionBlock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;

            try
            {
                Assert.True(await vertex.SendAsync(new StreamMessage<int>(42, 0)));
                await vertex.CallbackInvoked.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.True(vertex.Completion.IsFaulted, "Output completion remained pending after a downstream failure and throwing cancellation handler.");
                var flat = vertex.Completion.Exception!.Flatten().InnerExceptions;
                Assert.Contains(flat, exception => exception.Message == "downstream-failure");
                Assert.Contains(flat, exception => exception.Message == "cancellation-callback-failure");
                Assert.True(input.Completion.IsCompleted);
            }
            finally
            {
                vertex.Fault(new InvalidOperationException("test-cleanup"));
                await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                vertex.Registration.Dispose();
                await vertex.DisposeAsync();
            }
        }

        [Fact]
        public async Task EmitManyCheckedAsync_SingleAsyncEnumerableWhenOutputStopped_ReleasesFreshRentable()
        {
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 1 }, CancellationToken.None, () => 1);
            output.StopProducer();

            var fresh = new TrackedPayload(42);
            bool sent = await VertexOutput.EmitManyCheckedAsync(new SingleAsyncEnumerable<TrackedPayload>(fresh), output, 1, 0);
            Assert.False(sent);
            Assert.True(fresh.IsDisposed);
            AssertAllReturnedCleanly(new[] { fresh });

            output.Complete();
            await output.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }

        [Fact]
        public async Task UnaryVertex_OnRecieveReturnsNull_ReturnsInputRentable()
        {
            var vertex = new AuditUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 })
            {
                ReturnNullOnReceive = true
            };
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 4 });
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var input = new TrackedPayload(5);
            input.Rent(1);
            await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1));
            await Assert.ThrowsAsync<NullReferenceException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            AssertAllReturnedCleanly(new[] { input });
        }

        [Theory]
        [InlineData("multi")]
        [InlineData("multi-round")]
        public async Task MultipleInputVertices_InitialDataDoneWatermarkAndTrigger_AreBounded(string kind)
        {
            const int bound = 2;
            const int downstreamCap = 1;
            const int emitCount = 14;
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = downstreamCap });

            if (kind == "multi")
            {
                var vertex = new AuditMultiVertex(bound, emitCount) { NotifyAtEmit = downstreamCap + bound + 1 };
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                // Target 0 sends a watermark, then Target 1 sends InitialDataDoneEvent -> triggers bounded OnWatermark flush.
                var init = new InitWatermarksEvent(new HashSet<string> { "src" });
                await vertex.Targets[0].SendAsync(init);
                await vertex.Targets[1].SendAsync(init);
                Assert.IsType<InitWatermarksEvent>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));

                var wm = new Watermark("src", LongWatermarkValue.Create(10));
                await vertex.Targets[0].SendAsync(wm);
                await vertex.Targets[1].SendAsync(new InitialDataDoneEvent());
                await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref vertex.EmittedCount) < emitCount);

                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    sm.Data.Return();
                }
                Assert.IsType<Watermark>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));

                // Trigger path must also be bounded.
                vertex.EmittedCount = 0;
                vertex.ReachedNotify = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await vertex.QueueTrigger(new TriggerEvent("t", null));
                await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref vertex.EmittedCount) < emitCount);

                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    sm.Data.Return();
                }
                vertex.Targets[0].Complete();
                vertex.Targets[1].Complete();
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                AssertAllReturnedCleanly(vertex.Created);
            }
            else
            {
                var vertex = new AuditMultiRoundVertex(bound, emitCount, maxRound: 4) { NotifyAtEmit = downstreamCap + bound + 1 };
                vertex.Setup("stream", "op");
                vertex.LinkTo(downstream, new DataflowLinkOptions());
                vertex.CreateBlock();
                vertex.Link();
                await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

                var init = new InitWatermarksEvent(new HashSet<string> { "src" });
                await vertex.Targets[0].SendAsync(init);
                await vertex.Targets[1].SendAsync(init);
                Assert.IsType<InitWatermarksEvent>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));

                var wm = new Watermark("src", LongWatermarkValue.Create(10));
                await vertex.Targets[0].SendAsync(wm);
                await vertex.Targets[1].SendAsync(new InitialDataDoneEvent());
                await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref vertex.EmittedCount) < emitCount);

                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    sm.Data.Return();
                }
                Assert.IsType<Watermark>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));

                vertex.EmittedCount = 0;
                vertex.ReachedNotify = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await vertex.QueueTrigger(new TriggerEvent("t", null));
                await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref vertex.EmittedCount) < emitCount);

                for (int i = 0; i < emitCount; i++)
                {
                    var sm = Assert.IsType<StreamMessage<TrackedPayload>>(await downstream.ReceiveAsync(TimeSpan.FromSeconds(5)));
                    sm.Data.Return();
                }
                vertex.Targets[0].Complete();
                vertex.Targets[1].Complete();
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                AssertAllReturnedCleanly(vertex.Created);
            }
        }

        private sealed class TokenReadingUnaryVertex : UnaryVertex<int>
        {
            public CancellationToken CapturedToken { get; private set; }
            public override string DisplayName => "TokenReadingUnary";

            public TokenReadingUnaryVertex(ExecutionDataflowBlockOptions options) : base(options) { }

            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override IAsyncEnumerable<int> OnRecieve(int msg, long time) => EmptyAsyncEnumerable<int>.Instance;

            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient)
            {
                CapturedToken = CancellationToken;
                return Task.CompletedTask;
            }
        }

        [Fact]
        public async Task UnaryVertex_ReInitializeAfterDisposeAsyncWithoutCreateBlock_ProvidesLiveCancellationToken()
        {
            var vertex = new TokenReadingUnaryVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 });
            var handler = new StubVertexHandler();

            await vertex.Initialize("u1", 0, 0, handler, null);
            var firstToken = vertex.CapturedToken;
            Assert.True(firstToken.CanBeCanceled);
            Assert.False(firstToken.IsCancellationRequested);

            await vertex.DisposeAsync();
            Assert.True(firstToken.IsCancellationRequested);

            // Re-initializing directly after DisposeAsync (without CreateBlock) must not throw ObjectDisposedException.
            await vertex.Initialize("u1", 0, 0, handler, null);
            var secondToken = vertex.CapturedToken;
            Assert.True(secondToken.CanBeCanceled);
            Assert.False(secondToken.IsCancellationRequested);

            await vertex.DisposeAsync();
            Assert.True(secondToken.IsCancellationRequested);
        }

        // Pre-existing gap the round vertex closes with its funnel drain: a fault on one
        // input stops the shared block, a message another input already accepted stays in that input's buffer
        // and is cleared without being returned when the vertex token is cancelled.
        [Fact]
        public async Task MultiVertex_InputFault_ReturnsMessagesQueuedOnTheOtherInputs()
        {
            var vertex = new AuditMultiVertex(boundedCapacity: 1, emitCount: 3) { NotifyAtEmit = 3 };
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var busy = new TrackedPayload(100);
            busy.Rent(1);
            await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(busy, 1));
            // The third output waits for room, the block holds the first message
            await vertex.ReachedNotify.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var queued = new TrackedPayload(101);
            queued.Rent(1);
            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(queued, 1)).WaitAsync(TimeSpan.FromSeconds(10)));

            var inputFault = new InvalidOperationException("input fault");
            vertex.Targets[1].Fault(inputFault);
            var observedFault = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(inputFault, observedFault);
            Assert.True(vertex.Completion.IsFaulted);
            DrainDownstream(downstream);
            await vertex.DisposeAsync();
            await vertex.Targets[0].Completion.ContinueWith(_ => { }).WaitAsync(TimeSpan.FromSeconds(10));

            AssertAllReturnedCleanly(vertex.Created);
            AssertAllReturnedCleanly(new[] { busy });
            AssertAllReturnedCleanly(new[] { queued });
        }
    }

    [CollectionDefinition("BoundedOutputSourceStress", DisableParallelization = true)]
    public sealed class BoundedOutputSourceStressCollection { }

    [Collection("BoundedOutputSourceStress")]
    public class BoundedOutputSourceStressTests
    {
        [Fact]
        public async Task BoundedOutputSource_DekkerWakeupStress_NoLostWakeupsOrDeadlocks()
        {
            const int totalMessages = 20_000;
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 1,
                MaxDegreeOfParallelism = 1
            };
            var output = new BoundedOutputSource(options, CancellationToken.None);
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            output.LinkTo(downstream, new DataflowLinkOptions { PropagateCompletion = true });

            var producer = Task.Run(async () =>
            {
                for (int i = 0; i < totalMessages; i++)
                {
                    var msg = new StreamMessage<int>(i, i);
                    if (!output.TryPost(msg))
                    {
                        Assert.True(await output.SendSlowAsync(msg).ConfigureAwait(false));
                    }
                }
                output.Complete();
            });

            var consumer = Task.Run(async () =>
            {
                int expected = 0;
                while (await downstream.OutputAvailableAsync().ConfigureAwait(false))
                {
                    while (downstream.TryReceive(out var ev))
                    {
                        var sm = Assert.IsType<StreamMessage<int>>(ev);
                        Assert.Equal(expected++, sm.Data);
                    }
                }
                Assert.Equal(totalMessages, expected);
            });

            await Task.WhenAll(producer, consumer, output.Completion, downstream.Completion).WaitAsync(TimeSpan.FromSeconds(30));
        }

        [Fact]
        public async Task BoundedOutputSource_DekkerStopProducerRaceStress_NeverHangs()
        {
            for (int iter = 0; iter < 500; iter++)
            {
                using var cts = new CancellationTokenSource();
                var output = new BoundedOutputSource(
                    new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 },
                    cts.Token);
                Assert.True(output.TryPost(new StreamMessage<int>(0, 0)));

                var sendTask = Task.Run(() => output.SendSlowAsync(new StreamMessage<int>(1, 1)).AsTask());
                var cancelTask = Task.Run(() => cts.Cancel());

                await Task.WhenAll(sendTask, cancelTask).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(await sendTask);
                Assert.True(output.TryReceive(null, out _));
                output.Complete();
                await output.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        private sealed class StressRentable : IRentable
        {
            private int _refCount;
            private int _underflows;
            public int RefCount => Volatile.Read(ref _refCount);
            public bool HadUnderflow => Volatile.Read(ref _underflows) > 0;
            public void Rent(int count) => Interlocked.Add(ref _refCount, count);
            public void Return()
            {
                if (Interlocked.Decrement(ref _refCount) < 0)
                {
                    Interlocked.Increment(ref _underflows);
                }
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task CancelRacingInputFault_MustNotReplaceTheError(bool viaVertex)
        {
            using var cts = new CancellationTokenSource();
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                CancellationToken = cts.Token
            };
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var input = new ActionBlock<int>(async _ =>
            {
                entered.TrySetResult();
                await release.Task;
            }, options);
            var output = VertexOutput.CreateOutput<StressRentable>(options, cts.Token, () => 1);
            VertexOutput.LinkCompletion(input, output);

            var buffered = new StressRentable();
            buffered.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<StressRentable>(buffered, 1)));
            Assert.True(input.Post(1));
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var error = new InvalidOperationException("real error");
            try
            {
                if (viaVertex)
                {
                    output.RecordFault(error);
                    cts.Cancel();
                    ((IDataflowBlock)input).Fault(error);
                }
                else
                {
                    ((IDataflowBlock)input).Fault(error);
                    cts.Cancel();
                }
            }
            finally
            {
                release.TrySetResult();
            }

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => output.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(error, observed);
            Assert.True(output.Completion.IsFaulted);
            Assert.Equal(0, buffered.RefCount);
            Assert.False(buffered.HadUnderflow);
        }

        [Fact]
        public async Task SplitStepCancelBetweenMarkInputCompletedAndEndSource_MustNotReplaceTheError()
        {
            using var cts = new CancellationTokenSource();
            var options = new ExecutionDataflowBlockOptions { BoundedCapacity = 4, CancellationToken = cts.Token };
            var output = VertexOutput.CreateOutput<StressRentable>(options, cts.Token, () => 1);
            var buffered = new StressRentable();
            buffered.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<StressRentable>(buffered, 1)));

            var error = new InvalidOperationException("split-step-real-error");
            Assert.True(output.MarkInputCompleted(Task.FromException(error), out var fault));
            Assert.Same(error, fault);

            // Cancel fires between MarkInputCompleted and EndSource; must not turn the fault into Canceled.
            cts.Cancel();
            output.EndSource(fault);

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => output.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(error, observed);
            Assert.Equal(0, buffered.RefCount);
            Assert.False(buffered.HadUnderflow);
        }

        // the vertices build the input and the output from the same options, so the
        // stream's cancel also cancels the input block. A cancel landing inside FaultVertex, after
        // RecordFault and before inputBlock.Fault, makes the input decline without the exception and
        // complete Canceled. The recorded fault must still win.
        [Fact]
        public async Task CancelInsideFaultVertex_SharedToken_MustNotReplaceTheError()
        {
            using var cts = new CancellationTokenSource();
            var options = new ExecutionDataflowBlockOptions { CancellationToken = cts.Token };
            var input = new ActionBlock<int>(_ => { }, options);
            var output = new BoundedOutputSource(options, cts.Token);
            VertexOutput.LinkCompletion(input, output);
            var error = new InvalidOperationException("real error");

            // FaultVertex split at the point the cancel can land
            output.RecordFault(error);
            cts.Cancel();
            ((IDataflowBlock)input).Fault(error);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => input.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            var observed = await Record.ExceptionAsync(() => output.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(error, observed);
        }
    }
}
