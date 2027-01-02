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

using DataflowStream.dataflow.Internal;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Base.Exceptions;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Metrics.Internal;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Channels;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class VertexLostErrorsTests
    {
        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("red-test"), new TagList(), () => "test");
            public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => null!;
            public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
            public Task FailAndRollback(Exception? exception = null, long? restoreVersion = default) => Task.CompletedTask;
        }

        private sealed class TrackedPayload : IRentable
        {
            private int _refCount;
            private int _totalRents;
            private int _totalReturns;
            private int _underflows;

            public TrackedPayload(int id) => Id = id;
            public int Id { get; }
            public int RefCount => Volatile.Read(ref _refCount);
            public int TotalRents => Volatile.Read(ref _totalRents);
            public int TotalReturns => Volatile.Read(ref _totalReturns);
            public bool HadUnderflow => Volatile.Read(ref _underflows) > 0;

            public void Rent(int count)
            {
                Interlocked.Add(ref _refCount, count);
                Interlocked.Add(ref _totalRents, count);
            }

            public void Return()
            {
                Interlocked.Increment(ref _totalReturns);
                if (Interlocked.Decrement(ref _refCount) < 0)
                {
                    Interlocked.Increment(ref _underflows);
                }
            }
        }

        private sealed class ThrowingSecondTarget : ITargetBlock<IStreamEvent>
        {
            private readonly Exception _toThrow;
            public ThrowingSecondTarget(Exception toThrow) => _toThrow = toThrow;
            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }

            public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, IStreamEvent messageValue, ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
            {
                throw _toThrow;
            }
        }

        private sealed class TestMultiVertex : MultipleInputVertex<TrackedPayload>
        {
            public Func<Task>? OnCheckpointFunc { get; set; }
            public Channel<string>? TriggersReceived { get; set; }
            public override string DisplayName => "test-multi";

            public TestMultiVertex(int targets, ExecutionDataflowBlockOptions options)
                : base(targets, options)
            {
            }

            public ControlTargetLease? LeaseForTests => CurrentControlTargetLease;
            public override Task OnCheckpoint() => OnCheckpointFunc?.Invoke() ?? Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
                => EmptyAsyncEnumerable<TrackedPayload>.Instance;

            public override IAsyncEnumerable<TrackedPayload> OnTrigger(string name, object? state)
            {
                TriggersReceived?.Writer.TryWrite(name);
                return EmptyAsyncEnumerable<TrackedPayload>.Instance;
            }
        }

        private sealed class TestMultiRoundVertex : MultipleInputRoundVertex<TrackedPayload>
        {
            public Func<Task>? OnCheckpointFunc { get; set; }
            public Channel<string>? TriggersReceived { get; set; }
            public override string DisplayName => "test-multi-round";

            public TestMultiRoundVertex(int targets, ExecutionDataflowBlockOptions options)
                : base(targets, options)
            {
            }

            public ControlTargetLease? LeaseForTests => CurrentControlTargetLease;
            public override Task OnCheckpoint() => OnCheckpointFunc?.Invoke() ?? Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
                => EmptyAsyncEnumerable<TrackedPayload>.Instance;

            public override IAsyncEnumerable<TrackedPayload> OnTrigger(string name, object? state)
            {
                TriggersReceived?.Writer.TryWrite(name);
                return EmptyAsyncEnumerable<TrackedPayload>.Instance;
            }
        }

        private sealed class TestFixedPointVertex : FixedPointVertex<string>
        {
            public readonly TaskCompletionSource<string> FeedbackReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public override string DisplayName => "test-fixed-point";

            public TestFixedPointVertex()
                : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 10, MaxDegreeOfParallelism = 1 })
            {
            }

            public override bool NoReadSourceInLoop() => true;

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnIngressRecieve(string data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnFeedbackRecieve(string data, long time)
            {
                FeedbackReceived.TrySetResult(data);
                return EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
            }

            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        }

        private static async Task WaitUntilAsync(Func<bool> condition, string failureMessage)
        {
            var deadline = Stopwatch.StartNew();
            while (!condition())
            {
                if (deadline.Elapsed > TimeSpan.FromSeconds(5))
                {
                    Assert.Fail(failureMessage);
                }
                await Task.Delay(5);
            }
        }

        private static async Task StartAsync(IStreamVertex vertex)
        {
            vertex.Setup("stream", "op");
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);
        }

        // Red test for P0 Finding 1: BoundedOutputSource.MarkInputCompleted ignores _pendingFault
        // when input shares options.CancellationToken and completes IsCanceled.
        [Fact]
        public async Task BoundedOutputSource_SharedTokenInputCanceledWithPendingFault_MustFaultNotCancel()
        {
            using var cts = new CancellationTokenSource();
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1,
                CancellationToken = cts.Token
            };
            var input = new ActionBlock<int>(_ => { }, options);
            var output = VertexOutput.CreateOutput<TrackedPayload>(options, cts.Token, () => 1);
            VertexOutput.LinkCompletion(input, output);

            var buffered = new TrackedPayload(1);
            buffered.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<TrackedPayload>(buffered, 1)));

            // Deterministically simulate FaultVertex racing CancelPendingOperations / cts.Cancel():
            // RecordFault stores _pendingFault, then cts.Cancel() cancels input before input.Fault runs.
            var realError = new InvalidOperationException("real-vertex-error");
            output.RecordFault(realError);
            cts.Cancel();
            ((IDataflowBlock)input).Fault(realError);

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => output.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(realError, observed);
            Assert.True(output.Completion.IsFaulted);
            Assert.Equal(0, buffered.RefCount);
            Assert.False(buffered.HadUnderflow);
        }

        // Red test for P0 Finding 2: MultipleInputVertex.Fault and MultipleInputRoundVertex.Fault
        // call CancelSafe(tokenSource) before faulting, converting faults into Canceled in DOP=1 and DOP>1.
        [Theory]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        public async Task MultipleInputVertices_Fault_MustFaultWithExceptionNotCancel(bool useRoundVertex, int maxDop)
        {
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 10,
                MaxDegreeOfParallelism = maxDop
            };
            IStreamVertex vertex = useRoundVertex
                ? new TestMultiRoundVertex(2, options)
                : new TestMultiVertex(2, options);

            await StartAsync(vertex);

            var expected = new InvalidOperationException("direct-vertex-fault");
            vertex.Fault(expected);

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(expected, observed);
            Assert.True(vertex.Completion.IsFaulted);

            await vertex.DisposeAsync();
        }

        // Red test for P0 Finding 3: Input target fault deadlocks when the vertex is paused at PauseGate.
        [Theory]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        public async Task MultipleInputVertices_InputFaultWhilePaused_MustFaultWithoutDeadlock(bool useRoundVertex, int maxDop)
        {
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 10,
                MaxDegreeOfParallelism = maxDop
            };
            MultipleInputTargetHolder[] targets;
            IStreamVertex vertex;
            if (useRoundVertex)
            {
                var rv = new TestMultiRoundVertex(2, options);
                vertex = rv;
                targets = rv.Targets;
            }
            else
            {
                var mv = new TestMultiVertex(2, options);
                vertex = mv;
                targets = mv.Targets;
            }

            await StartAsync(vertex);
            vertex.Pause();

            var sentField = vertex.GetType().BaseType!
                .GetField("_targetSentDataSinceLastWatermark", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var sentData = (bool[])sentField.GetValue(vertex)!;
            sentData[0] = false;

            var pausedPayload = new TrackedPayload(99);
            pausedPayload.Rent(1);
            Assert.True(await targets[0].SendAsync(new StreamMessage<TrackedPayload>(pausedPayload, 1)));
            await WaitUntilAsync(() => Volatile.Read(ref sentData[0]), "Message did not enter actor.");

            var upstreamError = new InvalidOperationException("upstream-input-fault");
            targets[1].Fault(upstreamError);
            await Assert.ThrowsAsync<InvalidOperationException>(
                () => targets[1].Completion.WaitAsync(TimeSpan.FromSeconds(5)));

            try
            {
                // Must fault promptly instead of hanging forever at PauseGate.
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.True(vertex.Completion.IsFaulted, $"Expected IsFaulted but got {vertex.Completion.Status}.");
                Assert.Same(upstreamError, ex);
            }
            finally
            {
                // Ensure cleanup cannot hang the test runner after a red failure.
                vertex.Resume();
                vertex.Fault(new InvalidOperationException("cleanup"));
                try { await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(2)); } catch { }
                await vertex.DisposeAsync();
            }
            Assert.Equal(0, pausedPayload.RefCount);
            Assert.False(pausedPayload.HadUnderflow);
        }

        // Red test for P0 Finding 4: FixedPointVertex still uses PropagateCompletion = true on both inputs,
        // closing the transform block on first completed input and silently dropping faults on the other.
        [Fact]
        public async Task FixedPointVertex_CompletedInputLeavesOtherInputOpen_AndSubsequentFaultFaultsVertex()
        {
            var vertex = new TestFixedPointVertex();
            await StartAsync(vertex);

            vertex.IngressTarget.Complete();
            await vertex.IngressTarget.Completion.WaitAsync(TimeSpan.FromSeconds(5));

            // Feedback input must still be open, able to process messages, and able to fault the vertex.
            var feedbackError = new InvalidOperationException("feedback-fault");
            vertex.FeedbackTarget.Fault(feedbackError);

            var ex = await Assert.ThrowsAnyAsync<Exception>(
                () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(vertex.Completion.IsFaulted, $"Expected IsFaulted but got {vertex.Completion.Status}.");
            Assert.Contains("feedback-fault", ex.ToString());

            await vertex.DisposeAsync();
        }

        // Red test for P1 Finding 5 (Path A): BoundedOutputSource.Complete() ignores _terminalSignaled
        // and resolves RanToCompletion when racing between MarkInputCompleted(faulted) and EndSource(fault).
        [Fact]
        public async Task BoundedOutputSource_CompleteRacingMarkInputCompletedFault_MustNotResolveRanToCompletion()
        {
            var input = new ActionBlock<int>(_ => { });
            var output = new BoundedOutputSource(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 4 },
                CancellationToken.None);
            output.AttachInput(input, null);

            var realError = new InvalidOperationException("settled-input-fault");
            bool shouldEnd = output.MarkInputCompleted(Task.FromException(realError), out var fault);
            Assert.True(shouldEnd);
            Assert.Same(realError, fault);

            // Simulate concurrent output.Complete() attempting to settle _source before EndSource(fault) runs.
            output.Complete();
            Assert.False(output.Completion.IsCompleted);
            output.EndSource(fault);

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => output.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(realError, observed);
            Assert.True(output.Completion.IsFaulted);
        }

        // Red test for P1 Finding 5 (Path C): Standalone BoundedOutputSource ignores options.CancellationToken
        // and resolves RanToCompletion when Complete() is called after cancellation.
        [Fact]
        public async Task BoundedOutputSource_StandaloneCancelThenComplete_MustCancelNotRunToCompletion()
        {
            using var cts = new CancellationTokenSource();
            var output = new BoundedOutputSource(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 4, CancellationToken = cts.Token },
                CancellationToken.None);

            cts.Cancel();
            output.Complete();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => output.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(output.Completion.IsCanceled);
        }

        // Red test for P1 Finding 6a: OnSourceException leaves _terminalSignaled == false, so after input
        // completes, a late RecordFault(BlockStopException) appends BlockStopException onto the real fault.
        [Fact]
        public async Task BoundedOutputSource_OnSourceExceptionFollowedByLateRecordFault_MustNotAppendSecondFault()
        {
            var downstreamError = new InvalidOperationException("real-downstream-error");
            var inputGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var inputEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var gatedInput = new ActionBlock<int>(async _ =>
            {
                inputEntered.TrySetResult();
                await inputGate.Task;
            });
            var sourceFaultedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var gatedOutput = new BoundedOutputSource(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 4 },
                CancellationToken.None);
            gatedOutput.AttachInput(gatedInput, () => sourceFaultedTcs.TrySetResult());
            gatedOutput.LinkTo(new ThrowingSecondTarget(downstreamError), new DataflowLinkOptions());

            Assert.True(gatedInput.Post(1));
            await inputEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(gatedOutput.TryPost(new StreamMessage<int>(1, 1)));
            await sourceFaultedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(gatedOutput.SourceFaulted);

            // Release gatedInput so it finishes faulted with s_sourceFaultAbort.
            inputGate.TrySetResult();
            await Assert.ThrowsAnyAsync<Exception>(() => gatedInput.Completion.WaitAsync(TimeSpan.FromSeconds(5)));

            // MarkInputCompleted runs: sees _sourceFaulted == true, returns false, leaves _terminalSignaled == false!
            Assert.False(gatedOutput.MarkInputCompleted(gatedInput.Completion, out _));

            // A concurrent teardown calls RecordFault(BlockStopException) before CompleteFromInput finishes:
            gatedOutput.RecordFault(new BlockStopException("shutdown"));
            gatedOutput.CompleteFromInput();

            await Assert.ThrowsAnyAsync<Exception>(() => gatedOutput.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            var innerExceptions = gatedOutput.Completion.Exception!.Flatten().InnerExceptions;
            Assert.DoesNotContain(innerExceptions, ex => ex is BlockStopException);
            Assert.Single(innerExceptions);
            Assert.Same(downstreamError, innerExceptions[0]);
        }

        // Red test for P1 Finding 6c: BoundedOutputSource.Fault(null!) silently cancels instead of throwing ArgumentNullException.
        [Fact]
        public void BoundedOutputSource_StandaloneFaultNull_MustThrowArgumentNullException()
        {
            var output = new BoundedOutputSource(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 4 },
                CancellationToken.None);

            Assert.Throws<ArgumentNullException>(() => output.Fault(null!));
        }

        // Red test for P1 Finding 7: MultipleInputVertex / MultipleInputRoundVertex discard the cloned
        // ExecutionDataflowBlockOptions and mutate caller's options.CancellationToken in place.
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task MultipleInputVertices_ConstructorAndCreateBlock_MustNotMutateCallerOptions(bool useRoundVertex)
        {
            using var callerCts = new CancellationTokenSource();
            var sharedOptions = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1,
                EnsureOrdered = false,
                CancellationToken = callerCts.Token
            };

            IStreamVertex vertex = useRoundVertex
                ? new TestMultiRoundVertex(2, sharedOptions)
                : new TestMultiVertex(2, sharedOptions);

            await StartAsync(vertex);

            // Caller-owned options must never be mutated in place.
            Assert.Equal(callerCts.Token, sharedOptions.CancellationToken);
            Assert.False(sharedOptions.EnsureOrdered);

            await vertex.DisposeAsync();

            // Even after disposing vertex, caller's options must still carry callerCts.Token (not a disposed/canceled internal CTS).
            Assert.False(sharedOptions.CancellationToken.IsCancellationRequested);
        }

        // Red test for P1 Finding 8: MultipleInputTarget drops buffered IRentable payloads without returning them on fault.
        [Fact]
        public async Task MultipleInputTarget_FaultWithBufferedRentable_MustReturnRentable()
        {
            var target = new MultipleInputTarget<IStreamEvent>(0, new DataflowBlockOptions { BoundedCapacity = 4 });
            var payload = new TrackedPayload(7);
            payload.Rent(1);

            Assert.True(await target.SendAsync(new StreamMessage<TrackedPayload>(payload, 1)));
            Assert.Equal(1, target.Count);

            ((IDataflowBlock)target).Fault(new InvalidOperationException("target-fault"));
            await Assert.ThrowsAsync<InvalidOperationException>(
                () => target.Completion.WaitAsync(TimeSpan.FromSeconds(5)));

            Assert.False(payload.HadUnderflow);
            Assert.Equal(0, payload.RefCount);
        }

        // Red test for P1 Finding 9: Once input 0 completes while input 1 stays open, ControlTargetLease
        // (hardcoded to _targetHolders[0]) rejects SendAsync while IsStoppingOrTerminal is false (causing
        // OuterIdleNotifier to fault a healthy vertex), and QueueTrigger silently drops triggers.
        [Theory]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        public async Task MultipleInputVertices_InputZeroCompletesWhileOtherOpen_ControlTargetLeaseAndQueueTriggerRemainUsable(bool useRoundVertex, int maxDop)
        {
            var options = new ExecutionDataflowBlockOptions { BoundedCapacity = 10, MaxDegreeOfParallelism = maxDop };
            MultipleInputTargetHolder[] targets;
            ControlTargetLease? lease;
            var triggers = Channel.CreateUnbounded<string>();
            IStreamVertex vertex;

            if (useRoundVertex)
            {
                var rv = new TestMultiRoundVertex(2, options) { TriggersReceived = triggers };
                await StartAsync(rv);
                vertex = rv;
                targets = rv.Targets;
                lease = rv.LeaseForTests;
            }
            else
            {
                var mv = new TestMultiVertex(2, options) { TriggersReceived = triggers };
                await StartAsync(mv);
                vertex = mv;
                targets = mv.Targets;
                lease = mv.LeaseForTests;
            }

            Assert.NotNull(lease);

            // Input 0 finishes while input 1 remains open.
            targets[0].Complete();
            await targets[0].Completion.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(vertex.Completion.IsCompleted);
            Assert.False(lease!.IsStoppingOrTerminal);

            // OuterIdleNotifier posts through ControlTargetLease and faults the vertex if accepted == false while !IsStoppingOrTerminal.
            bool accepted = await lease.SendAsync(new TriggerEvent("idle", null), CancellationToken.None);
            Assert.True(accepted, "ControlTargetLease rejected SendAsync while vertex is healthy and not stopping/terminal.");
            Assert.Equal("idle", await triggers.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(2)));

            await vertex.QueueTrigger(new TriggerEvent("scheduled", null));
            Assert.Equal("scheduled", await triggers.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(2)));

            targets[1].Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            await vertex.DisposeAsync();
        }

        private sealed class ThrowingRoundCostVertex : MultipleInputRoundVertex<TrackedPayload>
        {
            public ThrowingRoundCostVertex()
                : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 8, MaxDegreeOfParallelism = 1 })
            {
            }

            public override string DisplayName => "throwing-round-cost";
            protected override int MaxRoundMessages => 4;
            protected override long RoundCost(TrackedPayload message) => throw new InvalidOperationException("round-cost-boom");
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
                => EmptyAsyncEnumerable<TrackedPayload>.Instance;
        }

        [Fact]
        public async Task MultipleInputRoundVertex_TakeRoundCostThrow_ReturnsInputRentableAndFaults()
        {
            var vertex = new ThrowingRoundCostVertex();
            await StartAsync(vertex);
            var payload = new TrackedPayload(22);
            payload.Rent(1);

            await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(payload, 1));
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Equal("round-cost-boom", ex.Message);

            await vertex.DisposeAsync();
            Assert.Equal(0, payload.RefCount);
            Assert.False(payload.HadUnderflow);
        }

        [Fact]
        public async Task EmitPausedAsync_ZeroLinksWithRentable_ReturnsAndDoesNotPostDisposedPayload()
        {
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 4 },
                CancellationToken.None,
                () => 0);
            var pauseGate = new PauseGate();
            pauseGate.Pause();

            var input = new TrackedPayload(23);
            input.Rent(1);
            var emitted = new TrackedPayload(24);
            var emitTask = VertexOutput.EmitDataAsync(
                new SingleAsyncEnumerable<TrackedPayload>(emitted),
                output,
                input,
                linkCount: 0,
                time: 1,
                pauseGate,
                CancellationToken.None);

            pauseGate.Resume();
            await emitTask.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.False(output.TryReceive(null, out _));
            Assert.Equal(0, input.RefCount);
            Assert.Equal(0, emitted.RefCount);
            Assert.False(input.HadUnderflow);
            Assert.False(emitted.HadUnderflow);
            output.Complete();
            await output.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        }

        [Theory]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        public async Task InputFaultImmediatelyFollowedByCancelPendingOperations_EndsFaultedNotCanceled(bool useRoundVertex, int maxDop)
        {
            var options = new ExecutionDataflowBlockOptions { BoundedCapacity = 10, MaxDegreeOfParallelism = maxDop };
            MultipleInputTargetHolder[] targets;
            IStreamVertex vertex;
            if (useRoundVertex)
            {
                var rv = new TestMultiRoundVertex(2, options);
                vertex = rv;
                targets = rv.Targets;
            }
            else
            {
                var mv = new TestMultiVertex(2, options);
                vertex = mv;
                targets = mv.Targets;
            }

            await StartAsync(vertex);
            var expected = new InvalidOperationException("target-fault-beats-cancel");
            targets[1].Fault(expected);
            _ = ((IStreamVertexCancellation)vertex).CancelPendingOperations();

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(expected, observed);
            await vertex.DisposeAsync();
        }

        [Theory]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        public async Task QuiesceCurrentForegroundWithFault_EndsFaultedNotRanToCompletion(bool useRoundVertex, int maxDop)
        {
            var options = new ExecutionDataflowBlockOptions { BoundedCapacity = 10, MaxDegreeOfParallelism = maxDop };
            var expected = new InvalidOperationException("quiesce-fault");
            if (useRoundVertex)
            {
                var rv = new TestMultiRoundVertex(2, options);
                await StartAsync(rv);
                await rv.QuiesceCurrentForegroundAsync(expected);
                var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => rv.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Same(expected, observed);
                await rv.DisposeAsync();
            }
            else
            {
                var mv = new TestMultiVertex(2, options);
                await StartAsync(mv);
                await mv.QuiesceCurrentForegroundAsync(expected);
                var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => mv.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Same(expected, observed);
                await mv.DisposeAsync();
            }
        }

        private sealed class SimpleIngress : IngressVertex<string>
        {
            public SimpleIngress() : base(new DataflowBlockOptions()) { }
            public override string DisplayName => "simple-ingress";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class SimpleEgress : EgressVertex<string>
        {
            public Func<string, Task>? ReceiveFunc { get; set; }
            public SimpleEgress() : base(new ExecutionDataflowBlockOptions()) { }
            public override string DisplayName => "simple-egress";
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task OnRecieve(string msg, long time) => ReceiveFunc?.Invoke(msg) ?? Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class NeverScheduleTaskScheduler : TaskScheduler
        {
            public int QueueCount;
            protected override void QueueTask(Task task)
            {
                Interlocked.Increment(ref QueueCount);
                throw new InvalidOperationException("OfferAsyncIfNecessaryWithValueLock must not run once _completionReserved is set.");
            }
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
        }

        private sealed class CaptureFailureListener : IFailureListener
        {
            public TaskCompletionSource<Exception?> Failed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public void OnFailure(StreamFailureNotification notification) => Failed.TrySetResult(notification.Exception);
        }

        [Fact]
        public async Task StreamContext_MixedAggregateWithBlockStopException_IsNotIgnoredAndWatcherSurvivesNonFaultedCompletion()
        {
            var source = new SimpleIngress();
            var sink = new SimpleEgress();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = false });
            var listener = new CaptureFailureListener();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("f27-watcher-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddFailureListener(listener)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = (StreamContext)typeof(FlowtideDotNet.Base.Engine.DataflowStream)
                .GetField("streamContext", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(stream)!;
            try
            {
                var isBlockStop = typeof(StreamContext).GetMethod("IsBlockStopException", BindingFlags.NonPublic | BindingFlags.Instance)!;
                Assert.True((bool)isBlockStop.Invoke(context, new object?[] { new BlockStopException("stop") })!);
                Assert.True((bool)isBlockStop.Invoke(context, new object?[] { new AggregateException(new BlockStopException("a"), new BlockStopException("b")) })!);
                Assert.False((bool)isBlockStop.Invoke(context, new object?[] { new AggregateException() })!);
                Assert.False((bool)isBlockStop.Invoke(context, new object?[] { new AggregateException(new InvalidOperationException("real"), new BlockStopException("stop")) })!);

                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilAsync(() => stream.State == StreamStateValue.Running, "Stream did not enter Running.");

                // First block completes cleanly without faulting; watcher must stay armed for remaining blocks.
                source.Complete();
                try
                {
                    await source.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                }
                catch (OperationCanceledException)
                {
                    // RunningStreamState starts InitializationCompleted asynchronously after entering Running;
                    // if Complete() lands while that task is still in flight, IngressVertex.Completion ends
                    // Canceled (non-faulted), which is still a valid non-faulted completion for the watcher.
                }
                Assert.False(source.Completion.IsFaulted);
                Assert.False(listener.Failed.Task.IsCompleted);

                // Second block subsequently faults; stream must observe the failure.
                var lateError = new InvalidOperationException("late-sink-fault");
                sink.Fault(lateError);
                var reported = await listener.Failed.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(reported);
                Assert.Contains("late-sink-fault", reported!.ToString());
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task SourceCore_PostDecliningCheckEnqueue_ReturnsRentablesAcrossCancelCompleteAndThrowingDropCallback()
        {
            // Case 1: Late enqueue arriving after CancelSource() has already drained SourceCore.
            {
                using var cts = new CancellationTokenSource();
                var output = VertexOutput.CreateOutput<TrackedPayload>(
                    new ExecutionDataflowBlockOptions { BoundedCapacity = 4, CancellationToken = cts.Token },
                    cts.Token,
                    () => 1);
                var source = (SourceCore<IStreamEvent>)typeof(BoundedOutputSource)
                    .GetField("_source", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .GetValue(output)!;

                output.CancelSource();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => output.Completion.WaitAsync(TimeSpan.FromSeconds(5)));

                var late = new TrackedPayload(1);
                late.Rent(1);
                Assert.True(source.TryAddMessageAfterDecliningCheckForTests(new StreamMessage<TrackedPayload>(late, 1)));
                Assert.Equal(0, late.RefCount);
                Assert.False(late.HadUnderflow);
                Assert.Equal(1, late.TotalReturns);
            }

            // Case 2: Late enqueue arriving after normal Complete() already reserved completion and drained.
            {
                var output = VertexOutput.CreateOutput<TrackedPayload>(
                    new ExecutionDataflowBlockOptions { BoundedCapacity = 4 },
                    CancellationToken.None,
                    () => 1);
                var source = (SourceCore<IStreamEvent>)typeof(BoundedOutputSource)
                    .GetField("_source", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .GetValue(output)!;

                output.Complete();
                await output.Completion.WaitAsync(TimeSpan.FromSeconds(5));

                var late = new TrackedPayload(2);
                late.Rent(1);
                Assert.True(source.TryAddMessageAfterDecliningCheckForTests(new StreamMessage<TrackedPayload>(late, 2)));
                Assert.Equal(0, late.RefCount);
                Assert.Equal(1, late.TotalReturns);
            }

            // Case 3: Throwing drop callback in post-drain TryAddMessage is contained without escaping TryPost.
            {
                int dropCalls = 0;
                var output = new BoundedOutputSource(
                    new ExecutionDataflowBlockOptions { BoundedCapacity = 4 },
                    CancellationToken.None,
                    onMessagesDropped: _ =>
                    {
                        Interlocked.Increment(ref dropCalls);
                        throw new InvalidOperationException("drop-boom");
                    });
                var source = (SourceCore<IStreamEvent>)typeof(BoundedOutputSource)
                    .GetField("_source", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .GetValue(output)!;

                output.CancelSource();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => output.Completion.WaitAsync(TimeSpan.FromSeconds(5)));

                Assert.True(source.TryAddMessageAfterDecliningCheckForTests(new TriggerEvent("late", null)));
                Assert.Equal(1, Volatile.Read(ref dropCalls));
            }

            // Case 4: Exact _completionReserved && !_completionDrained window (before CompleteBlockOncePossible runs).
            // TryAddMessageAfterDecliningCheck must return true WITHOUT invoking OfferAsyncIfNecessaryWithValueLock,
            // leaving the item for CompleteBlockOncePossible to drain and return its rent once.
            {
                var scheduler = new NeverScheduleTaskScheduler();
                var output = VertexOutput.CreateOutput<TrackedPayload>(
                    new ExecutionDataflowBlockOptions { BoundedCapacity = 4, TaskScheduler = scheduler },
                    CancellationToken.None,
                    () => 1);
                output.LinkTo(new BufferBlock<IStreamEvent>(), new DataflowLinkOptions());

                var source = (SourceCore<IStreamEvent>)typeof(BoundedOutputSource)
                    .GetField("_source", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .GetValue(output)!;
                var decliningField = typeof(SourceCore<IStreamEvent>)
                    .GetField("_decliningPermanently", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var reservedField = typeof(SourceCore<IStreamEvent>)
                    .GetField("_completionReserved", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var completeOnceMethod = typeof(SourceCore<IStreamEvent>)
                    .GetMethod("CompleteBlockOncePossible", BindingFlags.Instance | BindingFlags.NonPublic)!;

                decliningField.SetValue(source, true);
                reservedField.SetValue(source, true);

                var late = new TrackedPayload(4);
                late.Rent(1);
                Assert.True(source.TryAddMessageAfterDecliningCheckForTests(new StreamMessage<TrackedPayload>(late, 4)));
                Assert.Equal(0, Volatile.Read(ref scheduler.QueueCount));
                Assert.Equal(1, late.RefCount);

                // Now CompleteBlockOncePossible runs and drains the queued item cleanly.
                completeOnceMethod.Invoke(source, null);
                await output.Completion.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(0, late.RefCount);
                Assert.Equal(1, late.TotalReturns);
                Assert.False(late.HadUnderflow);
            }
        }

        [Fact]
        public async Task FixedPointVertex_IngressOnlyCompletionLeavesFeedbackOpen_AndCompleteResolvesRanToCompletion()
        {
            var vertex = new TestFixedPointVertex();
            await StartAsync(vertex);

            // Completing IngressTarget alone must leave FeedbackTarget open and processing.
            vertex.IngressTarget.Complete();
            await vertex.IngressTarget.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(vertex.Completion.IsCompleted);

            Assert.True(await vertex.FeedbackTarget.SendAsync(new StreamMessage<string>("fb-item", 1)));
            Assert.Equal("fb-item", await vertex.FeedbackReceived.Task.WaitAsync(TimeSpan.FromSeconds(5)));

            // Graceful Complete() completes both inputs and resolves Completion as RanToCompletion.
            vertex.Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(TaskStatus.RanToCompletion, vertex.Completion.Status);
            await vertex.DisposeAsync();
        }

        private sealed class CountingFailureListener : IFailureListener
        {
            private int _count;
            public int Count => Volatile.Read(ref _count);
            public TaskCompletionSource<Exception?> FirstFailure { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public void OnFailure(StreamFailureNotification notification)
            {
                Interlocked.Increment(ref _count);
                FirstFailure.TrySetResult(notification.Exception);
            }
        }

        [Fact]
        public async Task StartStreamState_MultiVertexFaultInSameGeneration_NotifiesFailureListenerOnce()
        {
            var source = new SimpleIngress();
            var sink = new SimpleEgress();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            var listener = new CountingFailureListener();
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("f52-dedupe-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .AddFailureListener(listener)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilAsync(() => stream.State == StreamStateValue.Running, "Stream did not enter Running.");

                // Faulting source propagates to sink too; both vertices fault in the same generation,
                // but the failure listener must be notified only once for that generation.
                var context = (StreamContext)typeof(FlowtideDotNet.Base.Engine.DataflowStream)
                    .GetField("streamContext", BindingFlags.NonPublic | BindingFlags.Instance)!
                    .GetValue(stream)!;
                var onFailureTask = context._onFailureTask;
                Assert.NotNull(onFailureTask);

                source.Fault(new InvalidOperationException("multi-fault-boom"));
                var first = await listener.FirstFailure.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(first);
                await Assert.ThrowsAnyAsync<Exception>(() => source.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                await Assert.ThrowsAnyAsync<Exception>(() => sink.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
                await onFailureTask!.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, listener.Count);
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        private sealed class SecondItemRoundCostThrowVertex : MultipleInputRoundVertex<TrackedPayload>
        {
            public readonly Exception CostError = new InvalidOperationException("second-item-round-cost-boom");
            public readonly TaskCompletionSource GateEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource GateRelease = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private int _costCalls;

            public SecondItemRoundCostThrowVertex() : base(2, new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 8,
                MaxDegreeOfParallelism = 1
            }) { }

            public override string DisplayName => "second-item-cost-throw";
            protected override int MaxRoundMessages => 4;
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            protected override long RoundCost(TrackedPayload message)
            {
                if (message.Id == 0)
                {
                    return 1;
                }
                if (Interlocked.Increment(ref _costCalls) == 2)
                {
                    throw CostError;
                }
                return 1;
            }

            public override async IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
            {
                if (msg.Id == 0)
                {
                    GateEntered.TrySetResult();
                    await GateRelease.Task.ConfigureAwait(false);
                }
                yield break;
            }
        }

        [Fact]
        public async Task MultipleInputRoundVertex_TakeRoundCostThrowsOnSecondItem_ReturnsAllRentables()
        {
            var vertex = new SecondItemRoundCostThrowVertex();
            await StartAsync(vertex);

            var gate = new TrackedPayload(0); gate.Rent(1);
            var first = new TrackedPayload(1); first.Rent(1);
            var second = new TrackedPayload(2); second.Rent(1);

            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(gate, 0)));
            await vertex.GateEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(first, 1)));
            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(second, 2)));

            var funnel = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<TrackedPayload>)
                .GetField("_funnel", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(vertex)!;
            await WaitUntilAsync(() => funnel.Count == 2, "Expected both messages queued in funnel.");

            vertex.GateRelease.TrySetResult();

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(vertex.CostError, observed);
            await vertex.DisposeAsync();

            Assert.Equal(0, gate.RefCount);
            Assert.Equal(0, first.RefCount);
            Assert.Equal(0, second.RefCount);
            Assert.False(first.HadUnderflow);
            Assert.False(second.HadUnderflow);
        }

        [Theory]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        public async Task MultipleInputVertices_FaultWithThrowingCancelCallback_PreservesOriginalFault(bool useRoundVertex, int maxDop)
        {
            var options = new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = maxDop };
            IStreamVertex vertex = useRoundVertex
                ? new TestMultiRoundVertex(2, options)
                : new TestMultiVertex(2, options);
            await StartAsync(vertex);

            var ctsField = vertex.GetType().BaseType!
                .GetField("tokenSource", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var cts = (CancellationTokenSource)ctsField.GetValue(vertex)!;
            using var throwingReg = cts.Token.Register(() => throw new InvalidOperationException("cancel-callback-boom"));

            var expected = new InvalidOperationException("primary-fault-must-survive");
            vertex.Fault(expected);

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(expected, observed);
            await vertex.DisposeAsync();
        }

        [Fact]
        public async Task EgressVertex_Fault_PreservesFaultOverOwnCancellation()
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var egress = new SimpleEgress
            {
                ReceiveFunc = async _ =>
                {
                    entered.TrySetResult();
                    await release.Task.ConfigureAwait(false);
                }
            };
            egress.Setup("stream", "egress");
            egress.CreateBlock();
            await egress.Initialize("egress", 0, 0, new StubVertexHandler(), null);

            var ctsField = typeof(EgressVertex<string>)
                .GetField("_cancellationTokenSource", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var cts = (CancellationTokenSource)ctsField.GetValue(egress)!;
            using var throwingReg = cts.Token.Register(() => throw new InvalidOperationException("egress-cancel-callback-boom"));

            Assert.True(await egress.SendAsync(new StreamMessage<string>("active", 1)));
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            var expected = new InvalidOperationException("egress-fault");
            egress.Fault(expected);
            release.TrySetResult();

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => egress.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Same(expected, observed);
            await egress.DisposeAsync();
        }

        private sealed class FailingTaskScheduler : TaskScheduler
        {
            private int _count;
            protected override void QueueTask(Task task)
            {
                if (Interlocked.Increment(ref _count) > 1)
                {
                    throw new InvalidOperationException("scheduler-queue-boom");
                }
                ThreadPool.QueueUserWorkItem(_ => TryExecuteTask(task));
            }
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
        }

        [Fact]
        public async Task MultipleInputTarget_TaskSchedulerFailureWithDropHook_FaultsWithoutHanging()
        {
            var scheduler = new FailingTaskScheduler();
            var target = new MultipleInputTarget<IStreamEvent>(0, new DataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxMessagesPerTask = 1,
                TaskScheduler = scheduler
            });
            var downstream = new BufferBlock<KeyValuePair<int, IStreamEvent>>();
            target.LinkTo(downstream, new DataflowLinkOptions());

            var p1 = new TrackedPayload(1); p1.Rent(1);
            var p2 = new TrackedPayload(2); p2.Rent(1);
            Assert.True(await target.SendAsync(new StreamMessage<TrackedPayload>(p1, 1)));
            Assert.True(await target.SendAsync(new StreamMessage<TrackedPayload>(p2, 2)));

            // Must fault cleanly on TaskSchedulerException rather than hanging forever.
            await Assert.ThrowsAnyAsync<TaskSchedulerException>(
                () => target.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(target.Completion.IsFaulted);
            while (downstream.TryReceive(out var kvp))
            {
                VertexOutput.ReturnEvent(kvp.Value, 1);
            }
            Assert.Equal(0, p1.RefCount);
            Assert.Equal(0, p2.RefCount);
        }
    }
}
