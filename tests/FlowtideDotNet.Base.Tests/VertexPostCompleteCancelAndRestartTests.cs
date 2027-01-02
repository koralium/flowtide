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
using FlowtideDotNet.Base.dataflow;
using FlowtideDotNet.Base.Exceptions;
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
    public class VertexPostCompleteCancelAndRestartTests
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);
        private static readonly TimeSpan DeadlockTimeout = TimeSpan.FromSeconds(2);

        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("red-test-r4"), new TagList(), () => "test");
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
            private int _totalReturns;
            private int _underflows;

            public TrackedPayload(int id) => Id = id;
            public int Id { get; }
            public int RefCount => Volatile.Read(ref _refCount);
            public int TotalReturns => Volatile.Read(ref _totalReturns);
            public bool HadUnderflow => Volatile.Read(ref _underflows) > 0;

            public void Rent(int count) => Interlocked.Add(ref _refCount, count);

            public void Return()
            {
                Interlocked.Increment(ref _totalReturns);
                if (Interlocked.Decrement(ref _refCount) < 0)
                {
                    Interlocked.Increment(ref _underflows);
                }
            }
        }

        private sealed class ManualTaskScheduler : TaskScheduler
        {
            private readonly ConcurrentQueue<Task> _tasks = new();

            protected override void QueueTask(Task task) => _tasks.Enqueue(task);

            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;

            protected override IEnumerable<Task> GetScheduledTasks() => _tasks.ToArray();

            public bool RunNext()
            {
                if (_tasks.TryDequeue(out var task))
                {
                    TryExecuteTask(task);
                    return true;
                }
                return false;
            }

            public void RunAll()
            {
                while (RunNext())
                {
                }
            }
        }

        private sealed class ThrowingTarget<T> : ITargetBlock<T>
        {
            private readonly Exception _error;
            public readonly TaskCompletionSource Offered = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public ThrowingTarget(Exception error) => _error = error;

            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }

            public DataflowMessageStatus OfferMessage(
                DataflowMessageHeader messageHeader,
                T messageValue,
                ISourceBlock<T>? source,
                bool consumeToAccept)
            {
                Offered.TrySetResult();
                throw _error;
            }
        }

        private sealed class GatedThrowingMultiVertex : MultipleInputVertex<TrackedPayload>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource<Exception> ReleaseWithError = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public GatedThrowingMultiVertex(ExecutionDataflowBlockOptions options) : base(2, options) { }
            public override string DisplayName => "r4-gated-multi";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
            {
                Entered.TrySetResult();
                var err = await ReleaseWithError.Task.ConfigureAwait(false);
                throw err;
#pragma warning disable CS0162
                yield break;
#pragma warning restore CS0162
            }
        }

        private sealed class GatedThrowingMultiRoundVertex : MultipleInputRoundVertex<TrackedPayload>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource<Exception> ReleaseWithError = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public GatedThrowingMultiRoundVertex(ExecutionDataflowBlockOptions options) : base(2, options) { }
            public override string DisplayName => "r4-gated-multi-round";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
            {
                Entered.TrySetResult();
                var err = await ReleaseWithError.Task.ConfigureAwait(false);
                throw err;
#pragma warning disable CS0162
                yield break;
#pragma warning restore CS0162
            }
        }

        private sealed class PassThroughFixedPointVertex : FixedPointVertex<string>
        {
            public PassThroughFixedPointVertex(ExecutionDataflowBlockOptions options) : base(options) { }
            public override string DisplayName => "r4-passthrough-fp";
            public override bool NoReadSourceInLoop() => true;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            protected override async IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnIngressRecieve(string data, long time)
            {
                yield return new KeyValuePair<int, StreamMessage<string>>(0, new StreamMessage<string>(data, time));
                await Task.CompletedTask;
            }

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnFeedbackRecieve(string data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
        }

        private sealed class PassThroughUnaryVertex : UnaryVertex<string>
        {
            public PassThroughUnaryVertex(ExecutionDataflowBlockOptions options) : base(options) { }
            public override string DisplayName => "r4-passthrough-unary";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<string> OnRecieve(string msg, long time)
            {
                yield return msg;
                await Task.CompletedTask;
            }
        }

        private sealed class ReserveThenDeclineTarget : ITargetBlock<KeyValuePair<int, IStreamEvent>>
        {
            private ISourceBlock<KeyValuePair<int, IStreamEvent>>? _source;
            private DataflowMessageHeader _header;
            private bool _decline;
            public readonly TaskCompletionSource FirstOffered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }
            public DataflowMessageStatus OfferMessage(
                DataflowMessageHeader messageHeader,
                KeyValuePair<int, IStreamEvent> messageValue,
                ISourceBlock<KeyValuePair<int, IStreamEvent>>? source,
                bool consumeToAccept)
            {
                if (_decline)
                {
                    return DataflowMessageStatus.DecliningPermanently;
                }
                _source = source!;
                _header = messageHeader;
                FirstOffered.TrySetResult();
                return DataflowMessageStatus.Postponed;
            }
            public bool Reserve() => _source!.ReserveMessage(_header, this);
            public void ReleaseAndDecline()
            {
                _decline = true;
                _source!.ReleaseReservation(_header, this);
            }
        }

        // P0 Finding 1 (Root primitive): MultipleInputTarget ignores cancellation once Complete() has
        // set _targetCompletionReserved while buffered items remain, hanging Completion forever and leaking IRentables.
        [Fact]
        public async Task MultipleInputTarget_CancelAfterCompleteWithBufferedRentable_MustCancelAndReturnRentable()
        {
            using var cts = new CancellationTokenSource();
            var target = new MultipleInputTarget<IStreamEvent>(
                0,
                new DataflowBlockOptions { BoundedCapacity = 2, CancellationToken = cts.Token });
            var reserveTarget = new ReserveThenDeclineTarget();
            target.LinkTo(reserveTarget, new DataflowLinkOptions());

            var payload = new TrackedPayload(1);
            payload.Rent(1);
            Assert.True(await target.SendAsync(new StreamMessage<TrackedPayload>(payload, 1)));
            await reserveTarget.FirstOffered.Task.WaitAsync(Timeout);
            Assert.True(reserveTarget.Reserve());
            Assert.Equal(1, target.Count);

            // Complete while reserved so _sourceCompleted and _source._decliningPermanently settle first;
            // then release and decline so SourceCore's Complete() StartNew and offer task both finish
            // before cts.Cancel() runs. Without MultipleInputTarget.OnCancelRequested() -> _source.TryCancel(),
            // Completion hangs forever here.
            target.Complete();

            var sourceCompletedField = typeof(MultipleInputTarget<IStreamEvent>)
                .GetField("_sourceCompleted", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var source = (SourceCore<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputTarget<IStreamEvent>)
                .GetField("_source", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(target)!;
            var decliningField = typeof(SourceCore<KeyValuePair<int, IStreamEvent>>)
                .GetField("_decliningPermanently", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var registry = (TargetRegistry<KeyValuePair<int, IStreamEvent>>)typeof(SourceCore<KeyValuePair<int, IStreamEvent>>)
                .GetField("_targetRegistry", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(source)!;
            var offerTaskField = typeof(SourceCore<KeyValuePair<int, IStreamEvent>>)
                .GetField("_taskForOutputProcessing", BindingFlags.Instance | BindingFlags.NonPublic)!;

            var sw = Stopwatch.StartNew();
            while ((!(bool)sourceCompletedField.GetValue(target)! || !(bool)decliningField.GetValue(source)!) && sw.Elapsed < Timeout)
            {
                await Task.Delay(1);
            }
            Assert.True((bool)sourceCompletedField.GetValue(target)!);
            Assert.True((bool)decliningField.GetValue(source)!);

            reserveTarget.ReleaseAndDecline();

            sw.Restart();
            while ((registry.FirstTargetNode != null || offerTaskField.GetValue(source) != null) && sw.Elapsed < Timeout)
            {
                await Task.Delay(1);
            }
            Assert.Null(registry.FirstTargetNode);
            Assert.Null(offerTaskField.GetValue(source));
            Assert.Equal(1, target.Count);
            Assert.False(target.Completion.IsCompleted);

            // Subsequent cancellation must still drop buffered rentables and settle Completion.
            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => target.Completion.WaitAsync(DeadlockTimeout));
            Assert.True(target.Completion.IsCanceled);
            Assert.Equal(0, payload.RefCount);
            Assert.False(payload.HadUnderflow);
        }

        // P0 Finding 1 (MultipleInputVertex): Finite upstream Complete() + operator fault -> DisposeAsync()
        // deadlocks permanently and leaks the buffered IRentable.
        [Fact]
        public async Task MultipleInputVertex_DisposeAsync_AfterInputCompletesWithBufferedRentableAndOperatorFaults_MustNotDeadlockAndMustReturnRentable()
        {
            var vertex = new GatedThrowingMultiVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 1,
                MaxDegreeOfParallelism = 1
            });
            vertex.Setup("stream", "op");
            vertex.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var active = new TrackedPayload(1); active.Rent(1);
            var buffered = new TrackedPayload(2); buffered.Rent(1);

            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(active, 1)));
            await vertex.Entered.Task.WaitAsync(Timeout);

            // ActionBlock has BoundedCapacity = 1 and is full with 'active'; 'buffered' stays in Targets[1].
            Assert.True(await vertex.Targets[1].SendAsync(new StreamMessage<TrackedPayload>(buffered, 2)));
            Assert.Equal(1, vertex.Targets[1].CurrentTargetInstance!.Count);

            // Finite upstream 1 completes normally while 'buffered' is queued, setting _targetCompletionReserved = true.
            vertex.Targets[1].Complete();

            // Active operator callback faults. ActionBlock faults, releases postponed messages (DecliningPermanently),
            // and settles vertex.Completion without canceling cts first.
            var boom = new InvalidOperationException("operator-boom");
            vertex.ReleaseWithError.TrySetResult(boom);

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(Timeout));
            Assert.Same(boom, observed);

            // DisposeAsync cancels gen.Cts and awaits gen.Targets[1].Completion; must not deadlock or leak 'buffered'.
            await vertex.DisposeAsync().AsTask().WaitAsync(DeadlockTimeout);

            Assert.Equal(0, active.RefCount);
            Assert.Equal(0, buffered.RefCount);
            Assert.False(buffered.HadUnderflow);
        }

        // P0 Finding 1 (MultipleInputRoundVertex): Finite upstream Complete() + operator fault + funnel cleanup ->
        // DisposeAsync() deadlocks permanently and leaks the buffered IRentable.
        [Fact]
        public async Task MultipleInputRoundVertex_DisposeAsync_AfterInputCompletesWithBufferedRentableAndOperatorFaults_MustNotDeadlockAndMustReturnRentable()
        {
            var vertex = new GatedThrowingMultiRoundVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 1,
                MaxDegreeOfParallelism = 1
            });
            vertex.Setup("stream", "op");
            vertex.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var active = new TrackedPayload(1); active.Rent(1);
            var inFunnel = new TrackedPayload(2); inFunnel.Rent(1);
            var buffered = new TrackedPayload(3); buffered.Rent(1);

            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(active, 1)));
            await vertex.Entered.Task.WaitAsync(Timeout);

            // Fill _funnel (BoundedCapacity = 1) with 'inFunnel', then buffer 'buffered' inside Targets[1].
            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(inFunnel, 2)));
            var funnel = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<TrackedPayload>)
                .GetField("_funnel", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(vertex)!;
            var sw = Stopwatch.StartNew();
            while (funnel.Count < 1 && sw.Elapsed < Timeout)
            {
                await Task.Delay(5);
            }
            Assert.Equal(1, funnel.Count);

            Assert.True(await vertex.Targets[1].SendAsync(new StreamMessage<TrackedPayload>(buffered, 3)));
            Assert.Equal(1, vertex.Targets[1].CurrentTargetInstance!.Count);

            // Finite upstream 1 completes while 'buffered' is queued, setting _targetCompletionReserved = true.
            vertex.Targets[1].Complete();

            var boom = new InvalidOperationException("round-boom");
            vertex.ReleaseWithError.TrySetResult(boom);

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(Timeout));
            Assert.Same(boom, observed);

            // Wait for automatic funnelCleanup (triggered by _transformBlock.Completion) to complete funnel and
            // release postponed messages so Targets[1] unlinks funnel before DisposeAsync cancels gen.Cts.
            await vertex.CurrentForegroundLifetime.CleanupCompletion.WaitAsync(Timeout);

            await vertex.DisposeAsync().AsTask().WaitAsync(DeadlockTimeout);

            Assert.Equal(0, active.RefCount);
            Assert.Equal(0, inFunnel.RefCount);
            Assert.Equal(0, buffered.RefCount);
            Assert.False(buffered.HadUnderflow);
        }

        // P1 Finding 2a: BoundedOutputSource.Complete() ignores _producerCancelRequested, hanging forever
        // and leaking buffered IRentables when producerCancel was signaled before Complete().
        [Fact]
        public async Task BoundedOutputSource_ProducerCancelThenCompleteWithBufferedRentable_MustCancelAndReturnRentable()
        {
            using var producerCts = new CancellationTokenSource();
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 2, CancellationToken = CancellationToken.None },
                producerCts.Token,
                () => 1,
                expectAttachedInput: false);

            var payload = new TrackedPayload(1);
            payload.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<TrackedPayload>(payload, 1)));

            producerCts.Cancel();
            output.Complete();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => output.Completion.WaitAsync(DeadlockTimeout));
            Assert.True(output.Completion.IsCanceled);
            Assert.Equal(0, payload.RefCount);
            Assert.False(payload.HadUnderflow);
        }

        // P1 Finding 2b: BoundedOutputSource.OnProducerCancelRequested() cancels _outputCancel before
        // SourceCore.TryCancel() checks _completionReserved and ignores OutputCount == 0, hijacking
        // an already-reserved normal empty-output completion into TaskStatus.Canceled.
        [Fact]
        public async Task BoundedOutputSource_OnProducerCancelRequestedAfterNormalEmptyCompleteReserved_MustPreserveRanToCompletion()
        {
            using var producerCts = new CancellationTokenSource();
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 2, CancellationToken = CancellationToken.None },
                producerCts.Token,
                () => 1,
                expectAttachedInput: true);

            var source = (SourceCore<IStreamEvent>)typeof(BoundedOutputSource)
                .GetField("_source", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(output)!;
            var decliningField = typeof(SourceCore<IStreamEvent>)
                .GetField("_decliningPermanently", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var reservedField = typeof(SourceCore<IStreamEvent>)
                .GetField("_completionReserved", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var completeOnceMethod = typeof(SourceCore<IStreamEvent>)
                .GetMethod("CompleteBlockOncePossible", BindingFlags.Instance | BindingFlags.NonPublic)!;

            // Simulate normal empty-output input completion that already reserved SourceCore completion
            // (the exact window between CompleteBlockIfPossible_Slow and CompleteBlockOncePossible).
            decliningField.SetValue(source, true);
            reservedField.SetValue(source, true);
            Assert.False(output.MarkInputCompleted(Task.CompletedTask, out _));
            output.CompleteFromInput();

            // Producer cancel fires after _completionReserved is already true and with OutputCount == 0.
            producerCts.Cancel();

            // CompleteBlockOncePossible now runs and must finish RanToCompletion, not Canceled.
            completeOnceMethod.Invoke(source, null);
            await output.Completion.WaitAsync(Timeout);
            Assert.Equal(TaskStatus.RanToCompletion, output.Completion.Status);
        }

        // P1 Finding 3a: FixedPointSource uses caller CancellationToken.None rather than generation ct and is
        // never canceled/faulted on CancelPendingOperations/Fault/DisposeAsync/CreateBlock; after FailureStreamState
        // cancel-first teardown and restart, an orphaned Gen-1 FixedPointSource injects stale Gen-1 data into Gen-2 downstream.
        [Fact]
        public async Task FixedPointVertex_CancelThenRestart_OrphanedGen1EgressMustNotInjectStaleMessageIntoGen2Downstream()
        {
            var scheduler = new ManualTaskScheduler();
            var fp = new PassThroughFixedPointVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1,
                TaskScheduler = scheduler
            });
            var downstream = new PassThroughUnaryVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1
            });
            var gen1Collector = new BufferBlock<IStreamEvent>();
            var gen2Collector = new BufferBlock<IStreamEvent>();

            fp.Setup("stream", "fp");
            downstream.Setup("stream", "downstream");
            fp.EgressSource.LinkTo(downstream, new DataflowLinkOptions { PropagateCompletion = false });
            fp.LoopSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            downstream.LinkTo(gen1Collector, new DataflowLinkOptions());

            fp.CreateBlock();
            downstream.CreateBlock();
            fp.Link();
            downstream.Link();
            await fp.Initialize("fp", 0, 0, new StubVertexHandler(), null);
            await downstream.Initialize("downstream", 0, 0, new StubVertexHandler(), null);

            // Emit Gen-1 message from fp._transformBlock into FixedPointSource._block, stopping before
            // FixedPointSource._block delivers it to 'downstream'.
            Assert.True(await fp.IngressTarget.SendAsync(new StreamMessage<string>("gen1-stale", 1)));
            var egressTransform = (TransformBlock<KeyValuePair<int, IStreamEvent>, IStreamEvent>)((FixedPointSource)fp.EgressSource).Target;
            while (egressTransform.InputCount == 0 && egressTransform.OutputCount == 0 && scheduler.RunNext())
            {
            }
            Assert.True(egressTransform.InputCount > 0 || egressTransform.OutputCount > 0,
                "Expected Gen-1 message queued in FixedPointSource._block.");
            Assert.Equal(0, gen1Collector.Count);

            // Exact FailureStreamState cancel-first teardown sequence.
            await ((IStreamVertexCancellation)fp).CancelPendingOperations();
            await ((IStreamVertexCancellation)downstream).CancelPendingOperations();
            fp.Fault(new BlockStopException("stop"));
            downstream.Fault(new BlockStopException("stop"));

            try { await fp.Completion.WaitAsync(Timeout); } catch { }
            try { await downstream.Completion.WaitAsync(Timeout); } catch { }
            await fp.DisposeAsync().AsTask().WaitAsync(Timeout);
            await downstream.DisposeAsync().AsTask().WaitAsync(Timeout);

            // Restart downstream and fp into Generation 2 (swapping persistent wrapper 'downstream' to Gen-2).
            var linksField = typeof(UnaryVertex<string>).GetField("_links", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var links = (List<(ITargetBlock<IStreamEvent>, DataflowLinkOptions)>)linksField.GetValue(downstream)!;
            links.Clear();
            downstream.LinkTo(gen2Collector, new DataflowLinkOptions());
            downstream.CreateBlock();
            downstream.Link();
            fp.CreateBlock();
            fp.Link();

            // Pump any orphaned Gen-1 tasks on the scheduler.
            scheduler.RunAll();

            // Send a Gen-2 barrier through downstream so we deterministically observe ordering with zero sleeps.
            Assert.True(await downstream.SendAsync(new StreamMessage<string>("gen2-fresh", 2)));
            var firstGen2 = Assert.IsType<StreamMessage<string>>(await gen2Collector.ReceiveAsync(Timeout));

            try
            {
                Assert.Equal("gen2-fresh", firstGen2.Data);
            }
            finally
            {
                fp.Fault(new InvalidOperationException("cleanup"));
                downstream.Fault(new InvalidOperationException("cleanup"));
                await fp.DisposeAsync().AsTask().WaitAsync(Timeout);
                await downstream.DisposeAsync().AsTask().WaitAsync(Timeout);
            }
        }

        // P1 Finding 3b: Multi-link GuaranteedBroadcastBlock omits generation CancellationToken and survives
        // FailureStreamState cancel-first teardown, injecting stale Gen-1 messages into Gen-2 downstream wrappers.
        [Fact]
        public async Task MultiLinkUnaryVertex_CancelThenRestart_OrphanedGen1BroadcastMustNotInjectStaleMessageIntoGen2Downstream()
        {
            var scheduler = new ManualTaskScheduler();
            var upstream = new PassThroughUnaryVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1,
                TaskScheduler = scheduler
            });
            var downstream1 = new PassThroughUnaryVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1
            });
            var downstream2 = new BufferBlock<IStreamEvent>();
            var gen1Collector = new BufferBlock<IStreamEvent>();
            var gen2Collector = new BufferBlock<IStreamEvent>();

            upstream.Setup("stream", "up");
            downstream1.Setup("stream", "down1");
            upstream.LinkTo(downstream1, new DataflowLinkOptions { PropagateCompletion = false });
            upstream.LinkTo(downstream2, new DataflowLinkOptions { PropagateCompletion = false });
            downstream1.LinkTo(gen1Collector, new DataflowLinkOptions());

            upstream.CreateBlock();
            downstream1.CreateBlock();
            upstream.Link();
            downstream1.Link();
            await upstream.Initialize("up", 0, 0, new StubVertexHandler(), null);
            await downstream1.Initialize("down1", 0, 0, new StubVertexHandler(), null);

            Assert.True(await upstream.SendAsync(new StreamMessage<string>("gen1-stale", 1)));

            // Run just enough scheduler steps for upstream's actionBlock + outputBlock to hand off "gen1-stale"
            // into GuaranteedBroadcastBlock.multiplierBlock, without delivering to downstream1 yet.
            var broadcast = typeof(UnaryVertex<string>)
                .GetField("_sourceBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(upstream)!;
            var multiplier = (TransformManyBlock<IStreamEvent, KeyValuePair<int, IStreamEvent>>)broadcast.GetType()
                .GetField("multiplierBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(broadcast)!;
            while (multiplier.InputCount == 0 && multiplier.OutputCount == 0 && scheduler.RunNext())
            {
            }
            Assert.True(multiplier.InputCount > 0 || multiplier.OutputCount > 0,
                "Expected Gen-1 message queued in GuaranteedBroadcastBlock.multiplierBlock.");
            Assert.Equal(0, gen1Collector.Count);

            // Exact FailureStreamState cancel-first teardown sequence.
            await ((IStreamVertexCancellation)upstream).CancelPendingOperations();
            await ((IStreamVertexCancellation)downstream1).CancelPendingOperations();
            upstream.Fault(new BlockStopException("stop"));
            downstream1.Fault(new BlockStopException("stop"));

            try { await upstream.Completion.WaitAsync(Timeout); } catch { }
            try { await downstream1.Completion.WaitAsync(Timeout); } catch { }
            await upstream.DisposeAsync().AsTask().WaitAsync(Timeout);
            await downstream1.DisposeAsync().AsTask().WaitAsync(Timeout);

            // Restart downstream1 into Generation 2.
            var linksField = typeof(UnaryVertex<string>).GetField("_links", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var links = (List<(ITargetBlock<IStreamEvent>, DataflowLinkOptions)>)linksField.GetValue(downstream1)!;
            links.Clear();
            downstream1.LinkTo(gen2Collector, new DataflowLinkOptions());
            downstream1.CreateBlock();
            downstream1.Link();
            upstream.CreateBlock();
            upstream.Link();

            // Now let orphaned Gen-1 GuaranteedBroadcastBlock tasks run on the scheduler.
            scheduler.RunAll();

            Assert.True(await downstream1.SendAsync(new StreamMessage<string>("gen2-fresh", 2)));
            var firstGen2 = Assert.IsType<StreamMessage<string>>(await gen2Collector.ReceiveAsync(Timeout));

            try
            {
                Assert.Equal("gen2-fresh", firstGen2.Data);
            }
            finally
            {
                upstream.Fault(new InvalidOperationException("cleanup"));
                downstream1.Fault(new InvalidOperationException("cleanup"));
                await upstream.DisposeAsync().AsTask().WaitAsync(Timeout);
                await downstream1.DisposeAsync().AsTask().WaitAsync(Timeout);
            }
        }

        // P2 Finding 4: GuaranteedBroadcastBlock constructed with onFault: null (as in IngressVertex)
        // skips AttachFaultCallback on per-link transform blocks, silently swallowing downstream OfferMessage faults.
        [Fact]
        public async Task GuaranteedBroadcastBlock_WithoutOnFaultCallback_LinkOfferThrowMustFaultBroadcastCompletion()
        {
            var boom = new InvalidOperationException("broadcast-link-boom");
            var broadcast = new GuaranteedBroadcastBlock<int>(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 2
            });

            var healthyTarget = new BufferBlock<int>();
            var throwingTarget = new ThrowingTarget<int>(boom);
            broadcast.LinkTo(healthyTarget, new DataflowLinkOptions { PropagateCompletion = true });
            broadcast.LinkTo(throwingTarget, new DataflowLinkOptions { PropagateCompletion = true });

            Assert.True(await broadcast.SendAsync(42));
            await throwingTarget.Offered.Task.WaitAsync(Timeout);

            // Even while open (without calling Complete()), a downstream OfferMessage fault on a link
            // must fault broadcast.Completion rather than being silently ignored.
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => broadcast.Completion.WaitAsync(DeadlockTimeout));
            Assert.Same(boom, observed);
        }

        private sealed class GatedThrowingFixedPointVertex : FixedPointVertex<TrackedPayload>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource<Exception> ReleaseWithError = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public GatedThrowingFixedPointVertex(ExecutionDataflowBlockOptions options) : base(options) { }
            public override string DisplayName => "r4-gated-fp";
            public override bool NoReadSourceInLoop() => true;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            protected override async IAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>> OnIngressRecieve(TrackedPayload data, long time)
            {
                Entered.TrySetResult();
                var err = await ReleaseWithError.Task.ConfigureAwait(false);
                throw err;
#pragma warning disable CS0162
                yield break;
#pragma warning restore CS0162
            }

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>> OnFeedbackRecieve(TrackedPayload data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>>.Instance;
        }

        private sealed class PassThroughMultiVertex : MultipleInputVertex<string>
        {
            public PassThroughMultiVertex(ExecutionDataflowBlockOptions options) : base(2, options) { }
            public override string DisplayName => "r4-passthrough-multi";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => new SingleAsyncEnumerable<string>(msg);
        }

        private sealed class PassThroughMultiRoundVertex : MultipleInputRoundVertex<string>
        {
            public PassThroughMultiRoundVertex(ExecutionDataflowBlockOptions options) : base(2, options) { }
            public override string DisplayName => "r4-passthrough-multi-round";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => new SingleAsyncEnumerable<string>(msg);
        }

        // F89: 2-link DOP==1 vertices must propagate downstream OfferMessage faults from GuaranteedBroadcastBlock
        // through onFault into vertex.Completion.
        [Theory]
        [InlineData("unary")]
        [InlineData("multi")]
        [InlineData("multi-round")]
        public async Task MultiLinkVertices_DownstreamOfferThrowOnSecondLink_MustFaultVertexCompletion(string mode)
        {
            var boom = new InvalidOperationException($"broadcast-boom-{mode}");
            var healthyTarget = new BufferBlock<IStreamEvent>();
            var throwingTarget = new ThrowingTarget<IStreamEvent>(boom);
            var options = new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 };

            IStreamVertex vertex;
            ITargetBlock<IStreamEvent> entryTarget;
            if (mode == "unary")
            {
                var u = new PassThroughUnaryVertex(options);
                u.Setup("stream", "op");
                u.LinkTo(healthyTarget, new DataflowLinkOptions());
                u.LinkTo(throwingTarget, new DataflowLinkOptions());
                u.CreateBlock();
                u.Link();
                await u.Initialize("op", 0, 0, new StubVertexHandler(), null);
                vertex = u;
                entryTarget = u;
            }
            else if (mode == "multi")
            {
                var mv = new PassThroughMultiVertex(options);
                mv.Setup("stream", "op");
                mv.LinkTo(healthyTarget, new DataflowLinkOptions());
                mv.LinkTo(throwingTarget, new DataflowLinkOptions());
                mv.CreateBlock();
                mv.Link();
                await mv.Initialize("op", 0, 0, new StubVertexHandler(), null);
                vertex = mv;
                entryTarget = mv.Targets[0];
            }
            else
            {
                var rv = new PassThroughMultiRoundVertex(options);
                rv.Setup("stream", "op");
                rv.LinkTo(healthyTarget, new DataflowLinkOptions());
                rv.LinkTo(throwingTarget, new DataflowLinkOptions());
                rv.CreateBlock();
                rv.Link();
                await rv.Initialize("op", 0, 0, new StubVertexHandler(), null);
                vertex = rv;
                entryTarget = rv.Targets[0];
            }

            try
            {
                Assert.True(await entryTarget.SendAsync(new StreamMessage<string>("msg", 1)));
                await throwingTarget.Offered.Task.WaitAsync(Timeout);
                var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => vertex.Completion.WaitAsync(Timeout));
                Assert.Same(boom, observed);
            }
            finally
            {
                await vertex.DisposeAsync().AsTask().WaitAsync(Timeout);
            }
        }

        // F84 / F89: FixedPointVertex.DisposeAsync() must not deadlock and must return buffered IRentable
        // when one input completes with a buffered payload before an operator fault and DisposeAsync joins target completions.
        [Fact]
        public async Task FixedPointVertex_DisposeAsync_AfterInputCompletesWithBufferedRentableAndOperatorFaults_MustNotDeadlockAndMustReturnRentable()
        {
            var scheduler = new ManualTaskScheduler();
            var vertex = new GatedThrowingFixedPointVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 1,
                MaxDegreeOfParallelism = 1,
                TaskScheduler = scheduler
            });
            vertex.Setup("stream", "op");
            vertex.EgressSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.LoopSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var active = new TrackedPayload(1); active.Rent(1);
            var buffered = new TrackedPayload(2); buffered.Rent(1);

            Assert.True(await vertex.IngressTarget.SendAsync(new StreamMessage<TrackedPayload>(active, 1)));
            while (!vertex.Entered.Task.IsCompleted && scheduler.RunNext())
            {
            }
            await vertex.Entered.Task.WaitAsync(Timeout);

            // Buffer a feedback payload inside FeedbackTarget (without pumping its OfferMessagesLoopCore yet)
            // and complete FeedbackTarget, setting _targetCompletionReserved = true while buffered is held in _source.
            Assert.True(await vertex.FeedbackTarget.SendAsync(new StreamMessage<TrackedPayload>(buffered, 2)));
            var feedbackTarget = ((MultipleInputTargetHolder)vertex.FeedbackTarget).CurrentTargetInstance!;
            Assert.Equal(1, feedbackTarget.Count);
            vertex.FeedbackTarget.Complete();

            var transformBlock = (IDataflowBlock)typeof(FixedPointVertex<TrackedPayload>)
                .GetField("_transformBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(vertex)!;

            var boom = new InvalidOperationException("fp-boom");
            vertex.ReleaseWithError.TrySetResult(boom);

            // Wait for _transformBlock to fault and decline permanently BEFORE pumping FeedbackTarget's offer loop
            // on ManualTaskScheduler, so FeedbackTarget unlinks on DecliningPermanently while cts is still live.
            var transformErr = await Assert.ThrowsAsync<InvalidOperationException>(
                () => transformBlock.Completion.WaitAsync(Timeout));
            Assert.Same(boom, transformErr);

            scheduler.RunAll();

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(Timeout));
            Assert.Same(boom, observed);

            await vertex.DisposeAsync().AsTask().WaitAsync(DeadlockTimeout);
            Assert.Equal(0, active.RefCount);
            Assert.Equal(0, buffered.RefCount);
            Assert.False(buffered.HadUnderflow);
        }

        // F30 / F80 / F89: FixedPointVertex.CreateBlock() must reset checkpoint/watermark state on restart.
        [Fact]
        public async Task FixedPointVertex_CreateBlockRestart_ResetsCheckpointAndWatermarkState()
        {
            var fp = new PassThroughFixedPointVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4 });
            var egressCollector = new BufferBlock<IStreamEvent>();
            var loopCollector = new BufferBlock<IStreamEvent>();
            fp.Setup("stream", "fp");
            fp.EgressSource.LinkTo(egressCollector, new DataflowLinkOptions());
            fp.LoopSource.LinkTo(loopCollector, new DataflowLinkOptions());
            fp.CreateBlock();
            fp.Link();
            await fp.Initialize("fp", 0, 0, new StubVertexHandler(), null);

            try
            {
                // Generation 1: put watermark + initial-load + locking-event prepare into Gen-1 state.
                Assert.True(await fp.IngressTarget.SendAsync(new Watermark("s", LongWatermarkValue.Create(1))));
                Assert.True(await fp.IngressTarget.SendAsync(new InitialDataDoneEvent()));
                Assert.True(await fp.IngressTarget.SendAsync(new Checkpoint(0, 1, 1)));
                Assert.IsType<LockingEventPrepare>(await loopCollector.ReceiveAsync(Timeout));

                // Restart into Generation 2 and verify checkpoint state is completely clean.
                fp.CreateBlock();
                fp.Link();

                var gen2Checkpoint = new Checkpoint(1, 2, 2);
                Assert.True(await fp.IngressTarget.SendAsync(gen2Checkpoint));
                var prepare = Assert.IsType<LockingEventPrepare>(await loopCollector.ReceiveAsync(Timeout));
                Assert.True(await fp.FeedbackTarget.SendAsync(prepare));
                var forwarded = Assert.IsType<Checkpoint>(await loopCollector.ReceiveAsync(Timeout));
                Assert.Equal(2, forwarded.NewTime);
                Assert.True(await fp.FeedbackTarget.SendAsync(forwarded));

                // Because _latestWatermark and _receivedInitialLoadDoneEvent were reset on CreateBlock(),
                // the very first egress event for Gen-2's checkpoint must be the checkpoint itself (no stale Gen-1 watermark/InitialDataDone).
                var firstEgress = await egressCollector.ReceiveAsync(Timeout);
                Assert.IsType<Checkpoint>(firstEgress);
            }
            finally
            {
                fp.Fault(new InvalidOperationException("cleanup"));
                try { await fp.Completion.WaitAsync(Timeout); } catch { }
                await fp.DisposeAsync().AsTask().WaitAsync(Timeout);
            }
        }

        // The operators after the loop must go on waiting for a watermark that is held back before it.
        [Fact]
        public async Task FixedPointVertex_TellsThatAWatermarkIsHeldBack()
        {
            var fp = new PassThroughFixedPointVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4 });
            var egressCollector = new BufferBlock<IStreamEvent>();
            var loopCollector = new BufferBlock<IStreamEvent>();
            fp.Setup("stream", "fp");
            fp.EgressSource.LinkTo(egressCollector, new DataflowLinkOptions());
            fp.LoopSource.LinkTo(loopCollector, new DataflowLinkOptions());
            fp.CreateBlock();
            fp.Link();
            await fp.Initialize("fp", 0, 0, new StubVertexHandler(), null);

            try
            {
                Assert.True(await fp.IngressTarget.SendAsync(new InitialDataDoneEvent { HoldsWatermark = true }));
                Assert.True(await fp.IngressTarget.SendAsync(new Checkpoint(0, 1, 1)));
                var prepare = Assert.IsType<LockingEventPrepare>(await loopCollector.ReceiveAsync(Timeout));
                // From a read inside the loop, it holds nothing
                Assert.True(await fp.FeedbackTarget.SendAsync(new InitialDataDoneEvent()));
                Assert.True(await fp.FeedbackTarget.SendAsync(prepare));
                Assert.True(await fp.FeedbackTarget.SendAsync(Assert.IsType<Checkpoint>(await loopCollector.ReceiveAsync(Timeout))));

                Assert.True(Assert.IsType<InitialDataDoneEvent>(await egressCollector.ReceiveAsync(Timeout)).HoldsWatermark);
                Assert.IsType<Checkpoint>(await egressCollector.ReceiveAsync(Timeout));

                // Also not after the event has been sent
                Assert.True(await fp.FeedbackTarget.SendAsync(new InitialDataDoneEvent()));
                Assert.True(await fp.IngressTarget.SendAsync(new Checkpoint(1, 2, 2)));
                Assert.True(await fp.FeedbackTarget.SendAsync(Assert.IsType<LockingEventPrepare>(await loopCollector.ReceiveAsync(Timeout))));
                Assert.True(await fp.FeedbackTarget.SendAsync(Assert.IsType<Checkpoint>(await loopCollector.ReceiveAsync(Timeout))));
                Assert.IsType<Checkpoint>(await egressCollector.ReceiveAsync(Timeout));
            }
            finally
            {
                fp.Fault(new InvalidOperationException("cleanup"));
                try { await fp.Completion.WaitAsync(Timeout); } catch { }
                await fp.DisposeAsync().AsTask().WaitAsync(Timeout);
            }
        }

        // A stream can fail while a checkpoint is on its way round the loop. The restarted loop must
        // not believe that it already sent its checkpoint, or no checkpoint ever completes again.
        [Fact]
        public async Task FixedPointVertex_RestartWhileCheckpointIsInLoop_SendsNextCheckpointIntoLoop()
        {
            var fp = new PassThroughFixedPointVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 4 });
            var egressCollector = new BufferBlock<IStreamEvent>();
            var loopCollector = new BufferBlock<IStreamEvent>();
            fp.Setup("stream", "fp");
            fp.EgressSource.LinkTo(egressCollector, new DataflowLinkOptions());
            fp.LoopSource.LinkTo(loopCollector, new DataflowLinkOptions());
            fp.CreateBlock();
            fp.Link();
            await fp.Initialize("fp", 0, 0, new StubVertexHandler(), null);

            try
            {
                // The prepare comes back, so the checkpoint itself is sent into the loop, but it never returns.
                Assert.True(await fp.IngressTarget.SendAsync(new Checkpoint(0, 1, 1)));
                var firstPrepare = Assert.IsType<LockingEventPrepare>(await loopCollector.ReceiveAsync(Timeout));
                Assert.True(await fp.FeedbackTarget.SendAsync(firstPrepare));
                Assert.IsType<Checkpoint>(await loopCollector.ReceiveAsync(Timeout));

                // Stop the failed run completely before the restart, as the stream does.
                var failedRun = fp.Completion;
                fp.Fault(new InvalidOperationException("stream failure"));
                await Assert.ThrowsAnyAsync<Exception>(() => failedRun.WaitAsync(Timeout));
                fp.CreateBlock();
                fp.Link();

                Assert.True(await fp.IngressTarget.SendAsync(new Checkpoint(1, 2, 2)));
                var secondPrepare = Assert.IsType<LockingEventPrepare>(await loopCollector.ReceiveAsync(Timeout));
                Assert.True(await fp.FeedbackTarget.SendAsync(secondPrepare));
                var sentIntoLoop = Assert.IsType<Checkpoint>(await loopCollector.ReceiveAsync(Timeout));
                Assert.Equal(2, sentIntoLoop.NewTime);

                Assert.True(await fp.FeedbackTarget.SendAsync(sentIntoLoop));
                var completed = Assert.IsType<Checkpoint>(await egressCollector.ReceiveAsync(Timeout));
                Assert.Equal(2, completed.NewTime);
            }
            finally
            {
                fp.Fault(new InvalidOperationException("cleanup"));
                try { await fp.Completion.WaitAsync(Timeout); } catch { }
                await fp.DisposeAsync().AsTask().WaitAsync(Timeout);
            }
        }
    }
}
