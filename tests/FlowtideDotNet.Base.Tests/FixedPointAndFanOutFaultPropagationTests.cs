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
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class FixedPointAndFanOutFaultPropagationTests
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);
        private static readonly TimeSpan DeadlockTimeout = TimeSpan.FromSeconds(2);

        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("red-test-r5"), new TagList(), () => "test");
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

        private sealed class EmitFixedPointVertex : FixedPointVertex<string>
        {
            public EmitFixedPointVertex() : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 2 }) { }
            public override string DisplayName => "r5-fixedpoint";
            public override bool NoReadSourceInLoop() => true;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnIngressRecieve(string data, long time)
                => new SingleAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>(new(0, new(data, time)));

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnFeedbackRecieve(string data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
        }

        private sealed class GatedFixedPointVertex : FixedPointVertex<string>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public GatedFixedPointVertex() : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 2 }) { }
            public override string DisplayName => "r5-gated-fixedpoint";
            public override bool NoReadSourceInLoop() => true;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            protected override async IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnIngressRecieve(string data, long time)
            {
                Entered.TrySetResult();
                await Release.Task.ConfigureAwait(false);
                yield return new KeyValuePair<int, StreamMessage<string>>(0, new StreamMessage<string>(data, time));
            }

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnFeedbackRecieve(string data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
        }

        private sealed class GatedUnaryVertex : UnaryVertex<string>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public GatedUnaryVertex() : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 }) { }
            public override string DisplayName => "r5-gated-unary";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<string> OnRecieve(string msg, long time)
            {
                Entered.TrySetResult();
                await Release.Task.ConfigureAwait(false);
                yield return msg;
            }
        }

        private sealed class FaultingUnaryVertex : UnaryVertex<string>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource<Exception?> ReleaseWithException = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public FaultingUnaryVertex() : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 }) { }
            public override string DisplayName => "r5-faulting-unary";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<string> OnRecieve(string msg, long time)
            {
                Entered.TrySetResult();
                var fault = await ReleaseWithException.Task.ConfigureAwait(false);
                if (fault != null)
                {
                    throw fault;
                }
                yield return msg;
            }
        }

        private sealed class BlockingReturnPayload : IRentable
        {
            private int _refCount;
            private int _underflows;
            public readonly TaskCompletionSource ReturnEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource AllowReturnExit = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public int RefCount => Volatile.Read(ref _refCount);
            public bool HadUnderflow => Volatile.Read(ref _underflows) > 0;
            public void Rent(int count) => Interlocked.Add(ref _refCount, count);

            public void Return()
            {
                ReturnEntered.TrySetResult();
                AllowReturnExit.Task.GetAwaiter().GetResult();
                if (Interlocked.Decrement(ref _refCount) < 0)
                {
                    Interlocked.Increment(ref _underflows);
                }
            }
        }

        private sealed class BlockingMultiInputVertex : MultipleInputVertex<BlockingReturnPayload>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public BlockingMultiInputVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 }) { }
            public override string DisplayName => "r5-blocking-miv";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<BlockingReturnPayload> OnRecieve(int targetId, BlockingReturnPayload msg, long time)
            {
                Entered.TrySetResult();
                await Release.Task.ConfigureAwait(false);
                yield break;
            }
        }

        // Finding 1a (P0 Deadlock): Real two-vertex cancel-first FailureStreamState/StoppingStreamState
        // teardown on FixedPointVertex permanently deadlocks FixedPointVertex.Completion (and thus
        // StreamContext.WaitForBlocksToComplete) after _transformBlock completes RanToCompletion while
        // _egressSource._block (stock BCL TransformBlock) holds a buffered event whose downstream faulted
        // and declined permanently before cancellation arrived.
        [Fact]
        public async Task FixedPointVertex_CancelFirstTeardownAfterTransformCompletesAndDownstreamFaults_MustNotDeadlock()
        {
            var fp = new EmitFixedPointVertex();
            var downstream = new FaultingUnaryVertex();
            fp.Setup("stream", "fp");
            downstream.Setup("stream", "downstream");
            fp.EgressSource.LinkTo(downstream, new DataflowLinkOptions());
            downstream.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            fp.CreateBlock();
            downstream.CreateBlock();
            fp.Link();
            downstream.Link();
            await fp.Initialize("fp", 0, 0, new StubVertexHandler(), null);
            await downstream.Initialize("downstream", 0, 0, new StubVertexHandler(), null);

            var actor = (IDataflowBlock)typeof(FixedPointVertex<string>)
                .GetField("_transformBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(fp)!;

            try
            {
                // Fill downstream (BoundedCapacity = 1) and park it inside OnRecieve.
                Assert.True(await downstream.SendAsync(new StreamMessage<string>("occupy", 1)));
                await downstream.Entered.Task.WaitAsync(Timeout);

                // Emit through FixedPointVertex -> _egressSource._block buffers "buffered" because downstream postpones it.
                Assert.True(await fp.IngressTarget.SendAsync(new StreamMessage<string>("buffered", 2)));
                var egressBlock = (TransformBlock<KeyValuePair<int, IStreamEvent>, IStreamEvent>)((FixedPointSource)fp.EgressSource).Target;
                var sw = Stopwatch.StartNew();
                while (egressBlock.OutputCount < 1 && sw.Elapsed < Timeout)
                {
                    await Task.Delay(1);
                }
                Assert.Equal(1, egressBlock.OutputCount);

                // Complete FixedPointVertex (e.g., graceful stop or upstream completion) -> actor completes
                // RanToCompletion and propagates Complete() to _egressSource._block while "buffered" is still queued.
                fp.Complete();
                await actor.Completion.WaitAsync(Timeout);
                Assert.Equal(TaskStatus.RanToCompletion, actor.Completion.Status);
                // Ensure PropagateCompletion continuation from actor.Completion has delivered Complete() to egressBlock.
                var targetField = egressBlock.GetType().GetField("_target", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var targetCore = targetField.GetValue(egressBlock)!;
                var decliningField = targetCore.GetType().GetField("_decliningPermanently", BindingFlags.Instance | BindingFlags.NonPublic)!;
                sw.Restart();
                while (!(bool)decliningField.GetValue(targetCore)! && sw.Elapsed < Timeout)
                {
                    await Task.Delay(1);
                }
                Assert.True((bool)decliningField.GetValue(targetCore)!);

                // Downstream now faults before stream cancellation arrives: releases postponed messages,
                // returns DecliningPermanently to _egressSource._block, and unlinks itself.
                var downstreamBoom = new InvalidOperationException("downstream-boom");
                downstream.ReleaseWithException.TrySetResult(downstreamBoom);
                var dsEx = await Assert.ThrowsAsync<InvalidOperationException>(() => downstream.Completion.WaitAsync(Timeout));
                Assert.Same(downstreamBoom, dsEx);

                // Exact FailureStreamState / StoppingStreamState cancel-first teardown sequence:
                await ((IStreamVertexCancellation)fp).CancelPendingOperations();
                fp.Fault(new BlockStopException("Faulting block due to stream failure."));

                // WaitForBlocksToComplete awaits fp.Completion indefinitely: it must settle instead of deadlocking.
                var completed = await Task.WhenAny(fp.Completion, Task.Delay(DeadlockTimeout));
                Assert.True(ReferenceEquals(completed, fp.Completion),
                    $"FixedPointVertex.Completion deadlocked in status {fp.Completion.Status} (EgressSource: {fp.EgressSource.Completion.Status}, LoopSource: {fp.LoopSource.Completion.Status}).");
            }
            finally
            {
                downstream.ReleaseWithException.TrySetResult(null);
                await downstream.DisposeAsync();
                await fp.DisposeAsync();
            }
        }

        // Finding 1b (P0 Deadlock): Same mechanism on 2-link FixedPointVertex (EgressSource uses
        // GuaranteedBroadcastBlock backed by stock BCL TransformManyBlock + TransformBlock).
        [Fact]
        public async Task FixedPointVertex_MultiLink_CancelFirstTeardownAfterTransformCompletesAndDownstreamFaults_MustNotDeadlock()
        {
            var fp = new EmitFixedPointVertex();
            var downstream1 = new FaultingUnaryVertex();
            var downstream2 = new BufferBlock<IStreamEvent>();
            fp.Setup("stream", "fp");
            downstream1.Setup("stream", "downstream1");
            fp.EgressSource.LinkTo(downstream1, new DataflowLinkOptions());
            fp.EgressSource.LinkTo(downstream2, new DataflowLinkOptions());
            downstream1.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            fp.CreateBlock();
            downstream1.CreateBlock();
            fp.Link();
            downstream1.Link();
            await fp.Initialize("fp", 0, 0, new StubVertexHandler(), null);
            await downstream1.Initialize("downstream1", 0, 0, new StubVertexHandler(), null);

            var actor = (IDataflowBlock)typeof(FixedPointVertex<string>)
                .GetField("_transformBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(fp)!;

            try
            {
                Assert.True(await downstream1.SendAsync(new StreamMessage<string>("occupy", 1)));
                await downstream1.Entered.Task.WaitAsync(Timeout);

                Assert.True(await fp.IngressTarget.SendAsync(new StreamMessage<string>("buffered", 2)));
                // Wait until downstream2 receives the broadcast copy, proving the event reached GuaranteedBroadcastBlock's per-link TransformBlocks.
                _ = await downstream2.ReceiveAsync().WaitAsync(Timeout);

                fp.Complete();
                await actor.Completion.WaitAsync(Timeout);
                Assert.Equal(TaskStatus.RanToCompletion, actor.Completion.Status);

                var downstreamBoom = new InvalidOperationException("downstream1-boom");
                downstream1.ReleaseWithException.TrySetResult(downstreamBoom);
                await Assert.ThrowsAsync<InvalidOperationException>(() => downstream1.Completion.WaitAsync(Timeout));

                await ((IStreamVertexCancellation)fp).CancelPendingOperations();
                fp.Fault(new BlockStopException("Faulting block due to stream failure."));

                var completed = await Task.WhenAny(fp.Completion, Task.Delay(DeadlockTimeout));
                Assert.True(ReferenceEquals(completed, fp.Completion),
                    $"2-link FixedPointVertex.Completion deadlocked in status {fp.Completion.Status} (EgressSource: {fp.EgressSource.Completion.Status}, LoopSource: {fp.LoopSource.Completion.Status}).");
            }
            finally
            {
                downstream1.ReleaseWithException.TrySetResult(null);
                await downstream1.DisposeAsync();
                await fp.DisposeAsync();
            }
        }

        // Finding 2: FixedPointVertex faulted completion must not trigger UnobservedTaskException on GC.
        [Fact]
        public async Task FixedPointVertex_FaultedCompletion_MustNotTriggerUnobservedTaskException()
        {
            var unobserved = new ConcurrentQueue<AggregateException>();
            void Handler(object? sender, UnobservedTaskExceptionEventArgs e)
            {
                unobserved.Enqueue(e.Exception);
                e.SetObserved();
            }

            TaskScheduler.UnobservedTaskException += Handler;
            try
            {
                await RunAndFaultFixedPointAsync();

                for (int i = 0; i < 5; i++)
                {
                    GC.Collect();
                    GC.WaitForPendingFinalizers();
                    GC.Collect();
                }

                Assert.DoesNotContain(unobserved, ex => ex.Flatten().InnerExceptions.Any(inner => inner.Message == "r5-unobserved-fp-boom"));
            }
            finally
            {
                TaskScheduler.UnobservedTaskException -= Handler;
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static async Task RunAndFaultFixedPointAsync()
        {
            var vertex = new EmitFixedPointVertex();
            vertex.Setup("stream", "fp");
            vertex.EgressSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("fp", 0, 0, new StubVertexHandler(), null);

            var boom = new InvalidOperationException("r5-unobserved-fp-boom");
            vertex.Fault(boom);
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(Timeout));
            Assert.Same(boom, observed);
            await vertex.DisposeAsync();
        }

        // Finding 3a: FixedPointVertex.Fault(realError) cancels gen.Cts synchronously right after faulting
        // transformBlock, causing FixedPointSource (now bound to ct) to self-cancel before PropagateCompletion
        // delivers the fault and sending graceful Complete() downstream instead of Fault(realError).
        [Fact]
        public async Task FixedPointVertex_FaultWhileActive_MustPropagateFaultToDownstreamNotGracefulComplete()
        {
            var vertex = new GatedFixedPointVertex();
            var downstream = new BufferBlock<IStreamEvent>();
            vertex.Setup("stream", "fp");
            vertex.EgressSource.LinkTo(downstream, new DataflowLinkOptions { PropagateCompletion = true });
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("fp", 0, 0, new StubVertexHandler(), null);

            try
            {
                Assert.True(await vertex.IngressTarget.SendAsync(new StreamMessage<string>("msg", 1)));
                await vertex.Entered.Task.WaitAsync(Timeout);

                var boom = new InvalidOperationException("fp-downstream-fault-lost");
                vertex.Fault(boom);
                vertex.Release.TrySetResult();

                await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
                await Assert.ThrowsAnyAsync<Exception>(() => downstream.Completion.WaitAsync(Timeout));
                Assert.True(downstream.Completion.IsFaulted);
                Assert.Same(boom, VertexOutput.UnwrapSingle(downstream.Completion.Exception!));
            }
            finally
            {
                vertex.Release.TrySetResult();
                await vertex.DisposeAsync();
            }
        }

        // Finding 3b: Same mechanism on 2-link UnaryVertex with GuaranteedBroadcastBlock bound to ct.
        [Fact]
        public async Task MultiLinkUnaryVertex_FaultWhileActive_MustPropagateFaultToDownstreamNotGracefulComplete()
        {
            var vertex = new GatedUnaryVertex();
            var downstream1 = new BufferBlock<IStreamEvent>();
            var downstream2 = new BufferBlock<IStreamEvent>();
            vertex.Setup("stream", "u");
            vertex.LinkTo(downstream1, new DataflowLinkOptions { PropagateCompletion = true });
            vertex.LinkTo(downstream2, new DataflowLinkOptions { PropagateCompletion = true });
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("u", 0, 0, new StubVertexHandler(), null);

            try
            {
                Assert.True(await vertex.SendAsync(new StreamMessage<string>("msg", 1)));
                await vertex.Entered.Task.WaitAsync(Timeout);

                var boom = new InvalidOperationException("unary-broadcast-downstream-fault-lost");
                vertex.Fault(boom);
                vertex.Release.TrySetResult();

                await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
                await Assert.ThrowsAnyAsync<Exception>(() => downstream1.Completion.WaitAsync(Timeout));
                await Assert.ThrowsAnyAsync<Exception>(() => downstream2.Completion.WaitAsync(Timeout));
                Assert.True(downstream1.Completion.IsFaulted);
                Assert.True(downstream2.Completion.IsFaulted);
                Assert.Same(boom, VertexOutput.UnwrapSingle(downstream1.Completion.Exception!));
                Assert.Same(boom, VertexOutput.UnwrapSingle(downstream2.Completion.Exception!));
            }
            finally
            {
                vertex.Release.TrySetResult();
                await vertex.DisposeAsync();
            }
        }

        // Finding 4: FixedPointSource.Complete() and Fault() only target _source (GuaranteedBroadcastBlock)
        // when _links.Count > 1, leaving upstream _block open and hanging FixedPointSource.Completion.
        [Fact]
        public async Task FixedPointSource_MultiLink_FaultAndCompleteMustSettleCompletion()
        {
            {
                var source = new FixedPointSource(new ExecutionDataflowBlockOptions { BoundedCapacity = 2 });
                source.LinkTo(new BufferBlock<IStreamEvent>(), new DataflowLinkOptions());
                source.LinkTo(new BufferBlock<IStreamEvent>(), new DataflowLinkOptions());
                source.Initialize();
                source.Link();

                source.Complete();
                await source.Completion.WaitAsync(DeadlockTimeout);
            }

            {
                var source = new FixedPointSource(new ExecutionDataflowBlockOptions { BoundedCapacity = 2 });
                source.LinkTo(new BufferBlock<IStreamEvent>(), new DataflowLinkOptions());
                source.LinkTo(new BufferBlock<IStreamEvent>(), new DataflowLinkOptions());
                source.Initialize();
                source.Link();

                var boom = new InvalidOperationException("fp-source-fault");
                source.Fault(boom);
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => source.Completion.WaitAsync(DeadlockTimeout));
                Assert.Same(boom, ex);
            }
        }

        // Finding 5: Standalone BoundedOutputSource Complete() followed by producerCancel leaves _inputCompleted == false,
        // so OnProducerCancelRequested() does not cancel buffered output, hanging Completion and leaking IRentable.
        [Fact]
        public async Task BoundedOutputSource_StandaloneCompleteThenProducerCancelWithBufferedRentable_MustCancelAndReturnRentable()
        {
            using var producerCts = new CancellationTokenSource();
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 2, CancellationToken = CancellationToken.None },
                producerCts.Token,
                () => 1,
                expectAttachedInput: false);

            var payload = new TrackedPayload();
            payload.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<TrackedPayload>(payload, 1)));

            output.Complete();
            producerCts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => output.Completion.WaitAsync(DeadlockTimeout));
            Assert.True(output.Completion.IsCanceled);
            Assert.Equal(0, payload.RefCount);
            Assert.False(payload.HadUnderflow);
        }

        // Finding 6 (P2): MultipleInputVertex.QuiesceCurrentForegroundAsync does not await gen.Targets[i].Completion,
        // so it can return while MultipleInputTarget's async drop callback is still holding/returning buffered IRentables.
        [Fact]
        public async Task MultipleInputVertex_QuiesceCurrentForegroundAsync_MustAwaitBufferedTargetDropReturns()
        {
            var vertex = new BlockingMultiInputVertex();
            vertex.Setup("stream", "miv");
            vertex.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("miv", 0, 0, new StubVertexHandler(), null);

            var active = new BlockingReturnPayload();
            active.Rent(1);
            active.AllowReturnExit.TrySetResult();

            var buffered = new BlockingReturnPayload();
            buffered.Rent(1);

            try
            {
                // Occupy the actor (BoundedCapacity = 1) with 'active'.
                Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<BlockingReturnPayload>(active, 1)));
                await vertex.Entered.Task.WaitAsync(Timeout);

                // Enqueue 'buffered' into MultipleInputTarget[0] (BoundedCapacity = 1); actor cannot take it yet.
                Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<BlockingReturnPayload>(buffered, 2)));

                var quiesceTask = vertex.QuiesceCurrentForegroundAsync(new InvalidOperationException("quiesce-fault")).AsTask();
                vertex.Release.TrySetResult();

                await buffered.ReturnEntered.Task.WaitAsync(Timeout);
                // While buffered.Return() is still blocked inside MultipleInputTarget's drop cleanup,
                // QuiesceCurrentForegroundAsync must NOT have returned yet.
                var finishedEarly = await Task.WhenAny(quiesceTask, Task.Delay(200)) == quiesceTask;
                buffered.AllowReturnExit.TrySetResult();
                await quiesceTask.WaitAsync(Timeout);

                Assert.False(finishedEarly, "QuiesceCurrentForegroundAsync returned while MultipleInputTarget drop cleanup was still in flight.");
                Assert.Equal(0, buffered.RefCount);
                Assert.False(buffered.HadUnderflow);
            }
            finally
            {
                vertex.Release.TrySetResult();
                buffered.AllowReturnExit.TrySetResult();
                await vertex.DisposeAsync();
            }
        }

        private sealed class GatedMultiVertex : MultipleInputVertex<string>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public GatedMultiVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 }) { }
            public override string DisplayName => "r5-gated-multi";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time)
            {
                Entered.TrySetResult();
                await Release.Task.ConfigureAwait(false);
                yield return msg;
            }
        }

        private sealed class BlockingFixedPointVertex : FixedPointVertex<BlockingReturnPayload>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public BlockingFixedPointVertex(ExecutionDataflowBlockOptions options) : base(options) { }
            public override string DisplayName => "r5-blocking-fp";
            public override bool NoReadSourceInLoop() => true;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            protected override async IAsyncEnumerable<KeyValuePair<int, StreamMessage<BlockingReturnPayload>>> OnIngressRecieve(BlockingReturnPayload data, long time)
            {
                Entered.TrySetResult();
                await Release.Task.ConfigureAwait(false);
                yield break;
            }

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<BlockingReturnPayload>>> OnFeedbackRecieve(BlockingReturnPayload data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<BlockingReturnPayload>>>.Instance;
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
            public void RunAll() { while (RunNext()) { } }
        }

        // F96: Input fault via MultiInputCompletionCoordinator on 2-link MultipleInputVertex must also
        // fault GuaranteedBroadcastBlock before CancelSafeSwallow so PropagateCompletion=true downstreams receive Fault(ex).
        [Fact]
        public async Task MultiLinkMultipleInputVertex_InputFaultWhileActive_MustPropagateFaultToDownstreamNotGracefulComplete()
        {
            var vertex = new GatedMultiVertex();
            var downstream1 = new BufferBlock<IStreamEvent>();
            var downstream2 = new BufferBlock<IStreamEvent>();
            vertex.Setup("stream", "miv");
            vertex.LinkTo(downstream1, new DataflowLinkOptions { PropagateCompletion = true });
            vertex.LinkTo(downstream2, new DataflowLinkOptions { PropagateCompletion = true });
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("miv", 0, 0, new StubVertexHandler(), null);

            try
            {
                Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<string>("msg", 1)));
                await vertex.Entered.Task.WaitAsync(Timeout);

                var boom = new InvalidOperationException("input-fault-broadcast-prop");
                vertex.Targets[1].Fault(boom);
                vertex.Release.TrySetResult();

                var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
                Assert.Same(boom, observed);
                await Assert.ThrowsAnyAsync<Exception>(() => downstream1.Completion.WaitAsync(Timeout));
                await Assert.ThrowsAnyAsync<Exception>(() => downstream2.Completion.WaitAsync(Timeout));
                Assert.True(downstream1.Completion.IsFaulted);
                Assert.True(downstream2.Completion.IsFaulted);
                Assert.Same(boom, VertexOutput.UnwrapSingle(downstream1.Completion.Exception!));
                Assert.Same(boom, VertexOutput.UnwrapSingle(downstream2.Completion.Exception!));
            }
            finally
            {
                vertex.Release.TrySetResult();
                await vertex.DisposeAsync();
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

        // F101: MultipleInputTarget postponed-release StartNew branch must honor cancellation after Complete()
        // and return buffered IRentables without deadlocking.
        [Fact]
        public async Task MultipleInputTarget_PostponedReleaseBranch_CancelAfterCompleteWithBufferedRentable_MustCancelAndReturnRentable()
        {
            using var cts = new CancellationTokenSource();
            var target = new MultipleInputTarget<IStreamEvent>(
                0,
                new DataflowBlockOptions { BoundedCapacity = 1, CancellationToken = cts.Token });
            var reserveTarget = new ReserveThenDeclineTarget();
            target.LinkTo(reserveTarget, new DataflowLinkOptions());

            var buffered = new TrackedPayload();
            buffered.Rent(1);
            Assert.True(await target.SendAsync(new StreamMessage<TrackedPayload>(buffered, 1)));
            await reserveTarget.FirstOffered.Task.WaitAsync(Timeout);
            Assert.True(reserveTarget.Reserve());
            Assert.Equal(1, target.Count);

            // Offer a second message from a real source so it is stored in PostponedMessages,
            // forcing CompleteTargetIfPossible() onto its postponed-release StartNew branch.
            var postponedSource = new BufferBlock<IStreamEvent>();
            Assert.True(postponedSource.Post(new StreamMessage<string>("postponed", 2)));
            postponedSource.LinkTo(target);
            var sw = Stopwatch.StartNew();
            var boundingState = typeof(MultipleInputTarget<IStreamEvent>)
                .GetField("_boundingState", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(target)!;
            var postponedProp = boundingState.GetType().GetField("PostponedMessages", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(boundingState)!;
            var countProp = postponedProp.GetType().GetProperty("Count", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!;
            while ((int)countProp.GetValue(postponedProp)! == 0 && sw.Elapsed < Timeout)
            {
                await Task.Delay(1);
            }
            Assert.True((int)countProp.GetValue(postponedProp)! >= 1);

            target.Complete();

            // Wait deterministically for the postponed-release StartNew branch to drain PostponedMessages,
            // set _sourceCompleted = true, and call _source.Complete() before releasing the reservation.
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

            sw.Restart();
            while (((int)countProp.GetValue(postponedProp)! != 0 ||
                    !(bool)sourceCompletedField.GetValue(target)! ||
                    !(bool)decliningField.GetValue(source)!) &&
                   sw.Elapsed < Timeout)
            {
                await Task.Delay(1);
            }
            Assert.Equal(0, (int)countProp.GetValue(postponedProp)!);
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

            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => target.Completion.WaitAsync(DeadlockTimeout));
            Assert.True(target.Completion.IsCanceled);
            Assert.Equal(0, buffered.RefCount);
            Assert.False(buffered.HadUnderflow);
        }

        // F101: FixedPointVertex.DisposeAsync() must block until MultipleInputTarget drop callbacks finish.
        [Fact]
        public async Task FixedPointVertex_DisposeAsync_MustWaitForTargetDropCompletion()
        {
            var scheduler = new ManualTaskScheduler();
            var vertex = new BlockingFixedPointVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 1,
                MaxDegreeOfParallelism = 1,
                TaskScheduler = scheduler
            });
            vertex.Setup("stream", "fp");
            vertex.EgressSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.LoopSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("fp", 0, 0, new StubVertexHandler(), null);

            var active = new BlockingReturnPayload();
            active.Rent(1);
            active.AllowReturnExit.TrySetResult();

            var buffered = new BlockingReturnPayload();
            buffered.Rent(1);

            try
            {
                Assert.True(await vertex.IngressTarget.SendAsync(new StreamMessage<BlockingReturnPayload>(active, 1)));
                while (!vertex.Entered.Task.IsCompleted && scheduler.RunNext()) { }
                await vertex.Entered.Task.WaitAsync(Timeout);

                // Buffer inside FeedbackTarget without pumping its offer task on ManualTaskScheduler.
                Assert.True(await vertex.FeedbackTarget.SendAsync(new StreamMessage<BlockingReturnPayload>(buffered, 2)));
                var feedbackTarget = ((MultipleInputTargetHolder)vertex.FeedbackTarget).CurrentTargetInstance!;
                Assert.Equal(1, feedbackTarget.Count);

                vertex.Fault(new InvalidOperationException("fp-drop-join"));
                vertex.Release.TrySetResult();
                await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
                scheduler.RunAll();

                await buffered.ReturnEntered.Task.WaitAsync(Timeout);

                var disposeTask = vertex.DisposeAsync().AsTask();
                var finishedEarly = await Task.WhenAny(disposeTask, Task.Delay(150)) == disposeTask;
                buffered.AllowReturnExit.TrySetResult();
                await disposeTask.WaitAsync(Timeout);

                Assert.False(finishedEarly, "FixedPointVertex.DisposeAsync returned before target drop callback finished.");
                Assert.Equal(0, buffered.RefCount);
                Assert.False(buffered.HadUnderflow);
            }
            finally
            {
                vertex.Release.TrySetResult();
                buffered.AllowReturnExit.TrySetResult();
            }
        }
    }
}
