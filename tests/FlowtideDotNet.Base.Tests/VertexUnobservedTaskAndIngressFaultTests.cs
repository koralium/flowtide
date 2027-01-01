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
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class VertexUnobservedTaskAndIngressFaultTests
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("r6-adv"), new TagList(), () => "test");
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

        private sealed class ThrowingUnaryVertex : UnaryVertex<string>
        {
            private readonly Exception? _error;
            public ThrowingUnaryVertex(Exception? error = null)
                : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 }) => _error = error;
            public override string DisplayName => "r6-unary";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<string> OnRecieve(string msg, long time)
                => _error != null ? throw _error : new SingleAsyncEnumerable<string>(msg);
        }

        private sealed class EmitMultiVertex : MultipleInputVertex<string>
        {
            public EmitMultiVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 }) { }
            public override string DisplayName => "r6-multi";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => new SingleAsyncEnumerable<string>(msg);
        }

        private sealed class EmitRoundVertex : MultipleInputRoundVertex<string>
        {
            public EmitRoundVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 }) { }
            public override string DisplayName => "r6-round";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => new SingleAsyncEnumerable<string>(msg);
        }

        private sealed class ThrowingFixedPointVertex : FixedPointVertex<string>
        {
            private readonly Exception? _error;
            public ThrowingFixedPointVertex(Exception? error = null)
                : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 2 }) => _error = error;
            public override string DisplayName => "r6-fp";
            public override bool NoReadSourceInLoop() => true;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnIngressRecieve(string data, long time)
                => _error != null ? throw _error : new SingleAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>(new(0, new(data, time)));
            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnFeedbackRecieve(string data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
        }

        private sealed class BoundedTestIngressVertex : IngressVertex<TrackedPayload>
        {
            private readonly Func<IngressOutput<TrackedPayload>, Task>? _sendInitial;
            public BoundedTestIngressVertex(int capacity = 4, Func<IngressOutput<TrackedPayload>, Task>? sendInitial = null)
                : base(new DataflowBlockOptions { BoundedCapacity = capacity }) => _sendInitial = sendInitial;
            public override string DisplayName => "r6-ingress";
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task SendInitial(IngressOutput<TrackedPayload> output) => _sendInitial?.Invoke(output) ?? Task.CompletedTask;
        }

        private sealed class PostponeThenThrowTarget : ITargetBlock<IStreamEvent>
        {
            private readonly Exception _error;
            private ISourceBlock<IStreamEvent>? _source;
            private DataflowMessageHeader _header;
            private bool _throwOnNext;
            public readonly TaskCompletionSource FirstOffered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public PostponeThenThrowTarget(Exception error) => _error = error;
            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }
            public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, IStreamEvent messageValue, ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
            {
                if (_throwOnNext)
                {
                    throw _error;
                }
                _source = source!;
                _header = messageHeader;
                FirstOffered.TrySetResult();
                return DataflowMessageStatus.Postponed;
            }
            public bool Reserve() => _source!.ReserveMessage(_header, this);
            public void ReleaseAndThrow()
            {
                _throwOnNext = true;
                _source!.ReleaseReservation(_header, this);
            }
        }

        // R6-1a (P1): Pure public-API test (zero reflection, never touches internal
        // GuaranteedBroadcastBlock.Completion or FixedPointSource.Completion). Faulting any 2-link
        // vertex via Fault() or an operator throw deterministically fires TaskScheduler.UnobservedTaskException
        // on GC because GuaranteedBroadcastBlock._completion (ContinueWith().Unwrap()) and
        // FixedPointSource._completion (Task.WhenAll) eagerly allocate composite tasks that no vertex observes.
        [Theory]
        [InlineData("unary-fault")]
        [InlineData("unary-operator-throw")]
        [InlineData("multi-fault")]
        [InlineData("round-fault")]
        [InlineData("fixedpoint-fault")]
        [InlineData("fixedpoint-operator-throw")]
        [InlineData("ingress-fault")]
        public async Task MultiLinkVertex_FaultedCompletion_MustNotTriggerUnobservedTaskException(string mode)
        {
            var marker = $"r6-unobserved-{mode}-{Guid.NewGuid():N}";
            var unobserved = new ConcurrentQueue<AggregateException>();
            void Handler(object? sender, UnobservedTaskExceptionEventArgs e)
            {
                if (e.Exception.Flatten().InnerExceptions.Any(inner => inner.Message == marker))
                {
                    unobserved.Enqueue(e.Exception);
                    e.SetObserved();
                }
            }

            TaskScheduler.UnobservedTaskException += Handler;
            try
            {
                await RunAndFaultMultiLinkVertexAsync(mode, marker);

                for (int i = 0; i < 10; i++)
                {
                    await Task.Delay(10);
                    GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
                    GC.WaitForPendingFinalizers();
                    GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
                }

                Assert.Empty(unobserved);
            }
            finally
            {
                TaskScheduler.UnobservedTaskException -= Handler;
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static async Task RunAndFaultMultiLinkVertexAsync(string mode, string marker)
        {
            var boom = new InvalidOperationException(marker);
            var d1 = new BufferBlock<IStreamEvent>();
            var d2 = new BufferBlock<IStreamEvent>();
            var linkOpts = new DataflowLinkOptions { PropagateCompletion = true };

            IStreamVertex vertex;
            if (mode == "unary-fault")
            {
                var v = new ThrowingUnaryVertex();
                v.Setup("stream", "op");
                v.LinkTo(d1, linkOpts);
                v.LinkTo(d2, linkOpts);
                v.CreateBlock();
                v.Link();
                v.Fault(boom);
                vertex = v;
            }
            else if (mode == "unary-operator-throw")
            {
                var v = new ThrowingUnaryVertex(boom);
                v.Setup("stream", "op");
                v.LinkTo(d1, linkOpts);
                v.LinkTo(d2, linkOpts);
                v.CreateBlock();
                v.Link();
                Assert.True(await v.SendAsync(new StreamMessage<string>("x", 1)));
                vertex = v;
            }
            else if (mode == "multi-fault")
            {
                var v = new EmitMultiVertex();
                v.Setup("stream", "op");
                v.LinkTo(d1, linkOpts);
                v.LinkTo(d2, linkOpts);
                v.CreateBlock();
                v.Link();
                v.Fault(boom);
                vertex = v;
            }
            else if (mode == "round-fault")
            {
                var v = new EmitRoundVertex();
                v.Setup("stream", "op");
                v.LinkTo(d1, linkOpts);
                v.LinkTo(d2, linkOpts);
                v.CreateBlock();
                v.Link();
                v.Fault(boom);
                vertex = v;
            }
            else if (mode == "fixedpoint-fault")
            {
                var v = new ThrowingFixedPointVertex();
                v.Setup("stream", "op");
                v.EgressSource.LinkTo(d1, linkOpts);
                v.EgressSource.LinkTo(d2, linkOpts);
                v.LoopSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
                v.CreateBlock();
                v.Link();
                v.Fault(boom);
                vertex = v;
            }
            else if (mode == "fixedpoint-operator-throw")
            {
                var v = new ThrowingFixedPointVertex(boom);
                v.Setup("stream", "op");
                v.EgressSource.LinkTo(d1, linkOpts);
                v.EgressSource.LinkTo(d2, linkOpts);
                v.LoopSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
                v.CreateBlock();
                v.Link();
                Assert.True(await v.IngressTarget.SendAsync(new StreamMessage<string>("x", 1)));
                vertex = v;
            }
            else
            {
                var v = new BoundedTestIngressVertex();
                v.Setup("stream", "op");
                v.LinkTo(d1, linkOpts);
                v.LinkTo(d2, linkOpts);
                v.CreateBlock();
                v.Link();
                v.Fault(boom);
                vertex = v;
            }

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
            Assert.Same(boom, observed);

            await Assert.ThrowsAnyAsync<Exception>(() => d1.Completion.WaitAsync(Timeout));
            await Assert.ThrowsAnyAsync<Exception>(() => d2.Completion.WaitAsync(Timeout));

            await vertex.DisposeAsync();
        }

        // R6-1b (P1): Disposing or restarting an open serial UnaryVertex calls outputBlock.Abandon(),
        // faulting DropAwareActionBlock with s_sourceFaultAbort ("Vertex output faulted.").
        // BoundedOutputSource.MarkInputCompleted returns early on _abandoned without reading input.Exception,
        // leaving actionBlock.Completion unobserved and triggering TaskScheduler.UnobservedTaskException on GC.
        [Fact]
        public async Task UnaryVertex_DisposeAsyncWhileOpen_MustNotTriggerUnobservedTaskException()
        {
            var unobserved = new ConcurrentQueue<AggregateException>();
            void Handler(object? sender, UnobservedTaskExceptionEventArgs e)
            {
                if (e.Exception.Flatten().InnerExceptions.Any(inner => inner.Message == "Vertex output faulted."))
                {
                    unobserved.Enqueue(e.Exception);
                    e.SetObserved();
                }
            }

            TaskScheduler.UnobservedTaskException += Handler;
            try
            {
                await DisposeOpenUnaryVertexAsync();

                for (int i = 0; i < 10; i++)
                {
                    await Task.Delay(10);
                    GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
                    GC.WaitForPendingFinalizers();
                    GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
                }

                Assert.Empty(unobserved);
            }
            finally
            {
                TaskScheduler.UnobservedTaskException -= Handler;
            }
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static async Task DisposeOpenUnaryVertexAsync()
        {
            var v = new ThrowingUnaryVertex();
            v.Setup("stream", "op");
            v.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            v.CreateBlock();
            v.Link();
            await v.DisposeAsync();
            try { await v.Completion.WaitAsync(Timeout); } catch { }
        }

        // R6-2 (P2): IngressVertex's new F93 GuaranteedBroadcastBlock onFault callback faults
        // ingressState._block directly without canceling ingressState._tokenSource first, violating
        // IngressVertex's cancel-before-fault contract: a backpressure-parked IngressOutput.SendAsync
        // sees SendAsync return false without throwing OperationCanceledException, silently reporting
        // success for an undelivered batch and permanently leaking its IRentable rents.
        [Fact]
        public async Task IngressVertex_BroadcastLinkFaultWhileSendAsyncParked_MustCancelSendAndReturnRent()
        {
            var boom = new InvalidOperationException("ingress-parked-send-boom");
            var healthy = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            var throwing = new PostponeThenThrowTarget(boom);

            var reservedReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var sendOutcomeKnown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var acceptedCount = 0;
            var faultTriggered = 0;
            var tokenObservedBeforeBlockDeclined = false;
            BufferBlock<IStreamEvent>? capturedBlock = null;
            TrackedPayload? parkedPayload = null;
            var sendCompletedWithoutThrowing = false;

            var ingress = new BoundedTestIngressVertex(capacity: 1, async output =>
            {
                using var reg = output.CancellationToken.Register(() =>
                {
                    var b = Volatile.Read(ref capturedBlock);
                    if (b != null)
                    {
                        var status = ((ITargetBlock<IStreamEvent>)b).OfferMessage(
                            new DataflowMessageHeader(999),
                            new StreamMessage<string>("probe", 0),
                            source: null,
                            consumeToAccept: false);
                        tokenObservedBeforeBlockDeclined = status != DataflowMessageStatus.DecliningPermanently;
                    }
                });
                try
                {
                    // Send message 0 so it reaches both targets; wait until throwing reserves it and healthy holds it.
                    await output.SendAsync(new TrackedPayload());
                    Interlocked.Increment(ref acceptedCount);
                    await reservedReady.Task.ConfigureAwait(false);

                    // Fill every remaining capacity-1 stage (linkBlock, multiplierBlock, _block) until SendAsync
                    // genuinely parks in _block's PostponedMessages queue with zero free downstream capacity.
                    for (int i = 0; i < 16; i++)
                    {
                        var p = new TrackedPayload();
                        Volatile.Write(ref parkedPayload, p);
                        await output.SendAsync(p);
                        if (Volatile.Read(ref faultTriggered) != 0)
                        {
                            sendCompletedWithoutThrowing = true;
                            return;
                        }
                        Interlocked.Increment(ref acceptedCount);
                    }
                    sendCompletedWithoutThrowing = true;
                }
                catch (OperationCanceledException)
                {
                    sendCompletedWithoutThrowing = false;
                }
                finally
                {
                    sendOutcomeKnown.TrySetResult();
                }
            });

            ingress.Setup("stream", "ing-park");
            ingress.LinkTo(healthy, new DataflowLinkOptions());
            ingress.LinkTo(throwing, new DataflowLinkOptions());
            ingress.CreateBlock();
            ingress.Link();
            await ingress.Initialize("ing-park", 0, 0, new StubVertexHandler(), null);

            try
            {
                _ = ingress.InitializationCompleted();
                await throwing.FirstOffered.Task.WaitAsync(Timeout);
                Assert.True(throwing.Reserve());

                // Wait until healthy also holds message 0 so neither broadcast link can drain any further messages.
                var sw = Stopwatch.StartNew();
                while (healthy.Count < 1 && sw.Elapsed < Timeout)
                {
                    await Task.Delay(1);
                }
                Assert.Equal(1, healthy.Count);

                reservedReady.TrySetResult();

                // Wait until all 3 capacity-1 stages (linkBlock, multiplierBlock, _block) are full
                // (at least 3 accepted sends after msg 0? msg 0 is in linkBlock2/healthy, msg 1 in multiplierBlock,
                // msg 2 in _block -> 3 accepted total) AND the next SendAsync is parked in _block's PostponedMessages.
                var ingressState = typeof(IngressVertex<TrackedPayload>)
                    .GetField("_ingressState", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .GetValue(ingress)!;
                var block = (BufferBlock<IStreamEvent>)ingressState.GetType()
                    .GetField("_block", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public)!
                    .GetValue(ingressState)!;
                Volatile.Write(ref capturedBlock, block);
                var boundingState = typeof(BufferBlock<IStreamEvent>)
                    .GetField("_boundingState", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .GetValue(block)!;
                var postponedMessages = boundingState.GetType()
                    .GetField("PostponedMessages", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Public)!
                    .GetValue(boundingState)!;
                var postponedCountProp = postponedMessages.GetType()
                    .GetProperty("Count", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.Public | System.Reflection.BindingFlags.NonPublic)!;

                sw.Restart();
                while ((Volatile.Read(ref acceptedCount) < 3 ||
                        block.Count < 1 ||
                        (int)postponedCountProp.GetValue(postponedMessages)! < 1) &&
                       sw.Elapsed < Timeout)
                {
                    await Task.Delay(1);
                }
                Assert.True(Volatile.Read(ref acceptedCount) >= 3);
                Assert.Equal(1, block.Count);
                Assert.True((int)postponedCountProp.GetValue(postponedMessages)! >= 1);

                Volatile.Write(ref faultTriggered, 1);
                throwing.ReleaseAndThrow();

                await sendOutcomeKnown.Task.WaitAsync(Timeout);
                var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => ingress.Completion.WaitAsync(Timeout));
                Assert.Same(boom, observed);

                Assert.True(tokenObservedBeforeBlockDeclined, "Broadcast onFault must cancel _tokenSource before faulting _block.");
                Assert.False(sendCompletedWithoutThrowing, "IngressOutput.SendAsync silently returned success on faulted _block instead of throwing OperationCanceledException.");
                var finalParked = Volatile.Read(ref parkedPayload);
                Assert.NotNull(finalParked);
                Assert.Equal(0, finalParked!.RefCount);
                Assert.False(finalParked.HadUnderflow);
            }
            finally
            {
                reservedReady.TrySetResult();
                await ingress.DisposeAsync();
            }
        }

        // F93 / F112: IngressVertex.LinkTo deduplicates identical target references so _linkCount matches
        // actual target deliveries and IRentables do not over-rent or leak.
        [Fact]
        public async Task IngressVertex_LinkToSameTargetTwice_DeduplicatesAndDoesNotOverRent()
        {
            var payload = new TrackedPayload();
            var target = new BufferBlock<IStreamEvent>();
            var sent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var ingress = new BoundedTestIngressVertex(capacity: 4, async output =>
            {
                await output.SendAsync(payload);
                sent.TrySetResult();
            });
            ingress.Setup("stream", "ing-dedupe");
            ingress.LinkTo(target, new DataflowLinkOptions());
            ingress.LinkTo(target, new DataflowLinkOptions());
            ingress.CreateBlock();
            ingress.Link();
            await ingress.Initialize("ing-dedupe", 0, 0, new StubVertexHandler(), null);

            try
            {
                _ = ingress.InitializationCompleted();
                await sent.Task.WaitAsync(Timeout);
                var received = await target.ReceiveAsync(Timeout);
                var streamMsg = Assert.IsType<StreamMessage<TrackedPayload>>(received);
                Assert.Same(payload, streamMsg.Data);
                Assert.Equal(1, payload.RefCount);
                payload.Return();
                Assert.Equal(0, payload.RefCount);
                Assert.False(payload.HadUnderflow);
            }
            finally
            {
                ingress.Complete();
                try { await ingress.Completion.WaitAsync(Timeout); } catch { }
                await ingress.DisposeAsync();
            }
        }

        // F96 / F112: MultipleInputRoundVertex active Fault() and input fault must propagate Fault to
        // both PropagateCompletion=true downstreams instead of graceful RanToCompletion.
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task MultiLinkMultipleInputRoundVertex_FaultOrInputFaultWhileActive_MustPropagateFaultToDownstream(bool faultViaInput)
        {
            var boom = new InvalidOperationException(faultViaInput ? "r6-round-input-boom" : "r6-round-direct-boom");
            var d1 = new BufferBlock<IStreamEvent>();
            var d2 = new BufferBlock<IStreamEvent>();
            var linkOpts = new DataflowLinkOptions { PropagateCompletion = true };

            var vertex = new EmitRoundVertex();
            vertex.Setup("stream", "r6-round-f96");
            vertex.LinkTo(d1, linkOpts);
            vertex.LinkTo(d2, linkOpts);
            vertex.CreateBlock();
            vertex.Link();

            try
            {
                if (faultViaInput)
                {
                    vertex.Targets[0].Fault(boom);
                }
                else
                {
                    vertex.Fault(boom);
                }

                var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
                Assert.Same(boom, observed);

                await Assert.ThrowsAnyAsync<Exception>(() => d1.Completion.WaitAsync(Timeout));
                await Assert.ThrowsAnyAsync<Exception>(() => d2.Completion.WaitAsync(Timeout));
                Assert.True(d1.Completion.IsFaulted);
                Assert.True(d2.Completion.IsFaulted);
                Assert.Same(boom, VertexOutput.UnwrapSingle(d1.Completion.Exception!));
                Assert.Same(boom, VertexOutput.UnwrapSingle(d2.Completion.Exception!));
            }
            finally
            {
                await vertex.DisposeAsync();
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

        private sealed class GatedBlockingRoundVertex : MultipleInputRoundVertex<BlockingReturnPayload>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public GatedBlockingRoundVertex()
                : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 }) { }

            public override string DisplayName => "r6-round-quiesce";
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

        // F99 / F112: MultipleInputRoundVertex.DisposeAsync() must still await input target drop completion
        // even if funnelEnded faults.
        [Fact]
        public async Task MultipleInputRoundVertex_DisposeAsyncWithFaultedFunnelCleanup_MustStillAwaitTargetDropReturns()
        {
            var vertex = new GatedBlockingRoundVertex();
            vertex.WrapFunnelCleanupForTests = async inner =>
            {
                await inner.ConfigureAwait(false);
                throw new InvalidOperationException("injected-funnel-cleanup-fault");
            };
            vertex.Setup("stream", "r6-round-dispose");
            vertex.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();

            var active = new BlockingReturnPayload();
            active.AllowReturnExit.TrySetResult();
            active.Rent(1);
            var funnelFiller = new BlockingReturnPayload();
            funnelFiller.AllowReturnExit.TrySetResult();
            funnelFiller.Rent(1);
            var buffered = new BlockingReturnPayload();
            buffered.Rent(1);

            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<BlockingReturnPayload>(active, 1)));
            await vertex.Entered.Task.WaitAsync(Timeout);
            // Fill the bounded funnel (capacity 1) so the next message stays buffered in target 1's MultipleInputTarget.
            Assert.True(await vertex.Targets[1].SendAsync(new StreamMessage<BlockingReturnPayload>(funnelFiller, 2)));
            var target1 = vertex.Targets[1].CurrentTargetInstance!;
            var sw = Stopwatch.StartNew();
            while (target1.Count != 0 && sw.Elapsed < Timeout)
            {
                await Task.Delay(1);
            }
            Assert.True(await vertex.Targets[1].SendAsync(new StreamMessage<BlockingReturnPayload>(buffered, 3)));
            sw.Restart();
            while (target1.Count == 0 && sw.Elapsed < Timeout)
            {
                await Task.Delay(1);
            }
            Assert.Equal(1, target1.Count);

            // Fault the vertex and release the actor so block.Completion.IsCompleted is true and funnelEnded runs & throws,
            // while target 1's drop callback blocks on buffered.AllowReturnExit.
            vertex.Fault(new InvalidOperationException("r6-round-dispose-boom"));
            vertex.Release.TrySetResult();
            await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
            await buffered.ReturnEntered.Task.WaitAsync(Timeout);

            var disposeTask = vertex.DisposeAsync().AsTask();
            try
            {
                Assert.False(await Task.WhenAny(disposeTask, Task.Delay(150)) == disposeTask,
                    "DisposeAsync returned before target drop callback finished despite faulted funnelEnded.");
            }
            finally
            {
                buffered.AllowReturnExit.TrySetResult();
                await disposeTask.WaitAsync(Timeout);
            }

            Assert.Equal(0, buffered.RefCount);
            Assert.False(buffered.HadUnderflow);
        }
    }
}
