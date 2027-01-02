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
using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Base.Exceptions;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Metrics.Internal;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class VertexTeardownAndBackpressureTests
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("red-test-r3"), new TagList(), () => "test");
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

        private sealed class BlockingReturnPayload : IRentable
        {
            private int _refCount;
            public readonly TaskCompletionSource ReturnEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly ManualResetEventSlim AllowReturn = new(false);

            public int RefCount => Volatile.Read(ref _refCount);
            public void Rent(int count) => Interlocked.Add(ref _refCount, count);
            public void Return()
            {
                ReturnEntered.TrySetResult();
                AllowReturn.Wait();
                Interlocked.Decrement(ref _refCount);
            }
        }

        private sealed class ThrowingTarget : ITargetBlock<IStreamEvent>
        {
            private readonly Exception _error;
            public readonly TaskCompletionSource Offered = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public ThrowingTarget(Exception error) => _error = error;

            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }

            public DataflowMessageStatus OfferMessage(
                DataflowMessageHeader messageHeader,
                IStreamEvent messageValue,
                ISourceBlock<IStreamEvent>? source,
                bool consumeToAccept)
            {
                Offered.TrySetResult();
                throw _error;
            }
        }

        private sealed class MultiEmitMultiVertex : MultipleInputVertex<TrackedPayload>
        {
            public readonly List<TrackedPayload> Emitted = new();
            public readonly TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public int EmitCount { get; set; }
            public int NotifyAtEmit { get; set; } = int.MaxValue;

            public MultiEmitMultiVertex(ExecutionDataflowBlockOptions options) : base(2, options) { }
            public override string DisplayName => "r3-multi";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<TrackedPayload> OnRecieve(int targetId, TrackedPayload msg, long time)
            {
                for (int i = 0; i < EmitCount; i++)
                {
                    var p = new TrackedPayload(100 + i);
                    int count;
                    lock (Emitted)
                    {
                        Emitted.Add(p);
                        count = Emitted.Count;
                    }
                    if (count == NotifyAtEmit)
                    {
                        ReachedNotify.TrySetResult();
                    }
                    yield return p;
                }
                await Task.CompletedTask;
            }
        }

        private sealed class GatedBlockingMultiVertex : MultipleInputVertex<BlockingReturnPayload>
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public GatedBlockingMultiVertex(ExecutionDataflowBlockOptions options) : base(2, options) { }
            public override string DisplayName => "r3-blocking-multi";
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

        private sealed class MultiEmitUnaryVertex : UnaryVertex<TrackedPayload>
        {
            public readonly List<TrackedPayload> Emitted = new();
            public readonly TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public int EmitCount { get; set; }
            public int NotifyAtEmit { get; set; } = int.MaxValue;

            public MultiEmitUnaryVertex(ExecutionDataflowBlockOptions options) : base(options) { }
            public override string DisplayName => "r3-unary";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            public override async IAsyncEnumerable<TrackedPayload> OnRecieve(TrackedPayload msg, long time)
            {
                for (int i = 0; i < EmitCount; i++)
                {
                    var p = new TrackedPayload(300 + i);
                    int count;
                    lock (Emitted)
                    {
                        Emitted.Add(p);
                        count = Emitted.Count;
                    }
                    if (count == NotifyAtEmit)
                    {
                        ReachedNotify.TrySetResult();
                    }
                    yield return p;
                }
                await Task.CompletedTask;
            }
        }

        private sealed class MultiEmitFixedPointVertex : FixedPointVertex<TrackedPayload>
        {
            public readonly List<TrackedPayload> Emitted = new();
            public readonly TaskCompletionSource ReachedNotify = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource ReleaseAfterEmit = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public int EmitCount { get; set; } = 1;
            public int NotifyAtEmit { get; set; } = int.MaxValue;
            public bool HoldAfterEmit { get; set; }

            public MultiEmitFixedPointVertex(ExecutionDataflowBlockOptions options) : base(options) { }
            public override string DisplayName => "r3-fp";
            public override bool NoReadSourceInLoop() => true;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;

            protected override async IAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>> OnIngressRecieve(TrackedPayload data, long time)
            {
                for (int i = 0; i < EmitCount; i++)
                {
                    var p = new TrackedPayload(400 + i);
                    int count;
                    lock (Emitted)
                    {
                        Emitted.Add(p);
                        count = Emitted.Count;
                    }
                    if (count == NotifyAtEmit)
                    {
                        ReachedNotify.TrySetResult();
                    }
                    yield return new KeyValuePair<int, StreamMessage<TrackedPayload>>(0, new StreamMessage<TrackedPayload>(p, time));
                }
                if (HoldAfterEmit)
                {
                    await ReleaseAfterEmit.Task.ConfigureAwait(false);
                }
            }

            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>> OnFeedbackRecieve(TrackedPayload data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>>.Instance;
        }

        private sealed class WatermarkVertex : MultipleInputVertex<string>
        {
            public WatermarkVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 8, MaxDegreeOfParallelism = 1 }) { }
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public override string DisplayName => "r3-watermark";
            public override Task OnCheckpoint() => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => EmptyAsyncEnumerable<string>.Instance;
            public override IAsyncEnumerable<string> OnTrigger(string name, object? state) => new SingleAsyncEnumerable<string>(name);

            protected override async IAsyncEnumerable<string> OnWatermark(Watermark watermark)
            {
                Entered.TrySetResult();
                await Release.Task.ConfigureAwait(false);
                yield break;
            }
        }

        private sealed class PostOnFailedConsumeSource : ISourceBlock<int>
        {
            private readonly ITargetBlock<int> _target;
            private readonly int _injectValue;
            public bool InjectAccepted;

            public PostOnFailedConsumeSource(ITargetBlock<int> target, int injectValue)
            {
                _target = target;
                _injectValue = injectValue;
            }

            public Task Completion => Task.CompletedTask;
            public void Complete() { }
            public void Fault(Exception exception) { }
            public IDisposable LinkTo(ITargetBlock<int> target, DataflowLinkOptions linkOptions) => throw new NotImplementedException();
            public bool ReserveMessage(DataflowMessageHeader messageHeader, ITargetBlock<int> target) => false;
            public void ReleaseReservation(DataflowMessageHeader messageHeader, ITargetBlock<int> target) { }

            public int ConsumeMessage(DataflowMessageHeader messageHeader, ITargetBlock<int> target, out bool messageConsumed)
            {
                InjectAccepted = _target.Post(_injectValue);
                messageConsumed = false;
                return default;
            }
        }

        private sealed class ManualTaskScheduler : TaskScheduler
        {
            protected override void QueueTask(Task task) { }
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
        }

        private sealed class TargetCoreAdapter : ITargetBlock<int>
        {
            private readonly TargetCore<int> _core;
            public TargetCoreAdapter(TargetCore<int> core) => _core = core;
            public Task Completion => _core.Completion;
            public void Complete() => _core.Complete(null, dropPendingMessages: false);
            public void Fault(Exception exception) => _core.Complete(exception, dropPendingMessages: true);
            public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, int messageValue, ISourceBlock<int>? source, bool consumeToAccept)
                => _core.OfferMessage(messageHeader, messageValue, source, consumeToAccept);
        }

        private static void DrainAll(BufferBlock<IStreamEvent> downstream)
        {
            while (downstream.TryReceive(out var ev))
            {
                VertexOutput.ReturnEvent(ev, 1);
            }
            downstream.LinkTo(new ActionBlock<IStreamEvent>(static ev => VertexOutput.ReturnEvent(ev, 1)));
        }

        private static async Task WaitUntilAsync(Func<bool> condition, string failureMessage)
        {
            var sw = Stopwatch.StartNew();
            while (!condition())
            {
                if (sw.Elapsed > Timeout)
                {
                    Assert.Fail(failureMessage);
                }
                await Task.Delay(5);
            }
        }

        // F61 / F67 / F20 / F49: Engine FailureStreamState sequence (CancelPendingOperations -> Fault(BlockStopException))
        // must never deadlock multi-link vertices or FixedPointVertex under downstream backpressure.
        [Theory]
        [InlineData("multi-2links")]
        [InlineData("fixed-point")]
        public async Task FailureStreamStateSequence_CancelThenFault_MultiLinkAndFixedPoint_MustNotDeadlock(string mode)
        {
            var downstream1 = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            var downstream2 = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });

            IStreamVertex vertex;
            if (mode == "multi-2links")
            {
                var mv = new MultiEmitMultiVertex(new ExecutionDataflowBlockOptions
                {
                    BoundedCapacity = 1,
                    MaxDegreeOfParallelism = 1
                })
                { EmitCount = 8, NotifyAtEmit = 5 };
                mv.Setup("stream", "op");
                mv.LinkTo(downstream1, new DataflowLinkOptions());
                mv.LinkTo(downstream2, new DataflowLinkOptions());
                mv.CreateBlock();
                mv.Link();
                await mv.Initialize("op", 0, 0, new StubVertexHandler(), null);
                vertex = mv;

                var input = new TrackedPayload(1); input.Rent(1);
                Assert.True(await mv.Targets[0].SendAsync(new StreamMessage<TrackedPayload>(input, 1)));
                Assert.True(await downstream1.OutputAvailableAsync().WaitAsync(Timeout));
                Assert.True(await downstream2.OutputAvailableAsync().WaitAsync(Timeout));
                await mv.ReachedNotify.Task.WaitAsync(Timeout);
            }
            else
            {
                var fp = new MultiEmitFixedPointVertex(new ExecutionDataflowBlockOptions
                {
                    BoundedCapacity = 1,
                    MaxDegreeOfParallelism = 1
                })
                { EmitCount = 6, NotifyAtEmit = 6 };
                fp.Setup("stream", "op");
                fp.EgressSource.LinkTo(downstream1, new DataflowLinkOptions());
                fp.CreateBlock();
                fp.Link();
                await fp.Initialize("op", 0, 0, new StubVertexHandler(), null);
                vertex = fp;

                var input = new TrackedPayload(1); input.Rent(1);
                Assert.True(await fp.IngressTarget.SendAsync(new StreamMessage<TrackedPayload>(input, 1)));
                Assert.True(await downstream1.OutputAvailableAsync().WaitAsync(Timeout));
                await fp.ReachedNotify.Task.WaitAsync(Timeout);
                var target = ((FixedPointSource)fp.EgressSource).Target;
                var outputCountProp = target.GetType().GetProperty("OutputCount")!;
                await WaitUntilAsync(
                    () => (int)outputCountProp.GetValue(target)! >= 1,
                    "Expected _egressSource to buffer outputs.");
            }

            try
            {
                await ((IStreamVertexCancellation)vertex).CancelPendingOperations();
                vertex.Fault(new BlockStopException("Faulting block due to stream failure."));

                var completed = await Task.WhenAny(vertex.Completion, Task.Delay(Timeout));
                Assert.True(completed == vertex.Completion,
                    $"FailureStreamState teardown sequence (CancelPendingOperations -> Fault(BlockStopException)) deadlocked for {mode}.");
            }
            finally
            {
                DrainAll(downstream1);
                DrainAll(downstream2);
                vertex.Fault(new InvalidOperationException("cleanup"));
                try { await vertex.Completion.WaitAsync(Timeout); } catch { }
                await vertex.DisposeAsync();
            }
        }

        // F57 / F20 / F67 / F58 / F70: Downstream OfferMessage throw on FixedPoint egress must fault
        // FixedPointVertex.Completion promptly without hanging or hitting TargetCore Debug.Assert.
        [Fact]
        public async Task FixedPointVertex_DownstreamOfferThrowsOnEgress_MustFaultVertexWithoutHanging()
        {
            var downstreamError = new InvalidOperationException("egress-downstream-boom");
            var vertex = new MultiEmitFixedPointVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 2,
                MaxDegreeOfParallelism = 1
            })
            {
                EmitCount = 1,
                NotifyAtEmit = 1,
                HoldAfterEmit = false
            };
            var target = new ThrowingTarget(downstreamError);
            vertex.Setup("stream", "op");
            vertex.EgressSource.LinkTo(target, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var input = new TrackedPayload(1); input.Rent(1);
            Assert.True(await vertex.IngressTarget.SendAsync(new StreamMessage<TrackedPayload>(input, 1)));
            await target.Offered.Task.WaitAsync(Timeout);

            try
            {
                await Assert.ThrowsAnyAsync<Exception>(
                    () => vertex.EgressSource.Completion.WaitAsync(Timeout));
                Assert.True(vertex.EgressSource.Completion.IsFaulted);
                Assert.Contains(vertex.EgressSource.Completion.Exception!.Flatten().InnerExceptions,
                    e => ReferenceEquals(e, downstreamError));

                var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(1)));
                Assert.Same(downstreamError, observed);
            }
            finally
            {
                vertex.ReleaseAfterEmit.TrySetResult();
                vertex.Fault(new InvalidOperationException("cleanup"));
                try { await vertex.Completion.WaitAsync(Timeout); } catch { }
                await vertex.DisposeAsync();
            }
        }

        // F65 / F72 / F20: Vertex Completion property must return a stable Task instance.
        [Fact]
        public async Task VertexCompletionProperty_MustReturnStableTaskInstance()
        {
            {
                var fp = new MultiEmitFixedPointVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 2 });
                fp.Setup("stream", "fp");
                fp.CreateBlock();
                fp.Link();
                await fp.Initialize("fp", 0, 0, new StubVertexHandler(), null);
                try
                {
                    Assert.Same(fp.Completion, fp.Completion);
                }
                finally
                {
                    fp.Complete();
                    await fp.Completion.WaitAsync(Timeout);
                    await fp.DisposeAsync();
                }
            }

            {
                var mv = new MultiEmitMultiVertex(new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 });
                mv.Setup("stream", "mv");
                mv.LinkTo(new BufferBlock<IStreamEvent>(), new DataflowLinkOptions());
                mv.LinkTo(new BufferBlock<IStreamEvent>(), new DataflowLinkOptions());
                mv.CreateBlock();
                mv.Link();
                await mv.Initialize("mv", 0, 0, new StubVertexHandler(), null);
                try
                {
                    Assert.Same(mv.Completion, mv.Completion);
                }
                finally
                {
                    mv.Complete();
                    try { await mv.Completion.WaitAsync(Timeout); } catch (OperationCanceledException) { }
                    await mv.DisposeAsync();
                }
            }
        }

        // F76 / F49: Serial UnaryVertex CancelPendingOperations after Complete while output is backpressured
        // (and when CancelPendingOperations fires before input finishes while output is backpressured) must not deadlock.
        [Fact]
        public async Task UnaryVertex_SerialCancelPendingOperationsAfterCompleteWhileBackpressured_MustNotDeadlock()
        {
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            var vertex = new MultiEmitUnaryVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1
            })
            { EmitCount = 3 };
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var actionBlock = (IDataflowBlock)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_actionBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(vertex)!;
            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(vertex)!;

            var input = new TrackedPayload(1); input.Rent(1);
            Assert.True(await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1)));
            vertex.Complete();

            await actionBlock.Completion.WaitAsync(Timeout);
            Assert.True(await downstream.OutputAvailableAsync().WaitAsync(Timeout));
            await WaitUntilAsync(() => outputBlock.IsInputCompleted && downstream.Count == 1,
                "Expected serial UnaryVertex input to complete while output remains backpressured.");

            try
            {
                await ((IStreamVertexCancellation)vertex).CancelPendingOperations();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => vertex.Completion.WaitAsync(Timeout));
                Assert.True(vertex.Completion.IsCanceled);
                Assert.Equal(0, input.RefCount);
            }
            finally
            {
                DrainAll(downstream);
                vertex.Fault(new InvalidOperationException("cleanup"));
                try { await vertex.Completion.WaitAsync(Timeout); } catch { }
                await vertex.DisposeAsync();
            }

            foreach (var p in vertex.Emitted)
            {
                Assert.Equal(0, p.RefCount);
                Assert.False(p.HadUnderflow);
            }
        }

        [Fact]
        public async Task UnaryVertex_SerialCancelPendingOperationsWhileSendSlowBackpressuredThenComplete_MustNotDeadlockAndMustReturnRentables()
        {
            var downstream = new BufferBlock<IStreamEvent>(new DataflowBlockOptions { BoundedCapacity = 1 });
            var vertex = new MultiEmitUnaryVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 2,
                MaxDegreeOfParallelism = 1
            })
            { EmitCount = 5, NotifyAtEmit = 4 };
            vertex.Setup("stream", "op");
            vertex.LinkTo(downstream, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var outputBlock = (BoundedOutputSource)typeof(UnaryVertex<TrackedPayload>)
                .GetField("_outputBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(vertex)!;

            var input = new TrackedPayload(1); input.Rent(1);
            Assert.True(await vertex.SendAsync(new StreamMessage<TrackedPayload>(input, 1)));
            Assert.True(await downstream.OutputAvailableAsync().WaitAsync(Timeout));
            await vertex.ReachedNotify.Task.WaitAsync(Timeout);
            await WaitUntilAsync(() => outputBlock.Count == 2,
                "Expected serial UnaryVertex outputBlock to saturate while OnRecieve blocks in SendSlowAsync.");

            try
            {
                await ((IStreamVertexCancellation)vertex).CancelPendingOperations();
                vertex.Complete();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(
                    () => vertex.Completion.WaitAsync(Timeout));
                Assert.True(vertex.Completion.IsCanceled);
                Assert.Equal(0, input.RefCount);
            }
            finally
            {
                DrainAll(downstream);
                await vertex.DisposeAsync();
            }

            foreach (var p in vertex.Emitted)
            {
                Assert.Equal(0, p.RefCount);
                Assert.False(p.HadUnderflow);
            }
        }

        // F75: TargetCore.TryConsumePostponedMessage early `return true` on retry dequeue (TargetCore.cs:681)
        // skips both CurrentCount -= 1 and _reorderingBuffer.IgnoreItem(messageId).
        [Fact]
        public void TargetCore_TryConsumePostponedMessage_RetryDequeueMustNotLeakCurrentCountOrReorderingId()
        {
            var emitted = new List<int>();
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 2,
                MaxDegreeOfParallelism = 2,
                EnsureOrdered = true,
                TaskScheduler = new ManualTaskScheduler()
            };
            var dummyOwner = new BufferBlock<int>();
            var reorderingBuffer = new ReorderingBuffer<int>(dummyOwner, (_, item) => emitted.Add(item));
            var targetCore = new TargetCore<int>(
                dummyOwner,
                static _ => { },
                reorderingBuffer,
                options,
                TargetCoreOptions.None);

            Assert.Equal(DataflowMessageStatus.Accepted,
                targetCore.OfferMessage(Common.SingleMessageHeader, 0, source: null, consumeToAccept: false));
            Assert.Equal(DataflowMessageStatus.Accepted,
                targetCore.OfferMessage(Common.SingleMessageHeader, 1, source: null, consumeToAccept: false));

            var adapter = new TargetCoreAdapter(targetCore);
            var customSource = new PostOnFailedConsumeSource(adapter, injectValue: 99);
            Assert.Equal(DataflowMessageStatus.Postponed,
                targetCore.OfferMessage(new DataflowMessageHeader(1), 42, customSource, consumeToAccept: true));

            var tryGet = typeof(TargetCore<int>).GetMethod("TryGetNextAvailableOrPostponedMessage", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var args0 = new object?[] { null };
            Assert.True((bool)tryGet.Invoke(targetCore, args0)!);
            var msg0 = (KeyValuePair<int, long>)args0[0]!;
            reorderingBuffer.AddItem(msg0.Value, msg0.Key, itemIsValid: true);
            targetCore.ChangeBoundingCount(-1);

            var args1 = new object?[] { null };
            Assert.True((bool)tryGet.Invoke(targetCore, args1)!);
            var msg1 = (KeyValuePair<int, long>)args1[0]!;
            reorderingBuffer.AddItem(msg1.Value, msg1.Key, itemIsValid: true);
            targetCore.ChangeBoundingCount(-1);

            var argsNext = new object?[] { null };
            Assert.True((bool)tryGet.Invoke(targetCore, argsNext)!);
            Assert.True(customSource.InjectAccepted);
            var msg99 = (KeyValuePair<int, long>)argsNext[0]!;
            Assert.Equal(99, msg99.Key);

            reorderingBuffer.AddItem(msg99.Value, msg99.Key, itemIsValid: true);
            targetCore.ChangeBoundingCount(-1);

            Assert.Equal(new[] { 0, 1, 99 }, emitted);

            Assert.Equal(DataflowMessageStatus.Accepted,
                targetCore.OfferMessage(Common.SingleMessageHeader, 100, source: null, consumeToAccept: false));
            Assert.Equal(DataflowMessageStatus.Accepted,
                targetCore.OfferMessage(Common.SingleMessageHeader, 101, source: null, consumeToAccept: false));
        }

        // F21 / F51 / F78: Standalone BoundedOutputSource cancellation without Complete() must cancel Completion.
        [Fact]
        public async Task BoundedOutputSource_StandaloneCancellationWithoutComplete_MustCancelCompletion()
        {
            using var cts = new CancellationTokenSource();
            var output = VertexOutput.CreateOutput<TrackedPayload>(
                new ExecutionDataflowBlockOptions { BoundedCapacity = 2, CancellationToken = cts.Token },
                cts.Token,
                () => 1,
                expectAttachedInput: false);

            var payload = new TrackedPayload(1);
            payload.Rent(1);
            Assert.True(output.TryPost(new StreamMessage<TrackedPayload>(payload, 1)));

            cts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => output.Completion.WaitAsync(Timeout));
            Assert.True(output.Completion.IsCanceled);
            Assert.Equal(0, payload.RefCount);
        }

        // F30: Obsolete watermark callback must not mutate successor _initialWatermarkSent.
        [Fact]
        public async Task SupersededWatermarkMustNotSuppressSuccessorInitialDataDone()
        {
            var vertex = new WatermarkVertex();
            var collector = new BufferBlock<IStreamEvent>();
            vertex.Setup("stream", "op");
            vertex.LinkTo(collector, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);
            var oldActor = vertex.CurrentForegroundLifetime.ActorCompletion;
            try
            {
                Assert.True(await vertex.Targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "shared" })));
                Assert.True(await vertex.Targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "shared" })));
                Assert.IsType<InitWatermarksEvent>(await collector.ReceiveAsync(Timeout));
                Assert.True(await vertex.Targets[0].SendAsync(new Watermark("shared", LongWatermarkValue.Create(1))));
                Assert.True(await vertex.Targets[1].SendAsync(new Watermark("shared", LongWatermarkValue.Create(1))));
                await vertex.Entered.Task.WaitAsync(Timeout);

                vertex.CreateBlock();
                vertex.Link();
                Assert.True(await vertex.Targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string>())));
                Assert.True(await vertex.Targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string>())));
                Assert.IsType<InitWatermarksEvent>(await collector.ReceiveAsync(Timeout));

                vertex.Release.TrySetResult();
                try { await oldActor.WaitAsync(Timeout); }
                catch (OperationCanceledException) { }

                var actor = (ITargetBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputVertex<string>)
                    .GetField("_actionBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
                Assert.True(await actor.SendAsync(new(0, new InitialDataDoneEvent())));
                Assert.True(await actor.SendAsync(new(1, new InitialDataDoneEvent())));
                Assert.True(await actor.SendAsync(new(0, new TriggerEvent("barrier", null))));
                var first = await collector.ReceiveAsync(Timeout);
                Assert.IsType<InitialDataDoneEvent>(first);
                var barrier = Assert.IsType<StreamMessage<string>>(await collector.ReceiveAsync(Timeout));
                Assert.Equal("barrier", barrier.Data);
            }
            finally
            {
                vertex.Release.TrySetResult();
                vertex.Fault(new InvalidOperationException("cleanup"));
                try { await vertex.Completion.WaitAsync(Timeout); } catch { }
                await vertex.DisposeAsync();
            }
        }

        // F24 / F74: DisposeAsync must wait for MultipleInputTarget drop callbacks to finish before returning.
        [Fact]
        public async Task MultipleInputVertex_DisposeAsync_MustWaitForTargetDropCompletion()
        {
            var vertex = new GatedBlockingMultiVertex(new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 1,
                MaxDegreeOfParallelism = 1
            });
            vertex.Setup("stream", "op");
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);

            var target1 = vertex.Targets[1].CurrentTargetInstance!;
            var active = new BlockingReturnPayload(); active.Rent(1); active.AllowReturn.Set();
            var bufferedInTarget1 = new BlockingReturnPayload(); bufferedInTarget1.Rent(1);

            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<BlockingReturnPayload>(active, 1)));
            await vertex.Entered.Task.WaitAsync(Timeout);
            // Saturate _actionBlock's BoundedCapacity = 1 (active is running) so bufferedInTarget1 stays in Targets[1].
            Assert.True(await vertex.Targets[1].SendAsync(new StreamMessage<BlockingReturnPayload>(bufferedInTarget1, 2)));
            Assert.Equal(1, target1.Count);

            try
            {
                vertex.Fault(new InvalidOperationException("fault"));
                vertex.Release.TrySetResult();
                await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));

                // Wait until Targets[1]'s drop callback enters bufferedInTarget1.Return() and parks on AllowReturn.
                await bufferedInTarget1.ReturnEntered.Task.WaitAsync(Timeout);

                var disposeTask = vertex.DisposeAsync().AsTask();
                var finishedWhileBlocked = await Task.WhenAny(disposeTask, Task.Delay(150)) == disposeTask;
                bufferedInTarget1.AllowReturn.Set();
                await disposeTask.WaitAsync(Timeout);

                Assert.False(finishedWhileBlocked,
                    "DisposeAsync returned before MultipleInputTarget drop callback finished returning buffered IRentable.");
                Assert.Equal(0, bufferedInTarget1.RefCount);
            }
            finally
            {
                active.AllowReturn.Set();
                bufferedInTarget1.AllowReturn.Set();
                vertex.Release.TrySetResult();
            }
        }

        // F80: StreamContext.IsBlockStopException must recognize nested AggregateException(AggregateException(BlockStopException), ObjectDisposedException)
        // during Deleting/Stopping, while still treating real sibling faults as actionable.
        [Fact]
        public void StreamContext_IsBlockStopException_HandlesNestedTeardownAggregates()
        {
            var isBlockStopCore = typeof(StreamContext)
                .GetMethod("IsBlockStopExceptionCore", BindingFlags.Static | BindingFlags.NonPublic)!;

            var nestedTeardown = new AggregateException(
                new AggregateException(new BlockStopException("stop")),
                new ObjectDisposedException("allocator"));
            Assert.True((bool)isBlockStopCore.Invoke(null, new object?[] { nestedTeardown, true, false })!,
                "Nested AggregateException(AggregateException(BlockStopException), ObjectDisposedException) during teardown should be recognized as BlockStop.");

            Assert.False((bool)isBlockStopCore.Invoke(null, new object?[] { nestedTeardown, false, false })!);

            var nestedWithRealFault = new AggregateException(
                new AggregateException(new BlockStopException("stop")),
                new InvalidOperationException("real-fault"));
            Assert.False((bool)isBlockStopCore.Invoke(null, new object?[] { nestedWithRealFault, true, false })!);
        }
    }
}
