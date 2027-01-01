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
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class DropAwareActionBlockTests
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName => "stream";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("red-test-r2"), new TagList(), () => "test");
            public IStateManagerClient StateClient => null!;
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

        private static async Task StartAsync(IStreamVertex vertex)
        {
            vertex.Setup("stream", "op");
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, new StubVertexHandler(), null);
        }

        // Red test 1A: TargetCore.Complete drains _messages and calls CompleteBlockIfPossible BEFORE running
        // _onMessageDropped, so Completion settles while dropped IRentables still hold RefCount > 0.
        [Fact]
        public async Task DropAwareActionBlock_CompletionMustNotResolveBeforeOnMessageDroppedFinishes()
        {
            var actionEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var actionRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var dropEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var dropRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var block = new DropAwareActionBlock<StreamMessage<TrackedPayload>>(
                async msg =>
                {
                    actionEntered.TrySetResult();
                    await actionRelease.Task.ConfigureAwait(false);
                    msg.Data.Return();
                },
                new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 },
                onMessageDropped: msg =>
                {
                    dropEntered.TrySetResult();
                    dropRelease.Task.Wait(TimeSpan.FromSeconds(2));
                    msg.Data.Return();
                });

            var active = new TrackedPayload(1); active.Rent(1);
            var queued = new TrackedPayload(2); queued.Rent(1);
            Assert.True(block.Post(new StreamMessage<TrackedPayload>(active, 1)));
            await actionEntered.Task.WaitAsync(Timeout);
            Assert.True(block.Post(new StreamMessage<TrackedPayload>(queued, 2)));

            block.Fault(new InvalidOperationException("block-fault"));
            // Drop must not run concurrently while the active action is still executing.
            Assert.False(dropEntered.Task.IsCompleted);
            Assert.False(block.Completion.IsCompleted);

            actionRelease.TrySetResult();
            await dropEntered.Task.WaitAsync(Timeout);

            try
            {
                await Task.WhenAny(block.Completion, Task.Delay(100));
                Assert.False(block.Completion.IsCompleted,
                    $"DropAwareActionBlock.Completion settled ({block.Completion.Status}) before onMessageDropped finished returning queued IRentable (RefCount={queued.RefCount}).");
            }
            finally
            {
                dropRelease.TrySetResult();
            }

            await Assert.ThrowsAsync<InvalidOperationException>(() => block.Completion.WaitAsync(Timeout));
            Assert.Equal(0, active.RefCount);
            Assert.Equal(0, queued.RefCount);
        }

        // Red test 1B: TargetCore.Complete drops pending messages even when _decliningPermanently is already true
        // (after Complete()), causing silent data loss on a RanToCompletion block.
        [Fact]
        public async Task DropAwareActionBlock_FaultAfterComplete_MustNotSilentlyDropQueuedMessages()
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int processed = 0;
            int dropped = 0;

            var block = new DropAwareActionBlock<int>(
                async item =>
                {
                    if (item == 1)
                    {
                        entered.TrySetResult();
                        await release.Task.ConfigureAwait(false);
                    }
                    Interlocked.Increment(ref processed);
                },
                new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 },
                onMessageDropped: _ => Interlocked.Increment(ref dropped));

            Assert.True(block.Post(1));
            await entered.Task.WaitAsync(Timeout);
            Assert.True(block.Post(2));

            block.Complete();
            // Fault after Complete is ignored by TPL Dataflow, so Completion ends RanToCompletion;
            // it must NOT drop queued message 2 while reporting RanToCompletion.
            block.Fault(new InvalidOperationException("late-fault"));
            release.TrySetResult();

            await block.Completion.WaitAsync(Timeout);
            Assert.Equal(TaskStatus.RanToCompletion, block.Completion.Status);
            Assert.Equal(2, Volatile.Read(ref processed));
            Assert.Equal(0, Volatile.Read(ref dropped));
        }

        // Red test 1C: Throwing onMessageDropped in DropAwareActionBlock.ProcessMessageWithTask (before
        // SignalOneAsyncMessageCompleted) or CompleteBlockOncePossible deadlocks Completion permanently.
        [Fact]
        public async Task DropAwareActionBlock_ThrowingDropCallback_MustNotDeadlockCompletion()
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var block = new DropAwareActionBlock<int>(
                item =>
                {
                    if (item == 1)
                    {
                        entered.TrySetResult();
                        release.Task.Wait(TimeSpan.FromSeconds(2));
                        throw new InvalidOperationException("sync-action-boom");
                    }
                    return Task.CompletedTask;
                },
                new ExecutionDataflowBlockOptions { BoundedCapacity = 4, MaxDegreeOfParallelism = 1 },
                onMessageDropped: _ => throw new InvalidOperationException("drop-callback-boom"));

            Assert.True(block.Post(1));
            await entered.Task.WaitAsync(Timeout);
            Assert.True(block.Post(2));

            release.TrySetResult();

            // Must settle as Faulted instead of hanging forever with _numberOfOutstandingOperations == 1.
            var ex = await Assert.ThrowsAnyAsync<Exception>(
                () => block.Completion.WaitAsync(Timeout));
            Assert.True(block.Completion.IsFaulted, $"Expected IsFaulted but got {block.Completion.Status} ({ex.GetType().Name}).");
        }

        // Red test 1D: TargetCore._messages uses SingleProducerSingleConsumerQueue when MaxDOP == 1,
        // yet TargetCore.Complete(dropPendingMessages: true) dequeues under IncomingLock concurrently
        // with CompleteBlockOncePossible() (and ProcessMessagesLoopCore) dequeuing WITHOUT IncomingLock
        // -> deterministic SPSC double-return / null-delivery / queue corruption.
        [Fact]
        public async Task DropAwareActionBlock_ConcurrentProcessingAndFault_MustNotDoubleReturnOrDeliverDefault()
        {
            int nullDeliveries = 0;
            int underflows = 0;
            int leaks = 0;

            for (int iter = 0; iter < 10; iter++)
            {
                using var cts = new CancellationTokenSource();
                var actionEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var actionRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var drainStarted = new ManualResetEventSlim(false);
                const int count = 4096;
                var payloads = new TrackedPayload[count];
                for (int i = 0; i < payloads.Length; i++)
                {
                    payloads[i] = new TrackedPayload(i);
                    payloads[i].Rent(1);
                }

                var block = new DropAwareActionBlock<StreamMessage<TrackedPayload>>(
                    async msg =>
                    {
                        if (msg == null)
                        {
                            Interlocked.Increment(ref nullDeliveries);
                            return;
                        }
                        if (msg.Data.Id == 0)
                        {
                            actionEntered.TrySetResult();
                            await actionRelease.Task.ConfigureAwait(false);
                        }
                        msg.Data.Return();
                    },
                    new ExecutionDataflowBlockOptions
                    {
                        BoundedCapacity = count + 4,
                        MaxDegreeOfParallelism = 1,
                        CancellationToken = cts.Token
                    },
                    onMessageDropped: msg =>
                    {
                        drainStarted.Set();
                        if (msg == null)
                        {
                            Interlocked.Increment(ref nullDeliveries);
                            return;
                        }
                        msg.Data.Return();
                    });

                for (int i = 0; i < payloads.Length; i++)
                {
                    Assert.True(block.Post(new StreamMessage<TrackedPayload>(payloads[i], i)));
                }
                await actionEntered.Task.WaitAsync(Timeout);

                // Registered AFTER DropAwareActionBlock so LIFO CancellationToken dispatch invokes this callback
                // BEFORE WireCancellationToComplete calls TargetCore.Complete(null, dropPendingMessages: true).
                // Releasing item 0 while cts.IsCancellationRequested is already true causes CompleteBlockOncePossible
                // to start draining _messages WITHOUT IncomingLock simultaneously with WireCancellationToComplete
                // draining the exact same SingleProducerSingleConsumerQueue UNDER IncomingLock.
                using var reg = cts.Token.Register(() =>
                {
                    actionRelease.TrySetResult();
                    drainStarted.Wait(TimeSpan.FromSeconds(2));
                });

                cts.Cancel();
                try { await block.Completion.WaitAsync(Timeout); } catch { }

                for (int i = 0; i < payloads.Length; i++)
                {
                    if (payloads[i].HadUnderflow || payloads[i].TotalReturns > 1)
                    {
                        underflows++;
                    }
                    if (payloads[i].RefCount != 0)
                    {
                        leaks++;
                    }
                }

                if (nullDeliveries > 0 || underflows > 0 || leaks > 0)
                {
                    break;
                }
            }

            Assert.True(nullDeliveries == 0 && underflows == 0 && leaks == 0,
                $"SPSC concurrent dequeue corruption detected: nullDeliveries={nullDeliveries}, underflows={underflows}, leaks={leaks}.");
        }

        // Red test 6: BoundedOutputSource conflates "standalone" with "not yet attached" (_inputBlock == null).
        // An already-canceled options.CancellationToken immediately cancels _source in ctor, dropping input faults.
        [Fact]
        public async Task BoundedOutputSource_AlreadyCanceledTokenBeforeLinkCompletion_MustWaitForInputAndPreserveFault()
        {
            using var cts = new CancellationTokenSource();
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                CancellationToken = cts.Token
            };
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var realError = new InvalidOperationException("input-real-fault");

            var input = new ActionBlock<int>(async _ =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
                throw realError;
            }, options);

            Assert.True(input.Post(1));
            await entered.Task.WaitAsync(Timeout);

            // Token cancels right before BoundedOutputSource is constructed/linked (the CreateOutput -> LinkCompletion window).
            cts.Cancel();
            var output = new BoundedOutputSource(options, cts.Token, expectAttachedInput: true);
            VertexOutput.LinkCompletion(input, output);

            release.TrySetResult();

            var observed = await Assert.ThrowsAsync<InvalidOperationException>(
                () => output.Completion.WaitAsync(Timeout));
            Assert.Same(realError, observed);
        }

        // Red test 9: FixedPointVertex creates _cancelToken unlinked from caller options.CancellationToken
        // and constructs _transformBlock with fresh options (dropping CancellationToken), so caller cancel
        // cancels both targets and MultiInputCompletionCoordinator completes _transformBlock as RanToCompletion.
        [Fact]
        public async Task FixedPointVertex_CallerCancellation_MustCancelNotRunToCompletion()
        {
            using var callerCts = new CancellationTokenSource();
            var options = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 4,
                MaxDegreeOfParallelism = 1,
                CancellationToken = callerCts.Token
            };
            var vertex = new CallerCancelFixedPointVertex(options);
            await StartAsync(vertex);

            callerCts.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => vertex.Completion.WaitAsync(Timeout));
            Assert.True(vertex.Completion.IsCanceled,
                $"Expected IsCanceled on caller cancellation, got {vertex.Completion.Status}.");
            await vertex.DisposeAsync();
        }

        private sealed class CallerCancelFixedPointVertex : FixedPointVertex<TrackedPayload>
        {
            public CallerCancelFixedPointVertex(ExecutionDataflowBlockOptions options) : base(options) { }
            public override string DisplayName => "r2-caller-cancel-fp";
            public override bool NoReadSourceInLoop() => true;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>> OnIngressRecieve(TrackedPayload data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>>.Instance;
            protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>> OnFeedbackRecieve(TrackedPayload data, long time)
                => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<TrackedPayload>>>.Instance;
        }
    }
}
