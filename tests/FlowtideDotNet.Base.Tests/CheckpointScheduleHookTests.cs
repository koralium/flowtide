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

using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    [Collection("StreamContext test hooks")]
    public class CheckpointScheduleHookTests
    {
        private static StreamContext GetContext(FlowtideDotNet.Base.Engine.DataflowStream stream)
        {
            return (StreamContext)typeof(FlowtideDotNet.Base.Engine.DataflowStream)
                .GetField("streamContext", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(stream)!;
        }

        [Fact]
        public async Task FiredVersionedTimerParkedBeforeContextLock_AfterCoveringCycleCompletes_DoesNotStartExtraCheckpoint()
        {
            var streamName = "hook-parked-version-timer-" + Guid.NewGuid().ToString("N");
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder(streamName)
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);

            var timerParked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseTimer = new ManualResetEventSlim(false);
            var parkedOnce = 0;

            StreamContext.ScheduledCheckpointFiredHookForTests = name =>
            {
                if (string.Equals(name, streamName, StringComparison.Ordinal) &&
                    Interlocked.CompareExchange(ref parkedOnce, 1, 0) == 0)
                {
                    timerParked.TrySetResult();
                    releaseTimer.Wait(TimeSpan.FromSeconds(30));
                }
            };
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                // Arm a 1ms version-1 timer and park its continuation right before _contextLock.
                Task firedTimer;
                lock (context._checkpointLock)
                {
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), checkpointVersion: 1));
                    firedTimer = context._scheduleCheckpointTask!;
                }
                await timerParked.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Start and fully finish covering cycle 1 while the version-1 timer is parked mid-dispatch.
                await stream.TriggerCheckpoint().WaitAsync(TimeSpan.FromSeconds(10));
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);

                // Release the parked timer after cycle 1 has already completed.
                releaseTimer.Set();
                await firedTimer.WaitAsync(TimeSpan.FromSeconds(10));
                await Task.Delay(100);

                // The superseded/covered timer must not start a second cycle.
                Assert.Equal(1, sink.CheckpointCount);
                Assert.Equal(2, storage.CurrentVersion);
                lock (context._checkpointLock)
                {
                    Assert.Null(context._scheduleCheckpointTask);
                    Assert.Null(context._scheduleCheckpointCancelSource);
                    Assert.Null(context.inQueueCheckpoint);
                }
            }
            finally
            {
                releaseTimer.Set();
                StreamContext.ScheduledCheckpointFiredHookForTests = null;
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task FailureStreamState_ClearsLateScheduleAfterBlocksJoinAndPreservesObligationOnRetry()
        {
            var streamName = "hook-failure-late-schedule-" + Guid.NewGuid().ToString("N");
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder(streamName)
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .SetMinimumTimeBetweenCheckpoint(TimeSpan.FromSeconds(5))
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);

            var enteredFailureTeardown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseFailureTeardown = new ManualResetEventSlim(false);
            var pausedOnce = 0;

            StreamContext.BeforeFailureDisposeForTests = name =>
            {
                if (string.Equals(name, streamName, StringComparison.Ordinal) &&
                    Interlocked.CompareExchange(ref pausedOnce, 1, 0) == 0)
                {
                    enteredFailureTeardown.TrySetResult();
                    releaseFailureTeardown.Wait(TimeSpan.FromSeconds(30));
                }
            };
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                // Complete checkpoint 1 so minimum-interval throttle is armed (CurrentVersion == 2).
                await stream.TriggerCheckpoint().WaitAsync(TimeSpan.FromSeconds(10));
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);
                Assert.Equal(2, storage.CurrentVersion);

                // Trigger failure recovery and pause StopAndDispose before blocks stop and dispose.
                await context.OnFailure(new InvalidOperationException("injected failure"));
                await enteredFailureTeardown.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Drive the live FailureStreamState.TriggerCheckpoint(isScheduled: true) with a real 1ms
                // versioned timer and verify the 10s retry preserves RequiredVersion without upgrading to unconditional.
                Task firedInFailure;
                lock (context._checkpointLock)
                {
                    Assert.Equal(StreamStateValue.Failure, context.currentState);
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), checkpointVersion: 4, bypassMinimumInterval: true));
                    firedInFailure = context._scheduleCheckpointTask!;
                }
                await firedInFailure.WaitAsync(TimeSpan.FromSeconds(10));

                Task retryTimer;
                lock (context._checkpointLock)
                {
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.False(context._pendingSchedule.HasUnconditional);
                    Assert.Equal(4L, context._pendingSchedule.RequiredVersion);
                    retryTimer = context._scheduleCheckpointTask!;

                    // Also simulate a late pre-rollback reader scheduling stale version 6 before blocks join.
                    context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(50), checkpointVersion: 6);
                    Assert.Equal(6L, context._pendingSchedule.RequiredVersion);
                }

                // Release FailureStreamState teardown; the post-dispose clear must cancel the pending
                // retry/late schedule so nothing leaks into the recovered Running run.
                releaseFailureTeardown.Set();
                await WaitUntilRunning(stream);

                Assert.True(retryTimer.IsCanceled);
                lock (context._checkpointLock)
                {
                    Assert.Null(context._scheduleCheckpointTask);
                    Assert.Null(context._scheduleCheckpointCancelSource);
                    Assert.Null(context.inQueueCheckpoint);
                }
            }
            finally
            {
                releaseFailureTeardown.Set();
                StreamContext.BeforeFailureDisposeForTests = null;
                await stream.DisposeAsync();
            }
        }

        private static async Task WaitUntilCycleIdle(StreamContext context)
        {
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (true)
            {
                lock (context._checkpointLock)
                {
                    if (context.checkpointTask == null)
                    {
                        return;
                    }
                }
                Assert.True(DateTime.UtcNow < deadline, "Timed out waiting for checkpoint cycle to complete.");
                await Task.Delay(5);
            }
        }

        private static async Task WaitUntilRunning(FlowtideDotNet.Base.Engine.DataflowStream stream)
        {
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (stream.State != StreamStateValue.Running)
            {
                Assert.True(DateTime.UtcNow < deadline, "Timed out waiting for stream to enter Running state.");
                await Task.Delay(10);
            }
        }

        private sealed class GateSource() : IngressVertex<string>(new DataflowBlockOptions())
        {
            public override string DisplayName => "gate source";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class GateSink() : EgressVertex<string>(new ExecutionDataflowBlockOptions())
        {
            private readonly object _doneLock = new();
            private int _checkpointCount;
            private int _doneCount;
            private readonly List<(int Target, TaskCompletionSource Tcs)> _doneWaiters = new();

            public int CheckpointCount => Volatile.Read(ref _checkpointCount);
            public override string DisplayName => "gate sink";

            public Task WaitForDoneCount(int count)
            {
                lock (_doneLock)
                {
                    if (_doneCount >= count)
                    {
                        return Task.CompletedTask;
                    }
                    var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _doneWaiters.Add((count, tcs));
                    return tcs.Task;
                }
            }

            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;

            protected override Task OnCheckpoint(long checkpointTime)
            {
                Interlocked.Increment(ref _checkpointCount);
                return Task.CompletedTask;
            }

            public override Task CheckpointDone(long version)
            {
                lock (_doneLock)
                {
                    _doneCount++;
                    for (int i = _doneWaiters.Count - 1; i >= 0; i--)
                    {
                        if (_doneCount >= _doneWaiters[i].Target)
                        {
                            _doneWaiters[i].Tcs.TrySetResult();
                            _doneWaiters.RemoveAt(i);
                        }
                    }
                }
                return Task.CompletedTask;
            }

            protected override Task OnRecieve(string msg, long time) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }
    }
}
