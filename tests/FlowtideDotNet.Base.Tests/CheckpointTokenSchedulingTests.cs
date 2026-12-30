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
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class CheckpointTokenSchedulingTests
    {
        private static StreamContext GetContext(FlowtideDotNet.Base.Engine.DataflowStream stream)
        {
            return (StreamContext)typeof(FlowtideDotNet.Base.Engine.DataflowStream)
                .GetField("streamContext", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(stream)!;
        }

        private static object GetContextLock(StreamContext context)
        {
            return typeof(StreamContext)
                .GetField("_contextLock", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(context)!;
        }

        [Fact]
        public async Task VersionRequestForRunningVersionIsDroppedAndNextVersionIsQueued()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("covered-vs-next-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                stream.TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                long running;
                lock (context._checkpointLock)
                {
                    Assert.NotNull(context.checkpointTask);
                    Assert.Null(context.inQueueCheckpoint);
                    running = context._stateManager.CurrentVersion;
                    Assert.Equal(running, context._runningCheckpointVersion);

                    // Covered: running version and older versions are dropped.
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), running));
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), running - 1));
                    Assert.Null(context.inQueueCheckpoint);

                    // Not covered: next version (post-barrier rows) must be queued.
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), running + 1));
                    Assert.NotNull(context.inQueueCheckpoint);
                    Assert.Equal(running + 1, context._queuedSchedule.RequiredVersion);
                    Assert.False(context._queuedSchedule.HasUnconditional);
                }

                sink.HoldCheckpoint.TrySetResult();
                await sink.WaitForDoneCount(2).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(2, sink.CheckpointCount);
                Assert.Equal(running + 2, storage.CurrentVersion);
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task CompletedVersionRequestIsDroppedWhenIdle()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("completed-version-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                await stream.TriggerCheckpoint().WaitAsync(TimeSpan.FromSeconds(10));
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);
                Assert.Equal(2, storage.CurrentVersion);

                lock (context._checkpointLock)
                {
                    Assert.Null(context.checkpointTask);
                    Assert.Null(context._scheduleCheckpointTask);

                    // Version 1 already completed; stale requests for <= 1 are dropped while idle.
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), 1));
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), 0));
                    Assert.Null(context._scheduleCheckpointTask);

                    // Version 2 has not run yet and must be scheduled.
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(10), 2));
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.Equal(2L, context._pendingSchedule.RequiredVersion);
                }
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task ZeroBasedStorageVersionZeroIsNotDroppedBeforeFirstCheckpoint()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ZeroBasedMemoryStorage();
            var stream = new DataflowStreamBuilder("zero-based-version-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);
                Assert.Equal(0, storage.CurrentVersion);

                // Before checkpoint 0 starts, requesting version 0 must NOT be dropped.
                lock (context._checkpointLock)
                {
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), 0));
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.Equal(0L, context._pendingSchedule.RequiredVersion);
                }

                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // While checkpoint 0 runs, version 0 is dropped and version 1 is queued.
                lock (context._checkpointLock)
                {
                    Assert.Equal(0L, context._runningCheckpointVersion);
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), 0));
                    Assert.Null(context.inQueueCheckpoint);
                }

                sink.HoldCheckpoint.TrySetResult();
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);
                Assert.Equal(1, storage.CurrentVersion);

                // Once checkpoint 0 completed (CurrentVersion == 1), version 0 is dropped while idle.
                lock (context._checkpointLock)
                {
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), 0));
                    Assert.Null(context._scheduleCheckpointTask);
                }
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task ManualTriggerWhileVersionedTimerArmed_DoesNotRunExtraCheckpoint()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("manual-trigger-race-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            var contextLock = GetContextLock(context);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                Task armedTimer;
                lock (contextLock)
                {
                    lock (context._checkpointLock)
                    {
                        // Long delay guarantees the timer has not elapsed before direct trigger starts cycle 1.
                        context.TryScheduleCheckpointIn(TimeSpan.FromSeconds(10), checkpointVersion: 1);
                        armedTimer = context._scheduleCheckpointTask!;
                        _ = stream.TriggerCheckpoint();
                    }
                }
                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Covered version-1 timer must be cancelled immediately when cycle 1 starts.
                lock (context._checkpointLock)
                {
                    Assert.Null(context._scheduleCheckpointTask);
                    Assert.Null(context._scheduleCheckpointCancelSource);
                    Assert.Null(context.inQueueCheckpoint);
                }
                Assert.True(armedTimer.IsCanceled);

                sink.HoldCheckpoint.TrySetResult();
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);

                Assert.Equal(1, sink.CheckpointCount);
                Assert.Equal(2, storage.CurrentVersion);
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task PendingVersionRequestIsAbsorbedByDirectlyStartedCoveringCycle()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("pending-covered-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            var contextLock = GetContextLock(context);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                Task timerDispatch;
                lock (contextLock)
                {
                    // Hold _contextLock while scheduling version V and directly starting cycle V
                    // so the timer cannot run before cycle V begins.
                    lock (context._checkpointLock)
                    {
                        context.TryScheduleCheckpointIn(TimeSpan.FromSeconds(10), storage.CurrentVersion);
                        timerDispatch = context._scheduleCheckpointTask!;
                        _ = stream.TriggerCheckpoint();
                    }
                }
                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                // Must be explicitly cancelled by AbsorbCoveredPendingSchedule_NoLock, not merely dropped on requeue.
                Assert.True(timerDispatch.IsCanceled);

                lock (context._checkpointLock)
                {
                    Assert.Null(context.inQueueCheckpoint);
                    Assert.Null(context._scheduleCheckpointTask);
                    Assert.Null(context._scheduleCheckpointCancelSource);
                }
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task CoalescedVersionAndUnconditionalTimer_PreservesUnconditionalObligationAcrossDirectTrigger(bool versionFirst)
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("coalesce-unconditional-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            var contextLock = GetContextLock(context);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                Task armedTimer;
                lock (contextLock)
                {
                    lock (context._checkpointLock)
                    {
                        if (versionFirst)
                        {
                            // Earlier versioned timer followed by later unconditional request.
                            Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(25), checkpointVersion: 1));
                            Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(5), checkpointVersion: null));
                        }
                        else
                        {
                            // Later unconditional timer replaced by earlier versioned request.
                            Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(5), checkpointVersion: null));
                            Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(25), checkpointVersion: 1));
                        }
                        Assert.True(context._pendingSchedule.HasUnconditional);
                        armedTimer = context._scheduleCheckpointTask!;
                        // Direct trigger runs under _contextLock before the timer can dispatch.
                        _ = stream.TriggerCheckpoint();
                    }
                }

                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await armedTimer.WaitAsync(TimeSpan.FromSeconds(10));

                lock (context._checkpointLock)
                {
                    Assert.NotNull(context.inQueueCheckpoint);
                    Assert.True(context._queuedSchedule.HasUnconditional);
                }

                sink.HoldCheckpoint.TrySetResult();
                await sink.WaitForDoneCount(2).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(2, sink.CheckpointCount);
                Assert.Equal(3, storage.CurrentVersion);
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task CoalescedVersionVAndVPlus1Timer_PreservesVPlus1AcrossDirectTrigger()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("coalesce-v-vplus1-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            var contextLock = GetContextLock(context);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                Task armedTimer;
                lock (contextLock)
                {
                    lock (context._checkpointLock)
                    {
                        Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(25), checkpointVersion: 1));
                        Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(5), checkpointVersion: 2));
                        Assert.Equal(2L, context._pendingSchedule.RequiredVersion);
                        Assert.False(context._pendingSchedule.HasUnconditional);
                        armedTimer = context._scheduleCheckpointTask!;
                        // Direct trigger runs under _contextLock before the timer can dispatch.
                        _ = stream.TriggerCheckpoint();
                    }
                }

                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await armedTimer.WaitAsync(TimeSpan.FromSeconds(10));

                lock (context._checkpointLock)
                {
                    Assert.NotNull(context.inQueueCheckpoint);
                    Assert.Equal(2L, context._queuedSchedule.RequiredVersion);
                    Assert.False(context._queuedSchedule.HasUnconditional);
                }

                sink.HoldCheckpoint.TrySetResult();
                await sink.WaitForDoneCount(2).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(2, sink.CheckpointCount);
                Assert.Equal(3, storage.CurrentVersion);
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task InitialDataPlaceholder_DoesNotDropVersionedCheckpointRequest()
        {
            var source = new GateSource { HoldInitial = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("placeholder-token-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(true)
                .Build();
            var context = GetContext(stream);
            try
            {
                // Hold sink initialization so we can schedule a version-1 timer before RunningStreamState.Initialize installs the placeholder.
                sink.HoldInit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var startTask = stream.StartAsync();
                await sink.InitEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // A covering checkpoint request for version 1 arrives during startup.
                context.TryScheduleCheckpointIn(TimeSpan.FromSeconds(10), checkpointVersion: 1);

                // Release startup; RunningStreamState.Initialize installs the WaitForCheckpointAfterInitialData placeholder.
                sink.HoldInit.TrySetResult();
                await startTask.WaitAsync(TimeSpan.FromSeconds(10));
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // While the initial-data placeholder holds checkpointTask (no real checkpoint is running),
                // a 1ms request for version 1 must be queued, not dropped.
                bool accepted;
                lock (context._checkpointLock)
                {
                    Assert.Null(context._runningCheckpointVersion);
                    accepted = context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), checkpointVersion: 1);
                }

                Assert.True(accepted, "Version 1 request was dropped while only the initial-data placeholder was active.");
                Assert.NotNull(context.inQueueCheckpoint);

                source.HoldInitial.TrySetResult();
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(2, storage.CurrentVersion);
            }
            finally
            {
                sink.HoldInit?.TrySetResult();
                source.HoldInitial?.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task RejectedLaterSchedule_PreservesPendingObligationWithoutClobbering()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("rejected-token-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                lock (context._checkpointLock)
                {
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(1), checkpointVersion: 5));
                    Assert.Equal(5L, context._pendingSchedule.RequiredVersion);
                    Assert.False(context._pendingSchedule.HasUnconditional);
                    Assert.Null(context._runningCheckpointVersion);

                    // Later lower-version schedule is rejected and does not clobber RequiredVersion = 5.
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(10), checkpointVersion: 2));
                    Assert.Equal(5L, context._pendingSchedule.RequiredVersion);
                    Assert.False(context._pendingSchedule.HasUnconditional);

                    // Later unconditional schedule keeps the earlier 1s deadline while preserving both obligations.
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(10), checkpointVersion: null));
                    Assert.Equal(5L, context._pendingSchedule.RequiredVersion);
                    Assert.True(context._pendingSchedule.HasUnconditional);
                }
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task StartStreamElapsedTimerPlusEarlierTimer_DoesNotRunExtraCheckpoint()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("startup-dual-timer-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                sink.HoldInit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var startTask = stream.StartAsync();
                await sink.InitEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Timer 1 fires during StartStreamState -> sets inQueueCheckpoint = UtcNow, clears _scheduleCheckpointTask.
                Task timer1;
                lock (context._checkpointLock)
                {
                    context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), checkpointVersion: null);
                    timer1 = context._scheduleCheckpointTask!;
                }
                await timer1.WaitAsync(TimeSpan.FromSeconds(10));

                // Arm timer 2 while still in StartStreamState with a delay long enough not to fire
                // before Initialize enters _checkpointLock, and with _triggerCheckpointTime <= UtcNow
                // (modeling a 1ms timer armed <1ms before Initialize calls TryPromoteQueuedCheckpoint).
                lock (context._checkpointLock)
                {
                    Assert.NotNull(context.inQueueCheckpoint);
                    context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(500), checkpointVersion: null);
                    context._triggerCheckpointTime = DateTime.UtcNow.AddSeconds(-1);
                }

                sink.HoldInit.TrySetResult();
                await startTask.WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);
                // SendInitial runs only after RunningStreamState.Initialize released _checkpointLock.
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Initialize's TryPromoteQueuedCheckpoint must have cleared inQueueCheckpoint right away.
                lock (context._checkpointLock)
                {
                    Assert.Null(context.inQueueCheckpoint);
                }

                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);

                // Give any wrongly leaked inQueueCheckpoint time to promote and run a second cycle.
                await Task.Delay(150);

                Assert.Equal(1, sink.CheckpointCount);
                Assert.Equal(2, storage.CurrentVersion);
            }
            finally
            {
                sink.HoldInit?.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task MinimumTimeBetweenCheckpoints_DropsCoveredVersionAndAbsorbsClampedTimerOnDirectTrigger()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 2 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("min-interval-version-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .SetMinimumTimeBetweenCheckpoint(TimeSpan.FromSeconds(5))
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                // First checkpoint arms MinimumTimeBetweenCheckpoints throttle.
                await stream.TriggerCheckpoint().WaitAsync(TimeSpan.FromSeconds(10));
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);
                Assert.Equal(2, storage.CurrentVersion);

                // Start checkpoint 2 (held at sink).
                var cycle2 = stream.TriggerCheckpoint();
                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                lock (context._checkpointLock)
                {
                    // Covered version 2 is dropped despite minimum interval clamping.
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), checkpointVersion: 2));
                    Assert.Null(context.inQueueCheckpoint);

                    // Next version 3 is queued (clamped to ~5s).
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), checkpointVersion: 3));
                    Assert.NotNull(context.inQueueCheckpoint);
                }

                sink.HoldCheckpoint.TrySetResult();
                await cycle2.WaitAsync(TimeSpan.FromSeconds(10));
                await sink.WaitForDoneCount(2).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);

                // Version 3 was promoted to a clamped ~5s timer; starting cycle 3 directly absorbs it.
                lock (context._checkpointLock)
                {
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.Equal(3L, context._pendingSchedule.RequiredVersion);
                }

                await stream.TriggerCheckpoint().WaitAsync(TimeSpan.FromSeconds(10));
                await sink.WaitForDoneCount(3).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);

                lock (context._checkpointLock)
                {
                    Assert.Null(context._scheduleCheckpointTask);
                    Assert.Null(context._scheduleCheckpointCancelSource);
                    Assert.Null(context.inQueueCheckpoint);
                }
                Assert.Equal(3, sink.CheckpointCount);
                Assert.Equal(4, storage.CurrentVersion);
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        // A schedule timer that fires while NotStarted must be consumed by NotStartedStreamState
        // rather than left behind as a completed dead timer that swallows later checkpoint or stop requests.
        private static async Task<StreamContext> StartWithTimerFiredWhileNotStarted(FlowtideDotNet.Base.Engine.DataflowStream stream, GateSource source)
        {
            var context = GetContext(stream);
            Task fired;
            lock (context._checkpointLock)
            {
                // Public API, no state guard: arms a timer on a stream that is not started.
                // Capture the task under _checkpointLock so NotStartedStreamState.TriggerCheckpoint
                // cannot consume and clear _scheduleCheckpointTask before we read it.
                stream.TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
                fired = context._scheduleCheckpointTask!;
                Assert.NotNull(fired);
            }
            // Fires into NotStartedStreamState, which consumes and clears the timer immediately.
            await fired.WaitAsync(TimeSpan.FromSeconds(10));
            lock (context._checkpointLock)
            {
                Assert.Null(context._scheduleCheckpointTask);
                Assert.Null(context._scheduleCheckpointCancelSource);
            }

            await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
            await WaitUntilRunning(stream);
            // SendInitial runs only after RunningStreamState.Initialize installed the
            // initial-data placeholder; then wait for the placeholder to complete with
            // nothing queued, so the requests below are not queued behind it.
            await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await WaitUntilCycleIdle(context);
            return context;
        }

        [Fact]
        public async Task TimerFiredWhileNotStarted_DoesNotSwallowLaterCheckpointRequests()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("dead-timer-request-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(true)
                .Build();
            try
            {
                await StartWithTimerFiredWhileNotStarted(stream, source);

                // A legitimate request after startup must produce a checkpoint.
                stream.TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, sink.CheckpointCount);
            }
            finally
            {
                await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
            }
        }

        [Fact]
        public async Task TimerFiredWhileNotStarted_DoesNotHangStop()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("dead-timer-stop-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(true)
                .Build();
            try
            {
                await StartWithTimerFiredWhileNotStarted(stream, source);

                // The stop drain schedules its stop cycle through the same path; it must run.
                await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(StreamStateValue.NotStarted, stream.State);
            }
            finally
            {
                await stream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(30));
            }
        }

        [Fact]
        public async Task QueuedLaterRequestDoesNotPostponeEarlierUncoveredPendingTimer()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("deadline-preserve-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                DateTime originalDeadline;
                lock (context._checkpointLock)
                {
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMinutes(5), (long?)null));
                    originalDeadline = context._triggerCheckpointTime!.Value;
                }
                await stream.TriggerCheckpoint();
                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Task cycleCompletion;
                lock (context._checkpointLock)
                {
                    cycleCompletion = context.checkpointTask!.Task;
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromHours(1), storage.CurrentVersion + 1));
                }
                sink.HoldCheckpoint.TrySetResult();
                await cycleCompletion.WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);
                lock (context._checkpointLock)
                {
                    Assert.Null(context.inQueueCheckpoint);
                    Assert.True(context._pendingSchedule.HasUnconditional);
                    Assert.True(context._triggerCheckpointTime <= originalDeadline.AddSeconds(1),
                        $"Earlier deadline {originalDeadline:O} was postponed to {context._triggerCheckpointTime:O}.");
                }
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task CheckpointCompleted_InitialDataPlaceholder_PreservesEarlierPendingTimerDeadline()
        {
            var source = new GateSource { HoldInitial = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously) };
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("placeholder-deadline-inversion-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(true)
                .Build();
            var context = GetContext(stream);
            try
            {
                sink.HoldInit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var startTask = stream.StartAsync();
                await sink.InitEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                DateTime originalDeadline;
                lock (context._checkpointLock)
                {
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMinutes(5), checkpointVersion: 1));
                    originalDeadline = context._triggerCheckpointTime!.Value;
                }

                sink.HoldInit.TrySetResult();
                await startTask.WaitAsync(TimeSpan.FromSeconds(10));
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                lock (context._checkpointLock)
                {
                    Assert.NotNull(context.checkpointTask);
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromHours(1), checkpointVersion: null));
                    Assert.NotNull(context.inQueueCheckpoint);
                }

                source.HoldInitial.TrySetResult();
                await WaitUntilCycleIdle(context);

                lock (context._checkpointLock)
                {
                    Assert.Null(context.inQueueCheckpoint);
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.True(context._pendingSchedule.HasUnconditional);
                    Assert.Equal(1L, context._pendingSchedule.RequiredVersion);
                    Assert.True(context._triggerCheckpointTime <= originalDeadline.AddSeconds(1),
                        $"Earlier deadline {originalDeadline:O} was stretched to {context._triggerCheckpointTime:O}.");
                }
            }
            finally
            {
                sink.HoldInit?.TrySetResult();
                source.HoldInitial?.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task CheckpointCompleted_RealCycle_PreservesEarlierUncoveredPendingTimerDeadline()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("cycle-deadline-inversion-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            var contextLock = GetContextLock(context);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                DateTime originalDeadline;
                lock (contextLock)
                {
                    lock (context._checkpointLock)
                    {
                        Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMinutes(5), checkpointVersion: null));
                        originalDeadline = context._triggerCheckpointTime!.Value;
                        _ = stream.TriggerCheckpoint();
                    }
                }
                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                lock (context._checkpointLock)
                {
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromHours(1), checkpointVersion: 2));
                    Assert.NotNull(context.inQueueCheckpoint);
                }

                sink.HoldCheckpoint.TrySetResult();
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);

                lock (context._checkpointLock)
                {
                    Assert.Null(context.inQueueCheckpoint);
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.True(context._pendingSchedule.HasUnconditional);
                    Assert.Equal(2L, context._pendingSchedule.RequiredVersion);
                    Assert.True(context._triggerCheckpointTime <= originalDeadline.AddSeconds(1),
                        $"Earlier deadline {originalDeadline:O} was stretched to {context._triggerCheckpointTime:O}.");
                }
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task CoveredVersionTimerArmedDuringStartup_FiringInRunningState_DoesNotStartSpuriousCheckpoint()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("stale-startup-timer-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                await stream.TriggerCheckpoint().WaitAsync(TimeSpan.FromSeconds(10));
                await sink.WaitForDoneCount(1).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);
                Assert.Equal(2, storage.CurrentVersion);

                sink.ResetInitGate();
                source.ResetSendInitialGate();
                sink.HoldInit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await context.OnFailure(new InvalidOperationException("injected recovery"));
                await sink.InitEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                Task armedTimer;
                lock (context._checkpointLock)
                {
                    Assert.Equal(StreamStateValue.Starting, context.currentState);
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(10), checkpointVersion: 1));
                    armedTimer = context._scheduleCheckpointTask!;
                }

                sink.HoldInit.TrySetResult();
                await WaitUntilRunning(stream);
                // SendInitial runs only after RunningStreamState.Initialize absorbed covered startup schedules.
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(armedTimer.IsCanceled);
                lock (context._checkpointLock)
                {
                    Assert.Null(context._scheduleCheckpointTask);
                    Assert.Null(context._scheduleCheckpointCancelSource);
                    Assert.Null(context.inQueueCheckpoint);
                }

                Assert.Equal(1, sink.CheckpointCount);
                Assert.Equal(2, storage.CurrentVersion);
            }
            finally
            {
                sink.HoldInit?.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Theory]
        [InlineData(2L)]
        [InlineData(500L)]
        public async Task HigherVersionRequiredOnFiredTimer_CapsFollowUpToNextCycle(long requestedVersion)
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("cap-higher-version-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                // Starting from CurrentVersion == 1, a fired timer requiring version > 1 runs cycle 1
                // and queues at most cycle 2 (never an unbounded cascade).
                context.TryScheduleCheckpointIn(TimeSpan.FromMilliseconds(1), checkpointVersion: requestedVersion);
                await sink.WaitForDoneCount(2).WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilCycleIdle(context);

                await Task.Delay(150);

                Assert.Equal(2, sink.CheckpointCount);
                Assert.Equal(3, storage.CurrentVersion);
                lock (context._checkpointLock)
                {
                    Assert.Null(context.inQueueCheckpoint);
                    Assert.Null(context._scheduleCheckpointTask);
                }
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task InQueueCheckpointMergesUnconditionalAndHigherVersionObligations()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("queue-merge-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                _ = stream.TriggerCheckpoint();
                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                lock (context._checkpointLock)
                {
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(5), checkpointVersion: 2));
                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(30), checkpointVersion: 3));
                    Assert.Equal(3L, context._queuedSchedule.RequiredVersion);
                    Assert.False(context._queuedSchedule.HasUnconditional);

                    Assert.False(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(60), checkpointVersion: null));
                    Assert.Equal(3L, context._queuedSchedule.RequiredVersion);
                    Assert.True(context._queuedSchedule.HasUnconditional);

                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(10), checkpointVersion: 2));
                    Assert.Equal(3L, context._queuedSchedule.RequiredVersion);
                    Assert.True(context._queuedSchedule.HasUnconditional);
                }

                sink.HoldCheckpoint.TrySetResult();
                await sink.WaitForDoneCount(2).WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task StoppingStreamState_AbsorbsCoveredPendingVersionTimer()
        {
            var source = new GateSource();
            var sink = new GateSink { HoldCheckpointOnCount = 1 };
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("stopping-absorb-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                // Invoke StoppingStreamState.TriggerCheckpoint(isScheduled: false) directly without
                // StoppingStreamState.Initialize's 1ms schedule so AbsorbCoveredPendingSchedule_NoLock
                // at stop-cycle start is pinned in isolation while the stop checkpoint is held.
                var stoppingState = new StoppingStreamState();
                stoppingState.SetContext(context);

                Task pendingTimer;
                lock (context._checkpointLock)
                {
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromSeconds(10), checkpointVersion: 1));
                    pendingTimer = context._scheduleCheckpointTask!;
                }

                _ = stoppingState.TriggerCheckpoint(isScheduled: false);
                await sink.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(pendingTimer.IsCanceled);
                lock (context._checkpointLock)
                {
                    Assert.Equal(1L, context._runningCheckpointVersion);
                    Assert.Null(context._scheduleCheckpointTask);
                    Assert.Null(context._scheduleCheckpointCancelSource);
                }
            }
            finally
            {
                sink.HoldCheckpoint.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task LivePublicScheduleArmedBeforeStartIsPreserved()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("live-prestart-schedule-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                // This deadline is in the future after startup, so the request has not been
                // consumed by NotStartedStreamState and still needs a covering checkpoint.
                stream.TryScheduleCheckpoint(TimeSpan.FromMinutes(5));
                DateTime deadline;
                lock (context._checkpointLock)
                {
                    deadline = context._triggerCheckpointTime!.Value;
                }

                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                lock (context._checkpointLock)
                {
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.False(context._scheduleCheckpointTask.IsCompleted);
                    Assert.True(context._pendingSchedule.HasUnconditional);
                    Assert.True(context._triggerCheckpointTime <= deadline.AddSeconds(1));
                }
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task CompletedUnconsumedTimer_IsReplacedPromptlyRatherThanSwallowingLaterRequest()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("dead-timer-replace-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(false)
                .Build();
            var context = GetContext(stream);
            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilRunning(stream);

                lock (context._checkpointLock)
                {
                    // Simulate a dead completed timer carrying an overdue unconditional obligation.
                    context._scheduleCheckpointTask = Task.CompletedTask;
                    context._scheduleCheckpointCancelSource = new CancellationTokenSource();
                    context._triggerCheckpointTime = DateTime.UtcNow.AddMinutes(-1);
                    context._pendingSchedule = StreamContext.CheckpointScheduleObligation.FromVersion(null);

                    var result = context.ScheduleCheckpointIn_NoLock(
                        TimeSpan.FromHours(1),
                        StreamContext.CheckpointScheduleObligation.FromVersion(2));

                    Assert.Equal(StreamContext.ScheduleCheckpointResult.Scheduled, result);
                    Assert.NotNull(context._scheduleCheckpointTask);
                    Assert.NotSame(Task.CompletedTask, context._scheduleCheckpointTask);
                    Assert.True(context._pendingSchedule.HasUnconditional);
                    Assert.Equal(2L, context._pendingSchedule.RequiredVersion);
                    // Overdue obligation must be armed promptly (~1ms), not delayed to the new 1h request.
                    Assert.True(context._triggerCheckpointTime <= DateTime.UtcNow.AddSeconds(5),
                        $"Overdue dead timer obligation was postponed to {context._triggerCheckpointTime:O}.");

                    context.CancelPendingSchedule_NoLock();
                }
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task StaleInitialBatchCompletion_DoesNotCancelSuccessorCheckpointOrTimer()
        {
            var source = new GateSource();
            var sink = new GateSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var stream = new DataflowStreamBuilder("stale-initial-batch-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .WaitForCheckpointAfterInitialData(true)
                .Build();
            var context = GetContext(stream);
            try
            {
                source.HoldInitial = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var stateField = typeof(StreamContext).GetField("_state", BindingFlags.NonPublic | BindingFlags.Instance)!;
                var firstRunningState = (RunningStreamState)stateField.GetValue(context)!;

                // Fail over into a second RunningStreamState (R2) with its own active placeholder, timer, and queue.
                source.ResetSendInitialGate();
                source.HoldInitial = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                await context.OnFailure(new InvalidOperationException("injected failover"));
                await source.SendInitialEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var secondRunningState = (RunningStreamState)stateField.GetValue(context)!;
                Assert.NotSame(firstRunningState, secondRunningState);

                TaskCompletionSource? successorCheckpointTask;
                Task? successorTimer;
                lock (context._checkpointLock)
                {
                    successorCheckpointTask = context.checkpointTask;
                    Assert.NotNull(successorCheckpointTask);
                    Assert.True(context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMinutes(5), checkpointVersion: null));
                    // Also arm a pending timer directly alongside inQueueCheckpoint to model a pre-placeholder timer.
                    context._triggerCheckpointTime = DateTime.UtcNow.AddMinutes(1);
                    context._scheduleCheckpointCancelSource = new CancellationTokenSource();
                    context._scheduleCheckpointTask = Task.Delay(TimeSpan.FromMinutes(1), context._scheduleCheckpointCancelSource.Token);
                    context._pendingSchedule = StreamContext.CheckpointScheduleObligation.FromVersion(null);
                    successorTimer = context._scheduleCheckpointTask;
                }

                // Invoke R1's stale CheckpointCompleted(checkpointCommitted: false).
                var checkpointCompleted = typeof(RunningStreamState)
                    .GetMethod("CheckpointCompleted", BindingFlags.NonPublic | BindingFlags.Instance)!;
                checkpointCompleted.Invoke(firstRunningState, new object[] { false });

                // R2's placeholder, pending timer, and queued checkpoint must all remain untouched.
                lock (context._checkpointLock)
                {
                    Assert.Same(successorCheckpointTask, context.checkpointTask);
                    Assert.False(successorCheckpointTask!.Task.IsCompleted);
                    Assert.Same(successorTimer, context._scheduleCheckpointTask);
                    Assert.False(successorTimer!.IsCanceled);
                    Assert.NotNull(context.inQueueCheckpoint);
                    context.CancelPendingSchedule_NoLock();
                }

                source.HoldInitial.TrySetResult();
            }
            finally
            {
                source.HoldInitial?.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public void InitialCheckpointVersion_ThrowsBeforeInitialize()
        {
            var source = new GateSource();
            Assert.Throws<NotSupportedException>(() => source.ReadInitialCheckpointVersion());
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

        private sealed class ZeroBasedMemoryStorage : IPersistentStorage
        {
            private readonly ReservoirPersistentStorage _inner = new(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            private long _version;

            public long CurrentVersion => _version;

            public async ValueTask CheckpointAsync(byte[] metadata, bool includeIndex)
            {
                await _inner.CheckpointAsync(metadata, includeIndex);
                _version++;
            }

            public ValueTask CompactAsync(ulong changesSinceLastCompact, ulong pageCount) => _inner.CompactAsync(changesSinceLastCompact, pageCount);

            public IPersistentStorageSession CreateSession() => _inner.CreateSession();

            public void Dispose() => _inner.Dispose();

            public Task InitializeAsync(StorageInitializationMetadata metadata) => _inner.InitializeAsync(metadata);

            public ValueTask RecoverAsync(long checkpointVersion) => _inner.RecoverAsync(checkpointVersion);

            public async ValueTask ResetAsync()
            {
                await _inner.ResetAsync();
                _version = 0;
            }

            public bool TryGetValue(long key, [NotNullWhen(true)] out ReadOnlyMemory<byte>? value) => _inner.TryGetValue(key, out value);

            public ValueTask Write(long key, byte[] value) => _inner.Write(key, value);

            public void ClearForRestore() => _inner.ClearForRestore();
        }

        private sealed class GateSource() : IngressVertex<string>(new DataflowBlockOptions())
        {
            public TaskCompletionSource? HoldInitial { get; set; }
            public TaskCompletionSource SendInitialEntered { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public void ResetSendInitialGate() => SendInitialEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            public long ReadInitialCheckpointVersion() => InitialCheckpointVersion;
            public override string DisplayName => "gate source";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override async Task SendInitial(IngressOutput<string> output)
            {
                SendInitialEntered.TrySetResult();
                if (HoldInitial != null)
                {
                    await HoldInitial.Task.WaitAsync(output.CancellationToken);
                }
            }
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

            public int HoldCheckpointOnCount { get; set; }
            public int CheckpointCount => Volatile.Read(ref _checkpointCount);
            public TaskCompletionSource? HoldInit { get; set; }
            public TaskCompletionSource InitEntered { get; private set; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource HoldCheckpoint { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource CheckpointEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public override string DisplayName => "gate sink";

            public void ResetInitGate()
            {
                InitEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }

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

            protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
            {
                InitEntered.TrySetResult();
                if (HoldInit != null)
                {
                    await HoldInit.Task;
                }
            }

            protected override async Task OnCheckpoint(long checkpointTime)
            {
                var count = Interlocked.Increment(ref _checkpointCount);
                if (HoldCheckpointOnCount > 0 && count == HoldCheckpointOnCount)
                {
                    CheckpointEntered.TrySetResult();
                    await HoldCheckpoint.Task;
                }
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
