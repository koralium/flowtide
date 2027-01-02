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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Time.Testing;
using System.Diagnostics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    public class DefaultStreamSchedulerTests
    {
        private sealed class TriggerCaller : IStreamTriggerCaller
        {
            public List<string> Calls { get; } = new List<string>();

            public Task CallTrigger(string operatorName, string triggerName, object? state)
            {
                Calls.Add($"{operatorName}.{triggerName}");
                return Task.CompletedTask;
            }

            public Task CallTrigger(string triggerName, object? state) => throw new NotSupportedException();
        }

        [Fact]
        public async Task ARemovedTriggerDoesNotFireWhenItIsScheduledAgainWithAnotherInterval()
        {
            var time = new FakeTimeProvider();
            var caller = new TriggerCaller();
            var scheduler = new DefaultStreamScheduler(time);
            scheduler.Initialize(caller);

            // Due once time advances by 1 ms
            await scheduler.Schedule("load", "op", TimeSpan.FromMilliseconds(1));
            time.Advance(TimeSpan.FromMilliseconds(1));
            await scheduler.RemoveSchedule("load", "op");
            await scheduler.Schedule("load", "op", TimeSpan.FromHours(1));
            await scheduler.Tick();

            Assert.Empty(caller.Calls);
        }

        // As in a stream that restarts more often than the interval
        [Fact]
        public async Task ATriggerScheduledAgainBeforeItIsDueStillFires()
        {
            var caller = new TriggerCaller();
            var scheduler = new DefaultStreamScheduler();
            scheduler.Initialize(caller);
            var interval = TimeSpan.FromMilliseconds(200);

            await scheduler.Schedule("load", "op", interval);
            for (int i = 0; i < 6; i++)
            {
                await Task.Delay(100);
                await scheduler.RemoveSchedule("load", "op");
                await scheduler.Schedule("load", "op", interval);
                await scheduler.Tick();
            }

            Assert.NotEmpty(caller.Calls);
        }

        [Fact]
        public async Task ATriggerScheduledAgainFiresOncePerInterval()
        {
            var caller = new TriggerCaller();
            var scheduler = new DefaultStreamScheduler();
            scheduler.Initialize(caller);
            var interval = TimeSpan.FromMilliseconds(100);

            await scheduler.Schedule("load", "op", interval);
            for (int i = 0; i < 5; i++)
            {
                await scheduler.RemoveSchedule("load", "op");
                await scheduler.Schedule("load", "op", interval);
            }
            var time = Stopwatch.StartNew();
            while (time.Elapsed < TimeSpan.FromMilliseconds(350))
            {
                await Task.Delay(10);
                await scheduler.Tick();
            }

            Assert.InRange(caller.Calls.Count, 1, time.Elapsed / interval + 1);
        }

        private static readonly TimeSpan FixedCadence = TimeSpan.FromMilliseconds(DefaultStreamScheduler.MinTickIntervalMs);

        private sealed class CustomScheduler : DefaultStreamScheduler
        {
            public CustomScheduler()
            {
            }

            public CustomScheduler(TimeProvider timeProvider)
                : base(timeProvider)
            {
            }

            public int CustomTicks { get; private set; }

            public override Task Tick()
            {
                CustomTicks++;
                return base.Tick();
            }
        }

        private sealed class AdaptiveSubclassScheduler : DefaultStreamScheduler
        {
            public AdaptiveSubclassScheduler(TimeProvider timeProvider)
                : base(timeProvider)
            {
            }

            protected override bool UsesAdaptiveTicking => true;
        }

        private sealed class CountingCaller : IStreamTriggerCaller
        {
            public int Calls => Volatile.Read(ref _calls);
            private int _calls;

            public List<(string OperatorName, string TriggerName)> Dispatches { get; } = new();

            public Task CallTrigger(string triggerName, object? state)
            {
                return Task.CompletedTask;
            }

            public Task CallTrigger(string operatorName, string triggerName, object? state)
            {
                Interlocked.Increment(ref _calls);
                lock (Dispatches)
                {
                    Dispatches.Add((operatorName, triggerName));
                }
                return Task.CompletedTask;
            }
        }

        private sealed class ZeroAllocCaller : IStreamTriggerCaller
        {
            public int Calls;
            public Task CallTrigger(string triggerName, object? state) => Task.CompletedTask;
            public Task CallTrigger(string operatorName, string triggerName, object? state)
            {
                Calls++;
                return Task.CompletedTask;
            }
        }

        [Fact]
        public void EmptyScheduleParksIndefinitely()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);

            Assert.Equal(Timeout.InfiniteTimeSpan, scheduler.TimeToNextTick());
        }

        [Fact]
        public async Task DistantTriggerReturnsFullRemainingTime()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            await scheduler.Schedule("trigger", "operator", TimeSpan.FromHours(1));

            Assert.Equal(TimeSpan.FromHours(1), scheduler.TimeToNextTick());

            time.Advance(TimeSpan.FromMinutes(15));
            Assert.Equal(TimeSpan.FromMinutes(45), scheduler.TimeToNextTick());
        }

        [Fact]
        public async Task DueTriggerReturnsZeroDelay()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            await scheduler.Schedule("far", "operator", TimeSpan.FromHours(1));
            await scheduler.Schedule("due", "operator", TimeSpan.FromMilliseconds(50));

            time.Advance(TimeSpan.FromMilliseconds(50));

            Assert.Equal(TimeSpan.Zero, scheduler.TimeToNextTick());
        }

        [Theory]
        [InlineData(0)]
        [InlineData(-1)]
        [InlineData(-1000)]
        public async Task NonPositiveIntervalIsRejected(int milliseconds)
        {
            var scheduler = new DefaultStreamScheduler(new FakeTimeProvider());

            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(
                () => scheduler.Schedule("bad", "operator", TimeSpan.FromMilliseconds(milliseconds)));
        }

        [Fact]
        public void SubclassWithoutAdaptiveOptInKeepsFixedCadence()
        {
            var time = new FakeTimeProvider();
            Assert.Equal(FixedCadence, new CustomScheduler(time).TimeToNextTick());
            Assert.Equal(Timeout.InfiniteTimeSpan, new AdaptiveSubclassScheduler(time).TimeToNextTick());
        }

        [Fact]
        public async Task SubclassOverrideRunsAtFixedCadenceInTickLoop()
        {
            var time = new FakeTimeProvider();
            var scheduler = new CustomScheduler(time);
            using var cts = new CancellationTokenSource();

            var loop = scheduler.RunTickLoopAsync(cts.Token);
            try
            {
                var waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(FixedCadence, scheduler.LastArmedDelayForTests);

                for (int i = 0; i < 3; i++)
                {
                    time.Advance(FixedCadence);
                    waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                }

                Assert.Equal(3, scheduler.CustomTicks);
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        /// <summary>
        /// A restart removes every trigger and registers it again.
        /// </summary>
        [Fact]
        public async Task TriggerRegisteredAgainFiresOncePerInterval()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var caller = new CountingCaller();
            scheduler.Initialize(caller);
            var interval = TimeSpan.FromMilliseconds(500);
            await scheduler.Schedule("poll", "source", interval);
            for (int i = 0; i < 3; i++)
            {
                await scheduler.RemoveSchedule("poll", "source");
                await scheduler.Schedule("poll", "source", interval);
            }

            time.Advance(TimeSpan.FromMilliseconds(600));
            await scheduler.Tick();

            Assert.Equal(1, caller.Calls);
        }

        [Fact]
        public async Task RemovedTriggerDoesNotFireForItsSuccessor()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var caller = new CountingCaller();
            scheduler.Initialize(caller);
            await scheduler.Schedule("poll", "source", TimeSpan.FromMilliseconds(20));
            await scheduler.RemoveSchedule("poll", "source");
            await scheduler.Schedule("poll", "source", TimeSpan.FromHours(1));

            time.Advance(TimeSpan.FromMilliseconds(100));
            await scheduler.Tick();

            Assert.Equal(0, caller.Calls);
        }

        [Fact]
        public async Task TimeToNextTickIgnoresRemovedShortSchedule()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            // Keep a long schedule live so removing the short schedule exercises PruneStaleHead_NoLock
            // rather than clearing an empty queue.
            await scheduler.Schedule("keep", "other", TimeSpan.FromHours(1));
            await scheduler.Schedule("poll", "source", TimeSpan.FromMilliseconds(20));
            await scheduler.RemoveSchedule("poll", "source");

            // The removed 20 ms entry must not pin the tick loop to a short sleep.
            Assert.Equal(TimeSpan.FromHours(1), scheduler.TimeToNextTick());
        }

        [Fact]
        public async Task RepeatedRemoveAndScheduleDoesNotLeakStaleQueueEntries()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);

            // Emptying all schedules clears the queue even without calling Tick().
            for (int i = 0; i < 200; i++)
            {
                await scheduler.Schedule("poll", "source", TimeSpan.FromHours(1));
                await scheduler.RemoveSchedule("poll", "source");
            }
            Assert.Equal(0, scheduler.QueueCountForTests);

            // Keep an earlier live schedule at the heap head so later stale churn entries sit behind it
            // and cannot be head-pruned, forcing CompactQueue_NoLock to run.
            await scheduler.Schedule("keep", "other", TimeSpan.FromMinutes(1));
            for (int i = 0; i < 200; i++)
            {
                await scheduler.Schedule("churn", "source", TimeSpan.FromHours(2));
                await scheduler.RemoveSchedule("churn", "source");
            }
            Assert.InRange(scheduler.QueueCountForTests, 1, 32);
        }

        [Fact]
        public async Task DotContainingOperatorAndTriggerNamesDoNotCollide()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var caller = new CountingCaller();
            scheduler.Initialize(caller);

            await scheduler.Schedule("c", "a.b", TimeSpan.FromMilliseconds(100));
            await scheduler.Schedule("b.c", "a", TimeSpan.FromMilliseconds(100));

            time.Advance(TimeSpan.FromMilliseconds(100));
            await scheduler.Tick();

            Assert.Equal(2, caller.Calls);
            Assert.Contains(("a.b", "c"), caller.Dispatches);
            Assert.Contains(("a", "b.c"), caller.Dispatches);

            // Removing one must leave the other active.
            await scheduler.RemoveSchedule("c", "a.b");
            caller.Dispatches.Clear();

            time.Advance(TimeSpan.FromMilliseconds(100));
            await scheduler.Tick();

            Assert.Single(caller.Dispatches);
            Assert.Equal(("a", "b.c"), caller.Dispatches[0]);
        }

        [Fact]
        public async Task SingleTickSnapshotDispatchesEachDueTriggerAtMostOnceWhenHandlerRunsSlow()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var calls = 0;
            scheduler.Initialize(new DelegateCaller((_, _) =>
            {
                calls++;
                if (calls > 5)
                {
                    throw new InvalidOperationException("Single tick dispatched the same trigger repeatedly.");
                }
                // Simulate a slow trigger taking longer than its own 20 ms period.
                time.Advance(TimeSpan.FromMilliseconds(50));
                return Task.CompletedTask;
            }));

            await scheduler.Schedule("fast", "operator", TimeSpan.FromMilliseconds(20));
            time.Advance(TimeSpan.FromMilliseconds(20));

            await scheduler.Tick();

            Assert.Equal(1, calls);
        }

        [Fact]
        public async Task EventDrivenLoopHasZeroWakeupsWhileIdleAndWakesImmediatelyOnSchedule()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var caller = new CountingCaller();
            scheduler.Initialize(caller);
            using var cts = new CancellationTokenSource();

            var loop = scheduler.RunTickLoopAsync(cts.Token);
            try
            {
                var waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(Timeout.InfiniteTimeSpan, scheduler.LastArmedDelayForTests);

                // Advance 24 hours with no schedules: zero wakeups, zero ticks.
                time.Advance(TimeSpan.FromHours(24));
                Assert.Equal(0, scheduler.TicksForTests);
                Assert.Equal(waitCount, scheduler.LoopWaitCountForTests);

                // Scheduling a 20 ms trigger wakes the parked loop immediately and arms 20 ms.
                await scheduler.Schedule("fast", "source", TimeSpan.FromMilliseconds(20));
                waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(TimeSpan.FromMilliseconds(20), scheduler.LastArmedDelayForTests);
                Assert.Equal(0, caller.Calls);

                // Advancing 20 ms dispatches the trigger once and re-arms 20 ms.
                time.Advance(TimeSpan.FromMilliseconds(20));
                waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, caller.Calls);
                Assert.Equal(TimeSpan.FromMilliseconds(20), scheduler.LastArmedDelayForTests);

                // Removing the trigger re-parks the loop indefinitely with zero further wakeups.
                await scheduler.RemoveSchedule("fast", "source");
                waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(Timeout.InfiniteTimeSpan, scheduler.LastArmedDelayForTests);

                var ticksAfterRemove = scheduler.TicksForTests;
                time.Advance(TimeSpan.FromHours(24));
                Assert.Equal(ticksAfterRemove, scheduler.TicksForTests);
                Assert.Equal(1, caller.Calls);
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        [Fact]
        public async Task EarlierScheduleWakesLoopParkedOnDistantTrigger()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var caller = new CountingCaller();
            scheduler.Initialize(caller);
            using var cts = new CancellationTokenSource();

            await scheduler.Schedule("far", "source", TimeSpan.FromHours(1));

            var loop = scheduler.RunTickLoopAsync(cts.Token);
            try
            {
                var waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(TimeSpan.FromHours(1), scheduler.LastArmedDelayForTests);

                // Add an earlier trigger while parked for 1 hour: loop must wake and re-arm for 50 ms.
                await scheduler.Schedule("near", "source", TimeSpan.FromMilliseconds(50));
                waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(TimeSpan.FromMilliseconds(50), scheduler.LastArmedDelayForTests);

                time.Advance(TimeSpan.FromMilliseconds(50));
                await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(1, caller.Calls);
                Assert.Equal(("source", "near"), caller.Dispatches[0]);
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        [Fact]
        public async Task VeryLongIntervalClampsTimerDueTimeWithoutOverflow()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var caller = new CountingCaller();
            scheduler.Initialize(caller);
            using var cts = new CancellationTokenSource();

            // 100 days exceeds ITimer's ~49.7 day maximum dueTime; loop must clamp to MaxTimerDueTime and re-arm cleanly.
            await scheduler.Schedule("long", "source", TimeSpan.FromDays(100));

            var loop = scheduler.RunTickLoopAsync(cts.Token);
            try
            {
                var waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(DefaultStreamScheduler.MaxTimerDueTime, scheduler.LastArmedDelayForTests);

                for (int day = 0; day < 100; day++)
                {
                    time.Advance(TimeSpan.FromDays(1));
                    waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));
                }

                Assert.Equal(1, caller.Calls);
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        [Fact]
        public async Task TickHotPathDoesNotAllocate()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var caller = new ZeroAllocCaller();
            scheduler.Initialize(caller);
            await scheduler.Schedule("poll", "source", TimeSpan.FromMilliseconds(100));

            // Warm up JIT and async state machine paths.
            for (int i = 0; i < 5; i++)
            {
                time.Advance(TimeSpan.FromMilliseconds(100));
                await scheduler.Tick();
                _ = scheduler.TimeToNextTick();
            }

            var before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 50; i++)
            {
                time.Advance(TimeSpan.FromMilliseconds(100));
                var t = scheduler.Tick();
                Assert.True(t.IsCompletedSuccessfully);
                _ = scheduler.TimeToNextTick();
            }
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.Equal(0, allocated);
            Assert.Equal(55, caller.Calls);
        }

        [Fact]
        public async Task RunAsyncExitsWhenStreamIsDeleted()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var source = new MinimalSource();
            var sink = new MinimalSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

            var stream = new DataflowStreamBuilder("delete-exits-run-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();

            var run = stream.RunAsync();
            try
            {
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                await stream.DeleteAsync();
                Assert.Equal(StreamStateValue.Deleted, stream.State);

                // RunAsync must terminate once the stream reaches Deleted instead of hanging forever.
                await run.WaitAsync(TimeSpan.FromSeconds(2));

                // Calling RunAsync again on a Deleted stream must also return immediately.
                await stream.RunAsync().WaitAsync(TimeSpan.FromSeconds(2));
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task RunAsyncReturnsImmediatelyAfterDispose()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var source = new MinimalSource();
            var sink = new MinimalSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

            var stream = new DataflowStreamBuilder("dispose-exits-run-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();

            await stream.DisposeAsync();
            await stream.RunAsync().WaitAsync(TimeSpan.FromSeconds(2));
        }

        [Fact]
        public async Task ConcurrentRunAsyncCallsJoinSingleLoopAndReturnOnStop()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var source = new MinimalSource();
            var sink = new MinimalSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

            var stream = new DataflowStreamBuilder("concurrent-run-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStreamScheduler(scheduler)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();

            var run1 = stream.RunAsync();
            Task? run2 = null;
            try
            {
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }
                var waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

                // Second RunAsync joins the active loop instead of spawning a second loop.
                run2 = stream.RunAsync();
                Assert.False(run1.IsCompleted);
                Assert.False(run2.IsCompleted);

                // Even across 1 hour of idle simulated time, neither ticks nor duplicates occur.
                time.Advance(TimeSpan.FromHours(1));
                Assert.Equal(0, scheduler.TicksForTests);
                Assert.Equal(waitCount, scheduler.LoopWaitCountForTests);

                await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
                await run1.WaitAsync(TimeSpan.FromSeconds(5));
                await run2.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                await stream.DisposeAsync();
                await run1.WaitAsync(TimeSpan.FromSeconds(5));
                if (run2 != null)
                {
                    await run2.WaitAsync(TimeSpan.FromSeconds(5));
                }
            }
        }

        [Fact]
        public async Task RunAsyncStaysAliveAcrossAutomaticFailureRecovery()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var postRecoveryTrigger = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var source = new RecoveryTriggerSource(postRecoveryTrigger);
            var sink = new MinimalSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

            var stream = new DataflowStreamBuilder("recovery-run-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStreamScheduler(scheduler)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();

            var run = stream.RunAsync();
            try
            {
                using (var waitRunning = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
                {
                    while (stream.State != StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRunning.Token);
                    }
                }

                // Trigger automatic failure and recovery; RunAsync must stay alive and keep driving triggers.
                await stream.InjectFailureForTests(new InvalidOperationException("transient fault"));
                using (var waitRecovered = new CancellationTokenSource(TimeSpan.FromSeconds(15)))
                {
                    while (Volatile.Read(ref source.Starts) < 2 || stream.State != StreamStateValue.Running)
                    {
                        await Task.Delay(10, waitRecovered.Token);
                    }
                }

                Assert.False(run.IsCompleted);
                // Wait deterministically until Start 2's 1 s schedule has re-armed the loop timer.
                var waitCount = scheduler.LoopWaitCountForTests;
                using (var armTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(5)))
                {
                    while (scheduler.LastArmedDelayForTests != TimeSpan.FromSeconds(1))
                    {
                        waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(armTimeout.Token);
                    }
                }
                time.Advance(TimeSpan.FromSeconds(1));
                await postRecoveryTrigger.Task.WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                await stream.DisposeAsync();
                await run.WaitAsync(TimeSpan.FromSeconds(10));
            }
        }

        [Fact]
        public async Task RunAsyncExitsCleanlyWhenStoppedDuringScheduledTriggerDispatch()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var firstTriggerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var stopCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var registered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var source = new TwoTriggerSource(firstTriggerEntered, stopCompleted, registered);
            var sink = new MinimalSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

            var stream = new DataflowStreamBuilder("stop-mid-tick-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStreamScheduler(scheduler)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();

            var run = stream.RunAsync();
            try
            {
                await registered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                time.Advance(TimeSpan.FromMilliseconds(20));
                await firstTriggerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Stop completes to NotStarted while Tick() is awaiting the first trigger;
                // Tick() then advances to the second due trigger.
                await stream.StopAsync().WaitAsync(TimeSpan.FromSeconds(10));
                stopCompleted.TrySetResult();

                // Clean stop must complete RunAsync without throwing NotSupportedException.
                await run.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                stopCompleted.TrySetResult();
                await stream.DisposeAsync();
            }
        }

        private sealed class DelegateCaller(Func<string, string, Task> onCall) : IStreamTriggerCaller
        {
            public Task CallTrigger(string triggerName, object? state) => Task.CompletedTask;
            public Task CallTrigger(string operatorName, string triggerName, object? state) => onCall(operatorName, triggerName);
        }

        private sealed class MinimalSource() : IngressVertex<string>(new DataflowBlockOptions())
        {
            public override string DisplayName => "minimal source";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class RecoveryTriggerSource(TaskCompletionSource postRecoveryTrigger) : IngressVertex<string>(new DataflowBlockOptions())
        {
            public int Starts;
            public override string DisplayName => "recovery trigger source";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
            {
                var start = Interlocked.Increment(ref Starts);
                if (start >= 2)
                {
                    await RegisterTrigger("post_recovery", TimeSpan.FromSeconds(1));
                }
            }
            public override Task OnTrigger(string triggerName, object? state)
            {
                if (triggerName == "post_recovery")
                {
                    postRecoveryTrigger.TrySetResult();
                }
                return Task.CompletedTask;
            }
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class TwoTriggerSource(
            TaskCompletionSource firstEntered,
            TaskCompletionSource releaseFirst,
            TaskCompletionSource registered)
            : IngressVertex<string>(new DataflowBlockOptions())
        {
            public override string DisplayName => "two trigger source";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override async Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
            {
                await RegisterTrigger("t1", TimeSpan.FromMilliseconds(20));
                await RegisterTrigger("t2", TimeSpan.FromMilliseconds(20));
                registered.TrySetResult();
            }
            public override Task OnTrigger(string triggerName, object? state)
            {
                if (triggerName == "t1" && firstEntered.TrySetResult())
                {
                    return releaseFirst.Task;
                }
                return Task.CompletedTask;
            }
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class AdaptiveTickOverrideScheduler : DefaultStreamScheduler
        {
            public AdaptiveTickOverrideScheduler(TimeProvider timeProvider)
                : base(timeProvider)
            {
            }

            public int OverrideTicks;

            protected override bool UsesAdaptiveTicking => true;

            public override Task Tick()
            {
                Interlocked.Increment(ref OverrideTicks);
                return base.Tick();
            }
        }

        private sealed class OffsetTimestampTimeProvider(long timestampOffset, long frequency = TimeSpan.TicksPerSecond) : TimeProvider
        {
            private long _ticks = timestampOffset;
            public override long TimestampFrequency => frequency;
            public override long GetTimestamp() => Volatile.Read(ref _ticks);
            public void AdvanceTimestamps(long delta) => Interlocked.Add(ref _ticks, delta);
        }

        [Fact]
        public async Task AdaptiveSubclassTickOverrideIsInvokedByRunTickLoop()
        {
            var time = new FakeTimeProvider();
            var scheduler = new AdaptiveTickOverrideScheduler(time);
            var caller = new CountingCaller();
            scheduler.Initialize(caller);
            using var cts = new CancellationTokenSource();

            var loop = scheduler.RunTickLoopAsync(cts.Token);
            try
            {
                var waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                await scheduler.Schedule("poll", "source", TimeSpan.FromMilliseconds(50));
                waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                time.Advance(TimeSpan.FromMilliseconds(50));
                await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(1, caller.Calls);
                Assert.Equal(1, Volatile.Read(ref scheduler.OverrideTicks));
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        [Fact]
        public async Task NonAdaptiveSubclassIsNotWokenEarlyBySchedule()
        {
            var time = new FakeTimeProvider();
            var scheduler = new CustomScheduler(time);
            using var cts = new CancellationTokenSource();

            var loop = scheduler.RunTickLoopAsync(cts.Token);
            try
            {
                await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));

                // Without advancing time, scheduling triggers must NOT wake a fixed-cadence non-adaptive subclass early.
                await scheduler.Schedule("t1", "op", TimeSpan.FromMinutes(1));
                await Task.Delay(50);

                Assert.Equal(0, scheduler.CustomTicks);
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        [Fact]
        public async Task NegativeTimestampDoesNotOverflowIntoInfiniteStall()
        {
            // Negative monotonic timestamp must not overflow long.MaxValue - timestamp in AddToTimestamp.
            var negativeTime = new OffsetTimestampTimeProvider(-1_000_000);
            var negScheduler = new DefaultStreamScheduler(negativeTime);
            await negScheduler.Schedule("short", "op", TimeSpan.FromMilliseconds(50));

            Assert.Equal(TimeSpan.FromMilliseconds(50), negScheduler.TimeToNextTick());
        }

        [Fact]
        public async Task MaxValueIntervalDoesNotSpinOnLowFrequencyTimer()
        {
            // TimeSpan.MaxValue on low-frequency timers (e.g. 3.58 MHz ACPI timer on net8.0 x64) must not overflow
            // GetElapsedTime into negative TimeSpan.MinValue and collapse TimeToNextTick to 1 tick (1000 Hz spin).
            var lowFreqTime = new OffsetTimestampTimeProvider(1000, frequency: 3_579_545);
            var maxScheduler = new DefaultStreamScheduler(lowFreqTime);
            await maxScheduler.Schedule("forever", "op", TimeSpan.MaxValue);

            var delay = maxScheduler.TimeToNextTick();
            Assert.True(delay >= DefaultStreamScheduler.MaxTimerDueTime,
                $"Expected TimeSpan.MaxValue schedule to wait >= {DefaultStreamScheduler.MaxTimerDueTime}, got {delay}.");
        }

        [Fact]
        public async Task WaitForLoopWaitAsyncRespectsMultiStepAfterCount()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            await scheduler.Schedule("t", "op", TimeSpan.FromMilliseconds(20));
            using var cts = new CancellationTokenSource();

            var loop = scheduler.RunTickLoopAsync(cts.Token);
            try
            {
                var first = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                var target = first + 2;
                var multiWait = scheduler.WaitForLoopWaitAsync(target);
                Assert.False(multiWait.IsCompleted);

                // Step 1 reaches first + 1 (<= target): must NOT resolve yet.
                time.Advance(TimeSpan.FromMilliseconds(20));
                await scheduler.WaitForLoopWaitAsync(first).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(multiWait.IsCompleted);

                // Step 2 reaches first + 2 (== target): still must NOT resolve yet.
                time.Advance(TimeSpan.FromMilliseconds(20));
                await scheduler.WaitForLoopWaitAsync(first + 1).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(multiWait.IsCompleted);

                // Step 3 reaches first + 3 (> target): resolves with count > target.
                time.Advance(TimeSpan.FromMilliseconds(20));
                var resolved = await multiWait.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(resolved > target);
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        private sealed class StateEnrichingWrapper(IStreamTriggerCaller inner, object injectedState) : IStreamTriggerCaller
        {
            public Task CallTrigger(string triggerName, object? state) => inner.CallTrigger(triggerName, state);
            public Task CallTrigger(string operatorName, string triggerName, object? state) => inner.CallTrigger(operatorName, triggerName, injectedState);
        }

        private sealed class StateCapturingSource : IngressVertex<string>
        {
            public object? ObservedState;
            public long ObservedAmbientGeneration;
            public readonly TaskCompletionSource Triggered = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public StateCapturingSource() : base(new DataflowBlockOptions()) { }
            public override string DisplayName => "state capturing source";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
                => RegisterTrigger("poll", TimeSpan.FromMilliseconds(50));
            public override Task OnTrigger(string triggerName, object? state)
            {
                ObservedState = state;
                ObservedAmbientGeneration = FlowtideDotNet.Base.Engine.Internal.StateMachine.StreamContext.SwapAmbientDispatchGeneration(0);
                FlowtideDotNet.Base.Engine.Internal.StateMachine.StreamContext.SwapAmbientDispatchGeneration(ObservedAmbientGeneration);
                Triggered.TrySetResult();
                return Task.CompletedTask;
            }
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        [Fact]
        public async Task WrapperCallerPreservesStateAndClearsAmbientDispatchGeneration()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var time = new FakeTimeProvider();
            var scheduler = new DefaultStreamScheduler(time);
            var source = new StateCapturingSource();
            var sink = new MinimalSink();
            source.LinkTo(sink, new DataflowLinkOptions { PropagateCompletion = true });

            var stream = new DataflowStreamBuilder("wrapper-state-" + Guid.NewGuid().ToString("N"))
                .AddIngressBlock("source", source)
                .AddEgressBlock("sink", sink)
                .WithStreamScheduler(scheduler)
                .WithStateOptions(new StateManagerOptions { PersistentStorage = storage })
                .Build();

            var originalCaller = (IStreamTriggerCaller)typeof(DefaultStreamScheduler)
                .GetField("_streamTriggerCaller", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .GetValue(scheduler)!;
            var expectedState = new object();
            scheduler.Initialize(new StateEnrichingWrapper(originalCaller, expectedState));

            try
            {
                await stream.StartAsync().WaitAsync(TimeSpan.FromSeconds(10));
                time.Advance(TimeSpan.FromMilliseconds(50));
                await scheduler.Tick();
                await source.Triggered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Same(expectedState, source.ObservedState);
                Assert.Equal(0, source.ObservedAmbientGeneration);
            }
            finally
            {
                await stream.DisposeAsync();
            }
        }

        private sealed class DeferringAdaptiveScheduler : DefaultStreamScheduler
        {
            public DeferringAdaptiveScheduler(TimeProvider timeProvider)
                : base(timeProvider)
            {
            }

            public volatile bool Defer;
            public volatile bool ThrowBeforeBase;
            public long OverrideTicks;

            protected override bool UsesAdaptiveTicking => true;

            public override Task Tick()
            {
                Interlocked.Increment(ref OverrideTicks);
                if (ThrowBeforeBase)
                {
                    throw new InvalidOperationException("override failed before reaching base.Tick()");
                }
                return Defer ? Task.CompletedTask : base.Tick();
            }
        }

        [Fact]
        public async Task AdaptiveTickOverrideThatThrowsBeforeTheBaseTickDoesNotBusySpin()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DeferringAdaptiveScheduler(time) { ThrowBeforeBase = true };
            scheduler.Initialize(new CountingCaller());
            using var cts = new CancellationTokenSource();

            var loop = Task.Run(() => scheduler.RunTickLoopAsync(cts.Token, logger: null, swallowTickExceptions: true));
            try
            {
                var waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                await scheduler.Schedule("poll", "source", TimeSpan.FromMilliseconds(50));
                waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                time.Advance(TimeSpan.FromMilliseconds(50));
                await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(TimeSpan.FromMilliseconds(10), scheduler.LastArmedDelayForTests);
                Assert.Equal(1, Interlocked.Read(ref scheduler.OverrideTicks));
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        [Fact]
        public async Task AdaptiveTickOverrideThatDefersTheBaseTickDoesNotBusySpin()
        {
            var time = new FakeTimeProvider();
            var scheduler = new DeferringAdaptiveScheduler(time) { Defer = true };
            scheduler.Initialize(new CountingCaller());
            using var cts = new CancellationTokenSource();

            var loop = Task.Run(() => scheduler.RunTickLoopAsync(cts.Token));
            try
            {
                var waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(TimeSpan.FromSeconds(5));
                await scheduler.Schedule("poll", "source", TimeSpan.FromMilliseconds(50));
                waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                time.Advance(TimeSpan.FromMilliseconds(50));
                await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(TimeSpan.FromMilliseconds(10), scheduler.LastArmedDelayForTests);
                Assert.Equal(1, Interlocked.Read(ref scheduler.OverrideTicks));
            }
            finally
            {
                cts.Cancel();
                await loop.WaitAsync(TimeSpan.FromSeconds(5));
            }
        }

        private sealed class MinimalSink() : EgressVertex<string>(new ExecutionDataflowBlockOptions())
        {
            public override string DisplayName => "minimal sink";
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
            protected override Task OnRecieve(string msg, long time) => Task.CompletedTask;
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }
    }
}
