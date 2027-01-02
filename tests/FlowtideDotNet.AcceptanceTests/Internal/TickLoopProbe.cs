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

namespace FlowtideDotNet.AcceptanceTests.Internal
{
    /// <summary>
    /// Checks the event-driven pace of a loop that ticks a scheduler, also linked into the Orleans tests.
    /// Exact cadence timing is verified deterministically with FakeTimeProvider in DefaultStreamSchedulerTests;
    /// this host probe verifies zero idle wakeups, active trigger firing, and clean re-parking on removal
    /// without brittle wall-clock latency thresholds.
    /// </summary>
    internal static class TickLoopProbe
    {
        private sealed class RecordingCaller : IStreamTriggerCaller
        {
            private int _count;
            private readonly TaskCompletionSource _done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly int _wanted;

            public RecordingCaller(int wanted)
            {
                _wanted = wanted;
            }

            public Task Done => _done.Task;

            public int Count => Volatile.Read(ref _count);

            public Task CallTrigger(string triggerName, object? state)
            {
                return Task.CompletedTask;
            }

            public Task CallTrigger(string operatorName, string triggerName, object? state)
            {
                if (operatorName == nameof(TickLoopProbe))
                {
                    if (Interlocked.Increment(ref _count) >= _wanted)
                    {
                        _done.TrySetResult();
                    }
                }
                return Task.CompletedTask;
            }
        }

        /// <summary>
        /// Takes over an idle scheduler and verifies zero periodic wakeups while idle,
        /// immediate wakeup and recurring dispatch once a trigger is scheduled, and zero wakeups again after removal.
        /// </summary>
        public static async Task AssertSleepsUntilTriggers(DefaultStreamScheduler scheduler)
        {
            var caller = new RecordingCaller(wanted: 5);
            scheduler.Initialize(caller);

            // Wait until the loop has entered its idle wait (if not already parked).
            var waitCount = scheduler.LoopWaitCountForTests;
            using (var initialParkTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                if (waitCount == 0)
                {
                    waitCount = await scheduler.WaitForLoopWaitAsync(0).WaitAsync(initialParkTimeout.Token);
                }
                while (scheduler.LastArmedDelayForTests != Timeout.InfiniteTimeSpan)
                {
                    waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(initialParkTimeout.Token);
                }
            }

            // Event-driven loop parks at Timeout.InfiniteTimeSpan with zero periodic wakeups when idle.
            var ticksWhileIdleBefore = scheduler.TicksForTests;
            await Task.Delay(500);
            Assert.Equal(ticksWhileIdleBefore, scheduler.TicksForTests);

            // Scheduling a short trigger wakes the parked loop immediately and dispatches recurring calls.
            await scheduler.Schedule("fast", nameof(TickLoopProbe), TimeSpan.FromMilliseconds(20));
            await caller.Done.WaitAsync(TimeSpan.FromSeconds(30));
            Assert.True(caller.Count >= 5);

            await scheduler.RemoveSchedule("fast", nameof(TickLoopProbe));

            // Wait deterministically until the loop observes the removal and re-arms Timeout.InfiniteTimeSpan.
            waitCount = scheduler.LoopWaitCountForTests;
            using (var parkTimeout = new CancellationTokenSource(TimeSpan.FromSeconds(10)))
            {
                while (scheduler.LastArmedDelayForTests != Timeout.InfiniteTimeSpan)
                {
                    waitCount = await scheduler.WaitForLoopWaitAsync(waitCount).WaitAsync(parkTimeout.Token);
                }
            }

            var ticksAfterRemove = scheduler.TicksForTests;
            await Task.Delay(500);
            Assert.Equal(ticksAfterRemove, scheduler.TicksForTests);
        }
    }
}
