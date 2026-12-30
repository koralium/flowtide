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
using System.Diagnostics;

namespace FlowtideDotNet.AcceptanceTests.Internal
{
    /// <summary>
    /// Checks the pace of a loop that ticks a scheduler, also linked into the Orleans tests.
    /// </summary>
    internal static class TickLoopProbe
    {
        private sealed class RecordingCaller : IStreamTriggerCaller
        {
            private readonly List<long> _calls = new List<long>();
            private readonly TaskCompletionSource<long[]> _done = new TaskCompletionSource<long[]>(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly int _wanted;

            public RecordingCaller(int wanted)
            {
                _wanted = wanted;
            }

            public Task<long[]> Calls => _done.Task;

            public Task CallTrigger(string triggerName, object? state)
            {
                return Task.CompletedTask;
            }

            public Task CallTrigger(string operatorName, string triggerName, object? state)
            {
                if (operatorName == nameof(TickLoopProbe))
                {
                    lock (_calls)
                    {
                        _calls.Add(Stopwatch.GetTimestamp());
                        if (_calls.Count == _wanted)
                        {
                            _done.TrySetResult(_calls.ToArray());
                        }
                    }
                }
                return Task.CompletedTask;
            }
        }

        /// <summary>
        /// Takes over the scheduler, the stream's own triggers no longer fire.
        /// </summary>
        public static async Task AssertSleepsUntilTriggers(DefaultStreamScheduler scheduler)
        {
            var caller = new RecordingCaller(wanted: 41);
            scheduler.Initialize(caller);

            // A slow machine only ticks less, a 10 ms loop is far above the limit.
            var ticks = scheduler.TicksForTests;
            var elapsed = Stopwatch.StartNew();
            await Task.Delay(1500);
            ticks = scheduler.TicksForTests - ticks;
            Assert.InRange(ticks, 1, elapsed.ElapsedMilliseconds / 50);

            await scheduler.Schedule("fast", nameof(TickLoopProbe), TimeSpan.FromMilliseconds(20));
            var calls = await caller.Calls.WaitAsync(TimeSpan.FromSeconds(60));
            await scheduler.RemoveSchedule("fast", nameof(TickLoopProbe));

            // The median, a single pause must not fail it.
            var gaps = calls.Zip(calls.Skip(1), (a, b) => Stopwatch.GetElapsedTime(a, b).TotalMilliseconds).Order().ToArray();
            Assert.InRange(gaps[gaps.Length / 2], 0, 80);
        }
    }
}
