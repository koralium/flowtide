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

namespace FlowtideDotNet.Base.Tests
{
    public class DefaultStreamSchedulerTests
    {
        private static readonly TimeSpan Shortest = TimeSpan.FromMilliseconds(10);
        private static readonly TimeSpan Longest = TimeSpan.FromMilliseconds(100);

        private sealed class CustomScheduler : DefaultStreamScheduler
        {
        }

        private sealed class CountingCaller : IStreamTriggerCaller
        {
            public int Calls { get; private set; }

            public Task CallTrigger(string triggerName, object? state)
            {
                return Task.CompletedTask;
            }

            public Task CallTrigger(string operatorName, string triggerName, object? state)
            {
                Calls++;
                return Task.CompletedTask;
            }
        }

        [Fact]
        public void EmptyScheduleSleepsTheLongest()
        {
            Assert.Equal(Longest, new DefaultStreamScheduler().TimeToNextTick());
        }

        [Fact]
        public async Task DistantTriggerSleepsTheLongest()
        {
            var scheduler = new DefaultStreamScheduler();
            await scheduler.Schedule("trigger", "operator", TimeSpan.FromHours(1));

            Assert.Equal(Longest, scheduler.TimeToNextTick());
        }

        [Fact]
        public async Task DueTriggerSleepsTheShortest()
        {
            var scheduler = new DefaultStreamScheduler();
            await scheduler.Schedule("far", "operator", TimeSpan.FromHours(1));
            await scheduler.Schedule("due", "operator", TimeSpan.Zero);

            Assert.Equal(Shortest, scheduler.TimeToNextTick());
        }

        [Fact]
        public async Task SleepsUntilTheNextTrigger()
        {
            var scheduler = new DefaultStreamScheduler();
            var interval = TimeSpan.FromMilliseconds(80);
            var scheduleStart = DateTime.UtcNow;
            await scheduler.Schedule("trigger", "operator", interval);

            var sleep = scheduler.TimeToNextTick();

            // Bounds hold however slow the machine is.
            var leastLeft = scheduleStart + interval - DateTime.UtcNow;
            var mostLeft = interval + TimeSpan.FromMilliseconds(1);
            Assert.True(sleep >= leastLeft, $"{sleep} is shorter than {leastLeft}");
            Assert.InRange(sleep, Shortest, mostLeft);
            // Whole milliseconds, the timer cuts the rest off.
            Assert.Equal(0, sleep.Ticks % TimeSpan.TicksPerMillisecond);
        }

        /// <summary>
        /// A subclass may do more than dispatch triggers in Tick.
        /// </summary>
        [Fact]
        public void SubclassKeepsTheShortest()
        {
            Assert.Equal(Shortest, new CustomScheduler().TimeToNextTick());
        }

        /// <summary>
        /// A restart removes every trigger and registers it again.
        /// </summary>
        [Fact]
        public async Task TriggerRegisteredAgainFiresOncePerInterval()
        {
            var scheduler = new DefaultStreamScheduler();
            var caller = new CountingCaller();
            scheduler.Initialize(caller);
            var interval = TimeSpan.FromMilliseconds(500);
            await scheduler.Schedule("poll", "source", interval);
            for (int i = 0; i < 3; i++)
            {
                await scheduler.RemoveSchedule("poll", "source");
                await scheduler.Schedule("poll", "source", interval);
            }

            await Task.Delay(600);
            await scheduler.Tick();

            Assert.Equal(1, caller.Calls);
        }

        [Fact]
        public async Task RemovedTriggerDoesNotFireForItsSuccessor()
        {
            var scheduler = new DefaultStreamScheduler();
            var caller = new CountingCaller();
            scheduler.Initialize(caller);
            await scheduler.Schedule("poll", "source", TimeSpan.FromMilliseconds(20));
            await scheduler.RemoveSchedule("poll", "source");
            await scheduler.Schedule("poll", "source", TimeSpan.FromHours(1));

            await Task.Delay(100);
            await scheduler.Tick();

            Assert.Equal(0, caller.Calls);
        }
    }
}
