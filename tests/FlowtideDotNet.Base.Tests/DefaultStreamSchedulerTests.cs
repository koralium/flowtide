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
            var caller = new TriggerCaller();
            var scheduler = new DefaultStreamScheduler();
            scheduler.Initialize(caller);

            // Due at once
            await scheduler.Schedule("load", "op", TimeSpan.Zero);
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
    }
}
