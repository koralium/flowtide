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

using FlowtideDotNet.AcceptanceTests.Distributed;
using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Sinks;
using FlowtideDotNet.Substrait.Sql;
using Microsoft.Extensions.Options;

namespace FlowtideDotNet.AcceptanceTests
{
    [CollectionDefinition(Name, DisableParallelization = true)]
    public sealed class TickLoopStopRaceCollection
    {
        public const string Name = "Tick loop stop race";
    }

    /// <summary>
    /// A failure-path stop completing concurrently with a new RunAsync must not cancel the
    /// restarted stream's tick loop.
    /// </summary>
    [Collection(TickLoopStopRaceCollection.Name)]
    public class TickLoopStopRaceTests
    {
        /// <summary>
        /// Parks RunAsync inside StreamContext's pause-monitor check before state transition.
        /// </summary>
        private sealed class GatedPauseMonitor : IOptionsMonitor<FlowtidePauseOptions>
        {
            private readonly FlowtidePauseOptions _options = new FlowtidePauseOptions();
            public readonly ManualResetEventSlim Gate = new ManualResetEventSlim(false);
            public readonly TaskCompletionSource Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            public volatile bool Armed;

            public FlowtidePauseOptions CurrentValue
            {
                get
                {
                    if (Armed)
                    {
                        Armed = false;
                        Entered.TrySetResult();
                        Gate.Wait(TimeSpan.FromSeconds(60));
                    }
                    return _options;
                }
            }

            public FlowtidePauseOptions Get(string? name) => _options;

            public IDisposable? OnChange(Action<FlowtidePauseOptions, string?> listener) => null;
        }

        private static async Task WaitFor(Func<bool> condition)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            while (!condition())
            {
                await Task.Delay(10, timeout.Token);
            }
        }

        /// <summary>
        /// A RunAsync waiting to start while a failure stop completes must still drive the
        /// restarted stream's scheduler loop cleanly.
        /// </summary>
        [Fact]
        public async Task RunAsyncTicksTheStreamItStartsWhenAFailureStopIsCountedLate()
        {
            var previousRestartDelay = FailureStreamState.RecoveryRestartDelay;
            FailureStreamState.RecoveryRestartDelay = TimeSpan.FromSeconds(2);
            var monitor = new GatedPauseMonitor();
            var planBuilder = new SqlPlanBuilder();
            planBuilder.Sql("INSERT INTO out1 SELECT * FROM (VALUES (1), (2));");
            var connectors = new ConnectorManager();
            connectors.AddBlackholeSink("*");
            var stream = new FlowtideBuilder("tick_loop_failure_stop")
                .AddPlan(planBuilder.GetPlan())
                .AddConnectorManager(connectors)
                .WithStateOptions(DistributedStreamE2ETests.CreateStateOptions("tick_loop_failure_stop", "stream"))
                .WithPauseMonitor(monitor)
                .Build();
            var scheduler = (DefaultStreamScheduler)stream.Scheduler;
            var first = stream.RunAsync();
            Task? second = null;
            try
            {
                await WaitFor(() => stream.State == StreamStateValue.Running);

                // A stop while failing is honored after the restart delay, by the failure handling.
                await stream.InjectFailureForTests(new Exception("Forces the failure path"));
                await WaitFor(() => stream.State == StreamStateValue.Failure);
                var stop = stream.StopAsync();

                monitor.Armed = true;
                second = Task.Run(() => stream.RunAsync());
                await monitor.Entered.Task.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.NotEqual(StreamStateValue.NotStarted, stream.State);

                await stop.WaitAsync(TimeSpan.FromSeconds(30));
                // FailureStreamState must transition to NotStarted BEFORE StopAsync resolves.
                Assert.Equal(StreamStateValue.NotStarted, stream.State);
                await first.WaitAsync(TimeSpan.FromSeconds(10));

                monitor.Gate.Set();

                // Second RunAsync was released after NotStarted, so it MUST start the stream into Running
                // and drive its scheduler loop cleanly.
                await WaitFor(() => stream.State == StreamStateValue.Running);
                Assert.Equal(StreamStateValue.Running, stream.State);
                var ticks = scheduler.TicksForTests;
                await scheduler.Schedule("probe", "probe", TimeSpan.FromMilliseconds(20));
                try
                {
                    var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                    while (scheduler.TicksForTests < ticks + 3 && DateTime.UtcNow < deadline)
                    {
                        await Task.Delay(10);
                    }
                    Assert.True(scheduler.TicksForTests >= ticks + 3, "The stream runs but no loop ticks its scheduler, its triggers never fire again.");
                    Assert.False(second.IsCompleted);
                }
                finally
                {
                    await scheduler.RemoveSchedule("probe", "probe");
                }
            }
            finally
            {
                monitor.Gate.Set();
                FailureStreamState.RecoveryRestartDelay = previousRestartDelay;
                await stream.DisposeAsync();
            }
            await first.WaitAsync(TimeSpan.FromSeconds(30));
            if (second != null)
            {
                await second.WaitAsync(TimeSpan.FromSeconds(30));
            }
        }
    }
}
