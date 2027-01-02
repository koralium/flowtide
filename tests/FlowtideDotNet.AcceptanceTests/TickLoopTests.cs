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
using FlowtideDotNet.AcceptanceTests.Internal;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.Distributed;
using FlowtideDotNet.Core.Sinks;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Sql;

namespace FlowtideDotNet.AcceptanceTests
{
    /// <summary>
    /// The loops that tick a scheduler park indefinitely while idle and wake immediately for triggers.
    /// </summary>
    public class TickLoopTests
    {
        private static Plan CreatePlan(string sql)
        {
            var builder = new SqlPlanBuilder();
            builder.Sql(sql);
            return builder.GetPlan();
        }

        private static ConnectorManager CreateConnectors()
        {
            var connectors = new ConnectorManager();
            connectors.AddBlackholeSink("*");
            return connectors;
        }

        private static async Task WaitUntilRunning(params Base.Engine.DataflowStream[] streams)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            while (streams.Any(x => x.State != StreamStateValue.Running))
            {
                await Task.Delay(10, timeout.Token);
            }
        }

        [Fact]
        public async Task SingleStreamLoopSleepsUntilTriggers()
        {
            var stream = new FlowtideBuilder("tick_loop_single")
                .AddPlan(CreatePlan("INSERT INTO out1 SELECT * FROM (VALUES (1), (2));"))
                .AddConnectorManager(CreateConnectors())
                .WithStateOptions(DistributedStreamE2ETests.CreateStateOptions("tick_loop_single", "stream"))
                .Build();
            var run = stream.RunAsync();
            try
            {
                await WaitUntilRunning(stream);

                await TickLoopProbe.AssertSleepsUntilTriggers((DefaultStreamScheduler)stream.Scheduler);
            }
            finally
            {
                await stream.DisposeAsync();
            }
            await run.WaitAsync(TimeSpan.FromSeconds(30));
        }

        /// <summary>
        /// The old loop must end promptly on stop and not run beside the restarted loop.
        /// </summary>
        [Fact]
        public async Task LoopEndsWhenStreamIsRestartedQuickly()
        {
            var stream = new FlowtideBuilder("tick_loop_restart")
                .AddPlan(CreatePlan("INSERT INTO out1 SELECT * FROM (VALUES (1), (2));"))
                .AddConnectorManager(CreateConnectors())
                .WithStateOptions(DistributedStreamE2ETests.CreateStateOptions("tick_loop_restart", "stream"))
                .Build();
            var scheduler = (DefaultStreamScheduler)stream.Scheduler;
            var first = stream.RunAsync();
            Task second;
            try
            {
                await WaitUntilRunning(stream);
                await stream.StopAsync();
                second = stream.RunAsync();
                await WaitUntilRunning(stream);

                await first.WaitAsync(TimeSpan.FromSeconds(30));

                // The new loop parks with zero ticks while idle and wakes immediately when a trigger is scheduled.
                var ticksBefore = scheduler.TicksForTests;
                await scheduler.Schedule("probe", "probe", TimeSpan.FromMilliseconds(20));
                try
                {
                    using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
                    while (scheduler.TicksForTests < ticksBefore + 3)
                    {
                        await Task.Delay(10, timeout.Token);
                    }
                }
                finally
                {
                    await scheduler.RemoveSchedule("probe", "probe");
                }
                Assert.False(second.IsCompleted);
            }
            finally
            {
                await stream.DisposeAsync();
            }
            await second.WaitAsync(TimeSpan.FromSeconds(30));
        }

        [Fact]
        public async Task DistributedLoopSleepsUntilTriggers()
        {
            await using var stream = new DistributedStreamBuilder("tick_loop_distributed")
                .AddPlan(() => CreatePlan(@"
                    SUBSTREAM sub1;
                    INSERT INTO out1 SELECT * FROM (VALUES (1), (2));
                    SUBSTREAM sub2;
                    INSERT INTO out2 SELECT * FROM (VALUES (3), (4));"))
                .WithStateOptionsFactory((_, substream) => DistributedStreamE2ETests.CreateStateOptions("tick_loop_distributed", substream))
                .ConfigureSubstream((_, builder) => builder.AddConnectorManager(CreateConnectors()))
                .Build();
            await stream.StartAsync();
            await WaitUntilRunning(stream.Substreams.Values.ToArray());

            // Both substreams run independent event-driven loops.
            foreach (var substream in stream.Substreams.Values)
            {
                await TickLoopProbe.AssertSleepsUntilTriggers((DefaultStreamScheduler)substream.Scheduler);
            }
        }

        private sealed class BlockingTriggerCaller(TaskCompletionSource entered, TaskCompletionSource release) : IStreamTriggerCaller
        {
            public Task CallTrigger(string triggerName, object? state) => Task.CompletedTask;
            public Task CallTrigger(string operatorName, string triggerName, object? state)
            {
                entered.TrySetResult();
                return release.Task;
            }
        }

        [Fact]
        public async Task DistributedLoopDoesNotSpinOrStallOtherSubstreamsWhileOneIsParked()
        {
            await using var stream = new DistributedStreamBuilder("tick_loop_distributed_parked")
                .AddPlan(() => CreatePlan(@"
                    SUBSTREAM sub1;
                    INSERT INTO out1 SELECT * FROM (VALUES (1), (2));
                    SUBSTREAM sub2;
                    INSERT INTO out2 SELECT * FROM (VALUES (3), (4));"))
                .WithStateOptionsFactory((_, substream) => DistributedStreamE2ETests.CreateStateOptions("tick_loop_distributed_parked", substream))
                .ConfigureSubstream((_, builder) => builder.AddConnectorManager(CreateConnectors()))
                .Build();
            await stream.StartAsync();
            await WaitUntilRunning(stream.Substreams.Values.ToArray());

            var sub1Scheduler = (DefaultStreamScheduler)stream.Substreams["sub1"].Scheduler;
            var sub2Scheduler = (DefaultStreamScheduler)stream.Substreams["sub2"].Scheduler;

            var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            sub1Scheduler.Initialize(new BlockingTriggerCaller(parked, release));

            try
            {
                await sub1Scheduler.Schedule("slow", "source", TimeSpan.FromMilliseconds(20));
                await parked.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Wait past sub1's re-enqueued 20 ms due time while sub1 remains parked in flight.
                await Task.Delay(100);

                // sub2 has no triggers: its independent event-driven loop stays parked with 0 ticks,
                // and still fires its own triggers immediately if scheduled while sub1 stays parked.
                var ticksBefore = sub2Scheduler.TicksForTests;
                await Task.Delay(500);
                Assert.Equal(ticksBefore, sub2Scheduler.TicksForTests);

                await TickLoopProbe.AssertSleepsUntilTriggers(sub2Scheduler);
            }
            finally
            {
                await sub1Scheduler.RemoveSchedule("slow", "source");
                release.TrySetResult();
            }
        }

        private sealed class ExternalCustomScheduler : IStreamScheduler
        {
            public void Initialize(IStreamTriggerCaller streamTriggerCaller) { }
            public Task RemoveSchedule(string triggerName, string operatorName) => Task.CompletedTask;
            public Task Schedule(string triggerName, string operatorName, TimeSpan interval) => Task.CompletedTask;
        }

        [Fact]
        public async Task DistributedStreamWithCustomSchedulerStartsNoTickLoopAndRejectsStartAfterDispose()
        {
            var stream = new DistributedStreamBuilder("tick_loop_custom_scheduler")
                .AddPlan(() => CreatePlan(@"
                    SUBSTREAM sub1;
                    INSERT INTO out1 SELECT * FROM (VALUES (1), (2));"))
                .WithStateOptionsFactory((_, substream) => DistributedStreamE2ETests.CreateStateOptions("tick_loop_custom_scheduler", substream))
                .ConfigureSubstream((_, builder) =>
                {
                    builder.AddConnectorManager(CreateConnectors());
                    builder.WithScheduler(new ExternalCustomScheduler());
                })
                .Build();

            await stream.StartAsync();
            await WaitUntilRunning(stream.Substreams.Values.ToArray());
            Assert.False(stream.IsTickLoopRunning);

            await stream.DisposeAsync();
            await Assert.ThrowsAsync<ObjectDisposedException>(() => stream.StartAsync());
        }

        [Fact]
        public async Task DistributedStreamStartAfterDeleteDoesNotArmTickLoops()
        {
            await using var stream = new DistributedStreamBuilder("tick_loop_after_delete")
                .AddPlan(() => CreatePlan(@"
                    SUBSTREAM sub1;
                    INSERT INTO out1 SELECT * FROM (VALUES (1), (2));"))
                .WithStateOptionsFactory((_, substream) => DistributedStreamE2ETests.CreateStateOptions("tick_loop_after_delete", substream))
                .ConfigureSubstream((_, builder) => builder.AddConnectorManager(CreateConnectors()))
                .Build();

            await stream.StartAsync();
            await WaitUntilRunning(stream.Substreams.Values.ToArray());

            await stream.DeleteAsync();
            Assert.False(stream.IsTickLoopRunning);

            // Calling StartAsync on a permanently Deleted distributed stream must not arm live tick loops.
            await stream.StartAsync();
            Assert.False(stream.IsTickLoopRunning);
        }
    }
}
