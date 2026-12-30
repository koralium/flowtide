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
    /// The loops that tick a scheduler sleep until a trigger is due.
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
        /// The old loop must not run on beside the new one.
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

                // The new loop still ticks.
                var ticks = scheduler.TicksForTests;
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                while (scheduler.TicksForTests < ticks + 3)
                {
                    await Task.Delay(10, timeout.Token);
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

            // Both, the loop must follow the earliest trigger of all substreams.
            foreach (var substream in stream.Substreams.Values)
            {
                await TickLoopProbe.AssertSleepsUntilTriggers((DefaultStreamScheduler)substream.Scheduler);
            }
        }
    }
}
