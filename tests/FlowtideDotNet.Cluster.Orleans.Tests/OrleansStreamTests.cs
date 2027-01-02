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

using FlowtideDotNet.AcceptanceTests.Internal;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.DistributedMode;
using FlowtideDotNet.Cluster.Orleans.Interfaces;
using FlowtideDotNet.Cluster.Orleans.Messages;
using FlowtideDotNet.Substrait.Sql;

namespace FlowtideDotNet.Cluster.Orleans.Tests
{
    /// <summary>
    /// End to end tests that run distributed streams as Orleans grains through the test
    /// cluster, the substreams exchange data with grain calls.
    /// </summary>
    public class OrleansStreamTests : IClassFixture<OrleansClusterFixture>
    {
        private readonly OrleansClusterFixture _fixture;

        public OrleansStreamTests(OrleansClusterFixture fixture)
        {
            _fixture = fixture;
        }

        private static string JoinSql(string prefix)
        {
            return $@"
            CREATE TABLE {prefix}_left (val any);
            CREATE TABLE {prefix}_right (val any);

            INSERT INTO {prefix}_out
            SELECT l.val FROM {prefix}_left l
            INNER JOIN {prefix}_right r ON l.val = r.val;
            ";
        }

        private static async Task WaitForResult(string sink, List<long> expected, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow.Add(timeout);
            List<long>? result = null;
            while (DateTime.UtcNow < deadline)
            {
                result = TestTableStore.GetResult(sink);
                if (result != null && result.SequenceEqual(expected))
                {
                    return;
                }
                await Task.Delay(100);
            }
            // Load dependent, the dump shows the run that failed.
            var dump = SharedRingBufferLogger.Dump($"result_timeout_{sink}_{DateTime.UtcNow:HHmmss}.log");
            Assert.Fail($"Sink {sink} did not produce the expected result, expected [{string.Join(",", expected)}], got [{string.Join(",", result ?? new List<long>())}]. Log dump: {dump}");
        }

        /// <summary>
        /// A normal join query split automatically into two substreams runs as grains,
        /// produces the correct result including data added after the start, and stops
        /// gracefully through the stream grain.
        /// </summary>
        [Fact]
        public async Task AutoDistributedStreamProducesResultsAndStops()
        {
            var sql = JoinSql("s1");
            TestTableStore.AddRows("s1_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("s1_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_test_1");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            var expected = Enumerable.Range(0, 50).Select(x => (long)x).ToList();
            await WaitForResult("s1_out", expected, TimeSpan.FromSeconds(60));

            // Data added while the stream is running must flow through the substreams
            TestTableStore.AddRows("s1_right", Enumerable.Range(50, 25).Select(x => (long)x));
            expected = Enumerable.Range(0, 75).Select(x => (long)x).ToList();
            await WaitForResult("s1_out", expected, TimeSpan.FromSeconds(60));

            // The coordinated stop drains the substreams and completes
            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping the stream through the stream grain timed out");
            await stopTask;
        }

        /// <summary>
        /// A filter pushed into a read applies on substreams.
        /// </summary>
        [Fact]
        public async Task FilterOnAReadAppliesOnTheSubstreams()
        {
            var sql = @"
            CREATE TABLE filter_left (val any);
            CREATE TABLE filter_right (val any);

            INSERT INTO filter_out
            SELECT l.val FROM filter_left l
            INNER JOIN filter_right r ON l.val = r.val
            WHERE l.val < 10;
            ";
            TestTableStore.AddRows("filter_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("filter_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_test_filter");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            var expected = Enumerable.Range(0, 10).Select(x => (long)x).ToList();
            await WaitForResult("filter_out", expected, TimeSpan.FromSeconds(60));

            await streamGrain.StopStreamAsync();
        }

        [Fact]
        public async Task GrainLoopSleepsUntilTriggers()
        {
            const string name = "orleans_test_tick_loop";
            var scheduler = new FlowtideDotNet.Base.Engine.DefaultStreamScheduler();
            OrleansClusterFixtureBase.RegisterTestScheduler(name, scheduler);
            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>(name);
            try
            {
                // VALUES source registers no recurring trigger so the grain stream is genuinely idle.
                // Injecting the scheduler via ConfigureBuilder also verifies SubStreamGrain drives the
                // final built scheduler rather than an overwritten pre-hook instance.
                await streamGrain.StartStreamAsync(new StartStreamRequest(@"
                    INSERT INTO tick_loop_out SELECT * FROM (VALUES (1), (2));", substreamCount: 1));
                try
                {
                    var deadline = DateTime.UtcNow.AddSeconds(60);
                    while (true)
                    {
                        var status = await streamGrain.GetStatusAsync();
                        if (status.IsStarted && status.Substreams.Count == 1 &&
                            status.Substreams[0].State == FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                        {
                            break;
                        }
                        Assert.True(DateTime.UtcNow < deadline, "Substream grain did not reach Running.");
                        await Task.Delay(50);
                    }

                    await TickLoopProbe.AssertSleepsUntilTriggers(scheduler);
                }
                finally
                {
                    await streamGrain.StopStreamAsync();
                }

                // After StopStreamAsync, the grain's tick loop must be cancelled and must not tick again.
                var ticksAfterStop = scheduler.TicksForTests;
                await scheduler.Schedule("post_stop", "probe", TimeSpan.FromMilliseconds(20));
                try
                {
                    await Task.Delay(150);
                    Assert.Equal(ticksAfterStop, scheduler.TicksForTests);
                }
                finally
                {
                    await scheduler.RemoveSchedule("post_stop", "probe");
                }
            }
            finally
            {
                OrleansClusterFixtureBase.UnregisterTestScheduler(name);
            }
        }

        private sealed class SecondCallGatedPauseMonitor : Microsoft.Extensions.Options.IOptionsMonitor<FlowtideDotNet.Base.FlowtidePauseOptions>, IDisposable
        {
            private readonly FlowtideDotNet.Base.FlowtidePauseOptions _options = new();
            private int _calls;
            public readonly ManualResetEventSlim Gate = new(false);
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public FlowtideDotNet.Base.FlowtidePauseOptions CurrentValue
            {
                get
                {
                    // Call 1 is StreamContext ctor during Build(); call 2 is StreamContext.StartAsync() inside SubStreamGrain's Task.Run.
                    if (Interlocked.Increment(ref _calls) == 2)
                    {
                        Entered.TrySetResult();
                        Gate.Wait(TimeSpan.FromSeconds(30));
                    }
                    return _options;
                }
            }

            public FlowtideDotNet.Base.FlowtidePauseOptions Get(string? name) => _options;
            public IDisposable? OnChange(Action<FlowtideDotNet.Base.FlowtidePauseOptions, string?> listener) => null;
            public void Dispose() => Gate.Dispose();
        }

        private sealed class RunningStateListener : FlowtideDotNet.Base.Engine.IStreamStateChangeListener
        {
            public readonly TaskCompletionSource ReachedRunning = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public void OnStreamStateChange(FlowtideDotNet.Base.Engine.StreamStateChangeNotification notification)
            {
                if (notification.State == FlowtideDotNet.Base.Engine.StreamStateValue.Running)
                {
                    ReachedRunning.TrySetResult();
                }
            }
        }

        [Fact]
        public async Task RapidStopBeforeBackgroundStartDoesNotLeaveZombieRunningStream()
        {
            const string name = "orleans_test_zombie_start_race";
            using var monitor = new SecondCallGatedPauseMonitor();
            var listener = new RunningStateListener();
            OrleansClusterFixtureBase.RegisterTestBuilderCustomizer(name, builder =>
            {
                builder.WithPauseMonitor(monitor);
                builder.WithStateChangeListener(listener);
            });
            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>(name);
            Task? stopTask = null;
            try
            {
                await streamGrain.StartStreamAsync(new StartStreamRequest(@"
                    INSERT INTO zombie_race_out SELECT * FROM (VALUES (1), (2));", substreamCount: 1));

                await monitor.Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));

                stopTask = streamGrain.StopStreamAsync();
                // Allow a buggy stop that doesn't wait for the in-flight start to complete before releasing the gate,
                // while a fixed stop that disposes immediately completes right away.
                await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
                monitor.Gate.Set();
                await stopTask.WaitAsync(TimeSpan.FromSeconds(15));

                var zombieStarted = await Task.WhenAny(listener.ReachedRunning.Task, Task.Delay(TimeSpan.FromSeconds(2)))
                    == listener.ReachedRunning.Task;
                Assert.False(zombieStarted, "SubStreamGrain started an orphaned zombie Running stream after StopStreamAsync completed.");
            }
            finally
            {
                monitor.Gate.Set();
                if (stopTask != null)
                {
                    try { await stopTask.WaitAsync(TimeSpan.FromSeconds(15)); } catch { }
                }
                OrleansClusterFixtureBase.UnregisterTestBuilderCustomizer(name);
            }
        }

        [Fact]
        public async Task FailedDeleteStillCancelsTickLoop()
        {
            const string name = "orleans_test_failed_delete_cancels_loop";
            var scheduler = new FlowtideDotNet.Base.Engine.DefaultStreamScheduler();
            OrleansClusterFixtureBase.RegisterTestScheduler(name, scheduler);
            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>(name);
            try
            {
                await streamGrain.StartStreamAsync(new StartStreamRequest(@"
                    INSERT INTO poison_delete_loop_out SELECT * FROM (VALUES (1), (2));", substreamCount: 1));
                await WaitForResult("poison_delete_loop_out", new List<long> { 1, 2 }, TimeSpan.FromSeconds(30));

                // Sink name starting with poison_delete fails every DeletingStreamState attempt without mutating
                // process-global DeletingStreamState retry statics.
                await Assert.ThrowsAsync<InvalidOperationException>(() => streamGrain.DeleteStreamAsync().WaitAsync(TimeSpan.FromSeconds(45)));

                // Even though DeleteStreamAsync threw, SubStreamGrain.DeleteStreamCore must have cancelled the tick loop.
                var ticksAfterFailedDelete = scheduler.TicksForTests;
                await scheduler.Schedule("post_fail_delete", "probe", TimeSpan.FromMilliseconds(20));
                try
                {
                    await Task.Delay(150);
                    Assert.Equal(ticksAfterFailedDelete, scheduler.TicksForTests);
                }
                finally
                {
                    await scheduler.RemoveSchedule("post_fail_delete", "probe");
                }
            }
            finally
            {
                OrleansClusterFixtureBase.UnregisterTestScheduler(name);
            }
        }

        private async Task StartAndExpect(string name, string sql, List<long> expected)
        {
            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>($"orleans_test_{name}");
            try
            {
                await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));
                await WaitForResult($"{name}_out", expected, TimeSpan.FromSeconds(60));
            }
            finally
            {
                await streamGrain.StopStreamAsync();
            }
        }

        /// <summary>
        /// A set operation keeps its kind on substreams.
        /// </summary>
        [Fact]
        public async Task ExceptAppliesOnTheSubstreams()
        {
            var sql = @"
            CREATE TABLE except_left (val any);
            CREATE TABLE except_right (val any);

            INSERT INTO except_out
            SELECT val FROM except_left
            EXCEPT DISTINCT
            SELECT val FROM except_right;
            ";
            TestTableStore.AddRows("except_left", Enumerable.Range(0, 20).Select(x => (long)x));
            TestTableStore.AddRows("except_left", Enumerable.Range(10, 10).Select(x => (long)x));
            TestTableStore.AddRows("except_right", Enumerable.Range(10, 20).Select(x => (long)x));

            await StartAndExpect("except", sql, Enumerable.Range(0, 10).Select(x => (long)x).ToList());
        }

        /// <summary>
        /// A table with a decimal column can be read on substreams.
        /// </summary>
        [Fact]
        public async Task DecimalColumnStartsOnTheSubstreams()
        {
            var sql = @"
            CREATE TABLE decimal_left (val decimal(10, 2));
            CREATE TABLE decimal_right (val decimal);

            INSERT INTO decimal_out
            SELECT l.val FROM decimal_left l
            INNER JOIN decimal_right r ON l.val = r.val;
            ";
            TestTableStore.AddRows("decimal_left", Enumerable.Range(0, 20).Select(x => (long)x));
            TestTableStore.AddRows("decimal_right", Enumerable.Range(0, 10).Select(x => (long)x));

            await StartAndExpect("decimal", sql, Enumerable.Range(0, 10).Select(x => (long)x).ToList());
        }

        /// <summary>
        /// A stream can be started from a user created plan instead of SQL text: the plan is
        /// serialized into the start request, prepared centrally by the stream grain
        /// (optimized and split into substreams), and the final distributed plan is sent to
        /// the substream grains. Without this, plans built through code rather than SQL
        /// cannot run on Orleans at all.
        /// </summary>
        [Fact]
        public async Task UserCreatedPlanStreamProducesResultsAndStops()
        {
            // A user created plan: built through the plan builder API, never passed as SQL
            // to the grains.
            var sqlBuilder = new SqlPlanBuilder();
            sqlBuilder.Sql(JoinSql("plan1"));
            var plan = sqlBuilder.GetPlan();

            TestTableStore.AddRows("plan1_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("plan1_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_plan_1");
            await streamGrain.StartStreamAsync(StartStreamRequest.FromPlan(plan, substreamCount: 2));

            var expected = Enumerable.Range(0, 50).Select(x => (long)x).ToList();
            await WaitForResult("plan1_out", expected, TimeSpan.FromSeconds(60));

            // Data added while the stream is running must flow through the substreams
            TestTableStore.AddRows("plan1_right", Enumerable.Range(50, 25).Select(x => (long)x));
            expected = Enumerable.Range(0, 75).Select(x => (long)x).ToList();
            await WaitForResult("plan1_out", expected, TimeSpan.FromSeconds(60));

            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping the stream started from a plan timed out");
            await stopTask;
        }

        /// <summary>
        /// A plan the user already optimized and distributed runs exactly as given when
        /// optimization is turned off: the grains must not re-run the optimizer or the
        /// distributor over it (the distributor throws on an already distributed plan).
        /// </summary>
        [Fact]
        public async Task PreDistributedUserPlanRunsAsGiven()
        {
            var sqlBuilder = new SqlPlanBuilder();
            sqlBuilder.Sql(JoinSql("plan2"));
            var plan = PlanOptimizer.Optimize(sqlBuilder.GetPlan(), new PlanOptimizerSettings()
            {
                Parallelization = 1,
                SimplifyProjection = true,
                DistributedPlanOptions = new DistributedPlanOptions() { SubstreamCount = 2 }
            });

            TestTableStore.AddRows("plan2_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("plan2_right", Enumerable.Range(0, 30).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_plan_2");
            await streamGrain.StartStreamAsync(StartStreamRequest.FromPlan(plan, optimizePlan: false));

            var expected = Enumerable.Range(0, 30).Select(x => (long)x).ToList();
            await WaitForResult("plan2_out", expected, TimeSpan.FromSeconds(60));

            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping the pre-distributed plan stream timed out");
            await stopTask;
        }

        /// <summary>
        /// Two different streams with two substreams each run in the same cluster without
        /// interfering, stopping one stream does not disturb the other.
        /// </summary>
        [Fact]
        public async Task TwoStreamsRunIndependently()
        {
            var sqlA = JoinSql("iso_a");
            var sqlB = JoinSql("iso_b");
            TestTableStore.AddRows("iso_a_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("iso_a_right", Enumerable.Range(0, 40).Select(x => (long)x));
            TestTableStore.AddRows("iso_b_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("iso_b_right", Enumerable.Range(0, 60).Select(x => (long)x));

            var streamA = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_iso_a");
            var streamB = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_iso_b");
            await streamA.StartStreamAsync(new StartStreamRequest(sqlA, substreamCount: 2));
            await streamB.StartStreamAsync(new StartStreamRequest(sqlB, substreamCount: 2));

            var expectedA = Enumerable.Range(0, 40).Select(x => (long)x).ToList();
            var expectedB = Enumerable.Range(0, 60).Select(x => (long)x).ToList();
            await WaitForResult("iso_a_out", expectedA, TimeSpan.FromSeconds(60));
            await WaitForResult("iso_b_out", expectedB, TimeSpan.FromSeconds(60));

            // Stop stream A, stream B must keep processing new data afterwards
            var stopTask = streamA.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping stream A timed out");
            await stopTask;

            TestTableStore.AddRows("iso_b_right", Enumerable.Range(60, 20).Select(x => (long)x));
            expectedB = Enumerable.Range(0, 80).Select(x => (long)x).ToList();
            await WaitForResult("iso_b_out", expectedB, TimeSpan.FromSeconds(60));

            // Stream A's result stays at its final state from before the stop
            var resultA = TestTableStore.GetResult("iso_a_out");
            Assert.NotNull(resultA);
            Assert.Equal(expectedA, resultA);
        }

        /// <summary>
        /// A stopped stream can be started again with the same SQL and produces complete
        /// results including data that arrived while it was stopped. The stop cleared the
        /// grain state, so this verifies the whole start-stop-start grain lifecycle and the
        /// substream initialize handshake on the second start.
        /// </summary>
        [Fact]
        public async Task StreamRestartsAndProducesCompleteResults()
        {
            var sql = JoinSql("restart");
            TestTableStore.AddRows("restart_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("restart_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_restart");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            var expected = Enumerable.Range(0, 50).Select(x => (long)x).ToList();
            await WaitForResult("restart_out", expected, TimeSpan.FromSeconds(60));

            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping the stream before the restart timed out");
            await stopTask;

            // Data arriving while the stream is stopped must show up after the restart
            TestTableStore.AddRows("restart_right", Enumerable.Range(50, 25).Select(x => (long)x));

            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            expected = Enumerable.Range(0, 75).Select(x => (long)x).ToList();
            await WaitForResult("restart_out", expected, TimeSpan.FromSeconds(60));

            // The restarted stream keeps processing live changes and stops cleanly again
            TestTableStore.AddRows("restart_right", Enumerable.Range(75, 25).Select(x => (long)x));
            expected = Enumerable.Range(0, 100).Select(x => (long)x).ToList();
            await WaitForResult("restart_out", expected, TimeSpan.FromSeconds(60));

            stopTask = streamGrain.StopStreamAsync();
            finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping the restarted stream timed out");
            await stopTask;
        }

        /// <summary>
        /// A stop through the stream grain lands while a substream grain is running a fail
        /// and recover in the background. The grain acknowledges the recovery request
        /// immediately and recovers asynchronously, so the coordinated stop races the whole
        /// recovery including the restart handshake between the grains. The stop must
        /// complete and a restart afterwards must produce complete results.
        /// </summary>
        [Fact]
        public async Task StopDuringGrainRecoveryCompletesAndRestarts()
        {
            var sql = JoinSql("stoprec");
            TestTableStore.AddRows("stoprec_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("stoprec_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_stoprec");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            var expected = Enumerable.Range(0, 50).Select(x => (long)x).ToList();
            await WaitForResult("stoprec_out", expected, TimeSpan.FromSeconds(60));

            // Force a recovery in one substream grain, the request is acknowledged
            // immediately and the recovery runs in the background on the grain. The epoch
            // models the failed peer's post-failure bump, above any announcement, so the
            // fetch epoch fence accepts the injected request.
            var substreamGrain = _fixture.Cluster.GrainFactory.GetGrain<ISubStreamGrain>(Internal.SubStreamGrainKey.Create("orleans_stoprec", "substream_0"));
            await substreamGrain.FailAndRecoverAsync(new FailAndRecoverRequest("substream_1", 0, Guid.NewGuid(), fetchEpoch: long.MaxValue));

            // Stop while the recovery runs.
            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(90)));
            Assert.True(finished == stopTask, "Stopping the stream during a grain recovery timed out");
            await stopTask;

            // Data added while stopped and a restart must produce the complete result.
            TestTableStore.AddRows("stoprec_right", Enumerable.Range(50, 25).Select(x => (long)x));
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            expected = Enumerable.Range(0, 75).Select(x => (long)x).ToList();
            await WaitForResult("stoprec_out", expected, TimeSpan.FromSeconds(60));

            var finalStop = streamGrain.StopStreamAsync();
            finished = await Task.WhenAny(finalStop, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == finalStop, "The final stop timed out");
            await finalStop;
        }

        /// <summary>
        /// A fail and recover request lands while the coordinated stop is already draining
        /// the substreams, the reverse ordering of StopDuringGrainRecoveryCompletesAndRestarts.
        /// The recovery interrupts the stop drain in one grain while the other grain waits
        /// for its stop barrier to be consumed. The stop must still complete and a restart
        /// must produce complete results.
        /// </summary>
        [Fact]
        public async Task RecoveryDuringCoordinatedStopStillStops()
        {
            var sql = JoinSql("recstop");
            TestTableStore.AddRows("recstop_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("recstop_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_recstop");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            var expected = Enumerable.Range(0, 50).Select(x => (long)x).ToList();
            await WaitForResult("recstop_out", expected, TimeSpan.FromSeconds(60));

            // Start the coordinated stop and inject a recovery while it drains. The epoch
            // is above any announcement so the fetch epoch fence accepts the injection.
            var stopTask = streamGrain.StopStreamAsync();
            await Task.Delay(50);
            var substreamGrain = _fixture.Cluster.GrainFactory.GetGrain<ISubStreamGrain>(Internal.SubStreamGrainKey.Create("orleans_recstop", "substream_0"));
            await substreamGrain.FailAndRecoverAsync(new FailAndRecoverRequest("substream_1", 0, Guid.NewGuid(), fetchEpoch: long.MaxValue));

            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(90)));
            Assert.True(finished == stopTask, "The coordinated stop did not complete after a recovery landed mid drain");
            await stopTask;

            // A restart with new data must produce the complete result
            TestTableStore.AddRows("recstop_right", Enumerable.Range(50, 25).Select(x => (long)x));
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            expected = Enumerable.Range(0, 75).Select(x => (long)x).ToList();
            await WaitForResult("recstop_out", expected, TimeSpan.FromSeconds(60));

            var finalStop = streamGrain.StopStreamAsync();
            finished = await Task.WhenAny(finalStop, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == finalStop, "The final stop timed out");
            await finalStop;
        }

        /// <summary>
        /// Stop takes no arguments, EVERY substream grain that was started must be stopped
        /// from the persisted started set alone. Missing one would orphan a running grain
        /// whose keep alive reminder restarts it forever with no remaining way to stop it.
        /// A restart with a different substream count must then come up cleanly.
        /// </summary>
        [Fact]
        public async Task StopFromPersistedStateStopsAllStartedGrains()
        {
            var sql = JoinSql("mismatch");
            TestTableStore.AddRows("mismatch_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("mismatch_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_mismatch");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            var expected = Enumerable.Range(0, 50).Select(x => (long)x).ToList();
            await WaitForResult("mismatch_out", expected, TimeSpan.FromSeconds(60));

            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping from the persisted started set timed out");
            await stopTask;

            // A restart with yet another count must come up cleanly, an orphaned running
            // grain from the first start would collide with the new topology.
            TestTableStore.AddRows("mismatch_right", Enumerable.Range(50, 25).Select(x => (long)x));
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 3));

            expected = Enumerable.Range(0, 75).Select(x => (long)x).ToList();
            await WaitForResult("mismatch_out", expected, TimeSpan.FromSeconds(90));

            var finalStop = streamGrain.StopStreamAsync();
            finished = await Task.WhenAny(finalStop, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == finalStop, "The final stop timed out");
            await finalStop;
        }

        /// <summary>
        /// Starting an already running stream with a different SQL text or substream count
        /// must throw. Silently accepting it would leave the existing substream grains
        /// running the old plan while substreams new in the request start the new one, a
        /// mixed topology. Starting with the identical request is an idempotent no-op, and
        /// after a stop a new plan starts normally.
        /// </summary>
        [Fact]
        public async Task StartWithChangedPlanWithoutStopThrows()
        {
            var sql = JoinSql("chg");
            TestTableStore.AddRows("chg_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("chg_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_changed_plan");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            var expected = Enumerable.Range(0, 50).Select(x => (long)x).ToList();
            await WaitForResult("chg_out", expected, TimeSpan.FromSeconds(60));

            // Different SQL text and different substream count are both rejected
            await Assert.ThrowsAsync<InvalidOperationException>(
                () => streamGrain.StartStreamAsync(new StartStreamRequest(JoinSql("chg2"), substreamCount: 2)));
            await Assert.ThrowsAsync<InvalidOperationException>(
                () => streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 3)));

            // The identical request is an idempotent no-op and the stream keeps running
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));
            TestTableStore.AddRows("chg_right", Enumerable.Range(50, 25).Select(x => (long)x));
            expected = Enumerable.Range(0, 75).Select(x => (long)x).ToList();
            await WaitForResult("chg_out", expected, TimeSpan.FromSeconds(60));

            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping the stream timed out");
            await stopTask;

            // After the stop a changed plan starts normally
            TestTableStore.AddRows("chg2_left", Enumerable.Range(0, 30).Select(x => (long)x));
            TestTableStore.AddRows("chg2_right", Enumerable.Range(0, 10).Select(x => (long)x));
            await streamGrain.StartStreamAsync(new StartStreamRequest(JoinSql("chg2"), substreamCount: 2));
            await WaitForResult("chg2_out", Enumerable.Range(0, 10).Select(x => (long)x).ToList(), TimeSpan.FromSeconds(60));

            var finalStop = streamGrain.StopStreamAsync();
            finished = await Task.WhenAny(finalStop, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == finalStop, "The final stop timed out");
            await finalStop;
        }

        /// <summary>
        /// The status call reports every started substream, their states become Running on
        /// a healthy stream, and a stopped stream reports not started with no substreams.
        /// This is the only way a caller can observe the stream actually running, the start
        /// call returns before the streams start in the background.
        /// </summary>
        /// <summary>
        /// Stop then start again immediately, landing on the same grain activations before
        /// they deactivate. The restarted stream must actually run, a stale teardown latch
        /// that silently refuses the start reports success while no stream processes data.
        /// </summary>
        [Fact]
        public async Task StopThenImmediateStartRunsTheStreamAgain()
        {
            var sql = JoinSql("restart2");
            TestTableStore.AddRows("restart2_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("restart2_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_restart2");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));
            await WaitForResult("restart2_out", Enumerable.Range(0, 50).Select(x => (long)x).ToList(), TimeSpan.FromSeconds(60));

            await streamGrain.StopStreamAsync();

            // No delay: the start lands on the same activations the stop ran on.
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            TestTableStore.AddRows("restart2_right", Enumerable.Range(50, 25).Select(x => (long)x));
            await WaitForResult("restart2_out", Enumerable.Range(0, 75).Select(x => (long)x).ToList(), TimeSpan.FromSeconds(60));
        }

        /// <summary>
        /// A fetch from a grain that has no stream, for example because its state was
        /// cleared by a stop while a peer still fetches, must be flagged so the fetcher
        /// escalates instead of treating it as a healthy empty poll and starving forever.
        /// </summary>
        [Fact]
        public async Task FetchFromGrainWithoutStreamSignalsRequestorUnknown()
        {
            var substreamGrain = _fixture.Cluster.GrainFactory.GetGrain<ISubStreamGrain>(Internal.SubStreamGrainKey.Create("orleans_fetch_unknown", "substream_0"));

            var response = await substreamGrain.FetchDataAsync(new FetchDataRequest("substream_1", new HashSet<int>() { 1 }, 10, 123));

            Assert.True(response.RequestorUnknown, "A fetch from a grain without a stream must be flagged, an unflagged empty response starves the fetcher silently");
        }

        [Fact]
        public async Task StatusReportsSubstreamsRunningAndStopped()
        {
            var sql = JoinSql("stat");
            TestTableStore.AddRows("stat_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("stat_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_status");

            // Before any start the stream reports not started
            var status = await streamGrain.GetStatusAsync();
            Assert.False(status.IsStarted);
            Assert.Empty(status.Substreams);

            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            // The substreams must become Running within the timeout
            var deadline = DateTime.UtcNow.AddSeconds(60);
            while (true)
            {
                status = await streamGrain.GetStatusAsync();
                Assert.True(status.IsStarted);
                Assert.Equal(2, status.Substreams.Count);
                Assert.All(status.Substreams, s => Assert.True(s.IsStarted));
                Assert.All(status.Substreams, s => Assert.Null(s.LastFailure));
                if (status.Substreams.All(s => s.State == FlowtideDotNet.Base.Engine.StreamStateValue.Running))
                {
                    break;
                }
                Assert.True(DateTime.UtcNow < deadline,
                    $"Substreams did not reach Running, states: [{string.Join(",", status.Substreams.Select(s => $"{s.SubstreamName}={s.State}"))}]");
                await Task.Delay(100);
            }
            Assert.Equal(
                new[] { "substream_0", "substream_1" },
                status.Substreams.Select(s => s.SubstreamName).OrderBy(x => x).ToArray());

            await WaitForResult("stat_out", Enumerable.Range(0, 50).Select(x => (long)x).ToList(), TimeSpan.FromSeconds(60));

            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping the stream timed out");
            await stopTask;

            status = await streamGrain.GetStatusAsync();
            Assert.False(status.IsStarted);
            Assert.Empty(status.Substreams);
        }

        /// <summary>
        /// Starting returns success before the streams start in the background, a stream
        /// that can never start, for example because a connector fails to initialize, must
        /// surface the failure through the status API since the start call cannot. The
        /// stream must also still stop cleanly.
        /// </summary>
        [Fact]
        public async Task BackgroundStartFailureSurfacesInStatus()
        {
            // Tables starting with poison fail source initialization, see TestConnectors.
            var sql = @"
            CREATE TABLE poison_left (val any);
            CREATE TABLE bsf_right (val any);

            INSERT INTO bsf_out
            SELECT l.val FROM poison_left l
            INNER JOIN bsf_right r ON l.val = r.val;
            ";

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_start_failure");
            // The start call itself succeeds, the streams fail in the background
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));

            var deadline = DateTime.UtcNow.AddSeconds(60);
            while (true)
            {
                var status = await streamGrain.GetStatusAsync();
                Assert.True(status.IsStarted);
                if (status.Substreams.Any(s => s.LastFailure != null && s.LastFailure.Contains("Poisoned")))
                {
                    break;
                }
                Assert.True(DateTime.UtcNow < deadline,
                    $"No substream reported the start failure, statuses: [{string.Join(",", status.Substreams.Select(s => $"{s.SubstreamName}={s.State} failure={s.LastFailure != null}"))}]");
                await Task.Delay(100);
            }

            // A stream whose substreams never started must still stop cleanly. The stop is
            // idempotent, so retry a timeout (a slow teardown under parallel load) within the deadline.
            var stopDeadline = DateTime.UtcNow.AddSeconds(60);
            while (true)
            {
                try
                {
                    await streamGrain.StopStreamAsync();
                    break;
                }
                catch (TimeoutException) when (DateTime.UtcNow < stopDeadline)
                {
                }
            }

            var stoppedStatus = await streamGrain.GetStatusAsync();
            Assert.False(stoppedStatus.IsStarted);
        }

        /// <summary>
        /// Deleting a stream stops all substreams, deletes their state, completes, and the
        /// stream reports not started afterwards. A fresh start with a different plan then
        /// works, which would be rejected if the delete had not cleared the stream record.
        /// </summary>
        [Fact]
        public async Task DeleteStreamRemovesStateAndAllowsFreshStart()
        {
            var sql = JoinSql("del");
            TestTableStore.AddRows("del_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("del_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_delete");
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));
            await WaitForResult("del_out", Enumerable.Range(0, 50).Select(x => (long)x).ToList(), TimeSpan.FromSeconds(60));

            var deleteTask = streamGrain.DeleteStreamAsync();
            var finished = await Task.WhenAny(deleteTask, Task.Delay(TimeSpan.FromSeconds(60)));
            if (finished != deleteTask)
            {
                var timeoutDump = SharedRingBufferLogger.Dump($"delete_timeout_{DateTime.UtcNow:HHmmss}.log");
                Assert.Fail($"Deleting the stream timed out. Log dump: {timeoutDump}");
            }
            try
            {
                await deleteTask;
            }
            catch (Exception e)
            {
                var failureDump = SharedRingBufferLogger.Dump($"delete_failure_{DateTime.UtcNow:HHmmss}.log");
                Assert.Fail($"Deleting the stream failed: {e}. Log dump: {failureDump}");
            }

            var status = await streamGrain.GetStatusAsync();
            Assert.False(status.IsStarted);
            Assert.Empty(status.Substreams);

            // A different plan starts fresh after the delete, proving the stream record and
            // the changed plan guard were cleared.
            TestTableStore.AddRows("del2_left", Enumerable.Range(0, 30).Select(x => (long)x));
            TestTableStore.AddRows("del2_right", Enumerable.Range(0, 10).Select(x => (long)x));
            await streamGrain.StartStreamAsync(new StartStreamRequest(JoinSql("del2"), substreamCount: 2));
            await WaitForResult("del2_out", Enumerable.Range(0, 10).Select(x => (long)x).ToList(), TimeSpan.FromSeconds(60));

            var stopTask = streamGrain.StopStreamAsync();
            finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping after the delete timed out");
            await stopTask;
        }

        /// <summary>
        /// Rapid start and stop cycles through the grains, the stop lands while the
        /// substream streams are still starting, which exercises the grain lifecycle,
        /// reminder registration and the tick loop teardown under repetition. Every stop
        /// must complete and the final cycle must produce correct results.
        /// </summary>
        [Fact]
        public async Task RapidGrainStartStopCyclesComplete()
        {
            var sql = JoinSql("cycle");
            TestTableStore.AddRows("cycle_left", Enumerable.Range(0, 100).Select(x => (long)x));
            TestTableStore.AddRows("cycle_right", Enumerable.Range(0, 50).Select(x => (long)x));

            var streamGrain = _fixture.Cluster.GrainFactory.GetGrain<IStreamGrain>("orleans_cycle");

            for (int cycle = 0; cycle < 3; cycle++)
            {
                await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));
                // Stop immediately, the substream streams are typically still starting.
                var cycleStop = streamGrain.StopStreamAsync();
                var cycleFinished = await Task.WhenAny(cycleStop, Task.Delay(TimeSpan.FromSeconds(60)));
                Assert.True(cycleFinished == cycleStop, $"Stopping the stream timed out in cycle {cycle}");
                await cycleStop;
            }

            // The final cycle runs to a full result and stops cleanly.
            await streamGrain.StartStreamAsync(new StartStreamRequest(sql, substreamCount: 2));
            var expected = Enumerable.Range(0, 50).Select(x => (long)x).ToList();
            await WaitForResult("cycle_out", expected, TimeSpan.FromSeconds(90));

            var stopTask = streamGrain.StopStreamAsync();
            var finished = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(60)));
            Assert.True(finished == stopTask, "Stopping the final cycle timed out");
            await stopTask;
        }
    }
}
