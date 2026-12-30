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
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Engine.Distributed;
using FlowtideDotNet.Substrait.Sql;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;

namespace FlowtideDotNet.AcceptanceTests.Distributed
{
    /// <summary>
    /// A request the running checkpoint already covers starts no extra one, while post-barrier
    /// rows and watermarks still commit in the next checkpoint.
    /// </summary>
    [Collection("StreamContext test hooks")]
    public class CoveredCheckpointRequestTests : IAsyncLifetime
    {
        // One way, sub1 never hears of an extra checkpoint in sub2.
        private const string OneWaySql = @"
            SUBSTREAM sub1;

            CREATE VIEW read_users WITH (DISTRIBUTED = true, SCATTER_BY = userkey, PARTITION_COUNT = 2) AS
            SELECT userkey FROM users;

            INSERT INTO output SELECT userkey FROM read_users WITH (PARTITION_ID = 0);

            SUBSTREAM sub2;

            INSERT INTO output SELECT userkey FROM read_users WITH (PARTITION_ID = 1);
            ";

        // Two independent views from sub1 into sub2, creating two SubstreamReadOperator instances in sub2.
        private const string MultiReaderOneWaySql = @"
            SUBSTREAM sub1;

            CREATE VIEW read_users WITH (DISTRIBUTED = true, SCATTER_BY = userkey, PARTITION_COUNT = 2) AS
            SELECT userkey FROM users;

            CREATE VIEW read_orders WITH (DISTRIBUTED = true, SCATTER_BY = userkey, PARTITION_COUNT = 2) AS
            SELECT userkey FROM orders;

            INSERT INTO output
            SELECT userkey FROM read_users WITH (PARTITION_ID = 0)
            UNION ALL
            SELECT userkey FROM read_orders WITH (PARTITION_ID = 0);

            SUBSTREAM sub2;

            INSERT INTO output
            SELECT userkey FROM read_users WITH (PARTITION_ID = 1)
            UNION ALL
            SELECT userkey FROM read_orders WITH (PARTITION_ID = 1);
            ";

        private const string CycleStarted = "Starting checkpoint for stream";
        private const string CycleReachedReader = "stored local checkpoint";
        private const string BarrierRequestsCycle = "schedules own checkpoint: True";

        private readonly MockDatabase _db = new MockDatabase();
        private readonly DatasetGenerator _generator;
        private readonly ConcurrentDictionary<string, EventBatchData> _latestData = new ConcurrentDictionary<string, EventBatchData>();
        private readonly Dictionary<string, RingBufferLoggerProvider> _logs = new Dictionary<string, RingBufferLoggerProvider>()
        {
            { "sub1", new RingBufferLoggerProvider() },
            { "sub2", new RingBufferLoggerProvider() }
        };
        private DistributedFlowtideStream? _stream;

        public CoveredCheckpointRequestTests()
        {
            FastEngineTimings.Apply();
            _generator = new DatasetGenerator(_db);
        }

        public Task InitializeAsync()
        {
            return Task.CompletedTask;
        }

        public async Task DisposeAsync()
        {
            if (_stream != null)
            {
                await _stream.DisposeAsync();
            }
        }

        [Fact]
        public async Task RowsAheadOfThePairingBarrierRequestNoExtraCheckpoint()
        {
            var stream = await StartSettled("covered_rows");
            var sub1Before = Count("sub1", CycleStarted);
            var sub2Before = Count("sub2", CycleStarted);
            var sub1VersionBefore = GetLastCompletedVersion(stream, "sub1");
            var sub2VersionBefore = GetLastCompletedVersion(stream, "sub2");

            var readerBefore = Count("sub2", CycleReachedReader);
            stream.Substreams["sub2"].TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
            await WaitUntil(() => Count("sub2", CycleReachedReader) > readerBefore, "sub2's checkpoint to wait for the barrier");
            _generator.Generate(50);
            await WaitUntil(AllUsersArrived, "the new rows in the sinks");

            await AssertExactSingleCheckpointDelta(stream, sub1Before, sub2Before, sub1VersionBefore, sub2VersionBefore);
        }

        [Fact]
        public async Task BarrierArrivingAsACheckpointStartsRequestsNoExtraCheckpoint()
        {
            var stream = await StartSettled("covered_barrier");
            var sub1Before = Count("sub1", CycleStarted);
            var sub2Before = Count("sub2", CycleStarted);
            var sub1VersionBefore = GetLastCompletedVersion(stream, "sub1");
            var sub2VersionBefore = GetLastCompletedVersion(stream, "sub2");

            using var started = new ManualResetEventSlim();
            var armed = 1;
            var heldUntilStarted = false;
            try
            {
                _logs["sub2"].OnLine = line =>
                {
                    if (line.Contains(CycleReachedReader, StringComparison.Ordinal))
                    {
                        started.Set();
                    }
                    else if (line.Contains(BarrierRequestsCycle, StringComparison.Ordinal) && Interlocked.Exchange(ref armed, 0) == 1)
                    {
                        // Logged between the reader's decision and its request.
                        stream.Substreams["sub2"].TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
                        Volatile.Write(ref heldUntilStarted, started.Wait(TimeSpan.FromSeconds(30)));
                    }
                };
                stream.Substreams["sub1"].TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
                await WaitUntil(() => Volatile.Read(ref armed) == 0, "sub1's barrier to reach sub2");

                await AssertExactSingleCheckpointDelta(stream, sub1Before, sub2Before, sub1VersionBefore, sub2VersionBefore);
                Assert.True(Volatile.Read(ref heldUntilStarted), "sub2's checkpoint never started while its reader was held.");
            }
            finally
            {
                _logs["sub2"].OnLine = null;
                started.Set();
            }
        }

        [Fact]
        public async Task PostBarrierRowsAndWatermarkWhileCycleRunningCommitInNextCheckpoint()
        {
            var testName = "covered_post_barrier";
            var stream = await StartSettled(testName);
            var sub2Context = GetContext(stream.Substreams["sub2"]);
            var versionBefore = GetLastCompletedVersion(stream, "sub2");
            var expectedFirstCycleVersion = versionBefore + 1;

            var commitHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseCommit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var heldOnce = 0;

            StreamContext.CheckpointCommitHookForTests = async (streamName, lastVersion) =>
            {
                // Hold sub2's first cycle after its reader forwarded barrier V and resumed fetch,
                // while checkpointTask is still active and _runningCheckpointVersion == V.
                // CheckpointCommitHookForTests fires before CheckpointAsync, so lastVersion is still versionBefore.
                if (string.Equals(streamName, sub2Context.streamName, StringComparison.Ordinal) &&
                    lastVersion == versionBefore &&
                    Interlocked.CompareExchange(ref heldOnce, 1, 0) == 0)
                {
                    commitHeld.TrySetResult();
                    await releaseCommit.Task;
                }
            };
            try
            {
                // Start cycle V via sub1 so sub2 pairs and forwards barrier V, then pauses in commit.
                stream.Substreams["sub1"].TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
                await commitHeld.Task.WaitAsync(TimeSpan.FromSeconds(30));

                // Push new rows (and watermarks) behind barrier V while cycle V is still running in sub2.
                _generator.Generate(25);

                // Post-barrier forwards must queue version V + 1 while V is still running (never dropped).
                await WaitUntil(() =>
                {
                    lock (sub2Context._checkpointLock)
                    {
                        return sub2Context.inQueueCheckpoint.HasValue &&
                               sub2Context._queuedSchedule.RequiredVersion == expectedFirstCycleVersion + 1;
                    }
                }, "sub2 to queue checkpoint V+1 for post-barrier rows while V is still running");

                // Release cycle V; V+1 must commit automatically with no external trigger and publish all rows.
                releaseCommit.TrySetResult();
                await WaitUntil(AllUsersArrived, "post-barrier rows to be committed and published to the sinks");
                await CheckpointSettle.WaitForCheckpointsToSettle(stream.Substreams.Values);

                Assert.Equal(expectedFirstCycleVersion + 1, GetLastCompletedVersion(stream, "sub1"));
                Assert.Equal(expectedFirstCycleVersion + 1, GetLastCompletedVersion(stream, "sub2"));
            }
            finally
            {
                releaseCommit.TrySetResult();
                StreamContext.CheckpointCommitHookForTests = null;
            }
        }

        [Fact]
        public async Task CoveredRequestAfterFailoverRestoreRequestsNoExtraCheckpoint()
        {
            var stream = await StartSettled("covered_after_restore");
            var versionBeforeFailure = GetLastCompletedVersion(stream, "sub2");
            Assert.True(versionBeforeFailure > 0, "Expected nonzero committed version before failover.");

            // Trigger an in-process failover and wait for both substreams to recover and settle.
            var sub2Context = GetContext(stream.Substreams["sub2"]);
            await sub2Context.OnFailure(new InvalidOperationException("injected failover for coverage test"));
            await WaitUntil(() => stream.Substreams["sub1"].State == StreamStateValue.Running &&
                                  stream.Substreams["sub2"].State == StreamStateValue.Running,
                "both substreams to return to Running after failover");
            await CheckpointSettle.WaitForCheckpointsToSettle(stream.Substreams.Values);
            Assert.Equal(versionBeforeFailure, GetLastCompletedVersion(stream, "sub2"));

            var sub1Before = Count("sub1", CycleStarted);
            var sub2Before = Count("sub2", CycleStarted);
            var sub1VersionBefore = GetLastCompletedVersion(stream, "sub1");
            var sub2VersionBefore = GetLastCompletedVersion(stream, "sub2");
            var readerBefore = Count("sub2", CycleReachedReader);

            stream.Substreams["sub2"].TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
            await WaitUntil(() => Count("sub2", CycleReachedReader) > readerBefore, "sub2's post-restore checkpoint to wait for the barrier");
            _generator.Generate(40);
            await WaitUntil(AllUsersArrived, "post-restore rows in the sinks");

            await AssertExactSingleCheckpointDelta(stream, sub1Before, sub2Before, sub1VersionBefore, sub2VersionBefore);
        }

        [Fact]
        public async Task MultiReaderSubstreamRequestsNoExtraCheckpoint()
        {
            var stream = await StartSettled("covered_multi_reader", MultiReaderOneWaySql, AllUsersAndOrdersArrived);
            var sub1Before = Count("sub1", CycleStarted);
            var sub2Before = Count("sub2", CycleStarted);
            var sub1VersionBefore = GetLastCompletedVersion(stream, "sub1");
            var sub2VersionBefore = GetLastCompletedVersion(stream, "sub2");
            var readerBefore = Count("sub2", CycleReachedReader);

            stream.Substreams["sub2"].TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
            // Both SubstreamReadOperators in sub2 store the local checkpoint before sub1 sends rows/barriers.
            await WaitUntil(() => Count("sub2", CycleReachedReader) >= readerBefore + 2, "both readers in sub2 to store the local checkpoint");
            _generator.Generate(30);
            await WaitUntil(AllUsersAndOrdersArrived, "all rows from both views in the sinks");

            await AssertExactSingleCheckpointDelta(stream, sub1Before, sub2Before, sub1VersionBefore, sub2VersionBefore);
        }

        private async Task<DistributedFlowtideStream> StartSettled(string testName, string sql = OneWaySql, Func<bool>? initialArrival = null)
        {
            _generator.Generate(100);
            _stream = new DistributedStreamBuilder(testName)
                .AddPlan(() =>
                {
                    var sqlPlanBuilder = new SqlPlanBuilder();
                    sqlPlanBuilder.AddTableProvider(new DatasetTableProvider(_db));
                    sqlPlanBuilder.Sql(sql);
                    return sqlPlanBuilder.GetPlan();
                }, optimize: false)
                .WithStateOptionsFactory((_, substreamName) => DistributedStreamE2ETests.CreateStateOptions(testName, substreamName))
                .ConfigureSubstream((substreamName, substreamBuilder) =>
                {
                    substreamBuilder.WithSuiteLateMaterialization();
                    var connectorManager = new ConnectorManager();
                    connectorManager.AddSource(new MockSourceFactory("*", _db, false));
                    connectorManager.AddSink(new MockSinkFactory("*", data => _latestData[substreamName] = data, 0, _ => { }));
                    substreamBuilder.AddConnectorManager(connectorManager);
                    substreamBuilder.WithLoggerFactory(LoggerFactory.Create(b =>
                    {
                        b.SetMinimumLevel(LogLevel.Debug);
                        b.AddProvider(_logs[substreamName]);
                    }));
                })
                .Build();
            await _stream.StartAsync();
            await WaitUntil(initialArrival ?? AllUsersArrived, "the initial data in the sinks");
            await CheckpointSettle.WaitForCheckpointsToSettle(_stream.Substreams.Values);
            return _stream;
        }

        private async Task AssertExactSingleCheckpointDelta(
            DistributedFlowtideStream stream,
            int sub1Before,
            int sub2Before,
            long sub1VersionBefore,
            long sub2VersionBefore)
        {
            await CheckpointSettle.WaitForCheckpointsToSettle(stream.Substreams.Values);
            Assert.Equal(sub1Before + 1, Count("sub1", CycleStarted));
            Assert.Equal(sub2Before + 1, Count("sub2", CycleStarted));
            Assert.Equal(sub1VersionBefore + 1, GetLastCompletedVersion(stream, "sub1"));
            Assert.Equal(sub2VersionBefore + 1, GetLastCompletedVersion(stream, "sub2"));

            var sub2Context = GetContext(stream.Substreams["sub2"]);
            lock (sub2Context._checkpointLock)
            {
                Assert.Null(sub2Context.inQueueCheckpoint);
                Assert.Null(sub2Context._scheduleCheckpointTask);
            }
        }

        private static StreamContext GetContext(FlowtideDotNet.Base.Engine.DataflowStream stream)
        {
            return (StreamContext)typeof(FlowtideDotNet.Base.Engine.DataflowStream)
                .GetField("streamContext", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(stream)!;
        }

        private static long GetLastCompletedVersion(DistributedFlowtideStream stream, string substream)
        {
            return GetContext(stream.Substreams[substream])._stateManager.LastCompletedCheckpointVersion;
        }

        private int Count(string substream, string text)
        {
            return _logs[substream].LinesContaining(text).Count;
        }

        private bool AllUsersArrived()
        {
            try
            {
                return _latestData.Values.Sum(data => data.Count) == _generator.Users.Count;
            }
            catch (Exception e) when (e is NullReferenceException || e is ObjectDisposedException)
            {
                // The sink replaced the batch while it was read.
                return false;
            }
        }

        private bool AllUsersAndOrdersArrived()
        {
            try
            {
                return _latestData.Values.Sum(data => data.Count) == _generator.Users.Count + _generator.Orders.Count;
            }
            catch (Exception e) when (e is NullReferenceException || e is ObjectDisposedException)
            {
                // The sink replaced the batch while it was read.
                return false;
            }
        }

        private static async Task WaitUntil(Func<bool> condition, string what)
        {
            var stopwatch = Stopwatch.StartNew();
            while (!condition())
            {
                Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(60), $"Timed out waiting for {what}.");
                await Task.Delay(20);
            }
        }
    }
}
