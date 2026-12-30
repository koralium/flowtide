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
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.Engine.Distributed;
using FlowtideDotNet.Substrait.Sql;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Diagnostics;

namespace FlowtideDotNet.AcceptanceTests.Distributed
{
    /// <summary>
    /// A request the running checkpoint already covers starts no extra one.
    /// </summary>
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

            var before = Count("sub2", CycleReachedReader);
            stream.Substreams["sub2"].TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
            await WaitUntil(() => Count("sub2", CycleReachedReader) > before, "sub2's checkpoint to wait for the barrier");
            _generator.Generate(50);
            await WaitUntil(AllRowsArrived, "the new rows in the sinks");

            await AssertSameCheckpointsTaken(stream);
        }

        [Fact]
        public async Task BarrierArrivingAsACheckpointStartsRequestsNoExtraCheckpoint()
        {
            var stream = await StartSettled("covered_barrier");

            using var started = new ManualResetEventSlim();
            var armed = 1;
            var heldUntilStarted = false;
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
                    heldUntilStarted = started.Wait(TimeSpan.FromSeconds(30));
                }
            };
            stream.Substreams["sub1"].TryScheduleCheckpoint(TimeSpan.FromMilliseconds(1));
            await WaitUntil(() => Volatile.Read(ref armed) == 0, "sub1's barrier to reach sub2");

            await AssertSameCheckpointsTaken(stream);
            Assert.True(heldUntilStarted, "sub2's checkpoint never started while its reader was held.");
            _logs["sub2"].OnLine = null;
        }

        private async Task<DistributedFlowtideStream> StartSettled(string testName)
        {
            _generator.Generate(100);
            _stream = new DistributedStreamBuilder(testName)
                .AddPlan(() =>
                {
                    var sqlPlanBuilder = new SqlPlanBuilder();
                    sqlPlanBuilder.AddTableProvider(new DatasetTableProvider(_db));
                    sqlPlanBuilder.Sql(OneWaySql);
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
            await WaitUntil(AllRowsArrived, "the initial data in the sinks");
            await CheckpointSettle.WaitForCheckpointsToSettle(_stream.Substreams.Values);
            return _stream;
        }

        private async Task AssertSameCheckpointsTaken(DistributedFlowtideStream stream)
        {
            await CheckpointSettle.WaitForCheckpointsToSettle(stream.Substreams.Values);
            Assert.Equal(Count("sub1", CycleStarted), Count("sub2", CycleStarted));
        }

        private int Count(string substream, string text)
        {
            return _logs[substream].LinesContaining(text).Count;
        }

        private bool AllRowsArrived()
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
