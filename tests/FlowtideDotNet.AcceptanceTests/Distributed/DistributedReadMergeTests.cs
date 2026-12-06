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
using FlowtideDotNet.Core.ColumnStore.ObjectConverter;
using FlowtideDotNet.Core.Engine.Distributed;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Optimizer.DistributedMode;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Sql;
using System.Collections.Concurrent;
using System.Diagnostics;

namespace FlowtideDotNet.AcceptanceTests.Distributed
{
    public class DistributedReadMergeTests : IAsyncLifetime
    {
        private readonly MockDatabase _db;
        private readonly DatasetGenerator _generator;
        private DistributedFlowtideStream? _stream;

        public DistributedReadMergeTests()
        {
            FastEngineTimings.Apply();
            _db = new MockDatabase();
            _generator = new DatasetGenerator(_db);
        }

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            if (_stream != null)
            {
                // A stalled substream must not hang the test run
                var dispose = _stream.DisposeAsync().AsTask();
                await Task.WhenAny(dispose, Task.Delay(TimeSpan.FromSeconds(20)));
            }
        }

        // Two sinks in two substreams, users read by both
        // The step is on: a distributed plan keeps its reads
        [Fact]
        public async Task TwoSinksReadingOneTableGetTheirRowsAndTheStreamStops()
        {
            const int batchSize = 10;
            string testName = "e2e_read_merge";
            _generator.Generate(2000);
            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();

            _stream = new DistributedStreamBuilder(testName)
                .AddPlan(() =>
                {
                    var sqlPlanBuilder = new SqlPlanBuilder();
                    sqlPlanBuilder.AddTableProvider(new DatasetTableProvider(_db));
                    sqlPlanBuilder.Sql(@"
                    INSERT INTO o1
                    SELECT u.userkey FROM users u INNER JOIN orders o ON u.userkey = o.userkey;
                    INSERT INTO o2
                    SELECT u.userkey FROM users u INNER JOIN companies c ON u.companyid = c.companyid;
                    ");
                    var plan = PlanOptimizer.Optimize(sqlPlanBuilder.GetPlan(), new PlanOptimizerSettings()
                    {
                        DistributedPlanOptions = new DistributedPlanOptions() { SubstreamCount = 2 }
                    });
                    return new SubstraitDeserializer().Deserialize(SubstraitSerializer.SerializeToJson(plan));
                }, optimize: false)
                .WithStateOptionsFactory((streamName, substreamName) => DistributedStreamE2ETests.CreateStateOptions(testName, substreamName))
                .ConfigureSubstream((substreamName, substreamBuilder) =>
                {
                    var connectorManager = new ConnectorManager();
                    // Small batches fill an unread queue of 100 batches
                    connectorManager.AddSource(new MockSourceFactory("*", _db, false, batchSize: batchSize));
                    connectorManager.AddSink(new MockSinkFactory("o1", data => latestData["o1"] = data, 0, watermark => { }));
                    connectorManager.AddSink(new MockSinkFactory("o2", data => latestData["o2"] = data, 0, watermark => { }));
                    substreamBuilder.AddConnectorManager(connectorManager);
                    substreamBuilder.WithFailureListener(e => failures.Add((substreamName, e)));
                })
                .Build();

            await _stream.StartAsync();

            var o1 = _generator.Orders
                .Join(_generator.Users, o => o.UserKey, u => u.UserKey, (o, u) => new UserKeyRow(u.UserKey))
                .ToList();
            var o2 = _generator.Users
                .Join(_generator.Companies, u => u.CompanyId, c => c.CompanyId, (u, c) => new UserKeyRow(u.UserKey))
                .ToList();
            Assert.NotEmpty(o1);
            Assert.NotEmpty(o2);
            await WaitForSinkData(latestData, failures, "o1", o1);
            await WaitForSinkData(latestData, failures, "o2", o2);

            // The stream stops, every source in it with it
            var stream = _stream;
            _stream = null;
            var dispose = stream.DisposeAsync().AsTask();
            var finished = await Task.WhenAny(dispose, Task.Delay(TimeSpan.FromSeconds(90)));
            Assert.True(finished == dispose, "The stream did not stop within 90 seconds");
            // A stop that throws fails the test too
            await dispose;
        }


        [Fact]
        public async Task ABatchTheSinkDisposedIsReadAgain()
        {
            var expected = new List<UserKeyRow> { new(1), new(2) };
            var stale = BatchConverter.ConvertToBatchSorted(new List<UserKeyRow> { new(1) }, GlobalMemoryManager.Instance);
            var replacement = BatchConverter.ConvertToBatchSorted(expected, GlobalMemoryManager.Instance);
            var latestData = new ConcurrentDictionary<string, EventBatchData>();
            var failures = new ConcurrentBag<(string Substream, Exception? Exception)>();

            // The mock sink disposes its last batch before the next
            latestData["o1"] = stale;
            stale.Dispose();

            // The first read meets the disposed batch before the next arrives
            var wait = WaitForSinkData(latestData, failures, "o1", expected);
            Assert.False(wait.IsCompleted, wait.Exception?.ToString());
            latestData["o1"] = replacement;

            await wait;
        }

        private record UserKeyRow(long UserKey);

        private static async Task WaitForSinkData(
            ConcurrentDictionary<string, EventBatchData> latestData,
            ConcurrentBag<(string Substream, Exception? Exception)> failures,
            string sink,
            List<UserKeyRow> expected)
        {
            var expectedBatch = BatchConverter.ConvertToBatchSorted(expected, GlobalMemoryManager.Instance);
            var stopwatch = Stopwatch.StartNew();
            while (true)
            {
                var failure = failures.FirstOrDefault(x => x.Exception != null);
                if (failure.Exception != null)
                {
                    throw new Exception($"Substream {failure.Substream} failed", failure.Exception);
                }
                if (latestData.TryGetValue(sink, out var actual))
                {
                    try
                    {
                        EventBatchAssertion.Equal(expectedBatch, actual);
                        return;
                    }
                    catch when (stopwatch.Elapsed < TimeSpan.FromSeconds(60))
                    {
                        // Other rows, or a batch the sink disposed: it writes again
                    }
                }
                else if (stopwatch.Elapsed >= TimeSpan.FromSeconds(60))
                {
                    Assert.Fail($"Sink {sink} never produced any output data.");
                }
                await Task.Delay(10);
            }
        }
    }
}
