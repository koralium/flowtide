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

using FlowtideDotNet.AspNetCore.Internal.TimeSeries.Middleware;
using FlowtideDotNet.AspNetCore.TimeSeries;
using Microsoft.AspNetCore.Http;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Text;
using Xunit;

namespace FlowtideDotNet.AspNetCore.Tests
{
    public class MetricGathererTests
    {
        private static MetricOptions CreateOptions()
        {
            return new MetricOptions()
            {
                // Keep the background gathering loop out of the way, measurements are
                // stored through direct StoreMeasurements calls for determinism.
                CaptureRate = TimeSpan.FromHours(1),
                Prefixes = new List<string>()
                {
                    "flowtide"
                }
            };
        }

        /// <summary>
        /// Regression test for multiple streams in one process (distributed substreams in a
        /// single silo). Instruments that record identical series (same name, same tags, here
        /// untagged) collide on the same timestamp in one store pass. That collision previously
        /// threw inside the store pass, which silently dropped every instrument enumerated after
        /// it, so most streams' series never appeared in the metrics API.
        /// </summary>
        [Fact]
        public async Task AllStreamsAreStoredWhenUntaggedInstrumentsCollide()
        {
            const int streamCount = 8;
            var options = CreateOptions();
            using var series = new MetricSeries(options);
            await series.Initialize();
            using var gatherer = new MetricGatherer(options, series);

            var meters = new List<Meter>();
            try
            {
                for (int i = 0; i < streamCount; i++)
                {
                    // Mirrors one stream: its own meter with a stream tagged counter and an
                    // untagged counter whose series collides with every other stream.
                    var meter = new Meter($"flowtide.stream{i}.storage");
                    meters.Add(meter);
                    var tagged = meter.CreateCounter<long>("flowtide_tagged");
                    tagged.Add(1, new KeyValuePair<string, object?>("stream", $"stream{i}"));
                    var untagged = meter.CreateCounter<long>("flowtide_untagged");
                    untagged.Add(1);
                }

                // Far in the future so the gathering loops own initial pass cannot interfere.
                var firstTimestamp = DateTimeOffset.UtcNow.AddMinutes(10).ToUnixTimeMilliseconds();
                var secondTimestamp = firstTimestamp + 5000;

                await series.Lock();
                try
                {
                    await gatherer.StoreMeasurements(firstTimestamp, series);
                    await gatherer.StoreMeasurements(secondTimestamp, series);
                }
                finally
                {
                    series.Unlock();
                }

                var taggedSeries = series.GetSeries("flowtide_tagged_total").ToList();
                Assert.Equal(streamCount, taggedSeries.Count);
                var streamsSeen = taggedSeries.Select(x => x.Tags["stream"]).ToHashSet();
                for (int i = 0; i < streamCount; i++)
                {
                    Assert.Contains($"stream{i}", streamsSeen);
                }

                // Every stream has values at both store passes.
                foreach (var serie in taggedSeries)
                {
                    var timestamps = new List<long>();
                    await foreach (var value in serie.GetValues(firstTimestamp - 1000, secondTimestamp + 1000, 1000))
                    {
                        timestamps.Add(value.timestamp);
                    }
                    Assert.Contains(firstTimestamp / 1000 * 1000, timestamps);
                    Assert.Contains(secondTimestamp / 1000 * 1000, timestamps);
                }

                // The colliding untagged instruments end up as a single series.
                var untaggedSeries = series.GetSeries("flowtide_untagged_total").ToList();
                Assert.Single(untaggedSeries);
            }
            finally
            {
                foreach (var meter in meters)
                {
                    meter.Dispose();
                }
            }
        }

        /// <summary>
        /// Storing the same timestamp twice to a serie must not throw, the first value wins and
        /// later values with the same or older timestamps are skipped.
        /// </summary>
        [Fact]
        public async Task DuplicateTimestampsAreSkipped()
        {
            using var series = new MetricSeries(CreateOptions());
            await series.Initialize();

            var tags = new Dictionary<string, string>() { { "stream", "a" } };
            await series.SetValueToSerie("flowtide_metric", tags, 1000, 1);
            await series.SetValueToSerie("flowtide_metric", tags, 1000, 2);
            await series.SetValueToSerie("flowtide_metric", tags, 500, 3);
            await series.SetValueToSerie("flowtide_metric", tags, 2000, 4);

            var serie = Assert.Single(series.GetSeries("flowtide_metric"));

            var values = new List<(double value, long timestamp)>();
            await foreach (var value in serie.GetValues(0, 3000, 1))
            {
                values.Add((value.value, value.timestamp));
            }

            Assert.Equal(new[] { (1d, 1000L), (4d, 2000L) }, values);
        }

        /// <summary>
        /// Full leaves do not stall when series outnumber cache pages.
        /// </summary>
        [Fact]
        public async Task FullLeavesDoNotStallWithMoreSeriesThanCachePages()
        {
            // Above the 1000 page cache, each serie rents one leaf.
            const int serieCount = 1100;
            const int leafSize = 1024;
            using var series = new MetricSeries(CreateOptions());
            await series.Initialize();

            var tags = Enumerable.Range(0, serieCount)
                .Select(x => new Dictionary<string, string>() { { "operator", x.ToString() } })
                .ToArray();

            async Task StorePass(long timestamp)
            {
                foreach (var tag in tags)
                {
                    await series.SetValueToSerie("flowtide_metric", tag, timestamp, timestamp);
                }
            }

            for (int i = 1; i <= leafSize * 2; i++)
            {
                await StorePass(i);
            }

            // The second fill updates an existing root, that path waited.
            await StorePass(leafSize * 2 + 1).WaitAsync(TimeSpan.FromSeconds(30));

            var serie = series.GetSeries("flowtide_metric").First();
            var count = 0;
            await foreach (var value in serie.GetValues(1, leafSize * 2 + 1, 1))
            {
                count++;
                Assert.Equal(count, value.timestamp);
                Assert.Equal(count, value.value);
            }
            Assert.Equal(leafSize * 2 + 1, count);
        }

        /// <summary>
        /// Every series holds its newest leaf page; below the eviction threshold (DrainSmallQueueEarly = false)
        /// idle passes do zero selection work and zero spill writes, and even above capacity held leaves are
        /// skipped during selection with zero wasted spill writes.
        /// </summary>
        [Fact]
        public async Task IdleCacheWithHeldSeriesLeavesDoesZeroEvictionWorkAndZeroSpillWrites()
        {
            using var series = new MetricSeries(CreateOptions());
            await series.Initialize();
            await series.StopCacheCleanupTaskForTestsAsync();
            for (int i = 0; i < 300; i++)
            {
                await series.SetValueToSerie("flowtide_metric", new Dictionary<string, string>() { { "operator", i.ToString() } }, 1000, i);
            }

            var before = series.CacheSelectionLocksForTests;
            for (int i = 0; i < 100; i++)
            {
                await series.ForceCacheCleanupForTestsAsync();
            }

            Assert.Equal(0, series.CacheSelectionLocksForTests - before);
            Assert.Equal(300, series.CacheCountForTests);
            Assert.Equal(0, series.SpilledPageCountForTests);
            Assert.Equal(0, series.SpillStoreLivePackedBytesForTests);

            // Push past the 700-page eviction threshold with 800 held leaves: selection skips RentCount > 1
            // so zero held leaves are serialized or spilled.
            for (int i = 300; i < 800; i++)
            {
                await series.SetValueToSerie("flowtide_metric", new Dictionary<string, string>() { { "operator", i.ToString() } }, 1000, i);
            }

            await series.ForceCacheCleanupForTestsAsync();
            Assert.Equal(800, series.CacheCountForTests);
            Assert.Equal(0, series.SpilledPageCountForTests);
            Assert.Equal(0, series.SpillStoreLivePackedBytesForTests);
        }

        /// <summary>
        /// A client that stops reading must not block other queries.
        /// </summary>
        [Theory]
        [InlineData("/v1/api/query", "?query=flowtide_metric")]
        [InlineData("/v1/api/query_range", "?query=flowtide_metric&start=0&end=3000&step=1s")]
        [InlineData("/v1/api/series", "")]
        public async Task StalledClientDoesNotBlockOtherQueries(string path, string query)
        {
            var options = CreateOptions();
            using var series = new MetricSeries(options);
            await series.Initialize();
            await series.SetValueToSerie("flowtide_metric", new Dictionary<string, string>() { { "stream", "a" } }, 1000, 1);
            using var gatherer = new MetricGatherer(options, series);
            var middleware = new MetricMiddleware(_ => Task.CompletedTask, gatherer, series, "/ui");

            Task Send(Stream body)
            {
                var context = new DefaultHttpContext();
                context.Request.Path = "/ui" + path;
                context.Request.QueryString = new QueryString(query);
                context.Response.Body = body;
                return middleware.Invoke(context);
            }

            // Data is never consumed, so the write stays pending.
            var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 1, resumeWriterThreshold: 1));
            var stalled = Send(pipe.Writer.AsStream());
            await pipe.Reader.ReadAsync();

            using var response = new MemoryStream();
            await Send(response).WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Contains("success", Encoding.UTF8.GetString(response.ToArray()));
            Assert.False(stalled.IsCompleted);

            await pipe.Reader.CompleteAsync();
            await stalled;
        }

        /// <summary>
        /// Gauges stop reporting when their last meter is disposed.
        /// </summary>
        [Fact]
        public async Task DisposedMetersStopReporting()
        {
            var options = CreateOptions();
            using var series = new MetricSeries(options);
            await series.Initialize();
            using var gatherer = new MetricGatherer(options, series);

            var first = new Meter("flowtide.disposed");
            first.CreateObservableGauge("flowtide_disposed_gauge", () => 7);
            using var second = new Meter("flowtide.disposed");
            second.CreateObservableGauge("flowtide_disposed_gauge", () => 7);

            var timestamp = DateTimeOffset.UtcNow.AddMinutes(10).ToUnixTimeMilliseconds();

            async Task<int> StoreAndCount()
            {
                await series.Lock();
                try
                {
                    gatherer.RecordObservableInstruments();
                    await gatherer.StoreMeasurements(timestamp, series);
                    var count = 0;
                    foreach (var serie in series.GetSeries("flowtide_disposed_gauge"))
                    {
                        await foreach (var value in serie.GetValues(timestamp, timestamp, 1))
                        {
                            count++;
                        }
                    }
                    timestamp += 5000;
                    return count;
                }
                finally
                {
                    series.Unlock();
                }
            }

            Assert.Equal(1, await StoreAndCount());
            first.Dispose();
            Assert.Equal(1, await StoreAndCount());
            second.Dispose();
            Assert.Equal(0, await StoreAndCount());
        }

        [Fact]
        public async Task MetricSeriesUsesEphemeralClientCompressesAndEmitsNoSpillMetrics()
        {
            var emptyMeterSpillInstruments = new List<string>();
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, ml) =>
            {
                if (string.IsNullOrEmpty(instrument.Meter.Name) &&
                    instrument.Name.StartsWith("flowtide_spill_", StringComparison.Ordinal))
                {
                    lock (emptyMeterSpillInstruments)
                    {
                        emptyMeterSpillInstruments.Add(instrument.Name);
                    }
                    ml.EnableMeasurementEvents(instrument);
                }
            };
            listener.Start();

            using var series = new MetricSeries(CreateOptions(), cachePageCount: 2);
            await series.Initialize();
            // Stop the 10ms background cleanup timer so ForceCacheCleanupForTestsAsync runs deterministically without racing it.
            await series.StopCacheCleanupTaskForTestsAsync();
            listener.RecordObservableInstruments();

            Assert.True(series.IsEphemeralClientForTests);
            Assert.True(series.UsesCompressedSerializerForTests);
            Assert.Equal(2L * 1024 * 1024, series.SpillBufferBudgetBytesForTests);
            Assert.Equal(4L * 1024 * 1024, series.SpillScratchBudgetBytesForTests);
            Assert.Equal(4L * 1024 * 1024, series.CodecPoolBudgetBytesForTests);
            Assert.Empty(emptyMeterSpillInstruments);

            var tags = new Dictionary<string, string>() { { "stream", "s1" } };
            const int leafSize = 1024;
            const int totalPoints = leafSize * 8 + 100;
            for (int i = 1; i <= totalPoints; i++)
            {
                await series.SetValueToSerie("flowtide_compressed_test", tags, i * 5000L, i * 1.5);
            }

            // Exceed the 2-page cache so completed leaves evict and spill through the Zstd serializer.
            await series.ForceCacheCleanupForTestsAsync();
            await series.FlushSpillStoreForTestsAsync();
            Assert.Equal(10, series.ModifiedPageCountForTests);
            int spilledBeforePrune = series.SpilledPageCountForTests;
            Assert.True(spilledBeforePrune > 0, $"Expected completed leaves to spill, got {spilledBeforePrune}.");
            Assert.True(series.CacheCountForTests < 10, $"Expected pages to leave cache, got {series.CacheCountForTests}.");
            // Uncompressed 1024-entry metric leaves are >16 KiB each; Zstd level 3 compresses them well below half.
            long compressedLiveBytes = series.SpillStoreLivePackedBytesForTests;
            Assert.True(compressedLiveBytes > 0 && compressedLiveBytes < spilledBeforePrune * 8192L,
                $"Expected compressed spill bytes well below half of raw leaf size, got {compressedLiveBytes} bytes across {spilledBeforePrune} pages.");

            // Prune the first 6 full leaves and confirm exact remaining live pages with no tombstones.
            const int prunedPoints = leafSize * 6;
            await series.Prune(prunedPoints * 5000L);
            Assert.Equal(4, series.ModifiedPageCountForTests);
            Assert.True(series.SpilledPageCountForTests < spilledBeforePrune,
                $"Expected pruned spill entries to be freed ({spilledBeforePrune} -> {series.SpilledPageCountForTests}).");

            // Repeat append+prune cycles at constant live window and confirm page counts remain bounded.
            int nextIndex = totalPoints + 1;
            int firstLiveIndex = prunedPoints + 1;
            for (int cycle = 0; cycle < 3; cycle++)
            {
                for (int j = 0; j < leafSize * 3; j++)
                {
                    await series.SetValueToSerie("flowtide_compressed_test", tags, nextIndex * 5000L, nextIndex * 1.5);
                    nextIndex++;
                }
                await series.ForceCacheCleanupForTestsAsync();
                firstLiveIndex += leafSize * 3;
                await series.Prune((firstLiveIndex - 1) * 5000L);
                Assert.True(series.ModifiedPageCountForTests <= 5, $"Expected bounded modified pages across cycles, got {series.ModifiedPageCountForTests}.");
                Assert.True(series.SpilledPageCountForTests <= 5, $"Expected bounded spilled pages across cycles, got {series.SpilledPageCountForTests}.");
            }

            // Force eviction of remaining completed leaves and verify reload decompresses from SpillStore.
            await series.ForceCacheCleanupForTestsAsync();
            Assert.True(series.SpilledPageCountForTests > 0);
            long missesBeforeRead = series.CacheMissesForTests;

            var serie = Assert.Single(series.GetSeries("flowtide_compressed_test"));
            int lastIndex = nextIndex - 1;
            var readBack = new List<(long Ts, double Val)>();
            await foreach (var item in serie.GetValues(firstLiveIndex * 5000L, lastIndex * 5000L, 5000))
            {
                readBack.Add((item.timestamp, item.value));
            }

            Assert.True(series.CacheMissesForTests > missesBeforeRead, "Expected readback to miss RAM cache and reload compressed spill pages.");
            int expectedCount = lastIndex - firstLiveIndex + 1;
            Assert.Equal(expectedCount, readBack.Count);
            for (int i = 0; i < expectedCount; i++)
            {
                int idx = firstLiveIndex + i;
                Assert.Equal(idx * 5000L, readBack[i].Ts);
                Assert.Equal(idx * 1.5, readBack[i].Val);
            }

            listener.RecordObservableInstruments();
            Assert.Empty(emptyMeterSpillInstruments);
        }
    }
}
