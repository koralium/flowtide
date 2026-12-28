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
            var series = new MetricSeries(options);
            await series.Initialize();
            var gatherer = new MetricGatherer(options, series);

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
            var series = new MetricSeries(CreateOptions());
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
            var series = new MetricSeries(CreateOptions());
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
        /// A client that stops reading must not block other queries.
        /// </summary>
        [Theory]
        [InlineData("/v1/api/query", "?query=flowtide_metric")]
        [InlineData("/v1/api/query_range", "?query=flowtide_metric&start=0&end=3000&step=1s")]
        [InlineData("/v1/api/series", "")]
        public async Task StalledClientDoesNotBlockOtherQueries(string path, string query)
        {
            var options = CreateOptions();
            var series = new MetricSeries(options);
            await series.Initialize();
            await series.SetValueToSerie("flowtide_metric", new Dictionary<string, string>() { { "stream", "a" } }, 1000, 1);
            var middleware = new MetricMiddleware(_ => Task.CompletedTask, new MetricGatherer(options, series), series, "/ui");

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
            var series = new MetricSeries(options);
            await series.Initialize();
            var gatherer = new MetricGatherer(options, series);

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
    }
}
