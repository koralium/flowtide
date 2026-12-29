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

using FlowtideDotNet.AspNetCore.Internal.TimeSeries.Executors;
using FlowtideDotNet.AspNetCore.Internal.TimeSeries.Middleware;
using FlowtideDotNet.AspNetCore.TimeSeries;
using Microsoft.AspNetCore.Http;
using PromQL.Parser;
using System.Globalization;
using System.Text.Json;
using Xunit;

namespace FlowtideDotNet.AspNetCore.Tests
{
    public class MetricQueryTests
    {
        private const long StartSeconds = 1_800_000_000;
        private const long Start = StartSeconds * 1000;

        private static readonly MetricOptions Options = new MetricOptions()
        {
            CaptureRate = TimeSpan.FromSeconds(5),
            Prefixes = new List<string>() { "flowtide" }
        };

        private static async Task<MetricSeries> CreateSeries(params (long seconds, double value)[] values)
        {
            var series = new MetricSeries(Options);
            await series.Initialize();
            foreach (var (seconds, value) in values)
            {
                await series.SetValueToSerie("flowtide_metric", new Dictionary<string, string>() { { "stream", "a" } }, Start + seconds * 1000, value);
            }
            return series;
        }

        private static async Task<double[]> Range(MetricSeries series, string query, long fromSeconds, long toSeconds, int stepSeconds = 5)
        {
            using var json = JsonDocument.Parse(await new PromExecutor(series).ExecuteToString(query, Start + fromSeconds * 1000, Start + toSeconds * 1000, stepSeconds * 1000));
            return json.RootElement.GetProperty("data").GetProperty("result").EnumerateArray()
                .SelectMany(x => x.GetProperty("values").EnumerateArray())
                .Select(x => double.Parse(x[1].GetString()!, CultureInfo.InvariantCulture))
                .ToArray();
        }

        private static async Task<double[]> Instant(MetricSeries series, string query, long? seconds = null)
        {
            using var stream = new MemoryStream();
            await new PromExecutor(series).InstantQuery(stream, query, Start + seconds * 1000);
            using var json = JsonDocument.Parse(stream.ToArray());
            return json.RootElement.GetProperty("data").GetProperty("result").EnumerateArray()
                .Select(x => double.Parse(x.GetProperty("value")[1].GetString()!, CultureInfo.InvariantCulture))
                .ToArray();
        }

        private static async Task<(int status, JsonElement body)> Send(MetricSeries series, string path, string query)
        {
            using var gatherer = new MetricGatherer(Options, series);
            var middleware = new MetricMiddleware(_ => Task.CompletedTask, gatherer, series, "/ui");
            using var response = new MemoryStream();
            var context = new DefaultHttpContext();
            context.Request.Path = "/ui" + path;
            context.Request.QueryString = new QueryString(query);
            context.Response.Body = response;
            await middleware.Invoke(context);
            Assert.Equal("application/json", context.Response.ContentType);
            return (context.Response.StatusCode, JsonDocument.Parse(response.ToArray()).RootElement);
        }

        [Fact]
        public async Task RateHandlesCounterRestart()
        {
            using var series = await CreateSeries((0, 500), (5, 1000), (10, 500), (15, 1000));

            Assert.Equal(new double[] { 100, 100, 100, 100 }, await Range(series, "rate(flowtide_metric[1s])", 0, 20));
        }

        [Fact]
        public async Task RateUsesElapsedTimeOverCaptureGap()
        {
            using var series = await CreateSeries((0, 500), (5, 1000), (305, 31000), (310, 31500));

            Assert.Equal(new double[] { 100, 100, 100, 100 }, await Range(series, "rate(flowtide_metric[1s])", 0, 320));
            // History exists but is outside the window.
            Assert.Equal(new double[] { 100 }, await Range(series, "rate(flowtide_metric[1s])", 200, 320));
        }

        [Fact]
        public async Task RateWindowIsTimeBasedForSmallSteps()
        {
            using var series = await CreateSeries(Enumerable.Range(0, 40).Select(x => (x * 5L, x < 20 ? 0d : (x - 19) * 500d)).ToArray());

            // Ten seconds back is two captures, not ten.
            var rates = await Range(series, "rate(flowtide_metric[10s])", 90, 120, 1);

            Assert.Equal(new double[] { 0, 0, 50, 100, 100, 100, 100 }, rates);
        }

        [Fact]
        public async Task InstantQueryUsesRequestedTime()
        {
            using var series = await CreateSeries((0, 1), (5, 2), (10, 3));

            Assert.Equal(new double[] { 3 }, await Instant(series, "flowtide_metric"));
            Assert.Equal(new double[] { 3 }, await Instant(series, "flowtide_metric", 100));
            Assert.Equal(new double[] { 2 }, await Instant(series, "flowtide_metric", 9));
            Assert.Equal(new double[] { 1 }, await Instant(series, "flowtide_metric", 0));
            Assert.Empty(await Instant(series, "flowtide_metric", -1));
            // A filtered value must not fall back to an older one.
            Assert.Empty(await Instant(series, "flowtide_metric < 3"));
        }

        [Fact]
        public async Task InstantQueryUsesRequestedTimeAfterPrune()
        {
            using var series = await CreateSeries((0, 1), (5, 2), (10, 3));

            await series.Prune(Start + 5000);

            Assert.Empty(await Instant(series, "flowtide_metric", 4));
            Assert.Equal(new double[] { 2 }, await Instant(series, "flowtide_metric", 5));
        }

        [Fact]
        public async Task RangeStartingOnSampleSkipsOlderValues()
        {
            using var series = await CreateSeries((0, 1), (5, 2), (10, 3), (15, 4), (20, 5));

            Assert.Equal(new double[] { 3, 4, 5 }, await Range(series, "flowtide_metric", 10, 20));
            Assert.Equal(new double[] { 5 }, await Range(series, "flowtide_metric", 20, 20));
        }

        [Theory]
        [InlineData("flowtide_metric < 2", new double[] { 1 })]
        [InlineData("flowtide_metric <= 2", new double[] { 1, 2 })]
        [InlineData("flowtide_metric == 2", new double[] { 2 })]
        [InlineData("flowtide_metric != 2", new double[] { 1, 3 })]
        [InlineData("flowtide_metric > 2", new double[] { 3 })]
        [InlineData("flowtide_metric >= 2", new double[] { 2, 3 })]
        [InlineData("flowtide_metric < bool 2", new double[] { 1, 0, 0 })]
        [InlineData("(flowtide_metric + 1) * 2", new double[] { 4, 6, 8 })]
        [InlineData("sum(flowtide_metric) by (missing)", new double[] { 1, 2, 3 })]
        public async Task OperatorsReturnValues(string query, double[] expected)
        {
            using var series = await CreateSeries((0, 1), (5, 2), (10, 3));

            Assert.Equal(expected, await Range(series, query, 0, 20));
        }

        [Theory]
        [InlineData("1800000000", "1800000010", "5s")]
        [InlineData("1800000000", "1800000010", "5")]
        [InlineData("1800000000.000", "1800000010.500", "5.0")]
        [InlineData("1800000000000", "1800000010000", "5s")]
        [InlineData("2027-01-15T08:00:00Z", "2027-01-15T08:00:10Z", "5s")]
        public async Task RangeQueryAcceptsTimeFormats(string start, string end, string step)
        {
            using var series = await CreateSeries((0, 1), (5, 2), (10, 3));

            var (status, body) = await Send(series, "/v1/api/query_range", $"?query=flowtide_metric&start={start}&end={end}&step={step}");

            Assert.Equal(200, status);
            Assert.Equal(3, body.GetProperty("data").GetProperty("result")[0].GetProperty("values").GetArrayLength());
        }

        [Fact]
        public async Task InstantQueryAcceptsUnixTime()
        {
            using var series = await CreateSeries((0, 1), (5, 2), (10, 3));

            var (status, body) = await Send(series, "/v1/api/query", "?query=flowtide_metric&time=1800000005.250");

            Assert.Equal(200, status);
            Assert.Equal("2", body.GetProperty("data").GetProperty("result")[0].GetProperty("value")[1].GetString());
        }

        [Theory]
        [InlineData("/v1/api/query", "?query=flowtide_metric{", "Syntax error")]
        [InlineData("/v1/api/query", "?query=max(flowtide_metric)", "'max'")]
        [InlineData("/v1/api/query", "?query=increase(flowtide_metric[1m])", "'increase'")]
        [InlineData("/v1/api/query", "?query=rate(flowtide_metric)", "duration")]
        [InlineData("/v1/api/query", "?query=1 - flowtide_metric", "right side")]
        [InlineData("/v1/api/query", "?query=flowtide_metric and flowtide_metric", "'And'")]
        [InlineData("/v1/api/query", "?query=sum without (stream) (flowtide_metric)", "without")]
        [InlineData("/v1/api/query", "?query=flowtide_metric&time=abc", "Invalid time")]
        [InlineData("/v1/api/query_range", "?query=flowtide_metric&start=NaN&end=1800000010", "Invalid start")]
        [InlineData("/v1/api/query_range", "?query=flowtide_metric&start=1800000000&end=1800000010&step=0", "Invalid step")]
        [InlineData("/v1/api/query_range", "?query=flowtide_metric&start=1800000000&end=1800000010&step=abc", "Invalid step")]
        public async Task InvalidRequestsExplainTheProblem(string path, string query, string expected)
        {
            using var series = await CreateSeries((0, 1));

            var (status, body) = await Send(series, path, query);

            Assert.Equal(400, status);
            Assert.Equal("error", body.GetProperty("status").GetString());
            Assert.Contains(expected, body.GetProperty("error").GetString());
        }

        private class TrackingExecutor : IMetricExecutor
        {
            public int Open { get; private set; }

            public SerieType SerieType => SerieType.Matrix;

            public IReadOnlyDictionary<string, string> Tags { get; } = new Dictionary<string, string>();

            public string Name => "tracking";

            public async IAsyncEnumerable<MetricResult> GetValues(long startTimestamp, long endTimestamp, int stepWidth)
            {
                Open++;
                try
                {
                    yield return new MetricResult(1, 0);
                    await Task.Yield();
                    yield return new MetricResult(2, stepWidth);
                }
                finally
                {
                    Open--;
                }
            }
        }

        /// <summary>
        /// Instant queries stop early, open iterators keep pages rented.
        /// </summary>
        [Theory]
        [InlineData("sum")]
        [InlineData("avg")]
        [InlineData("binary")]
        public async Task StoppingEarlyReleasesAllIterators(string type)
        {
            var left = new TrackingExecutor();
            var right = new TrackingExecutor();
            var inputs = new List<IMetricExecutor>() { left, right };
            IMetricExecutor executor = type switch
            {
                "sum" => new SumExecutor(inputs),
                "avg" => new AverageExecutor(inputs),
                _ => new BinaryExecutor(left, right, Operators.Binary.Add)
            };

            await foreach (var _ in executor.GetValues(0, 10000, 5000))
            {
                Assert.Equal(1, left.Open);
                Assert.Equal(1, right.Open);
                break;
            }

            Assert.Equal(0, left.Open);
            Assert.Equal(0, right.Open);
        }
    }
}
