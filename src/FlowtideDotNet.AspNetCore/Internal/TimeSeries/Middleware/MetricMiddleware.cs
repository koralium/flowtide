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

using FlowtideDotNet.AspNetCore.TimeSeries;
using Microsoft.AspNetCore.Http;
using Superpower;
using System.Globalization;
using System.Text.Json;

namespace FlowtideDotNet.AspNetCore.Internal.TimeSeries.Middleware
{
    internal class MetricMiddleware
    {
        private readonly RequestDelegate _next;
        private readonly MetricGatherer _gatherer;
        private readonly MetricSeries _series;
        private readonly string _rootPath;

        public MetricMiddleware(RequestDelegate next, MetricGatherer gatherer, MetricSeries series, string rootPath)
        {
            _next = next;
            this._gatherer = gatherer;
            this._series = series;
            this._rootPath = rootPath;
            if (_rootPath.EndsWith("/"))
            {
                _rootPath = _rootPath.Substring(0, _rootPath.Length - 1);
            }
        }

        public Task Invoke(HttpContext httpContext)
        {
            if (httpContext == null)
                throw new ArgumentNullException(nameof(httpContext));

            var requestPath = httpContext.Request.Path.ToString();

            if (requestPath.StartsWith(_rootPath))
            {
                var remaining = requestPath.Substring(_rootPath.Length);
                if (remaining == "/v1/api/query")
                {
                    return HandleQuery(httpContext);
                }
                else if (remaining == "/v1/api/query_range")
                {
                    return HandleQueryRange(httpContext);
                }
                else if (remaining == "/v1/api/series")
                {
                    return HandleSeries(httpContext);
                }
            }

            return _next(httpContext);
        }

        private Task WriteError(HttpContext httpContext, int statusCode, string message)
        {
            httpContext.Response.StatusCode = statusCode;
            httpContext.Response.ContentType = "application/json";
            byte[] outputBytes = JsonSerializer.SerializeToUtf8Bytes(new { status = "error", errorType = "bad_data", error = message });
            return httpContext.Response.Body.WriteAsync(outputBytes, 0, outputBytes.Length);
        }

        private async Task WriteBuffered(HttpContext httpContext, Func<Stream, Task> query)
        {
            // Slow clients must not hold the metrics lock.
            using var buffer = new MemoryStream();
            try
            {
                await query(buffer);
            }
            catch (PromQueryException e)
            {
                await WriteError(httpContext, 400, e.Message);
                return;
            }
            buffer.Position = 0;
            httpContext.Response.ContentType = "application/json";
            await buffer.CopyToAsync(httpContext.Response.Body);
        }

        private static bool TryParseTime(string? value, out long timestamp)
        {
            if (double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var seconds))
            {
                // Larger values are milliseconds, kept for existing callers.
                var milliseconds = Math.Abs(seconds) < 100_000_000_000 ? seconds * 1000 : seconds;
                timestamp = (long)milliseconds;
                return Math.Abs(milliseconds) <= DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();
            }
            if (DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var date))
            {
                timestamp = date.ToUnixTimeMilliseconds();
                return true;
            }
            timestamp = 0;
            return false;
        }

        private static bool TryParseStep(string? value, out int stepMs)
        {
            // Plain numbers are seconds, others are durations like 5s.
            if (!double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var seconds))
            {
                var tokens = new PromQL.Parser.Tokenizer().TryTokenize(value ?? string.Empty);
                if (tokens.HasValue)
                {
                    var duration = PromQL.Parser.Parser.Duration.TryParse(tokens.Value);
                    seconds = duration.HasValue ? duration.Value.Value.TotalSeconds : 0;
                }
            }
            var milliseconds = seconds * 1000;
            stepMs = milliseconds >= 1 && milliseconds <= int.MaxValue ? (int)milliseconds : 0;
            return stepMs > 0;
        }

        private async Task HandleQueryRange(HttpContext httpContext)
        {
            if (!httpContext.Request.Query.TryGetValue("query", out var queryValue))
            {
                await WriteError(httpContext, 400, "Query parameter is missing");
                return;
            }
            var queryString = queryValue.First();

            if (!httpContext.Request.Query.TryGetValue("start", out var startValue))
            {
                await WriteError(httpContext, 400, "Start parameter is missing");
                return;
            }
            var start = startValue.First();

            if (!httpContext.Request.Query.TryGetValue("end", out var endValue))
            {
                await WriteError(httpContext, 400, "End parameter is missing");
                return;
            }
            var end = endValue.First();

            if (!TryParseTime(start, out var startTimestamp))
            {
                await WriteError(httpContext, 400, "Invalid start date");
                return;
            }
            if (!TryParseTime(end, out var endTimestamp))
            {
                await WriteError(httpContext, 400, "Invalid end date");
                return;
            }

            int stepDurationMs = (int)_series.Rate.TotalMilliseconds;
            if (httpContext.Request.Query.TryGetValue("step", out var stepValue) && !TryParseStep(stepValue.First(), out stepDurationMs))
            {
                await WriteError(httpContext, 400, "Invalid step");
                return;
            }

            var promExecutor = new PromExecutor(_series);

            await WriteBuffered(httpContext, stream => promExecutor.RangeQuery(stream, queryString!, startTimestamp, endTimestamp, stepDurationMs));
        }

        private async Task HandleSeries(HttpContext httpContext)
        {
            var promExecutor = new PromExecutor(_series);

            await WriteBuffered(httpContext, promExecutor.Series);
        }

        private async Task HandleQuery(HttpContext httpContext)
        {
            if (!httpContext.Request.Query.TryGetValue("query", out var queryValue))
            {
                await WriteError(httpContext, 400, "Query parameter is missing");
                return;
            }
            var queryString = queryValue.First();

            long? timestamp = default;
            if (httpContext.Request.Query.TryGetValue("time", out var timeValue))
            {
                if (!TryParseTime(timeValue.FirstOrDefault(), out var parsedTime))
                {
                    await WriteError(httpContext, 400, "Invalid time");
                    return;
                }
                timestamp = parsedTime;
            }

            var promExecutor = new PromExecutor(_series);

            await WriteBuffered(httpContext, stream => promExecutor.InstantQuery(stream, queryString!, timestamp));
        }
    }
}
