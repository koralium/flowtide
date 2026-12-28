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


namespace FlowtideDotNet.AspNetCore.TimeSeries
{
    internal class RateExecutor : IMetricExecutor
    {
        private readonly IMetricExecutor serie;
        private readonly long length;

        public RateExecutor(IMetricExecutor serie, long length)
        {
            this.serie = serie;
            this.length = length;
        }

        public IReadOnlyDictionary<string, string> Tags => serie.Tags;

        public SerieType SerieType => serie.SerieType;

        public string Name => $"rate({serie.Name})";

        public async IAsyncEnumerable<MetricResult> GetValues(long startTimestamp, long endTimestamp, int stepWidth)
        {
            long rateLength = Math.Max(length, stepWidth);

            // Multiply by 1.5 to make sure a value is available for the value.
            var newStartTime = startTimestamp - (long)(rateLength * 1.5);

            double total = 0;
            double previous = 0;
            bool first = true;
            (double total, long time) oldest = default;
            var later = new Queue<(double total, long time)>();

            await foreach (var val in serie.GetValues(newStartTime, endTimestamp, stepWidth))
            {
                // A lower value means the counter restarted from zero.
                total += val.value < previous ? val.value : val.value - previous;
                previous = val.value;

                if (first)
                {
                    first = false;
                    oldest = (total, val.sampleTimestamp);

                    // Only a new serie counts from zero, others lack history.
                    if (val.sampleTimestamp >= startTimestamp && serie is MetricSerie metricSerie && metricSerie.FirstTimestamp == val.sampleTimestamp)
                    {
                        yield return new MetricResult(total / (rateLength / 1000.0), val.timestamp);
                    }
                    continue;
                }

                // Use the sample closest to the window start.
                var windowStart = val.sampleTimestamp - rateLength;
                while (later.TryPeek(out var next) && Math.Abs(next.time - windowStart) <= Math.Abs(oldest.time - windowStart))
                {
                    oldest = later.Dequeue();
                }

                if (val.sampleTimestamp >= startTimestamp)
                {
                    yield return new MetricResult((total - oldest.total) / ((val.sampleTimestamp - oldest.time) / 1000.0), val.timestamp);
                }
                later.Enqueue((total, val.sampleTimestamp));
            }
        }
    }
}
