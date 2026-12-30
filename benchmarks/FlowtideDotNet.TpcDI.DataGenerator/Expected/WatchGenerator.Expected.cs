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

namespace FlowtideDotNet.TpcDI.DataGenerator
{
    internal sealed partial class WatchGenerator
    {
        /// <summary>
        /// Must be called after the versions of customers and securities have been created
        /// </summary>
        public void WriteExpected(OutputDirectory output)
        {
            var events = new WatchEvent[_model.HistoricalWatches + (long)_model.IncrementalBatches * _model.WatchesPerBatch];
            Parallel.For(0, events.Length, new ParallelOptions() { MaxDegreeOfParallelism = output.Parallelism }, i => events[i] = GetEvent(i));
            // A watch is always placed before it is removed
            Array.Sort(events, (x, y) => (x.CustomerId, x.SecurityId, x.Time, x.IsCancel).CompareTo((y.CustomerId, y.SecurityId, y.Time, y.IsCancel)));

            using var file = output.CreateExpected("FactWatches.txt", "FirstBatch|LastBatch|SK_DateID_DatePlaced|SK_DateID_DateRemoved|CustomerID|CustomerEffectiveDate|Symbol|SecurityEffectiveDate|BatchID");
            var buffer = new Utf8Buffer();
            WatchEvent placed = default;
            for (int i = 0; i < events.Length; i++)
            {
                var watch = events[i];
                if (i == 0 || !IsSameWatch(events[i - 1], watch))
                {
                    placed = watch;
                }
                var batch = _model.BatchOf(watch.Time);
                int? nextBatch = i + 1 < events.Length && IsSameWatch(watch, events[i + 1]) ? _model.BatchOf(events[i + 1].Time) : null;
                if (nextBatch == batch)
                {
                    // Only the last event in a batch is visible
                    continue;
                }

                var placedDay = Time.DayOf(placed.Time);
                ExpectedRows.Start(buffer, batch, nextBatch).AddCompactDate(placedDay).Add('|');
                if (watch.IsCancel)
                {
                    buffer.AddCompactDate(Time.DayOf(watch.Time));
                }
                buffer.Add('|').Add(watch.CustomerId).Add('|').AddDate(_customers.CustomerVersionDay(watch.CustomerId, placedDay)).Add('|');
                _finwire.WriteSecurityReference(buffer, watch.SecurityId, placedDay);
                buffer.Add('|').Add(batch).EndRow();
                if (buffer.Length > 4_000_000)
                {
                    file.Append(buffer);
                }
            }
            file.Append(buffer);
        }

        private static bool IsSameWatch(in WatchEvent x, in WatchEvent y)
        {
            return x.CustomerId == y.CustomerId && x.SecurityId == y.SecurityId;
        }
    }
}
