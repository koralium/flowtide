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
    /// <summary>
    /// Creates WatchHistory.txt, customers start to watch a security and a part of the watches are cancelled later.
    /// </summary>
    internal sealed partial class WatchGenerator
    {
        /// <summary>
        /// Every fifth row cancels a watch, the other rows are new watches.
        /// </summary>
        private const int RowsPerGroup = 5;
        private const int WatchesPerGroup = RowsPerGroup - 1;

        private readonly record struct WatchEvent(int CustomerId, int SecurityId, long Time, bool IsCancel);

        private readonly ScaleModel _model;
        private readonly CustomerGenerator _customers;
        private readonly FinwireGenerator _finwire;

        public WatchGenerator(ScaleModel model, CustomerGenerator customers, FinwireGenerator finwire)
        {
            _model = model;
            _customers = customers;
            _finwire = finwire;
        }

        public void WriteHistory(OutputDirectory output)
        {
            output.WriteRows(1, "WatchHistory.txt", _model.HistoricalWatches, 50_000, (row, b) => WriteRow(b, row));
        }

        public void WriteBatch(OutputDirectory output, int batch)
        {
            var start = _model.HistoricalWatches + (batch - 2L) * _model.WatchesPerBatch;
            output.WriteRows(batch, "WatchHistory.txt", _model.WatchesPerBatch, 50_000, (row, b) =>
            {
                b.Add("I|").Add(start + row).Add('|');
                WriteRow(b, start + row);
            });
        }

        private long TimeOf(long row)
        {
            var rng = new Rng(_model.Seed, RandomStream.WatchTime, row);
            var start = Time.StartOf(_model.TradeFirstDay);
            if (row < _model.HistoricalWatches)
            {
                return start + (long)((row + rng.NextDouble()) / _model.HistoricalWatches * (_model.HistoryEnd - start));
            }
            var incrementalRow = row - _model.HistoricalWatches;
            var day = incrementalRow / _model.WatchesPerBatch;
            var positionInDay = incrementalRow % _model.WatchesPerBatch;
            return _model.HistoryEnd + day * Time.SecondsPerDay +
                (long)((positionInDay + rng.NextDouble()) / _model.WatchesPerBatch * Time.SecondsPerDay);
        }

        private void WriteRow(Utf8Buffer b, long row)
        {
            var watch = GetEvent(row);
            b.Add(watch.CustomerId).Add('|');
            _finwire.WriteSymbol(b, watch.SecurityId);
            b.Add('|').AddTimestamp(watch.Time).Add('|').Add(watch.IsCancel ? "CNCL" : "ACTV").EndRow();
        }

        private WatchEvent GetEvent(long row)
        {
            var isCancel = row % RowsPerGroup == WatchesPerGroup;
            var watchRow = isCancel ? GetCancelledRow(row / RowsPerGroup) : row;

            // Both the watch and the cancellation use the values from the row where the watch was created
            var rng = new Rng(_model.Seed, RandomStream.Watch, watchRow);
            var day = Time.DayOf(TimeOf(watchRow));
            var customerId = rng.Next(_customers.ActiveIds(day));
            return new WatchEvent(customerId, _finwire.NextSecurity(ref rng, day), TimeOf(row), isCancel);
        }

        /// <summary>
        /// Returns the row of an earlier watch, the same watch is never returned for two different cancellations.
        /// Each of the four positions in a group has its own speed through the history, 
        /// which gives a mix of watches that are cancelled after a short and long time.
        /// </summary>
        private static long GetCancelledRow(long cancellation)
        {
            var position = cancellation % WatchesPerGroup;
            var index = cancellation / WatchesPerGroup;
            var group = position switch
            {
                0 => index,
                1 => index * 2,
                2 => index * 3,
                _ => index * 7 / 2
            };
            return group * RowsPerGroup + position;
        }
    }
}
