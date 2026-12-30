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
    /// All volumes and periods of the data set.
    /// The volumes grow linearly with the scale factor, scale factor 100 gives around 160 million rows and 9.6 GB.
    /// </summary>
    internal sealed class ScaleModel
    {
        public ScaleModel(double scaleFactor, int incrementalBatches, ulong seed)
        {
            ScaleFactor = scaleFactor;
            IncrementalBatches = incrementalBatches;
            Seed = seed;
        }

        public double ScaleFactor { get; }

        public int IncrementalBatches { get; }

        public ulong Seed { get; }

        // Periods, the first batch contains all history up to and including LastHistoricalDay.
        public int CalendarFirstDay { get; } = Time.Day(1950, 1, 1);
        public int CalendarLastDay { get; } = Time.Day(2020, 12, 31);
        public int CustomerFirstDay { get; } = Time.Day(2007, 7, 7);
        public int TradeFirstDay { get; } = Time.Day(2012, 7, 7);
        public int MarketFirstDay { get; } = Time.Day(2015, 7, 6);
        public int LastHistoricalDay { get; } = Time.Day(2017, 7, 7);
        public int FinwireFirstYear { get; } = 1967;

        /// <summary>
        /// Number of days with trades and watches in the first batch
        /// </summary>
        public int TradeDays => LastHistoricalDay - TradeFirstDay + 1;

        /// <summary>
        /// The first second that does not belong to the first batch
        /// </summary>
        public long HistoryEnd => Time.StartOf(LastHistoricalDay + 1);

        // Batch 1
        public int Employees => Scale(5000);
        public int CustomerEvents => Scale(5000);
        public int Companies => Scale(500);
        public int Securities => Scale(800);
        public int Prospects => Scale(4994);
        public long HistoricalWatches => (long)Math.Round(300_000 * ScaleFactor);

        // Per day, trades use the same rate in all batches
        public int TradesPerDay => Scale(71.16);

        // Per incremental batch
        public int NewCustomersPerBatch => Scale(3.5);
        public int UpdatedCustomersPerBatch => Scale(1.5);
        public int NewAccountsPerBatch => Scale(7);
        public int UpdatedAccountsPerBatch => Scale(3);
        public int WatchesPerBatch => Scale(690);

        /// <summary>
        /// Batches are one day each, batch 1 has the date of the last historical day.
        /// </summary>
        public int BatchDay(int batch)
        {
            return LastHistoricalDay + batch - 1;
        }

        public int LastBatch => IncrementalBatches + 1;

        /// <summary>
        /// Returns the batch that contains events from the given time
        /// </summary>
        public int BatchOf(long time)
        {
            return Math.Max(1, Time.DayOf(time) - LastHistoricalDay + 1);
        }

        /// <summary>
        /// Approximate size of the output
        /// </summary>
        public long EstimatedBytes => (long)(ScaleFactor * (97_000_000 + 1_250_000L * IncrementalBatches));

        private int Scale(double rowsPerScaleFactor)
        {
            return Math.Max(1, (int)Math.Round(rowsPerScaleFactor * ScaleFactor));
        }
    }
}
