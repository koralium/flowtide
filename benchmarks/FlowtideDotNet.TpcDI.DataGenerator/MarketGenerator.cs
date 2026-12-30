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
    /// Creates DailyMarket.txt, one row per day for all active securities.
    /// </summary>
    internal sealed partial class MarketGenerator
    {
        /// <summary>
        /// Prices of a security on a day, in cents.
        /// </summary>
        private readonly struct DailyPrice
        {
            public DailyPrice(ulong seed, int securityId, int day)
            {
                var rng = new Rng(seed, RandomStream.DailyMarket, securityId, day);
                Close = rng.Between(50, 100_000);
                High = Close + (long)(Close * rng.NextDouble() * 0.5);
                Low = Close - (long)(Close * rng.NextDouble() * 0.5);
                Volume = rng.Between(1000, 999_999_999);
            }

            public long Close { get; }

            public long High { get; }

            public long Low { get; }

            public int Volume { get; }
        }

        private readonly ScaleModel _model;
        private readonly FinwireGenerator _finwire;
        private long _sequence;

        public MarketGenerator(ScaleModel model, FinwireGenerator finwire)
        {
            _model = model;
            _finwire = finwire;
        }

        public void WriteHistory(OutputDirectory output)
        {
            using var file = output.Create(1, "DailyMarket.txt");
            // The prices of the last day arrive in the next batch
            output.WriteChunks(_model.LastHistoricalDay - _model.MarketFirstDay, [file], (chunk, buffers) =>
            {
                var day = _model.MarketFirstDay + (int)chunk;
                var count = _finwire.SecuritiesBefore(day);
                for (int id = 0; id < count; id++)
                {
                    if (_finwire.IsActive(id, day))
                    {
                        WriteRow(buffers[0], id, day);
                    }
                }
            });
            _sequence = file.Rows;
        }

        public void WriteBatch(OutputDirectory output, int batch)
        {
            output.Write(batch, "DailyMarket.txt", b =>
            {
                var day = _model.BatchDay(batch) - 1;
                var count = _finwire.SecuritiesBefore(day);
                for (int id = 0; id < count; id++)
                {
                    if (_finwire.IsActive(id, day))
                    {
                        b.Add("I|").Add(_sequence++).Add('|');
                        WriteRow(b, id, day);
                    }
                }
            });
        }

        private void WriteRow(Utf8Buffer b, int securityId, int day)
        {
            var price = new DailyPrice(_model.Seed, securityId, day);
            b.AddDate(day).Add('|');
            _finwire.WriteSymbol(b, securityId);
            b.Add('|').AddCents(price.Close).Add('|').AddCents(price.High).Add('|').AddCents(price.Low).Add('|').Add(price.Volume).EndRow();
        }
    }
}
