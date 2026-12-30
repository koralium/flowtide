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

using System.Globalization;

namespace FlowtideDotNet.TpcDI.DataGenerator
{
    internal sealed partial class MarketGenerator
    {
        private const int SecuritiesPerChunk = 50;

        /// <summary>
        /// Must be called after the versions of companies and securities have been created
        /// </summary>
        public void WriteExpected(OutputDirectory output)
        {
            using var file = output.CreateExpected("FactMarketHistory.txt", "FirstBatch|LastBatch|Symbol|SecurityEffectiveDate|CompanyID|CompanyEffectiveDate|SK_DateID|PERatio|Yield|FiftyTwoWeekHigh|SK_FiftyTwoWeekHighDate|FiftyTwoWeekLow|SK_FiftyTwoWeekLowDate|ClosePrice|DayHigh|DayLow|Volume|BatchID");
            var lastDay = _model.BatchDay(_model.LastBatch) - 1;
            var count = _finwire.SecuritiesBefore(lastDay);
            output.WriteChunks((count + SecuritiesPerChunk - 1) / SecuritiesPerChunk, [file], (chunk, buffers) =>
            {
                var first = (int)chunk * SecuritiesPerChunk;
                for (int id = first; id < Math.Min(count, first + SecuritiesPerChunk); id++)
                {
                    WriteExpectedSecurity(buffers[0], id, lastDay);
                }
            });
        }

        private void WriteExpectedSecurity(Utf8Buffer b, int securityId, int lastDay)
        {
            // The first item is always the highest or lowest price of the last year, the rest can become that when it gets too old.
            var highs = new LinkedList<(int Day, long Price)>();
            var lows = new LinkedList<(int Day, long Price)>();
            for (int day = _model.MarketFirstDay; day <= lastDay; day++)
            {
                if (securityId >= _finwire.SecuritiesBefore(day) || !_finwire.IsActive(securityId, day))
                {
                    continue;
                }
                var price = new DailyPrice(_model.Seed, securityId, day);
                var yearAgo = DateOnly.FromDayNumber(day).AddYears(-1).DayNumber;
                var high = AddPrice(highs, day, price.High, yearAgo, 1);
                var low = AddPrice(lows, day, price.Low, yearAgo, -1);
                var earnings = _finwire.EarningsPerShareBefore(securityId, day);
                // The prices of a day arrive in the batch of the next day
                var batch = Math.Max(1, day - _model.BatchDay(1) + 2);

                ExpectedRows.Start(b, batch, null);
                _finwire.WriteSecurityReference(b, securityId, day);
                b.Add('|');
                _finwire.WriteCompanyReference(b, securityId, day);
                b.Add('|').AddCompactDate(day).Add('|');
                if (earnings > 0)
                {
                    WriteRatio(b, price.Close, earnings);
                }
                b.Add('|');
                WriteRatio(b, _finwire.DividendOn(securityId, day) * 100, price.Close);
                b.Add('|').AddCents(high.Price).Add('|').AddCompactDate(high.Day).Add('|').AddCents(low.Price).Add('|').AddCompactDate(low.Day)
                    .Add('|').AddCents(price.Close).Add('|').AddCents(price.High).Add('|').AddCents(price.Low).Add('|').Add(price.Volume).Add('|').Add(batch).EndRow();
            }
        }

        /// <summary>
        /// Returns the highest price after the day one year ago, or the lowest if the sign is negative. The earliest day is used if there are many.
        /// </summary>
        private static (int Day, long Price) AddPrice(LinkedList<(int Day, long Price)> prices, int day, long price, int yearAgo, int sign)
        {
            while (prices.Count > 0 && prices.Last!.Value.Price * sign < price * sign)
            {
                prices.RemoveLast();
            }
            prices.AddLast((day, price));
            while (prices.First!.Value.Day <= yearAgo)
            {
                prices.RemoveFirst();
            }
            return prices.First.Value;
        }

        private static void WriteRatio(Utf8Buffer b, long dividend, long divisor)
        {
            b.Add(((decimal)dividend / divisor).ToString("F8", CultureInfo.InvariantCulture));
        }
    }
}
