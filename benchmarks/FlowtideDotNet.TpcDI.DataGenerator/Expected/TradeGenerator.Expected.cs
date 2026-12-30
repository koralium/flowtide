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
    internal sealed partial class TradeGenerator
    {
        private readonly record struct CashChange(int AccountId, int Day, long Cents) : IComparable<CashChange>
        {
            public int CompareTo(CashChange other)
            {
                return (AccountId, Day).CompareTo((other.AccountId, other.Day));
            }
        }

        /// <summary>
        /// Must be called after the versions of customers and securities have been created
        /// </summary>
        public void WriteExpected(OutputDirectory output)
        {
            const int RowsPerChunk = 20_000;
            using var tradeFile = output.CreateExpected("DimTrade.txt", "FirstBatch|LastBatch|TradeID|SK_CreateDateID|SK_CreateTimeID|SK_CloseDateID|SK_CloseTimeID|Status|Type|CashFlag|Quantity|BidPrice|ExecutedBy|TradePrice|Fee|Commission|Tax|BrokerID|AccountID|AccountEffectiveDate|CustomerID|CustomerEffectiveDate|Symbol|SecurityEffectiveDate|CompanyID|CompanyEffectiveDate|BatchID");
            using var holdingFile = output.CreateExpected("FactHoldings.txt", "FirstBatch|LastBatch|TradeID|CurrentTradeID|SK_DateID|SK_TimeID|CurrentPrice|CurrentHolding|AccountID|AccountEffectiveDate|CustomerID|CustomerEffectiveDate|Symbol|SecurityEffectiveDate|CompanyID|CompanyEffectiveDate|BatchID");

            var count = (long)_model.TradesPerDay * (_model.TradeDays + _model.IncrementalBatches);
            output.WriteChunks((count + RowsPerChunk - 1) / RowsPerChunk, [tradeFile, holdingFile], (chunk, buffers) =>
            {
                var chunkEnd = Math.Min(count, (chunk + 1) * RowsPerChunk);
                for (long id = chunk * RowsPerChunk; id < chunkEnd; id++)
                {
                    var trade = GetTrade(id);
                    WriteExpectedTrade(buffers[0], in trade);
                    if (IsCompleted(in trade))
                    {
                        WriteExpectedHolding(buffers[1], in trade);
                    }
                }
            });
            WriteExpectedCash(output, count);
        }

        private bool IsCompleted(in Trade trade)
        {
            return !trade.IsCancelled && _model.BatchOf(trade.Closed) <= _model.LastBatch;
        }

        private void WriteExpectedTrade(Utf8Buffer b, in Trade trade)
        {
            // The batches where the trade gets a new status, market trades are submitted when they are created.
            Span<(int Batch, string Status)> changes =
            [
                (_model.BatchOf(trade.Created), trade.IsLimit ? "PNDG" : "SBMT"),
                (_model.BatchOf(trade.Submitted), trade.IsCancelled ? "CNCL" : "SBMT"),
                (_model.BatchOf(trade.Closed), trade.IsCancelled ? "CNCL" : "CMPT")
            ];
            for (int i = 0; i < changes.Length; i++)
            {
                var nextBatch = i + 1 < changes.Length ? changes[i + 1].Batch : int.MaxValue;
                // Only the last status in a batch is visible
                if (changes[i].Batch <= _model.LastBatch && changes[i].Batch < nextBatch)
                {
                    ExpectedRows.Start(b, changes[i].Batch, nextBatch <= _model.LastBatch ? nextBatch : null);
                    WriteExpectedTradeColumns(b, in trade, changes[i].Status);
                }
            }
        }

        private void WriteExpectedTradeColumns(Utf8Buffer b, in Trade trade, string status)
        {
            b.Add(trade.Id).Add('|').AddDateAndTimeId(trade.Created).Add('|');
            if (status is "CMPT" or "CNCL")
            {
                b.AddDateAndTimeId(trade.Closed);
            }
            else
            {
                b.Add('|');
            }
            b.Add('|').Add(ReferenceData.StatusName(status)).Add('|').Add(ReferenceData.TradeTypeName(trade.Type)).Add('|')
                .Add(trade.IsCash ? "true" : "false").Add('|').Add(trade.Quantity).Add('|').AddCents(trade.BidCents).Add('|').Add(trade.ExecutorId).Add('|');
            if (status == "CMPT")
            {
                var fill = GetFill(in trade);
                b.AddCents(fill.PriceCents).Add('|').AddCents(fill.ChargeCents).Add('|').AddCents(fill.CommissionCents).Add('|').AddCents(fill.TaxCents);
            }
            else
            {
                b.Add("|||");
            }
            b.Add('|').Add(_customers.BrokerOn(trade.AccountId, Time.DayOf(trade.Created))).Add('|');
            WriteReferences(b, in trade);
            b.Add('|').Add(_model.BatchOf(trade.Created)).EndRow();
        }

        /// <summary>
        /// The versions from the day when the trade was created, they do not change when the trade is updated.
        /// </summary>
        private void WriteReferences(Utf8Buffer b, in Trade trade)
        {
            var day = Time.DayOf(trade.Created);
            _customers.WriteAccountReference(b, trade.AccountId, day);
            b.Add('|');
            _finwire.WriteSecurityReference(b, trade.SecurityId, day);
            b.Add('|');
            _finwire.WriteCompanyReference(b, trade.SecurityId, day);
        }

        private void WriteExpectedHolding(Utf8Buffer b, in Trade trade)
        {
            var batch = _model.BatchOf(trade.Closed);
            ExpectedRows.Start(b, batch, null).Add(trade.BuyId).Add('|').Add(trade.Id).Add('|')
                .AddDateAndTimeId(trade.Closed).Add('|').AddCents(GetFill(in trade).PriceCents).Add('|').Add(trade.IsSell ? 0 : trade.Quantity).Add('|');
            WriteReferences(b, in trade);
            b.Add('|').Add(batch).EndRow();
        }

        private void WriteExpectedCash(OutputDirectory output, long tradeCount)
        {
            var changes = new List<CashChange>();
            for (long id = 0; id < tradeCount; id++)
            {
                var trade = GetTrade(id);
                if (IsCompleted(in trade))
                {
                    var fill = GetFill(in trade);
                    if (_model.BatchOf(fill.CashTime) <= _model.LastBatch)
                    {
                        var amount = fill.PriceCents * trade.Quantity;
                        changes.Add(new CashChange(trade.AccountId, Time.DayOf(fill.CashTime), trade.IsSell ? amount : -amount));
                    }
                }
            }
            changes.Sort();

            using var file = output.CreateExpected("FactCashBalances.txt", "FirstBatch|LastBatch|SK_DateID|Cash|AccountID|AccountEffectiveDate|CustomerID|CustomerEffectiveDate|BatchID");
            var buffer = new Utf8Buffer();
            long balance = 0;
            for (int i = 0; i < changes.Count; i++)
            {
                var (accountId, day, cents) = changes[i];
                balance = (i > 0 && changes[i - 1].AccountId == accountId ? balance : 0) + cents;
                if (i + 1 < changes.Count && changes[i + 1].CompareTo(changes[i]) == 0)
                {
                    // There are more transactions on the same day
                    continue;
                }
                var batch = _model.BatchOf(Time.StartOf(day));
                ExpectedRows.Start(buffer, batch, null).AddCompactDate(day).Add('|').AddCents(balance).Add('|');
                _customers.WriteAccountReference(buffer, accountId, day);
                buffer.Add('|').Add(batch).EndRow();
                if (buffer.Length > 4_000_000)
                {
                    file.Append(buffer);
                }
            }
            file.Append(buffer);
        }
    }
}
