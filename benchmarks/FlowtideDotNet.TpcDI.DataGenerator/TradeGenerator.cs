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
    /// Creates trades with their status history, cash transactions and holdings.
    /// 
    /// Trades are ordered by the time they are created. Trades with an even id buy a new holding, odd ids sell all of a holding
    /// that was bought around one to two days earlier. Limit orders are pending for up to 90 days, which means that trades
    /// that are created in one batch are often completed in a later batch.
    /// </summary>
    internal sealed partial class TradeGenerator
    {
        private const int MaxPendingSeconds = 90 * 86400;
        private const int MaxExecuteSeconds = 300;
        private const int MaxCashDelaySeconds = 5 * 86400;

        /// <summary>
        /// No trade can have events this many days after it was created
        /// </summary>
        private const int MaxLifetimeDays = 96;

        private struct Trade
        {
            public long Id;
            public long BuyId;
            public long Created;
            public long Submitted;
            // Completed or cancelled
            public long Closed;
            public bool IsLimit;
            public bool IsCancelled;
            public bool IsCash;
            public int AccountId;
            public int SecurityId;
            public int Quantity;
            public int BidCents;
            public int ExecutorId;

            public readonly bool IsSell => BuyId != Id;

            public readonly string Type => IsLimit ? (IsSell ? "TLS" : "TLB") : (IsSell ? "TMS" : "TMB");
        }

        private struct Fill
        {
            public long PriceCents;
            public long ChargeCents;
            public long CommissionCents;
            public long TaxCents;
            public long CashTime;
        }

        private readonly ScaleModel _model;
        private readonly CustomerGenerator _customers;
        private readonly FinwireGenerator _finwire;
        private readonly long _pairsPerBlock;
        private readonly Permutation[] _sellOrder;
        private long _tradeSequence;
        private long _cashSequence;
        private long _holdingSequence;

        public TradeGenerator(ScaleModel model, CustomerGenerator customers, FinwireGenerator finwire)
        {
            _model = model;
            _customers = customers;
            _finwire = finwire;

            // A sell in one block closes a buy from the previous block, the permutation makes sure each buy is used once.
            _pairsPerBlock = Math.Max(2, (long)(model.TradesPerDay * 1.25));
            var pairs = (long)model.TradesPerDay * (model.TradeDays + model.IncrementalBatches) / 2 + 1;
            _sellOrder = new Permutation[pairs / _pairsPerBlock + 1];
            for (int i = 0; i < _sellOrder.Length; i++)
            {
                var rng = new Rng(model.Seed, RandomStream.TradeBlock, i);
                _sellOrder[i] = new Permutation(_pairsPerBlock, ref rng);
            }
        }

        private long CreatedTime(long id, ref Rng rng)
        {
            var day = id / _model.TradesPerDay;
            var positionInDay = id % _model.TradesPerDay;
            return Time.StartOf(_model.TradeFirstDay) + day * Time.SecondsPerDay +
                (long)((positionInDay + rng.NextDouble()) / _model.TradesPerDay * Time.SecondsPerDay);
        }

        private Trade GetTrade(long id)
        {
            var block = id / 2 / _pairsPerBlock;
            if (id % 2 == 0 || block == 0)
            {
                return GetBuy(id);
            }

            var buyPair = (block - 1) * _pairsPerBlock + _sellOrder[block].Map(id / 2 % _pairsPerBlock);
            var buy = GetBuy(buyPair * 2);
            var rng = new Rng(_model.Seed, RandomStream.TradeSell, id);
            var sell = buy;
            sell.Id = id;
            sell.Created = CreatedTime(id, ref rng);
            sell.IsCash = rng.Chance(0.2);
            sell.BidCents = rng.Between(101, 1000);
            sell.ExecutorId = rng.Next(_model.Employees);
            sell.Submitted = sell.Created + (buy.Submitted - buy.Created);
            if (buy.IsCancelled)
            {
                sell.Closed = sell.Created + (buy.Closed - buy.Created);
            }
            else
            {
                // A holding can not be sold before it is bought
                sell.Closed = Math.Max(sell.Submitted + rng.Between(1, MaxExecuteSeconds), buy.Closed + 1);
            }
            return sell;
        }

        private Trade GetBuy(long id)
        {
            var rng = new Rng(_model.Seed, RandomStream.Trade, id);
            var trade = new Trade()
            {
                Id = id,
                BuyId = id,
                Created = CreatedTime(id, ref rng),
                IsLimit = rng.Chance(0.6),
                IsCash = rng.Chance(0.2)
            };
            var day = Time.DayOf(trade.Created);
            trade.AccountId = rng.Next(_customers.ActiveIds(day));
            trade.SecurityId = _finwire.NextSecurity(ref rng, day);
            trade.Quantity = rng.Between(10, 10_000);
            trade.BidCents = rng.Between(101, 1000);
            trade.ExecutorId = rng.Next(_model.Employees);

            trade.Submitted = trade.Created + (trade.IsLimit ? rng.Between(1, MaxPendingSeconds) : 0);
            trade.IsCancelled = trade.IsLimit && rng.Chance(0.1);
            trade.Closed = trade.IsCancelled ? trade.Submitted : trade.Submitted + rng.Between(1, MaxExecuteSeconds);
            return trade;
        }

        private Fill GetFill(in Trade trade)
        {
            var rng = new Rng(_model.Seed, RandomStream.TradeFill, trade.Id);
            var price = Math.Max(1, (long)Math.Round(trade.BidCents * (0.95 + rng.NextDouble() * 0.1)));
            var bidValue = (long)trade.BidCents * trade.Quantity;
            return new Fill()
            {
                PriceCents = price,
                ChargeCents = NextFee(bidValue, ref rng),
                CommissionCents = NextFee(bidValue, ref rng),
                TaxCents = (long)(price * trade.Quantity * (0.05 + rng.NextDouble() * 0.35)),
                CashTime = trade.Closed + rng.Next(MaxCashDelaySeconds)
            };
        }

        private static long NextFee(long bidValue, ref Rng rng)
        {
            // Very few trades have an invalid fee that is higher than the value of the trade
            return rng.Chance(0.0001) ? bidValue + rng.Between(1, 10_000) : (long)(bidValue * rng.NextDouble() * 0.0052);
        }

        public void WriteHistory(OutputDirectory output)
        {
            const int RowsPerChunk = 20_000;
            using var tradeFile = output.Create(1, "Trade.txt");
            using var historyFile = output.Create(1, "TradeHistory.txt");
            using var cashFile = output.Create(1, "CashTransaction.txt");
            using var holdingFile = output.Create(1, "HoldingHistory.txt");

            var count = (long)_model.TradesPerDay * _model.TradeDays;
            var end = _model.HistoryEnd;
            output.WriteChunks((count + RowsPerChunk - 1) / RowsPerChunk, [tradeFile, historyFile, cashFile, holdingFile], (chunk, buffers) =>
            {
                var chunkEnd = Math.Min(count, (chunk + 1) * RowsPerChunk);
                for (long id = chunk * RowsPerChunk; id < chunkEnd; id++)
                {
                    WriteTradeHistory(GetTrade(id), end, buffers[0], buffers[1], buffers[2], buffers[3]);
                }
            });

            _tradeSequence = tradeFile.Rows;
            _cashSequence = cashFile.Rows;
            _holdingSequence = holdingFile.Rows;
        }

        /// <summary>
        /// Writes the state of the trade as it was at the end of the first batch
        /// </summary>
        private void WriteTradeHistory(in Trade trade, long end, Utf8Buffer trades, Utf8Buffer history, Utf8Buffer cash, Utf8Buffer holdings)
        {
            var status = trade.IsLimit ? "PNDG" : "SBMT";
            var statusTime = trade.Created;
            WriteStatus(history, trade.Id, statusTime, status);
            if (trade.IsLimit && !trade.IsCancelled && trade.Submitted < end)
            {
                status = "SBMT";
                statusTime = trade.Submitted;
                WriteStatus(history, trade.Id, statusTime, status);
            }
            if (trade.Closed < end)
            {
                status = trade.IsCancelled ? "CNCL" : "CMPT";
                statusTime = trade.Closed;
                WriteStatus(history, trade.Id, statusTime, status);
            }

            WriteTrade(trades, in trade, statusTime, status);
            if (status == "CMPT")
            {
                WriteHolding(holdings, in trade);
                var fill = GetFill(in trade);
                if (fill.CashTime < end)
                {
                    WriteCash(cash, in trade, in fill);
                }
            }
        }

        /// <summary>
        /// Writes everything that happens to all trades during the day of the batch
        /// </summary>
        public void WriteBatch(OutputDirectory output, int batch)
        {
            var day = _model.BatchDay(batch);
            var start = Time.StartOf(day);
            var end = start + Time.SecondsPerDay;
            var dayIndex = (long)(day - _model.TradeFirstDay);
            var firstId = (dayIndex - MaxLifetimeDays) * _model.TradesPerDay;
            var endId = (dayIndex + 1) * _model.TradesPerDay;

            bool IsInBatch(long time) => time >= start && time < end;

            var trades = new Utf8Buffer();
            var cash = new Utf8Buffer();
            var holdings = new Utf8Buffer();
            for (long id = firstId; id < endId; id++)
            {
                var trade = GetTrade(id);
                if (IsInBatch(trade.Created))
                {
                    trades.Add("I|").Add(_tradeSequence++).Add('|');
                    WriteTrade(trades, in trade, trade.Created, trade.IsLimit ? "PNDG" : "SBMT");
                }
                if (trade.IsLimit && !trade.IsCancelled && IsInBatch(trade.Submitted))
                {
                    trades.Add("U|").Add(_tradeSequence++).Add('|');
                    WriteTrade(trades, in trade, trade.Submitted, "SBMT");
                }
                if (IsInBatch(trade.Closed))
                {
                    trades.Add("U|").Add(_tradeSequence++).Add('|');
                    WriteTrade(trades, in trade, trade.Closed, trade.IsCancelled ? "CNCL" : "CMPT");
                    if (!trade.IsCancelled)
                    {
                        holdings.Add("I|").Add(_holdingSequence++).Add('|');
                        WriteHolding(holdings, in trade);
                    }
                }
                if (!trade.IsCancelled && trade.Closed < end)
                {
                    var fill = GetFill(in trade);
                    if (IsInBatch(fill.CashTime))
                    {
                        cash.Add("I|").Add(_cashSequence++).Add('|');
                        WriteCash(cash, in trade, in fill);
                    }
                }
            }

            foreach (var (name, buffer) in new[] { ("Trade.txt", trades), ("CashTransaction.txt", cash), ("HoldingHistory.txt", holdings) })
            {
                using var file = output.Create(batch, name);
                file.Append(buffer);
            }
        }

        private static void WriteStatus(Utf8Buffer b, long tradeId, long time, string status)
        {
            b.Add(tradeId).Add('|').AddTimestamp(time).Add('|').Add(status).EndRow();
        }

        private void WriteTrade(Utf8Buffer b, in Trade trade, long time, string status)
        {
            b.Add(trade.Id).Add('|').AddTimestamp(time).Add('|').Add(status).Add('|').Add(trade.Type).Add('|')
                .Add(trade.IsCash ? '1' : '0').Add('|');
            _finwire.WriteSymbol(b, trade.SecurityId);
            b.Add('|').Add(trade.Quantity).Add('|').AddCents(trade.BidCents).Add('|').Add(trade.AccountId).Add('|').Add(trade.ExecutorId);
            if (status == "CMPT")
            {
                var fill = GetFill(in trade);
                b.Add('|').AddCents(fill.PriceCents).Add('|').AddCents(fill.ChargeCents)
                    .Add('|').AddCents(fill.CommissionCents).Add('|').AddCents(fill.TaxCents);
            }
            else
            {
                b.Add("||||");
            }
            b.EndRow();
        }

        private static void WriteHolding(Utf8Buffer b, in Trade trade)
        {
            b.Add(trade.BuyId).Add('|').Add(trade.Id).Add('|')
                .Add(trade.IsSell ? trade.Quantity : 0).Add('|').Add(trade.IsSell ? 0 : trade.Quantity).EndRow();
        }

        private void WriteCash(Utf8Buffer b, in Trade trade, in Fill fill)
        {
            var amount = fill.PriceCents * trade.Quantity;
            var rng = new Rng(_model.Seed, RandomStream.TradeFill, trade.Id, 1);
            b.Add(trade.AccountId).Add('|').AddTimestamp(fill.CashTime).Add('|').AddCents(trade.IsSell ? amount : -amount)
                .Add('|').AddLetters(ref rng, 10, 100).EndRow();
        }
    }
}
