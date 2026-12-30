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

using System.Runtime.InteropServices;

namespace FlowtideDotNet.TpcDI.DataGenerator
{
    /// <summary>
    /// Creates the quarterly FINWIRE files with companies (CMP), securities (SEC) and financials (FIN).
    /// Rows are fixed width, a company is referred to either with its CIK or its name.
    /// </summary>
    internal sealed partial class FinwireGenerator
    {
        private const double UpdateShare = 0.024;
        private const int SymbolLength = 15;

        private static readonly string[] s_ratings = ["AAA", "AA", "AA+", "AA-", "A", "A+", "A-", "BBB", "BBB+", "BBB-", "BB", "BB+", "BB-", "B", "B+", "B-", "CCC", "CCC+", "CCC-", "CC", "C", "D"];
        private static readonly string[] s_issueTypes = ["COMMON", "PREF_A", "PREF_B", "PREF_C", "PREF_D"];
        private static readonly string[] s_exchanges = ["NYSE", "NASDAQ", "AMEX", "PCX"];

        private struct Entity
        {
            public long Created;
            public long Inactivated;
            public int CompanyId;
        }

        private readonly record struct Posting(bool IsSecurity, long Time, int Id, int CompanyId, int Number, bool IsInactive)
        {
            public string Status => IsInactive ? "INAC" : "ACTV";
        }

        private readonly record struct Quarter(int Year, int Number, long Start, long End, int CompaniesAtStart, Posting[] Postings)
        {
            public int Id => Year * 4 + Number;
        }

        /// <summary>
        /// Values of a CMP row, the ones that never change use the company id and the rest uses the number of the posting.
        /// </summary>
        private readonly struct CompanyValues
        {
            public CompanyValues(ulong seed, in Posting posting)
            {
                var rng = new Rng(seed, RandomStream.Company, posting.Number, 1);
                var fixedRng = new Rng(seed, RandomStream.Company, posting.Id, 2);
                Industry = fixedRng.Next(ReferenceData.IndustryCount);
                var foundedDay = Time.Day(1850, 1, 1) + fixedRng.Next(115 * 365);
                // The founding date and country are sometimes blank
                FoundedDay = fixedRng.Chance(0.05) ? null : foundedDay;
                HasCountry = !fixedRng.Chance(0.05);
                Address = new PostalAddress(ref rng);
                Ceo = new PersonName(ref rng, 0);
                // Some ratings are invalid
                HasValidRating = !rng.Chance(0.02);
                Rating = HasValidRating ? s_ratings[rng.Next(s_ratings.Length)] : ((char)('E' + rng.Next(22))).ToString();
                DescriptionRng = rng;
            }

            public int Industry { get; }

            public int? FoundedDay { get; }

            public PostalAddress Address { get; }

            public string Country => HasCountry ? Address.Country : "";

            public PersonName Ceo { get; }

            public bool HasValidRating { get; }

            public string Rating { get; }

            private bool HasCountry { get; }

            private Rng DescriptionRng { get; }

            public void WriteDescription(Utf8Buffer b)
            {
                var rng = DescriptionRng;
                b.AddLetters(ref rng, 20, 150);
            }
        }

        /// <summary>
        /// Values of a SEC row
        /// </summary>
        private readonly struct SecurityValues
        {
            public SecurityValues(ulong seed, in Posting posting, long created)
            {
                var rng = new Rng(seed, RandomStream.SecurityEvent, posting.Number);
                var fixedRng = new Rng(seed, RandomStream.Security, posting.Id);
                IssueType = fixedRng.Chance(0.6) ? s_issueTypes[0] : s_issueTypes[1 + fixedRng.Next(s_issueTypes.Length - 1)];
                Exchange = s_exchanges[fixedRng.Next(s_exchanges.Length)];
                FirstTradeDay = Time.Day(1850, 1, 1) + fixedRng.Next(Time.DayOf(created) - Time.Day(1850, 1, 1));
                FirstTradeOnExchangeDay = FirstTradeDay + fixedRng.Next(Time.DayOf(posting.Time) - FirstTradeDay);
                NameRng = fixedRng;
                Shares = rng.Between(1_000_000, 999_999_999);
                DividendCents = rng.Next(1000);
                ReferenceRng = rng;
            }

            public string IssueType { get; }

            public string Exchange { get; }

            public int FirstTradeDay { get; }

            public int FirstTradeOnExchangeDay { get; }

            public int Shares { get; }

            public int DividendCents { get; }

            /// <summary>
            /// Decides if the company is referred to with its CIK or its name
            /// </summary>
            public Rng ReferenceRng { get; }

            private Rng NameRng { get; }

            public void WriteName(Utf8Buffer b)
            {
                var rng = NameRng;
                b.AddLetters(ref rng, 10, 70);
            }
        }

        /// <summary>
        /// Values of a FIN row, all amounts are in cents.
        /// </summary>
        private readonly struct FinancialValues
        {
            public FinancialValues(ulong seed, in Quarter quarter, int position, int companyId)
            {
                var rng = new Rng(seed, RandomStream.Financial, companyId, quarter.Id);
                Time = quarter.Start + (long)((position + rng.NextDouble()) / quarter.CompaniesAtStart * (quarter.End - quarter.Start));
                Revenue = 100_000 + rng.Next(1_000_000_000_000);
                Earnings = (long)(Revenue * (rng.NextDouble() * 0.7 - 0.05));
                Shares = rng.Between(1_000_000, 999_999_999);
                Eps = rng.Between(10, 1000);
                Inventory = rng.Next(100_000_000_000);
                Assets = rng.Next(100_000_000_000_000);
                Liabilities = rng.Next(100_000_000_000_000);
                ReferenceRng = rng;
            }

            public long Time { get; }

            public long Revenue { get; }

            public long Earnings { get; }

            public int Eps { get; }

            public int DilutedEps => Eps * 85 / 100;

            public long Margin => Earnings * 100 / Revenue;

            public long Inventory { get; }

            public long Assets { get; }

            public long Liabilities { get; }

            public int Shares { get; }

            public long DilutedShares => Shares * 115L / 100;

            /// <summary>
            /// Decides if the company is referred to with its CIK or its name
            /// </summary>
            public Rng ReferenceRng { get; }
        }

        private readonly ScaleModel _model;
        private readonly List<Entity> _companies = new();
        private readonly List<Entity> _securities = new();
        private readonly Quarter[] _quarters;
        private readonly int[] _securitiesPerDay;
        private readonly long _symbolRange;
        private readonly long _symbolMultiplier;

        public FinwireGenerator(ScaleModel model)
        {
            _model = model;
            _quarters = CreateQuarters();

            // Spread the symbols so their alphabetical order differs from the order they are created
            _symbolRange = 26 * 26 * 26 * 26;
            while (_symbolRange < _securities.Count)
            {
                _symbolRange *= 26;
            }
            _symbolMultiplier = (long)(_symbolRange * 0.618) | 1;
            while (_symbolMultiplier % 13 == 0)
            {
                _symbolMultiplier += 2;
            }

            _securitiesPerDay = new int[model.TradeDays + model.IncrementalBatches];
            int count = 0;
            for (int i = 0; i < _securitiesPerDay.Length; i++)
            {
                var dayStart = Time.StartOf(model.TradeFirstDay + i);
                while (count < _securities.Count && _securities[count].Created < dayStart)
                {
                    count++;
                }
                _securitiesPerDay[i] = count;
            }
        }

        /// <summary>
        /// Number of securities that were created before the day, including inactive
        /// </summary>
        public int SecuritiesBefore(int day)
        {
            return _securitiesPerDay[day - _model.TradeFirstDay];
        }

        public bool IsActive(int securityId, int day)
        {
            return _securities[securityId].Inactivated >= Time.StartOf(day);
        }

        public int NextSecurity(ref Rng rng, int day)
        {
            var count = SecuritiesBefore(day);
            int id;
            do
            {
                id = rng.Next(count);
            } while (!IsActive(id, day));
            return id;
        }

        public void WriteSymbol(Utf8Buffer buffer, int securityId)
        {
            Span<byte> symbol = stackalloc byte[SymbolLength];
            var value = securityId * _symbolMultiplier % _symbolRange;
            for (int i = SymbolLength - 1; i >= 0; i--)
            {
                symbol[i] = (byte)('A' + value % 26);
                value /= 26;
            }
            buffer.Add(symbol);
        }

        private Quarter[] CreateQuarters()
        {
            var last = DateOnly.FromDayNumber(_model.LastHistoricalDay);
            var count = (last.Year - _model.FinwireFirstYear) * 4 + (last.Month + 2) / 3;
            var quarters = new Quarter[count];
            // The first quarter has additional companies and no securities
            var initialCompanies = Math.Max(5, _model.Companies / 800);
            int number = 0;

            for (int q = 0; q < count; q++)
            {
                var start = new DateOnly(_model.FinwireFirstYear, 1, 1).AddMonths(q * 3);
                var startTime = Time.StartOf(start.DayNumber);
                var endTime = Math.Min(Time.StartOf(start.AddMonths(3).DayNumber), _model.HistoryEnd);
                var companiesAtStart = _companies.Count;

                var companyRows = Part(_model.Companies, q, count) + (q == 0 ? initialCompanies : 0);
                var securityRows = q == 0 ? 0 : Part(_model.Securities, q - 1, count - 1);
                var total = companyRows + securityRows;
                var postings = new Posting[total];
                int companiesWritten = 0;
                for (int i = 0; i < total; i++)
                {
                    var rng = new Rng(_model.Seed, RandomStream.CompanyEvent, number);
                    var time = startTime + (long)((i + rng.NextDouble()) / total * (endTime - startTime));
                    var isCompany = (long)(i + 1) * companyRows / total > companiesWritten;
                    if (isCompany)
                    {
                        companiesWritten++;
                    }
                    postings[i] = CreatePosting(isCompany ? _companies : _securities, !isCompany, time, number, ref rng);
                    number++;
                }
                quarters[q] = new Quarter(start.Year, (start.Month + 2) / 3, startTime, endTime, companiesAtStart, postings);
            }
            return quarters;
        }

        private static int Part(int total, int index, int count)
        {
            return (int)((long)total * (index + 1) / count - (long)total * index / count);
        }

        private Posting CreatePosting(List<Entity> entities, bool isSecurity, long time, int number, ref Rng rng)
        {
            if (entities.Count > 20 && rng.Chance(UpdateShare))
            {
                var id = NextActive(entities, ref rng);
                ref var entity = ref CollectionsMarshal.AsSpan(entities)[id];
                var isInactive = rng.Chance(0.68);
                if (isInactive)
                {
                    entity.Inactivated = time;
                }
                return new Posting(isSecurity, time, id, entity.CompanyId, number, isInactive);
            }

            var companyId = isSecurity ? NextActive(_companies, ref rng) : -1;
            entities.Add(new Entity() { Created = time, Inactivated = long.MaxValue, CompanyId = companyId });
            return new Posting(isSecurity, time, entities.Count - 1, companyId, number, false);
        }

        private static int NextActive(List<Entity> entities, ref Rng rng)
        {
            int id;
            do
            {
                id = rng.Next(entities.Count);
            } while (entities[id].Inactivated != long.MaxValue);
            return id;
        }

        public void Write(OutputDirectory output)
        {
            // The files grow with time, start with the largest
            Parallel.For(0, _quarters.Length, new ParallelOptions() { MaxDegreeOfParallelism = output.Parallelism }, i =>
            {
                WriteQuarter(output, _quarters[_quarters.Length - 1 - i]);
            });
        }

        private void WriteQuarter(OutputDirectory output, Quarter quarter)
        {
            using var file = output.Create(1, $"FINWIRE{quarter.Year}Q{quarter.Number}");
            var buffer = new Utf8Buffer();

            foreach (var (companyId, values) in GetFinancials(quarter))
            {
                WriteFinancial(buffer, quarter, companyId, values);
                if (buffer.Length > 4_000_000)
                {
                    file.Append(buffer);
                }
            }
            foreach (var posting in quarter.Postings)
            {
                if (posting.IsSecurity)
                {
                    WriteSecurity(buffer, posting);
                }
                else
                {
                    WriteCompany(buffer, posting);
                }
            }
            file.Append(buffer);
        }

        /// <summary>
        /// All companies that existed before the quarter and are active report once
        /// </summary>
        private IEnumerable<(int CompanyId, FinancialValues Values)> GetFinancials(Quarter quarter)
        {
            if (quarter.CompaniesAtStart == 0)
            {
                yield break;
            }
            var rng = new Rng(_model.Seed, RandomStream.Permutation, quarter.Id);
            var order = new Permutation(quarter.CompaniesAtStart, ref rng);
            for (int i = 0; i < quarter.CompaniesAtStart; i++)
            {
                var companyId = (int)order.Map(i);
                if (HasFinancial(quarter, companyId))
                {
                    yield return (companyId, new FinancialValues(_model.Seed, quarter, i, companyId));
                }
            }
        }

        private bool HasFinancial(in Quarter quarter, int companyId)
        {
            return companyId < quarter.CompaniesAtStart && _companies[companyId].Inactivated > quarter.Start;
        }

        private void WriteCompanyName(Utf8Buffer b, int companyId)
        {
            var rng = new Rng(_model.Seed, RandomStream.Company, companyId);
            b.AddLetters(ref rng, 10, 60);
        }

        private void WriteCompany(Utf8Buffer b, Posting posting)
        {
            var values = new CompanyValues(_model.Seed, posting);
            var address = values.Address;

            b.AddCompactTimestamp(posting.Time).Add("CMP");
            var start = b.Length;
            WriteCompanyName(b, posting.Id);
            b.PadColumn(start, 60).AddPadded(posting.Id, 10).Add(posting.Status);
            ReferenceData.WriteIndustryId(b, values.Industry);
            b.AddColumn(values.Rating, 4);
            start = b.Length;
            if (values.FoundedDay.HasValue)
            {
                b.AddCompactDate(values.FoundedDay.Value);
            }
            b.PadColumn(start, 8);
            start = b.Length;
            address.WriteLine1(b);
            b.PadColumn(start, 80);
            start = b.Length;
            address.WriteLine2(b);
            b.PadColumn(start, 80);
            start = b.Length;
            address.WritePostalCode(b);
            b.PadColumn(start, 12).AddColumn(address.City, 25).AddColumn(address.Region, 20).AddColumn(values.Country, 24);
            start = b.Length;
            WriteCeo(b, values.Ceo);
            b.PadColumn(start, 46);
            start = b.Length;
            values.WriteDescription(b);
            b.PadColumn(start, 150);
            b.EndRow();
        }

        private static void WriteCeo(Utf8Buffer b, PersonName ceo)
        {
            ceo.WriteFirst(b);
            b.Add(' ');
            ceo.WriteLast(b);
        }

        private void WriteSecurity(Utf8Buffer b, Posting posting)
        {
            var values = new SecurityValues(_model.Seed, posting, _securities[posting.Id].Created);

            b.AddCompactTimestamp(posting.Time).Add("SEC");
            WriteSymbol(b, posting.Id);
            b.AddColumn(values.IssueType, 6).Add(posting.Status);
            var start = b.Length;
            values.WriteName(b);
            b.PadColumn(start, 70).AddColumn(values.Exchange, 6);
            start = b.Length;
            b.Add(values.Shares).PadColumn(start, 13).AddCompactDate(values.FirstTradeDay).AddCompactDate(values.FirstTradeOnExchangeDay);
            b.AddCentsRight(values.DividendCents, 12);
            WriteCompanyReference(b, posting.CompanyId, values.ReferenceRng);
            b.EndRow();
        }

        private void WriteFinancial(Utf8Buffer b, Quarter quarter, int companyId, in FinancialValues values)
        {
            b.AddCompactTimestamp(values.Time).Add("FIN").Add(quarter.Year).Add(quarter.Number)
                .AddCompactDate(Time.DayOf(quarter.Start)).AddCompactDate(Time.DayOf(values.Time))
                .AddCentsRight(values.Revenue, 17).AddCentsRight(values.Earnings, 17)
                .AddCentsRight(values.Eps, 12).AddCentsRight(values.DilutedEps, 12)
                .AddCentsRight(values.Margin, 12)
                .AddCentsRight(values.Inventory, 17)
                .AddCentsRight(values.Assets, 17)
                .AddCentsRight(values.Liabilities, 17)
                .AddRight(values.Shares, 13).AddRight(values.DilutedShares, 13);
            WriteCompanyReference(b, companyId, values.ReferenceRng);
            b.EndRow();
        }

        private void WriteCompanyReference(Utf8Buffer b, int companyId, Rng rng)
        {
            if (rng.Chance(0.5))
            {
                b.AddPadded(companyId, 10);
            }
            else
            {
                var start = b.Length;
                WriteCompanyName(b, companyId);
                b.PadColumn(start, 60);
            }
        }
    }
}
