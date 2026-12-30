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
    internal sealed partial class FinwireGenerator
    {
        // The days when a company or security changed, the index is the id.
        private List<int>[] _companyChanges = [];
        private List<int>[] _securityChanges = [];
        // Ordered by time, the index is the id.
        private List<Posting>[] _companyPostings = [];
        private List<Posting>[] _securityPostings = [];

        /// <summary>
        /// Writes the symbol and the effective date of the security on the given day
        /// </summary>
        public void WriteSecurityReference(Utf8Buffer b, int securityId, int day)
        {
            WriteSymbol(b, securityId);
            // A new version of the company also creates a new version of the security
            b.Add('|').AddDate(Math.Max(VersionDay(_securityChanges[securityId], day), CompanyVersionDay(securityId, day)));
        }

        /// <summary>
        /// Writes the id and the effective date of the company that has issued the security
        /// </summary>
        public void WriteCompanyReference(Utf8Buffer b, int securityId, int day)
        {
            b.AddPadded(_securities[securityId].CompanyId, 10).Add('|').AddDate(CompanyVersionDay(securityId, day));
        }

        /// <summary>
        /// The dividend in cents of the security version on the given day
        /// </summary>
        public int DividendOn(int securityId, int day)
        {
            return new SecurityValues(_model.Seed, LatestPosting(_securityPostings[securityId], day), _securities[securityId].Created).DividendCents;
        }

        /// <summary>
        /// The sum in cents of the earnings per share that the company has reported for the four quarters before the quarter of the day
        /// </summary>
        public int EarningsPerShareBefore(int securityId, int day)
        {
            var date = DateOnly.FromDayNumber(day);
            var index = (date.Year - _model.FinwireFirstYear) * 4 + (date.Month - 1) / 3;
            var companyId = _securities[securityId].CompanyId;
            int sum = 0;
            for (int i = Math.Max(0, index - 4); i < Math.Min(index, _quarters.Length); i++)
            {
                if (HasFinancial(_quarters[i], companyId))
                {
                    // The position only affects the time
                    sum += new FinancialValues(_model.Seed, _quarters[i], 0, companyId).Eps;
                }
            }
            return sum;
        }

        private int CompanyVersionDay(int securityId, int day)
        {
            return VersionDay(_companyChanges[_securities[securityId].CompanyId], day);
        }

        private static int VersionDay(List<int> days, int day)
        {
            return days[ExpectedRows.FindVersion(days, day, x => x)];
        }

        /// <summary>
        /// Must be called before the expected output is written
        /// </summary>
        public void CreateVersions()
        {
            _companyChanges = _companies.Select(_ => new List<int>()).ToArray();
            _securityChanges = _securities.Select(_ => new List<int>()).ToArray();
            _companyPostings = _companies.Select(_ => new List<Posting>()).ToArray();
            _securityPostings = _securities.Select(_ => new List<Posting>()).ToArray();
            foreach (var posting in _quarters.SelectMany(x => x.Postings))
            {
                (posting.IsSecurity ? _securityChanges : _companyChanges)[posting.Id].Add(Time.DayOf(posting.Time));
                (posting.IsSecurity ? _securityPostings : _companyPostings)[posting.Id].Add(posting);
            }
        }

        /// <summary>
        /// Writes the companies, securities and financials. They only change in the first batch.
        /// </summary>
        public void WriteExpected(OutputDirectory output)
        {
            WriteExpectedCompanies(output);
            WriteExpectedSecurities(output);
            WriteExpectedFinancials(output);
        }

        private void WriteExpectedCompanies(OutputDirectory output)
        {
            using var file = output.CreateExpected("DimCompany.txt", "FirstBatch|LastBatch|EffectiveDate|EndDate|IsCurrent|CompanyID|Status|Name|Industry|SPRating|isLowGrade|CEO|AddressLine1|AddressLine2|PostalCode|City|StateProv|Country|Description|FoundingDate|BatchID");
            var buffer = new Utf8Buffer();
            for (int id = 0; id < _companyPostings.Length; id++)
            {
                WriteVersions(file, buffer, _companyChanges[id].Distinct().ToList(), day =>
                {
                    var posting = LatestPosting(_companyPostings[id], day);
                    var values = new CompanyValues(_model.Seed, posting);
                    var address = values.Address;
                    buffer.AddPadded(id, 10).Add('|').Add(ReferenceData.StatusName(posting.Status)).Add('|');
                    WriteCompanyName(buffer, id);
                    buffer.Add('|');
                    ReferenceData.WriteIndustryName(buffer, values.Industry);
                    buffer.Add('|');
                    if (values.HasValidRating)
                    {
                        buffer.Add(values.Rating).Add('|').Add(values.Rating.StartsWith('A') || values.Rating.StartsWith("BBB", StringComparison.Ordinal) ? "false" : "true");
                    }
                    else
                    {
                        buffer.Add('|');
                    }
                    buffer.Add('|');
                    WriteCeo(buffer, values.Ceo);
                    buffer.Add('|');
                    address.WriteLine1(buffer);
                    buffer.Add('|');
                    address.WriteLine2(buffer);
                    buffer.Add('|');
                    address.WritePostalCode(buffer);
                    buffer.Add('|').Add(address.City).Add('|').Add(address.Region).Add('|').Add(values.Country).Add('|');
                    values.WriteDescription(buffer);
                    buffer.Add('|');
                    if (values.FoundedDay.HasValue)
                    {
                        buffer.AddDate(values.FoundedDay.Value);
                    }
                    buffer.Add("|1");
                });
            }
            file.Append(buffer);
        }

        private void WriteExpectedSecurities(OutputDirectory output)
        {
            using var file = output.CreateExpected("DimSecurity.txt", "FirstBatch|LastBatch|EffectiveDate|EndDate|IsCurrent|Symbol|Issue|Status|Name|ExchangeID|CompanyID|CompanyEffectiveDate|SharesOutstanding|FirstTrade|FirstTradeOnExchange|Dividend|BatchID");
            var buffer = new Utf8Buffer();
            for (int id = 0; id < _securityPostings.Length; id++)
            {
                // A new version of the company also creates a new version of the security
                var firstDay = _securityChanges[id][0];
                var companyDays = _companyChanges[_securities[id].CompanyId].Where(x => x > firstDay);
                WriteVersions(file, buffer, _securityChanges[id].Concat(companyDays).Distinct().Order().ToList(), day =>
                {
                    var posting = LatestPosting(_securityPostings[id], day);
                    var values = new SecurityValues(_model.Seed, posting, _securities[id].Created);
                    WriteSymbol(buffer, id);
                    buffer.Add('|').Add(values.IssueType).Add('|').Add(ReferenceData.StatusName(posting.Status)).Add('|');
                    values.WriteName(buffer);
                    buffer.Add('|').Add(values.Exchange).Add('|');
                    WriteCompanyReference(buffer, id, day);
                    buffer.Add('|').Add(values.Shares).Add('|').AddDate(values.FirstTradeDay).Add('|').AddDate(values.FirstTradeOnExchangeDay)
                        .Add('|').AddCents(values.DividendCents).Add("|1");
                });
            }
            file.Append(buffer);
        }

        private void WriteExpectedFinancials(OutputDirectory output)
        {
            using var file = output.CreateExpected("Financial.txt", "FirstBatch|LastBatch|CompanyID|CompanyEffectiveDate|FI_YEAR|FI_QTR|FI_QTR_START_DATE|FI_REVENUE|FI_NET_EARN|FI_BASIC_EPS|FI_DILUT_EPS|FI_MARGIN|FI_INVENTORY|FI_ASSETS|FI_LIABILITY|FI_OUT_BASIC|FI_OUT_DILUT");
            var buffer = new Utf8Buffer();
            foreach (var quarter in _quarters)
            {
                foreach (var (companyId, values) in GetFinancials(quarter))
                {
                    ExpectedRows.Start(buffer, 1, null).AddPadded(companyId, 10).Add('|').AddDate(VersionDay(_companyChanges[companyId], Time.DayOf(values.Time)))
                        .Add('|').Add(quarter.Year).Add('|').Add(quarter.Number).Add('|').AddDate(Time.DayOf(quarter.Start))
                        .Add('|').AddCents(values.Revenue).Add('|').AddCents(values.Earnings).Add('|').AddCents(values.Eps).Add('|').AddCents(values.DilutedEps)
                        .Add('|').AddCents(values.Margin).Add('|').AddCents(values.Inventory).Add('|').AddCents(values.Assets).Add('|').AddCents(values.Liabilities)
                        .Add('|').Add(values.Shares).Add('|').Add(values.DilutedShares).EndRow();
                    if (buffer.Length > 4_000_000)
                    {
                        file.Append(buffer);
                    }
                }
            }
            file.Append(buffer);
        }

        /// <summary>
        /// Writes one row for each day in the list, all in the first batch.
        /// </summary>
        private static void WriteVersions(OutputFile file, Utf8Buffer buffer, List<int> days, Action<int> writeColumns)
        {
            for (int i = 0; i < days.Count; i++)
            {
                var day = days[i];
                var isCurrent = i == days.Count - 1;
                ExpectedRows.WriteVersion(buffer, 1, day, isCurrent ? null : 1, isCurrent ? 0 : days[i + 1], _ => writeColumns(day));
            }
            if (buffer.Length > 4_000_000)
            {
                file.Append(buffer);
            }
        }

        private static Posting LatestPosting(List<Posting> postings, int day)
        {
            return postings[ExpectedRows.FindVersion(postings, day, x => Time.DayOf(x.Time))];
        }
    }
}
