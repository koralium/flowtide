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
    internal sealed partial class ProspectGenerator
    {
        private const int ProspectsPerChunk = 5000;

        /// <summary>
        /// The values of a prospect from a batch until its next version
        /// </summary>
        private readonly record struct ProspectVersion(int Batch, Prospect State, int AddressVersion);

        // The index is the position in the file, which is used by a new prospect when the earlier one is replaced.
        private List<ProspectVersion>[] _versions = [];
        private readonly Dictionary<int, int> _indexOfCustomer = new();

        /// <summary>
        /// Repeats the changes of all batches. Must be called after the versions of customers have been created.
        /// </summary>
        public void CreateVersions()
        {
            _versions = _prospects.Select(_ => new List<ProspectVersion>()).ToArray();
            CreateProspects();
            for (int batch = 1; batch <= _model.LastBatch; batch++)
            {
                if (batch > 1)
                {
                    ChangeProspects(batch);
                }
                for (int i = 0; i < _prospects.Length; i++)
                {
                    var prospect = _prospects[i];
                    var addressVersion = prospect.CustomerId >= 0 ? _customers.StateAfter(prospect.CustomerId, batch).AddressVersion : 0;
                    var versions = _versions[i];
                    if (versions.Count == 0 || versions[^1].State != prospect || versions[^1].AddressVersion != addressVersion)
                    {
                        versions.Add(new ProspectVersion(batch, prospect, addressVersion));
                        if (prospect.CustomerId >= 0)
                        {
                            _indexOfCustomer[prospect.CustomerId] = i;
                        }
                    }
                }
            }
        }

        /// <summary>
        /// Returns the batches after the given batch where the prospect of the customer has changed
        /// </summary>
        public IEnumerable<int> ChangesAfter(int customerId, int batch)
        {
            return _indexOfCustomer.TryGetValue(customerId, out var index)
                ? _versions[index].Where(x => x.State.CustomerId == customerId && x.Batch > batch).Select(x => x.Batch)
                : [];
        }

        /// <summary>
        /// Writes the columns in DimCustomer that come from the prospect with the same name and address, they are empty if there is none.
        /// </summary>
        public void WriteCustomerColumns(Utf8Buffer b, int customerId, int addressVersion, int batch)
        {
            if (_indexOfCustomer.TryGetValue(customerId, out var index))
            {
                // A prospect that is no longer in the file still has its latest values
                var version = _versions[index].FindLast(x => x.State.CustomerId == customerId && x.Batch <= batch);
                if (version.Batch > 0 && version.AddressVersion == addressVersion)
                {
                    var details = DetailsOf(index, version.State);
                    WriteAgencyId(b, index, version);
                    b.Add('|').AddOptional(details.CreditRating).Add('|').AddOptional(details.NetWorth).Add('|');
                    WriteMarketingNameplate(b, details);
                    return;
                }
            }
            b.Add("|||");
        }

        public void WriteExpected(OutputDirectory output)
        {
            using var file = output.CreateExpected("Prospect.txt", "FirstBatch|LastBatch|AgencyID|LastName|FirstName|MiddleInitial|Gender|AddressLine1|AddressLine2|PostalCode|City|State|Country|Phone|Income|NumberCars|NumberChildren|MaritalStatus|Age|CreditRating|OwnOrRentFlag|Employer|NumberCreditCards|NetWorth|MarketingNameplate|SK_RecordDateID|SK_UpdateDateID|BatchID|IsCustomer");
            output.WriteChunks((_versions.Length + ProspectsPerChunk - 1) / ProspectsPerChunk, [file], (chunk, buffers) =>
            {
                var first = (int)chunk * ProspectsPerChunk;
                for (int index = first; index < Math.Min(_versions.Length, first + ProspectsPerChunk); index++)
                {
                    foreach (var versions in _versions[index].GroupBy(x => x.State.Generation))
                    {
                        WriteExpectedProspect(buffers[0], index, versions.ToList());
                    }
                }
            });
        }

        private void WriteExpectedProspect(Utf8Buffer b, int index, List<ProspectVersion> versions)
        {
            // The prospect stays in the table when it is replaced in the file
            var replaced = _versions[index].Find(x => x.State.Generation > versions[0].State.Generation);
            var lastInFile = replaced.Batch > 0 ? replaced.Batch - 1 : _model.LastBatch;

            // The row changes in every batch, since it has the date of the last file with the prospect.
            var firstBatch = versions[0].Batch;
            var row = RowAfter(firstBatch);
            for (int batch = firstBatch + 1; batch <= _model.LastBatch; batch++)
            {
                var next = RowAfter(batch);
                if (next != row)
                {
                    WriteRow(firstBatch, batch);
                    firstBatch = batch;
                    row = next;
                }
            }
            WriteRow(firstBatch, null);

            (ProspectVersion Version, int RecordBatch, bool IsCustomer) RowAfter(int batch)
            {
                var version = versions.FindLast(x => x.Batch <= batch);
                var isCustomer = false;
                if (version.State.CustomerId >= 0)
                {
                    var customer = _customers.StateAfter(version.State.CustomerId, batch);
                    isCustomer = !customer.IsInactive && customer.AddressVersion == version.AddressVersion;
                }
                return (version, Math.Min(batch, lastInFile), isCustomer);
            }

            void WriteRow(int fromBatch, int? replacedInBatch)
            {
                var (version, recordBatch, isCustomer) = row;
                var details = DetailsOf(index, version.State);
                ExpectedRows.Start(b, fromBatch, replacedInBatch);
                WriteIdentity(b, index, version, '|');
                b.Add('|');
                details.WritePhone(b);
                b.Add('|').AddOptional(details.Income).Add('|').AddOptional(details.NumberCars).Add('|').AddOptional(details.NumberChildren).Add('|')
                    .AddOptional(details.MaritalStatus).Add('|').AddOptional(details.Age).Add('|').AddOptional(details.CreditRating).Add('|')
                    .AddOptional(details.OwnOrRentFlag).Add('|');
                details.WriteEmployer(b);
                b.Add('|').AddOptional(details.NumberCreditCards).Add('|').AddOptional(details.NetWorth).Add('|');
                WriteMarketingNameplate(b, details);
                b.Add('|').AddCompactDate(_model.BatchDay(recordBatch)).Add('|').AddCompactDate(_model.BatchDay(version.Batch)).Add('|').Add(version.Batch)
                    .Add('|').Add(isCustomer ? "true" : "false").EndRow();
            }
        }

        private void WriteIdentity(Utf8Buffer b, int index, in ProspectVersion version, char separator)
        {
            var customerId = version.State.CustomerId;
            WriteIdentity(b, index, version.State, customerId >= 0 ? _customers.AddressOf(customerId, version.AddressVersion) : default, separator);
        }

        private void WriteAgencyId(Utf8Buffer b, int index, in ProspectVersion version)
        {
            // It is the first column of the identity
            var identity = new Utf8Buffer();
            WriteIdentity(identity, index, version, '|');
            b.Add(identity.Written[..identity.Written.IndexOf((byte)'|')]);
        }

        private ProspectDetails DetailsOf(int index, in Prospect prospect)
        {
            var rng = new Rng(_model.Seed, RandomStream.ProspectDetail, index, prospect.Generation * 1000 + prospect.DetailVersion);
            return new ProspectDetails(ref rng);
        }

        private static void WriteMarketingNameplate(Utf8Buffer b, in ProspectDetails details)
        {
            // Comparisons with a missing value are false
            var tags = new List<string>();
            if (details.NetWorth > 1_000_000 || details.Income > 200_000)
            {
                tags.Add("HighValue");
            }
            if (details.NumberChildren > 3 || details.NumberCreditCards > 5)
            {
                tags.Add("Expenses");
            }
            if (details.Age > 45)
            {
                tags.Add("Boomer");
            }
            if (details.Income < 50_000 || details.CreditRating < 600 || details.NetWorth < 100_000)
            {
                tags.Add("MoneyAlert");
            }
            if (details.NumberCars > 3 || details.NumberCreditCards > 7)
            {
                tags.Add("Spender");
            }
            if (details.Age < 25 && details.NetWorth > 1_000_000)
            {
                tags.Add("Inherited");
            }
            b.Add(string.Join('+', tags));
        }
    }
}
