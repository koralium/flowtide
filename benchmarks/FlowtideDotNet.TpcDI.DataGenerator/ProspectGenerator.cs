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
    /// Creates Prospect.csv, which contains the full list of prospects in each batch where only a few rows have changed.
    /// Around 30 percent of the prospects have the same name and address as a customer, but often with different casing.
    /// </summary>
    internal sealed partial class ProspectGenerator
    {
        private const double ReplacedShare = 0.0012;
        private const double ChangedShare = 0.0008;

        private record struct Prospect
        {
            public int CustomerId;
            // Increased when the prospect is replaced with a new prospect
            public int Generation;
            public int DetailVersion;
        }

        /// <summary>
        /// The columns after the address, each of them is missing in 5 percent of the rows.
        /// </summary>
        private readonly struct ProspectDetails
        {
            private readonly bool _hasPhone, _hasEmployer;
            private readonly int _phoneArea, _phoneStart, _phoneEnd;
            private readonly PersonName _employer;

            public ProspectDetails(ref Rng rng)
            {
                _hasPhone = HasValue(ref rng);
                if (_hasPhone)
                {
                    _phoneArea = rng.Between(100, 999);
                    _phoneStart = rng.Next(1000);
                    _phoneEnd = rng.Next(10000);
                }
                Income = Optional(ref rng, 0, 450_000);
                NumberCars = Optional(ref rng, 0, 5);
                NumberChildren = Optional(ref rng, 0, 5);
                MaritalStatus = Optional(ref rng, "SMDWU");
                Age = Optional(ref rng, 1, 100);
                CreditRating = Optional(ref rng, 300, 850);
                OwnOrRentFlag = Optional(ref rng, "ORU");
                _hasEmployer = HasValue(ref rng);
                if (_hasEmployer)
                {
                    _employer = new PersonName(ref rng, 0);
                    EmployerIsIncorporated = rng.Chance(0.001);
                }
                NumberCreditCards = Optional(ref rng, 0, 9);
                NetWorth = Optional(ref rng, -50_000, 4_000_000);
            }

            public int? Income { get; }

            public int? NumberCars { get; }

            public int? NumberChildren { get; }

            public char? MaritalStatus { get; }

            public int? Age { get; }

            public int? CreditRating { get; }

            public char? OwnOrRentFlag { get; }

            /// <summary>
            /// The name of the employer contains a comma, so it needs quotes in the csv file.
            /// </summary>
            public bool EmployerIsIncorporated { get; }

            public int? NumberCreditCards { get; }

            public int? NetWorth { get; }

            public void WritePhone(Utf8Buffer b)
            {
                if (_hasPhone)
                {
                    b.Add("1-").Add(_phoneArea).Add('-').AddPadded(_phoneStart, 3).Add('-').AddPadded(_phoneEnd, 4);
                }
            }

            public void WriteEmployer(Utf8Buffer b)
            {
                if (_hasEmployer)
                {
                    _employer.WriteLast(b);
                    b.Add(EmployerIsIncorporated ? ", Inc." : " & Co");
                }
            }

            private static bool HasValue(ref Rng rng)
            {
                return rng.Chance(0.95);
            }

            private static int? Optional(ref Rng rng, int min, int max)
            {
                return HasValue(ref rng) ? rng.Between(min, max) : null;
            }

            private static char? Optional(ref Rng rng, string values)
            {
                return HasValue(ref rng) ? values[rng.Next(values.Length)] : null;
            }
        }

        private readonly ScaleModel _model;
        private readonly CustomerGenerator _customers;
        private readonly Prospect[] _prospects;

        public ProspectGenerator(ScaleModel model, CustomerGenerator customers)
        {
            _model = model;
            _customers = customers;
            _prospects = new Prospect[model.Prospects];
            CreateProspects();
        }

        private void CreateProspects()
        {
            var rng = new Rng(_model.Seed, RandomStream.ProspectChange, 0);
            var order = new Permutation(_prospects.Length, ref rng);
            for (int i = 0; i < _prospects.Length; i++)
            {
                var customerId = (int)order.Map(i);
                _prospects[i] = new Prospect() { CustomerId = customerId < _customers.HistoricalCustomers ? customerId : -1 };
            }
        }

        /// <summary>
        /// Must be called after the customers of the batch have been written, matching prospects follow the address of the customer.
        /// </summary>
        public void WriteBatch(OutputDirectory output, int batch)
        {
            if (batch > 1)
            {
                ChangeProspects(batch);
            }
            output.WriteRows(batch, "Prospect.csv", _prospects.Length, 20_000, (i, b) => WriteRow(b, (int)i));
        }

        private void ChangeProspects(int batch)
        {
            var rng = new Rng(_model.Seed, RandomStream.ProspectChange, batch);
            var replaced = (int)Math.Ceiling(_prospects.Length * ReplacedShare);
            var firstNewCustomer = _model.NewCustomersPerBatch * (batch - 2) + _customers.HistoricalCustomers;
            for (int i = 0; i < replaced; i++)
            {
                ref var prospect = ref _prospects[rng.Next(_prospects.Length)];
                prospect.Generation++;
                prospect.DetailVersion = 0;
                // Some of the new prospects are also new customers
                prospect.CustomerId = i % 3 == 0 && i / 3 < _model.NewCustomersPerBatch ? firstNewCustomer + i / 3 : -1;
            }
            var changed = (int)Math.Ceiling(_prospects.Length * ChangedShare);
            for (int i = 0; i < changed; i++)
            {
                _prospects[rng.Next(_prospects.Length)].DetailVersion++;
            }
        }

        private void WriteRow(Utf8Buffer b, int index)
        {
            var prospect = _prospects[index];
            WriteIdentity(b, index, prospect, prospect.CustomerId >= 0 ? _customers.AddressOf(prospect.CustomerId) : default, ',');
            b.Add(',');
            var rng = new Rng(_model.Seed, RandomStream.ProspectDetail, index, prospect.Generation * 1000 + prospect.DetailVersion);
            var details = new ProspectDetails(ref rng);
            details.WritePhone(b);
            b.Add(',').AddOptional(details.Income).Add(',').AddOptional(details.NumberCars).Add(',').AddOptional(details.NumberChildren).Add(',')
                .AddOptional(details.MaritalStatus).Add(',').AddOptional(details.Age).Add(',').AddOptional(details.CreditRating).Add(',')
                .AddOptional(details.OwnOrRentFlag).Add(',');
            var needsQuotes = details.EmployerIsIncorporated;
            if (needsQuotes)
            {
                b.Add('"');
            }
            details.WriteEmployer(b);
            if (needsQuotes)
            {
                b.Add('"');
            }
            b.Add(',').AddOptional(details.NumberCreditCards).Add(',').AddOptional(details.NetWorth).EndRow();
        }

        /// <summary>
        /// Writes the columns from AgencyID to Country. The address is only used if the prospect has the same name and address as a customer.
        /// </summary>
        private void WriteIdentity(Utf8Buffer b, int index, in Prospect prospect, in PostalAddress customerAddress, char separator)
        {
            var identity = new Rng(_model.Seed, RandomStream.ProspectIdentity, index, prospect.Generation);
            var nameCasing = identity.Next(3);
            var addressCasing = identity.Next(3);
            var agencyNumber = (long)prospect.Generation * _prospects.Length + index;

            if (prospect.CustomerId >= 0)
            {
                WriteCustomerIdentity(b, prospect.CustomerId, customerAddress, agencyNumber, nameCasing, addressCasing, separator, ref identity);
            }
            else
            {
                WriteRandomIdentity(b, agencyNumber, nameCasing, addressCasing, separator, ref identity);
            }
        }

        private void WriteCustomerIdentity(Utf8Buffer b, int customerId, in PostalAddress address, long agencyNumber, int nameCasing, int addressCasing, char separator, ref Rng rng)
        {
            var name = _customers.NameOf(customerId);

            var start = b.Length;
            b.Add(name.LastNamePrefix.Substring(0, 3)).Add(agencyNumber).Add(separator);
            name.WriteLast(b);
            b.Add(separator);
            name.WriteFirst(b);
            b.Add(separator);
            name.WriteMiddleInitial(b);
            ApplyCasing(b, start, nameCasing);
            b.Add(separator);
            WriteGender(b, ref rng);
            b.Add(separator);
            start = b.Length;
            address.WriteLine1(b);
            b.Add(separator);
            address.WriteLine2(b);
            b.Add(separator);
            address.WritePostalCode(b);
            ApplyCasing(b, start, addressCasing);
            b.Add(separator).Add(address.City).Add(separator).Add(address.Region).Add(separator).Add(address.Country);
        }

        /// <summary>
        /// Prospects that are not customers have random text as name and address
        /// </summary>
        private static void WriteRandomIdentity(Utf8Buffer b, long agencyNumber, int nameCasing, int addressCasing, char separator, ref Rng rng)
        {
            var place = new PostalAddress(ref rng);

            var start = b.Length;
            // The id starts with the same letters as the last name, so use a copy of the random generator.
            var prefix = rng;
            b.AddLetters(ref prefix, 3, 3).Add(agencyNumber).Add(separator);
            b.AddLetters(ref rng, 5, 25).Add(separator).AddLetters(ref rng, 5, 20).Add(separator);
            if (rng.Chance(0.44))
            {
                b.Add((char)('A' + rng.Next(26)));
            }
            ApplyCasing(b, start, nameCasing);
            b.Add(separator);
            WriteGender(b, ref rng);
            b.Add(separator);
            start = b.Length;
            b.AddLetters(ref rng, 5, 80).Add(separator).AddLetters(ref rng, 5, 80).Add(separator).AddLetters(ref rng, 5, 12);
            ApplyCasing(b, start, addressCasing);
            b.Add(separator).Add(place.City).Add(separator).Add(place.Region).Add(separator).Add(place.Country);
        }

        private static void WriteGender(Utf8Buffer b, ref Rng rng)
        {
            if (rng.Chance(0.48))
            {
                b.Add("MFmf"[rng.Next(4)]);
            }
        }

        private static void ApplyCasing(Utf8Buffer b, int start, int casing)
        {
            if (casing == 1)
            {
                b.ToUpper(start);
            }
            else if (casing == 2)
            {
                b.ToLower(start);
            }
        }
    }
}
