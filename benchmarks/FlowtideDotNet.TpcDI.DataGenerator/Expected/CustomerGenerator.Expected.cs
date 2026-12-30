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
    internal sealed partial class CustomerGenerator
    {
        private readonly record struct CustomerVersion(int Batch, int Day, Customer State, int Tier);

        private readonly record struct AccountVersion(int Batch, int Day, int CustomerDay, Account State, bool IsInactive);

        // The index is the customer or account id
        private readonly List<List<CustomerVersion>> _customerVersions = new();
        private readonly List<List<AccountVersion>> _accountVersions = new();

        /// <summary>
        /// The effective date of the customer version on the given day
        /// </summary>
        public int CustomerVersionDay(int customerId, int day)
        {
            var versions = _customerVersions[customerId];
            return versions[ExpectedRows.FindVersion(versions, day, x => x.Day)].Day;
        }

        /// <summary>
        /// The state of the customer after the given batch
        /// </summary>
        public (int AddressVersion, bool IsInactive) StateAfter(int customerId, int batch)
        {
            var state = _customerVersions[customerId].FindLast(x => x.Batch <= batch).State;
            return (state.AddressVersion, state.IsInactive);
        }

        /// <summary>
        /// Writes the natural keys and effective dates of the account on the given day and its customer
        /// </summary>
        public void WriteAccountReference(Utf8Buffer b, int accountId, int day)
        {
            var version = AccountOn(accountId, day);
            b.Add(accountId).Add('|').AddDate(version.Day).Add('|').Add(version.State.CustomerId).Add('|').AddDate(version.CustomerDay);
        }

        public int BrokerOn(int accountId, int day)
        {
            return BrokerOf(accountId, AccountOn(accountId, day).State.BrokerVersion);
        }

        private AccountVersion AccountOn(int accountId, int day)
        {
            var versions = _accountVersions[accountId];
            return versions[ExpectedRows.FindVersion(versions, day, x => x.Day)];
        }

        /// <summary>
        /// Must be called after the versions of customers and prospects have been created
        /// </summary>
        public void WriteExpected(OutputDirectory output, ProspectGenerator prospects)
        {
            var buffer = new Utf8Buffer();
            using var customerFile = output.CreateExpected("DimCustomer.txt", "FirstBatch|LastBatch|EffectiveDate|EndDate|IsCurrent|CustomerID|TaxID|Status|LastName|FirstName|MiddleInitial|Gender|Tier|DOB|AddressLine1|AddressLine2|PostalCode|City|StateProv|Country|Phone1|Phone2|Phone3|Email1|Email2|NationalTaxRateDesc|NationalTaxRate|LocalTaxRateDesc|LocalTaxRate|BatchID|AgencyID|CreditRating|NetWorth|MarketingNameplate");
            for (int id = 0; id < _customerVersions.Count; id++)
            {
                var versions = _customerVersions[id];
                for (int i = 0; i < versions.Count; i++)
                {
                    var version = versions[i];
                    var next = i + 1 < versions.Count ? versions[i + 1] : (CustomerVersion?)null;
                    // The current version always has the latest values of the prospect, so it also changes when the prospect changes.
                    var changes = prospects.ChangesAfter(id, version.Batch).Where(x => next == null || x < next.Value.Batch).Prepend(version.Batch).ToArray();
                    ExpectedRows.WriteVersion(buffer, changes, version.Day, next?.Batch, next?.Day ?? 0, (b, batch) =>
                    {
                        WriteExpectedCustomer(b, id, in version);
                        b.Add('|');
                        if (batch.HasValue)
                        {
                            prospects.WriteCustomerColumns(b, id, version.State.AddressVersion, batch.Value);
                        }
                        else
                        {
                            b.Add("|||");
                        }
                    });
                }
                customerFile.Append(buffer);
            }

            using var accountFile = output.CreateExpected("DimAccount.txt", "FirstBatch|LastBatch|EffectiveDate|EndDate|IsCurrent|AccountID|CustomerID|CustomerEffectiveDate|BrokerID|Status|AccountDesc|TaxStatus|BatchID");
            for (int id = 0; id < _accountVersions.Count; id++)
            {
                var versions = _accountVersions[id];
                for (int i = 0; i < versions.Count; i++)
                {
                    var version = versions[i];
                    var next = i + 1 < versions.Count ? versions[i + 1] : (AccountVersion?)null;
                    ExpectedRows.WriteVersion(buffer, version.Batch, version.Day, next?.Batch, next?.Day ?? 0, b => WriteExpectedAccount(b, id, in version));
                }
                accountFile.Append(buffer);
            }
        }

        /// <summary>
        /// Must be called after all batches have been written
        /// </summary>
        public void CreateVersions()
        {
            var accountsOfCustomer = new List<List<int>>();
            foreach (var (batch, action) in _history.Select(x => (1, x)).Concat(_incrementalActions))
            {
                var day = Time.DayOf(action.Time);

                if (action.Type is ActionType.New or ActionType.UpdateCustomer or ActionType.Inactivate)
                {
                    if (action.Type == ActionType.New)
                    {
                        _customerVersions.Add(new());
                        accountsOfCustomer.Add(new());
                    }
                    var versions = _customerVersions[action.CustomerId];
                    // Events in the first batch do not have the tier if it is missing, which keeps the earlier value.
                    // The incremental batches have complete rows, where a missing tier removes the value.
                    var tier = TierOf(action.CustomerId, action.Customer.TierVersion);
                    if (batch == 1 && tier < 0 && versions.Count > 0)
                    {
                        tier = versions[^1].Tier;
                    }
                    SetVersion(versions, new CustomerVersion(batch, day, action.Customer, tier), x => x.Day);

                    // The accounts refer to the customer version, so they also get a new version.
                    foreach (var accountId in accountsOfCustomer[action.CustomerId])
                    {
                        var accounts = _accountVersions[accountId];
                        var current = accounts[^1];
                        SetVersion(accounts, current with
                        {
                            Batch = batch,
                            Day = day,
                            CustomerDay = day,
                            IsInactive = current.IsInactive || action.Type == ActionType.Inactivate
                        }, x => x.Day);
                    }
                }
                if (action.AccountId >= 0)
                {
                    var isNew = action.Type is ActionType.New or ActionType.AddAccount;
                    if (isNew)
                    {
                        _accountVersions.Add(new());
                        accountsOfCustomer[action.CustomerId].Add(action.AccountId);
                    }
                    var accounts = _accountVersions[action.AccountId];
                    var isInactive = action.Type == ActionType.CloseAccount || (!isNew && accounts[^1].IsInactive);
                    SetVersion(accounts, new AccountVersion(batch, day, _customerVersions[action.CustomerId][^1].Day, action.Account, isInactive), x => x.Day);
                }
            }
        }

        /// <summary>
        /// Adds the version, or replaces the last version if it is from the same day.
        /// </summary>
        private static void SetVersion<T>(List<T> versions, T version, Func<T, int> getDay)
        {
            if (versions.Count > 0 && getDay(versions[^1]) == getDay(version))
            {
                versions[^1] = version;
                return;
            }
            versions.Add(version);
        }

        private void WriteExpectedCustomer(Utf8Buffer b, int id, in CustomerVersion version)
        {
            var identity = new Identity(_model, id);
            var address = AddressOf(id, version.State.AddressVersion);
            var contact = new Contact(_model, id, version.State.ContactVersion);

            b.Add(id).Add('|');
            identity.WriteTaxId(b);
            b.Add('|').Add(version.State.IsInactive ? "INACTIVE" : "ACTIVE").Add('|');
            identity.Name.WriteLast(b);
            b.Add('|');
            identity.Name.WriteFirst(b);
            b.Add('|');
            identity.Name.WriteMiddleInitial(b);
            b.Add('|').Add(identity.Gender switch
            {
                'M' or 'm' => 'M',
                'F' or 'f' => 'F',
                _ => 'U'
            }).Add('|');
            if (version.Tier >= 0)
            {
                b.Add(version.Tier);
            }
            b.Add('|').AddDate(identity.BirthDay).Add('|');
            address.WriteLine1(b);
            b.Add('|');
            address.WriteLine2(b);
            b.Add('|');
            address.WritePostalCode(b);
            b.Add('|').Add(address.City).Add('|').Add(address.Region).Add('|').Add(address.Country).Add('|');
            foreach (var phone in (ReadOnlySpan<Phone>)[contact.Phone1, contact.Phone2, contact.Phone3])
            {
                WriteExpectedPhone(b, phone);
                b.Add('|');
            }
            identity.Name.WriteEmail(b, contact.PrimaryProvider);
            b.Add('|');
            identity.Name.WriteEmail(b, contact.AlternativeProvider);
            foreach (var (region, bracket) in (ReadOnlySpan<(string, int)>)[identity.NationalTax, identity.LocalTax])
            {
                b.Add('|');
                ReferenceData.WriteTaxName(b, region, bracket);
                b.Add('|');
                ReferenceData.WriteTaxRate(b, region, bracket);
            }
            b.Add('|').Add(version.Batch);
        }

        private static void WriteExpectedPhone(Utf8Buffer b, Phone phone)
        {
            if (phone.Local == 0)
            {
                return;
            }
            if (phone.HasCountry)
            {
                b.Add('+');
                phone.WriteCountry(b);
                b.Add(' ');
            }
            if (phone.Area > 0)
            {
                b.Add('(');
                phone.WriteArea(b);
                b.Add(") ");
            }
            phone.WriteLocal(b);
            phone.WriteExtension(b);
        }

        private void WriteExpectedAccount(Utf8Buffer b, int id, in AccountVersion version)
        {
            b.Add(id).Add('|').Add(version.State.CustomerId).Add('|').AddDate(version.CustomerDay).Add('|')
                .Add(BrokerOf(id, version.State.BrokerVersion)).Add('|').Add(version.IsInactive ? "INACTIVE" : "ACTIVE").Add('|');
            WriteAccountName(b, id, version.State.NameVersion);
            b.Add('|').Add(TaxStatusOf(id, version.State.TaxVersion)).Add('|').Add(version.Batch);
        }
    }
}
