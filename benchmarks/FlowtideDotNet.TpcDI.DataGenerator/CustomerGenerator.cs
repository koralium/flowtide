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
    /// Creates customers and accounts. The history is written as events to CustomerMgmt.xml, where updates only contain
    /// the changed fields. The incremental batches contain full rows in Customer.txt and Account.txt.
    /// </summary>
    internal sealed partial class CustomerGenerator
    {
        private enum ActionType : byte
        {
            New,
            AddAccount,
            UpdateAccount,
            CloseAccount,
            UpdateCustomer,
            Inactivate
        }

        [Flags]
        private enum ChangedFields : byte
        {
            None = 0,
            Address = 1,
            Contact = 2,
            Tier = 4,
            Broker = 8,
            Tax = 16,
            Name = 32
        }

        // The versions tell how many times a group of fields has changed, the content is computed from the id and version.
        private struct Customer
        {
            public ushort AddressVersion;
            public ushort ContactVersion;
            public ushort TierVersion;
            public bool IsInactive;
        }

        private struct Account
        {
            public int CustomerId;
            public ushort BrokerVersion;
            public ushort TaxVersion;
            public ushort NameVersion;
            public bool IsClosed;
        }

        private readonly record struct CustomerAction(ActionType Type, long Time, int CustomerId, int AccountId, ChangedFields Changed, Customer Customer, Account Account);

        private readonly ScaleModel _model;
        private readonly EmployeeGenerator _employees;
        private readonly List<Customer> _customers = new();
        private readonly List<Account> _accounts = new();
        private readonly List<int> _customerCreatedDay = new();
        private readonly CustomerAction[] _history;
        private readonly List<(int Batch, CustomerAction Action)> _incrementalActions = new();
        private readonly int[] _activeIdsPerDay;
        private long _customerSequence;
        private long _accountSequence;

        public CustomerGenerator(ScaleModel model, EmployeeGenerator employees)
        {
            _model = model;
            _employees = employees;
            _history = CreateHistory();
            HistoricalCustomers = _customers.Count;
            _activeIdsPerDay = CreateActiveIds();
            _customerSequence = _accountSequence = _history.Length;
        }

        /// <summary>
        /// Number of customers in the first batch
        /// </summary>
        public int HistoricalCustomers { get; }

        /// <summary>
        /// Customers and accounts with an id below this value can have trades and watches on the given day.
        /// The range grows during the trade period, which gives old customers and accounts many more rows than new ones.
        /// An account id always exists when the customer with the same id exists since each customer is created with an account.
        /// </summary>
        public int ActiveIds(int day)
        {
            return _activeIdsPerDay[day - _model.TradeFirstDay];
        }

        public PersonName NameOf(int customerId)
        {
            var rng = new Rng(_model.Seed, RandomStream.CustomerIdentity, customerId);
            return new PersonName(ref rng, 0.6);
        }

        public PostalAddress AddressOf(int customerId)
        {
            return AddressOf(customerId, _customers[customerId].AddressVersion);
        }

        public PostalAddress AddressOf(int customerId, int version)
        {
            var rng = new Rng(_model.Seed, RandomStream.CustomerAddress, customerId, version);
            return new PostalAddress(ref rng);
        }

        private int[] CreateActiveIds()
        {
            var result = new int[_model.TradeDays + _model.IncrementalBatches];
            var initial = HistoricalCustomers * 0.0045;
            for (int i = 0; i < result.Length; i++)
            {
                int active;
                if (i < _model.TradeDays)
                {
                    var day = _model.TradeFirstDay + i;
                    var existing = _customerCreatedDay.BinarySearch(day, Comparer<int>.Create((x, y) => x < y ? -1 : 1));
                    var target = initial + (HistoricalCustomers - initial) * (i + 1) / _model.TradeDays;
                    active = Math.Min((int)target, ~existing);
                }
                else
                {
                    active = HistoricalCustomers + (i - _model.TradeDays) * _model.NewCustomersPerBatch;
                }
                result[i] = Math.Max(1, active);
            }
            return result;
        }

        private CustomerAction[] CreateHistory()
        {
            var events = new CustomerAction[_model.CustomerEvents];
            var start = Time.StartOf(_model.CustomerFirstDay);
            var period = _model.HistoryEnd - start;
            // Start with only new customers so there are customers to change
            var initialCustomers = Math.Max(10, events.Length / 500);

            for (int i = 0; i < events.Length; i++)
            {
                var rng = new Rng(_model.Seed, RandomStream.CustomerEvent, i);
                var time = start + (long)((i + rng.NextDouble()) / events.Length * period);
                var type = i < initialCustomers ? ActionType.New : NextAction(ref rng);

                events[i] = type switch
                {
                    ActionType.New => AddCustomer(time),
                    ActionType.AddAccount => AddAccount(time, NextActiveCustomer(ref rng), type),
                    ActionType.UpdateAccount => UpdateAccount(time, NextOpenAccount(ref rng), ref rng),
                    ActionType.CloseAccount => CloseAccount(time, NextOpenAccount(ref rng)),
                    ActionType.UpdateCustomer => UpdateCustomer(time, NextActiveCustomer(ref rng), ref rng),
                    _ => Inactivate(time, NextActiveCustomer(ref rng))
                };
            }
            return events;
        }

        private static ActionType NextAction(ref Rng rng)
        {
            return rng.NextDouble() switch
            {
                < 0.304 => ActionType.New,
                < 0.608 => ActionType.AddAccount,
                < 0.782 => ActionType.UpdateAccount,
                < 0.869 => ActionType.CloseAccount,
                < 0.956 => ActionType.UpdateCustomer,
                _ => ActionType.Inactivate
            };
        }

        private int NextActiveCustomer(ref Rng rng)
        {
            int id;
            do
            {
                id = rng.Next(_customers.Count);
            } while (_customers[id].IsInactive);
            return id;
        }

        private int NextOpenAccount(ref Rng rng)
        {
            int id;
            do
            {
                id = rng.Next(_accounts.Count);
            } while (_accounts[id].IsClosed);
            return id;
        }

        private CustomerAction AddCustomer(long time)
        {
            var customerId = _customers.Count;
            _customers.Add(default);
            _customerCreatedDay.Add(Time.DayOf(time));
            return AddAccount(time, customerId, ActionType.New);
        }

        private CustomerAction AddAccount(long time, int customerId, ActionType type)
        {
            var accountId = _accounts.Count;
            _accounts.Add(new Account() { CustomerId = customerId });
            return new CustomerAction(type, time, customerId, accountId, ChangedFields.None, _customers[customerId], _accounts[accountId]);
        }

        private CustomerAction UpdateAccount(long time, int accountId, ref Rng rng)
        {
            ref var account = ref CollectionsMarshal.AsSpan(_accounts)[accountId];
            var changed = NextChanges(ref rng, ChangedFields.Broker, ChangedFields.Tax, ChangedFields.Name);
            if (changed.HasFlag(ChangedFields.Broker))
            {
                account.BrokerVersion++;
            }
            if (changed.HasFlag(ChangedFields.Tax))
            {
                account.TaxVersion++;
            }
            if (changed.HasFlag(ChangedFields.Name))
            {
                account.NameVersion++;
            }
            return new CustomerAction(ActionType.UpdateAccount, time, account.CustomerId, accountId, changed, default, account);
        }

        private CustomerAction CloseAccount(long time, int accountId)
        {
            ref var account = ref CollectionsMarshal.AsSpan(_accounts)[accountId];
            account.IsClosed = true;
            return new CustomerAction(ActionType.CloseAccount, time, account.CustomerId, accountId, ChangedFields.None, default, account);
        }

        private CustomerAction UpdateCustomer(long time, int customerId, ref Rng rng)
        {
            ref var customer = ref CollectionsMarshal.AsSpan(_customers)[customerId];
            var changed = NextChanges(ref rng, ChangedFields.Address, ChangedFields.Contact, ChangedFields.Tier);
            if (changed.HasFlag(ChangedFields.Address))
            {
                customer.AddressVersion++;
            }
            if (changed.HasFlag(ChangedFields.Contact))
            {
                customer.ContactVersion++;
            }
            if (changed.HasFlag(ChangedFields.Tier))
            {
                customer.TierVersion++;
            }
            return new CustomerAction(ActionType.UpdateCustomer, time, customerId, -1, changed, customer, default);
        }

        private CustomerAction Inactivate(long time, int customerId)
        {
            ref var customer = ref CollectionsMarshal.AsSpan(_customers)[customerId];
            customer.IsInactive = true;
            return new CustomerAction(ActionType.Inactivate, time, customerId, -1, ChangedFields.None, customer, default);
        }

        private static ChangedFields NextChanges(ref Rng rng, ChangedFields first, ChangedFields second, ChangedFields third)
        {
            ChangedFields changed;
            do
            {
                changed = (rng.Chance(0.8) ? first : ChangedFields.None) |
                    (rng.Chance(0.8) ? second : ChangedFields.None) |
                    (rng.Chance(0.8) ? third : ChangedFields.None);
            } while (changed == ChangedFields.None);
            return changed;
        }

        public void WriteHistory(OutputDirectory output)
        {
            const int RowsPerChunk = 5_000;
            using var file = output.Create(1, "CustomerMgmt.xml");
            var buffer = new Utf8Buffer();
            buffer.Add("<?xml version=\"1.0\" encoding=\"UTF-8\"?>").NewLine();
            buffer.Add("<TPCDI:Actions xmlns:TPCDI=\"http://www.tpc.org/tpc-di\">").NewLine();
            file.Append(buffer);

            output.WriteChunks((_history.Length + RowsPerChunk - 1) / RowsPerChunk, [file], (chunk, buffers) =>
            {
                var start = (int)chunk * RowsPerChunk;
                foreach (ref readonly var action in _history.AsSpan(start, Math.Min(RowsPerChunk, _history.Length - start)))
                {
                    WriteAction(buffers[0], in action);
                }
            });

            buffer.Add("</TPCDI:Actions>").NewLine();
            file.Append(buffer);
        }

        private void WriteAction(Utf8Buffer b, in CustomerAction action)
        {
            var type = action.Type switch
            {
                ActionType.New => "NEW",
                ActionType.AddAccount => "ADDACCT",
                ActionType.UpdateAccount => "UPDACCT",
                ActionType.CloseAccount => "CLOSEACCT",
                ActionType.UpdateCustomer => "UPDCUST",
                _ => "INACT"
            };
            b.Add("\t<TPCDI:Action ActionType=\"").Add(type).Add("\" ActionTS=\"").AddTimestamp(action.Time, 'T').Add("\">").NewLine();
            b.Add("\t\t<Customer C_ID=\"").Add(action.CustomerId).Add('"');

            var isNew = action.Type == ActionType.New;
            var identity = new Identity(_model, action.CustomerId);
            if (isNew)
            {
                b.Add(" C_TAX_ID=\"");
                identity.WriteTaxId(b);
                b.Add('"');
                if (identity.Gender != default)
                {
                    b.Add(" C_GNDR=\"").Add(identity.Gender).Add('"');
                }
            }
            if (isNew || action.Changed.HasFlag(ChangedFields.Tier))
            {
                var tier = TierOf(action.CustomerId, action.Customer.TierVersion);
                if (tier >= 0)
                {
                    b.Add(" C_TIER=\"").Add(tier).Add('"');
                }
            }
            if (isNew)
            {
                b.Add(" C_DOB=\"").AddDate(identity.BirthDay).Add('"');
            }
            b.Add('>').NewLine();

            if (isNew)
            {
                b.Add("\t\t\t<Name>").NewLine();
                Element(b, 4, "C_L_NAME", identity.Name.WriteLast);
                Element(b, 4, "C_F_NAME", identity.Name.WriteFirst);
                Element(b, 4, "C_M_NAME", identity.Name.WriteMiddleInitial);
                b.Add("\t\t\t</Name>").NewLine();
            }
            if (isNew || action.Changed.HasFlag(ChangedFields.Address))
            {
                var address = AddressOf(action.CustomerId, action.Customer.AddressVersion);
                b.Add("\t\t\t<Address>").NewLine();
                Element(b, 4, "C_ADLINE1", address.WriteLine1);
                Element(b, 4, "C_ADLINE2", address.WriteLine2);
                Element(b, 4, "C_ZIPCODE", address.WritePostalCode);
                Element(b, 4, "C_CITY", x => x.Add(address.City));
                Element(b, 4, "C_STATE_PROV", x => x.Add(address.Region));
                Element(b, 4, "C_CTRY", x => x.Add(address.Country));
                b.Add("\t\t\t</Address>").NewLine();
            }
            if (isNew || action.Changed.HasFlag(ChangedFields.Contact))
            {
                var contact = new Contact(_model, action.CustomerId, action.Customer.ContactVersion);
                b.Add("\t\t\t<ContactInfo>").NewLine();
                Element(b, 4, "C_PRIM_EMAIL", x => identity.Name.WriteEmail(x, contact.PrimaryProvider));
                Element(b, 4, "C_ALT_EMAIL", x => identity.Name.WriteEmail(x, contact.AlternativeProvider));
                WritePhone(b, 1, contact.Phone1);
                WritePhone(b, 2, contact.Phone2);
                WritePhone(b, 3, contact.Phone3);
                b.Add("\t\t\t</ContactInfo>").NewLine();
            }
            if (isNew)
            {
                b.Add("\t\t\t<TaxInfo>").NewLine();
                Element(b, 4, "C_LCL_TX_ID", identity.WriteLocalTax);
                Element(b, 4, "C_NAT_TX_ID", identity.WriteNationalTax);
                b.Add("\t\t\t</TaxInfo>").NewLine();
            }
            if (action.AccountId >= 0)
            {
                WriteAccountElement(b, in action);
            }
            b.Add("\t\t</Customer>").NewLine();
            b.Add("\t</TPCDI:Action>").EndRow();
        }

        private void WriteAccountElement(Utf8Buffer b, in CustomerAction action)
        {
            b.Add("\t\t\t<Account CA_ID=\"").Add(action.AccountId).Add('"');
            if (action.Type == ActionType.CloseAccount)
            {
                b.Add(" />").NewLine();
                return;
            }

            var account = action.Account;
            var accountId = action.AccountId;
            var isNew = action.Type != ActionType.UpdateAccount;
            if (isNew || action.Changed.HasFlag(ChangedFields.Tax))
            {
                b.Add(" CA_TAX_ST=\"").Add(TaxStatusOf(accountId, account.TaxVersion)).Add('"');
            }
            b.Add('>').NewLine();
            if (isNew || action.Changed.HasFlag(ChangedFields.Broker))
            {
                Element(b, 4, "CA_B_ID", x => x.Add(BrokerOf(accountId, account.BrokerVersion)));
            }
            if (isNew || action.Changed.HasFlag(ChangedFields.Name))
            {
                Element(b, 4, "CA_NAME", x => WriteAccountName(x, accountId, account.NameVersion));
            }
            b.Add("\t\t\t</Account>").NewLine();
        }

        private static void WritePhone(Utf8Buffer b, int number, Phone phone)
        {
            b.Add("\t\t\t\t<C_PHONE_").Add(number).Add('>').NewLine();
            Element(b, 5, "C_CTRY_CODE", phone.WriteCountry);
            Element(b, 5, "C_AREA_CODE", phone.WriteArea);
            Element(b, 5, "C_LOCAL", phone.WriteLocal);
            Element(b, 5, "C_EXT", phone.WriteExtension);
            b.Add("\t\t\t\t</C_PHONE_").Add(number).Add('>').NewLine();
        }

        private static void Element(Utf8Buffer b, int depth, string name, Action<Utf8Buffer> writeContent)
        {
            for (int i = 0; i < depth; i++)
            {
                b.Add('\t');
            }
            b.Add('<').Add(name);
            // Empty values are written as an empty element
            b.Add('>');
            var start = b.Length;
            writeContent(b);
            if (b.Length == start)
            {
                b.RemoveLast(1);
                b.Add("/>").NewLine();
                return;
            }
            b.Add("</").Add(name).Add('>').NewLine();
        }

        /// <summary>
        /// Applies the changes of an incremental batch and writes the changed customers and accounts.
        /// Each customer and account has at most one row per batch, since the batch date is used as the time of the change.
        /// </summary>
        public void WriteBatch(OutputDirectory output, int batch)
        {
            var rng = new Rng(_model.Seed, RandomStream.IncrementalCustomer, batch);
            var time = Time.StartOf(_model.BatchDay(batch));

            var changedCustomers = new List<int>();
            for (int i = 0; i < Math.Min(_model.UpdatedCustomersPerBatch, _customers.Count / 10); i++)
            {
                int id;
                do
                {
                    id = NextActiveCustomer(ref rng);
                } while (changedCustomers.Contains(id));
                changedCustomers.Add(id);
            }
            var changedAccounts = new HashSet<int>();
            for (int i = 0; i < Math.Min(_model.UpdatedAccountsPerBatch, _accounts.Count / 10); i++)
            {
                while (!changedAccounts.Add(NextOpenAccount(ref rng)))
                {
                }
            }

            var firstNewCustomer = _customers.Count;
            var firstNewAccount = _accounts.Count;
            for (int i = 0; i < _model.NewCustomersPerBatch; i++)
            {
                _incrementalActions.Add((batch, AddCustomer(time)));
            }
            while (_accounts.Count < firstNewAccount + _model.NewAccountsPerBatch)
            {
                _incrementalActions.Add((batch, AddAccount(time, NextActiveCustomer(ref rng), ActionType.AddAccount)));
            }

            // One third of the changes are customers that leave and accounts that are closed
            for (int i = 0; i < changedCustomers.Count; i++)
            {
                _incrementalActions.Add((batch, i % 3 == 2 ? Inactivate(time, changedCustomers[i]) : UpdateCustomer(time, changedCustomers[i], ref rng)));
            }
            var accountNumber = 0;
            foreach (var accountId in changedAccounts)
            {
                _incrementalActions.Add((batch, accountNumber++ % 3 == 2 ? CloseAccount(time, accountId) : UpdateAccount(time, accountId, ref rng)));
            }

            output.Write(batch, "Customer.txt", b =>
            {
                for (int id = firstNewCustomer; id < _customers.Count; id++)
                {
                    WriteCustomerRow(b, 'I', id);
                }
                foreach (var id in changedCustomers)
                {
                    WriteCustomerRow(b, 'U', id);
                }
            });
            output.Write(batch, "Account.txt", b =>
            {
                for (int id = firstNewAccount; id < _accounts.Count; id++)
                {
                    WriteAccountRow(b, 'I', id);
                }
                foreach (var id in changedAccounts)
                {
                    WriteAccountRow(b, 'U', id);
                }
            });
        }

        private void WriteCustomerRow(Utf8Buffer b, char change, int id)
        {
            var customer = _customers[id];
            var identity = new Identity(_model, id);
            var address = AddressOf(id);
            var contact = new Contact(_model, id, customer.ContactVersion);
            var tier = TierOf(id, customer.TierVersion);

            b.Add(change).Add('|').Add(_customerSequence++).Add('|').Add(id).Add('|');
            identity.WriteTaxId(b);
            b.Add('|').Add(customer.IsInactive ? "INAC" : "ACTV").Add('|');
            identity.Name.WriteLast(b);
            b.Add('|');
            identity.Name.WriteFirst(b);
            b.Add('|');
            identity.Name.WriteMiddleInitial(b);
            b.Add('|');
            if (identity.Gender != default)
            {
                b.Add(identity.Gender);
            }
            b.Add('|');
            if (tier >= 0)
            {
                b.Add(tier);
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
                phone.WriteCountry(b);
                b.Add('|');
                phone.WriteArea(b);
                b.Add('|');
                phone.WriteLocal(b);
                b.Add('|');
                phone.WriteExtension(b);
                b.Add('|');
            }
            identity.Name.WriteEmail(b, contact.PrimaryProvider);
            b.Add('|');
            identity.Name.WriteEmail(b, contact.AlternativeProvider);
            b.Add('|');
            identity.WriteLocalTax(b);
            b.Add('|');
            identity.WriteNationalTax(b);
            b.EndRow();
        }

        private void WriteAccountRow(Utf8Buffer b, char change, int id)
        {
            var account = _accounts[id];
            // An account is never active when its customer is inactive
            var isInactive = account.IsClosed || _customers[account.CustomerId].IsInactive;
            b.Add(change).Add('|').Add(_accountSequence++).Add('|').Add(id).Add('|')
                .Add(BrokerOf(id, account.BrokerVersion)).Add('|').Add(account.CustomerId).Add('|');
            WriteAccountName(b, id, account.NameVersion);
            b.Add('|').Add(TaxStatusOf(id, account.TaxVersion)).Add('|').Add(isInactive ? "INAC" : "ACTV").EndRow();
        }

        private int BrokerOf(int accountId, int version)
        {
            var rng = new Rng(_model.Seed, RandomStream.AccountBroker, accountId, version);
            return _employees.NextBroker(ref rng);
        }

        private int TaxStatusOf(int accountId, int version)
        {
            var rng = new Rng(_model.Seed, RandomStream.AccountTax, accountId, version);
            return rng.Next(3);
        }

        private void WriteAccountName(Utf8Buffer b, int accountId, int version)
        {
            var rng = new Rng(_model.Seed, RandomStream.AccountName, accountId, version);
            b.AddLetters(ref rng, 10, 50);
        }

        /// <summary>
        /// Returns 1-3, some customers have an invalid tier and -1 means that it is missing.
        /// </summary>
        private int TierOf(int customerId, int version)
        {
            var rng = new Rng(_model.Seed, RandomStream.CustomerTier, customerId, version);
            return rng.NextDouble() switch
            {
                < 0.04 => -1,
                < 0.041 => 4 + rng.Next(6),
                _ => 1 + rng.Next(3)
            };
        }

        private readonly struct Identity
        {
            private readonly int _taxId;
            private readonly byte _taxRegion;
            private readonly byte _localBracket;
            private readonly byte _nationalBracket;
            private readonly bool _isCanadianTax;

            public Identity(ScaleModel model, int customerId)
            {
                var rng = new Rng(model.Seed, RandomStream.CustomerIdentity, customerId);
                // Must be the first value, same as NameOf
                Name = new PersonName(ref rng, 0.6);
                _taxId = rng.Next(1_000_000_000);
                Gender = rng.NextDouble() switch
                {
                    < 0.05 => default,
                    < 0.45 => 'F',
                    < 0.85 => 'M',
                    < 0.92 => 'f',
                    < 0.99 => 'm',
                    _ => 'U'
                };
                BirthDay = Time.Day(1920, 1, 1) + rng.Next(80 * 365);
                _taxRegion = (byte)rng.Next(ReferenceData.TaxRegions.Length);
                _localBracket = (byte)ReferenceData.NextTaxBracket(ref rng);
                _nationalBracket = (byte)ReferenceData.NextTaxBracket(ref rng);
                _isCanadianTax = rng.Chance(0.2);
            }

            public PersonName Name { get; }

            public char Gender { get; }

            public int BirthDay { get; }

            public void WriteTaxId(Utf8Buffer b)
            {
                b.AddPadded(_taxId / 1_000_000, 3).Add('-').AddPadded(_taxId / 10_000 % 100, 2).Add('-').AddPadded(_taxId % 10_000, 4);
            }

            public (string Region, int Bracket) LocalTax => (ReferenceData.TaxRegions[_taxRegion], _localBracket);

            public (string Region, int Bracket) NationalTax => (_isCanadianTax ? "CN" : "US", _nationalBracket);

            public void WriteLocalTax(Utf8Buffer b)
            {
                ReferenceData.WriteTaxId(b, LocalTax.Region, LocalTax.Bracket);
            }

            public void WriteNationalTax(Utf8Buffer b)
            {
                ReferenceData.WriteTaxId(b, NationalTax.Region, NationalTax.Bracket);
            }
        }

        private readonly struct Contact
        {
            public Contact(ScaleModel model, int customerId, int version)
            {
                var rng = new Rng(model.Seed, RandomStream.CustomerContact, customerId, version);
                PrimaryProvider = rng.Next(1000);
                AlternativeProvider = rng.Next(1000);
                Phone1 = new Phone(ref rng, 1);
                Phone2 = new Phone(ref rng, 0.7);
                Phone3 = new Phone(ref rng, 0.3);
            }

            public int PrimaryProvider { get; }

            public int AlternativeProvider { get; }

            public Phone Phone1 { get; }

            public Phone Phone2 { get; }

            public Phone Phone3 { get; }
        }
    }
}
