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

namespace FlowtideDotNet.TpcDI.Validator
{
    /// <summary>
    /// A table that is compared, the columns have the same names as in the file with the expected output.
    /// </summary>
    /// <param name="Name">Name of the table and of the file with the expected output</param>
    /// <param name="KeyCount">Number of columns at the start that identify a row</param>
    /// <param name="Columns">Name and type of all columns</param>
    /// <param name="ActualSql">Reads the columns from the result of the benchmark</param>
    internal sealed record ComparedTable(string Name, int KeyCount, (string Name, string Type)[] Columns, string ActualSql)
    {
        private const string Date = "TIMESTAMP";
        private const string Price = "DECIMAL(18,6)";
        // Up to 15 digits, more decimals than in the files to find values that are not exact
        private const string Amount = "DECIMAL(24,6)";

        /// <summary>
        /// Type of the columns that are calculated with a division, these are the same if they are almost equal.
        /// </summary>
        public const string Ratio = "DOUBLE";

        /// <summary>
        /// Surrogate keys must be unique, since they are used to find the natural keys.
        /// </summary>
        public static readonly (string Table, string Column)[] SurrogateKeys =
        [
            ("DimCustomer", "SK_CustomerID"),
            ("DimAccount", "SK_AccountID"),
            ("DimSecurity", "SK_SecurityID"),
            ("DimCompany", "SK_CompanyID")
        ];

        public static readonly ComparedTable[] All =
        [
            new("DimCustomer", 2,
                [
                    ("CustomerID", "BIGINT"), ("EffectiveDate", Date), ("EndDate", Date), ("IsCurrent", "BOOLEAN"), ("TaxID", "VARCHAR"),
                    ("Status", "VARCHAR"), ("LastName", "VARCHAR"), ("FirstName", "VARCHAR"), ("MiddleInitial", "VARCHAR"), ("Gender", "VARCHAR"),
                    ("Tier", "BIGINT"), ("DOB", Date), ("AddressLine1", "VARCHAR"), ("AddressLine2", "VARCHAR"), ("PostalCode", "VARCHAR"),
                    ("City", "VARCHAR"), ("StateProv", "VARCHAR"), ("Country", "VARCHAR"), ("Phone1", "VARCHAR"), ("Phone2", "VARCHAR"),
                    ("Phone3", "VARCHAR"), ("Email1", "VARCHAR"), ("Email2", "VARCHAR"), ("NationalTaxRateDesc", "VARCHAR"), ("NationalTaxRate", Price),
                    ("LocalTaxRateDesc", "VARCHAR"), ("LocalTaxRate", Price), ("BatchID", "BIGINT"), ("AgencyID", "VARCHAR"), ("CreditRating", "BIGINT"),
                    ("NetWorth", Amount), ("MarketingNameplate", "VARCHAR")
                ],
                "SELECT *, MiddleName AS MiddleInitial FROM actual.DimCustomer"),
            new("DimAccount", 2,
                [
                    ("AccountID", "BIGINT"), ("EffectiveDate", Date), ("EndDate", Date), ("IsCurrent", "BOOLEAN"), ("CustomerID", "BIGINT"),
                    ("CustomerEffectiveDate", Date), ("BrokerID", "BIGINT"), ("Status", "VARCHAR"), ("AccountDesc", "VARCHAR"), ("TaxStatus", "BIGINT"),
                    ("BatchID", "BIGINT")
                ],
                """
                SELECT a.*, c.CustomerID, c.EffectiveDate AS CustomerEffectiveDate, b.BrokerID
                FROM actual.DimAccount a
                LEFT JOIN actual.DimCustomer c ON a.SK_CustomerID = c.SK_CustomerID
                LEFT JOIN brokers b ON a.SK_BrokerID = b.SK_BrokerID
                """),
            new("DimCompany", 2,
                [
                    ("CompanyID", "VARCHAR"), ("EffectiveDate", Date), ("EndDate", Date), ("IsCurrent", "BOOLEAN"), ("Status", "VARCHAR"),
                    ("Name", "VARCHAR"), ("Industry", "VARCHAR"), ("SPRating", "VARCHAR"), ("isLowGrade", "BOOLEAN"), ("CEO", "VARCHAR"),
                    ("AddressLine1", "VARCHAR"), ("AddressLine2", "VARCHAR"), ("PostalCode", "VARCHAR"), ("City", "VARCHAR"), ("StateProv", "VARCHAR"),
                    ("Country", "VARCHAR"), ("Description", "VARCHAR"), ("FoundingDate", Date), ("BatchID", "BIGINT")
                ],
                "SELECT * FROM actual.DimCompany"),
            new("DimSecurity", 2,
                [
                    ("Symbol", "VARCHAR"), ("EffectiveDate", Date), ("EndDate", Date), ("IsCurrent", "BOOLEAN"), ("Issue", "VARCHAR"),
                    ("Status", "VARCHAR"), ("Name", "VARCHAR"), ("ExchangeID", "VARCHAR"), ("CompanyID", "VARCHAR"), ("CompanyEffectiveDate", Date),
                    ("SharesOutstanding", "BIGINT"), ("FirstTrade", Date), ("FirstTradeOnExchange", Date), ("Dividend", Price), ("BatchID", "BIGINT")
                ],
                """
                SELECT s.*, co.CompanyID, co.EffectiveDate AS CompanyEffectiveDate
                FROM actual.DimSecurity s
                LEFT JOIN actual.DimCompany co ON s.SK_CompanyID = co.SK_CompanyID
                """),
            new("Financial", 3,
                [
                    ("CompanyID", "VARCHAR"), ("FI_YEAR", "BIGINT"), ("FI_QTR", "BIGINT"), ("CompanyEffectiveDate", Date), ("FI_QTR_START_DATE", Date),
                    ("FI_REVENUE", Amount), ("FI_NET_EARN", Amount), ("FI_BASIC_EPS", Amount), ("FI_DILUT_EPS", Amount), ("FI_MARGIN", Amount),
                    ("FI_INVENTORY", Amount), ("FI_ASSETS", Amount), ("FI_LIABILITY", Amount), ("FI_OUT_BASIC", Amount), ("FI_OUT_DILUT", Amount)
                ],
                """
                SELECT f.*, co.CompanyID, co.EffectiveDate AS CompanyEffectiveDate
                FROM actual.Financial f
                LEFT JOIN actual.DimCompany co ON f.SK_CompanyID = co.SK_CompanyID
                """),
            new("DimTrade", 1,
                [
                    ("TradeID", "BIGINT"), ("SK_CreateDateID", "BIGINT"), ("SK_CreateTimeID", "BIGINT"), ("SK_CloseDateID", "BIGINT"), ("SK_CloseTimeID", "BIGINT"),
                    ("Status", "VARCHAR"), ("Type", "VARCHAR"), ("CashFlag", "BOOLEAN"), ("Quantity", "BIGINT"), ("BidPrice", Price), ("ExecutedBy", "VARCHAR"),
                    ("TradePrice", Price), ("Fee", Price), ("Commission", Price), ("Tax", Price), ("BrokerID", "BIGINT"), ("AccountID", "BIGINT"),
                    ("AccountEffectiveDate", Date), ("CustomerID", "BIGINT"), ("CustomerEffectiveDate", Date), ("Symbol", "VARCHAR"),
                    ("SecurityEffectiveDate", Date), ("CompanyID", "VARCHAR"), ("CompanyEffectiveDate", Date), ("BatchID", "BIGINT")
                ],
                """
                SELECT t.*, t.IsCashFlag AS CashFlag, t.Commision AS Commission, b.BrokerID, a.AccountID, a.EffectiveDate AS AccountEffectiveDate,
                  c.CustomerID, c.EffectiveDate AS CustomerEffectiveDate, s.Symbol, s.EffectiveDate AS SecurityEffectiveDate,
                  co.CompanyID, co.EffectiveDate AS CompanyEffectiveDate
                FROM actual.DimTrade t
                LEFT JOIN brokers b ON t.SK_BrokerID = b.SK_BrokerID
                LEFT JOIN actual.DimAccount a ON t.SK_AccountID = a.SK_AccountID
                LEFT JOIN actual.DimCustomer c ON t.SK_CustomerID = c.SK_CustomerID
                LEFT JOIN actual.DimSecurity s ON t.SK_SecurityID = s.SK_SecurityID
                LEFT JOIN actual.DimCompany co ON t.SK_CompanyID = co.SK_CompanyID
                """),
            new("FactHoldings", 2,
                [
                    ("TradeID", "BIGINT"), ("CurrentTradeID", "BIGINT"), ("SK_DateID", "BIGINT"), ("SK_TimeID", "BIGINT"), ("CurrentPrice", Price),
                    ("CurrentHolding", "BIGINT"), ("AccountID", "BIGINT"), ("AccountEffectiveDate", Date), ("CustomerID", "BIGINT"),
                    ("CustomerEffectiveDate", Date), ("Symbol", "VARCHAR"), ("SecurityEffectiveDate", Date), ("CompanyID", "VARCHAR"),
                    ("CompanyEffectiveDate", Date), ("BatchID", "BIGINT")
                ],
                """
                SELECT h.*, a.AccountID, a.EffectiveDate AS AccountEffectiveDate, c.CustomerID, c.EffectiveDate AS CustomerEffectiveDate,
                  s.Symbol, s.EffectiveDate AS SecurityEffectiveDate, co.CompanyID, co.EffectiveDate AS CompanyEffectiveDate
                FROM actual.FactHoldings h
                LEFT JOIN actual.DimAccount a ON h.SK_AccountID = a.SK_AccountID
                LEFT JOIN actual.DimCustomer c ON h.SK_CustomerID = c.SK_CustomerID
                LEFT JOIN actual.DimSecurity s ON h.SK_SecurityID = s.SK_SecurityID
                LEFT JOIN actual.DimCompany co ON h.SK_CompanyID = co.SK_CompanyID
                """),
            new("FactCashBalances", 2,
                [
                    ("AccountID", "BIGINT"), ("SK_DateID", "BIGINT"), ("Cash", "DECIMAL(18,2)"), ("AccountEffectiveDate", Date), ("CustomerID", "BIGINT"),
                    ("CustomerEffectiveDate", Date), ("BatchID", "BIGINT")
                ],
                """
                SELECT f.*, a.AccountID, a.EffectiveDate AS AccountEffectiveDate, c.CustomerID, c.EffectiveDate AS CustomerEffectiveDate
                FROM actual.FactCashBalances f
                LEFT JOIN actual.DimAccount a ON f.SK_AccountID = a.SK_AccountID
                LEFT JOIN actual.DimCustomer c ON f.SK_CustomerID = c.SK_CustomerID
                """),
            new("FactMarketHistory", 2,
                [
                    ("Symbol", "VARCHAR"), ("SK_DateID", "BIGINT"), ("SecurityEffectiveDate", Date), ("CompanyID", "VARCHAR"), ("CompanyEffectiveDate", Date),
                    ("PERatio", Ratio), ("Yield", Ratio), ("FiftyTwoWeekHigh", Price), ("SK_FiftyTwoWeekHighDate", "BIGINT"), ("FiftyTwoWeekLow", Price),
                    ("SK_FiftyTwoWeekLowDate", "BIGINT"), ("ClosePrice", Price), ("DayHigh", Price), ("DayLow", Price), ("Volume", "BIGINT"), ("BatchID", "BIGINT")
                ],
                """
                SELECT m.*, s.Symbol, s.EffectiveDate AS SecurityEffectiveDate, co.CompanyID, co.EffectiveDate AS CompanyEffectiveDate
                FROM actual.FactMarketHistory m
                LEFT JOIN actual.DimSecurity s ON m.SK_SecurityID = s.SK_SecurityID
                LEFT JOIN actual.DimCompany co ON m.SK_CompanyID = co.SK_CompanyID
                """),
            new("Prospect", 1,
                [
                    ("AgencyID", "VARCHAR"), ("SK_RecordDateID", "BIGINT"), ("SK_UpdateDateID", "BIGINT"), ("BatchID", "BIGINT"), ("IsCustomer", "BOOLEAN"),
                    ("LastName", "VARCHAR"), ("FirstName", "VARCHAR"), ("MiddleInitial", "VARCHAR"), ("Gender", "VARCHAR"), ("AddressLine1", "VARCHAR"),
                    ("AddressLine2", "VARCHAR"), ("PostalCode", "VARCHAR"), ("City", "VARCHAR"), ("State", "VARCHAR"), ("Country", "VARCHAR"),
                    ("Phone", "VARCHAR"), ("Income", Amount), ("NumberCars", "BIGINT"), ("NumberChildren", "BIGINT"), ("MaritalStatus", "VARCHAR"),
                    ("Age", "BIGINT"), ("CreditRating", "BIGINT"), ("OwnOrRentFlag", "VARCHAR"), ("Employer", "VARCHAR"), ("NumberCreditCards", "BIGINT"),
                    ("NetWorth", Amount), ("MarketingNameplate", "VARCHAR")
                ],
                "SELECT * FROM actual.Prospect"),
            new("FactWatches", 2,
                [
                    ("CustomerID", "BIGINT"), ("Symbol", "VARCHAR"), ("SK_DateID_DatePlaced", "BIGINT"), ("SK_DateID_DateRemoved", "BIGINT"),
                    ("CustomerEffectiveDate", Date), ("SecurityEffectiveDate", Date), ("BatchID", "BIGINT")
                ],
                """
                SELECT w.* EXCLUDE (CustomerID), c.CustomerID, c.EffectiveDate AS CustomerEffectiveDate, s.Symbol, s.EffectiveDate AS SecurityEffectiveDate
                FROM actual.FactWatches w
                LEFT JOIN actual.DimCustomer c ON w.SK_CustomerID = c.SK_CustomerID
                LEFT JOIN actual.DimSecurity s ON w.SK_SecurityID = s.SK_SecurityID
                """)
        ];
    }
}
