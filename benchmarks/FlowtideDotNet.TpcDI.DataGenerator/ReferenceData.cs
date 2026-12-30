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
    /// <summary>
    /// The small tables that have the same content for all scale factors.
    /// </summary>
    internal static class ReferenceData
    {
        private const int TaxBrackets = 5;

        private static readonly string[] s_sectors = ["Energy", "Metals", "Chemicals", "Paper", "Machinery", "Transport", "Vehicles", "Clothing", "Retail", "Food", "Healthcare", "Biotech", "Banking", "Insurance", "Software", "Hardware", "Utilities"];
        private static readonly string[] s_segments = ["Production", "Distribution", "Services", "Equipment", "Research", "Holdings"];

        private static readonly (string Id, string Name)[] s_statuses = [("ACTV", "Active"), ("CMPT", "Completed"), ("CNCL", "Canceled"), ("PNDG", "Pending"), ("SBMT", "Submitted"), ("INAC", "Inactive")];
        private static readonly (string Id, string Name, bool IsSell, bool IsMarket)[] s_tradeTypes = [("TMB", "Market Buy", false, true), ("TMS", "Market Sell", true, true), ("TSL", "Stop Loss", true, true), ("TLS", "Limit Sell", true, false), ("TLB", "Limit Buy", false, false)];

        public static readonly string[] TaxRegions = [.. PostalAddress.States, .. PostalAddress.Provinces];

        public static int IndustryCount => s_sectors.Length * s_segments.Length;

        public static void WriteIndustryId(Utf8Buffer buffer, int industry)
        {
            buffer.Add((char)('A' + industry / 26)).Add((char)('A' + industry % 26));
        }

        public static void WriteIndustryName(Utf8Buffer buffer, int industry)
        {
            buffer.Add(s_sectors[industry / s_segments.Length]).Add(" (").Add(s_segments[industry % s_segments.Length]).Add(')');
        }

        public static void WriteTaxId(Utf8Buffer buffer, string region, int bracket)
        {
            buffer.Add(region).Add(bracket + 1);
        }

        public static void WriteTaxName(Utf8Buffer buffer, string region, int bracket)
        {
            buffer.Add(region).Add(" Income Tax Bracket ").Add(bracket + 1);
        }

        public static void WriteTaxRate(Utf8Buffer buffer, string region, int bracket)
        {
            // Rates are written with five decimals
            var isNational = region is "US" or "CN";
            buffer.Add("0.").AddPadded(isNational ? 15000 + bracket * 4500 : 1000 + bracket * 1750 + region[0] * 10 + region[1], 5);
        }

        public static string StatusName(string id)
        {
            return Array.Find(s_statuses, x => x.Id == id).Name;
        }

        public static string TradeTypeName(string id)
        {
            return Array.Find(s_tradeTypes, x => x.Id == id).Name;
        }

        public static int NextTaxBracket(ref Rng rng)
        {
            return rng.Next(TaxBrackets);
        }

        public static void Write(OutputDirectory output, ScaleModel model)
        {
            output.Write(1, "StatusType.txt", b =>
            {
                foreach (var status in s_statuses)
                {
                    WriteRow(b, status.Id, status.Name);
                }
            });
            output.Write(1, "TradeType.txt", b =>
            {
                foreach (var type in s_tradeTypes)
                {
                    WriteRow(b, type.Id, type.Name, type.IsSell ? "1" : "0", type.IsMarket ? "1" : "0");
                }
            });
            output.Write(1, "Industry.txt", b =>
            {
                for (int i = 0; i < IndustryCount; i++)
                {
                    WriteIndustryId(b, i);
                    b.Add('|');
                    WriteIndustryName(b, i);
                    b.Add("|S").AddPadded(i / s_segments.Length, 2).EndRow();
                }
            });
            output.Write(1, "TaxRate.txt", b =>
            {
                foreach (var region in TaxRegions.Prepend("CN").Prepend("US"))
                {
                    for (int bracket = 0; bracket < TaxBrackets; bracket++)
                    {
                        WriteTaxId(b, region, bracket);
                        b.Add('|');
                        WriteTaxName(b, region, bracket);
                        b.Add('|');
                        WriteTaxRate(b, region, bracket);
                        b.EndRow();
                    }
                }
            });
            output.Write(1, "Date.txt", b =>
            {
                for (int day = model.CalendarFirstDay; day <= model.CalendarLastDay; day++)
                {
                    WriteDate(b, day);
                }
            });
            for (int batch = 1; batch <= model.IncrementalBatches + 1; batch++)
            {
                output.Write(batch, "BatchDate.txt", b => b.AddDate(model.BatchDay(batch)).EndRow());
            }
        }

        private static void WriteRow(Utf8Buffer buffer, params string[] values)
        {
            for (int i = 0; i < values.Length; i++)
            {
                if (i > 0)
                {
                    buffer.Add('|');
                }
                buffer.Add(values[i]);
            }
            buffer.EndRow();
        }

        private static void WriteDate(Utf8Buffer b, int day)
        {
            var date = DateOnly.FromDayNumber(day);
            var culture = CultureInfo.InvariantCulture;
            var month = date.ToString("MMMM", culture);
            var quarter = (date.Month + 2) / 3;
            var week = (date.DayOfYear - 1) / 7 + 1;
            var weekDay = date.DayOfWeek == DayOfWeek.Sunday ? 7 : (int)date.DayOfWeek;
            // The fiscal year starts in july
            var fiscalYear = date.Month >= 7 ? date.Year + 1 : date.Year;
            var fiscalQuarter = (quarter + 1) % 4 + 1;

            b.AddCompactDate(day).Add('|').AddDate(day).Add('|').Add($"{month} {date.Day}, {date.Year}").Add('|')
                .Add(date.Year).Add('|').Add(date.Year).Add('|')
                .Add($"{date.Year}{quarter}|{date.Year} Q{quarter}|")
                .Add($"{date.Year}{date.Month}|{date.Year} {month}|")
                .Add($"{date.Year}{week}|{date.Year}-W{week}|")
                .Add($"{weekDay}|{date.DayOfWeek}|")
                .Add($"{fiscalYear}|{fiscalYear}|{fiscalYear}{fiscalQuarter}|{fiscalYear} Q{fiscalQuarter}|")
                .Add(IsHoliday(date) ? "true" : "false").EndRow();
        }

        private static bool IsHoliday(DateOnly date)
        {
            return (date.Month, date.Day) is (1, 1) or (7, 4) or (12, 25) ||
                (date.Month == 11 && date.DayOfWeek == DayOfWeek.Thursday && (date.Day - 1) / 7 == 3);
        }
    }
}
