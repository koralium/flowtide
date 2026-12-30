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

using DuckDB.NET.Data;
using System.Globalization;

namespace FlowtideDotNet.TpcDI.Validator
{
    /// <summary>
    /// Compares the result of the benchmark with the expected output after a batch.
    /// </summary>
    internal sealed class Comparison : IDisposable
    {
        private readonly DuckDBConnection _connection;
        private readonly string _expectedDirectory;
        private readonly int _exampleCount;

        public Comparison(string expectedDirectory, string actualDirectory, int? batch, int exampleCount)
        {
            _expectedDirectory = expectedDirectory;
            _exampleCount = exampleCount;
            _connection = new DuckDBConnection("Data Source=:memory:");
            _connection.Open();
            Execute("SET TimeZone = 'UTC'");
            Execute($"SET temp_directory = {Text(Path.Combine(Path.GetTempPath(), "flowtide-tpcdi-validator"))}");
            Execute("CREATE SCHEMA actual");
            foreach (var table in ComparedTable.All.Select(x => x.Name).Concat(ComparedTable.SurrogateKeys.Select(x => x.Table)).Append("DimBroker").Distinct())
            {
                var files = DeltaTable.GetFiles(Path.Combine(actualDirectory, table));
                if (files.Count == 0)
                {
                    throw new InvalidDataException($"{table} has no rows.");
                }
                Execute($"CREATE VIEW actual.{table} AS SELECT * FROM read_parquet([{string.Join(", ", files.Select(Text))}])");
            }
            // DimBroker only contains the id of the broker, which is also used as the surrogate key.
            Execute("CREATE VIEW brokers AS SELECT BrokerID AS SK_BrokerID, BrokerID FROM actual.DimBroker");
            // All batches have market data
            Batch = batch ?? (int)Scalar("SELECT CAST(max(BatchID) AS BIGINT) FROM actual.FactMarketHistory");
        }

        /// <summary>
        /// The last batch that the benchmark has loaded
        /// </summary>
        public int Batch { get; }

        /// <summary>
        /// Writes the differences to the console and returns true if there are none
        /// </summary>
        public bool Compare(ComparedTable table)
        {
            var actualTypes = GetActualTypes(table);
            var existing = table.Columns.Where(x => actualTypes.ContainsKey(x.Name)).ToArray();
            var missingColumns = table.Columns.Except(existing).Select(x => x.Name).ToArray();
            // The values are converted before they are compared, which would hide numbers and dates that are written as text.
            var textColumns = existing.Where(x => x.Type != "VARCHAR" && actualTypes[x.Name] == typeof(string)).Select(x => x.Name).ToArray();
            var columns = existing.Select(x => x.Name).ToArray();
            var keys = table.Columns.Take(table.KeyCount).Select(x => x.Name).ToArray();
            if (keys.Except(columns).Any())
            {
                throw new InvalidDataException($"{table.Name} does not have the columns that identify a row.");
            }
            var casts = string.Join(", ", existing.Select(x => $"CAST({x.Name} AS {x.Type}) AS {x.Name}"));

            var file = Path.Combine(_expectedDirectory, $"{table.Name}.txt");
            Execute($"""
                CREATE OR REPLACE TEMP TABLE expected AS SELECT {casts}
                FROM read_csv({Text(file)}, delim = '|', header = true, all_varchar = true, quote = '', escape = '', nullstr = '')
                WHERE CAST(FirstBatch AS INT) <= {Batch} AND (LastBatch IS NULL OR CAST(LastBatch AS INT) >= {Batch})
                """);
            Execute($"CREATE OR REPLACE TEMP TABLE result AS SELECT {casts} FROM ({table.ActualSql})");
            foreach (var (column, _) in existing.Where(x => x.Type == ComparedTable.Ratio))
            {
                Execute($"""
                    UPDATE result SET {column} = e.{column} FROM expected e
                    WHERE {string.Join(" AND ", keys.Select(x => $"e.{x} = result.{x}"))} AND abs(e.{column} - result.{column}) < 0.000001
                    """);
            }

            // Rows that are not exactly the same are matched by key, which shows if a row is missing or only has wrong values.
            // The columns get the prefix e for the expected and r for the result, all are null if there is no such row.
            var keyList = string.Join(", ", keys);
            Execute($"""
                CREATE OR REPLACE TEMP TABLE differences AS
                WITH e AS (SELECT *, 1 AS number FROM (SELECT * FROM expected EXCEPT ALL SELECT * FROM result)),
                r AS (SELECT *, row_number() OVER (PARTITION BY {keyList}) AS number FROM (SELECT * FROM result EXCEPT ALL SELECT * FROM expected))
                SELECT {string.Join(", ", columns.Append("number").Select(x => $"e.{x} AS e_{x}, r.{x} AS r_{x}"))}
                FROM e FULL JOIN r ON {string.Join(" AND ", keys.Append("number").Select(x => $"e.{x} IS NOT DISTINCT FROM r.{x}"))}
                """);
            var isExpected = $"EXISTS (SELECT 1 FROM expected e WHERE {string.Join(" AND ", keys.Select(x => $"e.{x} = r_{x}"))})";
            const string FromMissing = "FROM differences WHERE r_number IS NULL";
            const string FromWrong = "FROM differences WHERE e_number IS NOT NULL AND r_number IS NOT NULL";
            var fromDoubled = $"FROM differences WHERE e_number IS NULL AND {isExpected}";
            var fromExtra = $"FROM differences WHERE e_number IS NULL AND NOT {isExpected}";

            var expectedRows = Count("FROM expected");
            var missing = Count(FromMissing);
            var doubled = Count(fromDoubled);
            var extra = Count(fromExtra);
            var wrong = Count(FromWrong);
            var isSame = missing + doubled + extra + wrong + textColumns.Length + missingColumns.Length == 0;

            Console.WriteLine($"{(isSame ? "ok    " : "FAILED")} {table.Name}: {Number(expectedRows)} rows, " +
                (isSame ? "all correct" : $"{Number(missing)} missing, {Number(extra)} not expected, {Number(doubled)} doubled, {Number(wrong)} with wrong values"));
            if (isSame)
            {
                return true;
            }

            foreach (var column in missingColumns)
            {
                Console.WriteLine($"       {column} does not exist in the result");
            }
            foreach (var column in textColumns)
            {
                Console.WriteLine($"       {column} is written as text");
            }
            WriteExamples("missing", $"SELECT {KeyText("e", keys)} {FromMissing}");
            WriteExamples("not expected", $"SELECT {KeyText("r", keys)} {fromExtra}");
            WriteExamples("doubled", $"SELECT {KeyText("r", keys)} {fromDoubled}");
            foreach (var column in columns.Skip(table.KeyCount))
            {
                // Reported on their own, so they do not hide rows with another value.
                var isEmptyText = $"(e_{column} IS NULL AND CAST(r_{column} AS VARCHAR) IS NOT DISTINCT FROM '')";
                var emptyTextCount = Count($"{FromWrong} AND {isEmptyText}");
                if (emptyTextCount > 0)
                {
                    Console.WriteLine($"       {column}, {Number(emptyTextCount)} have an empty text instead of no value");
                }
                var fromColumn = $"{FromWrong} AND e_{column} IS DISTINCT FROM r_{column} AND NOT {isEmptyText}";
                var count = Count(fromColumn);
                if (count > 0)
                {
                    WriteExamples($"{column}, {Number(count)} wrong",
                        $"SELECT {KeyText("e", keys)} || ': expected ' || {ValueText($"e_{column}")} || ', was ' || {ValueText($"r_{column}")} {fromColumn}");
                }
            }
            return false;
        }

        /// <summary>
        /// Returns the types of the columns that exist in the result
        /// </summary>
        private Dictionary<string, Type> GetActualTypes(ComparedTable table)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = $"SELECT * FROM ({table.ActualSql}) LIMIT 0";
            using var reader = command.ExecuteReader();
            var types = new Dictionary<string, Type>(StringComparer.OrdinalIgnoreCase);
            for (int i = 0; i < reader.FieldCount; i++)
            {
                types.TryAdd(reader.GetName(i), reader.GetFieldType(i));
            }
            return types;
        }

        public bool CompareSurrogateKeys()
        {
            var isUnique = true;
            foreach (var (table, column) in ComparedTable.SurrogateKeys)
            {
                var repeated = Count($"FROM (SELECT {column} FROM actual.{table} GROUP BY {column} HAVING count(*) > 1 OR {column} IS NULL)");
                if (repeated > 0)
                {
                    Console.WriteLine($"FAILED {table}: {Number(repeated)} values of {column} are not unique");
                    isUnique = false;
                }
            }
            return isUnique;
        }

        private void WriteExamples(string title, string sql)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = $"SELECT * FROM ({sql}) ORDER BY 1 LIMIT {_exampleCount}";
            using var reader = command.ExecuteReader();
            var isFirst = true;
            while (reader.Read())
            {
                if (isFirst)
                {
                    Console.WriteLine($"       {title}");
                    isFirst = false;
                }
                Console.WriteLine($"         {reader.GetString(0)}");
            }
        }

        private static string KeyText(string prefix, string[] keys)
        {
            return string.Join(" || ', ' || ", keys.Select(x => $"'{x} ' || {ValueText($"{prefix}_{x}")}"));
        }

        private static string ValueText(string column)
        {
            // Dates are timestamps to find values with a time
            return $"coalesce(replace(CAST({column} AS VARCHAR), ' 00:00:00', ''), 'no value')";
        }

        private long Count(string from) => Scalar($"SELECT count(*) {from}");

        private long Scalar(string sql)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            return (long)command.ExecuteScalar()!;
        }

        private void Execute(string sql)
        {
            using var command = _connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }

        private static string Text(string value) => $"'{value.Replace("'", "''")}'";

        private static string Number(long value) => value.ToString("N0", CultureInfo.InvariantCulture);

        public void Dispose()
        {
            _connection.Dispose();
        }
    }
}
