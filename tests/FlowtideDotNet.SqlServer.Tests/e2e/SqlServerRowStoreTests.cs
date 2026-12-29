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

using FlowtideDotNet.Connector.SqlServer;
using FlowtideDotNet.Connector.SqlServer.SqlServer;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.SqlServer.Tests.e2e
{
    public class SqlServerRowStoreTests : IClassFixture<SqlServerEndToEndFixture>
    {
        private readonly SqlServerEndToEndFixture _fixture;

        public SqlServerRowStoreTests(SqlServerEndToEndFixture fixture)
        {
            _fixture = fixture;
        }

        private static decimal Gauge(SqlServerTestStream stream, string displayName, string gauge)
        {
            return stream.GetDiagnosticsGraph().Nodes.Values
                .Where(n => n.DisplayName == displayName)
                .SelectMany(n => n.Gauges).Where(g => g.Name.EndsWith(gauge))
                .SelectMany(g => g.Dimensions.Values).Select(d => d.Value).DefaultIfEmpty(0).Max();
        }

        private static WriteRelation Write(List<string>? declared, params string[] columns)
        {
            return new WriteRelation()
            {
                Input = new ReadRelation() { NamedTable = new NamedTable() { Names = ["t"] }, BaseSchema = new NamedStruct() { Names = columns.ToList() } },
                NamedObject = new NamedTable() { Names = ["db", "dbo", "dest"] },
                TableSchema = new NamedStruct() { Names = columns.ToList() },
                PrimaryKeyNames = declared
            };
        }

        [Fact]
        public void ASinkWithDeclaredKeysSaysWhereTheyAreWithoutALookup()
        {
            var factory = new SqlServerSinkFactory(new SqlServerSinkOptions() { ConnectionStringFunc = () => "" });

            Assert.Equal([2, 0], factory.GetRowStoreFetchKeyColumns(Write(["ID", "tenant"], "tenant", "name", "id")));
            Assert.Null(factory.GetRowStoreFetchKeyColumns(Write(["missing"], "tenant", "name")));
        }

        [Fact]
        public void ASinkThatCannotReachItsDatabaseFailsTheLookupEveryTime()
        {
            int asked = 0;
            var factory = new SqlServerSinkFactory(new SqlServerSinkOptions() { ConnectionStringFunc = () => { asked++; return ""; } });

            Assert.Throws<RowStoreKeyLookupException>(() => factory.GetRowStoreFetchKeyColumns(Write(null, "id", "name")));
            Assert.Throws<RowStoreKeyLookupException>(() => factory.GetRowStoreFetchKeyColumns(Write(null, "id", "name")));
            Assert.Equal(2, asked);
        }

        private async Task<string> Names(string table)
        {
            return await _fixture.ExecuteReader($"SELECT [id], [name], [note] FROM [test-db].[dbo].[{table}] ORDER BY [id]", reader =>
            {
                var rows = new List<string>();
                while (reader.Read())
                {
                    rows.Add($"{reader.GetInt32(0)}:{reader.GetString(1)}:{reader.GetString(2)}");
                }
                return string.Join(";", rows);
            });
        }

        [Fact]
        public async Task ATableIsReadThroughARowStoreAndWrittenByASinkThatFetches()
        {
            foreach (var table in new[] { "rowstore-src", "rowstore-dest" })
            {
                await _fixture.RunCommand($@"
                CREATE TABLE [test-db].[dbo].[{table}] (
                    [id] [int] primary key,
                    [name] [nvarchar](50) NOT NULL,
                    [note] [nvarchar](200) NOT NULL
                )");
            }
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[rowstore-src] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand("INSERT INTO [test-db].[dbo].[rowstore-src] ([id], [name], [note]) VALUES (1, 'one', 'first'), (2, 'two', 'second'), (3, 'three', 'third');");

            var stream = new SqlServerTestStream("SqlServerRowStore", _fixture.ConnectionString)
            {
                LateMaterialization = LateMaterializationMode.ForceOn
            };
            stream.RegisterTableProviders(builder => builder.AddSqlServerProvider(() => _fixture.ConnectionString));
            await stream.StartStream(@"
                INSERT INTO [test-db].[dbo].[rowstore-dest]
                SELECT [id], [name], [note]
                FROM [test-db].[dbo].[rowstore-src]
            ");

            async Task Until(string expected)
            {
                var until = DateTime.UtcNow.AddSeconds(90);
                while (await Names("rowstore-dest") != expected && DateTime.UtcNow < until)
                {
                    await stream.SchedulerTick();
                    await Task.Delay(100);
                }
                Assert.Equal(expected, await Names("rowstore-dest"));
            }

            await Until("1:one:first;2:two:second;3:three:third");
            Assert.DoesNotContain(stream.GetDiagnosticsGraph().Nodes.Values, x => x.DisplayName == "Fetch required columns");
            Assert.True(Gauge(stream, "SQL Server Sink", "fetched_rows") >= 3);

            await stream.StopStream();
            await stream.StartStream();

            await _fixture.RunCommand("UPDATE [test-db].[dbo].[rowstore-src] SET [note] = 'changed' WHERE [id] = 2; DELETE FROM [test-db].[dbo].[rowstore-src] WHERE [id] = 1; INSERT INTO [test-db].[dbo].[rowstore-src] ([id], [name], [note]) VALUES (4, 'four', 'fourth');");
            await Until("2:two:changed;3:three:third;4:four:fourth");
            await stream.DisposeAsync();
        }
    }
}
