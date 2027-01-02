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

using FlowtideDotNet.AcceptanceTests.Internal;
using FlowtideDotNet.Base;
using FlowtideDotNet.Connector.SqlServer;
using FlowtideDotNet.Core;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Tests.SqlServer;
using Microsoft.Data.SqlClient;
using Polly;
using Polly.Timeout;
using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Text;

namespace FlowtideDotNet.SqlServer.Tests.e2e
{
    public class SqlServerE2ETests : IClassFixture<SqlServerEndToEndFixture>
    {
        private readonly SqlServerEndToEndFixture _fixture;

        public SqlServerE2ETests(SqlServerEndToEndFixture fixture)
        {
            _fixture = fixture;
        }

        [Fact]
        public async Task SelectFromSqlServerIntoSqlServerWithDash()
        {
            var testName = "SelectFromSqlServerIntoSqlServer";


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table] (
                [id] [int] primary key,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest] (
                [id] [int] primary key,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table] ([id], [name], [guid-dash]) VALUES (1, 'test1', '57f20bbe-3a17-45a7-bacc-614d89bde120');
            ");

            var testStream = new SqlServerTestStream(testName, _fixture.ConnectionString);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest]
                SELECT
                    [id],
                    [name],
                    [guid-dash] 
                FROM [test-db].[dbo].[test-table]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
                if (count > 0)
                {
                    break;
                }
            }
            Assert.Equal(1, count);
        }

        [Theory]
        [InlineData("insert", "INSERT INTO {0} VALUES (1, 1, 3, 'third')", "first, second, third")]
        [InlineData("update", "UPDATE {0} SET [name] = 'changed' WHERE [order] = 2", "first, changed")]
        [InlineData("delete", "DELETE FROM {0} WHERE [order] = 1", "second")]
        public async Task ChangesAreReadWhenKeyNamesNeedBrackets(string operation, string change, string expected)
        {
            var source = $"[test-db].[dbo].[key-names-{operation}]";
            var destination = $"[test-db].[dbo].[key-names-{operation}-dest]";
            var columns = "([the-key] [int], [line no] [int], [order] [int], [name] [nvarchar](50) NOT NULL, PRIMARY KEY ([the-key], [line no], [order]))";

            await _fixture.RunCommand($"CREATE TABLE {source} {columns}");
            await _fixture.RunCommand($"ALTER TABLE {source} ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand($"INSERT INTO {source} VALUES (1, 1, 1, 'first'), (1, 1, 2, 'second')");
            await _fixture.RunCommand($"CREATE TABLE {destination} {columns}");

            await using var testStream = new SqlServerTestStream($"{nameof(ChangesAreReadWhenKeyNamesNeedBrackets)}_{operation}", _fixture.ConnectionString);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream($"INSERT INTO {destination} SELECT [the-key], [line no], [order], [name] FROM {source}");
            Assert.Equal("first, second", await WaitForNames(testStream, destination, "first, second"));

            await _fixture.RunCommand(string.Format(change, source));
            Assert.Equal(expected, await WaitForNames(testStream, destination, expected));
        }

        [Fact]
        public async Task AFailedQueryForChangesIsLogged()
        {
            await _fixture.RunCommand("CREATE TABLE [test-db].[dbo].[failed_changes] ([order] [int] PRIMARY KEY, [name] [nvarchar](50) NOT NULL)");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[failed_changes] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand("INSERT INTO [test-db].[dbo].[failed_changes] VALUES (1, 'first')");
            await _fixture.RunCommand("CREATE TABLE [test-db].[dbo].[failed_changes_dest] ([order] [int] PRIMARY KEY, [name] [nvarchar](50) NOT NULL)");

            var logs = new RingBufferLoggerProvider();
            await using var testStream = new SqlServerTestStream(nameof(AFailedQueryForChangesIsLogged), _fixture.ConnectionString);
            testStream.AddLoggerProvider(logs);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream("INSERT INTO [test-db].[dbo].[failed_changes_dest] SELECT [order], [name] FROM [test-db].[dbo].[failed_changes]");
            Assert.Equal("first", await WaitForNames(testStream, "[test-db].[dbo].[failed_changes_dest]", "first"));

            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[failed_changes] DISABLE CHANGE_TRACKING");

            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (logs.LinesContaining("Exception fetching changes").Count == 0 && DateTime.UtcNow < deadline)
            {
                await testStream.SchedulerTick();
                await Task.Delay(50);
            }
            var lines = logs.LinesContaining("Exception fetching changes");
            Assert.NotEmpty(lines);
            Assert.Contains("[Error]", lines[0]);
            Assert.Contains("Change tracking is not enabled on table", lines[0]);
        }

        [Fact]
        public async Task StoppingDuringTheQueryForChangesLogsNoError()
        {
            var logs = new RingBufferLoggerProvider();
            var testStream = await StartStreamReadingChanges("stopped_changes", logs, ResiliencePipeline.Empty);
            using var connection = await HoldTheQueryForChanges(testStream, "stopped_changes");

            // Shorter than the command timeout, which also ends the query
            await testStream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Empty(logs.LinesContaining("[Error]"));
        }

        /// <summary>
        /// A timeout in the resilience pipeline also cancels the query, but the stream is not stopping.
        /// </summary>
        [Fact]
        public async Task AQueryForChangesThatTimesOutIsLogged()
        {
            var logged = new LoggedLine("Exception fetching changes");
            await using var testStream = await StartStreamReadingChanges("timed_out_changes", logged.Provider, new ResiliencePipelineBuilder().AddTimeout(TimeSpan.FromSeconds(2)).Build());
            using var connection = await HoldTheQueryForChanges(testStream, "timed_out_changes");

            Assert.Contains("[Error]", await logged.Wait());
        }

        /// <summary>
        /// Starts a stream that has loaded the only row of the table.
        /// </summary>
        private async Task<SqlServerTestStream> StartStreamReadingChanges(string name, RingBufferLoggerProvider logs, ResiliencePipeline resiliencePipeline)
        {
            await _fixture.RunCommand($"CREATE TABLE [test-db].[dbo].[{name}] ([order] [int] PRIMARY KEY, [name] [nvarchar](50) NOT NULL)");
            await _fixture.RunCommand($"ALTER TABLE [test-db].[dbo].[{name}] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand($"INSERT INTO [test-db].[dbo].[{name}] VALUES (1, 'first')");
            await _fixture.RunCommand($"CREATE TABLE [test-db].[dbo].[{name}_dest] ([order] [int] PRIMARY KEY, [name] [nvarchar](50) NOT NULL)");

            var testStream = new SqlServerTestStream(name, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                ResiliencePipeline = resiliencePipeline
            });
            testStream.AddLoggerProvider(logs);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream($"INSERT INTO [test-db].[dbo].[{name}_dest] SELECT [order], [name] FROM [test-db].[dbo].[{name}]");
            Assert.Equal("first", await WaitForNames(testStream, $"[test-db].[dbo].[{name}_dest]", "first"));
            return testStream;
        }

        /// <summary>
        /// Locks the table and waits until the query for changes waits for the lock, which the returned connection holds.
        /// </summary>
        private async Task<SqlConnection> HoldTheQueryForChanges(SqlServerTestStream testStream, string table)
        {
            var connection = new SqlConnection(_fixture.ConnectionString);
            await connection.OpenAsync();
            try
            {
                await LockTable(connection, table);

                var deadline = DateTime.UtcNow.AddSeconds(30);
                while (await CountQueriesWaitingFor(connection) == 0)
                {
                    Assert.True(DateTime.UtcNow < deadline, "The query for changes never started");
                    await testStream.SchedulerTick();
                    await Task.Delay(50);
                }
                return connection;
            }
            catch
            {
                connection.Dispose();
                throw;
            }
        }

        private Task<int> CountQueriesWaitingFor(SqlConnection connection)
        {
            return _fixture.ExecuteReader($"SELECT COUNT(*) FROM sys.dm_exec_requests WHERE blocking_session_id = {connection.ServerProcessId}", (reader) =>
            {
                reader.Read();
                return reader.GetInt32(0);
            });
        }

        /// <summary>
        /// Waits until the names in key order are the expected ones, or until they have had time to arrive.
        /// </summary>
        private async Task<string> WaitForNames(SqlServerTestStream testStream, string table, string expected)
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            string names;
            do
            {
                await testStream.SchedulerTick();
                await Task.Delay(50);
                names = await _fixture.ExecuteReader($"SELECT [name] FROM {table} ORDER BY [order]", (reader) =>
                {
                    var found = new List<string>();
                    while (reader.Read())
                    {
                        found.Add(reader.GetString(0));
                    }
                    return string.Join(", ", found);
                });
            } while (names != expected && DateTime.UtcNow < deadline);

            return names;
        }

        [Fact]
        public async Task CustomPrimaryKeys()
        {
            var testName = "CustomPrimaryKeys";


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table2] (
                [id] [int] primary key,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table2] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest2] (
                [id] [int] IDENTITY(1,1) PRIMARY KEY,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table2] ([id], [name], [guid-dash]) VALUES (1, 'test1', '57f20bbe-3a17-45a7-bacc-614d89bde120');
            ");

            var testStream = new SqlServerTestStream(testName, _fixture.ConnectionString, new List<string>()
            {
                "name"
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest2]
                SELECT
                    [name],
                    [guid-dash] 
                FROM [test-db].[dbo].[test-table2]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest2]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
                if (count > 0)
                {
                    break;
                }
            }
            Assert.Equal(1, count);
        }

        [Fact]
        public async Task CustomPrimaryKeysNotOnPosition0()
        {
            var testName = "CustomPrimaryKeysNotOnPosition0";


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table3] (
                [id] [int] primary key,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table3] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest3] (
                [id] [int] IDENTITY(1,1) PRIMARY KEY,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table3] ([id], [name], [guid-dash]) VALUES (1, 'test1', '57f20bbe-3a17-45a7-bacc-614d89bde120');
            ");

            var testStream = new SqlServerTestStream(testName, _fixture.ConnectionString, new List<string>()
            {
                "name"
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest3]
                SELECT
                    [guid-dash],
                    [name]
                FROM [test-db].[dbo].[test-table3]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest3]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
                if (count > 0)
                {
                    break;
                }
            }
            Assert.Equal(1, count);

            await _fixture.RunCommand(@"
            UPDATE [test-db].[dbo].[test-table3] SET [guid-dash] = '57f20bbe-3a17-45a7-bacc-614d89bde121' WHERE name = 'test1';
            ");

            var expectedGuid = Guid.Parse("57f20bbe-3a17-45a7-bacc-614d89bde121");

            while (true)
            {
                await testStream.SchedulerTick();
                var g = await _fixture.ExecuteReader("SELECT [guid-dash] from [test-db].[dbo].[test-dest3] WHERE name = 'test1'", (reader) =>
                {
                    reader.Read();
                    return reader.GetGuid(0);
                });
                if (g.Equals(expectedGuid))
                {
                    break;
                }
            }
            Assert.Equal(1, count);
        }

        [Fact]
        public async Task DateTimeReadAndWrite()
        {
            var testName = "DateTimeReadAndWrite";


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table4] (
                [id] [int] primary key,
                [created] [datetime] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table4] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest4] (
                [id] [int]  PRIMARY KEY,
                [created] [datetime] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table4] ([id], [created]) VALUES (1, '2024-01-03');
            ");

            var testStream = new SqlServerTestStream(testName, _fixture.ConnectionString);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest4]
                SELECT
                    id,
                    created
                FROM [test-db].[dbo].[test-table4]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest4]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
                if (count > 0)
                {
                    break;
                }
            }
            Assert.Equal(1, count);

            var expectedDate = new DateTime(2024, 1, 3);

            var date = await _fixture.ExecuteReader("SELECT [created] from [test-db].[dbo].[test-dest4] WHERE id = 1", (reader) =>
            {
                reader.Read();
                return reader.GetDateTime(0);
            });
            Assert.Equal(expectedDate, date);
        }

        [Fact]
        public async Task DateTimeOffsetReadAndWrite()
        {
            var testName = "DateTimeOffsetReadAndWrite";


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table5] (
                [id] [int] primary key,
                [created] [datetimeoffset] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table5] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest5] (
                [id] [int]  PRIMARY KEY,
                [created] [datetimeoffset] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table5] ([id], [created]) VALUES (1, '2024-01-03 00:00:00+01:00');
            ");

            var testStream = new SqlServerTestStream(testName, _fixture.ConnectionString);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest5]
                SELECT
                    id,
                    created
                FROM [test-db].[dbo].[test-table5]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest5]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
                if (count > 0)
                {
                    break;
                }
            }
            Assert.Equal(1, count);

            var expectedDate = new DateTimeOffset(new DateTime(2024, 1, 3), TimeSpan.FromHours(1));

            var date = await _fixture.ExecuteReader("SELECT [created] from [test-db].[dbo].[test-dest5] WHERE id = 1", (reader) =>
            {
                reader.Read();
                return reader.GetDateTimeOffset(0);
            });
            Assert.Equal(expectedDate, date);
        }

        [Fact]
        public async Task SelectFromView()
        {
            var testName = nameof(SelectFromView);
            var sourceTableName = $"{testName}_source";
            var sourceViewName = $"{sourceTableName}_view";
            var destinationTableName = $"{testName}_destination";

            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{sourceTableName}] (
                [id] [int] primary key,
                [age] [int] NOT NULL
            )");

            await _fixture.RunCommand($@"
            CREATE VIEW [{sourceViewName}] AS 
            SELECT [id], [age] FROM [test-db].[dbo].[{sourceTableName}];
            ");

            await _fixture.RunCommand($"ALTER TABLE [test-db].[dbo].[{sourceTableName}] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{destinationTableName}] (
                [id] [int]  PRIMARY KEY,
                [age] [int] NOT NULL
            )");

            var expectedValues = new List<(int, int)>
            {
                (1, 1),
                (2, 2),
                (3, 3),
                (4, 4),
                (5, 5)
            };

            // Insert some data
            await _fixture.RunCommand($@"
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[0].Item1}, {expectedValues[0].Item2});
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[1].Item1}, {expectedValues[1].Item2});
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[2].Item1}, {expectedValues[2].Item2});
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[3].Item1}, {expectedValues[3].Item2});
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[4].Item1}, {expectedValues[4].Item2});
            ");

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                EnableFullReload = true,
                FullReloadInterval = TimeSpan.FromSeconds(60)
            });

            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });

            await testStream.StartStream($@"
                INSERT INTO [test-db].[dbo].[{destinationTableName}]
                SELECT
                    id,
                    age
                FROM [test-db].[dbo].[{sourceViewName}]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader($"SELECT count(*) from [test-db].[dbo].[{destinationTableName}]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });

                if (count >= expectedValues.Count)
                {
                    break;
                }
            }

            var result = await _fixture.ExecuteReader($"SELECT [id], [age] from [test-db].[dbo].[{destinationTableName}]", (reader) =>
            {
                var rows = new List<(int, int)>();
                while (reader.Read())
                {
                    rows.Add((reader.GetInt32(0), reader.GetInt32(1)));
                }

                return rows;
            });

            Assert.Equal(expectedValues, result);
        }

        [Fact]
        public async Task FullLoadOnTableWithoutChangeTrackingIfAllowed()
        {
            var testName = nameof(FullLoadOnTableWithoutChangeTrackingIfAllowed);
            var sourceTableName = $"{testName}_source";
            var destinationTableName = $"{testName}_destination";

            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{sourceTableName}] (
                [id] [int] primary key,
                [age] [int] NOT NULL
            )");

            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{destinationTableName}] (
                [id] [int]  PRIMARY KEY,
                [age] [int] NOT NULL
            )");

            var expectedValues = new List<(int, int)>
            {
                (1, 1),
                (2, 2),
                (3, 3),
                (4, 4),
                (5, 5)
            };

            // Insert some data
            await _fixture.RunCommand($@"
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[0].Item1}, {expectedValues[0].Item2});
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[1].Item1}, {expectedValues[1].Item2});
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[2].Item1}, {expectedValues[2].Item2});
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[3].Item1}, {expectedValues[3].Item2});
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES ({expectedValues[4].Item1}, {expectedValues[4].Item2});
            ");

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                EnableFullReload = true,
                AllowFullReloadOnTablesWithoutChangeTracking = true,
                FullReloadInterval = TimeSpan.FromMinutes(1)
            });

            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });

            await testStream.StartStream($@"
                INSERT INTO [test-db].[dbo].[{destinationTableName}]
                SELECT
                    id,
                    age
                FROM [test-db].[dbo].[{sourceTableName}]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader($"SELECT count(*) from [test-db].[dbo].[{destinationTableName}]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });

                if (count >= expectedValues.Count)
                {
                    break;
                }
            }

            var result = await _fixture.ExecuteReader($"SELECT [id], [age] from [test-db].[dbo].[{destinationTableName}]", (reader) =>
            {
                var rows = new List<(int, int)>();
                while (reader.Read())
                {
                    rows.Add((reader.GetInt32(0), reader.GetInt32(1)));
                }

                return rows;
            });

            Assert.Equal(expectedValues, result);
        }

        [Theory]
        [InlineData(true, null)]
        [InlineData(false, 1)]
        public async Task FullLoadOnTableWithoutChangeTrackingThrows(bool allow, int? fromMinutes)
        {
            var testName = $"{nameof(FullLoadOnTableWithoutChangeTrackingThrows)}_{allow}_{fromMinutes}";
            var sourceTableName = $"{testName}_{allow}_{fromMinutes}_source";
            var destinationTableName = $"{testName}_{allow}_{fromMinutes}_destination";

            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{sourceTableName}] (
                [id] [int] primary key,
                [age] [int] NOT NULL
            )");

            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{destinationTableName}] (
                [id] [int]  PRIMARY KEY,
                [age] [int] NOT NULL
            )");

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                EnableFullReload = true,
                AllowFullReloadOnTablesWithoutChangeTracking = allow,
                FullReloadInterval = fromMinutes.HasValue ? TimeSpan.FromMinutes(fromMinutes.Value) : null
            });

            var plan = $@"INSERT INTO [test-db].[dbo].[{destinationTableName}]
                SELECT
                    id,
                    age
                FROM [test-db].[dbo].[{sourceTableName}]";

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () => await testStream.StartStream(plan));
            Assert.NotEmpty(exception.Message);
        }

        private sealed record NullableKeyRow(int? A, int? B, int? C);

        private sealed record LineRow(int? Order, int LineNo);

        private sealed record NameRow(string Name, string? Note);

        /// <summary>
        /// Reads from SQL Server and keeps the result in memory.
        /// </summary>
        private sealed class SqlServerSourceTestStream(string testName, SqlServerSourceOptions options) : FlowtideTestStream(testName)
        {
            protected override void AddReadResolvers(IConnectorManager connectorManger)
            {
                connectorManger.AddSqlServerSource(options);
            }
        }

        /// <summary>
        /// Without a primary key all columns are the key. The first batch ends after 10000 of the 12000 rows, on a null in the column.
        /// </summary>
        [Theory]
        [InlineData("table", "first")]
        [InlineData("table", "middle")]
        [InlineData("table", "last")]
        [InlineData("view", "first")]
        [InlineData("view", "middle")]
        [InlineData("view", "last")]
        [InlineData("partitioned", "first")]
        [InlineData("partitioned", "middle")]
        [InlineData("partitioned", "last")]
        public async Task FullLoadReadsAllRowsAfterNullInAKeyColumn(string source, string nullColumn)
        {
            var values = nullColumn switch
            {
                "first" => "IIF(n <= 11000, NULL, n), n, 1",
                "middle" => "1, IIF(n <= 11000, NULL, n), n",
                _ => "1, IIF(n <= 10000, n, 10000), IIF(n <= 10000, NULL, n)"
            };

            await AssertFullLoadWithoutPrimaryKey($"null_key_{source}_{nullColumn}", source, "[a] [int] NULL, [b] [int] NULL, [c] [int] NULL", "[a], [b], [c]", values, 12000, (reader) =>
            {
                int? Value(int ordinal) => reader.IsDBNull(ordinal) ? null : reader.GetInt32(ordinal);

                return new NullableKeyRow(Value(0), Value(1), Value(2));
            });
        }

        /// <summary>
        /// The collation ignores casing and trailing spaces, so rows 10000 to 10002 are equal where the first batch ends.
        /// </summary>
        [Theory]
        [InlineData("table")]
        [InlineData("view")]
        [InlineData("partitioned")]
        public async Task FullLoadReadsRowsThatAreEqualInTheCollation(string source)
        {
            var values = "CASE n WHEN 10000 THEN 'x' WHEN 10001 THEN 'X' WHEN 10002 THEN 'x ' WHEN 10003 THEN 'y' ELSE CONCAT('a', n) END, NULL";

            await AssertFullLoadWithoutPrimaryKey($"equal_{source}", source, "[name] [nvarchar](20) COLLATE Latin1_General_100_CI_AS NOT NULL, [note] [nvarchar](20) NULL", "[name], [note]", values, 10003, (reader) => new NameRow(reader.GetString(0), reader.IsDBNull(1) ? null : reader.GetString(1)));
        }

        /// <summary>
        /// The filter matches 12000 of the 24000 rows, and the query names an empty table.
        /// </summary>
        [Theory]
        [InlineData("table")]
        [InlineData("partitioned")]
        public async Task FullLoadReadsAllFilteredRowsOfARenamedTable(string source)
        {
            await AssertFullLoadWithoutPrimaryKey($"filtered_{source}", source, "[order] [int] NULL, [line no] [int] NOT NULL", "[order], [line no]", "IIF(n <= 20000, NULL, n), n", 24000, (reader) => new LineRow(reader.IsDBNull(0) ? null : reader.GetInt32(0), reader.GetInt32(1)), "[line no] <= 11000 OR [line no] > 23000", renamed: true);
        }

        /// <summary>
        /// Fills a table without a primary key with the values for n from 1 to the row count, and reads it from the source, which is table, view or partitioned.
        /// </summary>
        private async Task AssertFullLoadWithoutPrimaryKey<T>(string name, string source, string columnDefinitions, string columns, string values, int rowCount, Func<SqlDataReader, T> readRow, string? filter = null, bool renamed = false)
        {
            var table = $"[test-db].[dbo].[{name}]";
            var storage = "";
            if (source == "partitioned")
            {
                await _fixture.RunCommand($"CREATE PARTITION FUNCTION [{name}-function] (int) AS RANGE LEFT FOR VALUES (1)");
                await _fixture.RunCommand($"CREATE PARTITION SCHEME {name}_scheme AS PARTITION [{name}-function] ALL TO ([PRIMARY])");
                storage = $"ON {name}_scheme([the region])";
            }
            await _fixture.RunCommand($"CREATE TABLE {table} ({columnDefinitions}, [the region] [int] NOT NULL) {storage}");
            await AssertIsPartitioned(table, source == "partitioned");
            await _fixture.RunCommand($@"
            WITH numbers AS (SELECT TOP ({rowCount}) CAST(ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS int) AS n FROM sys.all_columns x CROSS JOIN sys.all_columns y)
            INSERT INTO {table} ({columns}, [the region]) SELECT {values}, 1 FROM numbers");

            var readFrom = table;
            if (source == "view")
            {
                await _fixture.RunCommand($"CREATE VIEW [dbo].[{name}_view] AS SELECT {columns} FROM {table}");
                readFrom = $"[test-db].[dbo].[{name}_view]";
            }
            if (renamed)
            {
                readFrom = $"[test-db].[dbo].[{name}_original]";
                await _fixture.RunCommand($"CREATE TABLE {readFrom} ({columnDefinitions})");
            }
            var where = filter == null ? "" : $"WHERE {filter}";

            await using var testStream = new SqlServerSourceTestStream(name, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                EnableFullReload = true,
                AllowFullReloadOnTablesWithoutChangeTracking = true,
                FullReloadInterval = TimeSpan.FromHours(1),
                TableNameTransform = renamed ? _ => ["test-db", "dbo", name] : null
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream($"INSERT INTO output SELECT {columns} FROM {readFrom} {where}");
            await testStream.WaitForUpdate().WaitAsync(TimeSpan.FromSeconds(60));

            var expected = await _fixture.ExecuteReader($"SELECT {columns} FROM {table} {where}", (reader) =>
            {
                var rows = new List<T>();
                while (reader.Read())
                {
                    rows.Add(readRow(reader));
                }
                return rows;
            });
            Assert.Equal(filter == null ? rowCount : 12000, expected.Count);
            testStream.AssertCurrentDataEqual(expected);
        }

        [Theory]
        [InlineData(true, null)]
        [InlineData(false, null)]
        public async Task ViewWithoutFullLoadThrows(bool allow, int? fromMinutes)
        {
            var testName = $"{nameof(ViewWithoutFullLoadThrows)}_{allow}_{fromMinutes}";
            var sourceTableName = $"{testName}_{allow}_{fromMinutes}_source";
            var sourceViewName = $"{testName}_{allow}_{fromMinutes}_view_source";
            var destinationTableName = $"{testName}_{allow}_{fromMinutes}_destination";

            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{sourceTableName}] (
                [id] [int] primary key,
                [age] [int] NOT NULL
            )");
            await _fixture.RunCommand($@"
                CREATE VIEW [{sourceViewName}] AS 
                SELECT [id], [age] FROM [test-db].[dbo].[{sourceTableName}];
            ");
            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{destinationTableName}] (
                [id] [int]  PRIMARY KEY,
                [age] [int] NOT NULL
            )");

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                EnableFullReload = allow,
                FullReloadInterval = fromMinutes.HasValue ? TimeSpan.FromMinutes(fromMinutes.Value) : null
            });

            var plan = $@"INSERT INTO [test-db].[dbo].[{destinationTableName}]
                SELECT
                    id,
                    age
                FROM [test-db].[dbo].[{sourceViewName}]";

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () => await testStream.StartStream(plan));
            Assert.NotEmpty(exception.Message);
        }

        [Fact]
        public async Task TableFullLoadWithTooManyRowsThrows()
        {
            var testName = nameof(TableFullLoadWithTooManyRowsThrows);
            var sourceTableName = $"{testName}_source";
            var sourceViewName = $"{testName}_view_source";
            var destinationTableName = $"{testName}_destination";

            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{sourceTableName}] (
                [id] [int] primary key,
                [age] [int] NOT NULL
            )");

            await _fixture.RunCommand($@"
                CREATE VIEW [{sourceViewName}] AS 
                SELECT [id], [age] FROM [test-db].[dbo].[{sourceTableName}];
            ");

            await _fixture.RunCommand($@"
            CREATE TABLE [test-db].[dbo].[{destinationTableName}] (
                [id] [int]  PRIMARY KEY,
                [age] [int] NOT NULL
            )");

            await _fixture.RunCommand($@"
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES (1, 2);
            INSERT INTO [test-db].[dbo].[{sourceTableName}] ([id], [age]) VALUES (2, 2);
            ");

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                EnableFullReload = true,
                FullReloadInterval = TimeSpan.FromSeconds(30),
                FullLoadMaxRowCount = 1
            }, default);

            var plan = $@"INSERT INTO [test-db].[dbo].[{destinationTableName}]
                SELECT
                    id,
                    age
                FROM [test-db].[dbo].[{sourceViewName}]";

            var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () => await testStream.StartStream(plan));
            Assert.NotEmpty(exception.Message);
        }

        /// <summary>
        /// A table that is not seen as partitioned is also read, but by the other source.
        /// </summary>
        private async Task AssertIsPartitioned(string table, bool expected = true)
        {
            using var connection = new SqlConnection(_fixture.ConnectionString);
            await connection.OpenAsync();
            var metadata = await SqlServerUtils.GetPartitionMetadata(connection, table.Replace("[", "").Replace("]", ""));
            Assert.Equal(expected, metadata != null);
        }

        /// <summary>
        /// The first partition has more rows than a batch, and with several lines per order the first batch ends inside an order.
        /// </summary>
        [Theory]
        [InlineData("only_key", "[order_id]", "[order_id]", 12000, 16000, 1)]
        [InlineData("last_key", "[order_id], [line_no]", "[line_no]", 3, 4000, 4)]
        [InlineData("first_key", "[line_no], [order_id]", "[line_no]", 3, 4000, 4)]
        public async Task FullLoadReadsAllRowsOfAPartitionedTable(string name, string primaryKey, string partitionColumn, int lastInFirstPartition, int orders, int linesPerOrder)
        {
            var source = $"[test-db].[dbo].[partitioned_{name}]";
            var destination = $"[test-db].[dbo].[partitioned_{name}_dest]";

            await _fixture.RunCommand($"CREATE PARTITION FUNCTION {name}_function (int) AS RANGE LEFT FOR VALUES ({lastInFirstPartition})");
            await _fixture.RunCommand($"CREATE PARTITION SCHEME {name}_scheme AS PARTITION {name}_function ALL TO ([PRIMARY])");
            await _fixture.RunCommand($"CREATE TABLE {source} ([order_id] [int], [line_no] [int], PRIMARY KEY ({primaryKey})) ON {name}_scheme({partitionColumn})");
            await AssertIsPartitioned(source);
            await _fixture.RunCommand($"ALTER TABLE {source} ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand($@"
            WITH numbers AS (SELECT TOP ({orders}) CAST(ROW_NUMBER() OVER (ORDER BY (SELECT 1)) AS int) AS n FROM sys.all_columns a CROSS JOIN sys.all_columns b)
            INSERT INTO {source} ([order_id], [line_no]) SELECT o.n, l.n FROM numbers o JOIN numbers l ON l.n <= {linesPerOrder}");
            await _fixture.RunCommand($"CREATE TABLE {destination} ([order_id] [int], [line_no] [int], PRIMARY KEY ([order_id], [line_no]))");

            Assert.Equal(0, await CountRowsNotLoaded($"{nameof(FullLoadReadsAllRowsOfAPartitionedTable)}_{name}", source, destination));
        }

        /// <summary>
        /// Without a primary key all columns are the key, and the partition column can be null.
        /// </summary>
        [Fact]
        public async Task FullLoadReadsAllRowsWithoutAPartitionValue()
        {
            var source = "[test-db].[dbo].[no_partition_value]";
            var destination = "[test-db].[dbo].[no_partition_value_dest]";

            await _fixture.RunCommand("CREATE PARTITION FUNCTION no_value_function (int) AS RANGE LEFT FOR VALUES (10)");
            await _fixture.RunCommand("CREATE PARTITION SCHEME no_value_scheme AS PARTITION no_value_function ALL TO ([PRIMARY])");
            await _fixture.RunCommand($"CREATE TABLE {source} ([line_no] [int] NULL, [order_id] [int] NOT NULL) ON no_value_scheme([line_no])");
            await _fixture.RunCommand($"INSERT INTO {source} ([order_id]) SELECT TOP (12000) ROW_NUMBER() OVER (ORDER BY (SELECT 1)) FROM sys.all_columns a CROSS JOIN sys.all_columns b");
            await _fixture.RunCommand($"CREATE TABLE {destination} ([order_id] [int] PRIMARY KEY, [line_no] [int])");

            Assert.Equal(0, await CountRowsNotLoaded(nameof(FullLoadReadsAllRowsWithoutAPartitionValue), source, destination));
        }

        /// <summary>
        /// The connection of a partition must be returned before the pool is empty.
        /// </summary>
        [Fact]
        public async Task FullLoadReadsAllRowsOfMorePartitionsThanConnections()
        {
            var source = "[test-db].[dbo].[many_partitions]";
            var destination = "[test-db].[dbo].[many_partitions_dest]";

            await _fixture.RunCommand("CREATE PARTITION FUNCTION many_function (int) AS RANGE LEFT FOR VALUES (1, 2, 3, 4, 5, 6, 7, 8, 9)");
            await _fixture.RunCommand("CREATE PARTITION SCHEME many_scheme AS PARTITION many_function ALL TO ([PRIMARY])");
            await _fixture.RunCommand($"CREATE TABLE {source} ([order_id] [int], [line_no] [int], PRIMARY KEY ([order_id], [line_no])) ON many_scheme([line_no])");
            await _fixture.RunCommand($"INSERT INTO {source} ([order_id], [line_no]) VALUES (1, 1), (1, 2), (1, 3), (1, 4), (1, 5), (1, 6), (1, 7), (1, 8), (1, 9), (1, 10)");
            await _fixture.RunCommand($"CREATE TABLE {destination} ([order_id] [int], [line_no] [int], PRIMARY KEY ([order_id], [line_no]))");

            Assert.Equal(0, await CountRowsNotLoaded(nameof(FullLoadReadsAllRowsOfMorePartitionsThanConnections), source, destination, maxConnections: 5));
        }

        /// <summary>
        /// Waits until the destination has all rows, or until it has had time to get them.
        /// </summary>
        private async Task<int> CountRowsNotLoaded(string testName, string source, string destination, int maxConnections = 100)
        {
            // Longer than the test waits, a retry could otherwise find a connection that garbage collection returned
            var connectionString = new SqlConnectionStringBuilder(_fixture.ConnectionString) { MaxPoolSize = maxConnections, ConnectTimeout = 120 }.ToString();
            await using var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => connectionString,
                EnableFullReload = true,
                AllowFullReloadOnTablesWithoutChangeTracking = true,
                FullReloadInterval = TimeSpan.FromHours(1)
            }, new SqlServerSinkOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream($"INSERT INTO {destination} SELECT [order_id], [line_no] FROM {source}");

            var deadline = DateTime.UtcNow.AddSeconds(30);
            int missing;
            do
            {
                await testStream.SchedulerTick();
                await Task.Delay(50);
                missing = await _fixture.ExecuteReader($"SELECT COUNT(*) FROM (SELECT [order_id], [line_no] FROM {source} EXCEPT SELECT [order_id], [line_no] FROM {destination}) m", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
            } while (missing > 0 && DateTime.UtcNow < deadline);

            return missing;
        }

        /// <summary>
        /// An xml column cannot be compared, so the query of the partition fails.
        /// </summary>
        [Fact]
        public async Task AFailedPartitionQueryIsLogged()
        {
            await _fixture.RunCommand("CREATE PARTITION FUNCTION failed_query_function (int) AS RANGE LEFT FOR VALUES (10)");
            await _fixture.RunCommand("CREATE PARTITION SCHEME failed_query_scheme AS PARTITION failed_query_function ALL TO ([PRIMARY])");
            await _fixture.RunCommand("CREATE TABLE [test-db].[dbo].[failed_query] ([id] [int] PRIMARY KEY, [doc] [xml]) ON failed_query_scheme([id])");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[failed_query] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");

            var line = await WaitForErrorInFirstLoad("failed_query", "SELECT id FROM [test-db].[dbo].[failed_query] WHERE doc = 'a'", "Exception fetching initial data", _fixture.ConnectionString);

            Assert.Contains("[Error]", line);
            Assert.Contains("incompatible in the equal to operator", line);
        }

        /// <summary>
        /// The second row fails when it is read, the connection must still be returned to the pool.
        /// </summary>
        [Theory]
        [InlineData("")]
        [InlineData("ON failed_read_scheme([id])")]
        public async Task AFailedReadReturnsTheConnection(string storage)
        {
            var name = storage == "" ? "failed_read" : "failed_read_partitioned";
            if (storage != "")
            {
                await _fixture.RunCommand("CREATE PARTITION FUNCTION failed_read_function (int) AS RANGE LEFT FOR VALUES (10)");
                await _fixture.RunCommand("CREATE PARTITION SCHEME failed_read_scheme AS PARTITION failed_read_function ALL TO ([PRIMARY])");
            }
            await _fixture.RunCommand($"CREATE TABLE [test-db].[dbo].[{name}] ([id] [int] PRIMARY KEY, [divisor] [int] NOT NULL, [result] AS (1 / [divisor])) {storage}");
            await _fixture.RunCommand($"ALTER TABLE [test-db].[dbo].[{name}] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand($"INSERT INTO [test-db].[dbo].[{name}] ([id], [divisor]) VALUES (1, 1), (2, 0)");
            var connectionString = new SqlConnectionStringBuilder(_fixture.ConnectionString) { ApplicationName = name }.ToString();
            using var opened = new OpenedConnections(name);

            await WaitForErrorInFirstLoad(name, $"SELECT id, result FROM [test-db].[dbo].[{name}]", "Divide by zero", connectionString);

            Assert.NotEmpty(opened.Connections);
            Assert.All(opened.Connections, connection => Assert.Equal(ConnectionState.Closed, connection.State));
        }

        /// <summary>
        /// Keeps the connections that are opened, garbage collection can otherwise close one that the source forgot.
        /// </summary>
        private sealed class OpenedConnections : IObserver<DiagnosticListener>, IObserver<KeyValuePair<string, object?>>, IDisposable
        {
            private readonly string _applicationName;
            private readonly ConcurrentQueue<IDisposable> _subscriptions = new();

            public OpenedConnections(string applicationName)
            {
                _applicationName = applicationName;
                _subscriptions.Enqueue(DiagnosticListener.AllListeners.Subscribe(this));
            }

            public ConcurrentQueue<SqlConnection> Connections { get; } = new();

            public void OnNext(DiagnosticListener listener)
            {
                if (listener.Name == "SqlClientDiagnosticListener")
                {
                    _subscriptions.Enqueue(listener.Subscribe(this));
                }
            }

            public void OnNext(KeyValuePair<string, object?> value)
            {
                if (value.Key == "Microsoft.Data.SqlClient.WriteConnectionOpenAfter"
                    && value.Value?.GetType().GetProperty("Connection")?.GetValue(value.Value) is SqlConnection connection
                    && new SqlConnectionStringBuilder(connection.ConnectionString).ApplicationName == _applicationName)
                {
                    Connections.Enqueue(connection);
                }
            }

            public void OnCompleted()
            {
            }

            public void OnError(Exception error)
            {
            }

            public void Dispose()
            {
                foreach (var subscription in _subscriptions)
                {
                    subscription.Dispose();
                }
            }
        }

        /// <summary>
        /// Starts a stream, stops it when the text is logged, and returns what was logged.
        /// </summary>
        private async Task<string> WaitForErrorInFirstLoad(string testName, string query, string text, string connectionString)
        {
            var logged = new LoggedLine(text);
            await using var testStream = new SqlServerSourceTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => connectionString,
                ResiliencePipeline = ResiliencePipeline.Empty
            });
            testStream.AddLoggerProvider(logged.Provider);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream($"INSERT INTO output {query}");

            return await logged.Wait();
        }

        /// <summary>
        /// The first line with the text that is logged.
        /// </summary>
        private sealed class LoggedLine
        {
            private readonly TaskCompletionSource<string> _line = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public LoggedLine(string text)
            {
                Provider = new RingBufferLoggerProvider
                {
                    OnLine = line =>
                    {
                        if (line.Contains(text, StringComparison.Ordinal))
                        {
                            _line.TrySetResult(line);
                        }
                    }
                };
            }

            public RingBufferLoggerProvider Provider { get; }

            // Shorter than the command timeout, which also logs an error
            public Task<string> Wait() => _line.Task.WaitAsync(TimeSpan.FromSeconds(20));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task StoppingDuringTheFirstLoadLogsNoError(bool partitioned)
        {
            var logs = new RingBufferLoggerProvider();
            var (testStream, connection) = await StartFirstLoadOfALockedTable("stopped_query", partitioned, Timeout.InfiniteTimeSpan, logs);
            using var _ = connection;

            // Shorter than the command timeout, which also ends the query
            await testStream.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Empty(logs.LinesContaining("[Error]"));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AFirstLoadThatTimesOutIsLogged(bool partitioned)
        {
            var logged = new LoggedLine("Exception fetching initial data");
            var (testStream, connection) = await StartFirstLoadOfALockedTable("timed_out_query", partitioned, TimeSpan.FromSeconds(2), logged.Provider);
            await using var _ = testStream;
            using var __ = connection;

            Assert.Contains("[Error]", await logged.Wait());
        }

        /// <summary>
        /// Returns when the query of the first load waits for a lock on the table, which the returned connection holds.
        /// </summary>
        private async Task<(SqlServerSourceTestStream Stream, SqlConnection Connection)> StartFirstLoadOfALockedTable(string name, bool partitioned, TimeSpan queryTimeout, RingBufferLoggerProvider logs)
        {
            var storage = "";
            if (partitioned)
            {
                name += "_partitioned";
                storage = $"ON {name}_scheme([id])";
                await _fixture.RunCommand($"CREATE PARTITION FUNCTION {name}_function (int) AS RANGE LEFT FOR VALUES (10)");
                await _fixture.RunCommand($"CREATE PARTITION SCHEME {name}_scheme AS PARTITION {name}_function ALL TO ([PRIMARY])");
            }
            await _fixture.RunCommand($"CREATE TABLE [test-db].[dbo].[{name}] ([id] [int] PRIMARY KEY, [name] [nvarchar](50)) {storage}");
            await _fixture.RunCommand($"ALTER TABLE [test-db].[dbo].[{name}] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand($"INSERT INTO [test-db].[dbo].[{name}] ([id]) VALUES (1)");
            await AssertIsPartitioned($"[test-db].[dbo].[{name}]", partitioned);

            var connection = new SqlConnection(_fixture.ConnectionString);
            await connection.OpenAsync();
            var locking = new Lazy<Task>(() => LockTable(connection, name));
            var testStream = new SqlServerSourceTestStream(name, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                // Called right before the query, a stream cannot start on a locked table
                ResiliencePipeline = new ResiliencePipelineBuilder().AddTimeout(new TimeoutStrategyOptions
                {
                    TimeoutGenerator = async _ =>
                    {
                        await locking.Value;
                        return queryTimeout;
                    }
                }).Build()
            });
            testStream.AddLoggerProvider(logs);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            try
            {
                await testStream.StartStream($"INSERT INTO output SELECT id, name FROM [test-db].[dbo].[{name}]");

                var deadline = DateTime.UtcNow.AddSeconds(30);
                while (await CountQueriesWaitingFor(connection) == 0)
                {
                    Assert.True(DateTime.UtcNow < deadline, "The query never started");
                    await Task.Delay(50);
                }
                return (testStream, connection);
            }
            catch
            {
                connection.Dispose();
                await testStream.DisposeAsync();
                throw;
            }
        }

        /// <summary>
        /// The table is locked until the connection is closed.
        /// </summary>
        private static async Task LockTable(SqlConnection connection, string table)
        {
            using var update = new SqlCommand($"UPDATE [dbo].[{table}] WITH (TABLOCKX) SET [name] = 'locked'", connection, connection.BeginTransaction());
            await update.ExecuteNonQueryAsync();
        }

        [Fact]
        public async Task CustomDestinationTable()
        {
            var testName = nameof(CustomDestinationTable);


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table6] (
                [id] [int] primary key,
                [created] [datetimeoffset] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table6] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[testdest6] (
                [id] [int]  PRIMARY KEY,
                [created] [datetimeoffset] NOT NULL,
                [my_column] nvarchar(10)
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table6] ([id], [created]) VALUES (1, '2024-01-03 00:00:00+01:00');
            ");

            SemaphoreSlim waitSemaphore = new SemaphoreSlim(0);

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            }, new SqlServerSinkOptions()
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                CustomBulkCopyDestinationTable = (table) => "testdest6",
                OnDataTableCreation = (dataTable, tmpTable, tableName) =>
                {
                    dataTable.Columns.Add("my_column");
                    return ValueTask.CompletedTask;
                },
                ModifyRow = (row, isDeleted, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    row["my_column"] = "val";
                },
                OnDataUploaded = (connection, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    using var cmd = connection.CreateCommand();
                    cmd.CommandText = "UPDATE testdest6 SET my_column = 'val2' WHERE my_column = 'val'";
                    cmd.ExecuteNonQuery();
                    waitSemaphore.Release();
                    return ValueTask.CompletedTask;
                }
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[testdest6]
                SELECT
                    id,
                    created
                FROM [test-db].[dbo].[test-table6]
            ");

            await waitSemaphore.WaitAsync();

            var expectedDate = new DateTimeOffset(new DateTime(2024, 1, 3), TimeSpan.FromHours(1));

            var result = await _fixture.ExecuteReader("SELECT [created], [my_column] from [test-db].[dbo].[testdest6] WHERE id = 1", (reader) =>
            {
                reader.Read();
                return (reader.GetDateTimeOffset(0), reader.GetString(1));
            });
            Assert.Equal(expectedDate, result.Item1);
            Assert.Equal("val2", result.Item2);
        }

        [Fact]
        public async Task TestWatermarkEachBatch()
        {
            var testName = nameof(TestWatermarkEachBatch);


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table7] (
                [id] [int] primary key,
                [created] [datetimeoffset] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table7] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[testdest7] (
                [id] [int]  PRIMARY KEY,
                [created] [datetimeoffset] NOT NULL
            )");

            // Insert some data

            var bulkInsertCommand = new StringBuilder("INSERT INTO [test-db].[dbo].[test-table7] ([id], [created]) VALUES ");
            for (int i = 0; i < 1_000; i++)
            {
                bulkInsertCommand.Append($"({i}, '2024-01-03 00:00:00+01:00'),");
            }
            // Remove the trailing comma
            bulkInsertCommand.Length--;
            await _fixture.RunCommand(bulkInsertCommand.ToString());


            int batchCount = 0;
            using SemaphoreSlim waitSemaphore = new SemaphoreSlim(0);
            // 100 events per batch
            int expectedBatchCount = 1000 / 100;

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            }, new SqlServerSinkOptions()
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                ExecutionMode = Core.Operators.Write.ExecutionMode.OnWatermark,
                OnDataUploaded = (connection, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    batchCount++;
                    if (batchCount == expectedBatchCount)
                    {
                        waitSemaphore.Release();
                    }
                    
                    return ValueTask.CompletedTask;
                }
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[testdest7]
                SELECT
                    id,
                    created
                FROM [test-db].[dbo].[test-table7] WITH (WATERMARK_OUTPUT_MODE = ON_EACH_BATCH)
            ");

            await waitSemaphore.WaitAsync(TimeSpan.FromSeconds(30));

            var result = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[testdest7]", (reader) =>
            {
                reader.Read();
                return reader.GetInt32(0);
            });
            Assert.Equal(1000, result);
        }

        /// <summary>
        /// All rows of a transaction have the same change version.
        /// </summary>
        [Theory]
        [InlineData("AFTER_ALL_DATA", 250, new long[] { 2 })]
        [InlineData("AFTER_ALL_DATA", 200, new long[] { 1 })]
        [InlineData("ON_EACH_BATCH", 250, new long[] { 0, 1, 2 })]
        public async Task ChangesOfATransactionSendWatermarksAsTheModeSays(string watermarkMode, int rowCount, long[] expectedBatchIds)
        {
            var source = $"[test-db].[dbo].[transaction-{watermarkMode}-{rowCount}]";
            var destination = $"[test-db].[dbo].[transaction-dest-{watermarkMode}-{rowCount}]";
            await _fixture.RunCommand($"CREATE TABLE {source} ([id] [int] PRIMARY KEY, [name] [nvarchar](50) NOT NULL)");
            await _fixture.RunCommand($"ALTER TABLE {source} ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand($"CREATE TABLE {destination} ([id] [int] PRIMARY KEY, [name] [nvarchar](50) NOT NULL)");
            await _fixture.RunCommand($"INSERT INTO {source} ([id], [name]) VALUES {string.Join(",", Enumerable.Range(1, rowCount).Select(i => $"({i}, 'before')"))}");

            var uploads = new List<LongWatermarkValue>();
            using var uploaded = new SemaphoreSlim(0);
            await using var testStream = new SqlServerTestStream($"{nameof(ChangesOfATransactionSendWatermarksAsTheModeSays)}_{watermarkMode}_{rowCount}", new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            }, new SqlServerSinkOptions()
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                ExecutionMode = Core.Operators.Write.ExecutionMode.OnWatermark,
                OnDataUploaded = (connection, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    lock (uploads)
                    {
                        uploads.Add((LongWatermarkValue)watermark.Watermarks.Values.Single());
                    }
                    uploaded.Release();
                    return ValueTask.CompletedTask;
                }
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream($"INSERT INTO {destination} SELECT id, name FROM {source} WITH (WATERMARK_OUTPUT_MODE = {watermarkMode})");

            async Task WaitForRows(string name)
            {
                using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                while (await _fixture.ExecuteReader($"SELECT count(*) FROM {destination} WHERE name = '{name}'", (reader) => reader.Read() ? reader.GetInt32(0) : 0) != rowCount)
                {
                    // The change is found at the next interval, so an upload can take several ticks
                    await testStream.SchedulerTick();
                    await uploaded.WaitAsync(100, timeout.Token);
                }
            }

            await WaitForRows("before");
            await _fixture.RunCommand($"UPDATE {source} SET name = 'after'");
            await WaitForRows("after");
            // The upload is reported after its rows can be read
            await testStream.StopStream();

            var lastVersion = uploads.Max(x => x.Value);
            Assert.Equal(expectedBatchIds, uploads.Where(x => x.Value == lastVersion).Select(x => x.BatchID));
        }

        /// <summary>
        /// Keys declared in the statement replace the table metadata.
        /// The destination identity primary key is never written.
        /// </summary>
        [Fact]
        public async Task PrimaryKeysDeclaredInStatement()
        {
            var testName = "PrimaryKeysDeclaredInStatement";

            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table8] (
                [id] [int] primary key,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table8] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest8] (
                [id] [int] IDENTITY(1,1) PRIMARY KEY,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");

            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table8] ([id], [name], [guid-dash]) VALUES (1, 'test1', '57f20bbe-3a17-45a7-bacc-614d89bde120');
            ");

            var testStream = new SqlServerTestStream(testName, _fixture.ConnectionString);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest8] PRIMARY KEY ([name])
                SELECT
                    [guid-dash],
                    [name]
                FROM [test-db].[dbo].[test-table8]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest8]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
                if (count > 0)
                {
                    break;
                }
            }
            Assert.Equal(1, count);

            // An update must land on the existing row.
            await _fixture.RunCommand(@"
            UPDATE [test-db].[dbo].[test-table8] SET [guid-dash] = '57f20bbe-3a17-45a7-bacc-614d89bde121' WHERE name = 'test1';
            ");

            var expectedGuid = Guid.Parse("57f20bbe-3a17-45a7-bacc-614d89bde121");

            while (true)
            {
                await testStream.SchedulerTick();
                var g = await _fixture.ExecuteReader("SELECT [guid-dash] from [test-db].[dbo].[test-dest8] WHERE name = 'test1'", (reader) =>
                {
                    reader.Read();
                    return reader.GetGuid(0);
                });
                if (g.Equals(expectedGuid))
                {
                    break;
                }
            }

            count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest8]", (reader) =>
            {
                reader.Read();
                return reader.GetInt32(0);
            });
            Assert.Equal(1, count);
        }

        /// <summary>
        /// Declaration, source and destination all use different casing.
        /// The merge statement itself is covered by SinkTests.
        /// </summary>
        [Fact]
        public async Task PrimaryKeysDeclaredInStatementWithOtherCasing()
        {
            var testName = "PrimaryKeysDeclaredInStatementWithOtherCasing";

            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table9] (
                [id] [int] primary key,
                [name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table9] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest9] (
                [id] [int] IDENTITY(1,1) PRIMARY KEY,
                [Name] [nvarchar](50) NOT NULL,
                [guid-dash] [uniqueidentifier] NOT NULL
            )");

            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table9] ([id], [name], [guid-dash]) VALUES (1, 'test1', '57f20bbe-3a17-45a7-bacc-614d89bde120');
            ");

            var testStream = new SqlServerTestStream(testName, _fixture.ConnectionString);
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest9] PRIMARY KEY ([NAME])
                SELECT
                    [guid-dash],
                    [name]
                FROM [test-db].[dbo].[test-table9]
            ");

            var count = 0;
            while (true)
            {
                await testStream.SchedulerTick();
                count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest9]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
                if (count > 0)
                {
                    break;
                }
            }
            Assert.Equal(1, count);

            // Forces the merge to take the matched branch.
            await _fixture.RunCommand(@"
            UPDATE [test-db].[dbo].[test-table9] SET [guid-dash] = '57f20bbe-3a17-45a7-bacc-614d89bde121' WHERE name = 'test1';
            ");

            var expectedGuid = Guid.Parse("57f20bbe-3a17-45a7-bacc-614d89bde121");

            while (true)
            {
                await testStream.SchedulerTick();
                var g = await _fixture.ExecuteReader("SELECT [guid-dash] from [test-db].[dbo].[test-dest9] WHERE [Name] = 'test1'", (reader) =>
                {
                    reader.Read();
                    return reader.GetGuid(0);
                });
                if (g.Equals(expectedGuid))
                {
                    break;
                }
            }

            count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest9]", (reader) =>
            {
                reader.Read();
                return reader.GetInt32(0);
            });
            Assert.Equal(1, count);
        }
        [Fact]
        public async Task OnInitializeCalled()
        {
            var testName = nameof(OnInitializeCalled);


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table10] (
                [id] [int] primary key,
                [created] [datetimeoffset] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table10] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest10] (
                [id] [int] PRIMARY KEY,
                [created] [datetimeoffset] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table10] ([id], [created]) VALUES (1, '2024-01-03 00:00:00+01:00');
            ");

            int initializeCount = 0;
            int connectionProbe = 0;
            string? initializeTmpTable = null;
            IReadOnlyList<string>? initializeTableName = null;
            using SemaphoreSlim waitSemaphore = new SemaphoreSlim(0);

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            }, new SqlServerSinkOptions()
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                OnInitialize = async (connection, checkpointId, lastCommittedId, tmpTable, tableName) =>
                {
                    initializeCount++;
                    initializeTmpTable = tmpTable;
                    initializeTableName = tableName;

                    // Hook connection must be open and usable.
                    using var cmd = connection.CreateCommand();
                    cmd.CommandText = "SELECT 1";
                    connectionProbe = (int)(await cmd.ExecuteScalarAsync())!;
                },
                OnDataUploaded = (connection, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    waitSemaphore.Release();
                    return ValueTask.CompletedTask;
                }
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest10]
                SELECT
                    id,
                    created
                FROM [test-db].[dbo].[test-table10]
            ");

            Assert.True(await waitSemaphore.WaitAsync(TimeSpan.FromSeconds(30)));

            Assert.Equal(1, initializeCount);
            Assert.Equal(1, connectionProbe);

            // No custom table, hook gets the generated temporary table.
            Assert.NotNull(initializeTmpTable);
            Assert.StartsWith("#tmp_", initializeTmpTable);

            Assert.NotNull(initializeTableName);
            Assert.Equal(3, initializeTableName.Count);
            Assert.Equal("test-db", initializeTableName[0]);
            Assert.Equal("dbo", initializeTableName[1]);
            Assert.Equal("test-dest10", initializeTableName[2]);

            // Hook must not disturb the merge into path.
            var count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest10]", (reader) =>
            {
                reader.Read();
                return reader.GetInt32(0);
            });
            Assert.Equal(1, count);
        }

        [Fact]
        public async Task OnInitializeClearsCustomDestinationTable()
        {
            var testName = nameof(OnInitializeClearsCustomDestinationTable);


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table11] (
                [id] [int] primary key,
                [created] [datetimeoffset] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table11] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest11] (
                [id] [int] PRIMARY KEY,
                [created] [datetimeoffset] NOT NULL
            )");
            // Staging table replaces the temporary table for bulk copy.
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[teststaging11] (
                [id] [int] NOT NULL,
                [created] [datetimeoffset] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table11] ([id], [created]) VALUES (1, '2024-01-03 00:00:00+01:00');
            ");

            // Stale rows from a previous run, hook clears them.
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[teststaging11] ([id], [created]) VALUES
                (998, '2020-01-01 00:00:00+01:00'),
                (999, '2020-01-01 00:00:00+01:00');
            ");

            string? clearedTable = null;
            using SemaphoreSlim waitSemaphore = new SemaphoreSlim(0);

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            }, new SqlServerSinkOptions()
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                CustomBulkCopyDestinationTable = (table) => "teststaging11",
                OnInitialize = async (connection, checkpointId, lastCommittedId, tmpTable, tableName) =>
                {
                    clearedTable = tmpTable;
                    using var cmd = connection.CreateCommand();
                    cmd.CommandText = $"DELETE FROM {tmpTable}";
                    await cmd.ExecuteNonQueryAsync();
                },
                OnDataUploaded = (connection, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    waitSemaphore.Release();
                    return ValueTask.CompletedTask;
                }
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest11]
                SELECT
                    id,
                    created
                FROM [test-db].[dbo].[test-table11]
            ");

            Assert.True(await waitSemaphore.WaitAsync(TimeSpan.FromSeconds(30)));

            // Hook gets the custom table, not a temporary one.
            Assert.Equal("teststaging11", clearedTable);

            var stagedIds = await _fixture.ExecuteReader("SELECT [id] from [test-db].[dbo].[teststaging11]", (reader) =>
            {
                var ids = new List<int>();
                while (reader.Read())
                {
                    ids.Add(reader.GetInt32(0));
                }
                return ids;
            });

            // Stale rows gone, only the streamed row remains.
            Assert.Single(stagedIds);
            Assert.Equal(1, stagedIds[0]);

            // Custom table skips merge into, destination stays empty.
            var destinationCount = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest11]", (reader) =>
            {
                reader.Read();
                return reader.GetInt32(0);
            });
            Assert.Equal(0, destinationCount);
        }

        [Fact]
        public async Task CheckpointIdIsTheCheckpointVersion()
        {
            var testName = nameof(CheckpointIdIsTheCheckpointVersion);


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table12] (
                [id] [int] primary key,
                [created] [datetimeoffset] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table12] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest12] (
                [id] [int] PRIMARY KEY,
                [created] [datetimeoffset] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table12] ([id], [created]) VALUES (1, '2024-01-03 00:00:00+01:00');
            ");

            var initIds = new List<long>();
            var modifyIds = new List<long>();
            var uploadIds = new List<long>();
            using SemaphoreSlim waitSemaphore = new SemaphoreSlim(0);

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            }, new SqlServerSinkOptions()
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                // Upload inside the checkpoint, id is the durable checkpoint.
                ExecutionMode = Core.Operators.Write.ExecutionMode.OnCheckpoint,
                OnInitialize = (connection, checkpointId, lastCommittedId, tmpTable, tableName) =>
                {
                    lock (initIds)
                    {
                        initIds.Add(checkpointId);
                    }
                    return ValueTask.CompletedTask;
                },
                ModifyRow = (row, isDeleted, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    lock (modifyIds)
                    {
                        if (modifyIds.Count == 0 || modifyIds[^1] != checkpointId)
                        {
                            modifyIds.Add(checkpointId);
                        }
                    }
                },
                OnDataUploaded = (connection, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    lock (uploadIds)
                    {
                        uploadIds.Add(checkpointId);
                    }
                    waitSemaphore.Release();
                    return ValueTask.CompletedTask;
                }
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest12]
                SELECT
                    id,
                    created
                FROM [test-db].[dbo].[test-table12]
            ");

            Assert.True(await waitSemaphore.WaitAsync(TimeSpan.FromSeconds(30)));

            long firstUploadId;
            lock (uploadIds)
            {
                firstUploadId = uploadIds[0];
            }

            // A version counter, not a wall clock time.
            Assert.InRange(firstUploadId, 1, 1_000);

            // All three hooks agree on the id.
            Assert.Equal(firstUploadId, initIds[0]);
            Assert.Equal(firstUploadId, modifyIds[0]);

        }

        [Fact]
        public async Task TwoPhaseCommitWithOnCheckpointComplete()
        {
            var testName = nameof(TwoPhaseCommitWithOnCheckpointComplete);


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table13] (
                [id] [int] primary key,
                [created] [datetimeoffset] NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table13] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest13] (
                [id] [int] PRIMARY KEY,
                [created] [datetimeoffset] NOT NULL,
                [md_checkpoint] [bigint] NOT NULL
            )");

            // From a rolled back epoch, the reconcile must remove it.
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-dest13] ([id], [created], [md_checkpoint]) VALUES (777, '2020-01-01 00:00:00+01:00', 4242);
            ");
            // Staging table, rows land here tagged with their checkpoint.
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[teststaging13] (
                [id] [int] NOT NULL,
                [created] [datetimeoffset] NOT NULL,
                [md_checkpoint] [bigint] NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table13] ([id], [created]) VALUES (1, '2024-01-03 00:00:00+01:00');
            ");

            // Staged in a rolled back epoch, never committed.
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[teststaging13] ([id], [created], [md_checkpoint]) VALUES (999, '2020-01-01 00:00:00+01:00', 9999);
            ");

            var uploadedIds = new List<long>();
            var committedIds = new List<long>();
            long reconciledLastCommitted = -1;
            using SemaphoreSlim commitSemaphore = new SemaphoreSlim(0);

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            }, new SqlServerSinkOptions()
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                // Staging only well defined for uploads inside the checkpoint.
                ExecutionMode = Core.Operators.Write.ExecutionMode.OnCheckpoint,
                CustomBulkCopyDestinationTable = (table) => "teststaging13",
                OnDataTableCreation = (dataTable, tmpTable, tableName) =>
                {
                    dataTable.Columns.Add("md_checkpoint", typeof(long));
                    return ValueTask.CompletedTask;
                },
                ModifyRow = (row, isDeleted, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    // Phase 1, tag the staged row with its checkpoint.
                    row["md_checkpoint"] = checkpointId;
                },
                OnDataUploaded = (connection, watermark, checkpointId, isInitialData, tmpTable, tableName) =>
                {
                    lock (uploadedIds)
                    {
                        uploadedIds.Add(checkpointId);
                    }
                    return ValueTask.CompletedTask;
                },
                OnInitialize = async (connection, checkpointId, lastCommittedId, tmpTable, tableName) =>
                {
                    reconciledLastCommitted = lastCommittedId;

                    // Recovery, redo the lost commit and drop rolled back epochs.
                    using var commit = connection.CreateCommand();
                    commit.CommandText = @"
                        DELETE FROM [test-db].[dbo].[test-dest13] WHERE [md_checkpoint] > @lastCommitted;
                        INSERT INTO [test-db].[dbo].[test-dest13] ([id], [created], [md_checkpoint])
                        SELECT s.[id], s.[created], s.[md_checkpoint] FROM [test-db].[dbo].[teststaging13] s
                        WHERE s.[md_checkpoint] <= @lastCommitted
                          AND NOT EXISTS (SELECT 1 FROM [test-db].[dbo].[test-dest13] d WHERE d.[id] = s.[id]);
                        DELETE FROM [test-db].[dbo].[teststaging13];";
                    commit.Parameters.AddWithValue("@lastCommitted", lastCommittedId);
                    await commit.ExecuteNonQueryAsync();
                },
                OnCheckpointComplete = async (connection, checkpointId, tmpTable, tableName) =>
                {
                    // Phase 2, checkpoint durable, move its staged rows into destination.
                    using var commit = connection.CreateCommand();
                    commit.CommandText = @"
                        INSERT INTO [test-db].[dbo].[test-dest13] ([id], [created], [md_checkpoint])
                        SELECT s.[id], s.[created], s.[md_checkpoint] FROM [test-db].[dbo].[teststaging13] s
                        WHERE s.[md_checkpoint] = @checkpoint
                          AND NOT EXISTS (SELECT 1 FROM [test-db].[dbo].[test-dest13] d WHERE d.[id] = s.[id]);
                        DELETE FROM [test-db].[dbo].[teststaging13] WHERE [md_checkpoint] = @checkpoint;";
                    commit.Parameters.AddWithValue("@checkpoint", checkpointId);
                    var moved = await commit.ExecuteNonQueryAsync();

                    if (moved > 0)
                    {
                        lock (committedIds)
                        {
                            committedIds.Add(checkpointId);
                        }
                        commitSemaphore.Release();
                    }
                }
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest13]
                SELECT
                    id,
                    created
                FROM [test-db].[dbo].[test-table13]
            ");

            Assert.True(await commitSemaphore.WaitAsync(TimeSpan.FromSeconds(60)));

            // Fresh stream, nothing committed, the stale staged row is discarded.
            Assert.Equal(0, reconciledLastCommitted);

            var destination = await _fixture.ExecuteReader("SELECT [id] from [test-db].[dbo].[test-dest13]", (reader) =>
            {
                var ids = new List<int>();
                while (reader.Read())
                {
                    ids.Add(reader.GetInt32(0));
                }
                return ids;
            });

            // Only the streamed row survives, rolled back rows are gone.
            Assert.Single(destination);
            Assert.Equal(1, destination[0]);

            // Commit only for a checkpoint that was staged first.
            long committed;
            lock (committedIds)
            {
                committed = committedIds[0];
            }
            lock (uploadedIds)
            {
                Assert.Contains(committed, uploadedIds);
            }
        }

        [Fact]
        public async Task CustomDestinationTableReturningNullUsesTheDefaultPath()
        {
            var testName = nameof(CustomDestinationTableReturningNullUsesTheDefaultPath);


            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-table14] (
                [id] [int] primary key,
                [name] [nvarchar](50) NOT NULL
            )");
            await _fixture.RunCommand("ALTER TABLE [test-db].[dbo].[test-table14] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(@"
            CREATE TABLE [test-db].[dbo].[test-dest14] (
                [id] [int] PRIMARY KEY,
                [name] [nvarchar](50) NOT NULL
            )");

            // Insert some data
            await _fixture.RunCommand(@"
            INSERT INTO [test-db].[dbo].[test-table14] ([id], [name]) VALUES (1, 'first');
            ");

            var seenTableNames = new List<string>();

            var testStream = new SqlServerTestStream(testName, new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString
            }, new SqlServerSinkOptions()
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                // Null return, sink falls back to the default path.
                CustomBulkCopyDestinationTable = (table) =>
                {
                    lock (seenTableNames)
                    {
                        seenTableNames.Add(string.Join(".", table));
                    }
                    return null;
                }
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream(@"
                INSERT INTO [test-db].[dbo].[test-dest14]
                SELECT
                    id,
                    name
                FROM [test-db].[dbo].[test-table14]
            ");

            // Insert reaches destination via temporary table and merge into.
            var insertDeadline = DateTime.UtcNow.AddSeconds(60);
            while (true)
            {
                await testStream.SchedulerTick();
                var count = await _fixture.ExecuteReader("SELECT count(*) from [test-db].[dbo].[test-dest14]", (reader) =>
                {
                    reader.Read();
                    return reader.GetInt32(0);
                });
                if (count > 0)
                {
                    break;
                }
                if (DateTime.UtcNow > insertDeadline)
                {
                    Assert.Fail("The row never reached the destination table, the null return did not fall back to the default path.");
                }
            }

            // Updates need the operation metadata column and prepared merge.
            await _fixture.RunCommand(@"
            UPDATE [test-db].[dbo].[test-table14] SET [name] = 'second' WHERE [id] = 1;
            ");

            var updateDeadline = DateTime.UtcNow.AddSeconds(60);
            while (true)
            {
                await testStream.SchedulerTick();
                var name = await _fixture.ExecuteReader("SELECT [name] from [test-db].[dbo].[test-dest14] WHERE [id] = 1", (reader) =>
                {
                    reader.Read();
                    return reader.GetString(0);
                });
                if (name == "second")
                {
                    break;
                }
                if (DateTime.UtcNow > updateDeadline)
                {
                    Assert.Fail($"The update never reached the destination table, name was '{name}'.");
                }
            }

            // Callback was consulted with the destination table name.
            lock (seenTableNames)
            {
                Assert.Contains("test-db.dbo.test-dest14", seenTableNames);
            }
        }

        /// <summary>
        /// The connection opens another database, and with a transform the query names a table there with other rows.
        /// </summary>
        [Theory]
        [InlineData(false, true)]
        [InlineData(true, true)]
        [InlineData(true, false)]
        public async Task ReadsATableInAnotherDatabase(bool partitioned, bool transformed)
        {
            var suffix = $"{(partitioned ? "partitioned" : "plain")}-{(transformed ? "transformed" : "direct")}";
            var database = $"other-db-{suffix}";
            var source = $"[{database}].[dbo].[renamed]";
            var original = $"[test-db].[dbo].[original-{suffix}]";
            var destination = $"[test-db].[dbo].[other-db-dest-{suffix}]";

            await _fixture.RunCommand($"CREATE DATABASE [{database}]", false);
            await _fixture.RunCommand($"ALTER DATABASE [{database}] SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON)", false);
            if (partitioned)
            {
                await _fixture.RunCommand($"USE [{database}]; CREATE PARTITION FUNCTION other_db_function (int) AS RANGE LEFT FOR VALUES (10)", false);
                await _fixture.RunCommand($"USE [{database}]; CREATE PARTITION SCHEME other_db_scheme AS PARTITION other_db_function ALL TO ([PRIMARY])", false);
            }
            await _fixture.RunCommand($"USE [{database}]; CREATE TABLE {source} ([id] [int], [region] [int], [name] [nvarchar](50) NOT NULL, PRIMARY KEY ([id], [region])){(partitioned ? " ON other_db_scheme([region])" : "")}", false);
            await _fixture.RunCommand($"USE [{database}]; ALTER TABLE {source} ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)", false);
            await _fixture.RunCommand($"INSERT INTO {source} ([id], [region], [name]) VALUES (1, 10, 'first'), (2, 20, 'second')");
            await AssertIsPartitioned(source, partitioned);
            // The changes are not found with the version or the column types of this database
            await _fixture.RunCommand($"CREATE TABLE [dbo].[newer-{suffix}] ([id] [int] PRIMARY KEY)");
            await _fixture.RunCommand($"ALTER TABLE [dbo].[newer-{suffix}] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand(string.Join(";", Enumerable.Range(1, 10).Select(id => $"INSERT INTO [dbo].[newer-{suffix}] VALUES ({id})")));
            await _fixture.RunCommand($"CREATE TABLE {original} ([id] [bigint], [region] [int], [name] [nvarchar](50) NOT NULL, PRIMARY KEY ([id], [region]))");
            await _fixture.RunCommand($"INSERT INTO {original} ([id], [region], [name]) VALUES (1, 10, 'original')");
            await _fixture.RunCommand($"CREATE TABLE {destination} ([id] [int] PRIMARY KEY, [name] [nvarchar](50) NOT NULL)");

            await using var testStream = new SqlServerTestStream($"{nameof(ReadsATableInAnotherDatabase)}_{suffix}", new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                TableNameTransform = transformed ? _ => [database, "dbo", "renamed"] : null
            });
            testStream.RegisterTableProviders((builder) =>
            {
                builder.AddSqlServerProvider(() => _fixture.ConnectionString);
            });
            await testStream.StartStream($"INSERT INTO {destination} SELECT id, name FROM {(transformed ? original : source)}");

            await WaitForRows(testStream, destination, "1 first, 2 second");

            await _fixture.RunCommand($"UPDATE {source} SET [name] = 'changed' WHERE [id] = 1; DELETE FROM {source} WHERE [id] = 2; INSERT INTO {source} ([id], [region], [name]) VALUES (3, 20, 'added')");
            await WaitForRows(testStream, destination, "1 changed, 3 added");
        }

        /// <summary>
        /// The transform adds the database and the schema.
        /// </summary>
        [Fact]
        public async Task APartitionedTableCanBeNamedWithoutDatabaseAndSchema()
        {
            await _fixture.RunCommand("CREATE PARTITION FUNCTION short_name_function (int) AS RANGE LEFT FOR VALUES (10)");
            await _fixture.RunCommand("CREATE PARTITION SCHEME short_name_scheme AS PARTITION short_name_function ALL TO ([PRIMARY])");
            await _fixture.RunCommand("CREATE TABLE [dbo].[short_name] ([id] [int], [region] [int], [name] [nvarchar](50) NOT NULL, PRIMARY KEY ([id], [region])) ON short_name_scheme([region])");
            await _fixture.RunCommand("ALTER TABLE [dbo].[short_name] ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF)");
            await _fixture.RunCommand("INSERT INTO [dbo].[short_name] ([id], [region], [name]) VALUES (1, 10, 'first'), (2, 20, 'second')");
            await _fixture.RunCommand("CREATE TABLE [dbo].[short_name_dest] ([id] [int] PRIMARY KEY, [name] [nvarchar](50) NOT NULL)");

            await using var testStream = new SqlServerTestStream(nameof(APartitionedTableCanBeNamedWithoutDatabaseAndSchema), new SqlServerSourceOptions
            {
                ConnectionStringFunc = () => _fixture.ConnectionString,
                TableNameTransform = read => ["test-db", "dbo", .. read.NamedTable.Names]
            });
            await testStream.StartStream(@"
                CREATE TABLE short_name (id int, name string);

                INSERT INTO [test-db].[dbo].[short_name_dest]
                SELECT id, name FROM short_name");

            await WaitForRows(testStream, "[test-db].[dbo].[short_name_dest]", "1 first, 2 second");
        }

        private async Task WaitForRows(SqlServerTestStream testStream, string table, string expected)
        {
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (true)
            {
                await testStream.SchedulerTick();
                var actual = await _fixture.ExecuteReader($"SELECT [id], [name] FROM {table} ORDER BY [id]", (reader) =>
                {
                    var rows = new List<string>();
                    while (reader.Read())
                    {
                        rows.Add($"{reader.GetInt32(0)} {reader.GetString(1)}");
                    }
                    return string.Join(", ", rows);
                });
                if (actual == expected)
                {
                    return;
                }
                if (DateTime.UtcNow > deadline)
                {
                    Assert.Equal(expected, actual);
                }
                await Task.Delay(50);
            }
        }
    }
}
