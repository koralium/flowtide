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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.SqlServer.Tests.e2e
{
    public class SqlServerKeyLookupSchedulerTests : IClassFixture<SqlServerEndToEndFixture>
    {
        private readonly SqlServerEndToEndFixture _fixture;

        public SqlServerKeyLookupSchedulerTests(SqlServerEndToEndFixture fixture)
        {
            _fixture = fixture;
        }

        private async Task<WriteRelation> Table(string name)
        {
            await _fixture.RunCommand($@"
                CREATE TABLE [test-db].[dbo].[{name}] (
                    [id] [int] primary key,
                    [name] [nvarchar](50) NOT NULL
                )");
            List<string> columns = ["name", "id"];
            return new WriteRelation()
            {
                Input = new ReadRelation() { NamedTable = new NamedTable() { Names = ["t"] }, BaseSchema = new NamedStruct() { Names = columns } },
                NamedObject = new NamedTable() { Names = ["test-db", "dbo", name] },
                TableSchema = new NamedStruct() { Names = columns }
            };
        }

        [Fact]
        public async Task ASinkKeyLookupFinishesOnTheDefaultScheduler()
        {
            var write = await Table("sink-keys-default");
            var factory = new SqlServerSinkFactory(new SqlServerSinkOptions() { ConnectionStringFunc = () => _fixture.ConnectionString });

            var lookup = Task.Run(() => factory.GetRowStoreFetchKeyColumns(write));
            var first = await Task.WhenAny(lookup, Task.Delay(TimeSpan.FromSeconds(30)));

            Assert.Same(lookup, first);
            Assert.Equal([1], await lookup);
        }

        [Fact]
        public async Task ASinkKeyLookupFinishesOnAnExclusiveScheduler()
        {
            var write = await Table("sink-keys");
            var factory = new SqlServerSinkFactory(new SqlServerSinkOptions() { ConnectionStringFunc = () => _fixture.ConnectionString });
            var turn = new ConcurrentExclusiveSchedulerPair().ExclusiveScheduler;

            var lookup = Task.Factory.StartNew(() => factory.GetRowStoreFetchKeyColumns(write), CancellationToken.None, TaskCreationOptions.None, turn);
            var first = await Task.WhenAny(lookup, Task.Delay(TimeSpan.FromSeconds(30)));

            Assert.Same(lookup, first);
            Assert.Equal([1], await lookup);
        }
    }
}
