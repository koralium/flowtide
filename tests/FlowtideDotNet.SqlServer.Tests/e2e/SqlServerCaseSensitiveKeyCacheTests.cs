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

namespace FlowtideDotNet.SqlServer.Tests.e2e;

public class SqlServerCaseSensitiveKeyCacheTests : IClassFixture<SqlServerEndToEndFixture>
{
    private readonly SqlServerEndToEndFixture _fixture;

    public SqlServerCaseSensitiveKeyCacheTests(SqlServerEndToEndFixture fixture)
    {
        _fixture = fixture;
    }

    [Fact]
    public async Task CaseDistinctTablesInCaseSensitiveDatabaseReturnDistinctCachedPrimaryKeys()
    {
        const string dbName = "case_sensitive_db";
        await _fixture.RunCommand($@"
            IF DB_ID('{dbName}') IS NULL
                CREATE DATABASE [{dbName}] COLLATE Latin1_General_100_CS_AS;
        ");
        await _fixture.RunCommand($@"
            IF OBJECT_ID('[{dbName}].[dbo].[t]', 'U') IS NOT NULL
                DROP TABLE [{dbName}].[dbo].[t];
            IF OBJECT_ID('[{dbName}].[dbo].[T]', 'U') IS NOT NULL
                DROP TABLE [{dbName}].[dbo].[T];
            CREATE TABLE [{dbName}].[dbo].[t] (
                [a] INT NOT NULL PRIMARY KEY,
                [b] INT NOT NULL,
                [payload] NVARCHAR(50) NOT NULL
            );
            CREATE TABLE [{dbName}].[dbo].[T] (
                [a] INT NOT NULL,
                [b] INT NOT NULL PRIMARY KEY,
                [payload] NVARCHAR(50) NOT NULL
            );
        ");

        int sinkCalls = 0;
        var sourceFactory = new SqlServerSourceFactory(new SqlServerSourceOptions
        {
            ConnectionStringFunc = () => _fixture.ConnectionString
        });
        var sinkFactory = new SqlServerSinkFactory(new SqlServerSinkOptions
        {
            ConnectionStringFunc = () =>
            {
                Interlocked.Increment(ref sinkCalls);
                return _fixture.ConnectionString;
            }
        });

        ReadRelation MakeRead(string table) => new ReadRelation
        {
            NamedTable = new NamedTable { Names = [dbName, "dbo", table] },
            BaseSchema = new NamedStruct
            {
                Names = ["a", "b", "payload"],
                Struct = new Struct { Types = [new Int64Type(), new Int64Type(), new StringType()] }
            }
        };

        WriteRelation MakeWrite(string table) => new WriteRelation
        {
            Input = MakeRead(table),
            NamedObject = new NamedTable { Names = [dbName, "dbo", table] },
            TableSchema = new NamedStruct
            {
                Names = ["a", "b", "payload"],
                Struct = new Struct { Types = [new Int64Type(), new Int64Type(), new StringType()] }
            }
        };

        var readLower = MakeRead("t");
        var readUpper = MakeRead("T");
        sourceFactory.ModifyPlan(readLower);
        sourceFactory.ModifyPlan(readUpper);

        Assert.Equal(["a"], sourceFactory.GetRowStoreKeyColumns(readLower));
        Assert.Equal(["b"], sourceFactory.GetRowStoreKeyColumns(readUpper));

        Assert.Equal([0], sinkFactory.GetRowStoreFetchKeyColumns(MakeWrite("t")));
        Assert.Equal([1], sinkFactory.GetRowStoreFetchKeyColumns(MakeWrite("T")));
        Assert.Equal([0], sinkFactory.GetRowStoreFetchKeyColumns(MakeWrite("t")));
        Assert.Equal([1], sinkFactory.GetRowStoreFetchKeyColumns(MakeWrite("T")));
        Assert.Equal(2, sinkCalls);
    }
}
