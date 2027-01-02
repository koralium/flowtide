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

using FlowtideDotNet.Connector.SqlServer.SqlServer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Tests.SqlServer;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.SqlServer.Tests;

public class SqlServerTableNameTests
{
    private const string TableName = "db.sales.renamed";

    private static readonly ReadRelation s_read = new ReadRelation
    {
        NamedTable = new NamedTable { Names = ["original"] },
        BaseSchema = new NamedStruct
        {
            Names = ["id", "name"],
            Struct = new Struct { Types = [new Int64Type(), new StringType()] }
        }
    };

    [Fact]
    public void TheSchemaIsReadFromTheGivenTable()
    {
        var sql = SqlServerUtils.CreateSelectStatementTop1(s_read, TableName);

        Assert.Equal("SELECT TOP (1) [id], [name] FROM [db].[sales].[renamed]", sql);
    }

    [Theory]
    [InlineData(false, null, "")]
    [InlineData(true, null, "WHERE (([id] > @pk0))\n")]
    [InlineData(false, "[name] = 'a'", "WHERE [name] = 'a'\n")]
    [InlineData(true, "[name] = 'a'", "WHERE ([name] = 'a') AND ((([id] > @pk0)))\n")]
    public void ABatchIsReadFromTheGivenTable(bool includePkParameters, string? filter, string where)
    {
        var sql = SqlServerUtils.CreateInitialSelectStatement(s_read, TableName, ["id"], 10, includePkParameters, filter);

        Assert.Equal($"SELECT [id], [name] FROM [db].[sales].[renamed]\n{where} ORDER BY [id]\n OFFSET 0 ROWS FETCH NEXT 10 ROWS ONLY\n", sql.ReplaceLineEndings("\n"));
    }

    [Theory]
    [InlineData("renamed")]
    [InlineData("sales.renamed")]
    [InlineData("server.db.sales.renamed")]
    public void APartitionNeedsADatabaseAndSchema(string tableName)
    {
        var metadata = new PartitionMetadata("scheme", "function", "id", "renamed", "sales", 1);

        Assert.Throws<InvalidOperationException>(() => SqlServerUtils.CreateInitialPartitionedSelectStatement(s_read, tableName, metadata, ["id"], 10, includePkParameters: false, null));
    }

    [Fact]
    public void ChangesAreReadFromTheGivenTable()
    {
        var sql = SqlServerUtils.CreateChangesSelectStatement(s_read, TableName, ["id"]);

        Assert.Contains("CHANGETABLE(CHANGES [db].[sales].[renamed], @ChangeVersion)", sql);
        Assert.Contains("LEFT JOIN [db].[sales].[renamed] t", sql);
        Assert.DoesNotContain("original", sql);
    }

    /// <summary>
    /// Without its database, the partition function is not found from a connection to another one.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData("[name] = 'a'")]
    public void APartitionIsReadFromTheGivenTable(string? filter)
    {
        var metadata = new PartitionMetadata("scheme", "function", "id", "renamed", "sales", 1);

        var sql = SqlServerUtils.CreateInitialPartitionedSelectStatement(s_read, TableName, metadata, ["id"], 10, includePkParameters: false, filter);

        Assert.Contains($"FROM [db].[sales].[renamed]{Environment.NewLine}", sql);
        Assert.Contains("WHERE [db].$PARTITION.[function]([id]) = @PartitionId", sql);
        Assert.DoesNotContain("original", sql);
    }
}
