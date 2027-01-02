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

using System.Reflection;
using System.Threading.Tasks.Dataflow;
using FlowtideDotNet.Base;
using FlowtideDotNet.Connector.SqlServer;
using FlowtideDotNet.Connector.SqlServer.SqlServer;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.SqlServer.Tests;

public class SqlServerWatermarkNameTests
{
    private static T Call<T>(Type declaringType, object source, string method, params object[] arguments)
    {
        return Assert.IsAssignableFrom<T>(declaringType
            .GetMethod(method, BindingFlags.NonPublic | BindingFlags.Instance)!
            .Invoke(source, arguments));
    }

    /// <summary>
    /// A join finds the lowest watermark of its inputs by the names they declared.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARenamedTableDeclaresTheWatermarkNameItSends(bool partitioned)
    {
        var options = new SqlServerSourceOptions
        {
            ConnectionStringFunc = () => throw new InvalidOperationException("No database is required."),
            TableNameTransform = read => ["db", .. read.NamedTable.Names],
            PartitionMetadata = partitioned ? new PartitionMetadata("scheme", "function", "id", "users", "dbo", 1) : null
        };
        var read = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["dbo", "users"] },
            BaseSchema = new NamedStruct { Names = ["id"] }
        };
        // Only a read with a filter uses the functions
        ColumnSqlDeltaSource source = partitioned
            ? new PartitionedTableDataSource(options, read, null!, new DataflowBlockOptions())
            : new ColumnSqlServerBatchDataSource(options, read, null!, new DataflowBlockOptions());

        var declared = await Call<Task<IReadOnlySet<string>>>(typeof(ColumnSqlDeltaSource), source, "GetWatermarkNames");
        var sent = Call<Watermark>(typeof(ColumnBatchReadBaseOperator), source, "CreateWatermark", 1L, 0L);

        Assert.Equal("dbo.users", Assert.Single(sent.Watermarks).Key);
        Assert.Equal("dbo.users", Assert.Single(declared));
        Assert.Equal("SqlServer-db.dbo.users", source.DisplayName);
    }
}
