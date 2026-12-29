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

using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Connector.SqlServer;
using FlowtideDotNet.Connector.SqlServer.SqlServer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.SqlServer.Tests;

public class SqlServerRowStoreKeyCacheTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void CaseDistinctTablesHaveIndependentMetadataLookups(bool sink)
    {
        int calls = 0;
        string ConnectionString()
        {
            calls++;
            throw new InvalidOperationException("Metadata is unavailable.");
        }

        var sourceFactory = new SqlServerSourceFactory(new SqlServerSourceOptions { ConnectionStringFunc = ConnectionString });
        var sinkFactory = new SqlServerSinkFactory(new SqlServerSinkOptions { ConnectionStringFunc = ConnectionString });
        foreach (var tableName in new[] { "t", "T" })
        {
            var read = new ReadRelation
            {
                NamedTable = new NamedTable { Names = ["db", "dbo", tableName] },
                BaseSchema = new NamedStruct { Names = ["a", "b", "payload"] }
            };
            if (sink)
            {
                var write = new WriteRelation
                {
                    NamedObject = new NamedTable { Names = ["db", "dbo", tableName] },
                    Input = read,
                    TableSchema = new NamedStruct { Names = ["a", "b", "payload"] }
                };
                Assert.Throws<RowStoreKeyLookupException>(() => sinkFactory.GetRowStoreFetchKeyColumns(write));
            }
            else
            {
                Assert.ThrowsAny<Exception>(() => sourceFactory.ModifyPlan(read));
                Assert.Null(sourceFactory.GetRowStoreKeyColumns(read));
            }
        }

        Assert.Equal(2, calls);
    }
}
