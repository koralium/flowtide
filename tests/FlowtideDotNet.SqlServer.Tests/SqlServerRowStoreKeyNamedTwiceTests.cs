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

namespace FlowtideDotNet.SqlServer.Tests;

public class SqlServerRowStoreKeyNamedTwiceTests
{
    [Fact]
    public void ASinkKeyNamedTwiceIsTheColumnTheSinkUses()
    {
        var factory = new SqlServerSinkFactory(new SqlServerSinkOptions() { ConnectionStringFunc = () => "" });
        var write = new WriteRelation()
        {
            Input = new ReadRelation() { NamedTable = new NamedTable() { Names = ["t"] }, BaseSchema = new NamedStruct() { Names = ["id", "payload", "ID"] } },
            NamedObject = new NamedTable() { Names = ["db", "dbo", "dest"] },
            TableSchema = new NamedStruct() { Names = ["id", "payload", "ID"] },
            PrimaryKeyNames = ["id"]
        };

        Assert.Equal([2], factory.GetRowStoreFetchKeyColumns(write));
    }
}
