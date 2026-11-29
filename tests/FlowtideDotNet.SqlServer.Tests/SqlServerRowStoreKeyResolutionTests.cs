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

using System.Collections.Concurrent;
using System.Reflection;
using FlowtideDotNet.Connector.SqlServer;
using FlowtideDotNet.Connector.SqlServer.SqlServer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.SqlServer.Tests;

public class SqlServerRowStoreKeyResolutionTests
{
    private static ReadRelation Read(string table, params string[] names)
    {
        return new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["db", "dbo", table] },
            BaseSchema = new NamedStruct { Names = names.ToList() }
        };
    }

    private static WriteRelation Write(string table, params string[] names)
    {
        return new WriteRelation
        {
            NamedObject = new NamedTable { Names = ["db", "dbo", table] },
            Input = Read("source", names),
            TableSchema = new NamedStruct { Names = names.ToList() }
        };
    }

    private static T Cache<T>(object factory, string field)
    {
        return Assert.IsType<T>(factory.GetType()
            .GetField(field, BindingFlags.NonPublic | BindingFlags.Instance)!
            .GetValue(factory));
    }

    [Fact]
    public void SourceKeepsSuccessfulKeysForCaseDistinctTablesSeparate()
    {
        var factory = new SqlServerSourceFactory(new SqlServerSourceOptions
        {
            ConnectionStringFunc = () => throw new InvalidOperationException("No database is required.")
        });
        var cache = Cache<ConcurrentDictionary<string, List<string>>>(factory, "_primaryKeys");
        cache["db.dbo.t"] = ["a"];
        cache["db.dbo.T"] = ["b"];

        Assert.Equal(["a"], factory.GetRowStoreKeyColumns(Read("t", "a", "b", "payload")));
        Assert.Equal(["b"], factory.GetRowStoreKeyColumns(Read("T", "a", "b", "payload")));
    }

    [Fact]
    public void SinkKeepsSuccessfulKeysForCaseDistinctTablesSeparate()
    {
        var factory = new SqlServerSinkFactory(new SqlServerSinkOptions
        {
            ConnectionStringFunc = () => throw new InvalidOperationException("No database is required.")
        });
        var cache = Cache<ConcurrentDictionary<string, Lazy<List<string>?>>>(factory, "_rowStoreKeys");
        cache["db.dbo.t"] = new Lazy<List<string>?>(() => ["a"]);
        cache["db.dbo.T"] = new Lazy<List<string>?>(() => ["b"]);

        Assert.Equal([0], factory.GetRowStoreFetchKeyColumns(Write("t", "a", "b", "payload")));
        Assert.Equal([1], factory.GetRowStoreFetchKeyColumns(Write("T", "a", "b", "payload")));
    }

    [Fact]
    public void SourceDeclinesAKeyMatchingTwoReadColumns()
    {
        var factory = new SqlServerSourceFactory(new SqlServerSourceOptions
        {
            ConnectionStringFunc = () => throw new InvalidOperationException("No database is required.")
        });
        Cache<ConcurrentDictionary<string, List<string>>>(factory, "_primaryKeys")["db.dbo.t"] = ["ID"];

        Assert.Null(factory.GetRowStoreKeyColumns(Read("t", "id", "ID", "payload")));
    }

    [Fact]
    public void SinkUsesTheRuntimeLastMatchingColumnForADeclaredKey()
    {
        var factory = new SqlServerSinkFactory(new SqlServerSinkOptions
        {
            ConnectionStringFunc = () => throw new InvalidOperationException("No database is required.")
        });
        var write = Write("t", "ID", "id", "payload");
        write.PrimaryKeyNames = ["ID"];

        Assert.Equal([1], factory.GetRowStoreFetchKeyColumns(write));
    }
}
