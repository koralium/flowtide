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

using FlowtideDotNet.Connector.StarRocks.Internal;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using NSubstitute;
using Polly;

namespace FlowtideDotNet.Connector.StarRocks.Tests;

public class StarrocksRowStoreKeyCacheTests
{
    private static WriteRelation Write(string table) => new()
    {
        NamedObject = new NamedTable { Names = ["db", table] },
        Input = new ReadRelation
        {
            NamedTable = new NamedTable { Names = ["source"] },
            BaseSchema = new NamedStruct { Names = ["id", "payload"] }
        },
        TableSchema = new NamedStruct { Names = ["id", "payload"] }
    };

    private static StarRocksSinkFactory Factory(IStarrocksClient client) => new(new StarRocksSinkOptions
    {
        HttpUrl = "http://localhost",
        Credentials = () => new StarRocksUsernamePassword("root", ""),
        ClientFactory = new StarRocksMockClientFactory(client),
        ResiliencePipeline = ResiliencePipeline.Empty
    });

    private static TableInfo Metadata() => new() { ColumnNames = ["id", "payload"], PrimaryKeys = ["id"] };

    [Fact]
    public async Task CachedTableCompletesWhileAnotherTableLookupIsParked()
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var client = Substitute.For<IStarrocksClient>();
        client.GetTableInfo(default!).ReturnsForAnyArgs(async call =>
        {
            if (call.Arg<List<string>>()[1] == "slow")
            {
                entered.TrySetResult();
                await release.Task;
            }
            return Metadata();
        });
        var factory = Factory(client);
        Assert.Equal([0], factory.GetRowStoreFetchKeyColumns(Write("cached")));
        var slow = Task.Run(() => factory.GetRowStoreFetchKeyColumns(Write("slow")));
        Task<IReadOnlyList<int>?>? cached = null;
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            cached = Task.Run(() => factory.GetRowStoreFetchKeyColumns(Write("cached")));
            Assert.Equal([0], await cached.WaitAsync(TimeSpan.FromSeconds(10)));
        }
        finally
        {
            release.TrySetResult();
            await slow.WaitAsync(TimeSpan.FromSeconds(10));
            if (cached != null)
            {
                await cached.WaitAsync(TimeSpan.FromSeconds(10));
            }
        }
        await client.Received(1).GetTableInfo(Arg.Is<List<string>>(x => x[1] == "cached"));
    }

    [Fact]
    public void FailedLookupCanSucceedOnTheSameFactory()
    {
        int calls = 0;
        var client = Substitute.For<IStarrocksClient>();
        client.GetTableInfo(default!).ReturnsForAnyArgs(async _ =>
        {
            await Task.Yield();
            if (Interlocked.Increment(ref calls) == 1)
            {
                throw new HttpRequestException("transient");
            }
            return Metadata();
        });
        var factory = Factory(client);

        Assert.Throws<RowStoreKeyLookupException>(() => factory.GetRowStoreFetchKeyColumns(Write("t")));
        Assert.Equal([0], factory.GetRowStoreFetchKeyColumns(Write("t")));
        Assert.Equal([0], factory.GetRowStoreFetchKeyColumns(Write("t")));
        Assert.Equal(2, calls);
    }
}
