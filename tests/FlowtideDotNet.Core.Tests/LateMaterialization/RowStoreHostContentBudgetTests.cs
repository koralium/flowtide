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

using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class RowStoreHostContentBudgetTests
{
    [Fact]
    public async Task BothHostedStoresFitTheBuilderCacheBudget()
    {
        using var stream = await RowHeapTests.Open(cachePages: 240);
        var (layout, _) = RowStoreHost.ReadLayouts(
            new RowStoreDefinition { Name = "rows", StoredColumns = [3] },
            new RowStoreDefinition { Name = "content", StoredColumns = [2] },
            "t", 4, [0], [0, 1, 2, 3]);
        int queue = FlowtideBuilder.RowStoreWriteQueuePages(240, 2, 2);
        Assert.Equal(3, queue);
        using var host = await RowStoreHost.CreateAsync(stream.Client, "keys", "rows", layout,
            new RowStoreOptions { Mode = RowStoreMode.Keyed, Heap = new RowHeapOptions { WriteQueueCapacity = queue } },
            GlobalMemoryManager.Instance);

        using var rowFetchReader = host.Store.CreateReader();
        using var contentFetchReader = host.Content!.Store.CreateReader();
    }
}
