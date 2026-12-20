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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.BoundarySearching;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorRoutingEmptyPageTests
{
    [Fact]
    public void EmptyPageWithLengthsReturnsNegativePlacement()
    {
        using var tree = new Column(GlobalMemoryManager.Instance);
        using var input = new Column(GlobalMemoryManager.Instance);
        input.Add(new Int64Value(5));
        using var lengths = new ColumnSeparatorLengths(1, GlobalMemoryManager.Instance);
        var search = new ColumnBoundarySearch([0], [0]);
        int[] lower = [0];
        int[] upper = [0];

        search.SearchBoundries([tree], [input], [0], lower, upper, 0, -1, false, new int[1], lengths);

        Assert.Equal(~0, lower[0]);
        Assert.Equal(~0, upper[0]);
    }
}
