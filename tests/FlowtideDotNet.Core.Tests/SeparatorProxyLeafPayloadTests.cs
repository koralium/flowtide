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
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests;

// The separator benchmark's two shapes hold leaves of one size
public sealed class SeparatorProxyLeafPayloadTests
{
    [Fact]
    public void ProxyLayoutsHaveEqualLeafPayloadForIdenticalRows()
    {
        const int count = 64;
        var columns = Enumerable.Range(0, 20)
            .Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray();
        using var rows = new EventBatchData(columns);
        for (int i = 0; i < count; i++)
        {
            columns[0].Add(new Int64Value(100000 + i));
            for (int c = 1; c < columns.Length; c++)
            {
                if (c % 2 == 0)
                {
                    columns[c].Add(new Int64Value(100000 + c + i));
                }
                else
                {
                    columns[c].Add(new StringValue($"value-{c}-{i}"));
                }
            }
        }

        using var wholeKeys = new ColumnKeyStorageContainer(20, GlobalMemoryManager.Instance);
        using var wholeValues = new NormalizeValueStorage([0], GlobalMemoryManager.Instance);
        using var keyOnlyKeys = new ColumnKeyStorageContainer(1, GlobalMemoryManager.Instance);
        using var keyOnlyValues = new NormalizeValueStorage(Enumerable.Range(0, 20).ToList(), GlobalMemoryManager.Instance);
        for (int i = 0; i < count; i++)
        {
            var row = new ColumnRowReference { referenceBatch = rows, RowIndex = i };
            wholeKeys.Insert(i, row);
            wholeValues.Insert(i, row);
            keyOnlyKeys.Insert(i, row);
            keyOnlyValues.Insert(i, row);
        }

        Assert.Equal(wholeKeys.GetByteSize(), keyOnlyValues.GetByteSize());
        Assert.Equal(wholeKeys.GetByteSize() + wholeValues.GetByteSize(),
            keyOnlyKeys.GetByteSize() + keyOnlyValues.GetByteSize());
    }
}
