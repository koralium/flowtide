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
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorRefusedRangeTests
{
    private static EventBatchData Row(params long[] values)
    {
        var columns = values.Select(value =>
        {
            IColumn column = new Column(GlobalMemoryManager.Instance);
            column.Add(new Int64Value(value));
            return column;
        }).ToArray();
        return new EventBatchData(columns);
    }

    private static ColumnRowReference Key(EventBatchData row) => new() { referenceBatch = row, RowIndex = 0 };

    private static void CheckOriginal(ColumnSeparatorKeyContainer keys)
    {
        Assert.Equal(1, keys.Count);
        Assert.Equal(1, keys.SeparatorLengths!.Count);
        Assert.Equal(0, keys.SeparatorLengths.GetRaw(0));
        for (int c = 0; c < 2; c++)
        {
            Assert.Equal(1, keys.Data.Columns[c].Count);
            Assert.Equal(c + 10, keys.Data.Columns[c].GetValueAt(0, default).AsLong);
        }
    }

    [Fact]
    public void RefusedSelfRangeLeavesValuesAndCountsUnchanged()
    {
        var layout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var row = Row(10, 11);
        keys.Add(Key(row));

        Assert.Throws<InvalidOperationException>(() => keys.AddRangeFrom(keys, 0, 1));

        CheckOriginal(keys);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RefusedWiderSourceLeavesValuesAndCountsUnchanged(bool separatorSource)
    {
        var layout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var row = Row(10, 11);
        keys.Add(Key(row));
        using ColumnKeyStorageContainer source = separatorSource
            ? new ColumnSeparatorKeyContainer(3, new ColumnSeparatorLayout("range-source", new[] { 0, 1, 2 }, 3), GlobalMemoryManager.Instance)
            : new ColumnKeyStorageContainer(3, GlobalMemoryManager.Instance);
        using var sourceRow = Row(20, 21, 22);
        source.Add(Key(sourceRow));

        Assert.Throws<InvalidOperationException>(() => keys.AddRangeFrom(source, 0, 1));

        CheckOriginal(keys);
    }
}
