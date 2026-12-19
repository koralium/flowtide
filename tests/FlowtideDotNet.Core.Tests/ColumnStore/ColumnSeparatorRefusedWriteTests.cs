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

public class ColumnSeparatorRefusedWriteTests
{
    [Theory]
    [InlineData(2)]
    [InlineData(3)]
    public void RejectedFullLengthInsertionDoesNotChangeCellsOrCounts(int positions)
    {
        var layout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        IColumn[] columns = { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
        foreach (var column in columns)
        {
            column.Add(NullValue.Instance);
        }
        using var batch = new EventBatchData(columns);
        var key = new ColumnRowReference { referenceBatch = batch, RowIndex = 0 };
        keys.Add(key);

        Assert.Throws<ArgumentOutOfRangeException>(() => keys.InsertShortened(2, key, positions));

        Assert.Equal(1, keys.Count);
        Assert.Equal(1, keys.SeparatorLengths!.Count);
        foreach (var column in keys.Data.Columns)
        {
            Assert.Equal(1, column.Count);
        }
    }
}
