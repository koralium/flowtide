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

public class ColumnSeparatorKeyRangeCheckTests
{
    private static EventBatchData NullRow(int columnCount)
    {
        var columns = new IColumn[columnCount];
        for (int c = 0; c < columns.Length; c++)
        {
            columns[c] = new Column(GlobalMemoryManager.Instance);
            columns[c].Add(NullValue.Instance);
        }
        return new EventBatchData(columns);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RefusedRangeFromTooFewColumnsLeavesAllDestinationCountsUnchanged(bool separatorSource)
    {
        var destinationLayout = new ColumnSeparatorLayout("test", new[] { 0, 1, 2 }, 3);
        var sourceLayout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);
        using var destination = new ColumnSeparatorKeyContainer(3, destinationLayout, GlobalMemoryManager.Instance);
        using ColumnKeyStorageContainer source = separatorSource
            ? new ColumnSeparatorKeyContainer(2, sourceLayout, GlobalMemoryManager.Instance)
            : new ColumnKeyStorageContainer(2, GlobalMemoryManager.Instance);
        using var destinationRow = NullRow(3);
        using var sourceRow = NullRow(2);
        destination.Add(new ColumnRowReference { referenceBatch = destinationRow, RowIndex = 0 });
        source.Add(new ColumnRowReference { referenceBatch = sourceRow, RowIndex = 0 });

        var exception = Record.Exception(() => destination.AddRangeFrom(source, 0, 1));

        Assert.NotNull(exception);
        Assert.Equal(1, destination.Count);
        Assert.Equal(1, destination.SeparatorLengths!.Count);
        foreach (var column in destination.Data.Columns)
        {
            Assert.Equal(1, column.Count);
        }
    }

    private static EventBatchData IntegerRow(params long[] values)
    {
        var columns = new IColumn[values.Length];
        for (int c = 0; c < columns.Length; c++)
        {
            columns[c] = new Column(GlobalMemoryManager.Instance);
            columns[c].Add(new Int64Value(values[c]));
        }
        return new EventBatchData(columns);
    }

    private static void CheckPermutedRows(ColumnSeparatorKeyContainer keys, params (long[] Values, byte Raw)[] rows)
    {
        int[] firstPositions = { 1, 3, 0, int.MaxValue };
        Assert.Equal(rows.Length, keys.Count);
        Assert.Equal(rows.Length, keys.SeparatorLengths!.Count);
        for (int r = 0; r < rows.Length; r++)
        {
            Assert.Equal(rows[r].Raw, keys.SeparatorLengths.GetRaw(r));
            for (int c = 0; c < 4; c++)
            {
                bool omitted = rows[r].Raw != 0 && firstPositions[c] >= rows[r].Raw;
                Assert.Equal(omitted, keys.IsOmitted(c, r));
                var cell = keys.Data.Columns[c].GetValueAt(r, default);
                Assert.Equal(ArrowTypeId.Int64, keys.Data.Columns[c].Type);
                Assert.False(cell.IsNull);
                Assert.Equal(omitted ? 0 : rows[r].Values[c], cell.AsLong);
            }
        }
    }

    [Fact]
    public void PermutedRepeatedAndUncomparedColumnsSurviveActivationAndTransfers()
    {
        if (ColumnSeparatorPlaceholders.Poisoned)
        {
            // It asserts the default placeholders
            return;
        }
        var layout = new ColumnSeparatorLayout("test", new[] { 2, 0, 2, 1 }, 4);
        using var keys = new ColumnSeparatorKeyContainer(4, layout, GlobalMemoryManager.Instance);
        using var first = IntegerRow(10, 20, 30, 40);
        using var second = IntegerRow(11, 21, 31, 41);
        using var full = IntegerRow(12, 22, 32, 42);
        var firstKey = new ColumnRowReference { referenceBatch = first, RowIndex = 0 };
        var secondKey = new ColumnRowReference { referenceBatch = second, RowIndex = 0 };
        var fullKey = new ColumnRowReference { referenceBatch = full, RowIndex = 0 };

        keys.InsertShortened(0, firstKey, 1);
        Assert.Equal(30, keys.Data.Columns[2].GetValueAt(0, default).AsLong);
        Assert.Equal(ArrowTypeId.Null, keys.Data.Columns[0].Type);
        keys.InsertShortened(1, secondKey, 2);
        keys.Add(fullKey);
        keys.UpdateShortened(1, secondKey, 3);
        CheckPermutedRows(keys, (new long[] { 10, 20, 30, 40 }, 1), (new long[] { 11, 21, 31, 41 }, 3), (new long[] { 12, 22, 32, 42 }, 0));

        using var destination = new ColumnSeparatorKeyContainer(4, layout, GlobalMemoryManager.Instance);
        destination.Add(fullKey);
        destination.AddSeparatorFrom(keys, 0);
        destination.UpdateSeparatorFrom(0, keys, 1);
        destination.InsertSeparatorFrom(0, keys, 2);
        destination.AddSeparatorRangeFrom(keys, 0, keys.Count);
        CheckPermutedRows(destination,
            (new long[] { 12, 22, 32, 42 }, 0),
            (new long[] { 11, 21, 31, 41 }, 3),
            (new long[] { 10, 20, 30, 40 }, 1),
            (new long[] { 10, 20, 30, 40 }, 1),
            (new long[] { 11, 21, 31, 41 }, 3),
            (new long[] { 12, 22, 32, 42 }, 0));
    }
}
