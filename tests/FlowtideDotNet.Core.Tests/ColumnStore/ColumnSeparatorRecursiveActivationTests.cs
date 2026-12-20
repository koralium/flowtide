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
using FlowtideDotNet.Core.ColumnStore.DataColumns;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorRecursiveActivationTests
{
    private static EventBatchData Row(IDataValue value)
    {
        IColumn[] columns = { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
        columns[0].Add(new Int64Value(1));
        columns[1].Add(value);
        return new EventBatchData(columns);
    }

    private static ColumnRowReference Key(EventBatchData row) => new() { referenceBatch = row, RowIndex = 0 };

    [Fact]
    public void TypingAStructFieldRewritesItsOmittedNullDefault()
    {
        var layout = new ColumnSeparatorLayout("recursive", new[] { 0, 1 }, 2);
        var header = StructHeader.Create("a");
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var representedNull = Row(new StructValue(header, NullValue.Instance));
        using var representedNumber = Row(new StructValue(header, new Int64Value(7)));
        keys.Add(Key(representedNull));
        keys.InsertShortened(1, Key(representedNumber), 1);
        keys.Add(Key(representedNumber));

        var child = Assert.IsType<StructColumn>(keys.Data.Columns[1].DataColumn)._columns[0];
        Assert.True(keys.IsOmitted(1, 1));
        Assert.True(keys.Data.Columns[1].GetValueAt(0, default).AsStruct.GetAt(0).IsNull);
        Assert.Equal(7, keys.Data.Columns[1].GetValueAt(2, default).AsStruct.GetAt(0).AsLong);
        Assert.False(keys.Data.Columns[1].GetValueAt(1, default).AsStruct.GetAt(0).IsNull);
        Assert.Equal(1, child.NullCounter);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ReplacingTheLastRealNullDoesNotLeaveAnOmittedStructFieldNullable(bool union)
    {
        var layout = new ColumnSeparatorLayout("recursive", new[] { 0, 1 }, 2);
        var header = StructHeader.Create("a");
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var representedNull = Row(new StructValue(header, NullValue.Instance));
        using var representedNumber = Row(new StructValue(header, new Int64Value(7)));
        using var representedText = Row(new StringValue("represented"));
        keys.Add(Key(representedNull));
        if (union)
        {
            keys.Add(Key(representedText));
        }
        int omittedIndex = keys.Count;
        keys.InsertShortened(omittedIndex, Key(representedNumber), 1);

        keys.Update(0, Key(representedNumber));

        StructColumn structure;
        if (union)
        {
            var data = Assert.IsType<UnionColumn>(keys.Data.Columns[1].DataColumn);
            structure = Assert.IsType<StructColumn>(data.ValueColumns.Single(c => c.Type == ArrowTypeId.Struct));
        }
        else
        {
            structure = Assert.IsType<StructColumn>(keys.Data.Columns[1].DataColumn);
        }
        Assert.True(keys.IsOmitted(1, omittedIndex));
        Assert.Equal(7, keys.Data.Columns[1].GetValueAt(0, default).AsStruct.GetAt(0).AsLong);
        Assert.False(keys.Data.Columns[1].GetValueAt(omittedIndex, default).AsStruct.GetAt(0).IsNull);
        Assert.Equal(0, structure._columns[0].NullCounter);
    }

    [Fact]
    public void ActivatingANullColumnWithAStructContainingANullFieldRewritesOmittedTopLevelNull()
    {
        if (ColumnSeparatorPlaceholders.Poisoned)
        {
            // It asserts the default placeholders
            return;
        }
        var layout = new ColumnSeparatorLayout("recursive", new[] { 0, 1 }, 2);
        var header = StructHeader.Create("a", "b");
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var structWithNullField = Row(new StructValue(header, new Int64Value(5), NullValue.Instance));

        keys.InsertShortened(0, Key(structWithNullField), 1);
        keys.Add(Key(structWithNullField));

        var column = Assert.IsType<Column>(keys.Data.Columns[1]);
        var structure = Assert.IsType<StructColumn>(keys.Data.Columns[1].DataColumn);
        Assert.True(keys.IsOmitted(1, 0));
        Assert.Equal(ArrowTypeId.Struct, column.Type);
        Assert.Equal(0, column.NullCounter);
        Assert.False(column.GetValueAt(0, default).IsNull);
        Assert.Equal(ArrowTypeId.Int64, structure._columns[0].Type);
        Assert.Equal(0, structure._columns[0].NullCounter);
        Assert.Equal(0, column.GetValueAt(0, default).AsStruct.GetAt(0).AsLong);
    }

    [Fact]
    public void ActivatingAStructFieldWithANestedStructContainingANullFieldRewritesOmittedNull()
    {
        var layout = new ColumnSeparatorLayout("recursive", new[] { 0, 1 }, 2);
        var outerHeader = StructHeader.Create("a", "b");
        var innerHeader = StructHeader.Create("x", "y");
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var seedRow = Row(new StructValue(outerHeader, new Int64Value(1), NullValue.Instance));
        using var nestedRow = Row(new StructValue(outerHeader, new Int64Value(2), new StructValue(innerHeader, new Int64Value(5), NullValue.Instance)));

        keys.Add(Key(seedRow));
        keys.RemoveAt(0);
        keys.InsertShortened(0, Key(nestedRow), 1);
        keys.Add(Key(nestedRow));

        var outer = Assert.IsType<StructColumn>(keys.Data.Columns[1].DataColumn);
        var innerField = outer._columns[1];
        var inner = Assert.IsType<StructColumn>(((IColumn)innerField).DataColumn);
        Assert.True(keys.IsOmitted(1, 0));
        Assert.Equal(ArrowTypeId.Struct, innerField.Type);
        Assert.Equal(0, innerField.NullCounter);
        Assert.Equal(ArrowTypeId.Int64, inner._columns[0].Type);
        Assert.Equal(0, inner._columns[0].NullCounter);
    }

    [Fact]
    public void ActivatingANullColumnIntoAUnionContainingAStructWithANullFieldRewritesOmittedNull()
    {
        var layout = new ColumnSeparatorLayout("recursive", new[] { 0, 1 }, 2);
        var header = StructHeader.Create("a", "b");
        using var source = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var intRow = Row(new Int64Value(5));
        using var structWithNullField = Row(new StructValue(header, new Int64Value(5), NullValue.Instance));
        source.Add(Key(intRow));
        source.Add(Key(structWithNullField));

        using var destination = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        destination.InsertShortened(0, Key(intRow), 1);
        destination.AddSeparatorRangeFrom(source, 0, 2);

        Assert.True(destination.IsOmitted(1, 0));
        Assert.Equal(ArrowTypeId.Union, destination.Data.Columns[1].Type);
        Assert.False(destination.Data.Columns[1].GetValueAt(0, default).IsNull);
    }
}
