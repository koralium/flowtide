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

public class ColumnSeparatorStructActivationTests
{
    private static EventBatchData Row(IDataValue middle)
    {
        IColumn[] columns = { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
        columns[0].Add(new Int64Value(1));
        columns[1].Add(middle);
        return new EventBatchData(columns);
    }

    private static ColumnRowReference Key(EventBatchData row) => new() { referenceBatch = row, RowIndex = 0 };

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public void TypingAnOmittedColumnAsAStructWithNullFieldsRewritesItsTopLevelNull(int fields)
    {
        var header = fields == 1 ? StructHeader.Create("a") : StructHeader.Create("a", "b");
        var value = new StructValue(header, Enumerable.Repeat<IDataValue>(NullValue.Instance, fields).ToArray());
        var layout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var row = Row(value);
        keys.InsertShortened(0, Key(row), 1);
        keys.Add(Key(row));

        Assert.Equal(ArrowTypeId.Struct, keys.Data.Columns[1].Type);
        Assert.True(keys.IsOmitted(1, 0));
        Assert.False(keys.Data.Columns[1].GetValueAt(0, default).IsNull);
        Assert.Equal(0, ((Column)keys.Data.Columns[1]).NullCounter);
    }

    [Fact]
    public void TypingAnOmittedStructFieldAsAnotherStructRewritesItsNull()
    {
        var outer = StructHeader.Create("outer");
        var inner = StructHeader.Create("inner");
        var layout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var original = Row(new StructValue(outer, NullValue.Instance));
        using var next = Row(new StructValue(outer, new StructValue(inner, NullValue.Instance)));
        keys.Add(Key(original));
        keys.InsertShortened(1, Key(original), 1);
        keys.Update(0, Key(next));

        Assert.True(keys.IsOmitted(1, 1));
        var child = Assert.IsType<StructColumn>(keys.Data.Columns[1].DataColumn)._columns[0];
        Assert.Equal(ArrowTypeId.Struct, child.Type);
        Assert.False(keys.Data.Columns[1].GetValueAt(1, default).AsStruct.GetAt(0).IsNull);
        Assert.Equal(0, child.NullCounter);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ANewUnionMemberCannotMaskActivationOfAnExistingStructField(bool separatorMove)
    {
        var firstHeader = StructHeader.Create("first");
        var secondHeader = StructHeader.Create("second");
        var layout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);
        using var keys = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        using var original = Row(new StructValue(firstHeader, NullValue.Instance));
        using var text = Row(new StringValue("represented"));
        using var typed = Row(new StructValue(firstHeader, new Int64Value(7)));
        using var addedMember = Row(new StructValue(secondHeader, NullValue.Instance));
        keys.Add(Key(original));
        keys.Add(Key(text));
        keys.InsertShortened(2, Key(original), 1);
        keys.RemoveAt(0);

        using var source = new ColumnSeparatorKeyContainer(2, layout, GlobalMemoryManager.Instance);
        source.Add(Key(typed));
        source.Add(Key(addedMember));
        if (separatorMove)
        {
            keys.AddSeparatorRangeFrom(source, 0, source.Count);
        }
        else
        {
            keys.AddRangeFrom(source, 0, source.Count);
        }

        var union = Assert.IsType<UnionColumn>(keys.Data.Columns[1].DataColumn);
        var first = Assert.IsType<StructColumn>(union.ValueColumns.Single(c => c.Type == ArrowTypeId.Struct && c.StructHeader.Equals(firstHeader)));
        Assert.Equal(ArrowTypeId.Int64, first._columns[0].Type);
        Assert.True(keys.IsOmitted(1, 1));
        Assert.False(keys.Data.Columns[1].GetValueAt(1, default).AsStruct.GetAt(0).IsNull);
        Assert.Equal(0, first._columns[0].NullCounter);
    }
}
