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

public class ColumnSeparatorRepresentationTests
{
    private static readonly ColumnSeparatorLayout Layout = new("test", new[] { 0, 1 }, 2);

    private static EventBatchData Row(long first, IDataValue second)
    {
        var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
        columns[0].Add(new Int64Value(first));
        columns[1].Add(second);
        return new EventBatchData(columns);
    }

    private static ColumnRowReference Key(EventBatchData row) => new() { referenceBatch = row, RowIndex = 0 };

    [Fact]
    public void OmittedValueCannotAddUnionMember()
    {
        using var keys = new ColumnSeparatorKeyContainer(2, Layout, GlobalMemoryManager.Instance);
        using var integer = Row(1, new Int64Value(7));
        using var text = Row(2, new StringValue("represented"));
        using var omittedBoolean = Row(3, BoolValue.True);
        keys.Add(Key(integer));
        keys.Add(Key(text));
        var union = Assert.IsType<UnionColumn>(keys.Data.Columns[1].DataColumn);
        var members = union.ValueColumns.Select(c => c.Type).ToArray();

        keys.InsertShortened(2, Key(omittedBoolean), 1);

        Assert.True(keys.IsOmitted(1, 2));
        Assert.Equal(members, union.ValueColumns.Select(c => c.Type).ToArray());
    }

    [Fact]
    public void OmittedStructCannotChangeRepresentedHeader()
    {
        using var keys = new ColumnSeparatorKeyContainer(2, Layout, GlobalMemoryManager.Instance);
        var header = StructHeader.Create("represented");
        using var represented = Row(1, new StructValue(header, new Int64Value(7)));
        using var omitted = Row(2, new StructValue(StructHeader.Create("omitted"), new Int64Value(9)));
        keys.Add(Key(represented));

        keys.InsertShortened(1, Key(omitted), 1);

        Assert.True(keys.IsOmitted(1, 1));
        Assert.Equal(ArrowTypeId.Struct, keys.Data.Columns[1].Type);
        Assert.Equal(header, keys.Data.Columns[1].DataColumn.StructHeader);
    }

    [Fact]
    public void OmittedNullCannotAddUnionNullValue()
    {
        using var keys = new ColumnSeparatorKeyContainer(2, Layout, GlobalMemoryManager.Instance);
        using var integer = Row(1, new Int64Value(7));
        using var text = Row(2, new StringValue("represented"));
        using var omittedNull = Row(3, NullValue.Instance);
        keys.Add(Key(integer));
        keys.Add(Key(text));

        keys.InsertShortened(2, Key(omittedNull), 1);

        Assert.True(keys.IsOmitted(1, 2));
        Assert.False(keys.Data.Columns[1].GetValueAt(2, default).IsNull);
    }

    [Fact]
    public void OmittedStructHeaderChurnCannotExhaustUnionMembers()
    {
        using var keys = new ColumnSeparatorKeyContainer(2, Layout, GlobalMemoryManager.Instance);
        using var integer = Row(1, new Int64Value(7));
        using var text = Row(2, new StringValue("represented"));
        keys.Add(Key(integer));
        keys.Add(Key(text));
        keys.InsertShortened(2, Key(integer), 1);

        for (int i = 0; i < 140; i++)
        {
            using var omitted = Row(3, new StructValue(StructHeader.Create($"omitted_{i}"), new Int64Value(i)));
            keys.UpdateShortened(2, Key(omitted), 1);
        }

        Assert.Equal(3, keys.Count);
        var union = Assert.IsType<UnionColumn>(keys.Data.Columns[1].DataColumn);
        Assert.Equal(new[] { ArrowTypeId.Null, ArrowTypeId.Int64, ArrowTypeId.String }, union.ValueColumns.Select(c => c.Type).ToArray());
    }
}
