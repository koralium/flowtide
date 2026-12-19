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

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A union holding only nulls gains its first member
    public class ColumnSeparatorEmptyUnionActivationTests
    {
        private static readonly ColumnSeparatorLayout Layout = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);

        private static ColumnSeparatorKeyContainer Container() => new ColumnSeparatorKeyContainer(2, Layout, GlobalMemoryManager.Instance);

        private static EventBatchData Row(IDataValue middle)
        {
            IColumn[] columns = { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            columns[0].Add(new Int64Value(1));
            columns[1].Add(middle);
            return new EventBatchData(columns);
        }

        private static ColumnRowReference Key(EventBatchData row) => new ColumnRowReference() { referenceBatch = row, RowIndex = 0 };

        // Rows 0 and 1 hold two types, row 2 a null
        private static ColumnSeparatorKeyContainer MixedSource(IDataValue first, IDataValue second, IDataValue third)
        {
            var source = Container();
            using var a = Row(first);
            using var b = Row(second);
            using var c = Row(third);
            source.Add(Key(a));
            source.Add(Key(b));
            source.Add(Key(c));
            return source;
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void AColumnCopiedAsAnEmptyUnionRewritesNullPlaceholdersOnItsFirstMember(bool separatorMove)
        {
            using var source = MixedSource(new Int64Value(5), new StringValue("x"), NullValue.Instance);
            using var omitted = Row(new Int64Value(9));
            using var real = Row(new Int64Value(7));
            using var keys = Container();
            keys.InsertShortened(0, Key(omitted), 1);
            // The null row brings the union type and no member
            if (separatorMove)
            {
                keys.AddSeparatorRangeFrom(source, 2, 1);
            }
            else
            {
                keys.AddRangeFrom(source, 2, 1);
            }
            Assert.Equal(ArrowTypeId.Union, keys.Data.Columns[1].Type);

            keys.Add(Key(real));

            Assert.True(keys.IsOmitted(1, 0));
            Assert.Contains(((UnionColumn)keys.Data.Columns[1].DataColumn).ValueColumns, m => m.Type == ArrowTypeId.Int64);
            Assert.False(keys.Data.Columns[1].GetValueAt(0, default).IsNull);
        }

        [Fact]
        public void AStructFieldCopiedAsAnEmptyUnionRewritesNullPlaceholdersOnItsFirstMember()
        {
            var header = StructHeader.Create("a");
            using var source = MixedSource(new StructValue(header, new Int64Value(5)), new StructValue(header, new StringValue("x")), new StructValue(header, NullValue.Instance));
            using var omitted = Row(new StructValue(header, new Int64Value(9)));
            using var real = Row(new StructValue(header, new Int64Value(7)));
            using var keys = Container();
            using var seed = Row(new StructValue(header, NullValue.Instance));
            keys.Add(Key(seed));
            keys.InsertShortened(1, Key(omitted), 1);
            keys.RemoveAt(0);
            // The field takes the union type with no member
            keys.AddSeparatorRangeFrom(source, 2, 1);
            var field = ((StructColumn)keys.Data.Columns[1].DataColumn)._columns[0];
            Assert.Equal(ArrowTypeId.Union, field.Type);

            keys.Add(Key(real));

            Assert.True(keys.IsOmitted(1, 0));
            Assert.Contains(((UnionColumn)((IColumn)field).DataColumn).ValueColumns, m => m.Type == ArrowTypeId.Int64);
            Assert.False(keys.Data.Columns[1].GetValueAt(0, default).AsStruct.GetAt(0).IsNull);
        }
    }
}
