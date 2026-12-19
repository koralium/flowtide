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
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A type gained while new untyped fields arrive
    public class ColumnSeparatorTypingWatchTests
    {
        private static readonly ColumnSeparatorLayout Layout = new ColumnSeparatorLayout("test", new[] { 0, 1, 2 }, 3);

        private static ColumnSeparatorKeyContainer Container() => new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);

        private static EventBatchData Row(IDataValue middle)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            columns[0].Add(new Int64Value(1));
            columns[1].Add(middle);
            columns[2].Add(new Int64Value(3));
            return new EventBatchData(columns);
        }

        private static ColumnRowReference Key(EventBatchData row) => new ColumnRowReference() { referenceBatch = row, RowIndex = 0 };

        private static Column Middle(ColumnSeparatorKeyContainer keys) => (Column)keys._data.Columns[1];

        // First real struct has a null field
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void AColumnTypedByAStructWithANullFieldKeepsNoNullPlaceholder(bool secondFieldTyped)
        {
            var header = StructHeader.Create("a", "b");
            using var omitted = Row(new StructValue(header, new Int64Value(5), new Int64Value(6)));
            using var real = Row(new StructValue(header, NullValue.Instance, secondFieldTyped ? new Int64Value(6) : NullValue.Instance));
            using var keys = Container();
            keys.InsertShortened(0, Key(omitted), 1);
            Assert.Equal(ArrowTypeId.Null, Middle(keys).Type);

            keys.Add(Key(real));

            Assert.Equal(ArrowTypeId.Struct, Middle(keys).Type);
            Assert.True(keys.IsOmitted(1, 0));
            Assert.False(Middle(keys).GetValueAt(0, default).IsNull);
            Assert.Equal(0, Middle(keys).NullCounter);
        }

        // Field a typed while field s gains two untyped fields
        [Fact]
        public void AFieldTypedWhileAnotherGainsUntypedFieldsKeepsNoPlaceholderNull()
        {
            var outer = StructHeader.Create("a", "s");
            var inner = StructHeader.Create("x", "y");
            using var allNull = Row(new StructValue(outer, NullValue.Instance, NullValue.Instance));
            using var typed = Row(new StructValue(outer, new Int64Value(5), new StructValue(inner, NullValue.Instance, NullValue.Instance)));
            using var keys = Container();
            keys.Add(Key(allNull));
            keys.InsertShortened(1, Key(allNull), 1);
            // The only real nulls leave the page
            keys.RemoveAt(0);

            keys.Add(Key(typed));

            var fields = (StructColumn)((IColumn)Middle(keys)).DataColumn;
            Assert.True(keys.IsOmitted(1, 0));
            Assert.Equal(ArrowTypeId.Int64, fields._columns[0].Type);
            Assert.Equal(0, fields._columns[0].NullCounter);
            Assert.Equal(ArrowTypeId.Struct, fields._columns[1].Type);
            Assert.Equal(0, fields._columns[1].NullCounter);
        }

        // A range makes a union with a struct member
        [Fact]
        public void AUnionWithAStructMemberTypedByARangeRewritesNullPlaceholders()
        {
            var header = StructHeader.Create("a");
            using var number = Row(new Int64Value(7));
            using var structure = Row(new StructValue(header, NullValue.Instance));
            using var source = Container();
            source.Add(Key(number));
            source.Add(Key(structure));
            Assert.Equal(ArrowTypeId.Union, Middle(source).Type);

            using var keys = Container();
            keys.InsertShortened(0, Key(number), 1);
            ((ISeparatorKeyContainer<ColumnRowReference>)keys).AddSeparatorRangeFrom(source, 0, 2);

            Assert.Equal(ArrowTypeId.Union, Middle(keys).Type);
            Assert.True(keys.IsOmitted(1, 0));
            Assert.False(Middle(keys).GetValueAt(0, default).IsNull);
        }
    }
}
