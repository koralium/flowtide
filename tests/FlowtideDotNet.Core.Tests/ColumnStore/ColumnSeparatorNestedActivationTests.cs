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
    // Struct, map and union columns gaining a type
    public class ColumnSeparatorNestedActivationTests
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

        [Fact]
        public void AStructColumnTypedByAFullKeyRewritesNullPlaceholders()
        {
            var header = StructHeader.Create("a", "b");
            using var row = Row(new StructValue(header, new Int64Value(5), new StringValue("x")));
            using var keys = Container();
            keys.InsertShortened(0, Key(row), 1);
            Assert.Equal(ArrowTypeId.Null, Middle(keys).Type);

            keys.Add(Key(row));

            Assert.Equal(ArrowTypeId.Struct, Middle(keys).Type);
            Assert.Equal(0, Middle(keys).NullCounter);
            var fields = (StructColumn)((IColumn)Middle(keys)).DataColumn;
            Assert.Equal(header, fields.StructHeader);
            Assert.Equal(ArrowTypeId.Int64, fields._columns[0].Type);
            Assert.Equal(0, fields._columns[0].NullCounter);
            Assert.Equal(ArrowTypeId.String, fields._columns[1].Type);
            Assert.Equal(0, fields._columns[1].NullCounter);
            Assert.False(Middle(keys).GetValueAt(0, default).IsNull);
            Assert.Equal(5, Middle(keys).GetValueAt(1, default).AsStruct.GetAt(0).AsLong);
        }

        [Fact]
        public void AMapColumnTypedByAFullKeyRewritesNullPlaceholders()
        {
            using var row = Row(new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("k"), new Int64Value(5))));
            using var keys = Container();
            keys.InsertShortened(0, Key(row), 1);
            keys.Add(Key(row));

            Assert.Equal(ArrowTypeId.Map, Middle(keys).Type);
            Assert.Equal(0, Middle(keys).NullCounter);
            Assert.Equal(0, Middle(keys).GetValueAt(0, default).AsMap.GetLength());
            Assert.Equal(1, Middle(keys).GetValueAt(1, default).AsMap.GetLength());
        }

        [Fact]
        public void AUnionOfStructsTypedByARangeTakesAMemberItHolds()
        {
            var first = StructHeader.Create("a");
            var second = StructHeader.Create("b");
            using var one = Row(new StructValue(first, new Int64Value(5)));
            using var two = Row(new StructValue(second, new StringValue("y")));
            using var source = Container();
            source.Add(Key(one));
            source.Add(Key(two));
            var sourceMembers = ((UnionColumn)((IColumn)Middle(source)).DataColumn).ValueColumns.Select(c => c.Type + ":" + (c.Type == ArrowTypeId.Struct ? System.Text.Encoding.UTF8.GetString(c.StructHeader.GetColumnNameUtf8(0)) : "")).ToArray();

            using var keys = Container();
            keys.InsertShortened(0, Key(one), 1);
            ((ISeparatorKeyContainer<ColumnRowReference>)keys).AddSeparatorRangeFrom(source, 0, 2);

            Assert.Equal(ArrowTypeId.Union, Middle(keys).Type);
            var members = ((UnionColumn)((IColumn)Middle(keys)).DataColumn).ValueColumns.Select(c => c.Type + ":" + (c.Type == ArrowTypeId.Struct ? System.Text.Encoding.UTF8.GetString(c.StructHeader.GetColumnNameUtf8(0)) : "")).ToArray();
            Assert.Equal(sourceMembers, members);
            Assert.False(Middle(keys).GetValueAt(0, default).IsNull);
            Assert.Equal(5, Middle(keys).GetValueAt(1, default).AsStruct.GetAt(0).AsLong);
            Assert.Equal("y", Middle(keys).GetValueAt(2, default).AsStruct.GetAt(0).AsString.ToString());
        }

        [Fact]
        public void AnOmittedStructOverARealOneHoldsZeroFields()
        {
            if (ColumnSeparatorPlaceholders.Poisoned)
            {
                // It asserts the default placeholders
                return;
            }
            var header = StructHeader.Create("a", "b");
            using var real = Row(new StructValue(header, new Int64Value(5), new ListValue(new Int64Value(1))));
            using var keys = Container();
            keys.Add(Key(real));
            keys.Add(Key(real));
            keys.UpdateShortened(0, Key(real), 1);

            Assert.Equal(ArrowTypeId.Struct, Middle(keys).Type);
            var cell = Middle(keys).GetValueAt(0, default).AsStruct;
            Assert.Equal(0, cell.GetAt(0).AsLong);
            Assert.Equal(0, cell.GetAt(1).AsList.Count);
            var fields = (StructColumn)((IColumn)Middle(keys)).DataColumn;
            Assert.Equal(0, fields._columns[0].NullCounter);
            Assert.Equal(0, fields._columns[1].NullCounter);
            Assert.Equal(5, Middle(keys).GetValueAt(1, default).AsStruct.GetAt(0).AsLong);
        }

        // A field null in every value, typed later
        [Fact]
        public void AStructFieldTypedLaterKeepsNoPlaceholderNull()
        {
            var header = StructHeader.Create("a");
            using var nullField = Row(new StructValue(header, NullValue.Instance));
            using var intField = Row(new StructValue(header, new Int64Value(5)));
            using var keys = Container();
            keys.Add(Key(nullField));
            keys.InsertShortened(1, Key(nullField), 1);
            // The only real null leaves the page
            keys.RemoveAt(0);
            keys.Add(Key(intField));

            var fields = (StructColumn)((IColumn)Middle(keys)).DataColumn;
            Assert.Equal(ArrowTypeId.Int64, fields._columns[0].Type);
            Assert.True(keys.IsOmitted(1, 0));
            // Only the placeholder's field is null now
            Assert.Equal(0, fields._columns[0].NullCounter);
        }
    }
}
