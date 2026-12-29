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
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Omitted nested cells add no null and no member
    public class ColumnSeparatorNestedPlaceholderTests
    {
        private static readonly ColumnSeparatorLayout Layout = new ColumnSeparatorLayout("test", new[] { 0, 1, 2 }, 3);

        private static ColumnSeparatorKeyContainer Container()
        {
            return new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);
        }

        private static EventBatchData Row(IDataValue first, IDataValue second, IDataValue third)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            columns[0].Add(first);
            columns[1].Add(second);
            columns[2].Add(third);
            return new EventBatchData(columns);
        }

        private static ColumnRowReference Key(EventBatchData row) => new ColumnRowReference() { referenceBatch = row, RowIndex = 0 };

        private static int Nulls(ColumnSeparatorKeyContainer keys, int column) => ((Column)keys._data.Columns[column]).NullCounter;

        // Null placeholders, then the column's first real list
        [Fact]
        public void AListColumnTypedByAFullKeyKeepsNoNullPlaceholder()
        {
            using var keys = Container();
            using var shortRow = Row(new Int64Value(1), new ListValue(new Int64Value(5)), new Int64Value(3));
            using var fullRow = Row(new Int64Value(2), new ListValue(new Int64Value(6)), new Int64Value(4));
            keys.InsertShortened(0, Key(shortRow), 1);
            Assert.Equal(ArrowTypeId.Null, keys._data.Columns[1].Type);

            keys.Add(Key(fullRow));
            Assert.Equal(ArrowTypeId.List, keys._data.Columns[1].Type);
            Assert.True(keys.IsOmitted(1, 0));
            // The omitted cell is still a null in a list column
            Assert.Equal(0, Nulls(keys, 1));
        }

        // Source column untyped: its placeholder is a null
        [Fact]
        public void AMoveIntoAListColumnAddsNoNull()
        {
            using var row = Row(new Int64Value(1), new ListValue(new Int64Value(5)), new Int64Value(3));
            using var source = Container();
            source.InsertShortened(0, Key(row), 1);
            Assert.Equal(ArrowTypeId.Null, source._data.Columns[1].Type);

            using var destination = Container();
            destination.Add(Key(row));
            Assert.Equal(ArrowTypeId.List, destination._data.Columns[1].Type);

            ((ISeparatorKeyContainer<ColumnRowReference>)destination).AddSeparatorFrom(source, 0);
            Assert.Equal(new byte[] { 0, 1 }, new[] { destination.SeparatorLengths!.GetRaw(0), destination.SeparatorLengths!.GetRaw(1) });
            Assert.Equal(0, Nulls(destination, 1));
        }

        // Source column holds integers: its placeholder is a zero
        [Fact]
        public void AMoveIntoAListColumnAddsNoUnionMember()
        {
            using var intRow = Row(new Int64Value(1), new Int64Value(5), new Int64Value(3));
            using var listRow = Row(new Int64Value(2), new ListValue(new Int64Value(6)), new Int64Value(4));
            using var source = Container();
            source.Add(Key(intRow));
            // The key's list is omitted; the integer column holds a zero
            source.InsertShortened(1, Key(listRow), 1);
            Assert.Equal(ArrowTypeId.Int64, source._data.Columns[1].Type);

            using var destination = Container();
            destination.Add(Key(listRow));
            Assert.Equal(ArrowTypeId.List, destination._data.Columns[1].Type);

            ((ISeparatorKeyContainer<ColumnRowReference>)destination).AddSeparatorFrom(source, 1);
            Assert.Equal(ArrowTypeId.List, destination._data.Columns[1].Type);
        }

        // A full key moved in a range still activates the column
        [Fact]
        public void AListColumnTypedByAMovedRangeKeepsNoNullPlaceholder()
        {
            using var row = Row(new Int64Value(1), new ListValue(new Int64Value(5)), new Int64Value(3));
            using var source = Container();
            source.Add(Key(row));

            using var destination = Container();
            destination.InsertShortened(0, Key(row), 1);
            ((ISeparatorKeyContainer<ColumnRowReference>)destination).AddSeparatorRangeFrom(source, 0, 1);
            Assert.Equal(ArrowTypeId.List, destination._data.Columns[1].Type);
            Assert.Equal(0, Nulls(destination, 1));
        }
    }
}
