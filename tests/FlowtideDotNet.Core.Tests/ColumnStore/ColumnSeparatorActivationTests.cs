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

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnSeparatorActivationTests
    {
        private static readonly ColumnSeparatorLayout Layout = new("test", new[] { 0, 1, 2 }, 3);

        private static EventBatchData Row(IDataValue? middle = null)
        {
            IColumn[] columns = Enumerable.Range(0, 3)
                .Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray();
            columns[0].Add(new Int64Value(1));
            columns[1].Add(middle ?? new ListValue(new Int64Value(9)));
            columns[2].Add(new Int64Value(3));
            return new EventBatchData(columns);
        }

        [Theory]
        [InlineData("Add")]
        [InlineData("Insert")]
        [InlineData("Insert_Internal")]
        [InlineData("Update")]
        [InlineData("AddRangeFrom")]
        [InlineData("InsertShortened")]
        [InlineData("UpdateShortened")]
        [InlineData("InsertSeparatorFrom")]
        [InlineData("UpdateSeparatorFrom")]
        [InlineData("AddSeparatorFrom")]
        [InlineData("AddSeparatorRangeFrom")]
        public void AFirstRepresentedListReplacesEarlierNullPlaceholders(string operation)
        {
            using var keys = new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);
            using var source = new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);
            using var row = Row();
            var key = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
            keys.InsertShortened(0, key, 1);
            keys.InsertShortened(1, key, 1);
            source.Add(key);
            Assert.Equal(ArrowTypeId.Null, keys.Data.Columns[1].Type);

            switch (operation)
            {
                case "Add": keys.Add(key); break;
                case "Insert": keys.Insert(1, key); break;
                case "Insert_Internal": keys.Insert_Internal(1, key); break;
                case "Update": keys.Update(1, key); break;
                case "AddRangeFrom": keys.AddRangeFrom(source, 0, 1); break;
                case "InsertShortened": keys.InsertShortened(1, key, 2); break;
                case "UpdateShortened": keys.UpdateShortened(1, key, 2); break;
                case "InsertSeparatorFrom": keys.InsertSeparatorFrom(1, source, 0); break;
                case "UpdateSeparatorFrom": keys.UpdateSeparatorFrom(1, source, 0); break;
                case "AddSeparatorFrom": keys.AddSeparatorFrom(source, 0); break;
                case "AddSeparatorRangeFrom": keys.AddSeparatorRangeFrom(source, 0, 1); break;
            }

            Assert.True(keys.IsOmitted(1, 0));
            Assert.Equal(ArrowTypeId.List, keys.Data.Columns[1].Type);
            Assert.False(keys.Data.Columns[1].GetValueAt(0, default).IsNull);
            Assert.Equal(0, ((Column)keys.Data.Columns[1]).NullCounter);
        }

        [Fact]
        public void AMixedRangeActivatesNullPlaceholdersBeforeASecondScalarType()
        {
            using var keys = new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);
            using var source = new ColumnSeparatorKeyContainer(3, Layout, GlobalMemoryManager.Instance);
            using var number = Row(new Int64Value(8));
            using var text = Row(new StringValue("nine"));
            var numberKey = new ColumnRowReference { referenceBatch = number, RowIndex = 0 };
            var textKey = new ColumnRowReference { referenceBatch = text, RowIndex = 0 };
            keys.InsertShortened(0, numberKey, 1);
            source.Add(numberKey);
            source.Add(textKey);
            source.InsertShortened(2, numberKey, 1);

            keys.AddSeparatorRangeFrom(source, 0, 3);

            Assert.Equal(ArrowTypeId.Union, keys.Data.Columns[1].Type);
            Assert.True(keys.IsOmitted(1, 0));
            Assert.False(keys.Data.Columns[1].GetValueAt(0, default).IsNull);
            Assert.Equal(8, keys.Data.Columns[1].GetValueAt(1, default).AsLong);
            Assert.Equal("nine", keys.Data.Columns[1].GetValueAt(2, default).AsString.ToString());
        }
    }
}
