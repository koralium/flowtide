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
    public class ColumnSeparatorReplacementTests
    {
        private static EventBatchData Row()
        {
            var columns = new IColumn[]
            {
                new Column(GlobalMemoryManager.Instance),
                new Column(GlobalMemoryManager.Instance),
                new Column(GlobalMemoryManager.Instance)
            };
            columns[0].Add(new Int64Value(1));
            columns[1].Add(new StringValue("apple"));
            columns[2].Add(new Int64Value(7));
            return new EventBatchData(columns);
        }

        [Theory]
        [InlineData(false, 2)]
        [InlineData(true, 2)]
        [InlineData(false, 3)]
        [InlineData(true, 3)]
        public void NullReplacementKeepsColumnCountsConsistent(bool update, int positions)
        {
            var layout = new ColumnSeparatorLayout("null-replacement", new[] { 0, 1, 2 }, 3);
            using var page = new ColumnSeparatorKeyContainer(3, layout, GlobalMemoryManager.Instance);
            using var row = Row();
            var key = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
            if (update)
            {
                page.Add(key);
                page.UpdateShortened(0, key, positions, 1, null);
            }
            else
            {
                page.InsertShortened(0, key, positions, 1, null);
            }

            Assert.Equal(1, page.Count);
            Assert.Equal(1, page.SeparatorLengths!.Count);
            foreach (var column in page._data.Columns)
            {
                Assert.Equal(1, column.Count);
            }
            Assert.Equal("apple", page._data.Columns[1].GetValueAt(0, default).AsString.ToString());
            Assert.Equal(positions == 3 ? 0 : 2, page.SeparatorLengths.GetRaw(0));
        }

        [Fact]
        public void FullReplacementUpdateRestoresAnUncomparedColumn()
        {
            var layout = new ColumnSeparatorLayout("uncompared-update", new[] { 0, 1 }, 3);
            using var page = new ColumnSeparatorKeyContainer(3, layout, GlobalMemoryManager.Instance);
            using var row = Row();
            var key = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
            page.InsertShortened(0, key, 1);
            var replacement = new DataValueContainer { _type = ArrowTypeId.String, _stringValue = new StringValue("b") };

            page.UpdateShortened(0, key, 2, 1, replacement);

            Assert.Equal(0, page.SeparatorLengths!.GetRaw(0));
            Assert.False(page.IsOmitted(2, 0));
            Assert.Equal(7, page._data.Columns[2].GetValueAt(0, default).AsLong);
            Assert.Equal("b", page._data.Columns[1].GetValueAt(0, default).AsString.ToString());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void WideComparisonOrderPreservesFullReplacements(bool binary)
        {
            var order = Enumerable.Repeat(0, 255).Concat(new[] { 1, 0 }).ToArray();
            var layout = new ColumnSeparatorLayout("wide-replacement", order, 3);
            using var page = new ColumnSeparatorKeyContainer(3, layout, GlobalMemoryManager.Instance);
            using var row = Row();
            var key = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
            var replacement = new DataValueContainer();
            if (binary)
            {
                replacement._type = ArrowTypeId.Binary;
                replacement._binaryValue = new BinaryValue(new byte[] { 0xFF });
            }
            else
            {
                replacement._type = ArrowTypeId.String;
                replacement._stringValue = new StringValue("b");
            }

            page.InsertShortened(0, key, 256, 1, replacement);
            page.UpdateShortened(0, key, 256, 1, replacement);

            Assert.Equal(0, page.SeparatorLengths!.GetRaw(0));
            Assert.Equal(257, page.SeparatorLengths.GetLength(0));
            Assert.Equal(7, page._data.Columns[2].GetValueAt(0, default).AsLong);
            Assert.Equal(binary ? ArrowTypeId.Binary : ArrowTypeId.String, page._data.Columns[1].GetTypeAt(0, default));
            Assert.Equal(binary ? new byte[] { 0xFF } : new byte[] { (byte)'b' }, page._data.Columns[1].GetValueAt(0, default).AsBinary.ToArray());
        }
    }
}
