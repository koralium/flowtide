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
    // Moves and layouts a page refuses before it changes
    public class ColumnSeparatorMoveCheckTests
    {
        private static readonly ColumnSeparatorLayout Forward = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);

        private static EventBatchData Row(long first, long second)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            columns[0].Add(new Int64Value(first));
            columns[1].Add(new Int64Value(second));
            return new EventBatchData(columns);
        }

        private static ColumnRowReference Key(EventBatchData row) => new ColumnRowReference() { referenceBatch = row, RowIndex = 0 };

        private static void Unchanged(ColumnSeparatorKeyContainer keys, int count)
        {
            Assert.Equal(count, keys.Count);
            Assert.Equal(count, keys.SeparatorLengths!.Count);
            foreach (var column in keys.Data.Columns)
            {
                Assert.Equal(count, column.Count);
            }
        }

        [Fact]
        public void ALayoutOfAnotherColumnCountIsRefused()
        {
            Assert.Throws<ArgumentException>(() => new ColumnSeparatorKeyContainer(3, Forward, GlobalMemoryManager.Instance));
        }

        [Fact]
        public void AShortenedSeparatorOfAnotherLayoutIsRefused()
        {
            using var row = Row(1, 2);
            using var source = new ColumnSeparatorKeyContainer(2, Forward, GlobalMemoryManager.Instance);
            source.InsertShortened(0, Key(row), 1);
            var backward = new ColumnSeparatorLayout("test", new[] { 1, 0 }, 2);
            using var destination = new ColumnSeparatorKeyContainer(2, backward, GlobalMemoryManager.Instance);
            destination.Add(Key(row));

            var mover = (ISeparatorKeyContainer<ColumnRowReference>)destination;
            Assert.Throws<InvalidOperationException>(() => mover.AddSeparatorFrom(source, 0));
            Assert.Throws<InvalidOperationException>(() => mover.AddSeparatorRangeFrom(source, 0, 1));
            Unchanged(destination, 1);
        }

        [Fact]
        public void TheSameLayoutBuiltTwiceIsAccepted()
        {
            using var row = Row(1, 2);
            using var source = new ColumnSeparatorKeyContainer(2, Forward, GlobalMemoryManager.Instance);
            source.InsertShortened(0, Key(row), 1);
            var again = new ColumnSeparatorLayout("test", new[] { 0, 1 }, 2);
            using var destination = new ColumnSeparatorKeyContainer(2, again, GlobalMemoryManager.Instance);

            ((ISeparatorKeyContainer<ColumnRowReference>)destination).AddSeparatorFrom(source, 0);
            Assert.Equal(1, destination.SeparatorLengths!.GetRaw(0));
        }

        [Fact]
        public void APageRefusesItsOwnSeparators()
        {
            using var row = Row(1, 2);
            using var keys = new ColumnSeparatorKeyContainer(2, Forward, GlobalMemoryManager.Instance);
            keys.Add(Key(row));
            var mover = (ISeparatorKeyContainer<ColumnRowReference>)keys;
            Assert.Throws<InvalidOperationException>(() => mover.AddSeparatorFrom(keys, 0));
            Unchanged(keys, 1);
        }

        [Fact]
        public void BadMoveIndexesChangeNothing()
        {
            using var row = Row(1, 2);
            using var source = new ColumnSeparatorKeyContainer(2, Forward, GlobalMemoryManager.Instance);
            source.Add(Key(row));
            source.InsertShortened(1, Key(row), 1);
            using var destination = new ColumnSeparatorKeyContainer(2, Forward, GlobalMemoryManager.Instance);
            destination.Add(Key(row));
            var mover = (ISeparatorKeyContainer<ColumnRowReference>)destination;

            Assert.ThrowsAny<ArgumentException>(() => mover.UpdateSeparatorFrom(1, source, 1));
            Assert.ThrowsAny<ArgumentException>(() => mover.UpdateSeparatorFrom(-1, source, 1));
            Assert.ThrowsAny<ArgumentException>(() => mover.InsertSeparatorFrom(0, source, 2));
            Assert.ThrowsAny<ArgumentException>(() => mover.InsertSeparatorFrom(0, source, -1));
            Assert.ThrowsAny<ArgumentException>(() => mover.AddSeparatorRangeFrom(source, 1, 2));
            Assert.ThrowsAny<ArgumentException>(() => mover.AddSeparatorRangeFrom(source, -1, 1));
            Assert.ThrowsAny<ArgumentException>(() => destination.AddRangeFrom(source, 0, 3));
            Assert.Throws<InvalidOperationException>(() => destination.AddRangeFrom(source, 0, 2));
            Unchanged(destination, 1);
        }
    }
}
