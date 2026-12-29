// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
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
    public class ColumnSeparatorRangeCheckTests
    {
        // The key's first columns in order, as many positions as asked
        private static ColumnSeparatorLayout TestLayout(int positions, int columns)
        {
            return new ColumnSeparatorLayout("test", Enumerable.Range(0, positions).Select(p => p % columns).ToArray(), columns);
        }

        [Theory]
        [InlineData(-1, 1)]
        [InlineData(64, 1)]
        [InlineData(0, 65)]
        public void InvalidSourceRangeLeavesDestinationLengthsUnchanged(int start, int count)
        {
            using var source = new ColumnSeparatorLengths(20, GlobalMemoryManager.Instance);
            source.Add(3);
            using var destination = new ColumnSeparatorLengths(20, GlobalMemoryManager.Instance);
            destination.Add(1);
            destination.Add(2);

            Assert.Throws<ArgumentOutOfRangeException>(() => destination.InsertRangeFrom(0, source, start, count));

            Assert.Equal(2, destination.Count);
            Assert.Equal(new byte[] { 1, 2 }, Enumerable.Range(0, destination.Count).Select(destination.GetRaw));
            Assert.Equal(2, destination.MaxLength);
            Assert.Equal((1UL << 1) | (1UL << 2), destination.LengthMask);
            Assert.Equal(2, destination.ShortenedCount);
        }

        private static ColumnSeparatorKeyContainer NullKeys(int count)
        {
            var keys = new ColumnSeparatorKeyContainer(1, TestLayout(2, 1), GlobalMemoryManager.Instance);
            var column = new Column(GlobalMemoryManager.Instance);
            for (int i = 0; i < count; i++)
            {
                column.Add(NullValue.Instance);
            }
            using var batch = new EventBatchData(new IColumn[] { column });
            for (int i = 0; i < count; i++)
            {
                keys.Add(new ColumnRowReference { referenceBatch = batch, RowIndex = i });
            }
            return keys;
        }

        [Fact]
        public void InvalidContainerRangeLeavesKeysAndLengthsUnchanged()
        {
            using var source = NullKeys(1);
            using var destination = NullKeys(2);
            var mover = (ISeparatorKeyContainer<ColumnRowReference>)destination;

            Assert.Throws<ArgumentOutOfRangeException>(() => mover.AddSeparatorRangeFrom(source, 0, -1));

            Assert.Equal(2, destination.Count);
            Assert.Equal(2, destination.Data.Columns[0].Count);
            Assert.Equal(2, destination.SeparatorLengths!.Count);
        }

        // A range past the end changes nothing
        [Theory]
        [InlineData(2, 2)]
        [InlineData(1, int.MaxValue)]
        [InlineData(-1, 1)]
        public void InvalidContainerRemoveRangeLeavesKeysAndLengthsUnchanged(int start, int count)
        {
            using var keys = NullKeys(3);

            Assert.Throws<ArgumentOutOfRangeException>(() => keys.RemoveRange(start, count));

            Assert.Equal(3, keys.Count);
            Assert.Equal(3, keys.Data.Columns[0].Count);
            Assert.Equal(3, keys.SeparatorLengths!.Count);
        }

        // A source range past the source's keys changes nothing
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public void SourceRangePastTheSourceLeavesKeysAndLengthsUnchanged(bool sourceHasLengths)
        {
            using var source = sourceHasLengths ? NullKeys(1) : PlainNullKeys(1);
            using var destination = NullKeys(2);
            var mover = (ISeparatorKeyContainer<ColumnRowReference>)destination;

            Assert.Throws<ArgumentOutOfRangeException>(() => mover.AddSeparatorRangeFrom(source, 0, 2));

            Assert.Equal(2, destination.Count);
            Assert.Equal(2, destination.Data.Columns[0].Count);
            Assert.Equal(2, destination.SeparatorLengths!.Count);
        }

        private static ColumnKeyStorageContainer PlainNullKeys(int count)
        {
            var keys = new ColumnKeyStorageContainer(1, GlobalMemoryManager.Instance);
            var column = new Column(GlobalMemoryManager.Instance);
            for (int i = 0; i < count; i++)
            {
                column.Add(NullValue.Instance);
            }
            using var batch = new EventBatchData(new IColumn[] { column });
            for (int i = 0; i < count; i++)
            {
                keys.Add(new ColumnRowReference { referenceBatch = batch, RowIndex = i });
            }
            return keys;
        }

        [Fact]
        public void DuplicateContainerDeletePositionsLeaveKeysAndLengthsUnchanged()
        {
            using var keys = NullKeys(3);

            Assert.Throws<ArgumentOutOfRangeException>(() => keys.DeleteBatch(new[] { 1, 1 }));

            Assert.Equal(3, keys.Count);
            Assert.Equal(3, keys.Data.Columns[0].Count);
            Assert.Equal(3, keys.SeparatorLengths!.Count);
        }
    }
}
