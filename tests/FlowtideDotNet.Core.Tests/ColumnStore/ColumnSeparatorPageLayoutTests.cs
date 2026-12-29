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
using System.Buffers;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Pages with lengths over wide, repeated and null keys
    public class ColumnSeparatorPageLayoutTests
    {
        // Names a layout; it builds no separators itself
        private sealed class LayoutOnly : IBPlusTreeSeparatorComparer<ColumnRowReference, ColumnKeyStorageContainer>, IColumnSeparatorLayoutSource
        {
            public LayoutOnly(ColumnSeparatorLayout layout) => SeparatorLayout = layout;
            public ColumnSeparatorLayout SeparatorLayout { get; }
            public string SeparatorFingerprint => SeparatorLayout.Fingerprint;
            public bool TryValidateSeparatorSearch(IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }
            public void InsertSeparator(ColumnKeyStorageContainer destination, int destinationIndex, in ColumnRowReference leftMax, in ColumnRowReference rightMin) => throw new NotSupportedException();
            public void UpdateSeparator(ColumnKeyStorageContainer destination, int destinationIndex, in ColumnRowReference leftMax, in ColumnRowReference rightMin) => throw new NotSupportedException();
        }

        private static ColumnSeparatorStoreSerializer Serializer(int[] positions, int columns)
        {
            var serializer = new ColumnSeparatorStoreSerializer(columns, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Lengths, new LayoutOnly(new ColumnSeparatorLayout("test", positions, columns)));
            return serializer;
        }

        private static ColumnSeparatorKeyContainer Keys(ColumnSeparatorStoreSerializer serializer, int columns, int[] lengths, Func<int, int, IDataValue> value)
        {
            var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            for (int i = 0; i < lengths.Length; i++)
            {
                var cells = new IColumn[columns];
                for (int c = 0; c < columns; c++)
                {
                    cells[c] = new Column(GlobalMemoryManager.Instance);
                    cells[c].Add(value(i, c));
                }
                using var row = new EventBatchData(cells);
                keys.InsertShortened(i, new ColumnRowReference() { referenceBatch = row, RowIndex = 0 }, lengths[i]);
            }
            return keys;
        }

        private static ColumnSeparatorKeyContainer RoundTrip(ColumnSeparatorStoreSerializer serializer, ColumnSeparatorKeyContainer keys)
        {
            var writer = new ArrayBufferWriter<byte>();
            serializer.SerializeInternal(writer, keys, serializer.InternalPageType);
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(writer.WrittenMemory));
            var read = (ColumnSeparatorKeyContainer)serializer.DeserializeInternal(ref reader, 4);
            Assert.Equal(0, reader.Remaining);
            return read;
        }

        private static void AssertSame(ColumnSeparatorKeyContainer expected, ColumnSeparatorKeyContainer actual, int columns)
        {
            Assert.Equal(expected.Count, actual.Count);
            Assert.Equal(expected.SeparatorLengths!.MaxLength, actual.SeparatorLengths!.MaxLength);
            Assert.Equal(expected.SeparatorLengths.LengthMask, actual.SeparatorLengths.LengthMask);
            for (int i = 0; i < expected.Count; i++)
            {
                Assert.Equal(expected.SeparatorLengths.GetRaw(i), actual.SeparatorLengths.GetRaw(i));
                for (int c = 0; c < columns; c++)
                {
                    Assert.Equal(expected.IsOmitted(c, i), actual.IsOmitted(c, i));
                    if (!expected.IsOmitted(c, i))
                    {
                        var a = expected._data.Columns[c].GetValueAt(i, default);
                        var b = actual._data.Columns[c].GetValueAt(i, default);
                        Assert.Equal(a.Type, b.Type);
                        Assert.Equal(0, FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(a, b));
                    }
                }
            }
        }

        // Columns first compared at 254, 255 and 256
        [Theory]
        [InlineData(new int[] { 254, 255 })]
        [InlineData(new int[] { 254 })]
        [InlineData(new int[] { 255, 300 })]
        [InlineData(new int[] { 1, 255, 254 })]
        public void LengthsNearTheLimitOfAWideKeyAreReadBack(int[] lengths)
        {
            var positions = Enumerable.Range(0, 300).Select(p => p == 254 ? 1 : p == 255 ? 2 : p == 256 ? 3 : 0).ToArray();
            var serializer = Serializer(positions, 4);
            using var keys = Keys(serializer, 4, lengths, (i, c) => new Int64Value(i * 4 + c));
            using var read = RoundTrip(serializer, keys);
            AssertSame(keys, read, 4);
        }

        // Column 1 at positions 0 and 2
        [Theory]
        [InlineData(new int[] { 1, 3 })]
        [InlineData(new int[] { 2, 1 })]
        [InlineData(new int[] { 3, 4 })]
        public void AColumnAtSeveralPositionsIsStoredOnce(int[] lengths)
        {
            var serializer = Serializer(new[] { 1, 0, 1, 2 }, 3);
            using var keys = Keys(serializer, 3, lengths, (i, c) => new Int64Value(i * 3 + c));
            using var read = RoundTrip(serializer, keys);
            AssertSame(keys, read, 3);
        }

        // Real nulls stay nulls; a column of nulls only is stored
        [Fact]
        public void RealNullsOfStoredColumnsAreReadBack()
        {
            var serializer = Serializer(new[] { 1, 0, 2 }, 3);
            using var keys = Keys(serializer, 3, new[] { 2, 2, 1, 2 }, (i, c) =>
                c == 1 ? NullValue.Instance :
                c == 0 && i % 2 == 0 ? NullValue.Instance :
                new Int64Value(i * 3 + c));
            using var read = RoundTrip(serializer, keys);
            AssertSame(keys, read, 3);
            for (int c = 0; c < 2; c++)
            {
                Assert.Equal(keys._data.Columns[c].Type, read._data.Columns[c].Type);
                Assert.Equal(((Column)keys._data.Columns[c]).NullCounter, ((Column)read._data.Columns[c]).NullCounter);
            }
            Assert.True(read._data.Columns[0].GetValueAt(0, default).IsNull);
            Assert.False(read._data.Columns[0].GetValueAt(1, default).IsNull);
        }
    }
}
