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
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A page's keys as stored: lengths, then held columns
    public class ColumnSeparatorPageTests
    {
        // Three columns, compared in the order 1, 0, 2
        private static ColumnSeparatorStoreSerializer Serializer(out ColumnSeparatorLayout layout)
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 3);
            layout = comparer.SeparatorLayout;
            var serializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            return serializer;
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

        // Rows (i * 10, i, "text i"); length 3 is full
        private static ColumnSeparatorKeyContainer Keys(ColumnSeparatorStoreSerializer serializer, params int[] lengths)
        {
            var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            for (int i = 0; i < lengths.Length; i++)
            {
                using var row = Row(new Int64Value(i * 10), new Int64Value(i), new StringValue($"text {i}"));
                keys.InsertShortened(i, Key(row), lengths[i]);
            }
            return keys;
        }

        private static byte[] Write(ColumnSeparatorStoreSerializer serializer, ColumnKeyStorageContainer keys)
        {
            var writer = new ArrayBufferWriter<byte>();
            serializer.SerializeInternal(writer, keys, serializer.InternalPageType);
            return writer.WrittenSpan.ToArray();
        }

        private static ColumnSeparatorKeyContainer Read(ColumnSeparatorStoreSerializer serializer, byte[] bytes, byte pageType = 4)
        {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
            var keys = serializer.DeserializeInternal(ref reader, pageType);
            Assert.Equal(0, reader.Remaining);
            return (ColumnSeparatorKeyContainer)keys;
        }

        private static void AssertSame(ColumnSeparatorKeyContainer expected, ColumnSeparatorKeyContainer actual)
        {
            Assert.Equal(expected.Count, actual.Count);
            var lengths = actual.SeparatorLengths!;
            Assert.Equal(expected.Count, lengths.Count);
            for (int i = 0; i < expected.Count; i++)
            {
                Assert.Equal(expected.SeparatorLengths!.GetRaw(i), lengths.GetRaw(i));
                for (int c = 0; c < 3; c++)
                {
                    Assert.Equal(expected.IsOmitted(c, i), actual.IsOmitted(c, i));
                    if (!expected.IsOmitted(c, i))
                    {
                        var a = expected._data.Columns[c].GetValueAt(i, default);
                        var b = actual._data.Columns[c].GetValueAt(i, default);
                        Assert.Equal(0, FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(a, b));
                    }
                }
            }
            Assert.Equal(expected.SeparatorLengths!.MaxLength, lengths.MaxLength);
            Assert.Equal(expected.SeparatorLengths.LengthMask, lengths.LengthMask);
            for (int c = 0; c < 3; c++)
            {
                Assert.Equal(actual.Count, actual._data.Columns[c].Count);
            }
        }

        [Theory]
        [InlineData(new int[] { 3, 3, 3 })]
        [InlineData(new int[] { 1, 2, 1, 2 })]
        [InlineData(new int[] { 1, 1, 1 })]
        [InlineData(new int[] { 3, 1, 2, 3, 1 })]
        [InlineData(new int[] { })]
        public void APageOfSeparatorsIsReadBackWithItsLengths(int[] lengths)
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, lengths);
            var bytes = Write(serializer, keys);
            using var read = Read(serializer, bytes);
            AssertSame(keys, read);

            // And written again from what was read
            using var again = Read(serializer, Write(serializer, read));
            AssertSame(keys, again);
        }

        // Only the first position is held and stored
        [Fact]
        public void AColumnNoSeparatorHoldsIsNotStored()
        {
            var serializer = Serializer(out _);
            using var shortened = Keys(serializer, 1, 1, 1, 1);
            using var full = Keys(serializer, 3, 3, 3, 3);
            var small = Write(serializer, shortened);
            var large = Write(serializer, full);
            Assert.True(small.Length < large.Length, $"{small.Length} {large.Length}");

            using var read = Read(serializer, small);
            Assert.Equal(ArrowTypeId.Int64, read._data.Columns[1].Type);
            Assert.Equal(ArrowTypeId.Null, read._data.Columns[0].Type);
            Assert.Equal(ArrowTypeId.Null, read._data.Columns[2].Type);

            // The page keeps working: a full key types the other columns
            using var row = Row(new Int64Value(7), new Int64Value(8), new StringValue("x"));
            read.Add(Key(row));
            Assert.Equal(ArrowTypeId.Int64, read._data.Columns[0].Type);
            Assert.Equal(0, ((Column)read._data.Columns[0]).NullCounter);
            using var after = Read(serializer, Write(serializer, read));
            AssertSame(read, after);
        }

        [Fact]
        public void APageOfFullKeysInTheOlderFormatGetsFullLengths()
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, 3, 3, 3);
            var writer = new ArrayBufferWriter<byte>();
            serializer.Serialize(writer, keys);
            using var read = Read(serializer, writer.WrittenSpan.ToArray(), pageType: 3);
            AssertSame(keys, read);
            Assert.Equal(0, read.SeparatorLengths!.ShortenedCount);
        }

        [Fact]
        public void APageWithLengthsNeedsALayout()
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, 1, 3);
            var bytes = Write(serializer, keys);

            var plain = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance);
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
                plain.DeserializeInternal(ref reader, 4);
            });
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
                serializer.DeserializeInternal(ref reader, 5);
            });
            // Without a layout a shortened separator is not written at all
            Assert.Throws<NotSupportedException>(() => plain.SerializeInternal(new ArrayBufferWriter<byte>(), keys, plain.InternalPageType));
        }

        [Fact]
        public void APageCutShortIsRefused()
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, 1, 2, 3, 1);
            var bytes = Write(serializer, keys);
            // The last padding byte is checked by the page, not here
            foreach (var cut in new[] { 0, 2, 4, 6, 8, 20, bytes.Length / 2, bytes.Length * 3 / 4 })
            {
                var part = bytes.AsSpan(0, cut).ToArray();
                bool refused = false;
                try
                {
                    var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(part));
                    serializer.DeserializeInternal(ref reader, 4).Dispose();
                }
                catch (Exception)
                {
                    refused = true;
                }
                Assert.True(refused, $"cut at {cut} of {bytes.Length}");
            }
        }

        [Fact]
        public void ALengthTheKeyCannotHaveIsRefused()
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, 1, 2, 3);
            var bytes = Write(serializer, keys);
            // The first raw length follows the count
            foreach (byte bad in new byte[] { 3, 4, 200 })
            {
                var changed = (byte[])bytes.Clone();
                changed[4] = bad;
                Assert.Throws<InvalidOperationException>(() =>
                {
                    var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(changed));
                    serializer.DeserializeInternal(ref reader, 4).Dispose();
                });
            }
            // A count that the page does not hold
            var counted = (byte[])bytes.Clone();
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(counted, -1);
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(counted));
                serializer.DeserializeInternal(ref reader, 4).Dispose();
            });
        }

        // Fewer stored columns than the lengths call for
        [Fact]
        public void LengthsThatDisagreeWithTheStoredColumnsAreRefused()
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, 1, 1, 1);
            var bytes = Write(serializer, keys);
            var changed = (byte[])bytes.Clone();
            // A length of two calls for another stored column
            changed[5] = 2;
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(changed));
                serializer.DeserializeInternal(ref reader, 4).Dispose();
            });
        }

        // A column whose nulls were rewritten is read back
        [Fact]
        public void APageWhosePlaceholdersWereRewrittenIsReadBack()
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, 1, 1);
            Assert.Equal(ArrowTypeId.Null, keys._data.Columns[0].Type);
            using var row = Row(new Int64Value(70), new Int64Value(8), new StringValue("x"));
            keys.Add(Key(row));
            Assert.Equal(0, ((Column)keys._data.Columns[0]).NullCounter);
            using var read = Read(serializer, Write(serializer, keys));
            AssertSame(keys, read);
            Assert.Equal(0, ((Column)read._data.Columns[0]).NullCounter);
        }

        [Fact]
        public void AColumnWhoseRowCountDisagreesWithTheBatchCountIsRefused()
        {
            var serializer = Serializer(out _);
            // One active column (column 1, Int64) with 3 separators
            using var keys = Keys(serializer, 1, 1, 1);
            var bytes = Write(serializer, keys);

            // Set the column's row count in the batch to 0
            // while leaving RecordBatch.Length == 3 intact.
            // Schema message starts at offset 4 + 3 = 7.
            int pos = 7;
            int schemaLen = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(pos + 4));
            int rbStart = pos + 8 + schemaLen;
            int rbLen = System.Buffers.Binary.BinaryPrimitives.ReadInt32LittleEndian(bytes.AsSpan(rbStart + 4));
            var rbHeader = bytes.AsSpan(rbStart + 8, rbLen);

            // The field node is two int64: 3 and 0
            int patched = 0;
            for (int i = 0; i <= rbHeader.Length - 16; i += 4)
            {
                if (System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(rbHeader.Slice(i, 8)) == 3 &&
                    System.Buffers.Binary.BinaryPrimitives.ReadInt64LittleEndian(rbHeader.Slice(i + 8, 8)) == 0)
                {
                    // Not the batch length: the field node after it
                    // The field node is 16 bytes
                    System.Buffers.Binary.BinaryPrimitives.WriteInt64LittleEndian(rbHeader.Slice(i, 8), 0);
                    patched++;
                    break;
                }
            }
            Assert.Equal(1, patched);

            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(bytes));
                serializer.DeserializeInternal(ref reader, 4).Dispose();
            });
        }

        // A typed column of placeholders comes back untyped
        [Fact]
        public void ATypedColumnOfPlaceholdersIsReadBackUntypedAndTypedAgain()
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, 3, 1, 1);
            keys.RemoveAt(0);
            Assert.Equal(ArrowTypeId.Int64, keys._data.Columns[0].Type);
            using var read = Read(serializer, Write(serializer, keys));
            AssertSame(keys, read);
            Assert.Equal(ArrowTypeId.Null, read._data.Columns[0].Type);
            Assert.Equal(ArrowTypeId.Null, read._data.Columns[2].Type);

            using var full = Row(new Int64Value(70), new Int64Value(8), new StringValue("x"));
            using var two = Row(new Int64Value(80), new Int64Value(9), new StringValue("y"));
            foreach (var page in new[] { keys, read })
            {
                page.Add(Key(full));
                page.InsertShortened(0, Key(two), 2);
                page.RemoveAt(1);
            }
            AssertSame(keys, read);
            for (int c = 0; c < 3; c++)
            {
                Assert.Equal(keys._data.Columns[c].Type, read._data.Columns[c].Type);
                Assert.Equal(0, ((Column)read._data.Columns[c]).NullCounter);
            }
            using var again = Read(serializer, Write(serializer, read));
            AssertSame(read, again);
        }

        // Separators move between a read page and a typed page
        [Fact]
        public void SeparatorsMoveBetweenAReadPageAndATypedPage()
        {
            var serializer = Serializer(out _);
            using var keys = Keys(serializer, 3, 1, 2, 1);
            keys.RemoveAt(0);
            using var read = Read(serializer, Write(serializer, keys));
            Assert.Equal(ArrowTypeId.Null, read._data.Columns[2].Type);

            using var fromMemory = Keys(serializer, 3, 1);
            using var fromRead = Keys(serializer, 3, 1);
            fromMemory.AddSeparatorRangeFrom(keys, 0, keys.Count);
            fromRead.AddSeparatorRangeFrom(read, 0, read.Count);
            AssertSame(fromMemory, fromRead);
            Assert.Equal(0, ((Column)fromRead._data.Columns[2]).NullCounter);

            keys.InsertSeparatorFrom(1, fromMemory, 0);
            read.InsertSeparatorFrom(1, fromRead, 0);
            AssertSame(keys, read);
            using var again = Read(serializer, Write(serializer, read));
            AssertSame(read, again);
        }

        // A leaf's bytes do not depend on the mode
        [Fact]
        public void ALeafPageIsWrittenAsBefore()
        {
            var moded = Serializer(out _);
            var plain = new ColumnStoreSerializer(3, GlobalMemoryManager.Instance);
            byte[] WriteLeaf(FlowtideDotNet.Storage.Tree.IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer> keySerializer)
            {
                var pages = new FlowtideDotNet.Storage.Tree.Internal.BPlusTreeSerializer<ColumnRowReference, long, ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>>(
                    keySerializer, new FlowtideDotNet.Storage.Serializers.PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance), GlobalMemoryManager.Instance);
                var keys = keySerializer.CreateEmpty();
                var values = new FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>(GlobalMemoryManager.Instance);
                for (int i = 0; i < 5; i++)
                {
                    using var row = Row(new Int64Value(i * 10), new Int64Value(i), new StringValue($"text {i}"));
                    keys.Add(Key(row));
                    values.Insert(i, i);
                }
                using var leaf = new FlowtideDotNet.Storage.Tree.Internal.LeafNode<ColumnRowReference, long, ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>>(5, keys, values);
                var writer = new ArrayBufferWriter<byte>();
                FlowtideDotNet.Storage.Tree.Internal.IBPlusTreeNode node = leaf;
                pages.Serialize(writer, in node);
                return writer.WrittenSpan.ToArray();
            }
            var expected = WriteLeaf(plain);
            Assert.Equal(2, expected[0]);
            Assert.Equal(expected, WriteLeaf(moded));
        }
    }
}
