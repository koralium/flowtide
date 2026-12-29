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

using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// The key serializer of a tree that may use a mode.
    /// Told a mode with a layout, internal pages keep lengths.
    /// </summary>
    public class ColumnSeparatorStoreSerializer : ColumnStoreSerializer, IBPlusTreeInternalKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
    {
        // Null: internal pages hold plain keys
        private ColumnSeparatorLayout? _separatorLayout;

        public ColumnSeparatorStoreSerializer(int columnCount, IMemoryAllocator memoryAllocator)
            : base(columnCount, memoryAllocator)
        {
        }

        internal ColumnSeparatorStoreSerializer(int columnCount, IMemoryAllocator memoryAllocator, bool padForMutation)
            : base(columnCount, memoryAllocator, padForMutation)
        {
        }

        // Told at every open; kept across InitializeAsync
        public void UseSeparators(SeparatorMode mode, IBPlusTreeSeparatorComparer<ColumnRowReference, ColumnKeyStorageContainer>? comparer)
        {
            var layout = mode != SeparatorMode.FullKeys && comparer is IColumnSeparatorLayoutSource source
                ? source.SeparatorLayout
                : null;
            Volatile.Write(ref _separatorLayout, layout);
        }

        // With a layout the lengths are stored: type 4
        public byte InternalPageType => Volatile.Read(ref _separatorLayout) != null ? (byte)4 : (byte)3;

        public ColumnKeyStorageContainer CreateEmptyInternal()
        {
            var layout = Volatile.Read(ref _separatorLayout);
            return layout != null ? new ColumnSeparatorKeyContainer(columnCount, layout, memoryAllocator) : CreateEmpty();
        }

        public ColumnKeyStorageContainer DeserializeInternal(ref SequenceReader<byte> reader, byte pageType)
        {
            var layout = Volatile.Read(ref _separatorLayout);
            if (pageType == 4)
            {
                if (layout == null)
                {
                    throw new InvalidOperationException("A page with separator lengths needs a tree with a separator layout.");
                }
                return ReadWithLengths(ref reader, layout);
            }
            if (pageType != 3)
            {
                throw new InvalidOperationException($"An internal page of type {pageType} is not known.");
            }
            if (layout == null)
            {
                return Deserialize(ref reader);
            }
            // A page of full keys: every length is full
            var batchResult = ReadBatch(ref reader);
            try
            {
                CheckColumns(batchResult.EventBatch, columnCount, batchResult.Count);
                return new ColumnSeparatorKeyContainer(columnCount, batchResult.EventBatch, batchResult.Count, layout, memoryAllocator);
            }
            catch
            {
                batchResult.EventBatch.Dispose();
                throw;
            }
        }

        public void SerializeInternal(in IBufferWriter<byte> writer, in ColumnKeyStorageContainer values, byte pageType)
        {
            var lengths = values.SeparatorLengths;
            if (pageType == 4)
            {
                var layout = Volatile.Read(ref _separatorLayout);
                if (layout == null)
                {
                    throw new InvalidOperationException("A page with separator lengths needs a tree with a separator layout.");
                }
                WriteWithLengths(writer, values, layout, lengths);
                return;
            }
            if (lengths != null && lengths.ShortenedCount > 0)
            {
                // Its omitted cells would be read back as values
                throw new NotSupportedException("A shortened separator cannot be written as a page of full keys.");
            }
            Serialize(in writer, in values);
        }

        // The batch reader narrows sizes: one out of range is refused
        private EventBatchDeserializeResult ReadBatch(ref SequenceReader<byte> reader)
        {
            try
            {
                return _batchSerializer.Deserialize(ref reader, memoryAllocator, _padForMutation);
            }
            catch (OverflowException e)
            {
                throw new InvalidOperationException("The page's columns have a size no page can hold.", e);
            }
        }

        // Every column holds a cell per separator
        private static void CheckColumns(EventBatchData read, int expectedColumns, int count)
        {
            if (read.Columns.Count != expectedColumns)
            {
                throw new InvalidOperationException($"The page stores {read.Columns.Count} columns; its tree calls for {expectedColumns}.");
            }
            for (int c = 0; c < expectedColumns; c++)
            {
                if (read.Columns[c].Count != count)
                {
                    throw new InvalidOperationException($"A column of the page holds {read.Columns[c].Count} cells for {count} separators.");
                }
            }
        }

        // Stored when a separator holds its value
        private static bool IsActive(ColumnSeparatorLayout layout, int column, int count, int fullCount, int maxLength)
        {
            return count == 0 || fullCount > 0 || layout.FirstPosition[column] < maxLength;
        }

        // What the raw lengths say about the page
        private static void Summarize(ReadOnlySpan<byte> raws, ColumnSeparatorLayout layout, out int fullCount, out int maxLength)
        {
            int rawLimit = Math.Min(layout.PositionCount, ColumnSeparatorLengths.MaxRawLength + 1);
            fullCount = 0;
            maxLength = 0;
            for (int i = 0; i < raws.Length; i++)
            {
                if (raws[i] >= rawLimit)
                {
                    throw new InvalidOperationException($"The page holds a separator of {raws[i]} positions; the key has {layout.PositionCount}.");
                }
                if (raws[i] == 0)
                {
                    fullCount++;
                    maxLength = layout.PositionCount;
                }
                else if (raws[i] > maxLength)
                {
                    maxLength = raws[i];
                }
            }
        }

        // The count, a length per separator, the stored columns
        private void WriteWithLengths(IBufferWriter<byte> writer, ColumnKeyStorageContainer values, ColumnSeparatorLayout layout, ColumnSeparatorLengths? lengths)
        {
            int count = values.Count;
            if (lengths != null && lengths.Count != count)
            {
                throw new InvalidOperationException("The page's lengths and separators are out of step.");
            }
            var all = values._data.GetColumns_Unsafe();
            if (all.Length != columnCount || layout.PhysicalColumnCount != columnCount)
            {
                throw new InvalidOperationException("The page's columns are not the layout's.");
            }
            // Decided before a byte is written, from the bytes to write
            int fullCount;
            int maxLength;
            Span<byte> raws = count <= 1024 ? stackalloc byte[count] : new byte[count];
            if (lengths != null)
            {
                lengths.CopyTo(raws);
            }
            else
            {
                raws.Clear();
            }
            Summarize(raws, layout, out fullCount, out maxLength);

            var header = writer.GetSpan(4 + count);
            System.Buffers.Binary.BinaryPrimitives.WriteInt32LittleEndian(header, count);
            raws.CopyTo(header.Slice(4));
            writer.Advance(4 + count);

            int active = 0;
            for (int c = 0; c < columnCount; c++)
            {
                if (IsActive(layout, c, count, fullCount, maxLength))
                {
                    active++;
                }
            }
            if (active == columnCount)
            {
                _batchSerializer.Serialize(writer, new ReadOnlySpan<IColumn>(all), count);
                return;
            }
            // A rented view of the stored columns; it owns none
            var stored = ArrayPool<IColumn>.Shared.Rent(active);
            try
            {
                int next = 0;
                for (int c = 0; c < columnCount; c++)
                {
                    if (IsActive(layout, c, count, fullCount, maxLength))
                    {
                        stored[next++] = all[c];
                    }
                }
                _batchSerializer.Serialize(writer, new ReadOnlySpan<IColumn>(stored, 0, active), count);
            }
            finally
            {
                ArrayPool<IColumn>.Shared.Return(stored, clearArray: true);
            }
        }

        private ColumnKeyStorageContainer ReadWithLengths(ref SequenceReader<byte> reader, ColumnSeparatorLayout layout)
        {
            if (layout.PhysicalColumnCount != columnCount)
            {
                throw new InvalidOperationException("The layout's columns are not the tree's.");
            }
            if (!reader.TryReadLittleEndian(out int count) || count < 0 || count > reader.Remaining)
            {
                throw new InvalidOperationException("The page does not hold the separator lengths it counts.");
            }
            // The lengths of a page fit the stack
            Span<byte> raws = count <= 1024 ? stackalloc byte[count] : new byte[count];
            if (!reader.TryCopyTo(raws))
            {
                throw new InvalidOperationException("The page ends inside its separator lengths.");
            }
            reader.Advance(count);
            Summarize(raws, layout, out int fullCount, out int maxLength);
            int active = 0;
            for (int c = 0; c < columnCount; c++)
            {
                if (IsActive(layout, c, count, fullCount, maxLength))
                {
                    active++;
                }
            }

            var batchResult = ReadBatch(ref reader);
            var read = batchResult.EventBatch;
            IColumn[]? columns = null;
            try
            {
                if (batchResult.Count != count)
                {
                    throw new InvalidOperationException($"The page stores columns of {batchResult.Count} separators; it counts {count}.");
                }
                CheckColumns(read, active, count);
                if (active == columnCount)
                {
                    // Every column is stored: the batch read is the page
                    return new ColumnSeparatorKeyContainer(columnCount, read, count, layout, memoryAllocator, raws);
                }
                columns = new IColumn[columnCount];
                int next = 0;
                for (int c = 0; c < columnCount; c++)
                {
                    if (IsActive(layout, c, count, fullCount, maxLength))
                    {
                        columns[c] = read.Columns[next++];
                    }
                    else
                    {
                        // Not stored: every cell was a placeholder
                        var empty = Column.Create(memoryAllocator);
                        columns[c] = empty;
                        empty.InsertNullRange(0, count);
                    }
                }
                return new ColumnSeparatorKeyContainer(columnCount, new EventBatchData(columns), count, layout, memoryAllocator, raws);
            }
            catch
            {
                // The columns read, and any made here, are given back
                read.Dispose();
                if (columns != null)
                {
                    for (int c = 0; c < columnCount; c++)
                    {
                        if (columns[c] != null && !IsActive(layout, c, count, fullCount, maxLength))
                        {
                            columns[c].Dispose();
                        }
                    }
                }
                throw;
            }
        }
    }
}
