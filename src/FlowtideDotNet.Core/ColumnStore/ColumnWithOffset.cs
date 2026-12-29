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

using Apache.Arrow;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Hash;
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Core.ColumnStore.Serialization.Serializer;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.Utils;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Expressions;
using System.Diagnostics;
using System.IO.Hashing;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text.Json;

namespace FlowtideDotNet.Core.ColumnStore
{
    internal sealed class ColumnWithOffset : IColumn
    {
        private readonly IColumn innerColumn;
        private readonly PrimitiveList<int> offsets;
        // 0 = unknown, 1 = false, 2 = true (single atomic byte prevents torn reads across operators).
        private byte _containsNull;

        public const int NullValueIndex = -1;

        /// <summary>
        /// 
        /// </summary>
        /// <param name="innerColumn"></param>
        /// <param name="offsets"></param>
        /// <param name="includeNullValueAtEnd">Adds an extra index at the end which always gives out null, useful
        /// when doing left joins or similar to easily add null without needing to modify the inner data columns.
        /// Since these can be used by different operators, all data would need to be copied.</param>
        public ColumnWithOffset(IColumn innerColumn, PrimitiveList<int> offsets)
        {
            this.innerColumn = innerColumn;
            this.offsets = offsets;
        }

        public int Count => offsets.Count;

        public ArrowTypeId Type => innerColumn.Type;

        IDataColumn IColumn.DataColumn => innerColumn.DataColumn;

        StructHeader? IColumn.StructHeader => innerColumn.StructHeader;

        public PrimitiveList<int> Offsets => offsets;

        public IColumn InnerColumn => innerColumn;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal bool HasNullOffsets_ReadOnly()
        {
            byte cached = Volatile.Read(ref _containsNull);
            if (cached != 0)
            {
                return cached == 2;
            }
            bool hasNull = offsets.Span.ContainsAnyExceptInRange(0, int.MaxValue);
            Volatile.Write(ref _containsNull, (byte)(hasNull ? 2 : 1));
            return hasNull;
        }

        public void Add<T>(in T value) where T : IDataValue
        {
            throw new NotSupportedException("Column with offset does not support add.");
        }

        public int CompareTo<T>(in int index, in T dataValue, in ReferenceSegment? child) where T : IDataValue
        {
            var offset = offsets[index];
            if (offset == NullValueIndex)
            {
                return ArrowTypeId.Null - dataValue.Type;
            }
            return innerColumn.CompareTo(offset, dataValue, child);
        }

        public int CompareTo(in IColumn otherColumn, in int thisIndex, in int otherIndex)
        {
            var offset = offsets[thisIndex];
            if (offset == NullValueIndex)
            {
                return ArrowTypeId.Null - otherColumn.GetTypeAt(otherIndex, default);
            }
            return innerColumn.CompareTo(otherColumn, offset, otherIndex);
        }

        public void Dispose()
        {
            innerColumn.Dispose();
        }

        public int GetByteSize()
        {
            return innerColumn.GetByteSize();
        }

        public int GetByteSize(int start, int end)
        {
            int size = 0;
            for (int i = start; i <= end; i++)
            {
                var offset = offsets[i];
                if (offset == NullValueIndex)
                {
                    size += 0;
                }
                else
                {
                    size += innerColumn.GetByteSize(offset, offset);
                }
            }
            return size;
        }

        // A null's element in a typed column that holds no row yet
        private static int EmptyFixedWidthRowSize(IColumn column)
        {
            switch (column.Type)
            {
                case ArrowTypeId.Double:
                    return sizeof(double);
                case ArrowTypeId.RowRef:
                    return sizeof(ulong);
                case ArrowTypeId.Decimal128:
                    return sizeof(decimal);
                case ArrowTypeId.Timestamp:
                    return Unsafe.SizeOf<FlowtideDotNet.Core.ColumnStore.DataValues.TimestampTzValue>();
                case ArrowTypeId.Int64:
                    // An emptied column keeps its width
                    return column.DataColumn is FlowtideDotNet.Core.ColumnStore.DataColumns.IntegerColumn integers ? Math.Max(1, integers.BitWidth / 8) : 1;
                default:
                    return 0;
            }
        }

        internal static bool IsFixedWidthType(ArrowTypeId type) =>
            type == ArrowTypeId.Null ||
            type == ArrowTypeId.Boolean ||
            type == ArrowTypeId.Int64 ||
            type == ArrowTypeId.Double ||
            type == ArrowTypeId.Decimal128 ||
            type == ArrowTypeId.Timestamp ||
            type == ArrowTypeId.RowRef;

        /// <summary>
        /// Computes exact or conservative selected-row bytes in O(1) for fixed-width inners and batched runs for variable-width inners.
        /// </summary>
        internal long GetSelectedByteSize(int count, long innerBytes)
        {
            if (count <= 0)
            {
                return 0;
            }
            var inner = innerColumn;
            var type = inner.Type;
            if (type == ArrowTypeId.Null)
            {
                return 0;
            }
            if (IsFixedWidthType(type))
            {
                long bitmapBytes = ((count + 31L) / 32) * 4;
                if (type == ArrowTypeId.Boolean)
                {
                    // BoolColumn data and validity are both packed bitmaps
                    return bitmapBytes * 2;
                }
                int innerCount = inner.Count;
                long dataBytes = innerCount > 0 ? (innerBytes * count + innerCount - 1) / innerCount : 0;
                return dataBytes + bitmapBytes;
            }

            long size = 0;
            int nullCount = 0;
            int runStart = -1;
            int runEnd = -1;
            int lastSingleOffset = -2;
            int lastSingleSize = 0;
            var span = offsets.Span;
            int len = Math.Min(count, span.Length);
            for (int i = 0; i < len; i++)
            {
                int offset = span[i];
                if (offset == NullValueIndex)
                {
                    if (runStart >= 0)
                    {
                        size += MeasureRange(inner, runStart, runEnd, ref lastSingleOffset, ref lastSingleSize);
                        runStart = -1;
                    }
                    nullCount++;
                }
                else if (runStart < 0)
                {
                    runStart = offset;
                    runEnd = offset;
                }
                else if (offset == runEnd + 1)
                {
                    runEnd = offset;
                }
                else
                {
                    size += MeasureRange(inner, runStart, runEnd, ref lastSingleOffset, ref lastSingleSize);
                    runStart = offset;
                    runEnd = offset;
                }
            }
            if (runStart >= 0)
            {
                size += MeasureRange(inner, runStart, runEnd, ref lastSingleOffset, ref lastSingleSize);
            }
            if (nullCount > 0)
            {
                size += GetNullRowsByteSize(inner, nullCount);
            }
            size += GetValidityBitmapBytes(inner, len);
            return size;
        }

        private static long MeasureRange(IColumn inner, int start, int end, ref int lastSingleOffset, ref int lastSingleSize)
        {
            if (start == end)
            {
                if (start != lastSingleOffset)
                {
                    lastSingleOffset = start;
                    lastSingleSize = inner.GetByteSize(start, start);
                }
                return lastSingleSize;
            }
            return inner.GetByteSize(start, end);
        }

        private static long GetNullRowsByteSize(IColumn column, int nullCount)
        {
            var type = column.Type;
            if (type == ArrowTypeId.Null)
            {
                return 0;
            }
            if (IsFixedWidthType(type))
            {
                if (type == ArrowTypeId.Boolean)
                {
                    // Boolean data and validity bitmaps are charged together in GetValidityBitmapBytes
                    return 0;
                }
                int c = column.Count;
                return c > 0 ? ((long)column.GetByteSize() * nullCount + c - 1) / c : 0;
            }
            if (type == ArrowTypeId.Struct && column.DataColumn is DataColumns.StructColumn structCol)
            {
                long total = 0;
                var children = structCol._columns;
                for (int i = 0; i < children.Length; i++)
                {
                    total += GetNullRowsByteSize(children[i], nullCount);
                }
                return total;
            }
            // String, Binary, List, Map, Union each store a 4-byte offset slot per null row in a mixed column
            return (long)nullCount * sizeof(int);
        }

        private static long GetValidityBitmapBytes(IColumn column, int rowCount)
        {
            var type = column.Type;
            if (type == ArrowTypeId.Null)
            {
                return 0;
            }
            long total = ((rowCount + 31L) / 32) * 4;
            if (type == ArrowTypeId.Boolean)
            {
                // BoolColumn data and validity are both packed bitmaps
                total *= 2;
            }
            else if (type == ArrowTypeId.Struct && column.DataColumn is DataColumns.StructColumn structCol)
            {
                var children = structCol._columns;
                for (int i = 0; i < children.Length; i++)
                {
                    total += GetValidityBitmapBytes(children[i], rowCount);
                }
            }
            return total;
        }

        public void GetPrefixSumByteSizes(ReadOnlySpan<int> indices, Span<int> sizes)
        {
            if (innerColumn.Type == ArrowTypeId.Null)
            {
                // Nothing is stored, and an always null column has no count
                return;
            }
            int length = indices.Length;
            ref int indicesHead = ref MemoryMarshal.GetReference(indices);
            ref int sizesHead = ref MemoryMarshal.GetReference(sizes);

            int sum = 0;

            int lastOffset = -2;
            int lastSize = 0;
            // One row's size has no bits, they are added by row
            int bitmaps = (int)(GetValidityBitmapBytes(innerColumn, 1) / sizeof(int));
            // A null takes a whole element where elements are fixed
            int nullRowSize = IsFixedWidthType(innerColumn.Type)
                ? (innerColumn.Count > 0 ? innerColumn.GetByteSize(0, 0) : EmptyFixedWidthRowSize(innerColumn))
                : (int)GetNullRowsByteSize(innerColumn, 1);

            for (int i = 0; i < length; i++)
            {
                int idx = Unsafe.Add(ref indicesHead, i);
                int offset = offsets.Get(idx);

                if (offset == NullValueIndex)
                {
                    sum += nullRowSize;
                }
                else if (offset == lastOffset)
                {
                    sum += lastSize;
                }
                else
                {
                    lastSize = innerColumn.GetByteSize(offset, offset);
                    lastOffset = offset;
                    sum += lastSize;
                }

                Unsafe.Add(ref sizesHead, i) += sum + (((i + 8) >> 3) * bitmaps);
            }
        }

        public ArrowTypeId GetTypeAt(in int index, in ReferenceSegment? child)
        {
            var offset = offsets[index];
            if (offset == NullValueIndex)
            {
                return ArrowTypeId.Null;
            }
            return innerColumn.GetTypeAt(offset, child);
        }

        public IDataValue GetValueAt(in int index, in ReferenceSegment? child)
        {
            var offset = offsets.Get(index);
            if (offset == NullValueIndex)
            {
                return NullValue.Instance;
            }
            return innerColumn.GetValueAt(offset, child); 
        }

        public void GetValueAt(in int index, in DataValueContainer dataValueContainer, in ReferenceSegment? child)
        {
            var offset = offsets.Get(index);
            if (offset == NullValueIndex)
            {
                dataValueContainer._type = ArrowTypeId.Null;
                return;
            }
            innerColumn.GetValueAt(offset, dataValueContainer, child);
        }

        // Hashes the rows behind the offsets, no value is made
        internal void AddToIdentityHash(int start, Span<ulong> hashes)
        {
            for (int i = 0; i < hashes.Length; i++)
            {
                hashes[i] = AddToIdentityHash(start + i, hashes[i]);
            }
        }

        internal ulong AddToIdentityHash(int index, ulong hash)
        {
            var offset = offsets.Get(index);
            if (offset == NullValueIndex)
            {
                return RowIdentityHash.AddNull(hash);
            }
            return RowIdentityHash.AddRow(innerColumn, offset, hash);
        }

        public void InsertAt<T>(in int index, in T value) where T : IDataValue
        {
            throw new NotSupportedException("Column with offset does not support InsertAt.");
        }

        public void InsertRangeFrom(int index, IColumn otherColumn, int start, int count)
        {
            throw new NotSupportedException("Column with offset does not support InsertRangeFrom.");
        }

        public void RemoveAt(in int index)
        {
            throw new NotSupportedException("Column with offset does not support RemoveAt.");
        }

        public void RemoveRange(in int index, in int count)
        {
            throw new NotSupportedException("Column with offset does not support RemoveRange.");
        }

        public void Rent(int count)
        {
            offsets.Rent(count);
            innerColumn.Rent(count);
        }

        public void Return()
        {
            offsets.Return();
            innerColumn.Return();
        }

        public (int, int) SearchBoundries<T>(in T value, in int start, in int end, in ReferenceSegment? child, bool desc = false) where T : IDataValue
        {
            throw new NotSupportedException("Column with offset does not SearchBoundries.");
        }

        public (IArrowArray, Apache.Arrow.Types.IArrowType) ToArrowArray()
        {
            throw new NotImplementedException();
        }

        public void UpdateAt<T>(in int index, in T value) where T : IDataValue
        {
            throw new NotSupportedException("Column with offset does not support UpdateAt.");
        }

        public void WriteToJson(ref readonly Utf8JsonWriter writer, in int index)
        {
            var offset = offsets[index];

            if (offset == NullValueIndex)
            {
                writer.WriteNullValue();
            }
            else
            {
                innerColumn.WriteToJson(in writer, offset);
            }
        }

        public Column Copy(IMemoryAllocator memoryAllocator)
        {
            throw new NotSupportedException();
        }

        public void AddToHash(in int index, ReferenceSegment? child, NonCryptographicHashAlgorithm hashAlgorithm)
        {
            var offset = offsets[index];
            if (offset == NullValueIndex)
            {
                hashAlgorithm.Append(ByteArrayUtils.nullBytes);
                return;
            }
            innerColumn.AddToHash(offset, child, hashAlgorithm);
        }

        public void AppendToXxHash32(ReadOnlySpan<int> indices, ReferenceSegment? child, Span<Xxh32RowState> states, Span<int> scratch)
        {
            Debug.Assert(innerColumn is not ColumnWithOffset, "ColumnWithOffset should not be nested, use CreateFlattened to flatten the offsets into a single layer.");
            for (int i = 0; i < indices.Length; i++)
            {
                var index = indices[i];
                var offset = offsets[index];
                if (offset == NullValueIndex)
                {
                    XxHash32Implementation.Append(ByteArrayUtils.nullBytes, ref states[i]);
                    scratch[i] = -1;
                }
                else
                {
                    scratch[i] = offset;
                }
            }
            innerColumn.AppendToXxHash32(scratch, child, states, scratch);
        }

        public void AppendXxHash32Single(int index, ReferenceSegment? child, ref Xxh32RowState state)
        {
            var offset = offsets[index];
            if (offset == NullValueIndex)
            {
                XxHash32Implementation.AppendByte(0, ref state);
                return;
            }
            innerColumn.AppendXxHash32Single(offset, child, ref state);
        }

        public void ToXxHash32(ReadOnlySpan<int> indices, ReferenceSegment? child, Span<uint> destination, Span<int> scratch)
        {
            Debug.Assert(innerColumn is not ColumnWithOffset, "ColumnWithOffset should not be nested, use CreateFlattened to flatten the offsets into a single layer.");
            for (int i = 0; i < indices.Length; i++)
            {
                var index = indices[i];
                var offset = offsets[index];
                if (offset == NullValueIndex)
                {
                    destination[i] = XxHash32Implementation.HashNullByte();
                    scratch[i] = -1;
                }
                else
                {
                    scratch[i] = offset;
                }
            }
            innerColumn.ToXxHash32(scratch, child, destination, scratch);
        }

        int IColumn.CreateSchemaField(ref ArrowSerializer arrowSerializer, int emptyStringPointer, Span<int> pointerStack)
        {
            throw new NotImplementedException();
        }

        public SerializationEstimation GetSerializationEstimate()
        {
            throw new NotSupportedException();
        }

        void IColumn.AddFieldNodes(ref ArrowSerializer arrowSerializer)
        {
            throw new NotSupportedException();
        }

        void IColumn.AddBuffers(ref ArrowSerializer arrowSerializer)
        {
            throw new NotSupportedException();
        }

        void IColumn.WriteDataToBuffer(ref ArrowDataWriter dataWriter)
        {
            throw new NotSupportedException();
        }

        public static ColumnWithOffset CreateFlattened(
            IColumn column, 
            PrimitiveList<int> offsets,
            IMemoryAllocator memoryAllocator,
            out bool usedOffset)
        {
            if (column is ColumnWithOffset columnWithOffset)
            {
                PrimitiveList<int> newOffsets = new PrimitiveList<int>(memoryAllocator);
                var otherOffsets = columnWithOffset.offsets;
                for (int i = 0; i < offsets.Count; i++)
                {
                    var offset = offsets.Get(i);
                    if (offset == NullValueIndex)
                    {
                        newOffsets.Add(NullValueIndex);
                    }
                    else
                    {
                        var otherOffset = otherOffsets.Get(offset);
                        if (otherOffset == NullValueIndex)
                        {
                            newOffsets.Add(NullValueIndex);
                        }
                        else
                        {
                            newOffsets.Add(otherOffset);
                        }
                    }
                }
                usedOffset = false;
                return new ColumnWithOffset(columnWithOffset.innerColumn, newOffsets);
            }
            usedOffset = true;
            return new ColumnWithOffset(column, offsets);
        }

        public void InsertFrom(IColumn column, ref readonly ReadOnlySpan<int> sortedLookup, ref readonly ReadOnlySpan<int> insertPositions, in int lookupNullIndex)
        {
            throw new NotSupportedException("Column with offset does not support InsertFrom.");
        }

        public void DeleteBatch(ReadOnlySpan<int> targets)
        {
            throw new NotSupportedException("Column with offset does not support DeleteBatch.");
        }

        public ColumnSizeInfo GetColumnSizeInfo()
        {
            // Give the inner size, this is not an exact number, but it gives a good estimate of the size of the data,
            // without needing to calculate the exact size of the offsets which is more expensive.
            return innerColumn.GetColumnSizeInfo();
        }

        bool IColumn.SupportSelfCompareExpression => innerColumn.SupportSelfCompareExpression;

        public CompareColumnState GetColumnState()
        {
            if (innerColumn is Column c)
            {
                var state = c.GetColumnState();
                state |= CompareColumnState.IsIndirectView;
                if (ContainsNull())
                {
                    state |= CompareColumnState.OffsetContainsNull;
                }
                return state;
            }
            else
            {
                throw new NotSupportedException();
            }
        }

        /// <summary>
        /// A null is the only negative offset. The offsets are complete at construction, so the
        /// answer is cached, a column reported null free skips the null placement handling.
        /// </summary>
        private bool ContainsNull()
        {
            byte cached = Volatile.Read(ref _containsNull);
            if (cached == 0)
            {
                bool hasNull = offsets.Span.ContainsAnyExceptInRange(0, int.MaxValue);
                cached = hasNull ? (byte)2 : (byte)1;
                Volatile.Write(ref _containsNull, cached);
            }
            Debug.Assert((cached == 2) == offsets.Span.ContainsAnyExceptInRange(0, int.MaxValue),
                "Offsets changed after the column state was read");
            return cached == 2;
        }

        public unsafe void SetSelfComparePointers(ref SelfComparePointers selfComparePointers)
        {
            if (innerColumn is Column c)
            {
                c.SetSelfComparePointers(ref selfComparePointers);
                selfComparePointers.columnOffsetsPointer = offsets.GetPointer_Unsafe();
            }
            else
            {
                throw new NotSupportedException();
            }
        }

        public System.Linq.Expressions.Expression CreateSelfCompareExpression(
            System.Linq.Expressions.Expression selfComparePointerExpression,
            System.Linq.Expressions.Expression xExpression,
            System.Linq.Expressions.Expression yExpression)
        {
            if (innerColumn is Column c)
            {
                if (c.Type == ArrowTypeId.Null)
                {
                    // We will always get null for all offsets
                    return System.Linq.Expressions.Expression.Constant(0);
                }

                var getXOffset = NativeSortHelpers.CallGetColumnOffset(selfComparePointerExpression, xExpression);
                var getYOffset = NativeSortHelpers.CallGetColumnOffset(selfComparePointerExpression, yExpression);

                var xOffset = System.Linq.Expressions.Expression.Variable(typeof(int), "xOffset");
                var yOffset = System.Linq.Expressions.Expression.Variable(typeof(int), "yOffset");

                // Assign
                var assignXOffset = System.Linq.Expressions.Expression.Assign(xOffset, getXOffset);
                var assignYOffset = System.Linq.Expressions.Expression.Assign(yOffset, getYOffset);

                var innerCompare = innerColumn.CreateSelfCompareExpression(selfComparePointerExpression, xOffset, yOffset);

                if (c.NullCounter > 0)
                {
                    return System.Linq.Expressions.Expression.Block(
                        [xOffset, yOffset],
                        assignXOffset,
                        assignYOffset,
                        innerCompare
                        );
                }
                else
                {
                    var offsetCompare = NativeSortHelpers.CallCompareOffsets(xOffset, yOffset);
                    var offsetCompareVar = System.Linq.Expressions.Expression.Variable(typeof(int), "offsetCompare");
                    var assignOffsetCompare = System.Linq.Expressions.Expression.Assign(offsetCompareVar, offsetCompare);
                    var condition = System.Linq.Expressions.Expression.Condition(
                        System.Linq.Expressions.Expression.Equal(offsetCompareVar, System.Linq.Expressions.Expression.Constant(2)),
                        innerCompare,
                        offsetCompareVar
                        );

                    return System.Linq.Expressions.Expression.Block(
                        [xOffset, yOffset, offsetCompareVar],
                        assignXOffset,
                        assignYOffset,
                        assignOffsetCompare,
                        condition
                        );
                }
            }
            else
            {
                throw new NotSupportedException();
            }
        }

        public RadixCapability SupportsRadixSort(int bytesLeft, bool hasNullByte)
        {
            if (hasNullByte)
            {
                throw new InvalidOperationException("Column with offset should be the outer most layer, otherwise there is a risk for multiple selection vectors.");
            }
            if (bytesLeft < 1)
            {
                return RadixCapability.None();
            }

            var innerCapability = this.innerColumn.SupportsRadixSort(bytesLeft - 1, true);

            if (innerCapability.Support == RadixSupport.None)
            {
                return RadixCapability.None();
            }
            else if (innerCapability.Support == RadixSupport.Partial)
            {
                // We can only support partial if we have at least 2 bytes left, since we need 1 byte for the null from offset
                return RadixCapability.Partial(innerCapability.BytesConsumed + 1);
            }
            else
            {
                return RadixCapability.Full(innerCapability.BytesConsumed + 1);
            }
        }

        public int SetRadixPrefix(Span<RadixItem> items, int insertBytePosition)
        {
            Span<int> offsetsSpan = this.offsets.Span;
            ref RadixItem itemsRef = ref MemoryMarshal.GetReference(items);

            for (int i = 0; i < items.Length; i++)
            {
                ref RadixItem item = ref Unsafe.Add(ref itemsRef, i);
                int physicalOffset = offsetsSpan[item.Index];
                ref byte nullIndicatorByte = ref Unsafe.Add(ref Unsafe.As<RadixItem, byte>(ref item), insertBytePosition);
                nullIndicatorByte = (byte)(physicalOffset >= 0 ? 0x01 : 0x00);
            }

            innerColumn.SetRadixPrefix(items, insertBytePosition + 1, insertBytePosition, offsetsSpan);
            return 0;
        }

        public int SetRadixPrefix(Span<RadixItem> items, int insertBytePosition, int nullBytePosition,  Span<int> selectionVector)
        {
            // Selection vector on selection vector is an anti-pattern, if you find yourself needing this,
            // you should probably create a new column with offset on top of this column with the new selection vector,
            // instead of trying to apply multiple selection vectors on top of each other.
            throw new NotSupportedException("ColumnWithOffset does not support SetRadixPrefix with selection vector since it already has a selection vector.");
        }
    }
}

