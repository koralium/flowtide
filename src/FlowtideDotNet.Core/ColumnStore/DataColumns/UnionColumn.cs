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
using Apache.Arrow.Types;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Hash;
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Core.ColumnStore.Serialization.Serializer;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.ColumnStore.Utils;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Expressions;
using System.Buffers;
using System.Collections;
using System.Diagnostics.CodeAnalysis;
using System.IO.Hashing;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Runtime.Intrinsics.X86;
using System.Text.Json;

namespace FlowtideDotNet.Core.ColumnStore.DataColumns
{
    /// <summary>
    /// Union column is is used to handle multiple types in a single column.
    /// 
    /// The union column does not store all data in sorted order.
    /// Only the offsets will be in a sorted order.
    /// Therefore it must be compacted before serializing.
    /// </summary>
    internal class UnionColumn : IDataColumn, IReadOnlyList<IDataValue>
    {
        // One slot per type id
        private static readonly int TypeCount = (int)Enum.GetValues<ArrowTypeId>().Max() + 1;

        // Not readonly, mutations would run on a copy.
        private NativeList<sbyte> _typeList;
        private IntList _offsets;
        private List<IDataColumn> _valueColumns;
        private readonly sbyte[] _typeIds;
        private Dictionary<StructHeader, sbyte>? _structLookup;

        public int Count => _typeList.Count;

        public ArrowTypeId Type => ArrowTypeId.Union;

        internal List<IDataColumn> ValueColumns => _valueColumns;

        bool IDataColumn.HoldsRowReferences
        {
            get
            {
                for (int i = 0; i < _valueColumns.Count; i++)
                {
                    if (_valueColumns[i].HoldsRowReferences)
                    {
                        return true;
                    }
                }
                return false;
            }
        }

        public StructHeader StructHeader => throw new NotImplementedException();

        public IDataValue this[int index] => GetValueAt(index, default);

        public UnionColumn(IMemoryAllocator memoryAllocator)
        {
            _typeIds = new sbyte[TypeCount];
            _valueColumns = new List<IDataColumn>()
            {
                new NullColumn()
            };
        }

        public UnionColumn(IMemoryAllocator memoryAllocator, ColumnSizeInfo columnSizeInfo)
        {
            if (columnSizeInfo.Children == null)
            {
                throw new ArgumentException("ColumnSizeInfo for UnionColumn must have children");
            }
            _typeIds = new sbyte[TypeCount];
            _typeList.EnsureCapacity(columnSizeInfo.TotalRows, memoryAllocator);
            _offsets = new IntList(columnSizeInfo.TotalRows, memoryAllocator);
            _valueColumns = new List<IDataColumn>()
            {
                new NullColumn()
            };

            for (int i = 0; i < columnSizeInfo.Children.Count; i++)
            {
                // Add children
                var child = columnSizeInfo.Children[i];
                if (child.DataType == ArrowTypeId.Null)
                {
                    continue;
                }
                var childDataColumn = CreateColumnFromSizeInfo(child, memoryAllocator);
                var newIndex = (sbyte)_valueColumns.Count;
                _valueColumns.Add(childDataColumn);
                _typeIds[(int)child.DataType] = newIndex;
            }
        }

        private IDataColumn CreateColumnFromSizeInfo(ColumnSizeInfo columnSizeInfo, IMemoryAllocator memoryAllocator)
        {
            switch (columnSizeInfo.DataType)
            {
                case ArrowTypeId.Int64:
                    return new IntegerColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.String:
                    return new StringColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.Boolean:
                    return new BoolColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.Double:
                    return new DoubleColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.List:
                    return new ListColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.Binary:
                    return new BinaryColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.Map:
                    return new MapColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.Decimal128:
                    return new DecimalColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.Timestamp:
                    return new TimestampTzColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.RowRef:
                    return new RowRefColumn(memoryAllocator, columnSizeInfo);
                case ArrowTypeId.Null:
                    return new NullColumn();
                default:
                    throw new NotImplementedException();
            }
        }

        internal UnionColumn(List<IDataColumn> columns, FlowtideMemory typeListMemory, FlowtideMemory offsetMemory, int count, IMemoryAllocator memoryAllocator)
        {
            _valueColumns = columns;
            _typeIds = new sbyte[TypeCount];
            _typeList = new NativeList<sbyte>(typeListMemory, count);
            _offsets = new IntList(offsetMemory, count);
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                if (_valueColumns[i].Type == ArrowTypeId.Struct)
                {
                    // If it is a struct, the struct lookup must added with the struct headers
                    // This is required so different structs can be in the union
                    CheckStructLookup();
                    _structLookup.Add(_valueColumns[i].StructHeader, (sbyte)i);
                }
                _typeIds[(int)_valueColumns[i].Type] = (sbyte)i;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        [MemberNotNull(nameof(_structLookup))]
        private void CheckStructLookup()
        {
            if (_structLookup == null)
            {
                _structLookup = new Dictionary<StructHeader, sbyte>();
            }
        }

        internal UnionColumn(List<IDataColumn> columns, NativeList<sbyte> typeList, IntList offsets, sbyte[] typeIds)
        {
            _valueColumns = columns;
            _typeIds = typeIds;
            // The arguments are fresh copies that are never used again.
#pragma warning disable RS0042
            _typeList = typeList;
            _offsets = offsets;
#pragma warning restore RS0042
        }

        internal IDataColumn GetDataColumn(int i)
        {
            return _valueColumns[i];
        }

        // The typed column and row a union row sits in, null for a null
        internal IDataColumn? Resolve(int index, out int row)
        {
            var valueColumnIndex = _typeList[index];
            if (valueColumnIndex == 0)
            {
                row = 0;
                return null;
            }
            row = _offsets.Get(index);
            return _valueColumns[valueColumnIndex];
        }


        private sbyte CheckArrayExist<T>(in T value, sbyte[] typeIds, List<IDataColumn> valueColumns, IMemoryAllocator memoryAllocator)
            where T : IDataValue
        {
            var type = value.Type;
            if (type == ArrowTypeId.Struct)
            {
                CheckStructLookup();
                if (!_structLookup.TryGetValue(value.AsStruct.Header, out var existingIndex))
                {
                    var newIndex = (sbyte)valueColumns.Count;
                    if (valueColumns.Count >= 127)
                    {
                        throw new InvalidOperationException("Cannot add more than 127 types to a union column.");
                    }
                    
                    _structLookup.Add(value.AsStruct.Header, newIndex);
                    valueColumns.Add(new StructColumn(value.AsStruct.Header, memoryAllocator));
                    return newIndex;
                }
                return existingIndex;
            }
            return CheckArrayTypeExist(in type, typeIds, valueColumns, memoryAllocator);
        }

        private sbyte CheckArrayTypeExist(in ArrowTypeId type, sbyte[] typeIds, List<IDataColumn> valueColumns, IMemoryAllocator memoryAllocator)
        {
            if (type == ArrowTypeId.Null)
            {
                return 0;
            }
            var typeByte = (byte)type;
            var existingIndex = typeIds[typeByte];
            if (existingIndex == 0)
            {
                var newIndex = (sbyte)valueColumns.Count;
                typeIds[typeByte] = newIndex;
                switch (type)
                {
                    case ArrowTypeId.Int64:
                        valueColumns.Add(new IntegerColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.String:
                        valueColumns.Add(new StringColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.Boolean:
                        valueColumns.Add(new BoolColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.Double:
                        valueColumns.Add(new DoubleColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.List:
                        valueColumns.Add(new ListColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.Binary:
                        valueColumns.Add(new BinaryColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.Map:
                        _valueColumns.Add(new MapColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.Decimal128:
                        valueColumns.Add(new DecimalColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.Timestamp:
                        valueColumns.Add(new TimestampTzColumn(memoryAllocator));
                        break;
                    case ArrowTypeId.RowRef:
                        valueColumns.Add(new RowRefColumn(memoryAllocator));
                        break;
                    default:
                        throw new NotImplementedException();
                }
                return newIndex;
            }
            return existingIndex;
        }

        public void InsertAt<T>(in int index, in T value, IMemoryAllocator memoryAllocator) where T : IDataValue
        {
            if (value.Type == ArrowTypeId.Null)
            {
                _typeList.InsertAt(index, (sbyte)ArrowTypeId.Null, memoryAllocator);
                _valueColumns[0].InsertAt(index, value, memoryAllocator);
                _offsets.InsertAt(index, 0, memoryAllocator);
                return;
            }

            var arrayIndex = CheckArrayExist(in value, _typeIds, _valueColumns, memoryAllocator);
            
            // Find the first occurence of the same type in the type list
            var nextOccurence = AvxUtils.FindFirstOccurence(_typeList.Span, index, arrayIndex);

            var valueColumn = _valueColumns[arrayIndex];
            var nextOccurenceOffset = 0;
            if (nextOccurence < 0)
            {
                nextOccurenceOffset = valueColumn.Count;
            }
            else
            {
                // Get the offset of the next occurence so this can be directly infront of it.
                nextOccurenceOffset = _offsets.Get(nextOccurence);
            }
            // Insert the value at the next occurence index to displace the old one
            valueColumn.InsertAt(in nextOccurenceOffset, in value, memoryAllocator);
            // Insert the offset and add 1 to the offset to all other offsets that are greater than the next occurence offset.
            _offsets.InsertAtConditionalAddition(index, nextOccurenceOffset, _typeList.Span, arrayIndex, 1, memoryAllocator);
            // Type list must be added to last so the element count when adding to offsets are the same.
            _typeList.InsertAt(index, arrayIndex, memoryAllocator);
        }

        public int Add<T>(in T value, IMemoryAllocator memoryAllocator) where T : IDataValue
        {
            int index = _typeList.Count;
            InsertAt(_offsets.Count, in value, memoryAllocator);
            return index;
        }

        public int BinarySearch(in IDataValue dataValue, in int start, in int end)
        {
            throw new NotImplementedException();
        }

        public int CompareTo_NoLock<T>(in int index, in T value, in ReferenceSegment? child, in BitmapList validityList) where T : IDataValue
        {
            var typeIndex = _typeList[index];
            var type = (sbyte)_valueColumns[typeIndex].Type;
            if (child != null)
            {
                // Only structs and maps have fields, others read as a missing field
                if (type == (sbyte)ArrowTypeId.Struct || type == (sbyte)ArrowTypeId.Map)
                {
                    return _valueColumns[typeIndex].CompareTo(_offsets.Get(index), in value, child, default);
                }
                return ArrowTypeId.Null - value.Type;
            }
            if (type == (sbyte)value.Type)
            {
                // Structs have one column per header, use the row's own column
                var valueColumn = _valueColumns[typeIndex];
                return valueColumn.CompareTo(_offsets.Get(index), in value, child, default);
            }
            else
            {
                return type - (sbyte)value.Type;
            }
        }

        public int CompareTo<T>(in int index, in T value, in ReferenceSegment? child, in BitmapList validityList) where T : IDataValue
        {
            return CompareTo_NoLock(index, in value, in child, in validityList);
        }

        public int CompareTo(in IDataColumn otherColumn, in int thisIndex, in int otherIndex)
        {
            var thisValueColumnIndex = _typeList[thisIndex];
            var thisType = _valueColumns[thisValueColumnIndex].Type;
            if (otherColumn is UnionColumn unionColumn)
            {
                var otherValueColumnIndex = unionColumn._typeList[otherIndex];
                var otherType = unionColumn._valueColumns[otherValueColumnIndex].Type;
                if (thisType == otherType)
                {
                    if (thisType == 0)
                    {
                        return 0;
                    }
                    var thisValueColumn = _valueColumns[thisValueColumnIndex];
                    var otherValueColumn = unionColumn._valueColumns[otherValueColumnIndex];
                    return thisValueColumn.CompareTo(in otherValueColumn, _offsets.Get(thisIndex), unionColumn._offsets.Get(otherIndex));
                }
                else
                {
                    return thisType - otherType;
                }
            }
            else
            {
                var value = otherColumn.GetValueAt(otherIndex, default);
                return CompareTo_NoLock(thisIndex, value, default, default);
            }
        }

        public IDataValue GetValueAt(in int index, in ReferenceSegment? child)
        {
            var valueColumnIndex = _typeList[index];
            if (valueColumnIndex == 0)
            {
                return new NullValue();
            }
            var valueColumn = _valueColumns[valueColumnIndex];
            return valueColumn.GetValueAt(_offsets.Get(index), child);
        }

        public void GetValueAt(in int index, in DataValueContainer dataValueContainer, in ReferenceSegment? child)
        {
            var valueColumnIndex = _typeList[index];
            var valueColumn = _valueColumns[valueColumnIndex];
            valueColumn.GetValueAt(_offsets.Get(index), dataValueContainer, child);
        }

        public (int, int) SearchBoundries<T>(in T dataValue, in int start, in int end, in ReferenceSegment? child, bool desc) where T : IDataValue
        {
            if (desc)
            {
                return BoundarySearch.SearchBoundriesForDataColumnDesc(this, in dataValue, in start, in end, child, default);
            }
            return BoundarySearch.SearchBoundriesForDataColumn(this, in dataValue, in start, in end, child, default);
        }

        public int Update<T>(in int index, in T value, IMemoryAllocator memoryAllocator) where T : IDataValue
        {
            var currentArrayIndex = _typeList[index];
            var newValueArrayIndex = CheckArrayExist(in value, _typeIds, _valueColumns, memoryAllocator);

            if (currentArrayIndex != newValueArrayIndex)
            {
                // Remove previous value
                _valueColumns[currentArrayIndex].RemoveAt(_offsets.Get(index), memoryAllocator);
                _offsets.RemoveAtConditionalAddition(index, _typeList.Span, currentArrayIndex, -1, memoryAllocator);

                if (value.Type == ArrowTypeId.Null)
                {
                    // The null column counts its rows, the row moves into it so it must be added there as well.
                    _valueColumns[0].InsertAt(index, value, memoryAllocator);
                    _offsets.InsertAt(index, 0, memoryAllocator);
                    _typeList.Update(index, 0);
                    return index;
                }
                _typeList.RemoveAt(index, memoryAllocator);

                var nextOccurence = AvxUtils.FindFirstOccurence(_typeList.Span, index, newValueArrayIndex);
                var valueColumn = _valueColumns[newValueArrayIndex];
                var nextOccurenceOffset = 0;
                if (nextOccurence < 0)
                {
                    nextOccurenceOffset = valueColumn.Count;
                }
                else
                {
                    // Get the offset of the next occurence so this can be directly infront of it.
                    nextOccurenceOffset = _offsets.Get(nextOccurence);
                }
                // Insert the value at the next occurence index to displace the old one
                valueColumn.InsertAt(in nextOccurenceOffset, in value, memoryAllocator);
                // Insert the offset and add 1 to the offset to all other offsets that are greater than the next occurence offset.
                _offsets.InsertAtConditionalAddition(index, nextOccurenceOffset, _typeList.Span, newValueArrayIndex, 1, memoryAllocator);

                // Type list must be added to last so the element count when adding to offsets are the same.
                _typeList.InsertAt(index, newValueArrayIndex, memoryAllocator);
            }
            else
            {
                // Same type
                var valueColumn = _valueColumns[currentArrayIndex];
                var currentOffset = _offsets.Get(index);
                valueColumn.Update(currentOffset, in value, memoryAllocator);
            }
            return index;
        }

        public void RemoveAt(in int index, IMemoryAllocator memoryAllocator)
        {
            var arrayIndex = _typeList.Get(index);
            var valueOffset = _offsets.Get(index);
            _valueColumns[arrayIndex].RemoveAt(valueOffset, memoryAllocator);
            _offsets.RemoveAtConditionalAddition(index, _typeList.Span, arrayIndex, -1, memoryAllocator);
            _typeList.RemoveAt(index, memoryAllocator);
        }

        public (IArrowArray, IArrowType) ToArrowArray(ArrowBuffer nullBuffer, int nullCount)
        {
            List<Field> fields = new List<Field>();
            List<int> typeIds = new List<int>();
            List<IArrowArray> childArrays = new List<IArrowArray>();
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                if (_valueColumns[i] != null)
                {
                    var (arrowArray, arrowType) = _valueColumns[i].ToArrowArray(nullBuffer, nullCount);
                    var customMetadata = EventArrowSerializer.GetCustomMetadata(arrowType);
                    typeIds.Add((int)arrowType.TypeId);
                    fields.Add(new Field("", arrowType, true, metadata: customMetadata));
                    childArrays.Add(arrowArray);
                }
            }
            var unionType = new UnionType(fields, typeIds, UnionMode.Dense);
            var typeIdsBuffer = new ArrowBuffer(_typeList.SlicedMemory);
            var offsetBuffer = new ArrowBuffer(_offsets.Memory);
            return (new DenseUnionArray(unionType, Count, childArrays, typeIdsBuffer, offsetBuffer), unionType);
        }

        public void Dispose(IMemoryAllocator memoryAllocator)
        {
            _offsets.Dispose(memoryAllocator);
            _typeList.Dispose(memoryAllocator);
            foreach (var column in _valueColumns)
            {
                column.Dispose(memoryAllocator);
            }
            _valueColumns.Clear();
        }

        public ArrowTypeId GetTypeAt(in int index, in ReferenceSegment? child)
        {
            var valueColumnIndex = _typeList[index];
            if (valueColumnIndex == 0)
            {
                return ArrowTypeId.Null;
            }
            return _valueColumns[valueColumnIndex].GetTypeAt(_offsets.Get(index), child);
        }

        public void Clear(IMemoryAllocator memoryAllocator)
        {
            _typeList.Clear();
            _offsets.Clear();
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                _valueColumns[i].Clear(memoryAllocator);
            }
        }

        public void AddToNewList<T>(in T value, IMemoryAllocator memoryAllocator) where T : IDataValue
        {
            var arrayIndex = CheckArrayTypeExist(ArrowTypeId.List, _typeIds, _valueColumns, memoryAllocator);
            _valueColumns[arrayIndex].AddToNewList(in value, memoryAllocator);
        }

        public int EndNewList(IMemoryAllocator memoryAllocator)
        {
            var arrayIndex = CheckArrayTypeExist(ArrowTypeId.List, _typeIds, _valueColumns, memoryAllocator);
            var offset = _valueColumns[arrayIndex].EndNewList(memoryAllocator);
            int index = _typeList.Count;
            _typeList.InsertAt(index, arrayIndex, memoryAllocator);
            _offsets.InsertAt(index, offset, memoryAllocator);
            return index;
        }

        public unsafe void RemoveRange(int start, int count, IMemoryAllocator memoryAllocator)
        {
            if (count == 0)
            {
                return;
            }

            // All value columns store the data in order so it is possible to remove the range from all value columns.
            // The type list can be iterated to find the first offset and the number of values in the range for each value column.
            // The values are stored using stack alloc
            // A difference stack is also allocated that contains the negative number of removed values for each value column.
            // That column is used when removing offsets to subtract the value from all offsets being moved down.

            // Max number of different types is 127
            var startOffsets = stackalloc int[127];
            var typeCounts = stackalloc int[127];
            var difference = stackalloc int[127];

            for (int i = 0; i < _valueColumns.Count; i++)
            {
                startOffsets[i] = -1;
                typeCounts[i] = 0;
                difference[i] = 0;
            }

            var end = start + count;

            for (int i = start; i < end; i++)
            {
                var type = _typeList.Get(i);
                var offset = _offsets.Get(i);

                typeCounts[type]++;
                if (startOffsets[type] == -1)
                {
                    startOffsets[type] = offset;
                }
            }

            bool anyColumnHaveDataRemoved = false;
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                var typeCount = typeCounts[i];
                if (typeCount > 0)
                {
                    if (i > 0)
                    {
                        difference[i] = -typeCount;
                        anyColumnHaveDataRemoved = true;
                    }
                    _valueColumns[i].RemoveRange(startOffsets[i], typeCount, memoryAllocator);
                }
            }

            if (anyColumnHaveDataRemoved)
            {
                _offsets.RemoveRangeTypeBasedAddition(start, count, _typeList.Span, new Span<int>(difference, 127), _valueColumns.Count, memoryAllocator);
            }
            else
            {
                _offsets.RemoveRange(start, count, memoryAllocator);
            }

            _typeList.RemoveRange(start, count, memoryAllocator);
        }

        public int GetByteSize(int start, int end)
        {
            int size = 0;
            for (int i = start; i <= end; i++)
            {
                var valueColumnIndex = _typeList[i];
                var valueColumn = _valueColumns[valueColumnIndex];
                size += valueColumn.GetByteSize(_offsets.Get(i), _offsets.Get(i));

            }
            return size + ((end - start + 1) * sizeof(int));
        }

        public int GetByteSize()
        {
            int size = 0;
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                size += _valueColumns[i].GetByteSize();
            }
            return size + (Count * sizeof(int));
        }

        public void GetPrefixSumByteSizes(ReadOnlySpan<int> indices, Span<int> sizes)
        {
            int length = indices.Length;
            ref int indicesHead = ref MemoryMarshal.GetReference(indices);
            ref int sizesHead = ref MemoryMarshal.GetReference(sizes);

            int sum = 0;
            for (int i = 0; i < length; i++)
            {
                int idx = Unsafe.Add(ref indicesHead, i);
                sum += sizeof(int);
                int typeIndex = _typeList[idx];
                int childOffset = _offsets.Get(idx);
                sum += _valueColumns[typeIndex].GetByteSize(childOffset, childOffset);
                Unsafe.Add(ref sizesHead, i) += sum;
            }
        }

        private sbyte CheckOtherDataColumnTypeExists(IDataColumn other, sbyte[] typeIds, List<IDataColumn> valueColumns, IMemoryAllocator memoryAllocator)
        {
            if (other.Type == ArrowTypeId.Struct)
            {
                CheckStructLookup();
                if (!_structLookup.TryGetValue(other.StructHeader, out var existingIndex))
                {
                    var newIndex = (sbyte)valueColumns.Count;
                    if (valueColumns.Count >= 127)
                    {
                        throw new InvalidOperationException("Cannot add more than 127 types to a union column.");
                    }
                    _structLookup.Add(other.StructHeader, newIndex);
                    valueColumns.Add(new StructColumn(other.StructHeader, memoryAllocator));
                    return newIndex;
                }
                return existingIndex;
            }
            return CheckArrayTypeExist(other.Type, typeIds, valueColumns, memoryAllocator);
        }

        private void InsertRangeFromBasicColumn(int index, IDataColumn other, int start, int count, in BitmapList validityList, IMemoryAllocator memoryAllocator)
        {
            if (validityList.IsNull)
            {
                var valueColumnIndex = CheckOtherDataColumnTypeExists(other, _typeIds, _valueColumns, memoryAllocator);
                var valueColumn = _valueColumns[valueColumnIndex];

                var nextOccurence = AvxUtils.FindFirstOccurence(_typeList.Span, index, valueColumnIndex);
                var nextOccurenceOffset = 0;
                if (nextOccurence < 0)
                {
                    nextOccurenceOffset = valueColumn.Count;
                }
                else
                {
                    // Get the offset of the next occurence so this can be directly infront of it.
                    nextOccurenceOffset = _offsets.Get(nextOccurence);
                }
                valueColumn.InsertRangeFrom(nextOccurenceOffset, other, start, count, default, memoryAllocator);
                // Insert range to offsets, requires special method to only increase offset of the same type.
                _offsets.InsertIncrementalRangeConditionalAdditionOnExisting(index, nextOccurenceOffset, count, _typeList.Span, valueColumnIndex, count, memoryAllocator);
                // Need to insert the type in type list as well.
                _typeList.InsertStaticRange(index, valueColumnIndex, count, memoryAllocator);
            }
            else
            {
                // Find ranges where elements are not null and also ranges where all elements are null.
                // A range that is not null will be inserted into the value column
                // The range of null will be added to the null column
                var currentStart = start;
                var end = start + count;
                var currentIndex = index;

                IDataColumn? valueColumn = default;
                sbyte valueColumnIndex = 0;
                int nextOccurenceOffset = 0;

                while (currentStart < end)
                {
                    var nextNullLocation = validityList.FindNextFalseIndex(currentStart);

                    // The validity list covers the entire other column, the search can find a null
                    // after the requested range so it must be limited to the end of the range.
                    if (nextNullLocation < 0 || nextNullLocation > end)
                    {
                        nextNullLocation = end;
                    }

                    if (currentStart < nextNullLocation)
                    {
                        // We only create value column if there is any non null values, since the range could be for only null values
                        // A new value column should not then be created.
                        if (valueColumn == null)
                        {
                            // Create the value column of it does not exist
                            valueColumnIndex = CheckOtherDataColumnTypeExists(other, _typeIds, _valueColumns, memoryAllocator);
                            valueColumn = _valueColumns[valueColumnIndex];

                            var nextOccurence = AvxUtils.FindFirstOccurence(_typeList.Span, index, valueColumnIndex);
                            if (nextOccurence < 0)
                            {
                                nextOccurenceOffset = valueColumn.Count;
                            }
                            else
                            {
                                // Get the offset of the next occurence so this can be directly infront of it.
                                nextOccurenceOffset = _offsets.Get(nextOccurence);
                            }
                        }
                        // Both locations are limited to the end of the range so this can never exceed it.
                        var toCopy = nextNullLocation - currentStart;
                        valueColumn.InsertRangeFrom(nextOccurenceOffset, other, currentStart, toCopy, default, memoryAllocator);
                        _offsets.InsertIncrementalRangeConditionalAdditionOnExisting(currentIndex, nextOccurenceOffset, toCopy, _typeList.Span, valueColumnIndex, toCopy, memoryAllocator);
                        nextOccurenceOffset += toCopy;
                        // Type list must be added after so the offset is not incremented
                        _typeList.InsertStaticRange(currentIndex, valueColumnIndex, toCopy, memoryAllocator);
                        currentIndex += toCopy;
                    }

                    var nextNotNullLocation = validityList.FindNextTrueIndex(nextNullLocation);
                    if (nextNotNullLocation < 0 || nextNotNullLocation > end)
                    {
                        nextNotNullLocation = end;
                    }
                    if (nextNullLocation < nextNotNullLocation)
                    {
                        // Add the null range to the null column
                        _valueColumns[0].InsertRangeFrom(currentStart, other, nextNullLocation, nextNotNullLocation - nextNullLocation, default, memoryAllocator);
                        _offsets.InsertIncrementalRangeConditionalAdditionOnExisting(currentIndex, nextNullLocation, nextNotNullLocation - nextNullLocation, _typeList.Span, 0, nextNotNullLocation - nextNullLocation, memoryAllocator);
                        _typeList.InsertStaticRange(currentIndex, 0, nextNotNullLocation - nextNullLocation, memoryAllocator);
                        currentIndex += nextNotNullLocation - nextNullLocation;
                    }
                    currentStart = nextNotNullLocation;
                }
            }
        }

        [SkipLocalsInit]
        private unsafe void InsertRangeFromUnionColumn(int index, UnionColumn other, int start, int count, in BitmapList validityList, IMemoryAllocator memoryAllocator)
        {
            // Must find which types are missing, and also what index they exist on in other and also in this column.
            // After that they should be able to be copied over to this column by a value column basis.

            // Used types contains true or false on value column indices if the column is used in the range
            var usedTypes = stackalloc bool[127];

            // Start and end offsets contains the offset for each type in the range, this is used when copying data over.
            var startOffsets = stackalloc int[127];
            var endOffsets = stackalloc int[127];
            var otherDifference = stackalloc int[127];
            var thisDifference = stackalloc int[127];

            // Mapping table contains the index of the value column in this column for the value column in other column
            var mappingTable = stackalloc sbyte[127];

            // Reset all required columns
            for (int i = 0; i < other._valueColumns.Count; i++)
            {
                usedTypes[i] = false;
                startOffsets[i] = -1;
                endOffsets[i] = -1;
                otherDifference[i] = 0;
                mappingTable[i] = 0;
            }
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                thisDifference[i] = 0;
            }

            int nullCount = 0;

            // Find all types that are used in the range
            // and also find the offsets that are in use.
            var end = start + count;
            for (int i = start; i < end; i++)
            {
                var type = other._typeList[i];
                usedTypes[type] = true;
                var offset = other._offsets.Get(i);

                if (type == 0)
                {
                    // Special case to handle nulls, since they do not have incrementing offsets.
                    nullCount++;
                }

                if (startOffsets[type] < 0)
                {
                    startOffsets[type] = offset;
                }
                endOffsets[type] = offset;
            }

            if (usedTypes[0])
            {
                _valueColumns[0].InsertNullRange(0, nullCount, memoryAllocator);
            }

            for (int i = 1; i < other._valueColumns.Count; i++)
            {
                if (usedTypes[i])
                {
                    sbyte destinationValueIndex = CheckOtherDataColumnTypeExists(other._valueColumns[i], _typeIds, _valueColumns, memoryAllocator);
                    mappingTable[i] = destinationValueIndex;

                    // Must find next occurence first
                    var nextOccurence = AvxUtils.FindFirstOccurence(_typeList.Span, index, destinationValueIndex);
                    var nextOccurenceOffset = 0;
                    if (nextOccurence < 0)
                    {
                        nextOccurenceOffset = _valueColumns[destinationValueIndex].Count;
                    }
                    else
                    {
                        // Get the offset of the next occurence so this can be directly infront of it.
                        nextOccurenceOffset = _offsets.Get(nextOccurence);
                    }

                    var countToMove = endOffsets[i] - startOffsets[i] + 1;

                    otherDifference[i] = nextOccurenceOffset - startOffsets[i];
                    thisDifference[destinationValueIndex] = countToMove;

                    _valueColumns[destinationValueIndex].InsertRangeFrom(nextOccurenceOffset, other._valueColumns[i], startOffsets[i], countToMove, default, memoryAllocator);
                }
            }
            // Add offsets and types, these can have changed values
            // Require offset insert type based addition
            // The vector paths index the difference and mapping tables by SOURCE type id, so they must be gated on the source's type count.
            _offsets.InsertRangeFromTypeBasedAddition(index, other._offsets, start, count, _typeList.Span, new Span<int>(thisDifference, 127), other._typeList.Span, new Span<int>(otherDifference, 127), _valueColumns.Count, other._valueColumns.Count, memoryAllocator);
            InsertTypeRangeFromMapped(index, in other._typeList, start, count, new Span<sbyte>(mappingTable, 127), other._valueColumns.Count, memoryAllocator);
        }

        /// <summary>
        /// Inserts type ids from another list, remapped through the mapping table.
        /// </summary>
        private unsafe void InsertTypeRangeFromMapped(int index, in NativeList<sbyte> other, int start, int count, Span<sbyte> mapping, int sourceTypeCount, IMemoryAllocator memoryAllocator)
        {
            // Opens the gap and increases the count.
            _typeList.MoveAtIndex(index, count, memoryAllocator);
            var span = _typeList.Span;
            var sourceSpan = other.Span;

            int i = 0;
            // The shuffle indexes the 16 byte mapping vector by the low 4 bits of each source id, so every source id must be at most 15.
            if (Avx2.IsSupported && sourceTypeCount <= 16)
            {
                fixed (sbyte* pDest = span)
                fixed (sbyte* pSource = sourceSpan)
                fixed (sbyte* pMapping = mapping)
                {
                    Vector128<sbyte> mappingVector = Vector128.Load(pMapping);

                    int vectorSize = Vector128<sbyte>.Count;

                    for (; i <= count - vectorSize; i += vectorSize)
                    {
                        Vector128<sbyte> sourceVector = Vector128.Load(pSource + start + i);
                        Vector128<sbyte> resultVector = Avx.Shuffle(mappingVector, sourceVector);
                        Avx.Store(pDest + index + i, resultVector);
                    }
                }
            }

            for (; i < count; i++)
            {
                span[index + i] = mapping[sourceSpan[start + i]];
            }
        }

        public void InsertRangeFrom(int index, IDataColumn other, int start, int count, in BitmapList validityList, IMemoryAllocator memoryAllocator)
        {
            // Check all column types since union column must be able to support all of them.
            if (other is UnionColumn unionColumn)
            {
                InsertRangeFromUnionColumn(index, unionColumn, start, count, validityList, memoryAllocator);
            }
            else
            {
                InsertRangeFromBasicColumn(index, other, start, count, validityList, memoryAllocator);
            }
        }

        private IEnumerable<IDataValue> Enumerate()
        {
            for (int i = 0; i < Count; i++)
            {
                yield return GetValueAt(i, default);
            }
        }

        public IEnumerator<IDataValue> GetEnumerator()
        {
            return Enumerate().GetEnumerator();
        }

        IEnumerator IEnumerable.GetEnumerator()
        {
            return Enumerate().GetEnumerator();
        }

        public void InsertNullRange(int index, int count, IMemoryAllocator memoryAllocator)
        {
            // Insert null type
            _typeList.InsertStaticRange(index, 0, count, memoryAllocator);
            // Insert offsets
            _offsets.InsertRangeStaticValue(index, count, 0, memoryAllocator);
            // Add to null column to increase its counter
            _valueColumns[0].InsertNullRange(index, count, memoryAllocator);
        }

        public void WriteToJson(ref readonly Utf8JsonWriter writer, in int index)
        {
            var valueColumnIndex = _typeList[index];
            if (valueColumnIndex == 0)
            {
                writer.WriteNullValue();
                return;
            }
            var valueColumn = _valueColumns[valueColumnIndex];
            valueColumn.WriteToJson(in writer, _offsets.Get(index));
        }

        public IDataColumn Copy(IMemoryAllocator memoryAllocator)
        {
            List<IDataColumn> columns = new List<IDataColumn>(_valueColumns.Count);

            try
            {
                for (int i = 0; i < _valueColumns.Count; i++)
                {
                    columns.Add(_valueColumns[i].Copy(memoryAllocator));
                }

                return new UnionColumn(columns, _typeList.Copy(memoryAllocator), _offsets.Copy(memoryAllocator), _typeIds.ToArray());
            }
            catch
            {
                // The copies have no finalizers so we free them here.
                for (int i = 0; i < columns.Count; i++)
                {
                    columns[i].Dispose(memoryAllocator);
                }
                throw;
            }
        }

        public void AddToHash(in int index, ReferenceSegment? child, NonCryptographicHashAlgorithm hashAlgorithm)
        {
            var valueColumnIndex = _typeList[index];
            if (valueColumnIndex == 0)
            {
                hashAlgorithm.Append(ByteArrayUtils.nullBytes);
                return;
            }
            var valueColumn = _valueColumns[valueColumnIndex];
            valueColumn.AddToHash(_offsets.Get(index), child, hashAlgorithm);
        }

        public void AppendXxHash32Single(int index, ReferenceSegment? child, ref Xxh32RowState state)
        {
            var valueColumnIndex = _typeList[index];
            if (valueColumnIndex == 0)
            {
                XxHash32Implementation.AppendByte(0, ref state);
                return;
            }
            var valueColumn = _valueColumns[valueColumnIndex];
            valueColumn.AppendXxHash32Single(_offsets.Get(index), child, ref state);
        }

        // The children hash themselves, no value is made
        private ulong IdentityHashOf(int index, ulong hash)
        {
            // The row lives in the column of its type
            return _valueColumns[_typeList[index]].AddToIdentityHash(_offsets.Get(index), hash);
        }

        ulong IDataColumn.AddToIdentityHash(int index, ulong hash)
        {
            return IdentityHashOf(index, hash);
        }

        bool IDataColumn.AddToIdentityHash(int start, Span<ulong> hashes)
        {
            for (int i = 0; i < hashes.Length; i++)
            {
                hashes[i] = IdentityHashOf(start + i, hashes[i]);
            }
            return true;
        }

        public void AppendToXxHash32(ReadOnlySpan<int> indices, ReferenceSegment? child, Span<Xxh32RowState> states)
        {
            for (int i = 0; i < indices.Length; i++)
            {
                var index = indices[i];
                if (index == -1)
                {
                    continue;
                }
                AppendXxHash32Single(index, child, ref states[i]);
            }
        }

        public void ToXxHash32(ReadOnlySpan<int> indices, ReferenceSegment? child, Span<uint> destination)
        {
            Xxh32RowState state = new Xxh32RowState();
            for (int i = 0; i < indices.Length; i++)
            {
                var index = indices[i];
                if (index == -1)
                {
                    continue;
                }
                state.Init();
                AppendXxHash32Single(index, child, ref state);
                destination[i] = XxHash32Implementation.GetCurrentHashAsUInt32(ref state);
            }
        }

        int IDataColumn.CreateSchemaField(ref ArrowSerializer arrowSerializer, int emptyStringPointer, Span<int> pointerStack)
        {
            int count = 0;
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                if (_valueColumns[i] != null)
                {
                    pointerStack[count] = (int)_valueColumns[i].Type;
                    count++;
                }
            }
            var typeIdsPointer = arrowSerializer.UnionCreateTypeIdsVector(pointerStack.Slice(0, count));
            var typePointer = arrowSerializer.AddUnionType(typeIdsPointer, ArrowUnionMode.Dense);

            var childrenStack = pointerStack.Slice(_valueColumns.Count);
            count = 0;
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                if (_valueColumns[i] != null)
                {
                    pointerStack[count] = _valueColumns[i].CreateSchemaField(ref arrowSerializer, emptyStringPointer, childrenStack);
                    count++;
                }
            }
            var childrenPointer = arrowSerializer.CreateChildrenVector(pointerStack.Slice(0, count));

            return arrowSerializer.CreateField(emptyStringPointer, true, Serialization.ArrowType.Union, typePointer, childrenOffset: childrenPointer);
        }

        public SerializationEstimation GetSerializationEstimate()
        {
            // Start with the size of the type list and the offsets type list is 1 byte per element and offsets is 4 bytes per element
            int bodyLength = Count * 5;
            int fieldCount = 1;
            int bufferCount = 2;
            for (int i = 0; i < _valueColumns.Count; i++)
            {
                var estimate = _valueColumns[i].GetSerializationEstimate();
                bodyLength += estimate.bodyLength;
                fieldCount += estimate.fieldNodeCount;
                bufferCount += estimate.bufferCount;
            }
            bufferCount += _valueColumns.Count - 1; // Add validity buffers, except for the null array in the start
            return new SerializationEstimation(fieldCount, bufferCount, bodyLength);
        }

        void IDataColumn.AddFieldNodes(ref ArrowSerializer arrowSerializer, in int nullCount)
        {
            for (int i = _valueColumns.Count - 1; i >= 0; i--)
            {
                if (_valueColumns[i] != null)
                {
                    _valueColumns[i].AddFieldNodes(ref arrowSerializer, 0);
                }
            }
            arrowSerializer.CreateFieldNode(Count, nullCount);
        }

        void IDataColumn.AddBuffers(ref ArrowSerializer arrowSerializer)
        {
            arrowSerializer.AddBufferForward(_typeList.SlicedSpan.Length);
            arrowSerializer.AddBufferForward(_offsets.SlicedSpan.Length);
            for (int i = 1; i < _valueColumns.Count; i++) // We start at 1 since the first array is a null array which does not have any buffers
            {
                if (_valueColumns[i] != null)
                {
                    arrowSerializer.AddBufferForward(0); // Empty validity buffer
                    _valueColumns[i].AddBuffers(ref arrowSerializer);
                }
            }
        }

        void IDataColumn.WriteDataToBuffer(ref ArrowDataWriter dataWriter)
        {
            dataWriter.WriteArrowBuffer(_typeList.SlicedSpan);
            dataWriter.WriteArrowBuffer(_offsets.SlicedSpan);

            for (int i = 1; i < _valueColumns.Count; i++) // We start at 1 since the first array is a null array which does not have any buffers
            {
                if (_valueColumns[i] != null)
                {
                    dataWriter.WriteArrowBuffer(Span<byte>.Empty); // Empty validity buffer
                    _valueColumns[i].WriteDataToBuffer(ref dataWriter);
                }
            }
        }

        public void InsertFrom(in IDataColumn other, ref readonly ReadOnlySpan<int> sortedLookup, ref readonly ReadOnlySpan<int> insertPositions, in int lookupNullIndex, IMemoryAllocator memoryAllocator)
        {
            for (int i = sortedLookup.Length - 1; i >= 0; i--)
            {
                int oIdx = sortedLookup[i];
                if (oIdx == lookupNullIndex)
                {
                    InsertAt(insertPositions[i], NullValue.Instance, memoryAllocator);
                }
                else
                {
                    var value = other.GetValueAt(oIdx, default);
                    InsertAt(insertPositions[i], value, memoryAllocator);
                }
            }
        }

        public void DeleteBatch(ReadOnlySpan<int> targets, IMemoryAllocator memoryAllocator)
        {
            for (int i = targets.Length - 1; i >= 0; i--)
            {
                RemoveAt(targets[i], memoryAllocator);
            }
        }

        public ColumnSizeInfo GetColumnSizeInfo()
        {
            List<ColumnSizeInfo> children = new List<ColumnSizeInfo>();

            for (int i = 0; i < _valueColumns.Count; i++)
            {
                if (_valueColumns[i] != null)
                {
                    var columnSizeInfo = _valueColumns[i].GetColumnSizeInfo();
                    children.Add(columnSizeInfo);
                }
            }
    
            return new ColumnSizeInfo
            {
                DataType = ArrowTypeId.Union,
                TotalRows = Count,
                Children = children
            };
        }

        public CompareColumnState GetColumnState()
        {
            return CompareColumnStateBuilder.Create(ArrowTypeId.Union);
        }
    }
}


