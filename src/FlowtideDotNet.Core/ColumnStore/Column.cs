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
using FlowtideDotNet.Core.ColumnStore.DataColumns;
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
using FlowtideDotNet.Substrait.Relations;
using System.Collections;
using System.Buffers;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO.Hashing;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;

namespace FlowtideDotNet.Core.ColumnStore
{
    /// <summary>
    /// Represents a column of data.
    /// 
    /// It has the following state machine:
    /// Start -> Null column
    /// Add null value -> Null column
    /// Add value -> Value column (single type)
    /// Add different type -> Union column
    /// </summary>
    public class Column : IColumn, IReadOnlyList<IDataValue>
    {
        private IMemoryAllocator? _memoryAllocator;
        private int _nullCounter;
        private IDataColumn? _dataColumn;

        /// <summary>
        /// Null vailidity bitmap must be at this level and not in the data column
        /// since a column could start as a null column without any data.
        /// The type of data that is stored is then unknown.
        /// </summary>
        private BitmapList _validityList;

        /// <summary>
        /// The type of data the column is storing, starts with null
        /// </summary>
        private ArrowTypeId _type = ArrowTypeId.Null;
        private int _disposed;
        private int _rentCounter;
        private int _everRented;
        private bool _handoffSealed;
        private bool _containerPooled;

        internal bool IsContainerPooled => _containerPooled;

        public int ByteSize => GetByteSize();

        public Column()
        {

        }

        internal static Column CreatePooled()
        {
            var col = new Column();
            col._containerPooled = true;
            col._disposed = 1;
            GC.SuppressFinalize(col);
            return col;
        }

        internal IDataColumn? DetachPooledDataColumn()
        {
            var dataColumn = _dataColumn;
            _dataColumn = null;
            return dataColumn;
        }

        internal void Assign(IMemoryAllocator memoryAllocator)
        {
            _memoryAllocator = memoryAllocator;
            _dataColumn = null;
            _nullCounter = 0;
            _type = ArrowTypeId.Null;
            _rentCounter = 0;
            _everRented = 0;
            Volatile.Write(ref _disposed, 0);
            _handoffSealed = false;
        }

        internal void Assign(int nullCounter, IDataColumn? dataColumn, BitmapList validityList, ArrowTypeId type, IMemoryAllocator memoryAllocator)
        {
            _nullCounter = nullCounter;
            _dataColumn = dataColumn;
            // The list is fresh and never used again by the caller.
#pragma warning disable RS0042
            _validityList = validityList;
#pragma warning restore RS0042
            _type = type;
            _memoryAllocator = memoryAllocator;
            _rentCounter = 0;
            _everRented = 0;
            Volatile.Write(ref _disposed, 0);
            _handoffSealed = false;
        }

        /// <summary>
        /// Blocks further writes, called when the column is handed downstream in a batch.
        /// </summary>
        internal void SealForHandoff()
        {
            _handoffSealed = true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ThrowIfSealed([CallerMemberName] string? member = null)
        {
            if (HandoffSeal.Enabled && _handoffSealed)
            {
                HandoffSeal.Throw(nameof(Column), member);
            }
        }

        public static Column Create(IMemoryAllocator memoryAllocator)
        {
            return ColumnFactory.Get(memoryAllocator);
        }

        public static Column Create(int nullCounter, IDataColumn? dataColumn, BitmapList validityList, ArrowTypeId type, IMemoryAllocator memoryAllocator)
        {
            // The factory passes the list on to the column.
#pragma warning disable RS0042
            return ColumnFactory.Get(nullCounter, dataColumn, validityList, type, memoryAllocator);
#pragma warning restore RS0042
        }

        public Column(IMemoryAllocator memoryAllocator)
        {
            _memoryAllocator = memoryAllocator;
        }

        public Column(IMemoryAllocator memoryAllocator, ColumnSizeInfo columnSizeInfo)
        {
            _memoryAllocator = memoryAllocator;
            _validityList = new BitmapList(columnSizeInfo.TotalRows, memoryAllocator);
            switch (columnSizeInfo.DataType)
            {
                case ArrowTypeId.Binary:
                    _dataColumn = new BinaryColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Binary;
                    break;
                case ArrowTypeId.Boolean:
                    _dataColumn = new BoolColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Boolean;
                    break;
                case ArrowTypeId.Decimal128:
                    _dataColumn = new DecimalColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Decimal128;
                    break;
                case ArrowTypeId.Double:
                    _dataColumn = new DoubleColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Double;
                    break;
                case ArrowTypeId.Int64:
                    _dataColumn = new IntegerColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Int64;
                    break;
                case ArrowTypeId.List:
                    _dataColumn = new ListColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.List;
                    break;
                case ArrowTypeId.Map:
                    _dataColumn = new MapColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Map;
                    break;
                case ArrowTypeId.Null:
                    break;
                case ArrowTypeId.String:
                    _dataColumn = new StringColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.String;
                    break;
                case ArrowTypeId.Struct:
                    if (!columnSizeInfo.StructHeader.HasValue)
                    {
                        throw new ArgumentException("Struct column size info must have struct header");
                    }
                    _dataColumn = new StructColumn(columnSizeInfo.StructHeader.Value, memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Struct;
                    break;
                case ArrowTypeId.Timestamp:
                    _dataColumn = new TimestampTzColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Timestamp;
                    break;
                case ArrowTypeId.RowRef:
                    _dataColumn = new RowRefColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.RowRef;
                    break;
                case ArrowTypeId.Union:
                    _dataColumn = new UnionColumn(memoryAllocator, columnSizeInfo);
                    _type = ArrowTypeId.Union;
                    break;
            }
        }

        internal Column(int nullCounter, IDataColumn? dataColumn, BitmapList validityList, ArrowTypeId type, IMemoryAllocator memoryAllocator)
        {
            _nullCounter = nullCounter;
            _dataColumn = dataColumn;
            // The list is fresh and never used again by the caller.
#pragma warning disable RS0042
            _validityList = validityList;
#pragma warning restore RS0042
            _type = type;
            _memoryAllocator = memoryAllocator;
        }

        public int Count
        {
            get
            {
                if (_type == ArrowTypeId.Null)
                {
                    return _nullCounter;
                }
                return _dataColumn!.Count;
            }
        }

        public ArrowTypeId Type => _type;
        IDataColumn IColumn.DataColumn => _dataColumn!;

        internal bool HoldsRowReferences => _dataColumn != null && _dataColumn.HoldsRowReferences;

        internal StructHeader StructHeader => _dataColumn!.StructHeader;

        StructHeader? IColumn.StructHeader => StructHeader;

        public IDataValue this[int index] => GetValueAt(index, default);

        public int NullCounter => _nullCounter;

        /// <summary>
        /// Used only for debugging
        /// </summary>
        /// <returns></returns>
        internal int GetValidityListCount()
        {
            return _validityList.Count;
        }

        private IDataColumn CreateArray<T>(in T value)
            where T : IDataValue
        {
            var type = value.Type;
            Debug.Assert(_memoryAllocator != null);
            switch (type)
            {
                case ArrowTypeId.Struct:
                    return new StructColumn(value.AsStruct.Header, _memoryAllocator);
                default:
                    return CreateArrayByType(type);
            }
        }

        private IDataColumn CreateArrayByType(in ArrowTypeId type)
        {
            Debug.Assert(_memoryAllocator != null);
            switch (type)
            {
                case ArrowTypeId.Int64:
                    return new IntegerColumn(_memoryAllocator);
                case ArrowTypeId.String:
                    return new StringColumn(_memoryAllocator);
                case ArrowTypeId.Boolean:
                    return new BoolColumn(_memoryAllocator);
                case ArrowTypeId.Double:
                    return new DoubleColumn(_memoryAllocator);
                case ArrowTypeId.List:
                    return new ListColumn(_memoryAllocator);
                case ArrowTypeId.Binary:
                    return new BinaryColumn(_memoryAllocator);
                case ArrowTypeId.Map:
                    return new MapColumn(_memoryAllocator);
                case ArrowTypeId.Decimal128:
                    return new DecimalColumn(_memoryAllocator);
                case ArrowTypeId.Union:
                    return new UnionColumn(_memoryAllocator);
                case ArrowTypeId.Timestamp:
                    return new TimestampTzColumn(_memoryAllocator);
                case ArrowTypeId.RowRef:
                    return new RowRefColumn(_memoryAllocator);
                default:
                    throw new NotImplementedException();
            }
        }

        private bool CompareValueType<T>(in T value)
            where T : IDataValue
        {
            if (value.Type != _type)
            {
                return false;
            }
            if (_type == ArrowTypeId.Struct)
            {
                return StructHeader.Equals(value.AsStruct.Header);
            }
            return true;
        }

        public void Add<T>(in T value)
            where T : IDataValue
        {
            ThrowIfSealed();
            if (!CompareValueType(value))
            {
                if (_type == ArrowTypeId.Null)
                {
                    _dataColumn = CreateArray(value);
                    _type = value.Type;

                    // Add null values as undefined values to the array.
                    if (_nullCounter > 0)
                    {
                        for (var i = 0; i < _nullCounter; i++)
                        {
                            _dataColumn.Add(in NullValue.Instance, _memoryAllocator!);
                        }
                        _validityList.Set(Count, _memoryAllocator!);
                    }

                    _dataColumn.Add(value, _memoryAllocator!);
                    return;
                }
                if (_type == ArrowTypeId.Union)
                {
                    // Handle union
                    _dataColumn!.Add(value, _memoryAllocator!);
                    return;
                }
                var index = _dataColumn!.Count;
                if (value.Type == ArrowTypeId.Null)
                {
                    CheckNullInitialization();
                    // Increase null counter
                    _nullCounter++;
                    // Set null bit
                    _validityList.Unset(index, _memoryAllocator!);
                    // Add undefined value to value array
                    _dataColumn.Add(in NullValue.Instance, _memoryAllocator!);
                }
                else
                {
                    // Convert from single buffer to union buffer
                    var unionColumn = ConvertToUnion();
                    _type = ArrowTypeId.Union;
                    var previousColumn = _dataColumn;
                    _dataColumn = unionColumn;
                    previousColumn.Dispose(_memoryAllocator!);
                    _validityList.Clear();
                    _nullCounter = 0;
                    _dataColumn.Add(value, _memoryAllocator!);
                }
            }
            // Same type
            else
            {
                // Check if the current buffer is a null buffer
                if (_type == ArrowTypeId.Null)
                {
                    _nullCounter++;
                }
                else
                {
                    if (_nullCounter > 0)
                    {
                        _validityList.Set(_dataColumn!.Count, _memoryAllocator!);
                    }
                    _dataColumn!.Add(value, _memoryAllocator!);
                }
            }
        }

        private void CheckNullInitialization()
        {
            if (_nullCounter == 0)
            {
                _validityList.Clear();
                _validityList.InsertTrueInRange(0, Count, _memoryAllocator!);
            }
        }

        private UnionColumn ConvertToUnion()
        {
            Debug.Assert(_memoryAllocator != null);
            DataValueContainer dataValueContainer = new DataValueContainer();
            var unionColumn = new UnionColumn(_memoryAllocator);
            try
            {
                for (int i = 0; i < Count; i++)
                {
                    GetValueAt(in i, in dataValueContainer, default);
                    unionColumn.Add(dataValueContainer, _memoryAllocator);
                }
            }
            catch
            {
                // The half built union has no finalizer so we free it here.
                unionColumn.Dispose(_memoryAllocator);
                throw;
            }
            return unionColumn;
        }

        public void InsertAt<T>(in int index, in T value)
            where T : IDataValue
        {
            ThrowIfSealed();
            if (!CompareValueType(value))
            {
                if (_type == ArrowTypeId.Null)
                {
                    _dataColumn = CreateArray(value);
                    _type = value.Type;

                    // Add null values as undefined values to the array.
                    _dataColumn.InsertNullRange(0, _nullCounter, _memoryAllocator!);

                    if (_nullCounter > 0)
                    {
                        _validityList.Unset(Count - 1, _memoryAllocator!);
                        _validityList.InsertAt(index, true, _memoryAllocator!);
                    }

                    _dataColumn.InsertAt(index, value, _memoryAllocator!);
                    return;
                }
                if (_type == ArrowTypeId.Union)
                {
                    // Handle union
                    _dataColumn!.InsertAt(index, value, _memoryAllocator!);
                    return;
                }
                if (value.Type == ArrowTypeId.Null)
                {
                    CheckNullInitialization();
                    // Increase null counter
                    _nullCounter++;
                    // Set null bit
                    _validityList.InsertAt(index, false, _memoryAllocator!);
                    // Add undefined value to value array
                    _dataColumn!.InsertAt(index, in NullValue.Instance, _memoryAllocator!);
                }
                else
                {
                    // Convert from single buffer to union buffer
                    var unionColumn = ConvertToUnion();
                    var previousColumn = _dataColumn;
                    _dataColumn = unionColumn;
                    if (previousColumn != null)
                    {
                        previousColumn.Dispose(_memoryAllocator!);
                    }
                    _type = ArrowTypeId.Union;
                    _validityList.Clear();
                    _nullCounter = 0;
                    _dataColumn.InsertAt(index, value, _memoryAllocator!);
                }
            }
            // Same type
            else
            {
                // Check if the current buffer is a null buffer
                if (_type == ArrowTypeId.Null)
                {
                    _nullCounter++;
                }
                else
                {
                    if (_nullCounter > 0)
                    {
                        _validityList.InsertAt(index, true, _memoryAllocator!);
                    }
                    _dataColumn!.InsertAt(index, value, _memoryAllocator!);
                }
            }
        }

        public void UpdateAt<T>(in int index, in T value)
            where T : IDataValue
        {
            ThrowIfSealed();
            if (_type == ArrowTypeId.Union)
            {
                _dataColumn!.Update<T>(index, value, _memoryAllocator!);
            }
            else if (value.Type == ArrowTypeId.Null)
            {
                // If it is null and being updated to null nothing needs to be updated
                if (_type != ArrowTypeId.Null)
                {
                    CheckNullInitialization();
                    if (_validityList.Get(index))
                    {
                        _validityList.Unset(index, _memoryAllocator!);
                        _nullCounter++;
                    }
                }
            }
            else
            {
                if (_type == ArrowTypeId.Null)
                {
                    _dataColumn = CreateArray(value);
                    _type = value.Type;
                    for (var i = 0; i < _nullCounter; i++)
                    {
                        _dataColumn.Add(in NullValue.Instance, _memoryAllocator!);
                    }
                    _validityList.Unset(Count - 1, _memoryAllocator!);
                }
                if (!CompareValueType(value))
                {
                    var unionColumn = ConvertToUnion();
                    _type = ArrowTypeId.Union;
                    var previousColumn = _dataColumn;
                    _dataColumn = unionColumn;
                    if (previousColumn != null)
                    {
                        previousColumn.Dispose(_memoryAllocator!);
                    }
                    _validityList.Clear();
                    _nullCounter = 0;
                    _dataColumn.Update<T>(index, value, _memoryAllocator!);
                }
                else
                {
                    _dataColumn!.Update<T>(index, value, _memoryAllocator!);

                    // Set to not null
                    if (_nullCounter > 0 &&
                        !_validityList.Get(index))
                    {
                        _validityList.Set(index, _memoryAllocator!);
                        _nullCounter--;
                    }
                }
            }
        }

        public void RemoveAt(in int index)
        {
            ThrowIfSealed();
            if (_nullCounter > 0)
            {
                if (_type == ArrowTypeId.Null)
                {
                    _nullCounter--;
                }
                else
                {
                    if (!_validityList.Get(index))
                    {
                        _nullCounter--;
                    }
                    _validityList.RemoveAt(index);
                }
            }
            if (_dataColumn != null)
            {
                _dataColumn!.RemoveAt(in index, _memoryAllocator!);
            }
        }

        public void RemoveRange(in int index, in int count)
        {
            ThrowIfSealed();
            if (count == 0)
            {
                return;
            }
            if (_nullCounter > 0)
            {
                if (_type == ArrowTypeId.Null)
                {
                    _nullCounter -= count;
                }
                else
                {
                    _nullCounter -= _validityList.CountFalseInRange(index, count);
                    _validityList.RemoveRange(index, count);
                }
            }
            if (_dataColumn != null)
            {
                _dataColumn!.RemoveRange(index, count, _memoryAllocator!);
            }
        }

        public IDataValue GetValueAt(in int index, in ReferenceSegment? child)
        {
            if (_nullCounter > 0)
            {
                if (_type == ArrowTypeId.Null)
                {
                    return NullValue.Instance;
                }
                else if (!_validityList.Get(index))
                {
                    return NullValue.Instance;
                }
            }
            return _dataColumn!.GetValueAt(index, child);
        }

        public ArrowTypeId GetTypeAt(in int index, in ReferenceSegment? child)
        {
            if (_type == ArrowTypeId.Union)
            {
                return _dataColumn!.GetTypeAt(index, child);
            }
            if (_nullCounter > 0)
            {
                if (_type == ArrowTypeId.Null)
                {
                    return ArrowTypeId.Null;
                }
                else if (!_validityList.Get(index))
                {
                    return ArrowTypeId.Null;
                }
            }
            return _type;
        }

        public void GetValueAt(in int index, in DataValueContainer dataValueContainer, in ReferenceSegment? child)
        {

            if (_nullCounter > 0)
            {
                if (_type == ArrowTypeId.Null)
                {
                    dataValueContainer._type = ArrowTypeId.Null;
                    return;
                }
                else if (!_validityList.Get(index))
                {
                    dataValueContainer._type = ArrowTypeId.Null;
                    return;
                }
            }

            Debug.Assert(_dataColumn != null, $"{nameof(_dataColumn)} is null");
            _dataColumn.GetValueAt(in index, in dataValueContainer, child);
        }

        public int CompareTo<T>(in int index, in T dataValue, in ReferenceSegment? child)
            where T : IDataValue
        {
            if (child != null && !HasFields())
            {
                // Only structs and maps have fields, others read as a missing field
                return ArrowTypeId.Null - dataValue.Type;
            }
            if (dataValue.Type == _type)
            {
                if (_type == ArrowTypeId.Null)
                {
                    return 0;
                }
                if (_nullCounter > 0)
                {
                    return _dataColumn!.CompareTo(index, in dataValue, child, in _validityList);
                }
                return _dataColumn!.CompareTo(index, in dataValue, child, in BitmapList.None);
            }
            else if (_type == ArrowTypeId.Union)
            {
                return _dataColumn!.CompareTo(index, dataValue, child, default);
            }
            else if (child != null)
            {
                // The value belongs to a field, not to the column type
                if (_nullCounter > 0)
                {
                    return _dataColumn!.CompareTo(index, in dataValue, child, in _validityList);
                }
                return _dataColumn!.CompareTo(index, in dataValue, child, in BitmapList.None);
            }
            else
            {
                // A null row sorts before every other type
                if (_nullCounter > 0 && !_validityList.Get(index))
                {
                    return ArrowTypeId.Null - dataValue.Type;
                }
                if (dataValue.IsNull)
                {
                    return 1;
                }
                return _type - dataValue.Type;
            }
        }

        // Finds the typed column and row behind a row, null for a null value
        private static bool TryResolve(IColumn column, int index, out IDataColumn? data, out int row)
        {
            data = null;
            row = index;
            if (column is ColumnWithOffset view)
            {
                row = view.Offsets.Get(index);
                if (row == ColumnWithOffset.NullValueIndex)
                {
                    return true;
                }
                column = view.InnerColumn;
            }
            if (column is not Column typed)
            {
                return false;
            }
            if (typed._type == ArrowTypeId.Null || (typed._nullCounter > 0 && !typed._validityList.Get(row)))
            {
                return true;
            }
            data = typed._dataColumn;
            if (data is UnionColumn union)
            {
                data = union.Resolve(row, out row);
            }
            return true;
        }

        public int CompareTo(in IColumn otherColumn, in int thisIndex, in int otherIndex)
        {
            if (otherColumn.Type == _type)
            {
                if (_type == ArrowTypeId.Null)
                {
                    return 0;
                }

                // Check null values in both columns before comparing data.
                // Null values are tracked via validity bitmaps in Column,
                // but the data column's CompareTo(IDataColumn, ...) does not
                // check them, so we must handle nulls here.
                bool thisIsNull = false;
                bool otherIsNull = false;

                if (_nullCounter > 0)
                {
                    thisIsNull = !_validityList.Get(thisIndex);
                }

                int resolvedOtherIndex = otherIndex;
                IDataColumn resolvedOtherDataColumn;
                Column? resolvedOtherColumn = null;

                if (otherColumn is Column otherCol)
                {
                    resolvedOtherDataColumn = otherCol._dataColumn!;
                    resolvedOtherColumn = otherCol;
                }
                else if (otherColumn is ColumnWithOffset otherOffset)
                {
                    resolvedOtherIndex = otherOffset.Offsets.Get(otherIndex);
                    resolvedOtherDataColumn = otherOffset.InnerColumn.DataColumn!;
                    resolvedOtherColumn = otherOffset.InnerColumn as Column;

                    if (resolvedOtherIndex == ColumnWithOffset.NullValueIndex)
                    {
                        otherIsNull = true;
                    }
                }
                else
                {
                    // Fallback for other IColumn implementations
                    var thisVal = GetValueAt(thisIndex, default);
                    var otherVal = otherColumn.GetValueAt(otherIndex, default);
                    return Comparers.DataValueComparer.CompareTo(thisVal, otherVal);
                }

                if (!otherIsNull && resolvedOtherColumn != null && resolvedOtherColumn._nullCounter > 0)
                {
                    otherIsNull = !resolvedOtherColumn._validityList.Get(resolvedOtherIndex);
                }

                // A union keeps its nulls inside the union column
                if (otherIsNull && _type == ArrowTypeId.Union)
                {
                    thisIsNull = _dataColumn!.GetTypeAt(thisIndex, default) == ArrowTypeId.Null;
                }

                if (thisIsNull || otherIsNull)
                {
                    if (thisIsNull && otherIsNull) return 0;
                    return thisIsNull ? -1 : 1; // null < non-null
                }

                return _dataColumn!.CompareTo(resolvedOtherDataColumn, thisIndex, resolvedOtherIndex);
            }
            // Check if any of the columns are unions, if so fetch the value and compare it
            else if (_type == ArrowTypeId.Union || otherColumn.Type == ArrowTypeId.Union)
            {
                // Typed column against typed column, no value is taken out
                if (TryResolve(this, thisIndex, out var left, out int leftIndex) && TryResolve(otherColumn, otherIndex, out var right, out int rightIndex))
                {
                    if (left == null || right == null)
                    {
                        return left == null && right == null ? 0 : (left == null ? -1 : 1);
                    }
                    if (left.Type != right.Type)
                    {
                        return left.Type - right.Type;
                    }
                    return left.CompareTo(right, leftIndex, rightIndex);
                }
                var otherValue = otherColumn.GetValueAt(otherIndex, default);
                return CompareTo(thisIndex, otherValue, default);
            }
            else
            {
                return GetTypeAt(thisIndex, default) - otherColumn.GetTypeAt(otherIndex, default);
            }
        }

        public (int, int) SearchBoundries<T>(in T value, in int start, in int end, in ReferenceSegment? child, bool desc = false)
            where T : IDataValue
        {
            if (child != null && !HasFields())
            {
                // A missing field is null, same as an all null column
                if (value.Type == ArrowTypeId.Null)
                {
                    return start <= end ? (start, end) : (~start, ~start);
                }
                var nextIndex = end + 1;
                return (~nextIndex, ~nextIndex);
            }
            if (_type == value.Type)
            {
                if (_type == ArrowTypeId.Null)
                {
                    if (_nullCounter > 0)
                    {
                        return (start, end);
                    }
                    return (~start, ~start);
                }
                // TODO: Check if there is any null values, if so null bitmap must be passed in.
                if (_nullCounter > 0)
                {
                    if (!desc)
                    {
                        return BoundarySearch.SearchBoundriesForDataColumn(in _dataColumn!, in value, in start, end, child, _validityList);
                    }
                    else
                    {
                        return BoundarySearch.SearchBoundriesForDataColumnDesc(in _dataColumn!, in value, in start, end, child, _validityList);
                    }

                }
                return _dataColumn!.SearchBoundries(in value, in start, in end, child, desc);
            }
            else if (_type == ArrowTypeId.Union)
            {
                return _dataColumn!.SearchBoundries(in value, in start, in end, child, desc);
            }
            else if (_type == ArrowTypeId.Null)
            {
                var compareValue = _type.CompareTo(value.Type);
                var index = end + 1;
                return compareValue < 0 ? (~index, ~index) : (~start, ~start);
            }
            else if (child != null)
            {
                if (_nullCounter > 0)
                {
                    return BoundarySearch.SearchBoundriesForDataColumn(in _dataColumn!, in value, in start, end, child, _validityList);
                }
                return _dataColumn!.SearchBoundries(in value, in start, in end, child, desc);
            }
            else if (_nullCounter > 0 && value.Type == ArrowTypeId.Null)
            {
                if (!desc)
                {
                    return BoundarySearch.SearchBoundriesForDataColumn(in _dataColumn!, in value, in start, end, child, _validityList);
                }
                else
                {
                    return BoundarySearch.SearchBoundriesForDataColumnDesc(in _dataColumn!, in value, in start, end, child, _validityList);
                }
            }
            else
            {
                var compareValue = _type.CompareTo(value.Type);
                if (compareValue < 0)
                {
                    var index = end + 1;
                    return (~index, ~index);
                }
                else if (_nullCounter > 0 && !desc)
                {
                    // Nulls sort first, the value goes after them
                    var index = FirstNonNull(start, end);
                    return (~index, ~index);
                }
                else
                {
                    return (~start, ~start);
                }
            }
        }

        // Union rows can be structs or maps
        private bool HasFields()
        {
            return _type == ArrowTypeId.Struct || _type == ArrowTypeId.Map || _type == ArrowTypeId.Union;
        }

        // Nulls are a prefix of a sorted range
        private int FirstNonNull(int start, int end)
        {
            int low = start;
            int high = end + 1;
            while (low < high)
            {
                int mid = low + ((high - low) >> 1);
                if (_validityList.Get(mid))
                {
                    high = mid;
                }
                else
                {
                    low = mid + 1;
                }
            }
            return low;
        }

        public (IArrowArray, IArrowType) ToArrowArray()
        {
            if (_type == ArrowTypeId.Null)
            {
                return (new Apache.Arrow.NullArray(Count), NullType.Default);
            }

            var nullBuffer = new ArrowBuffer(_validityList.MemorySlice);
            return _dataColumn!.ToArrowArray(nullBuffer, _nullCounter);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                // The data column and the structs have no finalizers so we free them here.
                if (_memoryAllocator != null)
                {
                    _validityList.Dispose(_memoryAllocator);
                    if (_dataColumn != null)
                    {
                        _dataColumn.Dispose(_memoryAllocator);
                    }
                }
                if (disposing && !_containerPooled)
                {
                    ColumnFactory.Return(this);
                }
            }
        }

        internal bool DisposeForPool()
        {
            if (Volatile.Read(ref _everRented) != 0)
            {
                _containerPooled = false;
                return false;
            }
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                _containerPooled = false;
                return false;
            }
            if (_memoryAllocator != null)
            {
                _validityList.Dispose(_memoryAllocator);
                if (_dataColumn != null)
                {
                    _dataColumn.Dispose(_memoryAllocator);
                }
            }
            if (_dataColumn is not (IntegerColumn or StringColumn or DoubleColumn or DecimalColumn or TimestampTzColumn or BinaryColumn or BoolColumn or RowRefColumn))
            {
                _dataColumn = null;
            }
            _memoryAllocator = null;
            _nullCounter = 0;
            _type = ArrowTypeId.Null;
            _rentCounter = 0;
            _handoffSealed = false;
            return true;
        }

        public void Rent(int count)
        {
            if (count > 0 && _containerPooled && Interlocked.Exchange(ref _everRented, 1) == 0)
            {
                GC.ReRegisterForFinalize(this);
            }
            Interlocked.Add(ref _rentCounter, count);
        }

        public void Return()
        {
            var result = Interlocked.Decrement(ref _rentCounter);

            if (result <= 0)
            {
                Dispose();
            }
        }

        ~Column()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: false);
        }

        public void Dispose()
        {
            // Do not change this code. Put cleanup code in 'Dispose(bool disposing)' method
            Dispose(disposing: true);
            GC.SuppressFinalize(this);
        }

        public void Clear()
        {
            ThrowIfSealed();
            if (_nullCounter > 0)
            {
                _validityList.Clear();
                _nullCounter = 0;
            }
            if (_dataColumn != null)
            {
                _dataColumn.Clear(_memoryAllocator!);
            }
        }

        public void AddToNewList<T>(in T value) where T : IDataValue
        {
            ThrowIfSealed();
            if (_type == ArrowTypeId.List)
            {
                _dataColumn!.AddToNewList(value, _memoryAllocator!);
            }
            else if (_type == ArrowTypeId.Null)
            {
                CheckNullInitialization();
                _dataColumn = CreateArray(ListValue.Empty);
                _type = ArrowTypeId.List;

                // Add null values as undefined values to the array.
                for (var i = 0; i < _nullCounter; i++)
                {
                    _dataColumn.Add(in NullValue.Instance, _memoryAllocator!);
                }
                _dataColumn.AddToNewList(value, _memoryAllocator!);
            }
            else if (_type == ArrowTypeId.Union)
            {
                _dataColumn!.AddToNewList(value, _memoryAllocator!);
            }
            else
            {
                var unionColumn = ConvertToUnion();
                _type = ArrowTypeId.Union;
                var previousColumn = _dataColumn;
                _dataColumn = unionColumn;
                if (previousColumn != null)
                {
                    previousColumn.Dispose(_memoryAllocator!);
                }
                _validityList.Clear();
                _nullCounter = 0;
                _dataColumn.AddToNewList(value, _memoryAllocator!);
            }

        }

        public int EndNewList()
        {
            ThrowIfSealed();
            if (_type == ArrowTypeId.List)
            {
                return _dataColumn!.EndNewList(_memoryAllocator!);
            }
            else if (_type == ArrowTypeId.Null)
            {
                CheckNullInitialization();
                _dataColumn = CreateArray(ListValue.Empty);
                _type = ArrowTypeId.List;

                // Add null values as undefined values to the array.
                for (var i = 0; i < _nullCounter; i++)
                {
                    _dataColumn.Add(in NullValue.Instance, _memoryAllocator!);
                }
                return _dataColumn!.EndNewList(_memoryAllocator!);
            }
            else if (_type == ArrowTypeId.Union)
            {
                return _dataColumn!.EndNewList(_memoryAllocator!);
            }
            else
            {
                var unionColumn = ConvertToUnion();
                _type = ArrowTypeId.Union;
                var previousColumn = _dataColumn;
                _dataColumn = unionColumn;
                if (previousColumn != null)
                {
                    previousColumn.Dispose(_memoryAllocator!);
                }
                _validityList.Clear();
                _nullCounter = 0;
                return _dataColumn!.EndNewList(_memoryAllocator!);
            }
        }

        internal int GetNullCount()
        {
            return _nullCounter;
        }

        public int GetByteSize(int start, int end)
        {
            if (_type == ArrowTypeId.Null)
            {
                return 0;
            }

            return _dataColumn!.GetByteSize(start, end) + _validityList.GetByteSize(start, end);
        }

        public int GetByteSize()
        {
            if (_type == ArrowTypeId.Null)
            {
                return 0;
            }
            return _dataColumn!.GetByteSize() + _validityList.GetByteSize(0, Count - 1);
        }

        public void GetPrefixSumByteSizes(ReadOnlySpan<int> indices, Span<int> sizes)
        {
            if (_type == ArrowTypeId.Null)
            {
                return;
            }
            _dataColumn!.GetPrefixSumByteSizes(indices, sizes);
            _validityList.GetPrefixSumByteSizes(indices, sizes);
        }

        // Adds only the bytes of the null bits
        internal void GetValidityPrefixSumByteSizes(ReadOnlySpan<int> indices, Span<int> sizes)
        {
            if (_type == ArrowTypeId.Null)
            {
                return;
            }
            _validityList.GetPrefixSumByteSizes(indices, sizes);
        }

        private bool CompareOtherColumnType(Column otherColumn)
        {
            if (_type != otherColumn.Type)
            {
                return false;
            }
            if (_type == ArrowTypeId.Struct)
            {
                return StructHeader.Equals(otherColumn.StructHeader);
            }
            return true;
        }

        public void InsertNullRange(int index, int count)
        {
            ThrowIfSealed();
            if (_type == ArrowTypeId.Null)
            {
                _nullCounter += count;
                return;
            }
            // A union keeps its nulls inside the union column
            if (_type == ArrowTypeId.Union)
            {
                _dataColumn!.InsertNullRange(index, count, _memoryAllocator!);
                return;
            }
            if (_nullCounter > 0)
            {
                _validityList.InsertFalseInRange(index, count, _memoryAllocator!);
                _nullCounter += count;
            }
            else
            {
                CheckNullInitialization();
                _validityList.InsertFalseInRange(index, count, _memoryAllocator!);
                _nullCounter += count;
            }
            if (_dataColumn != null)
            {
                _dataColumn.InsertNullRange(index, count, _memoryAllocator!);
            }
        }

        public void InsertRangeFrom(int index, IColumn otherColumn, int start, int count)
        {
            ThrowIfSealed();
            if (count == 0)
            {
                return;
            }
            if (otherColumn is Column column)
            {

                if (CompareOtherColumnType(column))
                {
                    if (_type == ArrowTypeId.Null)
                    {
                        // Both columns are null, just add null count
                        _nullCounter += count;
                        return;
                    }
                    if (_type == ArrowTypeId.Union)
                    {
                        Debug.Assert(_dataColumn != null);
                        Debug.Assert(column._dataColumn != null);
                        if (column._nullCounter > 0)
                    {
                        _dataColumn.InsertRangeFrom(index, column._dataColumn, start, count, in column._validityList, _memoryAllocator!);
                    }
                    else
                    {
                        _dataColumn.InsertRangeFrom(index, column._dataColumn, start, count, in BitmapList.None, _memoryAllocator!);
                    }
                        return;
                    }

                    if (_nullCounter > 0 || column._nullCounter > 0)
                    {
                        if (_nullCounter > 0 && column._nullCounter > 0)
                        {

                            _validityList.InsertRangeFrom(index, column._validityList, start, count, _memoryAllocator!);
                            _nullCounter += column._validityList.CountFalseInRange(start, count);
                        }
                        else if (_nullCounter > 0)
                        {

                            // Set entire range as not null, no need to update null counter since nothing is null in the copy
                            _validityList.InsertTrueInRange(index, count, _memoryAllocator!);
                        }
                        else // Incoming contain null but this column does not
                        {

                            // check so all existing values are set as not null
                            CheckNullInitialization();

                            // Insert the range from the other columns validity list
                            _validityList.InsertRangeFrom(index, column._validityList, start, count, _memoryAllocator!);
                            // Count how many are null in the range
                            _nullCounter = column._validityList.CountFalseInRange(start, count);
                        }
                    }

                    Debug.Assert(_dataColumn != null);
                    Debug.Assert(column._dataColumn != null);
                    // Insert the actual data
                    if (column._nullCounter > 0)
                    {
                        _dataColumn.InsertRangeFrom(index, column._dataColumn, start, count, in column._validityList, _memoryAllocator!);
                    }
                    else
                    {
                        _dataColumn.InsertRangeFrom(index, column._dataColumn, start, count, in BitmapList.None, _memoryAllocator!);
                    }
                }
                else
                {
                    if (_type == ArrowTypeId.Null)
                    {
                        if (otherColumn.Type == ArrowTypeId.Struct)
                        {
                            if (otherColumn.StructHeader == null)
                            {
                                throw new InvalidOperationException("Struct header is null, cannot create struct column.");
                            }
                            Debug.Assert(_memoryAllocator != null);
                            _dataColumn = new StructColumn(otherColumn.StructHeader.Value, _memoryAllocator);
                        }
                        else
                        {
                            _dataColumn = CreateArrayByType(otherColumn.Type);
                        }

                        _type = otherColumn.Type;

                        if (_type == ArrowTypeId.Union)
                        {
                            _dataColumn.InsertNullRange(0, _nullCounter, _memoryAllocator!);
                            _validityList.Clear();
                            _nullCounter = 0;
                        }

                        // Add null values as undefined values to the array.
                        if (_nullCounter > 0)
                        {
                            _dataColumn.InsertNullRange(0, _nullCounter, _memoryAllocator!);
                            _validityList.Unset(Count - 1, _memoryAllocator!);
                        }
                        // Check if we need to copy over null values
                        if (column._nullCounter > 0 || _nullCounter > 0)
                        {
                            if (column._nullCounter > 0)
                            {
                                _validityList.InsertRangeFrom(index, column._validityList, start, count, _memoryAllocator!);
                                _nullCounter += column._validityList.CountFalseInRange(start, count);
                            }
                            else
                            {
                                _validityList.InsertTrueInRange(index, count, _memoryAllocator!);
                            }
                        }
                    }
                    else if (column.Type == ArrowTypeId.Null)
                    {
                        Debug.Assert(_dataColumn != null);
                        if (_type != ArrowTypeId.Union)
                        {
                            CheckNullInitialization();
                            _validityList.InsertFalseInRange(index, count, _memoryAllocator!);
                            _nullCounter += count;
                        }
                        _dataColumn.InsertNullRange(index, count, _memoryAllocator!);
                        return;
                    }
                    else if (_type != ArrowTypeId.Union)
                    {
                        Debug.Assert(_dataColumn != null);

                        // Convert the column into a union column since the types differ and this is not a union column
                        var unionColumn = ConvertToUnion();
                        _type = ArrowTypeId.Union;
                        var previousColumn = _dataColumn;
                        _dataColumn = unionColumn;
                        previousColumn.Dispose(_memoryAllocator!);
                        _validityList.Clear();
                        _nullCounter = 0;
                    }

                    Debug.Assert(_dataColumn != null);
                    Debug.Assert(column._dataColumn != null);

                    // Insert the data into the union column
                    if (column._nullCounter > 0)
                    {
                        _dataColumn.InsertRangeFrom(index, column._dataColumn, start, count, in column._validityList, _memoryAllocator!);
                    }
                    else
                    {
                        _dataColumn.InsertRangeFrom(index, column._dataColumn, start, count, in BitmapList.None, _memoryAllocator!);
                    }
                }
            }
            else if (otherColumn is ColumnWithOffset columnWithOffset)
            {
                bool contiguous = true;
                var offsets = columnWithOffset.Offsets;
                if (count > 0)
                {
                    int firstOffset = offsets.Get(start);
                    if (firstOffset == ColumnWithOffset.NullValueIndex)
                    {
                        contiguous = false;
                    }
                    else
                    {
                        for (int i = 1; i < count; i++)
                        {
                            if (offsets.Get(start + i) != firstOffset + i)
                            {
                                contiguous = false;
                                break;
                            }
                        }
                    }

                    if (contiguous)
                    {
                        InsertRangeFrom(index, columnWithOffset.InnerColumn, firstOffset, count);
                    }
                    else
                    {
                        for (int i = 0; i < count; i++)
                        {
                            var val = otherColumn.GetValueAt(start + i, default);
                            InsertAt(index + i, val);
                        }
                    }
                }
            }
            else
            {
                for (int i = 0; i < count; i++)
                {
                    var val = otherColumn.GetValueAt(start + i, default);
                    InsertAt(index + i, val);
                }
            }
        }

        private IEnumerable<IDataValue> GetEnumerable()
        {
            for (var i = 0; i < Count; i++)
            {
                yield return GetValueAt(i, default);
            }
        }

        public IEnumerator<IDataValue> GetEnumerator()
        {
            return GetEnumerable().GetEnumerator();
        }

        IEnumerator IEnumerable.GetEnumerator()
        {
            return GetEnumerable().GetEnumerator();
        }

        public void WriteToJson(ref readonly Utf8JsonWriter writer, in int index)
        {

            if (_nullCounter > 0)
            {
                if (_type == ArrowTypeId.Null)
                {
                    writer.WriteNullValue();
                    return;
                }
                if (!_validityList.Get(index))
                {
                    writer.WriteNullValue();
                    return;
                }
            }

            _dataColumn!.WriteToJson(in writer, index);
        }

        public Column Copy(IMemoryAllocator memoryAllocator)
        {
            var dataColumnCopy = _dataColumn?.Copy(memoryAllocator);
            try
            {
                return new Column(_nullCounter, dataColumnCopy, _validityList.Copy(memoryAllocator), _type, memoryAllocator);
            }
            catch
            {
                // The copy has no finalizer so we free it here.
                dataColumnCopy?.Dispose(memoryAllocator);
                throw;
            }
        }

        public void AddToHash(in int index, ReferenceSegment? child, NonCryptographicHashAlgorithm hashAlgorithm)
        {
            if (_nullCounter > 0)
            {
                if (_type == ArrowTypeId.Null || !_validityList.Get(index))
                {
                    hashAlgorithm.Append(ByteArrayUtils.nullBytes);
                    return;
                }
            }
            _dataColumn!.AddToHash(index, child, hashAlgorithm);
        }

        // Adds each row's identity hash to its hash
        internal void AddToIdentityHash(int start, Span<ulong> hashes)
        {
            if (_type == ArrowTypeId.Null)
            {
                for (int i = 0; i < hashes.Length; i++)
                {
                    hashes[i] = RowIdentityHash.AddNull(hashes[i]);
                }
                return;
            }
            if (_nullCounter == 0)
            {
                if (!_dataColumn!.AddToIdentityHash(start, hashes))
                {
                    for (int i = 0; i < hashes.Length; i++)
                    {
                        hashes[i] = _dataColumn.AddToIdentityHash(start + i, hashes[i]);
                    }
                }
                return;
            }
            int row = 0;
            while (row < hashes.Length)
            {
                if (!_validityList.Get(start + row))
                {
                    hashes[row] = RowIdentityHash.AddNull(hashes[row]);
                    row++;
                    continue;
                }
                int end = row + 1;
                while (end < hashes.Length && _validityList.Get(start + end))
                {
                    end++;
                }
                if (!_dataColumn!.AddToIdentityHash(start + row, hashes.Slice(row, end - row)))
                {
                    for (int i = row; i < end; i++)
                    {
                        hashes[i] = _dataColumn.AddToIdentityHash(start + i, hashes[i]);
                    }
                }
                row = end;
            }
        }

        // Adds the identity hash of one row to a hash
        internal ulong AddToIdentityHash(int index, ulong hash)
        {
            if (_type == ArrowTypeId.Null || (_nullCounter > 0 && !_validityList.Get(index)))
            {
                return RowIdentityHash.AddNull(hash);
            }
            return _dataColumn!.AddToIdentityHash(index, hash);
        }

        public void AppendToXxHash32(ReadOnlySpan<int> indices, ReferenceSegment? child, Span<Xxh32RowState> states, Span<int> scratch)
        {
            if (_nullCounter > 0)
            {
                // Scratch can be = to indices, so we have to be careful iterating here
                bool valueExist = false;
                for (int i = 0; i < indices.Length; i++)
                {
                    var idx = indices[i];
                    if (idx == -1)
                    {
                        scratch[i] = -1;
                        continue;
                    }
                    if (_type == ArrowTypeId.Null || !_validityList.Get(idx))
                    {
                        XxHash32Implementation.Append(ByteArrayUtils.nullBytes, ref states[i]);
                        // we need to use -1 as a null value indicator to not reshuffle states, -1 is handled in the data columns
                        scratch[i] = -1;
                    }
                    else
                    {
                        scratch[i] = idx;
                        valueExist = true;
                    }
                }
                if (valueExist)
                {
                    _dataColumn!.AppendToXxHash32(scratch.Slice(0, indices.Length), child, states);
                }
            }
            else
            {
                _dataColumn!.AppendToXxHash32(indices, child, states);
            }
        }

        public void AppendXxHash32Single(int index, ReferenceSegment? child, ref Xxh32RowState state)
        {
            if (_nullCounter > 0 && (_type == ArrowTypeId.Null || !_validityList.Get(index)))
            {
                XxHash32Implementation.AppendByte(0, ref state);
                return;
            }
            _dataColumn!.AppendXxHash32Single(index, child, ref state);
        }

        public void ToXxHash32(ReadOnlySpan<int> indices, ReferenceSegment? child, Span<uint> destination, Span<int> scratch)
        {
            if (_nullCounter > 0)
            {
                // Scratch can be = to indices, so we have to be careful iterating here
                bool valueExist = false;
                for (int i = 0; i < indices.Length; i++)
                {
                    var idx = indices[i];
                    if (idx == -1)
                    {
                        scratch[i] = -1;
                        continue;
                    }
                    if (_type == ArrowTypeId.Null || !_validityList.Get(idx))
                    {
                        destination[i] = XxHash32Implementation.HashNullByte();
                        scratch[i] = -1;
                    }
                    else
                    {
                        scratch[i] = idx;
                        valueExist = true;
                    }
                }
                if (valueExist)
                {
                    _dataColumn!.ToXxHash32(scratch.Slice(0, indices.Length), child, destination);
                }
            }
            else
            {
                _dataColumn!.ToXxHash32(indices, child, destination);
            }
        }

        internal int CreateSchemaField(ref ArrowSerializer arrowSerializer, int emptyStringPointer, Span<int> pointerStack)
        {
            if (_type == ArrowTypeId.Null)
            {
                var nullTypePointer = arrowSerializer.AddNullType();
                return arrowSerializer.CreateField(emptyStringPointer, true, Serialization.ArrowType.Null, nullTypePointer);
            }

            return _dataColumn!.CreateSchemaField(ref arrowSerializer, emptyStringPointer, pointerStack);
        }

        int IColumn.CreateSchemaField(ref ArrowSerializer arrowSerializer, int emptyStringPointer, Span<int> pointerStack)
        {
            return CreateSchemaField(ref arrowSerializer, emptyStringPointer, pointerStack);
        }

        public SerializationEstimation GetSerializationEstimate()
        {
            if (_type == ArrowTypeId.Null)
            {
                return new SerializationEstimation(1, 0, sizeof(int));
            }

            var estimate = _dataColumn!.GetSerializationEstimate();
            return new SerializationEstimation(estimate.fieldNodeCount, 1 + estimate.bufferCount, estimate.bodyLength + _validityList.GetByteSize(0, Count - 1));
        }

        void IColumn.AddFieldNodes(ref ArrowSerializer arrowSerializer)
        {
            AddFieldNodes(ref arrowSerializer);
        }

        internal void AddFieldNodes(ref ArrowSerializer arrowSerializer)
        {
            if (_type == ArrowTypeId.Null)
            {
                arrowSerializer.CreateFieldNode(_nullCounter, _nullCounter);
                return;
            }

            _dataColumn!.AddFieldNodes(ref arrowSerializer, _nullCounter);
        }

        void IColumn.AddBuffers(ref ArrowSerializer arrowSerializer)
        {
            AddBuffers(ref arrowSerializer);
        }

        internal void AddBuffers(ref ArrowSerializer arrowSerializer)
        {
            if (_type == ArrowTypeId.Null)
            {
                return;
            }
            if (_type != ArrowTypeId.Union)
            {
                // Union does not have a validity bitmap in apache arrow
                arrowSerializer.AddBufferForward(_validityList.SlicedSpan.Length);
            }

            _dataColumn!.AddBuffers(ref arrowSerializer);
        }

        void IColumn.WriteDataToBuffer(ref ArrowDataWriter dataWriter)
        {
            this.WriteDataToBuffer(ref dataWriter);
        }

        internal void WriteDataToBuffer(ref ArrowDataWriter dataWriter)
        {
            if (_type == ArrowTypeId.Null)
            {
                return;
            }

            if (_type != ArrowTypeId.Union)
            {
                // Union does not have a validity bitmap in apache arrow
                if (_nullCounter == 0)
                {
                    // write an empty buffer if there is no null values
                    dataWriter.WriteArrowBuffer(Span<byte>.Empty);
                }
                else
                {
                    dataWriter.WriteArrowBuffer(_validityList.SlicedSpan);
                }
            }

            _dataColumn!.WriteDataToBuffer(ref dataWriter);
        }

        public void InsertFrom(IColumn column, ref readonly ReadOnlySpan<int> sortedLookup, ref readonly ReadOnlySpan<int> insertPositions, in int lookupNullIndex)
        {
            ThrowIfSealed();

            if (column is Column other)
            {
                int count = sortedLookup.Length;
                if (count == 0) return;

                if (CompareOtherColumnType(other))
                {
                    if (_type == ArrowTypeId.Null)
                    {
                        // Both columns are null, just add null count
                        _nullCounter += count;
                        return;
                    }
                    if (_type == ArrowTypeId.Union)
                    {
                        Debug.Assert(_dataColumn != null);
                        Debug.Assert(other._dataColumn != null);
                        _dataColumn.InsertFrom(in other._dataColumn, in sortedLookup, in insertPositions, lookupNullIndex, _memoryAllocator!);
                        return;
                    }

                    // Same non-null, non-union type
                    // Handle validity list
                    int incomingNullCount = 0;
                    for (int i = 0; i < count; i++)
                    {
                        var idx = sortedLookup[i];
                        if (idx == lookupNullIndex)
                        {
                            incomingNullCount++;
                        }
                        else if (other._nullCounter > 0 && !other._validityList.Get(idx))
                        {
                            incomingNullCount++;
                        }
                    }

                    if (_nullCounter > 0 || incomingNullCount > 0)
                    {
                        if (_nullCounter == 0)
                        {
                            CheckNullInitialization();
                        }

                        if (incomingNullCount > 0)
                        {
                            if (other._nullCounter > 0)
                            {
                                _validityList.InsertFrom(in other._validityList, in sortedLookup, in insertPositions, lookupNullIndex, _memoryAllocator!);
                            }
                            else
                            {
                                _validityList.InsertConstantFrom(true, insertPositions, _memoryAllocator!);
                                for (int i = 0; i < count; i++)
                                {
                                    if (sortedLookup[i] == lookupNullIndex)
                                    {
                                        _validityList.Unset(insertPositions[i] + i, _memoryAllocator!);
                                    }
                                }
                            }
                            _nullCounter += incomingNullCount;
                        }
                        else
                        {
                            // This has nulls, other doesn't — insert all as valid
                            _validityList.InsertConstantFrom(true, insertPositions, _memoryAllocator!);
                        }
                    }

                    Debug.Assert(_dataColumn != null);
                    Debug.Assert(other._dataColumn != null);
                    _dataColumn.InsertFrom(in other._dataColumn, in sortedLookup, in insertPositions, lookupNullIndex, _memoryAllocator!);
                }
                else
                {
                    if (_type == ArrowTypeId.Null)
                    {
                        if (other.Type == ArrowTypeId.Struct)
                        {
                            if (column.StructHeader == null)
                            {
                                throw new InvalidOperationException("Struct header is null, cannot create struct column.");
                            }
                            Debug.Assert(_memoryAllocator != null);
                            _dataColumn = new StructColumn(column.StructHeader.Value, _memoryAllocator);
                        }
                        else
                        {
                            _dataColumn = CreateArrayByType(other.Type);
                        }

                        _type = other.Type;

                        if (_type == ArrowTypeId.Union)
                        {
                            _dataColumn.InsertNullRange(0, _nullCounter, _memoryAllocator!);
                            _validityList.Clear();
                            _nullCounter = 0;
                        }

                        // Add null values as undefined values to the array
                        if (_nullCounter > 0)
                        {
                            _dataColumn.InsertNullRange(0, _nullCounter, _memoryAllocator!);
                            _validityList.Unset(Count - 1, _memoryAllocator!);
                        }

                        // Handle validity bitmap for the inserted elements
                        int incomingNullCount = 0;
                        for (int i = 0; i < count; i++)
                        {
                            var idx = sortedLookup[i];
                            if (idx == lookupNullIndex)
                            {
                                incomingNullCount++;
                            }
                            else if (other._nullCounter > 0 && !other._validityList.Get(idx))
                            {
                                incomingNullCount++;
                            }
                        }

                        // A union keeps its nulls inside the union column
                        if (_type != ArrowTypeId.Union && (incomingNullCount > 0 || _nullCounter > 0))
                        {
                            if (incomingNullCount > 0)
                            {
                                if (other._nullCounter > 0)
                                {
                                    _validityList.InsertFrom(in other._validityList, in sortedLookup, in insertPositions, lookupNullIndex, _memoryAllocator!);
                                }
                                else
                                {
                                    _validityList.InsertConstantFrom(true, insertPositions, _memoryAllocator!);
                                    for (int i = 0; i < count; i++)
                                    {
                                        if (sortedLookup[i] == lookupNullIndex)
                                        {
                                            _validityList.Unset(insertPositions[i] + i, _memoryAllocator!);
                                        }
                                    }
                                }
                                _nullCounter += incomingNullCount;
                            }
                            else
                            {
                                _validityList.InsertConstantFrom(true, insertPositions, _memoryAllocator!);
                            }
                        }
                    }
                    else if (other.Type == ArrowTypeId.Null)
                    {
                        // Other column is null-typed — insert null placeholders
                        Debug.Assert(_dataColumn != null);
                        if (_type != ArrowTypeId.Union)
                        {
                            CheckNullInitialization();
                            _validityList.InsertConstantFrom(false, insertPositions, _memoryAllocator!);
                            _nullCounter += count;
                        }
                        // Insert null placeholders into the data column element-by-element
                        for (int i = sortedLookup.Length - 1; i >= 0; i--)
                        {
                            _dataColumn.InsertAt(insertPositions[i], in NullValue.Instance, _memoryAllocator!);
                        }
                        return;
                    }
                    else if (_type != ArrowTypeId.Union)
                    {
                        // Both are typed but different, convert this to union, then bulk insert
                        Debug.Assert(_dataColumn != null);

                        var unionColumn = ConvertToUnion();
                        _type = ArrowTypeId.Union;
                        var previousColumn = _dataColumn;
                        _dataColumn = unionColumn;
                        previousColumn.Dispose(_memoryAllocator!);
                        _validityList.Clear();
                        _nullCounter = 0;
                    }

                    Debug.Assert(_dataColumn != null);
                    Debug.Assert(other._dataColumn != null);

                    if (_type == ArrowTypeId.Union && other._nullCounter > 0)
                    {
                        // Fix for null values, validity list should perhaps be passed later to insert from
                        for (int i = sortedLookup.Length - 1; i >= 0; i--)
                        {
                            IDataValue value = sortedLookup[i] == lookupNullIndex ? NullValue.Instance : other.GetValueAt(sortedLookup[i], default);
                            _dataColumn.InsertAt(insertPositions[i], value, _memoryAllocator!);
                        }
                    }
                    else
                    {
                        _dataColumn.InsertFrom(in other._dataColumn, in sortedLookup, in insertPositions, lookupNullIndex, _memoryAllocator!);
                    }
                }
            }
            else
            {
                throw new NotImplementedException();
            }
        }

        internal unsafe bool TryGetNonNullIntegerPointer_Unsafe(out void* ptr, out byte elementSize)
        {
            if (_type == ArrowTypeId.Int64 && _nullCounter == 0 && _dataColumn is IntegerColumn intCol)
            {
                intCol.GetRawPointer_Unsafe(out ptr, out elementSize);
                if (ptr != null && elementSize != 0)
                {
                    return true;
                }
            }
            ptr = null;
            elementSize = 0;
            return false;
        }

        internal static bool TryGetDataColumnFixedRowByteSize(IDataColumn? dataColumn, out int fixedElementBytes)
        {
            if (dataColumn == null)
            {
                fixedElementBytes = 0;
                return true;
            }
            switch (dataColumn.Type)
            {
                case ArrowTypeId.Null:
                    fixedElementBytes = 0;
                    return true;
                case ArrowTypeId.Boolean:
                    fixedElementBytes = 1;
                    return true;
                case ArrowTypeId.Int64:
                    if (dataColumn is IntegerColumn intCol)
                    {
                        unsafe
                        {
                            intCol.GetRawPointer_Unsafe(out _, out byte elemSize);
                            fixedElementBytes = elemSize == 0 ? 1 : elemSize;
                            return true;
                        }
                    }
                    fixedElementBytes = sizeof(long);
                    return true;
                case ArrowTypeId.Double:
                    fixedElementBytes = sizeof(double);
                    return true;
                case ArrowTypeId.RowRef:
                    fixedElementBytes = sizeof(ulong);
                    return true;
                case ArrowTypeId.Decimal128:
                case ArrowTypeId.Timestamp:
                    fixedElementBytes = 16;
                    return true;
                default:
                    fixedElementBytes = 0;
                    return false;
            }
        }

        internal bool TryGetFixedRowByteSize(out int fixedElementBytes, out int validityBytes)
        {
            if (_type == ArrowTypeId.Null)
            {
                fixedElementBytes = 0;
                validityBytes = 0;
                return true;
            }
            if (TryGetDataColumnFixedRowByteSize(_dataColumn, out fixedElementBytes))
            {
                validityBytes = _nullCounter > 0 ? 1 : 0;
                return true;
            }
            validityBytes = 0;
            return false;
        }

        internal bool TryGetStructInfo(out StructHeader header, [NotNullWhen(true)] out Column[]? children, out int validityBytes)
        {
            if (_type == ArrowTypeId.Struct && _dataColumn is StructColumn sc)
            {
                header = sc._header;
                children = sc._columns;
                validityBytes = _nullCounter > 0 ? 1 : 0;
                return true;
            }
            header = default;
            children = null;
            validityBytes = 0;
            return false;
        }

        internal bool TryGetListInfo([NotNullWhen(true)] out ListColumn? listColumn, out int validityBytes)
        {
            if (_type == ArrowTypeId.List && _dataColumn is ListColumn lc)
            {
                listColumn = lc;
                validityBytes = _nullCounter > 0 ? 1 : 0;
                return true;
            }
            listColumn = null;
            validityBytes = 0;
            return false;
        }

        internal bool TryGetMapInfo([NotNullWhen(true)] out MapColumn? mapColumn, out int validityBytes)
        {
            if (_type == ArrowTypeId.Map && _dataColumn is MapColumn mc)
            {
                mapColumn = mc;
                validityBytes = _nullCounter > 0 ? 1 : 0;
                return true;
            }
            mapColumn = null;
            validityBytes = 0;
            return false;
        }

        internal unsafe bool TryGetBinaryOffsetPointer(out nint offsetPtr)
        {
            if (_type == ArrowTypeId.String && _dataColumn is StringColumn sc)
            {
                sc.GetRawPointers_Unsafe(out _, out void* op);
                offsetPtr = (nint)op;
                return offsetPtr != 0;
            }
            if (_type == ArrowTypeId.Binary && _dataColumn is BinaryColumn bc)
            {
                bc.GetRawPointers_Unsafe(out _, out void* op);
                offsetPtr = (nint)op;
                return offsetPtr != 0;
            }
            offsetPtr = 0;
            return false;
        }

        internal bool TryGetUnionInfo([NotNullWhen(true)] out List<IDataColumn>? valueColumns, out int validityBytes)
        {
            if (_type == ArrowTypeId.Union && _dataColumn is UnionColumn uc)
            {
                valueColumns = uc.ValueColumns;
                validityBytes = _nullCounter > 0 ? 1 : 0;
                return true;
            }
            valueColumns = null;
            validityBytes = 0;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static unsafe bool TryUnwrapNonNullColumn(IColumn src, out Column? unwrapped, out nint offsetPtr)
        {
            if (src is Column c)
            {
                if (c._nullCounter == 0)
                {
                    unwrapped = c;
                    offsetPtr = 0;
                    return true;
                }
                unwrapped = null;
                offsetPtr = 0;
                return false;
            }
            if (src is ColumnWithOffset view &&
                view.Offsets.Count > 0 &&
                view.InnerColumn is Column inner &&
                inner._nullCounter == 0 &&
                !view.HasNullOffsets_ReadOnly())
            {
                unwrapped = inner;
                offsetPtr = (nint)view.Offsets.GetPointer_Unsafe();
                return true;
            }
            unwrapped = null;
            offsetPtr = 0;
            return false;
        }

        /// <summary>Gathers rows from batches; exactCapacity sizes buffers tightly on the non-null String/Binary fast path.</summary>
        internal unsafe void AppendGatheredFromBatches(
            IReadOnlyList<EventBatchData> batches,
            int colIndex,
            ReadOnlySpan<int> batchIds,
            ReadOnlySpan<int> rowIndices,
            bool exactCapacity = false)
        {
            ThrowIfSealed();
            int count = batchIds.Length;
            if (count == 0) return;
            if (rowIndices.Length < count)
            {
                throw new ArgumentException("rowIndices length must be at least batchIds length.", nameof(rowIndices));
            }

            int numBatches = batches.Count;
            if (numBatches > 0 && batches[0].Columns[colIndex].Type == ArrowTypeId.Null)
            {
                bool allNull = true;
                for (int b = 1; b < numBatches; b++)
                {
                    if (batches[b].Columns[colIndex].Type != ArrowTypeId.Null)
                    {
                        allNull = false;
                        break;
                    }
                }
                if (allNull)
                {
                    InsertNullRange(Count, count);
                    return;
                }
            }

            if (_nullCounter == 0 && numBatches > 0 && TryUnwrapNonNullColumn(batches[0].Columns[colIndex], out var firstSrc, out nint firstOffPtr) && !ReferenceEquals(firstSrc, this))
            {
                ArrowTypeId srcType = firstSrc!._type;
                if ((_type == ArrowTypeId.Null || _type == srcType) &&
                    (srcType == ArrowTypeId.Int64 ||
                     srcType == ArrowTypeId.String ||
                     srcType == ArrowTypeId.Binary ||
                     srcType == ArrowTypeId.Double ||
                     srcType == ArrowTypeId.Decimal128 ||
                     srcType == ArrowTypeId.Timestamp ||
                     srcType == ArrowTypeId.Boolean))
                {
                    nint[]? offPtrRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                    Span<nint> offPtrs = offPtrRent != null ? offPtrRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                    FlowtideMemory resolvedRowsMem = default;
                    try
                    {
                        offPtrs[0] = firstOffPtr;
                        bool anyIndirect = firstOffPtr != 0;
                        bool allCompatible = true;
                        for (int b = 1; b < numBatches; b++)
                        {
                            if (!TryUnwrapNonNullColumn(batches[b].Columns[colIndex], out var sc, out nint op) || sc!._type != srcType || ReferenceEquals(sc, this))
                            {
                                allCompatible = false;
                                break;
                            }
                            offPtrs[b] = op;
                            if (op != 0) anyIndirect = true;
                        }

                        if (allCompatible)
                        {
                            for (int i = 0; i < count; i++)
                            {
                                if ((uint)batchIds[i] >= (uint)numBatches)
                                {
                                    throw new IndexOutOfRangeException("batchIds index was outside the bounds of batches.");
                                }
                            }

                            ReadOnlySpan<int> effectiveRows = rowIndices;
                            if (anyIndirect)
                            {
                                resolvedRowsMem = _memoryAllocator!.AllocateMemory(checked(count * sizeof(int)));
                                var resolvedSpan = MemoryMarshal.Cast<byte, int>(resolvedRowsMem.Span).Slice(0, count);
                                for (int i = 0; i < count; i++)
                                {
                                    nint op = offPtrs[batchIds[i]];
                                    resolvedSpan[i] = op != 0 ? ((int*)op)[rowIndices[i]] : rowIndices[i];
                                }
                                effectiveRows = resolvedSpan;
                            }

                            if (_type == ArrowTypeId.Null)
                            {
                                _dataColumn = CreateArrayByType(srcType);
                                _type = srcType;
                            }

                            if (srcType == ArrowTypeId.Int64 && _dataColumn is IntegerColumn dstInt)
                            {
                                nint[]? ptrRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                byte[]? widthRent = numBatches > 256 ? ArrayPool<byte>.Shared.Rent(numBatches) : null;
                                Span<nint> ptrs = ptrRent != null ? ptrRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                Span<byte> widths = widthRent != null ? widthRent.AsSpan(0, numBatches) : stackalloc byte[numBatches];
                                try
                                {
                                    bool ok = true;
                                    for (int b = 0; b < numBatches; b++)
                                    {
                                        var sc = batches[b].Columns[colIndex] is ColumnWithOffset v ? (Column)v.InnerColumn : (Column)batches[b].Columns[colIndex];
                                        if (sc._dataColumn is IntegerColumn sic)
                                        {
                                            sic.GetRawPointer_Unsafe(out void* p, out byte w);
                                            if (w == 0) { ok = false; break; }
                                            ptrs[b] = (nint)p;
                                            widths[b] = w;
                                        }
                                        else { ok = false; break; }
                                    }
                                    if (ok)
                                    {
                                        byte maxW = 0;
                                        for (int i = 0; i < count; i++)
                                        {
                                            byte w = widths[batchIds[i]];
                                            if (w > maxW) maxW = w;
                                        }
                                        dstInt.AppendGathered(ptrs, widths, maxW, batchIds, effectiveRows, _memoryAllocator!);
                                        return;
                                    }
                                }
                                finally
                                {
                                    if (ptrRent != null) ArrayPool<nint>.Shared.Return(ptrRent);
                                    if (widthRent != null) ArrayPool<byte>.Shared.Return(widthRent);
                                }
                            }
                            else if (srcType == ArrowTypeId.String && _dataColumn is StringColumn dstStr)
                            {
                                nint[]? dRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                nint[]? oRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                Span<nint> dPtrs = dRent != null ? dRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                Span<nint> oPtrs = oRent != null ? oRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                try
                                {
                                    bool ok = true;
                                    for (int b = 0; b < numBatches; b++)
                                    {
                                        var sc = batches[b].Columns[colIndex] is ColumnWithOffset v ? (Column)v.InnerColumn : (Column)batches[b].Columns[colIndex];
                                        if (sc._dataColumn is StringColumn ssc)
                                        {
                                            ssc.GetRawPointers_Unsafe(out void* dp, out void* op);
                                            dPtrs[b] = (nint)dp;
                                            oPtrs[b] = (nint)op;
                                        }
                                        else { ok = false; break; }
                                    }
                                    if (ok)
                                    {
                                        dstStr.AppendGathered(dPtrs, oPtrs, batchIds, effectiveRows, _memoryAllocator!, exactCapacity);
                                        return;
                                    }
                                }
                                finally
                                {
                                    if (dRent != null) ArrayPool<nint>.Shared.Return(dRent);
                                    if (oRent != null) ArrayPool<nint>.Shared.Return(oRent);
                                }
                            }
                            else if (srcType == ArrowTypeId.Binary && _dataColumn is BinaryColumn dstBin)
                            {
                                nint[]? dRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                nint[]? oRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                Span<nint> dPtrs = dRent != null ? dRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                Span<nint> oPtrs = oRent != null ? oRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                try
                                {
                                    bool ok = true;
                                    for (int b = 0; b < numBatches; b++)
                                    {
                                        var sc = batches[b].Columns[colIndex] is ColumnWithOffset v ? (Column)v.InnerColumn : (Column)batches[b].Columns[colIndex];
                                        if (sc._dataColumn is BinaryColumn sbc)
                                        {
                                            sbc.GetRawPointers_Unsafe(out void* dp, out void* op);
                                            dPtrs[b] = (nint)dp;
                                            oPtrs[b] = (nint)op;
                                        }
                                        else { ok = false; break; }
                                    }
                                    if (ok)
                                    {
                                        dstBin.AppendGathered(dPtrs, oPtrs, batchIds, effectiveRows, _memoryAllocator!, exactCapacity);
                                        return;
                                    }
                                }
                                finally
                                {
                                    if (dRent != null) ArrayPool<nint>.Shared.Return(dRent);
                                    if (oRent != null) ArrayPool<nint>.Shared.Return(oRent);
                                }
                            }
                            else if (srcType == ArrowTypeId.Double && _dataColumn is DoubleColumn dstDbl)
                            {
                                nint[]? ptrRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                Span<nint> ptrs = ptrRent != null ? ptrRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                try
                                {
                                    bool ok = true;
                                    for (int b = 0; b < numBatches; b++)
                                    {
                                        var sc = batches[b].Columns[colIndex] is ColumnWithOffset v ? (Column)v.InnerColumn : (Column)batches[b].Columns[colIndex];
                                        if (sc._dataColumn is DoubleColumn sdc)
                                        {
                                            ptrs[b] = (nint)sdc.GetRawPointer_Unsafe();
                                        }
                                        else { ok = false; break; }
                                    }
                                    if (ok)
                                    {
                                        dstDbl.AppendGathered(ptrs, batchIds, effectiveRows, _memoryAllocator!);
                                        return;
                                    }
                                }
                                finally
                                {
                                    if (ptrRent != null) ArrayPool<nint>.Shared.Return(ptrRent);
                                }
                            }
                            else if (srcType == ArrowTypeId.Decimal128 && _dataColumn is DecimalColumn dstDec)
                            {
                                nint[]? ptrRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                Span<nint> ptrs = ptrRent != null ? ptrRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                try
                                {
                                    bool ok = true;
                                    for (int b = 0; b < numBatches; b++)
                                    {
                                        var sc = batches[b].Columns[colIndex] is ColumnWithOffset v ? (Column)v.InnerColumn : (Column)batches[b].Columns[colIndex];
                                        if (sc._dataColumn is DecimalColumn sdc)
                                        {
                                            ptrs[b] = (nint)sdc.GetRawPointer_Unsafe();
                                        }
                                        else { ok = false; break; }
                                    }
                                    if (ok)
                                    {
                                        dstDec.AppendGathered(ptrs, batchIds, effectiveRows, _memoryAllocator!);
                                        return;
                                    }
                                }
                                finally
                                {
                                    if (ptrRent != null) ArrayPool<nint>.Shared.Return(ptrRent);
                                }
                            }
                            else if (srcType == ArrowTypeId.Timestamp && _dataColumn is TimestampTzColumn dstTs)
                            {
                                nint[]? ptrRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                Span<nint> ptrs = ptrRent != null ? ptrRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                try
                                {
                                    bool ok = true;
                                    for (int b = 0; b < numBatches; b++)
                                    {
                                        var sc = batches[b].Columns[colIndex] is ColumnWithOffset v ? (Column)v.InnerColumn : (Column)batches[b].Columns[colIndex];
                                        if (sc._dataColumn is TimestampTzColumn stc)
                                        {
                                            ptrs[b] = (nint)stc.GetRawPointer_Unsafe();
                                        }
                                        else { ok = false; break; }
                                    }
                                    if (ok)
                                    {
                                        dstTs.AppendGathered(ptrs, batchIds, effectiveRows, _memoryAllocator!);
                                        return;
                                    }
                                }
                                finally
                                {
                                    if (ptrRent != null) ArrayPool<nint>.Shared.Return(ptrRent);
                                }
                            }
                            else if (srcType == ArrowTypeId.Boolean && _dataColumn is BoolColumn dstBool)
                            {
                                nint[]? ptrRent = numBatches > 256 ? ArrayPool<nint>.Shared.Rent(numBatches) : null;
                                Span<nint> ptrs = ptrRent != null ? ptrRent.AsSpan(0, numBatches) : stackalloc nint[numBatches];
                                try
                                {
                                    bool ok = true;
                                    for (int b = 0; b < numBatches; b++)
                                    {
                                        var sc = batches[b].Columns[colIndex] is ColumnWithOffset v ? (Column)v.InnerColumn : (Column)batches[b].Columns[colIndex];
                                        if (sc._dataColumn is BoolColumn sbc)
                                        {
                                            ptrs[b] = (nint)sbc.GetRawPointer_Unsafe();
                                        }
                                        else { ok = false; break; }
                                    }
                                    if (ok)
                                    {
                                        dstBool.AppendGathered(ptrs, batchIds, effectiveRows, _memoryAllocator!);
                                        return;
                                    }
                                }
                                finally
                                {
                                    if (ptrRent != null) ArrayPool<nint>.Shared.Return(ptrRent);
                                }
                            }
                        }
                    }
                    finally
                    {
                        if (!resolvedRowsMem.IsNull) _memoryAllocator!.Free(ref resolvedRowsMem);
                        if (offPtrRent != null) ArrayPool<nint>.Shared.Return(offPtrRent);
                    }
                }
            }

            // General fallback for nullable or exotic column types
            GatherFallbackCallsForTests++;
            for (int i = 0; i < count; i++)
            {
                InsertRangeFrom(Count, batches[batchIds[i]].Columns[colIndex], rowIndices[i], 1);
            }
        }

        [ThreadStatic]
        internal static long GatherFallbackCallsForTests;

        public void DeleteBatch(ReadOnlySpan<int> targets)
        {
            ThrowIfSealed();

            if (targets.Length == 0) return;

            if (_nullCounter > 0)
            {
                if (_type == ArrowTypeId.Null)
                {
                    _nullCounter -= targets.Length;
                    return;
                }
                else
                {
                    // Count how many of the targets are null
                    for (int i = 0; i < targets.Length; i++)
                    {
                        if (!_validityList.Get(targets[i]))
                        {
                            _nullCounter--;
                        }
                    }
                    _validityList.DeleteBatch(targets);
                }
            }
            if (_dataColumn != null)
            {
                _dataColumn.DeleteBatch(targets, _memoryAllocator!);
            }
        }

        public ColumnSizeInfo GetColumnSizeInfo()
        {
            if (_dataColumn == null)
            {
                return new ColumnSizeInfo
                {
                    DataType = ArrowTypeId.Null,
                    TotalRows = Count,
                };
            }
            return _dataColumn.GetColumnSizeInfo();
        }

        bool IColumn.SupportSelfCompareExpression => _dataColumn == null || _dataColumn.SupportSelfCompareExpression;

        public CompareColumnState GetColumnState()
        {
            if (_dataColumn != null)
            {
                var state = _dataColumn.GetColumnState();
                if (_nullCounter > 0)
                {
                    state |= CompareColumnState.HasValidityBitmap;
                }
                return state;
            }
            return CompareColumnStateBuilder.Create(Type);
        }

        public unsafe void SetSelfComparePointers(ref SelfComparePointers selfComparePointers)
        {
            if (_dataColumn != null)
            {
                _dataColumn.SetSelfComparePointers(ref selfComparePointers);
                if (_nullCounter > 0)
                {
                    selfComparePointers.validityPointer = _validityList.GetPointer_Unsafe();
                }
            }
        }

        public System.Linq.Expressions.Expression CreateSelfCompareExpression(
            System.Linq.Expressions.Expression selfComparePointerExpression,
            System.Linq.Expressions.Expression xExpression,
            System.Linq.Expressions.Expression yExpression)
        {
            if (_dataColumn == null)
            {
                return System.Linq.Expressions.Expression.Constant(0);
            }

            var dataColumnCompare = _dataColumn.CreateSelfCompareExpression(selfComparePointerExpression, xExpression, yExpression);

            // If there are null values, we need to check the validity bitmap first
            if (_nullCounter > 0)
            {
                var compareBitsExpression = NativeSortHelpers.CallCompareValidityBits(selfComparePointerExpression, xExpression, yExpression);

                var compareBitsResult = System.Linq.Expressions.Expression.Variable(typeof(int), "compareBits");

                System.Linq.Expressions.Expression assignCompareBits = System.Linq.Expressions.Expression.Assign(compareBitsResult, compareBitsExpression);

                // (compareBits == 2) ? DataColumn.Compare(...) : compareBits
                System.Linq.Expressions.Expression checkResult = System.Linq.Expressions.Expression.Condition(
                    System.Linq.Expressions.Expression.Equal(compareBitsResult, System.Linq.Expressions.Expression.Constant(2)),
                    dataColumnCompare,
                    compareBitsResult
                    );

                System.Linq.Expressions.Expression block = System.Linq.Expressions.Expression.Block(
                    new[] { compareBitsResult },
                    assignCompareBits,
                    checkResult
                );

                return block;
            }

            return dataColumnCompare;
        }

        public RadixCapability SupportsRadixSort(int bytesLeft, bool hasNullByte)
        {
            if (_dataColumn == null)
            {
                return RadixCapability.None();
            }
            if (_nullCounter > 0)
            {
                if (hasNullByte)
                {
                    return _dataColumn.SupportsRadixSort(bytesLeft);
                }
                else
                {
                    if (bytesLeft < 1)
                    {
                        return RadixCapability.None();
                    }
                    var innerCapability = _dataColumn.SupportsRadixSort(bytesLeft - 1);
                    if (innerCapability.Support == RadixSupport.None)
                    {
                        return RadixCapability.None();
                    }
                    else if (innerCapability.Support == RadixSupport.Partial)
                    {
                        return RadixCapability.Partial(innerCapability.BytesConsumed + 1);
                    }
                    else
                    {
                        return RadixCapability.Full(innerCapability.BytesConsumed + 1);
                    }
                }
            }
            return _dataColumn.SupportsRadixSort(bytesLeft);
        }

        public int SetRadixPrefix(Span<RadixItem> items, int insertBytePosition)
        {
            return SetRadixPrefix(items, insertBytePosition, -1, Span<int>.Empty);
        }

        public int SetRadixPrefix(Span<RadixItem> items, int insertBytePosition, int nullBytePosition, Span<int> selectionVector)
        {
            if (_dataColumn == null)
            {
                return 0;
            }

            if (_nullCounter == 0)
            {
                return _dataColumn.SetRadixPrefix(items, insertBytePosition, selectionVector);
            }
            ref RadixItem itemsRef = ref MemoryMarshal.GetReference(items);
            bool createdNullByte = false;

            if (nullBytePosition == -1)
            {
                nullBytePosition = insertBytePosition;
                insertBytePosition = insertBytePosition + 1;
                createdNullByte = true;
            }

            // Null rows must get all-zero value bytes so nulls group first, cleared below after the write.
            int innerBytes = _dataColumn.SetRadixPrefix(items, insertBytePosition, selectionVector);

            if (selectionVector.IsEmpty)
            {
                for (int i = 0; i < items.Length; i++)
                {
                    ref RadixItem item = ref Unsafe.Add(ref itemsRef, i);
                    bool isNotNull = _validityList.Get(item.Index);

                    ref byte nullByte = ref Unsafe.Add(ref Unsafe.As<RadixItem, byte>(ref item), nullBytePosition);

                    if (createdNullByte)
                    {
                        nullByte = (byte)(isNotNull ? 0x01 : 0x00);
                    }
                    else if (!isNotNull)
                    {
                        nullByte = 0x00;
                    }

                    if (!isNotNull)
                    {
                        ref byte valueBytes = ref Unsafe.Add(ref Unsafe.As<RadixItem, byte>(ref item), insertBytePosition);
                        for (int b = 0; b < innerBytes; b++)
                        {
                            Unsafe.Add(ref valueBytes, b) = 0x00;
                        }
                    }
                }
            }
            else
            {
                for (int i = 0; i < items.Length; i++)
                {
                    ref RadixItem item = ref Unsafe.Add(ref itemsRef, i);
                    int physicalIndex = selectionVector[item.Index];

                    ref byte nullByte = ref Unsafe.Add(ref Unsafe.As<RadixItem, byte>(ref item), nullBytePosition);

                    bool isNotNull = physicalIndex >= 0 && _validityList.Get(physicalIndex);

                    if (createdNullByte)
                    {
                        nullByte = (byte)(isNotNull ? 0x01 : 0x00);
                    }
                    else if (!isNotNull)
                    {
                        nullByte = 0x00;
                    }

                    if (!isNotNull)
                    {
                        ref byte valueBytes = ref Unsafe.Add(ref Unsafe.As<RadixItem, byte>(ref item), insertBytePosition);
                        for (int b = 0; b < innerBytes; b++)
                        {
                            Unsafe.Add(ref valueBytes, b) = 0x00;
                        }
                    }
                }
            }

            return (createdNullByte ? 1 : 0) + innerBytes;
        }
    }
}





