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
using FlowtideDotNet.Core.ColumnStore.Comparers;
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
using System.Diagnostics;
using System.IO.Hashing;
using System.Text.Json;

namespace FlowtideDotNet.Core.ColumnStore
{
    internal class BoolColumn : IDataColumn
    {
        // Not readonly, mutations would run on a copy.
        private BitmapList _data;

        public BoolColumn(IMemoryAllocator memoryAllocator)
        {
        }

        public BoolColumn(IMemoryAllocator memoryAllocator, ColumnSizeInfo columnSizeInfo)
        {
            _data = new BitmapList(columnSizeInfo.TotalRows, memoryAllocator);
        }

        public BoolColumn(FlowtideMemory memory, int count, IMemoryAllocator memoryAllocator)
        {
            _data = new BitmapList(memory, count);
        }

        internal void Reset(FlowtideMemory memory, int count)
        {
            _data = new BitmapList(memory, count);
        }

        internal void ResetEmpty()
        {
            _data = default;
        }

        public int Count => _data.Count;

        public ArrowTypeId Type => ArrowTypeId.Boolean;

        public StructHeader StructHeader => throw new NotImplementedException();

        public int Add<T>(in T value, IMemoryAllocator memoryAllocator) where T : IDataValue
        {
            var index = _data.Count;

            if (value.Type == ArrowTypeId.Null)
            {
                _data.Add(false, memoryAllocator);
                return index;
            }

            if (value.AsBool)
            {
                _data.Add(true, memoryAllocator);
            }
            else
            {
                _data.Add(false, memoryAllocator);
            }
            return index;
        }

        public int CompareTo(in IDataColumn otherColumn, in int thisIndex, in int otherIndex)
        {
            if (otherColumn is BoolColumn boolColumn)
            {
                return _data.Get(thisIndex).CompareTo(boolColumn._data.Get(otherIndex));
            }
            throw new NotImplementedException();
        }

        public int CompareTo<T>(in int index, in T value, in ReferenceSegment? child, in BitmapList validityList) where T : IDataValue
        {
            if (!validityList.IsNull &&
                !validityList.Get(index))
            {
                if (value.Type == ArrowTypeId.Null)
                {
                    return 0;
                }
                return -1;
            }
            else if (value.Type == ArrowTypeId.Null)
            {
                return 1;
            }
            return _data.Get(index).CompareTo(value.AsBool);
        }

        public IDataValue GetValueAt(in int index, in ReferenceSegment? child)
        {
            return new BoolValue(_data.Get(index));
        }

        public void GetValueAt(in int index, in DataValueContainer dataValueContainer, in ReferenceSegment? child)
        {
            dataValueContainer._type = ArrowTypeId.Boolean;
            dataValueContainer._boolValue = new BoolValue(_data.Get(index));
        }

        public (int, int) SearchBoundries<T>(in T dataValue, in int start, in int end, in ReferenceSegment? child, bool desc)
            where T : IDataValue
        {
            var val = dataValue.AsBool;
            if (desc)
            {
                return BoundarySearch.SearchBoundries(in _data, val, start, end, BoolComparerDesc.Instance);
            }
            return BoundarySearch.SearchBoundries(in _data, val, start, end, BoolComparer.Instance);
        }

        public int Update(in int index, in IDataValue value, IMemoryAllocator memoryAllocator)
        {
            if (value.AsBool)
            {
                _data.Set(index, memoryAllocator);
            }
            else
            {
                _data.Unset(index, memoryAllocator);
            }
            return index;
        }

        public int Update<T>(in int index, in T value, IMemoryAllocator memoryAllocator) where T : IDataValue
        {
            if (value.AsBool)
            {
                _data.Set(index, memoryAllocator);
            }
            else
            {
                _data.Unset(index, memoryAllocator);
            }
            return index;
        }

        public void RemoveAt(in int index, IMemoryAllocator memoryAllocator)
        {
            _data.RemoveAt(index);
        }

        public void InsertAt<T>(in int index, in T value, IMemoryAllocator memoryAllocator) where T : IDataValue
        {
            if (value.Type == ArrowTypeId.Null)
            {
                _data.InsertAt(index, false, memoryAllocator);
                return;
            }
            if (value.AsBool)
            {
                _data.InsertAt(index, true, memoryAllocator);
            }
            else
            {
                _data.InsertAt(index, false, memoryAllocator);
            }
        }

        public (IArrowArray, IArrowType) ToArrowArray(ArrowBuffer nullBuffer, int nullCount)
        {
            var valueBuffer = new ArrowBuffer(_data.MemorySlice);
            var arr = new BooleanArray(valueBuffer, nullBuffer, Count, nullCount, 0);
            return (arr, new BooleanType());
        }

        public void Dispose(IMemoryAllocator memoryAllocator)
        {
            _data.Dispose(memoryAllocator);
        }

        public ArrowTypeId GetTypeAt(in int index, in ReferenceSegment? child)
        {
            return ArrowTypeId.Boolean;
        }

        public void Clear(IMemoryAllocator memoryAllocator)
        {
            _data.Clear();
        }

        public void AddToNewList<T>(in T value, IMemoryAllocator memoryAllocator) where T : IDataValue
        {
            throw new NotImplementedException();
        }

        public int EndNewList(IMemoryAllocator memoryAllocator)
        {
            throw new NotImplementedException();
        }

        public void RemoveRange(int start, int count, IMemoryAllocator memoryAllocator)
        {
            _data.RemoveRange(start, count);
        }

        public int GetByteSize(int start, int end)
        {
            return _data.GetByteSize(start, end);
        }

        public int GetByteSize()
        {
            return _data.GetByteSize(0, Count - 1);
        }

        public void GetPrefixSumByteSizes(ReadOnlySpan<int> indices, Span<int> sizes)
        {
            _data.GetPrefixSumByteSizes(indices, sizes);
        }

        public void InsertRangeFrom(int index, IDataColumn other, int start, int count, in BitmapList validityList, IMemoryAllocator memoryAllocator)
        {
            if (other is BoolColumn boolColumn)
            {
                _data.InsertRangeFrom(index, boolColumn._data, start, count, memoryAllocator);
            }
            else
            {
                throw new NotImplementedException();
            }
        }

        public void InsertNullRange(int index, int count, IMemoryAllocator memoryAllocator)
        {
            _data.InsertFalseInRange(index, count, memoryAllocator);
        }

        public void WriteToJson(ref readonly Utf8JsonWriter writer, in int index)
        {
            writer.WriteBooleanValue(_data.Get(index));
        }

        public IDataColumn Copy(IMemoryAllocator memoryAllocator)
        {
            var slicedSpan = _data.SlicedSpan;
            var newMemory = memoryAllocator.AllocateMemory(slicedSpan.Length);
            slicedSpan.CopyTo(newMemory.Span);
            return new BoolColumn(newMemory, Count, memoryAllocator);
        }

        public void AddToHash(in int index, ReferenceSegment? child, NonCryptographicHashAlgorithm hashAlgorithm)
        {
            if (_data.Get(index))
            {
                hashAlgorithm.Append(ByteArrayUtils.trueBytes);
            }
            else
            {
                hashAlgorithm.Append(ByteArrayUtils.nullBytes);
            }
        }

        bool IDataColumn.AddToIdentityHash(int start, Span<ulong> hashes)
        {
            for (int i = 0; i < hashes.Length; i++)
            {
                hashes[i] = RowIdentityHash.AddBool(hashes[i], _data.Get(start + i));
            }
            return true;
        }

        ulong IDataColumn.AddToIdentityHash(int index, ulong hash)
        {
            return RowIdentityHash.AddBool(hash, _data.Get(index));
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
                ref var state = ref states[i];
                if (_data.Get(index))
                {
                    XxHash32Implementation.AppendByte(1, ref state);
                }
                else
                {
                    XxHash32Implementation.AppendByte(0, ref state);
                }
            }
        }

        public void AppendXxHash32Single(int index, ReferenceSegment? child, ref Xxh32RowState state)
        {
            if (_data.Get(index))
            {
                XxHash32Implementation.AppendByte(1, ref state);
            }
            else
            {
                XxHash32Implementation.AppendByte(0, ref state);
            }
        }

        public void ToXxHash32(ReadOnlySpan<int> indices, ReferenceSegment? child, Span<uint> destination)
        {
            for (int i = 0; i < indices.Length; i++)
            {
                var index = indices[i];
                if (index == -1)
                {
                    continue;
                }

                destination[i] = _data.Get(index)
                    ? XxHash32Implementation.HashTrue
                    : XxHash32Implementation.HashFalse;
            }
        }

        int IDataColumn.CreateSchemaField(ref ArrowSerializer arrowSerializer, int emptyStringPointer, Span<int> pointerStack)
        {
            var boolTypePointer = arrowSerializer.AddBooleanType();
            return arrowSerializer.CreateField(emptyStringPointer, true, Serialization.ArrowType.Bool, boolTypePointer);
        }

        public SerializationEstimation GetSerializationEstimate()
        {
            return new SerializationEstimation(1, 1, GetByteSize());
        }

        void IDataColumn.AddFieldNodes(ref ArrowSerializer arrowSerializer, in int nullCount)
        {
            arrowSerializer.CreateFieldNode(Count, nullCount);
        }

        void IDataColumn.AddBuffers(ref ArrowSerializer arrowSerializer)
        {
            arrowSerializer.AddBufferForward(_data.SlicedSpan.Length);
        }

        void IDataColumn.WriteDataToBuffer(ref ArrowDataWriter dataWriter)
        {
            dataWriter.WriteArrowBuffer(_data.SlicedSpan);
        }

        public void InsertFrom(in IDataColumn other, ref readonly ReadOnlySpan<int> sortedLookup, ref readonly ReadOnlySpan<int> insertPositions, in int lookupNullIndex, IMemoryAllocator memoryAllocator)
        {
            if (other is BoolColumn boolColumn)
            {
                _data.InsertFrom(in boolColumn._data, in sortedLookup, in insertPositions, lookupNullIndex, memoryAllocator);
            }
            else
            {
                throw new NotImplementedException();
            }
        }

        public void DeleteBatch(ReadOnlySpan<int> targets, IMemoryAllocator memoryAllocator)
        {
            _data.DeleteBatch(targets);
        }

        public ColumnSizeInfo GetColumnSizeInfo()
        {
            return new ColumnSizeInfo()
            {
                DataType = ArrowTypeId.Boolean,
                TotalRows = Count
            };
        }

        public CompareColumnState GetColumnState()
        {
            return CompareColumnStateBuilder.Create(ArrowTypeId.Boolean);
        }

        unsafe void IDataColumn.SetSelfComparePointers(ref SelfComparePointers selfComparePointers)
        {
            selfComparePointers.dataPointer = _data.GetPointer_Unsafe();
        }

        System.Linq.Expressions.Expression IDataColumn.CreateSelfCompareExpression(System.Linq.Expressions.Expression selfComparePointerExpression, System.Linq.Expressions.Expression xExpression, System.Linq.Expressions.Expression yExpression)
        {
            return NativeSortHelpers.CallCompareBools(selfComparePointerExpression, xExpression, yExpression);
        }

        bool IDataColumn.SupportSelfCompareExpression => true;

        internal unsafe void* GetRawPointer_Unsafe() => _data.GetPointer_Unsafe();

        internal unsafe void AppendGathered(
            ReadOnlySpan<nint> srcPtrs,
            ReadOnlySpan<int> batchIds,
            ReadOnlySpan<int> rowIndices,
            IMemoryAllocator memoryAllocator)
        {
            int count = batchIds.Length;
            if (count == 0) return;
            if (rowIndices.Length < count)
            {
                throw new ArgumentException("rowIndices length must be at least batchIds length.", nameof(rowIndices));
            }
            uint srcCount = (uint)srcPtrs.Length;
            for (int i = 0; i < count; i++)
            {
                if ((uint)batchIds[i] >= srcCount)
                {
                    throw new IndexOutOfRangeException("batchIds index was outside the bounds of srcPtrs.");
                }
            }
            int oldCount = _data.Count;
            _data.InsertFalseInRange(oldCount, count, memoryAllocator);
            int* dst = (int*)_data.GetPointer_Unsafe();
            fixed (nint* pSrcs = srcPtrs)
            fixed (int* pBatches = batchIds)
            fixed (int* pRows = rowIndices)
            {
                for (int i = 0; i < count; i++)
                {
                    int* src = (int*)pSrcs[pBatches[i]];
                    int r = pRows[i];
                    if ((src[r >> 5] & (1 << r)) != 0)
                    {
                        int d = oldCount + i;
                        dst[d >> 5] |= (1 << d);
                    }
                }
            }
        }
    }
}





