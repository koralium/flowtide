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
using FlowtideDotNet.Core.ColumnStore.DataColumns;
using FlowtideDotNet.Core.ColumnStore.Serialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;
using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    internal sealed class ColumnShellPool
    {
        internal const int MaxPoolSize = 512;
        private readonly int _columnCount;
        private readonly ConcurrentQueue<Column[]> _queue = new();
        private int _count;

        public ColumnShellPool(int columnCount)
        {
            _columnCount = columnCount;
        }

        public Column[] Rent()
        {
            if (_queue.TryDequeue(out var shells))
            {
                Interlocked.Decrement(ref _count);
                return shells;
            }
            var created = new Column[_columnCount];
            for (int i = 0; i < _columnCount; i++)
            {
                created[i] = Column.CreatePooled();
            }
            return created;
        }

        public void Return(Column[] shells)
        {
            if (Interlocked.Increment(ref _count) <= MaxPoolSize)
            {
                _queue.Enqueue(shells);
                return;
            }
            Interlocked.Decrement(ref _count);
        }
    }

    public class ColumnStoreSerializer : IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
    {
        private protected readonly int columnCount;
        private protected readonly IMemoryAllocator memoryAllocator;
        private protected readonly EventBatchBPlusTreeSerializer _batchSerializer;
        private readonly ColumnShellPool _pool;
        private protected readonly bool _padForMutation;


        public ColumnStoreSerializer(int columnCount, IMemoryAllocator memoryAllocator)
            : this(columnCount, memoryAllocator, padForMutation: true)
        {
        }

        internal ColumnStoreSerializer(int columnCount, IMemoryAllocator memoryAllocator, bool padForMutation)
        {
            this.columnCount = columnCount;
            this.memoryAllocator = memoryAllocator;
            _batchSerializer = new EventBatchBPlusTreeSerializer();
            _pool = new ColumnShellPool(columnCount);
            _padForMutation = padForMutation;
        }

        private struct SplitColumnPlan
        {
            public ArrowTypeId Type;
            public byte IntElementSize;
            public bool AllocateValidity;
            public int DataRawBytes;
            public int OffsetRawBytes;
            public int ValidityRawBytes;
            public int DataSlotBytes;
            public int OffsetSlotBytes;
            public int ValiditySlotBytes;
        }

        private static long BitmapByteLength(int rowCount) => (((long)rowCount + 31) / 32) * sizeof(int);

        private static long SplitSlotCapacity(int bufferLength, int totalBodyLength, int maxPageSize)
        {
            // Target ~1.0625 * maxPageSize for typical 32 KiB splits (wide near-full schemas may step into the 48 KiB bin).
            long targetTotal = maxPageSize > 0
                ? (long)maxPageSize + (maxPageSize >> 4)
                : (long)totalBodyLength * 2;
            long minTarget = (long)totalBodyLength + (totalBodyLength >> 3);
            if (targetTotal < minTarget)
            {
                targetTotal = minTarget;
            }
            long maxTarget = (long)totalBodyLength * 3;
            if (targetTotal > maxTarget)
            {
                targetTotal = maxTarget;
            }

            long scaled = totalBodyLength > 0
                ? ((long)bufferLength * targetTotal + totalBodyLength - 1) / totalBodyLength
                : bufferLength;
            long minSlot = (long)bufferLength + 64;
            if (scaled < minSlot)
            {
                scaled = minSlot;
            }
            return (scaled + 63L) & ~63L;
        }

        private static bool TryAddSplitSlot(int rawBytes, int totalBodyLength, int maxPageSize, ref long totalSlabBytes, out int slotBytes)
        {
            long slot = SplitSlotCapacity(rawBytes, totalBodyLength, maxPageSize);
            if (slot <= 0 || slot > IMemoryAllocator.MaxSlabBodyLength)
            {
                slotBytes = 0;
                return false;
            }
            totalSlabBytes += slot;
            if (totalSlabBytes > IMemoryAllocator.MaxSlabBodyLength)
            {
                slotBytes = 0;
                return false;
            }
            slotBytes = (int)slot;
            return true;
        }

        public ColumnKeyStorageContainer CreateEmpty()
        {
            var shells = _pool.Rent();
            for (int i = 0; i < shells.Length; i++)
            {
                shells[i].Assign(memoryAllocator);
            }
            return new ColumnKeyStorageContainer(shells, _pool, 0);
        }

        public ColumnKeyStorageContainer CreateForSplit(
            ColumnKeyStorageContainer sourceLeaf,
            int sourceStart,
            int sourceLength,
            ColumnRowReference[] incomingKeys,
            ReadOnlySpan<int> incomingKeyIndices,
            int maxPageSize)
        {
            if (!memoryAllocator.SupportsSlab ||
                columnCount <= 0 ||
                sourceLeaf == null ||
                sourceLeaf._data.Columns.Count != columnCount ||
                sourceStart < 0 ||
                sourceLength < 0 ||
                sourceStart > sourceLeaf.Count - sourceLength)
            {
                return CreateEmpty();
            }

            if (sourceLength > 0)
            {
                var srcCols = sourceLeaf._data.Columns;
                for (int c = 0; c < columnCount; c++)
                {
                    if (sourceStart > srcCols[c].Count - sourceLength)
                    {
                        return CreateEmpty();
                    }
                }
            }

            int incCount = incomingKeyIndices.Length;
            long totalRowsLong = (long)sourceLength + incCount;
            if (totalRowsLong <= 0 || totalRowsLong > int.MaxValue)
            {
                return CreateEmpty();
            }
            int totalRows = (int)totalRowsLong;

            EventBatchData? incBatch = null;
            if (incCount > 0 && !TryValidateIncomingRows(incomingKeys, incomingKeyIndices, out incBatch))
            {
                return CreateEmpty();
            }

            SplitColumnPlan[]? rentedPlans = columnCount > 64 ? ArrayPool<SplitColumnPlan>.Shared.Rent(columnCount) : null;
            Span<SplitColumnPlan> plans = rentedPlans != null
                ? rentedPlans.AsSpan(0, columnCount)
                : stackalloc SplitColumnPlan[columnCount];
            plans.Clear();

            try
            {
                if (!TryPlanSplitColumns(
                    sourceLeaf,
                    sourceStart,
                    sourceLength,
                    incBatch,
                    incomingKeys,
                    incomingKeyIndices,
                    totalRows,
                    maxPageSize,
                    plans,
                    out int totalSlabBytes))
                {
                    return CreateEmpty();
                }

                return MaterializeSplitContainer(plans, totalSlabBytes);
            }
            finally
            {
                if (rentedPlans != null)
                {
                    ArrayPool<SplitColumnPlan>.Shared.Return(rentedPlans);
                }
            }
        }

        private bool TryValidateIncomingRows(
            ColumnRowReference[] incomingKeys,
            ReadOnlySpan<int> incomingKeyIndices,
            out EventBatchData? incBatch)
        {
            incBatch = null;
            if (incomingKeys == null || incomingKeys.Length == 0)
            {
                return false;
            }
            int firstIdx = incomingKeyIndices[0];
            if ((uint)firstIdx >= (uint)incomingKeys.Length)
            {
                return false;
            }
            var batch = incomingKeys[firstIdx].referenceBatch;
            if (batch == null || batch.Columns.Count < columnCount)
            {
                return false;
            }

            int minPlainCount = int.MaxValue;
            bool hasCwo = false;
            for (int c = 0; c < columnCount; c++)
            {
                var incRaw = batch.Columns[c];
                if (incRaw is ColumnWithOffset)
                {
                    hasCwo = true;
                }
                else
                {
                    int cnt = incRaw.Count;
                    if (cnt <= 0)
                    {
                        return false;
                    }
                    if (cnt < minPlainCount)
                    {
                        minPlainCount = cnt;
                    }
                }
            }

            int incCount = incomingKeyIndices.Length;
            for (int j = 0; j < incCount; j++)
            {
                int keyIdx = incomingKeyIndices[j];
                if ((uint)keyIdx >= (uint)incomingKeys.Length)
                {
                    return false;
                }
                ref readonly var keyRef = ref incomingKeys[keyIdx];
                if (!ReferenceEquals(keyRef.referenceBatch, batch))
                {
                    return false;
                }
                int rowIdx = keyRef.RowIndex;
                if (rowIdx < 0 || (uint)rowIdx >= (uint)minPlainCount)
                {
                    return false;
                }
            }

            if (hasCwo)
            {
                for (int c = 0; c < columnCount; c++)
                {
                    if (batch.Columns[c] is not ColumnWithOffset cwo)
                    {
                        continue;
                    }
                    var offsets = cwo.Offsets;
                    int offsetsCount = offsets.Count;
                    int innerCount = cwo.InnerColumn.Count;
                    if (offsetsCount <= 0 || innerCount < 0)
                    {
                        return false;
                    }
                    for (int j = 0; j < incCount; j++)
                    {
                        int rowIdx = incomingKeys[incomingKeyIndices[j]].RowIndex;
                        if ((uint)rowIdx >= (uint)offsetsCount)
                        {
                            return false;
                        }
                        int mapped = offsets[rowIdx];
                        if (mapped != ColumnWithOffset.NullValueIndex && (uint)mapped >= (uint)innerCount)
                        {
                            return false;
                        }
                    }
                }
            }

            incBatch = batch;
            return true;
        }

        private unsafe bool TryPlanSplitColumns(
            ColumnKeyStorageContainer sourceLeaf,
            int sourceStart,
            int sourceLength,
            EventBatchData? incBatch,
            ColumnRowReference[] incomingKeys,
            ReadOnlySpan<int> incomingKeyIndices,
            int totalRows,
            int maxPageSize,
            Span<SplitColumnPlan> plans,
            out int totalSlabBytes)
        {
            totalSlabBytes = 0;
            int incCount = incomingKeyIndices.Length;
            long totalRawBodyBytes = 0;
            bool anySlabColumn = false;
            var srcCols = sourceLeaf._data.Columns;

            for (int c = 0; c < columnCount; c++)
            {
                Column? srcCol = sourceLength > 0 ? srcCols[c] as Column : null;
                Column? incCol = null;
                ColumnWithOffset? incCwo = null;
                if (incBatch != null)
                {
                    var incRaw = incBatch.Columns[c];
                    if (incRaw is ColumnWithOffset cwo)
                    {
                        incCwo = cwo;
                        incCol = cwo.InnerColumn as Column;
                    }
                    else
                    {
                        incCol = incRaw as Column;
                    }
                }

                if ((sourceLength > 0 && srcCol == null) ||
                    (incCount > 0 && incCol == null) ||
                    (srcCol != null && incCol != null && srcCol.Type != incCol.Type))
                {
                    continue;
                }
                ArrowTypeId type = srcCol != null ? srcCol.Type : incCol!.Type;

                long rawData = 0;
                long rawOffsets = 0;
                byte intElemSize = 0;
                bool hasNulls = (srcCol != null && srcCol.NullCounter > 0) ||
                                (incCol != null && incCol.NullCounter > 0);
                bool supported = true;

                switch (type)
                {
                    case ArrowTypeId.Int64:
                    case ArrowTypeId.Double:
                    case ArrowTypeId.Decimal128:
                    case ArrowTypeId.Timestamp:
                    case ArrowTypeId.RowRef:
                    {
                        int elemSize = 0;
                        if (srcCol != null)
                        {
                            if (!Column.TryGetDataColumnFixedRowByteSize(((IColumn)srcCol).DataColumn, out int sw) || sw <= 0)
                            {
                                supported = false;
                                break;
                            }
                            elemSize = sw;
                        }
                        if (incCol != null)
                        {
                            if (!Column.TryGetDataColumnFixedRowByteSize(((IColumn)incCol).DataColumn, out int iw) || iw <= 0)
                            {
                                supported = false;
                                break;
                            }
                            if (iw > elemSize)
                            {
                                elemSize = iw;
                            }
                        }
                        if (type == ArrowTypeId.Int64)
                        {
                            if (elemSize != 1 && elemSize != 2 && elemSize != 4 && elemSize != 8)
                            {
                                supported = false;
                                break;
                            }
                            intElemSize = (byte)elemSize;
                        }
                        if (incCwo != null && incCwo.HasNullOffsets_ReadOnly())
                        {
                            hasNulls = true;
                        }
                        rawData = (long)totalRows * elemSize;
                        break;
                    }
                    case ArrowTypeId.String:
                    case ArrowTypeId.Binary:
                    {
                        rawOffsets = ((long)totalRows + 1) * sizeof(int);
                        if (srcCol != null)
                        {
                            if (!srcCol.TryGetBinaryOffsetPointer(out nint srcOffPtr))
                            {
                                supported = false;
                                break;
                            }
                            int* oPtr = (int*)srcOffPtr;
                            int startOff = oPtr[sourceStart];
                            int endOff = oPtr[sourceStart + sourceLength];
                            if (startOff < 0 || endOff < startOff)
                            {
                                supported = false;
                                break;
                            }
                            rawData += (long)endOff - startOff;
                        }
                        if (incCol != null)
                        {
                            int* oPtr = null;
                            int incColCount = incCol.Count;
                            if (incColCount > 0 && incCol.TryGetBinaryOffsetPointer(out nint incOffPtr))
                            {
                                oPtr = (int*)incOffPtr;
                            }
                            var incOffsets = incCwo?.Offsets;
                            for (int j = 0; j < incCount; j++)
                            {
                                int rowIdx = incomingKeys[incomingKeyIndices[j]].RowIndex;
                                int r = incOffsets != null ? incOffsets[rowIdx] : rowIdx;
                                if (r == ColumnWithOffset.NullValueIndex)
                                {
                                    hasNulls = true;
                                    continue;
                                }
                                if (oPtr == null || (uint)r >= (uint)incColCount)
                                {
                                    supported = false;
                                    break;
                                }
                                int startOff = oPtr[r];
                                int endOff = oPtr[r + 1];
                                if (startOff < 0 || endOff < startOff)
                                {
                                    supported = false;
                                    break;
                                }
                                rawData += (long)endOff - startOff;
                            }
                        }
                        break;
                    }
                    case ArrowTypeId.Boolean:
                    {
                        if (incCwo != null && incCwo.HasNullOffsets_ReadOnly())
                        {
                            hasNulls = true;
                        }
                        rawData = BitmapByteLength(totalRows);
                        break;
                    }
                    default:
                        supported = false;
                        break;
                }

                if (!supported)
                {
                    continue;
                }

                long rawVal = hasNulls ? BitmapByteLength(totalRows) : 0;
                const int maxRawBuf = (IMemoryAllocator.MaxSlabBodyLength - 64) / 2;
                if (rawData > maxRawBuf || rawOffsets > maxRawBuf || rawVal > maxRawBuf)
                {
                    return false;
                }

                ref var p = ref plans[c];
                p.Type = type;
                p.IntElementSize = intElemSize;
                p.AllocateValidity = hasNulls;
                p.DataRawBytes = (int)rawData;
                p.OffsetRawBytes = (int)rawOffsets;
                p.ValidityRawBytes = (int)rawVal;
                totalRawBodyBytes += rawData + rawOffsets + rawVal;
                anySlabColumn = true;
            }

            if (!anySlabColumn || totalRawBodyBytes > IMemoryAllocator.MaxSlabBodyLength)
            {
                return false;
            }

            int bodyBytes = (int)totalRawBodyBytes;
            long slabBytes = 0;
            for (int c = 0; c < columnCount; c++)
            {
                ref var p = ref plans[c];
                if (p.Type == ArrowTypeId.Null)
                {
                    continue;
                }
                if (!TryAddSplitSlot(p.DataRawBytes, bodyBytes, maxPageSize, ref slabBytes, out p.DataSlotBytes))
                {
                    return false;
                }
                if (p.OffsetRawBytes > 0 && !TryAddSplitSlot(p.OffsetRawBytes, bodyBytes, maxPageSize, ref slabBytes, out p.OffsetSlotBytes))
                {
                    return false;
                }
                if (p.AllocateValidity && !TryAddSplitSlot(p.ValidityRawBytes, bodyBytes, maxPageSize, ref slabBytes, out p.ValiditySlotBytes))
                {
                    return false;
                }
            }

            if (slabBytes <= 0)
            {
                return false;
            }
            totalSlabBytes = (int)slabBytes;
            return true;
        }

        private unsafe ColumnKeyStorageContainer MaterializeSplitContainer(ReadOnlySpan<SplitColumnPlan> plans, int totalSlabBytes)
        {
            var shells = _pool.Rent();
            FlowtideMemorySlab slab = default;
            FlowtideMemory pendingValMem = default;
            FlowtideMemory pendingMem1 = default;
            FlowtideMemory pendingMem2 = default;
            int builtColumns = 0;
            ColumnKeyStorageContainer container;
            try
            {
                slab = memoryAllocator.AllocateSlab(totalSlabBytes);
                int writeOffset = 0;

                for (int c = 0; c < columnCount; c++)
                {
                    var dstCol = shells[c];
                    ref readonly var p = ref plans[c];
                    if (p.Type == ArrowTypeId.Null)
                    {
                        dstCol.Assign(memoryAllocator);
                        builtColumns++;
                        continue;
                    }

                    if (p.AllocateValidity)
                    {
                        pendingValMem = slab.CreateSlice(writeOffset, p.ValiditySlotBytes);
                        writeOffset += p.ValiditySlotBytes;
                        // Defensive zero-clear so poisoned/reused slabs never expose stale validity bits.
                        NativeMemory.Clear(pendingValMem.Pointer, (nuint)pendingValMem.Length);
                    }

                    if (p.OffsetSlotBytes > 0)
                    {
                        pendingMem1 = slab.CreateSlice(writeOffset, p.OffsetSlotBytes);
                        writeOffset += p.OffsetSlotBytes;
                        ((int*)pendingMem1.Pointer)[0] = 0;
                        pendingMem2 = slab.CreateSlice(writeOffset, p.DataSlotBytes);
                        writeOffset += p.DataSlotBytes;
                    }
                    else
                    {
                        pendingMem1 = slab.CreateSlice(writeOffset, p.DataSlotBytes);
                        writeOffset += p.DataSlotBytes;
                        if (p.Type == ArrowTypeId.Boolean)
                        {
                            // Defensive zero-clear so poisoned/reused slabs never expose stale bool bits.
                            NativeMemory.Clear(pendingMem1.Pointer, (nuint)pendingMem1.Length);
                        }
                    }

                    var reusable = dstCol.DetachPooledDataColumn();
                    IDataColumn dataCol;
                    switch (p.Type)
                    {
                        case ArrowTypeId.Int64:
                        {
                            int bitWidth = p.IntElementSize * 8;
                            if (reusable is IntegerColumn ic)
                            {
                                // IntegerColumn.Reset frees its memory parameter on invalid bitWidth; transfer before call.
                                FlowtideMemory intMem = pendingMem1;
                                pendingMem1 = default;
                                ic.Reset(memoryAllocator, intMem, 0, bitWidth);
                                dataCol = ic;
                            }
                            else
                            {
                                try
                                {
                                    dataCol = new IntegerColumn(memoryAllocator, pendingMem1, 0, bitWidth);
                                }
                                catch (NotImplementedException)
                                {
                                    // IntegerColumn ctor already freed pendingMem1 before throwing NotImplementedException.
                                    pendingMem1 = default;
                                    throw;
                                }
                            }
                            break;
                        }
                        case ArrowTypeId.String:
                            if (reusable is StringColumn sc) { sc.Reset(pendingMem1, 1, pendingMem2); dataCol = sc; }
                            else { dataCol = new StringColumn(pendingMem1, 1, pendingMem2, memoryAllocator); }
                            break;
                        case ArrowTypeId.Binary:
                            if (reusable is BinaryColumn bc) { bc.Reset(pendingMem1, 1, pendingMem2); dataCol = bc; }
                            else { dataCol = new BinaryColumn(pendingMem1, 1, pendingMem2, memoryAllocator); }
                            break;
                        case ArrowTypeId.Double:
                            if (reusable is DoubleColumn dc) { dc.Reset(pendingMem1, 0); dataCol = dc; }
                            else { dataCol = new DoubleColumn(pendingMem1, 0, memoryAllocator); }
                            break;
                        case ArrowTypeId.Decimal128:
                            if (reusable is DecimalColumn dec) { dec.Reset(pendingMem1, 0); dataCol = dec; }
                            else { dataCol = new DecimalColumn(pendingMem1, 0, memoryAllocator); }
                            break;
                        case ArrowTypeId.Timestamp:
                            if (reusable is TimestampTzColumn tc) { tc.Reset(pendingMem1, 0); dataCol = tc; }
                            else { dataCol = new TimestampTzColumn(pendingMem1, 0, memoryAllocator); }
                            break;
                        case ArrowTypeId.RowRef:
                            if (reusable is RowRefColumn rc) { rc.Reset(pendingMem1, 0); dataCol = rc; }
                            else { dataCol = new RowRefColumn(pendingMem1, 0, memoryAllocator); }
                            break;
                        case ArrowTypeId.Boolean:
                            if (reusable is BoolColumn boolCol) { boolCol.Reset(pendingMem1, 0); dataCol = boolCol; }
                            else { dataCol = new BoolColumn(pendingMem1, 0, memoryAllocator); }
                            break;
                        default:
                            throw new InvalidOperationException($"Unsupported split column type {p.Type}.");
                    }

#pragma warning disable RS0042
                    dstCol.Assign(0, dataCol, p.AllocateValidity ? new BitmapList(pendingValMem, 0) : default, p.Type, memoryAllocator);
#pragma warning restore RS0042
                    pendingValMem = default;
                    pendingMem1 = default;
                    pendingMem2 = default;
                    builtColumns++;
                }

                container = new ColumnKeyStorageContainer(shells, _pool, 0);
            }
            catch
            {
                if (!pendingValMem.IsNull) memoryAllocator.Free(ref pendingValMem);
                if (!pendingMem1.IsNull) memoryAllocator.Free(ref pendingMem1);
                if (!pendingMem2.IsNull) memoryAllocator.Free(ref pendingMem2);
                for (int j = 0; j < builtColumns; j++)
                {
                    shells[j].DisposeForPool();
                }
                memoryAllocator.ReleaseSlab(ref slab);
                _pool.Return(shells);
                throw;
            }

            try
            {
                memoryAllocator.ReleaseSlab(ref slab);
            }
            catch
            {
                container.Dispose();
                throw;
            }
            return container;
        }

        private static readonly FieldInfo _memoryOwnerField = GetMethodArrowBufferMemoryOwner();
        private static FieldInfo GetMethodArrowBufferMemoryOwner()
        {
            var fieldInfo = typeof(RecordBatch).GetField("_memoryOwner", BindingFlags.NonPublic | BindingFlags.Instance);
            return fieldInfo!;
        }

        public ColumnKeyStorageContainer Deserialize(ref SequenceReader<byte> reader)
        {
            var shells = _pool.Rent();
            bool shellsPopulated = false;
            EventBatchData? fallbackBatch = null;
            try
            {
                var batchResult = _batchSerializer.DeserializeInto(ref reader, memoryAllocator, shells, _padForMutation);
                if (ReferenceEquals(batchResult.EventBatch, null))
                {
                    shellsPopulated = true;
                    return new ColumnKeyStorageContainer(shells, _pool, batchResult.Count);
                }
                // Fallback path when deserialized field count differed from columnCount
                fallbackBatch = batchResult.EventBatch;
                var fallbackContainer = new ColumnKeyStorageContainer(fallbackBatch.Columns.Count, fallbackBatch, batchResult.Count);
                _pool.Return(shells);
                return fallbackContainer;
            }
            catch
            {
                fallbackBatch?.Dispose();
                if (shellsPopulated)
                {
                    for (int i = 0; i < shells.Length; i++)
                    {
                        shells[i].DisposeForPool();
                    }
                }
                _pool.Return(shells);
                throw;
            }
        }

        public void Serialize(in IBufferWriter<byte> writer, in ColumnKeyStorageContainer values)
        {
            _batchSerializer.Serialize(writer, values._data, values.Count);
        }

        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context)
        {
            return Task.CompletedTask;
        }

        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context)
        {
            return Task.CompletedTask;
        }
    }
}
