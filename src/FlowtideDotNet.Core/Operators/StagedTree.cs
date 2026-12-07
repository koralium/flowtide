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
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using System.Runtime.InteropServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Double-buffered ephemeral B+ trees that sort scattered input batches off an operator's main tree.
    /// </summary>
    internal sealed class StagedTree
    {
        private readonly List<int> _keyOrder;
        private readonly int _columnCount;
        private readonly string _namePrefix;
        private readonly bool _keepZeroWeightTombstones;
        private IStateManagerClient? _client;
        private readonly MultiJoinTreeWriter?[] _trees = new MultiJoinTreeWriter?[2];
        private int _active;
        private long _activeRows;
        private long _activeBytes;
        private volatile int _drainingIndex = -1;
        private long _drainingRows;

        public bool Active { get; set; }

        public bool NextFlushHitByteCeiling { get; set; }

        public bool ShouldEscalate { get; private set; }

        public bool HasActiveData => _activeRows > 0;

        public long ActiveRows => _activeRows;

        public long ActiveBytes => _activeBytes;

        public int ColumnCount => _columnCount;

        public IReadOnlyList<int> KeyOrder => _keyOrder;

        public int DrainingIndex => _drainingIndex;

        public long DrainingRows => Volatile.Read(ref _drainingRows);

        public Task? DrainTask { get; set; }

        public Channel<StreamEventBatch>? DrainChannel { get; set; }

        public Task<bool>? PendingWaitToRead { get; set; }

        public CancellationTokenSource? DrainCts { get; set; }

        public bool IsDraining => DrainTask != null;

        public StagedTree(List<int> keyOrder, int columnCount, string namePrefix, bool keepZeroWeightTombstones = false)
        {
            _keyOrder = keyOrder;
            _columnCount = columnCount;
            _namePrefix = namePrefix;
            _keepZeroWeightTombstones = keepZeroWeightTombstones;
        }

        private readonly struct StagedTombstoneMutator : IRowMutator<ColumnRowReference, MultiJoinWeight>
        {
            private readonly int _columnCount;

            public StagedTombstoneMutator(int columnCount)
            {
                _columnCount = columnCount;
            }

            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                MultiJoinSecondaryMutator.AddSizes(_columnCount, keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in MultiJoinWeight existingData, ref MultiJoinWeight incomingData, int sortedIndex)
            {
                if (incomingData.Value == 0)
                {
                    return GenericWriteOperation.None;
                }
                if (!exists)
                {
                    return GenericWriteOperation.Upsert;
                }
                // Keep cancelled rows as weight-0 tombstones so downstream change tracking still marks the key
                incomingData = new MultiJoinWeight(existingData.Value + incomingData.Value);
                return GenericWriteOperation.Upsert;
            }
        }

        public async ValueTask InitializeAsync(IStateManagerClient client, IMemoryAllocator allocator)
        {
            ResetInMemory();
            _client = client;
            // Clear surviving ephemeral trees from a previous generation even if Tier-3 does not re-escalate
            string name0 = $"{_namePrefix}_0";
            string name1 = $"{_namePrefix}_1";
            if (client.StateExists(name0))
            {
                var first = await MultiJoinInputState.CreateWriter(client, name0, _keyOrder, _columnCount, allocator, ephemeral: true);
                await first.Tree.Clear();
            }
            if (client.StateExists(name1))
            {
                var second = await MultiJoinInputState.CreateWriter(client, name1, _keyOrder, _columnCount, allocator, ephemeral: true);
                await second.Tree.Clear();
            }
        }

        /// <summary>
        /// Drops references to state clients and resets in-memory tracking without touching disposed clients.
        /// </summary>
        public void ResetInMemory()
        {
            _client = null;
            _trees[0] = null;
            _trees[1] = null;
            _active = 0;
            _activeRows = 0;
            _activeBytes = 0;
            _drainingIndex = -1;
            Volatile.Write(ref _drainingRows, 0);
            DrainTask = null;
            DrainChannel = null;
            PendingWaitToRead = null;
            DrainCts = null;
            Active = false;
            NextFlushHitByteCeiling = false;
            ShouldEscalate = false;
        }

        /// <summary>
        /// Updates the Tier-3 escalation latch from primary-tree flush density and cache misses.
        /// </summary>
        public void RecordPrimaryFlush(int rowCount, int primaryLeafHits, long primaryCacheMisses, bool wasBuffering, bool hitByteCeiling)
        {
            if (rowCount < DeferredInsertBuffer.MinRowsForSignal || primaryLeafHits <= 0)
            {
                return;
            }
            bool heavyCacheMiss = wasBuffering && primaryCacheMisses >= 1000 && primaryCacheMisses * 2 >= primaryLeafHits;
            if (heavyCacheMiss || (hitByteCeiling && rowCount < primaryLeafHits * DeferredInsertBuffer.EnterDensityThreshold))
            {
                ShouldEscalate = true;
            }
        }

        public void ClearEscalation()
        {
            Active = false;
            NextFlushHitByteCeiling = false;
            ShouldEscalate = false;
        }

        private async ValueTask EnsureTrees(IMemoryAllocator allocator)
        {
            if (_trees[0] != null)
            {
                return;
            }
            var client = _client ?? throw new InvalidOperationException("StagedTree used before Initialize.");
            var first = await MultiJoinInputState.CreateWriter(client, $"{_namePrefix}_0", _keyOrder, _columnCount, allocator, ephemeral: true);
            var second = await MultiJoinInputState.CreateWriter(client, $"{_namePrefix}_1", _keyOrder, _columnCount, allocator, ephemeral: true);
            // Ephemeral clients survive across rollback/restore under the same name, start empty
            await first.Tree.Clear();
            await second.Tree.Clear();
            _trees[0] = first;
            _trees[1] = second;
        }

        private static long GetCopiedBatchByteSize(EventBatchData batch, int count)
        {
            if (count <= 0)
            {
                return 0;
            }
            long size = 0;
            var columns = batch.Columns;
            for (int c = 0; c < columns.Count; c++)
            {
                var col = columns[c];
                if (col is ColumnWithOffset view)
                {
                    var innerType = view.InnerColumn.Type;
                    long innerBytes = innerType != ArrowTypeId.Null &&
                        innerType != ArrowTypeId.Boolean &&
                        ColumnWithOffset.IsFixedWidthType(innerType)
                        ? view.InnerColumn.GetByteSize()
                        : 0;
                    size += view.GetSelectedByteSize(count, innerBytes);
                }
                else
                {
                    size += col.GetByteSize();
                }
            }
            return size;
        }

        /// <summary>
        /// Inserts a batch into the currently active temporary B+ tree.
        /// </summary>
        public async ValueTask AddBatch(EventBatchData batch, PrimitiveList<int> weights, int count, IMemoryAllocator allocator)
        {
            await EnsureTrees(allocator);
            var writer = _trees[_active]!;
            long batchBytes = GetCopiedBatchByteSize(batch, count) + (long)count * sizeof(int);
            try
            {
                writer.Prepare(batch, count);
                MemoryMarshal.Cast<int, MultiJoinWeight>(weights.Span.Slice(0, count)).CopyTo(writer.Values);
                int estimatedBytes = (int)Math.Min(batchBytes, int.MaxValue);
                if (_keepZeroWeightTombstones)
                {
                    await writer.Inserter.ApplyBatch(
                        writer.Refs,
                        writer.Values,
                        count,
                        writer.Sorted,
                        writer.Tags,
                        new StagedTombstoneMutator(writer.ColumnCount),
                        estimatedBytes);
                }
                else
                {
                    await writer.Inserter.ApplyBatch(
                        writer.Refs,
                        writer.Values,
                        count,
                        writer.Sorted,
                        writer.Tags,
                        new MultiJoinSecondaryMutator(writer.ColumnCount),
                        estimatedBytes);
                }
            }
            finally
            {
                writer.Release(count);
            }

            _activeRows += count;
            _activeBytes += batchBytes;
        }

        /// <summary>
        /// Swaps the active temporary tree to become the draining tree and switches inserts to the other (cleared) tree.
        /// </summary>
        public (MultiJoinTreeWriter Tree, long Rows) SwapForDrain()
        {
            if (_drainingIndex >= 0)
            {
                throw new InvalidOperationException("Cannot swap staged tree while previous draining tree has not been cleared.");
            }
            int drainIdx = _active;
            long rows = _activeRows;
            _active ^= 1;
            _activeRows = 0;
            _activeBytes = 0;
            Volatile.Write(ref _drainingRows, rows);
            _drainingIndex = drainIdx;
            return (_trees[drainIdx]!, rows);
        }

        /// <summary>
        /// Restores the active tree state when starting the background drain task throws before running.
        /// </summary>
        public void RevertSwap(long previousBytes)
        {
            int idx = _drainingIndex;
            if (idx < 0)
            {
                return;
            }
            _active = idx;
            _activeRows = Volatile.Read(ref _drainingRows);
            _activeBytes = previousBytes;
            _drainingIndex = -1;
            Volatile.Write(ref _drainingRows, 0);
        }

        public async Task ClearDraining()
        {
            int idx = _drainingIndex;
            if (idx >= 0 && _trees[idx] != null)
            {
                await _trees[idx]!.Tree.Clear();
            }
            Volatile.Write(ref _drainingRows, 0);
            _drainingIndex = -1;
        }

        /// <summary>
        /// Copies up to <paramref name="maxPages"/> consecutive leaf pages into a rented sorted batch, or null when done.
        /// </summary>
        public static async ValueTask<EventBatchWeighted?> ReadSortedChunk(
            IAsyncEnumerator<IBPlusTreePageIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> enumerator,
            int columnCount,
            int maxPages,
            IMemoryAllocator allocator)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxPages, 0);

            IColumn[]? columns = null;
            PrimitiveList<int>? weights = null;
            PrimitiveList<uint>? iterations = null;
            int pagesTaken = 0;
            int totalRows = 0;

            try
            {
                while (pagesTaken < maxPages && await enumerator.MoveNextAsync())
                {
                    var page = enumerator.Current;
                    var keys = page.Keys;
                    int count = keys.Count;
                    if (count == 0)
                    {
                        continue;
                    }

                    if (columns == null)
                    {
                        columns = new IColumn[columnCount];
                        for (int c = 0; c < columnCount; c++)
                        {
                            columns[c] = Column.Create(allocator);
                        }
                        int initialCapacity = (int)Math.Min((long)count * maxPages, 1_048_576);
                        weights = new PrimitiveList<int>(allocator, initialCapacity);
                        iterations = new PrimitiveList<uint>(allocator, initialCapacity);
                    }

                    var pageBatch = keys._data;
                    for (int c = 0; c < columnCount; c++)
                    {
                        columns[c].InsertRangeFrom(columns[c].Count, pageBatch.Columns[c], 0, count);
                    }

                    int offset = weights!.Count;
                    weights.MoveAtIndex(offset, count);
                    MemoryMarshal.Cast<byte, int>(page.Values.SlicedSpan.Slice(0, count * sizeof(int))).CopyTo(weights.Span.Slice(offset, count));
                    iterations!.InsertStaticRange(offset, 0u, count);

                    totalRows += count;
                    pagesTaken++;
                }

                if (totalRows == 0)
                {
                    return null;
                }

                var result = new EventBatchWeighted(weights!, iterations!, new EventBatchData(columns!));
                result.Rent(1);
                return result;
            }
            catch
            {
                if (columns != null)
                {
                    for (int c = 0; c < columns.Length; c++)
                    {
                        columns[c]?.Dispose();
                    }
                }
                weights?.Dispose();
                iterations?.Dispose();
                throw;
            }
        }

        private static bool KeysEqual(
            IColumn[] leftCols,
            int leftRow,
            EventBatchData rightBatch,
            int rightRow,
            IReadOnlyList<int> keyOrder,
            DataValueContainer leftVal,
            DataValueContainer rightVal)
        {
            for (int i = 0; i < keyOrder.Count; i++)
            {
                int col = keyOrder[i];
                leftCols[col].GetValueAt(leftRow, leftVal, default);
                rightBatch.Columns[col].GetValueAt(rightRow, rightVal, default);
                if (DataValueComparer.CompareTo(leftVal, rightVal) != 0)
                {
                    return false;
                }
            }
            return true;
        }

        internal sealed class KeyAlignedCursor
        {
            public bool HasPage;
            public int PageOffset;
            public bool LastGroupContinues;
            public readonly DataValueContainer LeftValue = new DataValueContainer();
            public readonly DataValueContainer RightValue = new DataValueContainer();
        }

        /// <summary>
        /// Copies up to <paramref name="maxPages"/> consecutive leaf pages into a rented sorted batch,
        /// extending by at most one extra leaf page to complete a boundary-straddling <paramref name="keyOrder"/>
        /// group. If the final group still continues onto the next page after the bounded extension, sets
        /// <see cref="KeyAlignedCursor.LastGroupContinues"/> to <see langword="true"/> so the caller can
        /// preserve mid-group state across bounded chunks without unbounded memory growth.
        /// </summary>
        public static async ValueTask<EventBatchWeighted?> ReadKeyAlignedSortedChunk(
            IAsyncEnumerator<IBPlusTreePageIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> enumerator,
            IReadOnlyList<int> keyOrder,
            int columnCount,
            int maxPages,
            IMemoryAllocator allocator,
            KeyAlignedCursor cursor,
            CancellationToken ct)
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxPages, 0);

            cursor.LastGroupContinues = false;
            int maxTotalPages = maxPages < int.MaxValue ? maxPages + 1 : int.MaxValue;

            IColumn[]? columns = null;
            PrimitiveList<int>? weights = null;
            PrimitiveList<uint>? iterations = null;
            int pagesTaken = 0;
            int totalRows = 0;

            try
            {
                while (true)
                {
                    if (!cursor.HasPage)
                    {
                        ct.ThrowIfCancellationRequested();
                        if (!await enumerator.MoveNextAsync())
                        {
                            break;
                        }
                        cursor.HasPage = true;
                        cursor.PageOffset = 0;
                    }

                    var page = enumerator.Current;
                    var keys = page.Keys;
                    int count = keys.Count;
                    if (cursor.PageOffset >= count)
                    {
                        cursor.HasPage = false;
                        cursor.PageOffset = 0;
                        continue;
                    }

                    int takeStart = cursor.PageOffset;
                    int takeEnd;
                    bool finishChunk = false;

                    if (pagesTaken < maxPages)
                    {
                        takeEnd = count;
                    }
                    else
                    {
                        // Already reached maxPages; check whether the next row continues the last group
                        var pageBatchCheck = keys._data;
                        int lastRow = totalRows - 1;
                        if (!KeysEqual(columns!, lastRow, pageBatchCheck, takeStart, keyOrder, cursor.LeftValue, cursor.RightValue))
                        {
                            break;
                        }
                        if (pagesTaken >= maxTotalPages)
                        {
                            cursor.LastGroupContinues = true;
                            break;
                        }
                        int cut = takeStart + 1;
                        while (cut < count && KeysEqual(columns!, lastRow, pageBatchCheck, cut, keyOrder, cursor.LeftValue, cursor.RightValue))
                        {
                            cut++;
                        }
                        takeEnd = cut;
                        finishChunk = cut < count;
                    }

                    int takeCount = takeEnd - takeStart;
                    if (columns == null)
                    {
                        columns = new IColumn[columnCount];
                        for (int c = 0; c < columnCount; c++)
                        {
                            columns[c] = Column.Create(allocator);
                        }
                        int initialCapacity = (int)Math.Min((long)Math.Max(takeCount, count) * maxPages, 1_048_576);
                        weights = new PrimitiveList<int>(allocator, initialCapacity);
                        iterations = new PrimitiveList<uint>(allocator, initialCapacity);
                    }

                    var pageBatch = keys._data;
                    for (int c = 0; c < columnCount; c++)
                    {
                        columns[c].InsertRangeFrom(columns[c].Count, pageBatch.Columns[c], takeStart, takeCount);
                    }

                    int offset = weights!.Count;
                    weights.MoveAtIndex(offset, takeCount);
                    MemoryMarshal.Cast<byte, int>(page.Values.SlicedSpan.Slice(takeStart * sizeof(int), takeCount * sizeof(int)))
                        .CopyTo(weights.Span.Slice(offset, takeCount));
                    iterations!.InsertStaticRange(offset, 0u, takeCount);

                    totalRows += takeCount;

                    if (takeEnd < count)
                    {
                        cursor.PageOffset = takeEnd;
                        if (finishChunk)
                        {
                            break;
                        }
                    }
                    else
                    {
                        cursor.HasPage = false;
                        cursor.PageOffset = 0;
                        pagesTaken++;
                    }
                }

                if (totalRows == 0)
                {
                    return null;
                }

                var result = new EventBatchWeighted(weights!, iterations!, new EventBatchData(columns!));
                result.Rent(1);
                return result;
            }
            catch
            {
                if (columns != null)
                {
                    for (int c = 0; c < columns.Length; c++)
                    {
                        columns[c]?.Dispose();
                    }
                }
                weights?.Dispose();
                iterations?.Dispose();
                throw;
            }
        }
    }
}
