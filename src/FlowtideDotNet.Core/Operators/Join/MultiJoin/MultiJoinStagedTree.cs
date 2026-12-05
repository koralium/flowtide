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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using System.Runtime.InteropServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators.Join.MultiJoin
{
    /// <summary>
    /// Double-buffered ephemeral B+ trees that sort scattered input batches off the main tree.
    /// </summary>
    internal sealed class MultiJoinStagedTree
    {
        private readonly MultiJoinInput _plan;
        private readonly int _index;
        private IStateManagerClient? _client;
        private readonly MultiJoinTreeWriter?[] _trees = new MultiJoinTreeWriter?[2];
        private int _active;
        private long _activeRows;
        private long _activeBytes;

        public bool Active { get; set; }

        public bool HasActiveData => _activeRows > 0;

        public long ActiveRows => _activeRows;

        public long ActiveBytes => _activeBytes;

        public int DrainingIndex { get; private set; } = -1;

        public long DrainingRows { get; private set; }

        public Task? DrainTask { get; set; }

        public Channel<StreamEventBatch>? DrainChannel { get; set; }

        public Task<bool>? PendingWaitToRead { get; set; }

        public bool IsDraining => DrainTask != null;

        public MultiJoinStagedTree(MultiJoinInput plan, int index)
        {
            _plan = plan;
            _index = index;
        }

        public void Initialize(IStateManagerClient client)
        {
            _client = client;
            _trees[0] = null;
            _trees[1] = null;
            _active = 0;
            _activeRows = 0;
            _activeBytes = 0;
            DrainingIndex = -1;
            DrainingRows = 0;
            DrainTask = null;
            DrainChannel = null;
            PendingWaitToRead = null;
            Active = false;
        }

        private async ValueTask EnsureTrees(IMemoryAllocator allocator)
        {
            if (_trees[0] != null)
            {
                return;
            }
            var client = _client ?? throw new InvalidOperationException("MultiJoinStagedTree used before Initialize.");
            var first = await MultiJoinInputState.CreateWriter(client, $"stg{_index}_0", _plan.PrimaryOrder, _plan.ColumnCount, allocator, ephemeral: true);
            var second = await MultiJoinInputState.CreateWriter(client, $"stg{_index}_1", _plan.PrimaryOrder, _plan.ColumnCount, allocator, ephemeral: true);
            // Ephemeral clients survive across rollback/restore under the same name, start empty
            await first.Tree.Clear();
            await second.Tree.Clear();
            _trees[0] = first;
            _trees[1] = second;
        }

        /// <summary>
        /// Inserts a batch into the currently active temporary B+ tree.
        /// </summary>
        public async ValueTask AddBatch(EventBatchData batch, PrimitiveList<int> weights, int count, IMemoryAllocator allocator)
        {
            await EnsureTrees(allocator);
            var writer = _trees[_active]!;
            int batchBytes = batch.GetByteSize() + count * sizeof(int);
            try
            {
                writer.Prepare(batch, count);
                MemoryMarshal.Cast<int, MultiJoinWeight>(weights.Span.Slice(0, count)).CopyTo(writer.Values);
                await writer.Inserter.ApplyBatch(
                    writer.Refs,
                    writer.Values,
                    count,
                    writer.Sorted,
                    writer.Tags,
                    new MultiJoinSecondaryMutator(writer.ColumnCount),
                    batchBytes);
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
            if (DrainingIndex >= 0)
            {
                throw new InvalidOperationException("Cannot swap staged tree while previous draining tree has not been cleared.");
            }
            int drainIdx = _active;
            long rows = _activeRows;
            _active ^= 1;
            _activeRows = 0;
            _activeBytes = 0;
            DrainingIndex = drainIdx;
            DrainingRows = rows;
            return (_trees[drainIdx]!, rows);
        }

        /// <summary>
        /// Restores the active tree state when starting the background drain task throws before running.
        /// </summary>
        public void RevertSwap(long previousBytes)
        {
            if (DrainingIndex < 0)
            {
                return;
            }
            _active = DrainingIndex;
            _activeRows = DrainingRows;
            _activeBytes = previousBytes;
            DrainingIndex = -1;
            DrainingRows = 0;
        }

        public async Task ClearDraining()
        {
            int idx = DrainingIndex;
            DrainingIndex = -1;
            DrainingRows = 0;
            if (idx >= 0 && _trees[idx] != null)
            {
                await _trees[idx]!.Tree.Clear();
            }
        }

        public async Task ClearAll()
        {
            _activeRows = 0;
            _activeBytes = 0;
            DrainingIndex = -1;
            DrainingRows = 0;
            Active = false;
            if (_trees[0] != null)
            {
                await _trees[0]!.Tree.Clear();
            }
            if (_trees[1] != null)
            {
                await _trees[1]!.Tree.Clear();
            }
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
                        weights = new PrimitiveList<int>(allocator, count * Math.Min(maxPages, 4));
                        iterations = new PrimitiveList<uint>(allocator, count * Math.Min(maxPages, 4));
                    }

                    var pageBatch = keys._data;
                    for (int c = 0; c < columnCount; c++)
                    {
                        columns[c].InsertRangeFrom(columns[c].Count, pageBatch.Columns[c], 0, count);
                    }

                    var pageValues = page.Values;
                    for (int i = 0; i < count; i++)
                    {
                        weights!.Add(pageValues.Get(i).Value);
                        iterations!.Add(0);
                    }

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
    }
}
