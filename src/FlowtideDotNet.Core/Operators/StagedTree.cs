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
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Per-input Tier-3 staging state holder and recovery cleanup coordinator.
    /// </summary>
    internal sealed class StagedTree
    {
        private readonly List<int> _keyOrder;
        private readonly int _columnCount;
        private readonly string _namePrefix;
        private readonly bool _keepZeroWeightTombstones;

        public bool Active { get; set; }

        public bool NextFlushHitByteCeiling { get; set; }

        public bool ShouldEscalate { get; private set; }

        internal BEpsilonTreeStage? BEpsilon { get; set; }

        public bool HasActiveData => BEpsilon?.HasData ?? false;

        public long ActiveBytes => BEpsilon?.LiveRawBytes ?? 0;

        public int ColumnCount => _columnCount;

        public IReadOnlyList<int> KeyOrder => _keyOrder;

        public string NamePrefix => _namePrefix;

        public bool KeepZeroWeightTombstones => _keepZeroWeightTombstones;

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

        public async ValueTask InitializeAsync(IStateManagerClient client, IMemoryAllocator allocator)
        {
            ResetInMemory();
            // Clear surviving ephemeral trees from a previous generation even if Tier-3 does not re-escalate.
            // Open B-epsilon buffer stores through BEpsilonTreeStage.OpenBufferStoreAsync so cached clients keep
            // the overlapped-read opt-in after restarts.
            string[] legacyNames =
            {
                $"{_namePrefix}_0",
                $"{_namePrefix}_1"
            };
            for (int i = 0; i < legacyNames.Length; i++)
            {
                string name = legacyNames[i];
                if (client.StateExists(name))
                {
                    var store = await MultiJoinInputState.CreateWriter(client, name, _keyOrder, _columnCount, allocator, ephemeral: true);
                    await store.Tree.Clear();
                }
            }
            for (int i = 0; i < 2; i++)
            {
                string name = $"{_namePrefix}_beps_pages_{i}";
                if (client.StateExists(name))
                {
                    var store = await BEpsilonTreeStage.OpenBufferStoreAsync(client, name, _keyOrder, _columnCount, allocator);
                    await store.Tree.Clear();
                }
            }
        }

        /// <summary>
        /// Drops references to state clients and resets in-memory tracking without touching disposed clients.
        /// </summary>
        public void ResetInMemory()
        {
            DrainTask = null;
            DrainChannel = null;
            PendingWaitToRead = null;
            DrainCts = null;
            BEpsilon = null;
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

        internal static long GetCopiedBatchByteSizeForCoordinator(EventBatchData batch, int count)
            => GetCopiedBatchByteSize(batch, count);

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
    }
}
