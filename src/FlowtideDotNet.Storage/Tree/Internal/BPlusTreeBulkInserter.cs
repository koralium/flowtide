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

using FlowtideDotNet.Storage.StateManager.Internal;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal readonly struct ExternalKeyComparer<T, TKeyContainer, TComparer> : IComparer<int>
        where TKeyContainer : IKeyContainer<T>
        where TComparer : IBplusTreeComparer<T, TKeyContainer>
    {
        private readonly T[] _keys;
        private readonly TComparer _comparer;

        public ExternalKeyComparer(T[] keys, TComparer comparer)
        {
            _keys = keys;
            _comparer = comparer;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Compare(int x, int y)
        {
            var cmp = _comparer.CompareTo(_keys[x], _keys[y]);
            if (cmp == 0)
            {
                return x.CompareTo(y);
            }
            return cmp;
        }
    }

    internal class BPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer>
        : IBPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer>,
          IBPlusTreePrefetchBulkInserter<K, V, TKeyContainer, TValueContainer>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        private readonly BPlusTree<K, V, TKeyContainer, TValueContainer> _tree;
        private int[] _sortedIndices = Array.Empty<int>();
        private int[] _duplicateTags = Array.Empty<int>();
        private int[] _insertSortedIndices = Array.Empty<int>();
        private int[] _insertTargetPositions = Array.Empty<int>();
        private int[] _deletePositions = Array.Empty<int>();
        private int[] _lookupBuffer = Array.Empty<int>();
        private int[] _prefixSumBuffer = Array.Empty<int>();
        private SplitBoundary[] _splitPointsBuffer = Array.Empty<SplitBoundary>();
        private int[] _lowerBounds = Array.Empty<int>();
        private int[] _upperBounds = Array.Empty<int>();
        private readonly List<BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping> _mappings;
        private K[]? _keys;
        private V[]? _values;
        private readonly List<BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping> _requireSplitMappings;
        private readonly List<BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping> _requireMergeMappings;
        private int _totalBatchByteSize;

        public int LeafHitCount => _mappings.Count;

        public BPlusTreeBulkInserter(BPlusTree<K, V, TKeyContainer, TValueContainer> tree)
        {
            _tree = tree;
            _mappings = new List<BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping>();
            _requireSplitMappings = new List<BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping>();
            _requireMergeMappings = new List<BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping>();
        }

        public async ValueTask ApplyBatch<TMutator>(K[] keys, V[] values, int keyLength, TMutator mutator, int totalBatchByteSize)
            where TMutator : IRowMutator<K, V>
        {
            if (keyLength == 0)
            {
                // Empty batch, split step would read stale keys
                _mappings.Clear();
                return;
            }
            _totalBatchByteSize = totalBatchByteSize;
            await StartBatch(keys, values, keyLength);
            await MutateBatch(mutator);
            await ApplySplitsAndMerges();
        }


        public async ValueTask ApplyBatch<TMutator>(K[] keys, V[] values, int keyLength, int[] sortedIndices, int[] duplicateTags, TMutator mutator, int totalBatchByteSize)
            where TMutator : IRowMutator<K, V>
        {
            if (keyLength == 0)
            {
                // Empty batch, split step would read stale keys
                _mappings.Clear();
                return;
            }
            _totalBatchByteSize = totalBatchByteSize;
            await StartBatch(keys, values, keyLength, sortedIndices, duplicateTags);
            await MutateBatch(mutator);
            await ApplySplitsAndMerges();
        }

        public async ValueTask ApplyBatchWithLeafPrefetch<TMutator>(K[] keys, V[] values, int keyLength, int[] sortedIndices, int[] duplicateTags, TMutator mutator, int totalBatchByteSize)
            where TMutator : IRowMutator<K, V>
        {
            if (keyLength == 0)
            {
                _mappings.Clear();
                return;
            }
            _totalBatchByteSize = totalBatchByteSize;
            await StartBatch(keys, values, keyLength, sortedIndices, duplicateTags);
            await MutateBatchWithLeafPrefetch(mutator);
            await ApplySplitsAndMerges();
        }

        public IBPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer> CreateLeafPrefetchWrapper()
            => new LeafPrefetchWrapper(this);

        private sealed class LeafPrefetchWrapper : IBPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer>
        {
            private readonly BPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer> _inner;

            public LeafPrefetchWrapper(BPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer> inner)
            {
                _inner = inner;
            }

            public int LeafHitCount => _inner.LeafHitCount;

            public int[] SortAndGetIndices(K[] keys, int keyLength)
                => _inner.SortAndGetIndices(keys, keyLength);

            public ValueTask ApplyBatch<TMutator>(K[] keys, V[] values, int keyLength, TMutator mutator, int totalBatchByteSize)
                where TMutator : IRowMutator<K, V>
                => _inner.ApplyBatch(keys, values, keyLength, mutator, totalBatchByteSize);

            public ValueTask ApplyBatch<TMutator>(K[] keys, V[] values, int keyLength, int[] sortedIndices, int[] duplicateTags, TMutator mutator, int totalBatchByteSize)
                where TMutator : IRowMutator<K, V>
                => _inner.ApplyBatchWithLeafPrefetch(keys, values, keyLength, sortedIndices, duplicateTags, mutator, totalBatchByteSize);
        }

        public int[] SortAndGetIndices(K[] keys, int keyLength)
        {
            if (keyLength > _sortedIndices.Length)
            {
                _sortedIndices = new int[keyLength];
            }
            var keyComparer = _tree.m_keyComparer;
            for (int i = 0; i < keyLength; i++)
            {
                _sortedIndices[i] = i;
            }
            var indicesSpan = _sortedIndices.AsSpan().Slice(0, keyLength);
            indicesSpan.Sort(new ExternalKeyComparer<K, TKeyContainer, IBplusTreeComparer<K, TKeyContainer>>(keys, keyComparer));
            return _sortedIndices;
        }

        private ValueTask StartBatch(K[] keys, V[] values, int keyLength, int[] sortedIndices, int[] duplicateTags)
        {
            ClearRepairs();
            _keys = keys;
            _values = values;
            _sortedIndices = sortedIndices;
            _duplicateTags = duplicateTags;
            _mappings.Clear();
            if (keyLength > _insertSortedIndices.Length)
            {
                _insertSortedIndices = new int[keyLength];
                _insertTargetPositions = new int[keyLength];
                _deletePositions = new int[keyLength];
                _lookupBuffer = new int[keyLength];
                _lowerBounds = new int[keyLength];
                _upperBounds = new int[keyLength];
            }
            return _tree.RouteSortedBatchRootAsync(keys, keyLength, sortedIndices, _tree.m_keyComparer, _mappings, _lowerBounds, _upperBounds, _lookupBuffer);
        }

        private ValueTask StartBatch(K[] keys, V[] values, int keyLength)
        {
            ClearRepairs();
            _keys = keys;
            _values = values;
            _mappings.Clear();
            if (keyLength > _sortedIndices.Length)
            {
                _sortedIndices = new int[keyLength];
                _insertSortedIndices = new int[keyLength];
                _insertTargetPositions = new int[keyLength];
                _deletePositions = new int[keyLength];
                _lookupBuffer = new int[keyLength];
                _lowerBounds = new int[keyLength];
                _upperBounds = new int[keyLength];
                _duplicateTags = new int[keyLength];
            }

            // Sort the keys and values by keys
            var keyComparer = _tree.m_keyComparer;

            for (int i = 0; i < keyLength; i++)
            {
                _sortedIndices[i] = i;
            }

            var indicesSpan = _sortedIndices.AsSpan().Slice(0, keyLength);
            indicesSpan.Sort(new ExternalKeyComparer<K, TKeyContainer, IBplusTreeComparer<K, TKeyContainer>>(keys,keyComparer));

            if (indicesSpan.Length > 0)
            {
                int currentGroup = 0;
                _duplicateTags[0] = 0;

                for (int i = 1; i < keyLength; i++)
                {
                    if (keyComparer.CompareTo(_keys[_sortedIndices[i - 1]], _keys[_sortedIndices[i]]) != 0)
                    {
                        currentGroup++;
                    }
                    _duplicateTags[i] = currentGroup;
                }
            }

            return _tree.RouteSortedBatchRootAsync(keys, keyLength, _sortedIndices, _tree.m_keyComparer, _mappings, _lowerBounds, _upperBounds, _lookupBuffer);
        }

        /// <summary>
        /// Leaves of the chunk being worked through, fetched before the first one is mutated.
        /// Holding them is what keeps them cached, a page nothing else references is the only
        /// kind eviction can reclaim, so every routed leaf in the chunk is safe until it is done.
        /// </summary>
        private LeafNode<K, V, TKeyContainer, TValueContainer>?[] _heldLeaves = Array.Empty<LeafNode<K, V, TKeyContainer, TValueContainer>?>();
        private long[]? _prefetchKeys;
        private int[]? _prefetchSlots;
        private IBPlusTreeNode?[]? _prefetchResults;

        private const int PrefetchWaveSize = 16;

        /// <summary>
        /// Every leaf the routing mapped will be read before this batch ends, so the ones already
        /// cached are held from the start instead of being left evictable until their turn.
        /// Holding costs no read and no extra cache work, it is the same lookup the old loop did
        /// and it takes only what is already there. Leaves that are not cached are read at their
        /// turn as before. A batch mapping more leaves than the cache can spare is worked through
        /// in chunks, past that point no scheme could keep them all resident.
        /// </summary>
        private async ValueTask MutateBatch<TMutator>(TMutator mutator)
            where TMutator : IRowMutator<K, V>
        {
            var chunkSize = Math.Min(_mappings.Count, _tree.m_stateClient.MaxHeldPages);
            if (chunkSize <= 0)
            {
                return;
            }
            if (_heldLeaves.Length < chunkSize)
            {
                _heldLeaves = new LeafNode<K, V, TKeyContainer, TValueContainer>?[chunkSize];
            }

            var chunkStart = 0;
            try
            {
                while (chunkStart < _mappings.Count)
                {
                    var chunkEnd = Math.Min(chunkStart + chunkSize, _mappings.Count);
                    // Hold the ones already cached. This reads nothing, a leaf that is not
                    // cached cannot be evicted, so there is nothing to hold and it is fetched
                    // below when its turn comes.
                    for (int i = chunkStart; i < chunkEnd; i++)
                    {
                        _heldLeaves[i - chunkStart] = _tree.m_stateClient.TryGetCachedValue(_mappings[i].LeafId, out var cached)
                                    ? cached as LeafNode<K, V, TKeyContainer, TValueContainer>
                                    : null;
                    }

                    for (int i = chunkStart; i < chunkEnd; i++)
                    {
                        var mapping = _mappings[i];
                        var slot = i - chunkStart;
                        var leaf = _heldLeaves[slot];
                        if (leaf == null)
                        {
                            // Was not cached when the chunk started, so it is read now.
                            var leafTask = _tree.m_stateClient.GetValue(mapping.LeafId);
                            leaf = (leafTask.IsCompletedSuccessfully ? leafTask.Result : await leafTask)
                                        as LeafNode<K, V, TKeyContainer, TValueContainer>;
                            _heldLeaves[slot] = leaf;
                        }
                        Debug.Assert(leaf != null, "Expected leaf node");
                        var insertCount = LeafMutateFromBatch(leaf, mutator, in mapping, _tree.m_keyComparer);

                        if (insertCount > 0)
                        {
                            // Do a NWay split here, data has not been inserted yet
                            // But all data is in the buffers etc
                            var leafByteSize = leaf.ByteSize;
                            var incomingSize = _prefixSumBuffer[insertCount - 1];
                            await NWaySplitAndMutate(leaf, mutator, mapping, insertCount, leafByteSize, incomingSize, _tree.m_stateClient.Metadata!.PageSizeBytes);
                        }

                        // Returned only once it is done, so it stays unevictable until then.
                        leaf.Return();
                        _heldLeaves[slot] = null;
                    }
                    chunkStart = chunkEnd;
                }
            }
            finally
            {
                // A throw part way through must not strand rents, a page nobody returns is
                // never evicted again.
                for (int slot = 0; slot < chunkSize; slot++)
                {
                    _heldLeaves[slot]?.Return();
                    _heldLeaves[slot] = null;
                }
            }
        }

        private LeafNode<K, V, TKeyContainer, TValueContainer>? ExtractLeafOrReturn(IBPlusTreeNode? node)
        {
            if (node == null)
            {
                return null;
            }
            if (node is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
            {
                return leaf;
            }
            node.Return();
            return null;
        }

        private int ScanWaveMisses(int scanFrom, int chunkStart, int chunkEnd, out int firstIdx, out int lastIdx)
        {
            _prefetchKeys ??= new long[PrefetchWaveSize];
            _prefetchSlots ??= new int[PrefetchWaveSize];
            int count = 0;
            firstIdx = -1;
            lastIdx = scanFrom;
            for (int j = scanFrom; j < chunkEnd && count < PrefetchWaveSize; j++)
            {
                int jSlot = j - chunkStart;
                if (_heldLeaves[jSlot] == null)
                {
                    if (firstIdx < 0)
                    {
                        firstIdx = j;
                    }
                    _prefetchKeys[count] = _mappings[j].LeafId;
                    _prefetchSlots[count] = jSlot;
                    lastIdx = j;
                    count++;
                }
            }
            return count;
        }

        private bool TryStartNextWavePrefetch(
            int scanFrom,
            int chunkStart,
            int chunkEnd,
            ref IStateBatchPrefetchHandle<IBPlusTreeNode>? pendingPrefetch,
            out int firstIdx,
            out int lastIdx,
            out int missCount)
        {
            firstIdx = -1;
            lastIdx = -1;
            missCount = 0;
            if (pendingPrefetch != null || scanFrom >= chunkEnd || !_tree.m_stateClient.HasSpilledPages)
            {
                return false;
            }
            int count = ScanWaveMisses(scanFrom, chunkStart, chunkEnd, out int foundFirst, out int foundLast);
            if (count < 2)
            {
                return false;
            }
            var handle = _tree.m_stateClient.StartPrefetchUncachedBatch(_prefetchKeys!.AsMemory(0, count));
            if (handle == null)
            {
                return false;
            }
            pendingPrefetch = handle;
            firstIdx = foundFirst;
            lastIdx = foundLast;
            missCount = count;
            return true;
        }

        private void DrainPrefetchResults(int count)
        {
            var results = _prefetchResults!;
            var slots = _prefetchSlots!;
            for (int m = 0; m < count; m++)
            {
                var fetchedLeaf = ExtractLeafOrReturn(results[m]);
                results[m] = null;
                if (fetchedLeaf != null)
                {
                    int targetSlot = slots[m];
                    if (_heldLeaves[targetSlot] == null)
                    {
                        _heldLeaves[targetSlot] = fetchedLeaf;
                    }
                    else
                    {
                        fetchedLeaf.Return();
                    }
                }
            }
        }

        private async ValueTask MutateBatchWithLeafPrefetch<TMutator>(TMutator mutator)
            where TMutator : IRowMutator<K, V>
        {
            var chunkSize = Math.Min(_mappings.Count, _tree.m_stateClient.MaxHeldPages);
            if (chunkSize <= 0)
            {
                return;
            }
            if (_heldLeaves.Length < chunkSize)
            {
                _heldLeaves = new LeafNode<K, V, TKeyContainer, TValueContainer>?[chunkSize];
            }

            var chunkStart = 0;
            IStateBatchPrefetchHandle<IBPlusTreeNode>? pendingPrefetch = null;
            int nextWaveFirstIdx = -1;
            int nextWaveLastIdx = -1;
            int nextMissCount = 0;
            bool faulted = true;

            try
            {
                while (chunkStart < _mappings.Count)
                {
                    var chunkEnd = Math.Min(chunkStart + chunkSize, _mappings.Count);
                    for (int i = chunkStart; i < chunkEnd; i++)
                    {
                        _heldLeaves[i - chunkStart] = _tree.m_stateClient.TryGetCachedValue(_mappings[i].LeafId, out var cached)
                                    ? ExtractLeafOrReturn(cached)
                                    : null;
                    }
                    // Start the first spilled wave eagerly when the chunk begins with cached hits.
                    if (_heldLeaves[0] != null && _tree.m_stateClient.HasSpilledPages)
                    {
                        TryStartNextWavePrefetch(chunkStart + 1, chunkStart, chunkEnd, ref pendingPrefetch, out nextWaveFirstIdx, out nextWaveLastIdx, out nextMissCount);
                    }

                    for (int i = chunkStart; i < chunkEnd; i++)
                    {
                        var mapping = _mappings[i];
                        var slot = i - chunkStart;
                        var leaf = _heldLeaves[slot];
                        if (leaf == null)
                        {
                            if (pendingPrefetch != null && i == nextWaveFirstIdx)
                            {
                                _prefetchResults ??= new IBPlusTreeNode?[PrefetchWaveSize];
                                var handle = pendingPrefetch;
                                int count = nextMissCount;
                                int completedLastIdx = nextWaveLastIdx;
                                pendingPrefetch = null;
                                nextWaveFirstIdx = -1;
                                nextWaveLastIdx = -1;
                                nextMissCount = 0;
                                try
                                {
                                    await handle.CompleteAsync(_prefetchResults);
                                }
                                finally
                                {
                                    DrainPrefetchResults(count);
                                }
                                // Launch the next spilled wave before mutating the current wave.
                                TryStartNextWavePrefetch(completedLastIdx + 1, chunkStart, chunkEnd, ref pendingPrefetch, out nextWaveFirstIdx, out nextWaveLastIdx, out nextMissCount);
                                leaf = _heldLeaves[slot];
                            }
                            else if (pendingPrefetch == null && _tree.m_stateClient.HasSpilledPages)
                            {
                                _prefetchResults ??= new IBPlusTreeNode?[PrefetchWaveSize];
                                int missCount = ScanWaveMisses(i, chunkStart, chunkEnd, out _, out int waveLastIdx);
                                if (missCount >= 2)
                                {
                                    try
                                    {
                                        await _tree.m_stateClient.FetchUncachedBatchAsync(_prefetchKeys!.AsMemory(0, missCount), _prefetchResults);
                                    }
                                    finally
                                    {
                                        DrainPrefetchResults(missCount);
                                    }
                                    // Launch the following spilled wave before mutating this wave.
                                    TryStartNextWavePrefetch(waveLastIdx + 1, chunkStart, chunkEnd, ref pendingPrefetch, out nextWaveFirstIdx, out nextWaveLastIdx, out nextMissCount);
                                    leaf = _heldLeaves[slot];
                                }
                            }

                            if (leaf == null)
                            {
                                var leafTask = _tree.m_stateClient.GetValue(mapping.LeafId);
                                var rawNode = leafTask.IsCompletedSuccessfully ? leafTask.Result : await leafTask;
                                leaf = ExtractLeafOrReturn(rawNode);
                                if (leaf == null)
                                {
                                    throw new InvalidOperationException($"Expected leaf node for page id {mapping.LeafId}.");
                                }
                                _heldLeaves[slot] = leaf;
                            }
                        }
                        Debug.Assert(leaf != null, "Expected leaf node");
                        var insertCount = LeafMutateFromBatch(leaf, mutator, in mapping, _tree.m_keyComparer);

                        if (insertCount > 0)
                        {
                            var leafByteSize = leaf.ByteSize;
                            var incomingSize = _prefixSumBuffer[insertCount - 1];
                            await NWaySplitAndMutate(leaf, mutator, mapping, insertCount, leafByteSize, incomingSize, _tree.m_stateClient.Metadata!.PageSizeBytes);
                        }

                        leaf.Return();
                        _heldLeaves[slot] = null;
                    }
                    if (pendingPrefetch != null)
                    {
                        var staleHandle = pendingPrefetch;
                        pendingPrefetch = null;
                        nextWaveFirstIdx = -1;
                        nextWaveLastIdx = -1;
                        nextMissCount = 0;
                        await staleHandle.DisposeAsync();
                    }
                    chunkStart = chunkEnd;
                }
                faulted = false;
            }
            finally
            {
                try
                {
                    if (pendingPrefetch != null)
                    {
                        Debug.Assert(faulted, "Chunk-end cleanup disposes pendingPrefetch on normal completion.");
                        var handle = pendingPrefetch;
                        pendingPrefetch = null;
                        try
                        {
                            await handle.DisposeAsync();
                        }
                        catch
                        {
                            // Preserve the primary exception when unwinding after a batch fault.
                        }
                    }
                }
                finally
                {
                    for (int slot = 0; slot < chunkSize; slot++)
                    {
                        _heldLeaves[slot]?.Return();
                        _heldLeaves[slot] = null;
                    }
                }
            }
        }

        // A batch that threw may have left its repairs behind
        private void ClearRepairs()
        {
            _requireSplitMappings.Clear();
            _requireMergeMappings.Clear();
        }

        private async ValueTask ApplySplitsAndMerges()
        {
            Debug.Assert(_keys != null);

            if (_requireSplitMappings.Count == 0 && _requireMergeMappings.Count == 0)
            {
                return;
            }


            // GenericWrite acquires UpperLevelGuard lazily only when a split or merge actually reaches
            // internal nodes at height >= 2 (or root/depth metadata), keeping leaf-only splits unguarded.
            // at the start we just split once, not multi splits, this can also be improved later to do X splits directly.
            for (int i = 0; i < _requireSplitMappings.Count; i++)
            {
                var map = _requireSplitMappings[i];
                var keyIndex = _sortedIndices[map.Offset];
                var firstKey = _keys[keyIndex];

                await _tree.RMWNoResult(firstKey, default, static (input, current, found) =>
                {
                    return (default, GenericWriteOperation.None);
                });
            }

            for (int i = 0; i < _requireMergeMappings.Count; i++)
            {
                var map = _requireMergeMappings[i];
                var keyIndex = _sortedIndices[map.Offset];
                var firstKey = _keys[keyIndex];

                await _tree.RMWNoResult(firstKey, default, static (input, current, found) =>
                {
                    return (default, GenericWriteOperation.None);
                });
            }

            _requireSplitMappings.Clear();
            _requireMergeMappings.Clear();
        }

        private int LeafMutateFromBatch<TMutator>(
            LeafNode<K, V, TKeyContainer, TValueContainer> leaf,
            TMutator mutator,
            in BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping mapping,
            IBplusTreeComparer<K, TKeyContainer> searchComparer)
            where TMutator : IRowMutator<K, V>
        {
            Debug.Assert(_values != null && _keys != null);
            int previousIndex = -1;

            var leafCount = leaf.keys.Count;
            int insertCounter = 0;
            int deleteCounter = 0;
            int insertOffset = 0;
            leaf.EnterWriteLock();
            try
            {
                // Track the previous key's state for duplicate detection.
                // Since keys are sorted, duplicates are always adjacent.
                int prevSortedIndex = -1;
                bool prevWasPendingInsert = false;
                bool prevWasPendingDelete = false;
                // Whether the key physically exists in the original leaf (before
                // deferred modifications). Needed to correctly cancel pending inserts:
                // if the key was never in the leaf, canceling is a no-op on the leaf.
                bool prevKeyExistsInLeaf = false;

                bool pureAppend = leafCount == 0;
                if (!pureAppend && mapping.Length > 4)
                {
                    // Skip bulk leaf search when all sorted keys are strictly after the last leaf key.
                    int lastLb = searchComparer.FindBoundries(in _keys[_sortedIndices[mapping.Offset]], in leaf.keys, leafCount - 1, leafCount - 1).lowerBounds;
                    if (lastLb < 0 && ~lastLb == leafCount)
                    {
                        pureAppend = true;
                    }
                }

                if (pureAppend)
                {
                    previousIndex = leafCount;
                }
                else
                {
                    var lowerBoundsSpan = _lowerBounds.AsSpan(0, mapping.Length);
                    var upperBoundsSpan = _upperBounds.AsSpan(0, mapping.Length);
                    var lookupBufferSpanSearch = _lookupBuffer.AsSpan(0, mapping.Length);
                    searchComparer.FindBoundriesBulk(
                        _keys,
                        _sortedIndices.AsSpan(mapping.Offset, mapping.Length),
                        leaf.keys,
                        lowerBoundsSpan,
                        upperBoundsSpan,
                        lookupBufferSpanSearch);
                }
                bool updated = false;
                for (int i = 0; i < mapping.Length; i++)
                {
                    var sortedIndex = mapping.Offset + i;
                    var keyIndex = _sortedIndices[sortedIndex];
                    var key = _keys[keyIndex];

                    // Detect duplicate: current key equals previous key in sorted order.
                    if (prevSortedIndex >= 0
                        && _duplicateTags[sortedIndex] == _duplicateTags[sortedIndex - 1])
                    {
                        //throw new InvalidOperationException("Duplicate");
                        if (prevWasPendingInsert)
                        {
                            // The previous duplicate queued a pending insert.
                            // Process this as an update to that pending insert.
                            Debug.Assert(insertCounter > 0);
                            var prevInsertKeyIndex = _insertSortedIndices[insertCounter - 1];
                            var pendingValue = _values[prevInsertKeyIndex];
                            var operation = mutator.Process(key, true, in pendingValue, ref _values[keyIndex], sortedIndex);

                            if (operation == GenericWriteOperation.Upsert)
                            {
                                // Replace the pending insert's key index so InsertFrom uses the new value
                                _insertSortedIndices[insertCounter - 1] = keyIndex;
                            }
                            else if (operation == GenericWriteOperation.Delete)
                            {
                                // Cancel the pending insert
                                insertCounter--;
                                prevWasPendingInsert = false;

                                if (prevKeyExistsInLeaf)
                                {
                                    insertOffset--;
                                    prevWasPendingDelete = true;
                                }
                                else
                                {
                                    // Key was never in the leaf.
                                    prevWasPendingDelete = false;
                                }
                            }
                            // None: keep the previous pending insert unchanged
                        }
                        else if (prevWasPendingDelete)
                        {
                            Debug.Assert(deleteCounter > 0);
                            var operation = mutator.Process(key, false, default!, ref _values[keyIndex], sortedIndex);

                            if (operation == GenericWriteOperation.Upsert)
                            {
                                deleteCounter--;
                                insertOffset++;

                                leaf.UpdateValueAt(previousIndex, _values[keyIndex]);
                                prevWasPendingInsert = false;
                                prevWasPendingDelete = false;
                                updated = true;
                            }
                        }
                        else if (prevKeyExistsInLeaf)
                        {
                            // Key exists in the original leaf and was updated/no-oped.
                            // Process as exists=true with the current leaf value.
                            var existingValue = leaf.values.Get(previousIndex);
                            var operation = mutator.Process(key, true, in existingValue, ref _values[keyIndex], sortedIndex);

                            if (operation == GenericWriteOperation.Upsert)
                            {
                                leaf.UpdateValueAt(previousIndex, _values[keyIndex]);
                                updated = true;
                            }
                            else if (operation == GenericWriteOperation.Delete)
                            {
                                _deletePositions[deleteCounter++] = previousIndex;
                                insertOffset--;
                                prevWasPendingDelete = true;
                            }
                        }
                        else
                        {
                            var operation = mutator.Process(key, false, default!, ref _values[keyIndex], sortedIndex);

                            if (operation == GenericWriteOperation.Upsert)
                            {
                                _insertSortedIndices[insertCounter] = keyIndex;
                                _insertTargetPositions[insertCounter] = previousIndex + insertOffset;
                                insertCounter++;
                                prevWasPendingInsert = true;
                            }
                        }

                        prevSortedIndex = sortedIndex;
                        continue;
                    }

                    // check if we are at the end of the leaf
                    // if so we can just append the remaining keys to the end of the leaf without searching
                    if (previousIndex == leafCount)
                    {
                        // This means all the remaining keys in the batch are greater than the keys in the leaf, so we can just append them to the end of the leaf without searching
                        var operation = mutator.Process(key, false, default!, ref _values[keyIndex], sortedIndex);
                        if (operation == GenericWriteOperation.Upsert)
                        {
                            // Insert the key and value into the leaf at the correct position
                            _insertSortedIndices[insertCounter] = keyIndex;
                            _insertTargetPositions[insertCounter] = leafCount + insertOffset;
                            insertCounter++;
                            previousIndex = leafCount;
                            prevWasPendingInsert = true;
                        }
                        else
                        {
                            prevWasPendingInsert = false;
                        }
                        prevWasPendingDelete = false;
                        prevKeyExistsInLeaf = false;
                        prevSortedIndex = sortedIndex;
                        continue;
                    }

                    var leafIndex = _lowerBounds[i];

                    if (leafIndex < 0)
                    {
                        leafIndex = ~leafIndex;
                        previousIndex = leafIndex;
                        var operation = mutator.Process(key, false, default!, ref _values[keyIndex], sortedIndex);

                        if (operation == GenericWriteOperation.Upsert)
                        {
                            _insertSortedIndices[insertCounter] = keyIndex;
                            _insertTargetPositions[insertCounter] = leafIndex + insertOffset;
                            insertCounter++;
                            prevWasPendingInsert = true;
                        }
                        else
                        {
                            prevWasPendingInsert = false;
                        }
                        prevWasPendingDelete = false;
                        prevKeyExistsInLeaf = false;
                    }
                    else
                    {
                        previousIndex = leafIndex;
                        var existingValue = leaf.values.Get(leafIndex);
                        var operation = mutator.Process(key, true, in existingValue, ref _values[keyIndex], sortedIndex);

                        if (operation == GenericWriteOperation.Upsert)
                        {
                            // Update the value in the leaf
                            leaf.UpdateValueAt(leafIndex, _values[keyIndex]);
                            prevWasPendingInsert = false;
                            prevWasPendingDelete = false;
                            updated = true;
                        }
                        else if (operation == GenericWriteOperation.Delete)
                        {
                            // Add the leaf index for deletion
                            _deletePositions[deleteCounter++] = leafIndex;

                            // Since we are deleting an element, the insert offset needs to be decreased by one, because the leaf will have one less element after the deletion
                            insertOffset--;
                            prevWasPendingInsert = false;
                            prevWasPendingDelete = true;
                        }
                        else
                        {
                            prevWasPendingInsert = false;
                            prevWasPendingDelete = false;
                        }
                        prevKeyExistsInLeaf = true;
                    }
                    prevSortedIndex = sortedIndex;
                }

                if (deleteCounter > 0)
                {
                    var deleteSpan = _deletePositions.AsSpan(0, deleteCounter);
                    leaf.keys.DeleteBatch(deleteSpan);
                    leaf.values.DeleteBatch(deleteSpan);
                    updated = true;
                }
                var byteSize = leaf.ByteSize;
                if (insertCounter > 0)
                {

                    var insertSortedIndicesSpan = _insertSortedIndices.AsSpan(0, insertCounter);

                    var newCount = leaf.keys.Count + insertCounter;
                    if (byteSize + _totalBatchByteSize > _tree.m_stateClient.Metadata!.PageSizeBytes &&
                        newCount > BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeBeforeSplit)
                    {
                        CalculatePrefixSum(mutator, insertSortedIndicesSpan, insertCounter);
                        var expectedSize = byteSize + _prefixSumBuffer[insertCounter - 1];

                        // There will be a split
                        if (expectedSize > _tree.m_stateClient.Metadata!.PageSizeBytes)
                        {
                            // Dont need to do add or update here since nway split will do it
                            return insertCounter;
                        }
                    }


                    var insertTargetPositionsSpan = _insertTargetPositions.AsSpan(0, insertCounter);
                    var lookupBufferSpan = _lookupBuffer.AsSpan(0, insertCounter);
                    leaf.keys.InsertFrom(_keys, insertSortedIndicesSpan, insertTargetPositionsSpan, lookupBufferSpan);
                    leaf.values.InsertFrom(_values, insertSortedIndicesSpan, insertTargetPositionsSpan);

                    updated = true;
                }

                if (updated)
                {
                    _tree.m_stateClient.AddOrUpdate(leaf.Id, leaf);
                }
            
                if (byteSize > _tree.m_stateClient.Metadata!.PageSizeBytes &&
                    leaf.keys.Count > BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeBeforeSplit)
                {
                    // Leaf is too big
                    _requireSplitMappings.Add(mapping);
                }
                else if (
                    leaf.Id != _tree.m_stateClient.Metadata!.Root &&
                    _tree.IsLeafTooSmall(leaf, byteSize))
                {
                    _requireMergeMappings.Add(mapping);
                }
                return 0;
            }
            finally
            {
                leaf.ExitWriteLock();
            }
        }

        private void CalculatePrefixSum<TRowMutator>(TRowMutator mutator, ReadOnlySpan<int> sortedLookup, int insertCount)
             where TRowMutator : IRowMutator<K, V>
        {
            if (_prefixSumBuffer.Length < insertCount)
            {
                _prefixSumBuffer = new int[insertCount];
            }
            var span = _prefixSumBuffer.AsSpan(0, insertCount);
            span.Clear();
            mutator.GetSizePrefixSum(_keys!, sortedLookup, span);
        }


        private void ApplyInserts(
            LeafNode<K, V, TKeyContainer, TValueContainer> leaf,
            int offset,
            int count)
        {
            Debug.Assert(_keys != null && _values != null);
            var insertSortedIndicesSpan = _insertSortedIndices.AsSpan(offset, count);
            var insertTargetPositionsSpan = _insertTargetPositions.AsSpan(offset, count);
            var lookupBufferSpan = _lookupBuffer.AsSpan(offset, count);
            leaf.keys.InsertFrom(_keys, insertSortedIndicesSpan, insertTargetPositionsSpan, lookupBufferSpan);
            leaf.values.InsertFrom(_values, insertSortedIndicesSpan, insertTargetPositionsSpan);
        }

        public readonly struct SplitBoundary
        {
            public readonly int LeafIndex;
            public readonly int BatchIndex;
            public readonly bool IsBatchMax;

            public SplitBoundary(int leafIndex, int batchIndex, bool isBatchMax)
            {
                LeafIndex = leafIndex;
                BatchIndex = batchIndex;
                IsBatchMax = isBatchMax;
            }
        }

        // --- 2. The Mass & Search Helpers ---

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int CountInsertsBeforePosition(int position, int insertCounter)
        {
            int lo = 0, hi = insertCounter - 1;
            int result = 0;
            while (lo <= hi)
            {
                var mid = lo + (hi - lo) / 2;
                if (_insertTargetPositions[mid] < position)
                {
                    result = mid + 1;
                    lo = mid + 1;
                }
                else
                {
                    hi = mid - 1;
                }
            }
            return result;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int GetCombinedMassBefore(
            LeafNode<K, V, TKeyContainer, TValueContainer> leaf,
            int leafIdx,
            int insertCounter)
        {
            int leafBytes = leafIdx > 0 ? leaf.GetByteSize(0, leafIdx - 1) : 0;
            int insertsBefore = CountInsertsBeforePosition(leafIdx, insertCounter);
            int batchBytes = insertsBefore > 0 ? _prefixSumBuffer[insertsBefore - 1] : 0;

            return leafBytes + batchBytes;
        }

        private SplitBoundary BinarySearchSplitBoundary(
            LeafNode<K, V, TKeyContainer, TValueContainer> leaf,
            int leafLo,
            int leafHi,
            int batchLo,
            int target,
            int insertCounter)
        {
            int leafAnchor = leafLo;

            int lo = leafLo;
            int hi = leafHi;
            while (lo <= hi)
            {
                int mid = lo + (hi - lo) / 2;
                int mass = GetCombinedMassBefore(leaf, mid, insertCounter);

                if (mass <= target)
                {
                    leafAnchor = mid;
                    lo = mid + 1;
                }
                else
                {
                    hi = mid - 1;
                }
            }

            int startBatchIdx = CountInsertsBeforePosition(leafAnchor, insertCounter);
            int endBatchIdx = CountInsertsBeforePosition(leafAnchor + 1, insertCounter) - 1;

            if (startBatchIdx < batchLo)
            {
                startBatchIdx = batchLo;
            }

            if (startBatchIdx <= endBatchIdx)
            {
                int leafBytesBeforeAnchor = leafAnchor > 0 ? leaf.GetByteSize(0, leafAnchor - 1) : 0;

                int batchSearchLo = startBatchIdx;
                int batchSearchHi = endBatchIdx;
                int bestBatchCut = startBatchIdx;

                while (batchSearchLo <= batchSearchHi)
                {
                    int batchMid = batchSearchLo + (batchSearchHi - batchSearchLo) / 2;
                    int currentMass = leafBytesBeforeAnchor + _prefixSumBuffer[batchMid];

                    if (currentMass <= target)
                    {
                        bestBatchCut = batchMid + 1;
                        batchSearchLo = batchMid + 1;
                    }
                    else
                    {
                        batchSearchHi = batchMid - 1;
                    }
                }

                bool isBatchMax = bestBatchCut > startBatchIdx;
                return new SplitBoundary(leafAnchor, bestBatchCut, isBatchMax);
            }

            return new SplitBoundary(leafAnchor, startBatchIdx, false);
        }

        // The old rows and the pending inserts in key order
        private readonly struct MergedRows : ICutRows<K>
        {
            private readonly BPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer> _owner;
            private readonly LeafNode<K, V, TKeyContainer, TValueContainer> _leaf;
            private readonly int _insertCount;

            public MergedRows(BPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer> owner, LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int insertCount)
            {
                _owner = owner;
                _leaf = leaf;
                _insertCount = insertCount;
            }

            // An insert comes before the old row at its position
            public int InsertsBefore(int index)
            {
                int low = 0;
                int high = _insertCount;
                while (low < high)
                {
                    int middle = (low + high) / 2;
                    if (_owner._insertTargetPositions[middle] + middle < index)
                    {
                        low = middle + 1;
                    }
                    else
                    {
                        high = middle;
                    }
                }
                return low;
            }

            public bool IsInsert(int index, int insertsBefore)
            {
                return insertsBefore < _insertCount && _owner._insertTargetPositions[insertsBefore] + insertsBefore == index;
            }

            public K Row(int index)
            {
                int inserts = InsertsBefore(index);
                return IsInsert(index, inserts) ? _owner._keys![_owner._insertSortedIndices[inserts]] : _leaf.keys.Get(index - inserts);
            }

            public int BytesBetween(int from, int to)
            {
                int insertsFrom = InsertsBefore(from);
                int insertsTo = InsertsBefore(to);
                int rowsFrom = from - insertsFrom;
                int rowsTo = to - insertsTo;
                int bytes = rowsTo > rowsFrom ? _leaf.GetByteSize(rowsFrom, rowsTo - 1) : 0;
                if (insertsTo > insertsFrom)
                {
                    bytes += _owner._prefixSumBuffer[insertsTo - 1] - (insertsFrom > 0 ? _owner._prefixSumBuffer[insertsFrom - 1] : 0);
                }
                return bytes;
            }
        }

        // Moves a split point to a shorter separator; every piece still fits
        private void AdjustSplitPoint(LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int split, int numNodes, int previous, int before, int insertCount, int totalSize, int targetPerNode, int maxPageSize)
        {
            const int fewestRows = BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeAfterSplit;
            var rows = new MergedRows(this, leaf, insertCount);
            int remaining = numNodes - 1 - split;
            int cut = _splitPointsBuffer[split].LeafIndex + _splitPointsBuffer[split].BatchIndex;
            int count = leaf.keys.Count + insertCount;
            int adjusted = SeparatorCut.Adjust(
                _tree.m_cutComparer!, in rows, cut,
                previous + fewestRows, count - fewestRows * remaining,
                totalSize - remaining * maxPageSize, before + maxPageSize, targetPerNode);
            if (adjusted != cut)
            {
                _splitPointsBuffer[split] = SplitAt(in rows, adjusted);
            }
        }

        // The first key right of a split
        private K RightNeighbour(LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int split, int leafCount, int insertCount)
        {
            ref var point = ref _splitPointsBuffer[split];
            if (point.BatchIndex >= insertCount)
            {
                Debug.Assert(point.LeafIndex < leafCount, "A split piece holds no row");
                return leaf.keys.Get(point.LeafIndex);
            }
            var nextInsert = _keys[_insertSortedIndices[point.BatchIndex]];
            if (point.LeafIndex >= leafCount)
            {
                return nextInsert;
            }
            var nextRow = leaf.keys.Get(point.LeafIndex);
            return _tree.m_keyComparer.CompareTo(nextInsert, nextRow) < 0 ? nextInsert : nextRow;
        }

        // Fills leaf after leaf, the last one takes what is left.
        // Zero when the sizes cannot be estimated or the last one would not fit.
        private int PlanAppend(LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int insertCount, int maxPageSize)
        {
            const int fewestRows = BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeAfterSplit;
            var newRow = _keys![_insertSortedIndices[0]];
            // Asked once, before anything is moved: only storage that knows its sizes
            if (!leaf.keys.TryGetSharedPageGrowth(in newRow, out int oldGrowth, out int newGrowth) ||
                !leaf.values.TryGetSharedPageGrowth(in _values![_insertSortedIndices[0]], out int oldValueGrowth, out int newValueGrowth))
            {
                return 0;
            }
            oldGrowth += oldValueGrowth;
            newGrowth += newValueGrowth;
            int slack = 0;
            bool chooseCuts = _tree.m_cutComparer != null && _tree.m_cutComparer.TryGetSizeSlack(leaf.keys.Get(0), in newRow, out slack);
            var rows = new MergedRows(this, leaf, insertCount);
            int oldCount = leaf.keys.Count;
            int count = oldCount + insertCount;
            int fill = _tree.AppendFillBytes;
            // A moved cut keeps the estimate's slack free too
            int cutFill = Math.Min(fill, maxPageSize - slack);
            int previous = 0;
            int splits = 0;
            // The caller measured more than a page, so there is one split at least
            while (count - previous >= 2 * fewestRows && (splits == 0 || PieceBytes(in rows, previous, count, oldCount, oldGrowth, newGrowth) > maxPageSize))
            {
                int low = previous + fewestRows;
                int high = count - fewestRows;
                int cut = low;
                while (low <= high)
                {
                    int middle = (low + high) / 2;
                    if (PieceBytes(in rows, previous, middle, oldCount, oldGrowth, newGrowth) <= fill)
                    {
                        cut = middle;
                        low = middle + 1;
                    }
                    else
                    {
                        high = middle - 1;
                    }
                }
                if (chooseCuts)
                {
                    int chosen = SeparatorCut.Adjust(_tree.m_cutComparer!, in rows, cut, previous + fewestRows, count - fewestRows, 0, rows.BytesBetween(0, previous) + cutFill, fill);
                    // Range sizes do not add up: the piece itself is measured
                    if (chosen != cut && PieceBytes(in rows, previous, chosen, oldCount, oldGrowth, newGrowth) <= cutFill)
                    {
                        cut = chosen;
                    }
                }
                if (splits == _splitPointsBuffer.Length)
                {
                    Array.Resize(ref _splitPointsBuffer, Math.Max(4, splits * 2));
                }
                _splitPointsBuffer[splits++] = SplitAt(in rows, cut);
                previous = cut;
            }
            if (PieceBytes(in rows, previous, count, oldCount, oldGrowth, newGrowth) > maxPageSize)
            {
                // Too few heavy rows left to cut again: plan evenly
                return 0;
            }
            return splits + 1;
        }

        // The estimate of a piece; old and new rows in one page take the wider form
        private static int PieceBytes(in MergedRows rows, int from, int to, int oldCount, int oldGrowth, int newGrowth)
        {
            int bytes = rows.BytesBetween(from, to);
            int oldRows = Math.Min(to, oldCount) - from;
            int newRows = to - Math.Max(from, oldCount);
            if (oldRows > 0 && newRows > 0)
            {
                // Growth is in bits a row
                bytes += (int)(((long)oldRows * oldGrowth + (long)newRows * newGrowth + 7) / 8);
            }
            return bytes;
        }

        private static SplitBoundary SplitAt(in MergedRows rows, int cut)
        {
            int inserts = rows.InsertsBefore(cut);
            return new SplitBoundary(cut - inserts, inserts, rows.IsInsert(cut - 1, rows.InsertsBefore(cut - 1)));
        }

        // Plans with chosen cuts; false when a piece would not fit its page
        private bool TryChooseSplitPoints(LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int insertCount, int totalSize, int maxPageSize, ref int numNodes)
        {
            // Without inserts or old rows the one kind stands for both
            K newRow = insertCount > 0 ? _keys![_insertSortedIndices[0]] : leaf.keys.Get(0);
            K oldRow = leaf.keys.Count > 0 ? leaf.keys.Get(0) : newRow;
            if (!_tree.m_cutComparer!.TryGetSizeSlack(in oldRow, in newRow, out int slack))
            {
                return false;
            }
            int limit = maxPageSize - slack;
            if (limit <= 0)
            {
                return false;
            }
            int planned = PlanSplitPoints(leaf, insertCount, totalSize, limit, numNodes, chooseCuts: true);
            var rows = new MergedRows(this, leaf, insertCount);
            int previous = 0;
            for (int s = 0; s < planned; s++)
            {
                int end = s < planned - 1 ? _splitPointsBuffer[s].LeafIndex + _splitPointsBuffer[s].BatchIndex : leaf.keys.Count + insertCount;
                if (end - previous < BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeAfterSplit || rows.BytesBetween(previous, end) > limit)
                {
                    return false;
                }
                previous = end;
            }
            numNodes = planned;
            return true;
        }

        // Fills the split points, returns how many nodes they make
        private int PlanSplitPoints(LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int insertCount, int totalSize, int maxPageSize, int numNodes, bool chooseCuts)
        {
            var leafCount = leaf.keys.Count;
            var targetPerNode = totalSize / numNodes;

            int currentLeafLo = 0;
            int currentBatchLo = 0;

            for (int s = 0; s < numNodes - 1; s++)
            {
                var target = (s + 1) * targetPerNode;
                int before = 0;
                if (chooseCuts && s > 0)
                {
                    // The cut before may have moved: share what is left
                    before = new MergedRows(this, leaf, insertCount).BytesBetween(0, currentLeafLo + currentBatchLo);
                    target = before + (totalSize - before) / (numNodes - s);
                }

                _splitPointsBuffer[s] = BinarySearchSplitBoundary(
                    leaf, currentLeafLo, leafCount, currentBatchLo, target, insertCount);

                int leafCut = _splitPointsBuffer[s].LeafIndex;
                int batchCut = _splitPointsBuffer[s].BatchIndex;
                bool isBatchMax = _splitPointsBuffer[s].IsBatchMax;

                int assignedCount = (leafCut - currentLeafLo) + (batchCut - currentBatchLo);
                int deficit = BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeAfterSplit - assignedCount;

                if (deficit > 0)
                {
                    for (int i = 0; i < deficit; i++)
                    {
                        bool canTakeLeaf = leafCut < leafCount;
                        bool canTakeBatch = batchCut < insertCount;

                        if (canTakeLeaf && canTakeBatch)
                        {

                            int batchTargetLeafIndex = _insertTargetPositions[batchCut];

                            if (batchTargetLeafIndex <= leafCut)
                            {
                                batchCut++;
                                isBatchMax = true;
                            }
                            else
                            {
                                leafCut++;
                                isBatchMax = false;
                            }
                        }
                        else if (canTakeLeaf)
                        {
                            leafCut++;
                            isBatchMax = false;
                        }
                        else if (canTakeBatch)
                        {
                            batchCut++;
                            isBatchMax = true;
                        }
                        else
                        {
                            break;
                        }
                    }

                    _splitPointsBuffer[s] = new SplitBoundary(leafCut, batchCut, isBatchMax);
                }

                if (chooseCuts)
                {
                    AdjustSplitPoint(leaf, s, numNodes, currentLeafLo + currentBatchLo, before, insertCount, totalSize, targetPerNode, maxPageSize);
                }

                currentLeafLo = _splitPointsBuffer[s].LeafIndex;
                currentBatchLo = _splitPointsBuffer[s].BatchIndex;

                if (currentLeafLo == leafCount && currentBatchLo == insertCount)
                {
                    // All rows are consumed, any more nodes would be persisted as empty pages.
                    numNodes = s + 1;
                    break;
                }
            }
            return numNodes;
        }

        private async ValueTask NWaySplitAndMutate<TMutator>(
            LeafNode<K, V, TKeyContainer, TValueContainer> leaf,
            TMutator mutator,
            BPlusTree<K, V, TKeyContainer, TValueContainer>.LeafBatchMapping mapping,
            int insertCount,
            int leafByteSize,
            int batchRangeSize,
            int maxPageSize)
            where TMutator : IRowMutator<K, V>
        {
            Debug.Assert(_keys != null && _values != null);

            var leafCount = leaf.keys.Count;
            var totalSize = leafByteSize + batchRangeSize;

            var numNodes = (totalSize + maxPageSize - 1) / maxPageSize;
            if (numNodes < 2) numNodes = 2;

            var maxPossibleNodes = (leafCount + insertCount) / BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeAfterSplit;
            if (maxPossibleNodes < 2)
            {
                throw new InvalidOperationException("Split called without possible split");
            }
            if (numNodes > maxPossibleNodes)
            {
                numNodes = maxPossibleNodes;
            }

            if (numNodes - 1 > _splitPointsBuffer.Length)
            {
                _splitPointsBuffer = new SplitBoundary[numNodes - 1];
            }

            // Every insert goes after the last row of the tree
            // An empty tree has no last row to come after
            bool appended = leafCount > 0 && leaf.next == 0 && _insertTargetPositions[0] >= leafCount && _tree.m_inOrderSplits;
            int appendNodes = appended ? PlanAppend(leaf, insertCount, maxPageSize) : 0;
            if (appendNodes > 0)
            {
                numNodes = appendNodes;
            }
            else if (_tree.m_cutComparer == null || !TryChooseSplitPoints(leaf, insertCount, totalSize, maxPageSize, ref numNodes))
            {
                numNodes = PlanSplitPoints(leaf, insertCount, totalSize, maxPageSize, numNodes, chooseCuts: false);
            }

            // The first boundary can never consume all rows, so at least two nodes remain.
            Debug.Assert(numNodes >= 2, "N-way split shrank below two nodes");

            InternalNode<K, V, TKeyContainer>? parent = null;
            bool parentIsNewRoot = false;
            bool parentRegistered = false;
            bool parentReturned = false;
            int indexInParent = -1;
            LeafNode<K, V, TKeyContainer, TValueContainer>? nextNode = null;
            bool nextNodeReturned = false;
            bool parentWriteLocked = false;
            bool leafWriteLocked = false;
            LeafNode<K, V, TKeyContainer, TValueContainer>?[]? allLeaves = null;
            int createdSiblings = 0;
            int registeredSiblings = 0;

            try
            {
                if (mapping.ParentId == -1)
                {
                    var newRootId = _tree.m_stateClient.GetNewPageId();
                    var emptyKeys = _tree.NewInternalKeys();
                    bool rootCreated = false;
                    try
                    {
                        parent = new InternalNode<K, V, TKeyContainer>(newRootId, emptyKeys, _tree.m_options.MemoryAllocator);
                        rootCreated = true;
                        parentIsNewRoot = true;
                    }
                    finally
                    {
                        if (!rootCreated)
                        {
                            emptyKeys.Dispose();
                        }
                    }
                    parent.children.InsertAt(0, leaf.Id);
                    indexInParent = 0;
                }
                else
                {
                    var parentTask = _tree.m_stateClient.GetValue(mapping.ParentId);
                    var rawParent = parentTask.IsCompletedSuccessfully ? parentTask.Result : await parentTask;
                    if (rawParent is not InternalNode<K, V, TKeyContainer> internalParent)
                    {
                        rawParent?.Return();
                        throw new InvalidOperationException($"Expected internal node as parent for page id {mapping.ParentId}.");
                    }
                    parent = internalParent;

                    for (int c = 0; c < parent.children.Count; c++)
                    {
                        if (parent.children[c] == leaf.Id)
                        {
                            indexInParent = c;
                            break;
                        }
                    }
                    if (indexInParent < 0)
                    {
                        throw new InvalidOperationException($"Leaf page id {leaf.Id} was not found in parent page id {parent.Id}.");
                    }
                }

                allLeaves = new LeafNode<K, V, TKeyContainer, TValueContainer>?[numNodes];
                allLeaves[0] = leaf;

                var originalNext = leaf.next;

                // Fetch the next leaf before acquiring write locks.
                if (_tree.m_usePreviousPointer && originalNext != 0)
                {
                    var nextNodeTask = _tree.m_stateClient.GetValue(originalNext);
                    var rawNext = nextNodeTask.IsCompletedSuccessfully ? nextNodeTask.Result : await nextNodeTask;
                    nextNode = ExtractLeafOrReturn(rawNext);
                    if (nextNode == null)
                    {
                        throw new InvalidOperationException($"Expected leaf node as next sibling for page id {originalNext}.");
                    }
                }

                leaf.EnterWriteLock();
                leafWriteLocked = true;

                // Scale the key slab budget by the leaf's key byte share so value-heavy trees do not size key slabs to the full page.
                int keyPageBudget = maxPageSize;
                if (leafByteSize > 0)
                {
                    int leafKeyBytes = leaf.keys.GetByteSize();
                    if (leafKeyBytes > 0 && leafKeyBytes < leafByteSize)
                    {
                        long scaled = ((long)maxPageSize * leafKeyBytes + leafByteSize - 1) / leafByteSize;
                        keyPageBudget = (int)Math.Clamp(scaled, 1L, maxPageSize);
                    }
                }

                // Phase 1: Allocate and slice all new siblings while private.
                for (int s = 0; s < numNodes - 1; s++)
                {
                    var newNodeId = _tree.m_stateClient.GetNewPageId();
                    var rangeStart = _splitPointsBuffer[s].LeafIndex;
                    var rangeEnd = (s < numNodes - 2) ? _splitPointsBuffer[s + 1].LeafIndex : leafCount;
                    var rangeLen = rangeEnd - rangeStart;
                    var incStart = _splitPointsBuffer[s].BatchIndex;
                    var incEnd = (s < numNodes - 2) ? _splitPointsBuffer[s + 1].BatchIndex : insertCount;

                    var emptyKeys = _tree.m_options.KeySerializer.CreateForSplit(
                        leaf.keys,
                        rangeStart,
                        rangeLen,
                        _keys,
                        _insertSortedIndices.AsSpan(incStart, incEnd - incStart),
                        keyPageBudget);
                    bool transferredKeys = false;
                    LeafNode<K, V, TKeyContainer, TValueContainer> newLeaf;
                    try
                    {
                        var emptyValues = _tree.m_options.ValueSerializer.CreateEmpty();
                        bool transferredValues = false;
                        try
                        {
                            newLeaf = new LeafNode<K, V, TKeyContainer, TValueContainer>(newNodeId, emptyKeys, emptyValues);
                            transferredKeys = true;
                            transferredValues = true;
                        }
                        finally
                        {
                            if (!transferredValues)
                            {
                                emptyValues.Dispose();
                            }
                        }
                    }
                    finally
                    {
                        if (!transferredKeys)
                        {
                            emptyKeys.Dispose();
                        }
                    }

                    allLeaves[s + 1] = newLeaf;
                    createdSiblings = s + 1;

                    newLeaf.EnterWriteLock();
                    try
                    {
                        newLeaf.keys.AddRangeFrom(leaf.keys, rangeStart, rangeLen);
                        newLeaf.values.AddRangeFrom(leaf.values, rangeStart, rangeLen);

                        newLeaf.next = (s < numNodes - 2) ? 0 : originalNext;

                        if (_tree.m_usePreviousPointer)
                        {
                            newLeaf.previous = (s == 0) ? leaf.Id : allLeaves[s]!.Id;
                        }
                    }
                    finally
                    {
                        newLeaf.ExitWriteLock();
                    }
                }

                // Wire sibling-to-sibling next pointers and apply incoming inserts to new siblings while private.
                for (int s = 1; s < numNodes - 1; s++)
                {
                    allLeaves[s]!.next = allLeaves[s + 1]!.Id;
                }

                for (int s = 1; s < numNodes; s++)
                {
                    int batchStart = _splitPointsBuffer[s - 1].BatchIndex;
                    int batchEnd = (s < numNodes - 1) ? _splitPointsBuffer[s].BatchIndex : insertCount;
                    int subLength = batchEnd - batchStart;
                    if (subLength > 0)
                    {
                        int siblingLeafLo = _splitPointsBuffer[s - 1].LeafIndex;
                        if (siblingLeafLo > 0)
                        {
                            for (int i = 0; i < subLength; i++)
                            {
                                _insertTargetPositions[batchStart + i] -= siblingLeafLo;
                            }
                        }
                        ApplyInserts(allLeaves[s]!, batchStart, subLength);
                    }
                }

                // Phase 2: Register all new siblings before mutating the live parent.
                for (int s = 1; s < numNodes; s++)
                {
                    _tree.m_stateClient.AddOrUpdate(allLeaves[s]!.Id, allLeaves[s]!);
                    registeredSiblings = s;
                }

                // Phase 3: Lock parent, insert split keys and sibling IDs, capture size/count, and update leaf 0.
                parent.EnterWriteLock();
                parentWriteLocked = true;

                _tree.RecordSeparatorLayout();
                bool buildsSeparators = _tree.BuildsSeparators;
                for (int s = 0; s < numNodes - 1; s++)
                {
                    var leftMax = GetSplitKey(leaf, s);
                    if (buildsSeparators)
                    {
                        // The first leaf still holds every old row here
                        var rightMin = RightNeighbour(leaf, s, leafCount, insertCount);
                        Debug.Assert(_tree.m_keyComparer.CompareTo(leftMax, rightMin) < 0, "The pieces of a split are not in order");
                        _tree.InsertBoundary(ref parent.keys, indexInParent + s, in leftMax, in rightMin);
                    }
                    else
                    {
                        parent.keys.Insert_Internal(indexInParent + s, leftMax);
                    }
                    parent.children.InsertAt(indexInParent + s + 1, allLeaves[s + 1]!.Id);
                }

                int parentByteSize = parent.GetByteSize();
                int parentKeyCount = parent.keys.Count;
                long parentId = parent.Id;

                allLeaves[0]!.next = allLeaves[1]!.Id;

                var keepCount = _splitPointsBuffer[0].LeafIndex;
                var toRemoveCount = leafCount - keepCount;
                if (toRemoveCount > 0)
                {
                    leaf.keys.RemoveRange(keepCount, toRemoveCount);
                    leaf.values.RemoveRange(keepCount, toRemoveCount);
                }

                int firstBatchEnd = _splitPointsBuffer[0].BatchIndex;
                if (firstBatchEnd > 0)
                {
                    ApplyInserts(leaf, 0, firstBatchEnd);
                }

                parent.ExitWriteLock();
                parentWriteLocked = false;

                if (nextNode != null)
                {
                    // Update nextNode.previous under its write lock.
                    nextNode.EnterWriteLock();
                    try
                    {
                        nextNode.previous = allLeaves[numNodes - 1]!.Id;
                    }
                    finally
                    {
                        nextNode.ExitWriteLock();
                    }
                    _tree.m_stateClient.AddOrUpdate(nextNode.Id, nextNode);
                    nextNode.Return();
                    nextNodeReturned = true;
                }

                _tree.m_stateClient.AddOrUpdate(leaf.Id, leaf);
                leaf.ExitWriteLock();
                leafWriteLocked = false;

                _tree.m_stateClient.AddOrUpdate(parentId, parent);
                parentRegistered = true;

                if (parentByteSize > maxPageSize &&
                    parentKeyCount > BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeBeforeSplit)
                {
                    _requireSplitMappings.Add(mapping);
                }

                if (!parentIsNewRoot)
                {
                    parent.Return();
                    parentReturned = true;
                }
                else
                {
                    _tree.PublishMetadata(_tree.m_stateClient.Metadata!.UpdateRootAndDepth(
                        parentId, _tree.m_stateClient.Metadata.Depth + 1));
                }
            }
            finally
            {
                if (parentWriteLocked)
                {
                    parent!.ExitWriteLock();
                }
                if (leafWriteLocked)
                {
                    leaf.ExitWriteLock();
                }
                if (allLeaves != null)
                {
                    for (int u = registeredSiblings + 1; u <= createdSiblings; u++)
                    {
                        allLeaves[u]?.Return();
                    }
                }
                if (nextNode != null && !nextNodeReturned)
                {
                    nextNode.Return();
                }
                if (parent != null && !parentReturned && (!parentIsNewRoot || !parentRegistered))
                {
                    parent.Return();
                }
            }
        }

        private K GetSplitKey(LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int boundaryIndex)
        {
            Debug.Assert(_keys != null);
            int leafCut = _splitPointsBuffer[boundaryIndex].LeafIndex;
            int batchCut = _splitPointsBuffer[boundaryIndex].BatchIndex;
            if (leafCut == 0)
            {
                return _keys[_insertSortedIndices[batchCut - 1]];
            }
            if (batchCut == 0)
            {
                return leaf.keys.Get(leafCut - 1);
            }
            if (_splitPointsBuffer[boundaryIndex].IsBatchMax)
            {
                return _keys[_insertSortedIndices[batchCut - 1]];
            }
            return leaf.keys.Get(leafCut - 1);
        }
    }
}
