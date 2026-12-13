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

        private const int PrefetchWaveSize = 32;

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
            try
            {
                while (chunkStart < _mappings.Count)
                {
                    var chunkEnd = Math.Min(chunkStart + chunkSize, _mappings.Count);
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
                            if (_tree.m_stateClient.HasSpilledPages)
                            {
                                _prefetchKeys ??= new long[PrefetchWaveSize];
                                _prefetchSlots ??= new int[PrefetchWaveSize];
                                _prefetchResults ??= new IBPlusTreeNode?[PrefetchWaveSize];

                                int missCount = 0;
                                int scanLimit = Math.Min(chunkEnd, i + 64);
                                for (int j = i; j < scanLimit && missCount < PrefetchWaveSize; j++)
                                {
                                    int jSlot = j - chunkStart;
                                    if (_heldLeaves[jSlot] == null)
                                    {
                                        _prefetchKeys[missCount] = _mappings[j].LeafId;
                                        _prefetchSlots[missCount] = jSlot;
                                        missCount++;
                                    }
                                }

                                if (missCount >= 2)
                                {
                                    try
                                    {
                                        await _tree.m_stateClient.FetchUncachedBatchAsync(_prefetchKeys.AsMemory(0, missCount), _prefetchResults);
                                    }
                                    finally
                                    {
                                        for (int m = 0; m < missCount; m++)
                                        {
                                            if (_prefetchResults[m] != null)
                                            {
                                                _heldLeaves[_prefetchSlots[m]] = _prefetchResults[m] as LeafNode<K, V, TKeyContainer, TValueContainer>;
                                                _prefetchResults[m] = null;
                                            }
                                        }
                                    }
                                    leaf = _heldLeaves[slot];
                                }
                                else
                                {
                                    var leafTask = _tree.m_stateClient.GetValue(mapping.LeafId);
                                    leaf = (leafTask.IsCompletedSuccessfully ? leafTask.Result : await leafTask)
                                                as LeafNode<K, V, TKeyContainer, TValueContainer>;
                                    _heldLeaves[slot] = leaf;
                                }
                            }
                            else
                            {
                                var leafTask = _tree.m_stateClient.GetValue(mapping.LeafId);
                                leaf = (leafTask.IsCompletedSuccessfully ? leafTask.Result : await leafTask)
                                            as LeafNode<K, V, TKeyContainer, TValueContainer>;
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
                    chunkStart = chunkEnd;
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
                        leaf.ExitWriteLock();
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
                (byteSize <= _tree.byteMinSize || leaf.keys.Count < BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSize))
            {
                _requireMergeMappings.Add(mapping);
            }
            leaf.ExitWriteLock();
            return 0;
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

            var targetPerNode = totalSize / numNodes;

            if (numNodes - 1 > _splitPointsBuffer.Length)
            {
                _splitPointsBuffer = new SplitBoundary[numNodes - 1];
            }

            int currentLeafLo = 0;
            int currentBatchLo = 0;

            for (int s = 0; s < numNodes - 1; s++)
            {
                var target = (s + 1) * targetPerNode;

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

                currentLeafLo = _splitPointsBuffer[s].LeafIndex;
                currentBatchLo = _splitPointsBuffer[s].BatchIndex;

                if (currentLeafLo == leafCount && currentBatchLo == insertCount)
                {
                    // All rows are consumed, any more nodes would be persisted as empty pages.
                    numNodes = s + 1;
                    break;
                }
            }

            // The first boundary can never consume all rows, so at least two nodes remain.
            Debug.Assert(numNodes >= 2, "N-way split shrank below two nodes");

            InternalNode<K, V, TKeyContainer>? parent = null;
            int indexInParent = 0;

            if (mapping.ParentId == -1)
            {
                var newRootId = _tree.m_stateClient.GetNewPageId();
                var emptyKeys = _tree.m_options.KeySerializer.CreateEmpty();
                parent = new InternalNode<K, V, TKeyContainer>(newRootId, emptyKeys, _tree.m_options.MemoryAllocator);
                parent.children.InsertAt(0, leaf.Id);
                _tree.PublishMetadata(_tree.m_stateClient.Metadata!.UpdateRootAndDepth(
                    newRootId, _tree.m_stateClient.Metadata.Depth + 1));
                indexInParent = 0;
            }
            else
            {
                var parentTask = _tree.m_stateClient.GetValue(mapping.ParentId);
                parent = (parentTask.IsCompletedSuccessfully ? parentTask.Result : await parentTask)
                         as InternalNode<K, V, TKeyContainer>;
                Debug.Assert(parent != null, "Expected internal node as parent");

                for (int c = 0; c < parent.children.Count; c++)
                {
                    if (parent.children[c] == leaf.Id)
                    {
                        indexInParent = c;
                        break;
                    }
                }
            }

            var allLeaves = new LeafNode<K, V, TKeyContainer, TValueContainer>[numNodes];
            allLeaves[0] = leaf;

            var originalNext = leaf.next;

            // The next leaf must be fetched before the write locks are taken, the node write lock is a monitor
            // which is thread affine. Awaiting while holding it can resume the continuation on another thread
            // which would then fail to release the lock.
            LeafNode<K, V, TKeyContainer, TValueContainer>? nextNode = null;
            if (_tree.m_usePreviousPointer && originalNext != 0)
            {
                var nextNodeTask = _tree.m_stateClient.GetValue(originalNext);
                nextNode = (nextNodeTask.IsCompletedSuccessfully ? nextNodeTask.Result : await nextNodeTask)
                    as LeafNode<K, V, TKeyContainer, TValueContainer>;
            }

            parent.EnterWriteLock();
            leaf.EnterWriteLock();

            for (int s = 0; s < numNodes - 1; s++)
            {
                var newNodeId = _tree.m_stateClient.GetNewPageId();
                var emptyKeys = _tree.m_options.KeySerializer.CreateEmpty();
                var emptyValues = _tree.m_options.ValueSerializer.CreateEmpty();
                var newLeaf = new LeafNode<K, V, TKeyContainer, TValueContainer>(newNodeId, emptyKeys, emptyValues);
                newLeaf.EnterWriteLock();

                // Slice the old leaf using the calculated boundaries
                var rangeStart = _splitPointsBuffer[s].LeafIndex;
                var rangeEnd = (s < numNodes - 2) ? _splitPointsBuffer[s + 1].LeafIndex : leafCount;
                var rangeLen = rangeEnd - rangeStart;

                newLeaf.keys.AddRangeFrom(leaf.keys, rangeStart, rangeLen);
                newLeaf.values.AddRangeFrom(leaf.values, rangeStart, rangeLen);

                newLeaf.next = (s < numNodes - 2) ? 0 : originalNext;

                if (_tree.m_usePreviousPointer)
                {
                    newLeaf.previous = (s == 0) ? leaf.Id : allLeaves[s].Id;
                }

                newLeaf.ExitWriteLock();
                allLeaves[s + 1] = newLeaf;

                int leafCut = _splitPointsBuffer[s].LeafIndex;
                int batchCut = _splitPointsBuffer[s].BatchIndex;
                K splitKey;

                if (leafCut == 0)
                {
                    int keyIndex = _insertSortedIndices[batchCut - 1];
                    splitKey = _keys[keyIndex];
                }
                else if (batchCut == 0)
                {
                    splitKey = leaf.keys.Get(leafCut - 1);
                }
                else if (_splitPointsBuffer[s].IsBatchMax)
                {
                    int keyIndex = _insertSortedIndices[batchCut - 1];
                    splitKey = _keys[keyIndex];
                }
                else
                {
                    splitKey = leaf.keys.Get(leafCut - 1);
                }

                parent.keys.Insert_Internal(indexInParent + s, splitKey);
                parent.children.InsertAt(indexInParent + s + 1, newNodeId);
            }

            for (int s = 0; s < numNodes - 1; s++)
            {
                allLeaves[s].next = allLeaves[s + 1].Id;
            }

            var keepCount = _splitPointsBuffer[0].LeafIndex;
            var toRemoveCount = leafCount - keepCount;
            if (toRemoveCount > 0)
            {
                leaf.keys.RemoveRange(keepCount, toRemoveCount);
                leaf.values.RemoveRange(keepCount, toRemoveCount);
            }
            
            parent.ExitWriteLock();

            if (nextNode != null)
            {
                // The write lock must be held while mutating, the eviction thread can serialize the node concurrently.
                nextNode.EnterWriteLock();
                nextNode.previous = allLeaves[numNodes - 1].Id;
                nextNode.ExitWriteLock();
                _tree.m_stateClient.AddOrUpdate(nextNode.Id, nextNode);
                nextNode.Return();
            }

            _tree.m_stateClient.AddOrUpdate(parent.Id, parent);

            var parentByteSize = parent.GetByteSize();
            if (parentByteSize > maxPageSize &&
                parent.keys.Count > BPlusTree<K, V, TKeyContainer, TValueContainer>.minPageSizeBeforeSplit)
            {
                _requireSplitMappings.Add(mapping);
            }

            if (mapping.ParentId != -1)
            {
                parent.Return();
            }

            var batchStart = 0;

            currentLeafLo = 0;

            for (int s = 0; s < numNodes; s++)
            {
                int batchEnd = (s < numNodes - 1) ? _splitPointsBuffer[s].BatchIndex : insertCount; // mapping.Length here is insertCounter
                var subLength = batchEnd - batchStart;

                if (subLength > 0)
                {
                    int offset = batchStart;

                    if (currentLeafLo > 0 || batchStart > 0)
                    {
                        for (int i = 0; i < subLength; i++)
                        {
                            _insertTargetPositions[offset + i] -= (currentLeafLo);
                        }
                    }

                    ApplyInserts(allLeaves[s], offset, subLength);
                }

                _tree.m_stateClient.AddOrUpdate(allLeaves[s].Id, allLeaves[s]);

                batchStart = batchEnd;
                if (s < numNodes - 1)
                {
                    currentLeafLo = _splitPointsBuffer[s].LeafIndex;
                }
            }

            leaf.ExitWriteLock();
        }
    }
}
