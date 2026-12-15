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

namespace FlowtideDotNet.Storage.Tree.Internal
{
    /// <summary>
    /// Value-agnostic key router over a B+ tree's internal nodes for B-epsilon staging.
    /// </summary>
    internal interface IBPlusTreeKeyRouter<K>
    {
        /// <summary>
        /// Routes pre-sorted slices against a single internal node, populating child slices and ordered child IDs.
        /// </summary>
        ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
            long nodeId,
            ReadOnlyMemory<(K BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
            List<long>? orderedChildren = null);

        /// <summary>
        /// Synchronously routes slices using only cached internal nodes; returns false with <paramref name="missingPageId"/> on a cache miss.
        /// </summary>
        bool TryRouteSingleLevelBatchFromCache(
            long nodeId,
            ReadOnlySpan<(K BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
            List<long>? orderedChildren,
            out long resolvedNodeId,
            out int depth,
            out int childCount,
            out long missingPageId)
        {
            resolvedNodeId = nodeId;
            depth = 0;
            childCount = 0;
            missingPageId = nodeId;
            return false;
        }

        /// <summary>
        /// Zero-I/O check for whether an internal routing node is currently resident in cache (defaults to true for test doubles).
        /// </summary>
        bool IsRoutingNodeCached(long pageId) => true;

        /// <summary>
        /// Warms a cold internal routing node into the cache outside any tree lock.
        /// </summary>
        ValueTask WarmRoutingNodeAsync(long pageId) => ValueTask.CompletedTask;

        /// <summary>
        /// Warms a batch of cold internal routing nodes into the cache outside any tree lock.
        /// </summary>
        async ValueTask WarmRoutingNodesAsync(ReadOnlyMemory<long> pageIds, CancellationToken cancellationToken = default)
        {
            for (int i = 0; i < pageIds.Length; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await WarmRoutingNodeAsync(pageIds.Span[i]).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Guards the split/merge phase so key routing can read upper internal nodes while leaf-level writes run.
    /// </summary>
    internal interface IBPlusTreeUpperLevelGuard
    {
        /// <summary>
        /// Waits until no router reads the upper internal levels, then blocks routers until <see cref="ExitUpperWrite"/>.
        /// </summary>
        ValueTask EnterUpperWriteAsync();

        /// <summary>
        /// Releases the upper-level write guard.
        /// </summary>
        void ExitUpperWrite();
    }

    /// <summary>
    /// Exposes an optional upper-level write guard and the current tree depth for concurrent key routing.
    /// </summary>
    internal interface IBPlusTreeUpperLevelGuardHost
    {
        /// <summary>
        /// Guard entered around every split/merge phase that can modify internal nodes or tree metadata.
        /// </summary>
        IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }

        /// <summary>
        /// Current tree depth (0 = root is a leaf, 1 = root is the lowest internal level).
        /// </summary>
        int RoutingDepth { get; }

        /// <summary>
        /// True when the tree's key comparer supports concurrent routing reads alongside a single writer.
        /// </summary>
        bool SupportsConcurrentRouting => false;
    }

    /// <summary>
    /// Compares a single batch's sorted row indices against a key container without materializing per-row key structs.
    /// </summary>
    internal interface IBatchKeyBoundaryComparer<K, TKeyContainer>
        where TKeyContainer : IKeyContainer<K>
    {
        /// <summary>
        /// True when <see cref="FindBoundriesForSingleBatch"/> can run concurrently with writer comparisons on this comparer.
        /// </summary>
        bool SupportsConcurrentRouting => false;
        /// <summary>
        /// Finds boundary indices in <paramref name="keyContainer"/> for the rows indexed by <paramref name="sortedLookup"/> in <paramref name="repKey"/>'s batch.
        /// </summary>
        void FindBoundriesForSingleBatch(
            in K repKey,
            ReadOnlySpan<int> sortedLookup,
            in TKeyContainer keyContainer,
            Span<int> lowerBounds,
            Span<int> upperBounds,
            Span<int> lookupBuffer);
    }

    /// <summary>
    /// Owned temporary buffer page read directly from temp FileCache.
    /// </summary>
    internal readonly struct BPlusTreeBufferPage<K, V, TKeyContainer, TValueContainer> : IDisposable
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        private readonly IBPlusTreeNode? _node;
        public readonly TKeyContainer Keys;
        public readonly TValueContainer Values;

        internal BPlusTreeBufferPage(
            IBPlusTreeNode node,
            TKeyContainer keys,
            TValueContainer values)
        {
            _node = node;
            Keys = keys;
            Values = values;
        }

        public void Dispose()
        {
            if (_node != null)
            {
                ((IDisposable)_node).Dispose();
            }
        }
    }

    /// <summary>
    /// Internal direct temp FileCache buffer-page API implemented by <see cref="BPlusTree{K, V, TKeyContainer, TValueContainer}"/>.
    /// </summary>
    internal interface IBPlusTreeStaging<K, V, TKeyContainer, TValueContainer>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        /// <summary>
        /// Serializes a sorted buffer page directly to temp FileCache and disposes <paramref name="keys"/> and <paramref name="values"/>.
        /// </summary>
        long StoreBufferPageDirect(TKeyContainer keys, TValueContainer values);

        /// <summary>
        /// Reads and immediately frees a buffer page directly from temp FileCache.
        /// </summary>
        ValueTask<BPlusTreeBufferPage<K, V, TKeyContainer, TValueContainer>> ReadAndFreeBufferPageDirectAsync(long pageId);

        /// <summary>
        /// Whether <see cref="ReadAndFreeBufferPagesDirectBatchAsync"/> uses native batch I/O.
        /// </summary>
        bool SupportsBatchBufferPageRead => false;

        /// <summary>
        /// Reads and immediately frees a batch of buffer pages directly from temporary spill storage.
        /// </summary>
        async ValueTask ReadAndFreeBufferPagesDirectBatchAsync(
            ReadOnlyMemory<long> pageIds,
            BPlusTreeBufferPage<K, V, TKeyContainer, TValueContainer>?[] results,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(results);
            int count = pageIds.Length;
            if (results.Length < count)
            {
                throw new ArgumentException("Results array is smaller than pageIds length.", nameof(results));
            }
            Array.Clear(results, 0, count);
            try
            {
                for (int i = 0; i < count; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    results[i] = await ReadAndFreeBufferPageDirectAsync(pageIds.Span[i]).ConfigureAwait(false);
                }
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    if (results[i].HasValue)
                    {
                        results[i]!.Value.Dispose();
                        results[i] = null;
                    }
                }
                throw;
            }
        }

        /// <summary>
        /// Frees a direct temp FileCache buffer page without reading it.
        /// </summary>
        void FreeBufferPageDirect(long pageId);

        /// <summary>
        /// Releases temporary serialization/IO buffers retained by the ephemeral buffer store.
        /// </summary>
        void ClearBufferTempAllocations() { }
    }

    /// <summary>
    /// Internal opt-in bulk inserter interface that enables batched leaf prefetching for spilled pages during B-epsilon drains.
    /// </summary>
    internal interface IBPlusTreePrefetchBulkInserter<K, V, TKeyContainer, TValueContainer>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        /// <summary>
        /// Applies a pre-sorted batch of rows to the tree with batched leaf prefetching enabled for spilled pages.
        /// </summary>
        ValueTask ApplyBatchWithLeafPrefetch<TMutator>(
            K[] keys,
            V[] values,
            int keyLength,
            int[] sortedIndices,
            int[] duplicateTags,
            TMutator mutator,
            int totalBatchByteSize)
            where TMutator : IRowMutator<K, V>;

        /// <summary>
        /// Creates a wrapper whose <see cref="IBPlusTreeBulkInserter{K, V, TKeyContainer, TValueContainer}.ApplyBatch"/> routes pre-sorted staged drains through leaf prefetching.
        /// </summary>
        IBPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer> CreateLeafPrefetchWrapper();
    }
}
