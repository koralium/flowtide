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
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using System.Diagnostics;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Tier-3 B-epsilon staging engine for bulk stateful operators:
    /// 1. Zero-copy incoming batch buffering with L1-cache permutation sorting.
    /// 2. Key-only top-down routing against the operator's main B+ tree internal nodes into split-immune sibling buckets.
    /// 3. Direct temp FileCache 240 KB buffer pages (bypassing S3-FIFO).
    /// 4. Continuous left-to-right elevator-sweep drain with deadlock-proof backpressure and key-aligned chunking.
    /// </summary>
    internal sealed class BEpsilonTreeStage : IAsyncDisposable
    {
        private const int DefaultEmitChunkRows = 4096;
        private const int BufferStoreCount = 2;
        private const int ContinuousChunkChannelCapacity = 4;
        private const int MaxMergeRamPages = 32;
        private static readonly SpillWorkerBudget s_globalSpillWorkerBudget = new(Math.Clamp(Environment.ProcessorCount, 2, 8));

        internal sealed class SpillWorkerBudget
        {
            private readonly int _maxExtra;
            private int _active;

            public SpillWorkerBudget(int maxExtra) => _maxExtra = Math.Max(0, maxExtra);
            public int MaxExtra => _maxExtra;
            public int Active => Volatile.Read(ref _active);

            public int TryAcquire(int desiredExtra)
            {
                while (desiredExtra > 0)
                {
                    int cur = Volatile.Read(ref _active);
                    int avail = _maxExtra - cur;
                    if (avail <= 0)
                    {
                        return 0;
                    }
                    int take = Math.Min(desiredExtra, avail);
                    if (Interlocked.CompareExchange(ref _active, cur + take, cur) == cur)
                    {
                        return take;
                    }
                }
                return 0;
            }

            public void Release(int count)
            {
                if (count > 0)
                {
                    Interlocked.Add(ref _active, -count);
                }
            }
        }

        private readonly IStateManagerClient _client;
        private readonly IMemoryAllocator _allocator;
        private readonly List<int> _keyOrder;
        private readonly int _columnCount;
        private readonly string _namePrefix;
        private readonly bool _keepZeroWeightTombstones;
        private readonly bool _alignChunksToKeyOrder;
        private readonly long _rootFlushBytes;
        private readonly int _bufferPageTargetBytes;
        private readonly int _emitChunkRows;
        private readonly int _keyBoundPrefixLength;
        private readonly TaskScheduler _scheduler;
        private readonly MergeJoinInsertComparer _comparer;
        private readonly int _keyCol0;
        private readonly int[] _remainingCols;
        private readonly BatchSorter _sorter;
        private readonly BEpsilonSiblingBuckets _buckets;
        private int _pass1Compactions;
        private long _parallelSpillCount;
        private int _lastSpillWorkCount;
        private int _lastSpillWorkerCount;
        private long _spillRollbackFreedPages;
        private SpillWorkerBudget _spillWorkerBudget = s_globalSpillWorkerBudget;
        internal int Pass1CompactionCountForTests => Volatile.Read(ref _pass1Compactions);
        internal long ParallelSpillCountForTests => Volatile.Read(ref _parallelSpillCount);
        internal int LastSpillWorkCountForTests => Volatile.Read(ref _lastSpillWorkCount);
        internal int LastSpillWorkerCountForTests => Volatile.Read(ref _lastSpillWorkerCount);
        internal long SpillRollbackFreedPagesForTests => Volatile.Read(ref _spillRollbackFreedPages);
        internal SpillWorkerBudget SpillWorkerBudgetForTests
        {
            get => _spillWorkerBudget;
            set => _spillWorkerBudget = value;
        }
        internal Action<int>? OnSpillWorkItemForTests;
        internal Action<int>? OnSpillWorkItemAfterWriteForTests;
        internal Action? OnParallelSpillCancelForTests;
        internal Action? OnSpillRollbackStartForTests;

        private IBPlusTreeKeyRouter<ColumnRowReference>? _keyRouter;
        private Func<EventBatchData, EventBatchData>? _projectRoutingBatch;
        private volatile MultiJoinTreeWriter[]? _bufferStores;
        private List<BEpsilonIncomingBatch> _liveRawBatches = new();
        private long _liveRawBytes;
        private long _totalStagedRows;

        public BEpsilonTreeStage(
            IStateManagerClient client,
            IMemoryAllocator allocator,
            List<int> keyOrder,
            int columnCount,
            string namePrefix,
            bool keepZeroWeightTombstones,
            bool alignChunksToKeyOrder,
            long rootFlushBytes,
            long l1FlushBytes,
            long globalMaxBufferedBytes,
            int bufferPageTargetBytes,
            TaskScheduler scheduler,
            int emitChunkRows = DefaultEmitChunkRows,
            int keyBoundPrefixLength = 0,
            long maxGroupFlushBytes = 0)
        {
            _client = client;
            _allocator = allocator;
            _keyOrder = keyOrder;
            _columnCount = columnCount;
            _namePrefix = namePrefix + "_beps";
            _keepZeroWeightTombstones = keepZeroWeightTombstones;
            _alignChunksToKeyOrder = alignChunksToKeyOrder;
            _rootFlushBytes = Math.Max(1, rootFlushBytes);
            _bufferPageTargetBytes = Math.Max(1024, bufferPageTargetBytes);
            _emitChunkRows = Math.Max(1, emitChunkRows);
            _keyBoundPrefixLength = Math.Max(0, keyBoundPrefixLength);
            _scheduler = scheduler;
            _comparer = new MergeJoinInsertComparer(keyOrder, columnCount);
            var order = _comparer.ColumnOrder;
            _keyCol0 = order[0];
            _remainingCols = new int[order.Count - 1];
            for (int i = 1; i < order.Count; i++)
            {
                _remainingCols[i - 1] = order[i];
            }
            _sorter = new BatchSorter(order.Count);

            long effectiveL1 = Math.Max(1, Math.Min(l1FlushBytes, Math.Max(_rootFlushBytes, 1)));
            if (_rootFlushBytes >= 4L * 1024 * 1024)
            {
                effectiveL1 = Math.Max(1L * 1024 * 1024, l1FlushBytes);
            }
            _buckets = new BEpsilonSiblingBuckets(effectiveL1, globalMaxBufferedBytes, _bufferPageTargetBytes, trackKeyBounds: _keyBoundPrefixLength > 0, maxGroupFlushBytes: maxGroupFlushBytes);
        }

        public long TotalStagedRows => Volatile.Read(ref _totalStagedRows);
        public long LiveRawBytes => Volatile.Read(ref _liveRawBytes);
        public long TotalBufferedBytes => _buckets.TotalBufferedBytes;
        public long InFlightBytes => _buckets.InFlightBytes;
        public long TotalTrackedBytes => Volatile.Read(ref _liveRawBytes) + _buckets.TotalBufferedBytes + _buckets.InFlightBytes;
        public long EffectiveMaxBufferedBytes => _buckets.EffectiveMaxBufferedBytes;
        public int BucketCount => _buckets.BucketCount;
        public bool IsHalfFull => TotalTrackedBytes >= EffectiveMaxBufferedBytes / 2;
        public bool ShouldFlushRoot => Volatile.Read(ref _liveRawBytes) >= _rootFlushBytes;
        public bool IsBufferBackpressured => _buckets.IsBackpressured(Volatile.Read(ref _liveRawBytes));
        public bool HasDrainableWork => _buckets.HasDrainableWork;
        public bool HasData => _liveRawBatches.Count > 0 || _buckets.HasBufferedData;
        public bool HasLiveRawBatches => _liveRawBatches.Count > 0;

        public bool HasBufferedData => _buckets.HasBufferedData;
        public bool HasKeyRouter => _keyRouter != null;
        public bool NeedsKeyRouting => _keyRouter != null && _liveRawBatches.Count > 0;

        /// <summary>
        /// Holds state between the l1Lock routing phase and the lock-free disk spill phase.
        /// Must always be passed to <see cref="SpillAndCommitPlanAsync"/> (or disposed via <see cref="DisposePlan"/>).
        /// </summary>
        internal struct RootFlushPlan
        {
            public List<BEpsilonIncomingBatch>? RawBatches;
            public List<BEpsilonMemSlice>? RootSlices;
            public long RootRows;
            public long RootBytes;
            public bool DirectLeafFallback;
            public List<BEpsilonMemSlice>? DirectFallbackSlices;
            public long DirectFallbackRows;
            public long DirectFallbackBytes;
            public List<BEpsilonSpillWorkItem>? SpillWork;
            public long PendingSpillBytes;
        }

        public void DisposePlan(ref RootFlushPlan plan)
        {
            if (plan.PendingSpillBytes > 0 || (plan.SpillWork != null && plan.SpillWork.Count > 0))
            {
                _buckets.RollbackPendingSpillBytes(plan.PendingSpillBytes, plan.SpillWork);
                plan.PendingSpillBytes = 0;
            }
            if (plan.RawBatches != null)
            {
                for (int i = 0; i < plan.RawBatches.Count; i++)
                {
                    plan.RawBatches[i].Dispose();
                }
                plan.RawBatches = null;
            }
            plan.RootSlices = null;
            plan.DirectFallbackSlices = null;
            plan.SpillWork = null;
        }

        /// <summary>
        /// Detaches live raw batches into a <see cref="RootFlushPlan"/> without holding any tree lock.
        /// </summary>
        public RootFlushPlan DetachLiveBatchesToPlan()
        {
            var plan = default(RootFlushPlan);
            var rawBatches = _liveRawBatches;
            _liveRawBatches = new List<BEpsilonIncomingBatch>(rawBatches.Count);
            Volatile.Write(ref _liveRawBytes, 0);

            if (rawBatches.Count == 0)
            {
                return plan;
            }

            plan.RawBatches = rawBatches;
            try
            {
                Interlocked.Increment(ref BEpsilonStats.RootFlushes);
                var rootSlices = new List<BEpsilonMemSlice>(rawBatches.Count);
                long rootRows = 0;
                long rootBytes = 0;
                for (int i = 0; i < rawBatches.Count; i++)
                {
                    var entry = rawBatches[i];
                    if (entry.OutCount > 0)
                    {
                        entry.CachedRowSizer ??= BEpsilonPageMerger.BatchRowSizer.Create(entry.Batch.EventBatchData, _columnCount);
                        rootSlices.Add(new BEpsilonMemSlice(entry, 0, entry.OutCount));
                        rootRows += entry.OutCount;
                        rootBytes += entry.EstimatedBytes;
                    }
                }
                if (rootSlices.Count == 0)
                {
                    DisposePlan(ref plan);
                    return plan;
                }

                plan.RootSlices = rootSlices;
                plan.RootRows = rootRows;
                plan.RootBytes = rootBytes;
                return plan;
            }
            catch
            {
                DisposePlan(ref plan);
                throw;
            }
        }

        /// <summary>
        /// Synchronously routes a detached plan using only cached internal nodes (zero storage I/O).
        /// Returns false with <paramref name="missingPageId"/> when a cold internal node is not in cache.
        /// </summary>
        public bool TryRoutePlanFromCache(ref RootFlushPlan plan, CancellationToken ct, out long missingPageId)
        {
            missingPageId = -1;
            if (plan.RootSlices == null || plan.RootSlices.Count == 0)
            {
                return true;
            }
            if (_keyRouter == null)
            {
                plan.DirectLeafFallback = true;
                return true;
            }

            try
            {
                var rootSlices = plan.RootSlices;
                var newOrderedGroupIds = new List<long>(256);
                var outSlices = new List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)>(rootSlices.Count * 8);
                var orderedChildren = new List<long>(256);
                if (!TryRouteMemSlicesSingleLevelFromCache(-1, rootSlices, outSlices, orderedChildren, out long rootId, out int routedDepth, out int rootChildCount, out missingPageId))
                {
                    return false;
                }

                if (routedDepth <= 1 || outSlices.Count == 0)
                {
                    plan.DirectLeafFallback = true;
                    return true;
                }

                if (routedDepth == 2)
                {
                    int gs = _buckets.ComputeGroupSize(plan.RootBytes, rootChildCount);
                    _buckets.AttachRoutedToL1Buckets(rootSlices, outSlices, orderedChildren, parentId: rootId, groupSize: gs, newOrderedGroupIds);
                }
                else
                {
                    int currentHeight = routedDepth - 1;
                    var frontier = new List<BEpsilonBucket>();
                    var frontierSet = new HashSet<long>();
                    var levelOrder = new List<long>(orderedChildren);

                    _buckets.AttachRoutedInternalSlices(rootSlices, outSlices, parentId: -1, childHeight: currentHeight, frontier, frontierSet);
                    frontier = OrderFrontierByChildren(frontier, levelOrder);

                    while (currentHeight > 1 && frontier.Count > 0)
                    {
                        ct.ThrowIfCancellationRequested();
                        int nextHeight = currentHeight - 1;
                        var nextFrontier = new List<BEpsilonBucket>();
                        var nextFrontierSet = new HashSet<long>();
                        var nextLevelOrder = nextHeight > 1 ? new List<long>(256) : null;

                        for (int i = 0; i < frontier.Count; i++)
                        {
                            var nb = frontier[i];
                            if (nb.MemSlices.Count == 0)
                            {
                                continue;
                            }
                            if (nb.Pages.Count > 0)
                            {
                                var fallbackSlices = _buckets.DetachInternalSlicesToFallback(nb, out long fbBytes, out long fbRows);
                                if (fallbackSlices.Count > 0)
                                {
                                    (plan.DirectFallbackSlices ??= new List<BEpsilonMemSlice>(fallbackSlices.Count)).AddRange(fallbackSlices);
                                    plan.DirectFallbackBytes += fbBytes;
                                    plan.DirectFallbackRows += fbRows;
                                }
                                continue;
                            }

                            if (!TryRouteMemSlicesSingleLevelFromCache(
                                nb.BucketId,
                                nb.MemSlices,
                                outSlices,
                                orderedChildren,
                                out long resolvedId,
                                out _,
                                out int childCount,
                                out missingPageId))
                            {
                                _buckets.DiscardUnspilledMemSlices();
                                plan.DirectFallbackSlices = null;
                                plan.DirectFallbackBytes = 0;
                                plan.DirectFallbackRows = 0;
                                return false;
                            }
                            if (childCount <= 0 || outSlices.Count == 0)
                            {
                                var fallbackSlices = _buckets.DetachInternalSlicesToFallback(nb, out long fbBytes, out long fbRows);
                                if (fallbackSlices.Count > 0)
                                {
                                    (plan.DirectFallbackSlices ??= new List<BEpsilonMemSlice>(fallbackSlices.Count)).AddRange(fallbackSlices);
                                    plan.DirectFallbackBytes += fbBytes;
                                    plan.DirectFallbackRows += fbRows;
                                }
                                continue;
                            }

                            _buckets.DetachInternalAndRouteChildren(
                                nb,
                                outSlices,
                                orderedChildren,
                                resolvedId,
                                nextHeight,
                                nextFrontier,
                                nextFrontierSet,
                                nextHeight == 1 ? newOrderedGroupIds : null);

                            if (nextHeight > 1)
                            {
                                nextLevelOrder!.AddRange(orderedChildren);
                            }
                        }

                        if (nextHeight > 1 && nextLevelOrder != null)
                        {
                            nextFrontier = OrderFrontierByChildren(nextFrontier, nextLevelOrder);
                        }
                        frontier = nextFrontier;
                        currentHeight = nextHeight;
                    }
                }

                var spillWork = plan.SpillWork ?? new List<BEpsilonSpillWorkItem>();
                _buckets.RefreshOrderAndDetachSpillWork(newOrderedGroupIds, spillWork, out long pendingSpillBytes);
                plan.SpillWork = spillWork;
                plan.PendingSpillBytes = pendingSpillBytes;
                return true;
            }
            catch
            {
                _buckets.DiscardUnspilledMemSlices();
                plan.DirectFallbackSlices = null;
                plan.DirectFallbackBytes = 0;
                plan.DirectFallbackRows = 0;
                throw;
            }
        }

        /// <summary>
        /// Warms a cold L1 internal routing node into the cache outside any tree lock.
        /// </summary>
        public ValueTask WarmKeyRouterNodeAsync(long pageId)
        {
            return _keyRouter != null ? _keyRouter.WarmRoutingNodeAsync(pageId) : ValueTask.CompletedTask;
        }

        /// <summary>
        /// Routes a detached plan level-by-level in a single cache-first pass under exclusive L1 ownership, reading cold internal nodes asynchronously.
        /// </summary>
        public async ValueTask<RootFlushPlan> RoutePlanAsync(RootFlushPlan plan, CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            if (plan.RootSlices == null || plan.RootSlices.Count == 0)
            {
                return plan;
            }
            if (_keyRouter == null)
            {
                plan.DirectLeafFallback = true;
                return plan;
            }

            try
            {
                var rootSlices = plan.RootSlices;
                long rootBytes = plan.RootBytes;
                var newOrderedGroupIds = new List<long>(256);
                var outSlices = new List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)>(rootSlices.Count * 8);
                var orderedChildren = new List<long>(256);
                if (!TryRouteMemSlicesSingleLevelFromCache(-1, rootSlices, outSlices, orderedChildren, out long rootId, out int routedDepth, out int rootChildCount, out _))
                {
                    (rootId, routedDepth, rootChildCount) = await RouteMemSlicesSingleLevelAsync(-1, rootSlices, outSlices, orderedChildren);
                }

                if (routedDepth <= 1 || outSlices.Count == 0)
                {
                    plan.DirectLeafFallback = true;
                    return plan;
                }

                if (routedDepth == 2)
                {
                    int gs = _buckets.ComputeGroupSize(rootBytes, rootChildCount);
                    _buckets.AttachRoutedToL1Buckets(rootSlices, outSlices, orderedChildren, parentId: rootId, groupSize: gs, newOrderedGroupIds);
                }
                else
                {
                    int currentHeight = routedDepth - 1;
                    var frontier = new List<BEpsilonBucket>();
                    var frontierSet = new HashSet<long>();
                    var levelOrder = new List<long>(orderedChildren);

                    _buckets.AttachRoutedInternalSlices(rootSlices, outSlices, parentId: -1, childHeight: currentHeight, frontier, frontierSet);
                    frontier = OrderFrontierByChildren(frontier, levelOrder);

                    while (currentHeight > 1 && frontier.Count > 0)
                    {
                        ct.ThrowIfCancellationRequested();
                        int nextHeight = currentHeight - 1;
                        var nextFrontier = new List<BEpsilonBucket>();
                        var nextFrontierSet = new HashSet<long>();
                        var nextLevelOrder = nextHeight > 1 ? new List<long>(256) : null;

                        for (int i = 0; i < frontier.Count; i++)
                        {
                            var nb = frontier[i];
                            if (nb.MemSlices.Count == 0)
                            {
                                continue;
                            }
                            if (nb.Pages.Count > 0)
                            {
                                var fallbackSlices = _buckets.DetachInternalSlicesToFallback(nb, out long fbBytes, out long fbRows);
                                if (fallbackSlices.Count > 0)
                                {
                                    (plan.DirectFallbackSlices ??= new List<BEpsilonMemSlice>(fallbackSlices.Count)).AddRange(fallbackSlices);
                                    plan.DirectFallbackBytes += fbBytes;
                                    plan.DirectFallbackRows += fbRows;
                                }
                                continue;
                            }

                            if (!TryRouteMemSlicesSingleLevelFromCache(
                                nb.BucketId,
                                nb.MemSlices,
                                outSlices,
                                orderedChildren,
                                out long resolvedId,
                                out _,
                                out int childCount,
                                out _))
                            {
                                (resolvedId, _, childCount) = await RouteMemSlicesSingleLevelAsync(
                                    nb.BucketId,
                                    nb.MemSlices,
                                    outSlices,
                                    orderedChildren);
                            }
                            if (childCount <= 0 || outSlices.Count == 0)
                            {
                                var fallbackSlices = _buckets.DetachInternalSlicesToFallback(nb, out long fbBytes, out long fbRows);
                                if (fallbackSlices.Count > 0)
                                {
                                    (plan.DirectFallbackSlices ??= new List<BEpsilonMemSlice>(fallbackSlices.Count)).AddRange(fallbackSlices);
                                    plan.DirectFallbackBytes += fbBytes;
                                    plan.DirectFallbackRows += fbRows;
                                }
                                continue;
                            }

                            _buckets.DetachInternalAndRouteChildren(
                                nb,
                                outSlices,
                                orderedChildren,
                                resolvedId,
                                nextHeight,
                                nextFrontier,
                                nextFrontierSet,
                                nextHeight == 1 ? newOrderedGroupIds : null);

                            if (nextHeight > 1)
                            {
                                nextLevelOrder!.AddRange(orderedChildren);
                            }
                        }

                        if (nextHeight > 1 && nextLevelOrder != null)
                        {
                            nextFrontier = OrderFrontierByChildren(nextFrontier, nextLevelOrder);
                        }
                        frontier = nextFrontier;
                        currentHeight = nextHeight;
                    }
                }

                var spillWork = plan.SpillWork ?? new List<BEpsilonSpillWorkItem>();
                _buckets.RefreshOrderAndDetachSpillWork(newOrderedGroupIds, spillWork, out long pendingSpillBytes);
                plan.SpillWork = spillWork;
                plan.PendingSpillBytes = pendingSpillBytes;
                return plan;
            }
            catch
            {
                _buckets.DiscardUnspilledMemSlices();
                plan.DirectFallbackSlices = null;
                plan.DirectFallbackBytes = 0;
                plan.DirectFallbackRows = 0;
                throw;
            }
        }

        /// <summary>
        /// Detaches live batches and routes them asynchronously (used when no l1Lock contention applies).
        /// </summary>
        public async ValueTask<RootFlushPlan> PrepareAndRouteLiveBatchesAsync(CancellationToken ct, bool forceDirectFallback = false)
        {
            var plan = DetachLiveBatchesToPlan();
            if (plan.RootSlices == null || plan.RootSlices.Count == 0)
            {
                return plan;
            }

            if (_keyRouter == null || forceDirectFallback)
            {
                plan.DirectLeafFallback = true;
                return plan;
            }

            try
            {
                return await RoutePlanAsync(plan, ct);
            }
            catch
            {
                DisposePlan(ref plan);
                throw;
            }
        }

        /// <summary>
        /// Phase 1b (runs completely outside l1Lock): spills detached slices to temp FileCache pages,
        /// commits them under _bufLock, wakes Stage 2, and disposes rented incoming batches.
        /// </summary>
        public async ValueTask<long> SpillAndCommitPlanAsync(
            RootFlushPlan plan,
            bool isFinalWatermarkFlush,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            long totalCanceled = 0;
            bool spillCommitted = false;
            try
            {
                if (plan.RootSlices == null || plan.RootSlices.Count == 0)
                {
                    if (isFinalWatermarkFlush)
                    {
                        _buckets.MarkDrainingToWatermark();
                    }
                    return 0;
                }

                if (plan.DirectLeafFallback)
                {
                    ct.ThrowIfCancellationRequested();
                    Interlocked.Increment(ref BEpsilonStats.DirectLeafFlushes);
                    var stores = await EnsureBufferStoresAsync(allocator);
                    long tWrite = Stopwatch.GetTimestamp();
                    var pages = new List<BEpsilonBufferPageRef>();
                    try
                    {
                        int maxRowsPerPage = ComputeMaxRowsPerPage(plan.RootBytes, plan.RootRows);
                        using var merger = new BEpsilonPageMerger(null, plan.RootSlices, _columnCount, _keyCol0, _remainingCols, _keepZeroWeightTombstones, allocator);
                        long canceled;
                        long actualBytes;
                        IDataValue[]? minKey = null;
                        IDataValue[]? maxKey = null;
                        int written = _keyBoundPrefixLength > 0
                            ? merger.WriteSortedDiskPages(stores[0], 0, maxRowsPerPage, _bufferPageTargetBytes, pages, out canceled, out actualBytes, _keyBoundPrefixLength, out minKey, out maxKey, ct)
                            : merger.WriteSortedDiskPages(stores[0], 0, maxRowsPerPage, _bufferPageTargetBytes, pages, out canceled, out actualBytes, ct);
                        Interlocked.Add(ref BEpsilonStats.BufferPagesWritten, written);
                        Interlocked.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
                        if (canceled != 0)
                        {
                            Interlocked.Add(ref _totalStagedRows, -canceled);
                            totalCanceled += canceled;
                        }
                        if (pages.Count > 0)
                        {
                            BEpsilonWorkItem directItem = _keyBoundPrefixLength > 0
                                ? new BEpsilonBoundedWorkItem(pages, plan.RootRows - canceled, actualBytes, minKey, maxKey, minKey == null || maxKey == null)
                                : new BEpsilonWorkItem(pages, plan.RootRows - canceled, actualBytes);
                            _buckets.EnqueueDirectItem(directItem, isFinalWatermarkFlush);
                        }
                        else if (isFinalWatermarkFlush)
                        {
                            _buckets.MarkDrainingToWatermark();
                        }
                    }
                    catch
                    {
                        for (int p = 0; p < pages.Count; p++)
                        {
                            stores[pages[p].StoreIdx].Staging.FreeBufferPageDirect(pages[p].PageId);
                        }
                        throw;
                    }
                    return totalCanceled;
                }

                var spillWork = plan.SpillWork;
                bool hasDirectFallback = plan.DirectFallbackSlices != null && plan.DirectFallbackSlices.Count > 0;
                if (spillWork != null && spillWork.Count > 0)
                {
                    var writtenPages = new List<BEpsilonBufferPageRef>[spillWork.Count];
                    var canceledPerWork = new long[spillWork.Count];
                    var actualBytesPerWork = new long[spillWork.Count];
                    var minKeysPerWork = _keyBoundPrefixLength > 0 ? new IDataValue[]?[spillWork.Count] : null;
                    var maxKeysPerWork = _keyBoundPrefixLength > 0 ? new IDataValue[]?[spillWork.Count] : null;
                    long spillCanceled = await SpillWorkInlineAsync(spillWork, writtenPages, canceledPerWork, actualBytesPerWork, minKeysPerWork, maxKeysPerWork, allocator, ct);
                    if (spillCanceled != 0)
                    {
                        Interlocked.Add(ref _totalStagedRows, -spillCanceled);
                        totalCanceled += spillCanceled;
                    }

                    _buckets.CommitSpilledPages(spillWork, writtenPages, canceledPerWork, actualBytesPerWork, isFinalWatermarkFlush && !hasDirectFallback, minKeysPerWork, maxKeysPerWork);
                    spillCommitted = true;
                    plan.PendingSpillBytes = 0;
                }

                if (hasDirectFallback)
                {
                    ct.ThrowIfCancellationRequested();
                    var stores = await EnsureBufferStoresAsync(allocator);
                    var pages = new List<BEpsilonBufferPageRef>();
                    try
                    {
                        int maxRowsPerPage = ComputeMaxRowsPerPage(plan.DirectFallbackBytes, plan.DirectFallbackRows);
                        using var merger = new BEpsilonPageMerger(null, plan.DirectFallbackSlices!, _columnCount, _keyCol0, _remainingCols, _keepZeroWeightTombstones, allocator);
                        long canceled;
                        long actualBytes;
                        IDataValue[]? minKey = null;
                        IDataValue[]? maxKey = null;
                        int written = _keyBoundPrefixLength > 0
                            ? merger.WriteSortedDiskPages(stores[0], 0, maxRowsPerPage, _bufferPageTargetBytes, pages, out canceled, out actualBytes, _keyBoundPrefixLength, out minKey, out maxKey, ct)
                            : merger.WriteSortedDiskPages(stores[0], 0, maxRowsPerPage, _bufferPageTargetBytes, pages, out canceled, out actualBytes, ct);
                        Interlocked.Add(ref BEpsilonStats.BufferPagesWritten, written);
                        if (canceled != 0)
                        {
                            Interlocked.Add(ref _totalStagedRows, -canceled);
                            totalCanceled += canceled;
                        }
                        if (pages.Count > 0)
                        {
                            BEpsilonWorkItem fallbackItem = _keyBoundPrefixLength > 0
                                ? new BEpsilonBoundedWorkItem(pages, plan.DirectFallbackRows - canceled, actualBytes, minKey, maxKey, minKey == null || maxKey == null)
                                : new BEpsilonWorkItem(pages, plan.DirectFallbackRows - canceled, actualBytes);
                            _buckets.EnqueueDirectItem(fallbackItem, isFinalWatermarkFlush);
                        }
                        else if (isFinalWatermarkFlush)
                        {
                            _buckets.MarkDrainingToWatermark();
                        }
                    }
                    catch
                    {
                        for (int p = 0; p < pages.Count; p++)
                        {
                            stores[pages[p].StoreIdx].Staging.FreeBufferPageDirect(pages[p].PageId);
                        }
                        throw;
                    }
                }
                else if ((spillWork == null || spillWork.Count == 0) && isFinalWatermarkFlush)
                {
                    _buckets.MarkDrainingToWatermark();
                }

                return totalCanceled;
            }
            finally
            {
                if (!spillCommitted)
                {
                    _buckets.RollbackPendingSpillBytes(plan.PendingSpillBytes, plan.SpillWork);
                }
                if (plan.RawBatches != null)
                {
                    for (int i = 0; i < plan.RawBatches.Count; i++)
                    {
                        plan.RawBatches[i].Dispose();
                    }
                }
            }
        }

        public void MarkDrainingToWatermark() => _buckets.MarkDrainingToWatermark();

        public void SetKeyRouter(
            IBPlusTreeKeyRouter<ColumnRowReference>? keyRouter,
            Func<EventBatchData, EventBatchData>? projectRoutingBatch = null)
        {
            _keyRouter = keyRouter;
            _projectRoutingBatch = projectRoutingBatch;
        }

        public Task WaitForBufferSpaceAsync(CancellationToken ct) => _buckets.WaitForBufferSpaceAsync(_liveRawBytes, ct);

        public void ReleaseInFlightBytes(long bytes, BEpsilonWorkItem? completedItem = null) => _buckets.ReleaseInFlightBytes(bytes, completedItem);

        public void ClearInFlightBytes() => _buckets.ClearInFlightBytes();

        public static Channel<BEpsilonChunkResult> CreateContinuousChunkChannel() =>
            Channel.CreateBounded<BEpsilonChunkResult>(new BoundedChannelOptions(ContinuousChunkChannelCapacity)
            {
                SingleWriter = true,
                SingleReader = true,
                FullMode = BoundedChannelFullMode.Wait
            });

        /// <summary>
        /// Zero-copy ingest: rents the incoming <see cref="EventBatchWeighted"/> directly and sorts only a small
        /// L1-cache permutation array. Returns the intra-batch canceled row count.
        /// </summary>
        public long AddBatch(EventBatchWeighted batch, long batchBytes)
        {
            int count = batch.Count;
            if (count == 0)
            {
                return 0;
            }

            int scratchBytes = checked(count * sizeof(int));
            FlowtideMemory sortedMem = default;
            FlowtideMemory tagsMem = default;
            PrimitiveList<int>? foldedIdx = null;
            PrimitiveList<int>? foldedW = null;
            int outCount;
            try
            {
                sortedMem = _allocator.AllocateMemory(scratchBytes);
                tagsMem = _allocator.AllocateMemory(scratchBytes);
                foldedIdx = new PrimitiveList<int>(_allocator, count);
                foldedW = new PrimitiveList<int>(_allocator, count);
                foldedIdx.MoveAtIndex(0, count);
                foldedW.MoveAtIndex(0, count);
                long tSort = Stopwatch.GetTimestamp();
                SortAndFoldBatch(
                    batch.EventBatchData,
                    batch.Weights.Span,
                    count,
                    MemoryMarshal.Cast<byte, int>(sortedMem.Span),
                    MemoryMarshal.Cast<byte, int>(tagsMem.Span),
                    foldedIdx.Span,
                    foldedW.Span,
                    out outCount);
                Interlocked.Add(ref BEpsilonStats.SortTicks, Stopwatch.GetTimestamp() - tSort);
                if (outCount < count)
                {
                    foldedIdx.RemoveRange(outCount, count - outCount);
                    foldedW.RemoveRange(outCount, count - outCount);
                }
            }
            catch
            {
                foldedIdx?.Dispose();
                foldedW?.Dispose();
                throw;
            }
            finally
            {
                if (!sortedMem.IsNull) _allocator.Free(ref sortedMem);
                if (!tagsMem.IsNull) _allocator.Free(ref tagsMem);
            }

            long canceled = count - outCount;
            if (outCount == 0)
            {
                foldedIdx.Dispose();
                foldedW.Dispose();
                return canceled;
            }

            EventBatchWeighted retainedBatch = batch;
            bool compacted = false;
            long accountedBytes;
            EventBatchData routingBatch;
            try
            {
                if (ShouldCompactSparseView(batch.EventBatchData, batchBytes))
                {
                    retainedBatch = CompactFoldedRows(batch.EventBatchData, foldedIdx.Span.Slice(0, outCount), outCount);
                    compacted = true;
                    var idxSpan = foldedIdx.Span;
                    for (int i = 0; i < outCount; i++)
                    {
                        idxSpan[i] = i;
                    }
                }
                long foldedScratchBytes = (long)foldedIdx.CapacityBytes + foldedW.CapacityBytes;
                accountedBytes = batchBytes + foldedScratchBytes;
                routingBatch = _projectRoutingBatch != null
                    ? _projectRoutingBatch(retainedBatch.EventBatchData)
                    : retainedBatch.EventBatchData;
                var entry = new BEpsilonIncomingBatch(retainedBatch, routingBatch, foldedIdx, foldedW, outCount, batchBytes);
                _liveRawBatches.Add(entry);
            }
            catch
            {
                foldedIdx.Dispose();
                foldedW.Dispose();
                if (compacted)
                {
                    retainedBatch.Rent(1);
                    retainedBatch.Return();
                }
                throw;
            }
            retainedBatch.Rent(1);
            Volatile.Write(ref _liveRawBytes, _liveRawBytes + accountedBytes);
            Interlocked.Add(ref _totalStagedRows, outCount);
            return canceled;
        }

        private static bool ShouldCompactSparseView(EventBatchData data, long selectedBytes)
        {
            var cols = data.Columns;
            long backingBytes = 0;
            bool hasView = false;
            for (int c = 0; c < cols.Count; c++)
            {
                if (cols[c] is ColumnWithOffset view)
                {
                    hasView = true;
                    backingBytes += view.InnerColumn.GetByteSize();
                }
            }
            return hasView && backingBytes > selectedBytes * 2;
        }

        private EventBatchWeighted CompactFoldedRows(
            EventBatchData srcData,
            ReadOnlySpan<int> foldedIndices,
            int outCount)
        {
            var outCols = new IColumn[_columnCount];
            PrimitiveList<int>? outWeights = null;
            PrimitiveList<uint>? outIters = null;
            var srcBatches = new[] { srcData };
            int[]? rentedBatchIds = outCount > 256 ? ArrayPool<int>.Shared.Rent(outCount) : null;
            Span<int> batchIds = rentedBatchIds != null ? rentedBatchIds.AsSpan(0, outCount) : stackalloc int[outCount];
            batchIds.Clear();
            try
            {
                for (int c = 0; c < _columnCount; c++)
                {
                    var col = Column.Create(_allocator);
                    outCols[c] = col;
                    col.AppendGatheredFromBatches(srcBatches, c, batchIds, foldedIndices);
                }
                // Stage 1/2 reads weights from BEpsilonIncomingBatch.FoldedW and always emits iteration 0,
                // so leave the compacted batch's weight and iteration lists empty (0 native bytes).
                outWeights = new PrimitiveList<int>(_allocator);
                outIters = new PrimitiveList<uint>(_allocator);
                return new EventBatchWeighted(outWeights, outIters, new EventBatchData(outCols));
            }
            catch
            {
                for (int c = 0; c < _columnCount; c++) outCols[c]?.Dispose();
                outWeights?.Dispose();
                outIters?.Dispose();
                throw;
            }
            finally
            {
                if (rentedBatchIds != null) ArrayPool<int>.Shared.Return(rentedBatchIds);
            }
        }

        private int ComputeMaxRowsPerPage(long totalBytes, long totalRows)
        {
            long avgRowBytes = Math.Max(16, totalRows > 0 ? totalBytes / totalRows : 64);
            return (int)Math.Clamp(_bufferPageTargetBytes / avgRowBytes, 1, 65536);
        }

        private readonly struct PreparedBucket
        {
            public readonly List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>? DirectPages;
            public readonly List<List<BEpsilonBufferPageRef>>? Runs;
            public readonly long Pass1Canceled;
            public readonly long ReleaseBytes;
            public readonly BEpsilonWorkItem WorkItem;

            public PreparedBucket(
                List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>? directPages,
                List<List<BEpsilonBufferPageRef>>? runs,
                long pass1Canceled,
                long releaseBytes,
                BEpsilonWorkItem workItem)
            {
                DirectPages = directPages;
                Runs = runs;
                Pass1Canceled = pass1Canceled;
                ReleaseBytes = releaseBytes;
                WorkItem = workItem;
            }
        }

        private Task<PreparedBucket> StartPrepareBucketOnScheduler(
            MultiJoinTreeWriter[] stores,
            BEpsilonWorkItem item,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            return Task.Factory.StartNew(
                () => PrepareBucketAsync(stores, item, allocator, ct),
                CancellationToken.None,
                TaskCreationOptions.None,
                _scheduler).Unwrap();
        }

        private async Task<PreparedBucket> PrepareBucketAsync(
            MultiJoinTreeWriter[] stores,
            BEpsilonWorkItem item,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            long maxDirectBytes = (long)MaxMergeRamPages * _bufferPageTargetBytes;
            if (item.Pages.Count <= 1 || (item.Pages.Count <= MaxMergeRamPages && item.ByteSize <= maxDirectBytes))
            {
                var loaded = await ReadPagesAsync(stores, item.Pages, ct);
                return new PreparedBucket(loaded, null, 0, item.ByteSize, item);
            }

            int maxRowsPerPage = ComputeMaxRowsPerPage(item.ByteSize, item.RowCount);
            var (runs, pass1Canceled) = await CompactPagesToRunsAsync(stores, item.Pages, item.ByteSize, maxRowsPerPage, allocator, ct);
            return new PreparedBucket(null, runs, pass1Canceled, item.ByteSize, item);
        }

        public bool TryStealOverlappingBuckets(
            EventBatchData probeBatch,
            int[] probeKeyCols,
            ReadOnlySpan<int> sortedDistinctRows,
            DataValueContainer scratch,
            List<BEpsilonWorkItem> stolenOut,
            out bool shouldFullFlush,
            out Task? waitForInFlight)
            => _buckets.TryStealOverlappingBuckets(probeBatch, probeKeyCols, sortedDistinctRows, scratch, stolenOut, out shouldFullFlush, out waitForInFlight);

        public void AbandonStolenWorkItem(BEpsilonWorkItem item)
        {
            var stores = _bufferStores;
            if (stores != null)
            {
                FreeRunPages(stores, item.Pages);
            }
            _buckets.ReleaseInFlightBytes(item.ByteSize, item);
        }

        public async Task DrainWorkItemDirectAsync(
            BEpsilonWorkItem item,
            Func<EventBatchWeighted, CancellationToken, Task> applyChunk,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            MultiJoinTreeWriter[]? stores = null;
            PreparedBucket prepared = default;
            bool prepareEntered = false;
            bool preparedReady = false;
            bool preparedOwned = false;
            try
            {
                stores = await EnsureBufferStoresAsync(allocator);
                prepareEntered = true;
                prepared = await PrepareBucketAsync(stores, item, allocator, ct);
                preparedReady = true;
                preparedOwned = true;
                Interlocked.Increment(ref BEpsilonStats.L1NodeFlushes);

                if (prepared.DirectPages != null)
                {
                    using var merger = new BEpsilonPageMerger(
                        prepared.DirectPages,
                        null,
                        _columnCount,
                        _keyCol0,
                        _remainingCols,
                        _keepZeroWeightTombstones,
                        allocator);
                    preparedOwned = false;
                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        var nextChunk = merger.ReadNextChunk(_emitChunkRows, _alignChunksToKeyOrder, _keyOrder);
                        if (nextChunk.Chunk == null && nextChunk.CanceledRows == 0)
                        {
                            break;
                        }
                        if (nextChunk.CanceledRows != 0)
                        {
                            Interlocked.Add(ref _totalStagedRows, -nextChunk.CanceledRows);
                        }
                        if (nextChunk.Chunk != null)
                        {
                            Interlocked.Add(ref _totalStagedRows, -nextChunk.Chunk.Count);
                            try
                            {
                                await applyChunk(nextChunk.Chunk, ct);
                            }
                            finally
                            {
                                nextChunk.Chunk.Return();
                            }
                        }
                    }
                }
                else
                {
                    var runs = prepared.Runs!;
                    if (prepared.Pass1Canceled != 0)
                    {
                        Interlocked.Add(ref _totalStagedRows, -prepared.Pass1Canceled);
                    }
                    using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                        runs,
                        stores,
                        _columnCount,
                        _keyCol0,
                        _remainingCols,
                        _keepZeroWeightTombstones,
                        allocator,
                        ct);
                    preparedOwned = false;
                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        var nextChunk = await merger.ReadNextChunkAsync(_emitChunkRows, _alignChunksToKeyOrder, _keyOrder, ct);
                        if (nextChunk.Chunk == null && nextChunk.CanceledRows == 0)
                        {
                            break;
                        }
                        if (nextChunk.CanceledRows != 0)
                        {
                            Interlocked.Add(ref _totalStagedRows, -nextChunk.CanceledRows);
                        }
                        if (nextChunk.Chunk != null)
                        {
                            Interlocked.Add(ref _totalStagedRows, -nextChunk.Chunk.Count);
                            try
                            {
                                await applyChunk(nextChunk.Chunk, ct);
                            }
                            finally
                            {
                                nextChunk.Chunk.Return();
                            }
                        }
                    }
                }
            }
            finally
            {
                if (!preparedReady)
                {
                    if (!prepareEntered && stores != null)
                    {
                        FreeRunPages(stores, item.Pages);
                    }
                }
                else if (preparedOwned)
                {
                    if (prepared.DirectPages != null)
                    {
                        for (int k = 0; k < prepared.DirectPages.Count; k++)
                        {
                            prepared.DirectPages[k].Dispose();
                        }
                    }
                    if (prepared.Runs != null && stores != null)
                    {
                        for (int r = 0; r < prepared.Runs.Count; r++)
                        {
                            FreeRunPages(stores, prepared.Runs[r]);
                        }
                    }
                }
                _buckets.ReleaseInFlightBytes(item.ByteSize, item);
            }
        }

        /// <summary>
        /// Stage 2: Continuous elevator producer with bounded-RAM streaming merge.
        /// Overlaps Pass-1 compaction (at most <see cref="MaxMergeRamPages"/> pages = ~8 MB RAM) of the next
        /// bucket on Flowtide's scheduler while Pass-2 streams 1 page per run (~2 MB RAM) of the current
        /// bucket into Stage 3, achieving both ~10-16 MB Stage 2 RAM and zero between-bucket stalls.
        /// </summary>
        public async Task RunContinuousElevatorProducerAsync(
            ChannelWriter<BEpsilonChunkResult> chunkWriter,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            Exception? prodErr = null;
            Task<PreparedBucket>? preparedTask = null;
            MultiJoinTreeWriter[]? stores = null;
            try
            {
                var firstItem = await _buckets.TakeNextBucketAsync(ct);
                if (firstItem == null)
                {
                    return;
                }

                stores = await EnsureBufferStoresAsync(allocator);
                try
                {
                    preparedTask = StartPrepareBucketOnScheduler(stores, firstItem, allocator, ct);
                }
                catch
                {
                    FreeRunPages(stores, firstItem.Pages);
                    throw;
                }

                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var current = await preparedTask!;
                    preparedTask = null;
                    bool currentOwned = true;
                    try
                    {
                        var nextImmediate = _buckets.TryTakeNextBucketImmediate();
                        if (nextImmediate != null)
                        {
                            try
                            {
                                preparedTask = StartPrepareBucketOnScheduler(stores, nextImmediate, allocator, ct);
                            }
                            catch
                            {
                                FreeRunPages(stores, nextImmediate.Pages);
                                throw;
                            }
                        }

                        long releaseBytesForCurrent = current.ReleaseBytes;
                        bool emittedAny = false;
                        Interlocked.Increment(ref BEpsilonStats.L1NodeFlushes);

                        if (current.DirectPages != null)
                        {
                            currentOwned = false;
                            using var merger = new BEpsilonPageMerger(
                                current.DirectPages,
                                null,
                                _columnCount,
                                _keyCol0,
                                _remainingCols,
                                _keepZeroWeightTombstones,
                                allocator);
                            while (true)
                            {
                                ct.ThrowIfCancellationRequested();
                                var nextChunk = merger.ReadNextChunk(_emitChunkRows, _alignChunksToKeyOrder, _keyOrder);
                                if (nextChunk.Chunk == null && nextChunk.CanceledRows == 0)
                                {
                                    break;
                                }
                                emittedAny = true;
                                if (nextChunk.Chunk != null)
                                {
                                    Interlocked.Add(ref _totalStagedRows, -nextChunk.Chunk.Count);
                                }
                                if (nextChunk.CanceledRows != 0)
                                {
                                    Interlocked.Add(ref _totalStagedRows, -nextChunk.CanceledRows);
                                }
                                try
                                {
                                    await chunkWriter.WriteAsync(nextChunk, ct);
                                }
                                catch
                                {
                                    nextChunk.Chunk?.Return();
                                    throw;
                                }
                            }
                        }
                        else
                        {
                            var runs = current.Runs!;
                            if (current.Pass1Canceled != 0)
                            {
                                Interlocked.Add(ref _totalStagedRows, -current.Pass1Canceled);
                                emittedAny = true;
                                await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, current.Pass1Canceled, false), ct);
                            }

                            currentOwned = false;
                            using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                                runs,
                                stores,
                                _columnCount,
                                _keyCol0,
                                _remainingCols,
                                _keepZeroWeightTombstones,
                                allocator,
                                ct);
                            while (true)
                            {
                                ct.ThrowIfCancellationRequested();
                                var nextChunk = await merger.ReadNextChunkAsync(_emitChunkRows, _alignChunksToKeyOrder, _keyOrder, ct);
                                if (nextChunk.Chunk == null && nextChunk.CanceledRows == 0)
                                {
                                    break;
                                }
                                emittedAny = true;
                                if (nextChunk.Chunk != null)
                                {
                                    Interlocked.Add(ref _totalStagedRows, -nextChunk.Chunk.Count);
                                }
                                if (nextChunk.CanceledRows != 0)
                                {
                                    Interlocked.Add(ref _totalStagedRows, -nextChunk.CanceledRows);
                                }
                                try
                                {
                                    await chunkWriter.WriteAsync(nextChunk, ct);
                                }
                                catch
                                {
                                    nextChunk.Chunk?.Return();
                                    throw;
                                }
                            }
                        }

                        if (releaseBytesForCurrent > 0 || current.WorkItem != null)
                        {
                            if (emittedAny)
                            {
                                if (_keyBoundPrefixLength > 0 && current.WorkItem != null)
                                {
                                    _buckets.EnqueuePendingCompletedItem(current.WorkItem);
                                }
                                await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, 0, false, releaseBytesForCurrent), ct);
                            }
                            else
                            {
                                _buckets.ReleaseInFlightBytes(releaseBytesForCurrent, current.WorkItem);
                            }
                        }
                    }
                    finally
                    {
                        if (currentOwned)
                        {
                            if (current.DirectPages != null)
                            {
                                for (int k = 0; k < current.DirectPages.Count; k++)
                                {
                                    current.DirectPages[k].Dispose();
                                }
                            }
                            if (current.Runs != null)
                            {
                                for (int r = 0; r < current.Runs.Count; r++)
                                {
                                    FreeRunPages(stores, current.Runs[r]);
                                }
                            }
                        }
                    }

                    if (preparedTask == null)
                    {
                        var awaitedItem = await _buckets.TakeNextBucketAsync(ct);
                        if (awaitedItem == null)
                        {
                            break;
                        }
                        try
                        {
                            preparedTask = StartPrepareBucketOnScheduler(stores, awaitedItem, allocator, ct);
                        }
                        catch
                        {
                            FreeRunPages(stores, awaitedItem.Pages);
                            throw;
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                prodErr = ex;
                throw;
            }
            finally
            {
                if (preparedTask != null)
                {
                    try
                    {
                        var leftover = await preparedTask;
                        if (leftover.DirectPages != null)
                        {
                            for (int k = 0; k < leftover.DirectPages.Count; k++)
                            {
                                leftover.DirectPages[k].Dispose();
                            }
                        }
                        if (leftover.Runs != null && stores != null)
                        {
                            for (int r = 0; r < leftover.Runs.Count; r++)
                            {
                                FreeRunPages(stores, leftover.Runs[r]);
                            }
                        }
                    }
                    catch
                    {
                    }
                }
                chunkWriter.TryComplete(prodErr);
            }
        }

        private async Task<(List<List<BEpsilonBufferPageRef>> Runs, long Canceled)> CompactPagesToRunsAsync(
            MultiJoinTreeWriter[] stores,
            List<BEpsilonBufferPageRef> inputPages,
            long itemByteSize,
            int maxRowsPerPage,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            Interlocked.Increment(ref _pass1Compactions);
            long maxDirectBytes = (long)MaxMergeRamPages * _bufferPageTargetBytes;
            int maxBatchPages = MaxMergeRamPages;
            if (itemByteSize > maxDirectBytes && inputPages.Count > 2)
            {
                long avgPageBytes = Math.Max(1, itemByteSize / inputPages.Count);
                maxBatchPages = (int)Math.Clamp(maxDirectBytes / avgPageBytes, 2, MaxMergeRamPages);
            }
            var runs = new List<List<BEpsilonBufferPageRef>>((inputPages.Count + maxBatchPages - 1) / maxBatchPages);
            long totalCanceled = 0;
            int consumed = 0;
            try
            {
                int runIdx = 0;
                while (consumed < inputPages.Count)
                {
                    ct.ThrowIfCancellationRequested();
                    int take = Math.Min(maxBatchPages, inputPages.Count - consumed);
                    var slice = inputPages.GetRange(consumed, take);
                    consumed += take;

                    var loaded = await ReadPagesAsync(stores, slice, ct);
                    byte storeIdx = (byte)(runIdx++ & 1);
                    var outRun = new List<BEpsilonBufferPageRef>(take);
                    long tWrite = Stopwatch.GetTimestamp();
                    int written;
                    long canceled;
                    try
                    {
                        using (var merger = new BEpsilonPageMerger(
                            loaded,
                            null,
                            _columnCount,
                            _keyCol0,
                            _remainingCols,
                            _keepZeroWeightTombstones,
                            allocator))
                        {
                            written = merger.WriteSortedDiskPages(stores[storeIdx], storeIdx, maxRowsPerPage, _bufferPageTargetBytes, outRun, out canceled, out _, ct);
                        }
                    }
                    catch
                    {
                        FreeRunPages(stores, outRun);
                        throw;
                    }
                    Interlocked.Add(ref BEpsilonStats.BufferPagesWritten, written);
                    Interlocked.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
                    totalCanceled += canceled;
                    if (outRun.Count > 0)
                    {
                        runs.Add(outRun);
                    }
                }

                // If an extreme bucket still has > MaxMergeRamPages runs,
                // compact groups of MaxMergeRamPages runs down so Pass 2 always stays bounded.
                while (runs.Count > MaxMergeRamPages)
                {
                    var nextRuns = new List<List<BEpsilonBufferPageRef>>((runs.Count + MaxMergeRamPages - 1) / MaxMergeRamPages);
                    int rIdx = 0;
                    int nextRunOutIdx = 0;
                    try
                    {
                        while (rIdx < runs.Count)
                        {
                            ct.ThrowIfCancellationRequested();
                            int take = Math.Min(MaxMergeRamPages, runs.Count - rIdx);
                            var group = runs.GetRange(rIdx, take);
                            rIdx += take;

                            byte storeIdx = (byte)(nextRunOutIdx++ & 1);
                            var outRun = new List<BEpsilonBufferPageRef>(take * 4);
                            long tWrite = Stopwatch.GetTimestamp();
                            try
                            {
                                using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                                    group,
                                    stores,
                                    _columnCount,
                                    _keyCol0,
                                    _remainingCols,
                                    _keepZeroWeightTombstones,
                                    allocator,
                                    ct))
                                {
                                    var (writtenCount, canceledCount) = await merger.WriteSortedDiskPagesStreamingAsync(
                                        stores[storeIdx],
                                        storeIdx,
                                        maxRowsPerPage,
                                        _bufferPageTargetBytes,
                                        outRun,
                                        ct);
                                    totalCanceled += canceledCount;
                                    Interlocked.Add(ref BEpsilonStats.BufferPagesWritten, writtenCount);
                                }
                            }
                            catch
                            {
                                FreeRunPages(stores, outRun);
                                throw;
                            }
                            Interlocked.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
                            if (outRun.Count > 0)
                            {
                                nextRuns.Add(outRun);
                            }
                        }
                        runs = nextRuns;
                    }
                    catch
                    {
                        for (int i = rIdx; i < runs.Count; i++)
                        {
                            FreeRunPages(stores, runs[i]);
                        }
                        for (int i = 0; i < nextRuns.Count; i++)
                        {
                            FreeRunPages(stores, nextRuns[i]);
                        }
                        throw;
                    }
                }

                return (runs, totalCanceled);
            }
            catch
            {
                for (int i = consumed; i < inputPages.Count; i++)
                {
                    var pr = inputPages[i];
                    stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
                }
                for (int i = 0; i < runs.Count; i++)
                {
                    FreeRunPages(stores, runs[i]);
                }
                throw;
            }
        }

        private static void FreeRunPages(MultiJoinTreeWriter[] stores, List<BEpsilonBufferPageRef> run)
        {
            for (int i = 0; i < run.Count; i++)
            {
                var pr = run[i];
                stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
            }
            run.Clear();
        }

        public void ResetForNextWatermark()
        {
            _buckets.FreeAllPages(_bufferStores);
            _buckets.ResetForNextWatermark();
            Volatile.Write(ref _totalStagedRows, 0);
        }

        public async Task ClearOnAbortAsync()
        {
            var stores = _bufferStores;
            _buckets.FreeAllPages(stores);
            Volatile.Write(ref _totalStagedRows, 0);
            if (stores != null)
            {
                for (int i = 0; i < stores.Length; i++)
                {
                    await stores[i].Tree.Clear();
                }
            }
        }

        public ValueTask DisposeAsync()
        {
            for (int i = 0; i < _liveRawBatches.Count; i++)
            {
                _liveRawBatches[i].Dispose();
            }
            _liveRawBatches.Clear();
            Volatile.Write(ref _liveRawBytes, 0);
            var stores = _bufferStores;
            _bufferStores = null;
            _buckets.FreeAllPages(stores);
            Volatile.Write(ref _totalStagedRows, 0);
            return ValueTask.CompletedTask;
        }

        private async ValueTask<MultiJoinTreeWriter[]> EnsureBufferStoresAsync(IMemoryAllocator allocator)
        {
            var existing = _bufferStores;
            if (existing != null)
            {
                return existing;
            }
            var stores = new MultiJoinTreeWriter[BufferStoreCount];
            for (int i = 0; i < BufferStoreCount; i++)
            {
                stores[i] = await MultiJoinInputState.CreateWriter(
                    _client,
                    $"{_namePrefix}_pages_{i}",
                    _keyOrder,
                    _columnCount,
                    allocator,
                    ephemeral: true,
                    pageSizeBytes: _bufferPageTargetBytes);
                await stores[i].Tree.Clear();
            }
            _bufferStores = stores;
            return stores;
        }

        private bool TryRouteMemSlicesSingleLevelFromCache(
            long nodeId,
            List<BEpsilonMemSlice> slices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
            List<long> orderedChildren,
            out long resolvedNodeId,
            out int depth,
            out int childCount,
            out long missingPageId)
        {
            if (slices.Count == 0 || _keyRouter == null)
            {
                outputSlices.Clear();
                orderedChildren.Clear();
                resolvedNodeId = nodeId;
                depth = 0;
                childCount = 0;
                missingPageId = -1;
                return true;
            }

            var inputSpans = ArrayPool<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)>.Shared.Rent(slices.Count);
            try
            {
                for (int s = 0; s < slices.Count; s++)
                {
                    var slice = slices[s];
                    var repKey = new ColumnRowReference { referenceBatch = slice.Entry.RoutingBatch, RowIndex = 0 };
                    inputSpans[s] = (repKey, slice.Entry.FoldedIdx.SlicedMemory, slice.Offset, slice.Length);
                }

                long tRoute = Stopwatch.GetTimestamp();
                bool ok = _keyRouter.TryRouteSingleLevelBatchFromCache(
                    nodeId,
                    inputSpans.AsSpan(0, slices.Count),
                    outputSlices,
                    orderedChildren,
                    out resolvedNodeId,
                    out depth,
                    out childCount,
                    out missingPageId);
                Interlocked.Add(ref BEpsilonStats.RouteTicks, Stopwatch.GetTimestamp() - tRoute);
                return ok;
            }
            finally
            {
                Array.Clear(inputSpans, 0, slices.Count);
                ArrayPool<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)>.Shared.Return(inputSpans);
            }
        }

        private async ValueTask<(long NodeId, int Depth, int ChildCount)> RouteMemSlicesSingleLevelAsync(
            long nodeId,
            List<BEpsilonMemSlice> slices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
            List<long> orderedChildren)
        {
            if (slices.Count == 0 || _keyRouter == null)
            {
                outputSlices.Clear();
                orderedChildren.Clear();
                return (nodeId, 0, 0);
            }

            var inputSpans = ArrayPool<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)>.Shared.Rent(slices.Count);
            try
            {
                for (int s = 0; s < slices.Count; s++)
                {
                    var slice = slices[s];
                    var repKey = new ColumnRowReference { referenceBatch = slice.Entry.RoutingBatch, RowIndex = 0 };
                    inputSpans[s] = (repKey, slice.Entry.FoldedIdx.SlicedMemory, slice.Offset, slice.Length);
                }

                long tRoute = Stopwatch.GetTimestamp();
                var res = await _keyRouter.RouteSingleLevelBatchAsync(
                    nodeId,
                    inputSpans.AsMemory(0, slices.Count),
                    outputSlices,
                    orderedChildren);
                Interlocked.Add(ref BEpsilonStats.RouteTicks, Stopwatch.GetTimestamp() - tRoute);
                return res;
            }
            finally
            {
                Array.Clear(inputSpans, 0, slices.Count);
                ArrayPool<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)>.Shared.Return(inputSpans);
            }
        }

        private async ValueTask<long> SpillWorkInlineAsync(
            List<BEpsilonSpillWorkItem> work,
            List<BEpsilonBufferPageRef>[] writtenPages,
            long[] canceledPerWork,
            long[] actualBytesPerWork,
            IDataValue[]?[]? minKeysPerWork,
            IDataValue[]?[]? maxKeysPerWork,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            ct.ThrowIfCancellationRequested();
            var stores = await EnsureBufferStoresAsync(allocator);
            long tWrite = Stopwatch.GetTimestamp();
            long pagesWritten = 0;
            long totalCanceled = 0;
            Volatile.Write(ref _lastSpillWorkCount, work.Count);

            void SpillSingleItem(int i, CancellationToken itemCt)
            {
                itemCt.ThrowIfCancellationRequested();
                OnSpillWorkItemForTests?.Invoke(i);
                byte storeIdx = (byte)(i & 1);
                var w = work[i];
                int maxRowsPerPage = ComputeMaxRowsPerPage(w.MemBytes, w.MemRows);
                var localPages = new List<BEpsilonBufferPageRef>(2);
                Volatile.Write(ref writtenPages[i], localPages);
                using var merger = new BEpsilonPageMerger(null, w.Slices, _columnCount, _keyCol0, _remainingCols, _keepZeroWeightTombstones, allocator);
                long canceled;
                long actualBytes;
                int itemPages;
                if (_keyBoundPrefixLength > 0)
                {
                    itemPages = merger.WriteSortedDiskPages(
                        stores[storeIdx],
                        storeIdx,
                        maxRowsPerPage,
                        _bufferPageTargetBytes,
                        localPages,
                        out canceled,
                        out actualBytes,
                        _keyBoundPrefixLength,
                        out var minKey,
                        out var maxKey,
                        itemCt);
                    minKeysPerWork![i] = minKey;
                    maxKeysPerWork![i] = maxKey;
                }
                else
                {
                    itemPages = merger.WriteSortedDiskPages(
                        stores[storeIdx],
                        storeIdx,
                        maxRowsPerPage,
                        _bufferPageTargetBytes,
                        localPages,
                        out canceled,
                        out actualBytes,
                        itemCt);
                }
                OnSpillWorkItemAfterWriteForTests?.Invoke(i);
                canceledPerWork[i] = canceled;
                actualBytesPerWork[i] = actualBytes;
                Interlocked.Add(ref pagesWritten, itemPages);
                Interlocked.Add(ref totalCanceled, canceled);
            }

            try
            {
                ct.ThrowIfCancellationRequested();
                int maxDesired = work.Count >= 4
                    ? Math.Min(work.Count, Math.Clamp(Environment.ProcessorCount, 1, 8))
                    : 1;
                int schedMax = _scheduler.MaximumConcurrencyLevel;
                if (schedMax > 0 && schedMax < maxDesired)
                {
                    maxDesired = schedMax;
                }
                var budget = _spillWorkerBudget;
                int extraAcquired = maxDesired > 1 ? budget.TryAcquire(maxDesired - 1) : 0;
                int workerCount = 1 + extraAcquired;
                Volatile.Write(ref _lastSpillWorkerCount, workerCount);
                try
                {
                    if (workerCount <= 1)
                    {
                        for (int i = 0; i < work.Count; i++)
                        {
                            SpillSingleItem(i, ct);
                        }
                    }
                    else
                    {
                        Interlocked.Increment(ref _parallelSpillCount);
                        using var spillCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                        Exception? firstNonCancelFault = null;
                        int nextIdx = -1;
                        var workers = new List<Task>(workerCount);
                        try
                        {
                            for (int wIdx = 0; wIdx < workerCount; wIdx++)
                            {
                                workers.Add(Task.Factory.StartNew(() =>
                                {
                                    try
                                    {
                                        while (!spillCts.IsCancellationRequested)
                                        {
                                            int idx = Interlocked.Increment(ref nextIdx);
                                            if (idx >= work.Count)
                                            {
                                                break;
                                            }
                                            SpillSingleItem(idx, spillCts.Token);
                                        }
                                    }
                                    catch (OperationCanceledException) when (spillCts.IsCancellationRequested && !ct.IsCancellationRequested)
                                    {
                                        // Sibling canceled after another worker faulted; let the real fault win.
                                    }
                                    catch (Exception ex)
                                    {
                                        if (ex is not OperationCanceledException || !ct.IsCancellationRequested)
                                        {
                                            Interlocked.CompareExchange(ref firstNonCancelFault, ex, null);
                                        }
                                        try { spillCts.Cancel(); } catch (ObjectDisposedException) { }
                                        try { OnParallelSpillCancelForTests?.Invoke(); } catch { }
                                        throw;
                                    }
                                }, CancellationToken.None, TaskCreationOptions.None, _scheduler));
                            }
                        }
                        catch
                        {
                            try { spillCts.Cancel(); } catch (ObjectDisposedException) { }
                            try { OnParallelSpillCancelForTests?.Invoke(); } catch { }
                            if (workers.Count > 0)
                            {
                                try { await Task.WhenAll(workers); } catch { }
                            }
                            throw;
                        }
                        try
                        {
                            await Task.WhenAll(workers);
                        }
                        catch
                        {
                            var nonCancel = Volatile.Read(ref firstNonCancelFault);
                            if (nonCancel != null)
                            {
                                ExceptionDispatchInfo.Throw(nonCancel);
                            }
                            throw;
                        }
                        ct.ThrowIfCancellationRequested();
                    }
                }
                finally
                {
                    budget.Release(extraAcquired);
                }
            }
            catch
            {
                try { OnSpillRollbackStartForTests?.Invoke(); } catch { }
                for (int i = 0; i < writtenPages.Length; i++)
                {
                    var list = Volatile.Read(ref writtenPages[i]);
                    if (list != null)
                    {
                        for (int p = 0; p < list.Count; p++)
                        {
                            stores[list[p].StoreIdx].Staging.FreeBufferPageDirect(list[p].PageId);
                            Interlocked.Increment(ref _spillRollbackFreedPages);
                        }
                        list.Clear();
                    }
                }
                throw;
            }

            Interlocked.Add(ref BEpsilonStats.BufferPagesWritten, pagesWritten);
            Interlocked.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
            return totalCanceled;
        }

        private static async Task<List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>> ReadPagesAsync(
            MultiJoinTreeWriter[] stores,
            List<BEpsilonBufferPageRef> pageRefs,
            CancellationToken ct)
        {
            long tRead = Stopwatch.GetTimestamp();
            int n = pageRefs.Count;
            var results = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(n);
            int nextToRead = 0;
            try
            {
                for (int i = 0; i < n; i++)
                {
                    ct.ThrowIfCancellationRequested();
                    var pr = pageRefs[i];
                    nextToRead = i + 1;
                    results.Add(await stores[pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId));
                }
            }
            catch
            {
                for (int i = 0; i < results.Count; i++)
                {
                    results[i].Dispose();
                }
                for (int i = nextToRead; i < n; i++)
                {
                    var pr = pageRefs[i];
                    stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
                }
                throw;
            }
            Interlocked.Add(ref BEpsilonStats.BufferPagesRead, n);
            Interlocked.Add(ref BEpsilonStats.BufferReadTicks, Stopwatch.GetTimestamp() - tRead);
            return results;
        }

        private static List<BEpsilonBucket> OrderFrontierByChildren(List<BEpsilonBucket> frontier, List<long> orderedChildren)
        {
            if (frontier.Count <= 1 || orderedChildren.Count == 0)
            {
                return frontier;
            }
            var map = new Dictionary<long, BEpsilonBucket>(frontier.Count);
            for (int i = 0; i < frontier.Count; i++)
            {
                map[frontier[i].BucketId] = frontier[i];
            }
            var sorted = new List<BEpsilonBucket>(frontier.Count);
            for (int i = 0; i < orderedChildren.Count; i++)
            {
                if (map.Remove(orderedChildren[i], out var nb))
                {
                    sorted.Add(nb);
                }
            }
            if (map.Count > 0)
            {
                foreach (var kv in map)
                {
                    sorted.Add(kv.Value);
                }
            }
            return sorted;
        }

        private void SortAndFoldBatch(
            EventBatchData batch,
            ReadOnlySpan<int> srcWeights,
            int count,
            Span<int> sorted,
            Span<int> tags,
            Span<int> foldedIdx,
            Span<int> foldedW,
            out int outCount)
        {
            var sortCols = new IColumn[_comparer.ColumnOrder.Count];
            for (int i = 0; i < sortCols.Length; i++)
            {
                sortCols[i] = batch.Columns[_comparer.ColumnOrder[i]];
            }
            for (int i = 0; i < count; i++)
            {
                sorted[i] = i;
            }
            var sortedSpan = sorted.Slice(0, count);
            var tagsSpan = tags.Slice(0, count);
            _sorter.SortDataWithTags(sortCols, ref sortedSpan, ref tagsSpan);

            int o = 0;
            int iRow = 0;
            while (iRow < count)
            {
                int tag = tagsSpan[iRow];
                int repIdx = sortedSpan[iRow];
                int firstW = srcWeights[repIdx];
                int sumW = firstW;
                bool hadNonZero = firstW != 0;
                iRow++;
                while (iRow < count && tagsSpan[iRow] == tag)
                {
                    int w = srcWeights[sortedSpan[iRow]];
                    if (w != 0)
                    {
                        hadNonZero = true;
                        sumW += w;
                    }
                    iRow++;
                }
                if (sumW != 0 || (hadNonZero && _keepZeroWeightTombstones))
                {
                    foldedIdx[o] = repIdx;
                    foldedW[o] = sumW;
                    o++;
                }
            }
            outCount = o;
        }
    }
}
