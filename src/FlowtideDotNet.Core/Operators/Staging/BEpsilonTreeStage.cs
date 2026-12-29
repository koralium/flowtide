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
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Buffers;
using System.Diagnostics;
using System.Numerics;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Tier-3 B-epsilon staging engine for bulk stateful operators:
    /// 1. Zero-copy incoming batch buffering with L1-cache permutation sorting.
    /// 2. Key-only top-down routing against the operator's main B+ tree internal nodes into split-immune sibling buckets.
    /// 3. Direct temp FileCache buffer pages (bypassing S3-FIFO).
    /// 4. Continuous left-to-right elevator-sweep drain with deadlock-proof backpressure and key-aligned chunking.
    /// </summary>
    internal sealed class BEpsilonTreeStage : IAsyncDisposable
    {
        private const int DefaultEmitChunkRows = 4096;
        private const int MinAdaptiveEmitChunkRows = 256;
        private const int MaxAdaptiveEmitChunkRows = 32768;
        private const int DefaultEmitChunkMaxBytes = 4 * 1024 * 1024;
        private const int MaxCascadeChunkBytes = 32 * 1024 * 1024;
        private const int BufferStoreCount = 2;
        private const int ContinuousChunkChannelCapacity = 2;
        internal const int MaxMergeRamPages = 32;
        internal const int ProductionMaxMergeRamPages = 4096;
        internal const long ProductionMaxDirectMergeBytes = 128L * 1024 * 1024;
        internal const int MinProductionDirectMergePageTargetBytes = 32 * 1024;
        internal const long MinEstimatedDirectPageBytes = 16L * 1024;
        internal const long PageNativeOverheadBytes = 4096;

        internal static long EstimatePageNativeBytes(long byteSize)
        {
            long raw = Math.Max(0, byteSize);
            // Account for slab header + per-column 64-byte alignment slack before allocator size-class rounding.
            long slabRequest = raw + 2048;
            long slabAlloc;
            if (slabRequest <= 512L * 1024)
            {
                // Mimalloc rounds allocations <= 512 KiB into 4 sub-bins per power-of-two bracket (step = 2^(floor(log2(n)) - 2)).
                int bit = BitOperations.Log2((ulong)Math.Max(64L, slabRequest));
                long step = 1L << Math.Max(6, bit - 2);
                slabAlloc = (slabRequest + step - 1) & ~(step - 1);
            }
            else
            {
                // Above 512 KiB mimalloc allocates OS-page/slice-aligned large blocks (conservatively 64 KiB step).
                const long largeStep = 64L * 1024;
                slabAlloc = (slabRequest + largeStep - 1) & ~(largeStep - 1);
            }
            return Math.Max(MinEstimatedDirectPageBytes, slabAlloc + PageNativeOverheadBytes);
        }
        private static readonly SpillWorkerBudget s_globalSpillWorkerBudget = new(Math.Clamp(Environment.ProcessorCount, 2, 8));

        internal int? EmitChunkMaxBytesOverrideForTests;
        internal Action? BeforeLookaheadLockForTests
        {
            get => _buckets.BeforeLookaheadLockForTests;
            set => _buckets.BeforeLookaheadLockForTests = value;
        }
        private int EffectiveEmitChunkMaxBytes => EmitChunkMaxBytesOverrideForTests ?? DefaultEmitChunkMaxBytes;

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
        private readonly int _emitChunkTargetBytes;
        private readonly int _keyBoundPrefixLength;
        private readonly int _effectiveMinMultiLevelChildren;
        private readonly TaskScheduler _scheduler;
        private readonly MergeJoinInsertComparer _comparer;
        private readonly int _keyCol0;
        private readonly int[] _remainingCols;
        private readonly BatchSorter _sorter;
        private readonly BEpsilonSiblingBuckets _buckets;
        private int _pass1Compactions;
        private long _pass1PagesWritten;
        private int _hybridPass1Compactions;
        private int _runAwareStreamingMerges;
        private int _buildRunsCalls;
        private long _internalCascades;
        private long _parallelSpillCount;
        private int _lastSpillWorkCount;
        private int _lastSpillWorkerCount;
        private long _spillRollbackFreedPages;
        private SpillWorkerBudget _spillWorkerBudget = s_globalSpillWorkerBudget;
        internal int Pass1CompactionCountForTests => Volatile.Read(ref _pass1Compactions);
        internal long Pass1PagesWrittenForTests => Volatile.Read(ref _pass1PagesWritten);
        internal int HybridPass1CompactionCountForTests => Volatile.Read(ref _hybridPass1Compactions);
        internal int RunAwareStreamingMergeCountForTests => Volatile.Read(ref _runAwareStreamingMerges);
        internal int BuildRunsCallCountForTests => Volatile.Read(ref _buildRunsCalls);
        internal long InternalCascadesForTests => Volatile.Read(ref _internalCascades);

        internal int MaxCascadeChunkRowsForTests => Volatile.Read(ref _maxCascadeChunkRowsForTests);

        private int _maxCascadeChunkRowsForTests;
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
        private BEpsilonUpperLevelLock? _cascadeUpperLock;
        private IBPlusTreeUpperLevelGuardHost? _cascadeUpperHost;
        private bool _multiLevelOverrideForTests;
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
            long maxGroupFlushBytes = 0,
            int emitChunkTargetBytes = 0)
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
            _emitChunkTargetBytes = Math.Max(0, emitChunkTargetBytes);
            _keyBoundPrefixLength = Math.Max(0, keyBoundPrefixLength);
            _effectiveMinMultiLevelChildren =
                _rootFlushBytes >= 4L * 1024 * 1024 && _bufferPageTargetBytes >= MinProductionDirectMergePageTargetBytes
                    ? (int)Math.Clamp(_rootFlushBytes / (180L * 1024), MinRootChildrenForMultiLevelBuffering, 512)
                    : MinRootChildrenForMultiLevelBuffering;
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
            long effectiveMaxGroupFlush = _rootFlushBytes >= 4L * 1024 * 1024
                ? (maxGroupFlushBytes > 0 ? Math.Max(effectiveL1, maxGroupFlushBytes) : Math.Max(effectiveL1, 12L * 1024 * 1024))
                : Math.Min(effectiveL1 * 3, maxGroupFlushBytes > 0 ? Math.Max(effectiveL1, maxGroupFlushBytes) : effectiveL1 * 3);
            long internalFlushBytes = Math.Max(Math.Max(_rootFlushBytes, effectiveMaxGroupFlush), effectiveL1 >= 4L * 1024 * 1024 ? 32L * 1024 * 1024 : effectiveL1 * 8);
            var mergeBudgetClient = client as IStreamMergeMemoryBudget;
            _buckets = new BEpsilonSiblingBuckets(
                effectiveL1,
                globalMaxBufferedBytes,
                _bufferPageTargetBytes,
                trackKeyBounds: _keyBoundPrefixLength > 0,
                maxGroupFlushBytes: effectiveMaxGroupFlush,
                internalFlushBytes: internalFlushBytes,
                mergeBudgetProvider: mergeBudgetClient != null ? () => mergeBudgetClient.MergeMemoryBudgetBytes : null);
        }

        public long TotalStagedRows => Volatile.Read(ref _totalStagedRows);
        public long LiveRawBytes => Volatile.Read(ref _liveRawBytes);
        public long TotalBufferedBytes => _buckets.TotalBufferedBytes;
        public long InFlightBytes => _buckets.InFlightBytes;
        public long TotalTrackedBytes => Volatile.Read(ref _liveRawBytes) + _buckets.TotalBufferedBytes + _buckets.InFlightBytes;
        public long EffectiveMaxBufferedBytes => _buckets.EffectiveMaxBufferedBytes;
        public int BucketCount => _buckets.BucketCount;
        public bool IsDrainingToWatermark => _buckets.IsDrainingToWatermark;
        public bool IsOuterProducerParkedIdle => _buckets.IsOuterProducerParkedIdle;
        internal BEpsilonSiblingBuckets BucketsForTests => _buckets;
        public bool IsHalfFull => TotalTrackedBytes >= EffectiveMaxBufferedBytes / 2;
        public bool ShouldFlushRoot => Volatile.Read(ref _liveRawBytes) >= _rootFlushBytes;
        public bool IsBufferBackpressured => _buckets.IsBackpressured(Volatile.Read(ref _liveRawBytes));
        public bool HasDrainableWork => _buckets.HasDrainableWork;
        public bool HasData => _liveRawBatches.Count > 0 || _buckets.HasBufferedData;
        public bool HasLiveRawBatches => _liveRawBatches.Count > 0;

        public bool HasBufferedData => _buckets.HasBufferedData;
        internal BEpsilonTelemetrySnapshot GetTelemetrySnapshot() => _buckets.GetTelemetrySnapshot();
        private const int MinRootChildrenForMultiLevelBuffering = 32;
        internal int EffectiveMinMultiLevelChildren => _effectiveMinMultiLevelChildren;

        public bool HasKeyRouter => _keyRouter != null;
        internal IBPlusTreeKeyRouter<ColumnRowReference>? KeyRouter => _keyRouter;
        public bool IsMultiLevelBufferingActive =>
            _multiLevelOverrideForTests ||
            (_cascadeUpperLock != null && _cascadeUpperHost != null && ReferenceEquals(_keyRouter, _cascadeUpperHost));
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
                BEpsilonStats.Increment(ref BEpsilonStats.RootFlushes);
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
            var missingPageIds = new List<long>(4);
            bool routed = TryRoutePlanFromCache(ref plan, ct, missingPageIds, allowFrontierFallback: false);
            missingPageId = missingPageIds.Count > 0 ? missingPageIds[0] : -1;
            return routed;
        }

        /// <summary>
        /// Synchronously routes a detached plan using only cached internal nodes, collecting all cold frontier node IDs or stopping at the deepest resident internal frontier when <paramref name="allowFrontierFallback"/> is true.
        /// </summary>
        public bool TryRoutePlanFromCache(
            ref RootFlushPlan plan,
            CancellationToken ct,
            List<long> missingPageIds,
            bool allowFrontierFallback = false)
        {
            missingPageIds.Clear();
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
                if (!TryRouteMemSlicesSingleLevelFromCache(-1, rootSlices, outSlices, orderedChildren, out long rootId, out int routedDepth, out int rootChildCount, out long rootMissingId))
                {
                    if (rootMissingId >= 0)
                    {
                        missingPageIds.Add(rootMissingId);
                    }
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
                    _buckets.AttachRoutedToL1Buckets(rootSlices, outSlices, orderedChildren, parentId: rootId, groupSize: gs, newOrderedGroupIds, isRightmostParent: true);
                }
                else if (IsMultiLevelBufferingActive &&
                         (_multiLevelOverrideForTests ||
                          rootChildCount >= EffectiveMinMultiLevelChildren ||
                          _buckets.ShouldBufferAtInternalLevel(routedDepth - 1)))
                {
                    int currentHeight = routedDepth - 1;
                    var frontier = new List<BEpsilonBucket>();
                    var frontierSet = new HashSet<long>();
                    _buckets.AttachRoutedInternalSlices(rootSlices, outSlices, parentId: rootId, childHeight: currentHeight, frontier, frontierSet);
                }
                else
                {
                    int currentHeight = routedDepth - 1;
                    var frontier = new List<BEpsilonBucket>();
                    var frontierSet = new HashSet<long>();
                    var levelOrder = new List<long>(orderedChildren);
                    Dictionary<long, (long ContainerId, long InheritedRightBoundary, bool IsLastInContainer)>? levelParentMeta = null;
                    long rightmostNodeAtLevel = levelOrder.Count > 0 ? levelOrder[levelOrder.Count - 1] : -1;

                    _buckets.AttachRoutedInternalSlices(rootSlices, outSlices, parentId: -1, childHeight: currentHeight, frontier, frontierSet);
                    frontier = OrderByChildren(frontier, levelOrder, static nb => nb.BucketId);

                    while (currentHeight > 1 && frontier.Count > 0)
                    {
                        if (IsMultiLevelBufferingActive &&
                            (frontier.Count >= EffectiveMinMultiLevelChildren ||
                             (currentHeight < routedDepth - 1 && _buckets.ShouldBufferAtInternalLevel(currentHeight))))
                        {
                            break;
                        }
                        ct.ThrowIfCancellationRequested();

                        // Pre-scan all cold frontier nodes before detaching so one warm round covers the entire level.
                        missingPageIds.Clear();
                        HashSet<long>? missingSet = null;
                        for (int i = 0; i < frontier.Count; i++)
                        {
                            var nb = frontier[i];
                            if (nb.MemSlices.Count == 0 || _buckets.HasPagesOrPendingSpill(nb))
                            {
                                continue;
                            }
                            if (!_keyRouter.IsRoutingNodeCached(nb.BucketId))
                            {
                                if ((missingSet ??= new HashSet<long>()).Add(nb.BucketId))
                                {
                                    missingPageIds.Add(nb.BucketId);
                                }
                            }
                        }
                        if (missingPageIds.Count > 0)
                        {
                            if (allowFrontierFallback && IsMultiLevelBufferingActive)
                            {
                                // Keep the already-routed internal buckets at currentHeight >= 2 for cascade drain.
                                missingPageIds.Clear();
                                break;
                            }
                            _buckets.DiscardUnspilledMemSlices();
                            plan.DirectFallbackSlices = null;
                            plan.DirectFallbackBytes = 0;
                            plan.DirectFallbackRows = 0;
                            return false;
                        }

                        int nextHeight = currentHeight - 1;
                        var nextFrontier = new List<BEpsilonBucket>();
                        var nextFrontierSet = new HashSet<long>();
                        var nextLevelOrder = nextHeight > 1 ? new List<long>(256) : null;
                        var nextLevelParentMeta = nextHeight > 1
                            ? new Dictionary<long, (long ContainerId, long InheritedRightBoundary, bool IsLastInContainer)>(Math.Max(16, frontier.Count * 8))
                            : null;
                        long nextRightmostNodeAtLevel = -1;
                        int levelCursor = 0;
                        int prevLevelIdx = -2;
                        long prevRightmostBucketId = 0;

                        for (int i = 0; i < frontier.Count; i++)
                        {
                            var nb = frontier[i];
                            int curLevelIdx = FindNextLevelOrderIndex(levelOrder, ref levelCursor, nb.BucketId);
                            if (nb.MemSlices.Count == 0)
                            {
                                prevLevelIdx = -2;
                                prevRightmostBucketId = 0;
                                continue;
                            }
                            if (_buckets.HasPagesOrPendingSpill(nb))
                            {
                                var fallbackSlices = _buckets.DetachInternalSlicesToFallback(nb, out long fbBytes, out long fbRows);
                                if (fallbackSlices.Count > 0)
                                {
                                    (plan.DirectFallbackSlices ??= new List<BEpsilonMemSlice>(fallbackSlices.Count)).AddRange(fallbackSlices);
                                    plan.DirectFallbackBytes += fbBytes;
                                    plan.DirectFallbackRows += fbRows;
                                }
                                prevLevelIdx = -2;
                                prevRightmostBucketId = 0;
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
                                out long nodeMissingId))
                            {
                                if (allowFrontierFallback && IsMultiLevelBufferingActive)
                                {
                                    // Node was evicted concurrently after pre-scan; leave nb buffered at currentHeight >= 2.
                                    prevLevelIdx = -2;
                                    prevRightmostBucketId = 0;
                                    continue;
                                }
                                missingPageIds.Clear();
                                missingSet = null;
                                if (nodeMissingId >= 0)
                                {
                                    (missingSet ??= new HashSet<long>()).Add(nodeMissingId);
                                    missingPageIds.Add(nodeMissingId);
                                }
                                for (int j = i + 1; j < frontier.Count; j++)
                                {
                                    var rem = frontier[j];
                                    if (rem.MemSlices.Count == 0 || _buckets.HasPagesOrPendingSpill(rem))
                                    {
                                        continue;
                                    }
                                    if (!_keyRouter.IsRoutingNodeCached(rem.BucketId) &&
                                        (missingSet ??= new HashSet<long>()).Add(rem.BucketId))
                                    {
                                        missingPageIds.Add(rem.BucketId);
                                    }
                                }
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
                                prevLevelIdx = -2;
                                prevRightmostBucketId = 0;
                                continue;
                            }

                            bool isRightmostNode = rightmostNodeAtLevel >= 0 && nb.BucketId == rightmostNodeAtLevel;
                            long nbContainerId = levelParentMeta == null ? rootId : BEpsilonSiblingBuckets.RightSentinelNone;
                            long nbInheritedRightBoundary = BEpsilonSiblingBuckets.RightSentinelNone;
                            bool nbIsLastInContainer = false;
                            if (levelParentMeta != null && levelParentMeta.TryGetValue(nb.BucketId, out var pm))
                            {
                                nbContainerId = pm.ContainerId;
                                nbInheritedRightBoundary = pm.InheritedRightBoundary;
                                nbIsLastInContainer = pm.IsLastInContainer;
                            }
                            long immediateRight = !nbIsLastInContainer &&
                                                  curLevelIdx >= 0 &&
                                                  curLevelIdx + 1 < levelOrder.Count &&
                                                  levelOrder[curLevelIdx + 1] != LevelOrderGapMarker
                                ? levelOrder[curLevelIdx + 1]
                                : BEpsilonSiblingBuckets.RightSentinelNone;
                            long effectiveRightBoundary = immediateRight >= 0 ? immediateRight : nbInheritedRightBoundary;
                            long adjacentPrevBucket = nextHeight == 1 && curLevelIdx >= 0 && prevLevelIdx >= 0 && curLevelIdx == prevLevelIdx + 1
                                ? prevRightmostBucketId
                                : 0;
                            int nextFrontierStart = nextFrontier.Count;

                            _buckets.DetachInternalAndRouteChildren(
                                nb,
                                outSlices,
                                orderedChildren,
                                resolvedId,
                                nextHeight,
                                nextFrontier,
                                nextFrontierSet,
                                nextHeight == 1 ? newOrderedGroupIds : null,
                                isRightmostParent: nextHeight == 1 && isRightmostNode,
                                prevAdjacentRightmostBucketId: adjacentPrevBucket,
                                out long curRightmostBucketId,
                                rightBoundaryNodeId: nextHeight == 1 ? effectiveRightBoundary : BEpsilonSiblingBuckets.RightSentinelNone,
                                parentLevelOrder: nextHeight == 1 ? levelOrder : null,
                                parentLevelOrderIndex: nextHeight == 1 ? curLevelIdx : -1,
                                inheritedRightBoundaryNodeId: nextHeight == 1 ? nbInheritedRightBoundary : BEpsilonSiblingBuckets.RightSentinelNone,
                                parentContainerId: nextHeight == 1 ? nbContainerId : BEpsilonSiblingBuckets.RightSentinelNone);

                            if (nextHeight == 1)
                            {
                                prevLevelIdx = curLevelIdx;
                                prevRightmostBucketId = curRightmostBucketId;
                            }
                            else if (orderedChildren.Count > 0)
                            {
                                AppendLevelOrderChildren(
                                    nextLevelOrder!,
                                    orderedChildren,
                                    hasGapBefore: curLevelIdx < 0 || prevLevelIdx < 0 || curLevelIdx != prevLevelIdx + 1);
                                long lastOrderedChild = orderedChildren[orderedChildren.Count - 1];
                                for (int k = nextFrontierStart; k < nextFrontier.Count; k++)
                                {
                                    long childId = nextFrontier[k].BucketId;
                                    nextLevelParentMeta![childId] = (resolvedId, effectiveRightBoundary, childId == lastOrderedChild);
                                }
                                prevLevelIdx = curLevelIdx;
                                if (isRightmostNode)
                                {
                                    nextRightmostNodeAtLevel = orderedChildren[orderedChildren.Count - 1];
                                }
                            }
                            else
                            {
                                prevLevelIdx = -2;
                            }
                        }

                        if (nextHeight > 1 && nextLevelOrder != null)
                        {
                            nextFrontier = OrderByChildren(nextFrontier, nextLevelOrder, static nb => nb.BucketId);
                            levelOrder = nextLevelOrder;
                            levelParentMeta = nextLevelParentMeta;
                            rightmostNodeAtLevel = nextRightmostNodeAtLevel;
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
        /// Warms a batch of cold internal routing nodes into the cache outside any tree lock.
        /// </summary>
        public async ValueTask WarmKeyRouterNodesAsync(List<long> pageIds, CancellationToken cancellationToken = default)
        {
            if (_keyRouter == null || pageIds.Count == 0)
            {
                return;
            }
            cancellationToken.ThrowIfCancellationRequested();
            if (pageIds.Count == 1)
            {
                await _keyRouter.WarmRoutingNodeAsync(pageIds[0]).ConfigureAwait(false);
                return;
            }
            var rented = ArrayPool<long>.Shared.Rent(pageIds.Count);
            try
            {
                pageIds.CopyTo(rented, 0);
                await _keyRouter.WarmRoutingNodesAsync(rented.AsMemory(0, pageIds.Count), cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                ArrayPool<long>.Shared.Return(rented);
            }
        }

        /// <summary>
        /// Returns true and records <paramref name="missingPageIds"/> in <paramref name="previouslyWarmed"/> when every ID is valid and unseen, stopping thrashing on repeated evictions.
        /// </summary>
        internal static bool RecordWarmBatchIfProgress(List<long> missingPageIds, ref HashSet<long>? previouslyWarmed)
        {
            if (missingPageIds.Count == 0)
            {
                return false;
            }
            if (previouslyWarmed != null)
            {
                for (int i = 0; i < missingPageIds.Count; i++)
                {
                    long id = missingPageIds[i];
                    if (id < 0 || previouslyWarmed.Contains(id))
                    {
                        return false;
                    }
                }
            }
            else
            {
                for (int i = 0; i < missingPageIds.Count; i++)
                {
                    if (missingPageIds[i] < 0)
                    {
                        return false;
                    }
                }
                previouslyWarmed = new HashSet<long>(missingPageIds.Count);
            }
            for (int i = 0; i < missingPageIds.Count; i++)
            {
                previouslyWarmed.Add(missingPageIds[i]);
            }
            return true;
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
                    _buckets.AttachRoutedToL1Buckets(rootSlices, outSlices, orderedChildren, parentId: rootId, groupSize: gs, newOrderedGroupIds, isRightmostParent: true);
                }
                else if (IsMultiLevelBufferingActive &&
                         (_multiLevelOverrideForTests ||
                          rootChildCount >= EffectiveMinMultiLevelChildren ||
                          _buckets.ShouldBufferAtInternalLevel(routedDepth - 1)))
                {
                    // Buffer at height (routedDepth - 1) on disk when root fanout or L1 saturation requires multi-level staging.
                    int currentHeight = routedDepth - 1;
                    var frontier = new List<BEpsilonBucket>();
                    var frontierSet = new HashSet<long>();
                    _buckets.AttachRoutedInternalSlices(rootSlices, outSlices, parentId: rootId, childHeight: currentHeight, frontier, frontierSet);
                }
                else
                {
                    int currentHeight = routedDepth - 1;
                    var frontier = new List<BEpsilonBucket>();
                    var frontierSet = new HashSet<long>();
                    var levelOrder = new List<long>(orderedChildren);
                    Dictionary<long, (long ContainerId, long InheritedRightBoundary, bool IsLastInContainer)>? levelParentMeta = null;
                    long rightmostNodeAtLevel = levelOrder.Count > 0 ? levelOrder[levelOrder.Count - 1] : -1;

                    _buckets.AttachRoutedInternalSlices(rootSlices, outSlices, parentId: -1, childHeight: currentHeight, frontier, frontierSet);
                    frontier = OrderByChildren(frontier, levelOrder, static nb => nb.BucketId);

                    while (currentHeight > 1 && frontier.Count > 0)
                    {
                        if (IsMultiLevelBufferingActive &&
                            (frontier.Count >= EffectiveMinMultiLevelChildren ||
                             (currentHeight < routedDepth - 1 && _buckets.ShouldBufferAtInternalLevel(currentHeight))))
                        {
                            // Stop descending at currentHeight >= 2 once fanout or live internal buckets require multi-level buffering.
                            break;
                        }
                        ct.ThrowIfCancellationRequested();
                        int nextHeight = currentHeight - 1;
                        var nextFrontier = new List<BEpsilonBucket>();
                        var nextFrontierSet = new HashSet<long>();
                        var nextLevelOrder = nextHeight > 1 ? new List<long>(256) : null;
                        var nextLevelParentMeta = nextHeight > 1
                            ? new Dictionary<long, (long ContainerId, long InheritedRightBoundary, bool IsLastInContainer)>(Math.Max(16, frontier.Count * 8))
                            : null;
                        long nextRightmostNodeAtLevel = -1;
                        int levelCursor = 0;
                        int prevLevelIdx = -2;
                        long prevRightmostBucketId = 0;

                        for (int i = 0; i < frontier.Count; i++)
                        {
                            var nb = frontier[i];
                            int curLevelIdx = FindNextLevelOrderIndex(levelOrder, ref levelCursor, nb.BucketId);
                            if (nb.MemSlices.Count == 0)
                            {
                                prevLevelIdx = -2;
                                prevRightmostBucketId = 0;
                                continue;
                            }
                            if (_buckets.HasPagesOrPendingSpill(nb))
                            {
                                var fallbackSlices = _buckets.DetachInternalSlicesToFallback(nb, out long fbBytes, out long fbRows);
                                if (fallbackSlices.Count > 0)
                                {
                                    (plan.DirectFallbackSlices ??= new List<BEpsilonMemSlice>(fallbackSlices.Count)).AddRange(fallbackSlices);
                                    plan.DirectFallbackBytes += fbBytes;
                                    plan.DirectFallbackRows += fbRows;
                                }
                                prevLevelIdx = -2;
                                prevRightmostBucketId = 0;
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
                                prevLevelIdx = -2;
                                prevRightmostBucketId = 0;
                                continue;
                            }

                            bool isRightmostNode = rightmostNodeAtLevel >= 0 && nb.BucketId == rightmostNodeAtLevel;
                            long nbContainerId = levelParentMeta == null ? rootId : BEpsilonSiblingBuckets.RightSentinelNone;
                            long nbInheritedRightBoundary = BEpsilonSiblingBuckets.RightSentinelNone;
                            bool nbIsLastInContainer = false;
                            if (levelParentMeta != null && levelParentMeta.TryGetValue(nb.BucketId, out var pm))
                            {
                                nbContainerId = pm.ContainerId;
                                nbInheritedRightBoundary = pm.InheritedRightBoundary;
                                nbIsLastInContainer = pm.IsLastInContainer;
                            }
                            long immediateRight = !nbIsLastInContainer &&
                                                  curLevelIdx >= 0 &&
                                                  curLevelIdx + 1 < levelOrder.Count &&
                                                  levelOrder[curLevelIdx + 1] != LevelOrderGapMarker
                                ? levelOrder[curLevelIdx + 1]
                                : BEpsilonSiblingBuckets.RightSentinelNone;
                            long effectiveRightBoundary = immediateRight >= 0 ? immediateRight : nbInheritedRightBoundary;
                            long adjacentPrevBucket = nextHeight == 1 && curLevelIdx >= 0 && prevLevelIdx >= 0 && curLevelIdx == prevLevelIdx + 1
                                ? prevRightmostBucketId
                                : 0;
                            int nextFrontierStart = nextFrontier.Count;

                            _buckets.DetachInternalAndRouteChildren(
                                nb,
                                outSlices,
                                orderedChildren,
                                resolvedId,
                                nextHeight,
                                nextFrontier,
                                nextFrontierSet,
                                nextHeight == 1 ? newOrderedGroupIds : null,
                                isRightmostParent: nextHeight == 1 && isRightmostNode,
                                prevAdjacentRightmostBucketId: adjacentPrevBucket,
                                out long curRightmostBucketId,
                                rightBoundaryNodeId: nextHeight == 1 ? effectiveRightBoundary : BEpsilonSiblingBuckets.RightSentinelNone,
                                parentLevelOrder: nextHeight == 1 ? levelOrder : null,
                                parentLevelOrderIndex: nextHeight == 1 ? curLevelIdx : -1,
                                inheritedRightBoundaryNodeId: nextHeight == 1 ? nbInheritedRightBoundary : BEpsilonSiblingBuckets.RightSentinelNone,
                                parentContainerId: nextHeight == 1 ? nbContainerId : BEpsilonSiblingBuckets.RightSentinelNone);

                            if (nextHeight == 1)
                            {
                                prevLevelIdx = curLevelIdx;
                                prevRightmostBucketId = curRightmostBucketId;
                            }
                            else if (orderedChildren.Count > 0)
                            {
                                AppendLevelOrderChildren(
                                    nextLevelOrder!,
                                    orderedChildren,
                                    hasGapBefore: curLevelIdx < 0 || prevLevelIdx < 0 || curLevelIdx != prevLevelIdx + 1);
                                long lastOrderedChild = orderedChildren[orderedChildren.Count - 1];
                                for (int k = nextFrontierStart; k < nextFrontier.Count; k++)
                                {
                                    long childId = nextFrontier[k].BucketId;
                                    nextLevelParentMeta![childId] = (resolvedId, effectiveRightBoundary, childId == lastOrderedChild);
                                }
                                prevLevelIdx = curLevelIdx;
                                if (isRightmostNode)
                                {
                                    nextRightmostNodeAtLevel = orderedChildren[orderedChildren.Count - 1];
                                }
                            }
                            else
                            {
                                prevLevelIdx = -2;
                            }
                        }

                        if (nextHeight > 1 && nextLevelOrder != null)
                        {
                            nextFrontier = OrderByChildren(nextFrontier, nextLevelOrder, static nb => nb.BucketId);
                            levelOrder = nextLevelOrder;
                            levelParentMeta = nextLevelParentMeta;
                            rightmostNodeAtLevel = nextRightmostNodeAtLevel;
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
                    BEpsilonStats.Increment(ref BEpsilonStats.DirectLeafFlushes);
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
                        BEpsilonStats.Add(ref BEpsilonStats.BufferPagesWritten, written);
                        BEpsilonStats.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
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
                        BEpsilonStats.Add(ref BEpsilonStats.BufferPagesWritten, written);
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

        internal void SetUpperLevelCascadeGuard(
            BEpsilonUpperLevelLock? upperLock,
            IBPlusTreeUpperLevelGuardHost? upperHost)
        {
            _cascadeUpperLock = upperLock;
            _cascadeUpperHost = upperHost;
        }

        internal void SetMultiLevelBufferingForTests(bool enabled)
        {
            _multiLevelOverrideForTests = enabled;
        }

        public Task WaitForBufferSpaceAsync(CancellationToken ct) => _buckets.WaitForBufferSpaceAsync(_liveRawBytes, ct);

        public void ReleasePartialInFlightBytes(long bytes)
        {
            _buckets.ReleasePartialInFlightBytes(bytes);
        }

        public void ReleaseInFlightBytes(long bytes, BEpsilonWorkItem? completedItem = null)
        {
            _buckets.ReleaseInFlightBytes(bytes, completedItem);
            if (bytes > 0)
            {
                _buckets.RecordDrainedLeafBytes(bytes);
            }
        }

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
                BEpsilonStats.Add(ref BEpsilonStats.SortTicks, Stopwatch.GetTimestamp() - tSort);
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
                    col.AppendGatheredFromBatches(srcBatches, c, batchIds, foldedIndices, exactCapacity: true);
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

        internal int ComputeEffectiveEmitChunkRows(long byteSize, long rowCount)
        {
            if (_emitChunkTargetBytes <= 0 || rowCount <= 0 || byteSize <= 0)
            {
                return _emitChunkRows;
            }
            long avgRowBytes = Math.Max(8, byteSize / rowCount);
            int minRows = Math.Min(_emitChunkRows, MinAdaptiveEmitChunkRows);
            long raw = Math.Clamp(_emitChunkTargetBytes / avgRowBytes, minRows, MaxAdaptiveEmitChunkRows);
            // Round down to a power of two so BPlusTreeBulkInserter scratch arrays avoid stepped LOH reallocations.
            int pow2 = 1 << BitOperations.Log2((uint)raw);
            return Math.Max(minRows, pow2);
        }

        private int ComputeEffectiveEmitChunkRows(BEpsilonWorkItem? item)
            => item == null ? _emitChunkRows : ComputeEffectiveEmitChunkRows(item.ByteSize, item.RowCount);

        private int ComputeMaxRowsPerPage(long totalBytes, long totalRows)
        {
            long avgRowBytes = Math.Max(16, totalRows > 0 ? totalBytes / totalRows : 64);
            // Give the row cap +25% headroom so PageByteTracker enforces _bufferPageTargetBytes without premature cutoffs.
            return (int)Math.Clamp(((long)_bufferPageTargetBytes + _bufferPageTargetBytes / 4) / avgRowBytes, 1, 65536);
        }

        private readonly struct PreparedBucket
        {
            public readonly List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>? DirectPages;
            public readonly List<List<BEpsilonBufferPageRef>>? Runs;
            public readonly long Pass1Canceled;
            public readonly long ReleaseBytes;
            public readonly BEpsilonWorkItem WorkItem;
            public readonly long LeasedMergeBytes;
            public readonly long MaxPrefetchBytes;

            public PreparedBucket(
                List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>? directPages,
                List<List<BEpsilonBufferPageRef>>? runs,
                long pass1Canceled,
                long releaseBytes,
                BEpsilonWorkItem workItem,
                long leasedMergeBytes = 0,
                long maxPrefetchBytes = -1)
            {
                DirectPages = directPages;
                Runs = runs;
                Pass1Canceled = pass1Canceled;
                ReleaseBytes = releaseBytes;
                WorkItem = workItem;
                LeasedMergeBytes = leasedMergeBytes;
                MaxPrefetchBytes = maxPrefetchBytes;
            }
        }

        private void ReleaseMergeMemoryLease(long leasedBytes)
        {
            if (leasedBytes > 0 && _client is IStreamMergeMemoryBudget mergeBudget)
            {
                mergeBudget.ReleaseMergeMemory(leasedBytes);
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

        private static long ComputeHybridBudgetCeiling(long budgetLimit, long baseDirectBytes)
            => budgetLimit > baseDirectBytes * 2 ? (budgetLimit - 1) / 2 : budgetLimit;

        private bool TryBuildLookaheadFilter(long currentLeasedBytes, out BEpsilonLookaheadFilter filter)
        {
            if (_buckets.IsDrainingToWatermark)
            {
                filter = default;
                return false;
            }
            if (_client is not IStreamMergeMemoryBudget mergeBudget)
            {
                filter = new BEpsilonLookaheadFilter(rejectInternalCascades: true);
                return true;
            }
            long budgetLimit = mergeBudget.MergeMemoryBudgetBytes;
            if (budgetLimit <= 0)
            {
                filter = new BEpsilonLookaheadFilter(rejectInternalCascades: true);
                return true;
            }
            long inUseNow = mergeBudget.MergeMemoryInUseBytes;
            if (inUseNow >= budgetLimit - inUseNow)
            {
                filter = default;
                return false;
            }
            if (currentLeasedBytes <= 0 || _bufferPageTargetBytes < MinProductionDirectMergePageTargetBytes)
            {
                filter = new BEpsilonLookaheadFilter(rejectInternalCascades: true);
                return true;
            }
            long baseDirectBytes = (long)MaxMergeRamPages * _bufferPageTargetBytes;
            long availableNow = Math.Max(0, budgetLimit - inUseNow);
            long availableAfterCurrent = Math.Min(budgetLimit, Math.Max(0, budgetLimit - Math.Max(0, inUseNow - currentLeasedBytes)));
            long hybridCeiling = ComputeHybridBudgetCeiling(budgetLimit, baseDirectBytes);
            long hybridAvailNow = Math.Max(0, hybridCeiling - inUseNow);
            long hybridAvailAfterCurrent = Math.Min(hybridCeiling, Math.Max(0, hybridCeiling - Math.Max(0, inUseNow - currentLeasedBytes)));
            filter = new BEpsilonLookaheadFilter(
                rejectInternalCascades: true,
                checkMergeBudget: true,
                baseDirectBytes: baseDirectBytes,
                minEstimatedDirectPageBytes: MinEstimatedDirectPageBytes,
                maxDirectMergePages: ProductionMaxMergeRamPages,
                maxDirectMergeBytes: ProductionMaxDirectMergeBytes,
                minHybridPages: MaxMergeRamPages + 2,
                availableNowBytes: availableNow,
                availableAfterCurrentBytes: availableAfterCurrent,
                hybridAvailableNowBytes: hybridAvailNow,
                hybridAvailableAfterCurrentBytes: hybridAvailAfterCurrent);
            return true;
        }

        private Task<PreparedBucket> StartLookaheadPrepareOrCleanup(
            MultiJoinTreeWriter[] stores,
            BEpsilonWorkItem nextImmediate,
            IMemoryAllocator allocator,
            CancellationToken ct,
            out BEpsilonWorkItem? preparedItem)
        {
            Debug.Assert(nextImmediate.HeightAboveLeaves < 2);
            try
            {
                preparedItem = nextImmediate;
                return StartPrepareBucketOnScheduler(stores, nextImmediate, allocator, ct);
            }
            catch
            {
                preparedItem = null;
                try
                {
                    FreeRunPages(stores, nextImmediate.Pages);
                }
                finally
                {
                    _buckets.ReleaseInFlightBytes(nextImmediate.ByteSize, nextImmediate);
                }
                throw;
            }
        }

        private static long ComputeStreamingRamBytes(
            long runMaxSum,
            int multiPageRuns,
            long continuationPages,
            long totalContinuationBytes)
        {
            if (multiPageRuns == 0)
            {
                return 0;
            }
            long maxLookahead = multiPageRuns > 8
                ? Math.Min(BEpsilonPageMerger.WavePrefetchMaxBufferedPages, multiPageRuns)
                : (long)multiPageRuns * Math.Clamp(BEpsilonPageMerger.MaxBatchLookaheadPagesTotal / multiPageRuns, 2, 8);
            long wavePrefetchPages = Math.Min(continuationPages, maxLookahead);
            long avgContBytes = continuationPages > 0
                ? EstimatePageNativeBytes((totalContinuationBytes + continuationPages - 1) / continuationPages)
                : MinEstimatedDirectPageBytes;
            return runMaxSum + wavePrefetchPages * avgContBytes;
        }

        private static List<List<BEpsilonBufferPageRef>>? ScanRunsFromPages(
            List<BEpsilonBufferPageRef> pages,
            bool buildRuns,
            int knownRunCount,
            out int runCount,
            out int multiPageRuns,
            out long runMaxSum,
            out long streamingRamBytes,
            out long[]? runMaxPageBytes,
            out long[]? runTotalBytes)
        {
            int n = pages.Count;
            if (n == 0)
            {
                runCount = 0;
                multiPageRuns = 0;
                runMaxSum = 0;
                streamingRamBytes = 0;
                runMaxPageBytes = buildRuns ? Array.Empty<long>() : null;
                runTotalBytes = buildRuns ? Array.Empty<long>() : null;
                return buildRuns ? new List<List<BEpsilonBufferPageRef>>(0) : null;
            }

            List<List<BEpsilonBufferPageRef>>? runs = null;
            runMaxPageBytes = null;
            runTotalBytes = null;
            if (buildRuns)
            {
                int cap = knownRunCount;
                if (cap < 0)
                {
                    cap = 0;
                    for (int i = 0; i < n; i++)
                    {
                        if (i == 0 || !pages[i].ContinuesPreviousRun)
                        {
                            cap++;
                        }
                    }
                }
                runs = new List<List<BEpsilonBufferPageRef>>(cap);
                runMaxPageBytes = new long[cap];
                runTotalBytes = new long[cap];
            }

            int rCount = 0;
            int mpRuns = 0;
            int curRunLen = 0;
            long curRunMax = 0;
            long maxSum = 0;
            long continuationPages = 0;
            long totalContinuationBytes = 0;
            List<BEpsilonBufferPageRef>? curRun = null;

            for (int i = 0; i < n; i++)
            {
                var pr = pages[i];
                long pb = Math.Max(0, pr.ByteSize);
                if (i == 0 || !pr.ContinuesPreviousRun)
                {
                    if (curRunLen > 0)
                    {
                        maxSum += EstimatePageNativeBytes(curRunMax);
                        if (curRunLen > 1)
                        {
                            mpRuns++;
                        }
                    }
                    int rIdx = rCount++;
                    curRunLen = 1;
                    curRunMax = pb;
                    if (buildRuns)
                    {
                        curRun = new List<BEpsilonBufferPageRef>(4) { pr };
                        runs!.Add(curRun);
                        runMaxPageBytes![rIdx] = pb;
                        runTotalBytes![rIdx] = pb;
                    }
                }
                else
                {
                    curRunLen++;
                    if (pb > curRunMax)
                    {
                        curRunMax = pb;
                    }
                    if (buildRuns)
                    {
                        int rIdx = rCount - 1;
                        curRun!.Add(pr);
                        runMaxPageBytes![rIdx] = curRunMax;
                        runTotalBytes![rIdx] += pb;
                    }
                    continuationPages++;
                    totalContinuationBytes += pb;
                }
            }
            if (curRunLen > 0)
            {
                maxSum += EstimatePageNativeBytes(curRunMax);
                if (curRunLen > 1)
                {
                    mpRuns++;
                }
            }

            runCount = rCount;
            multiPageRuns = mpRuns;
            runMaxSum = maxSum;
            streamingRamBytes = ComputeStreamingRamBytes(maxSum, mpRuns, continuationPages, totalContinuationBytes);
            return runs;
        }

        internal static void MeasureRunStreamingRequirements(
            List<BEpsilonBufferPageRef> pages,
            out int runCount,
            out long streamingRamBytes)
        {
            if (pages.Count <= 1)
            {
                runCount = pages.Count;
                streamingRamBytes = 0;
                return;
            }
            ScanRunsFromPages(
                pages,
                buildRuns: false,
                knownRunCount: -1,
                out runCount,
                out _,
                out _,
                out streamingRamBytes,
                out _,
                out _);
        }

        internal static List<List<BEpsilonBufferPageRef>> BuildRunsFromPages(
            List<BEpsilonBufferPageRef> pages,
            out long[] runMaxPageBytes,
            out long[] runTotalBytes,
            out int multiPageRuns,
            out long streamingRamBytes,
            int knownRunCount = -1)
        {
            var runs = ScanRunsFromPages(
                pages,
                buildRuns: true,
                knownRunCount: knownRunCount,
                out _,
                out multiPageRuns,
                out _,
                out streamingRamBytes,
                out var maxArr,
                out var totalArr);
            runMaxPageBytes = maxArr!;
            runTotalBytes = totalArr!;
            return runs!;
        }

        private long ComputePass2PrefetchBudget(List<List<BEpsilonBufferPageRef>> runs, long totalBudgetBytes)
        {
            long mergerOverhead = Math.Min(totalBudgetBytes / 16, 64L * 1024);
            long activeBytes = 0;
            int multiPageRuns = 0;
            long maxMultiPageRunBytes = 0;
            for (int r = 0; r < runs.Count; r++)
            {
                long runEst = EstimatePageNativeBytes(ComputeRunMaxPageBytes(runs[r]));
                activeBytes += runEst;
                if (runs[r].Count > 1)
                {
                    multiPageRuns++;
                    if (runEst > maxMultiPageRunBytes)
                    {
                        maxMultiPageRunBytes = runEst;
                    }
                }
            }
            long remaining = Math.Max(0, totalBudgetBytes - mergerOverhead - activeBytes);
            // Preserve base Pass-2 read-ahead parity (up to 4 continuation pages) when 28..32 compacted runs fill baseDirectBytes.
            long maxBaseParityPage = EstimatePageNativeBytes(_bufferPageTargetBytes * 2L);
            long baseParityFloor = multiPageRuns > 0
                ? Math.Min(4, multiPageRuns) * Math.Min(maxMultiPageRunBytes, maxBaseParityPage)
                : 0;
            return Math.Max(remaining, baseParityFloor);
        }

        private async Task<PreparedBucket> PrepareBucketAsync(
            MultiJoinTreeWriter[] stores,
            BEpsilonWorkItem item,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            long baseDirectBytes = (long)MaxMergeRamPages * _bufferPageTargetBytes;
            if (item.Pages.Count <= 1 || (item.Pages.Count <= MaxMergeRamPages && item.ByteSize <= baseDirectBytes))
            {
                var loaded = await ReadPagesAsync(stores, item.Pages, ct);
                return new PreparedBucket(loaded, null, 0, item.ByteSize, item, leasedMergeBytes: 0);
            }

            // Scan run boundaries without allocating so 1-page-run and direct-with-lease paths stay allocation-free.
            ScanRunsFromPages(
                item.Pages,
                buildRuns: false,
                knownRunCount: -1,
                out int runCount,
                out int multiPageRuns,
                out long runMaxSum,
                out long streamingRamBytes,
                out _,
                out _);

            // Gate >32-page direct merge by byte size (with per-page overhead floor) and merge budget.
            long estimatedDirectBytes = Math.Max(item.ByteSize, (long)item.Pages.Count * MinEstimatedDirectPageBytes);
            if (_bufferPageTargetBytes >= MinProductionDirectMergePageTargetBytes &&
                item.Pages.Count <= ProductionMaxMergeRamPages &&
                estimatedDirectBytes <= ProductionMaxDirectMergeBytes)
            {
                if (estimatedDirectBytes <= baseDirectBytes)
                {
                    // Partial pages within baseDirectBytes need 0 extra lease bytes and skip Pass-1 compaction.
                    var loaded = await ReadPagesAsync(stores, item.Pages, ct);
                    return new PreparedBucket(loaded, null, 0, item.ByteSize, item, leasedMergeBytes: 0);
                }

                if ((multiPageRuns == 0 || estimatedDirectBytes <= streamingRamBytes) &&
                    _client is IStreamMergeMemoryBudget mergeBudget)
                {
                    long extraBytes = estimatedDirectBytes - baseDirectBytes;
                    if (mergeBudget.TryAcquireMergeMemory(extraBytes))
                    {
                        try
                        {
                            var loaded = await ReadPagesAsync(stores, item.Pages, ct);
                            return new PreparedBucket(loaded, null, 0, item.ByteSize, item, leasedMergeBytes: extraBytes);
                        }
                        catch
                        {
                            mergeBudget.ReleaseMergeMemory(extraBytes);
                            throw;
                        }
                    }
                }
            }

            // Run-aware single-pass streaming merge holds one active page per run plus bounded lookahead prefetch with zero Pass-1 I/O.
            List<List<BEpsilonBufferPageRef>>? reconstructedRuns = null;
            long[]? runMaxPageBytes = null;
            long[]? runTotalBytes = null;
            if (multiPageRuns > 0)
            {
                Interlocked.Increment(ref _buildRunsCalls);
                reconstructedRuns = BuildRunsFromPages(
                    item.Pages,
                    out runMaxPageBytes,
                    out runTotalBytes,
                    out _,
                    out _,
                    knownRunCount: runCount);
                long streamingPrefetchBytes = Math.Max(0, streamingRamBytes - runMaxSum);
                if (reconstructedRuns.Count <= MaxMergeRamPages && streamingRamBytes <= baseDirectBytes)
                {
                    Interlocked.Increment(ref _runAwareStreamingMerges);
                    return new PreparedBucket(null, reconstructedRuns, 0, item.ByteSize, item, leasedMergeBytes: 0, maxPrefetchBytes: streamingPrefetchBytes);
                }
                if (_bufferPageTargetBytes >= MinProductionDirectMergePageTargetBytes &&
                    reconstructedRuns.Count <= ProductionMaxMergeRamPages &&
                    streamingRamBytes <= ProductionMaxDirectMergeBytes)
                {
                    if (streamingRamBytes <= baseDirectBytes)
                    {
                        Interlocked.Increment(ref _runAwareStreamingMerges);
                        return new PreparedBucket(null, reconstructedRuns, 0, item.ByteSize, item, leasedMergeBytes: 0, maxPrefetchBytes: streamingPrefetchBytes);
                    }
                    if (_client is IStreamMergeMemoryBudget streamBudget)
                    {
                        long extraBytes = streamingRamBytes - baseDirectBytes;
                        if (streamBudget.TryAcquireMergeMemory(extraBytes))
                        {
                            Interlocked.Increment(ref _runAwareStreamingMerges);
                            return new PreparedBucket(null, reconstructedRuns, 0, item.ByteSize, item, leasedMergeBytes: extraBytes, maxPrefetchBytes: streamingPrefetchBytes);
                        }
                    }
                }
            }

            int maxRowsPerPage = ComputeMaxRowsPerPage(item.ByteSize, item.RowCount);

            // Run-aware largest-runs-first Hybrid Pass-1 keeps the largest runs directly and compacts only excess runs into super-runs.
            if (reconstructedRuns != null &&
                _bufferPageTargetBytes >= MinProductionDirectMergePageTargetBytes &&
                reconstructedRuns.Count > MaxMergeRamPages + 2 &&
                _client is IStreamMergeMemoryBudget runHybridBudget)
            {
                long budgetLimit = runHybridBudget.MergeMemoryBudgetBytes;
                long hybridCeiling = ComputeHybridBudgetCeiling(budgetLimit, baseDirectBytes);
                long hybridPerOpCap = Math.Min(
                    ProductionMaxDirectMergeBytes - baseDirectBytes,
                    Math.Max(baseDirectBytes, (budgetLimit - 1) / 2));
                long availBudget = Math.Min(
                    hybridPerOpCap,
                    hybridCeiling - runHybridBudget.MergeMemoryInUseBytes);
                int maxKeepRuns = Math.Min(reconstructedRuns.Count - 2, ProductionMaxMergeRamPages - MaxMergeRamPages);
                const int minKeepMultiPageRuns = MaxMergeRamPages / 2;
                if (availBudget >= baseDirectBytes && maxKeepRuns >= minKeepMultiPageRuns)
                {
                    var order = new int[reconstructedRuns.Count];
                    for (int i = 0; i < order.Length; i++)
                    {
                        order[i] = i;
                    }
                    Array.Sort(order, (a, b) =>
                    {
                        int cmp = runTotalBytes![b].CompareTo(runTotalBytes[a]);
                        return cmp != 0 ? cmp : a.CompareTo(b);
                    });

                    long waveReserve = Math.Min(
                        availBudget / 8,
                        (long)BEpsilonPageMerger.WavePrefetchMaxBufferedPages * EstimatePageNativeBytes(_bufferPageTargetBytes));
                    long keepCap = Math.Max(0, availBudget - waveReserve);
                    long minKeepPageBytes = Math.Max(_bufferPageTargetBytes / 4, MinEstimatedDirectPageBytes);
                    int keepCount = 0;
                    long keepBytes = 0;
                    for (int i = 0; i < maxKeepRuns; i++)
                    {
                        int r = order[i];
                        long pb = Math.Max(minKeepPageBytes, EstimatePageNativeBytes(runMaxPageBytes![r]));
                        if (keepBytes + pb > keepCap)
                        {
                            break;
                        }
                        keepBytes += pb;
                        keepCount++;
                    }

                    long leaseBytes = keepBytes + waveReserve;
                    if (keepCount >= minKeepMultiPageRuns && leaseBytes > 0 && runHybridBudget.TryAcquireMergeMemory(leaseBytes))
                    {
                        if (budgetLimit > baseDirectBytes * 2 && runHybridBudget.MergeMemoryInUseBytes > hybridCeiling)
                        {
                            runHybridBudget.ReleaseMergeMemory(leaseBytes);
                        }
                        else
                        {
                            List<List<BEpsilonBufferPageRef>>? keptRuns = null;
                            List<List<BEpsilonBufferPageRef>>? compactedRuns = null;
                            bool handedToCompaction = false;
                            try
                            {
                                keptRuns = new List<List<BEpsilonBufferPageRef>>(keepCount);
                                int excessCount = reconstructedRuns.Count - keepCount;
                                var excessRuns = new List<List<BEpsilonBufferPageRef>>(excessCount);
                                var excessRunMaxBytes = new long[excessCount];
                                for (int i = 0; i < keepCount; i++)
                                {
                                    keptRuns.Add(reconstructedRuns[order[i]]);
                                }
                                for (int i = 0; i < excessCount; i++)
                                {
                                    int r = order[keepCount + i];
                                    excessRuns.Add(reconstructedRuns[r]);
                                    excessRunMaxBytes[i] = runMaxPageBytes![r];
                                }
                                handedToCompaction = true;
                                long hybridCanceled;
                                (compactedRuns, hybridCanceled) = await CompactRunsToSuperRunsAsync(
                                    stores,
                                    excessRuns,
                                    excessRunMaxBytes,
                                    maxRowsPerPage,
                                    allocator,
                                    ct,
                                    maxPass1BatchBytes: leaseBytes);
                                Interlocked.Increment(ref _hybridPass1Compactions);
                                var hybridRuns = new List<List<BEpsilonBufferPageRef>>(keptRuns.Count + compactedRuns.Count);
                                hybridRuns.AddRange(keptRuns);
                                hybridRuns.AddRange(compactedRuns);
                                return new PreparedBucket(
                                    null,
                                    hybridRuns,
                                    hybridCanceled,
                                    item.ByteSize,
                                    item,
                                    leasedMergeBytes: leaseBytes,
                                    maxPrefetchBytes: waveReserve);
                            }
                            catch
                            {
                                try
                                {
                                    if (!handedToCompaction)
                                    {
                                        for (int r = 0; r < reconstructedRuns.Count; r++)
                                        {
                                            try { FreeRunPages(stores, reconstructedRuns[r]); } catch { }
                                        }
                                    }
                                    else
                                    {
                                        if (compactedRuns != null)
                                        {
                                            for (int r = 0; r < compactedRuns.Count; r++)
                                            {
                                                try { FreeRunPages(stores, compactedRuns[r]); } catch { }
                                            }
                                        }
                                        if (keptRuns != null)
                                        {
                                            for (int r = 0; r < keptRuns.Count; r++)
                                            {
                                                try { FreeRunPages(stores, keptRuns[r]); } catch { }
                                            }
                                        }
                                    }
                                }
                                finally
                                {
                                    runHybridBudget.ReleaseMergeMemory(leaseBytes);
                                }
                                throw;
                            }
                        }
                    }
                }
            }

            // Hybrid Partial Pass-1 (1-page runs): keep pages within the hybrid budget ceiling (<50% when budget > 2*base, <= base otherwise) as 1-page direct runs and compact only the excess tail.
            if (multiPageRuns == 0 &&
                _bufferPageTargetBytes >= MinProductionDirectMergePageTargetBytes &&
                item.Pages.Count > MaxMergeRamPages + 2 &&
                _client is IStreamMergeMemoryBudget hybridBudget)
            {
                long budgetLimit = hybridBudget.MergeMemoryBudgetBytes;
                long hybridCeiling = ComputeHybridBudgetCeiling(budgetLimit, baseDirectBytes);
                long hybridPerOpCap = Math.Min(
                    ProductionMaxDirectMergeBytes - baseDirectBytes,
                    Math.Max(baseDirectBytes, (budgetLimit - 1) / 2));
                long availBudget = Math.Min(
                    hybridPerOpCap,
                    hybridCeiling - hybridBudget.MergeMemoryInUseBytes);
                int maxKeepPages = Math.Min(item.Pages.Count - 2, ProductionMaxMergeRamPages - MaxMergeRamPages);
                if (availBudget >= baseDirectBytes && maxKeepPages >= MaxMergeRamPages)
                {
                    int keepCount = 0;
                    long keepBytes = 0;
                    long minKeepPageBytes = Math.Max(_bufferPageTargetBytes / 4, MinEstimatedDirectPageBytes);
                    for (int i = 0; i < maxKeepPages; i++)
                    {
                        long pb = Math.Max(minKeepPageBytes, Math.Max(0, item.Pages[i].ByteSize));
                        if (keepBytes + pb > availBudget)
                        {
                            break;
                        }
                        keepBytes += pb;
                        keepCount++;
                    }

                    if (keepCount >= MaxMergeRamPages && keepBytes > 0 && hybridBudget.TryAcquireMergeMemory(keepBytes))
                    {
                        // Revalidate <50% hybrid ceiling after acquisition so concurrent snapshots cannot combine above the limit.
                        if (budgetLimit > baseDirectBytes * 2 && hybridBudget.MergeMemoryInUseBytes > hybridCeiling)
                        {
                            hybridBudget.ReleaseMergeMemory(keepBytes);
                        }
                        else
                        {
                            List<List<BEpsilonBufferPageRef>>? compactedRuns = null;
                            try
                            {
                                var excessPages = item.Pages.GetRange(keepCount, item.Pages.Count - keepCount);
                                long excessBytes = 0;
                                for (int i = 0; i < excessPages.Count; i++)
                                {
                                    excessBytes += Math.Max(0, excessPages[i].ByteSize);
                                }
                                long hybridCanceled;
                                (compactedRuns, hybridCanceled) = await CompactPagesToRunsAsync(
                                    stores,
                                    excessPages,
                                    excessBytes,
                                    maxRowsPerPage,
                                    allocator,
                                    ct,
                                    maxPass1BatchBytes: keepBytes);
                                Interlocked.Increment(ref _hybridPass1Compactions);
                                var hybridRuns = new List<List<BEpsilonBufferPageRef>>(keepCount + compactedRuns.Count);
                                for (int i = 0; i < keepCount; i++)
                                {
                                    hybridRuns.Add(new List<BEpsilonBufferPageRef>(1) { item.Pages[i] });
                                }
                                hybridRuns.AddRange(compactedRuns);
                                long pass2PrefetchBytes = ComputePass2PrefetchBudget(compactedRuns, baseDirectBytes);
                                return new PreparedBucket(
                                    null,
                                    hybridRuns,
                                    hybridCanceled,
                                    item.ByteSize,
                                    item,
                                    leasedMergeBytes: keepBytes,
                                    maxPrefetchBytes: pass2PrefetchBytes);
                            }
                            catch
                            {
                                try
                                {
                                    if (compactedRuns != null)
                                    {
                                        for (int r = 0; r < compactedRuns.Count; r++)
                                        {
                                            try
                                            {
                                                FreeRunPages(stores, compactedRuns[r]);
                                            }
                                            catch
                                            {
                                                // Continue freeing remaining compacted runs; primary exception is rethrown.
                                            }
                                        }
                                    }
                                    for (int i = 0; i < keepCount; i++)
                                    {
                                        var pr = item.Pages[i];
                                        try
                                        {
                                            stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
                                        }
                                        catch
                                        {
                                            // Continue freeing remaining kept pages; primary exception is rethrown.
                                        }
                                    }
                                }
                                finally
                                {
                                    hybridBudget.ReleaseMergeMemory(keepBytes);
                                }
                                throw;
                            }
                        }
                    }
                }
            }

            if (reconstructedRuns != null)
            {
                var (superRuns, superCanceled) = await CompactRunsToSuperRunsAsync(
                    stores,
                    reconstructedRuns,
                    runMaxPageBytes!,
                    maxRowsPerPage,
                    allocator,
                    ct,
                    maxPass1BatchBytes: baseDirectBytes);
                long pass2PrefetchBytes = ComputePass2PrefetchBudget(superRuns, baseDirectBytes);
                return new PreparedBucket(null, superRuns, superCanceled, item.ByteSize, item, leasedMergeBytes: 0, maxPrefetchBytes: pass2PrefetchBytes);
            }

            var (runs, pass1Canceled) = await CompactPagesToRunsAsync(stores, item.Pages, item.ByteSize, maxRowsPerPage, allocator, ct);
            long fallbackPrefetchBytes = ComputePass2PrefetchBudget(runs, baseDirectBytes);
            return new PreparedBucket(null, runs, pass1Canceled, item.ByteSize, item, leasedMergeBytes: 0, maxPrefetchBytes: fallbackPrefetchBytes);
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
                BEpsilonStats.Increment(ref BEpsilonStats.L1NodeFlushes);
                int emitRows = ComputeEffectiveEmitChunkRows(item);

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
                    int emitMaxBytes = EffectiveEmitChunkMaxBytes;
                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        var nextChunk = merger.ReadNextChunk(emitRows, _alignChunksToKeyOrder, _keyOrder, emitMaxBytes);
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
                    await using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                        runs,
                        stores,
                        _columnCount,
                        _keyCol0,
                        _remainingCols,
                        _keepZeroWeightTombstones,
                        allocator,
                        ct,
                        _scheduler,
                        _spillWorkerBudget,
                        prepared.MaxPrefetchBytes);
                    preparedOwned = false;
                    int emitMaxBytes = EffectiveEmitChunkMaxBytes;
                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        var nextChunk = await merger.ReadNextChunkAsync(emitRows, _alignChunksToKeyOrder, _keyOrder, ct, emitMaxBytes);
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
                try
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
                }
                finally
                {
                    if (preparedReady)
                    {
                        ReleaseMergeMemoryLease(prepared.LeasedMergeBytes);
                    }
                    _buckets.ReleaseInFlightBytes(item.ByteSize, item);
                }
            }
        }

        private static long ComputeConservativePageRelease(long totalSourceBytes, long consumedSourceBytes, long remainingBytes)
        {
            if (totalSourceBytes <= 0 || consumedSourceBytes <= 0 || remainingBytes <= 1)
            {
                return 0;
            }
            long remainingSource = Math.Max(0, totalSourceBytes - consumedSourceBytes);
            long targetRemaining = Math.Max(1L, remainingSource);
            return remainingBytes > targetRemaining ? remainingBytes - targetRemaining : 0;
        }

        private static void ReleaseCascadeProgressBytes(
            BEpsilonSiblingBuckets buckets,
            long totalSourceBytes,
            long consumedSourceBytes,
            ref long remainingInFlightBytes)
        {
            long toRelease = ComputeConservativePageRelease(totalSourceBytes, consumedSourceBytes, remainingInFlightBytes);
            if (toRelease > 0)
            {
                remainingInFlightBytes -= toRelease;
                buckets.ReleasePartialInFlightBytes(toRelease);
            }
        }

        private async Task CascadeInternalWorkItemAsync(
            MultiJoinTreeWriter[] stores,
            BEpsilonWorkItem item,
            ChannelWriter<BEpsilonChunkResult> chunkWriter,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            PreparedBucket prepared = default;
            bool prepareEntered = false;
            bool preparedReady = false;
            bool preparedOwned = false;
            long cascadeChunkLeaseBytes = 0;
            long remainingInFlightBytes = item.ByteSize;

            try
            {
                Interlocked.Increment(ref _internalCascades);
                BEpsilonStats.Increment(ref BEpsilonStats.InternalCascades);
                prepareEntered = true;
                prepared = await PrepareBucketAsync(stores, item, allocator, ct);
                preparedReady = true;
                preparedOwned = true;

                long avgRowBytes = Math.Max(16, item.ByteSize / Math.Max(1, item.RowCount));
                const long cascadeScratchBytesPerRow = 36;
                long rowCost = avgRowBytes + cascadeScratchBytesPerRow;
                int baseCascadeRows = Math.Max(1, _emitChunkRows);
                int maxCascadeRows = Math.Max(baseCascadeRows, 262_144);
                int emitMaxBytes = EffectiveEmitChunkMaxBytes;
                int itemMaxRows = item.RowCount > 0
                    ? (int)Math.Min(maxCascadeRows, item.RowCount)
                    : maxCascadeRows;
                int unleasedCascadeRows = _bufferPageTargetBytes >= MinProductionDirectMergePageTargetBytes
                    ? (int)Math.Clamp((long)emitMaxBytes / rowCost, baseCascadeRows, Math.Max(baseCascadeRows, itemMaxRows))
                    : baseCascadeRows;
                int cascadeChunkRows = unleasedCascadeRows;
                int cascadeMaxBytes = unleasedCascadeRows > baseCascadeRows
                    ? (int)Math.Max(16L * 1024, emitMaxBytes - Math.Min(unleasedCascadeRows, itemMaxRows) * cascadeScratchBytesPerRow)
                    : emitMaxBytes;
                int largeCascadeRows = (int)Math.Clamp((long)MaxCascadeChunkBytes / rowCost, baseCascadeRows, Math.Max(baseCascadeRows, itemMaxRows));
                long itemTotalCost = item.RowCount > 0
                    ? item.ByteSize + item.RowCount * cascadeScratchBytesPerRow
                    : item.ByteSize;
                long desiredChunkBytes = Math.Min(
                    Math.Min(MaxCascadeChunkBytes, itemTotalCost),
                    (long)largeCascadeRows * rowCost);
                if (desiredChunkBytes > emitMaxBytes && _client is IStreamMergeMemoryBudget cascadeBudget)
                {
                    long extraChunkBytes = desiredChunkBytes - emitMaxBytes;
                    if (cascadeBudget.TryAcquireMergeMemory(extraChunkBytes))
                    {
                        cascadeChunkLeaseBytes = extraChunkBytes;
                        cascadeChunkRows = largeCascadeRows;
                        long scratchRows = item.RowCount > 0 ? Math.Min(largeCascadeRows, item.RowCount) : largeCascadeRows;
                        cascadeMaxBytes = (int)Math.Max(emitMaxBytes, desiredChunkBytes - scratchRows * cascadeScratchBytesPerRow);
                    }
                }
                int targetHeight = Math.Max(1, item.HeightAboveLeaves - 1);

                if (prepared.DirectPages != null)
                {
                    preparedOwned = false;
                    using var merger = new BEpsilonPageMerger(
                        prepared.DirectPages,
                        null,
                        _columnCount,
                        _keyCol0,
                        _remainingCols,
                        _keepZeroWeightTombstones,
                        allocator,
                        item.Pages);
                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        var nextChunk = merger.ReadNextChunk(cascadeChunkRows, alignChunksToKeyOrder: false, _keyOrder, cascadeMaxBytes);
                        if (nextChunk.Chunk == null && nextChunk.CanceledRows == 0)
                        {
                            break;
                        }
                        var surviving = nextChunk.Chunk;
                        if (surviving != null && surviving.Count > Volatile.Read(ref _maxCascadeChunkRowsForTests))
                        {
                            Volatile.Write(ref _maxCascadeChunkRowsForTests, surviving.Count);
                        }
                        try
                        {
                            if (nextChunk.CanceledRows != 0)
                            {
                                Interlocked.Add(ref _totalStagedRows, -nextChunk.CanceledRows);
                                await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, nextChunk.CanceledRows, false), ct);
                            }
                            if (surviving != null)
                            {
                                var toRoute = surviving;
                                surviving = null;
                                long spillCanceled = await RouteAndSpillCascadedChunkAsync(stores, toRoute, targetHeight, avgRowBytes, item.SourceLastTouchedTicks, item.SourceBucketTotalBytes, allocator, ct);
                                if (spillCanceled != 0)
                                {
                                    await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, spillCanceled, false), ct);
                                }
                            }
                            ReleaseCascadeProgressBytes(_buckets, merger.TotalSourceBytes, merger.ConsumedSourceBytes, ref remainingInFlightBytes);
                        }
                        finally
                        {
                            surviving?.Return();
                        }
                    }
                }
                else
                {
                    var runs = prepared.Runs!;
                    if (prepared.Pass1Canceled != 0)
                    {
                        Interlocked.Add(ref _totalStagedRows, -prepared.Pass1Canceled);
                        await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, prepared.Pass1Canceled, false), ct);
                    }
                    preparedOwned = false;
                    await using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                        runs,
                        stores,
                        _columnCount,
                        _keyCol0,
                        _remainingCols,
                        _keepZeroWeightTombstones,
                        allocator,
                        ct,
                        _scheduler,
                        _spillWorkerBudget,
                        prepared.MaxPrefetchBytes);
                    while (true)
                    {
                        ct.ThrowIfCancellationRequested();
                        var nextChunk = await merger.ReadNextChunkAsync(cascadeChunkRows, alignChunksToKeyOrder: false, _keyOrder, ct, cascadeMaxBytes);
                        if (nextChunk.Chunk == null && nextChunk.CanceledRows == 0)
                        {
                            break;
                        }
                        var surviving = nextChunk.Chunk;
                        if (surviving != null && surviving.Count > Volatile.Read(ref _maxCascadeChunkRowsForTests))
                        {
                            Volatile.Write(ref _maxCascadeChunkRowsForTests, surviving.Count);
                        }
                        try
                        {
                            if (nextChunk.CanceledRows != 0)
                            {
                                Interlocked.Add(ref _totalStagedRows, -nextChunk.CanceledRows);
                                await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, nextChunk.CanceledRows, false), ct);
                            }
                            if (surviving != null)
                            {
                                var toRoute = surviving;
                                surviving = null;
                                long spillCanceled = await RouteAndSpillCascadedChunkAsync(stores, toRoute, targetHeight, avgRowBytes, item.SourceLastTouchedTicks, item.SourceBucketTotalBytes, allocator, ct);
                                if (spillCanceled != 0)
                                {
                                    await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, spillCanceled, false), ct);
                                }
                            }
                            ReleaseCascadeProgressBytes(_buckets, merger.TotalSourceBytes, merger.ConsumedSourceBytes, ref remainingInFlightBytes);
                        }
                        finally
                        {
                            surviving?.Return();
                        }
                    }
                }
            }
            finally
            {
                try
                {
                    if (!preparedReady)
                    {
                        if (!prepareEntered)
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
                        if (prepared.Runs != null)
                        {
                            for (int r = 0; r < prepared.Runs.Count; r++)
                            {
                                FreeRunPages(stores, prepared.Runs[r]);
                            }
                        }
                    }
                }
                finally
                {
                    ReleaseMergeMemoryLease(cascadeChunkLeaseBytes);
                    if (preparedReady)
                    {
                        ReleaseMergeMemoryLease(prepared.LeasedMergeBytes);
                    }
                    _buckets.ReleaseInFlightBytes(remainingInFlightBytes, item);
                }
            }
        }

        private BEpsilonIncomingBatch WrapSortedChunkForCascade(
            EventBatchWeighted chunk,
            int count,
            long avgRowBytes,
            IMemoryAllocator allocator)
        {
            PrimitiveList<int>? foldedIdx = null;
            PrimitiveList<int>? foldedW = null;
            try
            {
                foldedIdx = new PrimitiveList<int>(allocator, count);
                foldedW = new PrimitiveList<int>(allocator, count);
                foldedIdx.MoveAtIndex(0, count);
                foldedW.MoveAtIndex(0, count);
                var idxSpan = foldedIdx.Span;
                for (int i = 0; i < count; i++)
                {
                    idxSpan[i] = i;
                }
                chunk.Weights.Span.Slice(0, count).CopyTo(foldedW.Span);
                var routingBatch = _projectRoutingBatch != null
                    ? _projectRoutingBatch(chunk.EventBatchData)
                    : chunk.EventBatchData;
                long estBytes = Math.Max(chunk.EventBatchData.GetByteSize() + (long)count * sizeof(int), count * avgRowBytes);
                var entry = new BEpsilonIncomingBatch(chunk, routingBatch, foldedIdx, foldedW, count, estBytes);
                foldedIdx = null;
                foldedW = null;
                return entry;
            }
            catch
            {
                foldedIdx?.Dispose();
                foldedW?.Dispose();
                chunk.Return();
                throw;
            }
        }

        private async Task<long> RouteAndSpillCascadedChunkAsync(
            MultiJoinTreeWriter[] stores,
            EventBatchWeighted chunk,
            int targetHeight,
            long avgRowBytes,
            long sourceLastTouchedTicks,
            long sourceBucketTotalBytes,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            int count = chunk.Count;
            if (count <= 0)
            {
                chunk.Return();
                return 0;
            }

            var entry = WrapSortedChunkForCascade(chunk, count, avgRowBytes, allocator);

            var spillWork = new List<BEpsilonSpillWorkItem>();
            long pendingSpillBytes = 0;
            bool committed = false;
            long totalCanceled = 0;
            List<BEpsilonMemSlice>? directFallbackSlices = null;
            long directFallbackBytes = 0;
            long directFallbackRows = 0;
            try
            {
                var rootSlices = new List<BEpsilonMemSlice>(1) { new BEpsilonMemSlice(entry, 0, count) };
                var upperLock = _cascadeUpperLock;
                var upperHost = _cascadeUpperHost;
                if (_keyRouter == null || upperLock == null || upperHost == null || !ReferenceEquals(_keyRouter, upperHost))
                {
                    directFallbackSlices = rootSlices;
                    directFallbackBytes = entry.EstimatedBytes;
                    directFallbackRows = count;
                }
                else
                {
                    var outSlices = new List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)>(16);
                    var orderedChildren = new List<long>(128);
                    const int MaxWarmRounds = 32;
                    var missingPageIds = new List<long>(8);
                    HashSet<long>? previouslyWarmed = null;
                    bool routedFullDescent = false;
                    List<(List<BEpsilonMemSlice> Slices, List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> Routed, List<long> OrderedChildren, long ParentId, long Bytes, bool IsRightmostParent, bool IsAdjacentToPrev, long RightBoundaryNodeId, List<long>? ParentLevelOrder, int ParentLevelOrderIndex, long InheritedRightBoundaryNodeId, long ParentContainerId)>? preparedTargetGroups = null;

                    for (int attempt = 0; attempt <= MaxWarmRounds; attempt++)
                    {
                        ct.ThrowIfCancellationRequested();
                        missingPageIds.Clear();
                        bool depthTooShallow = false;

                        await upperLock.EnterReadAsync(ct);
                        try
                        {
                            if (upperHost.RoutingDepth < 2)
                            {
                                depthTooShallow = true;
                            }
                            else if (!TryRouteMemSlicesSingleLevelFromCache(-1, rootSlices, outSlices, orderedChildren, out long rootId, out int rootDepth, out _, out long rootMissingId))
                            {
                                // Cold root miss; warm outside lock and restart from root.
                                if (rootMissingId >= 0)
                                {
                                    missingPageIds.Add(rootMissingId);
                                }
                            }
                            else if (rootDepth <= 1 || outSlices.Count == 0)
                            {
                                depthTooShallow = true;
                            }
                            else
                            {
                                int effectiveTargetHeight = Math.Min(targetHeight, rootDepth - 1);
                                int currentChildHeight = rootDepth - 1;
                                if (currentChildHeight == effectiveTargetHeight)
                                {
                                    _buckets.PrepareChildSpillWorkForCascade(
                                        rootSlices,
                                        outSlices,
                                        orderedChildren,
                                        rootId,
                                        effectiveTargetHeight,
                                        entry.EstimatedBytes,
                                        spillWork,
                                        out pendingSpillBytes,
                                        sourceLastTouchedTicks,
                                        sourceBucketTotalBytes,
                                        isRightmostParent: effectiveTargetHeight == 1);
                                    routedFullDescent = true;
                                }
                                else
                                {
                                    // Descend from Root to effectiveTargetHeight in one read-lock pass, deferring PrepareChildSpillWorkForCascade until all nodes hit and pre-scanning cold nodes per level.
                                    var levelOrder = new List<long>(orderedChildren);
                                    Dictionary<long, (long ContainerId, long InheritedRightBoundary, bool IsLastInContainer)>? levelParentMeta = null;
                                    long rightmostNodeAtLevel = levelOrder.Count > 0 ? levelOrder[levelOrder.Count - 1] : -1;
                                    var levelGroups = OrderByChildren(GroupRoutedSlicesByChild(rootSlices, outSlices), levelOrder, static g => g.NodeId);
                                    preparedTargetGroups?.Clear();
                                    preparedTargetGroups ??= new List<(List<BEpsilonMemSlice>, List<(int, long, long, int, int)>, List<long>, long, long, bool, bool, long, List<long>?, int, long, long)>(levelGroups.Count);
                                    bool allHit = true;

                                    while (currentChildHeight > effectiveTargetHeight && levelGroups.Count > 0)
                                    {
                                        HashSet<long>? missingSet = null;
                                        for (int g = 0; g < levelGroups.Count; g++)
                                        {
                                            long gid = levelGroups[g].NodeId;
                                            if (!_keyRouter.IsRoutingNodeCached(gid) &&
                                                (missingSet ??= new HashSet<long>()).Add(gid))
                                            {
                                                missingPageIds.Add(gid);
                                            }
                                        }
                                        if (missingPageIds.Count > 0)
                                        {
                                            allHit = false;
                                            break;
                                        }

                                        int nextChildHeight = currentChildHeight - 1;
                                        var nextLevelGroups = nextChildHeight > effectiveTargetHeight
                                            ? new List<(long NodeId, List<BEpsilonMemSlice> Slices, long Bytes)>(levelGroups.Count * 2)
                                            : null;
                                        var nextLevelOrder = nextChildHeight > effectiveTargetHeight ? new List<long>(levelGroups.Count * 8) : null;
                                        var nextLevelParentMeta = nextChildHeight > effectiveTargetHeight && effectiveTargetHeight == 1
                                            ? new Dictionary<long, (long ContainerId, long InheritedRightBoundary, bool IsLastInContainer)>(Math.Max(16, levelGroups.Count * 8))
                                            : null;
                                        long nextRightmostNodeAtLevel = -1;
                                        int levelCursor = 0;
                                        int prevLevelIdx = -2;

                                        for (int g = 0; g < levelGroups.Count; g++)
                                        {
                                            var (nodeId, gSlices, gBytes) = levelGroups[g];
                                            int curLevelIdx = FindNextLevelOrderIndex(levelOrder, ref levelCursor, nodeId);
                                            if (!TryRouteMemSlicesSingleLevelFromCache(nodeId, gSlices, outSlices, orderedChildren, out long resolvedId, out _, out int childCount, out long groupMissingId))
                                            {
                                                allHit = false;
                                                if (groupMissingId >= 0)
                                                {
                                                    (missingSet ??= new HashSet<long>()).Add(groupMissingId);
                                                    missingPageIds.Add(groupMissingId);
                                                }
                                                for (int j = g + 1; j < levelGroups.Count; j++)
                                                {
                                                    long remId = levelGroups[j].NodeId;
                                                    if (!_keyRouter.IsRoutingNodeCached(remId) &&
                                                        (missingSet ??= new HashSet<long>()).Add(remId))
                                                    {
                                                        missingPageIds.Add(remId);
                                                    }
                                                }
                                                break;
                                            }
                                            if (childCount <= 0 || outSlices.Count == 0)
                                            {
                                                allHit = false;
                                                missingPageIds.Clear();
                                                break;
                                            }
                                            bool isRightmostNode = rightmostNodeAtLevel >= 0 && nodeId == rightmostNodeAtLevel;
                                            long nodeContainerId = levelParentMeta == null ? rootId : BEpsilonSiblingBuckets.RightSentinelNone;
                                            long nodeInheritedRightBoundary = BEpsilonSiblingBuckets.RightSentinelNone;
                                            bool nodeIsLastInContainer = false;
                                            if (levelParentMeta != null && levelParentMeta.TryGetValue(nodeId, out var pm))
                                            {
                                                nodeContainerId = pm.ContainerId;
                                                nodeInheritedRightBoundary = pm.InheritedRightBoundary;
                                                nodeIsLastInContainer = pm.IsLastInContainer;
                                            }
                                            long immediateRight = !nodeIsLastInContainer &&
                                                                  curLevelIdx >= 0 &&
                                                                  curLevelIdx + 1 < levelOrder.Count &&
                                                                  levelOrder[curLevelIdx + 1] != LevelOrderGapMarker
                                                ? levelOrder[curLevelIdx + 1]
                                                : BEpsilonSiblingBuckets.RightSentinelNone;
                                            long effectiveRightBoundary = immediateRight >= 0 ? immediateRight : nodeInheritedRightBoundary;
                                            if (nextChildHeight == effectiveTargetHeight)
                                            {
                                                bool isAdjacentToPrev = effectiveTargetHeight == 1 &&
                                                                        curLevelIdx >= 0 &&
                                                                        prevLevelIdx >= 0 &&
                                                                        curLevelIdx == prevLevelIdx + 1;
                                                preparedTargetGroups.Add((
                                                    gSlices,
                                                    new List<(int, long, long, int, int)>(outSlices),
                                                    new List<long>(orderedChildren),
                                                    resolvedId,
                                                    gBytes,
                                                    effectiveTargetHeight == 1 && isRightmostNode,
                                                    isAdjacentToPrev,
                                                    effectiveTargetHeight == 1 ? effectiveRightBoundary : BEpsilonSiblingBuckets.RightSentinelNone,
                                                    effectiveTargetHeight == 1 ? levelOrder : null,
                                                    effectiveTargetHeight == 1 ? curLevelIdx : -1,
                                                    effectiveTargetHeight == 1 ? nodeInheritedRightBoundary : BEpsilonSiblingBuckets.RightSentinelNone,
                                                    effectiveTargetHeight == 1 ? nodeContainerId : BEpsilonSiblingBuckets.RightSentinelNone));
                                                prevLevelIdx = curLevelIdx;
                                            }
                                            else
                                            {
                                                if (orderedChildren.Count > 0)
                                                {
                                                    AppendLevelOrderChildren(
                                                        nextLevelOrder!,
                                                        orderedChildren,
                                                        hasGapBefore: curLevelIdx < 0 || prevLevelIdx < 0 || curLevelIdx != prevLevelIdx + 1);
                                                    prevLevelIdx = curLevelIdx;
                                                    if (isRightmostNode)
                                                    {
                                                        nextRightmostNodeAtLevel = orderedChildren[orderedChildren.Count - 1];
                                                    }
                                                }
                                                else
                                                {
                                                    prevLevelIdx = -2;
                                                }
                                                int nextGroupStart = nextLevelGroups!.Count;
                                                nextLevelGroups.AddRange(GroupRoutedSlicesByChild(gSlices, outSlices));
                                                if (nextLevelParentMeta != null)
                                                {
                                                    long lastOrderedChild = orderedChildren.Count > 0 ? orderedChildren[orderedChildren.Count - 1] : BEpsilonSiblingBuckets.RightSentinelNone;
                                                    for (int k = nextGroupStart; k < nextLevelGroups.Count; k++)
                                                    {
                                                        long childId = nextLevelGroups[k].NodeId;
                                                        nextLevelParentMeta[childId] = (resolvedId, effectiveRightBoundary, childId == lastOrderedChild);
                                                    }
                                                }
                                            }
                                        }

                                        if (!allHit || nextChildHeight == effectiveTargetHeight)
                                        {
                                            break;
                                        }
                                        levelGroups = OrderByChildren(nextLevelGroups!, nextLevelOrder!, static g => g.NodeId);
                                        levelOrder = nextLevelOrder!;
                                        levelParentMeta = nextLevelParentMeta;
                                        rightmostNodeAtLevel = nextRightmostNodeAtLevel;
                                        currentChildHeight = nextChildHeight;
                                    }

                                    if (allHit && preparedTargetGroups.Count > 0)
                                    {
                                        long totalGroupBytes = 0;
                                        if (sourceBucketTotalBytes > 0 && preparedTargetGroups.Count > 1)
                                        {
                                            for (int t = 0; t < preparedTargetGroups.Count; t++)
                                            {
                                                totalGroupBytes += preparedTargetGroups[t].Bytes;
                                            }
                                        }
                                        long prevRightmostBucketId = 0;
                                        for (int t = 0; t < preparedTargetGroups.Count; t++)
                                        {
                                            var tg = preparedTargetGroups[t];
                                            long groupSourceBytes = sourceBucketTotalBytes;
                                            if (sourceBucketTotalBytes > 0 && totalGroupBytes > 0)
                                            {
                                                double rounded = Math.Round(sourceBucketTotalBytes * ((double)tg.Bytes / totalGroupBytes));
                                                long est = rounded >= long.MaxValue ? long.MaxValue : (long)rounded;
                                                groupSourceBytes = Math.Max(tg.Bytes, est);
                                            }
                                            _buckets.PrepareChildSpillWorkForCascade(
                                                tg.Slices,
                                                tg.Routed,
                                                tg.OrderedChildren,
                                                tg.ParentId,
                                                effectiveTargetHeight,
                                                tg.Bytes,
                                                spillWork,
                                                out long pb,
                                                out long curRightmostBucketId,
                                                sourceLastTouchedTicks,
                                                groupSourceBytes,
                                                isRightmostParent: tg.IsRightmostParent,
                                                prevAdjacentRightmostBucketId: tg.IsAdjacentToPrev ? prevRightmostBucketId : 0,
                                                rightBoundaryNodeId: tg.RightBoundaryNodeId,
                                                parentLevelOrder: tg.ParentLevelOrder,
                                                parentLevelOrderIndex: tg.ParentLevelOrderIndex,
                                                inheritedRightBoundaryNodeId: tg.InheritedRightBoundaryNodeId,
                                                parentContainerId: tg.ParentContainerId);
                                            prevRightmostBucketId = curRightmostBucketId;
                                            pendingSpillBytes += pb;
                                        }
                                        routedFullDescent = true;
                                    }
                                }
                            }
                        }
                        finally
                        {
                            upperLock.ExitRead();
                        }

                        if (routedFullDescent || depthTooShallow)
                        {
                            break;
                        }
                        if (attempt == MaxWarmRounds || !RecordWarmBatchIfProgress(missingPageIds, ref previouslyWarmed))
                        {
                            break;
                        }
                        await WarmKeyRouterNodesAsync(missingPageIds, ct);
                    }

                    if (!routedFullDescent)
                    {
                        directFallbackSlices = rootSlices;
                        directFallbackBytes = entry.EstimatedBytes;
                        directFallbackRows = count;
                    }
                }

                if (spillWork.Count > 0)
                {
                    var writtenPages = new List<BEpsilonBufferPageRef>[spillWork.Count];
                    var canceledPerWork = new long[spillWork.Count];
                    var actualBytesPerWork = new long[spillWork.Count];
                    var minKeysPerWork = _keyBoundPrefixLength > 0 ? new IDataValue[]?[spillWork.Count] : null;
                    var maxKeysPerWork = _keyBoundPrefixLength > 0 ? new IDataValue[]?[spillWork.Count] : null;
                    long canceledTotal = await SpillWorkInlineAsync(
                        spillWork,
                        writtenPages,
                        canceledPerWork,
                        actualBytesPerWork,
                        minKeysPerWork,
                        maxKeysPerWork,
                        allocator,
                        ct);
                    if (canceledTotal != 0)
                    {
                        Interlocked.Add(ref _totalStagedRows, -canceledTotal);
                        totalCanceled += canceledTotal;
                    }
                    _buckets.CommitSpilledPages(
                        spillWork,
                        writtenPages,
                        canceledPerWork,
                        actualBytesPerWork,
                        isFinalWatermarkFlush: false,
                        minKeysPerWork,
                        maxKeysPerWork);
                    committed = true;
                }

                if (directFallbackSlices != null && directFallbackSlices.Count > 0)
                {
                    var fbPages = new List<BEpsilonBufferPageRef>(4);
                    long tWrite = Stopwatch.GetTimestamp();
                    int written;
                    long canceled;
                    long actualBytes;
                    IDataValue[]? fbMinKey = null;
                    IDataValue[]? fbMaxKey = null;
                    bool fbUnbounded = false;
                    try
                    {
                        using var merger = new BEpsilonPageMerger(
                            null,
                            directFallbackSlices,
                            _columnCount,
                            _keyCol0,
                            _remainingCols,
                            _keepZeroWeightTombstones,
                            allocator);
                        int maxRowsPerPage = ComputeMaxRowsPerPage(directFallbackBytes, directFallbackRows);
                        if (_keyBoundPrefixLength > 0)
                        {
                            written = merger.WriteSortedDiskPages(
                                stores[0],
                                0,
                                maxRowsPerPage,
                                _bufferPageTargetBytes,
                                fbPages,
                                out canceled,
                                out actualBytes,
                                _keyBoundPrefixLength,
                                out fbMinKey,
                                out fbMaxKey,
                                ct);
                            fbUnbounded = fbMinKey == null || fbMaxKey == null;
                        }
                        else
                        {
                            written = merger.WriteSortedDiskPages(
                                stores[0],
                                0,
                                maxRowsPerPage,
                                _bufferPageTargetBytes,
                                fbPages,
                                out canceled,
                                out actualBytes,
                                ct);
                        }
                    }
                    catch
                    {
                        FreeRunPages(stores, fbPages);
                        throw;
                    }
                    BEpsilonStats.Add(ref BEpsilonStats.BufferPagesWritten, written);
                    BEpsilonStats.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
                    if (canceled != 0)
                    {
                        Interlocked.Add(ref _totalStagedRows, -canceled);
                        totalCanceled += canceled;
                    }
                    long remainingRows = Math.Max(0, directFallbackRows - canceled);
                    if (fbPages.Count > 0)
                    {
                        BEpsilonWorkItem fbItem = _keyBoundPrefixLength > 0
                            ? new BEpsilonBoundedWorkItem(fbPages, remainingRows, actualBytes, fbMinKey, fbMaxKey, fbUnbounded)
                            : new BEpsilonWorkItem(fbPages, remainingRows, actualBytes);
                        _buckets.EnqueueDirectItem(fbItem, isFinalWatermarkFlush: false);
                    }
                }
                return totalCanceled;
            }
            finally
            {
                if (!committed && (pendingSpillBytes > 0 || spillWork.Count > 0))
                {
                    long summedBytes = 0;
                    for (int i = 0; i < spillWork.Count; i++)
                    {
                        summedBytes += spillWork[i].MemBytes;
                    }
                    long rollbackBytes = Math.Max(pendingSpillBytes, summedBytes);
                    _buckets.RollbackPendingSpillBytes(rollbackBytes, spillWork);
                }
                entry.Dispose();
            }
        }

        private static List<(long NodeId, List<BEpsilonMemSlice> Slices, long Bytes)> GroupRoutedSlicesByChild(
            List<BEpsilonMemSlice> sourceSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> routed)
        {
            var result = new List<(long NodeId, List<BEpsilonMemSlice> Slices, long Bytes)>(8);
            var indexMap = new Dictionary<long, int>(8);
            for (int r = 0; r < routed.Count; r++)
            {
                var (inIdx, childId, _, relOff, len) = routed[r];
                var src = sourceSlices[inIdx];
                long sliceBytes = (long)len * src.Entry.AvgRowBytes;
                if (!indexMap.TryGetValue(childId, out int pos))
                {
                    pos = result.Count;
                    indexMap.Add(childId, pos);
                    result.Add((childId, new List<BEpsilonMemSlice>(4), 0));
                }
                var tuple = result[pos];
                tuple.Slices.Add(new BEpsilonMemSlice(src.Entry, src.Offset + relOff, len));
                result[pos] = (tuple.NodeId, tuple.Slices, tuple.Bytes + sliceBytes);
            }
            return result;
        }

        /// <summary>
        /// Stage 2: Continuous elevator producer with budget-bounded direct, hybrid partial Pass-1, and streaming merge.
        /// </summary>
        public async Task RunContinuousElevatorProducerAsync(
            ChannelWriter<BEpsilonChunkResult> chunkWriter,
            IMemoryAllocator allocator,
            CancellationToken ct,
            bool incrementalInFlightRelease = false)
        {
            Exception? prodErr = null;
            Task<PreparedBucket>? preparedTask = null;
            BEpsilonWorkItem? preparedItem = null;
            MultiJoinTreeWriter[]? stores = null;
            using var prepareCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            try
            {
                var firstItem = await _buckets.TakeNextBucketAsync(ct);
                if (firstItem == null)
                {
                    return;
                }

                stores = await EnsureBufferStoresAsync(allocator);
                while (firstItem.HeightAboveLeaves >= 2)
                {
                    await CascadeInternalWorkItemAsync(stores, firstItem, chunkWriter, allocator, ct);
                    firstItem = await _buckets.TakeNextBucketAsync(ct);
                    if (firstItem == null)
                    {
                        return;
                    }
                }

                try
                {
                    preparedItem = firstItem;
                    preparedTask = StartPrepareBucketOnScheduler(stores, firstItem, allocator, prepareCts.Token);
                }
                catch
                {
                    preparedItem = null;
                    try
                    {
                        FreeRunPages(stores, firstItem.Pages);
                    }
                    finally
                    {
                        _buckets.ReleaseInFlightBytes(firstItem.ByteSize, firstItem);
                    }
                    throw;
                }

                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var current = await preparedTask!;
                    preparedTask = null;
                    preparedItem = null;
                    bool currentOwned = true;
                    bool currentInFlightReleased = false;
                    long remainingReleaseBytes = current.ReleaseBytes;
                    try
                    {
                        // Skip lookahead double-buffering during watermark drains, above 50% budget, or when current's lease blocks next.
                        BEpsilonWorkItem? nextImmediate = TryBuildLookaheadFilter(current.LeasedMergeBytes, out var lookaheadFilter)
                            ? _buckets.TryTakeNextBucketForLookahead(in lookaheadFilter)
                            : null;
                        if (nextImmediate != null)
                        {
                            preparedTask = StartLookaheadPrepareOrCleanup(stores, nextImmediate, allocator, prepareCts.Token, out preparedItem);
                        }

                        bool emittedAny = false;
                        BEpsilonStats.Increment(ref BEpsilonStats.L1NodeFlushes);
                        int emitRows = ComputeEffectiveEmitChunkRows(current.WorkItem);
                        int emitMaxBytes = EffectiveEmitChunkMaxBytes;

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
                                allocator,
                                current.WorkItem?.Pages);
                            while (true)
                            {
                                ct.ThrowIfCancellationRequested();
                                var nextChunk = merger.ReadNextChunk(emitRows, _alignChunksToKeyOrder, _keyOrder, emitMaxBytes);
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
                                long chunkRelease = 0;
                                if (incrementalInFlightRelease && nextChunk.Chunk != null && remainingReleaseBytes > 1)
                                {
                                    chunkRelease = ComputeConservativePageRelease(merger.TotalSourceBytes, merger.ConsumedSourceBytes, remainingReleaseBytes);
                                }
                                var toSend = chunkRelease > 0
                                    ? new BEpsilonChunkResult(nextChunk.Chunk, nextChunk.CanceledRows, nextChunk.LastGroupContinues, chunkRelease)
                                    : nextChunk;
                                try
                                {
                                    await chunkWriter.WriteAsync(toSend, ct);
                                    remainingReleaseBytes -= chunkRelease;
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
                            await using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                                runs,
                                stores,
                                _columnCount,
                                _keyCol0,
                                _remainingCols,
                                _keepZeroWeightTombstones,
                                allocator,
                                ct,
                                _scheduler,
                                _spillWorkerBudget,
                                current.MaxPrefetchBytes);
                            while (true)
                            {
                                ct.ThrowIfCancellationRequested();
                                var nextChunk = await merger.ReadNextChunkAsync(emitRows, _alignChunksToKeyOrder, _keyOrder, ct, emitMaxBytes);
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
                                long chunkRelease = 0;
                                if (incrementalInFlightRelease && nextChunk.Chunk != null && remainingReleaseBytes > 1)
                                {
                                    chunkRelease = ComputeConservativePageRelease(merger.TotalSourceBytes, merger.ConsumedSourceBytes, remainingReleaseBytes);
                                }
                                var toSend = chunkRelease > 0
                                    ? new BEpsilonChunkResult(nextChunk.Chunk, nextChunk.CanceledRows, nextChunk.LastGroupContinues, chunkRelease)
                                    : nextChunk;
                                try
                                {
                                    await chunkWriter.WriteAsync(toSend, ct);
                                    remainingReleaseBytes -= chunkRelease;
                                }
                                catch
                                {
                                    nextChunk.Chunk?.Return();
                                    throw;
                                }
                            }
                        }

                        if (remainingReleaseBytes > 0 || current.WorkItem != null)
                        {
                            if (emittedAny)
                            {
                                if (_keyBoundPrefixLength > 0 && current.WorkItem != null)
                                {
                                    _buckets.EnqueuePendingCompletedItem(current.WorkItem);
                                }
                                await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, 0, false, remainingReleaseBytes), ct);
                                currentInFlightReleased = true;
                            }
                            else
                            {
                                _buckets.ReleaseInFlightBytes(remainingReleaseBytes, current.WorkItem);
                                currentInFlightReleased = true;
                            }
                        }
                    }
                    finally
                    {
                        try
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
                        finally
                        {
                            ReleaseMergeMemoryLease(current.LeasedMergeBytes);
                            if (!currentInFlightReleased && (remainingReleaseBytes > 0 || current.WorkItem != null))
                            {
                                _buckets.ReleaseInFlightBytes(remainingReleaseBytes, current.WorkItem);
                            }
                        }
                    }

                    if (preparedTask == null)
                    {
                        while (true)
                        {
                            var nextItem = await _buckets.TakeNextBucketAsync(ct);
                            if (nextItem == null)
                            {
                                goto ProducerDone;
                            }
                            if (nextItem.HeightAboveLeaves >= 2)
                            {
                                await CascadeInternalWorkItemAsync(stores, nextItem, chunkWriter, allocator, ct);
                                continue;
                            }
                            try
                            {
                                preparedItem = nextItem;
                                preparedTask = StartPrepareBucketOnScheduler(stores, nextItem, allocator, prepareCts.Token);
                            }
                            catch
                            {
                                preparedItem = null;
                                try
                                {
                                    FreeRunPages(stores, nextItem.Pages);
                                }
                                finally
                                {
                                    _buckets.ReleaseInFlightBytes(nextItem.ByteSize, nextItem);
                                }
                                throw;
                            }
                            break;
                        }
                    }
                }
            ProducerDone:;
            }
            catch (Exception ex)
            {
                prodErr = ex;
                throw;
            }
            finally
            {
                prepareCts.Cancel();
                if (preparedTask != null)
                {
                    long leftoverLease = 0;
                    long leftoverInFlightBytes = preparedItem?.ByteSize ?? 0;
                    BEpsilonWorkItem? leftoverItem = preparedItem;
                    try
                    {
                        var leftover = await preparedTask;
                        leftoverLease = leftover.LeasedMergeBytes;
                        leftoverInFlightBytes = leftover.ReleaseBytes;
                        leftoverItem = leftover.WorkItem ?? leftoverItem;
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
                    finally
                    {
                        ReleaseMergeMemoryLease(leftoverLease);
                        if (leftoverInFlightBytes > 0 || leftoverItem != null)
                        {
                            _buckets.ReleaseInFlightBytes(leftoverInFlightBytes, leftoverItem);
                        }
                    }
                }
                chunkWriter.TryComplete(prodErr);
            }
        }

        private interface IOuterProducerBucketPolicy
        {
            ValueTask<BEpsilonWorkItem?> TakeNextAsync(BEpsilonSiblingBuckets buckets, Action? onParkedIdle, CancellationToken ct);
            BEpsilonWorkItem? TryTakeLookahead(BEpsilonSiblingBuckets buckets, in BEpsilonLookaheadFilter filter);
        }

        private readonly struct OuterPreservedBucketPolicy : IOuterProducerBucketPolicy
        {
            public ValueTask<BEpsilonWorkItem?> TakeNextAsync(BEpsilonSiblingBuckets buckets, Action? onParkedIdle, CancellationToken ct)
                => buckets.TakeNextBucketOuterPreservedAsync(onParkedIdle, ct);

            public BEpsilonWorkItem? TryTakeLookahead(BEpsilonSiblingBuckets buckets, in BEpsilonLookaheadFilter filter)
                => buckets.TryTakeNextBucketForLookahead(in filter);
        }

        private readonly struct OuterNullableBucketPolicy : IOuterProducerBucketPolicy
        {
            public ValueTask<BEpsilonWorkItem?> TakeNextAsync(BEpsilonSiblingBuckets buckets, Action? onParkedIdle, CancellationToken ct)
                => buckets.TakeNextBucketOuterNullableAsync(onParkedIdle, ct);

            public BEpsilonWorkItem? TryTakeLookahead(BEpsilonSiblingBuckets buckets, in BEpsilonLookaheadFilter filter)
                => buckets.TryTakeNextBucketForLookaheadOuterNullable(in filter);
        }

        public Task RunContinuousElevatorProducerOuterAsync(
            ChannelWriter<BEpsilonChunkResult> chunkWriter,
            IMemoryAllocator allocator,
            bool drainIdleSubThreshold,
            Action? onProducerParkedIdle,
            CancellationToken ct,
            bool incrementalInFlightRelease = false)
        {
            return drainIdleSubThreshold
                ? RunContinuousElevatorProducerOuterCoreAsync<OuterNullableBucketPolicy>(chunkWriter, allocator, onProducerParkedIdle, ct, incrementalInFlightRelease)
                : RunContinuousElevatorProducerOuterCoreAsync<OuterPreservedBucketPolicy>(chunkWriter, allocator, onProducerParkedIdle, ct, incrementalInFlightRelease);
        }

        private async Task RunContinuousElevatorProducerOuterCoreAsync<TPolicy>(
            ChannelWriter<BEpsilonChunkResult> chunkWriter,
            IMemoryAllocator allocator,
            Action? onProducerParkedIdle,
            CancellationToken ct,
            bool incrementalInFlightRelease)
            where TPolicy : struct, IOuterProducerBucketPolicy
        {
            TPolicy policy = default;
            Exception? prodErr = null;
            Task<PreparedBucket>? preparedTask = null;
            BEpsilonWorkItem? preparedItem = null;
            MultiJoinTreeWriter[]? stores = null;
            using var prepareCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            try
            {
                var firstItem = await policy.TakeNextAsync(_buckets, onProducerParkedIdle, ct);
                if (firstItem == null)
                {
                    return;
                }

                stores = await EnsureBufferStoresAsync(allocator);
                while (firstItem.HeightAboveLeaves >= 2)
                {
                    await CascadeInternalWorkItemAsync(stores, firstItem, chunkWriter, allocator, ct);
                    firstItem = await policy.TakeNextAsync(_buckets, onProducerParkedIdle, ct);
                    if (firstItem == null)
                    {
                        return;
                    }
                }

                try
                {
                    preparedItem = firstItem;
                    preparedTask = StartPrepareBucketOnScheduler(stores, firstItem, allocator, prepareCts.Token);
                }
                catch
                {
                    preparedItem = null;
                    try
                    {
                        FreeRunPages(stores, firstItem.Pages);
                    }
                    finally
                    {
                        _buckets.ReleaseInFlightBytes(firstItem.ByteSize, firstItem);
                    }
                    throw;
                }

                while (true)
                {
                    ct.ThrowIfCancellationRequested();
                    var current = await preparedTask!;
                    preparedTask = null;
                    preparedItem = null;
                    bool currentOwned = true;
                    bool currentInFlightReleased = false;
                    long remainingReleaseBytes = current.ReleaseBytes;
                    try
                    {
                        BEpsilonWorkItem? nextImmediate = TryBuildLookaheadFilter(current.LeasedMergeBytes, out var lookaheadFilter)
                            ? policy.TryTakeLookahead(_buckets, in lookaheadFilter)
                            : null;
                        if (nextImmediate != null)
                        {
                            preparedTask = StartLookaheadPrepareOrCleanup(stores, nextImmediate, allocator, prepareCts.Token, out preparedItem);
                        }

                        bool emittedAny = false;
                        BEpsilonStats.Increment(ref BEpsilonStats.L1NodeFlushes);
                        int emitRows = ComputeEffectiveEmitChunkRows(current.WorkItem);
                        int emitMaxBytes = EffectiveEmitChunkMaxBytes;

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
                                allocator,
                                current.WorkItem?.Pages);
                            while (true)
                            {
                                ct.ThrowIfCancellationRequested();
                                var nextChunk = merger.ReadNextChunk(emitRows, _alignChunksToKeyOrder, _keyOrder, emitMaxBytes);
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
                                long chunkRelease = 0;
                                if (incrementalInFlightRelease && nextChunk.Chunk != null && remainingReleaseBytes > 1)
                                {
                                    chunkRelease = ComputeConservativePageRelease(merger.TotalSourceBytes, merger.ConsumedSourceBytes, remainingReleaseBytes);
                                }
                                var toSend = chunkRelease > 0
                                    ? new BEpsilonChunkResult(nextChunk.Chunk, nextChunk.CanceledRows, nextChunk.LastGroupContinues, chunkRelease)
                                    : nextChunk;
                                try
                                {
                                    await chunkWriter.WriteAsync(toSend, ct);
                                    remainingReleaseBytes -= chunkRelease;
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
                            await using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                                runs,
                                stores,
                                _columnCount,
                                _keyCol0,
                                _remainingCols,
                                _keepZeroWeightTombstones,
                                allocator,
                                ct,
                                _scheduler,
                                _spillWorkerBudget,
                                current.MaxPrefetchBytes);
                            while (true)
                            {
                                ct.ThrowIfCancellationRequested();
                                var nextChunk = await merger.ReadNextChunkAsync(emitRows, _alignChunksToKeyOrder, _keyOrder, ct, emitMaxBytes);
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
                                long chunkRelease = 0;
                                if (incrementalInFlightRelease && nextChunk.Chunk != null && remainingReleaseBytes > 1)
                                {
                                    chunkRelease = ComputeConservativePageRelease(merger.TotalSourceBytes, merger.ConsumedSourceBytes, remainingReleaseBytes);
                                }
                                var toSend = chunkRelease > 0
                                    ? new BEpsilonChunkResult(nextChunk.Chunk, nextChunk.CanceledRows, nextChunk.LastGroupContinues, chunkRelease)
                                    : nextChunk;
                                try
                                {
                                    await chunkWriter.WriteAsync(toSend, ct);
                                    remainingReleaseBytes -= chunkRelease;
                                }
                                catch
                                {
                                    nextChunk.Chunk?.Return();
                                    throw;
                                }
                            }
                        }

                        if (remainingReleaseBytes > 0 || current.WorkItem != null)
                        {
                            if (emittedAny)
                            {
                                if (_keyBoundPrefixLength > 0 && current.WorkItem != null)
                                {
                                    _buckets.EnqueuePendingCompletedItem(current.WorkItem);
                                }
                                await chunkWriter.WriteAsync(new BEpsilonChunkResult(null, 0, false, remainingReleaseBytes), ct);
                                currentInFlightReleased = true;
                            }
                            else
                            {
                                _buckets.ReleaseInFlightBytes(remainingReleaseBytes, current.WorkItem);
                                currentInFlightReleased = true;
                            }
                        }
                    }
                    finally
                    {
                        try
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
                        finally
                        {
                            ReleaseMergeMemoryLease(current.LeasedMergeBytes);
                            if (!currentInFlightReleased && (remainingReleaseBytes > 0 || current.WorkItem != null))
                            {
                                _buckets.ReleaseInFlightBytes(remainingReleaseBytes, current.WorkItem);
                            }
                        }
                    }

                    if (preparedTask == null)
                    {
                        while (true)
                        {
                            var nextItem = await policy.TakeNextAsync(_buckets, onProducerParkedIdle, ct);
                            if (nextItem == null)
                            {
                                goto ProducerDone;
                            }
                            if (nextItem.HeightAboveLeaves >= 2)
                            {
                                await CascadeInternalWorkItemAsync(stores, nextItem, chunkWriter, allocator, ct);
                                continue;
                            }
                            try
                            {
                                preparedItem = nextItem;
                                preparedTask = StartPrepareBucketOnScheduler(stores, nextItem, allocator, prepareCts.Token);
                            }
                            catch
                            {
                                preparedItem = null;
                                try
                                {
                                    FreeRunPages(stores, nextItem.Pages);
                                }
                                finally
                                {
                                    _buckets.ReleaseInFlightBytes(nextItem.ByteSize, nextItem);
                                }
                                throw;
                            }
                            break;
                        }
                    }
                }
            ProducerDone:;
            }
            catch (Exception ex)
            {
                prodErr = ex;
                throw;
            }
            finally
            {
                prepareCts.Cancel();
                if (preparedTask != null)
                {
                    long leftoverLease = 0;
                    long leftoverInFlightBytes = preparedItem?.ByteSize ?? 0;
                    BEpsilonWorkItem? leftoverItem = preparedItem;
                    try
                    {
                        var leftover = await preparedTask;
                        leftoverLease = leftover.LeasedMergeBytes;
                        leftoverInFlightBytes = leftover.ReleaseBytes;
                        leftoverItem = leftover.WorkItem ?? leftoverItem;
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
                    finally
                    {
                        ReleaseMergeMemoryLease(leftoverLease);
                        if (leftoverInFlightBytes > 0 || leftoverItem != null)
                        {
                            _buckets.ReleaseInFlightBytes(leftoverInFlightBytes, leftoverItem);
                        }
                    }
                }
                chunkWriter.TryComplete(prodErr);
            }
        }

        private static long ComputeRunMaxPageBytes(List<BEpsilonBufferPageRef> run)
        {
            long maxBytes = 0;
            for (int i = 0; i < run.Count; i++)
            {
                long pb = Math.Max(0, run[i].ByteSize);
                if (pb > maxBytes)
                {
                    maxBytes = pb;
                }
            }
            return maxBytes;
        }

        private void ComputeCompactionBudgets(
            long baseDirectBytes,
            long maxPass1BatchBytes,
            out bool useDynamicByteSlicing,
            out long effectiveBatchBytes,
            out long usableBatchBytes,
            out long activeBatchBudget,
            out int maxBatchRunsLimit)
        {
            useDynamicByteSlicing = maxPass1BatchBytes > baseDirectBytes;
            effectiveBatchBytes = useDynamicByteSlicing
                ? Math.Min(ProductionMaxDirectMergeBytes, maxPass1BatchBytes)
                : baseDirectBytes;
            long mergerOverhead = Math.Min(effectiveBatchBytes / 16, 64L * 1024);
            usableBatchBytes = Math.Max(MinEstimatedDirectPageBytes * 2L, effectiveBatchBytes - mergerOverhead);
            long waveReserve = Math.Min(
                usableBatchBytes / 8,
                (long)BEpsilonPageMerger.WavePrefetchMaxBufferedPages * EstimatePageNativeBytes(_bufferPageTargetBytes));
            activeBatchBudget = Math.Max(MinEstimatedDirectPageBytes * 2L, usableBatchBytes - waveReserve);
            maxBatchRunsLimit = useDynamicByteSlicing
                ? Math.Min(ProductionMaxMergeRamPages, (int)Math.Max(MaxMergeRamPages, activeBatchBudget / MinEstimatedDirectPageBytes))
                : MaxMergeRamPages;
        }

        private async Task<(List<List<BEpsilonBufferPageRef>> Runs, long Canceled)> ReduceSuperRunsAsync(
            MultiJoinTreeWriter[] stores,
            List<List<BEpsilonBufferPageRef>> runs,
            List<long> runMaxBytes,
            int mergeRamPages,
            int maxBatchRunsLimit,
            long usableBatchBytes,
            long activeBatchBudget,
            int maxRowsPerPage,
            IMemoryAllocator allocator,
            CancellationToken ct)
        {
            long totalCanceled = 0;
            while (runs.Count > mergeRamPages)
            {
                List<List<BEpsilonBufferPageRef>>? nextRuns = null;
                int rIdx = 0;
                int nextRunOutIdx = 0;
                try
                {
                    int nextCap = Math.Max(4, (runs.Count + mergeRamPages - 1) / mergeRamPages);
                    nextRuns = new List<List<BEpsilonBufferPageRef>>(nextCap);
                    var nextRunMaxBytes = new List<long>(nextCap);
                    while (rIdx < runs.Count)
                    {
                        ct.ThrowIfCancellationRequested();
                        int take = 0;
                        long sliceBytes = 0;
                        while (rIdx + take < runs.Count && take < maxBatchRunsLimit)
                        {
                            long pb = EstimatePageNativeBytes(runMaxBytes[rIdx + take]);
                            if (take >= 2 && sliceBytes + pb > activeBatchBudget)
                            {
                                break;
                            }
                            sliceBytes += pb;
                            take++;
                        }

                        var group = runs.GetRange(rIdx, take);
                        long singleMax = take == 1 ? runMaxBytes[rIdx] : 0;
                        rIdx += take;

                        if (group.Count == 1)
                        {
                            if (group[0].Count > 0)
                            {
                                nextRuns.Add(group[0]);
                                nextRunMaxBytes.Add(singleMax);
                            }
                            continue;
                        }

                        byte storeIdx = (byte)(nextRunOutIdx++ & 1);
                        var outRun = new List<BEpsilonBufferPageRef>(take * 4);
                        long slicePrefetchBytes = Math.Max(0, usableBatchBytes - sliceBytes);
                        long tWrite = Stopwatch.GetTimestamp();
                        try
                        {
                            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                                group,
                                stores,
                                _columnCount,
                                _keyCol0,
                                _remainingCols,
                                _keepZeroWeightTombstones,
                                allocator,
                                ct,
                                _scheduler,
                                _spillWorkerBudget,
                                slicePrefetchBytes))
                            {
                                var (writtenCount, canceledCount) = await merger.WriteSortedDiskPagesStreamingAsync(
                                    stores[storeIdx],
                                    storeIdx,
                                    maxRowsPerPage,
                                    _bufferPageTargetBytes,
                                    outRun,
                                    ct);
                                totalCanceled += canceledCount;
                                Interlocked.Add(ref _pass1PagesWritten, writtenCount);
                                BEpsilonStats.Add(ref BEpsilonStats.BufferPagesWritten, writtenCount);
                            }
                        }
                        catch
                        {
                            try { FreeRunPages(stores, outRun); } catch { }
                            throw;
                        }
                        BEpsilonStats.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
                        if (outRun.Count > 0)
                        {
                            nextRuns.Add(outRun);
                            nextRunMaxBytes.Add(ComputeRunMaxPageBytes(outRun));
                        }
                    }
                    runs = nextRuns;
                    runMaxBytes = nextRunMaxBytes;
                }
                catch
                {
                    for (int i = rIdx; i < runs.Count; i++)
                    {
                        try { FreeRunPages(stores, runs[i]); } catch { }
                    }
                    if (nextRuns != null)
                    {
                        for (int i = 0; i < nextRuns.Count; i++)
                        {
                            try { FreeRunPages(stores, nextRuns[i]); } catch { }
                        }
                    }
                    runs.Clear();
                    throw;
                }
            }

            return (runs, totalCanceled);
        }

        private async Task<(List<List<BEpsilonBufferPageRef>> Runs, long Canceled)> CompactRunsToSuperRunsAsync(
            MultiJoinTreeWriter[] stores,
            List<List<BEpsilonBufferPageRef>> inputRuns,
            long[] inputRunMaxPageBytes,
            int maxRowsPerPage,
            IMemoryAllocator allocator,
            CancellationToken ct,
            long maxPass1BatchBytes = 0)
        {
            Interlocked.Increment(ref _pass1Compactions);
            BEpsilonStats.Increment(ref BEpsilonStats.Pass1Compactions);
            int mergeRamPages = MaxMergeRamPages;
            long baseDirectBytes = (long)MaxMergeRamPages * _bufferPageTargetBytes;
            ComputeCompactionBudgets(
                baseDirectBytes,
                maxPass1BatchBytes,
                out _,
                out _,
                out long usableBatchBytes,
                out long activeBatchBudget,
                out int maxBatchRunsLimit);

            int initCap = Math.Max(4, (inputRuns.Count + mergeRamPages - 1) / mergeRamPages);
            var runs = new List<List<BEpsilonBufferPageRef>>(initCap);
            var runMaxBytes = new List<long>(initCap);
            long totalCanceled = 0;
            int consumed = 0;
            try
            {
                int outRunIdx = 0;
                while (consumed < inputRuns.Count)
                {
                    ct.ThrowIfCancellationRequested();
                    int take = 0;
                    long sliceBytes = 0;
                    bool anyMultiPageInSlice = false;
                    while (consumed + take < inputRuns.Count && take < maxBatchRunsLimit)
                    {
                        long pb = EstimatePageNativeBytes(inputRunMaxPageBytes[consumed + take]);
                        if (take >= 2 && sliceBytes + pb > activeBatchBudget)
                        {
                            break;
                        }
                        if (inputRuns[consumed + take].Count > 1)
                        {
                            anyMultiPageInSlice = true;
                        }
                        sliceBytes += pb;
                        take++;
                    }

                    var sliceRuns = inputRuns.GetRange(consumed, take);
                    long singleRunMax = take == 1 ? inputRunMaxPageBytes[consumed] : 0;
                    consumed += take;

                    if (sliceRuns.Count == 1)
                    {
                        if (sliceRuns[0].Count > 0)
                        {
                            runs.Add(sliceRuns[0]);
                            runMaxBytes.Add(singleRunMax);
                        }
                        continue;
                    }

                    byte storeIdx = (byte)(outRunIdx++ & 1);
                    var outRun = new List<BEpsilonBufferPageRef>(take * 2);
                    long tWrite = Stopwatch.GetTimestamp();
                    int written;
                    long canceled;

                    if (!anyMultiPageInSlice)
                    {
                        var singlePages = new List<BEpsilonBufferPageRef>(take);
                        for (int k = 0; k < sliceRuns.Count; k++)
                        {
                            if (sliceRuns[k].Count > 0)
                            {
                                singlePages.Add(sliceRuns[k][0]);
                            }
                        }
                        if (singlePages.Count == 0)
                        {
                            continue;
                        }
                        var loaded = await ReadPagesAsync(stores, singlePages, ct);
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
                            try { FreeRunPages(stores, outRun); } catch { }
                            throw;
                        }
                    }
                    else
                    {
                        long slicePrefetchBytes = Math.Max(0, usableBatchBytes - sliceBytes);
                        try
                        {
                            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                                sliceRuns,
                                stores,
                                _columnCount,
                                _keyCol0,
                                _remainingCols,
                                _keepZeroWeightTombstones,
                                allocator,
                                ct,
                                _scheduler,
                                _spillWorkerBudget,
                                slicePrefetchBytes))
                            {
                                (written, canceled) = await merger.WriteSortedDiskPagesStreamingAsync(
                                    stores[storeIdx],
                                    storeIdx,
                                    maxRowsPerPage,
                                    _bufferPageTargetBytes,
                                    outRun,
                                    ct);
                            }
                        }
                        catch
                        {
                            try { FreeRunPages(stores, outRun); } catch { }
                            throw;
                        }
                    }

                    Interlocked.Add(ref _pass1PagesWritten, written);
                    BEpsilonStats.Add(ref BEpsilonStats.BufferPagesWritten, written);
                    BEpsilonStats.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
                    totalCanceled += canceled;
                    if (outRun.Count > 0)
                    {
                        runs.Add(outRun);
                        runMaxBytes.Add(ComputeRunMaxPageBytes(outRun));
                    }
                }

                // Multi-pass reduction if extreme input still produced > MaxMergeRamPages super-runs, sliced by activeBatchBudget.
                var (reducedRuns, reducedCanceled) = await ReduceSuperRunsAsync(
                    stores,
                    runs,
                    runMaxBytes,
                    mergeRamPages,
                    maxBatchRunsLimit,
                    usableBatchBytes,
                    activeBatchBudget,
                    maxRowsPerPage,
                    allocator,
                    ct);
                return (reducedRuns, totalCanceled + reducedCanceled);
            }
            catch
            {
                for (int i = consumed; i < inputRuns.Count; i++)
                {
                    try { FreeRunPages(stores, inputRuns[i]); } catch { }
                }
                for (int i = 0; i < runs.Count; i++)
                {
                    try { FreeRunPages(stores, runs[i]); } catch { }
                }
                throw;
            }
        }

        private async Task<(List<List<BEpsilonBufferPageRef>> Runs, long Canceled)> CompactPagesToRunsAsync(
            MultiJoinTreeWriter[] stores,
            List<BEpsilonBufferPageRef> inputPages,
            long itemByteSize,
            int maxRowsPerPage,
            IMemoryAllocator allocator,
            CancellationToken ct,
            long maxPass1BatchBytes = 0)
        {
            Interlocked.Increment(ref _pass1Compactions);
            BEpsilonStats.Increment(ref BEpsilonStats.Pass1Compactions);
            int mergeRamPages = MaxMergeRamPages;
            long baseDirectBytes = (long)MaxMergeRamPages * _bufferPageTargetBytes;
            ComputeCompactionBudgets(
                baseDirectBytes,
                maxPass1BatchBytes,
                out bool useDynamicByteSlicing,
                out long effectiveBatchBytes,
                out long usableBatchBytes,
                out long activeBatchBudget,
                out int maxBatchRunsLimit);
            int maxBatchPagesLimit = useDynamicByteSlicing
                ? Math.Min(ProductionMaxMergeRamPages, (int)Math.Max(mergeRamPages, effectiveBatchBytes / MinEstimatedDirectPageBytes))
                : mergeRamPages;
            int maxBatchPages = maxBatchPagesLimit;
            if (!useDynamicByteSlicing && itemByteSize > baseDirectBytes && inputPages.Count > 2)
            {
                long avgPageBytes = Math.Max(1, itemByteSize / inputPages.Count);
                maxBatchPages = (int)Math.Clamp(baseDirectBytes / avgPageBytes, 2, mergeRamPages);
            }
            int initCap = Math.Max(4, (inputPages.Count + Math.Max(1, maxBatchPages) - 1) / Math.Max(1, maxBatchPages));
            var runs = new List<List<BEpsilonBufferPageRef>>(initCap);
            var runMaxBytes = new List<long>(initCap);
            long totalCanceled = 0;
            int consumed = 0;
            try
            {
                int runIdx = 0;
                while (consumed < inputPages.Count)
                {
                    ct.ThrowIfCancellationRequested();
                    int take;
                    if (useDynamicByteSlicing)
                    {
                        take = 0;
                        long sliceBytes = 0;
                        while (consumed + take < inputPages.Count && take < maxBatchPagesLimit)
                        {
                            long pb = Math.Max(MinEstimatedDirectPageBytes, Math.Max(0, inputPages[consumed + take].ByteSize));
                            if (take >= 2 && sliceBytes + pb > effectiveBatchBytes)
                            {
                                break;
                            }
                            sliceBytes += pb;
                            take++;
                        }
                    }
                    else
                    {
                        take = Math.Min(maxBatchPages, inputPages.Count - consumed);
                    }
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
                        try { FreeRunPages(stores, outRun); } catch { }
                        throw;
                    }
                    Interlocked.Add(ref _pass1PagesWritten, written);
                    BEpsilonStats.Add(ref BEpsilonStats.BufferPagesWritten, written);
                    BEpsilonStats.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
                    totalCanceled += canceled;
                    if (outRun.Count > 0)
                    {
                        runs.Add(outRun);
                        runMaxBytes.Add(ComputeRunMaxPageBytes(outRun));
                    }
                }

                // Multi-pass reduction if extreme input still produced > MaxMergeRamPages runs.
                var (reducedRuns, reducedCanceled) = await ReduceSuperRunsAsync(
                    stores,
                    runs,
                    runMaxBytes,
                    mergeRamPages,
                    maxBatchRunsLimit,
                    usableBatchBytes,
                    activeBatchBudget,
                    maxRowsPerPage,
                    allocator,
                    ct);
                return (reducedRuns, totalCanceled + reducedCanceled);
            }
            catch
            {
                for (int i = consumed; i < inputPages.Count; i++)
                {
                    var pr = inputPages[i];
                    try { stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId); } catch { }
                }
                for (int i = 0; i < runs.Count; i++)
                {
                    try { FreeRunPages(stores, runs[i]); } catch { }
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

        private static void ClearBufferStoreTempAllocations(MultiJoinTreeWriter[]? stores, bool throwOnError)
        {
            if (stores == null)
            {
                return;
            }
            Exception? firstError = null;
            for (int i = 0; i < stores.Length; i++)
            {
                try
                {
                    stores[i].Staging.ClearBufferTempAllocations();
                }
                catch (Exception ex)
                {
                    firstError ??= ex;
                }
            }
            if (throwOnError && firstError != null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(firstError);
            }
        }

        public void ClearIdleBufferTempAllocations()
        {
            ClearBufferStoreTempAllocations(_bufferStores, throwOnError: false);
        }

        public void ResetForNextWatermark()
        {
            var stores = _bufferStores;
            _buckets.FreeAllPages(stores);
            _buckets.ResetForNextWatermark();
            Volatile.Write(ref _totalStagedRows, 0);
            ClearBufferStoreTempAllocations(stores, throwOnError: true);
        }

        public async Task ClearOnAbortAsync()
        {
            var stores = _bufferStores;
            Exception? firstError = null;
            try
            {
                _buckets.FreeAllPages(stores);
            }
            catch (Exception ex)
            {
                firstError ??= ex;
            }
            Volatile.Write(ref _totalStagedRows, 0);
            if (stores != null)
            {
                for (int i = 0; i < stores.Length; i++)
                {
                    try
                    {
                        await stores[i].Tree.Clear();
                    }
                    catch (Exception ex)
                    {
                        firstError ??= ex;
                    }
                    finally
                    {
                        try
                        {
                            stores[i].Staging.ClearBufferTempAllocations();
                        }
                        catch (Exception ex)
                        {
                            firstError ??= ex;
                        }
                    }
                }
            }
            if (firstError != null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(firstError);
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
            try
            {
                _buckets.FreeAllPages(stores);
            }
            catch
            {
                // Suppress page-free errors during disposal so temp buffers on all stores are still released.
            }
            Volatile.Write(ref _totalStagedRows, 0);
            ClearBufferStoreTempAllocations(stores, throwOnError: false);
            return ValueTask.CompletedTask;
        }

        internal static Task<MultiJoinTreeWriter> OpenBufferStoreAsync(
            IStateManagerClient client,
            string bufferStoreName,
            List<int> keyOrder,
            int columnCount,
            IMemoryAllocator allocator,
            int pageSizeBytes = 0)
        {
            return MultiJoinInputState.CreateWriter(
                client,
                bufferStoreName,
                keyOrder,
                columnCount,
                allocator,
                ephemeral: true,
                pageSizeBytes: pageSizeBytes,
                useOverlappedBufferReads: true,
                padForMutation: false);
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
                stores[i] = await OpenBufferStoreAsync(
                    _client,
                    $"{_namePrefix}_pages_{i}",
                    _keyOrder,
                    _columnCount,
                    allocator,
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
                BEpsilonStats.Add(ref BEpsilonStats.RouteTicks, Stopwatch.GetTimestamp() - tRoute);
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
                BEpsilonStats.Add(ref BEpsilonStats.RouteTicks, Stopwatch.GetTimestamp() - tRoute);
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

            BEpsilonStats.Add(ref BEpsilonStats.BufferPagesWritten, pagesWritten);
            BEpsilonStats.Add(ref BEpsilonStats.BufferWriteTicks, Stopwatch.GetTimestamp() - tWrite);
            return totalCanceled;
        }

        internal static bool AllStoresSupportBatchBufferPageRead(MultiJoinTreeWriter[] stores)
        {
            if (stores.Length == 0)
            {
                return false;
            }
            for (int s = 0; s < stores.Length; s++)
            {
                if (!stores[s].Staging.SupportsBatchBufferPageRead)
                {
                    return false;
                }
            }
            return true;
        }

        internal static async ValueTask ReadBufferPagesDirectBatchAsync(
            MultiJoinTreeWriter[] stores,
            List<BEpsilonBufferPageRef> pageRefs,
            BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] loaded,
            CancellationToken ct)
        {
            ArgumentNullException.ThrowIfNull(loaded);
            int n = pageRefs.Count;
            if (loaded.Length < n)
            {
                throw new ArgumentException("Results array is smaller than pageRefs count.", nameof(loaded));
            }
            if (n == 0)
            {
                return;
            }
            Array.Clear(loaded, 0, n);
            ct.ThrowIfCancellationRequested();

            byte firstStoreIdx = pageRefs[0].StoreIdx;
            bool isSingleStore = true;
            for (int i = 1; i < n; i++)
            {
                if (pageRefs[i].StoreIdx != firstStoreIdx)
                {
                    isSingleStore = false;
                    break;
                }
            }

            if (isSingleStore)
            {
                // Single-store fast path: direct batch read without multi-store fan-out arrays.
                var pageIds = ArrayPool<long>.Shared.Rent(n);
                try
                {
                    for (int i = 0; i < n; i++)
                    {
                        pageIds[i] = pageRefs[i].PageId;
                    }
                    await stores[firstStoreIdx].Staging.ReadAndFreeBufferPagesDirectBatchAsync(
                        pageIds.AsMemory(0, n),
                        loaded,
                        ct).ConfigureAwait(false);
                    for (int i = 0; i < n; i++)
                    {
                        if (!loaded[i].HasValue)
                        {
                            throw new InvalidOperationException($"Batch buffer read returned null for page id {pageIds[i]}.");
                        }
                    }
                }
                catch
                {
                    for (int i = 0; i < n; i++)
                    {
                        if (loaded[i].HasValue)
                        {
                            loaded[i]!.Value.Dispose();
                            loaded[i] = null;
                        }
                    }
                    throw;
                }
                finally
                {
                    ArrayPool<long>.Shared.Return(pageIds);
                }
                return;
            }

            // Multi-store path: submit per-store batch reads concurrently and enforce all-or-nothing cleanup on fault.
            int storeCount = stores.Length;
            var counts = new int[storeCount];
            for (int i = 0; i < n; i++)
            {
                counts[pageRefs[i].StoreIdx]++;
            }
            var pageIdArrays = new long[]?[storeCount];
            var slotArrays = new int[]?[storeCount];
            var resultArrays = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[]?[storeCount];
            var cursors = new int[storeCount];
            var tasks = new Task?[storeCount];
            Exception? firstFault = null;

            try
            {
                for (int s = 0; s < storeCount; s++)
                {
                    int c = counts[s];
                    if (c > 0)
                    {
                        pageIdArrays[s] = ArrayPool<long>.Shared.Rent(c);
                        slotArrays[s] = ArrayPool<int>.Shared.Rent(c);
                        var resArr = ArrayPool<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?>.Shared.Rent(c);
                        Array.Clear(resArr, 0, c);
                        resultArrays[s] = resArr;
                    }
                }

                for (int i = 0; i < n; i++)
                {
                    var pr = pageRefs[i];
                    int s = pr.StoreIdx;
                    int pos = cursors[s]++;
                    pageIdArrays[s]![pos] = pr.PageId;
                    slotArrays[s]![pos] = i;
                }

                for (int s = 0; s < storeCount; s++)
                {
                    int c = counts[s];
                    if (c == 0)
                    {
                        continue;
                    }
                    try
                    {
                        var vt = stores[s].Staging.ReadAndFreeBufferPagesDirectBatchAsync(
                            pageIdArrays[s]!.AsMemory(0, c),
                            resultArrays[s]!,
                            ct);
                        if (vt.IsCompletedSuccessfully)
                        {
                            vt.GetAwaiter().GetResult();
                        }
                        else
                        {
                            tasks[s] = vt.AsTask();
                        }
                    }
                    catch (Exception ex)
                    {
                        firstFault ??= ex;
                        break;
                    }
                }

                for (int s = 0; s < storeCount; s++)
                {
                    var t = tasks[s];
                    if (t != null)
                    {
                        try
                        {
                            await t.ConfigureAwait(false);
                        }
                        catch (Exception ex)
                        {
                            firstFault ??= ex;
                        }
                    }
                }

                if (firstFault != null)
                {
                    ExceptionDispatchInfo.Throw(firstFault);
                }
                ct.ThrowIfCancellationRequested();

                for (int s = 0; s < storeCount; s++)
                {
                    int c = counts[s];
                    if (c == 0)
                    {
                        continue;
                    }
                    var resArr = resultArrays[s]!;
                    for (int k = 0; k < c; k++)
                    {
                        if (!resArr[k].HasValue)
                        {
                            throw new InvalidOperationException($"Batch buffer read returned null for page id {pageIdArrays[s]![k]}.");
                        }
                    }
                }

                for (int s = 0; s < storeCount; s++)
                {
                    int c = counts[s];
                    if (c == 0)
                    {
                        continue;
                    }
                    var resArr = resultArrays[s]!;
                    var slotArr = slotArrays[s]!;
                    for (int k = 0; k < c; k++)
                    {
                        loaded[slotArr[k]] = resArr[k];
                        resArr[k] = null;
                    }
                }
            }
            finally
            {
                for (int s = 0; s < storeCount; s++)
                {
                    int c = counts[s];
                    var resArr = resultArrays[s];
                    if (resArr != null)
                    {
                        for (int k = 0; k < c; k++)
                        {
                            if (resArr[k].HasValue)
                            {
                                resArr[k]!.Value.Dispose();
                                resArr[k] = null;
                            }
                        }
                        ArrayPool<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?>.Shared.Return(resArr);
                    }
                    if (pageIdArrays[s] != null)
                    {
                        ArrayPool<long>.Shared.Return(pageIdArrays[s]!);
                    }
                    if (slotArrays[s] != null)
                    {
                        ArrayPool<int>.Shared.Return(slotArrays[s]!);
                    }
                }
            }
        }

        private async Task<List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>> ReadPagesAsync(
            MultiJoinTreeWriter[] stores,
            List<BEpsilonBufferPageRef> pageRefs,
            CancellationToken ct)
        {
            long tRead = Stopwatch.GetTimestamp();
            int n = pageRefs.Count;
            if (n == 0)
            {
                return new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(0);
            }

            var loaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[n];
            try
            {
                if (n >= 2 && AllStoresSupportBatchBufferPageRead(stores))
                {
                    // Native kernel-async batch read with global LBA sort and sliding window.
                    await ReadBufferPagesDirectBatchAsync(stores, pageRefs, loaded, ct).ConfigureAwait(false);
                }
                else
                {
                    int maxDesired = n >= 4
                        ? Math.Min(n, Math.Clamp(Environment.ProcessorCount, 1, 4))
                        : 1;
                    int schedMax = _scheduler.MaximumConcurrencyLevel;
                    if (schedMax > 0 && schedMax < maxDesired)
                    {
                        maxDesired = schedMax;
                    }
                    var budget = _spillWorkerBudget;
                    int extraAcquired = maxDesired > 1 ? budget.TryAcquire(maxDesired - 1) : 0;
                    int workerCount = 1 + extraAcquired;

                    try
                    {
                        if (workerCount <= 1)
                        {
                            for (int i = 0; i < n; i++)
                            {
                                ct.ThrowIfCancellationRequested();
                                var pr = pageRefs[i];
                                loaded[i] = await stores[pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId);
                            }
                        }
                        else
                        {
                            using var readCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                            Exception? firstFault = null;
                            int nextIdx = -1;
                            var workers = new List<Task>(workerCount);
                            try
                            {
                                for (int w = 0; w < workerCount; w++)
                                {
                                    workers.Add(Task.Factory.StartNew(async () =>
                                    {
                                        try
                                        {
                                            while (!readCts.IsCancellationRequested)
                                            {
                                                int idx = Interlocked.Increment(ref nextIdx);
                                                if (idx >= n)
                                                {
                                                    break;
                                                }
                                                var pr = pageRefs[idx];
                                                loaded[idx] = await stores[pr.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pr.PageId).ConfigureAwait(false);
                                            }
                                        }
                                        catch (OperationCanceledException) when (readCts.IsCancellationRequested && !ct.IsCancellationRequested)
                                        {
                                        }
                                        catch (Exception ex)
                                        {
                                            if (ex is not OperationCanceledException || !ct.IsCancellationRequested)
                                            {
                                                Interlocked.CompareExchange(ref firstFault, ex, null);
                                            }
                                            try { readCts.Cancel(); } catch (ObjectDisposedException) { }
                                            throw;
                                        }
                                    }, CancellationToken.None, TaskCreationOptions.None, _scheduler).Unwrap());
                                }
                            }
                            catch
                            {
                                try { readCts.Cancel(); } catch (ObjectDisposedException) { }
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
                                var fault = Volatile.Read(ref firstFault);
                                if (fault != null)
                                {
                                    ExceptionDispatchInfo.Throw(fault);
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

                var results = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(n);
                for (int i = 0; i < n; i++)
                {
                    results.Add(loaded[i]!.Value);
                    loaded[i] = null;
                }
                BEpsilonStats.Add(ref BEpsilonStats.BufferPagesRead, n);
                BEpsilonStats.Add(ref BEpsilonStats.BufferReadTicks, Stopwatch.GetTimestamp() - tRead);
                return results;
            }
            catch
            {
                for (int i = 0; i < n; i++)
                {
                    if (loaded[i].HasValue)
                    {
                        loaded[i]!.Value.Dispose();
                        loaded[i] = null;
                    }
                    else
                    {
                        var pr = pageRefs[i];
                        try
                        {
                            stores[pr.StoreIdx].Staging.FreeBufferPageDirect(pr.PageId);
                        }
                        catch
                        {
                            // Continue cleaning up remaining pages; primary exception is rethrown.
                        }
                    }
                }
                throw;
            }
        }

        internal const long LevelOrderGapMarker = long.MinValue;

        private static void AppendLevelOrderChildren(
            List<long> nextLevelOrder,
            List<long> orderedChildren,
            bool hasGapBefore)
        {
            if (nextLevelOrder.Count > 0 && hasGapBefore)
            {
                nextLevelOrder.Add(LevelOrderGapMarker);
            }
            nextLevelOrder.AddRange(orderedChildren);
        }

        private static int FindNextLevelOrderIndex(List<long> levelOrder, ref int cursor, long bucketId)
        {
            for (int i = cursor; i < levelOrder.Count; i++)
            {
                if (levelOrder[i] == bucketId)
                {
                    cursor = i + 1;
                    return i;
                }
            }
            return -2;
        }

        private static List<T> OrderByChildren<T>(List<T> items, List<long> orderedChildren, Func<T, long> keySelector)
        {
            if (items.Count <= 1 || orderedChildren.Count == 0)
            {
                return items;
            }
            var map = new Dictionary<long, T>(items.Count);
            for (int i = 0; i < items.Count; i++)
            {
                map[keySelector(items[i])] = items[i];
            }
            var sorted = new List<T>(items.Count);
            for (int i = 0; i < orderedChildren.Count; i++)
            {
                if (map.Remove(orderedChildren[i], out var item))
                {
                    sorted.Add(item);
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
            var order = _comparer.Order;
            var sortCols = new IColumn[order.Length];
            for (int i = 0; i < sortCols.Length; i++)
            {
                sortCols[i] = batch.Columns[order[i]];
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
