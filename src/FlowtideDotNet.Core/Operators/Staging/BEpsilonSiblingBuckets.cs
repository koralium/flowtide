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
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using System.Diagnostics;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Evaluates whether a candidate bucket should be stolen for lookahead preparation without mutating scheduler state.
    /// </summary>
    internal readonly struct BEpsilonLookaheadFilter
    {
        public readonly long BaseDirectBytes;
        public readonly long MinEstimatedDirectPageBytes;
        public readonly int MaxDirectMergePages;
        public readonly long MaxDirectMergeBytes;
        public readonly int MinHybridPages;
        public readonly long AvailableNowBytes;
        public readonly long AvailableAfterCurrentBytes;
        public readonly long HybridAvailableNowBytes;
        public readonly long HybridAvailableAfterCurrentBytes;
        public readonly bool CheckMergeBudget;
        public readonly bool RejectInternalCascades;

        public BEpsilonLookaheadFilter(
            bool rejectInternalCascades,
            bool checkMergeBudget = false,
            long baseDirectBytes = 0,
            long minEstimatedDirectPageBytes = 0,
            int maxDirectMergePages = 1024,
            long maxDirectMergeBytes = 128L * 1024 * 1024,
            int minHybridPages = 34,
            long availableNowBytes = 0,
            long availableAfterCurrentBytes = 0,
            long hybridAvailableNowBytes = -1,
            long hybridAvailableAfterCurrentBytes = -1)
        {
            RejectInternalCascades = rejectInternalCascades;
            CheckMergeBudget = checkMergeBudget;
            BaseDirectBytes = baseDirectBytes;
            MinEstimatedDirectPageBytes = minEstimatedDirectPageBytes;
            MaxDirectMergePages = maxDirectMergePages;
            MaxDirectMergeBytes = maxDirectMergeBytes;
            MinHybridPages = minHybridPages;
            AvailableNowBytes = availableNowBytes;
            AvailableAfterCurrentBytes = availableAfterCurrentBytes;
            HybridAvailableNowBytes = hybridAvailableNowBytes >= 0 ? hybridAvailableNowBytes : availableNowBytes;
            HybridAvailableAfterCurrentBytes = hybridAvailableAfterCurrentBytes >= 0 ? hybridAvailableAfterCurrentBytes : availableAfterCurrentBytes;
        }

        public bool CanAccept(int heightAboveLeaves, int pageCount, long byteSize)
        {
            if (RejectInternalCascades && heightAboveLeaves >= 2)
            {
                return false;
            }
            if (!CheckMergeBudget || pageCount <= 1)
            {
                return true;
            }
            long estimatedDirectBytes = Math.Max(byteSize, (long)pageCount * MinEstimatedDirectPageBytes);
            if (estimatedDirectBytes <= BaseDirectBytes)
            {
                return true;
            }
            // Defer when releasing current unblocks a full direct merge that is currently blocked.
            bool fullDirectEligible = pageCount <= MaxDirectMergePages && estimatedDirectBytes <= MaxDirectMergeBytes;
            if (fullDirectEligible)
            {
                long directExtra = estimatedDirectBytes - BaseDirectBytes;
                if (directExtra <= AvailableNowBytes)
                {
                    return true;
                }
                if (directExtra <= AvailableAfterCurrentBytes)
                {
                    return false;
                }
            }
            // When full direct cannot succeed even after current releases, defer if releasing current enables Hybrid Partial Pass-1.
            if (pageCount > MinHybridPages &&
                HybridAvailableNowBytes < BaseDirectBytes &&
                HybridAvailableAfterCurrentBytes >= BaseDirectBytes &&
                MaxDirectMergeBytes - BaseDirectBytes >= BaseDirectBytes)
            {
                return false;
            }
            return true;
        }
    }

    /// <summary>
    /// Thread-safe sibling-group bucket manager and continuous elevator-sweep scheduler for B-epsilon Tier-3 staging.
    ///
    /// Lock ordering invariant: whenever both locks are needed, callers ALWAYS acquire the coordinator's l1Lock
    /// before entering <see cref="BEpsilonSiblingBuckets"/>'s internal <c>_bufLock</c>. Stage 2 never acquires l1Lock;
    /// Stage 3 acquires <c>_bufLock</c> only after releasing or while holding l1Lock cleanly via <see cref="ReleasePartialInFlightBytes"/>.
    /// </summary>
    internal sealed class BEpsilonSiblingBuckets
    {
        private const long DefaultMaxGroupFlushBytes = 12L * 1024 * 1024;
        private const long DefaultMaxTotalBufferedBytes = 6144L * 1024 * 1024;
        private const long MaxDynamicTotalBufferedBytes = 256L * 1024 * 1024 * 1024;
        private const int MaxConsecutiveUpperPinnedSlicesUnderBackpressure = 8;
        private const int SmallCapMaxL2PinnedSlicesUnderBackpressure = 4;

        internal Func<long>? TimestampProviderForTests;

        private long NowTicks() => TimestampProviderForTests?.Invoke() ?? Stopwatch.GetTimestamp();
        private long GetMinIdleL1Bytes(BEpsilonBucket nb)
        {
            if (_l1FlushBytes >= 1L * 1024 * 1024)
            {
                long thresh = nb.FlushThresholdBytes > 0 ? nb.FlushThresholdBytes : _l1FlushBytes;
                return Math.Max(_bufferPageTargetBytes * 2L, thresh / 2);
            }
            return Math.Max(1, _l1FlushBytes / 4);
        }
        private void GetInternalCascadeThresholds(
            long effectiveCap,
            long maxDirectBytes,
            long safeDirectL1Bytes,
            out bool hasDirectHeadroom,
            out long minIdleInternalBytes,
            out long productionL2ReadyBytes)
        {
            long baseDirectBytes = (long)BEpsilonTreeStage.MaxMergeRamPages * _bufferPageTargetBytes;
            bool productionScale = _l1FlushBytes >= 1L * 1024 * 1024;
            hasDirectHeadroom = productionScale &&
                                maxDirectBytes >= baseDirectBytes * 2 &&
                                safeDirectL1Bytes < maxDirectBytes;
            if (_internalFlushBytes >= 1L * 1024 * 1024)
            {
                long baseIdle = Math.Max(_bufferPageTargetBytes * 4L, _internalFlushBytes / 4);
                if (hasDirectHeadroom)
                {
                    long halfCap = effectiveCap / 2;
                    long largeIdle = Math.Max(_internalFlushBytes * 16L, safeDirectL1Bytes * 8L);
                    if (largeIdle <= halfCap)
                    {
                        long largeReady = Math.Max(_internalFlushBytes * 24L, safeDirectL1Bytes * 12L);
                        minIdleInternalBytes = largeIdle;
                        productionL2ReadyBytes = Math.Min(largeReady, halfCap);
                        return;
                    }
                }
                minIdleInternalBytes = baseIdle;
                productionL2ReadyBytes = 0;
                return;
            }
            minIdleInternalBytes = Math.Max(1, Math.Min(_internalFlushBytes / 4, _l1FlushBytes));
            productionL2ReadyBytes = 0;
        }

        private readonly long _l1FlushBytes;
        private readonly long _internalFlushBytes;
        private readonly long _maxGroupFlushBytes;
        private readonly long _globalMaxBufferedBytes;
        private readonly int _bufferPageTargetBytes;
        private readonly bool _trackKeyBounds;
        private readonly Func<long>? _mergeBudgetProvider;

        private readonly object _bufLock = new();
        private readonly Dictionary<long, BEpsilonBucket> _buckets = new();
        private readonly Dictionary<long, BEpsilonBucket> _childToGroup = new();
        private readonly Dictionary<BEpsilonBucket, int> _lastIndexByBucketScratch = new();
        private readonly List<long> _orderedGroupIds = new();
        private readonly Queue<BEpsilonWorkItem> _directQueue = new();
        private List<BEpsilonWorkItem>? _inFlightItems;

        private long _nextGroupId = 1;
        private long _totalBufferedBytes;
        private long _inFlightBytes;
        private long _spaceWakeLiveBytes;
        private long _dynamicMaxBufferedBytes = DefaultMaxTotalBufferedBytes;
        private int _liveInternalBucketCount;
        private int _elevatorCursor;
        private long _pinnedInternalCascadeBucketId;
        private long _pinnedInternalCascadeInitialBytes;
        private int _pinnedInternalBackpressureSlices;
        private volatile bool _drainingToWatermark;
        private TaskCompletionSource<bool>? _drainWakeTcs;
        private TaskCompletionSource<bool>? _spaceWakeTcs;
        private TaskCompletionSource<bool>? _inFlightDoneTcs;
        private Queue<BEpsilonWorkItem>? _pendingCompletedItems;

        public BEpsilonSiblingBuckets(long l1FlushBytes, long globalMaxBufferedBytes, int bufferPageTargetBytes, bool trackKeyBounds = false, long maxGroupFlushBytes = 0, long internalFlushBytes = 0, Func<long>? mergeBudgetProvider = null)
        {
            _l1FlushBytes = Math.Max(1, l1FlushBytes);
            _maxGroupFlushBytes = maxGroupFlushBytes > 0 ? Math.Max(_l1FlushBytes, maxGroupFlushBytes) : Math.Max(_l1FlushBytes, DefaultMaxGroupFlushBytes);
            _internalFlushBytes = internalFlushBytes > 0
                ? Math.Max(_l1FlushBytes, internalFlushBytes)
                : Math.Max(_l1FlushBytes * 4, _maxGroupFlushBytes);
            _globalMaxBufferedBytes = globalMaxBufferedBytes;
            _bufferPageTargetBytes = Math.Max(1024, bufferPageTargetBytes);
            _trackKeyBounds = trackKeyBounds;
            _mergeBudgetProvider = mergeBudgetProvider;
        }

        private long GetMaxDirectMergeBytes(long mergeBudget)
        {
            long baseDirectBytes = (long)BEpsilonTreeStage.MaxMergeRamPages * _bufferPageTargetBytes;
            if (_bufferPageTargetBytes < BEpsilonTreeStage.MinProductionDirectMergePageTargetBytes)
            {
                return Math.Min(BEpsilonTreeStage.ProductionMaxDirectMergeBytes, baseDirectBytes);
            }
            long pageCapped = (long)BEpsilonTreeStage.ProductionMaxMergeRamPages * _bufferPageTargetBytes;
            long budgetCapped = mergeBudget > long.MaxValue - baseDirectBytes ? long.MaxValue : baseDirectBytes + mergeBudget;
            return Math.Min(BEpsilonTreeStage.ProductionMaxDirectMergeBytes, Math.Min(pageCapped, budgetCapped));
        }

        private long GetSafeDirectL1Bytes(long maxDirectBytes)
        {
            if (_l1FlushBytes >= 1L * 1024 * 1024)
            {
                long target = (maxDirectBytes * 3L) / 4L;
                return Math.Max(_l1FlushBytes * 2L, target);
            }
            return Math.Max(_l1FlushBytes * 2L, _maxGroupFlushBytes * 2L);
        }

        internal long GetSafeDirectL1Bytes()
        {
            long mergeBudget = Math.Max(0, _mergeBudgetProvider?.Invoke() ?? 0);
            return GetSafeDirectL1Bytes(GetMaxDirectMergeBytes(mergeBudget));
        }

        /// <summary>Returns true when Stage 1 should buffer at <paramref name="heightAboveLeaves"/> due to live internal buckets or L1 direct-merge saturation.</summary>
        public bool ShouldBufferAtInternalLevel(int heightAboveLeaves)
        {
            if (heightAboveLeaves < 2)
            {
                return false;
            }
            bool productionScale = _l1FlushBytes >= 1L * 1024 * 1024;
            long overflowPerL1 = 0;
            if (productionScale && heightAboveLeaves == 2)
            {
                long mergeBudget = Math.Max(0, _mergeBudgetProvider?.Invoke() ?? 0);
                long maxDirectBytes = GetMaxDirectMergeBytes(mergeBudget);
                overflowPerL1 = Math.Max(_l1FlushBytes * 4L, (maxDirectBytes * 5L) / 4L);
            }
            lock (_bufLock)
            {
                // O(1) fast-out on the common 1-level path when no internal buckets are live and L1 cannot reach 16x overflowPerL1.
                if (_liveInternalBucketCount == 0 && (heightAboveLeaves > 2 || !productionScale || _totalBufferedBytes < 16L * overflowPerL1))
                {
                    return false;
                }
                int activeL1Count = 0;
                long totalL1DiskBytes = 0;
                foreach (var nb in _buckets.Values)
                {
                    // Check Pages/PendingSpillCount (not MemSlices) so Stage 1's own frontier doesn't self-trigger.
                    if (nb.Pages.Count == 0 && nb.PendingSpillCount == 0)
                    {
                        continue;
                    }
                    if (nb.HeightAboveLeaves == heightAboveLeaves)
                    {
                        return true;
                    }
                    if (productionScale && heightAboveLeaves == 2 && nb.HeightAboveLeaves == 1 && nb.Pages.Count > 0)
                    {
                        activeL1Count++;
                        totalL1DiskBytes += nb.DiskBytes;
                    }
                }
                return productionScale &&
                       heightAboveLeaves == 2 &&
                       activeL1Count >= 16 &&
                       totalL1DiskBytes >= (long)activeL1Count * overflowPerL1;
            }
        }

        public long EffectiveMaxBufferedBytes => _globalMaxBufferedBytes > 0 ? _globalMaxBufferedBytes : Volatile.Read(ref _dynamicMaxBufferedBytes);

        public long InternalFlushBytes => _internalFlushBytes;

        public bool IsDrainingToWatermark => _drainingToWatermark;

        internal int ElevatorCursorForTests
        {
            get
            {
                lock (_bufLock)
                {
                    return _elevatorCursor;
                }
            }
        }

        public bool IsOuterProducerParkedIdle
        {
            get
            {
                var wake = Volatile.Read(ref _drainWakeTcs);
                return wake != null && !wake.Task.IsCompleted;
            }
        }

        public void RecordDrainedLeafBytes(long bytes)
        {
            // Dynamic cap scales strictly from live bucket topology (updated incrementally on bucket changes),
            // never from cumulative lifetime drained bytes.
        }

        private void SyncLiveInternalCountLocked(BEpsilonBucket nb)
        {
            bool isLive = nb.HeightAboveLeaves >= 2 &&
                          _buckets.TryGetValue(nb.BucketId, out var cur) &&
                          ReferenceEquals(cur, nb) &&
                          (nb.Pages.Count > 0 || nb.MemSlices.Count > 0 || nb.PendingSpillCount > 0);
            if (isLive != nb.CountedAsLiveInternal)
            {
                nb.CountedAsLiveInternal = isLive;
                _liveInternalBucketCount += isLive ? 1 : -1;
            }
        }

        private void UpdateDynamicCapLocked()
        {
            if (_globalMaxBufferedBytes > 0)
            {
                return;
            }
            long liveL1Count = _childToGroup.Count;
            long liveInternalCount = Math.Max(0, _liveInternalBucketCount);
            long effectiveL1Count = Math.Max(liveL1Count, liveInternalCount * 16L);
            long l1Cap = effectiveL1Count * _l1FlushBytes * 3;
            long scaled = Math.Clamp(l1Cap, DefaultMaxTotalBufferedBytes, MaxDynamicTotalBufferedBytes);
            if (scaled != _dynamicMaxBufferedBytes)
            {
                Volatile.Write(ref _dynamicMaxBufferedBytes, scaled);
                if ((_totalBufferedBytes + _inFlightBytes + _spaceWakeLiveBytes) < scaled)
                {
                    SignalSpaceWakeLocked();
                }
            }
        }

        public bool HasPagesOrPendingSpill(BEpsilonBucket nb)
        {
            lock (_bufLock)
            {
                return nb.Pages.Count > 0 || nb.PendingSpillCount > 0;
            }
        }

        public long TotalBufferedBytes => Volatile.Read(ref _totalBufferedBytes);

        public long InFlightBytes => Volatile.Read(ref _inFlightBytes);

        public int BucketCount
        {
            get
            {
                lock (_bufLock)
                {
                    return _buckets.Count;
                }
            }
        }

        public bool IsBackpressured(long liveRawBytes)
        {
            lock (_bufLock)
            {
                long inDrainer = _totalBufferedBytes + _inFlightBytes;
                return inDrainer > 0 && (inDrainer + liveRawBytes) >= EffectiveMaxBufferedBytes;
            }
        }

        public bool HasBufferedData
        {
            get
            {
                lock (_bufLock)
                {
                    return _buckets.Count > 0 || _directQueue.Count > 0;
                }
            }
        }

        internal int BucketCountForTests
        {
            get
            {
                lock (_bufLock)
                {
                    return _buckets.Count;
                }
            }
        }

        public bool HasDrainableWork
        {
            get
            {
                lock (_bufLock)
                {
                    if (_directQueue.Count > 0)
                    {
                        return true;
                    }
                    foreach (var kv in _buckets)
                    {
                        if (kv.Value.Pages.Count > 0)
                        {
                            return true;
                        }
                    }
                    return false;
                }
            }
        }

        public int ComputeGroupSize(long parentBytes, int childCount)
        {
            if (childCount <= 1)
            {
                return 1;
            }
            bool productionScale = _l1FlushBytes >= 1L * 1024 * 1024;
            // Target ~75% of _bufferPageTargetBytes so each bucket fills most of a page without a tiny tail page.
            long minBucketBytes = (_bufferPageTargetBytes * 3L) / 4;
            int maxGroup = productionScale ? 128 : 32;
            if (minBucketBytes <= 0 || parentBytes / childCount >= minBucketBytes)
            {
                return 1;
            }
            int raw = (int)Math.Ceiling(((double)childCount * minBucketBytes) / Math.Max(1d, (double)parentBytes));
            return Math.Clamp(raw, 2, maxGroup);
        }

        private int ComputeCascadeL1GroupSize(long routedBytes, int childCount, long sourceBucketTotalBytes = 0)
        {
            if (childCount <= 1)
            {
                return 1;
            }
            bool productionScale = _l1FlushBytes >= 1L * 1024 * 1024;
            if (!productionScale)
            {
                return ComputeGroupSize(routedBytes, childCount);
            }
            // Pack normal L2->L1 cascades to >= l1Flush/2 per group, scaling down when sourceBucketTotalBytes would exceed ~75% safeDirectL1Bytes.
            long minBucketBytes = Math.Max((_bufferPageTargetBytes * 3L) / 4, _l1FlushBytes / 2);
            int maxGroup = Math.Min(32, childCount);
            int baseGs;
            if (minBucketBytes <= 0 || routedBytes / childCount >= minBucketBytes)
            {
                baseGs = 1;
            }
            else
            {
                double raw = Math.Ceiling(((double)childCount * minBucketBytes) / Math.Max(1d, (double)routedBytes));
                baseGs = (int)Math.Clamp(raw, 2d, (double)maxGroup);
            }
            if (sourceBucketTotalBytes > 0 && baseGs > 1)
            {
                long targetL1GroupBytes = Math.Max(_l1FlushBytes * 4L, (GetSafeDirectL1Bytes() * 3L) / 4L);
                long minGroupsForSinglePass = (sourceBucketTotalBytes - 1) / targetL1GroupBytes + 1;
                if (minGroupsForSinglePass > 1)
                {
                    int maxGsForSinglePass = (int)Math.Max(1L, childCount / minGroupsForSinglePass);
                    if (maxGsForSinglePass < baseGs)
                    {
                        return maxGsForSinglePass;
                    }
                }
            }
            return baseGs;
        }

        public void AttachRoutedToL1Buckets(
            List<BEpsilonMemSlice> sourceSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> routed,
            List<long> orderedChildren,
            long parentId,
            int groupSize,
            List<long> orderedGroupIdsOut)
        {
            lock (_bufLock)
            {
                AttachRoutedToL1BucketsLocked(sourceSlices, routed, orderedChildren, parentId, groupSize, orderedGroupIdsOut);
            }
        }

        public void AttachRoutedInternalSlices(
            List<BEpsilonMemSlice> sourceSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> routed,
            long parentId,
            int childHeight,
            List<BEpsilonBucket> touched,
            HashSet<long> touchedSet)
        {
            lock (_bufLock)
            {
                for (int r = 0; r < routed.Count; r++)
                {
                    var (inIdx, childId, _, relOff, len) = routed[r];
                    var src = sourceSlices[inIdx];
                    long sliceBytes = (long)len * src.Entry.AvgRowBytes;

                    if (!_buckets.TryGetValue(childId, out var childBuf))
                    {
                        childBuf = new BEpsilonBucket
                        {
                            BucketId = childId,
                            ParentId = parentId,
                            HeightAboveLeaves = childHeight,
                            FlushThresholdBytes = childHeight >= 2 ? _internalFlushBytes : _l1FlushBytes
                        };
                        _buckets.Add(childId, childBuf);
                    }
                    else
                    {
                        childBuf.ParentId = parentId;
                        childBuf.HeightAboveLeaves = childHeight;
                        if (childHeight >= 2)
                        {
                            childBuf.FlushThresholdBytes = _internalFlushBytes;
                        }
                    }

                    childBuf.MemSlices.Add(new BEpsilonMemSlice(src.Entry, src.Offset + relOff, len));
                    childBuf.MemBytes += sliceBytes;
                    childBuf.MemRows += len;
                    childBuf.TotalRows += len;
                    SyncLiveInternalCountLocked(childBuf);
                    _totalBufferedBytes += sliceBytes;
                    BEpsilonStats.UpdatePeakBufferedBytes(_totalBufferedBytes);

                    if (touchedSet.Add(childId))
                    {
                        touched.Add(childBuf);
                    }
                }
                UpdateDynamicCapLocked();
            }
        }

        public void DetachInternalAndRouteChildren(
            BEpsilonBucket internalBucket,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> routed,
            List<long> orderedChildren,
            long resolvedParentId,
            int childHeight,
            List<BEpsilonBucket>? nextFrontier,
            HashSet<long>? nextFrontierSet,
            List<long>? orderedGroupIdsOut)
        {
            lock (_bufLock)
            {
                var parentSlices = new List<BEpsilonMemSlice>(internalBucket.MemSlices);
                long parentBytes = internalBucket.MemBytes;
                internalBucket.MemSlices.Clear();
                _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - internalBucket.MemBytes);
                internalBucket.MemBytes = 0;
                internalBucket.MemRows = 0;
                internalBucket.TotalRows = internalBucket.DiskRows;
                if (internalBucket.Pages.Count == 0 && internalBucket.PendingSpillCount == 0 && internalBucket.MemSlices.Count == 0)
                {
                    RemoveBucketLocked(internalBucket);
                }
                else
                {
                    SyncLiveInternalCountLocked(internalBucket);
                }

                if (childHeight == 1)
                {
                    int gs = ComputeGroupSize(parentBytes, orderedChildren.Count);
                    AttachRoutedToL1BucketsLocked(parentSlices, routed, orderedChildren, resolvedParentId, gs, orderedGroupIdsOut!);
                }
                else
                {
                    for (int r = 0; r < routed.Count; r++)
                    {
                        var (inIdx, childId, _, relOff, len) = routed[r];
                        var src = parentSlices[inIdx];
                        long sliceBytes = (long)len * src.Entry.AvgRowBytes;

                        if (!_buckets.TryGetValue(childId, out var childBuf))
                        {
                            childBuf = new BEpsilonBucket
                            {
                                BucketId = childId,
                                ParentId = resolvedParentId,
                                HeightAboveLeaves = childHeight,
                                FlushThresholdBytes = childHeight >= 2 ? _internalFlushBytes : _l1FlushBytes
                            };
                            _buckets.Add(childId, childBuf);
                        }
                        else
                        {
                            childBuf.ParentId = resolvedParentId;
                            childBuf.HeightAboveLeaves = childHeight;
                            if (childHeight >= 2)
                            {
                                childBuf.FlushThresholdBytes = _internalFlushBytes;
                            }
                        }

                        childBuf.MemSlices.Add(new BEpsilonMemSlice(src.Entry, src.Offset + relOff, len));
                        childBuf.MemBytes += sliceBytes;
                        childBuf.MemRows += len;
                        childBuf.TotalRows += len;
                        SyncLiveInternalCountLocked(childBuf);
                        _totalBufferedBytes += sliceBytes;
                        BEpsilonStats.UpdatePeakBufferedBytes(_totalBufferedBytes);

                        if (nextFrontierSet!.Add(childId))
                        {
                            nextFrontier!.Add(childBuf);
                        }
                    }
                    UpdateDynamicCapLocked();
                }
            }
        }

        /// <summary>
        /// Attaches slices routed from a cascading height &gt;= 2 bucket directly into private
        /// <see cref="BEpsilonSpillWorkItem"/>s (never touching shared <see cref="BEpsilonBucket.MemSlices"/>
        /// owned by Stage 1 root flushes) so Stage 2 cascading can run concurrently with Stage 1 routing.
        /// </summary>
        public void PrepareChildSpillWorkForCascade(
            List<BEpsilonMemSlice> sourceSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> routed,
            List<long> orderedChildren,
            long parentId,
            int childHeight,
            long totalRoutedBytes,
            List<BEpsilonSpillWorkItem> spillWorkOut,
            out long pendingSpillBytes,
            long sourceLastTouchedTicks = 0,
            long sourceBucketTotalBytes = 0)
        {
            pendingSpillBytes = 0;
            if (routed.Count == 0)
            {
                return;
            }
            lock (_bufLock)
            {
                if (childHeight == 1)
                {
                    int gs = ComputeCascadeL1GroupSize(totalRoutedBytes, orderedChildren.Count, sourceBucketTotalBytes);
                    long threshold = gs <= 1
                        ? _l1FlushBytes
                        : Math.Min(_maxGroupFlushBytes, _l1FlushBytes * gs);

                    // Prune empty L1 buckets among these children before packing.
                    for (int c = 0; c < orderedChildren.Count; c++)
                    {
                        if (_childToGroup.TryGetValue(orderedChildren[c], out var existing) &&
                            existing.Pages.Count == 0 &&
                            existing.MemSlices.Count == 0 &&
                            existing.PendingSpillCount == 0)
                        {
                            RemoveBucketLocked(existing);
                        }
                    }

                    // Record rightmost index of each existing bucket to detect interior B+Tree splits.
                    Dictionary<BEpsilonBucket, int>? lastIndexByBucket = PopulateLastIndexByBucketLocked(orderedChildren);
                    int absorbCap = gs <= 1 ? 1 : gs + Math.Max(1, gs / 2);

                    // Ensure every child in orderedChildren has an L1 bucket while preserving contiguous ranges.
                    var newlyCreated = (List<BEpsilonBucket>?)null;
                    BEpsilonBucket? prevGroup = null;
                    try
                    {
                        for (int c = 0; c < orderedChildren.Count; c++)
                        {
                            long cid = orderedChildren[c];
                            if (_childToGroup.TryGetValue(cid, out var cur))
                            {
                                cur.ParentId = parentId;
                                cur.FlushThresholdBytes = threshold;
                                bool curIsInteriorToPrev = prevGroup != null &&
                                                           !ReferenceEquals(prevGroup, cur) &&
                                                           lastIndexByBucket != null &&
                                                           lastIndexByBucket.TryGetValue(prevGroup, out int prevLast) &&
                                                           c < prevLast;
                                if (!curIsInteriorToPrev)
                                {
                                    prevGroup = cur;
                                }
                            }
                            else if (TryAbsorbUnmappedChildLocked(orderedChildren, c, cid, gs, absorbCap, threshold, lastIndexByBucket, ref prevGroup))
                            {
                                // Absorbed into prevGroup or nextGroup.
                            }
                            else
                            {
                                long bucketKey = gs <= 1 ? cid : -(_nextGroupId++);
                                var created = new BEpsilonBucket
                                {
                                    BucketId = bucketKey,
                                    ParentId = parentId,
                                    HeightAboveLeaves = 1,
                                    FlushThresholdBytes = threshold
                                };
                                created.MemberChildIds.Add(cid);
                                _buckets.Add(bucketKey, created);
                                _childToGroup[cid] = created;
                                newlyCreated ??= new List<BEpsilonBucket>();
                                newlyCreated.Add(created);
                                prevGroup = created;
                            }
                        }
                    }
                    finally
                    {
                        _lastIndexByBucketScratch.Clear();
                    }

                    var perBucket = new Dictionary<BEpsilonBucket, (List<BEpsilonMemSlice> Slices, long Bytes, long Rows)>(orderedChildren.Count);
                    for (int r = 0; r < routed.Count; r++)
                    {
                        var (inIdx, cid, _, relOff, len) = routed[r];
                        var src = sourceSlices[inIdx];
                        long sliceBytes = (long)len * src.Entry.AvgRowBytes;
                        if (!_childToGroup.TryGetValue(cid, out var target))
                        {
                            long bucketKey = gs <= 1 ? cid : -(_nextGroupId++);
                            target = new BEpsilonBucket
                            {
                                BucketId = bucketKey,
                                ParentId = parentId,
                                HeightAboveLeaves = 1,
                                FlushThresholdBytes = threshold
                            };
                            target.MemberChildIds.Add(cid);
                            _buckets.Add(bucketKey, target);
                            _childToGroup[cid] = target;
                        }
                        if (!perBucket.TryGetValue(target, out var agg))
                        {
                            agg = (new List<BEpsilonMemSlice>(4), 0, 0);
                        }
                        agg.Slices.Add(new BEpsilonMemSlice(src.Entry, src.Offset + relOff, len));
                        agg.Bytes += sliceBytes;
                        agg.Rows += len;
                        perBucket[target] = agg;
                    }

                    if (newlyCreated != null)
                    {
                        for (int i = 0; i < newlyCreated.Count; i++)
                        {
                            var nb = newlyCreated[i];
                            if (!perBucket.ContainsKey(nb) && nb.Pages.Count == 0 && nb.MemSlices.Count == 0 && nb.PendingSpillCount == 0)
                            {
                                RemoveBucketLocked(nb);
                            }
                        }
                    }

                    // Append any new L1 bucket IDs in child order to _orderedGroupIds.
                    if (perBucket.Count > 0)
                    {
                        var existingOrder = new HashSet<long>(_orderedGroupIds);
                        for (int c = 0; c < orderedChildren.Count; c++)
                        {
                            if (_childToGroup.TryGetValue(orderedChildren[c], out var b) &&
                                perBucket.ContainsKey(b) &&
                                existingOrder.Add(b.BucketId))
                            {
                                _orderedGroupIds.Add(b.BucketId);
                            }
                        }
                        foreach (var kv in perBucket)
                        {
                            var nb = kv.Key;
                            var (slices, bytes, rows) = kv.Value;
                            nb.PendingSpillCount++;
                            nb.PendingCascadeSpillCount++;
                            SyncLiveInternalCountLocked(nb);
                            _totalBufferedBytes += bytes;
                            pendingSpillBytes += bytes;
                            spillWorkOut.Add(new BEpsilonSpillWorkItem(nb, slices, bytes, rows, fromCascade: true, sourceLastTouchedTicks: sourceLastTouchedTicks));
                            if (existingOrder.Add(nb.BucketId))
                            {
                                _orderedGroupIds.Add(nb.BucketId);
                            }
                        }
                        BEpsilonStats.UpdatePeakBufferedBytes(_totalBufferedBytes);
                    }

                    UpdateDynamicCapLocked();
                }
                else
                {
                    var perBucket = new Dictionary<BEpsilonBucket, (List<BEpsilonMemSlice> Slices, long Bytes, long Rows)>(orderedChildren.Count);
                    for (int r = 0; r < routed.Count; r++)
                    {
                        var (inIdx, cid, _, relOff, len) = routed[r];
                        var src = sourceSlices[inIdx];
                        long sliceBytes = (long)len * src.Entry.AvgRowBytes;
                        if (!_buckets.TryGetValue(cid, out var childBuf))
                        {
                            childBuf = new BEpsilonBucket
                            {
                                BucketId = cid,
                                ParentId = parentId,
                                HeightAboveLeaves = childHeight,
                                FlushThresholdBytes = _internalFlushBytes
                            };
                            _buckets.Add(cid, childBuf);
                        }
                        else
                        {
                            childBuf.ParentId = parentId;
                            childBuf.HeightAboveLeaves = childHeight;
                            childBuf.FlushThresholdBytes = _internalFlushBytes;
                        }
                        if (!perBucket.TryGetValue(childBuf, out var agg))
                        {
                            agg = (new List<BEpsilonMemSlice>(4), 0, 0);
                        }
                        agg.Slices.Add(new BEpsilonMemSlice(src.Entry, src.Offset + relOff, len));
                        agg.Bytes += sliceBytes;
                        agg.Rows += len;
                        perBucket[childBuf] = agg;
                    }
                    foreach (var kv in perBucket)
                    {
                        var nb = kv.Key;
                        var (slices, bytes, rows) = kv.Value;
                        nb.PendingSpillCount++;
                        nb.PendingCascadeSpillCount++;
                        SyncLiveInternalCountLocked(nb);
                        _totalBufferedBytes += bytes;
                        pendingSpillBytes += bytes;
                        spillWorkOut.Add(new BEpsilonSpillWorkItem(nb, slices, bytes, rows, fromCascade: true, sourceLastTouchedTicks: sourceLastTouchedTicks));
                    }
                    BEpsilonStats.UpdatePeakBufferedBytes(_totalBufferedBytes);
                    UpdateDynamicCapLocked();
                }
            }
        }

        public void RefreshOrderAndDetachSpillWork(
            List<long> newOrderedGroupIds,
            List<BEpsilonSpillWorkItem> spillWork,
            out long pendingSpillBytes)
        {
            pendingSpillBytes = 0;
            lock (_bufLock)
            {
                if (newOrderedGroupIds.Count > 0)
                {
                    _orderedGroupIds.Clear();
                    var seen = new HashSet<long>(newOrderedGroupIds.Count);
                    for (int i = 0; i < newOrderedGroupIds.Count; i++)
                    {
                        long gid = newOrderedGroupIds[i];
                        if (_buckets.ContainsKey(gid) && seen.Add(gid))
                        {
                            _orderedGroupIds.Add(gid);
                        }
                    }
                    if (seen.Count < _buckets.Count)
                    {
                        foreach (var kv in _buckets)
                        {
                            if (kv.Value.HeightAboveLeaves == 1 && (kv.Value.Pages.Count > 0 || kv.Value.PendingSpillCount > 0) && seen.Add(kv.Key))
                            {
                                _orderedGroupIds.Add(kv.Key);
                            }
                        }
                    }
                }

                foreach (var nb in _buckets.Values)
                {
                    if (nb.MemSlices.Count > 0)
                    {
                        var slicesCopy = new List<BEpsilonMemSlice>(nb.MemSlices);
                        long memBytes = nb.MemBytes;
                        long memRows = nb.MemRows;
                        nb.MemSlices.Clear();
                        nb.MemBytes = 0;
                        nb.MemRows = 0;
                        nb.TotalRows = nb.DiskRows;
                        nb.PendingSpillCount++;
                        pendingSpillBytes += memBytes;
                        spillWork.Add(new BEpsilonSpillWorkItem(nb, slicesCopy, memBytes, memRows));
                    }
                }
            }
        }

        public void CommitSpilledPages(
            List<BEpsilonSpillWorkItem> spillWork,
            List<BEpsilonBufferPageRef>[] writtenPages,
            long[] canceledPerWork,
            bool isFinalWatermarkFlush)
            => CommitSpilledPages(spillWork, writtenPages, canceledPerWork, null, isFinalWatermarkFlush);

        public void CommitSpilledPages(
            List<BEpsilonSpillWorkItem> spillWork,
            List<BEpsilonBufferPageRef>[] writtenPages,
            long[] canceledPerWork,
            long[]? actualBytesPerWork,
            bool isFinalWatermarkFlush,
            IDataValue[]?[]? minKeysPerWork = null,
            IDataValue[]?[]? maxKeysPerWork = null)
        {
            lock (_bufLock)
            {
                long nowTicks = NowTicks();
                for (int i = 0; i < spillWork.Count; i++)
                {
                    var w = spillWork[i];
                    var nb = w.Target;
                    nb.PendingSpillCount = Math.Max(0, nb.PendingSpillCount - 1);
                    if (w.FromCascade)
                    {
                        nb.PendingCascadeSpillCount = Math.Max(0, nb.PendingCascadeSpillCount - 1);
                    }
                    var newPages = writtenPages[i];
                    if (newPages != null && newPages.Count > 0)
                    {
                        long actualBytes = actualBytesPerWork != null ? actualBytesPerWork[i] : w.MemBytes;
                        long addedRows = Math.Max(0, w.MemRows - canceledPerWork[i]);
                        var minK = minKeysPerWork != null ? minKeysPerWork[i] : null;
                        var maxK = maxKeysPerWork != null ? maxKeysPerWork[i] : null;
                        _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - w.MemBytes + actualBytes);

                        BEpsilonBucket target = nb;
                        if (!_buckets.TryGetValue(nb.BucketId, out var existing))
                        {
                            _buckets[nb.BucketId] = nb;
                        }
                        else if (!ReferenceEquals(existing, nb))
                        {
                            // Identity-aware commit: if the original bucket was detached and replaced by ID,
                            // merge committed pages into the active bucket so they are never orphaned.
                            target = existing;
                        }

                        long pageBytesSum = 0;
                        bool needsMetadataFill = false;
                        for (int p = 0; p < newPages.Count; p++)
                        {
                            long pb = newPages[p].ByteSize;
                            if (pb <= 0)
                            {
                                needsMetadataFill = true;
                            }
                            pageBytesSum += Math.Max(0, pb);
                        }
                        if (needsMetadataFill || (actualBytes > 0 && pageBytesSum != actualBytes))
                        {
                            int pc = newPages.Count;
                            long baseBytes = actualBytes / pc;
                            long remBytes = actualBytes - baseBytes * pc;
                            long baseRows = addedRows / pc;
                            long remRows = addedRows - baseRows * pc;
                            for (int p = 0; p < pc; p++)
                            {
                                var pr = newPages[p];
                                long pb = baseBytes + (p == pc - 1 ? remBytes : 0);
                                int prRows = (int)Math.Clamp(baseRows + (p == pc - 1 ? remRows : 0), 0, int.MaxValue);
                                target.Pages.Add(new BEpsilonBufferPageRef(pr.PageId, pr.StoreIdx, pb, prRows));
                            }
                        }
                        else
                        {
                            target.Pages.AddRange(newPages);
                        }
                        target.DiskBytes += actualBytes;
                        target.DiskRows += addedRows;
                        target.TotalRows = target.DiskRows + target.MemRows;
                        if (!w.FromCascade)
                        {
                            if (target.LastTouchedTicks == 0)
                            {
                                target.LastTouchedTicks = nowTicks;
                                target.BytesSinceTouch = 0;
                            }
                            else
                            {
                                // Only refresh LastTouchedTicks once the bucket grows by >= thresh / 16 so slow
                                // drips retain older LRU timestamps than fast-growing hot buckets.
                                target.BytesSinceTouch += actualBytes;
                                long touchThresh = target.FlushThresholdBytes > 0
                                    ? target.FlushThresholdBytes
                                    : (target.HeightAboveLeaves == 1 ? _l1FlushBytes : _internalFlushBytes);
                                long significantBytes = Math.Max(1, touchThresh / 16);
                                if (target.BytesSinceTouch >= significantBytes)
                                {
                                    target.LastTouchedTicks = nowTicks;
                                    target.BytesSinceTouch = 0;
                                }
                            }
                        }
                        else
                        {
                            if (target.LastTouchedTicks == 0)
                            {
                                target.LastTouchedTicks = w.SourceLastTouchedTicks > 0 ? w.SourceLastTouchedTicks : nowTicks;
                                target.BytesSinceTouch = 0;
                            }
                            else if (w.SourceLastTouchedTicks > target.LastTouchedTicks)
                            {
                                target.LastTouchedTicks = w.SourceLastTouchedTicks;
                            }
                        }
                        SyncLiveInternalCountLocked(target);
                        if (!ReferenceEquals(target, nb))
                        {
                            SyncLiveInternalCountLocked(nb);
                        }
                        if (_trackKeyBounds)
                        {
                            target.MergeKeyRange(minK, maxK, minK == null || maxK == null);
                        }
                    }
                    else
                    {
                        _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - w.MemBytes);
                        if (nb.Pages.Count == 0 && nb.MemSlices.Count == 0 && nb.PendingSpillCount == 0)
                        {
                            RemoveBucketLocked(nb);
                        }
                        else
                        {
                            SyncLiveInternalCountLocked(nb);
                        }
                    }
                }
                UpdateDynamicCapLocked();
                BEpsilonStats.UpdatePeakBufferedBytes(_totalBufferedBytes);
                if (isFinalWatermarkFlush)
                {
                    _drainingToWatermark = true;
                }
                if ((_totalBufferedBytes + _inFlightBytes + _spaceWakeLiveBytes) < EffectiveMaxBufferedBytes)
                {
                    SignalSpaceWakeLocked();
                }
                SignalDrainWakeLocked();
            }
        }

        public void RollbackPendingSpillBytes(long pendingSpillBytes, List<BEpsilonSpillWorkItem>? spillWork = null)
        {
            if (pendingSpillBytes <= 0 && (spillWork == null || spillWork.Count == 0))
            {
                return;
            }
            lock (_bufLock)
            {
                if (spillWork != null)
                {
                    for (int i = 0; i < spillWork.Count; i++)
                    {
                        var w = spillWork[i];
                        var nb = w.Target;
                        nb.PendingSpillCount = Math.Max(0, nb.PendingSpillCount - 1);
                        if (w.FromCascade)
                        {
                            nb.PendingCascadeSpillCount = Math.Max(0, nb.PendingCascadeSpillCount - 1);
                        }
                        if (nb.Pages.Count == 0 && nb.MemSlices.Count == 0 && nb.PendingSpillCount == 0)
                        {
                            RemoveBucketLocked(nb);
                        }
                        else
                        {
                            SyncLiveInternalCountLocked(nb);
                        }
                    }
                    UpdateDynamicCapLocked();
                }
                if (pendingSpillBytes > 0)
                {
                    _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - pendingSpillBytes);
                }
                SignalSpaceWakeLocked();
            }
        }

        public void DiscardUnspilledMemSlices()
        {
            lock (_bufLock)
            {
                long discardedBytes = 0;
                List<BEpsilonBucket>? toRemove = null;
                foreach (var nb in _buckets.Values)
                {
                    if (nb.MemSlices.Count > 0)
                    {
                        discardedBytes += nb.MemBytes;
                        nb.MemSlices.Clear();
                        nb.MemBytes = 0;
                        nb.MemRows = 0;
                        nb.TotalRows = nb.DiskRows;
                    }
                    if (nb.Pages.Count == 0 && nb.MemSlices.Count == 0 && nb.PendingSpillCount == 0)
                    {
                        (toRemove ??= new List<BEpsilonBucket>()).Add(nb);
                    }
                    else
                    {
                        SyncLiveInternalCountLocked(nb);
                    }
                }
                if (toRemove != null)
                {
                    for (int i = 0; i < toRemove.Count; i++)
                    {
                        RemoveBucketLocked(toRemove[i]);
                    }
                }
                if (discardedBytes > 0)
                {
                    _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - discardedBytes);
                    SignalSpaceWakeLocked();
                }
            }
        }

        public List<BEpsilonMemSlice> DetachInternalSlicesToFallback(BEpsilonBucket nb, out long detachedBytes, out long detachedRows)
        {
            lock (_bufLock)
            {
                var slices = new List<BEpsilonMemSlice>(nb.MemSlices);
                detachedBytes = nb.MemBytes;
                detachedRows = nb.MemRows;
                nb.MemSlices.Clear();
                nb.MemBytes = 0;
                nb.MemRows = 0;
                nb.TotalRows = nb.DiskRows;
                _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - detachedBytes);
                if (nb.Pages.Count == 0 && nb.PendingSpillCount == 0)
                {
                    RemoveBucketLocked(nb);
                }
                else
                {
                    SyncLiveInternalCountLocked(nb);
                    UpdateDynamicCapLocked();
                }
                return slices;
            }
        }

        public void EnqueuePendingCompletedItem(BEpsilonWorkItem item)
        {
            if (!_trackKeyBounds)
            {
                return;
            }
            lock (_bufLock)
            {
                (_pendingCompletedItems ??= new Queue<BEpsilonWorkItem>(4)).Enqueue(item);
            }
        }

        public void ReleasePartialInFlightBytes(long bytes)
        {
            if (bytes <= 0)
            {
                return;
            }
            lock (_bufLock)
            {
                _inFlightBytes = Math.Max(0, _inFlightBytes - bytes);
                long inDrainer = _totalBufferedBytes + _inFlightBytes;
                if (inDrainer == 0 || (inDrainer + _spaceWakeLiveBytes) < EffectiveMaxBufferedBytes)
                {
                    SignalSpaceWakeLocked();
                }
            }
        }

        public void ReleaseInFlightBytes(long bytes, BEpsilonWorkItem? completedItem = null)
        {
            if (bytes <= 0 && completedItem == null)
            {
                return;
            }
            lock (_bufLock)
            {
                if (bytes > 0)
                {
                    _inFlightBytes = Math.Max(0, _inFlightBytes - bytes);
                }
                if (_inFlightItems != null)
                {
                    if (completedItem != null)
                    {
                        _inFlightItems.Remove(completedItem);
                    }
                    else if (_pendingCompletedItems != null && _pendingCompletedItems.Count > 0)
                    {
                        _inFlightItems.Remove(_pendingCompletedItems.Dequeue());
                    }
                    else if (_inFlightBytes == 0)
                    {
                        _inFlightItems.Clear();
                    }
                    SignalInFlightDoneLocked();
                }
                long inDrainer = _totalBufferedBytes + _inFlightBytes;
                if (inDrainer == 0 || (inDrainer + _spaceWakeLiveBytes) < EffectiveMaxBufferedBytes)
                {
                    SignalSpaceWakeLocked();
                }
            }
        }

        public void ClearInFlightBytes()
        {
            lock (_bufLock)
            {
                _inFlightBytes = 0;
                _spaceWakeLiveBytes = 0;
                _inFlightItems?.Clear();
                _pendingCompletedItems?.Clear();
                SignalInFlightDoneLocked();
                SignalSpaceWakeLocked();
            }
        }

        /// <summary>
        /// Atomically steals direct-queue items and sibling buckets overlapping sorted probe rows.
        /// </summary>
        public bool TryStealOverlappingBuckets(
            EventBatchData probeBatch,
            int[] probeKeyCols,
            ReadOnlySpan<int> sortedDistinctRows,
            DataValueContainer scratch,
            List<BEpsilonWorkItem> stolenOut,
            out bool shouldFullFlush,
            out Task? waitForInFlight)
        {
            shouldFullFlush = false;
            waitForInFlight = null;
            lock (_bufLock)
            {
                if (sortedDistinctRows.IsEmpty)
                {
                    shouldFullFlush = _buckets.Count > 0 ||
                                      _directQueue.Count > 0 ||
                                      _inFlightBytes > 0 ||
                                      (_inFlightItems != null && _inFlightItems.Count > 0);
                    return false;
                }

                bool hasInFlight = _inFlightBytes > 0 || (_inFlightItems != null && _inFlightItems.Count > 0);
                int totalBucketsWithPages = 0;
                List<BEpsilonBucket>? overlapping = null;
                foreach (var nb in _buckets.Values)
                {
                    // Foreground (non-cascade) pending spills and unspilled MemSlices have no tracked bounds yet;
                    // cascade-owned pending spills remain covered by the in-flight cascade item's bounds checked below.
                    bool hasUntrackedPendingSpill = nb.PendingSpillCount > nb.PendingCascadeSpillCount ||
                        (nb.PendingCascadeSpillCount > 0 && !hasInFlight);
                    if (nb.MemSlices.Count > 0 || hasUntrackedPendingSpill)
                    {
                        shouldFullFlush = true;
                        return false;
                    }
                    if (nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    totalBucketsWithPages++;
                    if (nb.HasUnboundedKeys || nb.MinKey == null || nb.MaxKey == null ||
                        BEpsilonKeyBounds.AnySortedProbeRowOverlaps(probeBatch, probeKeyCols, sortedDistinctRows, nb.MinKey, nb.MaxKey, scratch))
                    {
                        (overlapping ??= new List<BEpsilonBucket>()).Add(nb);
                    }
                }

                // Decide full-flush before waiting on in-flight items so dense probes jump straight to FlushAllAsync
                // instead of waiting sequentially through every background idle-drain bucket.
                if (overlapping != null && (totalBucketsWithPages <= 4 || overlapping.Count * 4 >= totalBucketsWithPages))
                {
                    shouldFullFlush = true;
                    return false;
                }

                // Selective path: check if any currently in-flight bucket overlaps the probe keys.
                if (hasInFlight)
                {
                    bool inFlightOverlaps = _inFlightItems == null || _inFlightItems.Count == 0;
                    if (!inFlightOverlaps)
                    {
                        for (int i = 0; i < _inFlightItems!.Count; i++)
                        {
                            var bounded = _inFlightItems[i] as BEpsilonBoundedWorkItem;
                            if (bounded == null || bounded.HasUnboundedKeys || bounded.MinKey == null || bounded.MaxKey == null ||
                                BEpsilonKeyBounds.AnySortedProbeRowOverlaps(probeBatch, probeKeyCols, sortedDistinctRows, bounded.MinKey, bounded.MaxKey, scratch))
                            {
                                inFlightOverlaps = true;
                                break;
                            }
                        }
                    }
                    if (inFlightOverlaps)
                    {
                        _inFlightDoneTcs ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                        waitForInFlight = _inFlightDoneTcs.Task;
                        return false;
                    }
                }

                if (_directQueue.Count == 0 && (overlapping == null || overlapping.Count == 0))
                {
                    return false;
                }

                while (_directQueue.Count > 0)
                {
                    var direct = _directQueue.Dequeue();
                    _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - direct.ByteSize);
                    _inFlightBytes += direct.ByteSize;
                    if (_trackKeyBounds)
                    {
                        (_inFlightItems ??= new List<BEpsilonWorkItem>(4)).Add(direct);
                    }
                    stolenOut.Add(direct);
                }

                if (overlapping != null)
                {
                    for (int i = 0; i < overlapping.Count; i++)
                    {
                        stolenOut.Add(StealBucketPagesLocked(overlapping[i]));
                    }
                }
                return stolenOut.Count > 0;
            }
        }

        public void EnqueueDirectItem(BEpsilonWorkItem item, bool isFinalWatermarkFlush)
        {
            lock (_bufLock)
            {
                _directQueue.Enqueue(item);
                _totalBufferedBytes += item.ByteSize;
                BEpsilonStats.UpdatePeakBufferedBytes(_totalBufferedBytes);
                if (isFinalWatermarkFlush)
                {
                    _drainingToWatermark = true;
                }
                SignalDrainWakeLocked();
            }
        }

        public void MarkDrainingToWatermark()
        {
            lock (_bufLock)
            {
                _drainingToWatermark = true;
                SignalDrainWakeLocked();
            }
        }

        public Task WaitForBufferSpaceAsync(long liveRawBytes, CancellationToken ct)
        {
            Task waitTask;
            lock (_bufLock)
            {
                long inDrainer = _totalBufferedBytes + _inFlightBytes;
                if (inDrainer == 0 || (inDrainer + liveRawBytes) < EffectiveMaxBufferedBytes)
                {
                    return Task.CompletedTask;
                }
                _spaceWakeLiveBytes = liveRawBytes;
                _spaceWakeTcs ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                waitTask = _spaceWakeTcs.Task;
                // Wake Stage 2 immediately so the backpressure safety valve drains a bucket even if below normal floor.
                SignalDrainWakeLocked();
            }
            return ct.CanBeCanceled ? waitTask.WaitAsync(ct) : waitTask;
        }

        public BEpsilonWorkItem? TryTakeNextBucketImmediate()
        {
            lock (_bufLock)
            {
                return TryStealNextBucketLocked(_drainingToWatermark);
            }
        }

        internal Action? BeforeLookaheadLockForTests;

        public BEpsilonWorkItem? TryTakeNextBucketForLookahead()
            => TryTakeNextBucketForLookahead(default);

        public BEpsilonWorkItem? TryTakeNextBucketForLookahead(in BEpsilonLookaheadFilter filter)
        {
            BeforeLookaheadLockForTests?.Invoke();
            lock (_bufLock)
            {
                if (_drainingToWatermark)
                {
                    return null;
                }
                return TryStealNextBucketLocked(isWatermark: false, in filter, useFilter: true, out _);
            }
        }

        public async ValueTask<BEpsilonWorkItem?> TakeNextBucketAsync(CancellationToken ct)
        {
            while (true)
            {
                Task wakeTask;
                lock (_bufLock)
                {
                    var item = TryStealNextBucketLocked(_drainingToWatermark);
                    if (item != null)
                    {
                        return item;
                    }
                    if (_drainingToWatermark)
                    {
                        return null;
                    }
                    _drainWakeTcs ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                    wakeTask = _drainWakeTcs.Task;
                }
                await wakeTask.WaitAsync(ct).ConfigureAwait(false);
            }
        }

        public BEpsilonWorkItem? TryTakeNextBucketForLookaheadOuterNullable()
            => TryTakeNextBucketForLookaheadOuterNullable(default);

        public BEpsilonWorkItem? TryTakeNextBucketForLookaheadOuterNullable(in BEpsilonLookaheadFilter filter)
        {
            BeforeLookaheadLockForTests?.Invoke();
            lock (_bufLock)
            {
                if (_drainingToWatermark)
                {
                    return null;
                }
                var item = TryStealNextBucketLocked(isWatermark: false, in filter, useFilter: true, out bool deferredByFilter);
                if (item != null || deferredByFilter)
                {
                    return item;
                }
                return TryStealSubThresholdOuterNullableLocked(in filter, useFilter: true);
            }
        }

        public ValueTask<BEpsilonWorkItem?> TakeNextBucketOuterPreservedAsync(Action? onParkedIdle, CancellationToken ct)
        {
            return TakeNextBucketOuterCoreAsync(drainIdleSubThreshold: false, onParkedIdle, ct);
        }

        public ValueTask<BEpsilonWorkItem?> TakeNextBucketOuterNullableAsync(Action? onParkedIdle, CancellationToken ct)
        {
            return TakeNextBucketOuterCoreAsync(drainIdleSubThreshold: true, onParkedIdle, ct);
        }

        private async ValueTask<BEpsilonWorkItem?> TakeNextBucketOuterCoreAsync(bool drainIdleSubThreshold, Action? onParkedIdle, CancellationToken ct)
        {
            while (true)
            {
                TaskCompletionSource<bool> wakeTcs;
                lock (_bufLock)
                {
                    var item = TryStealNextBucketLocked(_drainingToWatermark);
                    if (item == null && drainIdleSubThreshold && !_drainingToWatermark)
                    {
                        item = TryStealSubThresholdOuterNullableLocked();
                    }
                    if (item != null)
                    {
                        return item;
                    }
                    if (_drainingToWatermark)
                    {
                        return null;
                    }
                    wakeTcs = _drainWakeTcs ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                    Volatile.Write(ref _drainWakeTcs, wakeTcs);
                }
                try
                {
                    onParkedIdle?.Invoke();
                    await wakeTcs.Task.WaitAsync(ct).ConfigureAwait(false);
                }
                catch
                {
                    lock (_bufLock)
                    {
                        if (ReferenceEquals(_drainWakeTcs, wakeTcs))
                        {
                            Volatile.Write(ref _drainWakeTcs, null);
                        }
                    }
                    throw;
                }
            }
        }

        private BEpsilonWorkItem? TryStealSubThresholdOuterNullableLocked()
            => TryStealSubThresholdOuterNullableLocked(default, useFilter: false);

        private BEpsilonWorkItem? TryStealSubThresholdOuterNullableLocked(in BEpsilonLookaheadFilter filter, bool useFilter)
        {
            if (_buckets.Count == 0 || _inFlightDoneTcs != null)
            {
                return null;
            }
            int count = _orderedGroupIds.Count;
            if (count > 0 && (_elevatorCursor >= count || _elevatorCursor < 0))
            {
                _elevatorCursor = 0;
            }

            BEpsilonBucket? bestIdleL1 = null;
            int bestIdleL1Idx = -1;
            if (count > 0)
            {
                for (int k = 0; k < count; k++)
                {
                    int idx = (_elevatorCursor + k) % count;
                    long gid = _orderedGroupIds[idx];
                    if (_buckets.TryGetValue(gid, out var nb) &&
                        nb.HeightAboveLeaves == 1 &&
                        nb.Pages.Count > 0 &&
                        nb.DiskBytes > 0)
                    {
                        if (bestIdleL1 == null || nb.LastTouchedTicks < bestIdleL1.LastTouchedTicks)
                        {
                            bestIdleL1 = nb;
                            bestIdleL1Idx = idx;
                        }
                    }
                }
            }

            BEpsilonBucket? idleInternal = null;
            int idleIntHeight = int.MaxValue;
            BEpsilonBucket? pinnedIdle = null;
            if (_pinnedInternalCascadeBucketId != 0 &&
                _buckets.TryGetValue(_pinnedInternalCascadeBucketId, out var pinned) &&
                pinned.HeightAboveLeaves >= 2 &&
                pinned.Pages.Count > 0 &&
                pinned.DiskBytes > 0)
            {
                pinnedIdle = pinned;
            }

            foreach (var nb in _buckets.Values)
            {
                if (nb.Pages.Count == 0 || nb.DiskBytes <= 0)
                {
                    continue;
                }
                if (nb.HeightAboveLeaves == 1)
                {
                    if (bestIdleL1 == null || nb.LastTouchedTicks < bestIdleL1.LastTouchedTicks)
                    {
                        bestIdleL1 = nb;
                        bestIdleL1Idx = -1;
                    }
                }
                else if (nb.HeightAboveLeaves >= 2)
                {
                    if (nb.HeightAboveLeaves < idleIntHeight ||
                        (nb.HeightAboveLeaves == idleIntHeight &&
                         (idleInternal == null ||
                          nb.LastTouchedTicks < idleInternal.LastTouchedTicks ||
                          (nb.LastTouchedTicks == idleInternal.LastTouchedTicks && nb.DiskBytes > idleInternal.DiskBytes))))
                    {
                        idleIntHeight = nb.HeightAboveLeaves;
                        idleInternal = nb;
                    }
                }
            }

            if (bestIdleL1 != null)
            {
                return TryStealIfAcceptedLocked(bestIdleL1, 0, in filter, useFilter, out _, bestIdleL1Idx >= 0 ? bestIdleL1Idx + 1 : -1, count);
            }
            if (pinnedIdle != null && idleInternal != null && pinnedIdle.HeightAboveLeaves == idleIntHeight)
            {
                idleInternal = pinnedIdle;
            }
            if (idleInternal != null)
            {
                long maxInternalCascadeBytes = _l1FlushBytes >= 1L * 1024 * 1024
                    ? Math.Max(_internalFlushBytes * 2, 64L * 1024 * 1024)
                    : _internalFlushBytes * 2;
                return TryStealIfAcceptedLocked(idleInternal, maxInternalCascadeBytes, in filter, useFilter, out _);
            }
            return null;
        }

        public BEpsilonTelemetrySnapshot GetTelemetrySnapshot()
        {
            lock (_bufLock)
            {
                int liveL1 = 0, liveL2 = 0, liveL3 = 0;
                long l1Bytes = 0, maxL1 = 0, l2Bytes = 0, maxL2 = 0, l3Bytes = 0, maxL3 = 0;
                foreach (var nb in _buckets.Values)
                {
                    long db = nb.DiskBytes;
                    if (db <= 0)
                    {
                        continue;
                    }
                    if (nb.HeightAboveLeaves <= 1)
                    {
                        liveL1++;
                        l1Bytes += db;
                        if (db > maxL1) maxL1 = db;
                    }
                    else if (nb.HeightAboveLeaves == 2)
                    {
                        liveL2++;
                        l2Bytes += db;
                        if (db > maxL2) maxL2 = db;
                    }
                    else
                    {
                        liveL3++;
                        l3Bytes += db;
                        if (db > maxL3) maxL3 = db;
                    }
                }
                return new BEpsilonTelemetrySnapshot(
                    _totalBufferedBytes,
                    _inFlightBytes,
                    EffectiveMaxBufferedBytes,
                    liveL1,
                    l1Bytes,
                    maxL1,
                    liveL2,
                    l2Bytes,
                    maxL2,
                    liveL3,
                    l3Bytes,
                    maxL3);
            }
        }

        public void ResetForNextWatermark()
        {
            lock (_bufLock)
            {
                _drainingToWatermark = false;
                _elevatorCursor = 0;
                ClearPinStateLocked();
                _orderedGroupIds.Clear();
                _buckets.Clear();
                _childToGroup.Clear();
                _directQueue.Clear();
                _totalBufferedBytes = 0;
                _inFlightBytes = 0;
                _spaceWakeLiveBytes = 0;
                _liveInternalBucketCount = 0;
                Volatile.Write(ref _dynamicMaxBufferedBytes, DefaultMaxTotalBufferedBytes);
                _inFlightItems?.Clear();
                _pendingCompletedItems?.Clear();
                _drainWakeTcs = null;
                _spaceWakeTcs = null;
                _inFlightDoneTcs = null;
            }
        }

        public void FreeAllPages(MultiJoinTreeWriter[]? stores)
        {
            Exception? firstError = null;
            lock (_bufLock)
            {
                if (stores != null)
                {
                    while (_directQueue.Count > 0)
                    {
                        var pages = _directQueue.Dequeue().Pages;
                        for (int i = 0; i < pages.Count; i++)
                        {
                            try
                            {
                                stores[pages[i].StoreIdx].Staging.FreeBufferPageDirect(pages[i].PageId);
                            }
                            catch (Exception ex)
                            {
                                firstError ??= ex;
                            }
                        }
                    }
                    foreach (var kv in _buckets)
                    {
                        var pages = kv.Value.Pages;
                        for (int i = 0; i < pages.Count; i++)
                        {
                            try
                            {
                                stores[pages[i].StoreIdx].Staging.FreeBufferPageDirect(pages[i].PageId);
                            }
                            catch (Exception ex)
                            {
                                firstError ??= ex;
                            }
                        }
                        kv.Value.Pages.Clear();
                        kv.Value.MemSlices.Clear();
                    }
                }
                _buckets.Clear();
                _childToGroup.Clear();
                _orderedGroupIds.Clear();
                _directQueue.Clear();
                _drainingToWatermark = false;
                _elevatorCursor = 0;
                ClearPinStateLocked();
                _totalBufferedBytes = 0;
                _inFlightBytes = 0;
                _spaceWakeLiveBytes = 0;
                _liveInternalBucketCount = 0;
                Volatile.Write(ref _dynamicMaxBufferedBytes, DefaultMaxTotalBufferedBytes);
                _inFlightItems?.Clear();
                _pendingCompletedItems?.Clear();
                SignalInFlightDoneLocked();
                SignalDrainWakeLocked();
                SignalSpaceWakeLocked();
            }
            if (firstError != null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(firstError);
            }
        }

        private Dictionary<BEpsilonBucket, int>? PopulateLastIndexByBucketLocked(List<long> orderedChildren)
        {
            _lastIndexByBucketScratch.Clear();
            if (orderedChildren.Count <= 1 || _childToGroup.Count == 0)
            {
                return null;
            }
            for (int c = 0; c < orderedChildren.Count; c++)
            {
                if (_childToGroup.TryGetValue(orderedChildren[c], out var b))
                {
                    _lastIndexByBucketScratch[b] = c;
                }
            }
            return _lastIndexByBucketScratch.Count > 0 ? _lastIndexByBucketScratch : null;
        }

        /// <summary>
        /// Absorbs an unmapped L1 child into an adjacent bucket on interior splits, normal group fill, or short boundary runs.
        /// </summary>
        private bool TryAbsorbUnmappedChildLocked(
            List<long> orderedChildren,
            int index,
            long cid,
            int groupSize,
            int absorbCap,
            long threshold,
            Dictionary<BEpsilonBucket, int>? lastIndexByBucket,
            ref BEpsilonBucket? prevGroup)
        {
            // 1. Interior B+Tree split: always absorb into prevGroup so its key range remains contiguous and disjoint.
            if (prevGroup != null &&
                lastIndexByBucket != null &&
                lastIndexByBucket.TryGetValue(prevGroup, out int prevLast) &&
                index < prevLast)
            {
                prevGroup.MemberChildIds.Add(cid);
                prevGroup.FlushThresholdBytes = threshold;
                _childToGroup[cid] = prevGroup;
                return true;
            }
            if (groupSize <= 1)
            {
                return false;
            }
            // 2. Normal fill while prevGroup is still below target groupSize.
            if (prevGroup != null && prevGroup.MemberChildIds.Count < groupSize)
            {
                prevGroup.MemberChildIds.Add(cid);
                prevGroup.FlushThresholdBytes = threshold;
                _childToGroup[cid] = prevGroup;
                return true;
            }
            // 3. Short unmapped run (<= groupSize / 2): absorb into prevGroup or nextGroup up to absorbCap.
            int shortRunLimit = Math.Max(1, groupSize / 2);
            int runLen = 1;
            while (runLen <= shortRunLimit &&
                   index + runLen < orderedChildren.Count &&
                   !_childToGroup.ContainsKey(orderedChildren[index + runLen]))
            {
                runLen++;
            }
            if (runLen <= shortRunLimit)
            {
                if (prevGroup != null && prevGroup.MemberChildIds.Count + runLen <= absorbCap)
                {
                    prevGroup.MemberChildIds.Add(cid);
                    prevGroup.FlushThresholdBytes = threshold;
                    _childToGroup[cid] = prevGroup;
                    return true;
                }
                if (index + runLen < orderedChildren.Count &&
                    _childToGroup.TryGetValue(orderedChildren[index + runLen], out var nextGroup) &&
                    nextGroup.MemberChildIds.Count + runLen <= absorbCap)
                {
                    nextGroup.MemberChildIds.Add(cid);
                    nextGroup.FlushThresholdBytes = threshold;
                    _childToGroup[cid] = nextGroup;
                    prevGroup = nextGroup;
                    return true;
                }
            }
            return false;
        }

        private void AttachRoutedToL1BucketsLocked(
            List<BEpsilonMemSlice> sourceSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> routed,
            List<long> orderedChildren,
            long parentId,
            int groupSize,
            List<long> orderedGroupIdsOut)
        {
            long threshold = groupSize <= 1
                ? _l1FlushBytes
                : Math.Min(_maxGroupFlushBytes, _l1FlushBytes * groupSize);
            bool productionScale = _l1FlushBytes >= 1L * 1024 * 1024;
            long normalMergeByteCap = threshold * 2;
            long healingMergeByteCap = productionScale
                ? Math.Max(normalMergeByteCap, 48L * 1024 * 1024)
                : normalMergeByteCap;
            const int MaxMergedPages = 512;
            int absorbCap = groupSize <= 1 ? 1 : groupSize + Math.Max(1, groupSize / 2);
            int smallBucketLimit = Math.Max(1, groupSize / 2);

            // Step 0: Prune any buckets emptied by the background elevator drain so contiguous L1s
            // cleanly re-pack into full groupSize buckets (prevents half-sized bucket bloat after splits).
            for (int c = 0; c < orderedChildren.Count; c++)
            {
                if (_childToGroup.TryGetValue(orderedChildren[c], out var existing) &&
                    existing.Pages.Count == 0 &&
                    existing.MemSlices.Count == 0 &&
                    existing.PendingSpillCount == 0)
                {
                    RemoveBucketLocked(existing);
                }
            }

            // Step 0.5: Record each existing bucket's rightmost position to detect interior splits and heal orphans.
            Dictionary<BEpsilonBucket, int>? lastIndexByBucket = PopulateLastIndexByBucketLocked(orderedChildren);

            // Step 1: Left-to-right contiguous pass over L2's ordered children[].
            List<BEpsilonBucket>? newlyCreated = null;
            BEpsilonBucket? prevGroup = null;
            try
            {
                for (int c = 0; c < orderedChildren.Count; c++)
                {
                    long cid = orderedChildren[c];
                    if (_childToGroup.TryGetValue(cid, out var cur))
                    {
                        bool curIsInteriorToPrev = prevGroup != null &&
                                                   !ReferenceEquals(prevGroup, cur) &&
                                                   lastIndexByBucket != null &&
                                                   lastIndexByBucket.TryGetValue(prevGroup, out int prevLast) &&
                                                   c < prevLast;
                        bool canMerge = false;
                        if (prevGroup != null &&
                            !ReferenceEquals(prevGroup, cur) &&
                            cur.PendingSpillCount == 0 &&
                            prevGroup.Pages.Count + cur.Pages.Count <= MaxMergedPages)
                        {
                            int prevCount = prevGroup.MemberChildIds.Count;
                            int curCount = cur.MemberChildIds.Count;
                            int combined = prevCount + curCount;
                            long mergedBytes = prevGroup.TotalBytes + cur.TotalBytes;
                            if (curIsInteriorToPrev)
                            {
                                canMerge = mergedBytes < healingMergeByteCap;
                            }
                            else if (groupSize > 1 && mergedBytes < normalMergeByteCap)
                            {
                                canMerge = combined <= groupSize ||
                                           (Math.Min(prevCount, curCount) <= smallBucketLimit && combined <= absorbCap);
                            }
                        }
                        if (canMerge)
                        {
                            bool curHadPages = cur.Pages.Count > 0;
                            if (curHadPages)
                            {
                                prevGroup!.Pages.AddRange(cur.Pages);
                                cur.Pages.Clear();
                            }
                            if (cur.MemSlices.Count > 0)
                            {
                                prevGroup!.MemSlices.AddRange(cur.MemSlices);
                                cur.MemSlices.Clear();
                            }
                            prevGroup!.DiskBytes += cur.DiskBytes;
                            prevGroup.MemBytes += cur.MemBytes;
                            prevGroup.DiskRows += cur.DiskRows;
                            prevGroup.MemRows += cur.MemRows;
                            prevGroup.TotalRows += cur.TotalRows;
                            if (cur.LastTouchedTicks > prevGroup.LastTouchedTicks)
                            {
                                prevGroup.LastTouchedTicks = cur.LastTouchedTicks;
                            }
                            if (_trackKeyBounds && (curHadPages || cur.DiskRows > 0 || cur.MinKey != null || cur.HasUnboundedKeys))
                            {
                                prevGroup.MergeKeyRange(cur.MinKey, cur.MaxKey, cur.HasUnboundedKeys);
                            }
                            cur.ClearKeyRange();
                            prevGroup.FlushThresholdBytes = threshold;
                            for (int m = 0; m < cur.MemberChildIds.Count; m++)
                            {
                                long mid = cur.MemberChildIds[m];
                                prevGroup.MemberChildIds.Add(mid);
                                _childToGroup[mid] = prevGroup;
                            }
                            if (lastIndexByBucket != null && lastIndexByBucket.TryGetValue(cur, out int curLast))
                            {
                                if (!lastIndexByBucket.TryGetValue(prevGroup, out int pLast) || curLast > pLast)
                                {
                                    lastIndexByBucket[prevGroup] = curLast;
                                }
                                lastIndexByBucket.Remove(cur);
                            }
                            cur.MemberChildIds.Clear();
                            _buckets.Remove(cur.BucketId);
                            cur = prevGroup;
                            prevGroup = cur;
                        }
                        else
                        {
                            cur.ParentId = parentId;
                            cur.FlushThresholdBytes = threshold;
                            if (!curIsInteriorToPrev)
                            {
                                prevGroup = cur;
                            }
                        }
                    }
                    else
                    {
                        if (!TryAbsorbUnmappedChildLocked(orderedChildren, c, cid, groupSize, absorbCap, threshold, lastIndexByBucket, ref prevGroup))
                        {
                            long bucketKey = groupSize <= 1 ? cid : -(_nextGroupId++);
                            var created = new BEpsilonBucket
                            {
                                BucketId = bucketKey,
                                ParentId = parentId,
                                HeightAboveLeaves = 1,
                                FlushThresholdBytes = threshold
                            };
                            created.MemberChildIds.Add(cid);
                            _buckets.Add(bucketKey, created);
                            _childToGroup[cid] = created;
                            newlyCreated ??= new List<BEpsilonBucket>();
                            newlyCreated.Add(created);
                            prevGroup = created;
                        }
                    }
                }
            }
            finally
            {
                _lastIndexByBucketScratch.Clear();
            }

            // Step 2: Attach routed slices into their contiguous sibling buckets, coalescing adjacent slices.
            for (int r = 0; r < routed.Count; r++)
            {
                var (inIdx, childId, _, relOff, len) = routed[r];
                var src = sourceSlices[inIdx];
                long sliceBytes = (long)len * src.Entry.AvgRowBytes;

                if (!_childToGroup.TryGetValue(childId, out var bucketBuf))
                {
                    long bucketKey = groupSize <= 1 ? childId : -(_nextGroupId++);
                    bucketBuf = new BEpsilonBucket
                    {
                        BucketId = bucketKey,
                        ParentId = parentId,
                        HeightAboveLeaves = 1,
                        FlushThresholdBytes = threshold
                    };
                    bucketBuf.MemberChildIds.Add(childId);
                    _buckets.Add(bucketKey, bucketBuf);
                    _childToGroup[childId] = bucketBuf;
                }

                int newOff = src.Offset + relOff;
                var memList = bucketBuf.MemSlices;
                if (memList.Count > 0)
                {
                    var last = memList[memList.Count - 1];
                    if (ReferenceEquals(last.Entry, src.Entry) && last.Offset + last.Length == newOff)
                    {
                        memList[memList.Count - 1] = new BEpsilonMemSlice(last.Entry, last.Offset, last.Length + len);
                    }
                    else
                    {
                        memList.Add(new BEpsilonMemSlice(src.Entry, newOff, len));
                    }
                }
                else
                {
                    memList.Add(new BEpsilonMemSlice(src.Entry, newOff, len));
                }

                bucketBuf.MemBytes += sliceBytes;
                bucketBuf.MemRows += len;
                bucketBuf.TotalRows += len;
                _totalBufferedBytes += sliceBytes;
                BEpsilonStats.UpdatePeakBufferedBytes(_totalBufferedBytes);
            }

            // Prune any newly created groups that received 0 slices in this flush.
            if (newlyCreated != null)
            {
                for (int i = 0; i < newlyCreated.Count; i++)
                {
                    var nb = newlyCreated[i];
                    if (nb.Pages.Count == 0 && nb.MemSlices.Count == 0 && nb.TotalRows == 0)
                    {
                        RemoveBucketLocked(nb);
                    }
                }
            }

            // Emit left-to-right ordered group IDs for the continuous elevator sweep.
            BEpsilonBucket? lastEmitted = null;
            for (int c = 0; c < orderedChildren.Count; c++)
            {
                if (_childToGroup.TryGetValue(orderedChildren[c], out var g) && !ReferenceEquals(g, lastEmitted))
                {
                    orderedGroupIdsOut.Add(g.BucketId);
                    lastEmitted = g;
                }
            }

            UpdateDynamicCapLocked();
        }

        private void ClearPinStateLocked()
        {
            _pinnedInternalCascadeBucketId = 0;
            _pinnedInternalCascadeInitialBytes = 0;
            _pinnedInternalBackpressureSlices = 0;
        }

        private long ComputeCascadeValveOrSliceCapLocked(
            BEpsilonBucket cascadeBucket,
            long maxInternalCascadeBytes,
            long maxDirectBytes,
            long safeDirectL1Bytes,
            out BEpsilonBucket? fullL1ToDrain)
        {
            const int chunkTailPageReserve = 16;
            int maxDirectPages = BEpsilonTreeStage.ProductionMaxMergeRamPages;
            long maxNoL1Slice = Math.Min(maxInternalCascadeBytes, Math.Max(1L, (maxDirectBytes * 4L) / 5L));
            int slicePagesEstimate = (int)((maxNoL1Slice + _bufferPageTargetBytes - 1) / _bufferPageTargetBytes);
            int safeDirectPages = Math.Clamp(
                maxDirectPages - chunkTailPageReserve - slicePagesEstimate,
                BEpsilonTreeStage.MaxMergeRamPages * 2,
                (maxDirectPages * 3) / 4);

            BEpsilonBucket? heaviestGlobalL1 = null;
            long heaviestGlobalEffBytes = 0;
            BEpsilonBucket? pageFullL1 = null;
            BEpsilonBucket? tightestChildL1 = null;
            long tightestChildHeadroom = long.MaxValue;
            foreach (var nb in _buckets.Values)
            {
                if (nb.HeightAboveLeaves != 1 || nb.Pages.Count == 0)
                {
                    continue;
                }
                long effBytes = Math.Max(nb.DiskBytes, (long)nb.Pages.Count * BEpsilonTreeStage.MinEstimatedDirectPageBytes);
                if (heaviestGlobalL1 == null || effBytes > heaviestGlobalEffBytes)
                {
                    heaviestGlobalL1 = nb;
                    heaviestGlobalEffBytes = effBytes;
                }
                if (nb.Pages.Count >= safeDirectPages && (pageFullL1 == null || nb.Pages.Count > pageFullL1.Pages.Count))
                {
                    pageFullL1 = nb;
                }
                if (cascadeBucket.HeightAboveLeaves == 2 && nb.ParentId == cascadeBucket.BucketId)
                {
                    long byteHeadroom = maxDirectBytes - effBytes;
                    long pageHeadroomBytes = (long)Math.Max(0, maxDirectPages - nb.Pages.Count - chunkTailPageReserve) * _bufferPageTargetBytes;
                    long childHeadroom = Math.Min(byteHeadroom, pageHeadroomBytes);
                    if (tightestChildL1 == null || childHeadroom < tightestChildHeadroom)
                    {
                        tightestChildL1 = nb;
                        tightestChildHeadroom = childHeadroom;
                    }
                }
            }
            if (heaviestGlobalL1 != null && heaviestGlobalEffBytes >= safeDirectL1Bytes)
            {
                fullL1ToDrain = heaviestGlobalL1;
                return 0;
            }
            if (pageFullL1 != null)
            {
                fullL1ToDrain = pageFullL1;
                return 0;
            }
            if (cascadeBucket.HeightAboveLeaves == 2)
            {
                long emptyHeadroom = Math.Min(
                    maxDirectBytes,
                    (long)Math.Max(0, maxDirectPages - chunkTailPageReserve) * _bufferPageTargetBytes);
                long headroom = tightestChildL1 != null ? tightestChildHeadroom : emptyHeadroom;
                long firstPageBytes = Math.Max(0, cascadeBucket.Pages[0].ByteSize);
                long minSliceFloor = Math.Min(
                    Math.Min(maxInternalCascadeBytes, maxDirectBytes / 4L),
                    Math.Max(_bufferPageTargetBytes * 8L, maxInternalCascadeBytes / 8L));
                if (tightestChildL1 != null &&
                    (firstPageBytes > headroom || (cascadeBucket.DiskBytes > headroom && (headroom * 4L) / 5L < minSliceFloor)))
                {
                    fullL1ToDrain = tightestChildL1;
                    return 0;
                }
                if (cascadeBucket.DiskBytes > headroom)
                {
                    // Account for StealBucketPagesLocked's 1.25x tail tolerance so child L1 stays within direct-merge byte and page ceilings.
                    long capped = (headroom * 4L) / 5L;
                    fullL1ToDrain = null;
                    return Math.Min(maxInternalCascadeBytes, Math.Max(1L, capped));
                }
            }
            fullL1ToDrain = null;
            return maxInternalCascadeBytes;
        }

        private BEpsilonBucket? FindLowerHeightYieldTargetLocked(int yieldedHeight)
        {
            BEpsilonBucket? heaviestL1 = null;
            BEpsilonBucket? lowerInternal = null;
            int bestInternalHeight = int.MaxValue;
            foreach (var nb in _buckets.Values)
            {
                if (nb.Pages.Count == 0 || nb.HeightAboveLeaves >= yieldedHeight)
                {
                    continue;
                }
                if (nb.HeightAboveLeaves == 1)
                {
                    if (heaviestL1 == null || nb.DiskBytes > heaviestL1.DiskBytes)
                    {
                        heaviestL1 = nb;
                    }
                }
                else if (nb.HeightAboveLeaves < bestInternalHeight ||
                         (nb.HeightAboveLeaves == bestInternalHeight && (lowerInternal == null || nb.DiskBytes > lowerInternal.DiskBytes)))
                {
                    bestInternalHeight = nb.HeightAboveLeaves;
                    lowerInternal = nb;
                }
            }
            return heaviestL1 ?? lowerInternal;
        }

        private void RemoveBucketLocked(BEpsilonBucket nb)
        {
            if (!_buckets.TryGetValue(nb.BucketId, out var existing) || !ReferenceEquals(existing, nb))
            {
                return;
            }
            _buckets.Remove(nb.BucketId);
            if (_pinnedInternalCascadeBucketId == nb.BucketId)
            {
                ClearPinStateLocked();
            }
            SyncLiveInternalCountLocked(nb);
            for (int i = 0; i < nb.MemberChildIds.Count; i++)
            {
                _childToGroup.Remove(nb.MemberChildIds[i]);
            }
            nb.MemberChildIds.Clear();
            if (_orderedGroupIds.Count > _buckets.Count * 2 + 64)
            {
                int write = 0;
                for (int r = 0; r < _orderedGroupIds.Count; r++)
                {
                    long gid = _orderedGroupIds[r];
                    if (_buckets.ContainsKey(gid))
                    {
                        _orderedGroupIds[write++] = gid;
                    }
                }
                if (write < _orderedGroupIds.Count)
                {
                    _orderedGroupIds.RemoveRange(write, _orderedGroupIds.Count - write);
                }
            }
            UpdateDynamicCapLocked();
        }

        private BEpsilonWorkItem? TryStealIfAcceptedLocked(
            BEpsilonBucket nb,
            long maxStealBytes,
            in BEpsilonLookaheadFilter filter,
            bool useFilter,
            out bool deferredByFilter,
            int nextCursorIdx = -1,
            int orderedCount = 0,
            bool underBackpressure = false)
        {
            if (useFilter && !filter.CanAccept(nb.HeightAboveLeaves, nb.Pages.Count, nb.DiskBytes))
            {
                deferredByFilter = true;
                return null;
            }
            deferredByFilter = false;
            if (nextCursorIdx >= 0 && orderedCount > 0)
            {
                _elevatorCursor = nextCursorIdx % orderedCount;
            }
            return StealBucketPagesLocked(nb, maxStealBytes, underBackpressure);
        }

        private BEpsilonWorkItem? TryStealNextBucketLocked(bool isWatermark)
            => TryStealNextBucketLocked(isWatermark, default, useFilter: false, out _);

        private BEpsilonWorkItem? TryStealNextBucketLocked(
            bool isWatermark,
            in BEpsilonLookaheadFilter filter,
            bool useFilter,
            out bool deferredByFilter)
        {
            deferredByFilter = false;
            if (_directQueue.Count > 0)
            {
                if (useFilter)
                {
                    var peek = _directQueue.Peek();
                    if (!filter.CanAccept(peek.HeightAboveLeaves, peek.Pages.Count, peek.ByteSize))
                    {
                        deferredByFilter = true;
                        return null;
                    }
                }
                var item = _directQueue.Dequeue();
                _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - item.ByteSize);
                _inFlightBytes += item.ByteSize;
                if (_trackKeyBounds)
                {
                    (_inFlightItems ??= new List<BEpsilonWorkItem>(4)).Add(item);
                }
                return item;
            }

            if (_buckets.Count == 0)
            {
                return null;
            }

            bool productionScale = _l1FlushBytes >= 1L * 1024 * 1024;
            long effectiveCap = EffectiveMaxBufferedBytes;
            long mergeBudget = Math.Max(0, _mergeBudgetProvider?.Invoke() ?? 0);
            long maxDirectBytes = GetMaxDirectMergeBytes(mergeBudget);
            long safeDirectL1Bytes = GetSafeDirectL1Bytes(maxDirectBytes);
            GetInternalCascadeThresholds(effectiveCap, maxDirectBytes, safeDirectL1Bytes, out bool hasDirectHeadroom, out long minIdleInt, out long productionL2ReadyBytes);
            long maxInternalCascadeBytes = productionScale
                ? Math.Max(_internalFlushBytes * 2, 64L * 1024 * 1024)
                : _internalFlushBytes * 2;
            bool hardBackpressure = _spaceWakeTcs != null || _totalBufferedBytes >= (effectiveCap * 85) / 100;

            // 0. Watermark internal cascades: top-down by height, draining full L1s and capping L2 slices within direct-merge headroom.
            if (isWatermark)
            {
                BEpsilonBucket? cascadeCandidate = null;
                int bestHeight = 1;
                long bestBytes = -1;
                foreach (var nb in _buckets.Values)
                {
                    if (nb.HeightAboveLeaves < 2 || nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    if (nb.HeightAboveLeaves > bestHeight || (nb.HeightAboveLeaves == bestHeight && nb.DiskBytes > bestBytes))
                    {
                        bestHeight = nb.HeightAboveLeaves;
                        bestBytes = nb.DiskBytes;
                        cascadeCandidate = nb;
                    }
                }
                if (cascadeCandidate != null)
                {
                    if (_pinnedInternalCascadeBucketId != 0 &&
                        _buckets.TryGetValue(_pinnedInternalCascadeBucketId, out var pinnedWm) &&
                        pinnedWm.HeightAboveLeaves == bestHeight &&
                        pinnedWm.Pages.Count > 0)
                    {
                        cascadeCandidate = pinnedWm;
                    }
                    long wmSliceCap = maxInternalCascadeBytes;
                    if (hasDirectHeadroom)
                    {
                        wmSliceCap = ComputeCascadeValveOrSliceCapLocked(cascadeCandidate, maxInternalCascadeBytes, maxDirectBytes, safeDirectL1Bytes, out var fullL1Wm);
                        if (fullL1Wm != null)
                        {
                            return StealBucketPagesLocked(fullL1Wm);
                        }
                    }
                    return StealBucketPagesLocked(cascadeCandidate, wmSliceCap);
                }
            }

            // 0.5. Pinned internal cascade completion (!isWatermark, production scale): keep cascading the active subtree while preserving direct-merge L1 headroom and yielding under hard backpressure.
            if (!isWatermark &&
                productionScale &&
                _pinnedInternalCascadeBucketId != 0 &&
                _buckets.TryGetValue(_pinnedInternalCascadeBucketId, out var pinnedActive) &&
                pinnedActive.HeightAboveLeaves >= 2 &&
                pinnedActive.Pages.Count > 0)
            {
                long pinnedSliceCap = maxInternalCascadeBytes;
                if (hasDirectHeadroom)
                {
                    pinnedSliceCap = ComputeCascadeValveOrSliceCapLocked(pinnedActive, maxInternalCascadeBytes, maxDirectBytes, safeDirectL1Bytes, out var fullL1);
                    if (fullL1 != null)
                    {
                        return TryStealIfAcceptedLocked(fullL1, 0, in filter, useFilter, out deferredByFilter);
                    }
                }
                bool shouldYieldPin = hardBackpressure &&
                    ((pinnedActive.HeightAboveLeaves >= 3 && _pinnedInternalBackpressureSlices >= MaxConsecutiveUpperPinnedSlicesUnderBackpressure) ||
                     (pinnedActive.HeightAboveLeaves == 2 && productionL2ReadyBytes == 0 && _pinnedInternalBackpressureSlices >= SmallCapMaxL2PinnedSlicesUnderBackpressure));
                if (shouldYieldPin)
                {
                    var yieldTarget = FindLowerHeightYieldTargetLocked(pinnedActive.HeightAboveLeaves);
                    if (yieldTarget != null)
                    {
                        long oldPinnedId = pinnedActive.BucketId;
                        long yieldCap = yieldTarget.HeightAboveLeaves >= 2 ? maxInternalCascadeBytes : 0;
                        if (yieldTarget.HeightAboveLeaves == 2 && hasDirectHeadroom)
                        {
                            yieldCap = ComputeCascadeValveOrSliceCapLocked(yieldTarget, maxInternalCascadeBytes, maxDirectBytes, safeDirectL1Bytes, out _);
                        }
                        var stolenYield = TryStealIfAcceptedLocked(yieldTarget, yieldCap, in filter, useFilter, out deferredByFilter, underBackpressure: hardBackpressure);
                        if (stolenYield != null && !useFilter && _pinnedInternalCascadeBucketId == oldPinnedId)
                        {
                            ClearPinStateLocked();
                        }
                        return stolenYield;
                    }
                    if (!useFilter)
                    {
                        ClearPinStateLocked();
                    }
                }
                else
                {
                    return TryStealIfAcceptedLocked(pinnedActive, pinnedSliceCap, in filter, useFilter, out deferredByFilter, underBackpressure: hardBackpressure);
                }
            }

            // 1. Hot-bucket preempt (normal mode): drain skewed L1 >= 2x threshold; preserve Step 1b hot internal preempt when large L2 accumulation is inactive.
            if (!isWatermark)
            {
                BEpsilonBucket? hotBest = null;
                foreach (var nb in _buckets.Values)
                {
                    if (nb.HeightAboveLeaves != 1 || nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    long thresh = nb.FlushThresholdBytes > 0 ? nb.FlushThresholdBytes : _l1FlushBytes;
                    if (nb.DiskBytes >= thresh * 2 && (hotBest == null || nb.DiskBytes > hotBest.DiskBytes))
                    {
                        hotBest = nb;
                    }
                }
                if (hotBest != null)
                {
                    return TryStealIfAcceptedLocked(hotBest, 0, in filter, useFilter, out deferredByFilter);
                }

                if (productionL2ReadyBytes == 0 && _spaceWakeTcs == null && _totalBufferedBytes < (effectiveCap * 80) / 100)
                {
                    BEpsilonBucket? hotInternal = null;
                    int bestHeight = int.MaxValue;
                    long bestBytes = -1;
                    foreach (var nb in _buckets.Values)
                    {
                        if (nb.HeightAboveLeaves < 2 || nb.Pages.Count == 0)
                        {
                            continue;
                        }
                        long thresh = nb.FlushThresholdBytes > 0 ? nb.FlushThresholdBytes : _internalFlushBytes;
                        if (nb.DiskBytes >= thresh * 2 &&
                            (nb.HeightAboveLeaves < bestHeight || (nb.HeightAboveLeaves == bestHeight && nb.DiskBytes > bestBytes)))
                        {
                            bestHeight = nb.HeightAboveLeaves;
                            bestBytes = nb.DiskBytes;
                            hotInternal = nb;
                        }
                    }
                    if (hotInternal != null)
                    {
                        if (_pinnedInternalCascadeBucketId != 0 &&
                            _buckets.TryGetValue(_pinnedInternalCascadeBucketId, out var pinnedHot) &&
                            pinnedHot.HeightAboveLeaves == bestHeight &&
                            pinnedHot.Pages.Count > 0)
                        {
                            long pThresh = pinnedHot.FlushThresholdBytes > 0 ? pinnedHot.FlushThresholdBytes : _internalFlushBytes;
                            if (pinnedHot.DiskBytes >= pThresh * 2)
                            {
                                hotInternal = pinnedHot;
                            }
                        }
                        long sliceCap = maxInternalCascadeBytes;
                        if (hasDirectHeadroom && hotInternal.HeightAboveLeaves == 2)
                        {
                            sliceCap = ComputeCascadeValveOrSliceCapLocked(hotInternal, maxInternalCascadeBytes, maxDirectBytes, safeDirectL1Bytes, out var hotFullL1);
                            if (hotFullL1 != null)
                            {
                                return TryStealIfAcceptedLocked(hotFullL1, 0, in filter, useFilter, out deferredByFilter);
                            }
                        }
                        return TryStealIfAcceptedLocked(hotInternal, sliceCap, in filter, useFilter, out deferredByFilter, underBackpressure: false);
                    }
                }
            }

            // 2. Soft-ramp cruise mode: phase-shift buckets smoothly once reservoir reaches 50%.
            bool cruiseMode = false;
            if (!isWatermark)
            {
                int activeGroups = Math.Max(1, _orderedGroupIds.Count);
                long maxThresh = _l1FlushBytes;
                foreach (var kv in _buckets)
                {
                    if (kv.Value.FlushThresholdBytes > maxThresh)
                    {
                        maxThresh = kv.Value.FlushThresholdBytes;
                    }
                }
                long reservoirTarget = Math.Min(EffectiveMaxBufferedBytes, (long)activeGroups * maxThresh);
                long softStart = activeGroups <= 16 ? _l1FlushBytes : reservoirTarget / 2;
                cruiseMode = _totalBufferedBytes >= softStart;
            }

            // 3. Left-to-right elevator cursor sweep over _orderedGroupIds.
            int count = _orderedGroupIds.Count;
            if (count > 0)
            {
                if (_elevatorCursor >= count || _elevatorCursor < 0)
                {
                    _elevatorCursor = 0;
                }
                for (int k = 0; k < count; k++)
                {
                    int idx = (_elevatorCursor + k) % count;
                    long gid = _orderedGroupIds[idx];
                    if (!_buckets.TryGetValue(gid, out var nb) || nb.HeightAboveLeaves != 1 || nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    if (!isWatermark)
                    {
                        long thresh = nb.FlushThresholdBytes > 0 ? nb.FlushThresholdBytes : _l1FlushBytes;
                        long floor = cruiseMode ? Math.Max(_l1FlushBytes, (thresh * 3) / 4) : thresh;
                        if (nb.DiskBytes < floor)
                        {
                            continue;
                        }
                    }
                    return TryStealIfAcceptedLocked(nb, 0, in filter, useFilter, out deferredByFilter, idx + 1, count);
                }
            }

            // 3b. Normal-mode internal cascade: closest-to-leaves once ready (oldest-touch on large budgeted reservoirs, heaviest otherwise).
            if (!isWatermark && _spaceWakeTcs == null && _totalBufferedBytes < (effectiveCap * 85) / 100)
            {
                BEpsilonBucket? readyInternal = null;
                int bestHeight = int.MaxValue;
                foreach (var nb in _buckets.Values)
                {
                    if (nb.HeightAboveLeaves < 2 || nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    long baseThresh = nb.FlushThresholdBytes > 0 ? nb.FlushThresholdBytes : _internalFlushBytes;
                    long thresh = productionL2ReadyBytes > 0 ? Math.Max(baseThresh, productionL2ReadyBytes) : baseThresh;
                    if (nb.DiskBytes < thresh)
                    {
                        continue;
                    }
                    bool betterSameHeight = readyInternal == null || (productionL2ReadyBytes > 0
                        ? (nb.LastTouchedTicks < readyInternal.LastTouchedTicks ||
                           (nb.LastTouchedTicks == readyInternal.LastTouchedTicks && nb.DiskBytes > readyInternal.DiskBytes))
                        : nb.DiskBytes > readyInternal.DiskBytes);
                    if (nb.HeightAboveLeaves < bestHeight || (nb.HeightAboveLeaves == bestHeight && betterSameHeight))
                    {
                        bestHeight = nb.HeightAboveLeaves;
                        readyInternal = nb;
                    }
                }
                if (readyInternal != null)
                {
                    if (_pinnedInternalCascadeBucketId != 0 &&
                        _buckets.TryGetValue(_pinnedInternalCascadeBucketId, out var pinnedReady) &&
                        pinnedReady.HeightAboveLeaves == bestHeight &&
                        pinnedReady.Pages.Count > 0)
                    {
                        long pBase = pinnedReady.FlushThresholdBytes > 0 ? pinnedReady.FlushThresholdBytes : _internalFlushBytes;
                        long pThresh = productionL2ReadyBytes > 0 ? Math.Max(pBase, productionL2ReadyBytes) : pBase;
                        if (pinnedReady.DiskBytes >= pThresh)
                        {
                            readyInternal = pinnedReady;
                        }
                    }
                    long readyCap = maxInternalCascadeBytes;
                    if (hasDirectHeadroom && readyInternal.HeightAboveLeaves == 2)
                    {
                        readyCap = ComputeCascadeValveOrSliceCapLocked(readyInternal, maxInternalCascadeBytes, maxDirectBytes, safeDirectL1Bytes, out var readyFullL1);
                        if (readyFullL1 != null)
                        {
                            return TryStealIfAcceptedLocked(readyFullL1, 0, in filter, useFilter, out deferredByFilter);
                        }
                    }
                    return TryStealIfAcceptedLocked(readyInternal, readyCap, in filter, useFilter, out deferredByFilter, underBackpressure: false);
                }
            }

            // 4a. Continuous idle LRU sweep (non-backpressure): drain oldest L1 >= GetMinIdleL1Bytes, then closest-to-leaves L2+ >= minIdleInt.
            long l1BackpressureBatch = Math.Min(
                Math.Max(_l1FlushBytes * 2, _maxGroupFlushBytes),
                Math.Max(_l1FlushBytes, effectiveCap / 8));
            if (!isWatermark && !hardBackpressure && _inFlightDoneTcs == null)
            {
                BEpsilonBucket? bestIdleL1 = null;
                int bestIdleL1Idx = -1;
                if (count > 0)
                {
                    for (int k = 0; k < count; k++)
                    {
                        int idx = (_elevatorCursor + k) % count;
                        long gid = _orderedGroupIds[idx];
                        if (_buckets.TryGetValue(gid, out var nb) &&
                            nb.HeightAboveLeaves == 1 &&
                            nb.Pages.Count > 0 &&
                            nb.DiskBytes >= GetMinIdleL1Bytes(nb))
                        {
                            if (bestIdleL1 == null || nb.LastTouchedTicks < bestIdleL1.LastTouchedTicks)
                            {
                                bestIdleL1 = nb;
                                bestIdleL1Idx = idx;
                            }
                        }
                    }
                }

                BEpsilonBucket? heaviestL1 = null;
                long maxL1Disk = 0;
                long totalL1Disk = 0;
                BEpsilonBucket? idleInternal = null;
                int idleIntHeight = int.MaxValue;
                BEpsilonBucket? pinnedIdle = null;
                if (_pinnedInternalCascadeBucketId != 0 &&
                    _buckets.TryGetValue(_pinnedInternalCascadeBucketId, out var pinned) &&
                    pinned.HeightAboveLeaves >= 2 &&
                    pinned.Pages.Count > 0 &&
                    pinned.DiskBytes >= minIdleInt)
                {
                    pinnedIdle = pinned;
                }
                foreach (var nb in _buckets.Values)
                {
                    if (nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    if (nb.HeightAboveLeaves == 1)
                    {
                        totalL1Disk += nb.DiskBytes;
                        if (nb.DiskBytes > maxL1Disk)
                        {
                            maxL1Disk = nb.DiskBytes;
                            heaviestL1 = nb;
                        }
                        if (nb.DiskBytes >= GetMinIdleL1Bytes(nb) &&
                            (bestIdleL1 == null ||
                             nb.LastTouchedTicks < bestIdleL1.LastTouchedTicks))
                        {
                            bestIdleL1 = nb;
                            bestIdleL1Idx = -1;
                        }
                    }
                    else if (nb.HeightAboveLeaves >= 2 && nb.DiskBytes >= minIdleInt)
                    {
                        if (nb.HeightAboveLeaves < idleIntHeight ||
                            (nb.HeightAboveLeaves == idleIntHeight &&
                             (idleInternal == null ||
                              nb.LastTouchedTicks < idleInternal.LastTouchedTicks ||
                              (nb.LastTouchedTicks == idleInternal.LastTouchedTicks && nb.DiskBytes > idleInternal.DiskBytes))))
                        {
                            idleIntHeight = nb.HeightAboveLeaves;
                            idleInternal = nb;
                        }
                    }
                }
                if (bestIdleL1 != null)
                {
                    return TryStealIfAcceptedLocked(bestIdleL1, 0, in filter, useFilter, out deferredByFilter, bestIdleL1Idx >= 0 ? bestIdleL1Idx + 1 : -1, count);
                }
                long subL1DrainFloor = _l1FlushBytes >= 1L * 1024 * 1024
                    ? Math.Max(l1BackpressureBatch, effectiveCap / 2)
                    : l1BackpressureBatch;
                if (idleInternal != null && maxL1Disk > 0 && totalL1Disk >= subL1DrainFloor)
                {
                    // High-fanout L2+ cascades can create many sub-MinIdleL1 L1 buckets.
                    // Drain those L1 buckets in LRU/elevator order before cascading another L2+.
                    BEpsilonBucket? bestSubL1 = null;
                    int bestSubL1Idx = -1;
                    if (count > 0)
                    {
                        long idleFloor = maxL1Disk / 2;
                        for (int k = 0; k < count; k++)
                        {
                            int idx = (_elevatorCursor + k) % count;
                            long gid = _orderedGroupIds[idx];
                            if (_buckets.TryGetValue(gid, out var nb) &&
                                nb.HeightAboveLeaves == 1 &&
                                nb.Pages.Count > 0 &&
                                nb.DiskBytes >= idleFloor)
                            {
                                if (bestSubL1 == null || nb.LastTouchedTicks < bestSubL1.LastTouchedTicks)
                                {
                                    bestSubL1 = nb;
                                    bestSubL1Idx = idx;
                                }
                            }
                        }
                    }
                    if (bestSubL1 != null)
                    {
                        return TryStealIfAcceptedLocked(bestSubL1, 0, in filter, useFilter, out deferredByFilter, bestSubL1Idx >= 0 ? bestSubL1Idx + 1 : -1, count);
                    }
                    if (heaviestL1 != null)
                    {
                        return TryStealIfAcceptedLocked(heaviestL1, 0, in filter, useFilter, out deferredByFilter);
                    }
                }
                if (pinnedIdle != null && idleInternal != null && pinnedIdle.HeightAboveLeaves == idleIntHeight)
                {
                    idleInternal = pinnedIdle;
                }
                if (idleInternal != null)
                {
                    long idleCap = maxInternalCascadeBytes;
                    if (hasDirectHeadroom && idleInternal.HeightAboveLeaves == 2)
                    {
                        idleCap = ComputeCascadeValveOrSliceCapLocked(idleInternal, maxInternalCascadeBytes, maxDirectBytes, safeDirectL1Bytes, out var idleFullL1);
                        if (idleFullL1 != null)
                        {
                            return TryStealIfAcceptedLocked(idleFullL1, 0, in filter, useFilter, out deferredByFilter);
                        }
                    }
                    return TryStealIfAcceptedLocked(idleInternal, idleCap, in filter, useFilter, out deferredByFilter, underBackpressure: false);
                }
            }

            // 4b. Hard backpressure safety valve (_spaceWakeTcs != null or >= 85% cap):
            //     drill bottom-up (closest to leaves first) with fallbackInternal so Stage 1 is
            //     never stalled by sub-threshold buckets, concentrating partial upper-level steals
            //     on the pinned bucket so its direct children fill rapidly.
            if (!isWatermark && hardBackpressure)
            {
                BEpsilonBucket? heaviest = null;
                long maxDisk = 0;
                long totalL1Disk = 0;
                BEpsilonBucket? readyInternal = null;
                int readyIntHeight = int.MaxValue;
                long readyIntDisk = 0;
                BEpsilonBucket? fallbackInternal = null;
                int fallbackIntHeight = int.MaxValue;
                long fallbackIntDisk = 0;
                // Only prefer a lower internal level (e.g. L2 over L3) once it has accumulated enough data
                // to produce meaningful child buckets (min(internalFlush / 2, 2 * l1Flush): 8 MB on sinks,
                // 16 MB on MultiJoin); otherwise cascade a capped slice from a higher level first, concentrating
                // slices on the pinned upper bucket so its children fill rapidly instead of spreading across
                // every upper bucket in the tree.
                long minReadyInternalBytes = Math.Max(1, Math.Min(_internalFlushBytes / 2, _l1FlushBytes * 2));
                BEpsilonBucket? pinnedCandidate = null;
                if (_pinnedInternalCascadeBucketId != 0 &&
                    _buckets.TryGetValue(_pinnedInternalCascadeBucketId, out var pinned) &&
                    pinned.HeightAboveLeaves >= 2 &&
                    pinned.Pages.Count > 0 &&
                    pinned.DiskBytes >= minReadyInternalBytes)
                {
                    pinnedCandidate = pinned;
                }
                foreach (var nb in _buckets.Values)
                {
                    if (nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    if (nb.HeightAboveLeaves == 1)
                    {
                        totalL1Disk += nb.DiskBytes;
                        if (nb.DiskBytes > maxDisk)
                        {
                            maxDisk = nb.DiskBytes;
                            heaviest = nb;
                        }
                    }
                    else if (nb.HeightAboveLeaves >= 2)
                    {
                        if (nb.DiskBytes >= minReadyInternalBytes &&
                            (nb.HeightAboveLeaves < readyIntHeight || (nb.HeightAboveLeaves == readyIntHeight && nb.DiskBytes > readyIntDisk)))
                        {
                            readyIntHeight = nb.HeightAboveLeaves;
                            readyIntDisk = nb.DiskBytes;
                            readyInternal = nb;
                        }
                        if (nb.HeightAboveLeaves < fallbackIntHeight || (nb.HeightAboveLeaves == fallbackIntHeight && nb.DiskBytes > fallbackIntDisk))
                        {
                            fallbackIntHeight = nb.HeightAboveLeaves;
                            fallbackIntDisk = nb.DiskBytes;
                            fallbackInternal = nb;
                        }
                    }
                }
                if (pinnedCandidate != null && readyInternal != null && pinnedCandidate.HeightAboveLeaves == readyIntHeight)
                {
                    // Concentrate slices on the same upper bucket so its direct children fill fast.
                    readyInternal = pinnedCandidate;
                }
                var heaviestInternal = readyInternal ?? fallbackInternal;
                // Drain L1 when any L1 bucket has >= l1Flush / 2, when no height >= 2 buckets remain,
                // or once L1 already holds a full batch of bytes ready to free (prevents cascading every
                // small L2 bucket when L2 fan-out produces L1 buckets smaller than l1Flush / 2).
                if (maxDisk >= _l1FlushBytes / 2 ||
                    heaviestInternal == null ||
                    (maxDisk > 0 && totalL1Disk >= l1BackpressureBatch))
                {
                    if (maxDisk > 0 && count > 0)
                    {
                        long bpFloor = maxDisk / 2;
                        for (int k = 0; k < count; k++)
                        {
                            int idx = (_elevatorCursor + k) % count;
                            long gid = _orderedGroupIds[idx];
                            if (_buckets.TryGetValue(gid, out var nb) &&
                                nb.HeightAboveLeaves == 1 &&
                                nb.Pages.Count > 0 &&
                                nb.DiskBytes >= bpFloor)
                            {
                                return TryStealIfAcceptedLocked(nb, 0, in filter, useFilter, out deferredByFilter, idx + 1, count);
                            }
                        }
                    }
                    if (heaviest != null)
                    {
                        return TryStealIfAcceptedLocked(heaviest, 0, in filter, useFilter, out deferredByFilter);
                    }
                }
                if (heaviestInternal != null)
                {
                    long bpCap = maxInternalCascadeBytes;
                    if (hasDirectHeadroom && heaviestInternal.HeightAboveLeaves == 2)
                    {
                        bpCap = ComputeCascadeValveOrSliceCapLocked(heaviestInternal, maxInternalCascadeBytes, maxDirectBytes, safeDirectL1Bytes, out var bpFullL1);
                        if (bpFullL1 != null)
                        {
                            return TryStealIfAcceptedLocked(bpFullL1, 0, in filter, useFilter, out deferredByFilter);
                        }
                    }
                    return TryStealIfAcceptedLocked(heaviestInternal, bpCap, in filter, useFilter, out deferredByFilter, underBackpressure: true);
                }
            }

            // 5. Watermark fallback: catch any bucket not present in _orderedGroupIds.
            if (isWatermark)
            {
                foreach (var kv in _buckets)
                {
                    if (kv.Value.Pages.Count > 0)
                    {
                        return StealBucketPagesLocked(kv.Value, maxInternalCascadeBytes);
                    }
                }
            }

            return null;
        }

        private BEpsilonWorkItem StealBucketPagesLocked(BEpsilonBucket nb, long maxStealBytes = 0, bool underBackpressure = false)
        {
            int totalPages = nb.Pages.Count;
            bool partialSteal = maxStealBytes > 0 &&
                                nb.HeightAboveLeaves >= 2 &&
                                totalPages > 1 &&
                                nb.DiskBytes > maxStealBytes + maxStealBytes / 4;
            List<BEpsilonBufferPageRef> stolen;
            long stolenBytes;
            long stolenRows;
            int heightAboveLeaves = nb.HeightAboveLeaves;
            long lastTouchedTicks = nb.LastTouchedTicks;
            var minKey = nb.MinKey;
            var maxKey = nb.MaxKey;
            bool unbounded = nb.HasUnboundedKeys;

            long sourceBucketTotalBytes = heightAboveLeaves >= 2
                ? (_pinnedInternalCascadeBucketId == nb.BucketId && _pinnedInternalCascadeInitialBytes > nb.DiskBytes
                    ? _pinnedInternalCascadeInitialBytes
                    : nb.DiskBytes)
                : nb.DiskBytes;

            if (partialSteal)
            {
                int takePages = 0;
                long stolenBytesSum = 0;
                long stolenRowsSum = 0;
                while (takePages < totalPages - 1)
                {
                    var pr = nb.Pages[takePages];
                    long nextBytes = stolenBytesSum + Math.Max(0, pr.ByteSize);
                    if (takePages > 0 && nextBytes > maxStealBytes)
                    {
                        break;
                    }
                    stolenBytesSum = nextBytes;
                    stolenRowsSum += Math.Max(0, pr.RowCount);
                    takePages++;
                    if (stolenBytesSum >= maxStealBytes)
                    {
                        break;
                    }
                }
                stolen = nb.Pages.GetRange(0, takePages);
                nb.Pages.RemoveRange(0, takePages);
                stolenBytes = Math.Clamp(stolenBytesSum, 0, nb.DiskBytes);
                stolenRows = Math.Clamp(stolenRowsSum, 0, nb.DiskRows);
                nb.DiskBytes -= stolenBytes;
                nb.DiskRows -= stolenRows;
                nb.TotalRows = nb.DiskRows + nb.MemRows;
                nb.BytesSinceTouch = 0;
                if (_pinnedInternalCascadeBucketId == nb.BucketId)
                {
                    _pinnedInternalCascadeInitialBytes = sourceBucketTotalBytes;
                    _pinnedInternalBackpressureSlices = underBackpressure ? _pinnedInternalBackpressureSlices + 1 : 0;
                }
                else
                {
                    _pinnedInternalCascadeBucketId = nb.BucketId;
                    _pinnedInternalCascadeInitialBytes = sourceBucketTotalBytes;
                    _pinnedInternalBackpressureSlices = underBackpressure ? 1 : 0;
                }
                // Keep nb's conservative key bounds since pages remain in nb.
            }
            else
            {
                stolen = nb.Pages;
                nb.Pages = new List<BEpsilonBufferPageRef>();
                stolenBytes = nb.DiskBytes;
                stolenRows = nb.DiskRows;
                nb.DiskBytes = 0;
                nb.DiskRows = 0;
                nb.TotalRows = nb.MemRows;
                nb.LastTouchedTicks = 0;
                nb.BytesSinceTouch = 0;
                nb.ClearKeyRange();
                if (_pinnedInternalCascadeBucketId == nb.BucketId)
                {
                    ClearPinStateLocked();
                }
            }

            _totalBufferedBytes = Math.Max(0, _totalBufferedBytes - stolenBytes);
            _inFlightBytes += stolenBytes;
            if (nb.Pages.Count == 0 && nb.MemSlices.Count == 0 && nb.PendingSpillCount == 0)
            {
                RemoveBucketLocked(nb);
            }
            else
            {
                SyncLiveInternalCountLocked(nb);
                UpdateDynamicCapLocked();
            }
            BEpsilonWorkItem item = _trackKeyBounds
                ? new BEpsilonBoundedWorkItem(stolen, stolenRows, stolenBytes, minKey, maxKey, unbounded, heightAboveLeaves, lastTouchedTicks, sourceBucketTotalBytes)
                : heightAboveLeaves >= 2
                    ? new BEpsilonInternalWorkItem(stolen, stolenRows, stolenBytes, heightAboveLeaves, lastTouchedTicks, sourceBucketTotalBytes)
                    : new BEpsilonWorkItem(stolen, stolenRows, stolenBytes);
            if (_trackKeyBounds)
            {
                (_inFlightItems ??= new List<BEpsilonWorkItem>(4)).Add(item);
            }
            return item;
        }

        private void SignalInFlightDoneLocked()
        {
            var tcs = _inFlightDoneTcs;
            if (tcs != null)
            {
                _inFlightDoneTcs = null;
                tcs.TrySetResult(true);
                // Step 4a suppresses idle drain while _inFlightDoneTcs != null; wake a parked Stage-2 drainer now.
                SignalDrainWakeLocked();
            }
        }

        private void SignalDrainWakeLocked()
        {
            var tcs = _drainWakeTcs;
            if (tcs != null)
            {
                _drainWakeTcs = null;
                tcs.TrySetResult(true);
            }
        }

        private void SignalSpaceWakeLocked()
        {
            var tcs = _spaceWakeTcs;
            if (tcs != null)
            {
                _spaceWakeTcs = null;
                tcs.TrySetResult(true);
            }
        }
    }
}
