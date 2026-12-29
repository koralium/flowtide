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
using System.Runtime.InteropServices;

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
            int maxDirectMergePages = BEpsilonTreeStage.ProductionMaxMergeRamPages,
            long maxDirectMergeBytes = BEpsilonTreeStage.ProductionMaxDirectMergeBytes,
            int minHybridPages = BEpsilonTreeStage.MaxMergeRamPages + 2,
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
            => CanAccept(heightAboveLeaves, pageCount, byteSize, runCount: 0, streamingRamBytes: 0);

        public bool CanAccept(int heightAboveLeaves, int pageCount, long byteSize, int runCount, long streamingRamBytes)
        {
            if (RejectInternalCascades && heightAboveLeaves >= 2)
            {
                return false;
            }
            if (!CheckMergeBudget || pageCount <= 1)
            {
                return true;
            }
            int effectiveRuns = runCount > 0 ? runCount : pageCount;
            long rawDirectBytes = Math.Max(byteSize, (long)pageCount * MinEstimatedDirectPageBytes);
            long estimatedDirectBytes = streamingRamBytes > 0
                ? (pageCount <= MaxDirectMergePages ? Math.Min(streamingRamBytes, rawDirectBytes) : streamingRamBytes)
                : rawDirectBytes;
            if (estimatedDirectBytes <= BaseDirectBytes)
            {
                return true;
            }
            // Defer when releasing current unblocks a single-pass direct or streaming merge that is currently blocked.
            bool fullDirectEligible = effectiveRuns <= MaxDirectMergePages && estimatedDirectBytes <= MaxDirectMergeBytes;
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
            // When single-pass cannot succeed even after current releases, defer if releasing current enables
            // Hybrid Partial Pass-1 or more than doubles its keep/compaction budget.
            if (effectiveRuns > MinHybridPages &&
                MaxDirectMergeBytes - BaseDirectBytes >= BaseDirectBytes &&
                HybridAvailableAfterCurrentBytes >= BaseDirectBytes &&
                (HybridAvailableNowBytes < BaseDirectBytes || HybridAvailableNowBytes < HybridAvailableAfterCurrentBytes - HybridAvailableNowBytes))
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
        internal const long RightSentinelNone = -1;
        internal const long RightSentinelUnbounded = -2;
        internal const long RightSentinelParentEdge = -3;
        private const long MaxDynamicCapMembersPerBucket = 256L;

        internal Func<long>? TimestampProviderForTests;
        internal long FreshIdleWindowTicks = Stopwatch.Frequency * 2L;
        internal Func<int, CancellationToken, Task>? DelayAsyncForTests;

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
            bool productionScale = _isProductionScale;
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
        private readonly bool _isProductionScale;
        private readonly long _minBucketFlushBytes;
        private readonly int _maxMergedPages;
        private readonly bool _trackKeyBounds;
        private readonly Func<long>? _mergeBudgetProvider;

        private readonly object _bufLock = new();
        private readonly Dictionary<long, BEpsilonBucket> _buckets = new();
        private readonly Dictionary<long, BEpsilonBucket> _childToGroup = new();
        private readonly Dictionary<long, BEpsilonBucket> _sentinelToBucket = new();
        private readonly Dictionary<long, BEpsilonBucket> _sentinelBoundaryToBucket = new();
        private readonly Dictionary<long, BEpsilonBucket> _tailBucketByParent = new();
        private readonly Dictionary<long, int> _memberCountByParent = new();
        private readonly Dictionary<long, long[]> _parentLastChildren = new();
        private long[]? _lastContainerSnapshot;
        private BEpsilonBucket? _unboundedRightmostBucket;
        private readonly Dictionary<BEpsilonBucket, (int First, int Last, int Count)> _bucketSpanScratch = new();
        private readonly Dictionary<long, int> _childIndexScratch = new();
        private HashSet<long>? _prevChildrenBeforeLastLiveScratch;
        private BEpsilonBucket? _step1bCheckedBucket;
        private long _step1bCheckedSentinel = RightSentinelNone;
        private bool _step1bSentinelAndRightGone;
        private readonly Dictionary<long, long> _routedBytesScratch = new();
        private readonly Dictionary<BEpsilonBucket, long> _bucketFlushBytesScratch = new();
        private readonly List<long> _orderedGroupIds = new();
        private readonly Queue<BEpsilonWorkItem> _directQueue = new();
        private List<BEpsilonWorkItem>? _inFlightItems;

        private long _nextGroupId = 1;
        private long _totalBufferedBytes;
        private long _inFlightBytes;
        private long _spaceWakeLiveBytes;
        private long _dynamicMaxBufferedBytes = DefaultMaxTotalBufferedBytes;
        private long _clampedL1MemberCount;
        private int _liveInternalBucketCount;
        private int _persistedInternalBucketCount;
        private int _activeL1BucketCount;
        private long _totalL1DiskBytes;
        private long _l1ArrivalEpoch;
        private long _totalActiveCurrEpochL1Bytes;
        private long _totalActivePrevEpochL1Bytes;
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
            _isProductionScale = _l1FlushBytes >= 1L * 1024 * 1024;
            bool hasProductionPageSize = _isProductionScale &&
                                         _bufferPageTargetBytes >= BEpsilonTreeStage.MinProductionDirectMergePageTargetBytes;
            _minBucketFlushBytes = hasProductionPageSize
                ? Math.Max((_bufferPageTargetBytes * 3L) / 4, 180L * 1024)
                : (_bufferPageTargetBytes * 3L) / 4;
            _maxMergedPages = hasProductionPageSize
                ? Math.Clamp((int)(128L * 1024 * 1024 / _bufferPageTargetBytes), 512, 4096)
                : 512;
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
                long floor = Math.Min(_l1FlushBytes * 2L, (BEpsilonTreeStage.ProductionMaxDirectMergeBytes * 3L) / 4L);
                return Math.Max(floor, target);
            }
            return Math.Max(_l1FlushBytes * 2L, _maxGroupFlushBytes * 2L);
        }

        internal long GetSafeDirectL1Bytes()
        {
            long mergeBudget = Math.Max(0, _mergeBudgetProvider?.Invoke() ?? 0);
            return GetSafeDirectL1Bytes(GetMaxDirectMergeBytes(mergeBudget));
        }

        /// <summary>Returns true when Stage 1 should keep buffering at <paramref name="heightAboveLeaves"/> (&gt;= 2) because live internal buckets already exist at that height.</summary>
        public bool ShouldBufferAtInternalLevel(int heightAboveLeaves)
        {
            if (heightAboveLeaves < 2)
            {
                return false;
            }
            lock (_bufLock)
            {
                // O(1) fast-out on the common 1-level path when no internal buckets are live.
                if (_liveInternalBucketCount == 0)
                {
                    return false;
                }
                foreach (var nb in _buckets.Values)
                {
                    // Check Pages/PendingSpillCount (not MemSlices) so Stage 1's own frontier doesn't self-trigger.
                    if (nb.HeightAboveLeaves == heightAboveLeaves && (nb.Pages.Count > 0 || nb.PendingSpillCount > 0))
                    {
                        return true;
                    }
                }
                return false;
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

        internal void AssertIncrementalCountersConsistentForTests()
        {
            lock (_bufLock)
            {
                int liveInt = 0;
                int persistedInt = 0;
                int activeL1 = 0;
                long totalL1Disk = 0;
                long totalCurr = 0;
                long totalPrev = 0;
                long curEpoch = _l1ArrivalEpoch;
                long prevEpoch = curEpoch - 1;
                foreach (var kv in _buckets)
                {
                    var nb = kv.Value;
                    if (nb.HeightAboveLeaves >= 2)
                    {
                        if (nb.Pages.Count > 0 || nb.MemSlices.Count > 0 || nb.PendingSpillCount > 0)
                        {
                            liveInt++;
                        }
                        if (nb.Pages.Count > 0 || nb.PendingSpillCount > 0)
                        {
                            persistedInt++;
                        }
                    }
                    else if (nb.HeightAboveLeaves == 1 && nb.Pages.Count > 0)
                    {
                        activeL1++;
                        totalL1Disk += nb.DiskBytes;
                        totalCurr += GetBucketEpochBytes(nb, curEpoch);
                        totalPrev += GetBucketEpochBytes(nb, prevEpoch);
                    }
                }
                if (liveInt != _liveInternalBucketCount ||
                    persistedInt != _persistedInternalBucketCount ||
                    activeL1 != _activeL1BucketCount ||
                    totalL1Disk != _totalL1DiskBytes ||
                    totalCurr != _totalActiveCurrEpochL1Bytes ||
                    totalPrev != _totalActivePrevEpochL1Bytes)
                {
                    throw new InvalidOperationException(
                        $"Incremental counter mismatch: liveInt={_liveInternalBucketCount}/{liveInt}, persistedInt={_persistedInternalBucketCount}/{persistedInt}, activeL1={_activeL1BucketCount}/{activeL1}, totalL1Disk={_totalL1DiskBytes}/{totalL1Disk}, currEpoch={_totalActiveCurrEpochL1Bytes}/{totalCurr}, prevEpoch={_totalActivePrevEpochL1Bytes}/{totalPrev}");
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

        private static long GetBucketEpochBytes(BEpsilonBucket nb, long epoch)
        {
            if (epoch < 0)
            {
                return 0;
            }
            if (nb.CurrArrivalEpoch == epoch)
            {
                return nb.CurrEpochL1Bytes;
            }
            if (nb.PrevArrivalEpoch == epoch)
            {
                return nb.PrevEpochL1Bytes;
            }
            return 0;
        }

        private static long GetCountedEpochBytes(BEpsilonBucket nb, long epoch)
        {
            if (epoch < 0)
            {
                return 0;
            }
            if (nb.CountedCurrEpoch == epoch)
            {
                return nb.CountedCurrL1Bytes;
            }
            if (nb.CountedPrevEpoch == epoch)
            {
                return nb.CountedPrevL1Bytes;
            }
            return 0;
        }

        private void AddBucketEpochArrivalLocked(BEpsilonBucket nb, long bytes)
        {
            if (bytes <= 0)
            {
                return;
            }
            long curEpoch = _l1ArrivalEpoch;
            if (nb.CurrArrivalEpoch != curEpoch)
            {
                long prevEpoch = curEpoch - 1;
                long carryPrev = GetBucketEpochBytes(nb, prevEpoch);
                nb.PrevArrivalEpoch = carryPrev > 0 ? prevEpoch : -1;
                nb.PrevEpochL1Bytes = carryPrev;
                nb.CurrArrivalEpoch = curEpoch;
                nb.CurrEpochL1Bytes = 0;
            }
            nb.CurrEpochL1Bytes += bytes;
        }

        private void SyncLiveInternalCountLocked(BEpsilonBucket nb)
        {
            bool isInBuckets = _buckets.TryGetValue(nb.BucketId, out var cur) &&
                               ReferenceEquals(cur, nb);
            bool isInternal = isInBuckets && nb.HeightAboveLeaves >= 2;
            bool isLive = isInternal && (nb.Pages.Count > 0 || nb.MemSlices.Count > 0 || nb.PendingSpillCount > 0);
            if (isLive != nb.CountedAsLiveInternal)
            {
                nb.CountedAsLiveInternal = isLive;
                _liveInternalBucketCount += isLive ? 1 : -1;
            }
            bool isPersisted = isInternal && (nb.Pages.Count > 0 || nb.PendingSpillCount > 0);
            if (isPersisted != nb.CountedAsPersistedInternal)
            {
                nb.CountedAsPersistedInternal = isPersisted;
                _persistedInternalBucketCount += isPersisted ? 1 : -1;
            }
            bool isActiveL1 = isInBuckets && nb.HeightAboveLeaves == 1 && nb.Pages.Count > 0;
            if (isActiveL1 != nb.CountedAsActiveL1)
            {
                nb.CountedAsActiveL1 = isActiveL1;
                _activeL1BucketCount += isActiveL1 ? 1 : -1;
            }
            long nextL1Disk = isActiveL1 ? nb.DiskBytes : 0;
            if (nextL1Disk != nb.CountedL1DiskBytes)
            {
                _totalL1DiskBytes += nextL1Disk - nb.CountedL1DiskBytes;
                nb.CountedL1DiskBytes = nextL1Disk;
            }
            long curEpoch = _l1ArrivalEpoch;
            long prevEpoch = curEpoch - 1;
            long oldCurr = GetCountedEpochBytes(nb, curEpoch);
            long oldPrev = GetCountedEpochBytes(nb, prevEpoch);
            long nextCurr = isActiveL1 ? GetBucketEpochBytes(nb, curEpoch) : 0;
            long nextPrev = isActiveL1 ? GetBucketEpochBytes(nb, prevEpoch) : 0;
            if (nextCurr != oldCurr)
            {
                _totalActiveCurrEpochL1Bytes += nextCurr - oldCurr;
            }
            if (nextPrev != oldPrev)
            {
                _totalActivePrevEpochL1Bytes += nextPrev - oldPrev;
            }
            if (isActiveL1)
            {
                nb.CountedCurrEpoch = nextCurr > 0 ? curEpoch : -1;
                nb.CountedCurrL1Bytes = nextCurr;
                nb.CountedPrevEpoch = nextPrev > 0 ? prevEpoch : -1;
                nb.CountedPrevL1Bytes = nextPrev;
            }
            else
            {
                nb.CountedCurrEpoch = -1;
                nb.CountedCurrL1Bytes = 0;
                nb.CountedPrevEpoch = -1;
                nb.CountedPrevL1Bytes = 0;
            }
        }

        private void SyncClampedL1MemberCountLocked(BEpsilonBucket b, int oldCount)
        {
            if (b.HeightAboveLeaves != 1)
            {
                return;
            }
            long prev = Math.Min(oldCount, MaxDynamicCapMembersPerBucket);
            long next = Math.Min(b.MemberChildIds.Count, MaxDynamicCapMembersPerBucket);
            _clampedL1MemberCount += next - prev;
        }

        private void UpdateDynamicCapLocked()
        {
            if (_globalMaxBufferedBytes > 0)
            {
                return;
            }
            long liveL1Count = Math.Max(0, _clampedL1MemberCount);
            long liveInternalCount = Math.Max(0, _liveInternalBucketCount);
            long effectiveL1Count = Math.Max(liveL1Count, liveInternalCount * 16L);
            long capUnitBytes = Math.Min(_l1FlushBytes, 4L * 1024 * 1024);
            long l1Cap = effectiveL1Count * capUnitBytes * 3;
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
            int maxGroup = _isProductionScale ? 128 : 32;
            if (_minBucketFlushBytes <= 0 || parentBytes / childCount >= _minBucketFlushBytes)
            {
                return 1;
            }
            double raw = Math.Ceiling(((double)childCount * _minBucketFlushBytes) / Math.Max(1d, (double)parentBytes));
            return (int)Math.Clamp(raw, 2d, (double)maxGroup);
        }

        private int ComputeCascadeL1GroupSize(long routedBytes, int childCount, long sourceBucketTotalBytes = 0)
        {
            if (childCount <= 1)
            {
                return 1;
            }
            bool productionScale = _isProductionScale;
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
            List<long> orderedGroupIdsOut,
            bool isRightmostParent = false,
            long prevAdjacentRightmostBucketId = 0,
            long rightBoundaryNodeId = RightSentinelNone,
            List<long>? parentLevelOrder = null,
            int parentLevelOrderIndex = -1,
            long inheritedRightBoundaryNodeId = RightSentinelNone,
            long parentContainerId = RightSentinelNone)
        {
            lock (_bufLock)
            {
                AttachRoutedToL1BucketsLocked(
                    sourceSlices,
                    routed,
                    orderedChildren,
                    parentId,
                    groupSize,
                    orderedGroupIdsOut,
                    isRightmostParent,
                    prevAdjacentRightmostBucketId,
                    rightBoundaryNodeId,
                    inheritedRightBoundaryNodeId,
                    parentContainerId,
                    parentLevelOrder,
                    parentLevelOrderIndex,
                    out _);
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
            => DetachInternalAndRouteChildren(
                internalBucket,
                routed,
                orderedChildren,
                resolvedParentId,
                childHeight,
                nextFrontier,
                nextFrontierSet,
                orderedGroupIdsOut,
                isRightmostParent: false,
                prevAdjacentRightmostBucketId: 0,
                out _);

        public void DetachInternalAndRouteChildren(
            BEpsilonBucket internalBucket,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> routed,
            List<long> orderedChildren,
            long resolvedParentId,
            int childHeight,
            List<BEpsilonBucket>? nextFrontier,
            HashSet<long>? nextFrontierSet,
            List<long>? orderedGroupIdsOut,
            bool isRightmostParent,
            long prevAdjacentRightmostBucketId,
            out long rightmostBucketId,
            long rightBoundaryNodeId = RightSentinelNone,
            List<long>? parentLevelOrder = null,
            int parentLevelOrderIndex = -1,
            long inheritedRightBoundaryNodeId = RightSentinelNone,
            long parentContainerId = RightSentinelNone)
        {
            rightmostBucketId = 0;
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
                    AttachRoutedToL1BucketsLocked(
                        parentSlices,
                        routed,
                        orderedChildren,
                        resolvedParentId,
                        gs,
                        orderedGroupIdsOut!,
                        isRightmostParent,
                        prevAdjacentRightmostBucketId,
                        rightBoundaryNodeId,
                        inheritedRightBoundaryNodeId,
                        parentContainerId,
                        parentLevelOrder,
                        parentLevelOrderIndex,
                        out rightmostBucketId);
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
            long sourceBucketTotalBytes = 0,
            bool isRightmostParent = false,
            long prevAdjacentRightmostBucketId = 0,
            long rightBoundaryNodeId = RightSentinelNone,
            List<long>? parentLevelOrder = null,
            int parentLevelOrderIndex = -1,
            long inheritedRightBoundaryNodeId = RightSentinelNone,
            long parentContainerId = RightSentinelNone)
            => PrepareChildSpillWorkForCascade(
                sourceSlices,
                routed,
                orderedChildren,
                parentId,
                childHeight,
                totalRoutedBytes,
                spillWorkOut,
                out pendingSpillBytes,
                out _,
                sourceLastTouchedTicks,
                sourceBucketTotalBytes,
                isRightmostParent,
                prevAdjacentRightmostBucketId,
                rightBoundaryNodeId,
                parentLevelOrder,
                parentLevelOrderIndex,
                inheritedRightBoundaryNodeId,
                parentContainerId);

        public void PrepareChildSpillWorkForCascade(
            List<BEpsilonMemSlice> sourceSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> routed,
            List<long> orderedChildren,
            long parentId,
            int childHeight,
            long totalRoutedBytes,
            List<BEpsilonSpillWorkItem> spillWorkOut,
            out long pendingSpillBytes,
            out long rightmostBucketId,
            long sourceLastTouchedTicks = 0,
            long sourceBucketTotalBytes = 0,
            bool isRightmostParent = false,
            long prevAdjacentRightmostBucketId = 0,
            long rightBoundaryNodeId = RightSentinelNone,
            List<long>? parentLevelOrder = null,
            int parentLevelOrderIndex = -1,
            long inheritedRightBoundaryNodeId = RightSentinelNone,
            long parentContainerId = RightSentinelNone)
        {
            pendingSpillBytes = 0;
            rightmostBucketId = 0;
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

                    int absorbCap = gs <= 1 ? 1 : gs + Math.Max(1, gs / 2);
                    var newlyCreated = (List<BEpsilonBucket>?)null;
                    BEpsilonBucket? prevGroup = null;
                    Dictionary<BEpsilonBucket, (List<BEpsilonMemSlice> Slices, long Bytes, long Rows)> perBucket;
                    try
                    {
                        bool hasExistingSpans = PopulateOrderedChildIndicesLocked(orderedChildren, out int cascadeMaxMappedIdx);
                        PruneStaleMembersLocked(orderedChildren, parentId, parentContainerId, isRightmostParent);
                        TryAbsorbLeadingCrossParentLocked(
                            orderedChildren,
                            parentId,
                            threshold,
                            isRightmostParent,
                            prevAdjacentRightmostBucketId,
                            rightBoundaryNodeId,
                            inheritedRightBoundaryNodeId,
                            parentContainerId,
                            parentLevelOrder,
                            parentLevelOrderIndex,
                            hasExistingSpans,
                            ref cascadeMaxMappedIdx);

                        for (int c = 0; c < orderedChildren.Count; c++)
                        {
                            long cid = orderedChildren[c];
                            if (_childToGroup.TryGetValue(cid, out var cur))
                            {
                                cur.ParentId = parentId;
                                cur.FlushThresholdBytes = threshold;
                                bool curIsInteriorToPrev = prevGroup != null &&
                                                           !ReferenceEquals(prevGroup, cur) &&
                                                           hasExistingSpans &&
                                                           _bucketSpanScratch.TryGetValue(prevGroup, out var prevSpan) &&
                                                           c < prevSpan.Last;
                                if (!curIsInteriorToPrev)
                                {
                                    prevGroup = cur;
                                }
                            }
                            else if (TryAbsorbUnmappedChildLocked(orderedChildren, c, cid, parentId, parentContainerId, gs, absorbCap, threshold, hasExistingSpans, ref prevGroup, cascadeMaxMappedIdx))
                            {
                                // Absorbed into prevGroup or nextGroup.
                            }
                            else
                            {
                                var created = CreateL1BucketLocked(orderedChildren, c, cid, parentId, parentContainerId, gs, threshold);
                                newlyCreated ??= new List<BEpsilonBucket>();
                                newlyCreated.Add(created);
                                prevGroup = created;
                            }
                        }

                        perBucket = new Dictionary<BEpsilonBucket, (List<BEpsilonMemSlice> Slices, long Bytes, long Rows)>(orderedChildren.Count);
                        for (int r = 0; r < routed.Count; r++)
                        {
                            var (inIdx, cid, _, relOff, len) = routed[r];
                            var src = sourceSlices[inIdx];
                            long sliceBytes = (long)len * src.Entry.AvgRowBytes;
                            if (!_childToGroup.TryGetValue(cid, out var target))
                            {
                                target = CreateL1BucketLocked(orderedChildren, -1, cid, parentId, parentContainerId, gs, threshold);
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

                        rightmostBucketId = RecordRightSentinelsLocked(
                            orderedChildren,
                            parentId,
                            isRightmostParent,
                            prevAdjacentRightmostBucketId,
                            rightBoundaryNodeId,
                            inheritedRightBoundaryNodeId,
                            parentContainerId,
                            parentLevelOrder,
                            parentLevelOrderIndex);
                    }
                    finally
                    {
                        ClearRoutingScratchLocked();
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

                // Emit L1 spill work in left-to-right _orderedGroupIds key order first, then any remaining buckets.
                for (int i = 0; i < _orderedGroupIds.Count; i++)
                {
                    if (_buckets.TryGetValue(_orderedGroupIds[i], out var nb) && nb.MemSlices.Count > 0)
                    {
                        DetachBucketMemSlicesLocked(nb, spillWork, ref pendingSpillBytes);
                    }
                }

                foreach (var nb in _buckets.Values)
                {
                    if (nb.MemSlices.Count > 0)
                    {
                        DetachBucketMemSlicesLocked(nb, spillWork, ref pendingSpillBytes);
                    }
                }
            }
        }

        private void DetachBucketMemSlicesLocked(BEpsilonBucket nb, List<BEpsilonSpillWorkItem> spillWork, ref long pendingSpillBytes)
        {
            var slicesCopy = new List<BEpsilonMemSlice>(nb.MemSlices);
            long memBytes = nb.MemBytes;
            long memRows = nb.MemRows;
            nb.MemSlices.Clear();
            nb.MemBytes = 0;
            nb.MemRows = 0;
            nb.TotalRows = nb.DiskRows;
            nb.PendingSpillCount++;
            SyncLiveInternalCountLocked(nb);
            pendingSpillBytes += memBytes;
            spillWork.Add(new BEpsilonSpillWorkItem(nb, slicesCopy, memBytes, memRows));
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
                                target.Pages.Add(new BEpsilonBufferPageRef(pr.PageId, pr.StoreIdx, pb, prRows, continuesPreviousRun: p > 0 && pr.ContinuesPreviousRun));
                            }
                        }
                        else
                        {
                            if (newPages[0].ContinuesPreviousRun)
                            {
                                target.Pages.Add(newPages[0].WithContinuesPreviousRun(false));
                                for (int p = 1; p < newPages.Count; p++)
                                {
                                    target.Pages.Add(newPages[p]);
                                }
                            }
                            else
                            {
                                target.Pages.AddRange(newPages);
                            }
                        }
                        target.DiskBytes += actualBytes;
                        target.DiskRows += addedRows;
                        target.TotalRows = target.DiskRows + target.MemRows;
                        if (target.HeightAboveLeaves == 1)
                        {
                            AddBucketEpochArrivalLocked(target, actualBytes);
                        }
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
                TaskCompletionSource<bool> wakeTcs;
                long freshIdleDelayMs;
                lock (_bufLock)
                {
                    var item = TryStealNextBucketLocked(_drainingToWatermark, default, useFilter: false, out _, out freshIdleDelayMs);
                    if (item != null)
                    {
                        return item;
                    }
                    if (_drainingToWatermark)
                    {
                        return null;
                    }
                    wakeTcs = _drainWakeTcs ??= new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                }
                try
                {
                    if (freshIdleDelayMs > 0)
                    {
                        await WaitForWakeOrDelayAsync(wakeTcs.Task, (int)Math.Min(int.MaxValue, freshIdleDelayMs), ct).ConfigureAwait(false);
                    }
                    else
                    {
                        await wakeTcs.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                }
                finally
                {
                    ReleaseDrainWakeTcs(wakeTcs);
                }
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
                long freshIdleDelayMs;
                lock (_bufLock)
                {
                    var item = TryStealNextBucketLocked(_drainingToWatermark, default, useFilter: false, out _, out freshIdleDelayMs);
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
                    if (freshIdleDelayMs > 0)
                    {
                        await WaitForWakeOrDelayAsync(wakeTcs.Task, (int)Math.Min(int.MaxValue, freshIdleDelayMs), ct).ConfigureAwait(false);
                    }
                    else
                    {
                        await wakeTcs.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                }
                finally
                {
                    ReleaseDrainWakeTcs(wakeTcs);
                }
            }
        }

        private void ReleaseDrainWakeTcs(TaskCompletionSource<bool> wakeTcs)
        {
            if (wakeTcs.Task.IsCompleted)
            {
                return;
            }
            bool cleared = false;
            lock (_bufLock)
            {
                if (ReferenceEquals(_drainWakeTcs, wakeTcs))
                {
                    Volatile.Write(ref _drainWakeTcs, null);
                    cleared = true;
                }
            }
            if (cleared)
            {
                // Complete cleared TCS outside lock so no hypothetical co-waiter can be orphaned.
                wakeTcs.TrySetResult(true);
            }
        }

        private async Task WaitForWakeOrDelayAsync(Task wakeTask, int delayMs, CancellationToken ct)
        {
            if (DelayAsyncForTests != null)
            {
                using var timerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                var delayTask = DelayAsyncForTests(delayMs, timerCts.Token);
                var winner = await Task.WhenAny(wakeTask, delayTask).ConfigureAwait(false);
                timerCts.Cancel();
                if (ReferenceEquals(winner, wakeTask))
                {
                    await wakeTask.ConfigureAwait(false);
                    return;
                }
                ct.ThrowIfCancellationRequested();
                await delayTask.ConfigureAwait(false);
                return;
            }
            // SuppressThrowing avoids throwing a TimeoutException on every fresh-idle expiry; cancellation is re-observed below.
            await wakeTask.WaitAsync(TimeSpan.FromMilliseconds(delayMs), ct)
                .ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            ct.ThrowIfCancellationRequested();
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
                _sentinelToBucket.Clear();
                _sentinelBoundaryToBucket.Clear();
                _tailBucketByParent.Clear();
                _memberCountByParent.Clear();
                _parentLastChildren.Clear();
                _lastContainerSnapshot = null;
                _unboundedRightmostBucket = null;
                ClearRoutingScratchLocked();
                _directQueue.Clear();
                _totalBufferedBytes = 0;
                _inFlightBytes = 0;
                _spaceWakeLiveBytes = 0;
                _liveInternalBucketCount = 0;
                _persistedInternalBucketCount = 0;
                _activeL1BucketCount = 0;
                _totalL1DiskBytes = 0;
                _l1ArrivalEpoch = 0;
                _totalActiveCurrEpochL1Bytes = 0;
                _totalActivePrevEpochL1Bytes = 0;
                _clampedL1MemberCount = 0;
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
                _sentinelToBucket.Clear();
                _sentinelBoundaryToBucket.Clear();
                _tailBucketByParent.Clear();
                _memberCountByParent.Clear();
                _parentLastChildren.Clear();
                _lastContainerSnapshot = null;
                _unboundedRightmostBucket = null;
                ClearRoutingScratchLocked();
                _orderedGroupIds.Clear();
                _directQueue.Clear();
                _drainingToWatermark = false;
                _elevatorCursor = 0;
                ClearPinStateLocked();
                _totalBufferedBytes = 0;
                _inFlightBytes = 0;
                _spaceWakeLiveBytes = 0;
                _liveInternalBucketCount = 0;
                _persistedInternalBucketCount = 0;
                _activeL1BucketCount = 0;
                _totalL1DiskBytes = 0;
                _l1ArrivalEpoch = 0;
                _totalActiveCurrEpochL1Bytes = 0;
                _totalActivePrevEpochL1Bytes = 0;
                _clampedL1MemberCount = 0;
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

        private void ClearRoutingScratchLocked()
        {
            _bucketSpanScratch.Clear();
            _childIndexScratch.Clear();
            _routedBytesScratch.Clear();
            _bucketFlushBytesScratch.Clear();
            if (_prevChildrenBeforeLastLiveScratch != null && _prevChildrenBeforeLastLiveScratch.Count > 0)
            {
                _prevChildrenBeforeLastLiveScratch.Clear();
            }
            _step1bCheckedBucket = null;
            _step1bCheckedSentinel = RightSentinelNone;
            _step1bSentinelAndRightGone = false;
        }

        private void AdjustParentMemberCountLocked(long parentId, int delta)
        {
            if (parentId < 0)
            {
                return;
            }
            if (delta > 0)
            {
                _memberCountByParent[parentId] = (_memberCountByParent.TryGetValue(parentId, out int c) ? c : 0) + delta;
            }
            else if (_memberCountByParent.TryGetValue(parentId, out int c))
            {
                int next = c + delta;
                if (next <= 0)
                {
                    _memberCountByParent.Remove(parentId);
                    _parentLastChildren.Remove(parentId);
                }
                else
                {
                    _memberCountByParent[parentId] = next;
                }
            }
        }

        private void RecordParentChildrenSnapshotLocked(long parentId, List<long> orderedChildren)
        {
            if (parentId < 0 || orderedChildren.Count == 0 || !_memberCountByParent.ContainsKey(parentId))
            {
                return;
            }
            if (_parentLastChildren.TryGetValue(parentId, out var existing) && existing.Length == orderedChildren.Count)
            {
                for (int i = 0; i < existing.Length; i++)
                {
                    existing[i] = orderedChildren[i];
                }
                return;
            }
            _parentLastChildren[parentId] = orderedChildren.ToArray();
        }

        private static void SetBucketParentContainerLocked(BEpsilonBucket nb, long containerId, long containerRightBoundary, long[]? containerSnapshot = null)
        {
            nb.ParentContainerId = containerId;
            nb.ParentContainerRightBoundary = containerId >= 0 ? containerRightBoundary : RightSentinelNone;
            nb.ParentContainerChildrenSnapshot = containerId >= 0 ? containerSnapshot : null;
        }

        private long[]? CaptureContainerChildrenSnapshotLocked(long containerId, List<long>? parentLevelOrder, int parentLevelOrderIndex)
        {
            if (containerId < 0 ||
                parentLevelOrder == null ||
                parentLevelOrderIndex < 0 ||
                parentLevelOrderIndex >= parentLevelOrder.Count)
            {
                return null;
            }
            FindSegmentBounds(parentLevelOrder, parentLevelOrderIndex, out int segStart, out int segEnd);
            int len = segEnd - segStart;
            if (len <= 0)
            {
                return null;
            }
            if (_lastContainerSnapshot != null &&
                _lastContainerSnapshot.Length == len)
            {
                bool equal = true;
                for (int i = 0; i < len; i++)
                {
                    if (_lastContainerSnapshot[i] != parentLevelOrder[segStart + i])
                    {
                        equal = false;
                        break;
                    }
                }
                if (equal)
                {
                    return _lastContainerSnapshot;
                }
            }
            var copy = new long[len];
            for (int i = 0; i < len; i++)
            {
                copy[i] = parentLevelOrder[segStart + i];
            }
            _lastContainerSnapshot = copy;
            return copy;
        }

        private static bool ArrayContains(long[] items, long value)
        {
            for (int i = 0; i < items.Length; i++)
            {
                if (items[i] == value)
                {
                    return true;
                }
            }
            return false;
        }

        private static int IndexOfInArray(long[] items, long value)
        {
            for (int i = 0; i < items.Length; i++)
            {
                if (items[i] == value)
                {
                    return i;
                }
            }
            return -1;
        }

        private static BEpsilonMemberMeta MakeMemberMeta(List<long> orderedChildren, int index, long parentId)
        {
            if (index < 0 || orderedChildren.Count == 0)
            {
                return new BEpsilonMemberMeta(parentId, RightSentinelNone, RightSentinelNone);
            }
            long leftAnchor = index > 0 ? orderedChildren[0] : RightSentinelNone;
            long rightAnchor = index + 1 < orderedChildren.Count ? orderedChildren[orderedChildren.Count - 1] : RightSentinelNone;
            return new BEpsilonMemberMeta(parentId, leftAnchor, rightAnchor);
        }

        private BEpsilonBucket CreateL1BucketLocked(List<long> orderedChildren, int index, long cid, long parentId, long parentContainerId, int groupSize, long threshold)
        {
            long bucketKey = groupSize <= 1 ? cid : -(_nextGroupId++);
            var created = new BEpsilonBucket
            {
                BucketId = bucketKey,
                ParentId = parentId,
                HeightAboveLeaves = 1,
                FlushThresholdBytes = threshold,
                LeftmostMemberChildId = cid,
                LeftmostParentId = parentId,
                LeftmostParentContainerId = parentContainerId,
                RightmostMemberChildId = cid,
                RightmostParentId = parentId,
                RightmostParentContainerId = parentContainerId
            };
            created.MemberChildIds.Add(cid);
            created.MemberMetas.Add(MakeMemberMeta(orderedChildren, index, parentId));
            AdjustParentMemberCountLocked(parentId, 1);
            SyncClampedL1MemberCountLocked(created, 0);
            _buckets.Add(bucketKey, created);
            _childToGroup[cid] = created;
            return created;
        }

        private void AddMemberToBucketLocked(
            BEpsilonBucket target,
            List<long> orderedChildren,
            int index,
            long cid,
            long parentId,
            long threshold,
            Dictionary<BEpsilonBucket, long>? bucketFlushBytes = null,
            long cidBytes = 0)
        {
            int oldCount = target.MemberChildIds.Count;
            target.MemberChildIds.Add(cid);
            target.MemberMetas.Add(MakeMemberMeta(orderedChildren, index, parentId));
            AdjustParentMemberCountLocked(parentId, 1);
            SyncClampedL1MemberCountLocked(target, oldCount);
            target.FlushThresholdBytes = threshold;
            _childToGroup[cid] = target;
            if (bucketFlushBytes != null && cidBytes > 0)
            {
                bucketFlushBytes[target] = (bucketFlushBytes.TryGetValue(target, out long prev) ? prev : 0) + cidBytes;
            }
        }

        private void ClearRightSentinelBoundaryLocked(BEpsilonBucket nb)
        {
            long oldBoundary = nb.RightSentinelBoundaryNodeId;
            if (oldBoundary >= 0 && _sentinelBoundaryToBucket.TryGetValue(oldBoundary, out var owner) && ReferenceEquals(owner, nb))
            {
                _sentinelBoundaryToBucket.Remove(oldBoundary);
            }
            nb.RightSentinelBoundaryNodeId = RightSentinelNone;
            SetBucketParentContainerLocked(nb, RightSentinelNone, RightSentinelNone);
        }

        private void SetRightSentinelBoundaryLocked(BEpsilonBucket nb, long boundaryNodeId)
        {
            long oldBoundary = nb.RightSentinelBoundaryNodeId;
            if (oldBoundary == boundaryNodeId)
            {
                if (boundaryNodeId >= 0)
                {
                    if (_sentinelBoundaryToBucket.TryGetValue(boundaryNodeId, out var curOwner) && !ReferenceEquals(curOwner, nb))
                    {
                        curOwner.RightSentinelBoundaryNodeId = RightSentinelNone;
                        SetBucketParentContainerLocked(curOwner, RightSentinelNone, RightSentinelNone);
                    }
                    _sentinelBoundaryToBucket[boundaryNodeId] = nb;
                }
                return;
            }
            if (oldBoundary >= 0 && _sentinelBoundaryToBucket.TryGetValue(oldBoundary, out var prevBndOwner) && ReferenceEquals(prevBndOwner, nb))
            {
                _sentinelBoundaryToBucket.Remove(oldBoundary);
            }
            nb.RightSentinelBoundaryNodeId = RightSentinelNone;
            if (boundaryNodeId >= 0)
            {
                if (_sentinelBoundaryToBucket.TryGetValue(boundaryNodeId, out var prevOwner) && !ReferenceEquals(prevOwner, nb))
                {
                    prevOwner.RightSentinelBoundaryNodeId = RightSentinelNone;
                    SetBucketParentContainerLocked(prevOwner, RightSentinelNone, RightSentinelNone);
                }
                nb.RightSentinelBoundaryNodeId = boundaryNodeId;
                _sentinelBoundaryToBucket[boundaryNodeId] = nb;
            }
            else
            {
                SetBucketParentContainerLocked(nb, RightSentinelNone, RightSentinelNone);
            }
        }

        private void SetRightSentinelLocked(BEpsilonBucket nb, long sentinelChildId, bool isCrossParent = false, bool isAtParentTail = false)
        {
            long old = nb.RightSentinelChildId;
            if (old != sentinelChildId)
            {
                if (old >= 0 && _sentinelToBucket.TryGetValue(old, out var prevOwner) && ReferenceEquals(prevOwner, nb))
                {
                    _sentinelToBucket.Remove(old);
                }
                else if (old == RightSentinelUnbounded && ReferenceEquals(_unboundedRightmostBucket, nb))
                {
                    _unboundedRightmostBucket = null;
                }
                nb.RightSentinelChildId = sentinelChildId;
            }
            nb.RightSentinelIsCrossParent = sentinelChildId >= 0 && isCrossParent;
            nb.RightSentinelAtParentTail = sentinelChildId >= 0 && isAtParentTail;
            if (sentinelChildId != RightSentinelParentEdge && !(sentinelChildId >= 0 && (isCrossParent || isAtParentTail)))
            {
                ClearRightSentinelBoundaryLocked(nb);
            }
            if (sentinelChildId >= 0)
            {
                _sentinelToBucket[sentinelChildId] = nb;
            }
            else if (sentinelChildId == RightSentinelUnbounded)
            {
                if (_unboundedRightmostBucket != null && !ReferenceEquals(_unboundedRightmostBucket, nb))
                {
                    // Transition displaced unbounded bucket to ParentEdge so same-parent tail splits remain absorbed.
                    _unboundedRightmostBucket.RightSentinelChildId = RightSentinelParentEdge;
                    _unboundedRightmostBucket.RightSentinelIsCrossParent = false;
                    _unboundedRightmostBucket.RightSentinelAtParentTail = false;
                }
                _unboundedRightmostBucket = nb;
            }
        }

        private void ClearRightSentinelLocked(BEpsilonBucket nb)
        {
            long old = nb.RightSentinelChildId;
            if (old >= 0 && _sentinelToBucket.TryGetValue(old, out var owner) && ReferenceEquals(owner, nb))
            {
                _sentinelToBucket.Remove(old);
            }
            else if (old == RightSentinelUnbounded && ReferenceEquals(_unboundedRightmostBucket, nb))
            {
                _unboundedRightmostBucket = null;
            }
            nb.RightSentinelChildId = RightSentinelNone;
            nb.RightSentinelIsCrossParent = false;
            nb.RightSentinelAtParentTail = false;
            ClearRightSentinelBoundaryLocked(nb);
        }

        private void RegisterTailParentLocked(long parentId, BEpsilonBucket nb)
        {
            if (parentId < 0)
            {
                return;
            }
            if (_tailBucketByParent.TryGetValue(parentId, out var prev))
            {
                if (ReferenceEquals(prev, nb))
                {
                    return;
                }
                prev.TailParentIds?.Remove(parentId);
            }
            _tailBucketByParent[parentId] = nb;
            var list = nb.TailParentIds ??= new List<long>(2);
            if (!list.Contains(parentId))
            {
                list.Add(parentId);
            }
        }

        private void ClearTailParentEntryLocked(long parentId, BEpsilonBucket nb)
        {
            if (parentId >= 0)
            {
                if (_tailBucketByParent.TryGetValue(parentId, out var tail) && ReferenceEquals(tail, nb))
                {
                    _tailBucketByParent.Remove(parentId);
                }
                nb.TailParentIds?.Remove(parentId);
            }
        }

        private void ClearAllTailParentEntriesLocked(BEpsilonBucket nb)
        {
            var list = nb.TailParentIds;
            if (list == null || list.Count == 0)
            {
                return;
            }
            for (int i = 0; i < list.Count; i++)
            {
                long pid = list[i];
                if (_tailBucketByParent.TryGetValue(pid, out var tail) && ReferenceEquals(tail, nb))
                {
                    _tailBucketByParent.Remove(pid);
                }
            }
            list.Clear();
        }

        private void RetireUnusedTailParentsLocked(BEpsilonBucket b)
        {
            var list = b.TailParentIds;
            if (list == null || list.Count == 0)
            {
                return;
            }
            for (int i = list.Count - 1; i >= 0; i--)
            {
                long pid = list[i];
                bool stillHasMemberInParent = false;
                for (int m = 0; m < b.MemberMetas.Count; m++)
                {
                    if (b.MemberMetas[m].ParentId == pid)
                    {
                        stillHasMemberInParent = true;
                        break;
                    }
                }
                if (!stillHasMemberInParent)
                {
                    if (_tailBucketByParent.TryGetValue(pid, out var tail) && ReferenceEquals(tail, b))
                    {
                        _tailBucketByParent.Remove(pid);
                    }
                    list.RemoveAt(i);
                }
            }
        }

        private bool PopulateOrderedChildIndicesLocked(List<long> orderedChildren, out int maxMappedIndex)
        {
            _bucketSpanScratch.Clear();
            _childIndexScratch.Clear();
            maxMappedIndex = -1;
            bool hasMappings = _childToGroup.Count > 0;
            for (int c = 0; c < orderedChildren.Count; c++)
            {
                long cid = orderedChildren[c];
                _childIndexScratch[cid] = c;
                if (hasMappings && _childToGroup.TryGetValue(cid, out var b))
                {
                    ref var span = ref CollectionsMarshal.GetValueRefOrAddDefault(_bucketSpanScratch, b, out bool exists);
                    if (!exists)
                    {
                        span = (c, c, 1);
                    }
                    else
                    {
                        span = (span.First, c, span.Count + 1);
                    }
                    maxMappedIndex = c;
                }
            }
            return _bucketSpanScratch.Count > 0;
        }

        private void PruneStaleMembersLocked(List<long> orderedChildren, long parentId, long parentContainerId, bool isRightmostParent)
        {
            if (_bucketSpanScratch.Count == 0 || orderedChildren.Count == 0)
            {
                return;
            }
            long firstEdge = orderedChildren[0];
            long lastEdge = orderedChildren[orderedChildren.Count - 1];
            _parentLastChildren.TryGetValue(parentId, out var prevChildren);
            int lastLivePrevIdx = -2;
            bool prevChildrenIndexed = false;
            foreach (var kv in _bucketSpanScratch)
            {
                var b = kv.Key;
                var span = kv.Value;
                if (b.MemberChildIds.Count <= span.Count)
                {
                    continue;
                }
                int oldCount = b.MemberChildIds.Count;
                int write = 0;
                bool prunedLeftmost = false;
                bool prunedRightmost = false;
                bool parentIdChanged = false;
                for (int i = 0; i < oldCount; i++)
                {
                    long mid = b.MemberChildIds[i];
                    var meta = b.MemberMetas[i];
                    if (_childIndexScratch.TryGetValue(mid, out int idx))
                    {
                        if (meta.ParentId != parentId)
                        {
                            AdjustParentMemberCountLocked(meta.ParentId, -1);
                            AdjustParentMemberCountLocked(parentId, 1);
                            parentIdChanged = true;
                        }
                        b.MemberChildIds[write] = mid;
                        b.MemberMetas[write] = new BEpsilonMemberMeta(
                            parentId,
                            idx > 0 ? firstEdge : RightSentinelNone,
                            idx + 1 < orderedChildren.Count ? lastEdge : RightSentinelNone);
                        write++;
                        continue;
                    }
                    // A member is provably deleted (never moved by split or internal borrow) when a recorded
                    // left anchor and a recorded right-of-member child (or rightmost parent) remain live here.
                    bool provablyDead = false;
                    if (meta.LeftAnchorId >= 0 &&
                        _childIndexScratch.ContainsKey(meta.LeftAnchorId))
                    {
                        bool rightAlive = isRightmostParent ||
                                          (meta.RightAnchorId >= 0 && _childIndexScratch.ContainsKey(meta.RightAnchorId));
                        if (!rightAlive)
                        {
                            if (meta.ParentId == parentId)
                            {
                                if (prevChildren != null)
                                {
                                    if (lastLivePrevIdx == -2)
                                    {
                                        lastLivePrevIdx = -1;
                                        for (int k = prevChildren.Length - 1; k >= 0; k--)
                                        {
                                            if (_childIndexScratch.ContainsKey(prevChildren[k]))
                                            {
                                                lastLivePrevIdx = k;
                                                break;
                                            }
                                        }
                                    }
                                    if (lastLivePrevIdx > 0)
                                    {
                                        if (!prevChildrenIndexed)
                                        {
                                            var beforeSet = _prevChildrenBeforeLastLiveScratch ??= new HashSet<long>(lastLivePrevIdx);
                                            beforeSet.Clear();
                                            for (int k = 0; k < lastLivePrevIdx; k++)
                                            {
                                                beforeSet.Add(prevChildren[k]);
                                            }
                                            prevChildrenIndexed = true;
                                        }
                                        rightAlive = _prevChildrenBeforeLastLiveScratch!.Contains(mid);
                                    }
                                }
                            }
                            else if (meta.ParentId >= 0 && _parentLastChildren.TryGetValue(meta.ParentId, out var metaPrevChildren))
                            {
                                int prevIdx = IndexOfInArray(metaPrevChildren, mid);
                                if (prevIdx >= 0)
                                {
                                    for (int k = prevIdx + 1; k < metaPrevChildren.Length; k++)
                                    {
                                        if (_childIndexScratch.ContainsKey(metaPrevChildren[k]))
                                        {
                                            rightAlive = true;
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                        provablyDead = rightAlive;
                    }
                    if (provablyDead)
                    {
                        AdjustParentMemberCountLocked(meta.ParentId, -1);
                        if (meta.ParentId != parentId)
                        {
                            parentIdChanged = true;
                        }
                        if (_childToGroup.TryGetValue(mid, out var owner) && ReferenceEquals(owner, b))
                        {
                            _childToGroup.Remove(mid);
                        }
                        if (mid == b.LeftmostMemberChildId)
                        {
                            prunedLeftmost = true;
                        }
                        if (mid == b.RightmostMemberChildId)
                        {
                            prunedRightmost = true;
                        }
                    }
                    else
                    {
                        b.MemberChildIds[write] = mid;
                        b.MemberMetas[write] = meta;
                        write++;
                    }
                }
                if (write < oldCount)
                {
                    b.MemberChildIds.RemoveRange(write, oldCount - write);
                    b.MemberMetas.RemoveRange(write, oldCount - write);
                    SyncClampedL1MemberCountLocked(b, oldCount);
                    if (prunedLeftmost)
                    {
                        b.LeftmostMemberChildId = orderedChildren[span.First];
                        b.LeftmostParentId = parentId;
                        b.LeftmostParentContainerId = parentContainerId;
                    }
                    if (prunedRightmost)
                    {
                        b.RightmostMemberChildId = orderedChildren[span.Last];
                        b.RightmostParentId = parentId;
                        b.RightmostParentContainerId = parentContainerId;
                    }
                }
                if (parentIdChanged)
                {
                    RetireUnusedTailParentsLocked(b);
                }
            }
        }

        private void CompleteLeadingAbsorptionLocked(
            BEpsilonBucket target,
            List<long> orderedChildren,
            int countExclusive,
            long parentId,
            long parentContainerId,
            long threshold,
            bool updateRightmost,
            bool hasExistingSpans,
            ref int maxMappedIndex)
        {
            int absorbedEnd = -1;
            for (int k = 0; k < countExclusive; k++)
            {
                long leadCid = orderedChildren[k];
                if (!_childToGroup.ContainsKey(leadCid))
                {
                    AddMemberToBucketLocked(target, orderedChildren, k, leadCid, parentId, threshold);
                    absorbedEnd = k;
                }
            }
            if (absorbedEnd >= 0)
            {
                if (updateRightmost)
                {
                    target.RightmostMemberChildId = orderedChildren[absorbedEnd];
                    target.RightmostParentId = parentId;
                    target.RightmostParentContainerId = parentContainerId;
                }
                if (hasExistingSpans)
                {
                    // Only .Last is consulted by Step 1 interior checks; existing target spans already end at >= countExclusive > absorbedEnd.
                    ref var span = ref CollectionsMarshal.GetValueRefOrAddDefault(_bucketSpanScratch, target, out bool exists);
                    if (!exists)
                    {
                        span = (0, absorbedEnd, absorbedEnd + 1);
                    }
                }
                if (absorbedEnd > maxMappedIndex)
                {
                    maxMappedIndex = absorbedEnd;
                }
            }
        }

        private bool IsEligibleBoundaryOwnerLocked(BEpsilonBucket owner, long parentId)
        {
            bool validSentinel = owner.RightSentinelChildId == RightSentinelParentEdge ||
                                 (owner.RightSentinelChildId >= 0 &&
                                  (owner.RightSentinelIsCrossParent || owner.RightSentinelAtParentTail) &&
                                  !_childIndexScratch.ContainsKey(owner.RightSentinelChildId));
            return validSentinel &&
                   owner.ParentId != parentId &&
                   owner.LeftmostParentId != parentId &&
                   owner.RightmostParentId != parentId &&
                   _buckets.TryGetValue(owner.BucketId, out var live) &&
                   ReferenceEquals(live, owner) &&
                   (owner.Pages.Count > 0 || owner.PendingSpillCount > 0);
        }

        private static bool DoesOwnerExtendRight(
            BEpsilonBucket owner,
            long rightBoundaryNodeId,
            long inheritedRightBoundaryNodeId,
            long parentContainerId,
            List<long>? parentLevelOrder,
            int parentLevelOrderIndex,
            int segStart,
            int segEnd)
        {
            if (parentLevelOrder != null &&
                parentLevelOrderIndex >= 0 &&
                parentLevelOrderIndex < parentLevelOrder.Count &&
                SegmentContainsParent(parentLevelOrder, segStart, parentLevelOrderIndex, owner.RightmostParentId))
            {
                return false;
            }
            if (owner.RightmostParentId >= 0 && owner.RightmostParentId == rightBoundaryNodeId)
            {
                return true;
            }
            if (owner.RightmostParentContainerId >= 0)
            {
                if (owner.RightmostParentContainerId == inheritedRightBoundaryNodeId ||
                    owner.RightmostParentContainerId == rightBoundaryNodeId)
                {
                    return true;
                }
                if (parentContainerId >= 0 &&
                    owner.ParentContainerId >= 0 &&
                    parentContainerId == owner.ParentContainerId &&
                    owner.RightmostParentContainerId != parentContainerId &&
                    owner.RightmostParentContainerId != owner.LeftmostParentContainerId)
                {
                    return true;
                }
            }
            return parentLevelOrder != null &&
                   parentLevelOrderIndex >= 0 &&
                   parentLevelOrderIndex < parentLevelOrder.Count &&
                   SegmentContainsParent(parentLevelOrder, parentLevelOrderIndex + 1, segEnd, owner.RightmostParentId);
        }

        private static bool SegmentContainsParent(List<long> levelOrder, int startInclusive, int endExclusive, long targetParentId)
        {
            if (targetParentId < 0)
            {
                return false;
            }
            for (int i = startInclusive; i < endExclusive; i++)
            {
                if (levelOrder[i] == targetParentId)
                {
                    return true;
                }
            }
            return false;
        }

        private static void FindSegmentBounds(List<long> levelOrder, int index, out int segStart, out int segEnd)
        {
            segStart = index;
            while (segStart > 0 && levelOrder[segStart - 1] != BEpsilonTreeStage.LevelOrderGapMarker)
            {
                segStart--;
            }
            segEnd = FindSegmentEnd(levelOrder, index);
        }

        private static int FindSegmentEnd(List<long> levelOrder, int index)
        {
            int segEnd = index + 1;
            while (segEnd < levelOrder.Count && levelOrder[segEnd] != BEpsilonTreeStage.LevelOrderGapMarker)
            {
                segEnd++;
            }
            return segEnd;
        }

        private BEpsilonBucket? FindMiddleParentBoundaryOwnerLocked(
            long parentId,
            long rightBoundaryNodeId,
            long inheritedRightBoundaryNodeId,
            long parentContainerId,
            List<long>? parentLevelOrder,
            int parentLevelOrderIndex,
            out bool ownerExtendsRight)
        {
            ownerExtendsRight = false;
            // 1. O(1) direct match on this parent's immediate right boundary node.
            if (rightBoundaryNodeId >= 0 &&
                _sentinelBoundaryToBucket.TryGetValue(rightBoundaryNodeId, out var directOwner) &&
                IsEligibleBoundaryOwnerLocked(directOwner, parentId))
            {
                if (parentLevelOrder != null && parentLevelOrderIndex >= 0 && parentLevelOrderIndex < parentLevelOrder.Count)
                {
                    FindSegmentBounds(parentLevelOrder, parentLevelOrderIndex, out int segStart, out int segEnd);
                    long startParent = directOwner.LeftmostParentId >= 0 ? directOwner.LeftmostParentId : directOwner.ParentId;
                    bool ownerStartsRight = SegmentContainsParent(parentLevelOrder, parentLevelOrderIndex + 1, segEnd, startParent);
                    if (!ownerStartsRight)
                    {
                        bool sameContainer = directOwner.ParentContainerId >= 0 &&
                                             parentContainerId >= 0 &&
                                             directOwner.ParentContainerId == parentContainerId;
                        bool sameContainerValid = !sameContainer ||
                                                  (directOwner.ParentContainerChildrenSnapshot != null
                                                      ? !ArrayContains(directOwner.ParentContainerChildrenSnapshot, parentId)
                                                      : SegmentContainsParent(parentLevelOrder, segStart, parentLevelOrderIndex, startParent));
                        if (sameContainerValid)
                        {
                            ownerExtendsRight = DoesOwnerExtendRight(
                                directOwner, rightBoundaryNodeId, inheritedRightBoundaryNodeId, parentContainerId,
                                parentLevelOrder, parentLevelOrderIndex, segStart, segEnd);
                            return directOwner;
                        }
                    }
                }
                else
                {
                    ownerExtendsRight = DoesOwnerExtendRight(
                        directOwner, rightBoundaryNodeId, inheritedRightBoundaryNodeId, parentContainerId,
                        null, -1, 0, 0);
                    return directOwner;
                }
            }
            // 2. O(1) inherited ancestor right-boundary match (depth 4+ multi-child middle L3 splits and cross-L3 splits).
            if (inheritedRightBoundaryNodeId >= 0 &&
                inheritedRightBoundaryNodeId != rightBoundaryNodeId &&
                _sentinelBoundaryToBucket.TryGetValue(inheritedRightBoundaryNodeId, out var ancestorOwner) &&
                IsEligibleBoundaryOwnerLocked(ancestorOwner, parentId))
            {
                bool sameContainer = ancestorOwner.ParentContainerId >= 0 &&
                                     parentContainerId >= 0 &&
                                     ancestorOwner.ParentContainerId == parentContainerId;
                if (parentLevelOrder != null && parentLevelOrderIndex >= 0 && parentLevelOrderIndex < parentLevelOrder.Count)
                {
                    FindSegmentBounds(parentLevelOrder, parentLevelOrderIndex, out int segStart, out int segEnd);
                    long startParent = ancestorOwner.LeftmostParentId >= 0 ? ancestorOwner.LeftmostParentId : ancestorOwner.ParentId;
                    bool ownerStartsRight = SegmentContainsParent(parentLevelOrder, parentLevelOrderIndex + 1, segEnd, startParent);
                    if (!ownerStartsRight)
                    {
                        bool sameContainerValid = !sameContainer ||
                                                  (ancestorOwner.ParentContainerChildrenSnapshot != null
                                                      ? !ArrayContains(ancestorOwner.ParentContainerChildrenSnapshot, parentId)
                                                      : SegmentContainsParent(parentLevelOrder, segStart, parentLevelOrderIndex, startParent));
                        if (sameContainerValid)
                        {
                            ownerExtendsRight = DoesOwnerExtendRight(
                                ancestorOwner, rightBoundaryNodeId, inheritedRightBoundaryNodeId, parentContainerId,
                                parentLevelOrder, parentLevelOrderIndex, segStart, segEnd);
                            return ancestorOwner;
                        }
                    }
                }
                else if (!sameContainer)
                {
                    ownerExtendsRight = DoesOwnerExtendRight(
                        ancestorOwner, rightBoundaryNodeId, inheritedRightBoundaryNodeId, parentContainerId,
                        null, -1, 0, 0);
                    return ancestorOwner;
                }
            }
            // 3. Nearest live left-neighbor tail bucket check (walks left stopping at gap markers; O(1) no-split rejection before computing segEnd).
            if (_tailBucketByParent.Count > 0 &&
                parentLevelOrder != null &&
                parentLevelOrderIndex > 0 &&
                parentLevelOrderIndex < parentLevelOrder.Count)
            {
                for (int j = parentLevelOrderIndex - 1; j >= 0; j--)
                {
                    long leftPid = parentLevelOrder[j];
                    if (leftPid == BEpsilonTreeStage.LevelOrderGapMarker)
                    {
                        break;
                    }
                    if (!_tailBucketByParent.TryGetValue(leftPid, out var leftOwner))
                    {
                        continue;
                    }
                    if (!_buckets.TryGetValue(leftOwner.BucketId, out var live) || !ReferenceEquals(live, leftOwner))
                    {
                        _tailBucketByParent.Remove(leftPid);
                        continue;
                    }
                    // No bucket further left can cross over a live bucket's right edge.
                    if (!IsEligibleBoundaryOwnerLocked(leftOwner, parentId))
                    {
                        return null;
                    }
                    long bnd = leftOwner.RightSentinelBoundaryNodeId;
                    if (bnd < 0 || bnd == parentId || bnd == parentContainerId || parentLevelOrder[j + 1] == bnd)
                    {
                        return null;
                    }
                    // Reject if bnd lies strictly between leftPid and parentId.
                    if (SegmentContainsParent(parentLevelOrder, j + 2, parentLevelOrderIndex, bnd))
                    {
                        return null;
                    }
                    int segEnd = FindSegmentEnd(parentLevelOrder, parentLevelOrderIndex);
                    bool multiSplitSandwich = bnd == inheritedRightBoundaryNodeId ||
                                              SegmentContainsParent(parentLevelOrder, parentLevelOrderIndex + 1, segEnd, bnd);
                    bool containerSplitOrRootGrowth = false;
                    if (!multiSplitSandwich &&
                        leftOwner.ParentContainerId >= 0 &&
                        parentContainerId >= 0 &&
                        leftOwner.ParentContainerId == parentContainerId &&
                        leftOwner.ParentContainerRightBoundary != inheritedRightBoundaryNodeId)
                    {
                        var prevContainerChildren = leftOwner.ParentContainerChildrenSnapshot;
                        if (prevContainerChildren != null)
                        {
                            // Require parentId and intermediate unmapped parents to be newly split and free of live non-tail buckets.
                            containerSplitOrRootGrowth = true;
                            for (int m = j + 1; m <= parentLevelOrderIndex; m++)
                            {
                                long midPid = parentLevelOrder[m];
                                if (ArrayContains(prevContainerChildren, midPid) ||
                                    (m < parentLevelOrderIndex && _memberCountByParent.ContainsKey(midPid)))
                                {
                                    containerSplitOrRootGrowth = false;
                                    break;
                                }
                            }
                        }
                        else
                        {
                            containerSplitOrRootGrowth = true;
                        }
                    }
                    if (multiSplitSandwich || containerSplitOrRootGrowth)
                    {
                        int segStart = j;
                        while (segStart > 0 && parentLevelOrder[segStart - 1] != BEpsilonTreeStage.LevelOrderGapMarker)
                        {
                            segStart--;
                        }
                        ownerExtendsRight = DoesOwnerExtendRight(
                            leftOwner, rightBoundaryNodeId, inheritedRightBoundaryNodeId, parentContainerId,
                            parentLevelOrder, parentLevelOrderIndex, segStart, segEnd);
                        return leftOwner;
                    }
                    return null;
                }
            }
            return null;
        }

        private void TryAbsorbLeadingCrossParentLocked(
            List<long> orderedChildren,
            long parentId,
            long threshold,
            bool isRightmostParent,
            long prevAdjacentRightmostBucketId,
            long rightBoundaryNodeId,
            long inheritedRightBoundaryNodeId,
            long parentContainerId,
            List<long>? parentLevelOrder,
            int parentLevelOrderIndex,
            bool hasExistingSpans,
            ref int maxMappedIndex)
        {
            if (orderedChildren.Count == 0 || _childToGroup.ContainsKey(orderedChildren[0]))
            {
                return;
            }
            // Branch 1: Absorb leading unmapped children strictly before a live bucket's recorded sentinel,
            // or (Branch 1b) before a mapped member of a live bucket whose leftmost member lies in an earlier parent.
            for (int c = 1; c < orderedChildren.Count; c++)
            {
                long scid = orderedChildren[c];
                if (_sentinelToBucket.TryGetValue(scid, out var sentinelOwner) &&
                    _buckets.TryGetValue(sentinelOwner.BucketId, out var liveOwner) &&
                    ReferenceEquals(liveOwner, sentinelOwner) &&
                    (sentinelOwner.Pages.Count > 0 || sentinelOwner.PendingSpillCount > 0))
                {
                    CompleteLeadingAbsorptionLocked(
                        sentinelOwner, orderedChildren, c, parentId, parentContainerId, threshold,
                        updateRightmost: true, hasExistingSpans, ref maxMappedIndex);
                    return;
                }
                if (_childToGroup.TryGetValue(scid, out var firstOwner))
                {
                    if (_buckets.TryGetValue(firstOwner.BucketId, out var liveFirstOwner) &&
                        ReferenceEquals(liveFirstOwner, firstOwner) &&
                        (firstOwner.Pages.Count > 0 || firstOwner.PendingSpillCount > 0) &&
                        firstOwner.LeftmostMemberChildId >= 0 &&
                        firstOwner.LeftmostParentId != parentId &&
                        !_childIndexScratch.ContainsKey(firstOwner.LeftmostMemberChildId) &&
                        _childToGroup.TryGetValue(firstOwner.LeftmostMemberChildId, out var leftOwner) &&
                        ReferenceEquals(leftOwner, firstOwner))
                    {
                        bool leftParentValid = true;
                        if (parentLevelOrder != null &&
                            parentLevelOrderIndex >= 0 &&
                            parentLevelOrderIndex < parentLevelOrder.Count &&
                            firstOwner.LeftmostParentId >= 0)
                        {
                            // Within the same L3 container, verify LeftmostParentId still exists strictly to our left (prevents parent-merge false absorb).
                            bool crossContainer = firstOwner.LeftmostParentContainerId >= 0 &&
                                                  parentContainerId >= 0 &&
                                                  firstOwner.LeftmostParentContainerId != parentContainerId;
                            if (!crossContainer)
                            {
                                FindSegmentBounds(parentLevelOrder, parentLevelOrderIndex, out int segStart, out _);
                                leftParentValid = SegmentContainsParent(parentLevelOrder, segStart, parentLevelOrderIndex, firstOwner.LeftmostParentId);
                            }
                        }
                        if (leftParentValid)
                        {
                            CompleteLeadingAbsorptionLocked(
                                firstOwner, orderedChildren, c, parentId, parentContainerId, threshold,
                                updateRightmost: false, hasExistingSpans, ref maxMappedIndex);
                            return;
                        }
                    }
                    break;
                }
            }
            // Branch 2: Absorb leading unmapped children when the adjacent left parent's rightmost bucket split across parents.
            if (prevAdjacentRightmostBucketId != 0 &&
                _buckets.TryGetValue(prevAdjacentRightmostBucketId, out var prevAdjOwner) &&
                (prevAdjOwner.Pages.Count > 0 || prevAdjOwner.PendingSpillCount > 0))
            {
                long prevSentinel = prevAdjOwner.RightSentinelChildId;
                bool isSelfSentinel = prevSentinel >= 0 &&
                                      _childToGroup.TryGetValue(prevSentinel, out var sentinelMemberOwner) &&
                                      ReferenceEquals(sentinelMemberOwner, prevAdjOwner);
                bool splitCrossedParent = prevSentinel == RightSentinelUnbounded ||
                                          (prevSentinel >= 0 &&
                                           prevAdjOwner.RightSentinelIsCrossParent &&
                                           !isSelfSentinel &&
                                           prevSentinel != orderedChildren[0] &&
                                           !_childIndexScratch.ContainsKey(prevSentinel));
                if (splitCrossedParent)
                {
                    int firstMapped = orderedChildren.Count;
                    for (int c = 1; c < orderedChildren.Count; c++)
                    {
                        if (_childToGroup.ContainsKey(orderedChildren[c]))
                        {
                            firstMapped = c;
                            break;
                        }
                    }
                    CompleteLeadingAbsorptionLocked(
                        prevAdjOwner, orderedChildren, firstMapped, parentId, parentContainerId, threshold,
                        updateRightmost: true, hasExistingSpans, ref maxMappedIndex);
                    return;
                }
            }
            // Branch 3: Append-only rightmost parent split when the previous rightmost parent received 0 rows this flush.
            if (isRightmostParent &&
                maxMappedIndex < 0 &&
                _unboundedRightmostBucket != null &&
                _buckets.TryGetValue(_unboundedRightmostBucket.BucketId, out var liveUnbounded) &&
                ReferenceEquals(liveUnbounded, _unboundedRightmostBucket) &&
                (liveUnbounded.Pages.Count > 0 || liveUnbounded.PendingSpillCount > 0))
            {
                CompleteLeadingAbsorptionLocked(
                    liveUnbounded, orderedChildren, orderedChildren.Count, parentId, parentContainerId, threshold,
                    updateRightmost: true, hasExistingSpans, ref maxMappedIndex);
                return;
            }
            // Branch 3b: Non-rightmost middle-parent split when the old parent received 0 rows this flush.
            if (!isRightmostParent && maxMappedIndex < 0 && _sentinelBoundaryToBucket.Count > 0)
            {
                BEpsilonBucket? boundaryOwner = FindMiddleParentBoundaryOwnerLocked(
                    parentId,
                    rightBoundaryNodeId,
                    inheritedRightBoundaryNodeId,
                    parentContainerId,
                    parentLevelOrder,
                    parentLevelOrderIndex,
                    out bool ownerExtendsRight);
                if (boundaryOwner != null)
                {
                    CompleteLeadingAbsorptionLocked(
                        boundaryOwner, orderedChildren, orderedChildren.Count, parentId, parentContainerId, threshold,
                        updateRightmost: !ownerExtendsRight, hasExistingSpans, ref maxMappedIndex);
                }
            }
        }

        private void RefreshLiveMemberAnchorsLocked(BEpsilonBucket b, List<long> orderedChildren, long parentId)
        {
            long firstEdge = orderedChildren[0];
            long lastEdge = orderedChildren[orderedChildren.Count - 1];
            if (b.LastRecordedParentId == parentId &&
                b.LastRecordedLeftEdge == firstEdge &&
                b.LastRecordedRightEdge == lastEdge)
            {
                return;
            }
            bool parentIdChanged = false;
            for (int i = 0; i < b.MemberChildIds.Count; i++)
            {
                if (_childIndexScratch.TryGetValue(b.MemberChildIds[i], out int idx))
                {
                    long oldParentId = b.MemberMetas[i].ParentId;
                    if (oldParentId != parentId)
                    {
                        AdjustParentMemberCountLocked(oldParentId, -1);
                        AdjustParentMemberCountLocked(parentId, 1);
                        parentIdChanged = true;
                    }
                    b.MemberMetas[i] = new BEpsilonMemberMeta(
                        parentId,
                        idx > 0 ? firstEdge : RightSentinelNone,
                        idx + 1 < orderedChildren.Count ? lastEdge : RightSentinelNone);
                }
            }
            if (parentIdChanged)
            {
                RetireUnusedTailParentsLocked(b);
            }
            b.LastRecordedParentId = parentId;
            b.LastRecordedLeftEdge = firstEdge;
            b.LastRecordedRightEdge = lastEdge;
        }

        private long RecordRightSentinelsLocked(
            List<long> orderedChildren,
            long parentId,
            bool isRightmostParent,
            long prevAdjacentRightmostBucketId,
            long rightBoundaryNodeId,
            long inheritedRightBoundaryNodeId,
            long parentContainerId,
            List<long>? parentLevelOrder,
            int parentLevelOrderIndex)
        {
            long rightmostBucketId = 0;
            if (prevAdjacentRightmostBucketId != 0 &&
                orderedChildren.Count > 0 &&
                _buckets.TryGetValue(prevAdjacentRightmostBucketId, out var prevParentRightBucket))
            {
                long firstCid = orderedChildren[0];
                if (!_childToGroup.TryGetValue(firstCid, out var firstCur) || !ReferenceEquals(prevParentRightBucket, firstCur))
                {
                    SetRightSentinelLocked(prevParentRightBucket, firstCid, isCrossParent: true);
                    if (prevParentRightBucket.RightSentinelBoundaryNodeId < 0)
                    {
                        SetRightSentinelBoundaryLocked(prevParentRightBucket, parentId);
                    }
                }
            }
            if (orderedChildren.Count > 0 &&
                _sentinelBoundaryToBucket.TryGetValue(parentId, out var boundaryLeftOwner) &&
                _buckets.TryGetValue(boundaryLeftOwner.BucketId, out var liveBoundaryOwner) &&
                ReferenceEquals(liveBoundaryOwner, boundaryLeftOwner))
            {
                long firstCid = orderedChildren[0];
                if (!_childToGroup.TryGetValue(firstCid, out var firstCur) || !ReferenceEquals(boundaryLeftOwner, firstCur))
                {
                    // Upgrade parent-level boundary sentinel to exact cross-parent child sentinel while keeping boundary parent for middle-parent splits.
                    SetRightSentinelLocked(boundaryLeftOwner, firstCid, isCrossParent: true);
                }
            }
            _bucketSpanScratch.Clear();
            for (int c = orderedChildren.Count - 1; c >= 0; c--)
            {
                long cid = orderedChildren[c];
                if (_childToGroup.TryGetValue(cid, out var bCur) &&
                    !_bucketSpanScratch.ContainsKey(bCur))
                {
                    _bucketSpanScratch[bCur] = (c, c, 1);
                    RefreshLiveMemberAnchorsLocked(bCur, orderedChildren, parentId);
                    if (bCur.LeftmostMemberChildId >= 0 && _childIndexScratch.ContainsKey(bCur.LeftmostMemberChildId))
                    {
                        bCur.LeftmostParentId = parentId;
                        bCur.LeftmostParentContainerId = parentContainerId;
                    }
                    long prevRightmost = bCur.RightmostMemberChildId;
                    bool sentinelInThisParent = bCur.RightSentinelChildId >= 0 &&
                                                _childIndexScratch.ContainsKey(bCur.RightSentinelChildId);
                    bool rightEdgeInAnotherParent = prevRightmost >= 0 &&
                                                    !sentinelInThisParent &&
                                                    !_childIndexScratch.ContainsKey(prevRightmost) &&
                                                    _childToGroup.TryGetValue(prevRightmost, out var rightOwner) &&
                                                    ReferenceEquals(rightOwner, bCur) &&
                                                    !(c == orderedChildren.Count - 1 && isRightmostParent) &&
                                                    (c == orderedChildren.Count - 1 || bCur.RightSentinelChildId != RightSentinelParentEdge);
                    if (rightEdgeInAnotherParent)
                    {
                        if (c == orderedChildren.Count - 1)
                        {
                            rightmostBucketId = bCur.BucketId;
                            RegisterTailParentLocked(parentId, bCur);
                        }
                        continue;
                    }

                    bCur.RightmostMemberChildId = cid;
                    bCur.RightmostParentId = parentId;
                    bCur.RightmostParentContainerId = parentContainerId;
                    if (c < orderedChildren.Count - 1)
                    {
                        SetRightSentinelLocked(bCur, orderedChildren[c + 1], isCrossParent: false);
                        ClearTailParentEntryLocked(parentId, bCur);
                    }
                    else
                    {
                        if (isRightmostParent)
                        {
                            SetRightSentinelLocked(bCur, RightSentinelUnbounded, isCrossParent: false);
                        }
                        else
                        {
                            long curSentinel = bCur.RightSentinelChildId;
                            if (curSentinel == RightSentinelNone ||
                                (curSentinel >= 0 && _childIndexScratch.ContainsKey(curSentinel)))
                            {
                                SetRightSentinelLocked(bCur, RightSentinelParentEdge, isCrossParent: false);
                                if (rightBoundaryNodeId >= 0)
                                {
                                    SetRightSentinelBoundaryLocked(bCur, rightBoundaryNodeId);
                                    SetBucketParentContainerLocked(
                                        bCur, parentContainerId, inheritedRightBoundaryNodeId,
                                        CaptureContainerChildrenSnapshotLocked(parentContainerId, parentLevelOrder, parentLevelOrderIndex));
                                }
                            }
                            else if (curSentinel == RightSentinelParentEdge || (curSentinel >= 0 && bCur.RightSentinelIsCrossParent))
                            {
                                // Preserve existing boundary node and container snapshot so an unrouted middle-parent split or root growth does not narrow it.
                                if (bCur.RightSentinelBoundaryNodeId < 0 && rightBoundaryNodeId >= 0)
                                {
                                    SetRightSentinelBoundaryLocked(bCur, rightBoundaryNodeId);
                                    SetBucketParentContainerLocked(
                                        bCur, parentContainerId, inheritedRightBoundaryNodeId,
                                        CaptureContainerChildrenSnapshotLocked(parentContainerId, parentLevelOrder, parentLevelOrderIndex));
                                }
                            }
                            else if (curSentinel >= 0)
                            {
                                // Positive in-parent sentinel is absent at this non-rightmost parent tail (moved to right sibling parent or deleted):
                                // keep registered in _sentinelToBucket with IsCrossParent=false (Branch 1 works, Branch 2 stays off), enable Step 1b tail splits,
                                // and record parent boundary for middle-parent F36 recovery.
                                bCur.RightSentinelAtParentTail = true;
                                if (bCur.RightSentinelBoundaryNodeId < 0 && rightBoundaryNodeId >= 0)
                                {
                                    SetRightSentinelBoundaryLocked(bCur, rightBoundaryNodeId);
                                    SetBucketParentContainerLocked(
                                        bCur, parentContainerId, inheritedRightBoundaryNodeId,
                                        CaptureContainerChildrenSnapshotLocked(parentContainerId, parentLevelOrder, parentLevelOrderIndex));
                                }
                            }
                        }
                        rightmostBucketId = bCur.BucketId;
                        RegisterTailParentLocked(parentId, bCur);
                    }
                }
            }
            RecordParentChildrenSnapshotLocked(parentId, orderedChildren);
            return rightmostBucketId;
        }

        /// <summary>Absorbs an unmapped L1 child into an adjacent bucket on interior/right-edge splits, normal fill, or short boundary runs.</summary>
        private bool TryAbsorbUnmappedChildLocked(
            List<long> orderedChildren,
            int index,
            long cid,
            long parentId,
            long parentContainerId,
            int groupSize,
            int absorbCap,
            long threshold,
            bool hasExistingSpans,
            ref BEpsilonBucket? prevGroup,
            int maxMappedIndex,
            bool useTrafficCap = false)
        {
            long cidBytes = useTrafficCap && _routedBytesScratch.TryGetValue(cid, out long cb) ? cb : 0;
            Dictionary<BEpsilonBucket, long>? bucketFlushBytes = useTrafficCap ? _bucketFlushBytesScratch : null;
            // 1. Interior B+Tree split: absorb into prevGroup to keep its key range contiguous.
            if (prevGroup != null &&
                hasExistingSpans &&
                _bucketSpanScratch.TryGetValue(prevGroup, out var prevSpan) &&
                index < prevSpan.Last)
            {
                AddMemberToBucketLocked(prevGroup, orderedChildren, index, cid, parentId, threshold, bucketFlushBytes, cidBytes);
                return true;
            }
            // 1b. Right-edge B+Tree split of a non-empty bucket within its historical key range.
            if (prevGroup != null &&
                (prevGroup.Pages.Count > 0 || prevGroup.PendingSpillCount > 0))
            {
                long sentinel = prevGroup.RightSentinelChildId;
                bool absorbRightEdge = false;
                if (sentinel == RightSentinelUnbounded || sentinel == RightSentinelParentEdge)
                {
                    absorbRightEdge = maxMappedIndex >= 0 && index > maxMappedIndex;
                }
                else if (sentinel >= 0)
                {
                    if (_childIndexScratch.TryGetValue(sentinel, out int sentinelIdx))
                    {
                        absorbRightEdge = index < sentinelIdx;
                    }
                    else if (maxMappedIndex >= 0 && index > maxMappedIndex)
                    {
                        if (prevGroup.RightSentinelIsCrossParent ||
                            prevGroup.RightSentinelAtParentTail ||
                            (prevGroup.RightmostMemberChildId >= 0 &&
                             !_childIndexScratch.ContainsKey(prevGroup.RightmostMemberChildId) &&
                             _childToGroup.TryGetValue(prevGroup.RightmostMemberChildId, out var rmOwner) &&
                             ReferenceEquals(rmOwner, prevGroup)))
                        {
                            absorbRightEdge = true;
                        }
                        else if (ReferenceEquals(_step1bCheckedBucket, prevGroup) && _step1bCheckedSentinel == sentinel)
                        {
                            absorbRightEdge = _step1bSentinelAndRightGone;
                        }
                        else if (prevGroup.RightmostParentId == parentId &&
                                 prevGroup.RightmostMemberChildId >= 0 &&
                                 _childIndexScratch.ContainsKey(prevGroup.RightmostMemberChildId) &&
                                 _parentLastChildren.TryGetValue(parentId, out var prevChildren))
                        {
                            bool sentinelAndRightGone = false;
                            int sIdx = IndexOfInArray(prevChildren, sentinel);
                            if (sIdx >= 0)
                            {
                                sentinelAndRightGone = true;
                                for (int k = sIdx; k < prevChildren.Length; k++)
                                {
                                    if (_childIndexScratch.ContainsKey(prevChildren[k]))
                                    {
                                        sentinelAndRightGone = false;
                                        break;
                                    }
                                }
                            }
                            _step1bCheckedBucket = prevGroup;
                            _step1bCheckedSentinel = sentinel;
                            _step1bSentinelAndRightGone = sentinelAndRightGone;
                            absorbRightEdge = sentinelAndRightGone;
                        }
                    }
                }
                if (absorbRightEdge)
                {
                    AddMemberToBucketLocked(prevGroup, orderedChildren, index, cid, parentId, threshold, bucketFlushBytes, cidBytes);
                    return true;
                }
            }
            if (groupSize <= 1)
            {
                return false;
            }
            long minFlushBytes = useTrafficCap ? _minBucketFlushBytes : 0;
            if (useTrafficCap && cidBytes >= minFlushBytes)
            {
                // Standalone bucket for children already at or above the per-flush byte floor.
                return false;
            }
            long prevFlushBytes = useTrafficCap && prevGroup != null && _bucketFlushBytesScratch.TryGetValue(prevGroup, out long pfb) ? pfb : 0;
            // 2. Normal fill while prevGroup is below groupSize and minFlushBytes.
            if (prevGroup != null &&
                prevGroup.MemberChildIds.Count < groupSize &&
                (!useTrafficCap || prevFlushBytes < minFlushBytes))
            {
                AddMemberToBucketLocked(prevGroup, orderedChildren, index, cid, parentId, threshold, bucketFlushBytes, cidBytes);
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
                if (prevGroup != null &&
                    prevGroup.MemberChildIds.Count + runLen <= absorbCap &&
                    (!useTrafficCap || prevFlushBytes + cidBytes <= minFlushBytes * 2))
                {
                    AddMemberToBucketLocked(prevGroup, orderedChildren, index, cid, parentId, threshold, bucketFlushBytes, cidBytes);
                    return true;
                }
                if (index + runLen < orderedChildren.Count &&
                    _childToGroup.TryGetValue(orderedChildren[index + runLen], out var nextGroup) &&
                    nextGroup.MemberChildIds.Count + runLen <= absorbCap)
                {
                    bool nextTrafficOk = true;
                    if (useTrafficCap)
                    {
                        long nextFlushBytes = _bucketFlushBytesScratch.TryGetValue(nextGroup, out long nfb) ? nfb : 0;
                        long runBytes = 0;
                        for (int k = 0; k < runLen; k++)
                        {
                            long rb = _routedBytesScratch.TryGetValue(orderedChildren[index + k], out long rVal) ? rVal : 0;
                            if (rb >= minFlushBytes)
                            {
                                nextTrafficOk = false;
                                break;
                            }
                            runBytes += rb;
                        }
                        if (nextTrafficOk && nextFlushBytes + runBytes > minFlushBytes * 2)
                        {
                            nextTrafficOk = false;
                        }
                    }
                    if (nextTrafficOk)
                    {
                        AddMemberToBucketLocked(nextGroup, orderedChildren, index, cid, parentId, threshold, bucketFlushBytes, cidBytes);
                        if (nextGroup.LeftmostMemberChildId < 0 ||
                            (_childIndexScratch.TryGetValue(nextGroup.LeftmostMemberChildId, out int oldLeftIdx) && index < oldLeftIdx))
                        {
                            nextGroup.LeftmostMemberChildId = cid;
                            nextGroup.LeftmostParentId = parentId;
                            nextGroup.LeftmostParentContainerId = parentContainerId;
                        }
                        prevGroup = nextGroup;
                        return true;
                    }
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
            List<long> orderedGroupIdsOut,
            bool isRightmostParent,
            long prevAdjacentRightmostBucketId,
            long rightBoundaryNodeId,
            long inheritedRightBoundaryNodeId,
            long parentContainerId,
            List<long>? parentLevelOrder,
            int parentLevelOrderIndex,
            out long rightmostBucketId)
        {
            rightmostBucketId = 0;
            long threshold = groupSize <= 1
                ? _l1FlushBytes
                : Math.Min(_maxGroupFlushBytes, _l1FlushBytes * groupSize);
            long normalMergeByteCap = threshold * 2;
            long healingMergeByteCap = _isProductionScale
                ? Math.Max(normalMergeByteCap, 48L * 1024 * 1024)
                : normalMergeByteCap;
            int absorbCap = groupSize <= 1 ? 1 : groupSize + Math.Max(1, groupSize / 2);
            int smallBucketLimit = Math.Max(1, groupSize / 2);

            // Step 0: Prune buckets emptied by background drain so contiguous L1s repack cleanly.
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

            bool useTrafficGroupingCap = _isProductionScale &&
                                         groupSize > 1 &&
                                         _bufferPageTargetBytes >= BEpsilonTreeStage.MinProductionDirectMergePageTargetBytes;
            long minFlushBytes = useTrafficGroupingCap ? _minBucketFlushBytes : 0;
            List<BEpsilonBucket>? newlyCreated = null;
            BEpsilonBucket? prevGroup = null;
            try
            {
                // Step 0.5: Record each existing bucket's span and child indices, then prune provably dead member IDs.
                bool hasExistingSpans = PopulateOrderedChildIndicesLocked(orderedChildren, out int maxMappedIndex);
                PruneStaleMembersLocked(orderedChildren, parentId, parentContainerId, isRightmostParent);

                // Step 0.75: Handle cross-parent right-edge splits for leading unmapped children.
                TryAbsorbLeadingCrossParentLocked(
                    orderedChildren,
                    parentId,
                    threshold,
                    isRightmostParent,
                    prevAdjacentRightmostBucketId,
                    rightBoundaryNodeId,
                    inheritedRightBoundaryNodeId,
                    parentContainerId,
                    parentLevelOrder,
                    parentLevelOrderIndex,
                    hasExistingSpans,
                    ref maxMappedIndex);

                // Step 1: Left-to-right contiguous pass over orderedChildren.
                if (useTrafficGroupingCap)
                {
                    _routedBytesScratch.Clear();
                    _bucketFlushBytesScratch.Clear();
                    for (int r = 0; r < routed.Count; r++)
                    {
                        var (inIdx, rCid, _, _, rLen) = routed[r];
                        long rBytes = (long)rLen * sourceSlices[inIdx].Entry.AvgRowBytes;
                        _routedBytesScratch[rCid] = (_routedBytesScratch.TryGetValue(rCid, out long prevB) ? prevB : 0) + rBytes;
                    }
                    for (int c = 0; c < orderedChildren.Count; c++)
                    {
                        long cid = orderedChildren[c];
                        if (_childToGroup.TryGetValue(cid, out var b) &&
                            _routedBytesScratch.TryGetValue(cid, out long cb) && cb > 0)
                        {
                            _bucketFlushBytesScratch[b] = (_bucketFlushBytesScratch.TryGetValue(b, out long prevB) ? prevB : 0) + cb;
                        }
                    }
                }

                for (int c = 0; c < orderedChildren.Count; c++)
                {
                    long cid = orderedChildren[c];
                    if (_childToGroup.TryGetValue(cid, out var cur))
                    {
                        bool curIsInteriorToPrev = prevGroup != null &&
                                                   !ReferenceEquals(prevGroup, cur) &&
                                                   hasExistingSpans &&
                                                   _bucketSpanScratch.TryGetValue(prevGroup, out var prevSpan) &&
                                                   c < prevSpan.Last;
                        bool canMerge = false;
                        if (prevGroup != null &&
                            !ReferenceEquals(prevGroup, cur) &&
                            cur.PendingSpillCount == 0 &&
                            prevGroup.Pages.Count + cur.Pages.Count <= _maxMergedPages)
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
                                bool countOk = combined <= groupSize ||
                                               (Math.Min(prevCount, curCount) <= smallBucketLimit && combined <= absorbCap);
                                if (countOk && useTrafficGroupingCap)
                                {
                                    long prevFb = _bucketFlushBytesScratch.TryGetValue(prevGroup, out long pf) ? pf : 0;
                                    long curFb = _bucketFlushBytesScratch.TryGetValue(cur, out long cf) ? cf : 0;
                                    canMerge = (prevFb < minFlushBytes || curFb < minFlushBytes) &&
                                               (prevFb + curFb <= minFlushBytes * 2);
                                }
                                else
                                {
                                    canMerge = countOk;
                                }
                            }
                        }
                        if (canMerge)
                        {
                            if (useTrafficGroupingCap)
                            {
                                long prevFb = _bucketFlushBytesScratch.TryGetValue(prevGroup!, out long pf) ? pf : 0;
                                long curFb = _bucketFlushBytesScratch.TryGetValue(cur, out long cf) ? cf : 0;
                                _bucketFlushBytesScratch[prevGroup!] = prevFb + curFb;
                                _bucketFlushBytesScratch.Remove(cur);
                            }
                            bool curHadPages = cur.Pages.Count > 0;
                            if (curHadPages)
                            {
                                long curEpoch = _l1ArrivalEpoch;
                                long prevEpoch = curEpoch - 1;
                                long curCurrBytes = GetBucketEpochBytes(cur, curEpoch);
                                long curPrevBytes = GetBucketEpochBytes(cur, prevEpoch);
                                if (curCurrBytes > 0 || curPrevBytes > 0)
                                {
                                    long mergedCurr = GetBucketEpochBytes(prevGroup!, curEpoch) + curCurrBytes;
                                    long mergedPrev = GetBucketEpochBytes(prevGroup!, prevEpoch) + curPrevBytes;
                                    prevGroup!.CurrArrivalEpoch = mergedCurr > 0 ? curEpoch : -1;
                                    prevGroup.CurrEpochL1Bytes = mergedCurr;
                                    prevGroup.PrevArrivalEpoch = mergedPrev > 0 ? prevEpoch : -1;
                                    prevGroup.PrevEpochL1Bytes = mergedPrev;
                                    cur.CurrArrivalEpoch = -1;
                                    cur.CurrEpochL1Bytes = 0;
                                    cur.PrevArrivalEpoch = -1;
                                    cur.PrevEpochL1Bytes = 0;
                                }
                                if (cur.Pages[0].ContinuesPreviousRun)
                                {
                                    cur.Pages[0] = cur.Pages[0].WithContinuesPreviousRun(false);
                                }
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
                            int prevOldCount = prevGroup.MemberChildIds.Count;
                            int curOldCount = cur.MemberChildIds.Count;
                            for (int m = 0; m < curOldCount; m++)
                            {
                                long mid = cur.MemberChildIds[m];
                                prevGroup.MemberChildIds.Add(mid);
                                prevGroup.MemberMetas.Add(cur.MemberMetas[m]);
                                _childToGroup[mid] = prevGroup;
                            }
                            prevGroup.LastRecordedParentId = RightSentinelNone;
                            if (hasExistingSpans && _bucketSpanScratch.TryGetValue(cur, out var curSpan))
                            {
                                ref var pSpan = ref CollectionsMarshal.GetValueRefOrAddDefault(_bucketSpanScratch, prevGroup, out bool pExists);
                                if (!pExists)
                                {
                                    pSpan = curSpan;
                                }
                                else
                                {
                                    pSpan = (Math.Min(pSpan.First, curSpan.First), Math.Max(pSpan.Last, curSpan.Last), pSpan.Count + curSpan.Count);
                                }
                                _bucketSpanScratch.Remove(cur);
                            }
                            long curSentinel = cur.RightSentinelChildId;
                            bool curCrossParent = cur.RightSentinelIsCrossParent;
                            bool curAtParentTail = cur.RightSentinelAtParentTail;
                            long curBoundary = cur.RightSentinelBoundaryNodeId;
                            long curContainer = cur.ParentContainerId;
                            long curContainerBoundary = cur.ParentContainerRightBoundary;
                            long[]? curContainerSnapshot = cur.ParentContainerChildrenSnapshot;
                            long curRightmostMember = cur.RightmostMemberChildId;
                            long curRightmostParent = cur.RightmostParentId;
                            long curRightmostContainer = cur.RightmostParentContainerId;
                            var curTailParents = cur.TailParentIds;
                            if (curTailParents != null && curTailParents.Count > 0)
                            {
                                for (int tp = 0; tp < curTailParents.Count; tp++)
                                {
                                    long tid = curTailParents[tp];
                                    if (!_tailBucketByParent.TryGetValue(tid, out var prevTail) || !ReferenceEquals(prevTail, cur))
                                    {
                                        continue;
                                    }
                                    if (tid == parentId)
                                    {
                                        _tailBucketByParent.Remove(tid);
                                    }
                                    else
                                    {
                                        _tailBucketByParent[tid] = prevGroup;
                                        var prevTails = prevGroup.TailParentIds ??= new List<long>(2);
                                        if (!prevTails.Contains(tid))
                                        {
                                            prevTails.Add(tid);
                                        }
                                    }
                                }
                                curTailParents.Clear();
                            }
                            if (!curIsInteriorToPrev)
                            {
                                prevGroup.RightmostMemberChildId = curRightmostMember >= 0 ? curRightmostMember : cid;
                                prevGroup.RightmostParentId = curRightmostParent >= 0 ? curRightmostParent : parentId;
                                prevGroup.RightmostParentContainerId = curRightmostParent >= 0 ? curRightmostContainer : parentContainerId;
                                if (curSentinel != RightSentinelNone)
                                {
                                    bool syncBoundary = curSentinel == RightSentinelParentEdge ||
                                                        (curSentinel >= 0 && (curCrossParent || curAtParentTail));
                                    ClearRightSentinelLocked(cur);
                                    SetRightSentinelLocked(prevGroup, curSentinel, curCrossParent, curAtParentTail);
                                    if (syncBoundary)
                                    {
                                        // Unconditionally sync boundary (clears stale boundary on prevGroup when curBoundary < 0).
                                        SetRightSentinelBoundaryLocked(prevGroup, curBoundary);
                                        if (curBoundary >= 0)
                                        {
                                            SetBucketParentContainerLocked(prevGroup, curContainer, curContainerBoundary, curContainerSnapshot);
                                        }
                                        else
                                        {
                                            SetBucketParentContainerLocked(prevGroup, RightSentinelNone, RightSentinelNone);
                                        }
                                    }
                                }
                                else
                                {
                                    ClearRightSentinelLocked(cur);
                                    ClearRightSentinelLocked(prevGroup);
                                }
                            }
                            else
                            {
                                ClearRightSentinelLocked(cur);
                            }
                            cur.MemberChildIds.Clear();
                            cur.MemberMetas.Clear();
                            SyncClampedL1MemberCountLocked(prevGroup, prevOldCount);
                            SyncClampedL1MemberCountLocked(cur, curOldCount);
                            _buckets.Remove(cur.BucketId);
                            SyncLiveInternalCountLocked(cur);
                            SyncLiveInternalCountLocked(prevGroup);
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
                        if (!TryAbsorbUnmappedChildLocked(orderedChildren, c, cid, parentId, parentContainerId, groupSize, absorbCap, threshold, hasExistingSpans, ref prevGroup, maxMappedIndex, useTrafficGroupingCap))
                        {
                            var created = CreateL1BucketLocked(orderedChildren, c, cid, parentId, parentContainerId, groupSize, threshold);
                            if (useTrafficGroupingCap && _routedBytesScratch.TryGetValue(cid, out long cfb) && cfb > 0)
                            {
                                _bucketFlushBytesScratch[created] = cfb;
                            }
                            newlyCreated ??= new List<BEpsilonBucket>();
                            newlyCreated.Add(created);
                            prevGroup = created;
                        }
                    }
                }

                // Step 2: Attach routed slices into their contiguous sibling buckets, coalescing adjacent slices.
                for (int r = 0; r < routed.Count; r++)
                {
                    var (inIdx, childId, _, relOff, len) = routed[r];
                    var src = sourceSlices[inIdx];
                    long sliceBytes = (long)len * src.Entry.AvgRowBytes;

                    if (!_childToGroup.TryGetValue(childId, out var bucketBuf))
                    {
                        bucketBuf = CreateL1BucketLocked(orderedChildren, -1, childId, parentId, parentContainerId, groupSize, threshold);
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

                rightmostBucketId = RecordRightSentinelsLocked(
                    orderedChildren,
                    parentId,
                    isRightmostParent,
                    prevAdjacentRightmostBucketId,
                    rightBoundaryNodeId,
                    inheritedRightBoundaryNodeId,
                    parentContainerId,
                    parentLevelOrder,
                    parentLevelOrderIndex);
            }
            finally
            {
                ClearRoutingScratchLocked();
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

        private long ComputeDirectMergeCascadeSliceCap(long maxInternalCascadeBytes, long maxDirectBytes, bool hasDirectHeadroom)
        {
            if (!hasDirectHeadroom)
            {
                return maxInternalCascadeBytes;
            }
            // Apply 4/5 factor for StealBucketPagesLocked's 1.25x tail tolerance so slices stay within maxDirectBytes.
            long directSafeSlice = Math.Max(1L, (maxDirectBytes * 4L) / 5L);
            return Math.Min(maxInternalCascadeBytes, directSafeSlice);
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
            ClearRightSentinelLocked(nb);
            ClearAllTailParentEntriesLocked(nb);
            if (_pinnedInternalCascadeBucketId == nb.BucketId)
            {
                ClearPinStateLocked();
            }
            SyncLiveInternalCountLocked(nb);
            int oldCount = nb.MemberChildIds.Count;
            for (int i = 0; i < oldCount; i++)
            {
                _childToGroup.Remove(nb.MemberChildIds[i]);
                AdjustParentMemberCountLocked(nb.MemberMetas[i].ParentId, -1);
            }
            nb.MemberChildIds.Clear();
            nb.MemberMetas.Clear();
            SyncClampedL1MemberCountLocked(nb, oldCount);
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
            if (_buckets.Count == 0)
            {
                _lastContainerSnapshot = null;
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
            if (useFilter)
            {
                // Skip lookahead pre-steal if adding another large L1 bucket would exceed 25% of the reservoir cap.
                if (_isProductionScale &&
                    nb.HeightAboveLeaves == 1 &&
                    _inFlightBytes > 0)
                {
                    long lookaheadInFlightCap = EffectiveMaxBufferedBytes / 4L;
                    if (nb.DiskBytes > lookaheadInFlightCap - _inFlightBytes)
                    {
                        deferredByFilter = true;
                        return null;
                    }
                }
                int runCount = 0;
                long streamingRamBytes = 0;
                if (filter.CheckMergeBudget && nb.Pages.Count > 1)
                {
                    BEpsilonTreeStage.MeasureRunStreamingRequirements(nb.Pages, out runCount, out streamingRamBytes);
                }
                if (!filter.CanAccept(nb.HeightAboveLeaves, nb.Pages.Count, nb.DiskBytes, runCount, streamingRamBytes))
                {
                    deferredByFilter = true;
                    return null;
                }
            }
            deferredByFilter = false;
            if (nextCursorIdx >= 0 && orderedCount > 0)
            {
                _elevatorCursor = nextCursorIdx % orderedCount;
            }
            return StealBucketPagesLocked(nb, maxStealBytes, underBackpressure);
        }

        private bool IsL1BucketSkewedLocked(BEpsilonBucket nb, long totalL1Disk, int activeL1Buckets)
        {
            long bucketDiskBytes = nb.DiskBytes;
            if (activeL1Buckets < 2 || bucketDiskBytes <= 0)
            {
                return false;
            }
            int otherCount = activeL1Buckets - 1;
            long otherResidentDisk = Math.Max(0L, totalL1Disk - bucketDiskBytes);
            // Require >= 4x both resident and recent active-window arrival share of peers.
            if ((Int128)bucketDiskBytes * otherCount < (Int128)otherResidentDisk * 4)
            {
                return false;
            }
            long windowTotal;
            long bucketWindowBytes;
            if (_totalActiveCurrEpochL1Bytes > 0)
            {
                windowTotal = _totalActiveCurrEpochL1Bytes;
                bucketWindowBytes = GetBucketEpochBytes(nb, _l1ArrivalEpoch);
            }
            else if (_totalActivePrevEpochL1Bytes > 0 && _l1ArrivalEpoch > 0)
            {
                windowTotal = _totalActivePrevEpochL1Bytes;
                bucketWindowBytes = GetBucketEpochBytes(nb, _l1ArrivalEpoch - 1);
            }
            else
            {
                return false;
            }
            long otherWindowBytes = Math.Max(0L, windowTotal - bucketWindowBytes);
            return bucketWindowBytes > 0 &&
                   (Int128)bucketWindowBytes * otherCount >= (Int128)otherWindowBytes * 4;
        }

        private long ComputeMemberScaledBaseThresholdLocked(BEpsilonBucket b)
        {
            long baseThresh = b.FlushThresholdBytes > 0 ? b.FlushThresholdBytes : _l1FlushBytes;
            int members = b.MemberChildIds.Count;
            if (members > 1)
            {
                long memberThresh = _l1FlushBytes > _maxGroupFlushBytes / members
                    ? _maxGroupFlushBytes
                    : _l1FlushBytes * members;
                if (memberThresh > baseThresh)
                {
                    baseThresh = memberThresh;
                }
            }
            return baseThresh;
        }

        private long ComputeEffectiveL1FloorLocked(
            BEpsilonBucket nb,
            long effectiveCap,
            bool l1OnlyProduction,
            bool cruiseMode)
        {
            if (l1OnlyProduction && _activeL1BucketCount > 0)
            {
                long baseThresh = ComputeMemberScaledBaseThresholdLocked(nb);
                if (IsL1BucketSkewedLocked(nb, _totalL1DiskBytes, _activeL1BucketCount))
                {
                    return baseThresh;
                }
                long maxSingleBucket = Math.Max(_l1FlushBytes, effectiveCap / 2);
                long targetReservoir = effectiveCap > long.MaxValue / 85L
                    ? (effectiveCap / 100L) * 85L
                    : (effectiveCap * 85L) / 100L;
                // Steady-state elevator-sweep peak over K uniform buckets holding targetReservoir is 2 * target / (K + 1).
                long elevatorPeak = targetReservoir > long.MaxValue / 2L
                    ? (targetReservoir / (_activeL1BucketCount + 1L)) * 2L
                    : (targetReservoir * 2L) / (_activeL1BucketCount + 1L);
                long raised = Math.Min(maxSingleBucket, elevatorPeak);
                return Math.Max(baseThresh, raised);
            }
            long thresh = nb.FlushThresholdBytes > 0 ? nb.FlushThresholdBytes : _l1FlushBytes;
            return cruiseMode ? Math.Max(_l1FlushBytes, (thresh * 3L) / 4L) : thresh;
        }

        private BEpsilonWorkItem? TryStealNextBucketLocked(bool isWatermark)
            => TryStealNextBucketLocked(isWatermark, default, useFilter: false, out _, out _);

        private BEpsilonWorkItem? TryStealNextBucketLocked(
            bool isWatermark,
            in BEpsilonLookaheadFilter filter,
            bool useFilter,
            out bool deferredByFilter)
            => TryStealNextBucketLocked(isWatermark, in filter, useFilter, out deferredByFilter, out _);

        private BEpsilonWorkItem? TryStealNextBucketLocked(
            bool isWatermark,
            in BEpsilonLookaheadFilter filter,
            bool useFilter,
            out bool deferredByFilter,
            out long nextFreshIdleDelayMs)
        {
            deferredByFilter = false;
            nextFreshIdleDelayMs = 0;
            if (_directQueue.Count > 0)
            {
                if (useFilter)
                {
                    var peek = _directQueue.Peek();
                    int peekRunCount = 0;
                    long peekStreamingRam = 0;
                    if (filter.CheckMergeBudget && peek.Pages.Count > 1)
                    {
                        BEpsilonTreeStage.MeasureRunStreamingRequirements(peek.Pages, out peekRunCount, out peekStreamingRam);
                    }
                    if (!filter.CanAccept(peek.HeightAboveLeaves, peek.Pages.Count, peek.ByteSize, peekRunCount, peekStreamingRam))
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

            bool productionScale = _isProductionScale;
            bool l1OnlyProduction = productionScale && _persistedInternalBucketCount == 0;
            long effectiveCap = EffectiveMaxBufferedBytes;
            long mergeBudget = Math.Max(0, _mergeBudgetProvider?.Invoke() ?? 0);
            long maxDirectBytes = GetMaxDirectMergeBytes(mergeBudget);
            long safeDirectL1Bytes = GetSafeDirectL1Bytes(maxDirectBytes);
            GetInternalCascadeThresholds(effectiveCap, maxDirectBytes, safeDirectL1Bytes, out bool hasDirectHeadroom, out long minIdleInt, out long productionL2ReadyBytes);
            long maxInternalCascadeBytes = productionScale
                ? Math.Max(_internalFlushBytes * 2, 64L * 1024 * 1024)
                : _internalFlushBytes * 2;
            bool hardBackpressure = _spaceWakeTcs != null || _totalBufferedBytes >= (effectiveCap * 85) / 100;

            // 0. Watermark internal cascades: pure top-down coalescing by height (L3 -> L2 -> L1) before draining L1 to leaves.
            long cascadeSliceCap = ComputeDirectMergeCascadeSliceCap(maxInternalCascadeBytes, maxDirectBytes, hasDirectHeadroom);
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
                    return StealBucketPagesLocked(cascadeCandidate, cascadeSliceCap);
                }
            }

            // 0.5. Pinned internal cascade completion (!isWatermark, production scale): finish cascading the pinned subtree as one coalesced wave, yielding under hard backpressure.
            if (!isWatermark &&
                productionScale &&
                _pinnedInternalCascadeBucketId != 0 &&
                _buckets.TryGetValue(_pinnedInternalCascadeBucketId, out var pinnedActive) &&
                pinnedActive.HeightAboveLeaves >= 2 &&
                pinnedActive.Pages.Count > 0)
            {
                int maxBpSlices = pinnedActive.HeightAboveLeaves == 2 && productionL2ReadyBytes == 0
                    ? SmallCapMaxL2PinnedSlicesUnderBackpressure
                    : MaxConsecutiveUpperPinnedSlicesUnderBackpressure;
                bool shouldYieldPin = hardBackpressure && _pinnedInternalBackpressureSlices >= maxBpSlices;
                if (shouldYieldPin)
                {
                    var yieldTarget = FindLowerHeightYieldTargetLocked(pinnedActive.HeightAboveLeaves);
                    if (yieldTarget != null)
                    {
                        long oldPinnedId = pinnedActive.BucketId;
                        long yieldCap = yieldTarget.HeightAboveLeaves >= 2 ? cascadeSliceCap : 0;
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
                    return TryStealIfAcceptedLocked(pinnedActive, cascadeSliceCap, in filter, useFilter, out deferredByFilter, underBackpressure: hardBackpressure);
                }
            }

            // 1. Hot-bucket preempt (normal mode): drain skewed or sole L1 >= hotFloor, then hot internal when large L2 is inactive.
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
                    long hotFloor = productionScale ? Math.Max(thresh * 2, _maxGroupFlushBytes * 2) : thresh * 2;
                    if (nb.DiskBytes < hotFloor || (hotBest != null && nb.DiskBytes <= hotBest.DiskBytes))
                    {
                        continue;
                    }
                    if (!l1OnlyProduction ||
                        _activeL1BucketCount <= 1 ||
                        IsL1BucketSkewedLocked(nb, _totalL1DiskBytes, _activeL1BucketCount))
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
                        return TryStealIfAcceptedLocked(hotInternal, cascadeSliceCap, in filter, useFilter, out deferredByFilter, underBackpressure: false);
                    }
                }
            }

            // 2. Compute compatibility cruise state for multi-level and non-production regimes.
            bool cruiseMode = false;
            if (!isWatermark && !l1OnlyProduction)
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
                long reservoirTarget = Math.Min(effectiveCap, (long)activeGroups * maxThresh);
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
                        long floor = ComputeEffectiveL1FloorLocked(nb, effectiveCap, l1OnlyProduction, cruiseMode);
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
                    return TryStealIfAcceptedLocked(readyInternal, cascadeSliceCap, in filter, useFilter, out deferredByFilter, underBackpressure: false);
                }
            }

            // 4a. Continuous idle LRU sweep (non-backpressure): drain oldest L1 >= GetMinIdleL1Bytes, then closest-to-leaves L2+ >= minIdleInt.
            long l1BackpressureBatch = Math.Min(
                Math.Max(_l1FlushBytes * 2, _maxGroupFlushBytes),
                Math.Max(_l1FlushBytes, effectiveCap / 8));
            if (!isWatermark && !hardBackpressure && _inFlightDoneTcs == null)
            {
                long staleIdleWindowTicks = Volatile.Read(ref FreshIdleWindowTicks);
                // Hold fresh actively-written L1 buckets until Step 3 / Step 4b on L1-only production reservoirs.
                bool allowFreshIdleL1 = !productionScale ||
                                        staleIdleWindowTicks <= 0 ||
                                        (_persistedInternalBucketCount > 0 && _totalBufferedBytes >= effectiveCap / 2);
                long nowIdleTicks = allowFreshIdleL1 ? 0 : NowTicks();
                long minRemainingFreshTicks = long.MaxValue;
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
                            long elapsed = allowFreshIdleL1 ? staleIdleWindowTicks : nowIdleTicks - nb.LastTouchedTicks;
                            if (allowFreshIdleL1 || elapsed >= staleIdleWindowTicks)
                            {
                                if (bestIdleL1 == null || nb.LastTouchedTicks < bestIdleL1.LastTouchedTicks)
                                {
                                    bestIdleL1 = nb;
                                    bestIdleL1Idx = idx;
                                }
                            }
                            else
                            {
                                long remaining = staleIdleWindowTicks - Math.Max(0, elapsed);
                                if (remaining < minRemainingFreshTicks)
                                {
                                    minRemainingFreshTicks = remaining;
                                }
                            }
                        }
                    }
                }

                BEpsilonBucket? heaviestL1 = null;
                long maxL1Disk = 0;
                long totalL1Disk = _totalL1DiskBytes;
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
                        if (nb.DiskBytes > maxL1Disk)
                        {
                            maxL1Disk = nb.DiskBytes;
                            heaviestL1 = nb;
                        }
                        if (nb.DiskBytes >= GetMinIdleL1Bytes(nb))
                        {
                            long elapsed = allowFreshIdleL1 ? staleIdleWindowTicks : nowIdleTicks - nb.LastTouchedTicks;
                            if (allowFreshIdleL1 || elapsed >= staleIdleWindowTicks)
                            {
                                if (bestIdleL1 == null || nb.LastTouchedTicks < bestIdleL1.LastTouchedTicks)
                                {
                                    bestIdleL1 = nb;
                                    bestIdleL1Idx = -1;
                                }
                            }
                            else
                            {
                                long remaining = staleIdleWindowTicks - Math.Max(0, elapsed);
                                if (remaining < minRemainingFreshTicks)
                                {
                                    minRemainingFreshTicks = remaining;
                                }
                            }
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
                    return TryStealIfAcceptedLocked(idleInternal, cascadeSliceCap, in filter, useFilter, out deferredByFilter, underBackpressure: false);
                }
                if (minRemainingFreshTicks < long.MaxValue)
                {
                    nextFreshIdleDelayMs = Math.Max(1L, (long)Math.Ceiling(minRemainingFreshTicks * 1000.0 / Stopwatch.Frequency));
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
                // to produce meaningful child buckets (min(internalFlush / 2, 2 * l1Flush)); otherwise cascade
                // a capped slice from a higher level first, concentrating slices on the pinned upper bucket so
                // its children fill rapidly instead of spreading across every upper bucket in the tree.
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
                    return TryStealIfAcceptedLocked(heaviestInternal, cascadeSliceCap, in filter, useFilter, out deferredByFilter, underBackpressure: true);
                }
            }

            // 5. Watermark fallback: catch any bucket not present in _orderedGroupIds.
            if (isWatermark)
            {
                foreach (var kv in _buckets)
                {
                    if (kv.Value.Pages.Count > 0)
                    {
                        return StealBucketPagesLocked(kv.Value, cascadeSliceCap);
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

            bool drainedCurrEpochActivity = !partialSteal &&
                                            heightAboveLeaves == 1 &&
                                            GetBucketEpochBytes(nb, _l1ArrivalEpoch) > 0;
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
                if (stolen.Count > 0 && stolen[0].ContinuesPreviousRun)
                {
                    stolen[0] = stolen[0].WithContinuesPreviousRun(false);
                }
                if (nb.Pages.Count > 0 && nb.Pages[0].ContinuesPreviousRun)
                {
                    nb.Pages[0] = nb.Pages[0].WithContinuesPreviousRun(false);
                }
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
                if (stolen.Count > 0 && stolen[0].ContinuesPreviousRun)
                {
                    stolen[0] = stolen[0].WithContinuesPreviousRun(false);
                }
                stolenBytes = nb.DiskBytes;
                stolenRows = nb.DiskRows;
                nb.DiskBytes = 0;
                nb.DiskRows = 0;
                nb.TotalRows = nb.MemRows;
                nb.LastTouchedTicks = 0;
                nb.BytesSinceTouch = 0;
                nb.CurrArrivalEpoch = -1;
                nb.CurrEpochL1Bytes = 0;
                nb.PrevArrivalEpoch = -1;
                nb.PrevEpochL1Bytes = 0;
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
            if (!partialSteal && heightAboveLeaves == 1 && (drainedCurrEpochActivity || _totalActiveCurrEpochL1Bytes > 0))
            {
                _totalActivePrevEpochL1Bytes = _totalActiveCurrEpochL1Bytes;
                _totalActiveCurrEpochL1Bytes = 0;
                _l1ArrivalEpoch++;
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
