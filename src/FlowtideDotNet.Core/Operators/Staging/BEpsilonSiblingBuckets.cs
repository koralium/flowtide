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

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Thread-safe sibling-group bucket manager and continuous elevator-sweep scheduler for B-epsilon Tier-3 staging.
    ///
    /// Lock ordering invariant: whenever both locks are needed, callers ALWAYS acquire the coordinator's l1Lock
    /// before entering <see cref="BEpsilonSiblingBuckets"/>'s internal <c>_bufLock</c>. Stage 2 never acquires l1Lock,
    /// and Stage 3 never acquires <c>_bufLock</c>.
    /// </summary>
    internal sealed class BEpsilonSiblingBuckets
    {
        private const long DefaultMaxGroupFlushBytes = 12L * 1024 * 1024;
        private const long DefaultMaxTotalBufferedBytes = 6144L * 1024 * 1024;
        private const long MaxDynamicTotalBufferedBytes = 16L * 1024 * 1024 * 1024;

        private readonly long _l1FlushBytes;
        private readonly long _internalFlushBytes;
        private readonly long _maxGroupFlushBytes;
        private readonly long _globalMaxBufferedBytes;
        private readonly int _bufferPageTargetBytes;
        private readonly bool _trackKeyBounds;

        private readonly object _bufLock = new();
        private readonly Dictionary<long, BEpsilonBucket> _buckets = new();
        private readonly Dictionary<long, BEpsilonBucket> _childToGroup = new();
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
        private bool _drainingToWatermark;
        private TaskCompletionSource<bool>? _drainWakeTcs;
        private TaskCompletionSource<bool>? _spaceWakeTcs;
        private TaskCompletionSource<bool>? _inFlightDoneTcs;
        private Queue<BEpsilonWorkItem>? _pendingCompletedItems;

        public BEpsilonSiblingBuckets(long l1FlushBytes, long globalMaxBufferedBytes, int bufferPageTargetBytes, bool trackKeyBounds = false, long maxGroupFlushBytes = 0, long internalFlushBytes = 0)
        {
            _l1FlushBytes = Math.Max(1, l1FlushBytes);
            _maxGroupFlushBytes = maxGroupFlushBytes > 0 ? Math.Max(_l1FlushBytes, maxGroupFlushBytes) : Math.Max(_l1FlushBytes, DefaultMaxGroupFlushBytes);
            _internalFlushBytes = internalFlushBytes > 0
                ? Math.Max(_l1FlushBytes, internalFlushBytes)
                : Math.Max(_l1FlushBytes * 4, _maxGroupFlushBytes);
            _globalMaxBufferedBytes = globalMaxBufferedBytes;
            _bufferPageTargetBytes = Math.Max(1024, bufferPageTargetBytes);
            _trackKeyBounds = trackKeyBounds;
        }

        public long EffectiveMaxBufferedBytes => _globalMaxBufferedBytes > 0 ? _globalMaxBufferedBytes : Volatile.Read(ref _dynamicMaxBufferedBytes);

        public long InternalFlushBytes => _internalFlushBytes;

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
            long minBucketBytes = productionScale ? _bufferPageTargetBytes : (_bufferPageTargetBytes * 3L) / 4;
            int maxGroup = productionScale ? 128 : 32;
            if (minBucketBytes <= 0 || parentBytes / childCount >= minBucketBytes)
            {
                return 1;
            }
            int raw = (int)Math.Ceiling(((double)childCount * minBucketBytes) / Math.Max(1d, (double)parentBytes));
            int p = 2;
            while (p < raw && p < maxGroup)
            {
                p <<= 1;
            }
            return p;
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
            out long pendingSpillBytes)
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
                    int gs = ComputeGroupSize(totalRoutedBytes, orderedChildren.Count);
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

                    // Ensure every child in orderedChildren has an L1 bucket (preserving groupSize packing).
                    var newlyCreated = (List<BEpsilonBucket>?)null;
                    BEpsilonBucket? prevGroup = null;
                    for (int c = 0; c < orderedChildren.Count; c++)
                    {
                        long cid = orderedChildren[c];
                        if (_childToGroup.TryGetValue(cid, out var cur))
                        {
                            cur.ParentId = parentId;
                            cur.FlushThresholdBytes = threshold;
                            prevGroup = cur;
                        }
                        else if (gs > 1 && prevGroup != null && prevGroup.MemberChildIds.Count < gs)
                        {
                            prevGroup.MemberChildIds.Add(cid);
                            prevGroup.FlushThresholdBytes = threshold;
                            _childToGroup[cid] = prevGroup;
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
                            spillWorkOut.Add(new BEpsilonSpillWorkItem(nb, slices, bytes, rows, fromCascade: true));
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
                        spillWorkOut.Add(new BEpsilonSpillWorkItem(nb, slices, bytes, rows, fromCascade: true));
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

                        target.Pages.AddRange(newPages);
                        target.DiskBytes += actualBytes;
                        target.DiskRows += addedRows;
                        target.TotalRows = target.DiskRows + target.MemRows;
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
                    shouldFullFlush = _buckets.Count > 0 || _directQueue.Count > 0 || _inFlightBytes > 0;
                    return false;
                }

                // First check if any currently in-flight bucket overlaps the probe keys.
                if (_inFlightBytes > 0)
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

                int totalBucketsWithPages = 0;
                List<BEpsilonBucket>? overlapping = null;
                foreach (var nb in _buckets.Values)
                {
                    // Foreground (non-cascade) pending spills and unspilled MemSlices have no tracked bounds yet;
                    // cascade-owned pending spills remain covered by the in-flight cascade item's bounds checked above.
                    bool hasUntrackedPendingSpill = nb.PendingSpillCount > nb.PendingCascadeSpillCount ||
                        (nb.PendingCascadeSpillCount > 0 && _inFlightBytes == 0);
                    if (nb.MemSlices.Count > 0 || hasUntrackedPendingSpill)
                    {
                        shouldFullFlush = true;
                        return false;
                    }
                    if (nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    if (nb.HeightAboveLeaves >= 2)
                    {
                        totalBucketsWithPages++;
                        if (nb.HasUnboundedKeys || nb.MinKey == null || nb.MaxKey == null ||
                            BEpsilonKeyBounds.AnySortedProbeRowOverlaps(probeBatch, probeKeyCols, sortedDistinctRows, nb.MinKey, nb.MaxKey, scratch))
                        {
                            (overlapping ??= new List<BEpsilonBucket>()).Add(nb);
                        }
                        continue;
                    }
                    totalBucketsWithPages++;
                    if (nb.HasUnboundedKeys || nb.MinKey == null || nb.MaxKey == null ||
                        BEpsilonKeyBounds.AnySortedProbeRowOverlaps(probeBatch, probeKeyCols, sortedDistinctRows, nb.MinKey, nb.MaxKey, scratch))
                    {
                        (overlapping ??= new List<BEpsilonBucket>()).Add(nb);
                    }
                }

                if (_directQueue.Count == 0 && (overlapping == null || overlapping.Count == 0))
                {
                    return false;
                }

                // If probe touches >= 25% of buckets (or there are very few buckets), a full sweep is cheaper.
                if (overlapping != null && (totalBucketsWithPages <= 4 || overlapping.Count * 4 >= totalBucketsWithPages))
                {
                    shouldFullFlush = true;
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
                await wakeTask.WaitAsync(ct);
            }
        }

        public void ResetForNextWatermark()
        {
            lock (_bufLock)
            {
                _drainingToWatermark = false;
                _elevatorCursor = 0;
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
            lock (_bufLock)
            {
                if (stores != null)
                {
                    while (_directQueue.Count > 0)
                    {
                        var pages = _directQueue.Dequeue().Pages;
                        for (int i = 0; i < pages.Count; i++)
                        {
                            stores[pages[i].StoreIdx].Staging.FreeBufferPageDirect(pages[i].PageId);
                        }
                    }
                    foreach (var kv in _buckets)
                    {
                        var pages = kv.Value.Pages;
                        for (int i = 0; i < pages.Count; i++)
                        {
                            stores[pages[i].StoreIdx].Staging.FreeBufferPageDirect(pages[i].PageId);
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

            // Step 1: Left-to-right contiguous pass over L2's ordered children[].
            List<BEpsilonBucket>? newlyCreated = null;
            BEpsilonBucket? prevGroup = null;
            for (int c = 0; c < orderedChildren.Count; c++)
            {
                long cid = orderedChildren[c];
                if (_childToGroup.TryGetValue(cid, out var cur))
                {
                    if (groupSize > 1 &&
                        prevGroup != null &&
                        !ReferenceEquals(prevGroup, cur) &&
                        cur.PendingSpillCount == 0 &&
                        prevGroup.MemberChildIds.Count + cur.MemberChildIds.Count <= groupSize &&
                        prevGroup.TotalBytes + cur.TotalBytes < threshold * 2)
                    {
                        bool curHadPages = cur.Pages.Count > 0;
                        if (curHadPages)
                        {
                            prevGroup.Pages.AddRange(cur.Pages);
                            cur.Pages.Clear();
                        }
                        if (cur.MemSlices.Count > 0)
                        {
                            prevGroup.MemSlices.AddRange(cur.MemSlices);
                            cur.MemSlices.Clear();
                        }
                        prevGroup.DiskBytes += cur.DiskBytes;
                        prevGroup.MemBytes += cur.MemBytes;
                        prevGroup.DiskRows += cur.DiskRows;
                        prevGroup.MemRows += cur.MemRows;
                        prevGroup.TotalRows += cur.TotalRows;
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
                        cur.MemberChildIds.Clear();
                        _buckets.Remove(cur.BucketId);
                        cur = prevGroup;
                    }
                    else
                    {
                        cur.ParentId = parentId;
                        cur.FlushThresholdBytes = threshold;
                    }
                    prevGroup = cur;
                }
                else
                {
                    if (groupSize > 1 &&
                        prevGroup != null &&
                        prevGroup.MemberChildIds.Count < groupSize)
                    {
                        prevGroup.MemberChildIds.Add(cid);
                        prevGroup.FlushThresholdBytes = threshold;
                        _childToGroup[cid] = prevGroup;
                    }
                    else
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

        private void RemoveBucketLocked(BEpsilonBucket nb)
        {
            if (!_buckets.TryGetValue(nb.BucketId, out var existing) || !ReferenceEquals(existing, nb))
            {
                return;
            }
            _buckets.Remove(nb.BucketId);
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

        private BEpsilonWorkItem? TryStealNextBucketLocked(bool isWatermark)
        {
            if (_directQueue.Count > 0)
            {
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

            // 0. Multi-level internal cascades (HeightAboveLeaves >= 2) during watermark flush:
            //    ALWAYS cascade highest-height internal buckets first (top-down H-1 -> ... -> 1)
            //    so every buffered row reaches L1 before L1 buckets drain to leaves.
            //    During normal mode, ready L1 buckets drain first (Steps 1-3) so L1 drains are never
            //    starved and backpressure immediately frees staging space; normal-mode cascades run in Step 3b.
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
                    return StealBucketPagesLocked(cascadeCandidate);
                }
            }

            // 1. Hot-bucket preempt (normal mode): if any skewed L1 bucket exceeds 2x threshold, drain immediately.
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
                    return StealBucketPagesLocked(hotBest);
                }

                // 1b. Keep L2+ buckets from ballooning while not backpressured: cascade any internal bucket >= 2x threshold
                //     once no hot L1 bucket is waiting and total buffer has headroom.
                if (_spaceWakeTcs == null && _totalBufferedBytes < (EffectiveMaxBufferedBytes * 80) / 100)
                {
                    BEpsilonBucket? hotInternal = null;
                    int bestHeight = 1;
                    long bestBytes = -1;
                    foreach (var nb in _buckets.Values)
                    {
                        if (nb.HeightAboveLeaves < 2 || nb.Pages.Count == 0)
                        {
                            continue;
                        }
                        long thresh = nb.FlushThresholdBytes > 0 ? nb.FlushThresholdBytes : _internalFlushBytes;
                        if (nb.DiskBytes >= thresh * 2 &&
                            (nb.HeightAboveLeaves > bestHeight || (nb.HeightAboveLeaves == bestHeight && nb.DiskBytes > bestBytes)))
                        {
                            bestHeight = nb.HeightAboveLeaves;
                            bestBytes = nb.DiskBytes;
                            hotInternal = nb;
                        }
                    }
                    if (hotInternal != null)
                    {
                        return StealBucketPagesLocked(hotInternal);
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
                    _elevatorCursor = (idx + 1) % count;
                    return StealBucketPagesLocked(nb);
                }
            }

            // 3b. Normal-mode internal cascade: once no ready L1 bucket needs draining, cascade any height >= 2
            //     bucket that has reached its FlushThresholdBytes so L1 buckets stay fed.
            if (!isWatermark)
            {
                BEpsilonBucket? readyInternal = null;
                int bestHeight = 1;
                long bestBytes = -1;
                foreach (var nb in _buckets.Values)
                {
                    if (nb.HeightAboveLeaves < 2 || nb.Pages.Count == 0)
                    {
                        continue;
                    }
                    long thresh = nb.FlushThresholdBytes > 0 ? nb.FlushThresholdBytes : _internalFlushBytes;
                    if (nb.DiskBytes < thresh)
                    {
                        continue;
                    }
                    if (nb.HeightAboveLeaves > bestHeight || (nb.HeightAboveLeaves == bestHeight && nb.DiskBytes > bestBytes))
                    {
                        bestHeight = nb.HeightAboveLeaves;
                        bestBytes = nb.DiskBytes;
                        readyInternal = nb;
                    }
                }
                if (readyInternal != null)
                {
                    return StealBucketPagesLocked(readyInternal);
                }
            }

            // 4. Deadlock-proof backpressure safety valve: if Stage 1 is waiting on maxTotalBuf
            //    (or reservoir >= 85% of cap), never stall waiting for a higher floor.
            if (!isWatermark && (_spaceWakeTcs != null || _totalBufferedBytes >= (EffectiveMaxBufferedBytes * 85) / 100))
            {
                BEpsilonBucket? heaviest = null;
                long maxDisk = 0;
                foreach (var nb in _buckets.Values)
                {
                    if (nb.HeightAboveLeaves == 1 && nb.Pages.Count > 0 && nb.DiskBytes > maxDisk)
                    {
                        maxDisk = nb.DiskBytes;
                        heaviest = nb;
                    }
                }
                // Only drain an L1 bucket under backpressure if it has meaningful data (>= l1Flush / 2)
                // or there are no height >= 2 buckets to cascade; never thrash tiny 400 KB L1 buckets into cold leaves.
                BEpsilonBucket? heaviestInternal = null;
                int bestIntHeight = 1;
                long maxIntDisk = 0;
                foreach (var nb in _buckets.Values)
                {
                    if (nb.HeightAboveLeaves >= 2 && nb.Pages.Count > 0 &&
                        (nb.HeightAboveLeaves > bestIntHeight || (nb.HeightAboveLeaves == bestIntHeight && nb.DiskBytes > maxIntDisk)))
                    {
                        bestIntHeight = nb.HeightAboveLeaves;
                        maxIntDisk = nb.DiskBytes;
                        heaviestInternal = nb;
                    }
                }
                if (maxDisk >= _l1FlushBytes / 2 || heaviestInternal == null)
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
                                _elevatorCursor = (idx + 1) % count;
                                return StealBucketPagesLocked(nb);
                            }
                        }
                    }
                    if (heaviest != null)
                    {
                        return StealBucketPagesLocked(heaviest);
                    }
                }
                if (heaviestInternal != null)
                {
                    return StealBucketPagesLocked(heaviestInternal);
                }
            }

            // 5. Watermark fallback: catch any bucket not present in _orderedGroupIds.
            if (isWatermark)
            {
                foreach (var kv in _buckets)
                {
                    if (kv.Value.Pages.Count > 0)
                    {
                        return StealBucketPagesLocked(kv.Value);
                    }
                }
            }

            return null;
        }

        private BEpsilonWorkItem StealBucketPagesLocked(BEpsilonBucket nb)
        {
            var stolen = nb.Pages;
            nb.Pages = new List<BEpsilonBufferPageRef>();
            long stolenBytes = nb.DiskBytes;
            long stolenRows = nb.DiskRows;
            int heightAboveLeaves = nb.HeightAboveLeaves;
            long bucketId = nb.BucketId;
            var minKey = nb.MinKey;
            var maxKey = nb.MaxKey;
            bool unbounded = nb.HasUnboundedKeys;
            nb.DiskBytes = 0;
            nb.DiskRows = 0;
            nb.TotalRows = nb.MemRows;
            nb.ClearKeyRange();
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
                ? new BEpsilonBoundedWorkItem(stolen, stolenRows, stolenBytes, minKey, maxKey, unbounded, heightAboveLeaves)
                : heightAboveLeaves >= 2
                    ? new BEpsilonInternalWorkItem(stolen, stolenRows, stolenBytes, heightAboveLeaves)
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
