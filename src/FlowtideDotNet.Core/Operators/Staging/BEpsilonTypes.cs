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
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Storage.DataStructures;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Extracts owned key bounds from sorted pages and tests sorted probe rows against [MinKey, MaxKey] without per-row allocations.
    /// </summary>
    internal static class BEpsilonKeyBounds
    {
        public static bool IsComparableScalarType(ArrowTypeId type)
        {
            switch (type)
            {
                case ArrowTypeId.Null:
                case ArrowTypeId.Int64:
                case ArrowTypeId.Double:
                case ArrowTypeId.Boolean:
                case ArrowTypeId.Decimal128:
                case ArrowTypeId.Timestamp:
                case ArrowTypeId.String:
                case ArrowTypeId.Binary:
                    return true;
                default:
                    return false;
            }
        }
        public static IDataValue[]? ExtractOwnedKey(EventBatchData data, int row, int[] keyCols, DataValueContainer scratch)
        {
            if (keyCols.Length <= 0)
            {
                return null;
            }
            var result = new IDataValue[keyCols.Length];
            for (int c = 0; c < keyCols.Length; c++)
            {
                int colIdx = keyCols[c];
                if ((uint)colIdx >= (uint)data.Columns.Count)
                {
                    return null;
                }
                data.Columns[colIdx].GetValueAt(row, scratch, default);
                if (!TryCopyOwned(scratch, out var owned))
                {
                    return null;
                }
                result[c] = owned;
            }
            return result;
        }

        public static bool TryCopyOwned(DataValueContainer v, out IDataValue owned)
        {
            switch (v.Type)
            {
                case ArrowTypeId.Null:
                    owned = NullValue.Instance;
                    return true;
                case ArrowTypeId.Int64:
                    owned = new Int64Value(v.AsLong);
                    return true;
                case ArrowTypeId.Double:
                    owned = new DoubleValue(v.AsDouble);
                    return true;
                case ArrowTypeId.Boolean:
                    owned = new BoolValue(v.AsBool);
                    return true;
                case ArrowTypeId.Decimal128:
                    owned = new DecimalValue(v.AsDecimal);
                    return true;
                case ArrowTypeId.Timestamp:
                    owned = v.AsTimestamp;
                    return true;
                case ArrowTypeId.String:
                    owned = new StringValue(v.AsString.Span.ToArray());
                    return true;
                case ArrowTypeId.Binary:
                    owned = new BinaryValue(v.AsBinary.ToArray());
                    return true;
                default:
                    owned = NullValue.Instance;
                    return false;
            }
        }

        public static int CompareKeys(IDataValue[] a, IDataValue[] b)
        {
            int len = Math.Min(a.Length, b.Length);
            for (int i = 0; i < len; i++)
            {
                int cmp = DataValueComparer.CompareTo(a[i], b[i]);
                if (cmp != 0)
                {
                    return cmp;
                }
            }
            return a.Length.CompareTo(b.Length);
        }

        /// <summary>
        /// Compares only the shared prefix so a shorter probe key (e.g. [k1]) matches any longer bucket bound ([k1, k2]).
        /// </summary>
        public static int CompareKeyPrefix(IDataValue[] a, IDataValue[] b)
        {
            int len = Math.Min(a.Length, b.Length);
            for (int i = 0; i < len; i++)
            {
                int cmp = DataValueComparer.CompareTo(a[i], b[i]);
                if (cmp != 0)
                {
                    return cmp;
                }
            }
            return 0;
        }

        public static int CompareBatchRowToKeyPrefix(EventBatchData batch, int row, int[] keyCols, IDataValue[] boundKey, DataValueContainer scratch)
        {
            int len = Math.Min(keyCols.Length, boundKey.Length);
            for (int i = 0; i < len; i++)
            {
                batch.Columns[keyCols[i]].GetValueAt(row, scratch, default);
                int cmp = DataValueComparer.CompareTo(scratch, boundKey[i]);
                if (cmp != 0)
                {
                    return cmp;
                }
            }
            return 0;
        }

        public static bool AnySortedProbeRowOverlaps(
            EventBatchData probeBatch,
            int[] probeKeyCols,
            ReadOnlySpan<int> sortedDistinctRows,
            IDataValue[] minKey,
            IDataValue[] maxKey,
            DataValueContainer scratch)
        {
            int lo = 0;
            int hi = sortedDistinctRows.Length - 1;
            int firstGe = sortedDistinctRows.Length;
            while (lo <= hi)
            {
                int mid = lo + ((hi - lo) >> 1);
                if (CompareBatchRowToKeyPrefix(probeBatch, sortedDistinctRows[mid], probeKeyCols, minKey, scratch) >= 0)
                {
                    firstGe = mid;
                    hi = mid - 1;
                }
                else
                {
                    lo = mid + 1;
                }
            }
            return firstGe < sortedDistinctRows.Length
                && CompareBatchRowToKeyPrefix(probeBatch, sortedDistinctRows[firstGe], probeKeyCols, maxKey, scratch) <= 0;
        }
    }

    /// <summary>
    /// Diagnostic counters for B-epsilon Tier-3 staging.
    /// </summary>
    internal static class BEpsilonStats
    {
        public static bool Enabled;

        public static long RootFlushes;
        public static long DirectLeafFlushes;
        public static long InternalCascades;
        public static long Pass1Compactions;
        public static long L1NodeFlushes;
        public static long BufferPagesWritten;
        public static long BufferPagesRead;
        public static long PeakBufferedBytes;
        public static long RouteTicks;
        public static long BufferWriteTicks;
        public static long BufferReadTicks;
        public static long SortTicks;
        public static long EmitTicks;
        public static long UpperLockRoutes;
        public static long UpperLockReadWaitTicks;
        public static long UpperLockWriteAcquisitions;
        public static long UpperLockWriteWaitTicks;
        public static long RootFlushL1Waits;
        public static long RootFlushL1WaitTicks;

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public static void Increment(ref long counter)
        {
            if (Enabled)
            {
                Interlocked.Increment(ref counter);
            }
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public static void Add(ref long counter, long value)
        {
            if (Enabled)
            {
                Interlocked.Add(ref counter, value);
            }
        }

        [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
        public static void UpdatePeakBufferedBytes(long bufferedBytes)
        {
            if (Enabled && bufferedBytes > PeakBufferedBytes)
            {
                PeakBufferedBytes = bufferedBytes;
            }
        }

        public static void Reset()
        {
            RootFlushL1WaitTicks = 0;
            UpperLockRoutes = 0;
            UpperLockReadWaitTicks = 0;
            UpperLockWriteAcquisitions = 0;
            UpperLockWriteWaitTicks = 0;
            RootFlushL1Waits = 0;
            RootFlushes = 0;
            DirectLeafFlushes = 0;
            InternalCascades = 0;
            Pass1Compactions = 0;
            L1NodeFlushes = 0;
            BufferPagesWritten = 0;
            BufferPagesRead = 0;
            PeakBufferedBytes = 0;
            RouteTicks = 0;
            BufferWriteTicks = 0;
            BufferReadTicks = 0;
            SortTicks = 0;
            EmitTicks = 0;
        }
    }

    internal readonly struct BEpsilonBufferPageRef
    {
        public readonly long PageId;
        public readonly byte StoreIdx;
        public readonly bool ContinuesPreviousRun;
        public readonly long ByteSize;
        public readonly int RowCount;

        public BEpsilonBufferPageRef(
            long pageId,
            byte storeIdx,
            long byteSize = 0,
            int rowCount = 0,
            bool continuesPreviousRun = false)
        {
            PageId = pageId;
            StoreIdx = storeIdx;
            ContinuesPreviousRun = continuesPreviousRun;
            ByteSize = byteSize;
            RowCount = rowCount;
        }

        public BEpsilonBufferPageRef WithContinuesPreviousRun(bool continuesPreviousRun)
            => ContinuesPreviousRun == continuesPreviousRun
                ? this
                : new BEpsilonBufferPageRef(PageId, StoreIdx, ByteSize, RowCount, continuesPreviousRun);
    }

    internal readonly struct BEpsilonTelemetrySnapshot
    {
        public readonly long BufferedBytes;
        public readonly long InFlightBytes;
        public readonly long CapBytes;
        public readonly int LiveL1Buckets;
        public readonly long L1Bytes;
        public readonly long MaxL1Bytes;
        public readonly int LiveL2Buckets;
        public readonly long L2Bytes;
        public readonly long MaxL2Bytes;
        public readonly int LiveL3Buckets;
        public readonly long L3Bytes;
        public readonly long MaxL3Bytes;

        public BEpsilonTelemetrySnapshot(
            long bufferedBytes,
            long inFlightBytes,
            long capBytes,
            int liveL1Buckets,
            long l1Bytes,
            long maxL1Bytes,
            int liveL2Buckets,
            long l2Bytes,
            long maxL2Bytes,
            int liveL3Buckets,
            long l3Bytes,
            long maxL3Bytes)
        {
            BufferedBytes = bufferedBytes;
            InFlightBytes = inFlightBytes;
            CapBytes = capBytes;
            LiveL1Buckets = liveL1Buckets;
            L1Bytes = l1Bytes;
            MaxL1Bytes = maxL1Bytes;
            LiveL2Buckets = liveL2Buckets;
            L2Bytes = l2Bytes;
            MaxL2Bytes = maxL2Bytes;
            LiveL3Buckets = liveL3Buckets;
            L3Bytes = l3Bytes;
            MaxL3Bytes = maxL3Bytes;
        }
    }

    internal class BEpsilonWorkItem
    {
        public readonly List<BEpsilonBufferPageRef> Pages;
        public readonly long RowCount;
        public readonly long ByteSize;

        public virtual int HeightAboveLeaves => 1;

        public virtual long SourceLastTouchedTicks => 0;

        public virtual long SourceBucketTotalBytes => ByteSize;

        public BEpsilonWorkItem(
            List<BEpsilonBufferPageRef> pages,
            long rowCount,
            long byteSize = 0)
        {
            Pages = pages;
            RowCount = rowCount;
            ByteSize = byteSize;
        }
    }

    internal sealed class BEpsilonInternalWorkItem : BEpsilonWorkItem
    {
        private readonly int _heightAboveLeaves;
        private readonly long _sourceLastTouchedTicks;
        private readonly long _sourceBucketTotalBytes;

        public override int HeightAboveLeaves => _heightAboveLeaves;

        public override long SourceLastTouchedTicks => _sourceLastTouchedTicks;

        public override long SourceBucketTotalBytes => _sourceBucketTotalBytes;

        public BEpsilonInternalWorkItem(
            List<BEpsilonBufferPageRef> pages,
            long rowCount,
            long byteSize,
            int heightAboveLeaves,
            long sourceLastTouchedTicks = 0,
            long sourceBucketTotalBytes = 0)
            : base(pages, rowCount, byteSize)
        {
            _heightAboveLeaves = heightAboveLeaves;
            _sourceLastTouchedTicks = sourceLastTouchedTicks;
            _sourceBucketTotalBytes = sourceBucketTotalBytes > 0 ? sourceBucketTotalBytes : byteSize;
        }
    }

    internal sealed class BEpsilonBoundedWorkItem : BEpsilonWorkItem
    {
        public readonly IDataValue[]? MinKey;
        public readonly IDataValue[]? MaxKey;
        public readonly bool HasUnboundedKeys;
        private readonly int _heightAboveLeaves;
        private readonly long _sourceLastTouchedTicks;
        private readonly long _sourceBucketTotalBytes;

        public override int HeightAboveLeaves => _heightAboveLeaves;

        public override long SourceLastTouchedTicks => _sourceLastTouchedTicks;

        public override long SourceBucketTotalBytes => _sourceBucketTotalBytes;

        public BEpsilonBoundedWorkItem(
            List<BEpsilonBufferPageRef> pages,
            long rowCount,
            long byteSize,
            IDataValue[]? minKey,
            IDataValue[]? maxKey,
            bool hasUnboundedKeys,
            int heightAboveLeaves = 1,
            long sourceLastTouchedTicks = 0,
            long sourceBucketTotalBytes = 0)
            : base(pages, rowCount, byteSize)
        {
            MinKey = minKey;
            MaxKey = maxKey;
            HasUnboundedKeys = hasUnboundedKeys;
            _heightAboveLeaves = heightAboveLeaves;
            _sourceLastTouchedTicks = sourceLastTouchedTicks;
            _sourceBucketTotalBytes = sourceBucketTotalBytes > 0 ? sourceBucketTotalBytes : byteSize;
        }
    }

    /// <summary>
    /// Zero-copy incoming batch wrapper holding a rented <see cref="EventBatchWeighted"/> and its
    /// L1-cache sorted/folded row permutation.
    /// </summary>
    internal sealed class BEpsilonIncomingBatch : IDisposable
    {
        public readonly EventBatchWeighted Batch;
        public readonly EventBatchData RoutingBatch;
        public readonly PrimitiveList<int> FoldedIdx;
        public readonly PrimitiveList<int> FoldedW;
        public readonly int OutCount;
        public readonly long EstimatedBytes;
        public readonly long AvgRowBytes;
        internal BEpsilonPageMerger.BatchRowSizer? CachedRowSizer;
        private bool _disposed;

        public BEpsilonIncomingBatch(
            EventBatchWeighted batch,
            EventBatchData routingBatch,
            PrimitiveList<int> foldedIdx,
            PrimitiveList<int> foldedW,
            int outCount,
            long estimatedBytes)
        {
            Batch = batch;
            RoutingBatch = routingBatch;
            FoldedIdx = foldedIdx;
            FoldedW = foldedW;
            OutCount = outCount;
            EstimatedBytes = estimatedBytes;
            AvgRowBytes = Math.Max(16, estimatedBytes / Math.Max(1, outCount));
        }

        public void Dispose()
        {
            if (!_disposed)
            {
                _disposed = true;
                CachedRowSizer = null;
                FoldedIdx.Dispose();
                FoldedW.Dispose();
                Batch.Return();
            }
        }
    }

    internal readonly struct BEpsilonMemSlice
    {
        public readonly BEpsilonIncomingBatch Entry;
        public readonly int Offset;
        public readonly int Length;

        public BEpsilonMemSlice(BEpsilonIncomingBatch entry, int offset, int length)
        {
            Entry = entry;
            Offset = offset;
            Length = length;
        }
    }

    internal readonly struct BEpsilonMemberMeta
    {
        public readonly long ParentId;
        public readonly long LeftAnchorId;
        public readonly long RightAnchorId;

        public BEpsilonMemberMeta(long parentId, long leftAnchorId, long rightAnchorId)
        {
            ParentId = parentId;
            LeftAnchorId = leftAnchorId;
            RightAnchorId = rightAnchorId;
        }
    }

    internal sealed class BEpsilonBucket
    {
        public long BucketId;
        public long ParentId;
        public long RightSentinelChildId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long RightSentinelBoundaryNodeId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long ParentContainerId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long ParentContainerRightBoundary = BEpsilonSiblingBuckets.RightSentinelNone;
        public long[]? ParentContainerChildrenSnapshot;
        public long LeftmostMemberChildId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long LeftmostParentId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long LeftmostParentContainerId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long RightmostMemberChildId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long RightmostParentId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long RightmostParentContainerId = BEpsilonSiblingBuckets.RightSentinelNone;
        public List<long>? TailParentIds;
        public long LastRecordedParentId = BEpsilonSiblingBuckets.RightSentinelNone;
        public long LastRecordedLeftEdge = BEpsilonSiblingBuckets.RightSentinelNone;
        public long LastRecordedRightEdge = BEpsilonSiblingBuckets.RightSentinelNone;
        public bool RightSentinelIsCrossParent;
        public bool RightSentinelAtParentTail;
        public int HeightAboveLeaves;
        public long FlushThresholdBytes;
        public readonly List<long> MemberChildIds = new();
        public readonly List<BEpsilonMemberMeta> MemberMetas = new();
        public List<BEpsilonBufferPageRef> Pages = new();
        public readonly List<BEpsilonMemSlice> MemSlices = new();
        public long DiskBytes;
        public long MemBytes;
        public long TotalBytes => DiskBytes + MemBytes;
        public long DiskRows;
        public long MemRows;
        public long TotalRows;
        public int PendingSpillCount;
        public int PendingCascadeSpillCount;
        public bool CountedAsLiveInternal;
        public bool CountedAsPersistedInternal;
        public bool CountedAsActiveL1;
        public long CountedL1DiskBytes;
        public long CurrArrivalEpoch = -1;
        public long CurrEpochL1Bytes;
        public long PrevArrivalEpoch = -1;
        public long PrevEpochL1Bytes;
        public long CountedCurrEpoch = -1;
        public long CountedCurrL1Bytes;
        public long CountedPrevEpoch = -1;
        public long CountedPrevL1Bytes;
        public long LastTouchedTicks;
        public long BytesSinceTouch;
        public IDataValue[]? MinKey;
        public IDataValue[]? MaxKey;
        public bool HasUnboundedKeys;

        public void MergeKeyRange(IDataValue[]? minKey, IDataValue[]? maxKey, bool unbounded)
        {
            if (unbounded || minKey == null || maxKey == null)
            {
                HasUnboundedKeys = true;
                return;
            }
            if (MinKey == null || BEpsilonKeyBounds.CompareKeys(minKey, MinKey) < 0)
            {
                MinKey = minKey;
            }
            if (MaxKey == null || BEpsilonKeyBounds.CompareKeys(maxKey, MaxKey) > 0)
            {
                MaxKey = maxKey;
            }
        }

        public void ClearKeyRange()
        {
            MinKey = null;
            MaxKey = null;
            HasUnboundedKeys = false;
        }
    }

    internal readonly struct BEpsilonSpillWorkItem
    {
        public readonly BEpsilonBucket Target;
        public readonly List<BEpsilonMemSlice> Slices;
        public readonly long MemBytes;
        public readonly long MemRows;
        public readonly bool FromCascade;
        public readonly long SourceLastTouchedTicks;

        public BEpsilonSpillWorkItem(
            BEpsilonBucket target,
            List<BEpsilonMemSlice> slices,
            long memBytes,
            long memRows,
            bool fromCascade = false,
            long sourceLastTouchedTicks = 0)
        {
            Target = target;
            Slices = slices;
            MemBytes = memBytes;
            MemRows = memRows;
            FromCascade = fromCascade;
            SourceLastTouchedTicks = sourceLastTouchedTicks;
        }
    }

    internal readonly struct BEpsilonChunkResult
    {
        public readonly EventBatchWeighted? Chunk;
        public readonly long CanceledRows;
        public readonly long ReleaseBytes;
        public readonly bool LastGroupContinues;

        public BEpsilonChunkResult(EventBatchWeighted? chunk, long canceledRows, bool lastGroupContinues, long releaseBytes = 0)
        {
            Chunk = chunk;
            CanceledRows = canceledRows;
            LastGroupContinues = lastGroupContinues;
            ReleaseBytes = releaseBytes;
        }
    }
}
