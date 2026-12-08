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
using FlowtideDotNet.Storage.DataStructures;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Diagnostic counters for B-epsilon Tier-3 staging.
    /// </summary>
    internal static class BEpsilonStats
    {
        public static long RootFlushes;
        public static long DirectLeafFlushes;
        public static long L1NodeFlushes;
        public static long BufferPagesWritten;
        public static long BufferPagesRead;
        public static long PeakBufferedBytes;
        public static long RouteTicks;
        public static long BufferWriteTicks;
        public static long BufferReadTicks;
        public static long SortTicks;
        public static long EmitTicks;

        public static void Reset()
        {
            RootFlushes = 0;
            DirectLeafFlushes = 0;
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

        public BEpsilonBufferPageRef(long pageId, byte storeIdx)
        {
            PageId = pageId;
            StoreIdx = storeIdx;
        }
    }

    internal sealed class BEpsilonWorkItem
    {
        public readonly List<BEpsilonBufferPageRef> Pages;
        public readonly long RowCount;
        public readonly long ByteSize;

        public BEpsilonWorkItem(List<BEpsilonBufferPageRef> pages, long rowCount, long byteSize = 0)
        {
            Pages = pages;
            RowCount = rowCount;
            ByteSize = byteSize;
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

    internal sealed class BEpsilonBucket
    {
        public long BucketId;
        public long ParentId;
        public int HeightAboveLeaves;
        public long FlushThresholdBytes;
        public readonly List<long> MemberChildIds = new();
        public List<BEpsilonBufferPageRef> Pages = new();
        public readonly List<BEpsilonMemSlice> MemSlices = new();
        public long DiskBytes;
        public long MemBytes;
        public long TotalBytes => DiskBytes + MemBytes;
        public long DiskRows;
        public long MemRows;
        public long TotalRows;
        public int PendingSpillCount;
    }

    internal readonly struct BEpsilonSpillWorkItem
    {
        public readonly BEpsilonBucket Target;
        public readonly List<BEpsilonMemSlice> Slices;
        public readonly long MemBytes;
        public readonly long MemRows;

        public BEpsilonSpillWorkItem(BEpsilonBucket target, List<BEpsilonMemSlice> slices, long memBytes, long memRows)
        {
            Target = target;
            Slices = slices;
            MemBytes = memBytes;
            MemRows = memRows;
        }
    }

    internal readonly struct BEpsilonChunkResult
    {
        public readonly EventBatchWeighted? Chunk;
        public readonly long CanceledRows;
        public readonly bool LastGroupContinues;
        public readonly long ReleaseBytes;

        public BEpsilonChunkResult(EventBatchWeighted? chunk, long canceledRows, bool lastGroupContinues, long releaseBytes = 0)
        {
            Chunk = chunk;
            CanceledRows = canceledRows;
            LastGroupContinues = lastGroupContinues;
            ReleaseBytes = releaseBytes;
        }
    }
}
