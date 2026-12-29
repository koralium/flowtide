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
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public class BEpsilonMultiLevelBucketRaceTests
    {
        private static BEpsilonIncomingBatch CreateEntry(IMemoryAllocator alloc, int rows)
        {
            var c0 = Column.Create(alloc);
            var weights = new PrimitiveList<int>(alloc);
            var iters = new PrimitiveList<uint>(alloc);
            var foldedIdx = new PrimitiveList<int>(alloc);
            var foldedW = new PrimitiveList<int>(alloc);
            for (int i = 0; i < rows; i++)
            {
                c0.Add(new Int64Value(i));
                weights.Add(1);
                iters.Add(0);
                foldedIdx.Add(i);
                foldedW.Add(1);
            }
            var batch = new EventBatchWeighted(weights, iters, new EventBatchData(new IColumn[] { c0 }));
            batch.Rent(1);
            return new BEpsilonIncomingBatch(batch, batch.EventBatchData, foldedIdx, foldedW, rows, rows * 32L);
        }

        // Stage 1 (foreground RoutePlanAsync) checks nb.Pages == 0, awaits routing I/O, then calls
        // DetachInternalAndRouteChildren(nb). A Stage-2 h3 -> h2 cascade can commit pages to the same
        // height-2 bucket inside that await; the detach then drops the bucket and its committed pages.
        [Fact]
        public void CascadeCommitIntoInternalBucket_DuringStage1Descent_PagesStayDrainable()
        {
            var alloc = GlobalMemoryManager.Instance;
            var entry = CreateEntry(alloc, 10);
            try
            {
                var buckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024,
                    bufferPageTargetBytes: 4096);

                const long h2NodeId = 1001;
                const long l1ChildId = 5001;
                const long cascadePageId = 77;
                const long rootFlushPageId = 88;

                // Stage 1: root flush attaches mem slices to height-2 bucket X (RoutePlanAsync descent, frontier < 32).
                var stage1Slices = new List<BEpsilonMemSlice> { new BEpsilonMemSlice(entry, 0, 5) };
                var frontier = new List<BEpsilonBucket>();
                buckets.AttachRoutedInternalSlices(
                    stage1Slices,
                    new List<(int, long, long, int, int)> { (0, h2NodeId, -1, 0, 5) },
                    parentId: -1,
                    childHeight: 2,
                    frontier,
                    new HashSet<long>());
                var nb = Assert.Single(frontier);
                Assert.Equal(0, nb.Pages.Count);

                // Stage 2: an h3 -> h2 cascade routes into the same X and commits a page while Stage 1 awaits routing I/O.
                var cascadeSlices = new List<BEpsilonMemSlice> { new BEpsilonMemSlice(entry, 5, 5) };
                var cascadeWork = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(
                    cascadeSlices,
                    new List<(int, long, long, int, int)> { (0, h2NodeId, -1, 0, 5) },
                    new List<long> { h2NodeId },
                    parentId: 2001,
                    childHeight: 2,
                    totalRoutedBytes: 5 * 32,
                    cascadeWork,
                    out _);
                Assert.Same(nb, Assert.Single(cascadeWork).Target);
                buckets.CommitSpilledPages(
                    cascadeWork,
                    new[] { new List<BEpsilonBufferPageRef> { new BEpsilonBufferPageRef(cascadePageId, 0) } },
                    new long[1],
                    new long[] { 5 * 32 },
                    isFinalWatermarkFlush: false);
                Assert.True(buckets.HasDrainableWork);

                // Stage 1 resumes: routes X's mem slices to its L1 child and detaches X.
                var orderedGroupIds = new List<long>();
                buckets.DetachInternalAndRouteChildren(
                    nb,
                    new List<(int, long, long, int, int)> { (0, l1ChildId, -1, 0, 5) },
                    new List<long> { l1ChildId },
                    h2NodeId,
                    childHeight: 1,
                    nextFrontier: null,
                    nextFrontierSet: null,
                    orderedGroupIds);
                var rootFlushWork = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(orderedGroupIds, rootFlushWork, out _);
                buckets.CommitSpilledPages(
                    rootFlushWork,
                    rootFlushWork.Select(_ => new List<BEpsilonBufferPageRef> { new BEpsilonBufferPageRef(rootFlushPageId, 1) }).ToArray(),
                    new long[rootFlushWork.Count],
                    rootFlushWork.Select(w => w.MemBytes).ToArray(),
                    isFinalWatermarkFlush: true);

                // Watermark drain: every committed page must come back out.
                var drained = new List<long>();
                for (int guard = 0; guard < 16; guard++)
                {
                    var item = buckets.TryTakeNextBucketImmediate();
                    if (item == null)
                    {
                        break;
                    }
                    drained.AddRange(item.Pages.Select(p => p.PageId));
                    buckets.ReleaseInFlightBytes(item.ByteSize, item);
                }

                Assert.Contains(rootFlushPageId, drained);
                Assert.Contains(cascadePageId, drained);
            }
            finally
            {
                entry.Dispose();
            }
        }
    }
}
