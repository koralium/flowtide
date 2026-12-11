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

using FlowtideDotNet.Core.Operators;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonPartialStealAccountingReviewATests
    {
        [Fact]
        public void PartialStealOfLargerPrefixThenRecascadeDoesNotInventBufferedBytes()
        {
            var buckets = CreateBuckets();
            var parent = CreateInternalBucket();
            var actualPageBytes = new Dictionary<long, long>();
            for (int i = 0; i < 20; i++)
            {
                long pageBytes = i < 5 ? 4000 : 1000;
                long pageId = i + 1;
                actualPageBytes.Add(pageId, pageBytes);
                CommitOnePage(buckets, parent, pageId, pageBytes);
            }
            Assert.Equal(35000L, buckets.TotalBufferedBytes);

            var item = buckets.TryTakeNextBucketImmediate();
            Assert.NotNull(item);
            Assert.InRange(item!.Pages.Count, 1, 19);
            long actualStolenBytes = SumActualPageBytes(item, actualPageBytes);
            Assert.Equal(actualStolenBytes, item.ByteSize);

            CommitOnePage(buckets, CreateChildBucket(), 100, actualStolenBytes);
            buckets.ReleaseInFlightBytes(item.ByteSize, item);

            Assert.Equal(0L, buckets.InFlightBytes);
            Assert.Equal(35000L, buckets.TotalBufferedBytes);
            Assert.False(buckets.IsBackpressured(liveRawBytes: 0));
        }

        [Fact]
        public void PartialStealOfSmallerPrefixThenRecascadeDoesNotHideBufferedBytes()
        {
            var buckets = CreateBuckets();
            var parent = CreateInternalBucket();
            var actualPageBytes = new Dictionary<long, long>();
            for (int i = 0; i < 20; i++)
            {
                long pageBytes = i < 15 ? 1000 : 4000;
                long pageId = i + 1;
                actualPageBytes.Add(pageId, pageBytes);
                CommitOnePage(buckets, parent, pageId, pageBytes);
            }
            Assert.Equal(35000L, buckets.TotalBufferedBytes);

            var item = buckets.TryTakeNextBucketImmediate();
            Assert.NotNull(item);
            Assert.InRange(item!.Pages.Count, 1, 19);
            long actualStolenBytes = SumActualPageBytes(item, actualPageBytes);
            Assert.Equal(actualStolenBytes, item.ByteSize);

            CommitOnePage(buckets, CreateChildBucket(), 100, actualStolenBytes);
            buckets.ReleaseInFlightBytes(item.ByteSize, item);

            Assert.Equal(0L, buckets.InFlightBytes);
            Assert.Equal(35000L, buckets.TotalBufferedBytes);
            Assert.True(buckets.IsBackpressured(liveRawBytes: 6000));
        }

        private static BEpsilonSiblingBuckets CreateBuckets() => new(
            l1FlushBytes: 1000,
            globalMaxBufferedBytes: 40000,
            bufferPageTargetBytes: 4096,
            maxGroupFlushBytes: 3000,
            internalFlushBytes: 4000);

        private static BEpsilonBucket CreateInternalBucket() => new()
        {
            BucketId = 200,
            ParentId = 300,
            HeightAboveLeaves = 2,
            FlushThresholdBytes = 4000
        };

        private static BEpsilonBucket CreateChildBucket() => new()
        {
            BucketId = 100,
            ParentId = 200,
            HeightAboveLeaves = 1,
            FlushThresholdBytes = 1000
        };

        private static long SumActualPageBytes(BEpsilonWorkItem item, Dictionary<long, long> actualPageBytes)
        {
            long bytes = 0;
            foreach (var page in item.Pages)
            {
                bytes += actualPageBytes[page.PageId];
            }
            return bytes;
        }

        private static void CommitOnePage(BEpsilonSiblingBuckets buckets, BEpsilonBucket target, long pageId, long actualBytes)
        {
            var work = new BEpsilonSpillWorkItem(target, new List<BEpsilonMemSlice>(), memBytes: 0, memRows: 1);
            buckets.CommitSpilledPages(
                new List<BEpsilonSpillWorkItem> { work },
                new[] { new List<BEpsilonBufferPageRef> { new(pageId, 0) } },
                new long[] { 0 },
                new long[] { actualBytes },
                isFinalWatermarkFlush: false);
        }
    }
}
