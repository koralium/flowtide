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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Buffers;

namespace FlowtideDotNet.Storage.Tests
{
    public sealed class PrimitiveListValueContainerTests
    {
        private sealed class TrackingAllocator : IMemoryAllocator
        {
            private long _allocated;
            private long _freed;

            public long OutstandingBytes => Interlocked.Read(ref _allocated) - Interlocked.Read(ref _freed);

            public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref _allocated, size);
            public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref _freed, size);
        }

        [Fact]
        public void DeleteBatch_DeleteAllOver256Elements_FreesBufferCleanlyAndSupportsSubsequentInsert()
        {
            var alloc = new TrackingAllocator();
            using (var container = new PrimitiveListValueContainer<int>(alloc))
            {
                const int count = 300;
                for (int i = 0; i < count; i++)
                {
                    container.Insert(i, i + 1);
                }
                Assert.True(alloc.OutstandingBytes > 0);

                var allPositions = Enumerable.Range(0, count).ToArray();
                container.DeleteBatch(allPositions);
                Assert.Equal(0, container.Count);
                Assert.Equal(0, container.Data.Memory.Length);
                Assert.Equal(0L, alloc.OutstandingBytes);

                // Subsequent inserts re-allocate backing memory
                container.Insert(0, 42);
                container.Insert(1, -7);
                Assert.Equal(2, container.Count);
                Assert.Equal(42, container.Get(0));
                Assert.Equal(-7, container.Get(1));
                Assert.Equal(8, container.GetByteSize());
                Assert.Equal(4, container.GetByteSize(1, 1));
            }
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void DeleteBatch_ShrinkOver256ToNonZero_ReallocatesAndPreservesSurvivors()
        {
            var alloc = new TrackingAllocator();
            using (var container = new PrimitiveListValueContainer<int>(alloc))
            {
                const int count = 300;
                for (int i = 0; i < count; i++)
                {
                    container.Insert(i, i * 10);
                }
                long bytesBefore = alloc.OutstandingBytes;
                Assert.True(bytesBefore > 256 * sizeof(int));

                // Delete 290 of 300 elements, keeping every 30th element
                var deletePositions = Enumerable.Range(0, count).Where(i => i % 30 != 0).ToArray();
                container.DeleteBatch(deletePositions);

                Assert.Equal(10, container.Count);
                Assert.True(alloc.OutstandingBytes > 0 && alloc.OutstandingBytes < bytesBefore);
                for (int i = 0; i < 10; i++)
                {
                    Assert.Equal(i * 30 * 10, container.Get(i));
                }

                container.Insert(10, 9999);
                Assert.Equal(11, container.Count);
                Assert.Equal(9999, container.Get(10));
            }
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void RemoveAt_ShrinkOver256ToZero_FreesBufferCleanly()
        {
            var alloc = new TrackingAllocator();
            using (var container = new PrimitiveListValueContainer<int>(alloc))
            {
                for (int i = 0; i < 300; i++)
                {
                    container.Insert(i, i);
                }
                // Clear keeps backing capacity > 256 so RemoveAt(0) shrinks directly to 0
                container.Data.Clear();
                Assert.True(container.Data.Memory.Length > 256 * sizeof(int));
                container.Insert(0, 77);
                container.RemoveAt(0);

                Assert.Equal(0, container.Count);
                Assert.Equal(0, container.Data.Memory.Length);
                Assert.Equal(0L, alloc.OutstandingBytes);
            }
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void RemoveRange_AllOver256Elements_FreesBufferCleanlyWithZeroLeaks()
        {
            var alloc = new TrackingAllocator();
            using (var container = new PrimitiveListValueContainer<int>(alloc))
            {
                const int count = 300;
                for (int i = 0; i < count; i++)
                {
                    container.Insert(i, i);
                }
                Assert.True(alloc.OutstandingBytes > 0);
                container.RemoveRange(0, count);
                Assert.Equal(0, container.Count);
                Assert.Equal(0, container.Data.Memory.Length);
                Assert.Equal(0L, alloc.OutstandingBytes);
            }
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void AddRangeFrom_ZeroSliceFullSelfCopyAndFallback_CopiesCorrectlyAndZeroLeaks()
        {
            var alloc = new TrackingAllocator();
            using (var source = new PrimitiveListValueContainer<int>(alloc))
            using (var dest = new PrimitiveListValueContainer<int>(alloc))
            {
                for (int i = 0; i < 20; i++)
                {
                    source.Insert(i, i * 3 - 10);
                }

                // Empty tail range no-op
                dest.AddRangeFrom(source, source.Count, 0);
                Assert.Equal(0, dest.Count);

                // Bulk native copy slice
                dest.AddRangeFrom(source, 5, 10);
                Assert.Equal(10, dest.Count);
                for (int i = 0; i < 10; i++)
                {
                    Assert.Equal((5 + i) * 3 - 10, dest.Get(i));
                }

                // Fallback copy from non-PrimitiveList container
                var listSource = new ListValueContainer<int>();
                listSource.Insert(0, 100);
                listSource.Insert(1, -200);
                listSource.Insert(2, 300);
                dest.AddRangeFrom(listSource, 1, 2);

                Assert.Equal(12, dest.Count);
                Assert.Equal(-200, dest.Get(10));
                Assert.Equal(300, dest.Get(11));

                // Self-copy across capacity growth
                for (int round = 0; round < 3; round++)
                {
                    int before = dest.Count;
                    dest.AddRangeFrom(dest, 0, before);
                    Assert.Equal(before * 2, dest.Count);
                    for (int i = 0; i < before; i++)
                    {
                        Assert.Equal(dest.Get(i), dest.Get(before + i));
                    }
                }
            }
            Assert.Equal(0L, alloc.OutstandingBytes);
        }

        [Fact]
        public void AddRangeFrom_And_DeleteBatch_ZeroManagedAllocations()
        {
            var alloc = new TrackingAllocator();
            const int count = 512;
            // Delete 100 of 512 so capacity stays stable (412 * 2.5 >= 1024) without realloc churn
            var deletePositions = Enumerable.Range(0, 100).Select(i => i * 5).ToArray();

            using var source = new PrimitiveListValueContainer<int>(alloc);
            using var dest = new PrimitiveListValueContainer<int>(alloc);
            for (int i = 0; i < count; i++)
            {
                source.Insert(i, i);
            }

            // Warm both paths and pre-size native storage
            dest.AddRangeFrom(source, 0, count);
            dest.DeleteBatch(deletePositions);
            dest.Data.Clear();

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int iter = 0; iter < 16; iter++)
            {
                dest.AddRangeFrom(source, 0, count);
                dest.DeleteBatch(deletePositions);
                dest.Data.Clear();
            }
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.Equal(0L, allocated);
            source.Dispose();
            dest.Dispose();
            Assert.Equal(0L, alloc.OutstandingBytes);
        }
    }
}
