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
using System.Buffers;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Tests.Memory
{
    public class FlowtideMemorySlabTests
    {
        private sealed class SlabCountingAllocator : IMemoryAllocator
        {
            private long _allocatedBytes;
            private long _freedBytes;
            private int _allocationCount;
            private int _freeCount;

            public bool SupportsSlab => true;
            public long AllocatedBytes => Interlocked.Read(ref _allocatedBytes);
            public long FreedBytes => Interlocked.Read(ref _freedBytes);
            public int AllocationCount => Volatile.Read(ref _allocationCount);
            public int FreeCount => Volatile.Read(ref _freeCount);
            public long OutstandingBytes => AllocatedBytes - FreedBytes;

            public IMemoryOwner<byte> Allocate(int size, int alignment) => throw new NotSupportedException();
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => throw new NotSupportedException();

            public void RegisterAllocationToMetrics(int size)
            {
                Interlocked.Add(ref _allocatedBytes, size);
                Interlocked.Increment(ref _allocationCount);
            }

            public void RegisterFreeToMetrics(int size)
            {
                Interlocked.Add(ref _freedBytes, size);
                Interlocked.Increment(ref _freeCount);
            }
        }

        private sealed class DefaultNoSlabAllocator : IMemoryAllocator
        {
            public IMemoryOwner<byte> Allocate(int size, int alignment) => throw new NotSupportedException();
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => throw new NotSupportedException();
            public void RegisterAllocationToMetrics(int size) { }
            public void RegisterFreeToMetrics(int size) { }
        }

        [Fact]
        public void FlowtideMemory_StructLayoutSizes_PreserveCompactFootprint()
        {
            Assert.Equal(16, Unsafe.SizeOf<FlowtideMemory>());
            Assert.Equal(64, Unsafe.SizeOf<FlowtideSlabHeader>());
        }

        [Fact]
        public void SupportsSlab_DefaultsFalseAndEnabledOnBuiltInManagers()
        {
            IMemoryAllocator defaultAlloc = new DefaultNoSlabAllocator();
            Assert.False(defaultAlloc.SupportsSlab);
            Assert.True(((IMemoryAllocator)GlobalMemoryManager.Instance).SupportsSlab);

            using var streamMem = new StreamMemoryManager("slab_support_test");
            IMemoryAllocator opAlloc = streamMem.CreateOperatorMemoryManager("op");
            Assert.True(opAlloc.SupportsSlab);
        }

        [Fact]
        public void SlabSlices_StayAliveAfterReleaseSlab_AndFreeExactlyOnceOnLastSlice()
        {
            var tracker = new SlabCountingAllocator();
            IMemoryAllocator alloc = tracker;

            var slab = alloc.AllocateSlab(256);
            Assert.False(slab.IsNull);
            Assert.Equal(1, tracker.AllocationCount);
            Assert.Equal(0, tracker.FreeCount);

            var slice0 = slab.CreateSlice(0, 64);
            var slice1 = slab.CreateSlice(64, 128);
            var slice2 = slab.CreateSlice(192, 64);

            slice0.Span.Fill(0x11);
            slice1.Span.Fill(0x22);
            slice2.Span.Fill(0x33);

            // Releasing the builder reference clears the handle and leaves the slab alive while slices remain.
            alloc.ReleaseSlab(ref slab);
            Assert.True(slab.IsNull);
            // Second ReleaseSlab on the cleared handle is a safe no-op.
            alloc.ReleaseSlab(ref slab);
            Assert.Equal(0, tracker.FreeCount);
            Assert.Equal(0x11, slice0.Span[0]);
            Assert.Equal(0x22, slice1.Span[127]);
            Assert.Equal(0x33, slice2.Span[63]);

            // Free slices out of order; only the final slice frees the slab.
            alloc.Free(ref slice1);
            Assert.True(slice1.IsNull);
            Assert.Equal(0, tracker.FreeCount);
            // Double-free is a no-op.
            alloc.Free(ref slice1);
            Assert.Equal(0, tracker.FreeCount);

            alloc.Free(ref slice0);
            Assert.Equal(0, tracker.FreeCount);

            alloc.Free(ref slice2);
            Assert.Equal(1, tracker.FreeCount);
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void SlabSlice_ReallocShrinkStaysOnSlab_AndReallocGrowDetachesCleanly()
        {
            var tracker = new SlabCountingAllocator();
            IMemoryAllocator alloc = tracker;

            var slab = alloc.AllocateSlab(192);
            var slice0 = slab.CreateSlice(0, 64);
            var slice1 = slab.CreateSlice(64, 128);
            alloc.ReleaseSlab(ref slab);

            for (int i = 0; i < 64; i++)
            {
                slice0.Span[i] = (byte)(i + 1);
            }

            // Realloc within existing slice capacity stays on the slab with zero allocations.
            alloc.Realloc(ref slice0, 32);
            Assert.Equal(1, tracker.AllocationCount);
            Assert.Equal(64, slice0.Length);
            Assert.Equal(1, slice0.Span[0]);
            Assert.Equal(64, slice0.Span[63]);

            // Growing past slice capacity detaches to a standalone block and preserves all 64 bytes.
            alloc.Realloc(ref slice0, 512);
            Assert.Equal(2, tracker.AllocationCount);
            Assert.True(slice0.Length >= 512);
            for (int i = 0; i < 64; i++)
            {
                Assert.Equal((byte)(i + 1), slice0.Span[i]);
            }
            // Slab is still alive because slice1 holds a reference.
            Assert.Equal(0, tracker.FreeCount);

            alloc.Free(ref slice1);
            Assert.Equal(1, tracker.FreeCount);

            alloc.Free(ref slice0);
            Assert.Equal(2, tracker.FreeCount);
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void AllocateSlab_AndCreateSlice_RejectOverflowUnalignedAndOutOfBoundsArguments()
        {
            var tracker = new SlabCountingAllocator();
            IMemoryAllocator alloc = tracker;

            Assert.Throws<ArgumentOutOfRangeException>(() => alloc.AllocateSlab(-1));
            Assert.Throws<ArgumentOutOfRangeException>(() => alloc.AllocateSlab(IMemoryAllocator.MaxSlabBodyLength + 1));
            Assert.Throws<ArgumentOutOfRangeException>(() => alloc.AllocateSlab(int.MaxValue - 64));
            Assert.Throws<ArgumentOutOfRangeException>(() => alloc.AllocateSlab(int.MaxValue));
            Assert.Equal(0, tracker.AllocationCount);

            Assert.Throws<ObjectDisposedException>(() => default(FlowtideMemorySlab).CreateSlice(0, 0));
            FlowtideMemorySlab emptySlab = default;
            alloc.ReleaseSlab(ref emptySlab);

            var slab = alloc.AllocateSlab(128);
            try
            {
                Assert.Throws<ArgumentOutOfRangeException>(() => slab.CreateSlice(-64, 64));
                Assert.Throws<ArgumentOutOfRangeException>(() => slab.CreateSlice(1, 64));
                Assert.Throws<ArgumentOutOfRangeException>(() => slab.CreateSlice(0, -1));
                Assert.Throws<ArgumentOutOfRangeException>(() => slab.CreateSlice(64, 128));
                Assert.Throws<ArgumentOutOfRangeException>(() => slab.CreateSlice(128, 1));
                var slice = slab.CreateSlice(0, 64);
                Assert.Throws<ArgumentOutOfRangeException>(() => alloc.Realloc(ref slice, -1));
                alloc.Free(ref slice);
            }
            finally
            {
                alloc.ReleaseSlab(ref slab);
            }
            Assert.Equal(1, tracker.FreeCount);
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void SlabSlices_ConcurrentFreeAcrossThreads_FreesExactlyOnce()
        {
            var tracker = new SlabCountingAllocator();
            IMemoryAllocator alloc = tracker;

            const int sliceCount = 64;
            var slab = alloc.AllocateSlab(sliceCount * 64);
            var slices = new FlowtideMemory[sliceCount];
            for (int i = 0; i < sliceCount; i++)
            {
                slices[i] = slab.CreateSlice(i * 64, 64);
                slices[i].Span.Fill((byte)i);
            }
            alloc.ReleaseSlab(ref slab);

            Parallel.For(0, sliceCount, i =>
            {
                alloc.Free(ref slices[i]);
            });

            Assert.Equal(1, tracker.AllocationCount);
            Assert.Equal(1, tracker.FreeCount);
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void SlabSlice_LastSliceReallocGrow_AndFailedGrow_PreserveMemorySafety()
        {
            var tracker = new SlabCountingAllocator();
            IMemoryAllocator alloc = tracker;

            var slab = alloc.AllocateSlab(64);
            var slice = slab.CreateSlice(0, 64);
            alloc.ReleaseSlab(ref slab);
            slice.Span.Fill(0x5A);

            // Failed grow must preserve original slice data and slab refcount.
            Assert.Throws<ArgumentOutOfRangeException>(() => alloc.Realloc(ref slice, 0x7FFF_FFC0));
            Assert.Equal(1, tracker.AllocationCount);
            Assert.Equal(0, tracker.FreeCount);
            Assert.Equal(0x5A, slice.Span[0]);
            Assert.Equal(0x5A, slice.Span[63]);

            // Growing the sole remaining slice frees the slab immediately upon detach.
            alloc.Realloc(ref slice, 256);
            Assert.Equal(2, tracker.AllocationCount);
            Assert.Equal(1, tracker.FreeCount);
            Assert.Equal(0x5A, slice.Span[0]);
            Assert.Equal(0x5A, slice.Span[63]);

            alloc.Free(ref slice);
            Assert.Equal(2, tracker.FreeCount);
            Assert.Equal(0L, tracker.OutstandingBytes);
        }

        [Fact]
        public void SlabSlices_ConcurrentReallocGrowAndSiblingFree_FreesSlabExactlyOnce()
        {
            var tracker = new SlabCountingAllocator();
            IMemoryAllocator alloc = tracker;

            for (int iter = 0; iter < 16; iter++)
            {
                const int sliceCount = 32;
                var slab = alloc.AllocateSlab(sliceCount * 64);
                var slices = new FlowtideMemory[sliceCount];
                for (int i = 0; i < sliceCount; i++)
                {
                    slices[i] = slab.CreateSlice(i * 64, 64);
                    slices[i].Span.Fill((byte)(i + 1));
                }
                alloc.ReleaseSlab(ref slab);

                Parallel.For(0, sliceCount, i =>
                {
                    if ((i & 1) == 0)
                    {
                        alloc.Realloc(ref slices[i], 256);
                        Assert.Equal((byte)(i + 1), slices[i].Span[0]);
                        Assert.Equal((byte)(i + 1), slices[i].Span[63]);
                        alloc.Free(ref slices[i]);
                    }
                    else
                    {
                        alloc.Free(ref slices[i]);
                    }
                });
            }

            Assert.Equal(0L, tracker.OutstandingBytes);
            Assert.Equal(tracker.AllocationCount, tracker.FreeCount);
        }

        [Fact]
        public void AllocateSlab_WhenSupportsSlabIsFalse_ThrowsNotSupportedException()
        {
            IMemoryAllocator alloc = new DefaultNoSlabAllocator();
            Assert.Throws<NotSupportedException>(() => alloc.AllocateSlab(64));
        }

        [Fact]
        public void AllocateSlab_NearIntMaxValue_RejectsBeforeMimallocPageRoundingOverflow()
        {
            var tracker = new SlabCountingAllocator();
            IMemoryAllocator alloc = tracker;

            Assert.Throws<ArgumentOutOfRangeException>(() => alloc.AllocateSlab(0x7FFF_FF80));
            Assert.Throws<ArgumentOutOfRangeException>(() => alloc.AllocateMemory(0x7FFF_FFC0));
            Assert.Equal(0, tracker.AllocationCount);
        }

        [Fact]
        public void StandaloneRealloc_NegativeOrNearIntMaxValue_ThrowsAndKeepsBlock()
        {
            var tracker = new SlabCountingAllocator();
            IMemoryAllocator alloc = tracker;

            var block = alloc.AllocateMemory(128);
            block.Span.Fill(0x42);
            try
            {
                Assert.Throws<ArgumentOutOfRangeException>(() => alloc.Realloc(ref block, -1));
                Assert.Throws<ArgumentOutOfRangeException>(() => alloc.Realloc(ref block, 0x7FFF_FFC0));
                Assert.Throws<ArgumentOutOfRangeException>(() => alloc.Realloc(ref block, int.MaxValue));
                Assert.Equal(0x42, block.Span[0]);
                Assert.Equal(0x42, block.Span[127]);
            }
            finally
            {
                alloc.Free(ref block);
            }
            Assert.Equal(0L, tracker.OutstandingBytes);
        }
    }
}
