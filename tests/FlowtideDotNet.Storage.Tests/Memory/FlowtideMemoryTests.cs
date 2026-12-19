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

using FlowtideDotNet.Storage.FileCache.Internal;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Spill;
using System.Buffers;
using System.Diagnostics;
using System.Text.RegularExpressions;

namespace FlowtideDotNet.Storage.Tests.Memory
{
    public class FlowtideMemoryTests
    {
        /// <summary>
        /// Only implements the metric hooks so we get the default methods.
        /// </summary>
        private sealed class CountingAllocator : IMemoryAllocator
        {
            public long AllocatedBytes;
            public long FreedBytes;
            public int AllocationCount;
            public int FreeCount;

            public IMemoryOwner<byte> Allocate(int size, int alignment)
            {
                throw new NotSupportedException();
            }

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
            {
                throw new NotSupportedException();
            }

            public void RegisterAllocationToMetrics(int size)
            {
                AllocatedBytes += size;
                AllocationCount++;
            }

            public void RegisterFreeToMetrics(int size)
            {
                FreedBytes += size;
                FreeCount++;
            }
        }

        [Fact]
        public void AllocateReturnsAtLeastRequestedSize()
        {
            IMemoryAllocator allocator = new CountingAllocator();
            var memory = allocator.AllocateMemory(100);

            Assert.False(memory.IsNull);
            Assert.True(memory.Length >= 100);
            Assert.Equal(memory.Length, memory.Span.Length);

            allocator.Free(ref memory);
        }

        [Fact]
        public void AllocateRegistersRoundedLengthToMetrics()
        {
            var allocator = new CountingAllocator();
            var memory = ((IMemoryAllocator)allocator).AllocateMemory(100);

            Assert.Equal(memory.Length, allocator.AllocatedBytes);
            Assert.Equal(1, allocator.AllocationCount);

            ((IMemoryAllocator)allocator).Free(ref memory);
        }

        [Fact]
        public void ReallocFromDefaultAllocates()
        {
            IMemoryAllocator allocator = new CountingAllocator();
            FlowtideMemory memory = default;

            allocator.Realloc(ref memory, 64);

            Assert.False(memory.IsNull);
            Assert.True(memory.Length >= 64);

            allocator.Free(ref memory);
        }

        [Fact]
        public void ReallocGrowPreservesData()
        {
            IMemoryAllocator allocator = new CountingAllocator();
            var memory = allocator.AllocateMemory(64);
            for (int i = 0; i < 64; i++)
            {
                memory.Span[i] = (byte)i;
            }

            // We grow far past the size class so it moves.
            allocator.Realloc(ref memory, 64 * 1024);

            Assert.True(memory.Length >= 64 * 1024);
            for (int i = 0; i < 64; i++)
            {
                Assert.Equal((byte)i, memory.Span[i]);
            }

            allocator.Free(ref memory);
        }

        [Fact]
        public void FreeZeroesTheReference()
        {
            IMemoryAllocator allocator = new CountingAllocator();
            var memory = allocator.AllocateMemory(64);

            allocator.Free(ref memory);

            Assert.True(memory.IsNull);
            Assert.Equal(0, memory.Length);
        }

        [Fact]
        public void DoubleFreeIsANoOp()
        {
            var allocator = new CountingAllocator();
            var memory = ((IMemoryAllocator)allocator).AllocateMemory(64);

            ((IMemoryAllocator)allocator).Free(ref memory);
            ((IMemoryAllocator)allocator).Free(ref memory);

            Assert.Equal(1, allocator.FreeCount);
            Assert.Equal(allocator.AllocatedBytes, allocator.FreedBytes);
        }

        [Fact]
        public void ReallocShrinkPreservesDataAndRegistersFree()
        {
            var allocator = new CountingAllocator();
            IMemoryAllocator iface = allocator;

            var memory = iface.AllocateMemory(200_000);
            for (int i = 0; i < 64; i++)
            {
                memory.Span[i] = (byte)i;
            }
            var previousLength = memory.Length;

            iface.Realloc(ref memory, 100);

            Assert.True(memory.Length >= 100);
            Assert.True(memory.Length < previousLength);
            for (int i = 0; i < 64; i++)
            {
                Assert.Equal((byte)i, memory.Span[i]);
            }
            Assert.Equal(1, allocator.FreeCount);
            Assert.Equal(previousLength - memory.Length, allocator.FreedBytes);

            iface.Free(ref memory);
            Assert.Equal(allocator.AllocatedBytes, allocator.FreedBytes);
        }

        [Fact]
        public void MetricsAreSymmetricOverAllocReallocFree()
        {
            var allocator = new CountingAllocator();
            IMemoryAllocator iface = allocator;

            var memory = iface.AllocateMemory(100);
            iface.Realloc(ref memory, 5000);
            iface.Realloc(ref memory, 200000);
            iface.Free(ref memory);

            Assert.Equal(allocator.AllocatedBytes, allocator.FreedBytes);
        }

        [Theory]
        [InlineData(64, 64, 64)]
        [InlineData(4096, 64, 4096)]
        [InlineData(8192, 64, 8192)]
        [InlineData(12288, 64, 12288)]
        [InlineData(16 * 1024, 64, 16 * 1024)]
        [InlineData(32 * 1024, 64, 32 * 1024)]
        [InlineData(60 * 1024, 64, 64 * 1024)]
        [InlineData(64 * 1024, 64, 64 * 1024)]
        [InlineData(128 * 1024, 64, 128 * 1024)]
        [InlineData(256 * 1024, 64, 256 * 1024)]
        [InlineData(512 * 1024, 64, 512 * 1024)]
        [InlineData(512 * 1024 + 1, 64, 576 * 1024)]
        [InlineData(600 * 1024, 16, 640 * 1024)]
        [InlineData(1024 * 1024, 64, 1024 * 1024)]
        [InlineData(1024 * 1024 + 1, 1, 1024 * 1024 + 64 * 1024)]
        [InlineData(2 * 1024 * 1024 - 1, 64, 2 * 1024 * 1024)]
        [InlineData(2 * 1024 * 1024, 16, 2 * 1024 * 1024)]
        [InlineData(2 * 1024 * 1024, 64, 2 * 1024 * 1024)]
        [InlineData(2 * 1024 * 1024 + 1, 64, 2 * 1024 * 1024 + 256 * 1024)]
        [InlineData(8 * 1024 * 1024 - 1, 64, 8 * 1024 * 1024)]
        [InlineData(8 * 1024 * 1024, 16, 8 * 1024 * 1024)]
        [InlineData(8 * 1024 * 1024, 64, 8 * 1024 * 1024)]
        [InlineData(8 * 1024 * 1024 + 1, 64, 8 * 1024 * 1024 + 1024 * 1024)]
        [InlineData(32 * 1024 * 1024 - 1, 64, 32 * 1024 * 1024)]
        [InlineData(32 * 1024 * 1024, 16, 32 * 1024 * 1024)]
        [InlineData(32 * 1024 * 1024, 64, 32 * 1024 * 1024)]
        [InlineData(32 * 1024 * 1024 + 1, 64, 32 * 1024 * 1024 + 4 * 1024 * 1024)]
        public unsafe void AllocateAligned_NaturallyAlignedSizes_DoNotOverallocateOrDriftFromUsableSize(
            int requestedBytes,
            int alignment,
            int expectedBlockBytes)
        {
            if (!FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                return;
            }

            var mem = FlowtideMemoryAllocation.AllocateAligned(requestedBytes, alignment);
            try
            {
                Assert.Equal((nuint)0, (nuint)mem.ptr % (nuint)alignment);
                Assert.Equal(expectedBlockBytes, mem.length);
                nuint usable = FlowtideMemoryAllocation.GetAllocationSize(mem.ptr);
                Assert.Equal((nuint)expectedBlockBytes, usable);
                Assert.Equal(mem.length, SpillMetadataBudget.PredictAllocatedBytes(requestedBytes, alignment));
            }
            finally
            {
                FlowtideMemoryAllocation.FreeAligned(mem.ptr, (nuint)alignment);
            }
        }

        [Fact]
        public unsafe void AllocateAligned_NonNaturalBinsAndLargeAlignments_AvoidBinBumpAndStayMemorySafe()
        {
            if (!FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                return;
            }

            // 5000 B with 64-byte alignment fits in the 5 KiB (5120 B) bin rather than spilling to 6 KiB (6144 B).
            var medium = FlowtideMemoryAllocation.AllocateAligned(5000, 64);
            try
            {
                Assert.Equal((nuint)0, (nuint)medium.ptr % 64);
                Assert.True(medium.length >= 5000);
                nuint usable = FlowtideMemoryAllocation.GetAllocationSize(medium.ptr);
                Assert.Equal((nuint)medium.length, usable);
                Assert.True(usable <= 5120, $"5000 B with 64 B alignment spilled past 5120 B bin to {usable}");
                Assert.Equal(5120, SpillMetadataBudget.PredictAllocatedBytes(5000, 64));
                Assert.Equal(5120, SpillMetadataBudget.PredictAllocatedBytes(5057, 64));
                Assert.True(medium.length <= SpillMetadataBudget.PredictAllocatedBytes(5000, 64));
            }
            finally
            {
                FlowtideMemoryAllocation.FreeAligned(medium.ptr, 64);
            }

            // 150 B at 64-byte alignment uses aligned size (192 B), avoiding the 224 B interior-pointer bin.
            var smallNonNatural = FlowtideMemoryAllocation.AllocateAligned(150, 64);
            try
            {
                Assert.Equal((nuint)0, (nuint)smallNonNatural.ptr % 64);
                nuint usable = FlowtideMemoryAllocation.GetAllocationSize(smallNonNatural.ptr);
                Assert.Equal((nuint)smallNonNatural.length, usable);
                Assert.True(smallNonNatural.length == 192 || smallNonNatural.length == 256,
                    $"Expected 192 or 256 for (150, 64), got {smallNonNatural.length}");
                Assert.Equal(256, SpillMetadataBudget.PredictAllocatedBytes(150, 64));
            }
            finally
            {
                FlowtideMemoryAllocation.FreeAligned(smallNonNatural.ptr, 64);
            }

            // Small-page peeks in 386-448 B and 834-896 B reuse populated 448 B / 896 B pages instead of forcing 512 / 1024 B.
            foreach (var (peekSize, expectedBin, upperBin) in new[]
            {
                (400, 448, 512),
                (850, 896, 1024)
            })
            {
                var heldSeeds = new List<FlowtideAllocatedMemory>();
                var heldPeeks = new List<FlowtideAllocatedMemory>();
                bool hitExpectedBin = false;
                try
                {
                    for (int attempt = 0; attempt < 3; attempt++)
                    {
                        var seed = FlowtideMemoryAllocation.AllocateAligned(expectedBin, 16);
                        heldSeeds.Add(seed);
                        var peek = FlowtideMemoryAllocation.AllocateAligned(peekSize, 64);
                        heldPeeks.Add(peek);

                        Assert.Equal((nuint)0, (nuint)peek.ptr % 64);
                        Assert.Equal((nuint)peek.length, FlowtideMemoryAllocation.GetAllocationSize(peek.ptr));
                        Assert.True(peek.length <= upperBin);
                        if (peek.length == expectedBin)
                        {
                            hitExpectedBin = true;
                        }
                    }
                    Assert.True(hitExpectedBin, $"Expected at least one small-page peek hit at {expectedBin} B for ({peekSize}, 64).");
                }
                finally
                {
                    foreach (var m in heldPeeks)
                    {
                        FlowtideMemoryAllocation.FreeAligned(m.ptr, 64);
                    }
                    foreach (var m in heldSeeds)
                    {
                        FlowtideMemoryAllocation.FreeAligned(m.ptr, 16);
                    }
                }
            }

            // Conservative prediction check at alignment 8192 across 2 MiB and 8 MiB OS-rounding tiers.
            foreach (int hugeSize in new[] { 2 * 1024 * 1024, 8 * 1024 * 1024 })
            {
                var hugeAligned = FlowtideMemoryAllocation.AllocateAligned(hugeSize, 8192);
                try
                {
                    Assert.Equal((nuint)0, (nuint)hugeAligned.ptr % 8192);
                    Assert.True(hugeAligned.length >= hugeSize);
                    Assert.Equal((nuint)hugeAligned.length, FlowtideMemoryAllocation.GetAllocationSize(hugeAligned.ptr));
                    Assert.True(hugeAligned.length <= SpillMetadataBudget.PredictAllocatedBytes(hugeSize, 8192));
                }
                finally
                {
                    FlowtideMemoryAllocation.FreeAligned(hugeAligned.ptr, 8192);
                }
            }

            // Sweep representative alignments and sizes across natural, over-alloc, and huge-singleton paths.
            int[] alignments = new[] { 1, 8, 16, 32, 64, 256, 4096, 8192, 65536, 131072 };
            int[] sizes = new[] { 0, 1, 16, 63, 64, 129, 192, 300, 1024, 3000, 4096, 4097, 5000, 5057, 5100, 5121, 6144, 10000, 14336, 16384, 61440, 65536, 65537 };
            foreach (int align in alignments)
            {
                foreach (int size in sizes)
                {
                    var mem = FlowtideMemoryAllocation.AllocateAligned(size, align);
                    try
                    {
                        Assert.Equal((nuint)0, (nuint)mem.ptr % (nuint)align);
                        Assert.True(mem.length >= size, $"size={size}, align={align}: length={mem.length}");
                        nuint usable = FlowtideMemoryAllocation.GetAllocationSize(mem.ptr);
                        Assert.Equal((nuint)mem.length, usable);
                        if (size > 0)
                        {
                            int predicted = SpillMetadataBudget.PredictAllocatedBytes(size, align);
                            Assert.True(mem.length <= predicted, $"size={size}, align={align}: length={mem.length} > predicted={predicted}");
                            if (align <= 16 || align == 4096 || (align <= 4096 && size >= 16384))
                            {
                                Assert.Equal(predicted, mem.length);
                            }
                        }
                    }
                    finally
                    {
                        FlowtideMemoryAllocation.FreeAligned(mem.ptr, (nuint)align);
                    }
                }
            }
        }

        [Fact]
        public unsafe void ReallocAligned_AcrossTiersAndInPlaceShrink_PreservesDataAlignmentAndExactAccounting()
        {
            if (!FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                return;
            }

            var allocator = new CountingAllocator();
            IMemoryAllocator iface = allocator;

            var mem = iface.AllocateMemory(64);
            try
            {
                int prevRequested = 64;
                FillPattern(mem.Span, prevRequested);
                Assert.Equal((long)FlowtideMemoryAllocation.GetAllocationSize(mem.Pointer), allocator.AllocatedBytes - allocator.FreedBytes);

                int[] steps = new[] { 5000, 1000, 5050, 5100, 64 * 1024, 48 * 1024, 128, 60 * 1024, 100 };
                foreach (int nextSize in steps)
                {
                    void* prevPtr = mem.Pointer;
                    int prevLength = mem.Length;
                    int verifyBytes = Math.Min(prevRequested, nextSize);

                    iface.Realloc(ref mem, nextSize);
                    Assert.Equal((nuint)0, (nuint)mem.Pointer % (nuint)IMemoryAllocator.FlowtideMemoryAlignment);
                    Assert.True(mem.Length >= nextSize);

                    nuint usable = FlowtideMemoryAllocation.GetAllocationSize(mem.Pointer);
                    Assert.Equal((nuint)mem.Length, usable);
                    Assert.Equal((long)usable, allocator.AllocatedBytes - allocator.FreedBytes);

                    if (prevLength == 65536 && nextSize == 48 * 1024)
                    {
                        Assert.True(mem.Pointer == prevPtr);
                        Assert.Equal(65536, mem.Length);
                    }
                    else if (prevLength == 65536 && nextSize == 128)
                    {
                        Assert.True(mem.Length < 65536);
                    }
                    else if (prevRequested == 5000 && nextSize == 1000)
                    {
                        Assert.Equal(1024, mem.Length);
                    }

                    AssertPattern(mem.Span, verifyBytes);
                    FillPattern(mem.Span, nextSize);
                    prevRequested = nextSize;
                }
            }
            finally
            {
                iface.Free(ref mem);
            }

            Assert.Equal(allocator.AllocatedBytes, allocator.FreedBytes);
        }

        private static void FillPattern(Span<byte> span, int length)
        {
            for (int i = 0; i < length; i++)
            {
                span[i] = (byte)((i * 31 + 17) & 0xFF);
            }
        }

        private static void AssertPattern(ReadOnlySpan<byte> span, int length)
        {
            for (int i = 0; i < length; i++)
            {
                Assert.Equal((byte)((i * 31 + 17) & 0xFF), span[i]);
            }
        }

        [Fact]
        public unsafe void ReallocAligned_14KiBTo12KiB_Non4KiBAlignedPointer_StaysInPlace()
        {
            if (!FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                return;
            }

            var held = new List<FlowtideAllocatedMemory>();
            FlowtideAllocatedMemory target = default;
            try
            {
                for (int i = 0; i < 8; i++)
                {
                    var mem = FlowtideMemoryAllocation.AllocateAligned(12300, 64);
                    if (((nuint)mem.ptr & 4095) != 0)
                    {
                        target = mem;
                        break;
                    }
                    held.Add(mem);
                }

                Assert.True(target.ptr != null, "Expected a non-4KiB-aligned 14 KiB block.");
                void* origPtr = target.ptr;
                int origLen = target.length;
                FillPattern(new Span<byte>(target.ptr, target.length), 12000);

                var shrunk = FlowtideMemoryAllocation.ReallocAligned(target.ptr, target.length, 12000, 64);
                target = shrunk;
                Assert.True(shrunk.ptr == origPtr);
                Assert.Equal(origLen, shrunk.length);
                Assert.Equal((nuint)0, (nuint)shrunk.ptr % 64);
                Assert.Equal((nuint)shrunk.length, FlowtideMemoryAllocation.GetAllocationSize(shrunk.ptr));
                AssertPattern(new ReadOnlySpan<byte>(shrunk.ptr, shrunk.length), 12000);
            }
            finally
            {
                if (target.ptr != null)
                {
                    FlowtideMemoryAllocation.FreeAligned(target.ptr, 64);
                }
                foreach (var m in held)
                {
                    FlowtideMemoryAllocation.FreeAligned(m.ptr, 64);
                }
            }
        }

        [Fact]
        public unsafe void ReallocAligned_AllTiersZeroSizeAndAlignmentUpgrade_PreserveInvariants()
        {
            if (!FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                return;
            }

            // Alignment <= 16: in-place shrink (64K -> 40K), moving shrink (40K -> 100), and grow (100 -> 64K).
            var a16 = FlowtideMemoryAllocation.AllocateAligned(64 * 1024, 16);
            try
            {
                FillPattern(new Span<byte>(a16.ptr, a16.length), 64 * 1024);
                void* p64 = a16.ptr;
                a16 = FlowtideMemoryAllocation.ReallocAligned(a16.ptr, a16.length, 40 * 1024, 16);
                Assert.True(a16.ptr == p64);
                Assert.Equal(65536, a16.length);
                AssertPattern(new ReadOnlySpan<byte>(a16.ptr, a16.length), 40 * 1024);

                a16 = FlowtideMemoryAllocation.ReallocAligned(a16.ptr, a16.length, 100, 16);
                Assert.True(a16.length < 65536);
                Assert.Equal((nuint)a16.length, FlowtideMemoryAllocation.GetAllocationSize(a16.ptr));
                AssertPattern(new ReadOnlySpan<byte>(a16.ptr, a16.length), 100);

                a16 = FlowtideMemoryAllocation.ReallocAligned(a16.ptr, a16.length, 64 * 1024, 16);
                Assert.Equal(65536, a16.length);
                AssertPattern(new ReadOnlySpan<byte>(a16.ptr, a16.length), 100);
            }
            finally
            {
                FlowtideMemoryAllocation.FreeAligned(a16.ptr, 16);
            }

            // Over-allocation alignments (8192, 65536) and huge-singleton alignment (131072).
            foreach (int align in new[] { 8192, 65536, 131072 })
            {
                var mem = FlowtideMemoryAllocation.AllocateAligned(align == 131072 ? 64 * 1024 : 1000, align);
                try
                {
                    int initSize = align == 131072 ? 64 * 1024 : 1000;
                    FillPattern(new Span<byte>(mem.ptr, mem.length), initSize);
                    Assert.Equal((nuint)0, (nuint)mem.ptr % (nuint)align);
                    Assert.Equal((nuint)mem.length, FlowtideMemoryAllocation.GetAllocationSize(mem.ptr));

                    int growSize = align == 131072 ? 600 * 1024 : 100_000;
                    mem = FlowtideMemoryAllocation.ReallocAligned(mem.ptr, mem.length, growSize, align);
                    Assert.Equal((nuint)0, (nuint)mem.ptr % (nuint)align);
                    Assert.True(mem.length >= growSize);
                    Assert.Equal((nuint)mem.length, FlowtideMemoryAllocation.GetAllocationSize(mem.ptr));
                    AssertPattern(new ReadOnlySpan<byte>(mem.ptr, mem.length), initSize);
                    FillPattern(new Span<byte>(mem.ptr, mem.length), mem.length);

                    void* beforeInPlace = mem.ptr;
                    int lenBeforeInPlace = mem.length;
                    int keepSize = (int)(lenBeforeInPlace * 0.75);
                    mem = FlowtideMemoryAllocation.ReallocAligned(mem.ptr, mem.length, keepSize, align);
                    Assert.True(mem.ptr == beforeInPlace);
                    Assert.Equal(lenBeforeInPlace, mem.length);
                    AssertPattern(new ReadOnlySpan<byte>(mem.ptr, mem.length), keepSize);

                    mem = FlowtideMemoryAllocation.ReallocAligned(mem.ptr, mem.length, 1024, align);
                    Assert.Equal((nuint)0, (nuint)mem.ptr % (nuint)align);
                    Assert.True(mem.length >= 1024);
                    Assert.True(mem.length < lenBeforeInPlace);
                    Assert.Equal((nuint)mem.length, FlowtideMemoryAllocation.GetAllocationSize(mem.ptr));
                    AssertPattern(new ReadOnlySpan<byte>(mem.ptr, mem.length), 1024);
                }
                finally
                {
                    FlowtideMemoryAllocation.FreeAligned(mem.ptr, (nuint)align);
                }
            }

            // Realloc to newSize == 0 across all alignment tiers returns a valid, aligned non-null block.
            foreach (int align in new[] { 1, 8, 16, 64, 4096, 8192, 65536, 131072 })
            {
                var mem = FlowtideMemoryAllocation.AllocateAligned(2048, align);
                try
                {
                    mem = FlowtideMemoryAllocation.ReallocAligned(mem.ptr, mem.length, 0, align);
                    Assert.True(mem.ptr != null);
                    Assert.Equal((nuint)0, (nuint)mem.ptr % (nuint)align);
                    Assert.Equal((nuint)mem.length, FlowtideMemoryAllocation.GetAllocationSize(mem.ptr));
                }
                finally
                {
                    FlowtideMemoryAllocation.FreeAligned(mem.ptr, (nuint)align);
                }
            }

            // Alignment upgrade (16 -> 64) on a non-64-byte-aligned pointer must move and align.
            var held16 = new List<FlowtideAllocatedMemory>();
            FlowtideAllocatedMemory underAligned = default;
            try
            {
                for (int i = 0; i < 16; i++)
                {
                    var m = FlowtideMemoryAllocation.AllocateAligned(32, 16);
                    if (((nuint)m.ptr & 63) != 0)
                    {
                        underAligned = m;
                        break;
                    }
                    held16.Add(m);
                }

                Assert.True(underAligned.ptr != null, "Expected a non-64-byte-aligned 32 B block.");
                FillPattern(new Span<byte>(underAligned.ptr, underAligned.length), 32);
                void* oldPtr = underAligned.ptr;

                underAligned = FlowtideMemoryAllocation.ReallocAligned(underAligned.ptr, underAligned.length, 32, 64);
                Assert.True(underAligned.ptr != oldPtr);
                Assert.Equal((nuint)0, (nuint)underAligned.ptr % 64);
                Assert.Equal((nuint)underAligned.length, FlowtideMemoryAllocation.GetAllocationSize(underAligned.ptr));
                AssertPattern(new ReadOnlySpan<byte>(underAligned.ptr, underAligned.length), 32);
            }
            finally
            {
                if (underAligned.ptr != null)
                {
                    FlowtideMemoryAllocation.FreeAligned(underAligned.ptr, 64);
                }
                foreach (var m in held16)
                {
                    FlowtideMemoryAllocation.FreeAligned(m.ptr, 16);
                }
            }
        }

        [Fact]
        public unsafe void ManagersSlabsSpillAndCrossThreadInteriorPointers_PreserveExactAccounting()
        {
            if (!FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                return;
            }

            // OperatorMemoryManager / StreamMemoryManager IMemoryOwner<byte> Realloc in-place vs moving shrink.
            using (var streamManager = new StreamMemoryManager("mem_realloc_test"))
            {
                var opManager = streamManager.CreateOperatorMemoryManager("op");
                using (var owner = opManager.Allocate(64 * 1024, 64))
                {
                    Assert.Equal(65536, owner.Memory.Length);
                    Assert.Equal(65536L, streamManager.GetAllocatedMemory());
                    using var pinBefore = owner.Memory.Pin();

                    var shrunkInPlace = opManager.Realloc(owner, 48 * 1024, 64);
                    Assert.Same(owner, shrunkInPlace);
                    Assert.Equal(65536, shrunkInPlace.Memory.Length);
                    Assert.Equal(65536L, streamManager.GetAllocatedMemory());
                    using (var pinAfter = shrunkInPlace.Memory.Pin())
                    {
                        Assert.True(pinBefore.Pointer == pinAfter.Pointer);
                    }

                    var shrunkMoved = opManager.Realloc(shrunkInPlace, 128, 64);
                    Assert.Equal(128, shrunkMoved.Memory.Length);
                    Assert.Equal(128L, streamManager.GetAllocatedMemory());
                }
                Assert.Equal(0L, streamManager.GetAllocatedMemory());
            }

            // GlobalMemoryManager IMemoryOwner<byte> Realloc in-place vs moving shrink.
            using (var globalOwner = GlobalMemoryManager.Instance.Allocate(64 * 1024, 64))
            {
                Assert.Equal(65536, globalOwner.Memory.Length);
                using var pinBefore = globalOwner.Memory.Pin();
                var inPlace = GlobalMemoryManager.Instance.Realloc(globalOwner, 48 * 1024, 64);
                Assert.Same(globalOwner, inPlace);
                Assert.Equal(65536, inPlace.Memory.Length);
                using (var pinAfter = inPlace.Memory.Pin())
                {
                    Assert.True(pinBefore.Pointer == pinAfter.Pointer);
                }
                var moved = GlobalMemoryManager.Instance.Realloc(inPlace, 128, 64);
                Assert.Equal(128, moved.Memory.Length);
            }

            // Slab AllocatedBytes equals exact mimalloc usable size without bin bump.
            IMemoryAllocator globalAllocator = GlobalMemoryManager.Instance;
            var slab16 = globalAllocator.AllocateSlab(16 * 1024 - FlowtideSlabHeader.HeaderSize);
            try
            {
                Assert.Equal(16384, slab16.Header->AllocatedBytes);
                Assert.Equal((nuint)slab16.Header->AllocatedBytes, FlowtideMemoryAllocation.GetAllocationSize(slab16.Header));
            }
            finally
            {
                globalAllocator.ReleaseSlab(ref slab16);
            }

            var slab60 = globalAllocator.AllocateSlab(60 * 1024);
            try
            {
                Assert.Equal(65536, slab60.Header->AllocatedBytes);
                Assert.Equal((nuint)slab60.Header->AllocatedBytes, FlowtideMemoryAllocation.GetAllocationSize(slab60.Header));
            }
            finally
            {
                globalAllocator.ReleaseSlab(ref slab60);
            }

            // Spill callers reconcile predicted > actual so LiveBytes matches live allocated bytes (refund path exercised).
            var spillAlloc = new CountingAllocator();
            var budget = new SpillMetadataBudget();
            var scatterSeeds = new List<FlowtideAllocatedMemory>();
            try
            {
                using (var scatter = new SpillScatterRegistry(spillAlloc, budget))
                using (var table = new SpillTable(spillAlloc, budget))
                {
                    var tiles = new uint[80]; // 320 B non-natural scatter list (predicts 384 B)
                    for (int i = 0; i < tiles.Length; i++)
                    {
                        tiles[i] = (uint)(i + 1);
                    }
                    int predictedScatter = SpillMetadataBudget.PredictAllocatedBytes(tiles.Length * sizeof(uint));
                    bool observedRefund = false;
                    for (int attempt = 0; attempt < 3; attempt++)
                    {
                        scatterSeeds.Add(FlowtideMemoryAllocation.AllocateAligned(320, 16));
                        long liveBefore = spillAlloc.AllocatedBytes - spillAlloc.FreedBytes;
                        Assert.True(scatter.TryCreate(tiles, out _, out _));
                        long actualScatter = (spillAlloc.AllocatedBytes - spillAlloc.FreedBytes) - liveBefore;
                        if (actualScatter < predictedScatter)
                        {
                            observedRefund = true;
                        }
                        Assert.Equal(spillAlloc.AllocatedBytes - spillAlloc.FreedBytes, budget.LiveBytes);
                    }
                    Assert.True(observedRefund, $"Expected at least one 320 B scatter allocation below predicted {predictedScatter} B to verify refund reconciliation.");

                    for (int i = 1; i <= 250; i++)
                    {
                        var entry = SpillTableEntry.Create(
                            pageId: i,
                            spillVersion: 1,
                            locationKind: SpillLocationKind.LocalTile,
                            location: (uint)i,
                            offset: 0,
                            length: 64,
                            recordClass: SpillRecordClass.Packed,
                            placementClass: SpillPlacementClass.EphemeralTree);
                        Assert.True(table.TryUpsert(in entry, out _, out _));
                    }
                    Assert.True(table.AllocatedNativeBytes >= 16 * 1024);
                    Assert.Equal(spillAlloc.AllocatedBytes - spillAlloc.FreedBytes, budget.LiveBytes);
                }
            }
            finally
            {
                foreach (var seed in scatterSeeds)
                {
                    FlowtideMemoryAllocation.FreeAligned(seed.ptr, 16);
                }
            }
            Assert.Equal(0L, budget.LiveBytes);
            Assert.Equal(spillAlloc.AllocatedBytes, spillAlloc.FreedBytes);

            // Cross-thread alloc -> GetAllocationSize / ReallocAligned / FreeAligned, forcing real interior pointers for > 4 KiB alignments.
            foreach (var (size, align, requireInterior) in new[] { (5000, 64, false), (1000, 8192, true), (1000, 65536, true) })
            {
                int predicted = SpillMetadataBudget.PredictAllocatedBytes(size, align);
                FlowtideAllocatedMemory handed = default;
                var worker = new Thread(() =>
                {
                    var discarded = new List<FlowtideAllocatedMemory>();
                    try
                    {
                        for (int attempt = 0; attempt < 16; attempt++)
                        {
                            var candidate = FlowtideMemoryAllocation.AllocateAligned(size, align);
                            if (!requireInterior || candidate.length < predicted)
                            {
                                handed = candidate;
                                break;
                            }
                            discarded.Add(candidate);
                        }
                        if (handed.ptr != null)
                        {
                            FillPattern(new Span<byte>(handed.ptr, handed.length), size);
                        }
                    }
                    finally
                    {
                        foreach (var m in discarded)
                        {
                            FlowtideMemoryAllocation.FreeAligned(m.ptr, (nuint)align);
                        }
                    }
                });
                worker.Start();
                worker.Join();

                try
                {
                    Assert.True(handed.ptr != null, $"Expected allocation for ({size}, {align}), requireInterior={requireInterior}.");
                    if (requireInterior)
                    {
                        Assert.True(handed.length < predicted, $"Expected interior pointer (length < {predicted}) for ({size}, {align}), got {handed.length}.");
                    }
                    Assert.Equal((nuint)0, (nuint)handed.ptr % (nuint)align);
                    Assert.Equal((nuint)handed.length, FlowtideMemoryAllocation.GetAllocationSize(handed.ptr));
                    AssertPattern(new ReadOnlySpan<byte>(handed.ptr, handed.length), size);

                    void* orig = handed.ptr;
                    int origLen = handed.length;
                    int keepSize = Math.Max(1, (int)(origLen * 0.75));
                    handed = FlowtideMemoryAllocation.ReallocAligned(handed.ptr, handed.length, keepSize, align);
                    Assert.True(handed.ptr == orig);
                    Assert.Equal(origLen, handed.length);

                    int growTarget = origLen + Math.Max(8192, align);
                    handed = FlowtideMemoryAllocation.ReallocAligned(handed.ptr, handed.length, growTarget, align);
                    Assert.True(handed.ptr != orig);
                    Assert.True(handed.length >= growTarget);
                    Assert.Equal((nuint)0, (nuint)handed.ptr % (nuint)align);
                    Assert.Equal((nuint)handed.length, FlowtideMemoryAllocation.GetAllocationSize(handed.ptr));
                    AssertPattern(new ReadOnlySpan<byte>(handed.ptr, handed.length), Math.Min(size, keepSize));
                }
                finally
                {
                    if (handed.ptr != null)
                    {
                        FlowtideMemoryAllocation.FreeAligned(handed.ptr, (nuint)align);
                    }
                }
            }
        }

        [Fact]
        public unsafe void AllocateReallocAndPredict_ValidateArgumentsAndHugeBoundaries()
        {
            Assert.Equal("alignment", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.AllocateAligned(64, 0)).ParamName);
            Assert.Equal("alignment", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.AllocateAligned(64, 3)).ParamName);
            Assert.Equal("size", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.AllocateAligned(-1, 64)).ParamName);
            Assert.Equal("alignment", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.ReallocAligned(null, 0, 64, 0)).ParamName);
            Assert.Equal("alignment", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.ReallocAligned(null, 0, 64, 48)).ParamName);
            Assert.Equal("newSize", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.ReallocAligned(null, 0, -1, 64)).ParamName);
            Assert.Equal("requestedBytes", Assert.Throws<ArgumentOutOfRangeException>(() => SpillMetadataBudget.PredictAllocatedBytes(0, 64)).ParamName);
            Assert.Equal("requestedBytes", Assert.Throws<ArgumentOutOfRangeException>(() => SpillMetadataBudget.PredictAllocatedBytes(-1, 64)).ParamName);
            Assert.Equal("alignment", Assert.Throws<ArgumentOutOfRangeException>(() => SpillMetadataBudget.PredictAllocatedBytes(64, 3)).ParamName);

            // Native fallback predictor enforces alignment-rounding overflow even when running on 64-bit CI.
            Assert.Throws<OverflowException>(() => FlowtideMemoryAllocation.PredictNativeFallbackAllocatedBytes(int.MaxValue, 64));
            Assert.Throws<OverflowException>(() => FlowtideMemoryAllocation.PredictNativeFallbackAllocatedBytes(0x7FFF_FFC1, 64));
            Assert.Equal(0x7FFF_FFC0, FlowtideMemoryAllocation.PredictNativeFallbackAllocatedBytes(0x7FFF_FFC0, 64));
            Assert.Equal(1024, FlowtideMemoryAllocation.PredictNativeFallbackAllocatedBytes(1024, 64));
            Assert.Equal("requestedBytes", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.PredictNativeFallbackAllocatedBytes(0, 64)).ParamName);
            Assert.Equal("requestedBytes", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.PredictNativeFallbackAllocatedBytes(-1, 64)).ParamName);
            Assert.Equal("alignment", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.PredictNativeFallbackAllocatedBytes(64, 3)).ParamName);

            // Live-pointer realloc validation must throw with ParamName == "newSize" and leave the block valid.
            var live = FlowtideMemoryAllocation.AllocateAligned(256, 64);
            try
            {
                FillPattern(new Span<byte>(live.ptr, live.length), 256);
                Assert.Equal("newSize", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.ReallocAligned(live.ptr, live.length, -1, 64)).ParamName);
                if (FlowtideMemoryAllocation.CanQueryAllocationSize)
                {
                    Assert.Equal("newSize", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.ReallocAligned(live.ptr, live.length, 0x7FFF_FFC0, 64)).ParamName);
                }
                AssertPattern(new ReadOnlySpan<byte>(live.ptr, live.length), 256);
            }
            finally
            {
                FlowtideMemoryAllocation.FreeAligned(live.ptr, 64);
            }

            if (FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                Assert.Throws<OverflowException>(() => SpillMetadataBudget.PredictAllocatedBytes(int.MaxValue, 1));
                Assert.Throws<OverflowException>(() => SpillMetadataBudget.PredictAllocatedBytes(0x7FFF_FFC0, 64));
                Assert.Equal("size", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.AllocateAligned(int.MaxValue, 16)).ParamName);
                Assert.Equal("size", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.AllocateAligned(0x7FFF_0000, 65536)).ParamName);
                Assert.Equal("size", Assert.Throws<ArgumentOutOfRangeException>(() => FlowtideMemoryAllocation.AllocateAligned(0x7FFF_0000, 131072)).ParamName);
                Assert.Equal(0x7FC0_0000, SpillMetadataBudget.PredictAllocatedBytes(IMemoryAllocator.MaxSlabBodyLength + FlowtideSlabHeader.HeaderSize, 64));
                Assert.Throws<OverflowException>(() => SpillMetadataBudget.PredictAllocatedBytes(IMemoryAllocator.MaxSlabBodyLength + FlowtideSlabHeader.HeaderSize + 1, 64));
            }

            // Realloc from null allocates directly and supports alignment <= 16, 4096, and huge-singleton > 64 KiB.
            foreach (int align in new[] { 16, 4096, 131072 })
            {
                var mem = FlowtideMemoryAllocation.ReallocAligned(null, 0, 8192, align);
                try
                {
                    Assert.Equal((nuint)0, (nuint)mem.ptr % (nuint)align);
                    Assert.True(mem.length >= 8192);
                    new Span<byte>(mem.ptr, 8192).Fill(0x3C);
                    mem = FlowtideMemoryAllocation.ReallocAligned(mem.ptr, mem.length, 65536, align);
                    Assert.Equal((nuint)0, (nuint)mem.ptr % (nuint)align);
                    Assert.True(mem.length >= 65536);
                    Assert.Equal(0x3C, ((byte*)mem.ptr)[0]);
                    Assert.Equal(0x3C, ((byte*)mem.ptr)[8191]);
                    if (FlowtideMemoryAllocation.CanQueryAllocationSize)
                    {
                        Assert.Equal((nuint)mem.length, FlowtideMemoryAllocation.GetAllocationSize(mem.ptr));
                    }
                }
                finally
                {
                    FlowtideMemoryAllocation.FreeAligned(mem.ptr, (nuint)align);
                }
            }
        }

        [Theory]
        [InlineData(64, 64, 1)]
        [InlineData(1000, 8192, 100)]
        [InlineData(1000, 65536, 100)]
        public unsafe void ReallocAligned_ShrinkIntoNoSmallerBin_StaysInPlace(int initialSize, int alignment, int shrinkTo)
        {
            if (!FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                return;
            }

            var mem = FlowtideMemoryAllocation.AllocateAligned(initialSize, alignment);
            try
            {
                FillPattern(new Span<byte>(mem.ptr, mem.length), shrinkTo);
                Assert.True(shrinkTo < mem.length - (mem.length >> 1));
                Assert.True(SpillMetadataBudget.PredictAllocatedBytes(shrinkTo, alignment) >= mem.length);

                void* before = mem.ptr;
                int lengthBefore = mem.length;
                mem = FlowtideMemoryAllocation.ReallocAligned(mem.ptr, mem.length, shrinkTo, alignment);

                Assert.True(mem.ptr == before);
                Assert.Equal(lengthBefore, mem.length);
                Assert.Equal((nuint)mem.length, FlowtideMemoryAllocation.GetAllocationSize(mem.ptr));
                AssertPattern(new ReadOnlySpan<byte>(mem.ptr, mem.length), shrinkTo);
            }
            finally
            {
                FlowtideMemoryAllocation.FreeAligned(mem.ptr, (nuint)alignment);
            }
        }

        private sealed class FixedTailPaddingOwner : IMemoryOwner<byte>
        {
            private readonly byte[] _buffer;

            public FixedTailPaddingOwner(int length)
            {
                _buffer = new byte[length];
            }

            public Memory<byte> Memory => _buffer;

            public void Dispose()
            {
            }
        }

        private sealed class NonSectorMultipleStubAllocator : IMemoryAllocator
        {
            private readonly int _extraTrailingBytes;

            public NonSectorMultipleStubAllocator(int extraTrailingBytes)
            {
                _extraTrailingBytes = extraTrailingBytes;
            }

            public IMemoryOwner<byte> Allocate(int size, int alignment) => new FixedTailPaddingOwner(size + _extraTrailingBytes);

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
            {
                var next = new FixedTailPaddingOwner(size + _extraTrailingBytes);
                memory.Memory.Span.Slice(0, Math.Min(memory.Memory.Length, next.Memory.Length)).CopyTo(next.Memory.Span);
                return next;
            }

            public void RegisterAllocationToMetrics(int size)
            {
            }

            public void RegisterFreeToMetrics(int size)
            {
            }
        }

        [Fact]
        public void FileCacheBufferWriter_NonSectorMultipleAllocatorLength_FloorsUsableCapacity()
        {
            using var w = new FileCacheBufferWriter(new NonSectorMultipleStubAllocator(extraTrailingBytes: 112), 512);
            w.Reset(4096);
            Assert.Equal(4208, w.CapacityForTests);

            var span = w.GetSpan(4600);
            Assert.Equal(4720, w.CapacityForTests);
            Assert.Equal(4608, span.Length);
            w.Advance(4608);
            Assert.Equal(4608, w.Memory.Length);

            w.Reset(4096);
            var span2 = w.GetSpan(4700);
            Assert.Equal(0, span2.Length % 512);
            Assert.True(span2.Length >= 4700);
            w.Advance(4700);
            Assert.Equal(5120, w.Memory.Length);
        }

        private static void RunArenaLessFileCacheChild()
        {
            using var w = new FileCacheBufferWriter(GlobalMemoryManager.Instance, 512);
            w.Reset(4096);
            var s = w.GetSpan(4600);
            if (FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                Assert.NotEqual(0, w.CapacityForTests % 512);
            }
            Assert.True(s.Length >= 4600);
            int advance = Math.Min(4700, s.Length);
            w.Advance(advance);
            var slice = w.Memory;
            Assert.True(slice.Length >= advance);
            Assert.Equal(0, slice.Length % 512);
            Assert.Equal(0, s.Length % 512);

            w.Reset(4096);
            var s2 = w.GetSpan(4700);
            Assert.True(s2.Length >= 4700);
            Assert.Equal(0, s2.Length % 512);
            w.Advance(4700);
            var slice2 = w.Memory;
            Assert.Equal(5120, slice2.Length);
        }

        [Fact]
        public async Task FileCacheBufferWriter_ArenaLessMimalloc_SectorSliceDoesNotThrow()
        {
            if (Environment.GetEnvironmentVariable("FLOWTIDE_TEST_ARENALESS_CHILD") == "1")
            {
                RunArenaLessFileCacheChild();
                return;
            }

            string dotnetHost = Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet";
            string assemblyPath = typeof(FlowtideMemoryTests).Assembly.Location;
            string testName = nameof(FileCacheBufferWriter_ArenaLessMimalloc_SectorSliceDoesNotThrow);
            var psi = new ProcessStartInfo(
                dotnetHost,
                $"test \"{assemblyPath}\" --filter \"FullyQualifiedName~{testName}\" --logger \"console;verbosity=minimal\" -- RunConfiguration.TreatNoTestsAsError=true")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false
            };
            psi.Environment["MIMALLOC_DISALLOW_ARENA_ALLOC"] = "1";
            psi.Environment["FLOWTIDE_TEST_ARENALESS_CHILD"] = "1";
            using var proc = Process.Start(psi)!;
            Task<string> stdoutTask = proc.StandardOutput.ReadToEndAsync();
            Task<string> stderrTask = proc.StandardError.ReadToEndAsync();
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            try
            {
                await proc.WaitForExitAsync(cts.Token);
            }
            catch (OperationCanceledException)
            {
                try
                {
                    proc.Kill(entireProcessTree: true);
                }
                catch
                {
                }
                await proc.WaitForExitAsync();
                Assert.Fail("Arena-less child process timed out after 60 seconds.");
            }
            string stdout = await stdoutTask;
            string stderr = await stderrTask;
            Assert.True(proc.ExitCode == 0, $"Arena-less child process failed (exit={proc.ExitCode}):\n{stdout}\n{stderr}");
            Assert.Matches(@"Passed:\s+1\b", stdout);
        }

        [Fact]
        public void PredictAllocatedBytes_HugeSingletonLargeAlignment_DoesNotPrematurelyOverflow()
        {
            if (!FlowtideMemoryAllocation.CanQueryAllocationSize)
            {
                return;
            }
            Assert.Equal(1_077_936_128, SpillMetadataBudget.PredictAllocatedBytes((1 << 30) + 1, 1 << 30));
        }
    }
}
