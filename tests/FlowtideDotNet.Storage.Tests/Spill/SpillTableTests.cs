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
using FlowtideDotNet.Storage.Spill;
using System.Buffers;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillTableTests
    {
        [Fact]
        public void LazyInit_DoublesFrom4KiBTo64KiB_ThenSplitsWithoutTombstonesAndMatchesActualNativeBytes()
        {
            using var streamMem = new StreamMemoryManager("spill_table_scale");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var table = new SpillTable(mem, budget))
            {
                Assert.Equal(0, table.AllocatedNativeBytes);
                Assert.Equal(0, streamMem.GetAllocatedMemory());

                var first = SpillTableEntry.Create(1, 1, SpillLocationKind.Chunk, 0, 0, 1024, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(table.TryUpsert(in first, out bool replaced, out _));
                Assert.False(replaced);
                Assert.Equal(1, table.SegmentCount);
                Assert.Equal(0, table.GlobalDepth);
                // Actual allocator-rounded native bytes match both budget.TotalBytes and StreamMemoryManager.
                Assert.Equal(streamMem.GetAllocatedMemory(), budget.TotalBytes);
                Assert.Equal(streamMem.GetAllocatedMemory(), table.AllocatedNativeBytes);

                const int preWaveKeys = 45_000;
                const int totalKeys = 50_000;
                for (long k = 2; k <= preWaveKeys; k++)
                {
                    var e = SpillTableEntry.Create(
                        pageId: k,
                        spillVersion: k * 10,
                        locationKind: SpillLocationKind.LocalTile,
                        location: (uint)(k % 1024),
                        offset: (uint)((k * 32) % SpillLayout.TileSizeBytes),
                        length: (uint)(100 + (k % 4000)),
                        recordClass: SpillRecordClass.Packed,
                        placementClass: SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in e, out bool r, out _));
                    Assert.False(r);
                }

                double preWaveBytesPerPage = (double)table.AllocatedNativeBytes / preWaveKeys;
                Assert.True(preWaveBytesPerPage <= 52.0, $"Unexpectedly high pre-wave native bytes/page: {preWaveBytesPerPage:F1}");

                for (long k = preWaveKeys + 1; k <= totalKeys; k++)
                {
                    var e = SpillTableEntry.Create(
                        pageId: k,
                        spillVersion: k * 10,
                        locationKind: SpillLocationKind.LocalTile,
                        location: (uint)(k % 1024),
                        offset: (uint)((k * 32) % SpillLayout.TileSizeBytes),
                        length: (uint)(100 + (k % 4000)),
                        recordClass: SpillRecordClass.Packed,
                        placementClass: SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in e, out bool r, out _));
                    Assert.False(r);
                }

                Assert.Equal(totalKeys, table.Count);
                Assert.True(table.SegmentCount >= 32, $"Expected multiple 64 KiB segments, got {table.SegmentCount}");
                Assert.True(table.GlobalDepth >= 5);
                Assert.Equal(streamMem.GetAllocatedMemory(), budget.TotalBytes);

                for (long k = 2; k <= totalKeys; k++)
                {
                    Assert.True(table.TryGet(k, out var got));
                    Assert.Equal(k * 10, got.SpillVersion);
                    Assert.Equal(SpillLocationKind.LocalTile, got.LocationKind);
                    Assert.Equal((uint)(k % 1024), got.Location);
                    Assert.Equal((uint)(100 + (k % 4000)), got.Length);
                }

                double postWaveBytesPerPage = (double)table.AllocatedNativeBytes / totalKeys;
                Assert.True(postWaveBytesPerPage <= 86.0, $"Unexpectedly high post-wave native bytes/page: {postWaveBytesPerPage:F1}");

                for (long k = 1; k <= totalKeys; k += 2)
                {
                    Assert.True(table.TryRemove(k, out var rem));
                    Assert.Equal(k, rem.PageId);
                }
                Assert.Equal(totalKeys / 2, table.Count);

                for (long k = 1; k <= totalKeys; k++)
                {
                    bool found = table.TryGet(k, out var got);
                    Assert.Equal(k % 2 == 0, found);
                    if (found)
                    {
                        Assert.Equal(k * 10, got.SpillVersion);
                    }
                }

                for (long k = 1; k <= totalKeys; k += 2)
                {
                    var e = SpillTableEntry.Create(k, k * 20, SpillLocationKind.RemoteBlob, 7, (uint)k, 512, SpillRecordClass.Packed, SpillPlacementClass.StagingBuffer);
                    Assert.True(table.TryUpsert(in e, out bool r, out _));
                    Assert.False(r);
                }
                Assert.Equal(totalKeys, table.Count);
                Assert.True(table.TryGet(1, out var reinserted));
                Assert.Equal(SpillLocationKind.RemoteBlob, reinserted.LocationKind);
                Assert.Equal(SpillPlacementClass.StagingBuffer, reinserted.PlacementClass);
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TryConditionalMove_EnforcesExactLocationAndVersionInvariant()
        {
            using var streamMem = new StreamMemoryManager("spill_table_cmove");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using var table = new SpillTable(mem, budget);

            var chunkEntry = SpillTableEntry.Create(42, 7, SpillLocationKind.Chunk, 3, 128, 4096, SpillRecordClass.Packed, SpillPlacementClass.Committing);
            Assert.True(table.TryUpsert(in chunkEntry, out _, out _));

            var tileEntry = SpillTableEntry.Create(42, 7, SpillLocationKind.LocalTile, 99, 64, 4096, SpillRecordClass.Packed, SpillPlacementClass.Committing);

            Assert.False(table.TryConditionalMove(42, 6, SpillLocationKind.Chunk, 3, 128, in tileEntry));
            Assert.False(table.TryConditionalMove(42, 7, SpillLocationKind.LocalTile, 3, 128, in tileEntry));
            Assert.False(table.TryConditionalMove(42, 7, SpillLocationKind.Chunk, 4, 128, in tileEntry));
            Assert.False(table.TryConditionalMove(42, 7, SpillLocationKind.Chunk, 3, 256, in tileEntry));

            Assert.True(table.TryConditionalMove(42, 7, SpillLocationKind.Chunk, 3, 128, in tileEntry));
            Assert.True(table.TryGet(42, out var moved));
            Assert.Equal(SpillLocationKind.LocalTile, moved.LocationKind);
            Assert.Equal(99u, moved.Location);
            Assert.Equal(64u, moved.Offset);

            Assert.False(table.TryConditionalMove(42, 7, SpillLocationKind.Chunk, 3, 128, in tileEntry));

            Assert.False(table.TryRemoveVersion(42, 6, out _));
            Assert.True(table.TryRemoveVersion(42, 7, out var removed));
            Assert.Equal(99u, removed.Location);
            Assert.Equal(0, table.Count);
        }

        [Fact]
        public void MetadataBudget_DistinguishesTemporaryDeclineFromPermanentSaturation_AndPreventsOverflowOrUnderflow()
        {
            // Overflow and underflow guards on SpillMetadataBudget.
            var smallBudget = new SpillMetadataBudget(limitBytes: 1024);
            Assert.True(smallBudget.TryReserveLive(512));
            Assert.Throws<SpillCapacityException>(() => smallBudget.TryReserveLive(long.MaxValue));
            Assert.Throws<SpillCapacityException>(() => smallBudget.TryReserveTransient(long.MaxValue));
            Assert.Equal(512, smallBudget.LiveBytes);
            Assert.Throws<ArgumentOutOfRangeException>(() => smallBudget.ReleaseLive(-1));
            Assert.Throws<InvalidOperationException>(() => smallBudget.ReleaseLive(1024));
            smallBudget.ReleaseLive(512);
            Assert.Equal(0, smallBudget.TotalBytes);

            using var streamMem = new StreamMemoryManager("spill_table_budget");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget(limitBytes: 12 * 1024 + 64);
            using var table = new SpillTable(mem, budget);

            for (long k = 0; k < 96; k++)
            {
                var e = SpillTableEntry.Create(k, 1, SpillLocationKind.Chunk, 0, (uint)k, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(table.TryUpsert(in e, out _, out _));
            }

            var update = SpillTableEntry.Create(0, 2, SpillLocationKind.Chunk, 1, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
            Assert.True(table.TryUpsert(in update, out bool replaced, out var prev));
            Assert.True(replaced);
            Assert.Equal(1, prev.SpillVersion);

            Assert.True(budget.TryReserveTransient(4096));
            var growKey = SpillTableEntry.Create(96, 1, SpillLocationKind.Chunk, 0, 96, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
            Assert.False(table.TryUpsert(in growKey, out _, out _));
            Assert.Equal(96, table.Count);

            budget.ReleaseTransient(4096);
            Assert.True(table.TryUpsert(in growKey, out _, out _));
            Assert.Equal(97, table.Count);

            for (long k = 97; k < 192; k++)
            {
                var e = SpillTableEntry.Create(k, 1, SpillLocationKind.Chunk, 0, (uint)k, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(table.TryUpsert(in e, out _, out _));
            }
            var overflowKey = SpillTableEntry.Create(192, 1, SpillLocationKind.Chunk, 0, 192, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
            Assert.Throws<SpillCapacityException>(() => table.TryUpsert(in overflowKey, out _, out _));
            Assert.Equal(192, table.Count);
        }

        [Fact]
        public void Clear_ReleasesSplitSegments_SurvivesCallbackExceptionAndDirectoryAllocFailure_AndRejectsReentrancy()
        {
            using var streamMem = new StreamMemoryManager("spill_table_clear_faults");
            var failingAlloc = new FailingMemoryAllocator(streamMem.CreateOperatorMemoryManager("spill"));
            var budget = new SpillMetadataBudget();
            using (var table = new SpillTable(failingAlloc, budget))
            {
                for (long k = 0; k < 2000; k++)
                {
                    var e = SpillTableEntry.Create(k, 1, SpillLocationKind.LocalTile, 1, (uint)k, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in e, out _, out _));
                }
                Assert.True(table.SegmentCount >= 2);

                // Reentrant mutation during ForEachEntry throws InvalidOperationException.
                Assert.Throws<InvalidOperationException>(() =>
                    table.ForEachEntry(e => table.TryRemove(e.PageId, out _)));

                // Mid-Clear callback throw must not lose entries, double-notify on retry, or desync Count.
                var notified = new HashSet<long>();
                int calls = 0;
                Assert.Throws<InvalidOperationException>(() =>
                    table.Clear(e =>
                    {
                        calls++;
                        if (calls == 1800)
                        {
                            throw new InvalidOperationException("Simulated callback failure");
                        }
                        Assert.True(notified.Add(e.PageId));
                    }, releaseNativeMemory: false));

                Assert.Equal(2000 - notified.Count, table.Count);

                table.Clear(e =>
                {
                    Assert.True(notified.Add(e.PageId), $"Entry {e.PageId} was double-notified on retry.");
                }, releaseNativeMemory: false);
                Assert.Equal(2000, notified.Count);
                Assert.Equal(0, table.Count);
                Assert.Equal(1, table.SegmentCount);
                Assert.Equal(0, table.GlobalDepth);

                // Re-split table, then fail replacement directory allocation during Clear -> table stays valid and disposes with 0 leak.
                for (long k = 0; k < 5000; k++)
                {
                    var e = SpillTableEntry.Create(k, 1, SpillLocationKind.LocalTile, 0, 0, 1, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in e, out _, out _));
                }
                Assert.True(table.SegmentCount > 1);

                failingAlloc.FailNextAllocation = true;
                Assert.Throws<InvalidOperationException>(() => table.Clear());
                Assert.Equal(0, table.Count);
                // Table remains routable even after directory shrink failure!
                var probe = SpillTableEntry.Create(99999, 1, SpillLocationKind.Chunk, 0, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(table.TryUpsert(in probe, out _, out _));
                Assert.True(table.TryGet(99999, out _));
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void Clear_CallbackFailure_PreservesLinearProbeChainsAndUpsertReplacement()
        {
            using var streamMem = new StreamMemoryManager("spill_table_clear_probe");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();

            // Colliding keys 6, 149, 155 hash to slot 0 of the initial 128-slot segment.
            using (var table = new SpillTable(mem, budget))
            {
                foreach (long key in new long[] { 6, 149, 155 })
                {
                    var entry = SpillTableEntry.Create(key, 1, SpillLocationKind.Chunk, 1, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in entry, out _, out _));
                }

                Assert.Throws<InvalidOperationException>(() => table.Clear(entry =>
                {
                    if (entry.PageId == 149)
                    {
                        throw new InvalidOperationException("Injected callback failure after one removal.");
                    }
                }));

                Assert.Equal(2, table.Count);
                Assert.False(table.TryGet(6, out _));
                Assert.True(table.TryGet(149, out _));
                Assert.True(table.TryGet(155, out _));

                var update = SpillTableEntry.Create(149, 2, SpillLocationKind.Chunk, 1, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                Assert.True(table.TryUpsert(in update, out bool replaced, out var previous));
                Assert.True(replaced);
                Assert.Equal(1, previous.SpillVersion);
                Assert.Equal(2, table.Count);

                Assert.True(table.TryRemove(155, out var removed));
                Assert.Equal(155, removed.PageId);
            }

            // Dense 90-key table across throw points 2..20 must keep every surviving key searchable.
            for (int throwAt = 2; throwAt <= 20; throwAt++)
            {
                using var table = new SpillTable(mem, budget);
                var allKeys = new HashSet<long>();
                for (long k = 0; k < 90; k++)
                {
                    var e = SpillTableEntry.Create(k, 1, SpillLocationKind.LocalTile, 1, (uint)k, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in e, out _, out _));
                    allKeys.Add(k);
                }

                var removed = new HashSet<long>();
                int calls = 0;
                Assert.Throws<InvalidOperationException>(() =>
                    table.Clear(e =>
                    {
                        if (++calls == throwAt)
                        {
                            throw new InvalidOperationException("Mid-clear failure");
                        }
                        removed.Add(e.PageId);
                    }, releaseNativeMemory: false));

                allKeys.ExceptWith(removed);
                Assert.Equal(allKeys.Count, table.Count);
                foreach (long k in allKeys)
                {
                    Assert.True(table.TryGet(k, out _), $"Key {k} unreachable after Clear throw at call {throwAt}.");
                }
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void Clear_SplitDirectoryReplacement_ReservesTransientNativeBytesBeforeAllocating()
        {
            using var streamMem = new StreamMemoryManager("spill_table_reset_transient");
            var budget = new SpillMetadataBudget();
            var allocator = new FailingMemoryAllocator(streamMem.CreateOperatorMemoryManager("spill"));
            using (var table = new SpillTable(allocator, budget))
            {
                for (int i = 0; i < 2000; i++)
                {
                    var entry = SpillTableEntry.Create(i, 1, SpillLocationKind.Chunk, 1, 0, 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in entry, out _, out _));
                }
                Assert.True(table.SegmentCount > 1);
                Assert.Equal(streamMem.GetAllocatedMemory(), budget.TotalBytes);

                long maxUnreserved = 0;
                allocator.AfterAllocate = () =>
                    maxUnreserved = Math.Max(maxUnreserved, streamMem.GetAllocatedMemory() - budget.TotalBytes);

                table.Clear();
                Assert.Equal(0, maxUnreserved);
                Assert.Equal(streamMem.GetAllocatedMemory(), budget.TotalBytes);
            }
            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void PeakLoad64KiBSegment_StaysUnder48BytesPerPage()
        {
            using var streamMem = new StreamMemoryManager("spill_table_slope");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var table = new SpillTable(mem, budget))
            {
                const int maxBeforeSplit = 1536;
                for (long k = 0; k < maxBeforeSplit; k++)
                {
                    var e = SpillTableEntry.Create(k, 1, SpillLocationKind.LocalTile, 0, (uint)k, 512, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in e, out _, out _));
                }

                Assert.Equal(1, table.SegmentCount);
                Assert.Equal(maxBeforeSplit, table.Count);
                double bytesPerPage = (double)table.AllocatedNativeBytes / table.Count;
                Assert.True(bytesPerPage <= 48.0, $"Expected <= 48 B/page at 0.75 peak load, got {bytesPerPage:F2} B/page");
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ConcurrentUpsertLookupConditionalMoveAndRemove_PreservesIntegrityWithZeroLeaks()
        {
            using var streamMem = new StreamMemoryManager("spill_table_concurrent");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var table = new SpillTable(mem, budget))
            {
                const int keySpace = 4096;
                const int workerCount = 6;
                const int iterations = 2500;

                var tasks = Enumerable.Range(0, workerCount).Select(workerId => Task.Run(() =>
                {
                    var rng = new Random(1000 + workerId);
                    for (int i = 0; i < iterations; i++)
                    {
                        long pageId = rng.Next(keySpace);
                        int op = i & 3;
                        if (op == 0)
                        {
                            var e = SpillTableEntry.Create(pageId, i + 1L, SpillLocationKind.Chunk, (uint)workerId, (uint)i, 256, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                            Assert.True(table.TryUpsert(in e, out _, out _));
                        }
                        else if (op == 1)
                        {
                            if (table.TryGet(pageId, out var cur) && cur.LocationKind == SpillLocationKind.Chunk)
                            {
                                var moved = SpillTableEntry.Create(pageId, cur.SpillVersion, SpillLocationKind.LocalTile, 7, 128, cur.Length, SpillRecordClass.Packed, cur.PlacementClass);
                                table.TryConditionalMove(pageId, cur.SpillVersion, cur.LocationKind, cur.Location, cur.Offset, in moved);
                            }
                        }
                        else if (op == 2)
                        {
                            table.TryGet(pageId, out _);
                        }
                        else
                        {
                            table.TryRemove(pageId, out _);
                        }
                    }
                })).ToArray();

                await Task.WhenAll(tasks);

                long remaining = table.Count;
                long removed = 0;
                for (long k = 0; k < keySpace; k++)
                {
                    if (table.TryRemove(k, out var e))
                    {
                        Assert.Equal(k, e.PageId);
                        removed++;
                    }
                }
                Assert.Equal(remaining, removed);
                Assert.Equal(0, table.Count);
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        private sealed unsafe class FailingMemoryAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            public bool FailNextAllocation { get; set; }
            public Action? AfterAllocate { get; set; }

            public FailingMemoryAllocator(IMemoryAllocator inner) => _inner = inner;

            public FlowtideMemory AllocateMemory(int size)
            {
                if (FailNextAllocation)
                {
                    FailNextAllocation = false;
                    throw new InvalidOperationException("Injected native allocation failure.");
                }
                var mem = _inner.AllocateMemory(size);
                AfterAllocate?.Invoke();
                return mem;
            }

            public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void Free(ref FlowtideMemory memory) => _inner.Free(ref memory);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);
        }
    }
}
