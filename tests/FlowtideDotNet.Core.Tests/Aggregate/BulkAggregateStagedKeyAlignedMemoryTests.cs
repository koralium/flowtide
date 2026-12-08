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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Core.Tests.Aggregate
{
    public class BulkAggregateStagedKeyAlignedMemoryTests
    {
        [Fact]
        public async Task SingleHotGroupDrainMustNotMaterializeItsEntireSpilledGeneration()
        {
            // Model a 256-page spilled generation in a real BEpsilonPageMerger streaming run and verify
            // draining the first key-aligned chunk never materializes the full generation into native memory.
            var dir = Path.Combine(Path.GetTempPath(), $"beps_key_aligned_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
                using var meter = new Meter($"beps_key_aligned_{Guid.NewGuid():N}");
                var allocator = new TrackingAllocator();
                using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
                {
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "t") }
                }, NullLoggerFactory.Instance, meter, "beps_key_aligned", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var client = manager.GetOrCreateClient("op");
                var store = await MultiJoinInputState.CreateWriter(
                    client, "pages", new List<int> { 0 }, 2, allocator, ephemeral: true, pageSizeBytes: 64 * 1024);

                var run = new List<BEpsilonBufferPageRef>(256);
                string payload = new string('x', 1024);
                for (int p = 0; p < 256; p++)
                {
                    var pageId = StoreSingleGroupPage(store, groupKey: 7L, rowsPerPage: 32, payload, allocator);
                    run.Add(new BEpsilonBufferPageRef(pageId, 0));
                }

                long storeBaseline = allocator.ActiveBytes;
                allocator.ResetPeak();
                try
                {
                    using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { run },
                        new[] { store },
                        columnCount: 2,
                        keyCol0: 0,
                        remainingCols: new[] { 1 },
                        keepZeroWeightTombstones: false,
                        allocator,
                        CancellationToken.None);

                    var res = await merger.ReadNextChunkAsync(
                        targetRows: 16,
                        alignChunksToKeyOrder: true,
                        alignKeyOrder: new[] { 0 },
                        CancellationToken.None);
                    try
                    {
                        Assert.NotNull(res.Chunk);
                        Assert.True(res.LastGroupContinues);
                    }
                    finally
                    {
                        res.Chunk?.Return();
                    }
                }
                finally
                {
                    await store.Tree.Clear();
                }

                long mergePeak = allocator.PeakBytes - storeBaseline;
                Assert.True(mergePeak <= 512 * 1024,
                    $"One-chunk streaming merge retained {mergePeak:N0} native bytes across 256 spilled pages; drain memory must stay bounded independently of generation size.");
                manager.Dispose();
                Assert.Equal(0L, allocator.ActiveBytes);
            }
            finally
            {
                if (Directory.Exists(dir)) Directory.Delete(dir, true);
            }
        }

        [Fact]
        public async Task ReadKeyAlignedSortedChunk_MultiPageSingleGroupDrainsInBoundedChunksAndClearsFlagAtEof()
        {
            var dir = Path.Combine(Path.GetTempPath(), $"beps_key_aligned_eof_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
                using var meter = new Meter($"beps_key_aligned_eof_{Guid.NewGuid():N}");
                using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
                {
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "t") }
                }, NullLoggerFactory.Instance, meter, "beps_key_aligned_eof", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var allocator = new TrackingAllocator();
                var client = manager.GetOrCreateClient("op");
                var store = await MultiJoinInputState.CreateWriter(
                    client, "pages", new List<int> { 0 }, 2, allocator, ephemeral: true, pageSizeBytes: 64 * 1024);

                var run = new List<BEpsilonBufferPageRef>(5);
                for (int p = 0; p < 5; p++)
                {
                    var pageId = StoreSingleGroupPage(store, groupKey: 7L, rowsPerPage: 16, new string('v', 64), allocator, startValOffset: p * 16);
                    run.Add(new BEpsilonBufferPageRef(pageId, 0));
                }

                var chunkCounts = new List<int>();
                var continuingFlags = new List<bool>();
                try
                {
                    using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { run },
                        new[] { store },
                        columnCount: 2,
                        keyCol0: 0,
                        remainingCols: new[] { 1 },
                        keepZeroWeightTombstones: false,
                        allocator,
                        CancellationToken.None);

                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(
                            targetRows: 16,
                            alignChunksToKeyOrder: true,
                            alignKeyOrder: new[] { 0 },
                            CancellationToken.None);
                        if (res.Chunk == null)
                        {
                            break;
                        }
                        try
                        {
                            chunkCounts.Add(res.Chunk.Count);
                            continuingFlags.Add(res.LastGroupContinues);
                        }
                        finally
                        {
                            res.Chunk.Return();
                        }
                    }
                }
                finally
                {
                    await store.Tree.Clear();
                }

                Assert.Equal(new[] { 32, 32, 16 }, chunkCounts);
                Assert.Equal(new[] { true, true, false }, continuingFlags);
                manager.Dispose();
                Assert.Equal(0L, allocator.ActiveBytes);
            }
            finally
            {
                if (Directory.Exists(dir)) Directory.Delete(dir, true);
            }
        }

        [Fact]
        public async Task ReadKeyAlignedSortedChunk_MultiColumnAndNullKeyBoundaries()
        {
            var dir = Path.Combine(Path.GetTempPath(), $"beps_key_aligned_null_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
                using var meter = new Meter($"beps_key_aligned_null_{Guid.NewGuid():N}");
                using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
                {
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "t") }
                }, NullLoggerFactory.Instance, meter, "beps_key_aligned_null", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var allocator = new TrackingAllocator();
                var client = manager.GetOrCreateClient("op");
                var store = await MultiJoinInputState.CreateWriter(
                    client, "pages", new List<int> { 0, 1 }, 3, allocator, ephemeral: true, pageSizeBytes: 64 * 1024);

                var pageData = new List<(long? k0, string? k1, long v)[]>
                {
                    new (long?, string?, long)[] { (null, null, 1), (null, null, 2), (null, "a", 3), (null, "a", 4) },
                    new (long?, string?, long)[] { (null, "a", 5), (null, "a", 6), (1, null, 7), (1, null, 8) },
                    new (long?, string?, long)[] { (1, null, 9), (1, "b", 10), (1, "b", 11) },
                };

                var run = new List<BEpsilonBufferPageRef>(pageData.Count);
                for (int p = 0; p < pageData.Count; p++)
                {
                    var pageId = StoreMultiKeyPage(store, pageData[p], allocator);
                    run.Add(new BEpsilonBufferPageRef(pageId, 0));
                }

                var keyOrder = new[] { 0, 1 };
                var chunkRowCounts = new List<int>();
                var chunkValues = new List<List<long>>();
                try
                {
                    using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { run },
                        new[] { store },
                        columnCount: 3,
                        keyCol0: 0,
                        remainingCols: new[] { 1, 2 },
                        keepZeroWeightTombstones: false,
                        allocator,
                        CancellationToken.None);

                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(
                            targetRows: 3,
                            alignChunksToKeyOrder: true,
                            alignKeyOrder: keyOrder,
                            CancellationToken.None);
                        if (res.Chunk == null)
                        {
                            break;
                        }
                        try
                        {
                            Assert.False(res.LastGroupContinues);
                            chunkRowCounts.Add(res.Chunk.Count);
                            var vals = new List<long>(res.Chunk.Count);
                            for (int i = 0; i < res.Chunk.Count; i++)
                            {
                                vals.Add(res.Chunk.EventBatchData.Columns[2].GetValueAt(i, default).AsLong);
                            }
                            chunkValues.Add(vals);
                        }
                        finally
                        {
                            res.Chunk.Return();
                        }
                    }
                }
                finally
                {
                    await store.Tree.Clear();
                }

                // Chunk 1: (null,null) x2 + (null,"a") x4 = 6 rows (vals 1..6)
                // Chunk 2: (1,null) x3 = 3 rows (vals 7..9)
                // Chunk 3: (1,"b") x2 = 2 rows (vals 10..11)
                Assert.Equal(new[] { 6, 3, 2 }, chunkRowCounts);
                Assert.Equal(new long[] { 1, 2, 3, 4, 5, 6 }, chunkValues[0]);
                Assert.Equal(new long[] { 7, 8, 9 }, chunkValues[1]);
                Assert.Equal(new long[] { 10, 11 }, chunkValues[2]);
                manager.Dispose();
                Assert.Equal(0L, allocator.ActiveBytes);
            }
            finally
            {
                if (Directory.Exists(dir)) Directory.Delete(dir, true);
            }
        }

        [Fact]
        public async Task ReadKeyAlignedSortedChunk_MidReadCancellationLeavesZeroNativeLeaks()
        {
            var dir = Path.Combine(Path.GetTempPath(), $"beps_key_aligned_cancel_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
                using var meter = new Meter($"beps_key_aligned_cancel_{Guid.NewGuid():N}");
                using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
                {
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "t") }
                }, NullLoggerFactory.Instance, meter, "beps_key_aligned_cancel", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var allocator = new TrackingAllocator();
                var client = manager.GetOrCreateClient("op");
                var store = await MultiJoinInputState.CreateWriter(
                    client, "pages", new List<int> { 0 }, 2, allocator, ephemeral: true, pageSizeBytes: 64 * 1024);

                var run = new List<BEpsilonBufferPageRef>(10);
                for (int p = 0; p < 10; p++)
                {
                    var pageId = StoreSingleGroupPage(store, groupKey: 7L, rowsPerPage: 16, new string('c', 256), allocator, startValOffset: p * 16);
                    run.Add(new BEpsilonBufferPageRef(pageId, 0));
                }

                using var cts = new CancellationTokenSource();
                try
                {
                    using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { run },
                        new[] { store },
                        columnCount: 2,
                        keyCol0: 0,
                        remainingCols: new[] { 1 },
                        keepZeroWeightTombstones: false,
                        allocator,
                        cts.Token);

                    // Read first chunk cleanly, then cancel before advancing to the next pages.
                    var first = await merger.ReadNextChunkAsync(16, alignChunksToKeyOrder: true, alignKeyOrder: new[] { 0 }, cts.Token);
                    Assert.NotNull(first.Chunk);
                    first.Chunk!.Return();

                    cts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    {
                        await merger.ReadNextChunkAsync(16, alignChunksToKeyOrder: true, alignKeyOrder: new[] { 0 }, cts.Token);
                    });
                }
                finally
                {
                    await store.Tree.Clear();
                }

                manager.Dispose();
                Assert.Equal(0L, allocator.ActiveBytes);
            }
            finally
            {
                if (Directory.Exists(dir)) Directory.Delete(dir, true);
            }
        }

        private static long StoreSingleGroupPage(
            MultiJoinTreeWriter store,
            long groupKey,
            int rowsPerPage,
            string payload,
            IMemoryAllocator allocator,
            int startValOffset = 0)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var wMem = allocator.AllocateMemory(rowsPerPage * sizeof(int));
            var wSpan = MemoryMarshal.Cast<byte, int>(wMem.Span);
            for (int r = 0; r < rowsPerPage; r++)
            {
                c0.Add(new Int64Value(groupKey));
                c1.Add(new StringValue($"{startValOffset + r:D6}_{payload}"));
                wSpan[r] = 1;
            }
            var keys = new ColumnKeyStorageContainer(2, new EventBatchData(new IColumn[] { c0, c1 }), rowsPerPage);
            var vals = new MultiJoinWeightContainer(wMem, rowsPerPage, allocator);
            return store.Staging.StoreBufferPageDirect(keys, vals);
        }

        private static long StoreMultiKeyPage(
            MultiJoinTreeWriter store,
            (long? k0, string? k1, long v)[] rows,
            IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var c2 = Column.Create(allocator);
            var wMem = allocator.AllocateMemory(rows.Length * sizeof(int));
            var wSpan = MemoryMarshal.Cast<byte, int>(wMem.Span);
            for (int r = 0; r < rows.Length; r++)
            {
                if (rows[r].k0.HasValue) c0.Add(new Int64Value(rows[r].k0!.Value));
                else c0.Add(NullValue.Instance);
                if (rows[r].k1 is string k1Str) c1.Add(new StringValue(k1Str));
                else c1.Add(NullValue.Instance);
                c2.Add(new Int64Value(rows[r].v));
                wSpan[r] = 1;
            }
            var keys = new ColumnKeyStorageContainer(3, new EventBatchData(new IColumn[] { c0, c1, c2 }), rows.Length);
            var vals = new MultiJoinWeightContainer(wMem, rows.Length, allocator);
            return store.Staging.StoreBufferPageDirect(keys, vals);
        }

        private sealed class TrackingAllocator : IMemoryAllocator
        {
            private long _activeBytes;
            private long _peakBytes;
            public long ActiveBytes => Volatile.Read(ref _activeBytes);
            public long PeakBytes => Volatile.Read(ref _peakBytes);
            public void ResetPeak() => Volatile.Write(ref _peakBytes, Volatile.Read(ref _activeBytes));

            private void AddBytes(long delta)
            {
                long next = Interlocked.Add(ref _activeBytes, delta);
                long cur;
                while (next > (cur = Volatile.Read(ref _peakBytes)))
                {
                    if (Interlocked.CompareExchange(ref _peakBytes, next, cur) == cur)
                    {
                        break;
                    }
                }
            }

            public IMemoryOwner<byte> Allocate(int size, int alignment) => GlobalMemoryManager.Instance.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => GlobalMemoryManager.Instance.Realloc(memory, size, alignment);

            public void RegisterAllocationToMetrics(int size) => AddBytes(size);

            public void RegisterFreeToMetrics(int size) => AddBytes(-size);

            public FlowtideMemory AllocateMemory(int size)
            {
                var mem = ((IMemoryAllocator)GlobalMemoryManager.Instance).AllocateMemory(size);
                AddBytes(mem.Length);
                return mem;
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                int oldLen = memory.Length;
                ((IMemoryAllocator)GlobalMemoryManager.Instance).Realloc(ref memory, size);
                AddBytes(memory.Length - oldLen);
            }

            public void Free(ref FlowtideMemory memory)
            {
                int oldLen = memory.Length;
                ((IMemoryAllocator)GlobalMemoryManager.Instance).Free(ref memory);
                AddBytes(-oldLen);
            }
        }
    }
}
