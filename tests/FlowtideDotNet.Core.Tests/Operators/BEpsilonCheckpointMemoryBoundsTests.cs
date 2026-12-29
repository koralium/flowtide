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
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Runtime.InteropServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonCheckpointMemoryBoundsTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), $"ft_beps_mem_{Guid.NewGuid():N}");
        private StateManagerSync<object>? _stateManager;
        private FileCachePersistentStorage? _persistentStorage;
        private Meter? _meter;
        private StreamMemoryManager? _streamMemory;
        private OperatorMemoryManager? _allocator;

        public async Task InitializeAsync()
        {
            Directory.CreateDirectory(_directory);
            _persistentStorage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "p") });
            _meter = new Meter($"beps_mem_{Guid.NewGuid():N}");
            _streamMemory = new StreamMemoryManager($"beps_mem_{Guid.NewGuid():N}");
            _allocator = new OperatorMemoryManager("beps_mem", "op1", _meter, _streamMemory);
            _stateManager = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = _persistentStorage,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024
                },
                NullLoggerFactory.Instance,
                _meter,
                "beps_mem_test",
                GlobalMemoryManager.Instance);
            await _stateManager.InitializeAsync();
        }

        public async Task DisposeAsync()
        {
            _stateManager?.Dispose();
            _persistentStorage?.Dispose();
            _meter?.Dispose();
            if (Directory.Exists(_directory))
            {
                try { Directory.Delete(_directory, true); } catch { }
            }
            await Task.CompletedTask;
        }

        private static EventBatchWeighted CreateWideBatch(
            IReadOnlyList<(long Key, string Payload, int Weight)> rows,
            IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                c1.Add(new StringValue(rows[i].Payload));
                weights.Add(rows[i].Weight);
                iterations.Add(0);
            }
            var batch = new EventBatchWeighted(weights, iterations, new EventBatchData([c0, c1]));
            batch.Rent(1);
            return batch;
        }

        private static BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>
            CreateSortedBufferPage(IReadOnlyList<(long Key, string Payload, int Weight)> rows, IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var wMem = allocator.AllocateMemory(rows.Count * sizeof(int));
            var wSpan = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(wMem.Span);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                c1.Add(new StringValue(rows[i].Payload));
                wSpan[i] = rows[i].Weight;
            }
            var keys = new ColumnKeyStorageContainer(2, new EventBatchData([c0, c1]), rows.Count);
            var vals = new MultiJoinWeightContainer(wMem, rows.Count, allocator);
            var leaf = new LeafNode<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>(1, keys, vals);
            return new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>(leaf, keys, vals);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void ReadNextChunk_WideRows_HonorsMaxPageBytes_AndSplitsAlignedWideKeyGroups(bool alignToKey)
        {
            using var opStreamMem = new StreamMemoryManager($"beps_wide_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_wide", "op", _meter!, opStreamMem);

            // 60 rows x ~2 KiB across 2 pages; alignToKey=true shares key=7 to verify 2*maxPageBytes continuation splitting.
            var page1Rows = new List<(long, string, int)>(30);
            var page2Rows = new List<(long, string, int)>(30);
            var expected = new Dictionary<(long, string), int>();
            for (int i = 0; i < 60; i++)
            {
                long k = alignToKey ? 7L : i;
                string payload = $"row-{i:D4}-" + new string((char)('a' + (i % 26)), 2048);
                if ((i & 1) == 0) page1Rows.Add((k, payload, 1));
                else page2Rows.Add((k, payload, 1));
                expected[(k, payload)] = 1;
            }

            var p1 = CreateSortedBufferPage(page1Rows, opAlloc);
            var p2 = CreateSortedBufferPage(page2Rows, opAlloc);
            var pages = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> { p1, p2 };

            const int maxChunkBytes = 16 * 1024;
            var actual = new Dictionary<(long, string), int>();
            var dv = new DataValueContainer();
            int chunkCount = 0;
            bool sawContinuation = false;

            using (var merger = new BEpsilonPageMerger(pages, null, columnCount: 2, keyCol0: 0, remainingCols: new[] { 1 }, keepZeroWeightTombstones: false, opAlloc))
            {
                while (true)
                {
                    var res = merger.ReadNextChunk(targetRows: 4096, alignChunksToKeyOrder: alignToKey, alignKeyOrder: new[] { 0 }, maxPageBytes: maxChunkBytes);
                    if (res.Chunk == null && res.CanceledRows == 0)
                    {
                        break;
                    }
                    if (res.LastGroupContinues)
                    {
                        sawContinuation = true;
                    }
                    if (res.Chunk != null)
                    {
                        try
                        {
                            chunkCount++;
                            long chunkBytes = res.Chunk.EventBatchData.GetByteSize();
                            long expectedLimit = alignToKey ? maxChunkBytes * 2L : maxChunkBytes + 512L;
                            Assert.True(chunkBytes <= expectedLimit,
                                $"Chunk {chunkCount} exceeded bounded byte limit: {chunkBytes} bytes (limit {expectedLimit}, cap {maxChunkBytes}, align={alignToKey}).");
                            for (int r = 0; r < res.Chunk.Count; r++)
                            {
                                res.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                                long k = dv.AsLong;
                                res.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                                string v = dv.AsString.ToString();
                                actual[(k, v)] = (actual.TryGetValue((k, v), out int cur) ? cur : 0) + res.Chunk.Weights[r];
                            }
                        }
                        finally
                        {
                            res.Chunk.Return();
                        }
                    }
                }
            }

            Assert.True(chunkCount >= 3, $"Expected byte cap to split 120 KiB of wide rows into multiple chunks, got {chunkCount}.");
            if (alignToKey)
            {
                Assert.True(sawContinuation, "Expected wide aligned key group exceeding 2*maxPageBytes to set LastGroupContinues=true.");
            }
            Assert.Equal(expected, actual);
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_ManyTinyPartialPages_ChargesPerPageOverheadFloorAgainstMergeBudget()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_tiny_pages_{Guid.NewGuid():N}");
            var budget = Assert.IsAssignableFrom<IStreamMergeMemoryBudget>(client);
            using var opStreamMem = new StreamMemoryManager($"beps_tiny_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_tiny", "op_merge", _meter!, opStreamMem);

            const int bufferPageTargetBytes = 128 * 1024;
            const long baseDirectBytes = 32L * bufferPageTargetBytes; // 4 MiB
            const int tinyPageCount = 300; // 300 * 16 KiB floor = 4.8 MiB > 4 MiB even though logical ByteSize is tiny

            await using (var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"beps_tiny_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: bufferPageTargetBytes,
                TaskScheduler.Default))
            {
                // Spill 300 tiny 1-row direct pages into the stage's buffer store via direct root flushes.
                for (int i = 0; i < tinyPageCount; i++)
                {
                    var batch = CreateWideBatch(new[] { ((long)i, $"v{i}", 1) }, opAlloc);
                    try
                    {
                        stage.AddBatch(batch, batch.EventBatchData.GetByteSize() + sizeof(int));
                    }
                    finally
                    {
                        batch.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, opAlloc, CancellationToken.None);
                }

                var stolen = new List<BEpsilonWorkItem>();
                var probeCol = Column.Create(opAlloc);
                probeCol.Add(new Int64Value(0));
                var probe = new EventBatchData([probeCol]);
                try
                {
                    Assert.True(stage.TryStealOverlappingBuckets(probe, new[] { 0 }, new[] { 0 }, new DataValueContainer(), stolen, out bool fullFlush, out Task? wait));
                    Assert.False(fullFlush);
                    Assert.Null(wait);
                }
                finally
                {
                    probe.Dispose();
                }

                var pages = new List<BEpsilonBufferPageRef>(tinyPageCount);
                long logicalBytes = 0;
                foreach (var s in stolen)
                {
                    pages.AddRange(s.Pages);
                    logicalBytes += s.ByteSize;
                    stage.ReleaseInFlightBytes(s.ByteSize);
                }

                Assert.Equal(tinyPageCount, pages.Count);
                Assert.True(logicalBytes < baseDirectBytes, $"Expected logical bytes ({logicalBytes}) < baseDirectBytes ({baseDirectBytes}).");

                // Exhaust merge budget so 300 * 16 KiB floor falls back to Pass-1 compaction.
                long fullBudget = budget.MergeMemoryBudgetBytes;
                Assert.True(budget.TryAcquireMergeMemory(fullBudget));
                try
                {
                    int seenRows = 0;
                    await stage.DrainWorkItemDirectAsync(
                        new BEpsilonWorkItem(pages, tinyPageCount, logicalBytes),
                        (chunk, ct) =>
                        {
                            seenRows += chunk.Count;
                            return Task.CompletedTask;
                        },
                        opAlloc,
                        CancellationToken.None);

                    Assert.Equal(tinyPageCount, seenRows);
                    Assert.True(stage.Pass1CompactionCountForTests >= 1,
                        "Expected 300 tiny partial pages under exhausted merge budget to fall back to Pass-1 compaction.");
                }
                finally
                {
                    budget.ReleaseMergeMemory(fullBudget);
                }
                Assert.Equal(0L, budget.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ResetForNextWatermark_ReleasesBufferStoreTemporaryNativeAllocations()
        {
            // Isolated StateManagerSync to measure buffer-store FileCacheBufferWriter allocations.
            var dir = Path.Combine(_directory, "reset_temp");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"beps_reset_{Guid.NewGuid():N}");
            using var smMem = new StreamMemoryManager($"beps_reset_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = persist,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024,
                    // Legacy FileCacheBufferWriter temporary-buffer retention path.
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = false }
                },
                NullLoggerFactory.Instance,
                meter,
                "beps_reset_test",
                smMem);
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient("beps_reset_client");
            using var opMem = new StreamMemoryManager($"beps_reset_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_reset", "op", meter, opMem);

            await using var stage = new BEpsilonTreeStage(
                client,
                opAlloc,
                new List<int> { 0 },
                columnCount: 2,
                "beps_reset_stage",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 64 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 64 * 1024,
                TaskScheduler.Default);

            // Spill a wide batch (~128 KiB) so FileCacheBufferWriter grows a substantial native buffer.
            var rows = new List<(long, string, int)>(64);
            string big = new string('x', 2048);
            for (int i = 0; i < 64; i++)
            {
                rows.Add((i, big + i, 1));
            }
            var batch = CreateWideBatch(rows, opAlloc);
            try
            {
                stage.AddBatch(batch, batch.EventBatchData.GetByteSize() + rows.Count * sizeof(int));
            }
            finally
            {
                batch.Return();
            }
            var plan = stage.DetachLiveBatchesToPlan();
            plan.DirectLeafFallback = true;
            await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, opAlloc, CancellationToken.None);

            var channel = BEpsilonTreeStage.CreateContinuousChunkChannel();
            var producer = stage.RunContinuousElevatorProducerAsync(channel.Writer, opAlloc, CancellationToken.None);
            int totalDrained = 0;
            await foreach (var item in channel.Reader.ReadAllAsync())
            {
                if (item.Chunk != null)
                {
                    totalDrained += item.Chunk.Count;
                    item.Chunk.Return();
                }
                if (item.ReleaseBytes > 0)
                {
                    stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
            }
            await producer;
            Assert.Equal(64, totalDrained);

            // FileCacheBufferWriter retains native memory in opMem until ResetForNextWatermark().
            long allocBeforeReset = opMem.GetAllocatedMemory();
            Assert.True(allocBeforeReset >= 32 * 1024,
                $"Expected FileCacheBufferWriter to retain native buffer before ResetForNextWatermark, saw {allocBeforeReset} bytes.");

            stage.ResetForNextWatermark();

            Assert.Equal(0L, opMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task WatermarkDrain_DisablesLookaheadDoubleBuffering_SoOnlyOneBucketIsInFlightAtOnce()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_nolook_{Guid.NewGuid():N}");
            using var opStreamMem = new StreamMemoryManager($"beps_nolook_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_nolook", "op", _meter!, opStreamMem);

            await using var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"beps_nolook_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 64 * 1024,
                TaskScheduler.Default,
                emitChunkRows: 4);

            // Stage 3 separate direct buckets, each with 20 wide rows (>4 KiB/bucket -> unambiguous exact InFlightBytes check).
            // Start keys at 1000 so all 3 buckets use identical Int16 IntegerColumn storage width.
            long singleBucketBytes = 0;
            for (int b = 0; b < 3; b++)
            {
                var rows = new List<(long, string, int)>(20);
                for (int r = 0; r < 20; r++)
                {
                    rows.Add((1000L + b * 100L + r, $"b{b}-r{r:D2}-" + new string('v', 200), 1));
                }
                var batch = CreateWideBatch(rows, opAlloc);
                try
                {
                    stage.AddBatch(batch, batch.EventBatchData.GetByteSize() + rows.Count * sizeof(int));
                }
                finally
                {
                    batch.Return();
                }
                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: b == 2, opAlloc, CancellationToken.None);
                if (b == 0)
                {
                    singleBucketBytes = stage.TotalBufferedBytes;
                }
            }

            Assert.True(singleBucketBytes >= 4096, $"Expected >4 KiB per bucket so lookahead check is unambiguous, got {singleBucketBytes}.");
            long totalBefore = stage.TotalBufferedBytes;
            Assert.Equal(singleBucketBytes * 3, totalBefore);

            var channel = BEpsilonTreeStage.CreateContinuousChunkChannel();
            var notifyingWriter = new NotifyingChannelWriter<BEpsilonChunkResult>(channel.Writer);
            var producer = stage.RunContinuousElevatorProducerAsync(notifyingWriter, opAlloc, CancellationToken.None);

            // Wait deterministically until the producer blocks on a full 2-slot channel (zero sleep polling).
            await notifyingWriter.BlockedOnFull.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(2, channel.Reader.Count);

            // Watermark mode disables lookahead so exactly one bucket is in flight and the other two stay on disk.
            Assert.Equal(singleBucketBytes, stage.InFlightBytes);
            Assert.Equal(totalBefore - singleBucketBytes, stage.TotalBufferedBytes);

            int rowsDrained = 0;
            await foreach (var item in channel.Reader.ReadAllAsync())
            {
                if (item.Chunk != null)
                {
                    rowsDrained += item.Chunk.Count;
                    item.Chunk.Return();
                }
                if (item.ReleaseBytes > 0)
                {
                    stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
            }
            await producer;
            Assert.Equal(60, rowsDrained);
            stage.ResetForNextWatermark();
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReadNextChunk_AlignedWideKeyGroup_DoesNotOvershoot2xMaxPageBytes(bool useAsyncApi)
        {
            using var opStreamMem = new StreamMemoryManager($"beps_align_cap_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_align_cap", "op", _meter!, opStreamMem);

            // Case 1: 10 KiB row followed by 40 KiB same-key row (cap 16 KiB -> maxAlign 32 KiB).
            var p1 = CreateSortedBufferPage(new[] { (7L, "a-" + new string('x', 10 * 1024), 1) }, opAlloc);
            var p2 = CreateSortedBufferPage(new[] { (7L, "b-" + new string('y', 40 * 1024), 1) }, opAlloc);
            var pages = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> { p1, p2 };
            const int maxPageBytes = 16 * 1024;
            const long maxAlignBytes = 2L * maxPageBytes;

            using (var merger = new BEpsilonPageMerger(pages, null, columnCount: 2, keyCol0: 0, remainingCols: new[] { 1 }, keepZeroWeightTombstones: false, opAlloc))
            {
                var first = useAsyncApi
                    ? await merger.ReadNextChunkAsync(4096, true, new[] { 0 }, CancellationToken.None, maxPageBytes)
                    : merger.ReadNextChunk(4096, true, new[] { 0 }, maxPageBytes);
                try
                {
                    Assert.NotNull(first.Chunk);
                    Assert.True(first.LastGroupContinues, "Wide following same-key row must be carried to keep Chunk 1 <= 2*maxPageBytes.");
                    Assert.True(first.Chunk!.EventBatchData.GetByteSize() <= maxAlignBytes,
                        $"Chunk 1 exceeded 2*maxPageBytes ({maxAlignBytes}): got {first.Chunk.EventBatchData.GetByteSize()} bytes.");
                }
                finally
                {
                    first.Chunk?.Return();
                }

                var second = useAsyncApi
                    ? await merger.ReadNextChunkAsync(4096, true, new[] { 0 }, CancellationToken.None, maxPageBytes)
                    : merger.ReadNextChunk(4096, true, new[] { 0 }, maxPageBytes);
                try
                {
                    Assert.NotNull(second.Chunk);
                    Assert.Equal(1, second.Chunk!.Count);
                    Assert.False(second.LastGroupContinues);
                }
                finally
                {
                    second.Chunk?.Return();
                }
            }

            // Case 2: Four 15 KiB rows sharing alignment key 7 (each individually fits cap; 3 rows would exceed 32 KiB).
            var q1 = CreateSortedBufferPage(new[] { (7L, "a" + new string('x', 15 * 1024), 1), (7L, "c" + new string('x', 15 * 1024), 1) }, opAlloc);
            var q2 = CreateSortedBufferPage(new[] { (7L, "b" + new string('x', 15 * 1024), 1), (7L, "d" + new string('x', 15 * 1024), 1) }, opAlloc);
            var pages2 = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> { q1, q2 };
            int totalRows = 0;
            using (var merger = new BEpsilonPageMerger(pages2, null, columnCount: 2, keyCol0: 0, remainingCols: new[] { 1 }, keepZeroWeightTombstones: false, opAlloc))
            {
                bool firstChunk = true;
                while (true)
                {
                    var res = useAsyncApi
                        ? await merger.ReadNextChunkAsync(4096, true, new[] { 0 }, CancellationToken.None, maxPageBytes)
                        : merger.ReadNextChunk(4096, true, new[] { 0 }, maxPageBytes);
                    if (res.Chunk == null && res.CanceledRows == 0)
                    {
                        break;
                    }
                    try
                    {
                        Assert.NotNull(res.Chunk);
                        long bytes = res.Chunk!.EventBatchData.GetByteSize();
                        Assert.True(bytes <= maxAlignBytes,
                            $"Aligned chunk of individually fitting rows exceeded 2*maxPageBytes ({maxAlignBytes}): got {bytes} bytes ({res.Chunk.Count} rows).");
                        if (firstChunk)
                        {
                            Assert.True(res.LastGroupContinues);
                            firstChunk = false;
                        }
                        totalRows += res.Chunk.Count;
                    }
                    finally
                    {
                        res.Chunk?.Return();
                    }
                }
            }
            Assert.Equal(4, totalRows);
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        private static long StoreBufferPageRows(
            MultiJoinTreeWriter store,
            IReadOnlyList<(long Key, string Payload, int Weight)> rows,
            IMemoryAllocator allocator,
            out long byteSize)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var wMem = allocator.AllocateMemory(rows.Count * sizeof(int));
            var wSpan = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(wMem.Span);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                c1.Add(new StringValue(rows[i].Payload));
                wSpan[i] = rows[i].Weight;
            }
            var data = new EventBatchData([c0, c1]);
            byteSize = data.GetByteSize() + rows.Count * sizeof(int);
            var keys = new ColumnKeyStorageContainer(2, data, rows.Count);
            var vals = new MultiJoinWeightContainer(wMem, rows.Count, allocator);
            return store.Staging.StoreBufferPageDirect(keys, vals);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReadNextChunkAsync_GenuineStreaming_EnforcesByteCap_AlignedCarry_AndZeroNativeMemory(bool alignToKey)
        {
            var client = _stateManager!.GetOrCreateClient($"beps_stream_cap_{Guid.NewGuid():N}");
            using var opStreamMem = new StreamMemoryManager($"beps_stream_cap_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_stream_cap", "op", _meter!, opStreamMem);
            var store = await MultiJoinInputState.CreateWriter(
                client, $"stream_pages_{Guid.NewGuid():N}", new List<int> { 0 }, 2, opAlloc, ephemeral: true, pageSizeBytes: 64 * 1024);

            try
            {
                const int maxPageBytes = 16 * 1024;
                const long maxAlignBytes = 2L * maxPageBytes;
                var expected = new Dictionary<(long, string), int>();
                var run0 = new List<BEpsilonBufferPageRef>();
                var run1 = new List<BEpsilonBufferPageRef>();

                if (alignToKey)
                {
                    // Multi-page runs sharing key=7 with 15 KiB rows and a 40 KiB wide row across page retirements.
                    var r0p0 = new[] { (7L, "a" + new string('x', 15 * 1024), 1), (7L, "c" + new string('x', 15 * 1024), 1) };
                    var r0p1 = new[] { (7L, "e" + new string('x', 10 * 1024), 1), (7L, "g" + new string('y', 40 * 1024), 1) };
                    var r1p0 = new[] { (7L, "b" + new string('x', 15 * 1024), 1), (7L, "d" + new string('x', 15 * 1024), 1) };
                    var r1p1 = new[] { (7L, "f" + new string('x', 15 * 1024), 1), (8L, "h" + new string('z', 10 * 1024), 1) };
                    foreach (var row in r0p0.Concat(r0p1).Concat(r1p0).Concat(r1p1))
                    {
                        expected[(row.Item1, row.Item2)] = 1;
                    }
                    run0.Add(new BEpsilonBufferPageRef(StoreBufferPageRows(store, r0p0, opAlloc, out long b0), 0, b0, r0p0.Length));
                    run0.Add(new BEpsilonBufferPageRef(StoreBufferPageRows(store, r0p1, opAlloc, out long b1), 0, b1, r0p1.Length));
                    run1.Add(new BEpsilonBufferPageRef(StoreBufferPageRows(store, r1p0, opAlloc, out long b2), 0, b2, r1p0.Length));
                    run1.Add(new BEpsilonBufferPageRef(StoreBufferPageRows(store, r1p1, opAlloc, out long b3), 0, b3, r1p1.Length));
                }
                else
                {
                    for (int p = 0; p < 3; p++)
                    {
                        var page0 = new List<(long, string, int)>();
                        var page1 = new List<(long, string, int)>();
                        for (int i = 0; i < 6; i++)
                        {
                            long k0 = p * 20L + i * 2;
                            long k1 = k0 + 1;
                            string v0 = $"r0-{k0:D4}-" + new string('a', 3 * 1024);
                            string v1 = $"r1-{k1:D4}-" + new string('b', 3 * 1024);
                            page0.Add((k0, v0, 1));
                            page1.Add((k1, v1, 1));
                            expected[(k0, v0)] = 1;
                            expected[(k1, v1)] = 1;
                        }
                        run0.Add(new BEpsilonBufferPageRef(StoreBufferPageRows(store, page0, opAlloc, out long b0), 0, b0, page0.Count));
                        run1.Add(new BEpsilonBufferPageRef(StoreBufferPageRows(store, page1, opAlloc, out long b1), 0, b1, page1.Count));
                    }
                }

                var actual = new Dictionary<(long, string), int>();
                var dv = new DataValueContainer();
                int chunks = 0;
                bool sawContinuation = false;

                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                    new[] { store },
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: false,
                    opAlloc,
                    CancellationToken.None))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(4096, alignToKey, new[] { 0 }, CancellationToken.None, maxPageBytes);
                        if (res.Chunk == null && res.CanceledRows == 0)
                        {
                            break;
                        }
                        if (res.LastGroupContinues)
                        {
                            sawContinuation = true;
                        }
                        if (res.Chunk != null)
                        {
                            try
                            {
                                chunks++;
                                long bytes = res.Chunk.EventBatchData.GetByteSize();
                                if (res.Chunk.Count > 1)
                                {
                                    long limit = alignToKey ? maxAlignBytes : maxPageBytes + 512L;
                                    Assert.True(bytes <= limit,
                                        $"Streaming chunk {chunks} exceeded limit ({limit}): got {bytes} bytes ({res.Chunk.Count} rows, align={alignToKey}).");
                                }
                                for (int r = 0; r < res.Chunk.Count; r++)
                                {
                                    res.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                                    long k = dv.AsLong;
                                    res.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                                    string v = dv.AsString.ToString();
                                    actual[(k, v)] = (actual.TryGetValue((k, v), out int cur) ? cur : 0) + res.Chunk.Weights[r];
                                }
                            }
                            finally
                            {
                                res.Chunk.Return();
                            }
                        }
                    }
                }

                Assert.True(chunks >= 4, $"Expected streaming byte cap to split into >=4 chunks, got {chunks}.");
                if (alignToKey)
                {
                    Assert.True(sawContinuation, "Expected aligned streaming merge to emit LastGroupContinues=true.");
                }
                Assert.Equal(expected, actual);
            }
            finally
            {
                await store.Tree.Clear();
                store.Staging.ClearBufferTempAllocations();
            }

            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(120 * 1024)]
        [InlineData(0)]
        public void ReadNextChunk_SingleCursorWidePage_WithSourcePageRefs_EnforcesMaxPageBytes(long declaredRefBytes)
        {
            using var opStreamMem = new StreamMemoryManager($"beps_single_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_single", "op", _meter!, opStreamMem);

            var rows = new List<(long, string, int)>(60);
            for (int i = 0; i < 60; i++)
            {
                rows.Add((i, $"single-{i:D4}-" + new string('s', 2048), 1));
            }
            var page = CreateSortedBufferPage(rows, opAlloc);
            var pages = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> { page };
            var refs = new[] { new BEpsilonBufferPageRef(1, 0, declaredRefBytes, rows.Count) };

            const int maxPageBytes = 16 * 1024;
            int chunks = 0;
            int totalRows = 0;
            using (var merger = new BEpsilonPageMerger(pages, null, columnCount: 2, keyCol0: 0, remainingCols: new[] { 1 }, keepZeroWeightTombstones: false, opAlloc, refs))
            {
                while (true)
                {
                    var res = merger.ReadNextChunk(targetRows: 4096, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, maxPageBytes: maxPageBytes);
                    if (res.Chunk == null && res.CanceledRows == 0)
                    {
                        break;
                    }
                    try
                    {
                        Assert.NotNull(res.Chunk);
                        chunks++;
                        totalRows += res.Chunk!.Count;
                        Assert.True(res.Chunk.EventBatchData.GetByteSize() <= maxPageBytes + 512L,
                            $"Single-page fast-path must not bypass maxPageBytes={maxPageBytes} when refBytes={declaredRefBytes}.");
                    }
                    finally
                    {
                        res.Chunk?.Return();
                    }
                }
            }
            Assert.Equal(60, totalRows);
            Assert.True(chunks >= 5);
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ReadNextChunk_MoreThan128Pages_WidePayloads_EnforcesByteCap()
        {
            using var opStreamMem = new StreamMemoryManager($"beps_160p_wide_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_160p_wide", "op", _meter!, opStreamMem);

            const int pageCount = 160;
            const int maxPageBytes = 16 * 1024;
            var pages = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(pageCount);
            var refs = new List<BEpsilonBufferPageRef>(pageCount);
            for (int p = 0; p < pageCount; p++)
            {
                bool wideSlot = p >= 140;
                long baseKey = wideSlot ? (1L << 50) + p * 2L : p * 2L;
                string payload = wideSlot ? new string('W', 8 * 1024) : $"s{p}";
                var page = CreateSortedBufferPage(new[] { (baseKey, payload + "-a", 1), (baseKey + 1, payload + "-b", 1) }, opAlloc);
                long sz = page.Keys._data.GetByteSize() + 2 * sizeof(int);
                pages.Add(page);
                refs.Add(new BEpsilonBufferPageRef(p + 1, 0, sz, 2));
            }

            int totalRows = 0;
            int chunkCount = 0;
            using (var merger = new BEpsilonPageMerger(pages, null, columnCount: 2, keyCol0: 0, remainingCols: new[] { 1 }, keepZeroWeightTombstones: false, opAlloc, refs))
            {
                while (true)
                {
                    var res = merger.ReadNextChunk(targetRows: 4096, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, maxPageBytes: maxPageBytes);
                    if (res.Chunk == null && res.CanceledRows == 0)
                    {
                        break;
                    }
                    try
                    {
                        chunkCount++;
                        totalRows += res.Chunk!.Count;
                        if (res.Chunk.Count > 1)
                        {
                            long chunkBytes = res.Chunk.EventBatchData.GetByteSize() + res.Chunk.Count * sizeof(int);
                            Assert.True(chunkBytes <= maxPageBytes + 1024,
                                $"Multi-row chunk from >128-page merge exceeded maxPageBytes ({maxPageBytes}): got {chunkBytes} bytes for {res.Chunk.Count} rows.");
                        }
                    }
                    finally
                    {
                        res.Chunk?.Return();
                    }
                }
            }
            Assert.Equal(pageCount * 2, totalRows);
            Assert.True(chunkCount >= 20, $"Expected wide slots >= 128 to split into >= 20 byte-capped chunks, got {chunkCount}.");
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        private sealed class InjectedReadException : Exception { }

        private sealed class CountingTaskScheduler : TaskScheduler
        {
            private int _queuedTasks;
            public int QueuedTasks => Volatile.Read(ref _queuedTasks);
            public override int MaximumConcurrencyLevel { get; }
            public CountingTaskScheduler(int maxConcurrency = 8) => MaximumConcurrencyLevel = maxConcurrency;
            protected override IEnumerable<Task>? GetScheduledTasks() => Array.Empty<Task>();
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
            protected override void QueueTask(Task task)
            {
                Interlocked.Increment(ref _queuedTasks);
                ThreadPool.QueueUserWorkItem(_ => TryExecuteTask(task));
            }
        }

        private sealed class RejectingTaskScheduler : TaskScheduler
        {
            private readonly int _failOnCall;
            private int _calls;
            public RejectingTaskScheduler(int failOnCall = 1) => _failOnCall = failOnCall;
            public override int MaximumConcurrencyLevel => 8;
            protected override IEnumerable<Task>? GetScheduledTasks() => Array.Empty<Task>();
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
            protected override void QueueTask(Task task)
            {
                if (Interlocked.Increment(ref _calls) >= _failOnCall)
                {
                    throw new InvalidOperationException("Simulated scheduler rejection");
                }
                ThreadPool.QueueUserWorkItem(_ => TryExecuteTask(task));
            }
        }

        private sealed class ReadGate
        {
            private int _activeReaders;
            private int _faultInjected;
            public bool Enabled;
            public bool InjectFault;
            public long? TargetPageKey;
            public int ExpectedReaders;
            public int ActiveReaders => Volatile.Read(ref _activeReaders);
            public readonly TaskCompletionSource ReadersHeld = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public async ValueTask Wait(long pageKey = -1)
            {
                if (!Enabled) return;
                if (TargetPageKey.HasValue && TargetPageKey.Value != pageKey) return;
                int active = Interlocked.Increment(ref _activeReaders);
                if (active == ExpectedReaders) ReadersHeld.TrySetResult();
                try
                {
                    await Release.Task.ConfigureAwait(false);
                    if (InjectFault && Interlocked.CompareExchange(ref _faultInjected, 1, 0) == 0)
                    {
                        throw new InjectedReadException();
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref _activeReaders);
                }
            }
        }

        private sealed class GatedFileCacheFactory : IFileCacheFactory
        {
            private readonly IFileCacheFactory _inner;
            private readonly ReadGate _gate;

            public GatedFileCacheFactory(IFileCacheFactory inner, ReadGate gate)
            {
                _inner = inner;
                _gate = gate;
            }

            public IFileCache Create(string name, IMemoryAllocator allocator) => new GatedFileCache(_inner.Create(name, allocator), _gate);

            private sealed class GatedFileCache : IFileCache
            {
                private readonly IFileCache _inner;
                private readonly ReadGate _gate;

                public GatedFileCache(IFileCache inner, ReadGate gate)
                {
                    _inner = inner;
                    _gate = gate;
                }

                public void Write(long id, SerializableObject value) => _inner.Write(id, value);
                public ValueTask<ReadOnlyMemory<byte>> Read(long pageKey) => _inner.Read(pageKey);

                public async ValueTask<T> Read<T>(long pageKey, IStateSerializer<T> serializer) where T : ICacheObject
                {
                    await _gate.Wait(pageKey).ConfigureAwait(false);
                    return await _inner.Read(pageKey, serializer).ConfigureAwait(false);
                }

                public void Free(in long pageKey) => _inner.Free(in pageKey);
                public void FreeAll(IEnumerable<long> keys) => _inner.FreeAll(keys);
                public void Flush() => _inner.Flush();
                public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
                public void Dispose() => _inner.Dispose();
            }
        }

        [Theory]
        [InlineData(0, "success")]
        [InlineData(1, "success")]
        [InlineData(6, "success")]
        [InlineData(1, "cancel")]
        [InlineData(1, "fault")]
        public async Task CreateStreamingAsync_SpillWorkerBudget_BoundsLiveConcurrency_AndReleasesOnSuccessCancelAndFault(int maxExtra, string outcome)
        {
            var gate = new ReadGate();
            var dir = Path.Combine(_directory, $"adm_{maxExtra}_{outcome}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"beps_adm_{Guid.NewGuid():N}");
            using var smMem = new StreamMemoryManager($"beps_adm_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions
                {
                    PersistentStorage = persist,
                    CachePageCount = 256,
                    MinCachePageCount = 64,
                    FileCacheFactory = new GatedFileCacheFactory(
                        new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "tmp") }),
                        gate)
                },
                NullLoggerFactory.Instance, meter, "beps_adm", smMem);
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient("adm_op");
            using var opMem = new StreamMemoryManager($"beps_adm_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_adm", "op", meter, opMem);
            var store = await MultiJoinInputState.CreateWriter(
                client, "adm_pages", new List<int> { 0 }, 2, opAlloc, ephemeral: true, pageSizeBytes: 64 * 1024);

            var runs = new List<List<BEpsilonBufferPageRef>>(8);
            for (int r = 0; r < 8; r++)
            {
                long id = StoreBufferPageRows(store, new[] { ((long)r, $"v-{r}", 1) }, opAlloc, out long sz);
                runs.Add(new List<BEpsilonBufferPageRef> { new BEpsilonBufferPageRef(id, 0, sz, 1) });
            }

            int desired = Math.Min(runs.Count, Math.Clamp(Environment.ProcessorCount, 1, 4));
            int expectedExtra = Math.Min(maxExtra, desired - 1);
            int expectedReaders = 1 + expectedExtra;
            var budget = new BEpsilonTreeStage.SpillWorkerBudget(maxExtra);
            var scheduler = new CountingTaskScheduler();
            gate.ExpectedReaders = expectedReaders;
            gate.Enabled = true;

            using var cts = new CancellationTokenSource();
            var createTask = BEpsilonPageMerger.CreateStreamingAsync(
                runs, new[] { store }, 2, 0, new[] { 1 }, false, opAlloc, cts.Token, scheduler, budget).AsTask();

            try
            {
                await gate.ReadersHeld.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(createTask.IsCompleted);
                Assert.Equal(expectedExtra, budget.Active);
                Assert.Equal(expectedReaders, gate.ActiveReaders);
                Assert.Equal(expectedReaders > 1 ? expectedReaders : 0, scheduler.QueuedTasks);

                if (outcome == "cancel") cts.Cancel();
                if (outcome == "fault") gate.InjectFault = true;
                gate.Release.TrySetResult();

                if (outcome == "cancel")
                {
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => createTask.WaitAsync(TimeSpan.FromSeconds(10)));
                }
                else if (outcome == "fault")
                {
                    await Assert.ThrowsAsync<InjectedReadException>(() => createTask.WaitAsync(TimeSpan.FromSeconds(10)));
                }
                else
                {
                    await using var merger = await createTask.WaitAsync(TimeSpan.FromSeconds(10));
                    var res = await merger.ReadNextChunkAsync(100, false, new[] { 0 }, CancellationToken.None, 64 * 1024);
                    Assert.NotNull(res.Chunk);
                    Assert.Equal(runs.Count, res.Chunk!.Count);
                    res.Chunk.Return();
                }

                Assert.Equal(0, budget.Active);
                Assert.Equal(0, gate.ActiveReaders);
            }
            finally
            {
                gate.Release.TrySetResult();
                try
                {
                    await using var merger = await createTask.WaitAsync(TimeSpan.FromSeconds(10));
                }
                catch (Exception) when (createTask.IsCompleted)
                {
                }
                await store.Tree.Clear();
                store.Staging.ClearBufferTempAllocations();
            }

            Assert.Equal(0L, opMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public async Task CreateStreamingAsync_SpillWorkerBudget_ReleasesPermitsOnSchedulerRejection(int failOnCall)
        {
            var dir = Path.Combine(_directory, $"sched_rej_{failOnCall}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"beps_sched_rej_{Guid.NewGuid():N}");
            using var smMem = new StreamMemoryManager($"beps_sched_rej_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions
                {
                    PersistentStorage = persist,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024,
                    // Legacy non-batch SpillWorkerBudget fallback path.
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = false }
                },
                NullLoggerFactory.Instance, meter, "beps_sched_rej_test", smMem);
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient($"beps_sched_rej_{Guid.NewGuid():N}");
            using var opStreamMem = new StreamMemoryManager($"beps_sched_rej_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_sched_rej", "op", meter, opStreamMem);
            var store = await MultiJoinInputState.CreateWriter(
                client, $"sched_rej_pages_{Guid.NewGuid():N}", new List<int> { 0 }, 2, opAlloc, ephemeral: true, pageSizeBytes: 64 * 1024);

            try
            {
                var runs = new List<List<BEpsilonBufferPageRef>>(6);
                for (int r = 0; r < 6; r++)
                {
                    long id = StoreBufferPageRows(store, new[] { ((long)r, $"sr-{r}", 1) }, opAlloc, out long sz);
                    runs.Add(new List<BEpsilonBufferPageRef> { new BEpsilonBufferPageRef(id, 0, sz, 1) });
                }
                var budget = new BEpsilonTreeStage.SpillWorkerBudget(2);
                var rejectingScheduler = new RejectingTaskScheduler(failOnCall);
                if (Environment.ProcessorCount > 1)
                {
                    await Assert.ThrowsAsync<TaskSchedulerException>(async () =>
                    {
                        await using var _ = await BEpsilonPageMerger.CreateStreamingAsync(
                            runs, new[] { store }, 2, 0, new[] { 1 }, false, opAlloc, CancellationToken.None, rejectingScheduler, budget);
                    });
                }
                Assert.Equal(0, budget.Active);
            }
            finally
            {
                await store.Tree.Clear();
                store.Staging.ClearBufferTempAllocations();
            }

            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task CreateStreamingAsync_SharedSpillWorkerBudget_CoordinatesConcurrentCallers()
        {
            var gate = new ReadGate();
            var dir = Path.Combine(_directory, $"adm_shared_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"beps_adm_sh_{Guid.NewGuid():N}");
            using var smMem = new StreamMemoryManager($"beps_adm_sh_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions
                {
                    PersistentStorage = persist,
                    CachePageCount = 256,
                    MinCachePageCount = 64,
                    FileCacheFactory = new GatedFileCacheFactory(
                        new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "tmp") }),
                        gate)
                },
                NullLoggerFactory.Instance, meter, "beps_adm_sh", smMem);
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient("adm_sh_op");
            using var opMem = new StreamMemoryManager($"beps_adm_sh_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_adm_sh", "op", meter, opMem);
            var store = await MultiJoinInputState.CreateWriter(
                client, "adm_sh_pages", new List<int> { 0 }, 2, opAlloc, ephemeral: true, pageSizeBytes: 64 * 1024);

            List<List<BEpsilonBufferPageRef>> MakeRuns(int offset)
            {
                var list = new List<List<BEpsilonBufferPageRef>>(6);
                for (int r = 0; r < 6; r++)
                {
                    long id = StoreBufferPageRows(store, new[] { ((long)(offset + r), $"s-{offset + r}", 1) }, opAlloc, out long sz);
                    list.Add(new List<BEpsilonBufferPageRef> { new BEpsilonBufferPageRef(id, 0, sz, 1) });
                }
                return list;
            }

            var runsA = MakeRuns(0);
            var runsB = MakeRuns(100);
            int maxExtra = Environment.ProcessorCount >= 3 ? 2 : Math.Max(0, Environment.ProcessorCount - 1);
            var budget = new BEpsilonTreeStage.SpillWorkerBudget(maxExtra);
            var schedA = new CountingTaskScheduler(8);
            var schedB = new CountingTaskScheduler(8);
            gate.ExpectedReaders = 1 + maxExtra;
            gate.Enabled = true;

            var createA = BEpsilonPageMerger.CreateStreamingAsync(runsA, new[] { store }, 2, 0, new[] { 1 }, false, opAlloc, CancellationToken.None, schedA, budget).AsTask();
            Task<BEpsilonPageMerger>? createB = null;
            try
            {
                await gate.ReadersHeld.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(maxExtra, budget.Active);
                // While merger A holds all extra permits, merger B receives 0 extras and runs strictly with its 1 baseline reader.
                createB = BEpsilonPageMerger.CreateStreamingAsync(runsB, new[] { store }, 2, 0, new[] { 1 }, false, opAlloc, CancellationToken.None, schedB, budget).AsTask();
                Assert.Equal(maxExtra, budget.Active);
                Assert.Equal(0, schedB.QueuedTasks);

                gate.Release.TrySetResult();
                await using var mA = await createA.WaitAsync(TimeSpan.FromSeconds(10));
                await using var mB = await createB.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(0, budget.Active);
            }
            finally
            {
                gate.Release.TrySetResult();
                try { await using var _ = await createA.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                if (createB != null) { try { await using var _ = await createB.WaitAsync(TimeSpan.FromSeconds(10)); } catch { } }
                await store.Tree.Clear();
                store.Staging.ClearBufferTempAllocations();
            }
            Assert.Equal(0L, opMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_ManyTinyPartialPages_WithAvailableBudget_LeasesAndBalances()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_tiny_lease_{Guid.NewGuid():N}");
            var budget = Assert.IsAssignableFrom<IStreamMergeMemoryBudget>(client);
            using var opStreamMem = new StreamMemoryManager($"beps_tiny_lease_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_tiny_lease", "op", _meter!, opStreamMem);

            const int bufferPageTargetBytes = 128 * 1024;
            const int tinyPageCount = 300;

            await using (var stage = new BEpsilonTreeStage(
                client, _allocator!, new List<int> { 0 }, 2, $"beps_tiny_lease_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024, bufferPageTargetBytes: bufferPageTargetBytes, TaskScheduler.Default))
            {
                for (int i = 0; i < tinyPageCount; i++)
                {
                    var batch = CreateWideBatch(new[] { ((long)i, $"v{i}", 1) }, opAlloc);
                    try { stage.AddBatch(batch, batch.EventBatchData.GetByteSize() + sizeof(int)); }
                    finally { batch.Return(); }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, opAlloc, CancellationToken.None);
                }

                var stolen = new List<BEpsilonWorkItem>();
                var probeCol = Column.Create(opAlloc);
                probeCol.Add(new Int64Value(0));
                var probe = new EventBatchData([probeCol]);
                try
                {
                    Assert.True(stage.TryStealOverlappingBuckets(probe, new[] { 0 }, new[] { 0 }, new DataValueContainer(), stolen, out _, out _));
                }
                finally
                {
                    probe.Dispose();
                }

                var pages = new List<BEpsilonBufferPageRef>(tinyPageCount);
                long logicalBytes = 0;
                foreach (var s in stolen)
                {
                    pages.AddRange(s.Pages);
                    logicalBytes += s.ByteSize;
                    stage.ReleaseInFlightBytes(s.ByteSize);
                }

                int seenRows = 0;
                long peakLease = 0;
                long expectedLease = (long)tinyPageCount * 16L * 1024 - 32L * bufferPageTargetBytes;
                await stage.DrainWorkItemDirectAsync(
                    new BEpsilonWorkItem(pages, tinyPageCount, logicalBytes),
                    (chunk, ct) =>
                    {
                        seenRows += chunk.Count;
                        peakLease = Math.Max(peakLease, budget.MergeMemoryInUseBytes);
                        return Task.CompletedTask;
                    },
                    opAlloc, CancellationToken.None);

                Assert.Equal(tinyPageCount, seenRows);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
                Assert.Equal(expectedLease, peakLease);
                Assert.Equal(0L, budget.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        private readonly struct SimpleUpsertMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                if (indices.Length == 0) return;
                var batch = keys[indices[0]].referenceBatch;
                for (int c = 0; c < batch.Columns.Count; c++) batch.Columns[c].GetPrefixSumByteSizes(indices, sizes);
                int running = 0;
                for (int i = 0; i < indices.Length; i++) { running += sizeof(int); sizes[i] += running; }
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
                => incomingData == 0 ? (exists ? GenericWriteOperation.Delete : GenericWriteOperation.None) : GenericWriteOperation.Upsert;
        }

        [Fact]
        public async Task StageEmitAndCascade_HonorsEmitChunkMaxBytes_WhenMergeBudgetExhausted()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_cascade_cap_{Guid.NewGuid():N}");
            var budget = Assert.IsAssignableFrom<IStreamMergeMemoryBudget>(client);
            using var opStreamMem = new StreamMemoryManager($"beps_cascade_cap_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_cascade_cap", "op", _meter!, opStreamMem);

            // Build a 3-level B+ tree so stage routes into HeightAboveLeaves >= 2 and runs CascadeInternalWorkItemAsync.
            var tree = await client.GetOrCreateTree(
                $"cascade_tree_{Guid.NewGuid():N}",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                    KeySerializer = new ColumnStoreSerializer(2, opAlloc),
                    ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                    MemoryAllocator = opAlloc,
                    UseByteBasedPageSizes = true
                });
            var upper = new BEpsilonUpperLevelLock();
            var host = (IBPlusTreeUpperLevelGuardHost)tree;
            host.UpperLevelGuard = upper;
            var inserter = tree.CreateBulkInserter();
            string seedPad = new string('c', 96);
            long seedKey = 0;
            while (host.RoutingDepth < 3 && seedKey < 10_000)
            {
                var c0 = Column.Create(opAlloc);
                var c1 = Column.Create(opAlloc);
                for (int i = 0; i < 64; i++)
                {
                    c0.Add(new Int64Value(seedKey++ * 100L));
                    c1.Add(new StringValue($"{seedPad}_{seedKey}"));
                }
                var batch = new EventBatchData([c0, c1]);
                try
                {
                    var keys = new ColumnRowReference[64];
                    var vals = new int[64];
                    for (int i = 0; i < 64; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                    await inserter.ApplyBatch(keys, vals, 64, new SimpleUpsertMutator(), batch.GetByteSize() + 64 * sizeof(int));
                }
                finally { batch.Dispose(); }
            }

            long fullBudget = budget.MergeMemoryBudgetBytes;
            Assert.True(budget.TryAcquireMergeMemory(fullBudget));
            try
            {
                const int byteCap = 32 * 1024;
                await using var stage = new BEpsilonTreeStage(
                    client, opAlloc, new List<int> { 0 }, 2, $"cascade_wide_{Guid.NewGuid():N}",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 8 * 1024, l1FlushBytes: 4 * 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024, bufferPageTargetBytes: 64 * 1024,
                    scheduler: TaskScheduler.Default, emitChunkRows: 4096)
                {
                    EmitChunkMaxBytesOverrideForTests = byteCap
                };
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                stage.SetUpperLevelCascadeGuard(upper, host);
                stage.SetMultiLevelBufferingForTests(true);

                // Stage 20 wide rows (~8 KiB each = ~160 KiB). Under exhausted budget, unleased cascadeMaxBytes must equal byteCap (32 KiB -> <= 4 rows/chunk).
                string widePayload = new string('w', 8 * 1024);
                var rows = Enumerable.Range(0, 20).Select(i => (i * 200L + 3, $"{widePayload}_{i}", 1)).ToList();
                var wb = CreateWideBatch(rows, opAlloc);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                finally { wb.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                await upper.EnterReadAsync();
                try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                finally { upper.ExitRead(); }
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, opAlloc, CancellationToken.None);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, opAlloc, CancellationToken.None);
                long total = 0;
                int emittedChunks = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null)
                    {
                        emittedChunks++;
                        Assert.True(item.Chunk.EventBatchData.GetByteSize() <= byteCap + 512L,
                            $"Emitted chunk exceeded EmitChunkMaxBytesOverrideForTests ({byteCap}): got {item.Chunk.EventBatchData.GetByteSize()}.");
                        total += item.Chunk.Count;
                        item.Chunk.Return();
                    }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;
                Assert.Equal(20, total);
                Assert.True(emittedChunks >= 5);
                Assert.True(stage.InternalCascadesForTests > 0);
                Assert.True(stage.MaxCascadeChunkRowsForTests <= 4,
                    $"Expected unbudgeted wide-row cascade to honor EffectiveEmitChunkMaxBytes ({byteCap}, <=4 rows), got {stage.MaxCascadeChunkRowsForTests} rows.");
                Assert.Equal(fullBudget, budget.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }
            finally
            {
                budget.ReleaseMergeMemory(fullBudget);
            }
            Assert.Equal(0L, budget.MergeMemoryInUseBytes);
            await tree.Clear();
        }

        [Theory]
        [InlineData("idleWatermark")]
        [InlineData("abort")]
        [InlineData("dispose")]
        public async Task BufferStoreTempAllocations_ReleasedAcrossIdleWatermark_Abort_AndDispose(string cleanupMode)
        {
            var dir = Path.Combine(_directory, $"cleanup_{cleanupMode}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"beps_cln_{Guid.NewGuid():N}");
            using var smMem = new StreamMemoryManager($"beps_cln_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = persist,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024,
                    // Legacy FileCacheBufferWriter temporary-buffer cleanup path.
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = false }
                },
                NullLoggerFactory.Instance, meter, "beps_cln_test", smMem);
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient("beps_cln_client");
            using var opMem = new StreamMemoryManager($"beps_cln_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_cln", "op", meter, opMem);

            var stage = new BEpsilonTreeStage(
                client, opAlloc, new List<int> { 0 }, 2, "beps_cln_stage",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 64 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024, bufferPageTargetBytes: 64 * 1024, TaskScheduler.Default);

            var rows = Enumerable.Range(0, 64).Select(i => ((long)i, new string('x', 2048) + i, 1)).ToList();
            var batch = CreateWideBatch(rows, opAlloc);
            try { stage.AddBatch(batch, batch.EventBatchData.GetByteSize() + rows.Count * sizeof(int)); }
            finally { batch.Return(); }
            var plan = stage.DetachLiveBatchesToPlan();
            plan.DirectLeafFallback = true;
            await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, opAlloc, CancellationToken.None);

            if (cleanupMode == "idleWatermark")
            {
                // Drain completely before the watermark barrier so stage is idle (simulating early background drain).
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, opAlloc, CancellationToken.None);
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    item.Chunk?.Return();
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;
                Assert.True(opMem.GetAllocatedMemory() >= 32 * 1024);
                stage.ClearIdleBufferTempAllocations();
                Assert.Equal(0L, opMem.GetAllocatedMemory());
                await stage.DisposeAsync();
            }
            else if (cleanupMode == "abort")
            {
                Assert.True(opMem.GetAllocatedMemory() >= 32 * 1024);
                await stage.ClearOnAbortAsync();
                Assert.Equal(0L, opMem.GetAllocatedMemory());
                await stage.DisposeAsync();
            }
            else
            {
                Assert.True(opMem.GetAllocatedMemory() >= 32 * 1024);
                await stage.DisposeAsync();
                Assert.Equal(0L, opMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public void FileCache_ClearTemporaryAllocations_AfterDispose_IsSafeNoOp()
        {
            var dir = Path.Combine(_directory, $"fc_disp_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            var fc = new FileCache(
                new FileCacheOptions { DirectoryPath = dir }, "post_dispose", _allocator!);
            fc.Dispose();
            fc.ClearTemporaryAllocations();
        }

        [Fact]
        public async Task Lookahead_DisabledAbove50PercentBudget_AndAtomicOnWatermarkTransition()
        {
            // 1. Atomic check inside BEpsilonSiblingBuckets.TryTakeNextBucketForLookahead().
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 100, globalMaxBufferedBytes: 100_000, bufferPageTargetBytes: 1024);
            buckets.EnqueueDirectItem(new BEpsilonWorkItem(new List<BEpsilonBufferPageRef> { new BEpsilonBufferPageRef(1, 0, 500, 10) }, 10, 500), isFinalWatermarkFlush: false);
            buckets.EnqueueDirectItem(new BEpsilonWorkItem(new List<BEpsilonBufferPageRef> { new BEpsilonBufferPageRef(2, 0, 500, 10) }, 10, 500), isFinalWatermarkFlush: false);

            var first = buckets.TryTakeNextBucketForLookahead();
            Assert.NotNull(first);
            buckets.MarkDrainingToWatermark();
            Assert.Null(buckets.TryTakeNextBucketForLookahead());
            Assert.NotNull(buckets.TryTakeNextBucketImmediate());

            // 2. Above 50% merge-budget utilization disables lookahead even outside watermark mode.
            var client = _stateManager!.GetOrCreateClient($"beps_50pct_{Guid.NewGuid():N}");
            var budget = Assert.IsAssignableFrom<IStreamMergeMemoryBudget>(client);
            using var opStreamMem = new StreamMemoryManager($"beps_50pct_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_50pct", "op", _meter!, opStreamMem);

            await using var stage = new BEpsilonTreeStage(
                client, _allocator!, new List<int> { 0 }, 2, $"beps_50pct_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 100,
                globalMaxBufferedBytes: 16 * 1024 * 1024, bufferPageTargetBytes: 64 * 1024,
                TaskScheduler.Default, emitChunkRows: 4);

            long singleBucketBytes = 0;
            for (int b = 0; b < 3; b++)
            {
                // Start keys at 1000 so all 3 buckets share uniform Int16 IntegerColumn width.
                var rows = Enumerable.Range(0, 20).Select(r => (1000L + b * 100L + r, $"b{b}-r{r:D2}-" + new string('v', 200), 1)).ToList();
                var wb = CreateWideBatch(rows, opAlloc);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int)); }
                finally { wb.Return(); }
                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, opAlloc, CancellationToken.None);
                if (b == 0) singleBucketBytes = stage.TotalBufferedBytes;
            }
            Assert.True(singleBucketBytes >= 4096, $"Expected >4 KiB per bucket so lookahead check is unambiguous, got {singleBucketBytes}.");
            long totalBefore = stage.TotalBufferedBytes;
            Assert.Equal(singleBucketBytes * 3, totalBefore);

            // 2a. Positive control: below 50% merge-budget utilization in normal mode DOES enable lookahead (2 buckets in-flight).
            {
                var chNormal = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var writerNormal = new NotifyingChannelWriter<BEpsilonChunkResult>(chNormal.Writer);
                using var ctsNormal = new CancellationTokenSource();
                var prodNormal = stage.RunContinuousElevatorProducerAsync(writerNormal, opAlloc, ctsNormal.Token);

                await writerNormal.BlockedOnFull.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2, chNormal.Reader.Count);
                Assert.Equal(singleBucketBytes * 2, stage.InFlightBytes);
                Assert.Equal(totalBefore - singleBucketBytes * 2, stage.TotalBufferedBytes);

                stage.MarkDrainingToWatermark();
                int drainedNormal = 0;
                await foreach (var item in chNormal.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null) { drainedNormal += item.Chunk.Count; item.Chunk.Return(); }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prodNormal;
                Assert.Equal(60, drainedNormal);
                stage.ResetForNextWatermark();

                // Re-stage 3 identical buckets for the >50% budget disable test below.
                for (int b = 0; b < 3; b++)
                {
                    var rows = Enumerable.Range(0, 20).Select(r => (1000L + b * 100L + r, $"b{b}-r{r:D2}-" + new string('v', 200), 1)).ToList();
                    var wb = CreateWideBatch(rows, opAlloc);
                    try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int)); }
                    finally { wb.Return(); }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, opAlloc, CancellationToken.None);
                }
                Assert.Equal(totalBefore, stage.TotalBufferedBytes);
            }

            // 2b. Above 50% merge-budget utilization disables lookahead even outside watermark mode.
            long holdBytes = (budget.MergeMemoryBudgetBytes / 2) + 1024;
            Assert.True(budget.TryAcquireMergeMemory(holdBytes));
            try
            {
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var notifyingWriter = new NotifyingChannelWriter<BEpsilonChunkResult>(ch.Writer);
                using var cts = new CancellationTokenSource();
                var prod = stage.RunContinuousElevatorProducerAsync(notifyingWriter, opAlloc, cts.Token);

                await notifyingWriter.BlockedOnFull.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2, ch.Reader.Count);

                Assert.Equal(singleBucketBytes, stage.InFlightBytes);
                Assert.Equal(totalBefore - singleBucketBytes, stage.TotalBufferedBytes);

                stage.MarkDrainingToWatermark();
                int drained = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null) { drained += item.Chunk.Count; item.Chunk.Return(); }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;
                Assert.Equal(60, drained);
                stage.ResetForNextWatermark();
            }
            finally
            {
                budget.ReleaseMergeMemory(holdBytes);
            }
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        private sealed class NotifyingChannelWriter<T> : ChannelWriter<T>
        {
            private readonly ChannelWriter<T> _inner;
            public TaskCompletionSource BlockedOnFull { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public NotifyingChannelWriter(ChannelWriter<T> inner) => _inner = inner;

            public override bool TryComplete(Exception? error = null) => _inner.TryComplete(error);

            public override bool TryWrite(T item) => _inner.TryWrite(item);

            public override ValueTask<bool> WaitToWriteAsync(CancellationToken cancellationToken = default) =>
                _inner.WaitToWriteAsync(cancellationToken);

            public override ValueTask WriteAsync(T item, CancellationToken cancellationToken = default)
            {
                if (_inner.TryWrite(item))
                {
                    return ValueTask.CompletedTask;
                }
                BlockedOnFull.TrySetResult();
                return _inner.WriteAsync(item, cancellationToken);
            }
        }

        [Fact]
        public async Task Lookahead_WatermarkTransitionRendezvous_BlocksStealAtomically()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_wm_race_{Guid.NewGuid():N}");
            using var opStreamMem = new StreamMemoryManager($"beps_wm_race_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_wm_race", "op", _meter!, opStreamMem);

            var beforeLookaheadEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseLookahead = new ManualResetEventSlim(false);
            int lookaheadHookCalls = 0;

            await using var stage = new BEpsilonTreeStage(
                client, _allocator!, new List<int> { 0 }, 2, $"beps_wm_race_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 100,
                globalMaxBufferedBytes: 16 * 1024 * 1024, bufferPageTargetBytes: 64 * 1024,
                TaskScheduler.Default, emitChunkRows: 4)
            {
                BeforeLookaheadLockForTests = () =>
                {
                    if (Interlocked.Increment(ref lookaheadHookCalls) == 1)
                    {
                        beforeLookaheadEntered.TrySetResult();
                        Assert.True(releaseLookahead.Wait(TimeSpan.FromSeconds(5)));
                    }
                }
            };

            long singleBucketBytes = 0;
            for (int b = 0; b < 3; b++)
            {
                var rows = Enumerable.Range(0, 20).Select(r => (1000L + b * 100L + r, $"b{b}-r{r:D2}-" + new string('v', 200), 1)).ToList();
                var wb = CreateWideBatch(rows, opAlloc);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int)); }
                finally { wb.Return(); }
                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, opAlloc, CancellationToken.None);
                if (b == 0) singleBucketBytes = stage.TotalBufferedBytes;
            }
            long totalBefore = stage.TotalBufferedBytes;
            Assert.Equal(singleBucketBytes * 3, totalBefore);

            var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
            var notifyingWriter = new NotifyingChannelWriter<BEpsilonChunkResult>(ch.Writer);
            using var cts = new CancellationTokenSource();
            // Launch producer on a worker thread (matching production callers) so synchronous bucket preparation
            // cannot self-block the test thread inside BeforeLookaheadLockForTests.
            var prod = Task.Run(() => stage.RunContinuousElevatorProducerAsync(notifyingWriter, opAlloc, cts.Token));
            bool completed = false;
            try
            {
                // Suspend inside BEpsilonSiblingBuckets.TryTakeNextBucketForLookahead() after outer allowLookahead check
                // and immediately before lock (_bufLock).
                await beforeLookaheadEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                stage.MarkDrainingToWatermark();
                releaseLookahead.Set();

                await notifyingWriter.BlockedOnFull.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2, ch.Reader.Count);
                Assert.Equal(singleBucketBytes, stage.InFlightBytes);
                Assert.Equal(totalBefore - singleBucketBytes, stage.TotalBufferedBytes);

                int drained = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null) { drained += item.Chunk.Count; item.Chunk.Return(); }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;
                Assert.Equal(60, drained);
                completed = true;
            }
            finally
            {
                releaseLookahead.Set();
                if (!completed)
                {
                    cts.Cancel();
                    ch.Writer.TryComplete();
                    while (ch.Reader.TryRead(out var leftover))
                    {
                        leftover.Chunk?.Return();
                        if (leftover.ReleaseBytes > 0) stage.ReleaseInFlightBytes(leftover.ReleaseBytes);
                    }
                    try { await prod.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                    while (ch.Reader.TryRead(out var leftover))
                    {
                        leftover.Chunk?.Return();
                        if (leftover.ReleaseBytes > 0) stage.ReleaseInFlightBytes(leftover.ReleaseBytes);
                    }
                }
            }
            stage.ResetForNextWatermark();
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMixedSchemaRuns_EnforceByteCap_AndZeroNativeMemory()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_stream_mixed_{Guid.NewGuid():N}");
            using var opMem = new StreamMemoryManager($"beps_stream_mixed_op_{Guid.NewGuid():N}");
            IMemoryAllocator opAlloc = new OperatorMemoryManager("beps_stream_mixed", "op", _meter!, opMem);
            var store = await MultiJoinInputState.CreateWriter(
                client, $"beps_stream_mixed_buf_{Guid.NewGuid():N}", new List<int> { 0 }, 2, opAlloc, ephemeral: true, pageSizeBytes: 64 * 1024);
            var stores = new[] { store };

            try
            {
                // Run 0 switches mid-stream from Int64 to wide String payload; chunk byte cap must still hold cleanly.
                var mixedRuns = new List<List<BEpsilonBufferPageRef>>(2);
                var run0 = new List<BEpsilonBufferPageRef>(2);
                {
                    var k0 = Column.Create(opAlloc); var v0 = Column.Create(opAlloc);
                    var w0 = opAlloc.AllocateMemory(10 * sizeof(int)); MemoryMarshal.Cast<byte, int>(w0.Span).Fill(1);
                    for (int r = 0; r < 10; r++) { k0.Add(new Int64Value(r * 2)); v0.Add(new Int64Value(r)); }
                    var b0 = new EventBatchData(new IColumn[] { k0, v0 });
                    long bytes0 = b0.GetByteSize() + 10 * sizeof(int);
                    long pid0 = store.Staging.StoreBufferPageDirect(
                        new ColumnKeyStorageContainer(2, b0, 10),
                        new MultiJoinWeightContainer(w0, 10, opAlloc));
                    run0.Add(new BEpsilonBufferPageRef(pid0, 0, bytes0, 10));

                    string wide = new string('S', 4096);
                    var wideRows = Enumerable.Range(0, 16).Select(r => (20L + r * 2L, $"{wide}_{r}", 1)).ToList();
                    long pid1 = StoreBufferPageRows(store, wideRows, opAlloc, out long bytes1);
                    run0.Add(new BEpsilonBufferPageRef(pid1, 0, bytes1, 16));
                }
                var run1 = new List<BEpsilonBufferPageRef>(1);
                {
                    var k = Column.Create(opAlloc); var v = Column.Create(opAlloc);
                    var w = opAlloc.AllocateMemory(10 * sizeof(int)); MemoryMarshal.Cast<byte, int>(w.Span).Fill(1);
                    for (int r = 0; r < 10; r++) { k.Add(new Int64Value(r * 2 + 1)); v.Add(new Int64Value(r)); }
                    var b = new EventBatchData(new IColumn[] { k, v });
                    long bytes = b.GetByteSize() + 10 * sizeof(int);
                    long pid = store.Staging.StoreBufferPageDirect(
                        new ColumnKeyStorageContainer(2, b, 10),
                        new MultiJoinWeightContainer(w, 10, opAlloc));
                    run1.Add(new BEpsilonBufferPageRef(pid, 0, bytes, 10));
                }
                mixedRuns.Add(run0);
                mixedRuns.Add(run1);

                const int smallCap = 16 * 1024;
                int mixedRows = 0;
                int mixedChunks = 0;
                await using (var mixedMerger = await BEpsilonPageMerger.CreateStreamingAsync(
                    mixedRuns, stores, 2, 0, new[] { 1 }, keepZeroWeightTombstones: false, opAlloc, CancellationToken.None))
                {
                    while (true)
                    {
                        var res = await mixedMerger.ReadNextChunkAsync(4096, alignChunksToKeyOrder: false, new[] { 0 }, CancellationToken.None, smallCap);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.Chunk != null)
                        {
                            mixedChunks++;
                            mixedRows += res.Chunk.Count;
                            long actualBytes = res.Chunk.EventBatchData.GetByteSize() + (long)res.Chunk.Count * sizeof(int);
                            Assert.True(actualBytes <= smallCap + 512, $"Mixed streaming chunk exceeded cap {smallCap}: {actualBytes} B.");
                            res.Chunk.Return();
                        }
                    }
                }
                Assert.Equal(36, mixedRows);
                Assert.True(mixedChunks >= 4, $"Expected wide String pages after mid-stream schema switch to split under {smallCap} cap, got {mixedChunks} chunks.");
            }
            finally
            {
                await store.Tree.Clear();
                store.Staging.ClearBufferTempAllocations();
            }
            Assert.Equal(0L, opMem.GetAllocatedMemory());
        }

        private sealed class RecordingMergeBudgetClient : IStateManagerClient, IStreamMergeMemoryBudget
        {
            private readonly IStateManagerClient _inner;
            private readonly IStreamMergeMemoryBudget _budget;
            public long MaxRequestedBytes { get; private set; }
            public long MaxAcquiredBytes { get; private set; }
            public long PeakInUseBytes { get; private set; }
            public int AcquireCalls { get; private set; }

            public RecordingMergeBudgetClient(IStateManagerClient inner, IStreamMergeMemoryBudget budget)
            {
                _inner = inner;
                _budget = budget;
            }

            public long MergeMemoryBudgetBytes => _budget.MergeMemoryBudgetBytes;
            public long MergeMemoryInUseBytes => _budget.MergeMemoryInUseBytes;

            public bool TryAcquireMergeMemory(long bytes)
            {
                AcquireCalls++;
                if (bytes > MaxRequestedBytes) MaxRequestedBytes = bytes;
                bool ok = _budget.TryAcquireMergeMemory(bytes);
                if (ok)
                {
                    if (bytes > MaxAcquiredBytes) MaxAcquiredBytes = bytes;
                    long cur = _budget.MergeMemoryInUseBytes;
                    if (cur > PeakInUseBytes) PeakInUseBytes = cur;
                }
                return ok;
            }

            public void ReleaseMergeMemory(long bytes) => _budget.ReleaseMergeMemory(bytes);

            public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateTree(name, options);

            public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateEphemeralTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateEphemeralTree(name, options);

            public ValueTask<IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateAppendTree(name, options);

            public ValueTask<FlowtideDotNet.Storage.Queue.IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(string name, FlowtideDotNet.Storage.Queue.FlowtideQueueOptions<V, TValueContainer> options)
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateQueue(name, options);

            public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name)
                => _inner.GetOrCreateObjectStateAsync<T>(name);

            public bool StateExists(string name) => _inner.StateExists(name);

            public IStateManagerClient GetChildManager(string name) => _inner.GetChildManager(name);
        }

        [Fact]
        public async Task CascadeInternalWorkItemAsync_SmallInternalBucket_DoesNotOverLeaseMergeBudget()
        {
            // Dedicated StateManager with 512 MiB MaxProcessMemory so MergeMemoryBudgetBytes >= 32 MiB
            // (capable of admitting the pre-F5 ~28 MiB over-lease if F5 were reverted).
            var dir = Path.Combine(_directory, $"small_casc_sm_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"beps_small_casc_{Guid.NewGuid():N}");
            using var smMem = new StreamMemoryManager($"beps_small_casc_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = persist,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024,
                    MaxProcessMemory = 512L * 1024 * 1024
                },
                NullLoggerFactory.Instance, meter, "beps_small_casc_sm", smMem);
            await sm.InitializeAsync();

            var rawClient = sm.GetOrCreateClient($"beps_small_casc_{Guid.NewGuid():N}");
            var rawBudget = Assert.IsAssignableFrom<IStreamMergeMemoryBudget>(rawClient);
            Assert.True(rawBudget.MergeMemoryBudgetBytes >= 32L * 1024 * 1024,
                $"Expected MergeMemoryBudgetBytes >= 32 MiB so pre-F5 ~28 MiB over-lease would succeed if reverted, got {rawBudget.MergeMemoryBudgetBytes}.");

            var recordingClient = new RecordingMergeBudgetClient(rawClient, rawBudget);
            using var opStreamMem = new StreamMemoryManager($"beps_small_casc_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_small_casc", "op", meter, opStreamMem);

            var tree = await rawClient.GetOrCreateTree(
                $"small_casc_tree_{Guid.NewGuid():N}",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                    KeySerializer = new ColumnStoreSerializer(2, opAlloc),
                    ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                    MemoryAllocator = opAlloc,
                    UseByteBasedPageSizes = true
                });
            var upper = new BEpsilonUpperLevelLock();
            var host = (IBPlusTreeUpperLevelGuardHost)tree;
            host.UpperLevelGuard = upper;
            var inserter = tree.CreateBulkInserter();

            string seedPad = new string('s', 96);
            long seedKey = 0;
            while (host.RoutingDepth < 3 && seedKey < 10_000)
            {
                var c0 = Column.Create(opAlloc);
                var c1 = Column.Create(opAlloc);
                for (int i = 0; i < 64; i++)
                {
                    c0.Add(new Int64Value(seedKey++ * 100L));
                    c1.Add(new StringValue($"{seedPad}_{seedKey}"));
                }
                var batch = new EventBatchData([c0, c1]);
                try
                {
                    var keys = new ColumnRowReference[64];
                    var vals = new int[64];
                    for (int i = 0; i < 64; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                    await inserter.ApplyBatch(keys, vals, 64, new SimpleUpsertMutator(), batch.GetByteSize() + 64 * sizeof(int));
                }
                finally { batch.Dispose(); }
            }

            await using (var stage = new BEpsilonTreeStage(
                recordingClient, opAlloc, new List<int> { 0 }, 2, $"small_casc_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 8 * 1024, l1FlushBytes: 4 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024, bufferPageTargetBytes: 64 * 1024,
                scheduler: TaskScheduler.Default, emitChunkRows: 4096))
            {
                // Pass the real tree as both router and upper-level host so full multi-level cascading runs.
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                stage.SetUpperLevelCascadeGuard(upper, host);
                stage.SetMultiLevelBufferingForTests(true);

                // Stage a ~200 KiB L2 bucket (< 4 MiB default emitMaxBytes) with >= 32 MiB merge budget available.
                string payload = new string('p', 2000);
                var rows = Enumerable.Range(0, 100).Select(i => (i * 200L + 5, $"{payload}_{i}", 1)).ToList();
                var wb = CreateWideBatch(rows, opAlloc);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                finally { wb.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                await upper.EnterReadAsync();
                try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                finally { upper.ExitRead(); }
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, opAlloc, CancellationToken.None);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, opAlloc, CancellationToken.None);
                long total = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null) { total += item.Chunk.Count; item.Chunk.Return(); }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;
                Assert.Equal(100, total);
                Assert.True(stage.InternalCascadesForTests > 0);
                Assert.Equal(0L, recordingClient.MaxRequestedBytes);
                Assert.Equal(0L, recordingClient.MaxAcquiredBytes);
                Assert.Equal(0L, recordingClient.PeakInUseBytes);
                Assert.Equal(0L, rawBudget.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            await tree.Clear();
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task CascadeInternalWorkItemAsync_NarrowSub4MiBAndPositiveLease_ScalesChunkRowsAndBalancesBudget()
        {
            var dir = Path.Combine(_directory, $"casc_scale_sm_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"beps_casc_scale_{Guid.NewGuid():N}");
            using var smMem = new StreamMemoryManager($"beps_casc_scale_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = persist,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024,
                    MaxProcessMemory = 512L * 1024 * 1024
                },
                NullLoggerFactory.Instance, meter, "beps_casc_scale_sm", smMem);
            await sm.InitializeAsync();

            var rawClient = sm.GetOrCreateClient($"beps_casc_scale_{Guid.NewGuid():N}");
            var rawBudget = Assert.IsAssignableFrom<IStreamMergeMemoryBudget>(rawClient);
            var recordingClient = new RecordingMergeBudgetClient(rawClient, rawBudget);
            using var opStreamMem = new StreamMemoryManager($"beps_casc_scale_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_casc_scale", "op", meter, opStreamMem);

            var tree = await rawClient.GetOrCreateTree(
                $"casc_scale_tree_{Guid.NewGuid():N}",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                    KeySerializer = new ColumnStoreSerializer(2, opAlloc),
                    ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                    MemoryAllocator = opAlloc,
                    UseByteBasedPageSizes = true
                });
            var upper = new BEpsilonUpperLevelLock();
            var host = (IBPlusTreeUpperLevelGuardHost)tree;
            host.UpperLevelGuard = upper;
            var inserter = tree.CreateBulkInserter();
            string seedPad = new string('s', 96);
            long seedKey = 0;
            while (host.RoutingDepth < 3 && seedKey < 10_000)
            {
                var c0 = Column.Create(opAlloc);
                var c1 = Column.Create(opAlloc);
                for (int i = 0; i < 64; i++)
                {
                    c0.Add(new Int64Value(seedKey++ * 100L));
                    c1.Add(new StringValue($"{seedPad}_{seedKey}"));
                }
                var batch = new EventBatchData([c0, c1]);
                try
                {
                    var keys = new ColumnRowReference[64];
                    var vals = new int[64];
                    for (int i = 0; i < 64; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                    await inserter.ApplyBatch(keys, vals, 64, new SimpleUpsertMutator(), batch.GetByteSize() + 64 * sizeof(int));
                }
                finally { batch.Dispose(); }
            }

            // Part 1 (F5): 12,000 narrow rows (~200 KiB data + ~432 KiB scratch < 4 MiB) must scale cascadeChunkRows above 4096 without leasing.
            await using (var stage = new BEpsilonTreeStage(
                recordingClient, opAlloc, new List<int> { 0 }, 2, $"casc_narrow_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 8 * 1024, l1FlushBytes: 4 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024, bufferPageTargetBytes: 256 * 1024,
                scheduler: TaskScheduler.Default, emitChunkRows: 4096))
            {
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                stage.SetUpperLevelCascadeGuard(upper, host);
                stage.SetMultiLevelBufferingForTests(true);

                var c0 = Column.Create(opAlloc);
                var c1 = Column.Create(opAlloc);
                var w = new PrimitiveList<int>(opAlloc, 12_000);
                var it = new PrimitiveList<uint>(opAlloc, 12_000);
                for (int i = 0; i < 12_000; i++)
                {
                    c0.Add(new Int64Value((i % 200) * 100L + 5));
                    c1.Add(new StringValue($"r{i:D5}"));
                    w.Add(1);
                    it.Add(0);
                }
                var wb = new EventBatchWeighted(w, it, new EventBatchData([c0, c1]));
                wb.Rent(1);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                finally { wb.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                await upper.EnterReadAsync();
                try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                finally { upper.ExitRead(); }
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, opAlloc, CancellationToken.None);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, opAlloc, CancellationToken.None);
                long total = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null) { total += item.Chunk.Count; item.Chunk.Return(); }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;
                Assert.Equal(12_000, total);
                Assert.True(stage.InternalCascadesForTests > 0);
                Assert.True(stage.MaxCascadeChunkRowsForTests > 4096,
                    $"Expected sub-4 MiB narrow internal cascade to scale cascadeChunkRows above 4096, got {stage.MaxCascadeChunkRowsForTests}.");
                Assert.Equal(0L, recordingClient.MaxRequestedBytes);
                Assert.Equal(0L, rawBudget.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            // Part 2 (F10): L2 bucket exceeding EmitChunkMaxBytesOverrideForTests acquires positive cascade merge lease and releases it cleanly.
            var leaseClient = new RecordingMergeBudgetClient(rawClient, rawBudget);
            await using (var stage = new BEpsilonTreeStage(
                leaseClient, opAlloc, new List<int> { 0 }, 2, $"casc_lease_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 8 * 1024, l1FlushBytes: 4 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024, bufferPageTargetBytes: 64 * 1024,
                scheduler: TaskScheduler.Default, emitChunkRows: 16)
            {
                EmitChunkMaxBytesOverrideForTests = 32 * 1024
            })
            {
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                stage.SetUpperLevelCascadeGuard(upper, host);
                stage.SetMultiLevelBufferingForTests(true);

                string pad = new string('L', 1024);
                var rows = Enumerable.Range(0, 120).Select(i => ((i % 200) * 100L + 7, $"{pad}_{i}", 1)).ToList();
                var wb = CreateWideBatch(rows, opAlloc);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                finally { wb.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                await upper.EnterReadAsync();
                try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                finally { upper.ExitRead(); }
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, opAlloc, CancellationToken.None);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, opAlloc, CancellationToken.None);
                long total = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null) { total += item.Chunk.Count; item.Chunk.Return(); }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;
                Assert.Equal(120, total);
                Assert.True(stage.InternalCascadesForTests > 0);
                Assert.True(stage.MaxCascadeChunkRowsForTests > 40,
                    $"Expected leased cascade to scale well above unleased emitMaxBytes rows (~28), got {stage.MaxCascadeChunkRowsForTests}.");
                Assert.True(leaseClient.MaxAcquiredBytes > 0, "Expected cascade above emitMaxBytes with available budget to acquire a positive lease.");
                Assert.Equal(0L, rawBudget.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            // Part 3 (F10): >32 pages in an L2 bucket triggers Pass-1 streaming cascade (prepared.Runs != null) with positive lease & clean cleanup.
            var streamLeaseClient = new RecordingMergeBudgetClient(rawClient, rawBudget);
            await using (var stage = new BEpsilonTreeStage(
                streamLeaseClient, opAlloc, new List<int> { 0 }, 2, $"casc_stream_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 8 * 1024, l1FlushBytes: 4 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024, bufferPageTargetBytes: 16 * 1024,
                scheduler: TaskScheduler.Default, emitChunkRows: 16)
            {
                EmitChunkMaxBytesOverrideForTests = 32 * 1024
            })
            {
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                stage.SetUpperLevelCascadeGuard(upper, host);
                stage.SetMultiLevelBufferingForTests(true);

                string pad = new string('S', 1024);
                const int pageCount = 35;
                const int rowsPerPage = 2;
                for (int p = 0; p < pageCount; p++)
                {
                    // Route all 35 pages into the first L2 internal bucket so item.Pages.Count == 35 (> 32) triggers Pass-1 streaming cascade.
                    var rows = Enumerable.Range(0, rowsPerPage)
                        .Select(r => ((long)(p * rowsPerPage + r) + 1L, $"{pad}_{p}_{r}", 1))
                        .ToList();
                    var wb = CreateWideBatch(rows, opAlloc);
                    try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + wb.Count * sizeof(int)); }
                    finally { wb.Return(); }

                    var plan = stage.DetachLiveBatchesToPlan();
                    await upper.EnterReadAsync();
                    try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                    finally { upper.ExitRead(); }
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: p == pageCount - 1, opAlloc, CancellationToken.None);
                }

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, opAlloc, CancellationToken.None);
                long total = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null) { total += item.Chunk.Count; item.Chunk.Return(); }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await prod;
                Assert.Equal(pageCount * rowsPerPage, total);
                Assert.True(stage.InternalCascadesForTests > 0);
                Assert.True(stage.Pass1CompactionCountForTests > 0, "Expected >32 pages in L2 bucket to exercise streaming Pass-1 cascade.");
                Assert.True(streamLeaseClient.MaxAcquiredBytes > 0, "Expected streaming cascade above emitMaxBytes to acquire a positive merge lease.");
                Assert.Equal(0L, rawBudget.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            await tree.Clear();
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        private sealed class FirstStoreThrowOnClearFileCacheFactory : IFileCacheFactory
        {
            private readonly IFileCacheFactory _inner;
            private readonly string _failSubstring;
            private readonly IMemoryAllocator _store1Allocator;
            public bool ArmThrow;
            public bool ArmThrowOnFree;
            public int Store0Writes;
            public int Store1Writes;
            public int Store0ClearAttempts;
            public int Store1ClearCalls;

            public FirstStoreThrowOnClearFileCacheFactory(IFileCacheFactory inner, string failSubstring, IMemoryAllocator store1Allocator)
            {
                _inner = inner;
                _failSubstring = failSubstring;
                _store1Allocator = store1Allocator;
            }

            public IFileCache Create(string name, IMemoryAllocator allocator)
            {
                var effectiveAlloc = name.Contains("_pages_1", StringComparison.Ordinal) ? _store1Allocator : allocator;
                return new WrappingCache(_inner.Create(name, effectiveAlloc), name, this);
            }

            private sealed class WrappingCache : IFileCache
            {
                private readonly IFileCache _inner;
                private readonly string _name;
                private readonly FirstStoreThrowOnClearFileCacheFactory _owner;

                public WrappingCache(IFileCache inner, string name, FirstStoreThrowOnClearFileCacheFactory owner)
                {
                    _inner = inner;
                    _name = name;
                    _owner = owner;
                }

                public void Write(long id, SerializableObject value)
                {
                    if (_name.Contains(_owner._failSubstring, StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref _owner.Store0Writes);
                    }
                    else if (_name.Contains("_pages_1", StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref _owner.Store1Writes);
                    }
                    _inner.Write(id, value);
                }
                public ValueTask<ReadOnlyMemory<byte>> Read(long pageKey) => _inner.Read(pageKey);
                public ValueTask<T> Read<T>(long pageKey, IStateSerializer<T> serializer) where T : ICacheObject => _inner.Read(pageKey, serializer);
                public void Free(in long pageKey)
                {
                    if (_owner.ArmThrowOnFree && _name.Contains(_owner._failSubstring, StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException("store0 free boom");
                    }
                    _inner.Free(in pageKey);
                }
                public void FreeAll(IEnumerable<long> keys) => _inner.FreeAll(keys);
                public void Flush() => _inner.Flush();
                public void Dispose() => _inner.Dispose();
                public void ClearTemporaryAllocations()
                {
                    if (_name.Contains(_owner._failSubstring, StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref _owner.Store0ClearAttempts);
                        if (_owner.ArmThrow)
                        {
                            throw new InvalidOperationException("store0 clear boom");
                        }
                        _inner.ClearTemporaryAllocations();
                        return;
                    }
                    if (_name.Contains("_pages_1", StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref _owner.Store1ClearCalls);
                    }
                    _inner.ClearTemporaryAllocations();
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ClearOnAbortAsync_Store0Throws_StillClearsStore1AndPropagatesFirstError(bool throwOnFree)
        {
            var dir = Path.Combine(_directory, $"abort_fault_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "p") });
            var tempOpts = new FileCacheOptions() { DirectoryPath = Path.Combine(dir, "t") };
            var baseTempFactory = new DefaultFileCacheFactory(tempOpts);
            using var meter = new Meter($"beps_abtf_{Guid.NewGuid():N}");
            using var store1Mem = new StreamMemoryManager($"beps_abtf_s1_{Guid.NewGuid():N}");
            var store1Alloc = new OperatorMemoryManager("beps_abtf_s1", "op", meter, store1Mem);
            var faultFactory = new FirstStoreThrowOnClearFileCacheFactory(baseTempFactory, "_pages_0", store1Alloc);
            using var smMem = new StreamMemoryManager($"beps_abtf_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = persist,
                    TemporaryStorageOptions = tempOpts,
                    FileCacheFactory = faultFactory,
                    DefaultBPlusTreePageSizeBytes = 1024
                },
                NullLoggerFactory.Instance, meter, "beps_abtf_test", smMem);
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient("beps_abtf_client");
            using var opMem = new StreamMemoryManager($"beps_abtf_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_abtf", "op", meter, opMem);

            // Seed a multi-leaf tree so routed spills write bucket 0 to _pages_0 and bucket 1 to _pages_1.
            var tree = await client.GetOrCreateTree(
                $"abort_fault_tree_{Guid.NewGuid():N}",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, ListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                    KeySerializer = new ColumnStoreSerializer(2, opAlloc),
                    ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                    MemoryAllocator = opAlloc,
                    UseByteBasedPageSizes = true
                });
            var upper = new BEpsilonUpperLevelLock();
            var host = (IBPlusTreeUpperLevelGuardHost)tree;
            host.UpperLevelGuard = upper;
            var inserter = tree.CreateBulkInserter();
            string seedPad = new string('s', 96);
            long seedKey = 0;
            while (host.RoutingDepth < 2 && seedKey < 10_000)
            {
                var c0 = Column.Create(opAlloc);
                var c1 = Column.Create(opAlloc);
                for (int i = 0; i < 64; i++)
                {
                    c0.Add(new Int64Value(seedKey++ * 100L));
                    c1.Add(new StringValue($"{seedPad}_{seedKey}"));
                }
                var batch = new EventBatchData([c0, c1]);
                try
                {
                    var keys = new ColumnRowReference[64];
                    var vals = new int[64];
                    for (int i = 0; i < 64; i++) { keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i }; vals[i] = 1; }
                    await inserter.ApplyBatch(keys, vals, 64, new SimpleUpsertMutator(), batch.GetByteSize() + 64 * sizeof(int));
                }
                finally { batch.Dispose(); }
            }

            await using (var stage = new BEpsilonTreeStage(
                client, opAlloc, new List<int> { 0 }, 2, "beps_abtf_stage",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 64 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024, bufferPageTargetBytes: 64 * 1024, TaskScheduler.Default))
            {
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)tree);
                stage.SetUpperLevelCascadeGuard(upper, host);

                // Spread wide rows across multiple routed leaf buckets so SpillWorkInlineAsync writes to BOTH _pages_0 and _pages_1.
                long maxSeed = Math.Max(100, (seedKey - 1) * 100L);
                var rows = Enumerable.Range(0, 64)
                    .Select(i => ((i * maxSeed) / 63 + 1, new string('a', 2048) + i, 1))
                    .ToList();
                var wb = CreateWideBatch(rows, opAlloc);
                try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int)); }
                finally { wb.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                await upper.EnterReadAsync();
                try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                finally { upper.ExitRead(); }
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, opAlloc, CancellationToken.None);

                Assert.True(faultFactory.Store0Writes > 0, "Expected routed spill to write to store 0 (_pages_0).");
                Assert.True(faultFactory.Store1Writes > 0, "Expected routed spill to write to store 1 (_pages_1).");
                Assert.True(store1Mem.GetAllocatedMemory() >= 32 * 1024,
                    $"Expected store 1 to hold real FileCacheBufferWriter scratch before abort, got {store1Mem.GetAllocatedMemory()} bytes.");

                faultFactory.Store0ClearAttempts = 0;
                faultFactory.Store1ClearCalls = 0;
                faultFactory.ArmThrow = !throwOnFree;
                faultFactory.ArmThrowOnFree = throwOnFree;

                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => stage.ClearOnAbortAsync());
                Assert.Equal(throwOnFree ? "store0 free boom" : "store0 clear boom", ex.Message);
                Assert.True(faultFactory.Store1ClearCalls >= 1);
                Assert.Equal(0L, store1Mem.GetAllocatedMemory());

                // Disarm and finish store 0 cleanup cleanly so DisposeAsync leaves zero native memory.
                faultFactory.ArmThrow = false;
                faultFactory.ArmThrowOnFree = false;
                stage.ClearIdleBufferTempAllocations();
            }

            await tree.Clear();
            Assert.Equal(0L, store1Mem.GetAllocatedMemory());
            Assert.Equal(0L, opMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ReadNextChunkAsync_ByteCappedAlignedCarry_WithCancellationAndTombstones_PreservesExactRowsAndWeights(bool keepZeroWeightTombstones)
        {
            var client = _stateManager!.GetOrCreateClient($"beps_align_tomb_{Guid.NewGuid():N}");
            using var opMem = new StreamMemoryManager($"beps_align_tomb_op_{Guid.NewGuid():N}");
            IMemoryAllocator opAlloc = new OperatorMemoryManager("beps_align_tomb", "op", _meter!, opMem);
            var store = await MultiJoinInputState.CreateWriter(
                client, $"beps_align_tomb_buf_{Guid.NewGuid():N}", new List<int> { 0, 1 }, 2, opAlloc, ephemeral: true, pageSizeBytes: 64 * 1024);
            var stores = new[] { store };

            try
            {
                var expected = new SortedDictionary<(long Key0, string Payload), int>(
                    Comparer<(long Key0, string Payload)>.Create((a, b) =>
                    {
                        int cmp = a.Key0.CompareTo(b.Key0);
                        return cmp != 0 ? cmp : StringComparer.Ordinal.Compare(a.Payload, b.Payload);
                    }));

                var run0Rows = new List<(long Key0, string Payload, int Weight)>();
                var run1Rows = new List<(long Key0, string Payload, int Weight)>();
                string pad = new string('z', 2048);
                for (long g = 0; g < 6; g++)
                {
                    for (int m = 0; m < 8; m++)
                    {
                        string p = $"g{g:D2}_m{m:D2}_{pad}";
                        if (m % 3 == 0)
                        {
                            run0Rows.Add((g, p, 2));
                            run1Rows.Add((g, p, -2));
                            if (keepZeroWeightTombstones)
                            {
                                expected[(g, p)] = 0;
                            }
                        }
                        else if (m % 3 == 1)
                        {
                            run0Rows.Add((g, p, 3));
                            run1Rows.Add((g, p, -1));
                            expected[(g, p)] = 2;
                        }
                        else
                        {
                            run0Rows.Add((g, p, 1));
                            expected[(g, p)] = 1;
                        }
                    }
                }

                List<BEpsilonBufferPageRef> WriteRun(List<(long Key0, string Payload, int Weight)> rows, int perPage)
                {
                    var list = new List<BEpsilonBufferPageRef>();
                    for (int off = 0; off < rows.Count; off += perPage)
                    {
                        int take = Math.Min(perPage, rows.Count - off);
                        var slice = rows.GetRange(off, take);
                        long pid = StoreBufferPageRows(store, slice, opAlloc, out long bytes);
                        list.Add(new BEpsilonBufferPageRef(pid, 0, bytes, take));
                    }
                    return list;
                }

                var runs = new List<List<BEpsilonBufferPageRef>> { WriteRun(run0Rows, 5), WriteRun(run1Rows, 4) };
                const int byteCap = 4 * 1024;
                var observed = new List<(long Key0, string Payload, int Weight)>();
                int sawContinuation = 0;
                var dv0 = new DataValueContainer();
                var dv1 = new DataValueContainer();

                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, keepZeroWeightTombstones, opAlloc, CancellationToken.None))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(4096, alignChunksToKeyOrder: true, new[] { 0 }, CancellationToken.None, byteCap);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.LastGroupContinues) sawContinuation++;
                        if (res.Chunk != null)
                        {
                            try
                            {
                                long chunkBytes = res.Chunk.EventBatchData.GetByteSize() + (long)res.Chunk.Count * sizeof(int);
                                Assert.True(chunkBytes <= byteCap * 2L + 512L, $"Aligned streaming chunk exceeded 2x byte cap: {chunkBytes} B.");
                                var c0 = res.Chunk.EventBatchData.Columns[0];
                                var c1 = res.Chunk.EventBatchData.Columns[1];
                                for (int i = 0; i < res.Chunk.Count; i++)
                                {
                                    c0.GetValueAt(i, dv0, default);
                                    c1.GetValueAt(i, dv1, default);
                                    observed.Add((dv0.AsLong, dv1.AsString.ToString(), res.Chunk.Weights[i]));
                                }
                            }
                            finally
                            {
                                res.Chunk.Return();
                            }
                        }
                    }
                }

                Assert.True(sawContinuation > 0, "Expected byte-capped aligned continuation across streaming page transitions.");
                Assert.Equal(expected.Count, observed.Count);
                int idx = 0;
                foreach (var kv in expected)
                {
                    Assert.Equal(kv.Key.Key0, observed[idx].Key0);
                    Assert.Equal(kv.Key.Payload, observed[idx].Payload);
                    Assert.Equal(kv.Value, observed[idx].Weight);
                    idx++;
                }
            }
            finally
            {
                await store.Tree.Clear();
                store.Staging.ClearBufferTempAllocations();
            }
            Assert.Equal(0L, opMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ReadNextChunkAsync_ByteCappedAlignedCarry_TokenCancelAndReadFault_ReleasesAllNativeMemory(bool useCancellation)
        {
            var gate = new ReadGate();
            var dir = Path.Combine(_directory, $"carry_fail_{useCancellation}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
            using var meter = new Meter($"beps_carry_fail_{Guid.NewGuid():N}");
            using var smMem = new StreamMemoryManager($"beps_carry_fail_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions
                {
                    PersistentStorage = persist,
                    CachePageCount = 256,
                    MinCachePageCount = 64,
                    FileCacheFactory = new GatedFileCacheFactory(
                        new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "tmp") }),
                        gate)
                },
                NullLoggerFactory.Instance, meter, "beps_carry_fail", smMem);
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient("carry_fail_op");
            using var opMem = new StreamMemoryManager($"beps_carry_fail_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("beps_carry_fail", "op", meter, opMem);
            var store = await MultiJoinInputState.CreateWriter(
                client, "carry_fail_pages", new List<int> { 0 }, 2, opAlloc, ephemeral: true, pageSizeBytes: 64 * 1024);

            try
            {
                const int cap = 16 * 1024;
                var r0p0 = new[] { (7L, "a" + new string('x', 15 * 1024), 1), (7L, "c" + new string('x', 15 * 1024), 1) };
                var r0p1 = new[] { (7L, "e" + new string('x', 15 * 1024), 1), (7L, "g" + new string('x', 15 * 1024), 1) };
                var r0p2 = new[] { (7L, "i" + new string('x', 15 * 1024), 1), (8L, "k" + new string('z', 15 * 1024), 1) };
                var r1p0 = new[] { (7L, "b" + new string('x', 15 * 1024), 1), (7L, "d" + new string('x', 15 * 1024), 1) };
                var r1p1 = new[] { (7L, "f" + new string('x', 15 * 1024), 1), (7L, "h" + new string('x', 15 * 1024), 1) };
                var r1p2 = new[] { (7L, "j" + new string('x', 15 * 1024), 1), (8L, "l" + new string('z', 15 * 1024), 1) };
                var run0 = new List<BEpsilonBufferPageRef>
                {
                    new(StoreBufferPageRows(store, r0p0, opAlloc, out long b0), 0, b0, 2),
                    new(StoreBufferPageRows(store, r0p1, opAlloc, out long b1), 0, b1, 2),
                    new(StoreBufferPageRows(store, r0p2, opAlloc, out long b2), 0, b2, 2)
                };
                var run1 = new List<BEpsilonBufferPageRef>
                {
                    new(StoreBufferPageRows(store, r1p0, opAlloc, out long b3), 0, b3, 2),
                    new(StoreBufferPageRows(store, r1p1, opAlloc, out long b4), 0, b4, 2),
                    new(StoreBufferPageRows(store, r1p2, opAlloc, out long b5), 0, b5, 2)
                };

                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { run0, run1 }, new[] { store }, 2, 0, new[] { 1 }, false, opAlloc, CancellationToken.None))
                {
                    try
                    {
                        // Emit chunk 1 with byte-capped aligned continuation (retaining carried row ownership).
                        var chunk1 = await merger.ReadNextChunkAsync(4096, alignChunksToKeyOrder: true, new[] { 0 }, CancellationToken.None, cap);
                        try
                        {
                            Assert.NotNull(chunk1.Chunk);
                            Assert.True(chunk1.LastGroupContinues, "Expected chunk 1 to set LastGroupContinues=true and carry a row.");
                        }
                        finally { chunk1.Chunk?.Return(); }

                        // Gate a specific subsequent page read while carried row ownership is live:
                        // - for token cancellation, gate run1[2] (prefetched asynchronously via StartRunPrefetch) so ReadNextChunkAsync hits prefetch.WaitAsync(ct) deterministically;
                        // - for read fault, gate run1[1] (read directly when advancing run1).
                        gate.TargetPageKey = useCancellation ? run1[2].PageId : run1[1].PageId;
                        gate.ExpectedReaders = 1;
                        gate.Enabled = true;
                        using var cts = new CancellationTokenSource();
                        var nextRead = Task.Run(async () =>
                        {
                            while (true)
                            {
                                var res = await merger.ReadNextChunkAsync(4096, alignChunksToKeyOrder: true, new[] { 0 }, cts.Token, cap);
                                if (res.Chunk == null && res.CanceledRows == 0) break;
                                res.Chunk?.Return();
                            }
                        });
                        await gate.ReadersHeld.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        if (useCancellation)
                        {
                            cts.Cancel();
                            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => nextRead.WaitAsync(TimeSpan.FromSeconds(10)));
                        }
                        else
                        {
                            gate.InjectFault = true;
                            gate.Release.TrySetResult();
                            await Assert.ThrowsAsync<InjectedReadException>(() => nextRead.WaitAsync(TimeSpan.FromSeconds(10)));
                        }
                    }
                    finally
                    {
                        // Release gate BEFORE merger.DisposeAsync() awaits in-flight prefetch tasks.
                        gate.Release.TrySetResult();
                    }
                }
            }
            finally
            {
                gate.Release.TrySetResult();
                await store.Tree.Clear();
                store.Staging.ClearBufferTempAllocations();
            }
            Assert.Equal(0L, opMem.GetAllocatedMemory());
        }

        [Fact]
        public void ReadNextChunk_StructListMapAndUnionPages_StaysBoundedWithoutSingleRowSplits()
        {
            using var meter = new Meter($"beps_nested_range_{Guid.NewGuid():N}");
            using var memory = new StreamMemoryManager($"beps_nested_range_{Guid.NewGuid():N}");
            IMemoryAllocator allocator = new OperatorMemoryManager("beps_nested_range", "op", meter, memory);

            const int rowsPerPage = 120;
            const int maxPageBytes = 64 * 1024;
            var structHeader = StructHeader.Create("name", "tag");
            var pages = new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(2);
            for (int p = 0; p < 2; p++)
            {
                var kCol = Column.Create(allocator);
                var structCol = Column.Create(allocator);
                var listCol = Column.Create(allocator);
                var mapCol = Column.Create(allocator);
                var unionCol = Column.Create(allocator);
                var wMem = allocator.AllocateMemory(rowsPerPage * sizeof(int));
                MemoryMarshal.Cast<byte, int>(wMem.Span).Fill(1);
                for (int r = 0; r < rowsPerPage; r++)
                {
                    long k = r * 2L + p;
                    kCol.Add(new Int64Value(k));
                    structCol.Add(new StructValue(structHeader, new StringValue(new string('a', 256)), new Int64Value(k)));
                    listCol.Add(new ListValue(new IDataValue[] { new StringValue(new string('b', 256)), new StringValue(new string('c', 256)) }));
                    mapCol.Add(new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("k"), new StringValue(new string('m', 128)))));
                    if ((r & 1) == 0) unionCol.Add(new StringValue(new string('u', 256)));
                    else unionCol.Add(new Int64Value(k));
                }
                var keys = new ColumnKeyStorageContainer(5, new EventBatchData(new IColumn[] { kCol, structCol, listCol, mapCol, unionCol }), rowsPerPage);
                var values = new MultiJoinWeightContainer(wMem, rowsPerPage, allocator);
                var leaf = new LeafNode<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>(p + 1, keys, values);
                pages.Add(new(leaf, keys, values));
            }

            int totalRows = 0;
            int chunks = 0;
            int minChunkRows = int.MaxValue;
            using (var merger = new BEpsilonPageMerger(pages, null, 5, 0, new[] { 1, 2, 3, 4 }, false, allocator))
            {
                while (true)
                {
                    var res = merger.ReadNextChunk(4096, false, null, maxPageBytes);
                    if (res.Chunk == null && res.CanceledRows == 0) break;
                    if (res.Chunk != null)
                    {
                        try
                        {
                            chunks++;
                            totalRows += res.Chunk.Count;
                            if (res.Chunk.Count < minChunkRows) minChunkRows = res.Chunk.Count;
                            long actualBytes = res.Chunk.EventBatchData.GetByteSize() + (long)res.Chunk.Count * sizeof(int);
                            Assert.True(actualBytes <= maxPageBytes + 4096,
                                $"Nested Struct/List/Union chunk {chunks} emitted {res.Chunk.Count} rows / {actualBytes} bytes > {maxPageBytes} (+4 KiB margin).");
                        }
                        finally { res.Chunk.Return(); }
                    }
                }
            }

            Assert.Equal(rowsPerPage * 2, totalRows);
            Assert.True(chunks >= 3, $"Expected nested pages (~240 KiB) to split into >= 3 bounded chunks, got {chunks}.");
            Assert.True(minChunkRows > 1, $"Expected range-based sizing to avoid 1-row chunk splits, minChunkRows={minChunkRows}.");
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }
    }
}
