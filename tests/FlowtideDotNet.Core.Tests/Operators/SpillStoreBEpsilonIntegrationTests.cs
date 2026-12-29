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
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class SpillStoreBEpsilonIntegrationTests
    {
        private static EventBatchWeighted CreateIntStringBatch(IReadOnlyList<(long Key, string Val, int Weight)> rows, IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                c1.Add(new StringValue(rows[i].Val));
                weights.Add(rows[i].Weight);
                iterations.Add(0);
            }
            var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { c0, c1 }));
            batch.Rent(1);
            return batch;
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task BEpsilonTreeStage_DirectStagingAndMainTreeCommit_DualBackend_ZeroLeak(bool useSpillStore)
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_beps_spill_{useSpillStore}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var streamMem = new StreamMemoryManager($"beps_spill_{useSpillStore}");
                using var meter = new Meter($"beps_spill_m_{Guid.NewGuid():N}");
                using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                }))
                {
                    var options = new StateManagerOptions
                    {
                        PersistentStorage = persistent,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") },
                        CachePageCount = 64,
                        MinCachePageCount = 32,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        SpillStoreOptions = new SpillStoreOptions
                        {
                            UseSpillStore = useSpillStore,
                            BufferBytes = 2L * 1024 * 1024
                        }
                    };

                    using (var sm = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, "beps_dual", streamMem))
                    {
                        await sm.InitializeAsync();
                        Assert.Equal(useSpillStore, sm.SpillStoreForTests != null);

                        var client = sm.GetOrCreateClient("beps_op");
                        var alloc = streamMem.CreateOperatorMemoryManager("beps_op");

                        var mainTree = await MultiJoinInputState.CreateWriter(
                            client,
                            "main",
                            new List<int> { 0 },
                            2,
                            alloc,
                            ephemeral: false,
                            pageSizeBytes: 1024);

                        // Seed main tree so B-epsilon routes through real leaves under eviction pressure.
                        string pad = new string('p', 64);
                        var seedRows = Enumerable.Range(0, 600).Select(i => ((long)(i * 10), $"seed_{i}_{pad}", 1)).ToList();
                        var seed = CreateIntStringBatch(seedRows, GlobalMemoryManager.Instance);
                        try
                        {
                            mainTree.Prepare(seed.EventBatchData, seed.Count);
                            for (int i = 0; i < seed.Count; i++) mainTree.Values[i] = new MultiJoinWeight(1);
                            await mainTree.Inserter.ApplyBatch(mainTree.Refs, mainTree.Values, seed.Count, mainTree.Sorted, mainTree.Tags, new MultiJoinSecondaryMutator(2), seed.Count * 96);
                            mainTree.Release(seed.Count);
                        }
                        finally { seed.Return(); }

                        await using var stage = new BEpsilonTreeStage(
                            client,
                            alloc,
                            new List<int> { 0 },
                            2,
                            "beps_dual_stg",
                            keepZeroWeightTombstones: false,
                            alignChunksToKeyOrder: false,
                            rootFlushBytes: 8 * 1024,
                            l1FlushBytes: 8 * 1024,
                            globalMaxBufferedBytes: 16L * 1024 * 1024,
                            bufferPageTargetBytes: 4 * 1024,
                            scheduler: TaskScheduler.Default,
                            emitChunkRows: 64);
                        stage.SetKeyRouter(mainTree.Tree as IBPlusTreeKeyRouter<ColumnRowReference>);

                        // Stage multiple batches exercising WriteDirect -> Flush -> ReadAndFreeDirectAsync (both Direct & Streaming Runs).
                        var expected = new Dictionary<(long, string), long>();
                        for (int b = 0; b < 8; b++)
                        {
                            var rows = new List<(long, string, int)>(250);
                            for (int r = 0; r < 250; r++)
                            {
                                long k = ((b * 250 + r) * 37) % 6000;
                                string v = $"val_{b}_{r}_{pad}";
                                rows.Add((k, v, 1));
                                expected[(k, v)] = expected.GetValueOrDefault((k, v)) + 1;
                            }
                            var batch = CreateIntStringBatch(rows, GlobalMemoryManager.Instance);
                            try
                            {
                                long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                                stage.AddBatch(batch, bytes);
                            }
                            finally { batch.Return(); }

                            var plan = stage.DetachLiveBatchesToPlan();
                            while (!stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, out long missingPageId))
                            {
                                await stage.WarmKeyRouterNodeAsync(missingPageId);
                            }
                            await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: b == 7, alloc, CancellationToken.None);
                            if (useSpillStore && b == 3)
                            {
                                // Force staged direct chunks to flush to disk mid-run so disk reads are genuinely exercised.
                                await sm.SpillStoreForTests!.FlushAllAsync();
                            }
                        }

                        if (useSpillStore)
                        {
                            Assert.True(sm.SpillStoreForTests!.FlushedChunksTotal > 0, "Expected BEpsilon staging & eviction to flush chunks to disk.");
                        }

                        // Drain all staged rows through continuous elevator producer.
                        var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                        var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, alloc, CancellationToken.None);
                        var actual = new Dictionary<(long, string), long>();
                        await foreach (var item in ch.Reader.ReadAllAsync())
                        {
                            if (item.Chunk == null)
                            {
                                if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                                continue;
                            }
                            try
                            {
                                for (int r = 0; r < item.Chunk.Count; r++)
                                {
                                    long k = item.Chunk.EventBatchData.Columns[0].GetValueAt(r, default).AsLong;
                                    string v = item.Chunk.EventBatchData.Columns[1].GetValueAt(r, default).AsString.ToString();
                                    actual[(k, v)] = actual.GetValueOrDefault((k, v)) + item.Chunk.Weights[r];
                                }
                            }
                            finally
                            {
                                item.Chunk.Return();
                            }
                        }
                        await prod;

                        Assert.Equal(expected.Count, actual.Count);
                        foreach (var (kv, w) in expected)
                        {
                            Assert.Equal(w, actual[kv]);
                        }
                        Assert.Equal(0L, stage.InFlightBytes);

                        // Commit main tree & checkpoint cleanly under both spill backends.
                        await mainTree.Tree.Commit();
                        await sm.CheckpointAsync();
                        sm.SpillStoreForTests?.IdleDeepClean();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        private sealed class YieldingRemoteMemoryProvider : MemoryFileProvider
        {
            private int _rangeReadCount;
            public int RangeReadCount => Volatile.Read(ref _rangeReadCount);

            public override async ValueTask ReadDataFileRangeAsync(
                ulong fileId,
                long offset,
                Memory<byte> destination,
                CancellationToken cancellationToken = default)
            {
                await Task.Yield();
                Interlocked.Increment(ref _rangeReadCount);
                await base.ReadDataFileRangeAsync(fileId, offset, destination, cancellationToken).ConfigureAwait(false);
            }
        }

        private static async Task<int> OffloadStateManagerTreesToRemoteForTestAsync(StateManagerSync stateManager)
        {
            var store = stateManager.SpillStoreForTests ?? throw new InvalidOperationException("SpillStore is not enabled.");
            var remote = store.RemoteTier ?? throw new InvalidOperationException("Remote tier is not configured.");
            await store.InitializeRemoteAsync();
            await store.FlushAllAsync();

            var clientsField = typeof(StateManagerSync).GetField("_stateClients", BindingFlags.NonPublic | BindingFlags.Instance)
                ?? throw new InvalidOperationException("Could not locate _stateClients.");
            var clients = (Dictionary<string, StateClient>)clientsField.GetValue(stateManager)!;

            int totalMoved = 0;
            foreach (var client in clients.Values)
            {
                var spillProp = client.GetType().GetProperty("SpillTreeForTests", BindingFlags.NonPublic | BindingFlags.Instance);
                if (spillProp?.GetValue(client) is not SpillTreeHandle handle)
                {
                    continue;
                }

                var entries = new List<SpillTableEntry>();
                handle.Table.ForEachEntry(e =>
                {
                    if (e.LocationKind != SpillLocationKind.RemoteBlob)
                    {
                        entries.Add(e);
                    }
                });

                if (entries.Count == 0)
                {
                    continue;
                }

                entries.Sort(static (a, b) => a.PageId.CompareTo(b.PageId));
                int targetBytes = remote.Directory.RemoteBlobTargetBytes;
                int idx = 0;
                int incarnation = handle.CurrentIncarnation;
                while (idx < entries.Count)
                {
                    int batchStart = idx;
                    int batchBytes = 0;
                    while (idx < entries.Count)
                    {
                        int frameBytes = SpillLayout.ComputeRecordFrameBytes((int)entries[idx].Length);
                        if (batchBytes > 0 && batchBytes + frameBytes > targetBytes)
                        {
                            break;
                        }
                        batchBytes = checked(batchBytes + frameBytes);
                        idx++;
                        if (frameBytes > targetBytes)
                        {
                            break;
                        }
                    }

                    var blob = new byte[batchBytes];
                    var offsets = new int[idx - batchStart];
                    var originals = new SpillTableEntry[idx - batchStart];
                    int count = 0;
                    int writePos = 0;
                    for (int i = batchStart; i < idx; i++)
                    {
                        var orig = entries[i];
                        OwnedSpillBytes owned;
                        try
                        {
                            owned = await store.ReadOwnedAsync(handle, orig.PageId, orig.SpillVersion, checkVersion: true).ConfigureAwait(false);
                        }
                        catch (InvalidOperationException)
                        {
                            continue;
                        }
                        using (owned)
                        {
                            int payloadLen = owned.Memory.Length;
                            int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                            var hdr = new SpillRecordHeader(handle.HandleId, incarnation, orig.PageId, orig.SpillVersion, payloadLen, 0, 0);
                            hdr.WriteTo(blob.AsSpan(writePos, SpillLayout.RecordHeaderSize));
                            if (payloadLen > 0)
                            {
                                owned.Memory.Span.CopyTo(blob.AsSpan(writePos + SpillLayout.RecordHeaderSize, payloadLen));
                            }
                            offsets[count] = writePos;
                            originals[count] = orig;
                            count++;
                            writePos += frameBytes;
                        }
                    }

                    if (count == 0)
                    {
                        continue;
                    }

                    var res = remote.Directory.TryReserveUploadSlot(
                        writePos,
                        isCompaction: false,
                        deletesHealthy: true,
                        compactionHealthy: true,
                        (byte)originals[0].PlacementClass,
                        out uint slotId,
                        out uint gen,
                        out ulong fileId,
                        out _);
                    Assert.Equal(RemoteReservationOutcome.Reserved, res);

                    var pipe = new Pipe(new PipeOptions(pauseWriterThreshold: 0, resumeWriterThreshold: 0));
                    await pipe.Writer.WriteAsync(blob.AsMemory(0, writePos)).ConfigureAwait(false);
                    await pipe.Writer.CompleteAsync().ConfigureAwait(false);
                    await remote.ProviderForTests.WriteDataFileAsync(fileId, 0UL, writePos, isBundled: false, pipe.Reader).ConfigureAwait(false);
                    remote.Directory.PublishSlot(slotId, gen, writePos, writePos, count);

                    try
                    {
                        for (int i = 0; i < count; i++)
                        {
                            var orig = originals[i];
                            int frameBytes = SpillLayout.ComputeRecordFrameBytes((int)orig.Length);
                            var dest = SpillTableEntry.Create(
                                orig.PageId,
                                orig.SpillVersion,
                                SpillLocationKind.RemoteBlob,
                                slotId,
                                (uint)offsets[i],
                                orig.Length,
                                orig.RecordClass,
                                orig.PlacementClass,
                                chunkGeneration: gen);

                            bool swapped;
                            lock (handle.Table.SyncRoot)
                            {
                                swapped = handle.Table.TryConditionalMove_Locked(
                                    orig.PageId,
                                    orig.SpillVersion,
                                    orig.LocationKind,
                                    orig.Location,
                                    orig.Offset,
                                    in dest,
                                    expectedChunkGeneration: orig.ChunkGeneration);
                            }

                            if (swapped)
                            {
                                store.ReleaseStorageForEntry(in orig);
                                totalMoved++;
                            }
                            else
                            {
                                remote.ReleaseRecord(slotId, gen, frameBytes);
                            }
                        }
                    }
                    finally
                    {
                        remote.Directory.EndPublish(slotId, gen, out _, out _, out _);
                    }
                }
            }

            return totalMoved;
        }

        [Fact]
        public async Task BEpsilonTreeStage_YieldingRemoteProvider_ReadsOffloadedPagesAndCommitsCleanly()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_beps_remote_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var streamMem = new StreamMemoryManager("beps_remote_yield");
                using var meter = new Meter($"beps_remote_m_{Guid.NewGuid():N}");
                using var remoteProvider = new YieldingRemoteMemoryProvider();
                using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                }))
                {
                    var options = new StateManagerOptions
                    {
                        PersistentStorage = persistent,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") },
                        CachePageCount = 64,
                        MinCachePageCount = 32,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        SpillStoreOptions = new SpillStoreOptions
                        {
                            UseSpillStore = true,
                            BufferBytes = 2L * 1024 * 1024,
                            RemoteStorageProvider = remoteProvider,
                            RemoteBlobTargetBytesForTests = 4 * 1024 * 1024
                        }
                    };

                    using (var sm = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, "beps_remote", streamMem))
                    {
                        await sm.InitializeAsync();
                        var client = sm.GetOrCreateClient("beps_op");
                        var alloc = streamMem.CreateOperatorMemoryManager("beps_op");

                        var mainTree = await MultiJoinInputState.CreateWriter(
                            client,
                            "main",
                            new List<int> { 0 },
                            2,
                            alloc,
                            ephemeral: false,
                            pageSizeBytes: 1024);

                        string pad = new string('p', 64);
                        var seedRows = Enumerable.Range(0, 600).Select(i => ((long)(i * 10), $"seed_{i}_{pad}", 1)).ToList();
                        var seed = CreateIntStringBatch(seedRows, GlobalMemoryManager.Instance);
                        try
                        {
                            mainTree.Prepare(seed.EventBatchData, seed.Count);
                            for (int i = 0; i < seed.Count; i++) mainTree.Values[i] = new MultiJoinWeight(1);
                            await mainTree.Inserter.ApplyBatch(mainTree.Refs, mainTree.Values, seed.Count, mainTree.Sorted, mainTree.Tags, new MultiJoinSecondaryMutator(2), seed.Count * 96);
                            mainTree.Release(seed.Count);
                        }
                        finally { seed.Return(); }

                        await using var stage = new BEpsilonTreeStage(
                            client,
                            alloc,
                            new List<int> { 0 },
                            2,
                            "beps_remote_stg",
                            keepZeroWeightTombstones: false,
                            alignChunksToKeyOrder: false,
                            rootFlushBytes: 8 * 1024,
                            l1FlushBytes: 8 * 1024,
                            globalMaxBufferedBytes: 16L * 1024 * 1024,
                            bufferPageTargetBytes: 4 * 1024,
                            scheduler: TaskScheduler.Default,
                            emitChunkRows: 64);
                        stage.SetKeyRouter(mainTree.Tree as IBPlusTreeKeyRouter<ColumnRowReference>);

                        var expected = new Dictionary<(long, string), long>();
                        for (int b = 0; b < 6; b++)
                        {
                            var rows = new List<(long, string, int)>(250);
                            for (int r = 0; r < 250; r++)
                            {
                                long k = ((b * 250 + r) * 37) % 6000;
                                string v = $"val_{b}_{r}_{pad}";
                                rows.Add((k, v, 1));
                                expected[(k, v)] = expected.GetValueOrDefault((k, v)) + 1;
                            }
                            var batch = CreateIntStringBatch(rows, GlobalMemoryManager.Instance);
                            try
                            {
                                long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                                stage.AddBatch(batch, bytes);
                            }
                            finally { batch.Return(); }

                            var plan = stage.DetachLiveBatchesToPlan();
                            while (!stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, out long missingPageId))
                            {
                                await stage.WarmKeyRouterNodeAsync(missingPageId);
                            }
                            await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: b == 5, alloc, CancellationToken.None);
                        }

                        // Offload both main-tree evicted pages and B-epsilon direct staging pages to the yielding remote provider.
                        int moved = await OffloadStateManagerTreesToRemoteForTestAsync(sm);
                        Assert.True(moved > 0, "Expected spilled main-tree and B-epsilon staging pages to offload.");

                        // Drain every staged row back through the yielding remote provider.
                        var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                        var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, alloc, CancellationToken.None);
                        var actual = new Dictionary<(long, string), long>();
                        await foreach (var item in ch.Reader.ReadAllAsync())
                        {
                            if (item.Chunk == null)
                            {
                                if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                                continue;
                            }
                            try
                            {
                                for (int r = 0; r < item.Chunk.Count; r++)
                                {
                                    long k = item.Chunk.EventBatchData.Columns[0].GetValueAt(r, default).AsLong;
                                    string v = item.Chunk.EventBatchData.Columns[1].GetValueAt(r, default).AsString.ToString();
                                    actual[(k, v)] = actual.GetValueOrDefault((k, v)) + item.Chunk.Weights[r];
                                }
                            }
                            finally
                            {
                                item.Chunk.Return();
                            }
                        }
                        await prod;

                        Assert.True(remoteProvider.RangeReadCount > 0, "Expected B-epsilon elevator drain to read from the yielding remote provider.");
                        Assert.Equal(expected.Count, actual.Count);
                        foreach (var (kv, w) in expected)
                        {
                            Assert.Equal(w, actual[kv]);
                        }
                        Assert.Equal(0L, stage.InFlightBytes);

                        await mainTree.Tree.Commit();
                        await sm.CheckpointAsync();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }
    }
}
