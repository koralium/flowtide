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
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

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
    }
}
