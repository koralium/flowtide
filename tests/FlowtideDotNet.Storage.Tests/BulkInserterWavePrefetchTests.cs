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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public sealed class BulkInserterWavePrefetchTests
    {
        [Fact]
        public async Task EagerWave0_CachedLeadingLeavesOverlapFirstSpilledWave_AndPipelinesWavesOfAtMost16()
        {
            string dir = CreateTempDir("c3_eager_wave0");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_eager_wave0");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 160);

                using var meter = new Meter("c3_eager_wave0");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_eager_wave0", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: false));

                    const int seedCount = 2000;
                    var seedKeys = new long[seedCount];
                    var seedValues = new long[seedCount];
                    var expected = new SortedDictionary<long, long>();
                    for (int i = 0; i < seedCount; i++)
                    {
                        seedKeys[i] = i * 10L;
                        seedValues[i] = i;
                        expected[seedKeys[i]] = seedValues[i];
                    }

                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(seedKeys, seedValues, seedCount, new UpsertMutator(), seedCount * 8);

                    var leaves = await CollectLeafSummariesAsync(tree);
                    Assert.True(leaves.Count >= 100, $"Expected >= 100 leaves, got {leaves.Count}.");

                    await EvictToSpillAsync(stateManager);
                    Assert.True(tree.m_stateClient.HasSpilledPages);

                    // Pick 50 uncached spilled leaves and warm only the first 3 so 47 misses span 3 exact waves (16 + 16 + 15).
                    var spilledLeaves = SelectUncachedLeaves(tree, leaves, count: 50);
                    for (int i = 0; i < 3; i++)
                    {
                        var warmed = await tree.m_stateClient.GetValue(spilledLeaves[i].Id);
                        Assert.NotNull(warmed);
                        warmed!.Return();
                    }

                    var trackingClient = new TrackingStateClient(tree.m_stateClient);
                    var originalClient = tree.m_stateClient;
                    SetTreeStateClient(tree, trackingClient);
                    try
                    {
                        var updateKeys = spilledLeaves.Select(l => l.FirstKey).ToArray();
                        var updateValues = new long[updateKeys.Length];
                        for (int i = 0; i < updateKeys.Length; i++)
                        {
                            updateValues[i] = updateKeys[i] + 100_000L;
                            expected[updateKeys[i]] = updateValues[i];
                        }

                        var (sorted, dupTags) = PrepareSortedBatch(updateKeys);
                        int prefetchCountAtFirstMutate = -1;
                        int prefetchCountAtWave0FirstLeaf = -1;
                        int mutatedCount = 0;
                        var mutator = new CallbackUpsertMutator(() =>
                        {
                            int idx = mutatedCount++;
                            if (idx == 0)
                            {
                                prefetchCountAtFirstMutate = trackingClient.StartPrefetchCalls;
                            }
                            else if (idx == 3)
                            {
                                // Wave 1 must already have started before Wave 0's first leaf mutates.
                                prefetchCountAtWave0FirstLeaf = trackingClient.StartPrefetchCalls;
                            }
                        });

                        await inserter.ApplyBatchWithLeafPrefetch(updateKeys, updateValues, updateKeys.Length, sorted, dupTags, mutator, updateKeys.Length * 8);

                        Assert.Equal(1, prefetchCountAtFirstMutate);
                        Assert.Equal(2, prefetchCountAtWave0FirstLeaf);
                        Assert.Equal(0, trackingClient.FetchBatchCalls);
                        Assert.Equal(3, trackingClient.StartPrefetchCalls);
                        Assert.Equal(3, trackingClient.CompletedPrefetchCalls);
                        Assert.All(trackingClient.WaveSizes, sz => Assert.InRange(sz, 2, 16));
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }

                    await AssertTreeContentsAsync(tree, expected);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task AllColdChunk_FetchesWave0AndPipelinesSubsequentWaves_WithExactContents()
        {
            string dir = CreateTempDir("c3_all_cold");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_all_cold");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 160);

                using var meter = new Meter("c3_all_cold");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_all_cold", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: false));

                    const int seedCount = 2000;
                    var seedKeys = new long[seedCount];
                    var seedValues = new long[seedCount];
                    var expected = new SortedDictionary<long, long>();
                    for (int i = 0; i < seedCount; i++)
                    {
                        seedKeys[i] = i * 10L;
                        seedValues[i] = i;
                        expected[seedKeys[i]] = seedValues[i];
                    }

                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(seedKeys, seedValues, seedCount, new UpsertMutator(), seedCount * 8);

                    var leaves = await CollectLeafSummariesAsync(tree);
                    await EvictToSpillAsync(stateManager);
                    Assert.True(tree.m_stateClient.HasSpilledPages);

                    // Target 50 strictly cold leaves: 1 sync Wave 0 (16) + 3 pipelined waves (16 + 16 + 2).
                    var coldLeaves = SelectUncachedLeaves(tree, leaves, count: 50);

                    var trackingClient = new TrackingStateClient(tree.m_stateClient);
                    var originalClient = tree.m_stateClient;
                    SetTreeStateClient(tree, trackingClient);
                    try
                    {
                        var insertKeys = coldLeaves.Select(l => l.FirstKey + 5L).ToArray();
                        var insertValues = new long[insertKeys.Length];
                        for (int i = 0; i < insertKeys.Length; i++)
                        {
                            insertValues[i] = insertKeys[i] + 50_000L;
                            expected[insertKeys[i]] = insertValues[i];
                        }

                        var (sorted, dupTags) = PrepareSortedBatch(insertKeys);
                        await inserter.ApplyBatchWithLeafPrefetch(insertKeys, insertValues, insertKeys.Length, sorted, dupTags, new UpsertMutator(), insertKeys.Length * 8);

                        Assert.Equal(1, trackingClient.FetchBatchCalls);
                        Assert.Equal(3, trackingClient.StartPrefetchCalls);
                        Assert.Equal(3, trackingClient.CompletedPrefetchCalls);
                        Assert.All(trackingClient.WaveSizes, sz => Assert.InRange(sz, 2, 16));
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }

                    await AssertTreeContentsAsync(tree, expected);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task CachedPrefixLongerThan64_AndLongCachedGap_StartsWavePrefetchBeforeMutation()
        {
            string dir = CreateTempDir("c3_long_prefix_gap");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_long_prefix_gap");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                // CachePageCount = 320 -> MaxHeldPages = 160 so a 140-leaf chunk fits in one chunk.
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 320);

                using var meter = new Meter("c3_long_prefix_gap");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_long_prefix_gap", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: false));

                    const int seedCount = 4200;
                    var seedKeys = new long[seedCount];
                    var seedValues = new long[seedCount];
                    var expected = new SortedDictionary<long, long>();
                    for (int i = 0; i < seedCount; i++)
                    {
                        seedKeys[i] = i * 10L;
                        seedValues[i] = i;
                        expected[seedKeys[i]] = seedValues[i];
                    }

                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(seedKeys, seedValues, seedCount, new UpsertMutator(), seedCount * 8);

                    var leaves = await CollectLeafSummariesAsync(tree);
                    await EvictToSpillAsync(stateManager);

                    // Layout in one 154-leaf chunk: [0..69] cached (70 > 64), [70..85] cold (full Wave 0 = 16),
                    // [86..149] cached (64-leaf cached gap), [150..153] cold (Wave 1 = 4).
                    var selected = SelectUncachedLeaves(tree, leaves, count: 154);
                    Assert.True(tree.m_stateClient.MaxHeldPages >= selected.Count);

                    for (int i = 0; i < 70; i++)
                    {
                        (await tree.m_stateClient.GetValue(selected[i].Id))!.Return();
                    }
                    for (int i = 86; i < 150; i++)
                    {
                        (await tree.m_stateClient.GetValue(selected[i].Id))!.Return();
                    }

                    var trackingClient = new TrackingStateClient(tree.m_stateClient);
                    var originalClient = tree.m_stateClient;
                    SetTreeStateClient(tree, trackingClient);
                    try
                    {
                        var updateKeys = selected.Select(l => l.FirstKey).ToArray();
                        var updateValues = new long[updateKeys.Length];
                        for (int i = 0; i < updateKeys.Length; i++)
                        {
                            updateValues[i] = updateKeys[i] + 77_000L;
                            expected[updateKeys[i]] = updateValues[i];
                        }
                        var (sorted, dupTags) = PrepareSortedBatch(updateKeys);

                        int prefetchCountAtFirstMutate = -1;
                        int prefetchCountAtFirstMissMutate = -1;
                        int mutated = 0;
                        var mutator = new CallbackUpsertMutator(() =>
                        {
                            int idx = mutated++;
                            if (idx == 0)
                            {
                                prefetchCountAtFirstMutate = trackingClient.StartPrefetchCalls;
                            }
                            else if (idx == 70)
                            {
                                prefetchCountAtFirstMissMutate = trackingClient.StartPrefetchCalls;
                            }
                        });

                        await inserter.ApplyBatchWithLeafPrefetch(updateKeys, updateValues, updateKeys.Length, sorted, dupTags, mutator, updateKeys.Length * 8);

                        Assert.Equal(1, prefetchCountAtFirstMutate);
                        Assert.Equal(2, prefetchCountAtFirstMissMutate);
                        Assert.Equal(0, trackingClient.FetchBatchCalls);
                        Assert.Equal(2, trackingClient.StartPrefetchCalls);
                        Assert.Equal(2, trackingClient.CompletedPrefetchCalls);
                        Assert.Equal(new[] { 16, 4 }, trackingClient.WaveSizes);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }

                    await AssertTreeContentsAsync(tree, expected);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task MultiChunkBatch_EagerWave0AcrossChunks_PreservesExactContentsAndZeroLeaks()
        {
            string dir = CreateTempDir("c3_multi_chunk");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_multi_chunk");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                // CachePageCount = 96 -> MaxHeldPages = 48 so 70 leaves force 2 chunks (48 + 22).
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 96);

                using var meter = new Meter("c3_multi_chunk");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_multi_chunk", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: false));

                    const int seedCount = 2400;
                    var seedKeys = new long[seedCount];
                    var seedValues = new long[seedCount];
                    var expected = new SortedDictionary<long, long>();
                    for (int i = 0; i < seedCount; i++)
                    {
                        seedKeys[i] = i * 10L;
                        seedValues[i] = i;
                        expected[seedKeys[i]] = seedValues[i];
                    }

                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(seedKeys, seedValues, seedCount, new UpsertMutator(), seedCount * 8);

                    var leaves = await CollectLeafSummariesAsync(tree);
                    await EvictToSpillAsync(stateManager);

                    var selected = SelectUncachedLeaves(tree, leaves, count: 70);
                    Assert.Equal(48, tree.m_stateClient.MaxHeldPages);
                    // Warm chunk 1 lead (index 0) and chunk 2 lead (index 48) so both chunks launch eager Wave 0.
                    (await tree.m_stateClient.GetValue(selected[0].Id))!.Return();
                    (await tree.m_stateClient.GetValue(selected[48].Id))!.Return();

                    var trackingClient = new TrackingStateClient(tree.m_stateClient);
                    var originalClient = tree.m_stateClient;
                    SetTreeStateClient(tree, trackingClient);
                    try
                    {
                        var updateKeys = selected.Select(l => l.FirstKey).ToArray();
                        var updateValues = new long[updateKeys.Length];
                        for (int i = 0; i < updateKeys.Length; i++)
                        {
                            updateValues[i] = updateKeys[i] + 33_000L;
                            expected[updateKeys[i]] = updateValues[i];
                        }
                        var (sorted, dupTags) = PrepareSortedBatch(updateKeys);

                        await inserter.ApplyBatchWithLeafPrefetch(updateKeys, updateValues, updateKeys.Length, sorted, dupTags, new UpsertMutator(), updateKeys.Length * 8);

                        Assert.Equal(0, trackingClient.FetchBatchCalls);
                        Assert.True(trackingClient.StartPrefetchCalls >= 5, $"Expected >= 5 pipelined waves across 2 chunks, got {trackingClient.StartPrefetchCalls}.");
                        Assert.Equal(trackingClient.StartPrefetchCalls, trackingClient.CompletedPrefetchCalls);
                        Assert.Equal(0, trackingClient.DisposedPrefetchCalls);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }

                    await AssertTreeContentsAsync(tree, expected);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task UsePreviousPointers_WaveSplitMutatingPrefetchedNextLeaf_PreservesDoublyLinkedChain(bool evictNextBeforeWaveComplete)
        {
            string dir = CreateTempDir($"c3_prev_ptr_{evictNextBeforeWaveComplete}");
            try
            {
                using var streamMem = new StreamMemoryManager($"c3_prev_ptr_{evictNextBeforeWaveComplete}");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 160);

                using var meter = new Meter("c3_prev_ptr");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_prev_ptr", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: true));

                    // Secondary filler tree on the same cache to deterministically evict modified successors without blocking.
                    var fillerClient = stateManager.GetOrCreateClient("filler");
                    var fillerTree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await fillerClient.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "filler_tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: false));
                    var fillerInserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(fillerTree);
                    long nextFillerKey = 1;

                    const int seedCount = 2000;
                    var seedKeys = new long[seedCount];
                    var seedValues = new long[seedCount];
                    var expected = new SortedDictionary<long, long>();
                    for (int i = 0; i < seedCount; i++)
                    {
                        seedKeys[i] = i * 100L;
                        seedValues[i] = i;
                        expected[seedKeys[i]] = seedValues[i];
                    }

                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(seedKeys, seedValues, seedCount, new UpsertMutator(), seedCount * 8);

                    var leaves = await CollectLeafSummariesAsync(tree);
                    int initialLeafCount = leaves.Count;
                    await EvictToSpillAsync(stateManager);
                    Assert.True(tree.m_stateClient.HasSpilledPages);

                    // Find a contiguous run of 40 uncached spilled leaves so run[0].next == run[1] and run[16].next == run[17].
                    var run = FindContiguousUncachedRun(tree, leaves, length: 40);
                    var syncClient = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;
                    Assert.True(syncClient.SpillTreeForTests.TryGetVersion(run[1].Id, out long run1SpillVerBefore));
                    Assert.True(syncClient.SpillTreeForTests.TryGetVersion(run[17].Id, out long run17SpillVerBefore));

                    // Warm only run[0] so Eager Wave 0 prefetches run[1..16] while run[0] splits and mutates run[1].previous.
                    var warmedLead = await tree.m_stateClient.GetValue(run[0].Id);
                    Assert.NotNull(warmedLead);
                    warmedLead!.Return();

                    var targetBeforeVersions = new Dictionary<long, long>
                    {
                        [run[1].Id] = run1SpillVerBefore,
                        [run[17].Id] = run17SpillVerBefore
                    };
                    int verifiedCachedTargets = 0;
                    int verifiedEvictedAndRespilledTargets = 0;

                    var trackingClient = new TrackingStateClient(
                        tree.m_stateClient,
                        onBeforeCompletePrefetch: async batchKeys =>
                        {
                            foreach (long targetId in targetBeforeVersions.Keys)
                            {
                                if (Array.IndexOf(batchKeys, targetId) < 0)
                                {
                                    continue;
                                }
                                if (evictNextBeforeWaveComplete)
                                {
                                    // Deterministically force targetId out of S3-FIFO and verify a strictly newer spill version V2.
                                    await ForceEvictSpecificPageAsync(stateManager, fillerInserter, targetId, () => nextFillerKey += 1000L);
                                    Assert.False(stateManager.CacheTable.TryPeekEntry(targetId, out _),
                                        $"Expected modified next leaf {targetId} to be evicted from cache before wave completion.");
                                    Assert.True(syncClient.SpillTreeForTests.TryGetVersion(targetId, out long verAfter),
                                        $"Expected modified next leaf {targetId} to be re-spilled in SpillStore before wave completion.");
                                    Assert.True(verAfter > targetBeforeVersions[targetId],
                                        $"Expected newer spill version for leaf {targetId}: before={targetBeforeVersions[targetId]}, after={verAfter}.");
                                    verifiedEvictedAndRespilledTargets++;
                                }
                                else
                                {
                                    Assert.True(stateManager.CacheTable.TryPeekEntry(targetId, out _),
                                        $"Expected modified next leaf {targetId} to remain cached before wave completion.");
                                    verifiedCachedTargets++;
                                }
                            }
                        });

                    var originalClient = tree.m_stateClient;
                    SetTreeStateClient(tree, trackingClient);
                    try
                    {
                        var batchKeysList = new List<long>();
                        var batchValuesList = new List<long>();

                        int[] splitPositions = { 0, 16 };
                        foreach (int pos in splitPositions)
                        {
                            long low = run[pos].FirstKey;
                            long high = run[pos].LastKey;
                            int added = 0;
                            for (long k = low + 1; k < high && added < 36; k++)
                            {
                                if (!expected.ContainsKey(k))
                                {
                                    batchKeysList.Add(k);
                                    batchValuesList.Add(k * 3);
                                    expected[k] = k * 3;
                                    added++;
                                }
                            }
                        }

                        for (int i = 0; i < run.Count; i++)
                        {
                            long k = run[i].FirstKey + 50L;
                            if (!expected.ContainsKey(k) && k < run[i].LastKey)
                            {
                                batchKeysList.Add(k);
                                batchValuesList.Add(k * 7);
                                expected[k] = k * 7;
                            }
                            else
                            {
                                batchKeysList.Add(run[i].FirstKey);
                                batchValuesList.Add(run[i].FirstKey + 111L);
                                expected[run[i].FirstKey] = run[i].FirstKey + 111L;
                            }
                        }

                        var batchKeys = batchKeysList.ToArray();
                        var batchValues = batchValuesList.ToArray();
                        var (sorted, dupTags) = PrepareSortedBatch(batchKeys);

                        await inserter.ApplyBatchWithLeafPrefetch(batchKeys, batchValues, batchKeys.Length, sorted, dupTags, new UpsertMutator(), batchKeys.Length * 8);

                        Assert.True(trackingClient.StartPrefetchCalls >= 2, $"Expected >= 2 overlapped prefetch waves, got {trackingClient.StartPrefetchCalls}.");
                        Assert.Equal(trackingClient.StartPrefetchCalls, trackingClient.CompletedPrefetchCalls);
                        Assert.Contains(trackingClient.PrefetchedBatches, b => Array.IndexOf(b, run[1].Id) >= 0);
                        Assert.Contains(trackingClient.PrefetchedBatches, b => Array.IndexOf(b, run[17].Id) >= 0);

                        if (evictNextBeforeWaveComplete)
                        {
                            Assert.Equal(2, verifiedEvictedAndRespilledTargets);
                        }
                        else
                        {
                            Assert.Equal(2, verifiedCachedTargets);
                        }
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }

                    // Verify splits actually created new leaves and rewired run[1].previous and run[17].previous.
                    var afterLeaves = await CollectLeafSummariesAsync(tree);
                    Assert.True(afterLeaves.Count > initialLeafCount, $"Expected splits to grow leaf count beyond {initialLeafCount}, got {afterLeaves.Count}.");

                    var run1Leaf = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(run[1].Id))!;
                    try { Assert.NotEqual(run[0].Id, run1Leaf.previous); } finally { run1Leaf.Return(); }

                    var run17Leaf = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(run[17].Id))!;
                    try { Assert.NotEqual(run[16].Id, run17Leaf.previous); } finally { run17Leaf.Return(); }

                    await AssertTreeContentsAsync(tree, expected);
                    await AssertDoublyLinkedLeafChainIntegrityAsync(tree);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task FaultDuringMutationWithActivePendingPrefetch_DisposesPrefetchHandleAndReleasesAllHeldLeaves()
        {
            string dir = CreateTempDir("c3_fault_prefetch");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_fault_prefetch");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 160);

                using var meter = new Meter("c3_fault_prefetch");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_fault_prefetch", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: false));

                    const int seedCount = 2000;
                    var seedKeys = new long[seedCount];
                    var seedValues = new long[seedCount];
                    for (int i = 0; i < seedCount; i++)
                    {
                        seedKeys[i] = i * 10L;
                        seedValues[i] = i;
                    }

                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(seedKeys, seedValues, seedCount, new UpsertMutator(), seedCount * 8);

                    var leaves = await CollectLeafSummariesAsync(tree);
                    await EvictToSpillAsync(stateManager);

                    var targetLeaves = SelectUncachedLeaves(tree, leaves, count: 20);
                    var warmed = await tree.m_stateClient.GetValue(targetLeaves[0].Id);
                    warmed!.Return();

                    var trackingClient = new TrackingStateClient(tree.m_stateClient);
                    var originalClient = tree.m_stateClient;
                    SetTreeStateClient(tree, trackingClient);
                    try
                    {
                        var faultKeys = targetLeaves.Select(l => l.FirstKey).ToArray();
                        var faultValues = new long[faultKeys.Length];
                        var (sorted, dupTags) = PrepareSortedBatch(faultKeys);
                        var throwingMutator = new CallbackUpsertMutator(() => throw new InvalidOperationException("injected mutation fault"));

                        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                            await inserter.ApplyBatchWithLeafPrefetch(faultKeys, faultValues, faultKeys.Length, sorted, dupTags, throwingMutator, faultKeys.Length * 8));
                        Assert.Equal("injected mutation fault", ex.Message);

                        Assert.Equal(1, trackingClient.StartPrefetchCalls);
                        Assert.Equal(0, trackingClient.CompletedPrefetchCalls);
                        Assert.Equal(1, trackingClient.DisposedPrefetchCalls);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }

                    // Verify held leaf rent returned to baseline (1 = cache rent only) and write lock was released.
                    Assert.True(stateManager.CacheTable.TryPeekEntry(targetLeaves[0].Id, out var entry));
                    Assert.Equal(1, ((BaseNode<long, PrimitiveListKeyContainer<long>>)entry!.Value).RentCount);
                    int ownerThreadId = Environment.CurrentManagedThreadId;
                    bool lockFree = false;
                    int probeThreadId = -1;
                    var probeThread = new Thread(() =>
                    {
                        probeThreadId = Environment.CurrentManagedThreadId;
                        if (Monitor.TryEnter(entry.Value, 0))
                        {
                            lockFree = true;
                            Monitor.Exit(entry.Value);
                        }
                    })
                    {
                        IsBackground = true
                    };
                    probeThread.Start();
                    probeThread.Join();
                    Assert.NotEqual(ownerThreadId, probeThreadId);
                    Assert.True(lockFree);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task PrefetchTerminalFailures_CompleteStartDisposeAndTypeMismatch_ReleaseAllRentsWithoutMasking()
        {
            string dir = CreateTempDir("c3_terminal_faults");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_terminal_faults");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 160);

                using var meter = new Meter("c3_terminal_faults");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_terminal_faults", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: false));

                    const int seedCount = 2000;
                    var seedKeys = Enumerable.Range(0, seedCount).Select(i => i * 10L).ToArray();
                    var seedValues = Enumerable.Range(0, seedCount).Select(i => (long)i).ToArray();
                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(seedKeys, seedValues, seedCount, new UpsertMutator(), seedCount * 8);

                    var leaves = await CollectLeafSummariesAsync(tree);
                    await EvictToSpillAsync(stateManager);

                    var targetLeaves = SelectUncachedLeaves(tree, leaves, count: 20);
                    var leadNode = await tree.m_stateClient.GetValue(targetLeaves[0].Id);
                    leadNode!.Return();

                    var originalClient = tree.m_stateClient;
                    var faultKeys = targetLeaves.Select(l => l.FirstKey).ToArray();
                    var faultValues = new long[faultKeys.Length];
                    var (sorted, dupTags) = PrepareSortedBatch(faultKeys);

                    // 1. StartPrefetchUncachedBatch throws on eager Wave 0 start -> all held leaves return to RentCount == 1.
                    var startFaultClient = new TerminalFaultStateClient(originalClient, throwOnStart: true);
                    SetTreeStateClient(tree, startFaultClient);
                    try
                    {
                        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                            await inserter.ApplyBatchWithLeafPrefetch(faultKeys, faultValues, faultKeys.Length, sorted, dupTags, new UpsertMutator(), faultKeys.Length * 8));
                        Assert.Equal("injected start prefetch fault", ex.Message);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }
                    Assert.True(stateManager.CacheTable.TryPeekEntry(targetLeaves[0].Id, out var entryAfterStart));
                    Assert.Equal(1, ((BaseNode<long, PrimitiveListKeyContainer<long>>)entryAfterStart!.Value).RentCount);

                    // 2. CompleteAsync populates partial results then throws -> partial results AND held leaves return cleanly.
                    var completeFaultClient = new TerminalFaultStateClient(originalClient, throwAfterPartialComplete: true);
                    SetTreeStateClient(tree, completeFaultClient);
                    try
                    {
                        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                            await inserter.ApplyBatchWithLeafPrefetch(faultKeys, faultValues, faultKeys.Length, sorted, dupTags, new UpsertMutator(), faultKeys.Length * 8));
                        Assert.Equal("injected partial complete fault", ex.Message);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }
                    Assert.NotEmpty(completeFaultClient.PartialNodesReturnedBeforeThrow);
                    foreach (var partialNode in completeFaultClient.PartialNodesReturnedBeforeThrow)
                    {
                        Assert.Equal(1, ((BaseNode<long, PrimitiveListKeyContainer<long>>)partialNode).RentCount);
                    }

                    // 3. pendingPrefetch.DisposeAsync throws during unwind from mutation fault -> primary exception preserved, rents returned.
                    await EvictToSpillAsync(stateManager);
                    var targetLeaves3 = SelectUncachedLeaves(tree, leaves, count: 20);
                    (await originalClient.GetValue(targetLeaves3[0].Id))!.Return();
                    var faultKeys3 = targetLeaves3.Select(l => l.FirstKey).ToArray();
                    var faultValues3 = new long[faultKeys3.Length];
                    var (sorted3, dupTags3) = PrepareSortedBatch(faultKeys3);

                    var disposeFaultClient = new TerminalFaultStateClient(originalClient, throwOnDispose: true);
                    SetTreeStateClient(tree, disposeFaultClient);
                    try
                    {
                        var throwingMutator = new CallbackUpsertMutator(() => throw new InvalidOperationException("primary mutation fault"));
                        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                            await inserter.ApplyBatchWithLeafPrefetch(faultKeys3, faultValues3, faultKeys3.Length, sorted3, dupTags3, throwingMutator, faultKeys3.Length * 8));
                        Assert.Equal("primary mutation fault", ex.Message);
                        Assert.Equal(1, disposeFaultClient.DisposeAttempts);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }
                    Assert.True(stateManager.CacheTable.TryPeekEntry(targetLeaves3[0].Id, out var entryAfterDispose));
                    Assert.Equal(1, ((BaseNode<long, PrimitiveListKeyContainer<long>>)entryAfterDispose!.Value).RentCount);

                    // 4. Scalar GetValue fallback returns an unexpected InternalNode -> ExtractLeafOrReturn returns its rent and throws.
                    await EvictToSpillAsync(stateManager);
                    var singleCold = SelectUncachedLeaves(tree, leaves, count: 1);
                    var rootId = originalClient.Metadata!.Root;
                    var wrongTypeClient = new TerminalFaultStateClient(originalClient, returnRootForLeafId: singleCold[0].Id, rootIdForWrongType: rootId);
                    SetTreeStateClient(tree, wrongTypeClient);
                    try
                    {
                        var k1 = new long[] { singleCold[0].FirstKey };
                        var v1 = new long[] { 1 };
                        var (s1, d1) = PrepareSortedBatch(k1);
                        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                            await inserter.ApplyBatchWithLeafPrefetch(k1, v1, 1, s1, d1, new UpsertMutator(), 8));
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }
                    Assert.NotNull(wrongTypeClient.ReturnedWrongTypeNode);
                    Assert.Equal(1, ((BaseNode<long, PrimitiveListKeyContainer<long>>)wrongTypeClient.ReturnedWrongTypeNode!).RentCount);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Theory]
        [InlineData(true, false)]
        [InlineData(false, false)]
        [InlineData(false, true)]
        public async Task NWaySplitAndMutate_MidSplitAllocationFault_ReleasesLocksRentsSiblingMemoryAndRootMetadata(
            bool rootLeafSplit,
            bool usePreviousPointers)
        {
            string dir = CreateTempDir($"c3_nway_fault_{rootLeafSplit}_{usePreviousPointers}");
            try
            {
                using var streamMem = new StreamMemoryManager($"c3_nway_fault_{rootLeafSplit}_{usePreviousPointers}");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 256);

                using var meter = new Meter("c3_nway_fault");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_nway_fault", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var guardKeySerializer = new DisposeGuardKeySerializer(new PrimitiveListKeyContainerSerializer<long>(mem));
                    var faultValueSerializer = new FaultingValueSerializer(new PrimitiveListValueContainerSerializer<long>(mem));
                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>(
                            "tree",
                            new BPlusTreeOptions<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>
                            {
                                PageSizeBytes = 128,
                                UseByteBasedPageSizes = true,
                                UsePreviousPointers = usePreviousPointers,
                                Comparer = new DisposeGuardKeyComparer(),
                                KeySerializer = guardKeySerializer,
                                ValueSerializer = faultValueSerializer,
                                MemoryAllocator = mem
                            });

                    var inserter = new BPlusTreeBulkInserter<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>(tree);
                    long originalRootId;
                    int originalDepth;
                    long expectedNextId = 0;
                    var seededExpected = new SortedDictionary<long, long>();
                    long[] splitKeys;
                    long[] splitValues;

                    if (rootLeafSplit)
                    {
                        var seedKeys = new long[] { 10, 20 };
                        var seedValues = new long[] { 1, 2 };
                        await inserter.ApplyBatch(seedKeys, seedValues, 2, new UpsertMutator(), 16);
                        seededExpected[10] = 1;
                        seededExpected[20] = 2;
                        originalRootId = tree.m_stateClient.Metadata!.Root;
                        originalDepth = tree.m_stateClient.Metadata!.Depth;
                        Assert.Equal(0, originalDepth);

                        splitKeys = Enumerable.Range(1, 60).Select(i => (long)i * 100).ToArray();
                        splitValues = new long[splitKeys.Length];
                    }
                    else
                    {
                        var seedKeys = Enumerable.Range(0, 80).Select(i => i * 100L).ToArray();
                        var seedValues = Enumerable.Range(0, 80).Select(i => (long)i).ToArray();
                        await inserter.ApplyBatch(seedKeys, seedValues, seedKeys.Length, new UpsertMutator(), seedKeys.Length * 8);
                        for (int i = 0; i < seedKeys.Length; i++)
                        {
                            seededExpected[seedKeys[i]] = seedValues[i];
                        }
                        originalRootId = tree.m_stateClient.Metadata!.Root;
                        originalDepth = tree.m_stateClient.Metadata!.Depth;
                        Assert.True(originalDepth >= 1);

                        var leaf0Id = tree.m_stateClient.Metadata!.Left;
                        var leaf0 = (LeafNode<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(leaf0Id))!;
                        long low = leaf0.keys.Get(0);
                        long high = leaf0.keys.Get(leaf0.keys.Count - 1);
                        expectedNextId = leaf0.next;
                        leaf0.Return();
                        Assert.NotEqual(0, expectedNextId);

                        var keysList = new List<long>();
                        for (long k = low + 1; k < high && keysList.Count < 50; k++)
                        {
                            if (k % 100 != 0)
                            {
                                keysList.Add(k);
                            }
                        }
                        splitKeys = keysList.ToArray();
                        splitValues = new long[splitKeys.Length];
                    }

                    guardKeySerializer.ResetTracking();
                    faultValueSerializer.ResetCounter();
                    faultValueSerializer.FailOnCreateEmptyCall = 2;
                    var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                        await inserter.ApplyBatch(splitKeys, splitValues, splitKeys.Length, new UpsertMutator(), splitKeys.Length * 8));
                    Assert.Equal("injected CreateEmpty fault", ex.Message);
                    faultValueSerializer.FailOnCreateEmptyCall = 0;

                    // Split-allocated containers disposed synchronously on the creator thread.
                    int expectedCreatedContainers = rootLeafSplit ? 3 : 2;
                    Assert.Equal(expectedCreatedContainers, guardKeySerializer.CreatedSinceResetCount);
                    Assert.Equal(0, guardKeySerializer.LiveSinceResetCount);
                    Assert.Equal(expectedCreatedContainers, guardKeySerializer.DisposedOnCreatorThreadCount);

                    Assert.Equal(originalRootId, tree.m_stateClient.Metadata!.Root);
                    Assert.Equal(originalDepth, tree.m_stateClient.Metadata!.Depth);

                    // Dedicated OS thread Monitor.TryEnter verifies no write lock remains held on any thread.
                    var rootNode = await tree.m_stateClient.GetValue(originalRootId);
                    Assert.NotNull(rootNode);
                    await AssertLockNotHeldCrossThreadAsync(rootNode!);
                    rootNode!.Return();

                    var leftLeaf = (LeafNode<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Left))!;
                    await AssertLockNotHeldCrossThreadAsync(leftLeaf);
                    leftLeaf.Return();

                    if (usePreviousPointers)
                    {
                        Assert.NotEqual(0, expectedNextId);
                        var nextLeaf = await tree.m_stateClient.GetValue(expectedNextId);
                        Assert.NotNull(nextLeaf);
                        await AssertLockNotHeldCrossThreadAsync(nextLeaf!);
                        nextLeaf!.Return();
                        Assert.True(stateManager.CacheTable.TryPeekEntry(expectedNextId, out var nextEntry));
                        Assert.Equal(1, ((BaseNode<long, DisposeGuardKeyContainer>)nextEntry!.Value).RentCount);
                    }

                    // Parent must not retain dangling child IDs; all seeded keys and linked-leaf pointers must remain intact.
                    await AssertTreeContentsAsync(tree, seededExpected);
                    if (usePreviousPointers)
                    {
                        await AssertDoublyLinkedLeafChainIntegrityAsync(tree);
                    }
                    await stateManager.CacheTable.ForceCleanup();
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task NWaySplitAndMutate_Phase3ParentInsertFault_ReleasesParentLeafAndNextLocks(bool usePreviousPointers)
        {
            string dir = CreateTempDir($"c3_nway_phase3_fault_{usePreviousPointers}");
            try
            {
                using var streamMem = new StreamMemoryManager($"c3_nway_phase3_fault_{usePreviousPointers}");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 256);

                using var meter = new Meter("c3_nway_phase3_fault");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_nway_phase3_fault", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var guardKeySerializer = new DisposeGuardKeySerializer(new PrimitiveListKeyContainerSerializer<long>(mem));
                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>(
                            "tree",
                            new BPlusTreeOptions<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>
                            {
                                PageSizeBytes = 128,
                                UseByteBasedPageSizes = true,
                                UsePreviousPointers = usePreviousPointers,
                                Comparer = new DisposeGuardKeyComparer(),
                                KeySerializer = guardKeySerializer,
                                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(mem),
                                MemoryAllocator = mem
                            });

                    var inserter = new BPlusTreeBulkInserter<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>(tree);
                    var seedKeys = Enumerable.Range(0, 80).Select(i => i * 100L).ToArray();
                    var seedValues = Enumerable.Range(0, 80).Select(i => (long)i).ToArray();
                    await inserter.ApplyBatch(seedKeys, seedValues, seedKeys.Length, new UpsertMutator(), seedKeys.Length * 8);
                    var expected = new SortedDictionary<long, long>();
                    for (int i = 0; i < seedKeys.Length; i++)
                    {
                        expected[seedKeys[i]] = seedValues[i];
                    }
                    Assert.Equal(1, tree.m_stateClient.Metadata!.Depth);
                    long rootId = tree.m_stateClient.Metadata!.Root;

                    var leaf0Id = tree.m_stateClient.Metadata!.Left;
                    var leaf0 = (LeafNode<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(leaf0Id))!;
                    long low = leaf0.keys.Get(0);
                    long high = leaf0.keys.Get(leaf0.keys.Count - 1);
                    long nextId = leaf0.next;
                    leaf0.Return();
                    Assert.NotEqual(0, nextId);

                    var keysList = new List<long>();
                    for (long k = low + 1; k < high && keysList.Count < 50; k++)
                    {
                        if (k % 100 != 0)
                        {
                            keysList.Add(k);
                        }
                    }
                    var splitKeys = keysList.ToArray();
                    var splitValues = new long[splitKeys.Length];

                    // Fault the first Phase-3 parent separator insert while parent and leaf locks are held.
                    guardKeySerializer.FailNextInsertInternal = true;
                    var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                        await inserter.ApplyBatch(splitKeys, splitValues, splitKeys.Length, new UpsertMutator(), splitKeys.Length * 8));
                    Assert.Equal("injected Insert_Internal fault", ex.Message);
                    Assert.False(guardKeySerializer.FailNextInsertInternal);

                    var rootNode = await tree.m_stateClient.GetValue(rootId);
                    await AssertLockNotHeldCrossThreadAsync(rootNode!);
                    rootNode!.Return();

                    var leftLeaf = await tree.m_stateClient.GetValue(leaf0Id);
                    await AssertLockNotHeldCrossThreadAsync(leftLeaf!);
                    leftLeaf!.Return();

                    if (usePreviousPointers)
                    {
                        var nextLeaf = await tree.m_stateClient.GetValue(nextId);
                        await AssertLockNotHeldCrossThreadAsync(nextLeaf!);
                        nextLeaf!.Return();
                        Assert.True(stateManager.CacheTable.TryPeekEntry(nextId, out var nextEntry));
                        Assert.Equal(1, ((BaseNode<long, DisposeGuardKeyContainer>)nextEntry!.Value).RentCount);
                    }

                    await AssertTreeContentsAsync(tree, expected);
                    if (usePreviousPointers)
                    {
                        await AssertDoublyLinkedLeafChainIntegrityAsync(tree);
                    }
                    await stateManager.CacheTable.ForceCleanup();
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task NWaySplitAndMutate_MidSplitAllocationFault_DoesNotLeaveDanglingChildInParent()
        {
            string dir = CreateTempDir("c3_nway_parent_corrupt");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_nway_parent_corrupt");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 256);

                using var meter = new Meter("c3_nway_parent_corrupt");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_nway_parent_corrupt", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var faultValueSerializer = new FaultingValueSerializer(new PrimitiveListValueContainerSerializer<long>(mem));
                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                            {
                                PageSizeBytes = 128,
                                UseByteBasedPageSizes = true,
                                UsePreviousPointers = false,
                                Comparer = new PrimitiveListComparer<long>(),
                                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(mem),
                                ValueSerializer = faultValueSerializer,
                                MemoryAllocator = mem
                            });

                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    var seedKeys = Enumerable.Range(0, 80).Select(i => i * 100L).ToArray();
                    var seedValues = Enumerable.Range(0, 80).Select(i => (long)i).ToArray();
                    await inserter.ApplyBatch(seedKeys, seedValues, seedKeys.Length, new UpsertMutator(), seedKeys.Length * 8);

                    var leaf0Id = tree.m_stateClient.Metadata!.Left;
                    var leaf0 = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(leaf0Id))!;
                    long low = leaf0.keys.Get(0);
                    long high = leaf0.keys.Get(leaf0.keys.Count - 1);
                    leaf0.Return();

                    var keysList = new List<long>();
                    for (long k = low + 1; k < high && keysList.Count < 50; k++)
                    {
                        if (k % 100 != 0)
                        {
                            keysList.Add(k);
                        }
                    }
                    var splitKeys = keysList.ToArray();
                    var splitValues = new long[splitKeys.Length];

                    var expected = new SortedDictionary<long, long>();
                    for (int i = 0; i < seedKeys.Length; i++)
                    {
                        expected[seedKeys[i]] = seedValues[i];
                    }

                    Assert.Equal(1, tree.m_stateClient.Metadata!.Depth);
                    long rootBeforeId = tree.m_stateClient.Metadata!.Root;
                    var rootBefore = (InternalNode<long, long, PrimitiveListKeyContainer<long>>)(await tree.m_stateClient.GetValue(rootBeforeId))!;
                    int parentChildrenBefore = rootBefore.children.Count;
                    rootBefore.Return();

                    faultValueSerializer.ResetCounter();
                    faultValueSerializer.FailOnCreateEmptyCall = 2;
                    var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                        await inserter.ApplyBatch(splitKeys, splitValues, splitKeys.Length, new UpsertMutator(), splitKeys.Length * 8));
                    Assert.Equal("injected CreateEmpty fault", ex.Message);
                    faultValueSerializer.FailOnCreateEmptyCall = 0;

                    var rootAfter = (InternalNode<long, long, PrimitiveListKeyContainer<long>>)(await tree.m_stateClient.GetValue(rootBeforeId))!;
                    try
                    {
                        Assert.Equal(parentChildrenBefore, rootAfter.children.Count);
                        for (int c = 0; c < rootAfter.children.Count; c++)
                        {
                            var child = await tree.m_stateClient.GetValue(rootAfter.children[c]);
                            Assert.NotNull(child);
                            child!.Return();
                        }
                    }
                    finally
                    {
                        rootAfter.Return();
                    }

                    // Route through parent via iterator Seek (which properly returns rented leaves) on both seeded and aborted split keys.
                    using (var it = tree.CreateIterator())
                    {
                        for (int i = 0; i < seedKeys.Length; i++)
                        {
                            await it.Seek(seedKeys[i]);
                            bool found = false;
                            await foreach (var page in it)
                            {
                                foreach (var kv in page)
                                {
                                    Assert.Equal(seedKeys[i], kv.Key);
                                    Assert.Equal(seedValues[i], kv.Value);
                                    found = true;
                                    break;
                                }
                                break;
                            }
                            Assert.True(found, $"Expected seeded key {seedKeys[i]} to remain readable after mid-split fault.");
                        }
                        for (int i = 0; i < splitKeys.Length; i++)
                        {
                            await it.Seek(splitKeys[i]);
                        }
                    }
                    await AssertTreeContentsAsync(tree, expected);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task NWaySplitAndMutate_NewRootEvictedDuringAddOrUpdate_DoesNotUseAfterFree()
        {
            string dir = CreateTempDir("c3_newroot_uaf");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_newroot_uaf");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 256);

                using var meter = new Meter("c3_newroot_uaf");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_newroot_uaf", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var guardKeySerializer = new DisposeGuardKeySerializer(new PrimitiveListKeyContainerSerializer<long>(mem));
                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>(
                            "tree",
                            new BPlusTreeOptions<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>
                            {
                                PageSizeBytes = 128,
                                UseByteBasedPageSizes = true,
                                UsePreviousPointers = false,
                                Comparer = new DisposeGuardKeyComparer(),
                                KeySerializer = guardKeySerializer,
                                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(mem),
                                MemoryAllocator = mem
                            });

                    var inserter = new BPlusTreeBulkInserter<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>(tree);
                    var seedKeys = new long[] { 10, 20 };
                    var seedValues = new long[] { 1, 2 };
                    await inserter.ApplyBatch(seedKeys, seedValues, 2, new UpsertMutator(), 16);

                    var originalClient = tree.m_stateClient;
                    var evictNewRootClient = new ImmediateEvictInternalAddClient(originalClient);
                    SetTreeStateClient(tree, evictNewRootClient);
                    try
                    {
                        var splitKeys = Enumerable.Range(1, 60).Select(i => (long)i * 100).ToArray();
                        var splitValues = new long[splitKeys.Length];
                        await inserter.ApplyBatch(splitKeys, splitValues, splitKeys.Length, new UpsertMutator(), splitKeys.Length * 8);
                        Assert.True(evictNewRootClient.EvictedInternalCount >= 1);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task NWaySplitAndMutate_LateFaultDuringSiblingRegistrationAndInsert_CleansUpAndRecoversCheckpoint()
        {
            string dir = CreateTempDir("c3_nway_late_fault");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_nway_late_fault");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 256);

                // Part 1: Fault during sibling InsertFrom on a root split -> zero orphan new root registered in m_modified.
                using (var meter1 = new Meter("c3_nway_late_1"))
                using (options.PersistentStorage)
                using (var stateManager1 = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter1, "c3_nway_late_1", streamMem))
                {
                    await stateManager1.InitializeAsync();
                    await stateManager1.CacheTable.StopCleanupTask();

                    var keySerializer = new DisposeGuardKeySerializer(new PrimitiveListKeyContainerSerializer<long>(mem));
                    var client = stateManager1.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>(
                            "tree",
                            new BPlusTreeOptions<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>
                            {
                                PageSizeBytes = 128,
                                UseByteBasedPageSizes = true,
                                UsePreviousPointers = false,
                                Comparer = new DisposeGuardKeyComparer(),
                                KeySerializer = keySerializer,
                                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(mem),
                                MemoryAllocator = mem
                            });

                    var inserter = new BPlusTreeBulkInserter<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(new long[] { 10, 20 }, new long[] { 1, 2 }, 2, new UpsertMutator(), 16);

                    var syncClient = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;
                    int modifiedBefore = syncClient.ModifiedCountForTests;
                    long rootBefore = syncClient.Metadata!.Root;

                    keySerializer.ResetTracking();
                    keySerializer.FailOnInsertFromCall = 2;
                    var splitKeys = Enumerable.Range(1, 60).Select(i => (long)i * 100).ToArray();
                    var splitValues = new long[splitKeys.Length];
                    var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                        await inserter.ApplyBatch(splitKeys, splitValues, splitKeys.Length, new UpsertMutator(), splitKeys.Length * 8));
                    Assert.Equal("injected InsertFrom fault", ex.Message);
                    keySerializer.FailOnInsertFromCall = 0;

                    // Verify zero orphan registrations, synchronous container disposal, and intact old root leaf.
                    Assert.Equal(rootBefore, syncClient.Metadata!.Root);
                    Assert.Equal(modifiedBefore, syncClient.ModifiedCountForTests);
                    Assert.True(keySerializer.CreatedSinceResetCount >= 3);
                    Assert.Equal(0, keySerializer.LiveSinceResetCount);
                    Assert.Equal(keySerializer.CreatedSinceResetCount, keySerializer.DisposedOnCreatorThreadCount);
                    Assert.True(stateManager1.CacheTable.TryPeekEntry(rootBefore, out var oldRootEntry));
                    Assert.Equal(1, ((BaseNode<long, DisposeGuardKeyContainer>)oldRootEntry!.Value).RentCount);
                    await AssertTreeContentsAsync(tree, new SortedDictionary<long, long> { [10] = 1, [20] = 2 });

                    // Part 1b: Phase-2 AddOrUpdate fault on sibling #2 during a root split.
                    keySerializer.ResetTracking();
                    var failRootSecondAddClient = new FailNthAddOrUpdateStateClient(syncClient, failOnCall: 2);
                    SetTreeStateClient(tree, failRootSecondAddClient);
                    try
                    {
                        var exRootAdd = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                            await inserter.ApplyBatch(splitKeys, splitValues, splitKeys.Length, new UpsertMutator(), splitKeys.Length * 8));
                        Assert.Equal("injected AddOrUpdate fault", exRootAdd.Message);
                        Assert.Equal(2, failRootSecondAddClient.AddOrUpdateCalls);
                        Assert.Single(failRootSecondAddClient.RegisteredKeys);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, syncClient);
                    }
                    Assert.Equal(rootBefore, syncClient.Metadata!.Root);
                    Assert.Equal(modifiedBefore + 1, syncClient.ModifiedCountForTests);
                    Assert.True(stateManager1.CacheTable.TryPeekEntry(failRootSecondAddClient.RegisteredKeys[0], out var rootSplitSibling1));
                    Assert.IsType<LeafNode<long, long, DisposeGuardKeyContainer, PrimitiveListValueContainer<long>>>(rootSplitSibling1!.Value);
                    Assert.Equal(1, ((BaseNode<long, DisposeGuardKeyContainer>)rootSplitSibling1!.Value).RentCount);
                    Assert.True(stateManager1.CacheTable.TryPeekEntry(rootBefore, out var oldRootEntryAfterPhase2));
                    Assert.Equal(1, ((BaseNode<long, DisposeGuardKeyContainer>)oldRootEntryAfterPhase2!.Value).RentCount);
                    // Only registered sibling #1 remains live; new root and unregistered siblings disposed on creator thread.
                    Assert.Equal(1, keySerializer.LiveSinceResetCount);
                    Assert.Equal(keySerializer.CreatedSinceResetCount - 1, keySerializer.DisposedOnCreatorThreadCount);
                    await AssertTreeContentsAsync(tree, new SortedDictionary<long, long> { [10] = 1, [20] = 2 });
                }

                // Part 2: Phase-2 AddOrUpdate fault on sibling #2 with checkpoint recovery.
                string dir2 = CreateTempDir("c3_nway_late_reg");
                try
                {
                    var options2 = new StateManagerOptions
                    {
                        CachePageCount = 256,
                        MinCachePageCount = 0,
                        PersistentStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                        {
                            FileProvider = new MemoryFileProvider()
                        }),
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir2, "temp") },
                        SpillStoreOptions = new SpillStoreOptions
                        {
                            UseSpillStore = true,
                            LocalDirectory = Path.Combine(dir2, "spill")
                        }
                    };
                    var seedKeys = Enumerable.Range(0, 80).Select(i => i * 100L).ToArray();
                    var seedValues = Enumerable.Range(0, 80).Select(i => (long)i).ToArray();
                    var expected = new SortedDictionary<long, long>();
                    for (int i = 0; i < seedKeys.Length; i++)
                    {
                        expected[seedKeys[i]] = seedValues[i];
                    }

                    using (var meter2 = new Meter("c3_nway_late_2"))
                    using (options2.PersistentStorage)
                    using (var stateManager2 = new StateManagerSync<object>(
                        options2, NullLoggerFactory.Instance, meter2, "c3_nway_late_2", streamMem))
                    {
                        await stateManager2.InitializeAsync();
                        await stateManager2.CacheTable.StopCleanupTask();

                        var client = stateManager2.GetOrCreateClient("node1");
                        var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                            await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                                "tree",
                                CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: true));

                        var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                        await inserter.ApplyBatch(seedKeys, seedValues, seedKeys.Length, new UpsertMutator(), seedKeys.Length * 8);
                        await tree.Commit();
                        await stateManager2.CheckpointAsync(includeIndex: false);

                        var leaf0Id = tree.m_stateClient.Metadata!.Left;
                        var leaf0 = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(leaf0Id))!;
                        long low = leaf0.keys.Get(0);
                        long high = leaf0.keys.Get(leaf0.keys.Count - 1);
                        leaf0.Return();

                        var splitKeysList = new List<long>();
                        for (long k = low + 1; k < high && splitKeysList.Count < 50; k++)
                        {
                            if (k % 100 != 0)
                            {
                                splitKeysList.Add(k);
                            }
                        }
                        var splitKeys = splitKeysList.ToArray();
                        var splitValues = new long[splitKeys.Length];

                        // Throw on the 2nd AddOrUpdate call (sibling #2) while sibling #1 is already registered and sibling #3 is unregistered.
                        var originalClient = tree.m_stateClient;
                        var failSecondAddClient = new FailNthAddOrUpdateStateClient(originalClient, failOnCall: 2);
                        SetTreeStateClient(tree, failSecondAddClient);
                        try
                        {
                            var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                                await inserter.ApplyBatch(splitKeys, splitValues, splitKeys.Length, new UpsertMutator(), splitKeys.Length * 8));
                            Assert.Equal("injected AddOrUpdate fault", ex.Message);
                            Assert.Equal(2, failSecondAddClient.AddOrUpdateCalls);
                        }
                        finally
                        {
                            SetTreeStateClient(tree, originalClient);
                        }

                        // Verify untouched parent, registered sibling #1 rent count, cross-thread lock release, and tree integrity.
                        Assert.Single(failSecondAddClient.RegisteredKeys);
                        Assert.True(stateManager2.CacheTable.TryPeekEntry(failSecondAddClient.RegisteredKeys[0], out var regSibling1Entry));
                        Assert.Equal(1, ((BaseNode<long, PrimitiveListKeyContainer<long>>)regSibling1Entry!.Value).RentCount);
                        var rootNode = await originalClient.GetValue(originalClient.Metadata!.Root);
                        await AssertLockNotHeldCrossThreadAsync(rootNode!);
                        rootNode!.Return();
                        await AssertTreeContentsAsync(tree, expected);
                        await AssertDoublyLinkedLeafChainIntegrityAsync(tree);

                        // Recover checkpoint cleanly and verify a new batch succeeds on the recovered tree.
                        await stateManager2.InitializeAsync();
                        var recoveredTree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                            await stateManager2.GetOrCreateClient("node1").GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                                "tree",
                                CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: true));
                        await AssertTreeContentsAsync(recoveredTree, expected);

                        var recoveredInserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(recoveredTree);
                        var postKeys = new long[] { 50, 150, 250 };
                        var postValues = new long[] { 500, 1500, 2500 };
                        await recoveredInserter.ApplyBatch(postKeys, postValues, postKeys.Length, new UpsertMutator(), postKeys.Length * 8);
                        expected[50] = 500;
                        expected[150] = 1500;
                        expected[250] = 2500;
                        await AssertTreeContentsAsync(recoveredTree, expected);
                        await AssertDoublyLinkedLeafChainIntegrityAsync(recoveredTree);
                    }
                }
                finally
                {
                    DeleteTempDir(dir2);
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task PartialWaveNullResult_DoesNotOverlapPendingPrefetchOrLeakRent()
        {
            string dir = CreateTempDir("c3_partial_null_overlap");
            try
            {
                using var streamMem = new StreamMemoryManager("c3_partial_null_overlap");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = CreateSpillStateManagerOptions(dir, cachePageCount: 160);

                using var meter = new Meter("c3_partial_null_overlap");
                using (options.PersistentStorage)
                using (var stateManager = new StateManagerSync<object>(
                    options, NullLoggerFactory.Instance, meter, "c3_partial_null_overlap", streamMem))
                {
                    await stateManager.InitializeAsync();
                    await stateManager.CacheTable.StopCleanupTask();

                    var client = stateManager.GetOrCreateClient("node1");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                            "tree",
                            CreateTreeOptions(mem, pageSizeBytes: 128, usePreviousPointers: false));

                    const int seedCount = 2000;
                    var seedKeys = new long[seedCount];
                    var seedValues = new long[seedCount];
                    for (int i = 0; i < seedCount; i++)
                    {
                        seedKeys[i] = i * 10L;
                        seedValues[i] = i;
                    }

                    var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(tree);
                    await inserter.ApplyBatch(seedKeys, seedValues, seedCount, new UpsertMutator(), seedCount * 8);

                    var leaves = await CollectLeafSummariesAsync(tree);
                    await EvictToSpillAsync(stateManager);

                    var coldLeaves = SelectUncachedLeaves(tree, leaves, count: 50);
                    var overlapClient = new DropSlotOnceStateClient(tree.m_stateClient, dropIndexInFirstBatch: 2);
                    var originalClient = tree.m_stateClient;
                    SetTreeStateClient(tree, overlapClient);
                    try
                    {
                        var updateKeys = coldLeaves.Select(l => l.FirstKey).ToArray();
                        var updateValues = new long[updateKeys.Length];
                        var (sorted, dupTags) = PrepareSortedBatch(updateKeys);

                        await inserter.ApplyBatchWithLeafPrefetch(updateKeys, updateValues, updateKeys.Length, sorted, dupTags, new UpsertMutator(), updateKeys.Length * 8);

                        Assert.True(overlapClient.DroppedOnce);
                        Assert.True(overlapClient.StartPrefetchCalls >= 1);
                        Assert.Equal(0, overlapClient.FetchBatchWhilePrefetchActive);
                        Assert.Equal(0, overlapClient.DisposedWithoutComplete);
                    }
                    finally
                    {
                        SetTreeStateClient(tree, originalClient);
                    }
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        private readonly record struct LeafSummary(long Id, long FirstKey, long LastKey);

        private static async Task AssertLockNotHeldCrossThreadAsync(object monitorTarget)
        {
            int callerThreadId = Environment.CurrentManagedThreadId;
            var tcs = new TaskCompletionSource<(bool Acquired, int ProbeThreadId)>(TaskCreationOptions.RunContinuationsAsynchronously);
            var probeThread = new Thread(() =>
            {
                int probeId = Environment.CurrentManagedThreadId;
                if (!Monitor.TryEnter(monitorTarget, 0))
                {
                    tcs.TrySetResult((false, probeId));
                    return;
                }
                Monitor.Exit(monitorTarget);
                tcs.TrySetResult((true, probeId));
            })
            {
                IsBackground = true
            };
            probeThread.Start();
            var (acquired, probeThreadId) = await tcs.Task;
            Assert.NotEqual(callerThreadId, probeThreadId);
            Assert.True(acquired, "Write lock remained held across thread boundary after exception cleanup.");
        }

        private static async Task EvictToSpillAsync(StateManagerSync<object> stateManager)
        {
            for (int i = 0; i < 64; i++)
            {
                await stateManager.CacheTable.ForceCleanup();
            }
            if (stateManager.SpillStoreForTests != null)
            {
                await stateManager.SpillStoreForTests.FlushAllAsync();
            }
        }

        private static async Task ForceEvictSpecificPageAsync(
            StateManagerSync<object> stateManager,
            BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> fillerInserter,
            long targetPageId,
            Func<long> nextKeyBase)
        {
            for (int round = 0; round < 16 && stateManager.CacheTable.TryPeekEntry(targetPageId, out _); round++)
            {
                long baseKey = nextKeyBase();
                var keys = new long[400];
                var vals = new long[400];
                for (int i = 0; i < keys.Length; i++)
                {
                    keys[i] = baseKey + i;
                    vals[i] = i;
                }
                await fillerInserter.ApplyBatch(keys, vals, keys.Length, new UpsertMutator(), keys.Length * 8);
                for (int c = 0; c < 16 && stateManager.CacheTable.TryPeekEntry(targetPageId, out _); c++)
                {
                    await stateManager.CacheTable.ForceCleanup();
                }
            }
            if (stateManager.SpillStoreForTests != null)
            {
                await stateManager.SpillStoreForTests.FlushAllAsync();
            }
        }

        private static List<LeafSummary> SelectUncachedLeaves(
            BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> tree,
            List<LeafSummary> allLeaves,
            int count)
        {
            var uncached = new List<LeafSummary>(count);
            for (int i = 0; i < allLeaves.Count && uncached.Count < count; i++)
            {
                if (tree.m_stateClient.TryGetCachedValue(allLeaves[i].Id, out var cached))
                {
                    cached!.Return();
                }
                else
                {
                    uncached.Add(allLeaves[i]);
                }
            }
            Assert.True(uncached.Count == count, $"Expected at least {count} uncached spilled leaves, found only {uncached.Count} out of {allLeaves.Count}.");
            return uncached;
        }

        private static List<LeafSummary> FindContiguousUncachedRun(
            BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> tree,
            List<LeafSummary> allLeaves,
            int length)
        {
            var run = new List<LeafSummary>(length);
            for (int i = 0; i < allLeaves.Count; i++)
            {
                if (tree.m_stateClient.TryGetCachedValue(allLeaves[i].Id, out var cached))
                {
                    cached!.Return();
                    run.Clear();
                }
                else
                {
                    run.Add(allLeaves[i]);
                    if (run.Count == length)
                    {
                        return run;
                    }
                }
            }
            Assert.Fail($"Expected a contiguous run of {length} uncached spilled leaves out of {allLeaves.Count}.");
            return run;
        }

        private static StateManagerOptions CreateSpillStateManagerOptions(string dir, int cachePageCount)
        {
            return new StateManagerOptions
            {
                CachePageCount = cachePageCount,
                MinCachePageCount = 0,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "persist") }),
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "temp") },
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    LocalDirectory = Path.Combine(dir, "spill")
                }
            };
        }

        private static BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> CreateTreeOptions(
            IMemoryAllocator mem,
            int pageSizeBytes,
            bool usePreviousPointers)
        {
            return new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
            {
                PageSizeBytes = pageSizeBytes,
                UseByteBasedPageSizes = true,
                UsePreviousPointers = usePreviousPointers,
                Comparer = new PrimitiveListComparer<long>(),
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(mem),
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(mem),
                MemoryAllocator = mem
            };
        }

        private static (int[] sorted, int[] dupTags) PrepareSortedBatch(long[] keys)
        {
            var sorted = new int[keys.Length];
            for (int i = 0; i < keys.Length; i++)
            {
                sorted[i] = i;
            }
            Array.Sort(sorted, (a, b) => keys[a].CompareTo(keys[b]));

            var dupTags = new int[keys.Length];
            int group = 0;
            for (int i = 1; i < keys.Length; i++)
            {
                if (keys[sorted[i]] != keys[sorted[i - 1]])
                {
                    group++;
                }
                dupTags[i] = group;
            }
            return (sorted, dupTags);
        }

        private static async Task<List<LeafSummary>> CollectLeafSummariesAsync(
            BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> tree)
        {
            var result = new List<LeafSummary>();
            long leafId = tree.m_stateClient.Metadata!.Left;
            while (leafId != 0)
            {
                var leaf = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(leafId))!;
                result.Add(new LeafSummary(leaf.Id, leaf.keys.Get(0), leaf.keys.Get(leaf.keys.Count - 1)));
                leafId = leaf.next;
                leaf.Return();
            }
            return result;
        }

        private static async Task AssertDoublyLinkedLeafChainIntegrityAsync<TKeyContainer>(
            BPlusTree<long, long, TKeyContainer, PrimitiveListValueContainer<long>> tree)
            where TKeyContainer : IKeyContainer<long>
        {
            long prevId = 0;
            long leafId = tree.m_stateClient.Metadata!.Left;
            int visited = 0;
            long lastKey = long.MinValue;
            while (leafId != 0)
            {
                var leaf = (LeafNode<long, long, TKeyContainer, PrimitiveListValueContainer<long>>)(await tree.m_stateClient.GetValue(leafId))!;
                try
                {
                    Assert.Equal(prevId, leaf.previous);
                    for (int i = 0; i < leaf.keys.Count; i++)
                    {
                        long k = leaf.keys.Get(i);
                        Assert.True(k > lastKey, $"Out-of-order key {k} after {lastKey} in leaf {leaf.Id}.");
                        lastKey = k;
                    }
                    prevId = leaf.Id;
                    leafId = leaf.next;
                    visited++;
                }
                finally
                {
                    leaf.Return();
                }
            }
            Assert.True(visited >= 2);
        }

        private static async Task AssertTreeContentsAsync<TKeyContainer>(
            BPlusTree<long, long, TKeyContainer, PrimitiveListValueContainer<long>> tree,
            SortedDictionary<long, long> expected)
            where TKeyContainer : IKeyContainer<long>
        {
            var actual = new List<(long Key, long Value)>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var kv in page)
                {
                    actual.Add((kv.Key, kv.Value));
                }
            }
            Assert.Equal(expected.Count, actual.Count);
            int idx = 0;
            foreach (var kv in expected)
            {
                Assert.Equal(kv.Key, actual[idx].Key);
                Assert.Equal(kv.Value, actual[idx].Value);
                idx++;
            }
        }

        private static void SetTreeStateClient<TKeyContainer>(
            BPlusTree<long, long, TKeyContainer, PrimitiveListValueContainer<long>> tree,
            IStateClient<IBPlusTreeNode, BPlusTreeMetadata> client)
            where TKeyContainer : IKeyContainer<long>
        {
            typeof(BPlusTree<long, long, TKeyContainer, PrimitiveListValueContainer<long>>)
                .GetField("m_stateClient", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .SetValue(tree, client);
        }

        private static string CreateTempDir(string prefix)
        {
            string dir = Path.Combine(Path.GetTempPath(), $"{prefix}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            return dir;
        }

        private static void DeleteTempDir(string dir)
        {
            try
            {
                if (Directory.Exists(dir))
                {
                    Directory.Delete(dir, recursive: true);
                }
            }
            catch (IOException)
            {
                // Best-effort temp cleanup.
            }
            catch (UnauthorizedAccessException)
            {
                // Best-effort temp cleanup.
            }
        }

        private struct UpsertMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
                => GenericWriteOperation.Upsert;
        }

        private readonly struct CallbackUpsertMutator : IRowMutator<long, long>
        {
            private readonly Action _onProcess;

            public CallbackUpsertMutator(Action onProcess)
            {
                _onProcess = onProcess;
            }

            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                _onProcess();
                return GenericWriteOperation.Upsert;
            }
        }

        private sealed class FaultingValueSerializer : IBplusTreeValueSerializer<long, PrimitiveListValueContainer<long>>
        {
            private readonly PrimitiveListValueContainerSerializer<long> _inner;
            private int _createEmptyCalls;

            public int FailOnCreateEmptyCall { get; set; }

            public FaultingValueSerializer(PrimitiveListValueContainerSerializer<long> inner)
            {
                _inner = inner;
            }

            public void ResetCounter() => Volatile.Write(ref _createEmptyCalls, 0);

            public PrimitiveListValueContainer<long> CreateEmpty()
            {
                int call = Interlocked.Increment(ref _createEmptyCalls);
                if (FailOnCreateEmptyCall > 0 && call == FailOnCreateEmptyCall)
                {
                    throw new InvalidOperationException("injected CreateEmpty fault");
                }
                return _inner.CreateEmpty();
            }

            public PrimitiveListValueContainer<long> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);

            public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListValueContainer<long> values) => _inner.Serialize(in writer, in values);

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => _inner.InitializeAsync(context);
        }

        private sealed class DisposeGuardKeyContainer : IKeyContainer<long>
        {
            internal readonly PrimitiveListKeyContainer<long> Inner;
            private readonly DisposeGuardKeySerializer _owner;
            private readonly int _creatorThreadId;
            private bool _disposed;

            public bool IsDisposed => Volatile.Read(ref _disposed);

            public DisposeGuardKeyContainer(PrimitiveListKeyContainer<long> inner, DisposeGuardKeySerializer owner)
            {
                Inner = inner;
                _owner = owner;
                _creatorThreadId = Environment.CurrentManagedThreadId;
            }

            private void ThrowIfDisposed()
            {
                if (_disposed)
                {
                    throw new ObjectDisposedException(nameof(DisposeGuardKeyContainer));
                }
            }

            public int Count { get { ThrowIfDisposed(); return Inner.Count; } }
            public int GetByteSize() { ThrowIfDisposed(); return Inner.GetByteSize(); }
            public int GetByteSize(int start, int end) { ThrowIfDisposed(); return Inner.GetByteSize(start, end); }
            public void Add(long key) { ThrowIfDisposed(); Inner.Add(key); }
            public void AddRangeFrom(IKeyContainer<long> container, int start, int count) { ThrowIfDisposed(); Inner.AddRangeFrom(((DisposeGuardKeyContainer)container).Inner, start, count); }
            public int BinarySearch(long key, IComparer<long> comparer) { ThrowIfDisposed(); return Inner.BinarySearch(key, comparer); }
            public void DeleteBatch(ReadOnlySpan<int> positions) { ThrowIfDisposed(); Inner.DeleteBatch(positions); }
            public long Get(in int index) { ThrowIfDisposed(); return Inner.Get(in index); }
            public void Insert(int index, long key) { ThrowIfDisposed(); Inner.Insert(index, key); }
            public void InsertFrom(long[] keys, ReadOnlySpan<int> sortedIndices, ReadOnlySpan<int> targetPositions, Span<int> scratchBuffer)
            {
                ThrowIfDisposed();
                _owner.OnInsertFrom();
                Inner.InsertFrom(keys, sortedIndices, targetPositions, scratchBuffer);
            }
            public void Insert_Internal(int index, long key) { ThrowIfDisposed(); _owner.OnInsertInternal(); Inner.Insert_Internal(index, key); }
            public void RemoveAt(int index) { ThrowIfDisposed(); Inner.RemoveAt(index); }
            public void RemoveRange(int start, int count) { ThrowIfDisposed(); Inner.RemoveRange(start, count); }
            public void Update(int index, long key) { ThrowIfDisposed(); Inner.Update(index, key); }
            public void Dispose()
            {
                if (!_disposed)
                {
                    _disposed = true;
                    _owner.OnContainerDisposed(this, Environment.CurrentManagedThreadId == _creatorThreadId);
                    Inner.Dispose();
                }
            }
        }

        private sealed class DisposeGuardKeyComparer : IBplusTreeComparer<long, DisposeGuardKeyContainer>
        {
            private readonly PrimitiveListComparer<long> _inner = new();
            public bool SeekNextPageForValue => _inner.SeekNextPageForValue;
            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
            public int CompareTo(in long key, in DisposeGuardKeyContainer keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer.Inner, in index);
            public int FindIndex(in long key, in DisposeGuardKeyContainer keyContainer) => _inner.FindIndex(in key, in keyContainer.Inner);
            public FindBoundriesResult FindBoundries(in long key, in DisposeGuardKeyContainer keyContainer, int start, int end) => _inner.FindBoundries(in key, in keyContainer.Inner, start, end);
        }

        private sealed class DisposeGuardKeySerializer : IBPlusTreeKeySerializer<long, DisposeGuardKeyContainer>
        {
            private readonly PrimitiveListKeyContainerSerializer<long> _inner;
            private readonly object _trackLock = new();
            private readonly List<DisposeGuardKeyContainer> _createdSinceReset = new();
            private int _insertFromCalls;
            private int _disposedOnCreatorThreadCount;

            public int FailOnInsertFromCall { get; set; }
            public int CreatedSinceResetCount { get { lock (_trackLock) return _createdSinceReset.Count; } }
            public int LiveSinceResetCount { get { lock (_trackLock) return _createdSinceReset.Count(c => !c.IsDisposed); } }
            public int DisposedOnCreatorThreadCount => Volatile.Read(ref _disposedOnCreatorThreadCount);

            public DisposeGuardKeySerializer(PrimitiveListKeyContainerSerializer<long> inner) => _inner = inner;

            public void ResetTracking()
            {
                lock (_trackLock)
                {
                    _createdSinceReset.Clear();
                    Volatile.Write(ref _disposedOnCreatorThreadCount, 0);
                }
            }

            internal void OnInsertFrom()
            {
                if (FailOnInsertFromCall > 0 && Interlocked.Increment(ref _insertFromCalls) == FailOnInsertFromCall)
                {
                    throw new InvalidOperationException("injected InsertFrom fault");
                }
            }

            public bool FailNextInsertInternal { get; set; }

            internal void OnInsertInternal()
            {
                if (FailNextInsertInternal)
                {
                    FailNextInsertInternal = false;
                    throw new InvalidOperationException("injected Insert_Internal fault");
                }
            }

            internal void OnContainerDisposed(DisposeGuardKeyContainer container, bool onCreatorThread)
            {
                lock (_trackLock)
                {
                    if (onCreatorThread && _createdSinceReset.Contains(container))
                    {
                        Interlocked.Increment(ref _disposedOnCreatorThreadCount);
                    }
                }
            }

            public DisposeGuardKeyContainer CreateEmpty()
            {
                var container = new DisposeGuardKeyContainer(_inner.CreateEmpty(), this);
                lock (_trackLock)
                {
                    _createdSinceReset.Add(container);
                }
                return container;
            }
            public DisposeGuardKeyContainer Deserialize(ref SequenceReader<byte> reader) => new(_inner.Deserialize(ref reader), this);
            public void Serialize(in IBufferWriter<byte> writer, in DisposeGuardKeyContainer values) => _inner.Serialize(in writer, in values.Inner);
            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);
            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => _inner.InitializeAsync(context);
        }

        private abstract class ForwardingStateClientBase : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>
        {
            protected readonly IStateClient<IBPlusTreeNode, BPlusTreeMetadata> Inner;

            protected ForwardingStateClientBase(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner) => Inner = inner;

            public BPlusTreeMetadata? Metadata { get => Inner.Metadata; set => Inner.Metadata = value; }
            public int BPlusTreePageSize => Inner.BPlusTreePageSize;
            public int BPlusTreePageSizeBytes => Inner.BPlusTreePageSizeBytes;
            public long CacheMisses => Inner.CacheMisses;
            public long DirectHits => Inner.DirectHits;
            public int MaxHeldPages => Inner.MaxHeldPages;
            public bool SupportsBatchDirectRead => Inner.SupportsBatchDirectRead;
            public bool HasSpilledPages => Inner.HasSpilledPages;

            public virtual bool AddOrUpdate(in long key, IBPlusTreeNode value) => Inner.AddOrUpdate(in key, value);
            public ValueTask Commit() => Inner.Commit();
            public void Delete(in long key) => Inner.Delete(in key);
            public long GetNewPageId() => Inner.GetNewPageId();
            public virtual ValueTask<IBPlusTreeNode?> GetValue(in long key) => Inner.GetValue(in key);
            public Task InitializeSerializerAsync() => Inner.InitializeSerializerAsync();
            public ValueTask Reset(bool clearMetadata) => Inner.Reset(clearMetadata);
            public ValueTask<bool> PrepareClearAsync() => Inner.PrepareClearAsync();
            public bool IsStored(long pageId) => Inner.IsStored(pageId);
            public ValueTask ClearAsync(List<long>? storedPages) => Inner.ClearAsync(storedPages);
            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value) => Inner.TryGetCachedValue(in key, out value);
            public Task WaitForNotFullAsync() => Inner.WaitForNotFullAsync();
            public void SetFetchCounters(PageFetchCounters counters, Func<IBPlusTreeNode, int> kindOf) => Inner.SetFetchCounters(counters, kindOf);
            public long AllocateTempPageId() => Inner.AllocateTempPageId();
            public void WriteDirectToTempFileCache(in long key, IBPlusTreeNode value) => Inner.WriteDirectToTempFileCache(in key, value);
            public ValueTask<IBPlusTreeNode> ReadAndFreeFromTempFileCacheAsync(long key) => Inner.ReadAndFreeFromTempFileCacheAsync(key);
            public ValueTask ReadAndFreeBatchFromTempFileCacheAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results, CancellationToken cancellationToken = default)
                => Inner.ReadAndFreeBatchFromTempFileCacheAsync(keys, results, cancellationToken);
            public void FreeFromTempFileCache(in long key) => Inner.FreeFromTempFileCache(in key);
            public void ClearTempFileCacheAllocations() => Inner.ClearTempFileCacheAllocations();
            public ValueTask TryWarmPageAsync(long key) => Inner.TryWarmPageAsync(key);
            public virtual ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results) => Inner.FetchUncachedBatchAsync(keys, results);
            public virtual IStateBatchPrefetchHandle<IBPlusTreeNode>? StartPrefetchUncachedBatch(ReadOnlyMemory<long> keys) => Inner.StartPrefetchUncachedBatch(keys);
        }

        private sealed class ImmediateEvictInternalAddClient : ForwardingStateClientBase
        {
            public int EvictedInternalCount { get; private set; }
            public ImmediateEvictInternalAddClient(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner) : base(inner) { }

            public override bool AddOrUpdate(in long key, IBPlusTreeNode value)
            {
                bool res = Inner.AddOrUpdate(in key, value);
                if (value is InternalNode<long, long, DisposeGuardKeyContainer> internalNode && internalNode.TryReclaimForEviction())
                {
                    EvictedInternalCount++;
                }
                return res;
            }
        }

        private sealed class FailNthAddOrUpdateStateClient : ForwardingStateClientBase
        {
            private readonly int _failOnCall;
            public int AddOrUpdateCalls { get; private set; }
            public List<long> RegisteredKeys { get; } = new();

            public FailNthAddOrUpdateStateClient(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner, int failOnCall)
                : base(inner)
            {
                _failOnCall = failOnCall;
            }

            public override bool AddOrUpdate(in long key, IBPlusTreeNode value)
            {
                AddOrUpdateCalls++;
                if (AddOrUpdateCalls == _failOnCall)
                {
                    throw new InvalidOperationException("injected AddOrUpdate fault");
                }
                bool res = Inner.AddOrUpdate(in key, value);
                RegisteredKeys.Add(key);
                return res;
            }
        }

        private sealed class DropSlotOnceStateClient : ForwardingStateClientBase
        {
            private readonly int _dropIndexInFirstBatch;
            private bool _droppedOnce;
            private int _activePrefetches;

            public bool DroppedOnce => _droppedOnce;
            public int StartPrefetchCalls { get; private set; }
            public int FetchBatchWhilePrefetchActive { get; private set; }
            public int DisposedWithoutComplete { get; private set; }

            public DropSlotOnceStateClient(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner, int dropIndexInFirstBatch)
                : base(inner)
            {
                _dropIndexInFirstBatch = dropIndexInFirstBatch;
            }

            public override async ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results)
            {
                if (_activePrefetches > 0)
                {
                    FetchBatchWhilePrefetchActive++;
                }
                await Inner.FetchUncachedBatchAsync(keys, results);
                if (!_droppedOnce && _dropIndexInFirstBatch < keys.Length && results[_dropIndexInFirstBatch] != null)
                {
                    _droppedOnce = true;
                    results[_dropIndexInFirstBatch]!.Return();
                    results[_dropIndexInFirstBatch] = null;
                }
            }

            public override IStateBatchPrefetchHandle<IBPlusTreeNode>? StartPrefetchUncachedBatch(ReadOnlyMemory<long> keys)
            {
                var h = Inner.StartPrefetchUncachedBatch(keys);
                if (h == null) return null;
                StartPrefetchCalls++;
                _activePrefetches++;
                return new Handle(this, h);
            }

            private sealed class Handle : IStateBatchPrefetchHandle<IBPlusTreeNode>
            {
                private readonly DropSlotOnceStateClient _owner;
                private readonly IStateBatchPrefetchHandle<IBPlusTreeNode> _inner;
                private bool _completed;

                public Handle(DropSlotOnceStateClient owner, IStateBatchPrefetchHandle<IBPlusTreeNode> inner)
                {
                    _owner = owner;
                    _inner = inner;
                }

                public async ValueTask CompleteAsync(IBPlusTreeNode?[] results)
                {
                    await _inner.CompleteAsync(results);
                    _completed = true;
                    _owner._activePrefetches--;
                }

                public async ValueTask DisposeAsync()
                {
                    await _inner.DisposeAsync();
                    if (!_completed)
                    {
                        _owner._activePrefetches--;
                        _owner.DisposedWithoutComplete++;
                    }
                }
            }
        }

        private sealed class TerminalFaultStateClient : ForwardingStateClientBase
        {
            private readonly bool _throwOnStart;
            private readonly bool _throwAfterPartialComplete;
            private readonly bool _throwOnDispose;
            private readonly long _returnRootForLeafId;
            private readonly long _rootIdForWrongType;

            public int DisposeAttempts { get; private set; }
            public List<IBPlusTreeNode> PartialNodesReturnedBeforeThrow { get; } = new();
            public IBPlusTreeNode? ReturnedWrongTypeNode { get; private set; }

            public TerminalFaultStateClient(
                IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner,
                bool throwOnStart = false,
                bool throwAfterPartialComplete = false,
                bool throwOnDispose = false,
                long returnRootForLeafId = -1,
                long rootIdForWrongType = -1)
                : base(inner)
            {
                _throwOnStart = throwOnStart;
                _throwAfterPartialComplete = throwAfterPartialComplete;
                _throwOnDispose = throwOnDispose;
                _returnRootForLeafId = returnRootForLeafId;
                _rootIdForWrongType = rootIdForWrongType;
            }

            public override ValueTask<IBPlusTreeNode?> GetValue(in long key)
            {
                if (_returnRootForLeafId >= 0 && key == _returnRootForLeafId)
                {
                    return GetWrongTypeAsync(_rootIdForWrongType);
                }
                return Inner.GetValue(in key);
            }

            private async ValueTask<IBPlusTreeNode?> GetWrongTypeAsync(long rootId)
            {
                var wrong = await Inner.GetValue(rootId);
                ReturnedWrongTypeNode = wrong;
                return wrong;
            }

            public override IStateBatchPrefetchHandle<IBPlusTreeNode>? StartPrefetchUncachedBatch(ReadOnlyMemory<long> keys)
            {
                if (_throwOnStart)
                {
                    throw new InvalidOperationException("injected start prefetch fault");
                }
                var h = Inner.StartPrefetchUncachedBatch(keys);
                return h == null ? null : new FaultHandle(this, h, keys.Length);
            }

            private sealed class FaultHandle : IStateBatchPrefetchHandle<IBPlusTreeNode>
            {
                private readonly TerminalFaultStateClient _owner;
                private readonly IStateBatchPrefetchHandle<IBPlusTreeNode> _inner;
                private readonly int _count;

                public FaultHandle(TerminalFaultStateClient owner, IStateBatchPrefetchHandle<IBPlusTreeNode> inner, int count)
                {
                    _owner = owner;
                    _inner = inner;
                    _count = count;
                }

                public async ValueTask CompleteAsync(IBPlusTreeNode?[] results)
                {
                    await _inner.CompleteAsync(results);
                    if (_owner._throwAfterPartialComplete)
                    {
                        for (int i = 0; i < _count; i++)
                        {
                            if (results[i] != null)
                            {
                                _owner.PartialNodesReturnedBeforeThrow.Add(results[i]!);
                            }
                        }
                        throw new InvalidOperationException("injected partial complete fault");
                    }
                }

                public async ValueTask DisposeAsync()
                {
                    _owner.DisposeAttempts++;
                    await _inner.DisposeAsync();
                    if (_owner._throwOnDispose)
                    {
                        throw new InvalidOperationException("secondary dispose fault");
                    }
                }
            }
        }

        private sealed class TrackingStateClient : ForwardingStateClientBase
        {
            private readonly Func<long[], ValueTask>? _onBeforeCompletePrefetch;

            public int StartPrefetchCalls { get; private set; }
            public int CompletedPrefetchCalls { get; private set; }
            public int DisposedPrefetchCalls { get; private set; }
            public int FetchBatchCalls { get; private set; }
            public List<int> WaveSizes { get; } = new();
            public List<long[]> PrefetchedBatches { get; } = new();

            public TrackingStateClient(
                IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner,
                Func<long[], ValueTask>? onBeforeCompletePrefetch = null)
                : base(inner)
            {
                _onBeforeCompletePrefetch = onBeforeCompletePrefetch;
            }

            public override ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results)
            {
                FetchBatchCalls++;
                WaveSizes.Add(keys.Length);
                return Inner.FetchUncachedBatchAsync(keys, results);
            }

            public override IStateBatchPrefetchHandle<IBPlusTreeNode>? StartPrefetchUncachedBatch(ReadOnlyMemory<long> keys)
            {
                var innerHandle = Inner.StartPrefetchUncachedBatch(keys);
                if (innerHandle == null)
                {
                    return null;
                }
                StartPrefetchCalls++;
                WaveSizes.Add(keys.Length);
                var keyCopy = keys.ToArray();
                PrefetchedBatches.Add(keyCopy);
                return new TrackingPrefetchHandle(this, innerHandle, keyCopy);
            }

            private sealed class TrackingPrefetchHandle : IStateBatchPrefetchHandle<IBPlusTreeNode>
            {
                private readonly TrackingStateClient _owner;
                private readonly IStateBatchPrefetchHandle<IBPlusTreeNode> _inner;
                private readonly long[] _keys;
                private bool _completed;

                public TrackingPrefetchHandle(TrackingStateClient owner, IStateBatchPrefetchHandle<IBPlusTreeNode> inner, long[] keys)
                {
                    _owner = owner;
                    _inner = inner;
                    _keys = keys;
                }

                public async ValueTask CompleteAsync(IBPlusTreeNode?[] results)
                {
                    if (_owner._onBeforeCompletePrefetch != null)
                    {
                        await _owner._onBeforeCompletePrefetch(_keys);
                    }
                    await _inner.CompleteAsync(results);
                    _completed = true;
                    _owner.CompletedPrefetchCalls++;
                }

                public async ValueTask DisposeAsync()
                {
                    await _inner.DisposeAsync();
                    if (!_completed)
                    {
                        _owner.DisposedPrefetchCalls++;
                    }
                }
            }
        }
    }
}
