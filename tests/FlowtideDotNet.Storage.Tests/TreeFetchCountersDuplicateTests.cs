using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests;

public sealed class TreeFetchCountersDuplicateTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task APageAskedForTwiceInOneBatchIsCountedTwice(bool cached)
    {
        var name = $"fetch_duplicate_contract_{cached}";
        using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}" });
        var recorder = new TreeDiagnosticsRecorder();
        using var manager = new StateManagerSync<object>(new StateManagerOptions()
        {
            CachePageCount = 0,
            MinCachePageCount = 0,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}_spill" },
            TreeDiagnostics = recorder
        }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
        await manager.InitializeAsync();
        await manager.CacheTable.StopCleanupTask();
        var tree = await manager.GetOrCreateClient("node1").GetOrCreateTree("tree", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
        {
            BucketSize = 8,
            Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
            KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
            ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
            MemoryAllocator = GlobalMemoryManager.Instance
        });
        for (int i = 0; i < 150; i++)
        {
            await tree.Upsert(i, i.ToString());
        }
        var client = ((BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree).m_stateClient;
        var root = client.Metadata!.Root;
        for (int pass = 0; pass < 20 && manager.CacheTable.Count > 0; pass++)
        {
            await manager.CacheTable.ForceCleanup();
        }
        Assert.Equal(0, manager.CacheTable.Count);
        if (cached)
        {
            (await client.GetValue(root))!.Return();
        }
        recorder.ResetFetches();
        var results = new IBPlusTreeNode?[2];
        try
        {
            await client.FetchUncachedBatchAsync(new[] { root, root }, results);
            Assert.All(results, x => Assert.NotNull(x));
            var counts = Assert.Single(recorder.GetFetches());
            // Every ask is answered once: totals match the asks
            Assert.Equal(2, counts.DirectHits + counts.Internal.SharedCacheHits + counts.Internal.Reads);
            // Not cached: read once, the second ask shares it
            Assert.Equal(cached ? 0 : 1, counts.Internal.Reads);
        }
        finally
        {
            foreach (var result in results)
            {
                result?.Return();
            }
        }
    }
}
