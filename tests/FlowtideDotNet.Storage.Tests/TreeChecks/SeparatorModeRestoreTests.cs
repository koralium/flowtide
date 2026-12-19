using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public class SeparatorModeRestoreTests
{
    [Fact]
    public async Task LiveTruncatedTreeRecordsLayoutAfterRestoringUnmarkedCheckpoint()
    {
        string directory = $"./data/temp/separator_recovery_mode_{Guid.NewGuid():N}";
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        try
        {
            using (var first = Manager(storage, directory))
            {
                await first.InitializeAsync();
                var full = await Open(first, new RecoveryComparer(), SeparatorMode.FullKeys);
                await Fill(full, 0, 100);
                await full.Commit();
                await first.CheckpointAsync();
                Assert.Null(full.m_stateClient.Metadata!.SeparatorFingerprint);
            }

            using var manager = Manager(storage, directory);
            await manager.InitializeAsync();
            var comparer = new RecoveryComparer();
            var tree = await Open(manager, comparer, SeparatorMode.Truncated);
            Assert.Equal("layout-1", tree.m_stateClient.Metadata!.SeparatorFingerprint);

            await manager.InitializeAsync(checkpointVersion: 1);
            await Fill(tree, 100, 300);

            Assert.True(comparer.Built > 0);
            Assert.Equal("layout-1", tree.m_stateClient.Metadata!.SeparatorFingerprint);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static StateManagerSync<object> Manager(ReservoirPersistentStorage storage, string directory)
    {
        return new StateManagerSync<object>(new StateManagerOptions
        {
            CachePageCount = 10000,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
        }, NullLoggerFactory.Instance, new Meter("separator_restore"), "separator_restore", GlobalMemoryManager.Instance);
    }

    private static async Task<BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Open(
        StateManagerSync<object> manager, RecoveryComparer comparer, SeparatorMode mode)
    {
        var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
            new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
            {
                BucketSize = 8,
                PageSizeBytes = 256,
                UseByteBasedPageSizes = true,
                Comparer = comparer,
                SeparatorMode = mode,
                KeySerializer = new TreeCheckFixture.SizedLongKeySerializer(),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
        return (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
    }

    private static async Task Fill(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, int from, int to)
    {
        for (int i = from; i < to; i++)
        {
            await tree.Upsert(i * 5, i.ToString());
        }
    }

    private sealed class RecoveryComparer : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
    {
        private readonly LongGroupComparer _inner = new(1);
        public int Built { get; private set; }
        public bool SeekNextPageForValue => true;
        public string SeparatorFingerprint => "layout-1";
        public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
        public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
        public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
        public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
        {
            reason = "";
            return true;
        }
        public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
        {
            Built++;
            destination.Insert_Internal(destinationIndex, rightMin - 1);
        }
        public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
        {
            Built++;
            destination.Update(destinationIndex, rightMin - 1);
        }
    }
}
