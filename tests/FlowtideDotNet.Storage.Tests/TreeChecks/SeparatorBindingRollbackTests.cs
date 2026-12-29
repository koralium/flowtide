using System.Diagnostics.Metrics;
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

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public sealed class SeparatorBindingRollbackTests
{
    [Theory]
    [InlineData(null)]
    [InlineData(SeparatorMode.FullKeys)]
    public async Task DefaultHandleReopensAfterRestoringUnmarkedCheckpoint(SeparatorMode? requested)
    {
        string directory = $"./data/temp/separator_binding_rollback_{Guid.NewGuid():N}";
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        using var meter = new Meter("separator_binding_rollback");
        try
        {
            using (var first = Manager(storage, directory, meter))
            {
                await first.InitializeAsync();
                var tree = await Open(first, SeparatorMode.FullKeys);
                await tree.Upsert(5, "saved");
                await tree.Commit();
                await first.CheckpointAsync();
                Assert.Null(tree.m_stateClient.Metadata!.SeparatorFingerprint);
            }
            using (var marking = Manager(storage, directory, meter))
            {
                await marking.InitializeAsync();
                var tree = await Open(marking, SeparatorMode.Truncated);
                await tree.Commit();
                await marking.CheckpointAsync();
                Assert.Equal("rollback-layout", tree.m_stateClient.Metadata!.SeparatorFingerprint);
            }
            using var manager = Manager(storage, directory, meter);
            await manager.InitializeAsync();
            var before = await Open(manager, requested);
            Assert.Equal(SeparatorMode.Lengths, before.m_separatorMode);
            await manager.InitializeAsync(checkpointVersion: 1);
            Assert.Null(before.m_stateClient.Metadata!.SeparatorFingerprint);

            // Recovery reopens operators with the same options
            var after = await Open(manager, requested);
            Assert.Equal((true, "saved"), await after.GetValue(5));
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    private static StateManagerSync<object> Manager(ReservoirPersistentStorage storage, string directory, Meter meter) => new(
        new StateManagerOptions
        {
            CachePageCount = 1000,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
        }, NullLoggerFactory.Instance, meter, "separator_binding_rollback", GlobalMemoryManager.Instance);

    private static async Task<BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Open(
        StateManagerSync<object> manager, SeparatorMode? mode)
    {
        var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
        {
            BucketSize = 8,
            PageSizeBytes = 256,
            UseByteBasedPageSizes = true,
            Comparer = new RollbackComparer(),
            SeparatorMode = mode,
            KeySerializer = new TreeCheckFixture.SizedLongKeySerializer(),
            ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
            MemoryAllocator = GlobalMemoryManager.Instance
        });
        return (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
    }

    private sealed class RollbackComparer : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
    {
        private readonly LongGroupComparer _inner = new(1);
        public string SeparatorFingerprint => "rollback-layout";
        public bool SeekNextPageForValue => true;
        public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
        public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
        public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
        public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
        {
            reason = "";
            return true;
        }
        public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Insert_Internal(destinationIndex, rightMin - 1);
        public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Update(destinationIndex, rightMin - 1);
    }
}
