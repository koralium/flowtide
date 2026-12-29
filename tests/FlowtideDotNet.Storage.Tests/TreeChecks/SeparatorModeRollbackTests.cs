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

public class SeparatorModeRollbackTests
{
    // A rollback below the recorded layout reopens as full keys
    [Fact]
    public async Task FullKeysReopensAfterRollingBackBelowTheRecordedLayout()
    {
        string directory = $"./data/temp/separator_rollback_mode_{Guid.NewGuid():N}";
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        try
        {
            // A run with full keys: checkpoint 1 has no layout
            using (var first = Manager(storage, directory))
            {
                await first.InitializeAsync();
                var tree = await Open(first, SeparatorMode.FullKeys);
                await Fill(tree, 0, 100);
                await tree.Commit();
                await first.CheckpointAsync();
                Assert.Null(tree.m_stateClient.Metadata!.SeparatorFingerprint);
            }
            // A run that asks for Truncated: checkpoint 2 has the layout
            using (var second = Manager(storage, directory))
            {
                await second.InitializeAsync();
                var tree = await Open(second, SeparatorMode.Truncated);
                await Fill(tree, 100, 300);
                await tree.Commit();
                await second.CheckpointAsync();
                Assert.Equal("layout-1", tree.m_stateClient.Metadata!.SeparatorFingerprint);
            }

            // A run that asks for full keys again runs as Lengths
            using var third = Manager(storage, directory);
            await third.InitializeAsync();
            var lengths = await Open(third, SeparatorMode.FullKeys);
            Assert.Equal(SeparatorMode.Lengths, lengths.m_separatorMode);

            // Back at checkpoint 1 the operator opens its tree again
            await third.InitializeAsync(checkpointVersion: 1);
            Assert.Equal(1, third.LastCompletedCheckpointVersion);
            var reopened = await Open(third, SeparatorMode.FullKeys);
            Assert.Equal(SeparatorMode.FullKeys, reopened.m_separatorMode);
            Assert.Null(reopened.m_stateClient.Metadata!.SeparatorFingerprint);
            var report = await BPlusTreeInvariantChecker.CheckAsync(reopened);
            report.AssertSound();
            Assert.Equal(100, report.Rows.Count);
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
        }, NullLoggerFactory.Instance, new Meter("separator_rollback"), "separator_rollback", GlobalMemoryManager.Instance);
    }

    private static async Task<BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Open(StateManagerSync<object> manager, SeparatorMode mode)
    {
        var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
            new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
            {
                BucketSize = 8,
                PageSizeBytes = 256,
                UseByteBasedPageSizes = true,
                Comparer = new LayoutComparer(),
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

    private sealed class LayoutComparer : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
    {
        private readonly LongGroupComparer _inner = new(1);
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
        public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Insert_Internal(destinationIndex, rightMin - 1);
        public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Update(destinationIndex, rightMin - 1);
    }
}
