using System.Diagnostics.Metrics;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public sealed class SeparatorModeStartupTests
{
    [Theory]
    [InlineData(true, true)]
    [InlineData(false, true)]
    [InlineData(true, false)]
    public async Task StartupDefaultControlsEligibleTreeConstruction(bool eligible, bool byteSized)
    {
        var configured = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_SEPARATOR_MODE");
        var startupMode = string.IsNullOrWhiteSpace(configured)
            ? SeparatorMode.Truncated
            : Enum.Parse<SeparatorMode>(configured, ignoreCase: true);
        var expected = eligible && byteSized ? startupMode : SeparatorMode.FullKeys;
        var directory = $"./data/temp/separator_startup_mode_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("separator_startup");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "separator_startup", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var comparer = new StartupComparer();
            var opened = await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
                {
                    BucketSize = 8,
                    PageSizeBytes = 256,
                    UseByteBasedPageSizes = byteSized,
                    SeparatorEligible = eligible,
                    Comparer = comparer,
                    KeySerializer = new TreeCheckFixture.SizedLongKeySerializer(),
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)opened;
            Assert.Equal(expected, tree.m_separatorMode);
            Assert.Equal(expected == SeparatorMode.FullKeys ? null : "startup-layout", tree.m_stateClient.Metadata!.SeparatorFingerprint);
            for (long i = 0; i < 128; i++)
            {
                await tree.Upsert(i * 5, i.ToString());
            }
            Assert.True(tree.m_stateClient.Metadata!.Depth > 0);
            Assert.Equal(expected == SeparatorMode.Truncated, comparer.Built > 0);
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }

    private sealed class StartupComparer : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
    {
        private readonly LongGroupComparer _inner = new(1);
        public int Built { get; private set; }
        public string SeparatorFingerprint => "startup-layout";
        public bool SeekNextPageForValue => _inner.SeekNextPageForValue;
        public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
        public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
        public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
        public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex)
            => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
        {
            reason = "";
            return ReferenceEquals(searchComparer, this);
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
