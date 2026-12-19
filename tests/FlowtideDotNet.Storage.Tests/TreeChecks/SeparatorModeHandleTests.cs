using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public sealed class SeparatorModeHandleTests : IDisposable
{
    private readonly string _directory = $"./data/temp/separator_search_mode_{Guid.NewGuid():N}";
    private readonly FileCachePersistentStorage _storage;
    private readonly StateManagerSync<object> _manager;
    private readonly Meter _meter = new("separator_handles");

    public SeparatorModeHandleTests()
    {
        _storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = _directory });
        _manager = new StateManagerSync<object>(new StateManagerOptions
        {
            CachePageCount = 1000000,
            PersistentStorage = _storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = _directory + "_spill" }
        }, NullLoggerFactory.Instance, _meter, "separator_handles", GlobalMemoryManager.Instance);
    }

    public void Dispose()
    {
        _manager.Dispose();
        _storage.Dispose();
        _meter.Dispose();
        foreach (var directory in new[] { _directory, _directory + "_spill" })
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>> Options(SeparatorComparer comparer, SeparatorMode mode) => new()
    {
        BucketSize = 8,
        PageSizeBytes = 256,
        Comparer = comparer,
        SeparatorMode = mode,
        KeySerializer = new TreeCheckFixture.SizedLongKeySerializer(),
        ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
        UseByteBasedPageSizes = true,
        MemoryAllocator = GlobalMemoryManager.Instance
    };

    // Two handles of one state must not disagree on its separators
    [Theory]
    [InlineData(SeparatorMode.FullKeys, SeparatorMode.Truncated)]
    [InlineData(SeparatorMode.Lengths, SeparatorMode.Truncated)]
    [InlineData(SeparatorMode.Truncated, SeparatorMode.FullKeys)]
    public async Task ASecondHandleWithAnotherModeIsRefused(SeparatorMode first, SeparatorMode second)
    {
        await _manager.InitializeAsync();
        var client = _manager.GetOrCreateClient("node");
        var comparer = new SeparatorComparer();
        var original = await client.GetOrCreateTree("tree", Options(comparer, first));
        for (long i = 0; i < 100; i++)
        {
            await original.Upsert(i * 5, i.ToString());
        }
        // Full keys over a recorded layout would be Lengths
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await client.GetOrCreateTree("tree", Options(comparer, second)));
        // The first handle is untouched by the refusal
        for (long i = 100; i < 600; i++)
        {
            await original.Upsert(i * 5, i.ToString());
        }
        var report = await BPlusTreeInvariantChecker.CheckAsync(original);
        report.AssertSound();
        Assert.Equal(600, report.Rows.Count);
    }

    [Fact]
    public async Task ASecondHandleWithTheSameModeSharesTheLayout()
    {
        await _manager.InitializeAsync();
        var client = _manager.GetOrCreateClient("node");
        var comparer = new SeparatorComparer();
        var original = await client.GetOrCreateTree("tree", Options(comparer, SeparatorMode.Truncated));
        var again = await client.GetOrCreateTree("tree", Options(new SeparatorComparer(), SeparatorMode.Truncated));
        for (long i = 0; i < 600; i++)
        {
            await again.Upsert(i * 5, i.ToString());
        }
        // A clear through the other handle keeps the recorded layout
        await original.Clear();
        Assert.Equal("layout-1", ((BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)again).m_stateClient.Metadata!.SeparatorFingerprint);
        var foreign = new LongGroupComparer(1);
        Assert.Throws<NotSupportedException>(() => original.CreateBulkSearcher(foreign));
    }

    private sealed class SeparatorComparer : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
    {
        private readonly LongGroupComparer _inner = new(1);
        public int Built { get; private set; }
        public int ForeignValidations { get; private set; }
        public bool SeekNextPageForValue => true;
        public string SeparatorFingerprint => "layout-1";
        public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
        public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
        public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
        public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
        {
            if (!ReferenceEquals(searchComparer, this))
            {
                ForeignValidations++;
            }
            reason = "Foreign comparers cannot read this layout.";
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
