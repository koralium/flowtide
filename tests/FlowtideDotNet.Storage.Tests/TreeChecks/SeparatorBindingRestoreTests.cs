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

public sealed class SeparatorBindingRestoreTests : IDisposable
{
    private readonly string _directory = $"./data/temp/separator_binding_restore_{Guid.NewGuid():N}";
    private readonly ReservoirPersistentStorage _storage = new(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
    private readonly Meter _meter = new("separator_binding_restore");
    private readonly List<StateManagerSync<object>> _managers = new();

    public void Dispose()
    {
        foreach (var manager in _managers) manager.Dispose();
        _storage.Dispose();
        _meter.Dispose();
        if (Directory.Exists(_directory)) Directory.Delete(_directory, true);
    }

    // After a restore only the same request opens
    [Theory]
    [InlineData(SeparatorMode.FullKeys, "layout-1")]
    [InlineData(SeparatorMode.Truncated, "layout-2")]
    public async Task AHandleKeptAcrossARestoreRefusesAnotherRequest(SeparatorMode mode, string layout)
    {
        await Seed();
        var manager = await Manager();
        var comparer = new LayoutComparer("layout-1");
        var retained = await Open(manager, comparer, SeparatorMode.Truncated);
        await manager.InitializeAsync(checkpointVersion: 1);

        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(async () => await Open(manager, new LayoutComparer(layout), mode));
        Assert.Contains("cannot also be opened", refusal.Message);

        // The kept handle records its layout again before it builds
        Assert.Null(retained.m_stateClient.Metadata!.SeparatorFingerprint);
        var observed = new List<string?>();
        comparer.OnBuild = () => observed.Add(retained.m_stateClient.Metadata!.SeparatorFingerprint);
        await Fill(retained, 100, 300);
        Assert.NotEmpty(observed);
        Assert.Equal(new[] { "layout-1" }, observed.Distinct());
        await retained.Clear();
        Assert.Equal("layout-1", retained.m_stateClient.Metadata!.SeparatorFingerprint);
    }

    [Fact]
    public async Task ConcurrentOpensCannotBindDifferentFingerprints()
    {
        await Seed();
        var manager = await Manager();
        using var release = new ManualResetEventSlim();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstComparer = new LayoutComparer("layout-1");
        int parked = 0;
        firstComparer.OnValidate = () =>
        {
            if (Interlocked.Exchange(ref parked, 1) == 0)
            {
                entered.SetResult();
                if (!release.Wait(TimeSpan.FromSeconds(20))) throw new TimeoutException();
            }
        };
        var first = Task.Run(async () => await Open(manager, firstComparer, SeparatorMode.Truncated));
        try
        {
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var second = await Open(manager, new LayoutComparer("layout-2"), SeparatorMode.Truncated);
            Assert.Equal("layout-2", second.m_stateClient.Metadata!.SeparatorFingerprint);
            release.Set();
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await first);
        }
        finally
        {
            release.Set();
            try { await first; } catch (InvalidOperationException) { }
        }
    }

    // Older handles may live on: the request stays fixed
    [Theory]
    [InlineData(SeparatorMode.FullKeys, "layout-1")]
    [InlineData(SeparatorMode.Lengths, "layout-1")]
    [InlineData(SeparatorMode.Truncated, "layout-2")]
    public async Task AnotherRequestAfterAResetIsRefused(SeparatorMode mode, string layout)
    {
        var manager = await Manager();
        await Open(manager, new LayoutComparer("layout-1"), SeparatorMode.Truncated);
        await manager.InitializeAsync(checkpointVersion: 0);

        await Assert.ThrowsAsync<InvalidOperationException>(async () => await Open(manager, new LayoutComparer(layout), mode));
        // The same request opens the reset state
        var reopened = await Open(manager, new LayoutComparer("layout-1"), SeparatorMode.Truncated);
        Assert.Equal(SeparatorMode.Truncated, reopened.m_separatorMode);
        Assert.Equal("layout-1", reopened.m_stateClient.Metadata!.SeparatorFingerprint);
    }

    private async Task Seed()
    {
        using var manager = await Manager(register: false);
        var tree = await Open(manager, new LayoutComparer("layout-1"), SeparatorMode.FullKeys);
        await Fill(tree, 0, 100);
        await tree.Commit();
        await manager.CheckpointAsync();
        Assert.Null(tree.m_stateClient.Metadata!.SeparatorFingerprint);
    }

    private async Task<StateManagerSync<object>> Manager(bool register = true)
    {
        var manager = new StateManagerSync<object>(new StateManagerOptions
        {
            CachePageCount = 1000,
            PersistentStorage = _storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = _directory }
        }, NullLoggerFactory.Instance, _meter, "separator_binding_restore", GlobalMemoryManager.Instance);
        if (register) _managers.Add(manager);
        await manager.InitializeAsync();
        return manager;
    }

    private static async Task<BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Open(
        StateManagerSync<object> manager, LayoutComparer comparer, SeparatorMode mode)
    {
        var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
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
        for (int i = from; i < to; i++) await tree.Upsert(i * 5, i.ToString());
    }

    private sealed class LayoutComparer(string fingerprint) : IBplusTreeComparer<long, ListKeyContainer<long>>, IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
    {
        private readonly LongGroupComparer _inner = new(1);
        public int Built { get; private set; }
        public Action? OnBuild;
        public Action? OnValidate;
        public string SeparatorFingerprint => fingerprint;
        public bool SeekNextPageForValue => true;
        public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
        public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
        public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
        public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
        {
            OnValidate?.Invoke();
            reason = "Foreign comparers cannot read this layout.";
            return ReferenceEquals(searchComparer, this);
        }
        public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
        {
            Built++;
            OnBuild?.Invoke();
            destination.Insert_Internal(destinationIndex, rightMin - 1);
        }
        public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
        {
            Built++;
            OnBuild?.Invoke();
            destination.Update(destinationIndex, rightMin - 1);
        }
    }
}
