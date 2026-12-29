using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;

namespace FlowtideDotNet.Storage.Tests;

public sealed class BEpsilonReviewB4WarmEpochTests
{
    [Fact]
    public async Task TryWarmPageAsync_DelayedPersistentReadAcrossCommit_MustNotReplaceCommittedPage()
    {
        var (manager, storage) = await BackgroundCommitTests.CreateManager(
            "review_b4_warm_epoch_" + Guid.NewGuid().ToString("N"),
            cachePageCount: 0,
            backgroundCommit: false);
        using var storageLifetime = storage;
        using var managerLifetime = manager;
        var serializer = new GatedReadSerializer();
        var client = await manager.CreateClientAsync<TestPage, TestMetadata>(
            "pages", new StateClientOptions<TestPage> { ValueSerializer = serializer }, GlobalMemoryManager.Instance);
        var key = client.GetNewPageId();
        client.AddOrUpdate(key, new TestPage(1));
        await client.Commit();
        await manager.CheckpointAsync();
        await manager.CacheTable.ForceCleanup();
        Assert.False(manager.TryPeekCacheEntry(key, out _));

        serializer.Arm();
        var warm = Task.Run(async () => await client.TryWarmPageAsync(key));
        try
        {
            await serializer.ReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var updated = await client.GetValue(key).AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            Assert.NotNull(updated);
            updated.Value = 2;
            client.AddOrUpdate(key, updated);
            updated.Return();

            // The commit and eviction put modification and spill state back to what the warm saw; only the epoch differs.
            await client.Commit();
            await manager.CacheTable.ForceCleanup();
            Assert.False(manager.TryPeekCacheEntry(key, out _));
        }
        finally
        {
            serializer.ReleaseRead.Set();
            await warm.WaitAsync(TimeSpan.FromSeconds(10));
        }

        var actual = await client.GetValue(key);
        try
        {
            Assert.NotNull(actual);
            if (actual is null) throw new Xunit.Sdk.XunitException("Expected actual page to be non-null.");
            Assert.Equal(2, actual.Value);
        }
        finally
        {
            actual?.Return();
        }
    }

    [Fact]
    public async Task TryWarmPageAsync_DelayedReadAcrossRecoveryPause_DoesNotAdmitIntoClearedCache()
    {
        var (manager, storage) = await BackgroundCommitTests.CreateManager(
            "review_b4_warm_recovery_" + Guid.NewGuid().ToString("N"),
            cachePageCount: 0,
            backgroundCommit: false);
        using var storageLifetime = storage;
        using var managerLifetime = manager;
        var serializer = new GatedReadSerializer();
        var client = await manager.CreateClientAsync<TestPage, TestMetadata>(
            "pages", new StateClientOptions<TestPage> { ValueSerializer = serializer }, GlobalMemoryManager.Instance);
        var key = client.GetNewPageId();
        client.AddOrUpdate(key, new TestPage(1));
        await client.Commit();
        await manager.CheckpointAsync();
        await manager.CacheTable.ForceCleanup();
        Assert.False(manager.TryPeekCacheEntry(key, out _));

        serializer.Arm();
        var warm = Task.Run(async () => await client.TryWarmPageAsync(key));
        try
        {
            await serializer.ReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Simulate the state-manager recovery pause + cache clear window before Reset runs.
            var stateClientBase = (FlowtideDotNet.Storage.StateManager.Internal.StateClient)client;
            await stateClientBase.PauseCommitsAsync(TimeSpan.FromSeconds(5));
            try
            {
                manager.CacheTable.ClearAndReturnRents();
                serializer.ReleaseRead.Set();
                await warm.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(manager.TryPeekCacheEntry(key, out _),
                    "An in-flight warm completing during state-manager recovery pause must not admit into the cleared cache.");
            }
            finally
            {
                stateClientBase.ResumeCommits();
            }
        }
        finally
        {
            serializer.ReleaseRead.Set();
            await warm.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    private sealed class GatedReadSerializer : IStateSerializer<TestPage>
    {
        private readonly TestPageSerializer _inner = new();
        private int _armed;
        public readonly TaskCompletionSource ReadEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly ManualResetEventSlim ReleaseRead = new(false);
        public void Arm() => Volatile.Write(ref _armed, 1);

        public TestPage Deserialize(ReadOnlySequence<byte> bytes, int length)
        {
            var page = _inner.Deserialize(bytes, length);
            if (Interlocked.Exchange(ref _armed, 0) != 0)
            {
                ReadEntered.TrySetResult();
                ReleaseRead.Wait();
            }
            return page;
        }

        public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);
        public void Serialize(in IBufferWriter<byte> writer, in TestPage value) => _inner.Serialize(writer, value);
        public void Serialize(in IBufferWriter<byte> writer, in ICacheObject value) => Serialize(writer, (TestPage)value);
        public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
        public Task CheckpointAsync<T>(IStateSerializerCheckpointWriter writer, StateClientMetadata<T> metadata)
            where T : IStorageMetadata => _inner.CheckpointAsync(writer, metadata);
        public Task InitializeAsync<T>(IStateSerializerInitializeReader reader, StateClientMetadata<T> metadata)
            where T : IStorageMetadata => _inner.InitializeAsync(reader, metadata);
        public void Dispose()
        {
            ReleaseRead.Set();
            ReleaseRead.Dispose();
            _inner.Dispose();
        }
    }
}
