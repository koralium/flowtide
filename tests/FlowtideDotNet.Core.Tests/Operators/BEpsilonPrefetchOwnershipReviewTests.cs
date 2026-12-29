using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.Operators;

public class BEpsilonPrefetchOwnershipReviewTests
{
    [Fact]
    public async Task BEpsilon_PrefetchSchedulerRejection_FreesTheClaimedUnreadPage()
    {
        using var harness = new Harness();
        await harness.Manager.InitializeAsync();
        var writer = await harness.CreateWriter();
        long first = StorePage(writer, 0);
        long unread = StorePage(writer, 64);
        var merger = await BEpsilonPageMerger.CreateStreamingAsync(
            new() { new() { new(first, 0), new(unread, 0) } }, new[] { writer },
            1, 0, Array.Empty<int>(), false, GlobalMemoryManager.Instance,
            CancellationToken.None, new RejectScheduler());
        try
        {
            await Assert.ThrowsAsync<TaskSchedulerException>(async () =>
            {
                var result = await merger.ReadNextChunkAsync(33, false, new List<int> { 0 }, CancellationToken.None);
                result.Chunk?.Return();
            });
        }
        finally
        {
            merger.Dispose();
        }

        bool leaked = false;
        try
        {
            using var remaining = await writer.Staging.ReadAndFreeBufferPageDirectAsync(unread);
            leaked = true;
        }
        catch (InvalidOperationException)
        {
        }
        Assert.False(leaked, "Rejected prefetch must leave its page available to merger cleanup.");
    }

    [Fact]
    public async Task BEpsilon_DisposedPrefetchCannotFreeAReusedPageAfterRecovery()
    {
        using var harness = new Harness();
        await harness.Manager.InitializeAsync();
        var writer = await harness.CreateWriter();
        await harness.Manager.CheckpointAsync();
        long first = StorePage(writer, 0);
        long prefetched = StorePage(writer, 64);
        harness.Factory.GatedPageId = prefetched;
        using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
            new() { new() { new(first, 0), new(prefetched, 0) } }, new[] { writer },
            1, 0, Array.Empty<int>(), false, GlobalMemoryManager.Instance,
            CancellationToken.None);
        var chunk = await merger.ReadNextChunkAsync(33, false, new List<int> { 0 }, CancellationToken.None);
        chunk.Chunk?.Return();
        await harness.Factory.ReadHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
        try
        {
            // DisposeAsync must wait for the in-flight prefetch to finish and free the old page BEFORE
            // returning, preventing recovery from reusing the page ID while the prefetch is still alive.
            var disposeTask = merger.DisposeAsync().AsTask();
            Assert.False(disposeTask.IsCompleted);

            harness.Factory.ReleaseRead.TrySetResult();
            await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));
            await harness.Factory.ReadFreed.Task.WaitAsync(TimeSpan.FromSeconds(5));

            await harness.Manager.InitializeAsync();
            var replacementIds = new List<long>();
            long replacementPrefetched = -1;
            for (int i = 0; i < 16; i++)
            {
                long id = StorePage(writer, 1000 + i * 64);
                replacementIds.Add(id);
                if (id == prefetched)
                {
                    replacementPrefetched = id;
                    break;
                }
                Assert.True(id < prefetched, "Recovery must expose the old temporary page ID for reuse.");
            }
            Assert.Equal(prefetched, replacementPrefetched);

            using var replacement = await writer.Staging.ReadAndFreeBufferPageDirectAsync(replacementPrefetched);
            Assert.Equal(64, replacement.Keys.Count);
            foreach (long id in replacementIds.Where(id => id != replacementPrefetched))
            {
                writer.Staging.FreeBufferPageDirect(id);
            }
        }
        finally
        {
            harness.Factory.ReleaseRead.TrySetResult();
        }
    }

    [Fact]
    public async Task BEpsilon_SyncDispose_JoinsInFlightPrefetchBeforeReturning()
    {
        using var harness = new Harness();
        await harness.Manager.InitializeAsync();
        var writer = await harness.CreateWriter();
        long first = StorePage(writer, 0);
        long prefetched = StorePage(writer, 64);
        harness.Factory.GatedPageId = prefetched;
        var merger = await BEpsilonPageMerger.CreateStreamingAsync(
            new() { new() { new(first, 0), new(prefetched, 0) } }, new[] { writer },
            1, 0, Array.Empty<int>(), false, GlobalMemoryManager.Instance,
            CancellationToken.None);
        var chunk = await merger.ReadNextChunkAsync(33, false, new List<int> { 0 }, CancellationToken.None);
        chunk.Chunk?.Return();
        await harness.Factory.ReadHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));
        try
        {
            var syncDisposeTask = Task.Run(() => merger.Dispose());
            var firstCompleted = await Task.WhenAny(syncDisposeTask, Task.Delay(TimeSpan.FromMilliseconds(200)));
            Assert.NotSame(syncDisposeTask, firstCompleted);
            Assert.False(syncDisposeTask.IsCompleted,
                "Synchronous Dispose must block until the in-flight prefetch completes.");

            harness.Factory.ReleaseRead.TrySetResult();
            await syncDisposeTask.WaitAsync(TimeSpan.FromSeconds(5));
            await harness.Factory.ReadFreed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            harness.Factory.ReleaseRead.TrySetResult();
        }
    }

    [Fact]
    public async Task BEpsilon_CanceledWaitOnPrefetch_IsJoinedByDisposeAsync()
    {
        using var harness = new Harness();
        await harness.Manager.InitializeAsync();
        var writer = await harness.CreateWriter();
        long first = StorePage(writer, 0);
        long prefetched = StorePage(writer, 64);
        harness.Factory.GatedPageId = prefetched;
        var merger = await BEpsilonPageMerger.CreateStreamingAsync(
            new() { new() { new(first, 0), new(prefetched, 0) } }, new[] { writer },
            1, 0, Array.Empty<int>(), false, GlobalMemoryManager.Instance,
            CancellationToken.None);
        // First read triggers midpoint prefetch on page 2.
        var c1 = await merger.ReadNextChunkAsync(33, false, new List<int> { 0 }, CancellationToken.None);
        c1.Chunk?.Return();
        await harness.Factory.ReadHeld.Task.WaitAsync(TimeSpan.FromSeconds(5));

        // Second read drains remainder of page 1 and hits WaitAsync(ct) on the parked page-2 prefetch; cancel it.
        using var cts = new CancellationTokenSource();
        var readTask = merger.ReadNextChunkAsync(64, false, new List<int> { 0 }, cts.Token).AsTask();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => readTask.WaitAsync(TimeSpan.FromSeconds(5)));

        try
        {
            // DisposeAsync must still join and free the canceled prefetch task before returning.
            var disposeTask = merger.DisposeAsync().AsTask();
            Assert.False(disposeTask.IsCompleted);

            harness.Factory.ReleaseRead.TrySetResult();
            await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));
            await harness.Factory.ReadFreed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        }
        finally
        {
            harness.Factory.ReleaseRead.TrySetResult();
        }
    }

    private static long StorePage(MultiJoinTreeWriter writer, long start)
    {
        var col = Column.Create(GlobalMemoryManager.Instance);
        var weights = new MultiJoinWeightContainer(GlobalMemoryManager.Instance);
        for (int i = 0; i < 64; i++)
        {
            col.Add(new Int64Value(start + i));
            weights.Insert(i, new MultiJoinWeight(1));
        }
        var keys = new ColumnKeyStorageContainer(1, new EventBatchData(new IColumn[] { col }), 64);
        return writer.Staging.StoreBufferPageDirect(keys, weights);
    }

    private sealed class RejectScheduler : TaskScheduler
    {
        public override int MaximumConcurrencyLevel => 1;
        protected override IEnumerable<Task>? GetScheduledTasks() => Array.Empty<Task>();
        protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        protected override void QueueTask(Task task) => throw new InvalidOperationException("Injected scheduler rejection");
    }

    private sealed class Harness : IDisposable
    {
        private readonly FileCachePersistentStorage _storage;
        private readonly Meter _meter = new("review_prefetch_" + Guid.NewGuid().ToString("N"));
        public GatedFactory Factory { get; }
        public StateManagerSync<object> Manager { get; }

        public Harness()
        {
            string directory = Path.Combine(Path.GetTempPath(), "review_prefetch_" + Guid.NewGuid().ToString("N"));
            _storage = new(new FileCacheOptions { DirectoryPath = Path.Combine(directory, "p") });
            Factory = new(new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = Path.Combine(directory, "tmp") }));
            Manager = new(new StateManagerOptions
            {
                PersistentStorage = _storage,
                CachePageCount = 256,
                MinCachePageCount = 64,
                FileCacheFactory = Factory
            }, NullLoggerFactory.Instance, _meter, "review_prefetch", new StreamMemoryManager("review_prefetch"));
        }

        public Task<MultiJoinTreeWriter> CreateWriter() => MultiJoinInputState.CreateWriter(
            Manager.GetOrCreateClient("op"), "pages", new List<int> { 0 }, 1,
            GlobalMemoryManager.Instance, ephemeral: true, pageSizeBytes: 240 * 1024);

        public void Dispose()
        {
            Factory.ReleaseRead.TrySetResult();
            Manager.Dispose();
            _storage.Dispose();
            _meter.Dispose();
        }
    }

    private sealed class GatedFactory : IFileCacheFactory
    {
        private readonly IFileCacheFactory _inner;
        public long GatedPageId = -1;
        public readonly TaskCompletionSource ReadHeld = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseRead = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReadFreed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public GatedFactory(IFileCacheFactory inner) => _inner = inner;
        public IFileCache Create(string name, IMemoryAllocator allocator) => new GatedCache(_inner.Create(name, allocator), this);

        private sealed class GatedCache : IFileCache
        {
            private readonly IFileCache _inner;
            private readonly GatedFactory _gate;
            private long _heldPage = -1;
            public GatedCache(IFileCache inner, GatedFactory gate) { _inner = inner; _gate = gate; }
            public void Write(long id, SerializableObject value) => _inner.Write(id, value);
            public ValueTask<ReadOnlyMemory<byte>> Read(long pageKey) => _inner.Read(pageKey);
            public async ValueTask<T> Read<T>(long pageKey, IStateSerializer<T> serializer) where T : ICacheObject
            {
                var value = await _inner.Read(pageKey, serializer);
                if (pageKey == Volatile.Read(ref _gate.GatedPageId) && !_gate.ReadHeld.Task.IsCompleted)
                {
                    _heldPage = pageKey;
                    _gate.ReadHeld.TrySetResult();
                    await _gate.ReleaseRead.Task;
                }
                return value;
            }
            public void Free(in long pageKey)
            {
                _inner.Free(pageKey);
                if (pageKey == _heldPage && _gate.ReleaseRead.Task.IsCompleted) _gate.ReadFreed.TrySetResult();
            }
            public void FreeAll(IEnumerable<long> keys) => _inner.FreeAll(keys);
            public void Flush() => _inner.Flush();
            public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
            public void Dispose() => _inner.Dispose();
        }
    }
}
