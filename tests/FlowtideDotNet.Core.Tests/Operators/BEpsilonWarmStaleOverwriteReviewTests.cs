using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.Operators;

public sealed class BEpsilonWarmStaleOverwriteReviewTests
{
    [Fact]
    public async Task TryWarmPageAsync_ConcurrentModifyAndEvict_MustNotOverwriteCacheWithStaleVersion()
    {
        string runDir = Path.Combine(Path.GetTempPath(), $"review_warm_stale_{Guid.NewGuid():N}");
        Directory.CreateDirectory(runDir);
        try
        {
            using var innerStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
            });
            using var gatedStorage = new GatedPersistentStorage(innerStorage);
            var mem = new StreamMemoryManager("warm_stale");
            using var meter = new Meter($"sm_warm_stale_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions
                {
                    PersistentStorage = gatedStorage,
                    CachePageCount = 16,
                    MinCachePageCount = 4,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                },
                NullLoggerFactory.Instance,
                meter,
                "warm_stale",
                mem);
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient("warm_stale_op");
            var alloc = GlobalMemoryManager.Instance;
            var tree = await client.GetOrCreateTree(
                "t_warm_stale",
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 8,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(alloc),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(alloc),
                    MemoryAllocator = alloc
                });

            // Insert initial keys and checkpoint V1 to persistent storage.
            for (long i = 0; i < 64; i++)
            {
                await tree.Upsert(i, i * 10);
            }
            await tree.Commit();
            await sm.CheckpointAsync();

            var stateClientField = tree.GetType().GetField("m_stateClient", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var stateClient = (IStateClient<IBPlusTreeNode, BPlusTreeMetadata>)stateClientField.GetValue(tree)!;
            long targetPageId = stateClient.Metadata!.Left;

            // Evict targetPageId from S3-FIFO cache by inserting pressure on a sibling tree.
            var pressureTree = await client.GetOrCreateTree(
                "t_pressure",
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 8,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(alloc),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(alloc),
                    MemoryAllocator = alloc
                });
            long pressureKey = 0;
            async Task EvictTargetPageAsync()
            {
                for (int round = 0; round < 200; round++)
                {
                    if (!stateClient.TryGetCachedValue(targetPageId, out var cached))
                    {
                        return;
                    }
                    cached?.Return();
                    for (int j = 0; j < 32; j++)
                    {
                        await pressureTree.Upsert(pressureKey++, pressureKey);
                    }
                    await Task.Delay(5);
                }
                Assert.False(stateClient.TryGetCachedValue(targetPageId, out var stillCached), "Failed to evict target page from cache.");
                stillCached?.Return();
            }

            await EvictTargetPageAsync();

            // 1. Start TryWarmPageAsync on the cold checkpointed page; gate it inside SessionRead (V1).
            gatedStorage.GatedKey = targetPageId;
            var warmTask = stateClient.TryWarmPageAsync(targetPageId).AsTask();
            await gatedStorage.ReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            try
            {
                // 2. While TryWarmPageAsync holds V1 in flight, disable the gate, mutate key 0 in targetPageId (V2),
                //    and evict V2 to temp FileCache so targetPageId is absent from S3-FIFO.
                gatedStorage.GatedKey = -1;
                await tree.Upsert(0, 999_999);
                await EvictTargetPageAsync();

                // 3. Let the lagging TryWarmPageAsync finish and attempt to admit stale V1.
                gatedStorage.ReleaseRead.TrySetResult();
                await warmTask.WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                gatedStorage.ReleaseRead.TrySetResult();
            }

            // 4. Reading key 0 must observe V2 (999_999), never stale V1 (0).
            var (found, value) = await tree.GetValue(0);
            Assert.True(found);
            Assert.Equal(999_999, value);
        }
        finally
        {
            if (Directory.Exists(runDir))
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }
    }

    private sealed class GatedPersistentStorage : IPersistentStorage
    {
        private readonly IPersistentStorage _inner;
        public long GatedKey = -1;
        public TaskCompletionSource ReadEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseRead { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public GatedPersistentStorage(IPersistentStorage inner) => _inner = inner;
        public bool SupportsDistributedCheckpoints => _inner.SupportsDistributedCheckpoints;
        public long CurrentVersion => _inner.CurrentVersion;
        public Task InitializeAsync(StorageInitializationMetadata metadata) => _inner.InitializeAsync(metadata);
        public IPersistentStorageSession CreateSession() => new GatedSession(_inner.CreateSession(), this);
        public ValueTask CheckpointAsync(byte[] metadata, bool includeIndex) => _inner.CheckpointAsync(metadata, includeIndex);
        public ValueTask CompactAsync(ulong changesSinceLastCompact, ulong pageCount) => _inner.CompactAsync(changesSinceLastCompact, pageCount);
        public ValueTask ResetAsync() => _inner.ResetAsync();
        public ValueTask RecoverAsync(long checkpointVersion) => _inner.RecoverAsync(checkpointVersion);
        public bool TryGetValue(long key, [NotNullWhen(true)] out ReadOnlyMemory<byte>? value) => _inner.TryGetValue(key, out value);
        public ValueTask Write(long key, byte[] value) => _inner.Write(key, value);
        public void ClearForRestore() => _inner.ClearForRestore();
        public void Dispose() => _inner.Dispose();

        private sealed class GatedSession : IPersistentStorageSession
        {
            private readonly IPersistentStorageSession _inner;
            private readonly GatedPersistentStorage _owner;
            public GatedSession(IPersistentStorageSession inner, GatedPersistentStorage owner)
            {
                _inner = inner;
                _owner = owner;
            }
            public bool SupportsConcurrentReads => _inner.SupportsConcurrentReads;
            public async ValueTask<T> Read<T>(long key, IStateSerializer<T> stateSerializer) where T : ICacheObject
            {
                if (key == Volatile.Read(ref _owner.GatedKey))
                {
                    var result = await _inner.Read(key, stateSerializer).ConfigureAwait(false);
                    _owner.ReadEntered.TrySetResult();
                    await _owner.ReleaseRead.Task.ConfigureAwait(false);
                    return result;
                }
                return await _inner.Read(key, stateSerializer).ConfigureAwait(false);
            }
            public ValueTask<ReadOnlyMemory<byte>> Read(long key) => _inner.Read(key);
            public Task Write(long key, SerializableObject value) => _inner.Write(key, value);
            public Task Delete(long key) => _inner.Delete(key);
            public Task Commit() => _inner.Commit();
            public void Dispose() => _inner.Dispose();
        }
    }
}
