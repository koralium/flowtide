using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using PrimitiveTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>>;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public sealed class PageSerializerBindingTests : IDisposable
{
    private readonly string _directory = $"./data/temp/binding_lifecycle_{Guid.NewGuid():N}";
    private readonly FileCachePersistentStorage _storage;
    private readonly List<StateManagerSync<object>> _managers = new();

    public PageSerializerBindingTests()
    {
        _storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = _directory });
    }

    public void Dispose()
    {
        foreach (var manager in _managers)
        {
            manager.Dispose();
        }
        _storage.Dispose();
        foreach (var directory in new[] { _directory, _directory + "_spill" })
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private sealed class LayoutComparer(string fingerprint) : PrimitiveListComparer<long>,
        IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>
    {
        public string SeparatorFingerprint => fingerprint;

        public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, PrimitiveListKeyContainer<long>> searchComparer,
            SeparatorSearchPath path, out string reason)
        {
            reason = string.Empty;
            return true;
        }

        public void InsertSeparator(PrimitiveListKeyContainer<long> destination, int destinationIndex,
            in long leftMax, in long rightMin) => destination.Insert_Internal(destinationIndex, leftMax);

        public void UpdateSeparator(PrimitiveListKeyContainer<long> destination, int destinationIndex,
            in long leftMax, in long rightMin) => destination.Update(destinationIndex, leftMax);
    }

    private sealed class BoundSerializer : IBPlusTreeKeySerializer<long, PrimitiveListKeyContainer<long>>, IBPlusTreeInternalKeySerializer<long, PrimitiveListKeyContainer<long>>
    {
        private readonly PrimitiveListKeyContainerSerializer<long> _inner = new(GlobalMemoryManager.Instance);
        private bool _bound;

        public int Initialized;
        public int Bindings;
        public int InternalReads;

        public PrimitiveListKeyContainer<long> CreateEmpty() => _inner.CreateEmpty();

        public PrimitiveListKeyContainer<long> CreateEmptyInternal()
        {
            RequireBinding();
            return _inner.CreateEmpty();
        }

        public PrimitiveListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);

        public byte InternalPageType => 3;

        public PrimitiveListKeyContainer<long> DeserializeInternal(ref SequenceReader<byte> reader, byte pageType)
        {
            RequireBinding();
            InternalReads++;
            return _inner.Deserialize(ref reader);
        }

        public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values)
            => _inner.Serialize(in writer, in values);

        public void SerializeInternal(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values, byte pageType)
        {
            RequireBinding();
            _inner.Serialize(in writer, in values);
        }

        public void UseSeparators(SeparatorMode mode,
            IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>? comparer)
        {
            Assert.Equal("layout-1", comparer?.SeparatorFingerprint);
            _bound = true;
            Bindings++;
        }

        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);

        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context)
        {
            // Initialization clears in-memory state after recovery.
            _bound = false;
            Initialized++;
            return _inner.InitializeAsync(context);
        }

        private void RequireBinding()
        {
            if (!_bound)
            {
                throw new InvalidOperationException("Internal page serializer has no separator binding.");
            }
        }
    }

    private sealed class ModeKeys() : PrimitiveListKeyContainer<long>(GlobalMemoryManager.Instance);

    private sealed class ModeAwareSerializer : IBPlusTreeKeySerializer<long, PrimitiveListKeyContainer<long>>, IBPlusTreeInternalKeySerializer<long, PrimitiveListKeyContainer<long>>
    {
        private readonly PrimitiveListKeyContainerSerializer<long> _inner = new(GlobalMemoryManager.Instance);
        private bool _bound;

        public int Bindings;

        public PrimitiveListKeyContainer<long> CreateEmpty() => _inner.CreateEmpty();

        public PrimitiveListKeyContainer<long> CreateEmptyInternal() => _bound ? new ModeKeys() : CreateEmpty();

        public PrimitiveListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);

        public byte InternalPageType => 3;

        public PrimitiveListKeyContainer<long> DeserializeInternal(ref SequenceReader<byte> reader, byte pageType)
        {
            var read = _inner.Deserialize(ref reader);
            if (!_bound)
            {
                return read;
            }
            using (read)
            {
                var keys = new ModeKeys();
                keys.AddRangeFrom(read, 0, read.Count);
                return keys;
            }
        }

        public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values)
        {
            Assert.IsNotType<ModeKeys>(values);
            _inner.Serialize(in writer, in values);
        }

        public void SerializeInternal(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values, byte pageType)
        {
            if (_bound)
            {
                Assert.IsType<ModeKeys>(values);
                _inner.Serialize(in writer, in values);
            }
            else
            {
                Serialize(in writer, in values);
            }
        }

        public void UseSeparators(SeparatorMode mode,
            IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>? comparer)
        {
            _bound = mode != SeparatorMode.FullKeys;
            Bindings++;
        }

        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);

        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context)
        {
            _bound = false;
            return _inner.InitializeAsync(context);
        }
    }

    private async Task<StateManagerSync<object>> Manager(bool compressed = false)
    {
        var manager = new StateManagerSync<object>(new StateManagerOptions
        {
            CachePageCount = 10000,
            PersistentStorage = _storage,
            SerializeOptions = compressed ? new StateSerializeOptions { CompressionType = CompressionType.Zstd, CompressionMethod = CompressionMethod.Page } : new StateSerializeOptions(),
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = _directory + "_spill" }
        }, NullLoggerFactory.Instance, new Meter("binding_lifecycle"), "binding_lifecycle", GlobalMemoryManager.Instance);
        _managers.Add(manager);
        await manager.InitializeAsync();
        return manager;
    }

    private static async Task<PrimitiveTree> Open(StateManagerSync<object> manager,
        IBPlusTreeKeySerializer<long, PrimitiveListKeyContainer<long>> serializer,
        string fingerprint = "layout-1", SeparatorMode mode = SeparatorMode.Truncated)
    {
        return (PrimitiveTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
            new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
            {
                PageSizeBytes = 256,
                UseByteBasedPageSizes = true,
                Comparer = new LayoutComparer(fingerprint),
                SeparatorMode = mode,
                KeySerializer = serializer,
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
    }

    private async Task SeedCheckpoint()
    {
        var manager = await Manager();
        var tree = await Open(manager, new BoundSerializer());
        for (long i = 0; i < 500; i++)
        {
            await tree.Upsert(i * 5, i);
        }
        Assert.True(tree.m_stateClient.Metadata!.Depth >= 1);
        await tree.Commit();
        await manager.CheckpointAsync();
        manager.Dispose();
        _managers.Remove(manager);
    }

    [Fact]
    public async Task ARetryTellsTheSerializerKeptFromARefusedOpen()
    {
        await SeedCheckpoint();
        var manager = await Manager();
        var rejected = new BoundSerializer();
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await Open(manager, rejected, "wrong-layout"));
        Assert.Equal(0, rejected.Bindings);

        // The refused open made the client: its serializer reads pages
        var retry = new BoundSerializer();
        var tree = await Open(manager, retry);
        Assert.Equal(1, rejected.Bindings);
        Assert.Equal(0, retry.Bindings);

        var row = await tree.GetValue(0);
        Assert.True(row.found);
        Assert.Equal(0, row.value);
    }

    [Fact]
    public async Task ASecondHandleTellsTheSerializerThatReadsThePages()
    {
        await SeedCheckpoint();
        var manager = await Manager();
        var retained = new BoundSerializer();
        await Open(manager, retained);
        Assert.Equal(1, retained.Bindings);
        Assert.Equal(1, retained.Initialized);

        var second = new BoundSerializer();
        var tree = await Open(manager, second);
        Assert.Equal(2, retained.Initialized);
        Assert.Equal(2, retained.Bindings);
        Assert.Equal(0, second.Bindings);

        var row = await tree.GetValue(0);
        Assert.True(row.found);
        Assert.Equal(0, row.value);
    }

    [Fact]
    public async Task TakeCensusAsyncUsesTheBoundPageSerializerOnSecondHandle()
    {
        await SeedCheckpoint();
        var manager = await Manager();
        var retained = new BoundSerializer();
        await Open(manager, retained);

        var second = new BoundSerializer();
        var tree = await Open(manager, second);

        var census = await tree.TakeCensusAsync("tree", ephemeral: false);
        Assert.True(census.Levels.Count >= 2);
        Assert.Equal(0, second.Bindings);
    }

    [Fact]
    public async Task ARefusedSecondOpenDoesNotClearTheLiveHandlesPageSerializer()
    {
        await SeedCheckpoint();
        var manager = await Manager();
        var retained = new BoundSerializer();
        var live = await Open(manager, retained);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Open(manager, new BoundSerializer(), "wrong-layout"));

        var row = await live.GetValue(0);
        Assert.True(row.found);
        Assert.Equal(0, row.value);
    }

    [Fact]
    public async Task ARefusedSecondHandlePreservesTheLiveSerializersBinding()
    {
        var manager = await Manager();
        var retained = new ModeAwareSerializer();
        var tree = await Open(manager, retained);
        for (long i = 0; i < 500; i++)
        {
            await tree.Upsert(i * 5, i);
        }
        Assert.True(tree.m_stateClient.Metadata!.Depth >= 1);

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await Open(manager, new ModeAwareSerializer(), mode: SeparatorMode.FullKeys));

        await tree.Commit();
        await manager.CheckpointAsync();
    }

    [Fact]
    public async Task ASecondHandleCensusUsesTheBoundPageSerializer()
    {
        await SeedCheckpoint();
        var manager = await Manager();
        var retained = new ModeAwareSerializer();
        await Open(manager, retained);

        var second = new ModeAwareSerializer();
        var tree = await Open(manager, second);
        Assert.Equal(2, retained.Bindings);
        Assert.Equal(0, second.Bindings);
        Assert.True(tree.m_stateClient.Metadata!.Depth >= 1);

        await tree.TakeCensusAsync("tree", false);
    }

    // Pages read through the compressor: its wrapped serializer is told
    [Fact]
    public async Task ASecondHandleUnderPageCompressionTellsTheSerializerThatReadsThePages()
    {
        var seed = await Manager(compressed: true);
        var seeded = await Open(seed, new BoundSerializer());
        for (long i = 0; i < 500; i++)
        {
            await seeded.Upsert(i * 5, i);
        }
        Assert.True(seeded.m_stateClient.Metadata!.Depth >= 1);
        await seeded.Commit();
        await seed.CheckpointAsync();
        seed.Dispose();
        _managers.Remove(seed);

        var manager = await Manager(compressed: true);
        var retained = new BoundSerializer();
        await Open(manager, retained);
        var second = new BoundSerializer();
        var tree = await Open(manager, second);
        Assert.Equal(2, retained.Bindings);
        Assert.Equal(0, second.Bindings);

        for (long i = 0; i < 500; i++)
        {
            var row = await tree.GetValue(i * 5);
            Assert.True(row.found);
            Assert.Equal(i, row.value);
        }
        for (long i = 500; i < 1000; i++)
        {
            await tree.Upsert(i * 5, i);
        }
        await tree.Commit();
        await manager.CheckpointAsync();
        Assert.True(retained.InternalReads > 0);
    }
}
