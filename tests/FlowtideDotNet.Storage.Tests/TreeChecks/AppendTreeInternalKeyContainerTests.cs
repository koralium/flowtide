using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public class AppendTreeInternalKeyContainerTests
{
    private sealed class InternalKeys() : PrimitiveListKeyContainer<long>(GlobalMemoryManager.Instance)
    {
    }

    private sealed class DistinctInternalSerializer : IBPlusTreeKeySerializer<long, PrimitiveListKeyContainer<long>>, IBPlusTreeInternalKeySerializer<long, PrimitiveListKeyContainer<long>>
    {
        // An append tree is never told a mode
        public void UseSeparators(SeparatorMode mode, IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>? comparer) => throw new InvalidOperationException("Not told.");

        private readonly PrimitiveListKeyContainerSerializer<long> _inner = new(GlobalMemoryManager.Instance);

        public PrimitiveListKeyContainer<long> CreateEmpty() => _inner.CreateEmpty();
        public PrimitiveListKeyContainer<long> CreateEmptyInternal() => new InternalKeys();
        public PrimitiveListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);

        public byte InternalPageType => 3;

        public PrimitiveListKeyContainer<long> DeserializeInternal(ref SequenceReader<byte> reader, byte pageType)
        {
            using var read = _inner.Deserialize(ref reader);
            var keys = new InternalKeys();
            keys.AddRangeFrom(read, 0, read.Count);
            return keys;
        }

        public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values)
            => _inner.Serialize(in writer, in values);

        public void SerializeInternal(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values, byte pageType)
        {
            Assert.IsType<InternalKeys>(values);
            _inner.Serialize(in writer, in values);
        }

        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => Task.CompletedTask;
        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => Task.CompletedTask;
    }

    [Fact]
    public async Task AppendTreeCheckpointsWithDistinctInternalSerializer()
    {
        var directory = $"./data/temp/append_internal_keys_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = directory });
            using var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, new Meter("append_internal_keys"), "append_internal_keys", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = await manager.GetOrCreateClient("node").GetOrCreateAppendTree("tree",
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                {
                    BucketSize = 4,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new DistinctInternalSerializer(),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            for (long i = 0; i < 10; i++)
            {
                await tree.Append(i, i);
            }
            await tree.Commit();
            await manager.CheckpointAsync();
        }
        finally
        {
            foreach (var path in new[] { directory, directory + "_spill" })
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, true);
                }
            }
        }
    }
}
