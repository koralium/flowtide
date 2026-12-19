// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

// A state kept after a failed init still holds its serializer
public class ColumnSeparatorFailedInitializationTests
{
    [Fact]
    public async Task ATreeWhoseInitFailedKeepsItsSerializer()
    {
        await RunWithManager(async manager =>
        {
            var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var client = manager.GetOrCreateClient("node");
            await Assert.ThrowsAsync<IOException>(async () =>
                await client.GetOrCreateTree("first", Options(shared, SeparatorMode.Lengths, new FailingOnceSerializer())));
            // The state stays registered with the serializer in its pages
            Assert.True(manager.HasStateClient("node_first"));
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await client.GetOrCreateTree("second", Options(shared, SeparatorMode.FullKeys, null)));
        });
    }

    private static async Task RunWithManager(Func<StateManagerSync<object>, Task> body)
    {
        string directory = $"./data/temp/failed_init_serializer_{Guid.NewGuid():N}";
        using var meter = new Meter("failed_init_serializer");
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        try
        {
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "failed_init", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            await body(manager);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> Options(
        ColumnSeparatorStoreSerializer serializer, SeparatorMode mode, IBplusTreeValueSerializer<int, PrimitiveListValueContainer<int>>? values) => new()
    {
        Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2),
        SeparatorMode = mode,
        KeySerializer = serializer,
        ValueSerializer = values ?? new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
        MemoryAllocator = GlobalMemoryManager.Instance,
        UseByteBasedPageSizes = true,
        PageSizeBytes = 256,
        BucketSize = 8
    };

    // Its first init fails, as a failed metadata read would
    private sealed class FailingOnceSerializer : IBplusTreeValueSerializer<int, PrimitiveListValueContainer<int>>
    {
        private readonly PrimitiveListValueContainerSerializer<int> _inner = new(GlobalMemoryManager.Instance);
        private int _calls;

        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context)
        {
            if (Interlocked.Increment(ref _calls) == 1)
            {
                throw new IOException("The metadata read failed.");
            }
            return _inner.InitializeAsync(context);
        }

        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);
        public PrimitiveListValueContainer<int> CreateEmpty() => _inner.CreateEmpty();
        public PrimitiveListValueContainer<int> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);
        public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListValueContainer<int> values) => _inner.Serialize(in writer, in values);
    }
}
