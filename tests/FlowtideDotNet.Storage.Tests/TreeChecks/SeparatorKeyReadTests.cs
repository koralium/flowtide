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

using System.Buffers;
using System.Diagnostics.Metrics;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Storage.Tests.TreeChecks;

public class SeparatorKeyReadTests
{
    private sealed class CountingKeys : ListKeyContainer<long>, IKeyContainer<long>
    {
        public int Reads { get; private set; }
        long IKeyContainer<long>.Get(in int index)
        {
            Reads++;
            return base.Get(in index);
        }
        public override int GetByteSize() => Count * 32;
        public override int GetByteSize(int start, int end) => (end - start + 1) * 32;
    }

    private sealed class CountingKeySerializer : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
    {
        private readonly KeyListSerializer<long> _inner = new(new LongSerializer());
        public List<CountingKeys> Created { get; } = new();
        public ListKeyContainer<long> CreateEmpty()
        {
            var container = new CountingKeys();
            Created.Add(container);
            return container;
        }
        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => _inner.InitializeAsync(context);
        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);
        public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values) => _inner.Serialize(in writer, in values);
        public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader)
        {
            var source = _inner.Deserialize(ref reader);
            var destination = CreateEmpty();
            destination.AddRangeFrom(source, 0, source.Count);
            source.Dispose();
            return destination;
        }
    }

    [Fact]
    public async Task FullKeyLeafSplitDoesNotReadTheUnneededRightBoundary()
    {
        string directory = $"./data/temp/separator_reads_default_boundary_{Guid.NewGuid():N}";
        try
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = directory });
            using var meter = new Meter("separator_reads_default_boundary");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 10000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "_spill" }
            }, NullLoggerFactory.Instance, meter, "separator_reads_default_boundary", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var serializer = new CountingKeySerializer();
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
                {
                    BucketSize = 8,
                    PageSizeBytes = 256,
                    UseByteBasedPageSizes = true,
                    Comparer = new LongGroupComparer(1),
                    KeySerializer = serializer,
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            for (long i = 0; i < 17; i++)
            {
                await tree.Upsert(i * 5, "value");
            }
            Assert.Equal(3, serializer.Created.Count);
            Assert.Equal(0, serializer.Created[2].Reads);
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
            if (Directory.Exists(directory + "_spill")) Directory.Delete(directory + "_spill", true);
        }
    }
}
