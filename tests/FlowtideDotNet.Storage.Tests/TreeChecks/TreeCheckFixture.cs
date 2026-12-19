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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tests.BPlusTreeByteBased;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // Trees for the checks: sized by key count, or by bytes
    internal sealed class TreeCheckFixture : IDisposable
    {
        private readonly List<IDisposable> _owned = new List<IDisposable>();
        private readonly List<string> _directories = new List<string>();

        // Everything is closed and removed, the first failure rethrown
        public void Dispose()
        {
            Exception? failure = null;
            for (int i = _owned.Count - 1; i >= 0; i--)
            {
                try
                {
                    _owned[i].Dispose();
                }
                catch (Exception e)
                {
                    failure ??= e;
                }
            }
            foreach (var directory in _directories)
            {
                try
                {
                    if (Directory.Exists(directory))
                    {
                        Directory.Delete(directory, true);
                    }
                }
                catch (Exception e)
                {
                    failure ??= e;
                }
            }
            if (failure != null)
            {
                throw failure;
            }
        }

        private async Task<IStateManagerClient> Client(string name)
        {
            _directories.Add($"./data/temp/{name}");
            _directories.Add($"./data/temp/{name}_spill");
            var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}" });
            _owned.Add(storage);
            var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}_spill" }
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            _owned.Add(stateManager);
            await stateManager.InitializeAsync();
            return stateManager.GetOrCreateClient("node1");
        }

        public async Task<IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> CountTree(string name, int bucketSize = 8, IBplusTreeComparer<long, ListKeyContainer<long>>? comparer = null)
        {
            return await (await Client(name)).GetOrCreateTree("tree", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = bucketSize,
                Comparer = comparer ?? new BPlusTreeListComparer<long>(new LongComparer()),
                SeparatorMode = comparer is IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>> ? SeparatorMode.Truncated : null,
                KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
        }

        // Long keys of 32 bytes each, pages sized by bytes
        public async Task<IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> LongTree(string name, bool byteSized, int pageSizeBytes = 512, IBplusTreeComparer<long, ListKeyContainer<long>>? comparer = null, IBPlusTreeKeySerializer<long, ListKeyContainer<long>>? keySerializer = null)
        {
            if (!byteSized)
            {
                return await CountTree(name, comparer: comparer);
            }
            return await (await Client(name)).GetOrCreateTree("tree", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = 8,
                PageSizeBytes = pageSizeBytes,
                Comparer = comparer ?? new LongGroupComparer(1),
                SeparatorMode = comparer is IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>> ? SeparatorMode.Truncated : null,
                KeySerializer = keySerializer ?? new SizedLongKeySerializer(),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                UseByteBasedPageSizes = true,
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
        }

        private sealed class SizedLongKeys : ListKeyContainer<long>
        {
            public override int GetByteSize() => Count * 32;

            public override int GetByteSize(int start, int end) => (end - start + 1) * 32;
        }

        internal sealed class SizedLongKeySerializer : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> inner = new(new LongSerializer());

            public ListKeyContainer<long> CreateEmpty() => new SizedLongKeys();

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);

            public void Serialize(in System.Buffers.IBufferWriter<byte> writer, in ListKeyContainer<long> values) => inner.Serialize(writer, values);

            public ListKeyContainer<long> Deserialize(ref System.Buffers.SequenceReader<byte> reader)
            {
                var read = inner.Deserialize(ref reader);
                var sized = new SizedLongKeys();
                for (int i = 0; i < read.Count; i++)
                {
                    sized.Add(read.Get(i));
                }
                return sized;
            }
        }

        // Primitive lists, the containers batch writes work on
        public async Task<IBPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>> PrimitiveTree(string name, int pageSizeBytes, IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>? comparer = null)
        {
            return await (await Client(name)).GetOrCreateTree("tree", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
            {
                PageSizeBytes = pageSizeBytes,
                UseByteBasedPageSizes = true,
                Comparer = comparer ?? new PrimitiveListComparer<long>(),
                SeparatorMode = comparer is IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>> ? SeparatorMode.Truncated : null,
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
        }

        // A key is its number and its size in bytes
        public async Task<IBPlusTree<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>> ByteTree(string name, int pageSizeBytes)
        {
            return await (await Client(name)).GetOrCreateTree("tree", new BPlusTreeOptions<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>()
            {
                BucketSize = 8,
                PageSizeBytes = pageSizeBytes,
                Comparer = new ListWithSizeComparer(new LongComparer()),
                KeySerializer = new ListKeyWithSizeSerializer(0),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                UseByteBasedPageSizes = true,
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
        }
    }
}
