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
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Storage.Tests
{
    public class BPlusTreeBulkSearchHotPathTests
    {
        [Fact]
        public async Task InMemoryMappedLeaves_DoNotProbeSpillStatePerPage()
        {
            using var client = new CountingInMemoryClient();
            var allocator = GlobalMemoryManager.Instance;
            var tree = new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                client,
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 32,
                    PageSizeBytes = 256,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(allocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(allocator),
                    MemoryAllocator = allocator
                });
            using var searcher = tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            long[] keys = [0, 10, 20, 30];
            await searcher.Start(keys, keys.Length);
            int probesAfterStart = client.SpillStateProbes;
            int visited = 0;
            int matches = 0;
            while (await searcher.MoveNextLeaf())
            {
                visited++;
                var results = searcher.CurrentResults;
                for (int i = 0; i < results.Count; i++)
                {
                    var result = results[i];
                    if (result.Found)
                    {
                        matches += result.UpperBound - result.LowerBound + 1;
                    }
                }
            }
            Assert.Equal(4, visited);
            Assert.Equal(keys.Length, matches);
            Assert.Equal(0, client.SpillStateProbes - probesAfterStart);
        }

        private sealed class CountingInMemoryClient : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>, IDisposable
        {
            private readonly Dictionary<long, IBPlusTreeNode> _pages = new();

            public CountingInMemoryClient()
            {
                var allocator = GlobalMemoryManager.Instance;
                var root = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(
                    1, new PrimitiveListKeyContainer<long>(allocator), allocator);
                _pages.Add(root.Id, root);
                for (int i = 0; i < 4; i++)
                {
                    long firstKey = i * 10;
                    var leaf = new LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                        i + 2, new PrimitiveListKeyContainer<long>(allocator), new PrimitiveListValueContainer<long>(allocator));
                    leaf.InsertAt(firstKey, firstKey * 10, 0);
                    leaf.InsertAt(firstKey + 1, (firstKey + 1) * 10, 1);
                    leaf.next = i == 3 ? 0 : leaf.Id + 1;
                    _pages.Add(leaf.Id, leaf);
                    root.children.Add(leaf.Id);
                    if (i < 3)
                    {
                        root.keys.Add(firstKey + 1);
                    }
                }
                Metadata = BPlusTreeMetadata.Create(32, root.Id, 2, 256, new(), new(), 1);
            }

            public int SpillStateProbes { get; private set; }
            public BPlusTreeMetadata? Metadata { get; set; }
            public int MaxHeldPages => 1;
            public int BPlusTreePageSize => 32;
            public int BPlusTreePageSizeBytes => 256;
            public long CacheMisses => 0;
            public bool HasSpilledPages
            {
                get
                {
                    SpillStateProbes++;
                    return false;
                }
            }

            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value)
            {
                value = _pages[key];
                Assert.True(value.TryRent());
                return true;
            }

            public ValueTask<IBPlusTreeNode?> GetValue(in long key)
            {
                TryGetCachedValue(key, out var value);
                return ValueTask.FromResult(value);
            }

            public long GetNewPageId() => throw new NotSupportedException();
            public bool AddOrUpdate(in long key, IBPlusTreeNode value) => throw new NotSupportedException();
            public Task WaitForNotFullAsync() => Task.CompletedTask;
            public ValueTask Commit() => ValueTask.CompletedTask;
            public void Delete(in long key) => throw new NotSupportedException();
            public ValueTask Reset(bool clearMetadata) => throw new NotSupportedException();
            public ValueTask<bool> PrepareClearAsync() => throw new NotSupportedException();
            public bool IsStored(long pageId) => throw new NotSupportedException();
            public ValueTask ClearAsync(List<long>? storedPages) => throw new NotSupportedException();
            public Task InitializeSerializerAsync() => Task.CompletedTask;

            public void Dispose()
            {
                foreach (var page in _pages.Values)
                {
                    page.Return();
                }
            }
        }
    }
}
