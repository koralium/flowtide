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
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public class TreeFetchCountersTests : IDisposable
    {
        private readonly List<IDisposable> _storages = new List<IDisposable>();

        public void Dispose()
        {
            foreach (var storage in _storages)
            {
                storage.Dispose();
            }
        }

        private async Task<StateManagerSync<object>> CreateStateManager(string name, TreeDiagnosticsRecorder? recorder)
        {
            var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}" });
            _storages.Add(storage);
            var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}_spill" },
                PersistentStorage = storage,
                TreeDiagnostics = recorder
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            return stateManager;
        }

        private static async Task<IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Tree(StateManagerSync<object> stateManager, int rows, string name = "tree")
        {
            var tree = await stateManager.GetOrCreateClient("node1").GetOrCreateTree(name, new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = 8,
                Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
            for (int i = 0; i < rows; i++)
            {
                await tree.Upsert(i, $"{i}");
            }
            return tree;
        }

        private static async Task ReadAll(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, int rows)
        {
            for (int i = 0; i < rows; i++)
            {
                var (found, value) = await tree.GetValue(i);
                Assert.True(found);
                Assert.Equal($"{i}", value);
            }
        }

        [Fact]
        public async Task PagesInTheCacheAreNotRead()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_cached", recorder);
            var tree = await Tree(stateManager, 500);
            recorder.ResetFetches();

            await ReadAll(tree, 500);

            var fetches = Assert.Single(recorder.GetFetches());
            Assert.Equal("node1_tree", fetches.Name);
            Assert.Equal(0, fetches.Leaf.Reads);
            Assert.Equal(0, fetches.Internal.Reads);
            Assert.Equal(0, fetches.Other.Reads + fetches.Other.SharedCacheHits);
            // Every lookup fetched a root and a leaf at least
            Assert.True(fetches.DirectHits + fetches.Leaf.SharedCacheHits + fetches.Internal.SharedCacheHits >= 1000);
        }

        [Fact]
        public async Task ATreeWithoutARecorderCountsNothing()
        {
            using var stateManager = await CreateStateManager("fetch_off", null);
            var tree = await Tree(stateManager, 50);
            await ReadAll(tree, 50);

            Assert.Throws<InvalidOperationException>(() => ((ITreeFetchSource)tree).GetFetches("tree"));
        }
    }
}
