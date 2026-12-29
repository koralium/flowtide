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
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    public class CountSizedTreeDepthTests
    {
        private static async Task<(StateManagerSync<object> Manager, IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> Tree)> Open(FileCachePersistentStorage storage, string name)
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}_spill" }
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = await manager.GetOrCreateClient("node1").GetOrCreateTree("tree", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = 8,
                Comparer = new LongGroupComparer(1),
                KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
            return (manager, tree);
        }

        // The depth is stored, a bulk search after a restore routes by it
        [Fact]
        public async Task TheDepthOfATreeSizedByKeyCountSurvivesARestore()
        {
            string name = "count_depth_restore";
            if (Directory.Exists($"./data/temp/{name}"))
            {
                Directory.Delete($"./data/temp/{name}", true);
            }
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}" });
            int depth;
            {
                var (manager, tree) = await Open(storage, name);
                for (long i = 0; i < 300; i++)
                {
                    await tree.Upsert(i * 10, $"{i * 10}");
                }
                var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                report.AssertSound();
                depth = report.Depth;
                Assert.True(depth >= 2, depth.ToString());
                await tree.Commit();
                await manager.CheckpointAsync();
                manager.Dispose();
            }

            var (restored, again) = await Open(storage, name);
            using (restored)
            {
                var report = await BPlusTreeInvariantChecker.CheckAsync(again);
                report.AssertSound();
                Assert.Equal(depth, report.Depth);
                Assert.Equal(300, report.Rows.Count);

                using var searcher = again.CreateBulkSearcher(new LongGroupComparer(1));
                var probes = Enumerable.Range(0, 300).Select(x => x * 10L).ToArray();
                int found = 0;
                await searcher.Start(probes, probes.Length);
                while (await searcher.MoveNextLeaf())
                {
                    found += searcher.CurrentResults.Count(x => x.Found);
                }
                Assert.Equal(300, found);
            }
        }

        // Clear makes a single leaf: depth 0 again, and it grows from there
        [Fact]
        public async Task ClearingADeepTreeSizedByKeyCountResetsItsDepth()
        {
            using var fixture = new TreeCheckFixture();
            var tree = await fixture.CountTree("count_depth_clear");
            for (long i = 0; i < 300; i++)
            {
                await tree.Upsert(i, $"{i}");
            }
            Assert.True((await BPlusTreeInvariantChecker.CheckAsync(tree)).Depth >= 2);

            await tree.Clear();
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.Equal(0, report.Depth);

            for (long i = 0; i < 300; i++)
            {
                await tree.Upsert(i, $"{i}");
            }
            report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.True(report.Depth >= 2);
        }
    }
}
