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
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using PrimitiveTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>>;
using PrimitiveInner = FlowtideDotNet.Storage.Tree.Internal.InternalNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    public class InternalMoveThenMergeTests
    {
        private const int PageSize = 1600;

        // A move leaves both pages small enough to merge
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task AnUnderfullPageMergesOnceAMoveMadeTheMergeFit(bool underfullLeft)
        {
            string directory = $"./data/temp/internal_move_then_merge_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("internal_move_then_merge");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "internal_move_then_merge", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var serializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance);
                var tree = (PrimitiveTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = serializer,
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = PageSize
                    });

                // Four keys beside fifty, just over half a page
                int leftKeys = underfullLeft ? 4 : 50;
                int rightKeys = underfullLeft ? 50 : 4;
                using var left = Page(1, 0, leftKeys);
                using var right = Page(2, 10_000, rightKeys);
                using var parent = Page(3, 5_000, 1);
                var neighbour = underfullLeft ? right : left;
                Assert.True(neighbour.GetByteSize() >= PageSize / 2);

                // The first write through the small page moves keys
                tree.RebalanceInternalNodes(left, right, parent, 0, neighbour);
                Assert.Equal(1, parent.keys.Count);
                Assert.True(left.keys.Count >= 8 && right.keys.Count >= 8, $"left {left.keys.Count}, right {right.keys.Count}");
                var small = underfullLeft ? left : right;
                string after = $"left {left.keys.Count} keys/{left.GetByteSize()} B, right {right.keys.Count}/{right.GetByteSize()} B, page {PageSize}";
                Assert.True(small.GetByteSize() <= tree.byteMinSize, $"still underfull: {after}");
                Assert.True(neighbour.GetByteSize() < PageSize / 2 && left.GetByteSize() + right.GetByteSize() + 8 <= PageSize, $"merge fits: {after}");

                // The next write through it merges the two
                tree.RebalanceInternalNodes(left, right, parent, 0, neighbour);
                Assert.True(parent.keys.Count == 0, $"not merged: {after}");
                Assert.Equal(55, left.keys.Count);
                Assert.Equal(56, left.children.Count);

                PrimitiveInner Page(long id, long first, int count)
                {
                    var page = new PrimitiveInner(id, serializer.CreateEmpty(), GlobalMemoryManager.Instance);
                    for (int i = 0; i < count; i++)
                    {
                        page.keys.Add(first + i);
                        page.children.Add(id * 100 + i);
                    }
                    page.children.Add(id * 100 + count);
                    return page;
                }
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }
    }
}
