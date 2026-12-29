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
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage;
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
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using ColumnLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using ColumnInner = FlowtideDotNet.Storage.Tree.Internal.InternalNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // One wide key widens every key of its page
    public class ColumnInternalPageSizeTests
    {
        private const int Columns = 16;
        private const int PageSize = 2048;

        private static EventBatchData Row(long number)
        {
            // Blocks of 300 rows, narrow and wide in turn
            bool wide = number / 300 % 2 == 1;
            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
                columns[c].Add(new Int64Value(c == 0 ? number / 300 : c == Columns - 1 ? number % 300 : wide ? 1L << 40 : 1));
            }
            return new EventBatchData(columns);
        }

        // A wide key would make the narrow page too large
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task AMoveBetweenInternalPagesKeepsBothWithinTheirSize(bool wideRight)
        {
            string directory = $"./data/temp/internal_page_move_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("internal_page_move");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "internal_page_move", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var serializer = new ColumnStoreSerializer(Columns, GlobalMemoryManager.Instance);
                var tree = (BPlusTree<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>)
                    await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>
                    {
                        Comparer = new MergeJoinInsertComparer(Enumerable.Range(0, Columns).ToList(), Columns),
                        KeySerializer = serializer,
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = PageSize
                    });

                // Twenty-four narrow keys beside twelve wide ones, over half a page
                using var left = Page(1, wideRight ? 0 : 300, wideRight ? 24 : 12);
                using var right = Page(2, wideRight ? 310 : 600, wideRight ? 12 : 24);
                using var parent = Page(3, wideRight ? 300 : 400, 1);
                Assert.True(Math.Min(left.GetByteSize(), right.GetByteSize()) <= PageSize / 3);
                Assert.True(Math.Max(left.GetByteSize(), right.GetByteSize()) >= PageSize / 2);

                int index = 0;
                tree.DistributeBetweenNodesInternalBasedOnBytes(in left, in right, in index, in parent);

                string pages = $"left {left.keys.Count} keys in {left.GetByteSize()} bytes, right {right.keys.Count} in {right.GetByteSize()}";
                Assert.True(left.keys.Count <= 16 || left.GetByteSize() <= PageSize, pages);
                Assert.True(right.keys.Count <= 16 || right.GetByteSize() <= PageSize, pages);
                Assert.Equal(37, left.keys.Count + parent.keys.Count + right.keys.Count);
                Assert.Equal(left.keys.Count + 1, left.children.Count);
                Assert.Equal(right.keys.Count + 1, right.children.Count);

                InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer> Page(long id, long first, int count)
                {
                    var page = new InternalNode<ColumnRowReference, long, ColumnKeyStorageContainer>(id, serializer.CreateEmpty(), GlobalMemoryManager.Instance);
                    for (int i = 0; i < count; i++)
                    {
                        using var row = Row(first + i);
                        page.keys.Add(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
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
