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
using FlowtideDotNet.Core.Operators.Aggregate.Bulk;
using FlowtideDotNet.Core.Operators.Aggregate.Column;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using Xunit.Abstractions;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using ColumnLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using AggregateTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.Operators.Aggregate.Column.AggregateKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using AggregateLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.Operators.Aggregate.Column.AggregateKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // The bulk operators' temporary trees take rows in key order
    public class ColumnInOrderTemporaryTreeFillTests
    {
        private const int PageSize = 32 * 1024;
        private readonly ITestOutputHelper _output;

        public ColumnInOrderTemporaryTreeFillTests(ITestOutputHelper output)
        {
            _output = output;
        }

        [Theory]
        [InlineData(true, 1L << 40, 2048)]
        [InlineData(false, 1L << 40, 2048)]
        [InlineData(true, 1L << 20, 4000)]
        [InlineData(false, 1L << 20, 4000)]
        public async Task ChunksInKeyOrderKeepTheTemporaryTreesLeavesInTheirPage(bool inOrder, long keyBase, int chunk)
        {
            string directory = $"./data/temp/temporary_fill_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("temporary_fill");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 100000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                    InOrderLeafSplits = inOrder
                }, NullLoggerFactory.Instance, meter, "temporary_fill", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                // The bulk window operator's temporary tree
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("temporary_v1",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0, 1 }, 2),
                        KeySerializer = new ColumnStoreSerializer(2, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = PageSize
                    });
                var inserter = tree.CreateBulkInserter();

                // Chunks in key order, as the operator writes them
                for (int c = 0; c < 24; c++)
                {
                    var partition = new Column(GlobalMemoryManager.Instance);
                    var order = new Column(GlobalMemoryManager.Instance);
                    for (int i = 0; i < chunk; i++)
                    {
                        partition.Add(new Int64Value(keyBase + c));
                        order.Add(new Int64Value(keyBase + i));
                    }
                    using var batch = new EventBatchData(new IColumn[] { partition, order });
                    var keys = Enumerable.Range(0, chunk).Select(x => new ColumnRowReference { referenceBatch = batch, RowIndex = x }).ToArray();
                    var values = Enumerable.Repeat(1, chunk).ToArray();
                    var sorted = Enumerable.Range(0, chunk).ToArray();
                    var tags = Enumerable.Range(0, chunk).ToArray();
                    await inserter.ApplyBatch(keys, values, chunk, sorted, tags, new BulkTemporaryMutator(), batch.GetByteSize() + chunk * 8);
                }

                var sizes = new List<int>();
                long id = tree.m_stateClient.Metadata!.Left;
                while (id != 0)
                {
                    var leaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(id))!;
                    sizes.Add(leaf.GetByteSize());
                    id = leaf.next;
                    leaf.Return();
                }
                string summary = string.Join(", ", sizes);
                _output.WriteLine($"inOrder={inOrder}: {sizes.Count} leaves, max {sizes.Max()} B ({100.0 * sizes.Max() / PageSize:F0}%): {summary}");
                // The next write splits the last leaf; a few percent over
                Assert.True(sizes.Take(sizes.Count - 1).All(s => s <= PageSize + PageSize * 3 / 100), $"leaves over the page of {PageSize}: {summary}");
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task NewGroupsInKeyOrderKeepTheAggregateTemporaryTreesLeavesInTheirPage(bool inOrder)
        {
            string directory = $"./data/temp/temporary_group_fill_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("temporary_group_fill");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 100000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                    InOrderLeafSplits = inOrder
                }, NullLoggerFactory.Instance, meter, "temporary_group_fill", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                // The bulk aggregate operator's temporary tree, one group column
                var tree = (AggregateTree)await manager.GetOrCreateClient("node").GetOrCreateTree("grouping_set_1_v1_temp",
                    new BPlusTreeOptions<ColumnRowReference, int, AggregateKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        KeySerializer = new AggregateKeySerializer(1, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        Comparer = new AggregateInsertComparer(1),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = PageSize
                    });
                var inserter = tree.CreateBulkInserter();

                // New groups in key order, each batch over a page
                const int chunk = 4000;
                for (int c = 0; c < 12; c++)
                {
                    var group = new Column(GlobalMemoryManager.Instance);
                    for (int i = 0; i < chunk; i++)
                    {
                        group.Add(new Int64Value((1L << 20) + c * chunk + i));
                    }
                    using var batch = new EventBatchData(new IColumn[] { group });
                    var keys = Enumerable.Range(0, chunk).Select(x => new ColumnRowReference { referenceBatch = batch, RowIndex = x }).ToArray();
                    var values = Enumerable.Repeat(1, chunk).ToArray();
                    var sorted = Enumerable.Range(0, chunk).ToArray();
                    var tags = Enumerable.Range(0, chunk).ToArray();
                    await inserter.ApplyBatch(keys, values, chunk, sorted, tags, new BulkTemporaryMutator(), batch.GetByteSize());
                }

                var sizes = new List<int>();
                int rows = 0;
                long id = tree.m_stateClient.Metadata!.Left;
                while (id != 0)
                {
                    var leaf = (AggregateLeaf)(await tree.m_stateClient.GetValue(id))!;
                    sizes.Add(leaf.GetByteSize());
                    rows += leaf.keys.Count;
                    id = leaf.next;
                    leaf.Return();
                }
                string summary = string.Join(", ", sizes);
                _output.WriteLine($"inOrder={inOrder}: {sizes.Count} leaves, max {sizes.Max()} B ({100.0 * sizes.Max() / PageSize:F0}%): {summary}");
                Assert.Equal(12 * chunk, rows);
                Assert.True(sizes.Take(sizes.Count - 1).All(s => s <= PageSize + PageSize * 3 / 100), $"leaves over the page of {PageSize}: {summary}");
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
