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

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnInOrderPromotionTests
    {
        private const int PageSize = 4096;

        private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        private static async Task Run(int columnCount, Func<ColumnTree, Task> test)
        {
            string directory = $"./data/temp/in_order_promotion_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("in_order_promotion");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                    InOrderLeafSplits = true
                }, NullLoggerFactory.Instance, meter, "in_order_promotion", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, columnCount),
                        SeparatorMode = SeparatorMode.FullKeys,
                        KeySerializer = new ColumnSeparatorStoreSerializer(columnCount, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = PageSize
                    });
                await test(tree);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        private static async Task BulkWrite(ColumnTree tree, EventBatchData rows)
        {
            int count = rows.Columns[0].Count;
            var keys = Enumerable.Range(0, count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
            var values = Enumerable.Repeat(1, count).ToArray();
            await tree.CreateBulkInserter().ApplyBatch(keys, values, count, new SetMutator(), rows.GetByteSize() + count * sizeof(int));
        }

        private static async Task<List<(int count, int bytes)>> ReadLeaves(ColumnTree tree)
        {
            var leaves = new List<(int, int)>();
            long next = tree.m_stateClient.Metadata!.Left;
            while (next != 0)
            {
                var leaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(next))!;
                leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                next = leaf.next;
                leaf.Return();
            }
            return leaves;
        }

        [Fact]
        public Task BulkAppendPromotingMultipleNullColumnsLeavesNoOversizedLeaf()
        {
            return Run(5, async tree =>
            {
                // 250 rows: col 0 is 8B int, cols 1..4 are all-Null (0B) -> ~3000B <= 4096B
                var seedCols = Enumerable.Range(0, 5).Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray();
                for (int i = 0; i < 250; i++)
                {
                    seedCols[0].Add(new Int64Value((1L << 40) + i));
                    for (int c = 1; c < 5; c++)
                    {
                        seedCols[c].Add(NullValue.Instance);
                    }
                }
                using (var seed = new EventBatchData(seedCols))
                {
                    await BulkWrite(tree, seed);
                }

                // Append 50 rows with 8B ints in all 5 columns: promotes cols 1..4 on leaf 0 (~11.9KB > 2x PageSize)
                var appendCols = Enumerable.Range(0, 5).Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray();
                for (int i = 250; i < 300; i++)
                {
                    for (int c = 0; c < 5; c++)
                    {
                        appendCols[c].Add(new Int64Value((1L << 40) + i));
                    }
                }
                using (var append = new EventBatchData(appendCols))
                {
                    await BulkWrite(tree, append);
                }

                var leaves = await ReadLeaves(tree);
                string summary = string.Join(", ", leaves.Select(l => $"{l.count}rows/{l.bytes}B"));
                Assert.True(leaves.All(l => l.count <= 16 || l.bytes <= PageSize), summary);
            });
        }

        [Fact]
        public Task BulkAppendWideningMultipleIntColumnsLeavesNoOversizedLeaf()
        {
            return Run(4, async tree =>
            {
                // 300 rows with narrow ints: col 0 (2B), cols 1..3 (1B) + 4B value -> ~2700B <= 4096B
                var seedCols = Enumerable.Range(0, 4).Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray();
                for (int i = 0; i < 300; i++)
                {
                    seedCols[0].Add(new Int64Value(i));
                    for (int c = 1; c < 4; c++)
                    {
                        seedCols[c].Add(new Int64Value(i % 10));
                    }
                }
                using (var seed = new EventBatchData(seedCols))
                {
                    await BulkWrite(tree, seed);
                }

                // Append 60 rows with 8B ints in all 4 columns: widens all 4 columns on leaf 0 (> 2x PageSize)
                var appendCols = Enumerable.Range(0, 4).Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray();
                for (int i = 300; i < 360; i++)
                {
                    for (int c = 0; c < 4; c++)
                    {
                        appendCols[c].Add(new Int64Value((1L << 40) + i));
                    }
                }
                using (var append = new EventBatchData(appendCols))
                {
                    await BulkWrite(tree, append);
                }

                var leaves = await ReadLeaves(tree);
                string summary = string.Join(", ", leaves.Select(l => $"{l.count}rows/{l.bytes}B"));
                Assert.True(leaves.All(l => l.count <= 16 || l.bytes <= PageSize), summary);
            });
        }
    }
}
