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
    public class ColumnInOrderWideRowTests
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

        private static async Task Run(bool inOrder, int columns, Func<ColumnTree, Task> test, SeparatorMode mode = SeparatorMode.FullKeys)
        {
            string directory = $"./data/temp/in_order_wide_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("in_order_wide");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    InOrderLeafSplits = inOrder,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "in_order_wide", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, columns),
                        SeparatorMode = mode,
                        KeySerializer = new ColumnSeparatorStoreSerializer(columns, GlobalMemoryManager.Instance),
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

        // About a tenth of a page each
        private static EventBatchData Rows(IReadOnlyList<long> ids)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            foreach (var id in ids)
            {
                columns[0].Add(new Int64Value((1L << 40) + id));
                columns[1].Add(new StringValue(new string('w', 380) + id.ToString("D6")));
            }
            return new EventBatchData(columns);
        }

        private static Task Write(ColumnTree tree, IReadOnlyList<long> ids)
        {
            return Write(tree, ids, Rows(ids));
        }

        private static async Task Write(ColumnTree tree, IReadOnlyList<long> ids, EventBatchData batch)
        {
            using var rows = batch;
            var keys = Enumerable.Range(0, ids.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
            await tree.CreateBulkInserter().ApplyBatch(keys, ids.Select(x => (int)x + 1).ToArray(), ids.Count, new SetMutator(), rows.GetByteSize() + ids.Count * sizeof(int));
        }

        private static async Task<List<(int rows, int bytes)>> Leaves(ColumnTree tree)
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

        // A batch of wide rows after the last row keeps every piece in its page
        [Theory]
        [InlineData(true, 26)]
        [InlineData(false, 26)]
        [InlineData(true, 33)]
        [InlineData(false, 33)]
        public Task WideRowsInOrderKeepEveryPieceInItsPage(bool inOrder, int batchSize)
        {
            return Run(inOrder, 2, async tree =>
            {
                long id = 0;
                // One leaf of nine rows, then batches after it
                await Write(tree, Enumerable.Range(0, 9).Select(_ => id++).ToList());
                var worst = new List<string>();
                for (int round = 0; round < 6; round++)
                {
                    await Write(tree, Enumerable.Range(0, batchSize).Select(_ => id++).ToList());
                    var leaves = await Leaves(tree);
                    if (leaves.Any(x => x.bytes > PageSize))
                    {
                        worst.Add($"round {round}: " + string.Join(",", leaves.Select(x => $"{x.rows}/{x.bytes}")));
                    }
                }
                Assert.True(worst.Count == 0, string.Join(" | ", worst));
            });
        }

        // A column with a value in old rows, null in the whole batch
        private static EventBatchData NullableRows(IReadOnlyList<long> ids, bool withValue)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            foreach (var id in ids)
            {
                columns[0].Add(new Int64Value((1L << 40) + id));
                if (withValue)
                {
                    columns[1].Add(new Int64Value((1L << 40) + id));
                }
                else
                {
                    columns[1].Add(NullValue.Instance);
                }
                columns[2].Add(new StringValue($"p{id % 100}"));
            }
            return new EventBatchData(columns);
        }

        // Rows estimated smaller than they are keep the first piece in its page
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public Task NullBatchAfterValuedRowsKeepsEveryPieceInItsPage(bool inOrder)
        {
            return Run(inOrder, 3, async tree =>
            {
                long id = 0;
                var first = Enumerable.Range(0, 70).Select(_ => id++).ToList();
                await Write(tree, first, NullableRows(first, true));
                var worst = new List<string>();
                for (int round = 0; round < 4; round++)
                {
                    var ids = Enumerable.Range(0, 150).Select(_ => id++).ToList();
                    await Write(tree, ids, NullableRows(ids, false));
                    var leaves = await Leaves(tree);
                    if (leaves.Any(x => x.bytes > PageSize))
                    {
                        worst.Add($"round {round}: " + string.Join(",", leaves.Select(x => $"{x.rows}/{x.bytes}")));
                    }
                }
                Assert.True(worst.Count == 0, string.Join(" | ", worst));
            });
        }

        private static EventBatchData SmallRows(IReadOnlyList<long> ids)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            foreach (var id in ids)
            {
                columns[0].Add(new Int64Value((1L << 40) + id));
                columns[1].Add(new StringValue($"payload {id % 100}"));
            }
            return new EventBatchData(columns);
        }

        // Switched off, a small last leaf is merged as before
        [Fact]
        public Task TheOffSwitchMergesASmallLastLeaf()
        {
            return Run(false, 2, async tree =>
            {
                var batches = new List<EventBatchData>();
                try
                {
                    for (long id = 0; id < 200; id++)
                    {
                        var rows = SmallRows(new[] { id });
                        batches.Add(rows);
                        await tree.Upsert(new ColumnRowReference { referenceBatch = rows, RowIndex = 0 }, (int)id + 1);
                    }
                    Assert.Equal(1, tree.m_stateClient.Metadata!.Depth);
                    for (long id = 199; id >= 0 && tree.m_stateClient.Metadata!.Depth > 0; id--)
                    {
                        await tree.Delete(new ColumnRowReference { referenceBatch = batches[(int)id], RowIndex = 0 });
                        var leaves = await Leaves(tree);
                        if (tree.m_stateClient.Metadata!.Depth > 0)
                        {
                            Assert.True(leaves[^1].bytes > PageSize / 3, $"after deleting {id}: " + string.Join(",", leaves.Select(x => $"{x.rows}/{x.bytes}")));
                        }
                    }
                }
                finally
                {
                    foreach (var batch in batches)
                    {
                        batch.Dispose();
                    }
                }
            });
        }

        // Evening out a small right leaf with a full left one
        [Fact]
        public Task EveningOutLeavesBothLeavesInTheirBounds()
        {
            return Run(true, 2, async tree =>
            {
                var serializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
                using var rows = SmallRows(Enumerable.Range(0, 400).Select(x => (long)x).ToList());
                using var left = new ColumnLeaf(tree.m_stateClient.GetNewPageId(), serializer.CreateEmpty(), new PrimitiveListValueContainer<int>(GlobalMemoryManager.Instance));
                using var right = new ColumnLeaf(tree.m_stateClient.GetNewPageId(), serializer.CreateEmpty(), new PrimitiveListValueContainer<int>(GlobalMemoryManager.Instance));
                int row = 0;
                // Left filled as rows in order leave it, right just under a third
                while (left.GetByteSize() < tree.AppendFillBytes - 40)
                {
                    left.keys.Add(new ColumnRowReference { referenceBatch = rows, RowIndex = row });
                    left.values.Insert(left.values.Count, row++);
                }
                while (right.GetByteSize() < PageSize / 3 - 40)
                {
                    right.keys.Add(new ColumnRowReference { referenceBatch = rows, RowIndex = row });
                    right.values.Insert(right.values.Count, row++);
                }
                string before = $"before: left {left.keys.Count}/{left.GetByteSize()}, right {right.keys.Count}/{right.GetByteSize()}";
                var even = typeof(ColumnTree).GetMethod("SplitBetweenNodesByteBased", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                even.Invoke(tree, new object[] { left, right });
                string after = $"{before}; after: left {left.keys.Count}/{left.GetByteSize()}, right {right.keys.Count}/{right.GetByteSize()}";
                Assert.Equal(row, left.keys.Count + right.keys.Count);
                Assert.True(left.GetByteSize() > PageSize / 3 && right.GetByteSize() <= PageSize, after);
            });
        }
    }
}
