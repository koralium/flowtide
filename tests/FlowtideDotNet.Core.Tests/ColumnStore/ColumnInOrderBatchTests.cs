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
    public class ColumnInOrderBatchTests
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
                if (incomingData == 0)
                {
                    return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        private static async Task Run(
            SeparatorMode mode,
            List<int> order,
            int columnCount,
            bool inOrderLeafSplits,
            Func<ColumnTree, Task> test)
        {
            string directory = $"./data/temp/in_order_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("in_order");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                    InOrderLeafSplits = inOrderLeafSplits
                }, NullLoggerFactory.Instance, meter, "in_order", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(order, columnCount),
                        SeparatorMode = mode,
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

        private static async Task BulkWrite(ColumnTree tree, EventBatchData rows, int value = 1)
        {
            int count = rows.Columns[0].Count;
            var keys = Enumerable.Range(0, count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
            var values = Enumerable.Repeat(value, count).ToArray();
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
        public Task BulkAppendThatWidensIntegerColumnKeepsLeavesWithinPageSize()
        {
            return Run(SeparatorMode.FullKeys, new List<int> { 0 }, 2, true, async tree =>
            {
                // Narrow 1-byte ints filling ~75% of the single leaf
                var c0 = new Column(GlobalMemoryManager.Instance);
                var c1 = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 120; i++)
                {
                    c0.Add(new Int64Value(i));
                    c1.Add(new StringValue($"p{i:D15}"));
                }
                using (var batch1 = new EventBatchData(new IColumn[] { c0, c1 }))
                {
                    await BulkWrite(tree, batch1);
                }

                // Append 8-byte ints: widens column 0 of all 120 old rows from 1B to 8B (+840B)
                var a0 = new Column(GlobalMemoryManager.Instance);
                var a1 = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 60; i++)
                {
                    a0.Add(new Int64Value((1L << 40) + i));
                    a1.Add(new StringValue($"p{i:D15}"));
                }
                using (var batch2 = new EventBatchData(new IColumn[] { a0, a1 }))
                {
                    await BulkWrite(tree, batch2);
                }

                var leaves = await ReadLeaves(tree);
                string summary = string.Join(", ", leaves.Select(l => $"{l.count}rows/{l.bytes}B"));
                Assert.True(leaves.All(l => l.count <= 16 || l.bytes <= PageSize), summary);
            });
        }

        [Fact]
        public Task BulkAppendThatPromotesNullColumnKeepsLeavesWithinPageSize()
        {
            return Run(SeparatorMode.FullKeys, new List<int> { 0 }, 2, true, async tree =>
            {
                // Column 1 is all-null (0 bytes) while leaf fills to ~80%
                var c0 = new Column(GlobalMemoryManager.Instance);
                var c1 = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 200; i++)
                {
                    c0.Add(new Int64Value((1L << 40) + i));
                    c1.Add(NullValue.Instance);
                }
                using (var batch1 = new EventBatchData(new IColumn[] { c0, c1 }))
                {
                    await BulkWrite(tree, batch1);
                }

                // Append rows with non-null Int64 in column 1 (+1600B for the 200 existing rows)
                var a0 = new Column(GlobalMemoryManager.Instance);
                var a1 = new Column(GlobalMemoryManager.Instance);
                for (int i = 200; i < 320; i++)
                {
                    a0.Add(new Int64Value((1L << 40) + i));
                    a1.Add(new Int64Value((1L << 40) + i));
                }
                using (var batch2 = new EventBatchData(new IColumn[] { a0, a1 }))
                {
                    await BulkWrite(tree, batch2);
                }

                var leaves = await ReadLeaves(tree);
                string summary = string.Join(", ", leaves.Select(l => $"{l.count}rows/{l.bytes}B"));
                Assert.True(leaves.All(l => l.count <= 16 || l.bytes <= PageSize), summary);
            });
        }

        [Fact]
        public Task BulkAppendWithWiderTailRowsKeepsLastLeafWithinPageSize()
        {
            return Run(SeparatorMode.FullKeys, new List<int> { 0 }, 2, true, async tree =>
            {
                // 100 narrow rows (~3500B <= AppendFillBytes = 3840B)
                var c0 = new Column(GlobalMemoryManager.Instance);
                var c1 = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 100; i++)
                {
                    c0.Add(new Int64Value((1L << 40) + i));
                    c1.Add(new StringValue(new string('a', 15)));
                }
                using (var batch1 = new EventBatchData(new IColumn[] { c0, c1 }))
                {
                    await BulkWrite(tree, batch1);
                }

                // Append 15 wide rows (~500B each = ~7500B): PlanAppend stops with 15 < 16 rows in tail
                var a0 = new Column(GlobalMemoryManager.Instance);
                var a1 = new Column(GlobalMemoryManager.Instance);
                for (int i = 100; i < 115; i++)
                {
                    a0.Add(new Int64Value((1L << 40) + i));
                    a1.Add(new StringValue(new string('b', 480)));
                }
                using (var batch2 = new EventBatchData(new IColumn[] { a0, a1 }))
                {
                    await BulkWrite(tree, batch2);
                }

                var leaves = await ReadLeaves(tree);
                string summary = string.Join(", ", leaves.Select(l => $"{l.count}rows/{l.bytes}B"));
                // A 3-way split (e.g. 99 / 8 / 8) keeps every leaf <= PageSize (4096B)
                Assert.True(leaves.All(l => l.bytes <= PageSize), summary);
            });
        }

        [Fact]
        public Task DisablingInOrderLeafSplitsRestoresLastLeafByteMerge()
        {
            return Run(SeparatorMode.FullKeys, new List<int> { 0 }, 2, false, async tree =>
            {
                // Build a 2-leaf tree with InOrderLeafSplits = false
                var c0 = new Column(GlobalMemoryManager.Instance);
                var c1 = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 180; i++)
                {
                    c0.Add(new Int64Value((1L << 40) + i));
                    c1.Add(new StringValue(new string('x', 20)));
                }
                using (var batch = new EventBatchData(new IColumn[] { c0, c1 }))
                {
                    await BulkWrite(tree, batch);
                }

                var before = await ReadLeaves(tree);
                Assert.Equal(2, before.Count);
                int rightCount = before[1].count;
                int leftCount = before[0].count;

                // Delete all but 4 rows from the last leaf (well below byteMinSize = PageSize / 3)
                for (int i = leftCount + 4; i < leftCount + rightCount; i++)
                {
                    var d0 = new Column(GlobalMemoryManager.Instance);
                    var d1 = new Column(GlobalMemoryManager.Instance);
                    d0.Add(new Int64Value((1L << 40) + i));
                    d1.Add(new StringValue(new string('x', 20)));
                    using var row = new EventBatchData(new IColumn[] { d0, d1 });
                    await tree.Delete(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                }

                var after = await ReadLeaves(tree);
                string summary = string.Join(", ", after.Select(l => $"{l.count}rows/{l.bytes}B"));
                // Switched off, a small last leaf is merged or evened out as any other
                Assert.True(after.Count == 1 || after.All(l => l.bytes > PageSize / 3), summary);
            });
        }

        [Fact]
        public Task SingleRowAppendInTruncatedModeKeepsLeftLeafWithinAppendFill()
        {
            return Run(SeparatorMode.Truncated, new List<int> { 0, 1 }, 2, true, async tree =>
            {
                // 2-column key (group, seq): each row is ~20B; ~187 rows ≈ 3840B (AppendFillBytes), ~200 rows ≈ 4096B
                // Group boundary at row 192 sits between AppendFillBytes and count - minPageSizeAfterSplit (~193)
                int appendFill = tree.AppendFillBytes;
                for (int i = 0; i < 250; i++)
                {
                    long group = i < 192 ? (1L << 40) + 1 : (1L << 40) + 2;
                    var d0 = new Column(GlobalMemoryManager.Instance);
                    var d1 = new Column(GlobalMemoryManager.Instance);
                    d0.Add(new Int64Value(group));
                    d1.Add(new Int64Value((1L << 40) + i));
                    using var row = new EventBatchData(new IColumn[] { d0, d1 });
                    await tree.Upsert(new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, 1);

                    var leaves = await ReadLeaves(tree);
                    if (leaves.Count >= 2)
                    {
                        string summary = string.Join(", ", leaves.Select(l => $"{l.count}rows/{l.bytes}B"));
                        Assert.True(leaves[0].bytes <= appendFill, $"Left leaf exceeded AppendFillBytes ({appendFill}): {summary}");
                        return;
                    }
                }
                Assert.Fail("Tree never split");
            });
        }
    }
}
