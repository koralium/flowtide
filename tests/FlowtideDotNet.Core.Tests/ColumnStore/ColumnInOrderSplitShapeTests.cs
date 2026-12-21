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
    public class ColumnInOrderSplitShapeTests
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

        private static async Task Run(SeparatorMode mode, bool previousPointers, bool inOrder, Func<ColumnTree, Task> test)
        {
            string directory = $"./data/temp/in_order_shape_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("in_order_shape");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                    InOrderLeafSplits = inOrder
                }, NullLoggerFactory.Instance, meter, "in_order_shape", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        SeparatorMode = mode,
                        KeySerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        UsePreviousPointers = previousPointers,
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

        private static EventBatchData Rows(int from, int to)
        {
            var c0 = new Column(GlobalMemoryManager.Instance);
            var c1 = new Column(GlobalMemoryManager.Instance);
            for (int i = from; i < to; i++)
            {
                c0.Add(new Int64Value((1L << 40) + i));
                c1.Add(new StringValue($"v{i:D19}"));
            }
            return new EventBatchData(new IColumn[] { c0, c1 });
        }

        private static async Task Write(ColumnTree tree, EventBatchData rows, int[] values, bool prefetch)
        {
            int count = rows.Columns[0].Count;
            var keys = Enumerable.Range(0, count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
            var inserter = tree.CreateBulkInserter();
            var sorted = (int[])inserter.SortAndGetIndices(keys, count).Clone();
            var tags = Enumerable.Range(0, count).ToArray();
            IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> target = prefetch
                ? ((IBPlusTreePrefetchBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)inserter).CreateLeafPrefetchWrapper()
                : inserter;
            await target.ApplyBatch(keys, values, count, sorted, tags, new SetMutator(), rows.GetByteSize() + count * sizeof(int));
        }

        private static async Task<List<(long id, int count, int bytes, long previous, long first, long last)>> ReadLeaves(ColumnTree tree)
        {
            var leaves = new List<(long, int, int, long, long, long)>();
            long next = tree.m_stateClient.Metadata!.Left;
            while (next != 0)
            {
                var leaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(next))!;
                long first = leaf.keys.Count > 0 ? (long)leaf.keys.Get(0).referenceBatch.Columns[0].GetValueAt(leaf.keys.Get(0).RowIndex, default).AsLong : -1;
                var lastKey = leaf.keys.Get(leaf.keys.Count - 1);
                long last = lastKey.referenceBatch.Columns[0].GetValueAt(lastKey.RowIndex, default).AsLong;
                leaves.Add((leaf.Id, leaf.keys.Count, leaf.GetByteSize(), leaf.previous, first, last));
                next = leaf.next;
                leaf.Return();
            }
            return leaves;
        }

        private static async Task CheckShape(ColumnTree tree, int expectedRows, bool previousPointers, HashSet<int> present, int upTo)
        {
            var leaves = await ReadLeaves(tree);
            string summary = string.Join(", ", leaves.Select(l => $"{l.count}/{l.bytes}"));
            Assert.Equal(expectedRows, leaves.Sum(l => l.count));
            for (int i = 0; i < leaves.Count; i++)
            {
                Assert.True(leaves[i].bytes <= PageSize, $"leaf {i} over its page: {summary}");
                Assert.True(leaves[i].first <= leaves[i].last, summary);
                if (i > 0)
                {
                    Assert.True(leaves[i - 1].last < leaves[i].first, $"leaves {i - 1} and {i} out of order: {summary}");
                    if (previousPointers)
                    {
                        Assert.Equal(leaves[i - 1].id, leaves[i].previous);
                    }
                }
            }
            // Each key is found through the internal pages
            using var probe = Rows(0, upTo);
            for (int i = 0; i < upTo; i++)
            {
                var (found, _) = await tree.GetValue(new ColumnRowReference { referenceBatch = probe, RowIndex = i });
                Assert.True(found == present.Contains(i), $"key {i} found {found}, expected {present.Contains(i)}: {summary}");
            }
        }

        [Theory]
        [InlineData(SeparatorMode.FullKeys)]
        [InlineData(SeparatorMode.Truncated)]
        public Task AppendsThroughThePrefetchLoopShapeTheTreeAsThePlainLoop(SeparatorMode mode)
        {
            return Run(mode, true, true, async plain =>
            {
                await Run(mode, true, true, async prefetched =>
                {
                    var present = new HashSet<int>();
                    for (int b = 0; b < 12; b++)
                    {
                        using var rows = Rows(b * 400, (b + 1) * 400);
                        var values = Enumerable.Repeat(1, 400).ToArray();
                        await Write(plain, rows, values, prefetch: false);
                        await Write(prefetched, rows, values, prefetch: true);
                        for (int i = b * 400; i < (b + 1) * 400; i++)
                        {
                            present.Add(i);
                        }
                    }
                    var a = await ReadLeaves(plain);
                    var p = await ReadLeaves(prefetched);
                    Assert.Equal(a.Select(x => (x.count, x.bytes)), p.Select(x => (x.count, x.bytes)));
                    // Leaves before the last are filled, not halved
                    Assert.True(a.Take(a.Count - 1).All(x => x.bytes > PageSize * 3 / 4), string.Join(", ", a.Select(l => $"{l.count}/{l.bytes}")));
                    await CheckShape(prefetched, 4800, true, present, 4800);
                });
            });
        }

        [Theory]
        [InlineData(SeparatorMode.FullKeys, false)]
        [InlineData(SeparatorMode.FullKeys, true)]
        [InlineData(SeparatorMode.Truncated, false)]
        [InlineData(SeparatorMode.Truncated, true)]
        public Task OneLargeAppendOntoARootLeafMakesManyPiecesUnderANewRoot(SeparatorMode mode, bool prefetch)
        {
            return Run(mode, true, true, async tree =>
            {
                var present = new HashSet<int>();
                using (var first = Rows(0, 40))
                {
                    await Write(tree, first, Enumerable.Repeat(1, 40).ToArray(), prefetch);
                }
                Assert.Equal(0, tree.m_stateClient.Metadata!.Depth);
                // More pieces than the even plan sized for
                using (var big = Rows(40, 5040))
                {
                    await Write(tree, big, Enumerable.Repeat(1, 5000).ToArray(), prefetch);
                }
                for (int i = 0; i < 5040; i++)
                {
                    present.Add(i);
                }
                Assert.Equal(1, tree.m_stateClient.Metadata!.Depth);
                await CheckShape(tree, 5040, true, present, 5040);
                var leaves = await ReadLeaves(tree);
                Assert.True(leaves.Count > 20, $"{leaves.Count} leaves");
            });
        }

        [Theory]
        [InlineData(SeparatorMode.Truncated, true, false)]
        [InlineData(SeparatorMode.Truncated, true, true)]
        [InlineData(SeparatorMode.FullKeys, true, true)]
        [InlineData(SeparatorMode.Truncated, false, false)]
        [InlineData(SeparatorMode.Truncated, false, true)]
        public async Task LargeAppendsOntoTheLastLeafReturnEverySlab(SeparatorMode mode, bool inOrder, bool prefetch)
        {
            string directory = $"./data/temp/in_order_slabs_{Guid.NewGuid():N}";
            using var streamMemory = new StreamMemoryManager("in_order_slabs");
            try
            {
                var mem = streamMemory.CreateOperatorMemoryManager("tree");
                using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
                using (var meter = new Meter("in_order_slabs"))
                using (var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                    InOrderLeafSplits = inOrder
                }, NullLoggerFactory.Instance, meter, "in_order_slabs", streamMemory))
                {
                    await manager.InitializeAsync();
                    var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                        new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                        {
                            Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                            SeparatorMode = mode,
                            KeySerializer = new ColumnSeparatorStoreSerializer(2, mem),
                            ValueSerializer = new PrimitiveListValueContainerSerializer<int>(mem),
                            MemoryAllocator = mem,
                            UseByteBasedPageSizes = true,
                            UsePreviousPointers = true,
                            PageSizeBytes = PageSize
                        });
                    var present = new HashSet<int>();
                    // A root leaf, then two appends of many pieces each
                    foreach (var (from, to) in new[] { (0, 40), (40, 3040), (3040, 6040) })
                    {
                        using var rows = Rows(from, to);
                        await Write(tree, rows, Enumerable.Repeat(1, to - from).ToArray(), prefetch);
                        for (int i = from; i < to; i++)
                        {
                            present.Add(i);
                        }
                    }
                    // Leaves only: point lookups keep their leaves rented
                    var leaves = await ReadLeaves(tree);
                    string summary = string.Join(", ", leaves.Select(l => $"{l.count}/{l.bytes}"));
                    Assert.Equal(present.Count, leaves.Sum(l => l.count));
                    for (int i = 1; i < leaves.Count; i++)
                    {
                        Assert.True(leaves[i - 1].last < leaves[i].first, summary);
                        Assert.Equal(leaves[i - 1].id, leaves[i].previous);
                    }
                    if (inOrder)
                    {
                        Assert.True(leaves.All(l => l.bytes <= PageSize), summary);
                        Assert.True(leaves.Take(leaves.Count - 1).All(l => l.bytes > PageSize * 3 / 4), summary);
                    }
                    await manager.CheckpointAsync();
                }
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(SeparatorMode.FullKeys, false)]
        [InlineData(SeparatorMode.Truncated, true)]
        public Task DeletesAtTheEndAndAppendsInOneBatchKeepTheTreeSound(SeparatorMode mode, bool prefetch)
        {
            return Run(mode, true, true, async tree =>
            {
                var present = new HashSet<int>();
                using (var first = Rows(0, 300))
                {
                    await Write(tree, first, Enumerable.Repeat(1, 300).ToArray(), prefetch);
                }
                for (int i = 0; i < 300; i++)
                {
                    present.Add(i);
                }
                // The last 30 rows go, 900 rows come after them
                using (var batch = Rows(270, 1200))
                {
                    var values = Enumerable.Range(270, 930).Select(i => i < 300 ? 0 : 1).ToArray();
                    await Write(tree, batch, values, prefetch);
                }
                for (int i = 270; i < 300; i++)
                {
                    present.Remove(i);
                }
                for (int i = 300; i < 1200; i++)
                {
                    present.Add(i);
                }
                await CheckShape(tree, present.Count, true, present, 1200);
            });
        }
    }
}
