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
    public class ColumnInOrderInsertTests
    {
        private const int PageSize = 4096;

        // Zero deletes the key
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

        private static async Task Run(SeparatorMode mode, bool previousPointers, Func<ColumnTree, Task> test)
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
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "in_order", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        SeparatorMode = mode,
                        KeySerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UsePreviousPointers = previousPointers,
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

        // Wide values, so a page's columns keep one width
        private static EventBatchData Rows(IReadOnlyList<long> ids)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            foreach (var id in ids)
            {
                columns[0].Add(new Int64Value((1L << 40) + id));
                columns[1].Add(new StringValue($"payload {id % 100}"));
            }
            return new EventBatchData(columns);
        }

        private static async Task Write(ColumnTree tree, IReadOnlyList<long> ids, Func<long, int> value)
        {
            using var rows = Rows(ids);
            if (ids.Count == 1)
            {
                var key = new ColumnRowReference { referenceBatch = rows, RowIndex = 0 };
                if (value(ids[0]) == 0)
                {
                    await tree.Delete(key);
                }
                else
                {
                    await tree.Upsert(key, value(ids[0]));
                }
                return;
            }
            var keys = Enumerable.Range(0, ids.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
            await tree.CreateBulkInserter().ApplyBatch(keys, ids.Select(value).ToArray(), ids.Count, new SetMutator(), rows.GetByteSize() + ids.Count * sizeof(int));
        }

        private static async Task<(List<(long id, int value)> rows, List<int> leaves)> Read(ColumnTree tree)
        {
            var rows = new List<(long, int)>();
            var leaves = new List<int>();
            long next = tree.m_stateClient.Metadata!.Left;
            long previous = 0;
            while (next != 0)
            {
                var leaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(next))!;
                if (tree.m_usePreviousPointer)
                {
                    // Every split keeps the links back in step
                    Assert.Equal(previous, leaf.previous);
                }
                previous = leaf.Id;
                for (int i = 0; i < leaf.keys.Count; i++)
                {
                    var row = leaf.keys.Get(i);
                    rows.Add((row.referenceBatch.Columns[0].GetValueAt(row.RowIndex, default).AsLong - (1L << 40), leaf.values.Get(i)));
                }
                leaves.Add(leaf.GetByteSize());
                next = leaf.next;
                leaf.Return();
            }
            return (rows, leaves);
        }

        // Every leaf but the last is nearly full and none is too big
        [Theory]
        [InlineData(1, SeparatorMode.FullKeys, false)]
        [InlineData(1, SeparatorMode.Truncated, true)]
        [InlineData(7, SeparatorMode.FullKeys, true)]
        [InlineData(7, SeparatorMode.Truncated, false)]
        [InlineData(100, SeparatorMode.FullKeys, false)]
        [InlineData(100, SeparatorMode.Truncated, false)]
        [InlineData(3000, SeparatorMode.FullKeys, true)]
        [InlineData(3000, SeparatorMode.Truncated, false)]
        public Task RowsInOrderFillTheirLeaves(int batchSize, SeparatorMode mode, bool previousPointers)
        {
            return Run(mode, previousPointers, async tree =>
            {
                const int count = 12000;
                foreach (var ids in Enumerable.Range(0, count).Select(x => (long)x).Chunk(batchSize))
                {
                    await Write(tree, ids, id => (int)id + 1);
                }
                var (rows, leaves) = await Read(tree);
                Assert.Equal(Enumerable.Range(0, count).Select(x => ((long)x, x + 1)), rows);
                string seen = string.Join(",", leaves);
                Assert.True(leaves.All(x => x <= PageSize), seen);
                Assert.True(leaves.SkipLast(1).All(x => x >= PageSize * 0.85), seen);
            });
        }

        // Late rows split a full leaf as any other
        [Theory]
        [InlineData(1, SeparatorMode.FullKeys)]
        [InlineData(50, SeparatorMode.FullKeys)]
        [InlineData(50, SeparatorMode.Truncated)]
        public Task MostlyOrderedRowsAndDeletesKeepTheTree(int batchSize, SeparatorMode mode)
        {
            return Run(mode, true, async tree =>
            {
                var random = new Random(batchSize);
                var model = new SortedDictionary<long, int>();
                long end = 0;
                for (int round = 1; round <= 8000 / batchSize; round++)
                {
                    var picked = new SortedDictionary<long, int>();
                    while (picked.Count < batchSize)
                    {
                        int kind = random.Next(10);
                        // New at the end, late, or deleted, the end included
                        long id = kind < 7 || end < 10 ? end += 10 : kind == 9 ? end - random.Next(200) * 10 : random.NextInt64(end);
                        picked[id] = kind == 9 ? 0 : round;
                    }
                    await Write(tree, picked.Keys.ToList(), id => picked[id]);
                    foreach (var pair in picked)
                    {
                        if (pair.Value == 0)
                        {
                            model.Remove(pair.Key);
                        }
                        else
                        {
                            model[pair.Key] = pair.Value;
                        }
                    }
                }
                var (rows, leaves) = await Read(tree);
                Assert.Equal(model.Select(x => (x.Key, x.Value)), rows);
                Assert.True(leaves.All(x => x <= PageSize), string.Join(",", leaves));
                // Searches reach every row too
                foreach (var pair in model.Where((_, i) => i % 37 == 0))
                {
                    using var row = Rows(new[] { pair.Key });
                    var (found, value) = await tree.GetValue(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                    Assert.True(found && value == pair.Value, $"{pair.Key}");
                }
                // Emptied from the end, the tree is one leaf again
                foreach (var ids in model.Keys.Reverse().Chunk(batchSize))
                {
                    await Write(tree, ids.Reverse().ToList(), _ => 0);
                }
                Assert.Empty((await Read(tree)).rows);
                Assert.Equal(0, tree.m_stateClient.Metadata!.Depth);
            });
        }
    }
}
