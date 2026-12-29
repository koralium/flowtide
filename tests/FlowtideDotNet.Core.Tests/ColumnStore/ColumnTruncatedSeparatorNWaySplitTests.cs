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
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Several-way leaf splits build cut separators that bound their pieces
    public class ColumnTruncatedSeparatorNWaySplitTests
    {
        private const int Columns = 3;
        private static readonly int[] Order = { 1, 0, 2 };

        private static EventBatchData Rows(List<long[]> keys)
        {
            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            foreach (var key in keys)
            {
                for (int p = 0; p < Columns; p++)
                {
                    if (key[p] < 0)
                    {
                        columns[Order[p]].Add(NullValue.Instance);
                    }
                    else
                    {
                        columns[Order[p]].Add(new Int64Value(key[p]));
                    }
                }
            }
            return new EventBatchData(columns);
        }

        private static long[] Read(ColumnRowReference row)
        {
            var key = new long[Columns];
            for (int p = 0; p < Columns; p++)
            {
                var value = row.referenceBatch.Columns[Order[p]].GetValueAt(row.RowIndex, default);
                key[p] = value.Type == ArrowTypeId.Null ? -1 : value.AsLong;
            }
            return key;
        }

        private sealed class KeyOrder : IComparer<long[]>
        {
            public int Compare(long[]? x, long[]? y)
            {
                for (int p = 0; p < Columns; p++)
                {
                    int c = x![p].CompareTo(y![p]);
                    if (c != 0)
                    {
                        return c;
                    }
                }
                return 0;
            }
        }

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

        private static int CompareCut(long[] x, int heldX, long[] y, int heldY)
        {
            int positions = Math.Min(heldX, heldY);
            for (int p = 0; p < positions; p++)
            {
                int c = x[p].CompareTo(y[p]);
                if (c != 0)
                {
                    return c;
                }
            }
            return heldX == heldY ? 0 : (heldX < heldY ? 1 : -1);
        }

        private static async Task AssertStructure(ColumnTree tree, string what, SeparatorMode mode)
        {
            async Task Visit(long id, (long[] key, int held)? lower, (long[] key, int held)? upper, int depth)
            {
                var node = (await tree.m_stateClient.GetValue(id))!;
                var keys = new List<(long[] key, int held)>();
                var children = new List<long>();
                bool leaf;
                try
                {
                    var container = ((BaseNode<ColumnRowReference, ColumnKeyStorageContainer>)node).keys;
                    leaf = node is not InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer>;
                    for (int i = 0; i < container.Count; i++)
                    {
                        int held = leaf ? Columns : container.SeparatorLengths?.GetLength(i) ?? Columns;
                        if (!leaf && mode == SeparatorMode.Lengths)
                        {
                            Assert.NotNull(container.SeparatorLengths);
                            Assert.Equal(Columns, held);
                            Assert.Equal(0, container.SeparatorLengths.GetRaw(i));
                        }
                        keys.Add((Read(container.Get(i)), held));
                    }
                    if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                    {
                        Assert.True(inner.children.Count == inner.keys.Count + 1, $"{what}: page {id} children");
                        for (int i = 0; i < inner.children.Count; i++)
                        {
                            children.Add(inner.children[i]);
                        }
                    }
                }
                finally
                {
                    node.Return();
                }
                for (int i = 0; i < keys.Count; i++)
                {
                    string shown = string.Join(",", keys[i].key.Take(keys[i].held));
                    if (i > 0)
                    {
                        Assert.True(CompareCut(keys[i - 1].key, keys[i - 1].held, keys[i].key, keys[i].held) < 0, $"{what}: page {id}, key {i} ({shown}) out of order");
                    }
                    if (lower.HasValue)
                    {
                        Assert.True(CompareCut(keys[i].key, keys[i].held, lower.Value.key, lower.Value.held) > 0,
                            $"{what}: page {id}, key {i} ({shown}) not above left separator {string.Join(",", lower.Value.key.Take(lower.Value.held))}");
                    }
                    if (upper.HasValue)
                    {
                        Assert.True(CompareCut(keys[i].key, keys[i].held, upper.Value.key, upper.Value.held) <= 0,
                            $"{what}: page {id}, key {i} ({shown}) above right separator {string.Join(",", upper.Value.key.Take(upper.Value.held))}");
                    }
                }
                if (leaf)
                {
                    Assert.True(depth == tree.m_stateClient.Metadata!.Depth, $"{what}: leaf {id} at depth {depth}");
                    return;
                }
                for (int i = 0; i < children.Count; i++)
                {
                    await Visit(children[i], i > 0 ? keys[i - 1] : lower, i < keys.Count ? keys[i] : upper, depth + 1);
                }
            }
            await Visit(tree.m_stateClient.Metadata!.Root, null, null, 0);
        }

        private static async Task<List<(long[] key, int value)>> Scan(ColumnTree tree)
        {
            var rows = new List<(long[], int)>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    rows.Add((Read(row.Key), row.Value));
                }
            }
            return rows;
        }

        private static async Task<int> LeafCount(ColumnTree tree)
        {
            int leaves = 0;
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                else
                {
                    leaves++;
                }
                node.Return();
            }
            return leaves;
        }

        // A batch into one leaf with inserts before, between and after its rows
        [Theory]
        [InlineData(256, false, false, SeparatorMode.Truncated)]
        [InlineData(512, false, false, SeparatorMode.Truncated)]
        [InlineData(1024, true, false, SeparatorMode.Truncated)]
        [InlineData(384, true, false, SeparatorMode.Truncated)]
        [InlineData(256, false, false, SeparatorMode.Lengths)]
        [InlineData(512, false, false, SeparatorMode.Lengths)]
        [InlineData(1024, true, false, SeparatorMode.Lengths)]
        [InlineData(384, true, false, SeparatorMode.Lengths)]
        // Leaves spilled first, written through the leaf prefetch
        [InlineData(256, false, true, SeparatorMode.Truncated)]
        [InlineData(512, true, true, SeparatorMode.Truncated)]
        [InlineData(256, false, true, SeparatorMode.Lengths)]
        [InlineData(512, true, true, SeparatorMode.Lengths)]
        public async Task OneLeafSplitSeveralWaysBoundsEveryPiece(int pageSize, bool previousPointers, bool spilled, SeparatorMode mode)
        {
            int seeds = spilled ? 8 : 40;
            int spilledBatches = 0;
            int nWaySplits = 0;
            int rootNWaySplits = 0;
            bool parentSplit = false;
            for (int seed = 0; seed < seeds; seed++)
            {
                string directory = $"./data/temp/truncated_nway_{Guid.NewGuid():N}";
                try
                {
                    using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                    using var meter = new Meter("truncated_nway");
                    using var manager = new StateManagerSync<object>(new StateManagerOptions
                    {
                        CachePageCount = spilled ? 24 : 1000000,
                        MinCachePageCount = spilled ? 0 : 1000,
                        PersistentStorage = storage,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                        SpillStoreOptions = spilled ? new SpillStoreOptions { UseSpillStore = true, LocalDirectory = Path.Combine(directory, "spill") } : null
                    }, NullLoggerFactory.Instance, meter, "truncated_nway", GlobalMemoryManager.Instance);
                    await manager.InitializeAsync();
                    if (spilled)
                    {
                        await manager.CacheTable.StopCleanupTask();
                    }
                    var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("cut",
                        new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                        {
                            Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns),
                            SeparatorMode = mode,
                            KeySerializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance),
                            ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                            MemoryAllocator = GlobalMemoryManager.Instance,
                            UsePreviousPointers = previousPointers,
                            UseByteBasedPageSizes = true,
                            PageSizeBytes = pageSize
                        });
                    var model = new SortedDictionary<long[], int>(new KeyOrder());
                    var random = new Random(seed * 7919 + pageSize);
                    // Small domains: neighbours often share their first positions
                    int d0 = 2 + random.Next(4), d1 = 2 + random.Next(5), d2 = 40 + random.Next(200);
                    for (int batch = 1; batch <= 25; batch++)
                    {
                        var picked = new SortedDictionary<long[], int>(new KeyOrder());
                        // Mostly a narrow range: it lands in one or two leaves
                        long a = random.Next(d0), b = random.Next(d1);
                        int size = batch == 1 ? random.Next(20, 200) : random.Next(10, 400);
                        for (int i = 0; i < size; i++)
                        {
                            long[] key = random.Next(5) == 0
                                ? new long[] { random.Next(d0), random.Next(d1), random.Next(d2) }
                                : new long[] { a, b + (random.Next(3) == 0 ? 1 : 0), random.Next(d2) };
                            bool delete = model.ContainsKey(key) && random.Next(3) == 0;
                            picked[key] = delete ? 0 : batch * 100000 + i;
                        }
                        // Deletes of rows already there
                        foreach (var existing in model.Keys.Where(_ => random.Next(10) == 0).Take(30).ToList())
                        {
                            picked[existing] = 0;
                        }
                        var keys = picked.Keys.OrderBy(_ => random.Next()).ToList();
                        using var rows = Rows(keys);
                        var references = Enumerable.Range(0, keys.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
                        var values = keys.Select(x => picked[x]).ToArray();
                        int before = await LeafCount(tree);
                        int bytes = rows.GetByteSize() + references.Length * sizeof(int);
                        if (spilled)
                        {
                            for (int i = 0; i < 16; i++)
                            {
                                await manager.CacheTable.ForceCleanup();
                            }
                            if (manager.SpillStoreForTests != null)
                            {
                                await manager.SpillStoreForTests.FlushAllAsync();
                            }
                            if (tree.m_stateClient.HasSpilledPages)
                            {
                                spilledBatches++;
                            }
                            var inserter = new BPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>(tree);
                            var sorted = inserter.SortAndGetIndices(references, references.Length).AsSpan(0, references.Length).ToArray();
                            // Every key of a batch is its own
                            var tags = Enumerable.Range(0, references.Length).ToArray();
                            await inserter.ApplyBatchWithLeafPrefetch(references, values, references.Length, sorted, tags, new SetMutator(), bytes);
                        }
                        else
                        {
                            await tree.CreateBulkInserter().ApplyBatch(references, values, references.Length, new SetMutator(), bytes);
                        }
                        int after = await LeafCount(tree);
                        if (before == 1 && after >= 3)
                        {
                            rootNWaySplits++;
                        }
                        parentSplit |= tree.m_stateClient.Metadata!.Depth >= 2;
                        if (after - before >= 2)
                        {
                            nWaySplits++;
                        }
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
                        string what = $"seed {seed}, batch {batch}";
                        await AssertStructure(tree, what, mode);
                        var scanned = await Scan(tree);
                        Assert.True(model.Count == scanned.Count, $"{what}: {scanned.Count} rows for {model.Count}");
                        int r = 0;
                        foreach (var pair in model)
                        {
                            Assert.True(pair.Key.SequenceEqual(scanned[r].key) && pair.Value == scanned[r].value, $"{what}: row {r}");
                            r++;
                        }
                        // Point reads route through the cut separators
                        foreach (var probe in model.Keys.Where(_ => random.Next(4) == 0).ToList())
                        {
                            using var probeRow = Rows(new List<long[]> { probe });
                            var (found, value) = await tree.GetValue(new ColumnRowReference { referenceBatch = probeRow, RowIndex = 0 });
                            Assert.True(found && value == model[probe], $"{what}: {string.Join(",", probe)} not found");
                        }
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
            Assert.True(nWaySplits > (spilled ? 2 : 10), $"Only {nWaySplits} batches split a leaf several ways.");
            Assert.True(rootNWaySplits > 0, "No single root leaf split into three pieces.");
            if (pageSize <= 512)
            {
                Assert.True(parentSplit, "No internal parent split occurred.");
            }
            Assert.True(!spilled || spilledBatches > 20, $"Only {spilledBatches} batches met spilled pages.");
        }
    }
}
