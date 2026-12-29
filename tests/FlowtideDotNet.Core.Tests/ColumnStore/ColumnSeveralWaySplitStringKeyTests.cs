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
using FlowtideDotNet.Core.Operators.Write.Column;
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

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Several-way splits of string keys, through both mutate loops
    public class ColumnSeveralWaySplitStringKeyTests
    {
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

        private sealed record Key(long A, string B, long C);

        private sealed class KeyOrder : IComparer<Key>
        {
            public int Compare(Key? x, Key? y)
            {
                int c = x!.A.CompareTo(y!.A);
                if (c != 0) return c;
                c = string.CompareOrdinal(x.B, y.B);
                if (c != 0) return c;
                return x.C.CompareTo(y.C);
            }
        }

        private static EventBatchData Rows(IReadOnlyList<Key> keys)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            foreach (var key in keys)
            {
                columns[0].Add(new Int64Value(key.A));
                columns[1].Add(new StringValue(key.B));
                columns[2].Add(new Int64Value(key.C));
            }
            return new EventBatchData(columns);
        }

        private static object[] Read(ColumnRowReference row, int held)
        {
            var values = new object[held];
            for (int p = 0; p < held; p++)
            {
                var value = row.referenceBatch.Columns[p].GetValueAt(row.RowIndex, default);
                values[p] = p == 1 ? value.AsString.ToString() : value.AsLong;
            }
            return values;
        }

        private static int ComparePosition(object x, object y)
        {
            return x is string sx ? string.CompareOrdinal(sx, (string)y) : ((long)x).CompareTo((long)y);
        }

        // A prefix sorts after every key it starts
        private static int CompareCut(object[] x, object[] y)
        {
            int positions = Math.Min(x.Length, y.Length);
            for (int p = 0; p < positions; p++)
            {
                int c = ComparePosition(x[p], y[p]);
                if (c != 0) return c;
            }
            return x.Length == y.Length ? 0 : (x.Length < y.Length ? 1 : -1);
        }

        private static async Task<ColumnTree> Open(StateManagerSync<object> manager, string name, SeparatorMode mode, bool cutChoice, int pageSize)
        {
            return (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree(name,
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 3),
                    SeparatorMode = mode,
                    SeparatorCutChoice = cutChoice,
                    KeySerializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    UsePreviousPointers = true,
                    PageSizeBytes = pageSize
                });
        }

        // Rows in order, leaves checked against their separators
        private static async Task<(List<(Key key, int value)> rows, int oversized, int leaves)> Walk(ColumnTree tree, string what)
        {
            var rows = new List<(Key, int)>();
            int oversized = 0;
            int leaves = 0;
            int pageSize = tree.m_stateClient.Metadata!.PageSizeBytes;
            async Task Visit(long id, object[]? lower, object[]? upper)
            {
                var node = (await tree.m_stateClient.GetValue(id))!;
                var separators = new List<object[]>();
                var children = new List<long>();
                try
                {
                    if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                    {
                        for (int i = 0; i < inner.keys.Count; i++)
                        {
                            int held = inner.keys.SeparatorLengths?.GetLength(i) ?? 3;
                            separators.Add(Read(inner.keys.Get(i), held == 0 ? 3 : held));
                        }
                        for (int i = 0; i < inner.children.Count; i++)
                        {
                            children.Add(inner.children[i]);
                        }
                    }
                    else
                    {
                        var leaf = (LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)node;
                        leaves++;
                        // Sixteen rows or fewer may not split
                        if (leaf.GetByteSize() > pageSize && leaf.keys.Count > 16)
                        {
                            oversized++;
                        }
                        for (int i = 0; i < leaf.keys.Count; i++)
                        {
                            var row = Read(leaf.keys.Get(i), 3);
                            Assert.True(lower == null || CompareCut(row, lower) > 0, $"{what}: leaf {id} row {i} is not above its left separator");
                            Assert.True(upper == null || CompareCut(row, upper) <= 0, $"{what}: leaf {id} row {i} is above its right separator");
                            rows.Add((new Key((long)row[0], (string)row[1], (long)row[2]), leaf.values.Get(i)));
                        }
                    }
                }
                finally
                {
                    node.Return();
                }
                for (int i = 1; i < separators.Count; i++)
                {
                    Assert.True(CompareCut(separators[i - 1], separators[i]) < 0, $"{what}: page {id} separators out of order at {i}");
                }
                for (int i = 0; i < children.Count; i++)
                {
                    await Visit(children[i], i > 0 ? separators[i - 1] : lower, i < separators.Count ? separators[i] : upper);
                }
            }
            await Visit(tree.m_stateClient.Metadata!.Root, null, null);
            return (rows, oversized, leaves);
        }

        [Theory]
        [InlineData(512, 1, false, 1000000)]
        [InlineData(512, 2, true, 1000000)]
        [InlineData(1024, 3, false, 1000000)]
        [InlineData(1024, 4, true, 64)]
        [InlineData(4096, 5, true, 64)]
        public async Task SeveralWaySplitsOfStringKeysReadTheSameWithChosenCuts(int pageSize, int seed, bool prefetch, int cachedPages)
        {
            string directory = $"./data/temp/several_way_string_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("several_way_string");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = cachedPages,
                    MinCachePageCount = Math.Min(cachedPages, 1000),
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "several_way_string", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var chosen = await Open(manager, "chosen", SeparatorMode.Truncated, true, pageSize);
                var even = await Open(manager, "even", SeparatorMode.Truncated, false, pageSize);
                var full = await Open(manager, "full", SeparatorMode.FullKeys, false, pageSize);
                var trees = new[] { chosen, even, full };
                var inserters = trees.Select(t => t.CreateBulkInserter()).ToArray();
                var prefetchInserters = inserters.Select(i => ((IBPlusTreePrefetchBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)i).CreateLeafPrefetchWrapper()).ToArray();
                var model = new SortedDictionary<Key, int>(new KeyOrder());
                var random = new Random(seed);
                var searchers = new[] { new List<int> { 0 }, new List<int> { 0, 1 }, new List<int> { 0, 1, 2 } }
                    .Select(x => chosen.CreateBulkSearcher(new MergeJoinSearchComparer(x, x))).ToArray();
                var sink = chosen.CreateFirstMatchBulkSearcher(new WriteTreeBulkSearchComparer(new List<int> { 0, 1 }));
                int chosenOversized = 0;
                int evenOversized = 0;
                bool spilled = false;
                for (int batch = 1; batch <= 50; batch++)
                {
                    int size = random.Next(3) == 0 ? random.Next(1, 40) : random.Next(200, 1500);
                    var picked = new SortedDictionary<Key, int>(new KeyOrder());
                    for (int i = 0; i < size; i++)
                    {
                        long a = random.Next(random.Next(4) == 0 ? 3 : 40);
                        // Shared prefixes of varied length
                        string b = new string('a', random.Next(0, 12)) + (char)('a' + random.Next(3)) + new string('z', random.Next(0, 20));
                        var key = new Key(a, b, random.Next(60));
                        picked[key] = random.Next(5) == 0 ? 0 : batch * 10000 + i;
                    }
                    if (batch % 7 == 0)
                    {
                        foreach (var key in model.Keys.Where(_ => random.Next(3) == 0).ToList())
                        {
                            picked[key] = 0;
                        }
                    }
                    var keys = picked.Keys.ToList();
                    var arrived = keys.OrderBy(_ => random.Next()).ToList();
                    using var rows = Rows(arrived);
                    for (int t = 0; t < trees.Length; t++)
                    {
                        var references = Enumerable.Range(0, arrived.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
                        var values = arrived.Select(x => picked[x]).ToArray();
                        int bytes = rows.GetByteSize() + references.Length * sizeof(int);
                        if (prefetch)
                        {
                            var sorted = (int[])inserters[t].SortAndGetIndices(references, references.Length).Clone();
                            var tags = Enumerable.Range(0, references.Length).ToArray();
                            await prefetchInserters[t].ApplyBatch(references, values, references.Length, sorted, tags, new SetMutator(), bytes);
                        }
                        else
                        {
                            await inserters[t].ApplyBatch(references, values, references.Length, new SetMutator(), bytes);
                        }
                    }
                    foreach (var pair in picked)
                    {
                        if (pair.Value == 0) model.Remove(pair.Key);
                        else model[pair.Key] = pair.Value;
                    }
                    // Checked every fifth batch and right after the reopen
                    if (batch % 5 == 0 || batch == 26)
                    {
                        var expected = model.Select(x => (x.Key, x.Value)).ToList();
                        var walkChosen = await Walk(chosen, $"batch {batch}, chosen");
                        var walkEven = await Walk(even, $"batch {batch}, even");
                        var walkFull = await Walk(full, $"batch {batch}, full");
                        Assert.Equal(expected, walkChosen.rows);
                        Assert.Equal(expected, walkEven.rows);
                        Assert.Equal(expected, walkFull.rows);
                        spilled |= chosen.m_stateClient.HasSpilledPages;
                        chosenOversized += walkChosen.oversized;
                        evenOversized += walkEven.oversized;

                        // Searches stop at separators and still find every row
                        var probes = Enumerable.Range(0, 80).Select(_ => random.Next(2) == 0 && expected.Count > 0
                                ? expected[random.Next(expected.Count)].Key
                                : new Key(random.Next(42), new string('a', random.Next(0, 12)) + 'b', random.Next(60)))
                            .Distinct().OrderBy(x => x, new KeyOrder()).ToList();
                        using var probeRows = Rows(probes);
                        for (int positions = 1; positions <= 3; positions++)
                        {
                            var counts = new int[probes.Count];
                            var references = Enumerable.Range(0, probes.Count + 3).Select(x => new ColumnRowReference { referenceBatch = probeRows, RowIndex = Math.Min(x, probes.Count - 1) }).ToArray();
                            await searchers[positions - 1].Start(references, probes.Count, Enumerable.Range(0, probes.Count).ToArray());
                            while (await searchers[positions - 1].MoveNextLeaf())
                            {
                                foreach (var result in searchers[positions - 1].CurrentResults)
                                {
                                    if (result.Found)
                                    {
                                        counts[result.KeyIndex] += result.UpperBound - result.LowerBound + 1;
                                    }
                                }
                            }
                            int pos = positions;
                            var want = probes.Select(p => expected.Count(e => pos switch
                            {
                                1 => e.Key.A == p.A,
                                2 => e.Key.A == p.A && e.Key.B == p.B,
                                _ => e.Key.A == p.A && e.Key.B == p.B && e.Key.C == p.C
                            })).ToArray();
                            Assert.True(want.SequenceEqual(counts), $"batch {batch}, {positions} positions: found {string.Join(",", counts)} for {string.Join(",", want)}");
                        }
                        var found = new HashSet<int>();
                        var sinkReferences = Enumerable.Range(0, probes.Count).Select(x => new ColumnRowReference { referenceBatch = probeRows, RowIndex = x }).ToArray();
                        await sink.Start(sinkReferences, probes.Count, Enumerable.Range(0, probes.Count).ToArray());
                        while (await sink.MoveNextLeaf())
                        {
                            foreach (var result in sink.CurrentResults)
                            {
                                if (result.Found) found.Add(result.KeyIndex);
                            }
                        }
                        var wantFound = Enumerable.Range(0, probes.Count).Where(i => expected.Any(e => e.Key.A == probes[i].A && e.Key.B == probes[i].B)).ToList();
                        Assert.Equal(wantFound, found.Order().ToList());
                    }

                    if (batch == 25)
                    {
                        foreach (var tree in trees) await tree.Commit();
                        await manager.CheckpointAsync();
                        await manager.InitializeAsync();
                        chosen = await Open(manager, "chosen", SeparatorMode.Truncated, true, pageSize);
                        even = await Open(manager, "even", SeparatorMode.Truncated, false, pageSize);
                        full = await Open(manager, "full", SeparatorMode.FullKeys, false, pageSize);
                        trees = new[] { chosen, even, full };
                        inserters = trees.Select(t => t.CreateBulkInserter()).ToArray();
                        prefetchInserters = inserters.Select(i => ((IBPlusTreePrefetchBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)i).CreateLeafPrefetchWrapper()).ToArray();
                        foreach (var s in searchers) s.Dispose();
                        sink.Dispose();
                        searchers = new[] { new List<int> { 0 }, new List<int> { 0, 1 }, new List<int> { 0, 1, 2 } }
                            .Select(x => chosen.CreateBulkSearcher(new MergeJoinSearchComparer(x, x))).ToArray();
                        sink = chosen.CreateFirstMatchBulkSearcher(new WriteTreeBulkSearchComparer(new List<int> { 0, 1 }));
                    }
                }
                // The estimate misses a few bytes in both, so no strict bound
                Assert.True(chosenOversized <= evenOversized + 2 + evenOversized / 4, $"{chosenOversized} oversized leaves with chosen cuts, {evenOversized} without");
                Assert.Equal(cachedPages < 1000, chosen.m_stateClient.HasSpilledPages || spilled);
                foreach (var s in searchers) s.Dispose();
                sink.Dispose();
            }
            finally
            {
                if (Directory.Exists(directory)) Directory.Delete(directory, true);
            }
        }
    }
}
