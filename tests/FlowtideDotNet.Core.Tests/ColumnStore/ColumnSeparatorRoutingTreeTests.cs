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
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A tree whose internal pages hold prefixes, searched to its leaves
    public class ColumnSeparatorRoutingTreeTests : IDisposable
    {
        private const int Columns = 3;
        // The tree compares column 1, then 0, then 2
        private static readonly int[] Order = { 1, 0, 2 };
        private const int RowCount = 3000;

        private readonly string _directory = $"./data/temp/separator_routing_tree_{Guid.NewGuid():N}";
        private readonly FileCachePersistentStorage _storage;
        private StateManagerSync<object>? _manager;

        public ColumnSeparatorRoutingTreeTests()
        {
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = _directory });
        }

        public void Dispose()
        {
            _manager?.Dispose();
            _storage.Dispose();
            foreach (var directory in new[] { _directory, _directory + "_spill" })
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // Keys by position; pairs share two positions
        private static long[] KeyOf(int i, bool pairs) => new long[] { i / 20, pairs ? (i % 20) / 2 : i % 20, 2L * i };

        private static List<long[]> Model(bool pairs) => Enumerable.Range(0, RowCount).Select(i => KeyOf(i, pairs)).ToList();

        private static EventBatchData Batch(IReadOnlyList<long[]> keys)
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
                    columns[Order[p]].Add(new Int64Value(key[p]));
                }
            }
            return new EventBatchData(columns);
        }

        private static long[] Read(ColumnRowReference row)
        {
            var key = new long[Columns];
            for (int p = 0; p < Columns; p++)
            {
                key[p] = row.referenceBatch.Columns[Order[p]].GetValueAt(row.RowIndex, default).AsLong;
            }
            return key;
        }

        private static int Compare(long[] x, long[] y, int positions)
        {
            for (int p = 0; p < positions; p++)
            {
                int c = x[p].CompareTo(y[p]);
                if (c != 0)
                {
                    return c;
                }
            }
            return 0;
        }

        private async Task<ColumnTree> Open(bool pairs)
        {
            _manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = _directory + "_spill" }
            }, NullLoggerFactory.Instance, new Meter("separator_routing_tree"), "separator_routing_tree", GlobalMemoryManager.Instance);
            await _manager.InitializeAsync();
            var tree = await _manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
            {
                Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns),
                SeparatorMode = SeparatorMode.Truncated,
                KeySerializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UseByteBasedPageSizes = true,
                PageSizeBytes = 512,
            });
            var columnTree = (ColumnTree)tree;
            var keys = Model(pairs);
            using var rows = Batch(keys);
            for (int i = 0; i < keys.Count; i++)
            {
                await columnTree.Upsert(new ColumnRowReference { referenceBatch = rows, RowIndex = i }, i);
            }
            Assert.True(columnTree.m_stateClient.Metadata!.Depth >= 2);
            return columnTree;
        }

        // The first or last key under a child
        private static async Task<long[]> Edge(ColumnTree tree, long id, bool last)
        {
            var node = (await tree.m_stateClient.GetValue(id))!;
            try
            {
                if (node is LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> leaf)
                {
                    return Read(leaf.keys.Get(last ? leaf.keys.Count - 1 : 0));
                }
                var inner = (InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer>)node;
                id = last ? inner.children[inner.children.Count - 1] : inner.children[0];
            }
            finally
            {
                node.Return();
            }
            return await Edge(tree, id, last);
        }

        // Cuts every separator to its deciding prefix, omitted cells poisoned
        private static async Task<(int Shortened, int PagesWithoutFull)> ShortenAll(ColumnTree tree, long id, Random random)
        {
            var node = (await tree.m_stateClient.GetValue(id))!;
            var children = new List<long>();
            int shortened = 0;
            int withoutFull = 0;
            try
            {
                if (node is not InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    return (0, 0);
                }
                var keys = (ColumnSeparatorKeyContainer)inner.keys;
                for (int k = 0; k < keys.Count; k++)
                {
                    var left = await Edge(tree, inner.children[k], last: true);
                    var right = await Edge(tree, inner.children[k + 1], last: false);
                    int differs = 0;
                    while (left[differs] == right[differs])
                    {
                        differs++;
                    }
                    if (differs + 1 < Columns)
                    {
                        using var row = Batch(new[] { left });
                        keys.UpdateShortened(k, new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, differs + 1);
                        shortened++;
                    }
                }
                for (int k = 0; k < keys.Count; k++)
                {
                    for (int c = 0; c < Columns; c++)
                    {
                        if (keys.IsOmitted(c, k) && keys._data.Columns[c].Type == ArrowTypeId.Int64)
                        {
                            keys._data.Columns[c].UpdateAt(k, new Int64Value(random.Next(2) == 0 ? -1000 : 100000));
                        }
                    }
                }
                if (keys.SeparatorLengths!.MaxLength < Columns)
                {
                    withoutFull++;
                }
                for (int i = 0; i < inner.children.Count; i++)
                {
                    children.Add(inner.children[i]);
                }
            }
            finally
            {
                node.Return();
            }
            foreach (var child in children)
            {
                var (s, w) = await ShortenAll(tree, child, random);
                shortened += s;
                withoutFull += w;
            }
            return (shortened, withoutFull);
        }

        private async Task<ColumnTree> Shortened(bool pairs)
        {
            var tree = await Open(pairs);
            var (shortened, withoutFull) = await ShortenAll(tree, tree.m_stateClient.Metadata!.Root, new Random(5));
            Assert.True(shortened > 0);
            // Without pairs no separator needs the third position
            Assert.True(pairs || withoutFull > 0);
            return tree;
        }

        // Probes by position: present and missing values
        private static List<long[]> Probes(int positions, bool pairs)
        {
            var probes = new List<long[]>();
            foreach (var key in Model(pairs))
            {
                for (long d = -1; d <= 1; d++)
                {
                    var probe = (long[])key.Clone();
                    probe[positions - 1] += d;
                    probes.Add(probe);
                }
            }
            probes.Add(new long[] { -1, -1, -1 });
            return probes.DistinctBy(x => string.Join(",", x.Take(positions))).OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, positions))).ToList();
        }

        private static bool Matches(long[] row, long[] probe, int positions, JoinComparisonType last)
        {
            if (Compare(row, probe, positions - 1) != 0)
            {
                return false;
            }
            int c = row[positions - 1].CompareTo(probe[positions - 1]);
            return last switch
            {
                JoinComparisonType.LessThan => c < 0,
                JoinComparisonType.LessThanOrEqual => c <= 0,
                JoinComparisonType.GreaterThan => c > 0,
                JoinComparisonType.GreaterThanOrEqual => c >= 0,
                _ => c == 0,
            };
        }

        [Theory]
        [InlineData(1, false)]
        [InlineData(2, false)]
        [InlineData(3, false)]
        [InlineData(1, true)]
        [InlineData(2, true)]
        [InlineData(3, true)]
        public async Task ASeekFindsEveryRowOfItsPrefix(int positions, bool pairs)
        {
            var tree = await Shortened(pairs);
            var model = Model(pairs);
            var probes = Probes(positions, pairs);
            using var probeRows = Batch(probes);
            var search = new MergeJoinSearchComparer(Order.Take(positions).ToList(), Order.Take(positions).ToList());
            for (int i = 0; i < probes.Count; i++)
            {
                var expected = model.Where(x => Compare(x, probes[i], positions) == 0).Select(x => string.Join(",", x)).ToList();
                var found = new List<string>();
                using (var iterator = tree.CreateIterator())
                {
                    await iterator.Seek(new ColumnRowReference { referenceBatch = probeRows, RowIndex = i }, search);
                    Assert.True(expected.Count == 0 == search.noMatch, $"probe {string.Join(",", probes[i].Take(positions))}: noMatch {search.noMatch}");
                    bool done = false;
                    await foreach (var page in iterator)
                    {
                        foreach (var row in page)
                        {
                            var key = Read(row.Key);
                            if (Compare(key, probes[i], positions) != 0)
                            {
                                Assert.True(Compare(key, probes[i], positions) > 0, $"probe {string.Join(",", probes[i].Take(positions))}: seek before it at {string.Join(",", key)}");
                                done = true;
                                break;
                            }
                            found.Add(string.Join(",", key));
                        }
                        if (done)
                        {
                            break;
                        }
                    }
                }
                Assert.True(expected.SequenceEqual(found), $"probe {string.Join(",", probes[i].Take(positions))}: {found.Count} rows for {expected.Count}");
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task EveryKeyIsFoundAndNoOtherKey(bool pairs)
        {
            var tree = await Shortened(pairs);
            var probes = Probes(3, pairs).Concat(Probes(2, pairs)).ToList();
            using var probeRows = Batch(probes);
            var present = Model(pairs).Select(x => string.Join(",", x)).ToHashSet();
            for (int i = 0; i < probes.Count; i++)
            {
                var (found, _) = await tree.GetValue(new ColumnRowReference { referenceBatch = probeRows, RowIndex = i });
                Assert.True(present.Contains(string.Join(",", probes[i])) == found, $"probe {string.Join(",", probes[i])}: found {found}");
            }
        }

        public static IEnumerable<object[]> BulkSearches()
        {
            foreach (bool pairs in new[] { false, true })
            {
                foreach (int positions in new[] { 1, 2, 3 })
                {
                    foreach (var last in new[] { JoinComparisonType.Equal, JoinComparisonType.LessThan, JoinComparisonType.LessThanOrEqual, JoinComparisonType.GreaterThan, JoinComparisonType.GreaterThanOrEqual })
                    {
                        yield return new object[] { positions, last.ToString(), pairs };
                    }
                }
            }
        }

        [Theory]
        [MemberData(nameof(BulkSearches))]
        public async Task ABulkSearchFindsEveryMatch(int positions, string lastComparison, bool pairs)
        {
            var tree = await Shortened(pairs);
            var model = Model(pairs);
            var last = Enum.Parse<JoinComparisonType>(lastComparison);
            var probes = Probes(positions, pairs);
            using var probeRows = Batch(probes);
            var comparisons = Enumerable.Repeat(JoinComparisonType.Equal, positions - 1).Append(last).ToList();
            var search = new MultiJoinSearchComparer(Order.Take(positions).ToList(), Order.Take(positions).ToList(), comparisons);
            var keys = Enumerable.Range(0, probes.Count).Select(i => new ColumnRowReference { referenceBatch = probeRows, RowIndex = i }).ToArray();
            var found = probes.Select(_ => new List<string>()).ToArray();
            using (var searcher = tree.CreateBulkSearcher(search))
            {
                await searcher.Start(keys, keys.Length, Enumerable.Range(0, keys.Length).ToArray());
                while (await searcher.MoveNextLeaf())
                {
                    foreach (var result in searcher.CurrentResults)
                    {
                        if (result.Found)
                        {
                            for (int r = result.LowerBound; r <= result.UpperBound; r++)
                            {
                                found[result.KeyIndex].Add(string.Join(",", Read(searcher.CurrentLeaf.keys.Get(r))));
                            }
                        }
                    }
                }
            }
            for (int i = 0; i < probes.Count; i++)
            {
                var expected = model.Where(x => Matches(x, probes[i], positions, last)).Select(x => string.Join(",", x)).ToList();
                Assert.True(expected.SequenceEqual(found[i]), $"probe {string.Join(",", probes[i].Take(positions))} {last}: {found[i].Count} rows for {expected.Count}");
            }
        }

        [Theory]
        [InlineData(1, false)]
        [InlineData(2, false)]
        [InlineData(3, false)]
        [InlineData(1, true)]
        [InlineData(2, true)]
        [InlineData(3, true)]
        public async Task AFirstMatchSearchFindsTheFirstRow(int positions, bool pairs)
        {
            var tree = await Shortened(pairs);
            var model = Model(pairs);
            var probes = Probes(positions, pairs);
            using var probeRows = Batch(probes);
            var search = new MergeJoinSearchComparer(Order.Take(positions).ToList(), Order.Take(positions).ToList());
            var keys = Enumerable.Range(0, probes.Count).Select(i => new ColumnRowReference { referenceBatch = probeRows, RowIndex = i }).ToArray();
            var first = new string?[probes.Count];
            using (var searcher = tree.CreateFirstMatchBulkSearcher(search))
            {
                await searcher.Start(keys, keys.Length, Enumerable.Range(0, keys.Length).ToArray());
                while (await searcher.MoveNextLeaf())
                {
                    foreach (var result in searcher.CurrentResults)
                    {
                        if (result.Found && first[result.KeyIndex] == null)
                        {
                            first[result.KeyIndex] = string.Join(",", Read(searcher.CurrentLeaf.keys.Get(result.LowerBound)));
                        }
                    }
                }
            }
            for (int i = 0; i < probes.Count; i++)
            {
                var expected = model.Where(x => Compare(x, probes[i], positions) == 0).Select(x => string.Join(",", x)).FirstOrDefault();
                Assert.True(expected == first[i], $"probe {string.Join(",", probes[i].Take(positions))}: {first[i]} for {expected}");
            }
        }

        // Writes descend through prefixes and split beside them
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task WritesAfterShorteningKeepEveryRow(bool pairs)
        {
            var tree = await Shortened(pairs);
            var model = new SortedSet<string>(Model(pairs).Select(x => string.Join(",", x.Select(v => v.ToString("D8")))), StringComparer.Ordinal);
            // Odd third positions are new keys between the old ones
            var added = Enumerable.Range(0, RowCount).Where(i => i % 3 != 0).Select(i => { var k = KeyOf(i, pairs); k[2] += 1; return k; }).ToList();
            using var addedRows = Batch(added);
            for (int i = 0; i < added.Count; i++)
            {
                await tree.Upsert(new ColumnRowReference { referenceBatch = addedRows, RowIndex = i }, -1);
                model.Add(string.Join(",", added[i].Select(v => v.ToString("D8"))));
            }
            var removed = Enumerable.Range(0, RowCount).Where(i => i % 4 == 1 || (i > 1000 && i < 1800)).Select(i => KeyOf(i, pairs)).ToList();
            using var removedRows = Batch(removed);
            for (int i = 0; i < removed.Count; i++)
            {
                await tree.Delete(new ColumnRowReference { referenceBatch = removedRows, RowIndex = i });
                model.Remove(string.Join(",", removed[i].Select(v => v.ToString("D8"))));
            }
            var read = new List<string>();
            using (var iterator = tree.CreateIterator())
            {
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    foreach (var row in page)
                    {
                        read.Add(string.Join(",", Read(row.Key).Select(v => v.ToString("D8"))));
                    }
                }
            }
            Assert.Equal(model.ToList(), read);
            var probes = model.Select(x => x.Split(',').Select(long.Parse).ToArray()).ToList();
            using var probeRows = Batch(probes);
            for (int i = 0; i < probes.Count; i++)
            {
                Assert.True((await tree.GetValue(new ColumnRowReference { referenceBatch = probeRows, RowIndex = i })).found, string.Join(",", probes[i]));
            }
        }
    }
}
