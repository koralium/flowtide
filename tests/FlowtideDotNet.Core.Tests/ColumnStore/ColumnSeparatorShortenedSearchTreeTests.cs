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
using FlowtideDotNet.Substrait.Relations;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Searches of a tree whose text separators are cut
    public class ColumnSeparatorShortenedSearchTreeTests
    {
        private sealed class KeyOrder : IComparer<(byte[] text, long number)>
        {
            public int Compare((byte[] text, long number) x, (byte[] text, long number) y)
            {
                int c = x.text.AsSpan().SequenceCompareTo(y.text);
                return c != 0 ? c : x.number.CompareTo(y.number);
            }
        }

        private sealed class TextOrder : IComparer<byte[]>
        {
            public int Compare(byte[]? x, byte[]? y) => x!.AsSpan().SequenceCompareTo(y);
        }

        // Replaces a key's value; zero deletes the key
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

        private static IDataValue Text(byte[] text, bool binary) => binary ? new BinaryValue(text) : new StringValue(text);

        // The text, the number, a payload
        private static EventBatchData Rows(IReadOnlyList<(byte[] text, long number)> keys, bool binary)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            foreach (var key in keys)
            {
                columns[0].Add(Text(key.text, binary));
                columns[1].Add(new Int64Value(key.number));
                columns[2].Add(new Int64Value(7));
            }
            return new EventBatchData(columns);
        }

        // The text alone, as a sink searches
        private static EventBatchData TextColumn(IReadOnlyList<byte[]> texts, bool binary)
        {
            var column = new Column(GlobalMemoryManager.Instance);
            foreach (var text in texts)
            {
                column.Add(Text(text, binary));
            }
            return new EventBatchData(new IColumn[] { column });
        }

        private static byte[] ReadText(ColumnRowReference row) => row.referenceBatch.Columns[0].GetValueAt(row.RowIndex, default).AsBinary.ToArray();

        private static byte[] NewText(Random random)
        {
            // Shared starts, letters of several bytes, then a long tail
            var parts = new[] { "a", "ab", "\u00e9", "\u20ac", "z", "\U0001F600" };
            var text = parts[random.Next(parts.Length)] + parts[random.Next(parts.Length)] + random.Next(40).ToString("D2") + new string('t', 20 + random.Next(20));
            var bytes = System.Text.Encoding.UTF8.GetBytes(text);
            if (random.Next(8) == 0)
            {
                bytes[random.Next(bytes.Length)] = 0xFF;
            }
            return bytes;
        }

        private static async Task<ColumnTree> Open(StateManagerSync<object> manager)
        {
            return (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("cut",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    // The text, then the number
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0, 1 }, 3),
                    SeparatorMode = SeparatorMode.Truncated,
                    KeySerializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = 512
                });
        }

        // Separator texts that are no key's text
        private static async Task<List<byte[]>> CutTexts(ColumnTree tree, SortedDictionary<(byte[] text, long number), int> model)
        {
            var texts = new HashSet<string>(model.Keys.Select(x => Convert.ToHexString(x.text)));
            var cut = new SortedSet<byte[]>(new TextOrder());
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    for (int i = 0; i < inner.keys.Count; i++)
                    {
                        var text = inner.keys._data.Columns[0].GetValueAt(i, default).AsBinary.ToArray();
                        if (!texts.Contains(Convert.ToHexString(text)))
                        {
                            cut.Add(text);
                        }
                    }
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                node.Return();
            }
            return cut.ToList();
        }

        private static async Task<List<(byte[] text, long number, int value)>> Scan(ColumnTree tree)
        {
            var rows = new List<(byte[], long, int)>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    rows.Add((ReadText(row.Key), row.Key.referenceBatch.Columns[1].GetValueAt(row.Key.RowIndex, default).AsLong, row.Value));
                }
            }
            return rows;
        }

        // Rows found per searched key; each row checked
        private static async Task<int[]> Search<TComparer>(
            IBplusTreeBulkSearch<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>, TComparer> searcher,
            EventBatchData batch,
            int count,
            Action<int, byte[]> check)
            where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>
        {
            var references = Enumerable.Range(0, count + 5).Select(x => new ColumnRowReference { referenceBatch = batch, RowIndex = x }).ToArray();
            var rows = new int[count];
            await searcher.Start(references, count, Enumerable.Range(0, count).ToArray());
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    if (!result.Found)
                    {
                        continue;
                    }
                    for (int i = result.LowerBound; i <= result.UpperBound; i++)
                    {
                        check(result.KeyIndex, ReadText(searcher.CurrentLeaf.keys.Get(i)));
                        rows[result.KeyIndex]++;
                    }
                }
            }
            return rows;
        }

        private static bool Holds(JoinComparisonType op, int treeToBound) => op switch
        {
            JoinComparisonType.GreaterThan => treeToBound > 0,
            JoinComparisonType.GreaterThanOrEqual => treeToBound >= 0,
            JoinComparisonType.LessThan => treeToBound < 0,
            JoinComparisonType.LessThanOrEqual => treeToBound <= 0,
            _ => treeToBound == 0
        };

        // Keys at cut texts, and every search kind
        [Theory]
        [InlineData(false, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 3)]
        public async Task KeysAtCutTextsAndInequalitySearchesReadTheSame(bool binary, int seed)
        {
            string directory = $"./data/temp/cut_text_search_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("cut_text_search");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "cut_text_search", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = await Open(manager);
                var model = new SortedDictionary<(byte[] text, long number), int>(new KeyOrder());
                var random = new Random(seed);
                var equal = tree.CreateBulkSearcher(new MergeJoinSearchComparer(new List<int> { 0 }, new List<int> { 0 }));
                var multi = tree.CreateBulkSearcher(new MultiJoinSearchComparer(new List<int> { 0 }, new List<int> { 0 }) { MatchNulls = true });
                var sink = tree.CreateFirstMatchBulkSearcher(new WriteTreeBulkSearchComparer(new List<int> { 0 }));
                var ops = new[] { JoinComparisonType.GreaterThan, JoinComparisonType.GreaterThanOrEqual, JoinComparisonType.LessThan, JoinComparisonType.LessThanOrEqual };
                var mergeInequality = ops.Select(op => tree.CreateBulkSearcher(new MergeJoinSearchComparer(new List<int> { 0 }, new List<int> { 0 }, new List<JoinComparisonType> { op }))).ToList();
                var multiInequality = ops.Select(op => tree.CreateBulkSearcher(new MultiJoinSearchComparer(new List<int> { 0 }, new List<int> { 0 }, new List<JoinComparisonType> { op }))).ToList();
                int cutSeen = 0;
                int keysAtCut = 0;
                int maxDepth = 0;
                var atCut = new List<(byte[] text, long number)>();
                for (int round = 1; round <= 14; round++)
                {
                    // Batches through the bulk inserter: several-way splits
                    var picked = new SortedDictionary<(byte[] text, long number), int>(new KeyOrder());
                    int writes = round <= 8 ? 400 : 60;
                    for (int i = 0; i < writes; i++)
                    {
                        picked[(NewText(random), random.Next(3))] = round * 10000 + i + 1;
                    }
                    if (round % 4 == 0)
                    {
                        // Deletes of live keys: borrows and merges
                        foreach (var key in model.Keys.Where(_ => random.Next(3) == 0).ToList())
                        {
                            picked[key] = 0;
                        }
                    }
                    if (round % 3 == 0 && atCut.Count > 0)
                    {
                        // Some keys at cut texts go again
                        foreach (var key in atCut.Where(_ => random.Next(2) == 0).ToList())
                        {
                            picked[key] = 0;
                        }
                    }
                    var keys = picked.Keys.ToList();
                    using (var batch = Rows(keys, binary))
                    {
                        var references = Enumerable.Range(0, keys.Count).Select(x => new ColumnRowReference { referenceBatch = batch, RowIndex = x }).ToArray();
                        var values = keys.Select(x => picked[x]).ToArray();
                        await tree.CreateBulkInserter().ApplyBatch(references, values, references.Length, new SetMutator(), batch.GetByteSize() + references.Length * sizeof(int));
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

                    // Keys whose text equals a cut separator, one by one
                    var cut = await CutTexts(tree, model);
                    cutSeen += cut.Count;
                    foreach (var text in cut.Where(_ => random.Next(2) == 0).Take(40))
                    {
                        var key = (text, (long)random.Next(3));
                        using var row = Rows(new[] { key }, binary);
                        var reference = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
                        if (random.Next(5) == 0 && model.ContainsKey(key))
                        {
                            await tree.Delete(reference);
                            model.Remove(key);
                            continue;
                        }
                        int value = round * 10000 + 9000 + keysAtCut;
                        await tree.Upsert(reference, value);
                        model[key] = value;
                        atCut.Add(key);
                        keysAtCut++;
                    }
                    maxDepth = Math.Max(maxDepth, tree.m_stateClient.Metadata!.Depth);

                    var rows = await Scan(tree);
                    Assert.Equal(model.Select(x => Convert.ToHexString(x.Key.text) + ":" + x.Key.number + "=" + x.Value), rows.Select(x => Convert.ToHexString(x.text) + ":" + x.number + "=" + x.value));

                    // Probes: key texts, cut texts, and texts beside them
                    var probeSet = new SortedSet<byte[]>(new TextOrder());
                    foreach (var key in model.Keys.Where(_ => random.Next(6) == 0))
                    {
                        probeSet.Add(key.text);
                    }
                    foreach (var text in await CutTexts(tree, model))
                    {
                        probeSet.Add(text);
                        probeSet.Add(text.Concat(new byte[] { 0x00 }).ToArray());
                        probeSet.Add(text.Concat(new byte[] { 0xFF }).ToArray());
                        if (text.Length > 1)
                        {
                            probeSet.Add(text.AsSpan(0, text.Length - 1).ToArray());
                        }
                    }
                    foreach (var key in atCut.Where(model.ContainsKey))
                    {
                        probeSet.Add(key.text);
                    }
                    var probes = probeSet.ToList();
                    var counts = model.Keys.GroupBy(x => Convert.ToHexString(x.text)).ToDictionary(x => x.Key, x => x.Count());
                    var expected = probes.Select(x => counts.GetValueOrDefault(Convert.ToHexString(x))).ToArray();
                    void Same(int index, byte[] text) => Assert.True(text.AsSpan().SequenceEqual(probes[index]), $"round {round}: probe {Convert.ToHexString(probes[index])} found {Convert.ToHexString(text)}");
                    using (var probeRows = Rows(probes.Select(x => (x, 0L)).ToList(), binary))
                    using (var probeTexts = TextColumn(probes, binary))
                    {
                        Assert.Equal(expected, await Search(equal, probeRows, probes.Count, Same));
                        Assert.Equal(expected, await Search(multi, probeRows, probes.Count, Same));
                        var found = new HashSet<int>();
                        await Search(sink, probeTexts, probes.Count, (index, text) =>
                        {
                            Same(index, text);
                            found.Add(index);
                        });
                        Assert.Equal(Enumerable.Range(0, probes.Count).Where(x => expected[x] > 0), found.Order());
                    }

                    // One bound at a time, each kind of inequality
                    var bounds = probes.Where(_ => random.Next(8) == 0).Take(6).ToList();
                    foreach (var bound in bounds)
                    {
                        using var boundRow = Rows(new[] { (bound, 0L) }, binary);
                        for (int o = 0; o < ops.Length; o++)
                        {
                            int want = model.Keys.Count(x => Holds(ops[o], x.text.AsSpan().SequenceCompareTo(bound)));
                            var got = await Search(mergeInequality[o], boundRow, 1, (_, text) => Assert.True(Holds(ops[o], text.AsSpan().SequenceCompareTo(bound)), $"round {round}: merge {ops[o]} {Convert.ToHexString(bound)} found {Convert.ToHexString(text)}"));
                            Assert.True(want == got[0], $"round {round}: merge {ops[o]} {Convert.ToHexString(bound)} found {got[0]} of {want}");
                            var gotMulti = await Search(multiInequality[o], boundRow, 1, (_, text) => Assert.True(Holds(ops[o], text.AsSpan().SequenceCompareTo(bound)), $"round {round}: multi {ops[o]} {Convert.ToHexString(bound)} found {Convert.ToHexString(text)}"));
                            Assert.True(want == gotMulti[0], $"round {round}: multi {ops[o]} {Convert.ToHexString(bound)} found {gotMulti[0]} of {want}");
                        }
                    }

                    // Lookups of the keys at cut texts
                    foreach (var key in atCut.Take(30))
                    {
                        using var row = Rows(new[] { key }, binary);
                        var got = await tree.GetValue(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                        Assert.Equal(model.ContainsKey(key), got.found);
                        if (got.found)
                        {
                            Assert.Equal(model[key], got.value);
                        }
                    }
                }
                Assert.True(cutSeen > 0, "No separator text was cut");
                Assert.True(keysAtCut > 0, "No key was written at a cut text");
                Assert.True(maxDepth >= 2, $"depth {maxDepth}");
                equal.Dispose();
                multi.Dispose();
                sink.Dispose();
                mergeInequality.ForEach(x => x.Dispose());
                multiInequality.ForEach(x => x.Dispose());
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
