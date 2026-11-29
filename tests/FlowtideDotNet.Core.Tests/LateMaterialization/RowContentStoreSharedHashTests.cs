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
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Hash;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Tree;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class RowContentStoreSharedHashTests
    {
        private static RowStoreHostLayout Layout()
        {
            return new RowStoreHostLayout(3, [0], [0], [1, 2])
            {
                DeferredPositions = [1, 2],
                StoredColumnOfPosition = [0, 1]
            };
        }

        private static ulong RealHash(string text)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            batch.Columns[0].Add(new Int64Value(0));
            batch.Columns[1].Add(new StringValue(text));
            batch.Columns[2].Add(new Int64Value(100));
            var hashes = new ulong[1];
            RowIdentityHash.HashRows(batch.Columns, [1, 2], 0, hashes);
            return hashes[0];
        }

        private static Task<RowContentStore> Store(RowHeapTests.Stream stream)
        {
            return RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
        }

        private static async Task<List<ulong>> Apply(RowContentStore store, (long Key, string Text, int Weight)[] rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                batch.Columns[0].Add(new Int64Value(row.Key));
                batch.Columns[1].Add(new StringValue(row.Text));
                batch.Columns[2].Add(new Int64Value(100));
                weights.Add(row.Weight);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            var result = new List<ulong>();
            for (int i = 0; i < rows.Length; i++)
            {
                result.Add((ulong)references.GetValueAt(i, default).AsLong);
            }
            return result;
        }

        private static async Task<int> Entries(RowContentStore store)
        {
            var field = typeof(RowContentStore).GetField("_tree", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(store)!;
            int count = 0;
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var entry in page)
                {
                    count++;
                }
            }
            return count;
        }

        private static async Task Checkpoint(RowHeapTests.Stream stream, RowContentStore store)
        {
            await store.BeginCheckpointAsync();
            await store.CheckpointAsync();
            await stream.Manager.CheckpointAsync();
        }

        private sealed class Model
        {
            public Dictionary<(long, string), (long Weight, ulong Reference)> Live = new();
            public HashSet<ulong> Handed = new();

            public Model Copy()
            {
                return new Model() { Live = new(Live), Handed = new(Handed) };
            }

            public void Check((long Key, string Text, int Weight)[] rows, List<ulong> references, string context)
            {
                var batchReference = new Dictionary<(long, string), ulong>();
                var net = new Dictionary<(long, string), long>();
                for (int i = 0; i < rows.Length; i++)
                {
                    var content = (rows[i].Key, rows[i].Text);
                    net[content] = net.GetValueOrDefault(content) + rows[i].Weight;
                    if (batchReference.TryGetValue(content, out var seen))
                    {
                        Assert.True(seen == references[i], $"one content got two references in a batch, {context}");
                    }
                    batchReference[content] = references[i];
                }
                var owners = new Dictionary<ulong, (long, string)>();
                foreach (var pair in batchReference)
                {
                    Assert.True(owners.TryAdd(pair.Value, pair.Key), $"two contents of one batch share a reference, {context}");
                    if (Live.TryGetValue(pair.Key, out var known))
                    {
                        Assert.True(known.Reference == pair.Value, $"a live content got a new reference, {context}");
                    }
                    else
                    {
                        Assert.True(!Handed.Contains(pair.Value), $"a new content got a reference handed out before, {context}");
                    }
                }
                foreach (var pair in net)
                {
                    long weight = (Live.TryGetValue(pair.Key, out var known) ? known.Weight : 0) + pair.Value;
                    Handed.Add(batchReference[pair.Key]);
                    if (weight == 0)
                    {
                        Live.Remove(pair.Key);
                    }
                    else
                    {
                        Live[pair.Key] = (weight, batchReference[pair.Key]);
                    }
                }
            }
        }

        private static readonly string[] Texts = ["a", "b", "c", "d", "e", "f", "g", "h"];

        private static readonly int[] Weights = [1, 1, 2, -1, -1, -2, 3, -3];

        public static IEnumerable<object[]> Seeds()
        {
            foreach (var modulus in new[] { 1, 2, 3 })
            {
                for (int seed = 0; seed < 50; seed++)
                {
                    yield return [modulus, seed];
                }
            }
        }

        [Theory]
        [MemberData(nameof(Seeds))]
        public async Task RandomSharedHashesKeepOneReferencePerContentAndExactEntries(int modulus, int seed)
        {
            var random = new Random(seed * 104729 + modulus);
            var provider = new MemoryFileProvider();
            var stream = await Open(provider);
            var store = await Store(stream);
            Func<ulong, ulong> hook = h => 7 + h % (ulong)modulus;
            store.HashHookForTests = hook;
            var forced = Texts.ToDictionary(x => x, x => hook(RealHash(x)));
            var model = new Model();
            var saved = model.Copy();
            var log = new List<string>();
            try
            {
                for (int step = 0; step < 120; step++)
                {
                    int pick = random.Next(14);
                    if (pick == 0)
                    {
                        await Checkpoint(stream, store);
                        saved = model.Copy();
                        log.Add("cp");
                        continue;
                    }
                    if (pick == 1)
                    {
                        store.Dispose();
                        stream.Dispose();
                        stream = await Open(provider);
                        store = await Store(stream);
                        store.HashHookForTests = hook;
                        model = saved.Copy();
                        log.Add("restart");
                        continue;
                    }
                    int count = random.Next(1, 9);
                    var rows = new (long Key, string Text, int Weight)[count];
                    for (int i = 0; i < count; i++)
                    {
                        rows[i] = (random.Next(3), Texts[random.Next(Texts.Length)], Weights[random.Next(Weights.Length)]);
                    }
                    log.Add($"[{string.Join(",", rows.Select(x => $"{x.Key}{x.Text}{x.Weight}"))}]");
                    var references = await Apply(store, rows);
                    string context = $"modulus {modulus} seed {seed} step {step}: {string.Join(" ", log)}";
                    model.Check(rows, references, context);
                    int expected = model.Live.Keys.Select(x => (x.Item1, forced[x.Item2])).Distinct().Count();
                    int actual = await Entries(store);
                    Assert.True(expected == actual, $"expected {expected} entries, found {actual}, {context}");
                }
                if (model.Live.Count > 0)
                {
                    var rows = model.Live.Select(x => (x.Key.Item1, x.Key.Item2, (int)-x.Value.Weight)).ToArray();
                    var references = await Apply(store, rows);
                    model.Check(rows, references, $"modulus {modulus} seed {seed} final: {string.Join(" ", log)}");
                }
                await Checkpoint(stream, store);
                await Checkpoint(stream, store);
                Assert.Equal(0, await Entries(store));
                foreach (var reference in model.Handed)
                {
                    Assert.True(!store.Store.Heap.IsLive(reference), $"reference {reference} still live, modulus {modulus} seed {seed}: {string.Join(" ", log)}");
                }
            }
            finally
            {
                store.Dispose();
                stream.Dispose();
            }
        }

        [Fact]
        public async Task ManyContentsUnderOneHashSurviveARestartAndLeaveNoEntry()
        {
            var random = new Random(11);
            var provider = new MemoryFileProvider();
            var texts = Enumerable.Range(0, 400).Select(x => "t" + x).ToArray();
            var first = new Dictionary<string, ulong>();
            using (var stream = await Open(provider))
            {
                using var store = await Store(stream);
                store.HashHookForTests = h => 7;
                for (int start = 0; start < texts.Length; start += 37)
                {
                    var rows = texts.Skip(start).Take(37).SelectMany(x => new[] { (0L, x, 1), (0L, x, 1) }).OrderBy(x => random.Next()).ToArray();
                    var references = await Apply(store, rows);
                    for (int i = 0; i < rows.Length; i++)
                    {
                        if (first.TryGetValue(rows[i].Item2, out var seen))
                        {
                            Assert.Equal(seen, references[i]);
                        }
                        first[rows[i].Item2] = references[i];
                    }
                }
                Assert.Equal(texts.Length, first.Values.Distinct().Count());
                Assert.Equal(1, await Entries(store));
                await Checkpoint(stream, store);
            }
            using (var stream = await Open(provider))
            {
                using var store = await Store(stream);
                store.HashHookForTests = h => 7;
                var order = texts.OrderBy(x => random.Next()).ToArray();
                for (int start = 0; start < order.Length; start += 53)
                {
                    var rows = order.Skip(start).Take(53).Select(x => (0L, x, -1)).ToArray();
                    var references = await Apply(store, rows);
                    for (int i = 0; i < rows.Length; i++)
                    {
                        Assert.Equal(first[rows[i].Item2], references[i]);
                    }
                }
                Assert.Equal(1, await Entries(store));
                await Checkpoint(stream, store);
            }
            using (var stream = await Open(provider))
            {
                using var store = await Store(stream);
                store.HashHookForTests = h => 7;
                var order = texts.OrderBy(x => random.Next()).ToArray();
                for (int start = 0; start < order.Length; start += 41)
                {
                    var rows = order.Skip(start).Take(41).Select(x => (0L, x, -1)).ToArray();
                    var references = await Apply(store, rows);
                    for (int i = 0; i < rows.Length; i++)
                    {
                        Assert.Equal(first[rows[i].Item2], references[i]);
                    }
                }
                Assert.Equal(0, await Entries(store));
                await Checkpoint(stream, store);
                await Checkpoint(stream, store);
                foreach (var reference in first.Values)
                {
                    Assert.False(store.Store.Heap.IsLive(reference));
                }
            }
        }

        [Theory]
        [InlineData(3)]
        [InlineData(4)]
        public async Task SharedHashesOnManyIndexPagesOutOfCacheKeepOneReferencePerContent(int seed)
        {
            var random = new Random(seed);
            var provider = new MemoryFileProvider();
            var stream = await Open(provider, cachePages: 100);
            var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions() { WriteQueueCapacity = 2 }, GlobalMemoryManager.Instance);
            Func<ulong, ulong> hook = h => h % 3;
            store.HashHookForTests = hook;
            var texts = Enumerable.Range(0, 6).Select(x => "t" + x).ToArray();
            var forced = texts.ToDictionary(x => x, x => hook(RealHash(x)));
            var model = new Model();
            var saved = model.Copy();
            try
            {
                var all = Enumerable.Range(0, 15_000).SelectMany(k => texts.Select(t => ((long)k, t, 1))).OrderBy(_ => random.Next()).ToArray();
                for (int at = 0; at < all.Length; at += 3_000)
                {
                    var rows = all.Skip(at).Take(3_000).ToArray();
                    model.Check(rows, await Apply(store, rows), $"load {at}");
                    if (at % 9_000 == 0)
                    {
                        await Checkpoint(stream, store);
                        saved = model.Copy();
                    }
                }
                await Checkpoint(stream, store);
                saved = model.Copy();
                for (int step = 0; step < 26; step++)
                {
                    if (step % 8 == 7)
                    {
                        store.Dispose();
                        stream.Dispose();
                        stream = await Open(provider, cachePages: 100);
                        store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions() { WriteQueueCapacity = 2 }, GlobalMemoryManager.Instance);
                        store.HashHookForTests = hook;
                        model = saved.Copy();
                        continue;
                    }
                    var rows = new (long Key, string Text, int Weight)[1_500];
                    var used = new HashSet<(long, string)>();
                    for (int i = 0; i < rows.Length; i++)
                    {
                        (long, string) content;
                        do
                        {
                            content = (random.Next(15_000), texts[random.Next(texts.Length)]);
                        }
                        while (!used.Add(content));
                        rows[i] = (content.Item1, content.Item2, model.Live.ContainsKey(content) ? -1 : 1);
                    }
                    model.Check(rows, await Apply(store, rows), $"seed {seed} step {step}");
                    if (step % 3 == 2)
                    {
                        await Checkpoint(stream, store);
                        saved = model.Copy();
                    }
                }
                int expected = model.Live.Keys.Select(x => (x.Item1, forced[x.Item2])).Distinct().Count();
                Assert.Equal(expected, await Entries(store));
                Assert.True(store.VerifyColdLoads > 0);
                var field = typeof(RowContentStore).GetField("_tree", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(store)!;
                int pages = 0;
                int shared = 0;
                using (var iterator = tree.CreateIterator())
                {
                    await iterator.SeekFirst();
                    await foreach (var page in iterator)
                    {
                        pages++;
                        foreach (var entry in page)
                        {
                            if (entry.Value.referenceBatch.Columns[2].GetTypeAt(entry.Value.RowIndex, default) == ArrowTypeId.List)
                            {
                                shared++;
                            }
                        }
                    }
                }
                Assert.True(pages > 20, $"{pages} index pages");
                Assert.True(shared > 1_000, $"{shared} shared entries");
                var final = model.Live.Select(x => (x.Key.Item1, x.Key.Item2, (int)-x.Value.Weight)).ToArray();
                model.Check(final, await Apply(store, final), $"seed {seed} final");
                Assert.Equal(0, await Entries(store));
            }
            finally
            {
                store.Dispose();
                stream.Dispose();
            }
        }

        private static IDataValue Scalar(Random random)
        {
            switch (random.Next(7))
            {
                case 0: return NullValue.Instance;
                case 1: return new Int64Value(random.Next(3));
                case 2: return new StringValue(((char)('a' + random.Next(3))).ToString());
                case 3: return new DoubleValue(random.Next(3) == 0 ? -0.0 : random.Next(2));
                case 4: return new DecimalValue(random.Next(2) == 0 ? 1.0m : 1.00m);
                case 5: return new BoolValue(random.Next(2) == 0);
                default: return new TimestampTzValue(random.Next(2), 0);
            }
        }

        private static IDataValue Nested(Random random, bool mixedField)
        {
            switch (random.Next(4))
            {
                case 0:
                    return new StructValue(StructHeader.Create("a", "b"), mixedField ? Scalar(random) : new Int64Value(random.Next(2)), new Int64Value(random.Next(2)));
                case 1:
                    return new ListValue(mixedField ? Scalar(random) : new Int64Value(random.Next(2)), new Int64Value(random.Next(2)));
                case 2:
                    return new MapValue(new List<KeyValuePair<IDataValue, IDataValue>>() { new(new StringValue("k"), mixedField ? Scalar(random) : new Int64Value(random.Next(2))) });
                default:
                    return Scalar(random);
            }
        }

        // One side holds one type, the other a mix, so one of them is a union
        [Theory]
        [InlineData(1, false)]
        [InlineData(2, true)]
        [InlineData(3, false)]
        [InlineData(4, true)]
        [InlineData(5, true)]
        public void UnionColumnsCompareAsTheComparerDoes(int seed, bool mixedField)
        {
            var random = new Random(seed);
            var allocator = GlobalMemoryManager.Instance;
            var mixedValues = Enumerable.Range(0, 80).Select(x => Nested(random, mixedField)).ToList();
            foreach (var kind in Enumerable.Range(0, 4))
            {
                var plainValues = Enumerable.Range(0, 80).Select(x =>
                {
                    IDataValue value;
                    do
                    {
                        value = Nested(random, !mixedField);
                    }
                    while (Kind(value) != kind);
                    return value;
                }).ToList();
                using var mixed = Column.Create(allocator);
                using var plain = Column.Create(allocator);
                foreach (var value in mixedValues)
                {
                    mixed.Add(value);
                }
                foreach (var value in plainValues)
                {
                    plain.Add(value);
                }
                for (int i = 0; i < mixedValues.Count; i++)
                {
                    for (int j = 0; j < plainValues.Count; j++)
                    {
                        int expected = Math.Sign(DataValueComparer.Instance.Compare(mixedValues[i], plainValues[j]));
                        int actual = Math.Sign(mixed.CompareTo(plain, i, j));
                        Assert.True(expected == actual, $"mixed {i} {mixedValues[i]} and plain {j} {plainValues[j]}: comparer {expected}, columns {actual}");
                        int back = Math.Sign(plain.CompareTo(mixed, j, i));
                        Assert.True(-expected == back, $"plain {j} {plainValues[j]} and mixed {i} {mixedValues[i]}: comparer {-expected}, columns {back}");
                    }
                }
            }
        }

        private static int Kind(IDataValue value)
        {
            return value.Type switch
            {
                ArrowTypeId.Struct => 0,
                ArrowTypeId.List => 1,
                ArrowTypeId.Map => 2,
                _ => value.Type == ArrowTypeId.Int64 ? 3 : -1
            };
        }
    }
}
