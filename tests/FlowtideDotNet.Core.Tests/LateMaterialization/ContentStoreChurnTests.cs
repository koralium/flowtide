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
using FlowtideDotNet.Core.ColumnStore.Hash;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Tree;
using System.Diagnostics;
using Xunit.Abstractions;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class ContentStoreChurnTests
    {
        private readonly ITestOutputHelper _output;

        public ContentStoreChurnTests(ITestOutputHelper output)
        {
            _output = output;
        }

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

        private static Func<ulong, ulong> Hook(Dictionary<string, ulong> forced)
        {
            var map = forced.ToDictionary(x => RealHash(x.Key), x => x.Value);
            return h => map.TryGetValue(h, out var to) ? to : h;
        }

        private static Task<RowContentStore> Store(RowHeapTests.Stream stream)
        {
            return RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
        }

        private static async Task<List<ulong>> Apply(RowContentStore store, long key, params (string Text, int Weight)[] rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                batch.Columns[0].Add(new Int64Value(key));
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

        [Fact]
        public async Task CollidingRowsLeaveNoEntryAfterARestart()
        {
            var provider = new MemoryFileProvider();
            var hook = Hook(new Dictionary<string, ulong>() { ["A"] = 7, ["B"] = 7, ["D"] = 8 });
            using (var stream = await Open(provider))
            {
                using var store = await Store(stream);
                store.HashHookForTests = hook;
                await Apply(store, 99, ("A", 1));
                await Checkpoint(stream, store);
                await Apply(store, 99, ("A", -1));
                for (int key = 0; key < 5; key++)
                {
                    await Apply(store, key, ("A", 1));
                    await Apply(store, key, ("D", 1));
                    await Apply(store, key, ("B", 1));
                    await Apply(store, key, ("B", -1));
                    await Apply(store, key, ("A", -1));
                }
                await Checkpoint(stream, store);
            }
            using (var stream = await Open(provider))
            {
                using var store = await Store(stream);
                store.HashHookForTests = hook;
                for (int key = 0; key < 5; key++)
                {
                    await Apply(store, key, ("D", -1));
                }
                await Checkpoint(stream, store);

                Assert.Equal(0, await Entries(store));
            }
        }

        // L stays at its own hash 100; pair j collides at 100 - j and ends behind L
        [Fact]
        public async Task EmptyPlacesBeforeARowThatStaysDoNotGrowWithChurn()
        {
            using var stream = await Open();
            using var store = await Store(stream);
            var forced = new Dictionary<string, ulong>() { ["L"] = 100 };
            for (int j = 1; j <= 6; j++)
            {
                forced["A" + j] = (ulong)(100 - j);
                forced["B" + j] = (ulong)(100 - j);
            }
            store.HashHookForTests = Hook(forced);
            await Apply(store, 0, ("L", 1));
            var counts = new List<int>();
            for (int j = 1; j <= 6; j++)
            {
                await Apply(store, 0, ("A" + j, 1));
                await Apply(store, 0, ("B" + j, 1));
                await Apply(store, 0, ("B" + j, -1));
                await Apply(store, 0, ("A" + j, -1));
                await Checkpoint(stream, store);
                counts.Add(await Entries(store));
            }

            Assert.True(counts[^1] == 1, $"one live row, entries after each cycle: {string.Join(", ", counts)}");
        }

        // Two contents under one hash, each leaves and comes back in turn
        [Fact]
        public async Task TwoCollidingRowsThatComeBackInTurnKeepTheIndexBounded()
        {
            using var stream = await Open();
            using var store = await Store(stream);
            store.HashHookForTests = Hook(new Dictionary<string, ulong>() { ["A"] = 7, ["B"] = 7 });
            await Apply(store, 0, ("A", 1));
            await Apply(store, 0, ("B", 1));
            var counts = new List<int>();
            for (int cycle = 0; cycle < 10; cycle++)
            {
                await Apply(store, 0, ("A", -1));
                await Apply(store, 0, ("A", 1));
                await Apply(store, 0, ("B", -1));
                await Apply(store, 0, ("B", 1));
                await Checkpoint(stream, store);
                counts.Add(await Entries(store));
            }

            Assert.True(counts[^1] <= 4, $"two live rows, entries after each cycle: {string.Join(", ", counts)}");
        }

        private static readonly string[] Texts = ["a", "b", "c", "d", "e", "f"];

        private static readonly int[] Weights = [1, 1, 1, -1, -1, 2, -2];

        public static IEnumerable<object[]> Seeds()
        {
            foreach (var modulus in new[] { 1, 2, 3, 4 })
            {
                for (int seed = 0; seed < 40; seed++)
                {
                    yield return [modulus, seed];
                }
            }
        }

        [Theory]
        [MemberData(nameof(Seeds))]
        public async Task RandomCollidingRowsWithRestartsKeepOneReferenceAndLeaveNoEntries(int modulus, int seed)
        {
            var random = new Random(seed * 7919 + modulus);
            var provider = new MemoryFileProvider();
            var stream = await Open(provider);
            var store = await Store(stream);
            Func<ulong, ulong> hook = h => 7 + h % (ulong)modulus;
            store.HashHookForTests = hook;
            var live = new Dictionary<(long, string), (long Weight, ulong Reference)>();
            var saved = new Dictionary<(long, string), (long Weight, ulong Reference)>();
            var log = new List<string>();
            try
            {
                for (int step = 0; step < 100; step++)
                {
                    int pick = random.Next(12);
                    if (pick == 0)
                    {
                        await Checkpoint(stream, store);
                        saved = new Dictionary<(long, string), (long Weight, ulong Reference)>(live);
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
                        live = new Dictionary<(long, string), (long Weight, ulong Reference)>(saved);
                        log.Add("restart");
                        continue;
                    }
                    long key = random.Next(2);
                    int count = random.Next(1, 7);
                    var rows = new (string Text, int Weight)[count];
                    for (int i = 0; i < count; i++)
                    {
                        rows[i] = (Texts[random.Next(Texts.Length)], Weights[random.Next(Weights.Length)]);
                    }
                    log.Add($"k{key}[{string.Join(",", rows.Select(x => x.Text + x.Weight))}]");
                    var references = await Apply(store, key, rows);
                    Check(live, key, rows, references, $"modulus {modulus} seed {seed} step {step}: {string.Join(" ", log)}");
                }
                foreach (var group in live.GroupBy(x => x.Key.Item1).ToList())
                {
                    var rows = group.Select(x => (x.Key.Item2, (int)-x.Value.Weight)).ToArray();
                    var references = await Apply(store, group.Key, rows);
                    Check(live, group.Key, rows, references, $"modulus {modulus} seed {seed} final: {string.Join(" ", log)}");
                }
                await Checkpoint(stream, store);
                int left = await Entries(store);
                Assert.True(left == 0, $"modulus {modulus} seed {seed}: {left} entries left: {string.Join(" ", log)}");
            }
            finally
            {
                store.Dispose();
                stream.Dispose();
            }
        }

        private static void Check(Dictionary<(long, string), (long Weight, ulong Reference)> live, long key, (string Text, int Weight)[] rows, List<ulong> references, string context)
        {
            var net = new Dictionary<string, long>();
            var batchReference = new Dictionary<string, ulong>();
            for (int i = 0; i < rows.Length; i++)
            {
                var text = rows[i].Text;
                net[text] = net.GetValueOrDefault(text) + rows[i].Weight;
                if (batchReference.TryGetValue(text, out var seen))
                {
                    Assert.True(seen == references[i], $"one content got two references in a batch, {context}");
                }
                batchReference[text] = references[i];
                if (live.TryGetValue((key, text), out var known))
                {
                    Assert.True(known.Reference == references[i], $"a live content got a new reference, {context}");
                }
            }
            foreach (var other in live.Where(x => x.Key.Item1 == key))
            {
                foreach (var pair in batchReference)
                {
                    if (pair.Key != other.Key.Item2)
                    {
                        Assert.True(pair.Value != other.Value.Reference, $"two contents share a reference, {context}");
                    }
                }
            }
            foreach (var pair in net)
            {
                var keyed = (key, pair.Key);
                long weight = live.TryGetValue(keyed, out var known) ? known.Weight : 0;
                weight += pair.Value;
                if (weight == 0)
                {
                    live.Remove(keyed);
                }
                else
                {
                    live[keyed] = (weight, batchReference[pair.Key]);
                }
            }
        }


        private static async Task ApplyMany(RowContentStore store, int[] keys, int weight)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var key in keys)
            {
                batch.Columns[0].Add(new Int64Value(key));
                batch.Columns[1].Add(new StringValue("text" + key));
                batch.Columns[2].Add(new Int64Value(100));
                weights.Add(weight);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
        }
    }
}

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class MapOrderCompareTests
    {
        private static IDataValue Scalar(Random random)
        {
            switch (random.Next(6))
            {
                case 0: return NullValue.Instance;
                case 1: return new Int64Value(random.Next(3));
                case 2: return new StringValue(((char)('a' + random.Next(3))).ToString());
                case 3: return new DoubleValue(random.Next(3) - 1 == 0 ? -0.0 : random.Next(2));
                case 4: return new DecimalValue(random.Next(2) == 0 ? 1.0m : 1.00m);
                default: return new ListValue(new Int64Value(random.Next(2)), new StringValue("x"));
            }
        }

        private static IDataValue Map(Random random, bool mixedKeys)
        {
            if (random.Next(8) == 0)
            {
                return NullValue.Instance;
            }
            int count = random.Next(3);
            var pairs = new List<KeyValuePair<IDataValue, IDataValue>>();
            var used = new HashSet<string>();
            for (int i = 0; i < count; i++)
            {
                IDataValue key = mixedKeys && random.Next(2) == 0 ? new Int64Value(random.Next(3)) : new StringValue("k" + random.Next(3));
                if (used.Add(key.ToString()!))
                {
                    pairs.Add(new KeyValuePair<IDataValue, IDataValue>(key, Scalar(random)));
                }
            }
            return new MapValue(pairs);
        }

        [Theory]
        [InlineData(1, false)]
        [InlineData(2, true)]
        [InlineData(3, false)]
        [InlineData(4, true)]
        public void MapColumnsCompareAsTheComparerDoes(int seed, bool mixedKeys)
        {
            var random = new Random(seed);
            using var left = Column.Create(GlobalMemoryManager.Instance);
            using var right = Column.Create(GlobalMemoryManager.Instance);
            var values = new List<IDataValue>();
            for (int i = 0; i < 60; i++)
            {
                var value = Map(random, mixedKeys);
                values.Add(value);
                left.Add(value);
                right.Add(value);
            }
            for (int i = 0; i < values.Count; i++)
            {
                for (int j = 0; j < values.Count; j++)
                {
                    int expected = Math.Sign(FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.Instance.Compare(values[i], values[j]));
                    int actual = Math.Sign(left.CompareTo(right, i, j));
                    Assert.True(expected == actual, $"rows {i} {values[i]} and {j} {values[j]}: comparer {expected}, columns {actual}");
                }
            }
        }
    }
}
