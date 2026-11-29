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
using FlowtideDotNet.Storage.Tree;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class ContentStoreSharedHashTests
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

        // Texts get the hashes the test gives them
        private static Func<ulong, ulong> Hook(Dictionary<string, ulong> forced)
        {
            var map = forced.ToDictionary(x => RealHash(x.Key), x => x.Value);
            return h => map.TryGetValue(h, out var to) ? to : h;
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

        // A at 7, D at its own hash 8, B behind both at 9; B, A, then D leave
        [Fact]
        public async Task RowsOfNeighbouringHashesLeaveNoEntryOnceAllLeave()
        {
            using var stream = await Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = Hook(new Dictionary<string, ulong>() { ["A"] = 7, ["B"] = 7, ["D"] = 8 });

            for (int key = 0; key < 5; key++)
            {
                await Apply(store, key, ("A", 1));
                await Apply(store, key, ("D", 1));
                await Apply(store, key, ("B", 1));
                await Apply(store, key, ("B", -1));
                await Apply(store, key, ("A", -1));
                await Apply(store, key, ("D", -1));
                await Checkpoint(stream, store);
            }

            Assert.Equal(0, await Entries(store));
        }

        private static readonly string[] Texts = ["a", "b", "c", "d", "e", "f"];

        private static readonly int[] Weights = [1, 1, 1, -1, -1, 2, -2];

        public static IEnumerable<object[]> Seeds()
        {
            foreach (var modulus in new[] { 1, 2, 3, 4 })
            {
                for (int seed = 0; seed < 60; seed++)
                {
                    yield return [modulus, seed];
                }
            }
        }

        // Random batches over two keys and near hashes, all rows leave at the end
        [Theory]
        [MemberData(nameof(Seeds))]
        public async Task RandomCollidingRowsKeepOneReferenceAndLeaveNoEntries(int modulus, int seed)
        {
            var random = new Random(seed);
            using var stream = await Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = h => 7 + h % (ulong)modulus;
            var live = new Dictionary<(long, string), (long Weight, ulong Reference)>();
            var log = new List<string>();
            for (int step = 0; step < 80; step++)
            {
                if (random.Next(10) == 0)
                {
                    await Checkpoint(stream, store);
                    log.Add("cp");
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

            Assert.True(await Entries(store) == 0, $"modulus {modulus} seed {seed}: {await Entries(store)} entries left: {string.Join(" ", log)}");
        }

        private static ReadRelation WideTable(string name, int payload)
        {
            var names = new List<string>() { "k" };
            var types = new List<SubstraitBaseType>() { new Int64Type() };
            for (int i = 0; i < payload; i++)
            {
                names.Add("c" + i);
                types.Add(new AnyType());
            }
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = [name] },
                BaseSchema = new NamedStruct() { Names = names, Struct = new Struct() { Types = types } }
            };
        }

        private static Relation InnerJoinOnZero(Relation left, string dim)
        {
            return new MergeJoinRelation()
            {
                Left = left,
                Right = WideTable(dim, 0),
                Type = JoinType.Inner,
                LeftKeys = [new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = 0 } }],
                RightKeys = [new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = left.OutputLength } }]
            };
        }

        // Relation 0 is read through a reference with an emit
        [Fact]
        public void ARelationReadWithAnEmitIsPlacedWhereTheAnalysisOffersIt()
        {
            var shared = WideTable("plain_fact", 8);
            var sink = Differential.DifferentialCarrierTests.Write(
                InnerJoinOnZero(
                    InnerJoinOnZero(
                        new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 9, Emit = [0, 1, 2, 3, 4, 5, 6, 7, 8] },
                        "plain_d1"),
                    "plain_d2"),
                11).Relations[0];
            var plan = new Plan() { Relations = [shared, sink] };
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            var own = LateMaterializationPass.Analyze(plan, null, functions, 1, everyPlace: true).OwnStores();
            LateMaterializationPass.Run(plan, null, functions, 1, own: own);

            bool offered = own.Keys.Any(x => ReferenceEquals(x, shared));
            Assert.True(!offered || RowStoreHostCollector.Collect(plan.Relations).Count > 0, "the analysis offers relation 0, the rewrite places no store");
        }

        private static void Check(Dictionary<(long, string), (long Weight, ulong Reference)> live, long key, (string Text, int Weight)[] rows, List<ulong> references, string context)
        {
            var batch = new Dictionary<string, (long Sum, ulong Reference)>();
            for (int i = 0; i < rows.Length; i++)
            {
                if (batch.TryGetValue(rows[i].Text, out var seen))
                {
                    Assert.True(seen.Reference == references[i], $"{context}: equal rows, two references");
                    batch[rows[i].Text] = (seen.Sum + rows[i].Weight, seen.Reference);
                }
                else
                {
                    batch[rows[i].Text] = (rows[i].Weight, references[i]);
                }
            }
            foreach (var (text, (sum, reference)) in batch)
            {
                if (live.TryGetValue((key, text), out var before))
                {
                    Assert.True(before.Reference == reference, $"{context}: live ({key},{text}) had {before.Reference}, got {reference}");
                }
                else
                {
                    Assert.True(live.All(x => x.Value.Reference != reference), $"{context}: ({key},{text}) got a live reference of another row");
                }
                long weight = (live.TryGetValue((key, text), out var old) ? old.Weight : 0) + sum;
                if (weight == 0)
                {
                    live.Remove((key, text));
                }
                else
                {
                    live[(key, text)] = (weight, reference);
                }
            }
        }
    }
}
