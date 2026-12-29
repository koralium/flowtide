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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;
using FlowtideDotNet.Substrait.Type;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class ContentStoreSameBatchTests
    {
        private static RowStoreHostLayout Layout()
        {
            return new RowStoreHostLayout(3, [0], [0], [1, 2])
            {
                DeferredPositions = [1, 2],
                StoredColumnOfPosition = [0, 1]
            };
        }

        private static Task<List<ulong>> Apply(RowContentStore store, params (string Text, int Weight)[] rows)
        {
            return ApplyKeyed(store, 1, rows);
        }

        private static async Task<List<ulong>> ApplyKeyed(RowContentStore store, long key, params (string Text, int Weight)[] rows)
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

        // The chain cleanup runs after a later round took the freed place
        [Fact]
        public async Task ALiveRowKeepsItsReferenceAfterItTakesAPlaceFreedInTheSameBatch()
        {
            using var stream = await Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = _ => 7;

            await Apply(store, ("a", 1), ("r", 1));
            var second = await Apply(store, ("r", -1), ("n", 1));
            await Apply(store, ("a", -1));
            var third = await Apply(store, ("n", 1));

            Assert.Equal(second[1], third[0]);
        }

        // An emptied place before the retaken place is deleted
        [Fact]
        public async Task ALiveRowKeepsItsReferenceWhenAnEmptiedPlaceBeforeItIsCleared()
        {
            using var stream = await Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = _ => 7;

            await Apply(store, ("a", 1), ("r", 1));
            await Apply(store, ("a", -1));
            var second = await Apply(store, ("r", -1), ("n", 1));
            var third = await Apply(store, ("n", 1));

            Assert.Equal(second[1], third[0]);
        }

        // The removal misses the live row and its heap row stays
        [Fact]
        public async Task ARemovalOfALiveRowFindsItAfterAnotherRowOfItsHashLeft()
        {
            using var stream = await Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = _ => 7;

            await Apply(store, ("a", 1), ("r", 1));
            await Apply(store, ("a", -1));
            var second = await Apply(store, ("r", -1), ("n", 1));
            var removed = await Apply(store, ("n", -1));
            await store.BeginCheckpointAsync();
            await store.CheckpointAsync();
            await stream.Manager.CheckpointAsync();
            await store.BeginCheckpointAsync();
            await store.CheckpointAsync();
            await stream.Manager.CheckpointAsync();

            Assert.Equal(second[1], removed[0]);
            Assert.False(store.Store.Heap.IsLive(second[1]), "the removed row's heap row is never freed");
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

        private static Plan ReferencedRootPlan()
        {
            var sharedRoot = new RootRelation()
            {
                Input = WideTable("plain_fact", 8),
                Names = ["k", "c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"]
            };
            var sink = Write(
                InnerJoinOnZero(
                    InnerJoinOnZero(
                        new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 9 },
                        "plain_d1"),
                    "plain_d2"),
                11).Relations[0];
            return new Plan() { Relations = [sharedRoot, sink] };
        }

        // Analyze admits the referenced root, Run must place it
        [Fact]
        public void AStoreOfItsOwnIsPlacedUnderAReferencedRoot()
        {
            var plan = ReferencedRootPlan();
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            var own = LateMaterializationPass.Analyze(plan, null, functions, 1, everyPlace: true).OwnStores();
            LateMaterializationPass.Run(plan, null, functions, 1, own: own);

            var root = Assert.IsType<RootRelation>(plan.Relations[0]);
            Assert.True(!own.Keys.Any(x => x is RootRelation) || root.Input is StoreDataColumnsRelation, "the analysis admits the root as a place, the rewrite places nothing there");
        }

        // A net-zero chain in one batch leaves its place per key
        [Fact]
        public async Task NetZeroCollidedBatchesLeaveNoIndexEntries()
        {
            using var stream = await Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = _ => 7;
            var field = typeof(RowContentStore).GetField("_tree", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var tree = (FlowtideDotNet.Storage.Tree.IBPlusTree<ColumnRowReference, ColumnRowReference, FlowtideDotNet.Core.Operators.Normalization.NormalizeKeyStorage, FlowtideDotNet.Core.Operators.Normalization.NormalizeValueStorage>)field.GetValue(store)!;

            for (int key = 0; key < 5; key++)
            {
                await ApplyKeyed(store, key, ("a", 1), ("a", -1), ("b", 1), ("b", -1));
                await store.BeginCheckpointAsync();
                await store.CheckpointAsync();
                await stream.Manager.CheckpointAsync();
            }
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

            Assert.Equal(0, count);
        }

        // The model over more seeds
        public static IEnumerable<object[]> ManySeeds()
        {
            foreach (var modulus in new[] { 1, 2, 3 })
            {
                for (int seed = 1000; seed < 1100; seed++)
                {
                    yield return [modulus, seed];
                }
            }
        }

        [Theory]
        [MemberData(nameof(ManySeeds))]
        public Task TheModelHoldsForMoreSeeds(int hashModulus, int seed)
        {
            return new RowContentStoreModelTests().RandomBatchesKeepOneLiveReferencePerContent(hashModulus, seed);
        }

        [Theory]
        [MemberData(nameof(ManySeeds))]
        public Task TheBarrierModelHoldsForMoreSeeds(int hashModulus, int seed)
        {
            return new RowContentStoreModelTests().BatchesAcrossBarriersAndCrashesKeepOneLiveReferencePerContent(hashModulus, seed);
        }
    }
}
