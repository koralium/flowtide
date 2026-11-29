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
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait;
using System.Reflection;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class StandaloneStoreCollisionTests
    {
        private sealed record Entry(long Key, long Kept, string Text, long Number, int Weight = 1);

        private static RowStoreHostLayout ContentLayout()
        {
            return new RowStoreHostLayout(4, [0, 1], [0, 1], [2, 3])
            {
                DeferredPositions = [2, 3],
                StoredColumnOfPosition = [0, 1]
            };
        }

        private static Task<RowContentStore> OpenStore(RowHeapTests.Stream stream)
        {
            return RowContentStore.CreateAsync(stream.Client, "identities", "rows", ContentLayout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
        }

        private static ulong NaturalHash(string text, long number)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var textCol = Column.Create(allocator);
            using var numCol = Column.Create(allocator);
            textCol.Add(new StringValue(text));
            numCol.Add(new Int64Value(number));
            Span<ulong> hashes = stackalloc ulong[1];
            RowIdentityHash.HashRows([textCol, numCol], [0, 1], 0, hashes);
            return hashes[0];
        }

        private static async Task<List<ulong>> ApplyEntries(RowContentStore store, params Entry[] rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                batch.Columns[0].Add(new Int64Value(row.Key));
                batch.Columns[1].Add(new Int64Value(row.Kept));
                batch.Columns[2].Add(new StringValue(row.Text));
                batch.Columns[3].Add(new Int64Value(row.Number));
                weights.Add(row.Weight);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            var result = new List<ulong>(rows.Length);
            for (int i = 0; i < rows.Length; i++)
            {
                result.Add((ulong)references.GetValueAt(i, default).AsLong);
            }
            return result;
        }

        private static async Task SaveCheckpoint(RowHeapTests.Stream stream, RowContentStore store)
        {
            await store.BeginCheckpointAsync();
            await store.CheckpointAsync();
            await stream.Manager.CheckpointAsync();
        }

        private static ReadRelation PlainTable(string name, params SubstraitBaseType[] payloadTypes)
        {
            var names = new List<string>() { "k" };
            var types = new List<SubstraitBaseType>() { new Int64Type() };
            for (int i = 0; i < payloadTypes.Length; i++)
            {
                names.Add("c" + i);
                types.Add(payloadTypes[i]);
            }
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = [name] },
                BaseSchema = new NamedStruct() { Names = names, Struct = new Struct() { Types = types } }
            };
        }

        private static Relation JoinOnKeyZero(Relation left, string dim)
        {
            return new MergeJoinRelation()
            {
                Left = left,
                Right = PlainTable(dim),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(left.OutputLength)]
            };
        }

        [Fact]
        public async Task ARowAddedWhileAnotherOfItsHashLeavesStaysReachable()
        {
            using var stream = await Open();
            using var store = await OpenStore(stream);
            ulong hU = NaturalHash("u", 100);
            ulong hD = NaturalHash("d", 400);
            store.HashHookForTests = h => (h == hU || h == hD) ? 6UL : 7UL;

            await ApplyEntries(
                store,
                new Entry(1, 10, "u", 100, 1),
                new Entry(1, 10, "v", 200, 1),
                new Entry(1, 10, "c", 300, 1));
            await ApplyEntries(store, new Entry(1, 10, "v", 200, -1));

            var mixed = await ApplyEntries(
                store,
                new Entry(1, 10, "c", 300, -1),
                new Entry(1, 10, "d", 400, 1));
            ulong refD1 = mixed[1];

            var duplicate = await ApplyEntries(store, new Entry(1, 10, "d", 400, 1));
            Assert.Equal(refD1, duplicate[0]);

            var retracted = await ApplyEntries(store, new Entry(1, 10, "d", 400, -2));
            Assert.Equal(refD1, retracted[0]);

            await SaveCheckpoint(stream, store);
            await SaveCheckpoint(stream, store);
            Assert.False(store.Store.Heap.IsLive(refD1));
        }

        [Fact]
        public async Task ARowAddedLaterInTheBatchKeepsTheRowsOfItsHashReachable()
        {
            using var stream = await Open();
            using var store = await OpenStore(stream);
            ulong hU = NaturalHash("u", 100);
            ulong hD = NaturalHash("d", 400);
            store.HashHookForTests = h => (h == hU || h == hD) ? 6UL : 7UL;

            await ApplyEntries(
                store,
                new Entry(1, 10, "u", 100, 1),
                new Entry(1, 10, "v", 200, 1),
                new Entry(1, 10, "c", 300, 1));

            var mixed = await ApplyEntries(
                store,
                new Entry(1, 10, "c", 300, -1),
                new Entry(1, 10, "d", 400, 1));
            ulong refD1 = mixed[1];

            await ApplyEntries(store, new Entry(1, 10, "v", 200, -1));
            var retracted = await ApplyEntries(store, new Entry(1, 10, "d", 400, -1));

            Assert.Equal(refD1, retracted[0]);
        }

        [Fact]
        public async Task CollidingRowsOfNeighbouringHashesDoNotGrowTheIndexWithChurn()
        {
            using var stream = await Open();
            using var store = await OpenStore(stream);
            ulong hX = NaturalHash("x", 100);
            ulong hY = NaturalHash("y", 200);
            var zHashes = new Dictionary<ulong, ulong>();
            for (int cycle = 0; cycle < 50; cycle++)
            {
                zHashes[NaturalHash("z" + cycle, 300 + cycle)] = 8UL + (ulong)cycle;
            }
            store.HashHookForTests = h => (h == hX || h == hY) ? 7UL : zHashes[h];

            for (int cycle = 0; cycle < 50; cycle++)
            {
                string z = "z" + cycle;
                long n = 300 + cycle;
                await ApplyEntries(
                    store,
                    new Entry(1, 10, "x", 100, 1),
                    new Entry(1, 10, "y", 200, 1));
                await ApplyEntries(store, new Entry(1, 10, z, n, 1));
                await ApplyEntries(
                    store,
                    new Entry(1, 10, "x", 100, -1),
                    new Entry(1, 10, "y", 200, -1));
                await ApplyEntries(store, new Entry(1, 10, z, n, -1));
            }

            long before = store.Collisions;
            await ApplyEntries(store, new Entry(1, 10, "x", 100, 1));
            long probeCollisions = store.Collisions - before;

            Assert.True(probeCollisions <= 2, $"Expected at most 2 probe collisions after 50 empty churn cycles, got {probeCollisions}.");
        }

        [Fact]
        public void MidPlanCostChargesEveryDistinctReaderFetch()
        {
            var expressions = new List<Expression>();
            for (int i = 1; i <= 8; i++)
            {
                expressions.Add(new ScalarFunction()
                {
                    ExtensionUrn = FunctionsString.Urn,
                    ExtensionName = FunctionsString.Concat,
                    Arguments = [Field(i), new StringLiteral() { Value = "!" }]
                });
            }
            var types = Enumerable.Repeat<SubstraitBaseType>(new AnyType(), 8).ToArray();
            var project = new ProjectRelation()
            {
                Input = PlainTable("plain", types),
                Expressions = expressions,
                Emit = [0, 9, 10, 11, 12, 13, 14, 15, 16]
            };
            Relation stage = JoinOnKeyZero(project, "plain_d1");
            stage = new FilterRelation() { Input = stage, Condition = Compare(FunctionsComparison.GreaterThan, Field(1), new StringLiteral() { Value = "a" }) };
            stage = JoinOnKeyZero(stage, "plain_d2");
            stage = new FilterRelation() { Input = stage, Condition = Compare(FunctionsComparison.GreaterThan, Field(2), new StringLiteral() { Value = "a" }) };
            stage = JoinOnKeyZero(stage, "plain_d3");
            stage = new FilterRelation() { Input = stage, Condition = Compare(FunctionsComparison.GreaterThan, Field(3), new StringLiteral() { Value = "a" }) };
            var plan = Write(stage, 12);
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            var report = LateMaterializationPass.Analyze(plan, null, functions, 1, everyPlace: true);
            var place = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, project));
            var own = report.OwnStores();
            foreach (var other in own.Keys.Where(x => !ReferenceEquals(x, project)).ToList())
            {
                own.Remove(other);
            }
            LateMaterializationPass.Run(plan, null, functions, 1, null, own);
            RowStoreHostCollector.Count(plan.Relations, out int stores, out int readers);

            Assert.Equal(1, stores);
            Assert.True(readers >= 1);
            long minExpectedCost = place.Positions.Count * 16 + (8 + 8 + 8 + 8 + 8) + readers * 16;
            Assert.True(place.Cost >= minExpectedCost, $"Expected cost >= {minExpectedCost} for {readers} fetch readers, got {place.Cost}.");
        }

        [Fact]
        public async Task SameHashMultiRoundBatchKeepsInsertedRowReachable()
        {
            using var stream = await Open();
            using var store = await OpenStore(stream);
            store.HashHookForTests = _ => 7UL;

            await ApplyEntries(store, new Entry(1, 10, "a", 100, 1), new Entry(1, 10, "b", 200, 1));
            await ApplyEntries(store, new Entry(1, 10, "a", 100, -1));

            var mixed = await ApplyEntries(store, new Entry(1, 10, "b", 200, -1), new Entry(1, 10, "c", 300, 1));
            ulong refC1 = mixed[1];

            var duplicate = await ApplyEntries(store, new Entry(1, 10, "c", 300, 1));
            Assert.Equal(refC1, duplicate[0]);
        }

        [Fact]
        public async Task DeletingCollidingRowsLeavesNoLeafRented()
        {
            using var stream = await Open();
            using var store = await OpenStore(stream);
            store.HashHookForTests = _ => 7UL;

            for (int cycle = 0; cycle < 5; cycle++)
            {
                await ApplyEntries(store, new Entry(1, 10, "a", 100, 1), new Entry(1, 10, "b", 200, 1));
                await ApplyEntries(store, new Entry(1, 10, "a", 100, -1), new Entry(1, 10, "b", 200, -1));
            }

            var treeField = typeof(RowContentStore).GetField("_tree", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var tree = treeField.GetValue(store)!;
            var clientField = tree.GetType().GetField("m_stateClient", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var stateClient = (IStateClient<IBPlusTreeNode, BPlusTreeMetadata>)clientField.GetValue(tree)!;
            var rootNode = (await stateClient.GetValue(stateClient.Metadata!.Root))!;
            var baseNode = (BaseNode<ColumnRowReference, NormalizeKeyStorage>)rootNode;
            try
            {
                Assert.Equal(2, baseNode.RentCount);
            }
            finally
            {
                baseNode.Return();
            }
        }

        [Fact]
        public async Task CollidingRowsThatCancelInOneBatchLeaveNoEntry()
        {
            using var stream = await Open();
            using var store = await OpenStore(stream);
            store.HashHookForTests = _ => 7UL;

            await ApplyEntries(
                store,
                new Entry(1, 10, "a", 100, 1),
                new Entry(1, 10, "a", 100, -1),
                new Entry(1, 10, "b", 200, 1),
                new Entry(1, 10, "b", 200, -1));

            var treeField = typeof(RowContentStore).GetField("_tree", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)treeField.GetValue(store)!;
            int entries = 0;
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var _ in page)
                {
                    entries++;
                }
            }

            Assert.Equal(0, entries);
        }

        [Fact]
        public void MidPlanCandidateDoesNotCreditSavingFromUnstoredSideFetchJoinKeys()
        {
            var source = PlainTable("plain", new StringType(), new StringType(), new Int64Type());
            var project = new ProjectRelation()
            {
                Input = source,
                Expressions =
                [
                    new ScalarFunction() { ExtensionUrn = FunctionsString.Urn, ExtensionName = FunctionsString.Concat, Arguments = [Field(1), new StringLiteral() { Value = "!" }] },
                    new ScalarFunction() { ExtensionUrn = FunctionsString.Urn, ExtensionName = FunctionsString.Concat, Arguments = [Field(2), new StringLiteral() { Value = "!" }] },
                    new ScalarFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Add, Arguments = [Field(3), new NumericLiteral() { Value = 1 }] }
                ],
                Emit = [0, 4, 5, 6]
            };
            Relation first = new MergeJoinRelation()
            {
                Left = project,
                Right = PlainTable("plain_j1", new StringType(), new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(1), Field(2)],
                RightKeys = [Field(5), Field(6)]
            };
            Relation chain = first;
            for (int d = 1; d <= 10; d++)
            {
                chain = JoinOnKeyZero(chain, "plain_d" + d);
            }
            var plan = Write(chain, 17);
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            var report = LateMaterializationPass.Analyze(plan, null, functions, 1);
            var place = report.MidPlan.SingleOrDefault(x => ReferenceEquals(x.Relation, project));
            if (place != null)
            {
                Assert.False(place.Admitted, $"Storing only [{string.Join(",", place.Positions)}] (one 8-byte int) was admitted with Saving={place.Saving}, Cost={place.Cost}, Columns={place.Columns}.");
                Assert.Equal(place.Positions.Count, place.Columns);
            }
        }
    }
}
