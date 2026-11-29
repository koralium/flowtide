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
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Reflection;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class StandaloneStoreSharedHashTests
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

        private static async Task<int> CountTreeEntries(RowContentStore store)
        {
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
            return entries;
        }

        [Fact]
        public async Task CollidingRowsAroundANeighbouringHashLeaveNoEntryWhenAllAreRetracted()
        {
            using var stream = await Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", ContentLayout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            var hashes = new Dictionary<ulong, ulong>();
            for (int cycle = 0; cycle < 50; cycle++)
            {
                hashes[NaturalHash("a" + cycle, 100 + cycle)] = 7UL + (ulong)cycle;
                hashes[NaturalHash("b" + cycle, 200 + cycle)] = 7UL + (ulong)cycle;
                hashes[NaturalHash("c" + cycle, 300 + cycle)] = 8UL + (ulong)cycle;
            }
            store.HashHookForTests = h => hashes[h];

            for (int cycle = 0; cycle < 50; cycle++)
            {
                await ApplyEntries(store, new Entry(1, 10, "c" + cycle, 300 + cycle, 1));
                await ApplyEntries(
                    store,
                    new Entry(1, 10, "a" + cycle, 100 + cycle, 1),
                    new Entry(1, 10, "b" + cycle, 200 + cycle, 1));
                await ApplyEntries(store, new Entry(1, 10, "a" + cycle, 100 + cycle, -1));
                await ApplyEntries(store, new Entry(1, 10, "b" + cycle, 200 + cycle, -1));
                await ApplyEntries(store, new Entry(1, 10, "c" + cycle, 300 + cycle, -1));
            }

            int entries = await CountTreeEntries(store);
            long before = store.Collisions;
            await ApplyEntries(store, new Entry(1, 10, "a0", 100, 1));
            long probeCollisions = store.Collisions - before;

            Assert.True(entries == 0 && probeCollisions == 0, $"Expected 0 leaked tree entries and 0 probe collisions after 50 empty churn cycles, got entries={entries}, probeCollisions={probeCollisions}.");
        }

        [Fact]
        public async Task ComparerEqualKeptTimestampsAndForcedHashCollisionTellDistinctOutputsApart()
        {
            using var stream = await Open();
            var layout = new RowStoreHostLayout(2, [0], [0], [1])
            {
                DeferredPositions = [1],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance, keyed: false);
            store.HashHookForTests = _ => 7UL;

            var utc = new DateTimeOffset(2026, 1, 1, 23, 0, 0, TimeSpan.Zero);
            var plusTwo = utc.ToOffset(TimeSpan.FromHours(2));
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            batch.Columns[0].Add(new TimestampTzValue(utc));
            batch.Columns[1].Add(new Int64Value(utc.Day));
            weights.Add(1);
            batch.Columns[0].Add(new TimestampTzValue(plusTwo));
            batch.Columns[1].Add(new Int64Value(plusTwo.Day));
            weights.Add(1);
            using var references = Column.Create(allocator);

            await store.ApplyAsync(batch, weights, references);
            ulong firstRef = (ulong)references.GetValueAt(0, default).AsLong;
            ulong secondRef = (ulong)references.GetValueAt(1, default).AsLong;

            Assert.NotEqual(firstRef, secondRef);
        }

        [Fact]
        public void ValidatorRejectsOutOfRangeProjectEmitUnderKeyedStoreWithInvalidOperationException()
        {
            var read = new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = ["t"] },
                BaseSchema = new NamedStruct()
                {
                    Names = ["k", "v"],
                    Struct = new Struct() { Types = [new Int64Type(), new StringType()] }
                }
            };
            var project = new ProjectRelation()
            {
                Input = read,
                Expressions =
                [
                    new ScalarFunction()
                    {
                        ExtensionUrn = FunctionsString.Urn,
                        ExtensionName = FunctionsString.Concat,
                        Arguments = [Field(1), new StringLiteral() { Value = "!" }]
                    }
                ],
                Emit = [-1, 1, 99]
            };
            var store = new StoreDataColumnsRelation()
            {
                Input = project,
                RowStore = new RowStoreDefinition() { Name = "s", StoredColumns = [2] },
                Keyed = true
            };
            var plan = Write(new FetchRequiredColumnsRelation()
            {
                Input = store,
                Fetches = [new RowStoreFetch() { ReferenceColumn = 2, StoreName = "s", Columns = [0] }],
                Emit = [0, 1, 3]
            }, 3);
            var functions = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functions);

            Assert.Throws<InvalidOperationException>(() => RowReferencePlanValidator.Validate(plan.Relations, functions, 1));
        }
    }
}
