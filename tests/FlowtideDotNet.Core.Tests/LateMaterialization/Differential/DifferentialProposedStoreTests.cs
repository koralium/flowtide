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

using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    public class DifferentialProposedStoreTests
    {
        // A marked fact joined to a view of four lookups
        private static Plan FactThenFourLookups()
        {
            var fact = Read("fact", false);
            fact.Hint.Optimizations.Properties[LateMaterializationHints.FastGrowing] = "true";
            Relation view = Read("l0", false);
            foreach (var table in new[] { "l1", "l2", "l3" })
            {
                view = new MergeJoinRelation() { Left = view, Right = Read(table, false), Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(view.OutputLength)] };
            }
            var joined = new MergeJoinRelation() { Left = fact, Right = view, Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(fact.OutputLength)] };
            return Write(joined, joined.OutputLength);
        }

        private static DifferentialTable[] Tables()
        {
            var tables = new List<DifferentialTable>()
            {
                Table("fact", Enumerable.Range(1, 30).Select(x => Row(x, x % 4, "f" + x, x % 5 == 0 ? null : "g" + x)).ToArray())
            };
            foreach (var table in new[] { "l0", "l1", "l2", "l3" })
            {
                tables.Add(Table(table, Enumerable.Range(0, 3).Select(x => Row(x, x, table + "t" + x, x == 1 ? null : table + "n" + x)).ToArray()));
            }
            return tables.ToArray();
        }

        [Fact]
        public async Task AStoreAutoPlacesBehindAViewOfLookupsGivesTheSameRows()
        {
            FlowtideBuilder? planned = null;
            await using var pair = DifferentialPair.Planned(FactThenFourLookups, Tables, builder => planned ??= builder, () => new DifferentialDestination(), LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.NotEmpty(pair.Hosted.Result());
            var report = planned!.LateMaterializationReport!;
            Assert.True(report.Proposed.Count > 0, report.ToString());

            pair.Change(tables =>
            {
                tables["l1"].Upsert(Row(1, 1, "l1t1b", "x"));
                tables["l0"].Delete(2);
                tables["fact"].Upsert(Row(31, 1, "f31", null), Row(4, 2, "f4b", "y"));
                tables["fact"].Delete(7);
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["l2"].Upsert(Row(0, 0, "l2t0b", null), Row(3, 3, "l2t3", "z"));
                tables["fact"].Upsert(Row(32, 3, "f32", "w"));
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }

        // a's and b's rows with null texts, one store
        private static Plan StoreOverAPaddedUnion()
        {
            var padded = new ProjectRelation() { Input = Read("b", false), Expressions = [new NullLiteral()], Emit = [0, 1, 4, 4] };
            var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [Read("a", false), padded] };
            var place = new StoreDataColumnsRelation() { Input = union };
            var join = new MergeJoinRelation() { Left = place, Right = Read("c", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(4)] };
            return Write(join, 8);
        }

        private static DifferentialTable[] UnionTables()
        {
            return
            [
                Table("a", Enumerable.Range(1, 6).Select(x => Row(x, x % 3, "a" + x, x % 2 == 0 ? null : "an" + x)).ToArray()),
                Table("b", Enumerable.Range(101, 6).Select(x => Row(x, x % 3, "b" + x, "bn" + x)).ToArray()),
                Table("c", Enumerable.Range(0, 3).Select(x => Row(x, x, "c" + x, null)).ToArray())
            ];
        }

        [Fact]
        public async Task AStoreOverAPaddedUnionKeepsItsNullReferences()
        {
            await using var pair = DifferentialPair.Planned(StoreOverAPaddedUnion, UnionTables, null, () => new DifferentialDestination(), LateMaterializationMode.Auto);
            await pair.StartAsync();
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.Equal(1, Count(pair.Hosted, "Store data columns"));

            pair.Change(tables =>
            {
                tables["a"].Upsert(Row(2, 1, "a2b", "x"), Row(7, 0, null, "an7"));
                tables["b"].Delete(102);
                tables["b"].Upsert(Row(107, 2, "b107", null));
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());

            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["a"].Delete(1);
                tables["c"].Upsert(Row(1, 1, "c1b", "y"));
            });
            await pair.SettleBoth();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }
    }
}

