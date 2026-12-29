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
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class UnionOwnStoreBranchTests
    {
        // t's rows over 0 behind a place, the rest with nulls
        private static Plan ARowMovesBetweenBranches(bool joinBehind)
        {
            Relation Branch(string comparison) => new FilterRelation()
            {
                Input = new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 },
                Condition = Compare(comparison, Field(1), new NumericLiteral() { Value = 0 })
            };
            var place = new StoreDataColumnsRelation()
            {
                Input = new MergeJoinRelation() { Left = Branch(FunctionsComparison.GreaterThan), Right = Read("c", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(4)] }
            };
            var padded = new ProjectRelation() { Input = Branch(FunctionsComparison.LessThanOrEqual), Expressions = [new NullLiteral()], Emit = [0, 1, 4, 4, 4, 4, 4, 4] };
            Relation output = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [place, padded] };
            int columns = 8;
            if (joinBehind)
            {
                output = new MergeJoinRelation() { Left = output, Right = Read("d", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(8)] };
                columns = 12;
            }
            var plan = Write(output, columns);
            plan.Relations.Insert(0, Read("t", false));
            return plan;
        }

        private static DifferentialTable[] MoveTables(bool joinBehind)
        {
            var tables = new List<DifferentialTable>()
            {
                Table("t", Enumerable.Range(1, 6).Select(x => Row(x, x % 3, "t" + x, x % 2 == 0 ? null : "tn" + x)).ToArray()),
                Table("c", Enumerable.Range(0, 3).Select(x => Row(x, x, "c" + x, x == 1 ? null : "cn" + x)).ToArray())
            };
            if (joinBehind)
            {
                tables.Add(Table("d", Enumerable.Range(0, 3).Select(x => Row(x, x, "d" + x, "dn" + x)).ToArray()));
            }
            return tables.ToArray();
        }

        private static async Task SameRows(DifferentialPair pair)
        {
            await pair.SettleBoth();
            pair.AssertNoFailures();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            Assert.Empty(pair.Plain.Negative());
            Assert.Empty(pair.Hosted.Negative());
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto, true, false, 1)]
        [InlineData(LateMaterializationMode.Auto, false, true, 1)]
        [InlineData(LateMaterializationMode.ForceOn, true, false, 1)]
        [InlineData(LateMaterializationMode.ForceOn, false, true, 1)]
        [InlineData(LateMaterializationMode.Auto, true, false, 2)]
        [InlineData(LateMaterializationMode.Auto, false, true, 2)]
        [InlineData(LateMaterializationMode.ForceOn, true, false, 2)]
        public async Task ARowMovingBetweenAPlaceAndNullRowsKeepsItsValues(LateMaterializationMode mode, bool sinkReads, bool joinBehind, int parallelism)
        {
            Action<FlowtideBuilder>? configure = parallelism > 1 ? builder => builder.SetParallelism(parallelism) : null;
            Func<DifferentialDestination>? destination = sinkReads ? () => new DifferentialDestination() : null;
            await using var pair = DifferentialPair.Planned(() => ARowMovesBetweenBranches(joinBehind), () => MoveTables(joinBehind), configure, destination, mode);
            await pair.StartAsync();
            await SameRows(pair);
            Assert.NotEmpty(pair.Hosted.Result());

            // Rows cross between the place and the null rows
            pair.Change(tables =>
            {
                tables["t"].Upsert(Row(1, 0, "t1", "tn1"), Row(3, 1, "t3", "tn3"));
                tables["t"].Delete(5);
                tables["c"].Upsert(Row(1, 1, "c1b", "x"));
                if (joinBehind)
                {
                    tables["d"].Upsert(Row(1, 1, "d1b", null));
                }
            });
            await SameRows(pair);

            await pair.RestartAsync();
            // The same row out and back in, another gone
            pair.Change(tables =>
            {
                tables["t"].Delete(3);
                tables["t"].Upsert(Row(3, 1, "t3", "tn3"));
                tables["t"].Delete(2);
            });
            await SameRows(pair);

            // The place's last rows leave as a new one comes
            pair.Change(tables => tables["t"].Upsert(Row(3, 0, "t3", "tn3"), Row(4, 0, "t4", null), Row(7, 2, "t7", "tn7")));
            await SameRows(pair);

            await pair.RestartAsync();
            // The place is left without rows, then gets one back
            pair.Change(tables => tables["t"].Delete(7));
            await SameRows(pair);
            pair.Change(tables => tables["t"].Upsert(Row(4, 1, "t4b", null)));
            await SameRows(pair);
        }

        // a and c behind one place, d behind another
        private static Plan TwoPlacesNullInEachOthersColumns()
        {
            var left = new StoreDataColumnsRelation()
            {
                Input = new MergeJoinRelation() { Left = Read("a", false), Right = Read("c", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(4)] }
            };
            var right = new StoreDataColumnsRelation()
            {
                Input = new MergeJoinRelation() { Left = Read("b", false), Right = Read("d", false), Type = JoinType.Left, LeftKeys = [Field(1)], RightKeys = [Field(4)] }
            };
            var first = new ProjectRelation() { Input = left, Expressions = [new NullLiteral()], Emit = [0, 1, 2, 3, 4, 5, 6, 7, 8, 8, 8, 8] };
            var second = new ProjectRelation() { Input = right, Expressions = [new NullLiteral()], Emit = [0, 1, 8, 8, 8, 8, 8, 8, 4, 5, 6, 7] };
            var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [first, second] };
            return Write(union, 12);
        }

        private static DifferentialTable[] FourTables()
        {
            return
            [
                Table("a", Enumerable.Range(1, 6).Select(x => Row(x, x % 3, "a" + x, x % 2 == 0 ? null : "an" + x)).ToArray()),
                Table("b", Enumerable.Range(101, 6).Select(x => Row(x, x % 3, "b" + x, "bn" + x)).ToArray()),
                Table("c", Enumerable.Range(0, 3).Select(x => Row(x, x, "c" + x, x == 1 ? null : "cn" + x)).ToArray()),
                Table("d", Enumerable.Range(0, 3).Select(x => Row(x, x, "d" + x, x == 2 ? null : "dn" + x)).ToArray())
            ];
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto, true)]
        [InlineData(LateMaterializationMode.Auto, false)]
        [InlineData(LateMaterializationMode.ForceOn, true)]
        public async Task TwoPlacesEachNullInTheOthersColumnsReadBack(LateMaterializationMode mode, bool sinkReads)
        {
            Func<DifferentialDestination>? destination = sinkReads ? () => new DifferentialDestination() : null;
            await using var pair = DifferentialPair.Planned(TwoPlacesNullInEachOthersColumns, FourTables, null, destination, mode);
            await pair.StartAsync();
            await SameRows(pair);
            Assert.NotEmpty(pair.Hosted.Result());

            pair.Change(tables =>
            {
                tables["a"].Upsert(Row(2, 1, "a2b", "x"), Row(7, 0, null, "an7"));
                tables["a"].Delete(5);
                tables["b"].Upsert(Row(102, 1, "b102b", null));
                tables["b"].Delete(103);
                tables["c"].Upsert(Row(0, 0, "c0b", null));
                tables["d"].Upsert(Row(1, 1, "d1b", "y"));
            });
            await SameRows(pair);

            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["a"].Delete(1);
                tables["b"].Delete(101);
                tables["d"].Upsert(Row(2, 2, "d2b", "z"));
            });
            await SameRows(pair);
        }
    }
}
