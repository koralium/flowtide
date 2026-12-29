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
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization.Differential
{
    public class DifferentialUnionNestedStoreTests
    {
        private static MergeJoinRelation JoinOf(Relation left, Relation right, int leftKey, int rightKey, JoinType type)
        {
            return new MergeJoinRelation() { Left = left, Right = right, Type = type, LeftKeys = [Field(leftKey)], RightKeys = [Field(left.OutputLength + rightKey)] };
        }

        private static ReferenceRelation Ref(int length)
        {
            return new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = length };
        }

        private static Expression Plus(Expression value, long by)
        {
            return new ScalarFunction() { ExtensionUrn = FunctionsArithmetic.Urn, ExtensionName = FunctionsArithmetic.Add, Arguments = [value, new NumericLiteral() { Value = by }] };
        }

        // k and n of a table, every other column null
        private static ProjectRelation NullRows(string table, int width)
        {
            var emit = new List<int>() { 0, 1 };
            for (int i = 2; i < width; i++)
            {
                emit.Add(4);
            }
            return new ProjectRelation() { Input = Read(table, false), Expressions = [new NullLiteral()], Emit = emit };
        }

        private static Plan Finish(SetRelation union, int width, bool joined)
        {
            return joined ? Write(JoinOf(union, Read("e", false), 1, 0, JoinType.Left), width + 4) : Write(union, width);
        }

        // a, b, c behind two places, beside d's null rows
        private static Plan TwoLevels(bool joined)
        {
            var inner = new StoreDataColumnsRelation() { Input = JoinOf(Read("a", false), Read("b", false), 1, 0, JoinType.Left) };
            var outer = new StoreDataColumnsRelation() { Input = JoinOf(inner, Read("c", false), 5, 0, JoinType.Left) };
            return Finish(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [outer, NullRows("d", 12)] }, 12, joined);
        }

        // One place in two branches, one of them partly null
        private static Plan OnePlaceTwoBranches(bool joined)
        {
            var place = new StoreDataColumnsRelation() { Input = JoinOf(Read("a", false), Read("b", false), 1, 0, JoinType.Left) };
            var kept = new FilterRelation() { Input = Ref(8), Condition = Compare(FunctionsComparison.GreaterThanOrEqual, Field(1), new NumericLiteral() { Value = 1 }) };
            var narrowed = new ProjectRelation()
            {
                Input = new FilterRelation() { Input = Ref(8), Condition = Compare(FunctionsComparison.LessThan, Field(1), new NumericLiteral() { Value = 1 }) },
                Expressions = [new NullLiteral()],
                // a.note, b.text and b.note null, a.text kept
                Emit = [0, 1, 2, 8, 4, 5, 8, 8]
            };
            var plan = Finish(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [kept, narrowed, NullRows("d", 8)] }, 8, joined);
            plan.Relations.Insert(0, place);
            return plan;
        }

        // a's store read directly and behind a place
        private static Plan ASourceDirectAndBehindAPlace(bool joined)
        {
            var direct = new ProjectRelation() { Input = Ref(4), Expressions = [new NullLiteral(), Plus(Field(0), 1000)], Emit = [5, 1, 2, 3, 4, 4, 4, 4] };
            var behind = new StoreDataColumnsRelation() { Input = JoinOf(Ref(4), Read("b", false), 1, 0, JoinType.Left) };
            var plan = Finish(new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [direct, behind, NullRows("d", 8)] }, 8, joined);
            plan.Relations.Insert(0, Read("a", false));
            return plan;
        }

        private static DifferentialTable[] Tables()
        {
            return
            [
                Table("a", Enumerable.Range(1, 6).Select(x => Row(x, x % 3, "a" + x, x % 2 == 0 ? null : "an" + x)).ToArray()),
                Table("b", Enumerable.Range(0, 3).Select(x => Row(x, 10 + x, "b" + x, x == 1 ? null : "bn" + x)).ToArray()),
                Table("c", Enumerable.Range(10, 2).Select(x => Row(x, x, "c" + x, "cn" + x)).ToArray()),
                Table("d", Enumerable.Range(101, 4).Select(x => Row(x, x % 3, "d" + x, "dn" + x)).ToArray()),
                Table("e", Enumerable.Range(0, 3).Select(x => Row(x, x, "e" + x, x == 2 ? null : "en" + x)).ToArray())
            ];
        }

        private static async Task SameRows(DifferentialPair pair)
        {
            await pair.SettleBoth();
            pair.AssertNoFailures();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            if (pair.Plain.Destination == null)
            {
                Assert.Empty(pair.Plain.Negative());
                Assert.Empty(pair.Hosted.Negative());
            }
        }

        private static async Task Run(Func<Plan> plan, LateMaterializationMode mode, bool joined, bool readsC = true)
        {
            // A sink reading back itself, or a fetch behind a join
            Func<DifferentialDestination>? destination = joined ? null : () => new DifferentialDestination();
            await using var pair = DifferentialPair.Planned(plan, Tables, null, destination, mode);
            await pair.StartAsync();
            await SameRows(pair);
            Assert.NotEmpty(pair.Hosted.Result());

            // Rows 1 and 3 change branch, others change values
            pair.Change(tables =>
            {
                tables["a"].Upsert(Row(1, 0, "a1b", "x1"), Row(3, 2, "a3b", null), Row(7, 1, null, "an7"));
                tables["a"].Delete(5);
                tables["b"].Upsert(Row(1, 11, "b1b", "q"));
                if (readsC)
                {
                    tables["c"].Upsert(Row(10, 10, "c10b", null));
                }
                tables["d"].Delete(102);
                tables["d"].Upsert(Row(105, 2, "d105", null));
            });
            await SameRows(pair);

            await pair.RestartAsync();
            pair.Change(tables =>
            {
                tables["a"].Delete(1);
                tables["a"].Upsert(Row(4, 0, "a4b", "y4"));
                tables["b"].Delete(2);
                if (readsC)
                {
                    tables["c"].Delete(11);
                }
                tables["d"].Upsert(Row(106, 0, "d106", "dn106"));
            });
            await SameRows(pair);
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto, false)]
        [InlineData(LateMaterializationMode.Auto, true)]
        [InlineData(LateMaterializationMode.ForceOn, false)]
        [InlineData(LateMaterializationMode.ForceOn, true)]
        public async Task APlaceBehindAPlaceBesideNullRowsReadsNullAtEveryLevel(LateMaterializationMode mode, bool joined)
        {
            await Run(() => TwoLevels(joined), mode, joined);
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto, false)]
        [InlineData(LateMaterializationMode.Auto, true)]
        [InlineData(LateMaterializationMode.ForceOn, false)]
        [InlineData(LateMaterializationMode.ForceOn, true)]
        public async Task OnePlaceInTwoBranchesOneOfThemPartlyNull(LateMaterializationMode mode, bool joined)
        {
            await Run(() => OnePlaceTwoBranches(joined), mode, joined, false);
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto, false)]
        [InlineData(LateMaterializationMode.Auto, true)]
        [InlineData(LateMaterializationMode.ForceOn, false)]
        [InlineData(LateMaterializationMode.ForceOn, true)]
        public async Task ASourceReadDirectlyAndBehindAPlaceBesideNullRows(LateMaterializationMode mode, bool joined)
        {
            await Run(() => ASourceDirectAndBehindAPlace(joined), mode, joined, false);
        }
    }
}
