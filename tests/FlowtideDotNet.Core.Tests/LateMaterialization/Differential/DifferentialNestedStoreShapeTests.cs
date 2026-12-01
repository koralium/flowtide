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
    public class DifferentialNestedStoreShapeTests
    {
        private static MergeJoinRelation JoinOf(Relation left, Relation right, int leftKey, int rightKey, JoinType type)
        {
            return new MergeJoinRelation()
            {
                Left = left,
                Right = right,
                Type = type,
                LeftKeys = [Field(leftKey)],
                RightKeys = [Field(left.OutputLength + rightKey)]
            };
        }

        // A project above the place carries references to the fetch
        private static FilterRelation KeyFilter(Relation input)
        {
            // Reads the key, keeps every row
            var isNull = new ScalarFunction() { ExtensionUrn = FunctionsComparison.Urn, ExtensionName = FunctionsComparison.IsNull, Arguments = [Field(0)] };
            var above = Compare(FunctionsComparison.GreaterThan, Field(0), new NumericLiteral() { Value = -1 });
            return new FilterRelation() { Input = input, Condition = new ScalarFunction() { ExtensionUrn = FunctionsBoolean.Urn, ExtensionName = FunctionsBoolean.Or, Arguments = [isNull, above] } };
        }

        private static Plan PlaceThenProject(Relation input)
        {
            var place = new StoreDataColumnsRelation() { Input = input };
            // A filter on the key carries the rows on
            var project = new ProjectRelation() { Input = KeyFilter(place), Expressions = [Field(0)] };
            return Write(project, input.OutputLength + 1);
        }

        private static DifferentialTable[] LeftAndRight()
        {
            return
            [
                Table("l", Row(1, 10, "l1", "a"), Row(2, 20, "l2", null), Row(3, 30, "l3", "c")),
                Table("r", Row(10, 1, "r10", "x"), Row(20, 2, "r20", "y"), Row(40, 4, "r40", null))
            ];
        }

        private static async Task SameRows(DifferentialPair pair)
        {
            await pair.SettleBoth();
            pair.AssertNoFailures();
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        }

        private static async Task ChangeAndRestart(DifferentialPair pair)
        {
            await SameRows(pair);
            pair.Change(tables => tables["l"].Upsert(Row(2, 40, "l2b", "b"), Row(4, 10, "l4", null)));
            pair.Change(tables => tables["r"].Upsert(Row(10, 1, "r10b", "x2")));
            pair.Change(tables => tables["r"].Delete(20));
            await SameRows(pair);

            await pair.RestartAsync();
            pair.Change(tables => tables["r"].Upsert(Row(30, 3, "r30", null), Row(40, 4, "r40b", "w")));
            pair.Change(tables => tables["l"].Delete(1));
            await SameRows(pair);
        }

        [Theory]
        [InlineData(JoinType.Left)]
        [InlineData(JoinType.Right)]
        [InlineData(JoinType.Outer)]
        public async Task AnOuterJoinsNullReferenceInsideAStoreReadsAsNulls(JoinType type)
        {
            await using var pair = DifferentialPair.Planned(
                () => PlaceThenProject(JoinOf(Read("l", false), Read("r", false), 1, 0, type)),
                LeftAndRight,
                mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await ChangeAndRestart(pair);
            Assert.Equal(1, Count(pair.Hosted, "Store data columns"));
        }

        [Theory]
        [InlineData(JoinType.Left)]
        [InlineData(JoinType.Outer)]
        public async Task ASinkReadsNullReferencesInsideAStoreAsNulls(JoinType type)
        {
            await using var pair = DifferentialPair.Planned(
                () => Write(new StoreDataColumnsRelation() { Input = JoinOf(Read("l", false), Read("r", false), 1, 0, type) }, 8),
                LeftAndRight,
                destination: () => new DifferentialDestination(),
                mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await ChangeAndRestart(pair);
            Assert.Equal(1, Count(pair.Hosted, "Store data columns"));
        }

        // A filter right after the place reads r's text
        [Fact]
        public async Task AFilterAfterThePlaceReadsAColumnBehindAKeptReference()
        {
            await using var pair = DifferentialPair.Planned(
                () =>
                {
                    var place = new StoreDataColumnsRelation() { Input = JoinOf(Read("l", false), Read("r", false), 1, 0, JoinType.Left) };
                    var filter = new FilterRelation()
                    {
                        Input = place,
                        Condition = Compare(FunctionsComparison.NotEqual, Field(6), new StringLiteral() { Value = "r20" })
                    };
                    var project = new ProjectRelation() { Input = filter, Expressions = [Field(0)] };
                    return Write(project, 9);
                },
                LeftAndRight,
                mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await ChangeAndRestart(pair);
        }

        // a and b behind one place, c behind another
        private static Plan ThreeLevels(bool sinkFetches)
        {
            var inner = new StoreDataColumnsRelation() { Input = JoinOf(Read("a", false), Read("b", false), 1, 0, JoinType.Left) };
            var outer = new StoreDataColumnsRelation() { Input = JoinOf(inner, Read("c", false), 5, 0, JoinType.Left) };
            if (sinkFetches)
            {
                return Write(outer, 12);
            }
            return Write(new ProjectRelation() { Input = outer, Expressions = [Field(0)] }, 13);
        }

        private static DifferentialTable[] ThreeTables()
        {
            return
            [
                Table("a", Row(1, 10, "a1", "x"), Row(2, 20, "a2", null), Row(3, 99, "a3", "z")),
                Table("b", Row(10, 100, "b10", "p"), Row(20, 200, "b20", null)),
                Table("c", Row(100, 0, "c100", "m"), Row(300, 3, "c300", null))
            ];
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task APlaceBehindAPlaceReadsThroughThreeLevels(bool sinkFetches)
        {
            Func<DifferentialDestination>? destination = sinkFetches ? () => new DifferentialDestination() : null;
            await using var pair = DifferentialPair.Planned(() => ThreeLevels(sinkFetches), ThreeTables, destination: destination, mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await SameRows(pair);

            pair.Change(tables => tables["c"].Upsert(Row(100, 0, "c100b", "m2"), Row(200, 2, "c200", "n")));
            pair.Change(tables => tables["b"].Upsert(Row(20, 300, "b20b", "q")));
            pair.Change(tables => tables["a"].Upsert(Row(4, 20, "a4", "w")));
            pair.Change(tables => tables["a"].Delete(1));
            await SameRows(pair);

            await pair.RestartAsync();
            pair.Change(tables => tables["b"].Delete(10));
            pair.Change(tables => tables["c"].Upsert(Row(300, 30, "c300b", "o")));
            pair.Change(tables => tables["a"].Upsert(Row(5, 10, "a5", null)));
            await SameRows(pair);
            // The outer store keeps the inner store's reference.
            // A reader of whole rows right behind it leaves it out.
            Assert.Equal(sinkFetches ? 2 : 1, Count(pair.Hosted, "Store data columns"));
        }

        // Partitioned joins under the place, the union passes references
        [Fact]
        public async Task APlaceOverPartitionedJoinsKeepsTheirReferences()
        {
            await using var pair = DifferentialPair.Planned(
                () => Core.Optimizer.MergeJoinParallelize.ParallelizeOptimizer.Optimize(PlaceThenProject(JoinOf(Read("l", false), Read("r", false), 1, 0, JoinType.Left)), 3),
                LeftAndRight,
                mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await ChangeAndRestart(pair);
            Assert.True(Count(pair.Hosted, "Store data columns") >= 1);
        }

        // Nested references are read before a union
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AUnionOfTwoPlacesReadsTheirNestedReferencesBack(bool sinkFetches)
        {
            Func<DifferentialDestination>? destination = sinkFetches ? () => new DifferentialDestination() : null;
            await using var pair = DifferentialPair.Planned(
                () =>
                {
                    var first = new StoreDataColumnsRelation() { Input = JoinOf(Read("l", false), Read("r", false), 1, 0, JoinType.Left) };
                    var second = new StoreDataColumnsRelation() { Input = JoinOf(Read("l2", false), Read("r2", false), 1, 0, JoinType.Inner) };
                    var union = new SetRelation() { Operation = SetOperation.UnionAll, Inputs = [first, second] };
                    if (sinkFetches)
                    {
                        return Write(union, 8);
                    }
                    return Write(new ProjectRelation() { Input = union, Expressions = [Field(0)] }, 9);
                },
                () =>
                [
                    Table("l", Row(1, 10, "l1", "a"), Row(2, 20, "l2", null), Row(3, 30, "l3", "c")),
                    Table("l2", Row(11, 10, "m1", "a"), Row(12, 40, "m2", null)),
                    Table("r", Row(10, 1, "r10", "x"), Row(20, 2, "r20", "y"), Row(40, 4, "r40", null)),
                    Table("r2", Row(10, 5, "s10", "x"), Row(40, 6, "s40", null))
                ],
                destination: destination,
                mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await ChangeAndRestart(pair);
        }

        // One table read twice through a numbered relation.
        // One host only, so the analysis places no store here.
        [Fact]
        public async Task ASelfJoinKeepsTwoReferencesOfOneStore()
        {
            await using var pair = DifferentialPair.Planned(
                () =>
                {
                    var join = JoinOf(new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 }, new ReferenceRelation() { RelationId = 0, ReferenceOutputLength = 4 }, 1, 0, JoinType.Left);
                    var plan = PlaceThenProject(join);
                    plan.Relations.Insert(0, Read("l", false));
                    return plan;
                },
                () => [Table("l", Row(1, 2, "l1", "a"), Row(2, 3, "l2", null), Row(3, 9, "l3", "c"))],
                mode: LateMaterializationMode.Auto);
            await pair.StartAsync();
            await SameRows(pair);
            pair.Change(tables => tables["l"].Upsert(Row(2, 1, "l2b", "b"), Row(9, 1, "l9", null)));
            pair.Change(tables => tables["l"].Delete(3));
            await SameRows(pair);
            await pair.RestartAsync();
            pair.Change(tables => tables["l"].Upsert(Row(1, 9, "l1b", null)));
            await SameRows(pair);
        }
    }
}
