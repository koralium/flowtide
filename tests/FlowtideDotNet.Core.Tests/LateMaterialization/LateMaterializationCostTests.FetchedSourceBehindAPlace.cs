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

using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // The join reads every column of a behind the inner place
    private static (Plan Plan, StoreDataColumnsRelation Outer) EveryColumnOfASourceReadBehindAPlace(bool keepB)
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = Wide("a", 2, new StringType()),
                Right = Wide("b", 2, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(3)],
                Emit = [1, 2, 4, 5]
            }
        };
        var third = Wide("c", 3, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        List<int> emit = keepB ? [0, 1, 2, 3, 6, 7] : [0, 1, 6, 7];
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = third,
                Type = JoinType.Inner,
                LeftKeys = [Field(0), Field(1)],
                RightKeys = [Field(4), Field(5)],
                Emit = emit
            }
        };
        var keyed = new ProjectRelation()
        {
            Input = outer,
            Expressions = [new NumericLiteral() { Value = 1 }],
            Emit = [emit.Count, .. Enumerable.Range(0, emit.Count)]
        };
        return (Write(keyed, emit.Count + 1), outer);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ASourceWhoseColumnsAreAllFetchedBehindAPlaceIsNoReferenceAtTheOuterPlace(bool keepB)
    {
        var (plan, outer) = EveryColumnOfASourceReadBehindAPlace(keepB);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var estimate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, outer));
        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Select(x => x.RowStore!.StoredColumns.Count).ToList();
        var estimated = estimate.Admitted ? [estimate.Positions.Count + estimate.References] : new List<int>();
        Assert.Equal(estimated, built);
    }

    [Fact]
    public void AKeyTheSinkReadsAfterTheJoinFetchedItLeavesItsStoreFree()
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = Wide("a", 2, new StringType()),
                Right = Wide("b", 2, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(3)],
                Emit = [1, 2, 4, 5]
            }
        };
        var third = Wide("c", 0);
        third.BaseSchema.Struct!.Types[0] = new StringType();
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = third,
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(4)],
                Emit = [0, 1, 2, 3]
            }
        };
        // The sink's key is a's text the join fetched
        var plan = Write(outer, 4);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var estimated = report.MidPlan.Where(x => ReferenceEquals(x.Relation, outer) && x.Admitted).Sum(x => x.Positions.Count + x.References);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Sum(x => x.RowStore!.StoredColumns.Count);
        Assert.Equal(built, estimated);
    }

    [Fact]
    public void AnOuterPlaceCountsNoReferenceAJoinFetchedWhole()
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = Wide("a", 1, new StringType()),
                Right = Wide("b", 1, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(2)],
                Emit = [1, 3]
            }
        };
        var third = Wide("plainc", 1, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = third,
                Type = JoinType.Inner,
                // The join reads every stored column, both references go
                LeftKeys = [Field(0), Field(1)],
                RightKeys = [Field(2), Field(3)],
                Emit = [0, 1]
            }
        };
        var keyed = new ProjectRelation()
        {
            Input = outer,
            Expressions = [new NumericLiteral() { Value = 1 }],
            Emit = [2, 0, 1]
        };
        var plan = Write(keyed, 3);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var estimated = report.MidPlan.Where(x => ReferenceEquals(x.Relation, outer) && x.Admitted).Sum(x => x.Positions.Count + x.References);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var built = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().Sum(x => x.RowStore!.StoredColumns.Count);
        Assert.Equal(built, estimated);
    }

    [Theory]
    [InlineData(1, new[] { 2 })]
    [InlineData(2, new int[0])]
    public void AColumnAJoinFetchesRightBehindAPlaceIsNoCopyItsSourceSaves(int parallelism, int[] expected)
    {
        var inner = new StoreDataColumnsRelation() { Input = Wide("a", 2, new StringType()) };
        var third = Wide("plainc", 1, new StringType());
        third.BaseSchema.Struct!.Types[0] = new StringType();
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = third,
                Type = JoinType.Inner,
                // The join reads a's first text right behind the place
                LeftKeys = [Field(1)],
                RightKeys = [Field(3)],
                Emit = [1, 2, 4]
            }
        };
        var keyed = new ProjectRelation()
        {
            Input = outer,
            Expressions = [new NumericLiteral() { Value = 1 }],
            Emit = [3, 0, 1, 2]
        };
        var (report, _, _) = Analyze(Write(keyed, 4), parallelism, sinkKeys: [0]);
        // Fetched by the join, the sink keeps it as a value
        Assert.Equal(expected, Of(report, "a").Columns);
    }
}
