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
    private static Plan KeyedSinkForReferenceOwnership(Relation input)
    {
        var keyed = new ProjectRelation()
        {
            Input = input,
            Expressions = [new NumericLiteral() { Value = 1 }],
            Emit = new[] { input.OutputLength }.Concat(Enumerable.Range(0, input.OutputLength)).ToList()
        };
        return Write(keyed, keyed.OutputLength);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(2)]
    public void APartiallyRetainedInnerStoreKeepsReferenceOwnersDistinct(int wrappers)
    {
        var joined = new MergeJoinRelation()
        {
            Left = Wide("a", 2, new StringType()),
            Right = Wide("b", 2, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = joined,
                Right = Wide("c", 2, new StringType()),
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(6)],
                Emit = [1, 2, 4, 5, 7, 8]
            }
        };
        Relation beforeOuter = inner;
        for (int i = 0; i < wrappers; i++)
        {
            beforeOuter = new StoreDataColumnsRelation() { Input = beforeOuter };
        }
        var last = Wide("d", 2, new StringType());
        last.BaseSchema.Struct!.Types[0] = new StringType();
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = beforeOuter,
                Right = last,
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(6)],
                Emit = [1, 2, 3, 4, 5, 7, 8]
            }
        };
        var plan = KeyedSinkForReferenceOwnership(outer);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var innerEstimate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, inner));
        var outerEstimate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, outer));
        Assert.Empty(innerEstimate.Positions);
        Assert.Empty(outerEstimate.Positions);
        Assert.Equal(wrappers == 0 ? 2 : 3, innerEstimate.References);
        Assert.Equal(wrappers == 0 ? 3 : 2, outerEstimate.References);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var actual = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().ToList();
        Assert.Equal(2, actual.Count);
        Assert.Equal(new[] { 2, 3 }, actual.Select(x => x.RowStore!.StoredColumns.Count).Order());
    }

    [Fact]
    public void SeveralDiscardedPlacesResolveToTheOriginalHost()
    {
        Relation nested = Wide("a", 2, new StringType());
        nested.Emit = [1, 2];
        for (int i = 0; i < 3; i++)
        {
            nested = new StoreDataColumnsRelation() { Input = nested };
        }
        var last = Wide("b", 2, new StringType());
        last.BaseSchema.Struct!.Types[0] = new StringType();
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = nested,
                Right = last,
                Type = JoinType.Inner,
                LeftKeys = [Field(0)],
                RightKeys = [Field(2)],
                Emit = [1, 3, 4]
            }
        };
        var plan = KeyedSinkForReferenceOwnership(outer);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var estimate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, outer));
        Assert.Empty(estimate.Positions);
        Assert.Equal(2, estimate.References);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var actual = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        Assert.Equal(2, actual.RowStore!.StoredColumns.Count);
    }

    [Fact]
    public void AFetchedValueDoesNotTurnASingleReferenceIntoAnInnerStore()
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
        var third = Wide("c", 2, new StringType());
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
                Emit = [0, 1, 2, 3, 5, 6]
            }
        };
        var plan = KeyedSinkForReferenceOwnership(outer);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var actual = RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>().ToList();
        var built = Assert.Single(actual);
        // The fetched key is a value the outer store keeps too
        Assert.Equal(4, built.RowStore!.StoredColumns.Count);
        Assert.DoesNotContain(report.MidPlan, x => ReferenceEquals(x.Relation, inner) && x.Admitted && x.References > 0);
        var estimated = report.MidPlan.Where(x => x.Admitted && (x.Positions.Count > 0 || x.References > 0) && (ReferenceEquals(x.Relation, inner) || ReferenceEquals(x.Relation, outer)))
            .Select(x => x.Positions.Count + x.References).Order().ToList();
        Assert.Equal(actual.Select(x => x.RowStore!.StoredColumns.Count).Order(), estimated);
    }

}
