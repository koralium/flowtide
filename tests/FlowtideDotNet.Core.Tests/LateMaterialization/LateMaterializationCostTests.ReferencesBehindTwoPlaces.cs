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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // Two places by hand, a key read between them
    private static (Plan Plan, StoreDataColumnsRelation Outer) KeyReadBehindAPlace(int keysGoingOn)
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
        // Two keys also read b's first text
        List<FieldReference> leftKeys = keysGoingOn == 2 ? [Field(0), Field(2)] : [Field(0)];
        List<FieldReference> rightKeys = keysGoingOn == 2 ? [Field(4), Field(5)] : [Field(4)];
        List<int> emit = keysGoingOn == 0 ? [1, 2, 3, 6, 7] : [0, 1, 2, 3, 6, 7];
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation()
            {
                Left = inner,
                Right = third,
                Type = JoinType.Inner,
                LeftKeys = leftKeys,
                RightKeys = rightKeys,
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
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void AKeyReadRightBehindAPlaceIsCountedAsTheRewriteKeepsIt(int keysGoingOn)
    {
        var (plan, outer) = KeyReadBehindAPlace(keysGoingOn);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var estimate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, outer));
        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var actual = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        var stored = actual.RowStore!.StoredColumns;
        // A key the join fetched is no stored value
        Assert.All(report.MidPlan.Where(x => !ReferenceEquals(x.Relation, outer)),
            x => Assert.True(x.References == 0 && x.Positions.Count == 0, $"inner keeps {x.References} references"));
        Assert.Equal(stored.Count, estimate.Positions.Count + estimate.References);
    }

    [Fact]
    public void AnOuterPlaceKeepsTheReferencesAnInnerPlaceLeaves()
    {
        // The inner place leaves both, the join reads a's text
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
                Emit = [1, 2, 3]
            }
        };
        var keyed = new ProjectRelation()
        {
            Input = outer,
            Expressions = [new NumericLiteral() { Value = 1 }],
            Emit = [3, 0, 1, 2]
        };
        var plan = Write(keyed, 4);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var estimate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, outer));
        LateMaterializationPass.Run(plan, connectors, functions, 1,
            report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var actual = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>());
        Assert.Equal(2, actual.RowStore!.StoredColumns.Count);
        Assert.Equal(2, estimate.References);
    }
}
