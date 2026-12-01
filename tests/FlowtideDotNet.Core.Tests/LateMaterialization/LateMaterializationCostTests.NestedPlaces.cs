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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // a and b behind one place, c behind another
    private static (Plan Plan, StoreDataColumnsRelation Inner, StoreDataColumnsRelation Outer) PlaceBehindAPlace()
    {
        var inner = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation() { Left = Wide("a", 2, new StringType()), Right = Wide("b", 2, new StringType()), Type = JoinType.Left, LeftKeys = [Field(0)], RightKeys = [Field(3)] }
        };
        var outer = new StoreDataColumnsRelation()
        {
            Input = new MergeJoinRelation() { Left = inner, Right = Wide("c", 2, new StringType()), Type = JoinType.Left, LeftKeys = [Field(3)], RightKeys = [Field(6)] }
        };
        return (Write(outer, 9), inner, outer);
    }

    [Fact]
    public void APlaceBehindAPlaceKeepsTheReferencesThatPassIt()
    {
        var (plan, inner, outer) = PlaceBehindAPlace();
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        Assert.Contains(report.MidPlan, x => ReferenceEquals(x.Relation, inner) && x.Admitted);
        Assert.Contains(report.MidPlan, x => ReferenceEquals(x.Relation, outer) && x.Admitted);

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The outer store keeps the inner store's reference
        var json = SubstraitSerializer.SerializeToJson(plan);
        Assert.Equal(2, System.Text.RegularExpressions.Regex.Matches(json, "flowtide.StoreDataColumnsRelation").Count);
    }
}

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AReferenceTheReaderNeedsRightAwayStaysInTheRow()
    {
        var join = new MergeJoinRelation()
        {
            Left = Wide("a", 2, new StringType()),
            Right = Wide("b", 2, new StringType()),
            Type = JoinType.Inner,
            LeftKeys = [Field(0)],
            RightKeys = [Field(3)]
        };
        var place = new StoreDataColumnsRelation() { Input = join };
        // The filter right after the place reads b's c0
        var filter = new FilterRelation()
        {
            Input = place,
            Condition = Compare(FlowtideDotNet.Substrait.FunctionExtensions.FunctionsComparison.NotEqual, Field(4), new FlowtideDotNet.Substrait.Expressions.Literals.StringLiteral() { Value = "x" })
        };
        var plan = Write(new ProjectRelation() { Input = filter, Expressions = [Field(0)] }, 7);
        var (report, connectors, functions) = Analyze(plan);
        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        // The filter's fetch reads b through a reference in the row
        var below = Assert.IsType<FetchRequiredColumnsRelation>(Assert.IsType<FilterRelation>(Assert.IsType<ProjectRelation>(Assert.IsType<FetchRequiredColumnsRelation>(((WriteRelation)plan.Relations[0]).Input).Input).Input).Input);
        for (int f = 0; f < below.Fetches.Count; f++)
        {
            Assert.False(below.ReferenceIsFetched(f, out _, out _), SubstraitSerializer.SerializeToJson(plan));
        }
    }
}
