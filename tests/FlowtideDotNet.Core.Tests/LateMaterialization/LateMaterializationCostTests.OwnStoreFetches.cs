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
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void StandaloneChargesBothPartialAndFinalFetches()
    {
        var computed = ComputedFact();
        var filter = new FilterRelation()
        {
            // Read behind three joins: storing it still pays
            Input = JoinedTo(JoinedTo(JoinedTo(computed, "d1"), "d2"), "d3"),
            Condition = Compare(FunctionsComparison.GreaterThan, Field(3), new StringLiteral() { Value = "a" })
        };
        var plan = Write(JoinedTo(filter, "d4"), 13);
        var (report, connectors, functions) = Analyze(plan);
        var place = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, computed));
        Assert.True(place.Admitted);
        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores()));
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var partial = Assert.IsType<FetchRequiredColumnsRelation>(filter.Input);
        var final = Assert.IsType<FetchRequiredColumnsRelation>(Assert.IsType<WriteRelation>(plan.Relations[0]).Input);
        Assert.Equal(Assert.Single(partial.Fetches).StoreName, Assert.Single(final.Fetches).StoreName);
        Assert.Single(Assert.Single(partial.Fetches).Columns);
        Assert.Equal(7, Assert.Single(final.Fetches).Columns.Count);
        // Heap, index entry, four held places, two fetches
        Assert.Equal(8 * 16 + 8 + 8 + 8 + 8 + 4 * 8 + 2 * 16, place.Cost);
    }

    [Fact]
    public void TypedAggregateListUsesNestedWidth()
    {
        var aggregate = new AggregateRelation()
        {
            Input = Wide("orders", 1),
            Groupings = [new AggregateGrouping() { GroupingExpressions = [Field(0)] }],
            Measures =
            [
                new AggregateMeasure()
                {
                    Measure = new AggregateFunction()
                    {
                        ExtensionUrn = FunctionsList.Urn,
                        ExtensionName = FunctionsList.ListAgg,
                        Arguments = [Field(1)],
                        OutputType = new ListType(new Int64Type())
                    }
                }
            ]
        };
        var plan = Write(FourJoins(aggregate), 6);
        var (_, connectors, functions) = Analyze(plan);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, everyPlace: true);
        var place = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, aggregate));
        Assert.Equal([1], place.Positions);
        Assert.Equal(4 * LateMaterializationPass.Cost.NestedWidth, place.Saving);
    }
}
