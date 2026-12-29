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
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void StandaloneCostChargesEveryComputedPayloadColumnAndItsFetch()
    {
        var (report, _, _) = Analyze(Write(FourJoins(ComputedFact()), 13));
        var place = Assert.Single(report.MidPlan, x => x.Producer == nameof(ProjectRelation));

        Assert.True(place.Cost >= 8 * 16 + 4 * 8 + 16, $"Cost {place.Cost} omits payload bytes or the final fetch.");
    }

    [Fact]
    public void ForceOwnSelectionHandlesAnAdmittedHostedProducer()
    {
        var before = LateMaterializationPass.OwnStoresOnlyForTests;
        try
        {
            LateMaterializationPass.OwnStoresOnlyForTests = true;
            var plan = Write(FourJoins(Wide("fact", 8)), 13);
            var (report, connectors, functions) = Analyze(plan);
            var selected = report.OwnStores();

            Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1, null, selected));
            Assert.IsType<StoreDataColumnsRelation>(Assert.Single(RowStoreHostCollector.Collect(plan.Relations)).Value);
        }
        finally
        {
            LateMaterializationPass.OwnStoresOnlyForTests = before;
        }
    }

    [Fact]
    public void FilterEmitMapsAnAdmittedStandaloneToOutputPositions()
    {
        Expression condition = Compare(FunctionsComparison.GreaterThan, Field(9), new NumericLiteral() { Value = 1 });
        for (int i = 10; i <= 16; i++)
        {
            condition = new ScalarFunction()
            {
                ExtensionUrn = FunctionsBoolean.Urn,
                ExtensionName = FunctionsBoolean.And,
                Arguments = [condition, Compare(FunctionsComparison.GreaterThan, Field(i), new NumericLiteral() { Value = 1 })]
            };
        }
        var filter = new FilterRelation()
        {
            Input = Wide("plain", 16),
            Condition = condition,
            Emit = [0, 9, 10, 11, 12, 13, 14, 15, 16]
        };
        var plan = Write(FourJoins(filter), 13);
        var (report, connectors, functions) = Analyze(plan);
        var place = Assert.Single(report.MidPlan, x => x.Producer == nameof(FilterRelation));

        Assert.True(place.Admitted);
        Assert.Equal([1, 2, 3, 4, 5, 6, 7, 8], place.Positions);
        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores()));
    }
}
