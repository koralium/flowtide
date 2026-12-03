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
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    // A fetch between a union input and the union
    private static bool FetchedBefore(SetRelation union)
    {
        foreach (var input in union.Inputs)
        {
            var relation = input;
            while (true)
            {
                if (relation is FetchRequiredColumnsRelation)
                {
                    return true;
                }
                if (relation is ProjectRelation project)
                {
                    relation = project.Input;
                    continue;
                }
                if (relation is FilterRelation filter)
                {
                    relation = filter.Input;
                    continue;
                }
                break;
            }
        }
        return false;
    }

    // A store after computed columns, beside null rows, then a join
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AStoreAfterComputedColumnsPassesAUnionBesideNullRows(bool forceOn)
    {
        var union = Union(FourJoins(ComputedFact()), Padding("helper", 12));
        var plan = Write(JoinedTo(union, "d5"), 14);
        var (report, connectors, functions) = Analyze(plan);
        var own = Assert.Single(report.MidPlan, x => x.Producer == nameof(ProjectRelation));
        Assert.True(own.Admitted);

        if (forceOn)
        {
            // ForceOn: no decided list, every eligible column passes
            LateMaterializationPass.Run(plan, connectors, functions, 1, null, report.OwnStores());
        }
        else
        {
            LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        }
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        var set = Assert.Single(RowStorePlaces.Walk(plan.Relations).OfType<SetRelation>());
        Assert.Contains(RowStorePlaces.Walk(plan.Relations), x => x is StoreDataColumnsRelation { RowStore: not null });
        // The store's reference passes, nothing is read before the union
        Assert.False(FetchedBefore(set));
    }
}
