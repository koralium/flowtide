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

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void RaisingTheTrialBudgetCanAddAnotherStore()
    {
        var plan = LongChain(24);
        var (_, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var before = SubstraitSerializer.SerializeToJson(plan);

        var limited = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: 200_000);
        var raised = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: 1_000_000);

        Assert.Empty(limited.Skipped);
        Assert.Empty(raised.Skipped);
        Assert.NotEmpty(limited.Proposed);
        Assert.True(raised.Proposed.Count > limited.Proposed.Count,
            $"Small budget: {limited.Proposed.Count} stores; raised budget: {raised.Proposed.Count} stores.");
        Assert.Equal(before, SubstraitSerializer.SerializeToJson(plan));

        var copy = new SubstraitDeserializer().Deserialize(SubstraitSerializer.Serialize(plan));
        var replay = LateMaterializationPass.Decide(copy, connectors, functions, 1, raised);
        Assert.Equal(raised.ToString(), replay.ToString());
        LateMaterializationPass.Place(copy, replay);
        Assert.True(LateMaterializationPass.Run(copy, connectors, functions, 1, replay.Selection(), replay.OwnStores(), replay.Unions, replay.GroupKeys, replay.Narrowed()) > 0);
        RowStorePlaces.Remove(copy.Relations);
        RowReferencePlanValidator.Validate(copy.Relations, functions, 1);
    }

    [Fact]
    public void AZeroTrialBudgetKeepsTheSourceStore()
    {
        var plan = WideFourJoins();
        var (_, connectors, functions) = Analyze(plan);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: 0);

        Assert.Empty(report.Skipped);
        Assert.Empty(report.Proposed);
        Assert.True(Of(report, "fact").Admitted, report.ToString());
    }

    [Fact]
    public void AZeroTrialBudgetKeepsAnExplicitStore()
    {
        var (plan, place) = ExplicitComputedValuesPlan();
        var (_, connectors, functions) = Analyze(plan);
        var report = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: 0);

        Assert.Empty(report.Skipped);
        Assert.Empty(report.Proposed);
        Assert.True(Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, place)).Admitted, report.ToString());

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions, report.GroupKeys);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.Contains(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>(),
            store => store.RowStore != null && store.RowStore.StoredColumns.Count == 8);
    }
}
