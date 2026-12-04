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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static (Plan Plan, StoreDataColumnsRelation Place) ExplicitComputedValuesPlan()
    {
        var place = new StoreDataColumnsRelation() { Input = ComputedFact() };
        return (Write(FourJoins(place), 13), place);
    }

    [Fact]
    public void AnExplicitStoreOfComputedValuesIgnoresTheMaximumBar()
    {
        var (plan, place) = ExplicitComputedValuesPlan();
        var (_, connectors, functions) = Analyze(plan);
        var report = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: int.MaxValue);

        var candidate = Assert.Single(report.MidPlan, x => ReferenceEquals(x.Relation, place));
        Assert.Equal(Enumerable.Range(1, 8), candidate.Positions);
        Assert.Equal(0, candidate.References);
        Assert.True(candidate.Net < int.MaxValue);
        Assert.True(candidate.Admitted, report.ToString());

        LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
        Assert.Contains(RowStorePlaces.Walk(plan.Relations).OfType<StoreDataColumnsRelation>(),
            store => store.RowStore != null && store.RowStore.StoredColumns.Count == 8);
    }

    [Fact]
    public async Task AnExplicitComputedStoreAtTheMaximumBarSurvivesChangesAndRestart()
    {
        var builders = new List<FlowtideBuilder>();
        await using var pair = DifferentialPair.Planned(
            () => ExplicitComputedValuesPlan().Plan,
            WideTables,
            builder => { builder.SetLateMaterializationMinimumSaving(int.MaxValue); builders.Add(builder); },
            mode: LateMaterializationMode.Auto);

        async Task Compare()
        {
            await pair.SettleBoth();
            Assert.NotEmpty(pair.Plain.Result());
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            pair.AssertNoFailures();
        }

        void AssertStore(int builderIndex)
        {
            var report = builders[builderIndex].LateMaterializationReport!;
            Assert.Empty(report.Skipped);
            var candidate = Assert.Single(report.MidPlan, x => x.Relation is StoreDataColumnsRelation);
            Assert.Equal(Enumerable.Range(1, 8), candidate.Positions);
            Assert.Equal(0, candidate.References);
            Assert.True(candidate.Admitted, report.ToString());
            Assert.True(Count(pair.Hosted, "Store data columns") > 0);
        }

        await pair.StartAsync();
        await Compare();
        AssertStore(0);
        pair.Change(tables => tables["fact"].Upsert(WideRow(1, "changed"), WideRow(5, "new")));
        pair.Change(tables => tables["fact"].Delete(2));
        await Compare();
        await pair.RestartAsync();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        pair.AssertNoFailures();
        AssertStore(2);
        pair.Change(tables => tables["fact"].Upsert(WideRow(3, "again")));
        await Compare();
    }
}
