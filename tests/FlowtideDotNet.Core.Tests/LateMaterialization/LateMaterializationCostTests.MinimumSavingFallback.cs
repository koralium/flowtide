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
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(140, LateMaterializationMode.Auto)]
    [InlineData(240, LateMaterializationMode.Auto)]
    [InlineData(140, LateMaterializationMode.Placebo)]
    [InlineData(240, LateMaterializationMode.Placebo)]
    public async Task TheLogNamesTheBarUsedByACacheFallback(int cachePages, LateMaterializationMode mode)
    {
        var report = await ChainDecidedAt(1, cachePages, mode);
        Assert.Empty(report.Skipped);
        Assert.Contains("decided at 128", report.Note);
        Assert.Contains("stores at 1 were not placed", report.Note);
        Assert.Contains($"cache of {cachePages} pages", report.Note);
        Assert.EndsWith(report.Note, report.ToString());
    }

    [Fact]
    public async Task APlainFallbackAtTheConfiguredBarDoesNotClaim128()
    {
        var report = await ChainDecidedAt(1, 400);
        Assert.Empty(report.Skipped);
        Assert.Empty(report.Proposed);
        Assert.True(Of(report, "d").Admitted, report.ToString());
        Assert.Empty(report.Note);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(int.MaxValue)]
    public async Task ARowStoreViewKeepsItsStoreAtACustomBarAcrossRestart(int minimumSaving)
    {
        Plan MakePlan()
        {
            var sql = new SqlPlanBuilder();
            sql.Sql("""
                CREATE TABLE a (k any, n any, text any, note any);
                CREATE TABLE b (k any, n any, text any, note any);
                CREATE VIEW marked WITH (ROW_STORE = true) AS
                SELECT a.k, a.n, a.text, a.note, b.text AS other
                FROM a a INNER JOIN b b ON a.n = b.k;
                INSERT INTO output SELECT * FROM marked;
                """);
            return PlanOptimizer.Optimize(sql.GetPlan());
        }

        var plans = new List<Plan>();
        var builders = new List<FlowtideBuilder>();
        await using var pair = DifferentialPair.Planned(
            () => { var plan = MakePlan(); plans.Add(plan); return plan; },
            () => [Table("a", Row(1, 10, "a1", "x"), Row(2, 20, "a2", null)),
                   Table("b", Row(10, 1, "b10", null), Row(20, 2, "b20", "y"))],
            builder => { builder.SetLateMaterializationMinimumSaving(minimumSaving); builders.Add(builder); },
            mode: LateMaterializationMode.Auto);

        async Task Compare()
        {
            await pair.SettleBoth();
            Assert.NotEmpty(pair.Plain.Result());
            Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
            pair.AssertNoFailures();
        }

        void AssertStore(int index)
        {
            var report = builders[index].LateMaterializationReport!;
            Assert.Empty(report.Skipped);
            Assert.Contains(report.MidPlan, x => x.Relation is StoreDataColumnsRelation && x.Admitted);
            Assert.True(RowStoreHostCollector.UsesRowStores(plans[index].Relations));
            Assert.True(Count(pair.Hosted, "Store data columns") > 0);
        }

        await pair.StartAsync();
        await Compare();
        AssertStore(0);
        pair.Change(tables => tables["a"].Upsert(Row(1, 20, "a1 changed", "z")));
        pair.Change(tables => tables["b"].Upsert(Row(20, 2, "b20 changed", "y")));
        await Compare();
        pair.Change(tables => tables["a"].Delete(2));
        await Compare();
        await pair.RestartAsync();
        Assert.Equal(pair.Plain.Result(), pair.Hosted.Result());
        AssertStore(2);
        pair.Change(tables => tables["a"].Upsert(Row(3, 10, "a3", null)));
        await Compare();
    }
}
