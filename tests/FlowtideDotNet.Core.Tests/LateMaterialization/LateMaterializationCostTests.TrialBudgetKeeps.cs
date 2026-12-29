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

using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static long Saved(LateMaterializationReport report)
    {
        return report.Hosts.Where(x => x.Admitted).Sum(x => x.Net) + report.MidPlan.Where(x => x.Admitted).Sum(x => x.Net);
    }

    [Theory]
    [InlineData("source")]
    [InlineData("computed")]
    [InlineData("cannot hold")]
    public void WithoutATrialBudgetTheDecisionIsThePlainAnalysis(string kind)
    {
        // A store at the source, or one of the stream's own
        var fact = kind switch
        {
            "source" => Wide("fact", 8),
            "computed" => ComputedFact(),
            _ => Wide("plain", 8)
        };
        var plan = Write(FourJoins(fact), 13);
        var (plain, connectors, functions) = Analyze(plan);
        var none = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: 0);

        Assert.Equal(1, none.Admitted);
        Assert.Equal(kind == "source" ? 1 : 0, none.Selection().Count);
        Assert.Equal(kind == "source" ? 0 : 1, none.OwnStores().Count);
        Assert.Equal(plain.ToString(), none.ToString());
        Assert.Empty(none.ProposedAt);
        Assert.Empty(none.WithoutAt);
    }

    [Fact]
    public void WithoutATrialBudgetAViewWithRowStoreKeepsItsStore()
    {
        var builder = new SqlPlanBuilder();
        builder.Sql(@"
        CREATE TABLE projects (ProjectKey any, CompanyId any, ProjectNumber any, Name any);
        CREATE TABLE companies (CompanyId any, Name any);
        CREATE TABLE users (UserKey any, FirstName any, CompanyId any);
        CREATE VIEW project_lookup WITH (ROW_STORE = true) AS
        SELECT p.ProjectKey, p.ProjectNumber, p.Name AS ProjectName, c.Name AS CompanyName, p.CompanyId
        FROM projects p
        LEFT JOIN companies c ON c.CompanyId = p.CompanyId;
        INSERT INTO output
        SELECT u.UserKey, u.FirstName, l.ProjectNumber, l.ProjectName, l.CompanyName
        FROM users u
        LEFT JOIN project_lookup l ON l.CompanyId = u.CompanyId;");
        var plan = PlanOptimizer.Optimize(builder.GetPlan());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);

        var report = LateMaterializationPass.Decide(plan, null, functions, 1, trialBudget: 0);

        Assert.Contains(report.MidPlan, x => x.Admitted && x.Relation is StoreDataColumnsRelation);
    }

    [Fact]
    public void ASmallTrialBudgetPlacesFewerStoresThanTheDefault()
    {
        var plan = LongChain(12);
        var (_, connectors, functions) = Analyze(plan, sinkKeys: [0]);

        // A few analyses: the first rounds only
        var small = LateMaterializationPass.Decide(plan, connectors, functions, 1, trialBudget: 5_000);
        var full = LateMaterializationPass.Decide(plan, connectors, functions, 1);

        Assert.NotEmpty(small.Proposed);
        Assert.True(small.Proposed.Count < full.Proposed.Count, $"{small.Proposed.Count} against {full.Proposed.Count}");
        Assert.True(Saved(small) < Saved(full), $"{Saved(small)} against {Saved(full)}");
    }
}
