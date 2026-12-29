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
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Sql;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static Plan UsersWithAViewOfLookups(bool marked)
    {
        var builder = new SqlPlanBuilder();
        var option = marked ? "WITH (FAST_GROWING = true)" : "";
        builder.Sql($@"
            CREATE TABLE users (userkey int, companyid int);
            CREATE TABLE companies (companyid int, name string);
            CREATE TABLE projects (projectkey int, companyid int, projectnumber string, name string);
            CREATE VIEW company_projects AS
            SELECT c.companyid, c.name AS companyname, p.projectnumber, p.name AS projectname
            FROM companies c LEFT JOIN projects p ON p.companyid = c.companyid;
            INSERT INTO output
            SELECT u.userkey, v.companyname, v.projectnumber, v.projectname
            FROM users u {option} LEFT JOIN company_projects v ON v.companyid = u.companyid;");
        return PlanOptimizer.Optimize(builder.GetPlan());
    }

    [Fact]
    public void ASqlViewOfLookupsJoinedToAFastGrowingTableGetsAStoreBehindIt()
    {
        var plan = UsersWithAViewOfLookups(true);
        var (report, connectors, functions) = Decide(plan, sinkKeys: [0]);
        var (target, place) = Assert.Single(report.Proposed);
        // Behind the view's rows, before the join with users
        Assert.IsNotType<WriteRelation>(target);
        // The view's side of that join, without users
        Assert.Contains(RowStorePlaces.Walk(plan.Relations), x => x is MergeJoinRelation join && (ReferenceEquals(join.Left, target) || ReferenceEquals(join.Right, target)));
        Assert.DoesNotContain(RowStorePlaces.Walk([target]), x => x is ReadRelation read && read.NamedTable.DotSeperated == "users");
        Assert.Contains(report.MidPlan, x => ReferenceEquals(x.Relation, place) && x.Admitted);
        Assert.Equal(["users"], report.Growing);

        LateMaterializationPass.Place(plan, report);
        Assert.True(LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection(), report.OwnStores(), report.Unions) > 0);
        RowStorePlaces.Remove(plan.Relations);
        RowReferencePlanValidator.Validate(plan.Relations, functions, 1);
    }

    [Fact]
    public void ASqlViewOfLookupsGetsNoPlaceWithoutAMark()
    {
        var (report, _, _) = Decide(UsersWithAViewOfLookups(false), sinkKeys: [0]);
        Assert.Empty(report.Proposed);
    }
}
