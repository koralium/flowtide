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

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class RowStoreViewOptionPlanTests
{
    private const string Lookup = @"
        CREATE TABLE projects (ProjectKey any, CompanyId any, ProjectNumber any, Name any);
        CREATE TABLE companies (CompanyId any, Name any);
        CREATE TABLE users (UserKey any, FirstName any, CompanyId any);
        CREATE VIEW project_lookup WITH ({0}) AS
        SELECT p.ProjectKey, p.ProjectNumber, p.Name AS ProjectName, c.Name AS CompanyName, p.CompanyId
        FROM projects p
        LEFT JOIN companies c ON c.CompanyId = p.CompanyId;
        ";

    private const string JoinedToUsers = @"
        INSERT INTO output
        SELECT u.UserKey, u.FirstName, l.ProjectNumber, l.ProjectName, l.CompanyName
        FROM users u
        LEFT JOIN project_lookup l ON l.CompanyId = u.CompanyId;";

    private const string PartitionsJoinedToUsers = @"
        CREATE VIEW part0 AS SELECT * FROM project_lookup WITH (PARTITION_ID = 0);
        CREATE VIEW part1 AS SELECT * FROM project_lookup WITH (PARTITION_ID = 1);
        INSERT INTO output
        SELECT u.UserKey, u.FirstName, l.ProjectNumber, l.ProjectName, l.CompanyName
        FROM users u
        LEFT JOIN (SELECT * FROM part0 UNION ALL SELECT * FROM part1) l ON l.CompanyId = u.CompanyId;";

    // The place of an optimized plan, admitted whatever it saves
    private static void AssertThePlaceIsAdmitted(string options, string reader)
    {
        var builder = new SqlPlanBuilder();
        builder.Sql(string.Format(Lookup, options) + reader);
        var plan = PlanOptimizer.Optimize(builder.GetPlan());
        var functions = new FunctionsRegister();
        BuiltinFunctions.RegisterFunctions(functions);
        var report = LateMaterializationPass.Analyze(plan, null, functions, 1);
        Assert.Contains(report.MidPlan, x => x.Admitted && x.Relation is StoreDataColumnsRelation);
    }

    [Fact]
    public void AMarkedViewAdmitsItsPlace()
    {
        AssertThePlaceIsAdmitted("ROW_STORE = true", JoinedToUsers);
    }

    [Fact]
    public void ABufferedMarkedViewAdmitsItsPlace()
    {
        AssertThePlaceIsAdmitted("ROW_STORE = true, BUFFERED = true", JoinedToUsers);
    }

    [Fact]
    public void ADistributedMarkedViewIsRefused()
    {
        var ex = Assert.ThrowsAny<Exception>(() => AssertThePlaceIsAdmitted("DISTRIBUTED = true, SCATTER_BY = CompanyId, PARTITION_COUNT = 2, ROW_STORE = true", PartitionsJoinedToUsers));
        Assert.Contains("ROW_STORE cannot be combined with DISTRIBUTED", ex.Message);
    }
}
