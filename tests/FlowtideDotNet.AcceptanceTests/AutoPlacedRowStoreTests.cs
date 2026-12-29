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
using Xunit.Abstractions;

namespace FlowtideDotNet.AcceptanceTests
{
    public class AutoPlacedRowStoreTests : FlowtideAcceptanceBase
    {
        public AutoPlacedRowStoreTests(ITestOutputHelper testOutputHelper) : base(testOutputHelper)
        {
        }

        // Two lookups in a view, the users, one more join
        private static string Query(string option) => $@"
            CREATE VIEW company_projects AS
            SELECT c.CompanyId, c.Name AS CompanyName, p.ProjectNumber, p.Name AS ProjectName
            FROM companies c
            LEFT JOIN projects p ON p.CompanyId = c.CompanyId;

            INSERT INTO output
            SELECT u.UserKey, v.CompanyName, v.ProjectNumber, v.ProjectName, o.OrderKey
            FROM users u {option}
            LEFT JOIN company_projects v ON v.CompanyId = u.CompanyId
            LEFT JOIN orders o ON o.UserKey = u.UserKey;";

        private void AssertRows()
        {
            var view =
                from company in Companies
                join project in Projects on company.CompanyId equals project.CompanyId into projects
                from project in projects.DefaultIfEmpty()
                select new { company.CompanyId, CompanyName = company.Name, ProjectNumber = project?.ProjectNumber, ProjectName = project?.Name };
            AssertCurrentDataEqual(
                from user in Users
                join row in view on user.CompanyId equals row.CompanyId into rows
                from row in rows.DefaultIfEmpty()
                join order in Orders on user.UserKey equals order.UserKey into orders
                from order in orders.DefaultIfEmpty()
                select new { user.UserKey, CompanyName = row?.CompanyName, ProjectNumber = row?.ProjectNumber, ProjectName = row?.ProjectName, OrderKey = order?.OrderKey });
        }

        [Theory]
        [InlineData(true, false)]
        [InlineData(false, false)]
        [InlineData(true, true)]
        [InlineData(false, true)]
        public async Task AViewOfLookupsJoinedToAFastGrowingTableKeepsItsRows(bool marked, bool multiJoin)
        {
            LateMaterialization = LateMaterializationMode.Auto;
            // Set both ways, the suite's environment must not choose
            MultiJoinMaxInputs = multiJoin ? 5 : 0;
            GenerateData();
            await StartStream(Query(marked ? "WITH (FAST_GROWING = true)" : ""));
            await WaitForUpdate();
            AssertRows();
            int stores = GetDiagnosticsGraph().Nodes.Values.Count(x => x.DisplayName == "Store data columns");
            if (!FlowtideDotNet.Core.Engine.LateMaterialization.LateMaterializationPass.OwnStoresOnlyForTests)
            {
                // One store behind the view when the users are marked.
                // One multi join keeps each input once: nothing is repeated.
                Assert.Equal(marked && !multiJoin ? 1 : 0, stores);
            }
            Assert.Equal(multiJoin, GetDiagnosticsGraph().Nodes.Values.Any(x => x.DisplayName.Contains("Multi", StringComparison.OrdinalIgnoreCase)));

            GenerateUsers(20);
            AddOrUpdateCompany(new Entities.Company() { CompanyId = Companies.First().CompanyId, Name = "renamed" });
            await WaitForCurrentData();
            AssertRows();

            await Crash();
            DeleteUser(Users.First());
            DeleteProject(Projects.First());
            await WaitForCurrentData();
            AssertRows();
        }
    }
}
