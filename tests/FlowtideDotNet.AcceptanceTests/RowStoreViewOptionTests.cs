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
    public class RowStoreViewOptionTests : FlowtideAcceptanceBase
    {
        public RowStoreViewOptionTests(ITestOutputHelper testOutputHelper) : base(testOutputHelper)
        {
        }

        // A lookup of two tables, stored once behind the view
        private const string Query = @"
            CREATE VIEW project_lookup WITH (ROW_STORE = true) AS
            SELECT p.ProjectKey, p.ProjectNumber, p.Name AS ProjectName, c.Name AS CompanyName, p.CompanyId
            FROM projects p
            LEFT JOIN companies c ON c.CompanyId = p.CompanyId;

            INSERT INTO output
            SELECT u.UserKey, u.FirstName, l.ProjectNumber, l.ProjectName, l.CompanyName
            FROM users u
            LEFT JOIN project_lookup l ON l.CompanyId = u.CompanyId;";

        private void AssertRows()
        {
            var lookup =
                from project in Projects
                join company in Companies on project.CompanyId equals company.CompanyId into companies
                from company in companies.DefaultIfEmpty()
                select new { project.ProjectNumber, ProjectName = project.Name, CompanyName = company?.Name, project.CompanyId };
            AssertCurrentDataEqual(
                from user in Users
                join row in lookup on user.CompanyId equals row.CompanyId into rows
                from row in rows.DefaultIfEmpty()
                select new { user.UserKey, user.FirstName, ProjectNumber = row?.ProjectNumber, ProjectName = row?.ProjectName, CompanyName = row?.CompanyName });
        }

        [Theory]
        [InlineData(LateMaterializationMode.Auto)]
        [InlineData(LateMaterializationMode.ForceOn)]
        [InlineData(LateMaterializationMode.Placebo)]
        [InlineData(LateMaterializationMode.Off)]
        public async Task AViewMarkedForARowStoreGetsOne(LateMaterializationMode mode)
        {
            LateMaterialization = mode;
            GenerateData();
            await StartStream(Query);
            await WaitForUpdate();
            AssertRows();
            var graph = GetDiagnosticsGraph();
            int stores = graph.Nodes.Values.Count(x => x.DisplayName == "Store data columns");
            if (mode == LateMaterializationMode.Auto)
            {
                // Asked for by hand: placed though the lookup is small
                Assert.Equal(1, stores);
                Assert.Contains(graph.Edges, x => graph.Nodes[x.Source].DisplayName == "Projection" && graph.Nodes[x.Target].DisplayName == "Store data columns");
            }
            else if (mode == LateMaterializationMode.ForceOn)
            {
                Assert.True(stores >= 1);
            }
            else
            {
                Assert.Equal(0, stores);
            }

            GenerateUsers(20);
            GenerateProjects(5);
            await WaitForUpdate();
            AssertRows();

            DeleteUser(Users.First());
            await WaitForUpdate();
            AssertRows();

            await Crash();
            GenerateUsers(10);
            await WaitForUpdate();
            AssertRows();
        }

        [Fact]
        public async Task AMarkedViewReadTwiceGivesTheSameRows()
        {
            LateMaterialization = LateMaterializationMode.Auto;
            GenerateData();
            await StartStream(@"
                CREATE VIEW project_lookup WITH (ROW_STORE = true) AS
                SELECT p.ProjectKey, p.ProjectNumber, p.Name AS ProjectName, p.CompanyId
                FROM projects p;

                INSERT INTO output
                SELECT a.ProjectKey, a.ProjectName, b.ProjectNumber
                FROM project_lookup a
                INNER JOIN project_lookup b ON b.ProjectKey = a.ProjectKey;");
            await WaitForUpdate();
            AssertCurrentDataEqual(Projects.Select(x => new { x.ProjectKey, ProjectName = x.Name, x.ProjectNumber }));
            var graph = GetDiagnosticsGraph();
            // One table behind the view: its source holds the store
            Assert.DoesNotContain(graph.Nodes.Values, x => x.DisplayName == "Store data columns");
            Assert.Contains(graph.Nodes.Values, x => x.DisplayName == "Fetch required columns");

            GenerateProjects(10);
            await WaitForUpdate();
            AssertCurrentDataEqual(Projects.Select(x => new { x.ProjectKey, ProjectName = x.Name, x.ProjectNumber }));

            await Crash();
            GenerateProjects(5);
            await WaitForUpdate();
            AssertCurrentDataEqual(Projects.Select(x => new { x.ProjectKey, ProjectName = x.Name, x.ProjectNumber }));
        }

        [Fact]
        public async Task TheSameViewWithoutTheOptionGetsNoStore()
        {
            LateMaterialization = LateMaterializationMode.Auto;
            GenerateData();
            await StartStream(Query.Replace(" WITH (ROW_STORE = true)", ""));
            await WaitForUpdate();
            AssertRows();
            Assert.DoesNotContain(GetDiagnosticsGraph().Nodes.Values, x => x.DisplayName == "Store data columns");
        }

        [Fact]
        public async Task ADeletedLookupRowLeavesItsJoinedRowsWithNulls()
        {
            LateMaterialization = LateMaterializationMode.Auto;
            GenerateData();
            await StartStream(Query);
            await WaitForUpdate();
            AssertRows();
            Assert.Contains(GetDiagnosticsGraph().Nodes.Values, x => x.DisplayName == "Store data columns");

            // Every project of one company goes, its users lose their match
            var company = Projects.First().CompanyId;
            foreach (var project in Projects.Where(x => x.CompanyId == company).ToList())
            {
                DeleteProject(project);
            }
            await WaitForUpdate();
            AssertRows();

            await Crash();
            DeleteProject(Projects.First());
            GenerateUsers(5);
            await WaitForUpdate();
            AssertRows();
        }
    }
}
