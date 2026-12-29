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
    public class RowStoreViewOptionCombinationTests : FlowtideAcceptanceBase
    {
        public RowStoreViewOptionCombinationTests(ITestOutputHelper testOutputHelper) : base(testOutputHelper)
        {
        }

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

        // Both options on one view: the store must still be placed
        [Fact]
        public async Task ABufferedViewMarkedForARowStoreGetsOne()
        {
            LateMaterialization = LateMaterializationMode.Auto;
            GenerateData();
            await StartStream(@"
                CREATE VIEW project_lookup WITH (ROW_STORE = true, BUFFERED = true) AS
                SELECT p.ProjectKey, p.ProjectNumber, p.Name AS ProjectName, c.Name AS CompanyName, p.CompanyId
                FROM projects p
                LEFT JOIN companies c ON c.CompanyId = p.CompanyId;

                INSERT INTO output
                SELECT u.UserKey, u.FirstName, l.ProjectNumber, l.ProjectName, l.CompanyName
                FROM users u
                LEFT JOIN project_lookup l ON l.CompanyId = u.CompanyId;");
            await WaitForUpdate();
            AssertRows();
            var graph = GetDiagnosticsGraph();
            int stores = graph.Nodes.Values.Count(x => x.DisplayName == "Store data columns");
            Assert.Equal(1, stores);
        }

        // A changed lookup row reaches every joined row
        [Fact]
        public async Task AChangedLookupRowReachesTheJoinedRows()
        {
            LateMaterialization = LateMaterializationMode.Auto;
            GenerateData();
            await StartStream(@"
                CREATE VIEW project_lookup WITH (ROW_STORE = true) AS
                SELECT p.ProjectKey, p.ProjectNumber, p.Name AS ProjectName, c.Name AS CompanyName, p.CompanyId
                FROM projects p
                LEFT JOIN companies c ON c.CompanyId = p.CompanyId;

                INSERT INTO output
                SELECT u.UserKey, u.FirstName, l.ProjectNumber, l.ProjectName, l.CompanyName
                FROM users u
                LEFT JOIN project_lookup l ON l.CompanyId = u.CompanyId;");
            await WaitForUpdate();
            AssertRows();
            var graph = GetDiagnosticsGraph();
            Assert.Equal(1, graph.Nodes.Values.Count(x => x.DisplayName == "Store data columns"));

            var project = Projects.First();
            AddOrUpdateProject(new Entities.Project() { ProjectKey = project.ProjectKey, CompanyId = project.CompanyId, ProjectNumber = project.ProjectNumber, Name = "renamed" });
            await WaitForUpdate();
            AssertRows();

            var company = Companies.First();
            AddOrUpdateCompany(new Entities.Company() { CompanyId = company.CompanyId, Name = "renamed company" });
            await WaitForUpdate();
            AssertRows();

            await Crash();
            project = Projects.Last();
            AddOrUpdateProject(new Entities.Project() { ProjectKey = project.ProjectKey, CompanyId = "moved", ProjectNumber = project.ProjectNumber, Name = project.Name });
            await WaitForUpdate();
            AssertRows();
        }

        [Fact]
        public async Task ADistributedViewMarkedForARowStoreIsRefused()
        {
            GenerateData();
            var ex = await Assert.ThrowsAnyAsync<Exception>(() => StartStream(@"
                CREATE VIEW project_lookup WITH (DISTRIBUTED = true, SCATTER_BY = CompanyId, PARTITION_COUNT = 2, ROW_STORE = true) AS
                SELECT p.ProjectKey, p.ProjectNumber, p.Name AS ProjectName, p.CompanyId
                FROM projects p;

                INSERT INTO output
                SELECT ProjectKey FROM project_lookup WITH (PARTITION_ID = 0);"));
            Assert.Contains("ROW_STORE cannot be combined with DISTRIBUTED", ex.ToString());
        }

        [Fact]
        public async Task AViewThatReadsOnePartitionCanBeMarked()
        {
            LateMaterialization = LateMaterializationMode.Auto;
            GenerateData();
            await StartStream(@"
                CREATE VIEW project_lookup WITH (DISTRIBUTED = true, SCATTER_BY = CompanyId, PARTITION_COUNT = 2) AS
                SELECT p.ProjectKey, p.ProjectNumber, p.Name AS ProjectName, p.CompanyId
                FROM projects p;

                CREATE VIEW part0 WITH (ROW_STORE = true) AS SELECT * FROM project_lookup WITH (PARTITION_ID = 0);
                CREATE VIEW part1 WITH (ROW_STORE = true) AS SELECT * FROM project_lookup WITH (PARTITION_ID = 1);

                INSERT INTO output
                SELECT u.UserKey, l.ProjectNumber, l.ProjectName
                FROM users u
                INNER JOIN part0 l ON l.CompanyId = u.CompanyId
                UNION ALL
                SELECT u.UserKey, l.ProjectNumber, l.ProjectName
                FROM users u
                INNER JOIN part1 l ON l.CompanyId = u.CompanyId;");
            await WaitForUpdate();
            void Rows() => AssertCurrentDataEqual(
                from user in Users
                join project in Projects on user.CompanyId equals project.CompanyId
                select new { user.UserKey, project.ProjectNumber, ProjectName = project.Name });
            Rows();
            // One store behind each partition's view
            Assert.Equal(2, GetDiagnosticsGraph().Nodes.Values.Count(x => x.DisplayName == "Store data columns"));

            GenerateUsers(10);
            GenerateProjects(5);
            await WaitForCurrentData();
            Rows();
        }
    }
}
