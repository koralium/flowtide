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
    public class FastGrowingTableOptionTests : FlowtideAcceptanceBase
    {
        public FastGrowingTableOptionTests(ITestOutputHelper testOutputHelper) : base(testOutputHelper)
        {
        }

        // Users with their company, then with its projects
        private static string Query(string option) => $@"
            INSERT INTO output
            SELECT u.UserKey, c.Name, p.ProjectNumber
            FROM users u {option}
            LEFT JOIN companies c ON c.CompanyId = u.CompanyId
            LEFT JOIN projects p ON p.CompanyId = u.CompanyId;";

        private void AssertRows()
        {
            AssertCurrentDataEqual(
                from user in Users
                join company in Companies on user.CompanyId equals company.CompanyId into companies
                from company in companies.DefaultIfEmpty()
                join project in Projects on user.CompanyId equals project.CompanyId into projects
                from project in projects.DefaultIfEmpty()
                select new { user.UserKey, Name = company?.Name, ProjectNumber = project?.ProjectNumber });
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ALookupOfAFastGrowingTableIsStored(bool marked)
        {
            LateMaterialization = LateMaterializationMode.Auto;
            // Two joins in a row, the second keeps rows
            MultiJoinMaxInputs = 0;
            GenerateData();
            await StartStream(Query(marked ? "WITH (FAST_GROWING = true)" : ""));
            await WaitForUpdate();
            AssertRows();
            // One small text: stored only where it is repeated
            bool fetches = GetDiagnosticsGraph().Nodes.Values.Any(x => x.DisplayName == "Fetch required columns");
            if (!FlowtideDotNet.Core.Engine.LateMaterialization.LateMaterializationPass.OwnStoresOnlyForTests)
            {
                Assert.Equal(marked, fetches);
            }

            GenerateUsers(20);
            AddOrUpdateCompany(new Entities.Company() { CompanyId = Companies.First().CompanyId, Name = "renamed" });
            await WaitForCurrentData();
            AssertRows();

            await Crash();
            DeleteUser(Users.First());
            await WaitForUpdate();
            AssertRows();
        }
    }
}
