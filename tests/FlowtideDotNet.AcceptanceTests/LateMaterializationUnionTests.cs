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
    public class LateMaterializationUnionTests : FlowtideAcceptanceBase
    {
        public LateMaterializationUnionTests(ITestOutputHelper testOutputHelper) : base(testOutputHelper)
        {
        }

        // User rows, and order rows with null texts
        private const string Query = @"
            CREATE VIEW lines AS
            SELECT u.UserKey AS RowId, u.FirstName, u.LastName, u.CompanyId
            FROM users u;

            CREATE VIEW helper_rows AS
            SELECT o.OrderKey + 1000000 AS RowId, CAST(NULL AS STRING) AS FirstName, CAST(NULL AS STRING) AS LastName, CAST(NULL AS STRING) AS CompanyId
            FROM orders o;

            CREATE VIEW all_rows AS
            SELECT * FROM lines
            UNION ALL
            SELECT * FROM helper_rows;

            INSERT INTO output
            SELECT a.RowId, a.FirstName, a.LastName, c.Name
            FROM all_rows a
            LEFT JOIN companies c ON c.CompanyId = a.CompanyId;";

        private void AssertRows()
        {
            var lines =
                from user in Users
                join company in Companies on user.CompanyId equals company.CompanyId into companies
                from company in companies.DefaultIfEmpty()
                select new { RowId = (long)user.UserKey, user.FirstName, user.LastName, Name = company?.Name };
            var helpers = Orders.Select(x => new { RowId = (long)x.OrderKey + 1000000, FirstName = (string?)null, LastName = (string?)null, Name = (string?)null });
            AssertCurrentDataEqual(lines.Concat(helpers));
        }

        [Fact]
        public async Task RowsOfANullBranchPassAUnionAsNullReferences()
        {
            LateMaterialization = LateMaterializationMode.ForceOn;
            GenerateData();
            await StartStream(Query);
            await WaitForUpdate();
            AssertRows();
            if (!FlowtideDotNet.Core.Engine.LateMaterialization.LateMaterializationPass.OwnStoresOnlyForTests)
            {
                // The first fetch sits behind the union
                var graph = GetDiagnosticsGraph();
                Assert.DoesNotContain(graph.Edges, x => graph.Nodes[x.Source].DisplayName == "Fetch required columns" && graph.Nodes[x.Target].DisplayName == "Set(UnionAll)");
                Assert.Contains(graph.Edges, x => graph.Nodes[x.Source].DisplayName == "Fetch required columns" && graph.Nodes[x.Target].DisplayName == "Merge Join Bulk");
            }

            GenerateOrders(50);
            GenerateUsers(20);
            await WaitForCurrentData();
            AssertRows();

            DeleteOrder(Orders.First());
            DeleteUser(Users.First());
            await WaitForCurrentData();
            AssertRows();

            await Crash();
            GenerateOrders(20);
            await WaitForUpdate();
            AssertRows();
        }
    }
}
