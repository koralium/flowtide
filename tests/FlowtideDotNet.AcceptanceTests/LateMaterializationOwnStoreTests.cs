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
    public class LateMaterializationOwnStoreTests : FlowtideAcceptanceBase
    {
        public LateMaterializationOwnStoreTests(ITestOutputHelper testOutputHelper) : base(testOutputHelper)
        {
        }

        private void AssertLists()
        {
            AssertCurrentDataEqual(
                from list in Orders.GroupBy(x => x.UserKey)
                join user in Users on list.Key equals user.UserKey
                select new { UserKey = list.Key, Orders = list.Select(x => x.OrderKey).OrderBy(x => x).ToList(), user.FirstName });
        }

        [Fact]
        public async Task AFinishedListIsStoredWholeAndFetchedInItsOrder()
        {
            LateMaterialization = LateMaterializationMode.ForceOn;
            MultiJoinMaxInputs = 0;
            GenerateData();
            await StartStream(@"
                INSERT INTO output
                SELECT u.userkey, l.orderkeys, u2.firstName
                FROM (SELECT userkey, list_agg(orderkey) AS orderkeys FROM orders GROUP BY userkey) l
                INNER JOIN users u ON l.userkey = u.userkey
                INNER JOIN users u2 ON u.userkey = u2.userkey
                ");
            await WaitForUpdate();
            AssertLists();
            var graph = GetDiagnosticsGraph();
            Assert.Contains(graph.Edges, x => graph.Nodes[x.Source].DisplayName == "Aggregation" && graph.Nodes[x.Target].DisplayName == "Store data columns");
            Assert.Contains(graph.Nodes.Values, x => x.DisplayName == "Fetch required columns");

            GenerateOrders(50);
            await WaitForUpdate();
            AssertLists();

            var removed = Orders.First();
            DeleteOrder(removed);
            await WaitForUpdate();
            AssertLists();

            await Crash();
            GenerateOrders(20);
            await WaitForUpdate();
            AssertLists();
        }
    }
}
