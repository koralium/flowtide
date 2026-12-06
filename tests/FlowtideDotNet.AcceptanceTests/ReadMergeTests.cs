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

using FlowtideDotNet.Core.Optimizer;
using Xunit.Abstractions;

namespace FlowtideDotNet.AcceptanceTests
{
    [Collection("Acceptance tests")]
    public class ReadMergeTests : FlowtideAcceptanceBase
    {
        public ReadMergeTests(ITestOutputHelper testOutputHelper) : base(testOutputHelper)
        {
        }

        private static PlanOptimizerSettings Settings(bool oneReadPerTable) => new PlanOptimizerSettings() { OneReadPerTable = oneReadPerTable };

        // The order key at a part of the generated orders
        private long KeyAt(double part)
        {
            var keys = Orders.Select(x => x.OrderKey).OrderBy(x => x).ToList();
            return keys[(int)(keys.Count * part)];
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ASelfJoinWithAFilterPerSideGivesTheSameRows(bool oneReadPerTable)
        {
            GenerateData(500);
            long low = KeyAt(0.3);
            long high = KeyAt(0.6);
            await StartStream($@"
                INSERT INTO output
                SELECT a.OrderKey, b.OrderKey AS other
                FROM orders a
                JOIN orders b ON a.UserKey = b.UserKey
                WHERE a.OrderKey < {low} AND b.OrderKey >= {high};", planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            var expected = (
                from a in Orders
                join b in Orders on a.UserKey equals b.UserKey
                where a.OrderKey < low && b.OrderKey >= high
                select new { a.OrderKey, other = b.OrderKey }).ToList();
            Assert.NotEmpty(expected);
            AssertCurrentDataEqual(expected);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task AUnionOfTwoFilteredReadsFollowsChangesAndDeletes(bool oneReadPerTable)
        {
            GenerateData(300);
            long low = KeyAt(0.3);
            long high = KeyAt(0.6);
            await StartStream($@"
                INSERT INTO output
                SELECT OrderKey, UserKey FROM orders WHERE OrderKey < {high}
                UNION ALL
                SELECT OrderKey, UserKey FROM orders WHERE OrderKey >= {low};", planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            void Check() => AssertCurrentDataEqual(
                Orders.Where(x => x.OrderKey < high).Select(x => new { x.OrderKey, x.UserKey })
                .Concat(Orders.Where(x => x.OrderKey >= low).Select(x => new { x.OrderKey, x.UserKey })));
            Check();

            // New rows, a delete both places see, one only the first
            GenerateData(100);
            DeleteOrder(Orders.First(x => x.OrderKey >= low && x.OrderKey < high));
            DeleteOrder(Orders.First(x => x.OrderKey < low));
            await WaitForUpdate();
            Check();
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task AFilteredAndAnUnfilteredReadOfOneTable(bool oneReadPerTable)
        {
            GenerateData(300);
            long middle = KeyAt(0.5);
            await StartStream($@"
                INSERT INTO output
                SELECT a.OrderKey, b.UserKey
                FROM orders a
                LEFT JOIN orders b ON a.OrderKey = b.OrderKey AND b.OrderKey < {middle};", planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            AssertCurrentDataEqual(
                from a in Orders
                join b in Orders.Where(x => x.OrderKey < middle) on a.OrderKey equals b.OrderKey into joined
                from b in joined.DefaultIfEmpty()
                select new { a.OrderKey, UserKey = b?.UserKey });
        }

        // A filter counts a positive integer as true, or does not
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task AnIntegerFilterKeepsItsRowsBesideAnotherFilter(bool oneReadPerTable)
        {
            GenerateData(300);
            await StartStream(@"
                INSERT INTO output
                SELECT UserKey FROM users WHERE Visits
                UNION ALL
                SELECT UserKey FROM users WHERE Active;", planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            Assert.Contains(Users, x => x.Visits > 0 && !x.Active);
            AssertCurrentDataEqual(
                Users.Where(x => x.Visits > 0).Select(x => new { x.UserKey })
                .Concat(Users.Where(x => x.Active).Select(x => new { x.UserKey })));
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ThreeReadsWithDifferentColumns(bool oneReadPerTable)
        {
            GenerateData(300);
            await StartStream(@"
                INSERT INTO output
                SELECT u.UserKey, u.FirstName, m.LastName, c.CompanyId
                FROM users u
                LEFT JOIN users m ON u.ManagerKey = m.UserKey
                LEFT JOIN users c ON u.UserKey = c.UserKey AND c.CompanyId IS NOT NULL;", planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            AssertCurrentDataEqual(
                from u in Users
                join m in Users on u.ManagerKey equals m.UserKey into managers
                from m in managers.DefaultIfEmpty()
                join c in Users.Where(x => x.CompanyId != null) on u.UserKey equals c.UserKey into companies
                from c in companies.DefaultIfEmpty()
                select new { u.UserKey, u.FirstName, LastName = m?.LastName, CompanyId = c?.CompanyId });
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task NeitherPlaceTakesTheTablesKey(bool oneReadPerTable)
        {
            // The source adds the key behind the columns the places take
            GenerateData(100);
            await StartStream(@"
                INSERT INTO output
                SELECT a.FirstName, b.LastName
                FROM users a
                JOIN users b ON a.CompanyId = b.CompanyId
                WHERE a.Active = true AND b.Visits > 2;", planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            AssertCurrentDataEqual(
                from a in Users
                join b in Users on a.CompanyId equals b.CompanyId
                where a.Active && b.Visits > 2
                select new { a.FirstName, b.LastName });
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ARowThatChangesMovesBetweenThePlaces(bool oneReadPerTable)
        {
            GenerateData(300);
            var users = Orders.Select(x => x.UserKey).Distinct().OrderBy(x => x).ToList();
            int low = users[users.Count / 3];
            int high = users[users.Count * 2 / 3];
            // Two places, the users between low and high in neither
            await StartStream($@"
                INSERT INTO output
                SELECT OrderKey, UserKey, 1 AS place FROM orders WHERE UserKey < {low}
                UNION ALL
                SELECT OrderKey, UserKey, 2 AS place FROM orders WHERE UserKey >= {high};", planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            void Check() => AssertCurrentDataEqual(
                Orders.Where(x => x.UserKey < low).Select(x => new { x.OrderKey, x.UserKey, place = 1 })
                .Concat(Orders.Where(x => x.UserKey >= high).Select(x => new { x.OrderKey, x.UserKey, place = 2 })));
            Check();

            // From the first place to the second
            var moved = Orders.First(x => x.UserKey < low);
            moved.UserKey = high;
            AddOrUpdateOrder(moved);
            // Out of every place, and from none into one
            var leaves = Orders.First(x => x.UserKey >= high && x.OrderKey != moved.OrderKey);
            leaves.UserKey = low;
            AddOrUpdateOrder(leaves);
            var enters = Orders.First(x => x.UserKey >= low && x.UserKey < high && x.OrderKey != leaves.OrderKey);
            enters.UserKey = low - 1;
            AddOrUpdateOrder(enters);
            await WaitForUpdate();
            Check();
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ARowWithANullIsInNeitherPlace(bool oneReadPerTable)
        {
            GenerateData(300);
            Assert.Contains(Users, x => x.Visits == null);
            await StartStream(@"
                INSERT INTO output
                SELECT UserKey, 1 AS place FROM users WHERE Visits > 3
                UNION ALL
                SELECT UserKey, 2 AS place FROM users WHERE NOT (Visits > 3);", planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            AssertCurrentDataEqual(
                Users.Where(x => x.Visits > 3).Select(x => new { x.UserKey, place = 1 })
                .Concat(Users.Where(x => x.Visits <= 3).Select(x => new { x.UserKey, place = 2 })));
        }

        [Fact]
        public async Task ASelfJoinInPartitions()
        {
            GenerateData(500);
            long low = KeyAt(0.3);
            long high = KeyAt(0.6);
            await StartStream($@"
                INSERT INTO output
                SELECT a.OrderKey, b.OrderKey AS other
                FROM orders a
                JOIN orders b ON a.UserKey = b.UserKey
                WHERE a.OrderKey < {low} AND b.OrderKey >= {high};", parallelism: 2, planOptimizerSettings: new PlanOptimizerSettings() { OneReadPerTable = true, Parallelization = 2 });
            await WaitForUpdate();

            AssertCurrentDataEqual(
                from a in Orders
                join b in Orders on a.UserKey equals b.UserKey
                where a.OrderKey < low && b.OrderKey >= high
                select new { a.OrderKey, other = b.OrderKey });
        }

        private const string UnionOfOneTable = @"
            INSERT INTO output
            SELECT o.orderkey AS k, u.firstName, u.lastName, u.nullableString, u.trimmableNullableString
            FROM orders o
            INNER JOIN users u ON o.userkey = u.userkey
            UNION ALL
            SELECT u.userkey AS k, m.firstName, m.lastName, m.nullableString, m.trimmableNullableString
            FROM users u
            INNER JOIN users m ON u.managerKey = m.userkey";

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task BothBranchesOfAUnionTakeTheirColumnsFromOneStore(bool oneReadPerTable)
        {
            LateMaterialization = FlowtideDotNet.Core.Engine.LateMaterializationMode.Auto;
            GenerateData(300);
            await StartStream(UnionOfOneTable, planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            AssertCurrentDataEqual(
                (from o in Orders
                 join u in Users on o.UserKey equals u.UserKey
                 select new { k = (long)o.OrderKey, u.FirstName, u.LastName, u.NullableString, u.TrimmableNullableString })
                .Concat(
                 from u in Users
                 join m in Users on u.ManagerKey equals m.UserKey
                 select new { k = (long)u.UserKey, m.FirstName, m.LastName, m.NullableString, m.TrimmableNullableString }));

            var report = LateMaterializationReport!;
            var hosts = report.Hosts.Where(x => x.Table == "users").ToList();
            if (oneReadPerTable)
            {
                // One read of users, its store behind both joins
                var users = Assert.Single(hosts);
                Assert.True(users.Admitted, users.Reason);
                Assert.Equal(2, users.Copies);
                var carried = Assert.Single(report.Unions);
                Assert.Equal(new[] { 1, 2, 3, 4 }, carried.Value);
            }
            else
            {
                // A read per place: no store saves enough alone
                Assert.Equal(3, hosts.Count);
                Assert.Equal(0, report.Admitted);
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task AUnionOfTwoPlacesKeepsTheReferenceUntilItsJoin(bool oneReadPerTable)
        {
            LateMaterialization = FlowtideDotNet.Core.Engine.LateMaterializationMode.ForceOn;
            GenerateData(300);
            await StartStream(@"
                CREATE VIEW people AS
                SELECT UserKey, FirstName, LastName FROM users WHERE Visits > 2
                UNION ALL
                SELECT UserKey, FirstName, LastName FROM users WHERE Visits <= 2;

                INSERT INTO output
                SELECT o.OrderKey, p.UserKey, p.FirstName, p.LastName
                FROM people p INNER JOIN orders o ON p.UserKey = o.UserKey;",
                planOptimizerSettings: Settings(oneReadPerTable));
            await WaitForUpdate();

            AssertCurrentDataEqual(
                from user in Users.Where(x => x.Visits > 2 || x.Visits <= 2)
                join order in Orders on user.UserKey equals order.UserKey
                select new { order.OrderKey, user.UserKey, user.FirstName, user.LastName });

            if (oneReadPerTable)
            {
                var graph = GetDiagnosticsGraph();
                Assert.Contains(graph.Nodes.Values, x => x.DisplayName == "Set(UnionAll)");
                Assert.DoesNotContain(graph.Edges, x => graph.Nodes[x.Source].DisplayName == "Fetch required columns" && graph.Nodes[x.Target].DisplayName == "Set(UnionAll)");
                Assert.Contains(graph.Nodes.Values, x => x.DisplayName == "Fetch required columns");
            }
        }
    }
}
