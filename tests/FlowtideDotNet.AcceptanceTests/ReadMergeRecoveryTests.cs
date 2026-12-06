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
using FlowtideDotNet.Core.Optimizer;
using Xunit.Abstractions;

namespace FlowtideDotNet.AcceptanceTests
{
    [Collection("Acceptance tests")]
    public class ReadMergeRecoveryTests : FlowtideAcceptanceBase
    {
        public ReadMergeRecoveryTests(ITestOutputHelper testOutputHelper) : base(testOutputHelper)
        {
        }

        [Theory]
        [InlineData(true, LateMaterializationMode.Off)]
        [InlineData(false, LateMaterializationMode.Off)]
        [InlineData(true, LateMaterializationMode.ForceOn)]
        [InlineData(false, LateMaterializationMode.ForceOn)]
        public async Task ARowMovesThroughBothPlacesAcrossRecovery(bool oneReadPerTable, LateMaterializationMode mode)
        {
            LateMaterialization = mode;
            AllowFailureAndRecover();
            GenerateData(50);
            var user = Users.First();
            user.Active = false;
            user.Visits = 0;
            AddOrUpdateUser(user);

            await StartStream(@"
                CREATE VIEW places AS
                SELECT UserKey, FirstName, LastName, CompanyId, 1 AS place
                FROM users WHERE Active = true
                UNION ALL
                SELECT UserKey, FirstName, LastName, CompanyId, 2 AS place
                FROM users WHERE Visits > 3;

                INSERT INTO output
                SELECT p.UserKey, p.FirstName, p.LastName, p.place, c.Name
                FROM places p
                LEFT JOIN companies c ON p.CompanyId = c.CompanyId;",
                planOptimizerSettings: new PlanOptimizerSettings { OneReadPerTable = oneReadPerTable });
            await WaitForUpdate();

            void Check()
            {
                var branches = Users.Where(x => x.Active).Select(x => new { User = x, place = 1 })
                    .Concat(Users.Where(x => x.Visits > 3).Select(x => new { User = x, place = 2 }));
                AssertCurrentDataEqual(
                    from branch in branches
                    join company in Companies on branch.User.CompanyId equals company.CompanyId into matches
                    from company in matches.DefaultIfEmpty()
                    select new { branch.User.UserKey, branch.User.FirstName, branch.User.LastName, branch.place, Name = company?.Name });
            }

            Check();
            if (mode == LateMaterializationMode.ForceOn && !Core.Engine.LateMaterialization.LateMaterializationPass.OwnStoresOnlyForTests)
            {
                Assert.Contains(GetDiagnosticsGraph().Nodes.Values, x => x.DisplayName == "Fetch required columns");
            }

            int change = 0;
            async Task Move(bool active, int visits)
            {
                user.Active = active;
                user.Visits = visits;
                user.FirstName = $"membership-{++change}";
                AddOrUpdateUser(user);
                await WaitForUpdate();
                Check();
            }

            await Move(true, 0);
            await Move(true, 5);
            await WaitForCheckpointsToSettle();
            long checkpoint = SinkLastCheckpointDoneVersion;
            Assert.True(checkpoint >= 0);
            await Crash();
            await Move(false, 5);
            Assert.True(SinkLastCheckpointDoneVersion > checkpoint);
            await Move(false, 0);

            await Move(true, 0);
            await Move(true, 5);
            await Move(false, 5);
            await Move(false, 0);
        }
    }
}
