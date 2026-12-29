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

using FlowtideDotNet.AcceptanceTests.Entities;
using FlowtideDotNet.Core.Sources.Generic;

namespace FlowtideDotNet.Core.Tests.GenericDataTests
{
    public class GenericSourceWidenedReadTests
    {
        [Fact]
        public async Task AComputedColumnIsNotTheKeyTheSourceAdded()
        {
            var source = new TestDataSource(default);
            source.AddChange(new FlowtideGenericObject<User>("k1", new User { UserKey = 1, FirstName = "Ann" }, 1, false));

            var stream = new GenericDataTestStream<User>(source, nameof(AComputedColumnIsNotTheKeyTheSourceAdded));

            await stream.StartStream(@"
                CREATE TABLE users (UserKey, FirstName);

                INSERT INTO output
                SELECT
                    UserKey,
                    FirstName,
                    FirstName || 'x' AS Tagged
                FROM users
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { UserKey = 1, FirstName = "Ann", Tagged = "Annx" } });
        }

        [Fact]
        public async Task TheGenericSourceKeepsItsColumnsInARowStore()
        {
            var source = new TestDataSource(TimeSpan.FromMilliseconds(1));
            source.AddChange(new FlowtideGenericObject<User>("k1", new User { UserKey = 1, FirstName = "Ann", LastName = "A" }, 1, false));
            source.AddChange(new FlowtideGenericObject<User>("k2", new User { UserKey = 2, FirstName = "Bo", LastName = "B" }, 2, false));

            var stream = new GenericDataTestStream<User>(source, nameof(TheGenericSourceKeepsItsColumnsInARowStore))
            {
                LateMaterialization = Core.Engine.LateMaterializationMode.ForceOn
            };

            await stream.StartStream(@"
                INSERT INTO output
                SELECT UserKey, FirstName, LastName
                FROM users
            ");
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { UserKey = 1, FirstName = "Ann", LastName = "A" }, new { UserKey = 2, FirstName = "Bo", LastName = "B" } });
            Assert.Contains(stream.GetDiagnosticsGraph().Nodes.Values, x => x.DisplayName == "Fetch required columns");

            source.AddChange(new FlowtideGenericObject<User>("k1", new User { UserKey = 1, FirstName = "Ann", LastName = "changed" }, 3, false));
            source.AddChange(new FlowtideGenericObject<User>("k2", null, 4, true));
            await stream.WaitForUpdate();

            stream.AssertCurrentDataEqual(new[] { new { UserKey = 1, FirstName = "Ann", LastName = "changed" } });
        }
    }
}
