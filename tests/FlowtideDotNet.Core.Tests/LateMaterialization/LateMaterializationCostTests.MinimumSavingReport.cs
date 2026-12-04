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

using FlowtideDotNet.Core.Engine.LateMaterialization;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void TheLogReportsAnOwnStoresNetSavingForTuning()
    {
        var report = new LateMaterializationReport();
        report.MidPlan.Add(new MidPlanCandidate()
        {
            Producer = "ProjectRelation",
            Columns = 2,
            Positions = [1, 2],
            Saving = 100,
            Cost = 27,
            Admitted = true
        });

        Assert.Contains("net 73 bytes per row", report.ToString());
    }
}
