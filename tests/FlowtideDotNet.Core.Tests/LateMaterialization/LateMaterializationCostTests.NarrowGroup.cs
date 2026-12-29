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
using FlowtideDotNet.Substrait.Type;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void AnAllIntegerPayloadCanPayForOneSharedReference()
    {
        var plan = Write(Wide("fact", 24, new Int64Type()), 25);
        var (report, connectors, functions) = Analyze(plan, sinkKeys: [0]);

        var fact = Of(report, "fact");
        Assert.True(fact.Admitted, fact.Reason);
        Assert.Equal(24 * 8, fact.Saving);
        Assert.Equal(8 + (8 + 8 + 8) + 16, fact.Cost);
        Assert.Equal(144, fact.Net);
        Assert.Equal(1, LateMaterializationPass.Run(plan, connectors, functions, 1, report.Selection()));
    }
}
