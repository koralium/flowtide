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
using FlowtideDotNet.Substrait;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    public void ReplayingProposedPlacesRefusesAMinimumSavingUnderOne(int minimumSaving)
    {
        var plan = Chain();
        var (_, connectors, functions) = Analyze(plan);
        var decided = LateMaterializationPass.Decide(plan, connectors, functions, 1);
        Assert.NotEmpty(decided.ProposedAt);
        var copy = new SubstraitDeserializer().Deserialize(SubstraitSerializer.Serialize(plan));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            LateMaterializationPass.Decide(copy, connectors, functions, 1, decided, minimumSaving));
    }
}
