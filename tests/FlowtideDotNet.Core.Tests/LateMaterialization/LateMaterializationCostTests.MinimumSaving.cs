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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Fact]
    public void ALowerMinimumSavingAdmitsAStoreTheDefaultDeclines()
    {
        var plan = FactWithALookup(false);
        var (plain, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var declined = Of(plain, "lookup");
        Assert.False(declined.Admitted);
        Assert.InRange(declined.Net, 1, LateMaterializationPass.DefaultMinimumSaving - 1);
        Assert.Contains($"under {LateMaterializationPass.DefaultMinimumSaving}", declined.Reason);

        var lower = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: (int)declined.Net);
        var admitted = Of(lower, "lookup");
        Assert.True(admitted.Admitted, admitted.Reason);
        // The estimate is the same, only the bar moved
        Assert.Equal(declined.Net, admitted.Net);

        var justAbove = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: (int)declined.Net + 1);
        Assert.False(Of(justAbove, "lookup").Admitted);
        Assert.Contains($"under {declined.Net + 1}", Of(justAbove, "lookup").Reason);
    }

    [Fact]
    public void AHigherMinimumSavingDeclinesAStoreTheDefaultAdmits()
    {
        var plan = FactWithALookup(true);
        var (plain, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        var admitted = Of(plain, "lookup");
        Assert.True(admitted.Admitted, admitted.Reason);

        var higher = LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: (int)admitted.Net + 1);
        Assert.False(Of(higher, "lookup").Admitted);
        // Deciding with places uses the same bar
        var decided = LateMaterializationPass.Decide(plan, connectors, functions, 1, (int)admitted.Net + 1);
        Assert.False(Of(decided, "lookup").Admitted);
        Assert.Empty(decided.Proposed);
    }

    [Theory]
    [InlineData(-1)]
    [InlineData(0)]
    public void AMinimumSavingUnderOneIsRefused(int minimumSaving)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new FlowtideBuilder("stream").SetLateMaterializationMinimumSaving(minimumSaving));
        var plan = FactWithALookup(false);
        var (_, connectors, functions) = Analyze(plan, sinkKeys: [0]);
        Assert.Throws<ArgumentOutOfRangeException>(() => { LateMaterializationPass.Analyze(plan, connectors, functions, 1, minimumSaving: minimumSaving); });
        Assert.Throws<ArgumentOutOfRangeException>(() => { LateMaterializationPass.Decide(plan, connectors, functions, 1, minimumSaving); });
    }
}
