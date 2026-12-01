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
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class RowStorePlaceHashTests
{
    // The same plan, with or without a place
    private static Plan Planned(bool place)
    {
        var plan = FilterAndProject(false);
        if (place)
        {
            var write = (WriteRelation)plan.Relations[0];
            write.Input = new StoreDataColumnsRelation() { Input = write.Input };
        }
        return plan;
    }

    private static async Task<string> HashOf(LateMaterializationMode mode, bool place)
    {
        await using var stream = new DifferentialStream(() => Planned(place), builder => builder.SetLateMaterialization(mode).SetVersionParts([(null, true)]), Table("t", Row(1, 5, "a", "x")));
        await stream.StartAsync();
        var context = typeof(Base.Engine.DataflowStream).GetField("streamContext", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stream.Stream)!;
        return ((Base.Engine.Internal.StateMachine.StreamContext)context)._streamVersionInformation!.Hash;
    }

    // The place is taken out, the running plan is the same
    [Theory]
    [InlineData(LateMaterializationMode.Off)]
    [InlineData(LateMaterializationMode.Placebo)]
    public async Task APlaceThatGetsNoStoreKeepsThePlanHash(LateMaterializationMode mode)
    {
        Assert.Equal(await HashOf(mode, false), await HashOf(mode, true));
    }
}
