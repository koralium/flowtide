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
using FlowtideDotNet.Core.Engine.Distributed;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Storage.StateManager;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(LateMaterializationMode.Off, false)]
    [InlineData(LateMaterializationMode.Placebo, false)]
    [InlineData(LateMaterializationMode.Off, true)]
    [InlineData(LateMaterializationMode.Placebo, true)]
    public async Task DistributedSettingsPermitStorageWithoutRowStores(LateMaterializationMode mode, bool optimize)
    {
        var settings = new PlanOptimizerSettings() { LateMaterialization = mode };
        FlowtideBuilder? childBuilder = null;
        await using var stream = new DistributedStreamBuilder("distributed-settings-" + Guid.NewGuid().ToString("N"))
            .AddPlan(() => Write(FourJoins(Wide("fact", 8)), 13), optimize, settings)
            .AddConnectorManager((_, _) =>
            {
                var connectors = new ConnectorManager();
                connectors.AddSource(new RunnableSources());
                connectors.AddSink(new RunnableSinks());
                return connectors;
            })
            .WithStateOptionsFactory((_, _) => new StateManagerOptions())
            .ConfigureSubstream((_, child) => childBuilder = child)
            .Build();

        Assert.Equal(mode, childBuilder!.OptimizerSettings.LateMaterialization);
        Assert.Single(stream.Substreams);
        Assert.All(stream.Substreams.Values, substream =>
            Assert.DoesNotContain(substream.GetDiagnosticsGraph().Nodes.Values,
                node => node.DisplayName == "Fetch required columns"));
    }
}
