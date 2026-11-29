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

using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using System.Threading.Tasks.Dataflow;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private sealed class SinksThatCountKeyQuestions : RegexConnectorSinkFactory
    {
        public int Asked;
        public bool Fails;

        public SinksThatCountKeyQuestions() : base("*") { }

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSink();

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);

        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation)
        {
            Interlocked.Increment(ref Asked);
            if (Fails)
            {
                throw new RowStoreKeyLookupException("no answer", new TimeoutException());
            }
            return [0];
        }
    }

    [Fact]
    public async Task OffAsksNoSinkForItsRowStoreKeys()
    {
        var sinks = new SinksThatCountKeyQuestions();
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(sinks);
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("keys-off-" + Guid.NewGuid().ToString("N"))
            .AddPlan(Write(FourJoins(Wide("fact", 8)), 13), false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(LateMaterializationMode.Off)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage });

        await using var stream = builder.Build();

        Assert.Equal(0, sinks.Asked);
    }

    [Theory]
    [InlineData(LateMaterializationMode.Auto)]
    [InlineData(LateMaterializationMode.ForceOn)]
    [InlineData(LateMaterializationMode.Placebo)]
    public void AKeyLookupThatFailsFailsTheBuild(LateMaterializationMode mode)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(new SinksThatCountKeyQuestions() { Fails = true });
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("lookup-fails-" + Guid.NewGuid().ToString("N"))
            .AddPlan(Write(FourJoins(Wide("fact", 8)), 13), false)
            .AddConnectorManager(connectors)
            .SetLateMaterialization(mode)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage });

        Assert.Throws<RowStoreKeyLookupException>(() => builder.Build());
    }
}
