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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Core.Tests.LateMaterialization.Differential;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private sealed class KeyedRunnableSources : RegexConnectorSourceFactory
    {
        public KeyedRunnableSources() : base("*") { }

        public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSource(readRelation, new DifferentialTable(readRelation.NamedTable.DotSeperated, readRelation.BaseSchema.Names.Count), functionsRegister);

        public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            => new("test", readRelation.NamedTable.DotSeperated, default);

        public override IReadOnlyList<string>? GetRowStoreKeyColumns(ReadRelation readRelation) => ["k"];
    }

    private sealed class KeyedRunnableSinks : RegexConnectorSinkFactory
    {
        public KeyedRunnableSinks() : base("*") { }

        public override IReadOnlyList<int>? GetRowStoreFetchKeyColumns(WriteRelation writeRelation) => [0];

        public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            => new DifferentialSink();

        public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            => new("test", writeRelation.NamedObject.DotSeperated, default);
    }

    private static async Task<LateMaterializationReport> BuiltWithBudget(Plan plan, PlanOptimizerSettings settings)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedRunnableSources());
        connectors.AddSink(new KeyedRunnableSinks());
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("trial-budget-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false, settings)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 1000, MinCachePageCount = 1000 });
        await using var stream = builder.Build();
        return builder.LateMaterializationReport!;
    }

    [Fact]
    public async Task TheTrialBudgetGivenWithAPlanReachesTheDecision()
    {
        // The default places the lookup's store of its own
        var byDefault = await BuiltWithBudget(RowsBeside(SumBy(1, 3, 4, 5)), new PlanOptimizerSettings());
        Assert.Single(byDefault.Proposed);

        // Zero from the settings tries none
        var none = await BuiltWithBudget(RowsBeside(SumBy(1, 3, 4, 5)), new PlanOptimizerSettings() { LateMaterializationTrialBudget = 0 });
        Assert.Empty(none.Proposed);
    }

    [Fact]
    public async Task TheTrialBudgetSetOnABuilderWithItsPlanReachesTheDecision()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new KeyedRunnableSources());
        connectors.AddSink(new KeyedRunnableSinks());
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = new FlowtideBuilder("trial-budget-set-" + Guid.NewGuid().ToString("N"))
            .AddPlan(RowsBeside(SumBy(1, 3, 4, 5)), false)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 1000, MinCachePageCount = 1000 });
        var settings = builder.OptimizerSettings;
        settings.LateMaterializationTrialBudget = 0;
        builder.SetOptimizerSettings(settings);

        await using var stream = builder.Build();

        Assert.Empty(builder.LateMaterializationReport!.Proposed);
    }
}
