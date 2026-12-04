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
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Relations;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static FlowtideBuilder WithSettings(Plan plan, PlanOptimizerSettings? settings, ReservoirPersistentStorage storage)
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(new RunnableSinks());
        return new FlowtideBuilder("settings-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false, settings)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage });
    }

    [Fact]
    public async Task APlanAddedWithoutSettingsGetsItsStoresInAuto()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var plan = Write(FourJoins(Wide("fact", 8)), 13);
        var builder = WithSettings(plan, null, storage);

        await using var stream = builder.Build();

        Assert.Equal(1, builder.LateMaterializationReport!.Admitted);
        Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public async Task TheModeGivenWithAPlanThatIsNotOptimizedIsUsedWhenTheStreamIsBuilt()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var plan = Write(FourJoins(Wide("fact", 8)), 13);
        var builder = WithSettings(plan, new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off }, storage);

        await using var stream = builder.Build();

        Assert.Null(builder.LateMaterializationReport);
        Assert.False(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public async Task TheBarGivenWithAPlanIsTheBarItsStoresMustPass()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var plan = Write(FourJoins(Wide("fact", 8)), 13);
        var builder = WithSettings(plan, new PlanOptimizerSettings() { LateMaterializationMinimumSaving = 100_000 }, storage);

        await using var stream = builder.Build();

        Assert.Equal(0, builder.LateMaterializationReport!.Admitted);
        Assert.Contains("under 100000", Of(builder.LateMaterializationReport, "fact").Reason);
        Assert.False(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void ABarUnderOneIsRefusedByTheSettings(int minimumSaving)
    {
        var settings = new PlanOptimizerSettings();

        Assert.Throws<ArgumentOutOfRangeException>(() => settings.LateMaterializationMinimumSaving = minimumSaving);
        Assert.Equal(LateMaterializationPass.DefaultMinimumSaving, settings.LateMaterializationMinimumSaving);
    }

    [Fact]
    public void TheSettingsStartInAutoAtTheDefaultBar()
    {
        var settings = new PlanOptimizerSettings();

        Assert.Equal(LateMaterializationMode.Auto, settings.LateMaterialization);
        Assert.Equal(128, settings.LateMaterializationMinimumSaving);
    }

    [Fact]
    public async Task DistributedStreamBuilderForwardsLateMaterializationOffToItsSubstreams()
    {
        var builder = new DistributedStreamBuilder("dist-off-" + Guid.NewGuid().ToString("N"))
            .AddPlan(
                () => Write(FourJoins(Wide("fact", 8)), 13),
                optimize: false,
                planOptimizerSettings: new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off })
            .AddConnectorManager((_, _) =>
            {
                var connectors = new ConnectorManager();
                connectors.AddSource(new RunnableSources());
                connectors.AddSink(new RunnableSinks());
                return connectors;
            })
            .WithStateOptionsFactory((_, _) => new StateManagerOptions());

        // Off places no row store, so default storage must build
        await using var stream = builder.Build();
    }

    [Fact]
    public async Task DistributedSubstreamWithNoRowStoresBuildsWithoutReservoirStorage()
    {
        var wideWrite = Write(FourJoins(Wide("fact", 8)), 13).Relations[0];
        var narrowWrite = Write(Wide("tiny", 0), 1).Relations[0];
        var plan = new Plan()
        {
            Relations =
            [
                new SubStreamRootRelation() { Name = "wide", Input = wideWrite },
                new SubStreamRootRelation() { Name = "narrow", Input = narrowWrite }
            ]
        };
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(new RunnableSinks());
        var hub = new LocalSubstreamCommunicationHub();

        // Only substream "narrow" is built, it hosts no row store
        var builder = new FlowtideBuilder("dist-narrow-" + Guid.NewGuid().ToString("N"))
            .AddPlan(plan, false)
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions())
            .SetDistributedOptions(new DistributedOptions("narrow", default, hub.CreateFactory("narrow")));

        await using var stream = builder.Build();

        // The store is in the other substream, which is not built
        Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public async Task ASubstreamNeedsCacheOnlyForTheStoresItBuilds()
    {
        FlowtideBuilder One(int cachePages, ReservoirPersistentStorage storage)
        {
            var plan = new Plan()
            {
                Relations =
                [
                    new SubStreamRootRelation() { Name = "a", Input = Write(FourJoins(Wide("facta", 8)), 13).Relations[0] },
                    new SubStreamRootRelation() { Name = "b", Input = Write(FourJoins(Wide("factb", 8)), 13).Relations[0] }
                ]
            };
            var connectors = new ConnectorManager();
            connectors.AddSource(new RunnableSources());
            connectors.AddSink(new RunnableSinks());
            return new FlowtideBuilder("dist-two-" + Guid.NewGuid().ToString("N"))
                .AddPlan(plan, false)
                .AddConnectorManager(connectors)
                .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage, CachePageCount = cachePages, MinCachePageCount = cachePages })
                .SetDistributedOptions(new DistributedOptions("a", default, new LocalSubstreamCommunicationHub().CreateFactory("a")));
        }

        using var small = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var refused = Assert.Throws<InvalidOperationException>(() => One(79, small).Build());
        // This substream's one store and reader, not both substreams'
        Assert.Contains("The plan has 1 row stores and 1 readers of them", refused.Message);
        Assert.Contains("Set CachePageCount to 80 or more", refused.Message);

        using var enough = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        await using var stream = One(80, enough).Build();
    }

    [Fact]
    public void SettingsAreRefusedOnABuilderThatHasNoPlanYet()
    {
        var builder = new FlowtideBuilder("no-plan");

        // AddPlan would replace them without a word
        Assert.Throws<InvalidOperationException>(() => builder.SetOptimizerSettings(new PlanOptimizerSettings()));
    }
}
