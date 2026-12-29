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

using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait;
using FlowtideDotNet.Substrait.Sql;
using static FlowtideDotNet.Core.Tests.LateMaterialization.Differential.DifferentialCarrierTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    private static Plan WideFourJoins() => Write(FourJoins(Wide("fact", 8)), 13);

    // State options with a storage that cannot hold row stores
    private static StateManagerOptions NotReservoir()
    {
        return new StateManagerOptions()
        {
            PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/notReservoir/{Guid.NewGuid():N}" })
        };
    }

    [Theory]
    [InlineData(LateMaterializationMode.Off, false)]
    [InlineData(LateMaterializationMode.Placebo, false)]
    [InlineData(LateMaterializationMode.Off, true)]
    [InlineData(LateMaterializationMode.Placebo, true)]
    public async Task AModeThatPlacesNothingBuildsOnAnyStorageAndCache(LateMaterializationMode mode, bool smallReservoirCache)
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var options = smallReservoirCache
            ? new StateManagerOptions() { PersistentStorage = storage, CachePageCount = 40, MinCachePageCount = 40 }
            : NotReservoir();
        var plan = WideFourJoins();
        string before = SubstraitSerializer.SerializeToJson(plan);
        var builder = RunnableBuilder(plan, mode).WithStateOptions(options);

        await using var stream = builder.Build();

        // The plan is left as it was added
        Assert.Equal(before, SubstraitSerializer.SerializeToJson(plan));
        if (mode == LateMaterializationMode.Placebo)
        {
            // Decided as Auto would, on a storage Auto is refused on
            Assert.Equal(1, builder.LateMaterializationReport!.Admitted);
        }
        else
        {
            Assert.Null(builder.LateMaterializationReport);
        }
    }

    [Fact]
    public void ForceOnOnAStorageThatIsNotReservoirIsRefused()
    {
        var plan = WideFourJoins();
        var builder = RunnableBuilder(plan, LateMaterializationMode.ForceOn).WithStateOptions(NotReservoir());

        var refused = Assert.Throws<InvalidOperationException>(() => builder.Build());
        Assert.Contains("they need Reservoir storage", refused.Message);
        Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public void AFailingKeyLookupIsTheErrorOnAStorageThatIsNotReservoir()
    {
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(new SinksThatCountKeyQuestions() { Fails = true });
        var builder = new FlowtideBuilder("lookup-first-" + Guid.NewGuid().ToString("N"))
            .AddPlan(WideFourJoins(), false)
            .AddConnectorManager(connectors)
            .WithStateOptions(NotReservoir());

        // The decision comes before the storage is looked at
        Assert.Throws<RowStoreKeyLookupException>(() => builder.Build());
    }

    private static Plan SqlJoin()
    {
        var sql = new SqlPlanBuilder();
        sql.Sql("""
            CREATE TABLE a (k any, n any, text any, note any);
            CREATE TABLE b (k any, n any, text any, note any);
            INSERT INTO output
            SELECT a.k, a.n, a.text, a.note, b.text AS other
            FROM a a INNER JOIN b b ON a.n = b.k;
            """);
        return sql.GetPlan();
    }

    [Theory]
    [InlineData(LateMaterializationMode.Off)]
    [InlineData(LateMaterializationMode.Placebo)]
    [InlineData(LateMaterializationMode.Auto)]
    public async Task TheSettingsOfAPlanThatIsOptimizedWhenAddedAreUsedWhenTheStreamIsBuilt(LateMaterializationMode mode)
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var connectors = new ConnectorManager();
        connectors.AddSource(new RunnableSources());
        connectors.AddSink(new RunnableSinks());
        var builder = new FlowtideBuilder("optimized-" + Guid.NewGuid().ToString("N"))
            .AddPlan(SqlJoin(), true, new PlanOptimizerSettings() { LateMaterialization = mode, LateMaterializationMinimumSaving = 77 })
            .AddConnectorManager(connectors)
            .WithStateOptions(new StateManagerOptions() { PersistentStorage = storage });

        await using var stream = builder.Build();

        Assert.Equal(mode, builder.OptimizerSettings.LateMaterialization);
        Assert.Equal(77, builder.OptimizerSettings.LateMaterializationMinimumSaving);
        Assert.Equal(mode == LateMaterializationMode.Off, builder.LateMaterializationReport == null);
    }

    [Fact]
    public async Task TheSettingsSetOnABuilderThatHasItsPlanReplaceThePlansSettings()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var plan = WideFourJoins();
        var settings = new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off };
        var builder = WithSettings(plan, null, storage).SetOptimizerSettings(settings);
        // The builder keeps its own copy
        settings.LateMaterialization = LateMaterializationMode.Auto;

        await using var stream = builder.Build();

        Assert.Null(builder.LateMaterializationReport);
        Assert.False(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public async Task SettingsChangedAfterThePlanWasAddedDoNotReachTheStream()
    {
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var plan = WideFourJoins();
        var settings = new PlanOptimizerSettings() { LateMaterialization = LateMaterializationMode.Off };
        var builder = WithSettings(plan, settings, storage);
        settings.LateMaterialization = LateMaterializationMode.Auto;

        await using var stream = builder.Build();

        Assert.Null(builder.LateMaterializationReport);
        Assert.False(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public void AModeThatIsNoModeIsRefusedByTheSettings()
    {
        var settings = new PlanOptimizerSettings();

        Assert.Throws<ArgumentOutOfRangeException>(() => settings.LateMaterialization = (LateMaterializationMode)17);
        Assert.Equal(LateMaterializationMode.Auto, settings.LateMaterialization);
    }

    [Fact]
    public async Task AStreamWithoutAStorageGetsATemporaryReservoirThatHoldsItsStores()
    {
        var plan = WideFourJoins();
        var builder = RunnableBuilder(plan, LateMaterializationMode.Auto).WithStateOptions(new StateManagerOptions());

        await using var stream = builder.Build();

        Assert.Equal(1, builder.LateMaterializationReport!.Admitted);
        Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }
}
