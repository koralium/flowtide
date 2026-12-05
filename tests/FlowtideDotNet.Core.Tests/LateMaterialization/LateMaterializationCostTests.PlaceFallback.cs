using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Engine.LateMaterialization;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public partial class LateMaterializationCostTests
{
    [Theory]
    [InlineData(LateMaterializationMode.Placebo)]
    [InlineData(LateMaterializationMode.Off)]
    public async Task AMarkedViewWithUnsupportedStorageBuildsWithoutStoresWhereNothingIsPlaced(LateMaterializationMode mode)
    {
        var (plan, _) = JoinedLookup(true);
        await using var stream = RunnableBuilder(plan, mode)
            .WithStateOptions(new StateManagerOptions()).Build();
        Assert.False(RowStoreHostCollector.UsesRowStores(plan.Relations));
        // The place itself is taken out, not left without a store
        Assert.False(RowStorePlaces.Any(plan.Relations));
    }

    [Fact]
    public void AMarkedViewWithUnsupportedStorageIsRefusedWhenBuilt()
    {
        var (plan, _) = JoinedLookup(true);
        var builder = RunnableBuilder(plan, LateMaterializationMode.Auto).WithStateOptions(new StateManagerOptions());

        var refused = Assert.Throws<InvalidOperationException>(() => builder.Build());
        Assert.Contains("they need Reservoir storage", refused.Message);
        Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }

    [Fact]
    public async Task AMarkedViewWithInsufficientCacheBuildsInPlaceboWithoutStores()
    {
        var (plan, _) = JoinedLookup(true);
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        await using var stream = RunnableBuilder(plan, LateMaterializationMode.Placebo)
            .WithStateOptions(new StateManagerOptions()
            {
                PersistentStorage = storage,
                CachePageCount = 40,
                MinCachePageCount = 40
            }).Build();
        Assert.False(RowStoreHostCollector.UsesRowStores(plan.Relations));
        // The place itself is taken out, not left without a store
        Assert.False(RowStorePlaces.Any(plan.Relations));
    }

    [Fact]
    public void AMarkedViewWithInsufficientCacheIsRefusedWhenBuilt()
    {
        var (plan, _) = JoinedLookup(true);
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        var builder = RunnableBuilder(plan, LateMaterializationMode.Auto)
            .WithStateOptions(new StateManagerOptions()
            {
                PersistentStorage = storage,
                CachePageCount = 40,
                MinCachePageCount = 40
            });

        var refused = Assert.Throws<InvalidOperationException>(() => builder.Build());
        Assert.Contains("Set CachePageCount to", refused.Message);
        Assert.True(RowStoreHostCollector.UsesRowStores(plan.Relations));
    }
}
