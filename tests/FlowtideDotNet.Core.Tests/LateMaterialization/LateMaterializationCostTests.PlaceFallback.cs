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
    [InlineData(LateMaterializationMode.Auto)]
    [InlineData(LateMaterializationMode.Placebo)]
    public async Task AMarkedViewWithUnsupportedStorageBuildsWithoutStores(LateMaterializationMode mode)
    {
        var (plan, _) = JoinedLookup(true);
        await using var stream = RunnableBuilder(plan, mode)
            .WithStateOptions(new StateManagerOptions()).Build();
        Assert.False(RowStoreHostCollector.UsesRowStores(plan.Relations));
        // The place itself is taken out, not left without a store
        Assert.False(RowStorePlaces.Any(plan.Relations));
    }

    [Theory]
    [InlineData(LateMaterializationMode.Auto)]
    [InlineData(LateMaterializationMode.Placebo)]
    public async Task AMarkedViewWithInsufficientCacheBuildsWithoutStores(LateMaterializationMode mode)
    {
        var (plan, _) = JoinedLookup(true);
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
        await using var stream = RunnableBuilder(plan, mode)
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
}
