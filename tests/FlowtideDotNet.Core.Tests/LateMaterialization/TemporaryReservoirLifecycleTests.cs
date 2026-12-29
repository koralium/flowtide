using System.Diagnostics.Metrics;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirLifecycleTests
{
    private static StateManagerSync<string> CreateManager(string name) => new(new StateManagerOptions
    {
        CachePageCount = 1000,
        MinCachePageCount = 100,
        TemporaryStorageOptions = new FileCacheOptions
        {
            DirectoryPath = $"./data/{name}/temp"
        }
    }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);

    [Fact]
    public async Task DefaultStorageRecoversAfterASnapshotCheckpoint()
    {
        var name = "temporary-snapshot-" + Guid.NewGuid().ToString("N");
        using var manager = CreateManager(name);
        await manager.InitializeAsync();
        manager.Metadata = "checkpointed";
        for (int i = 0; i < 22; i++)
        {
            await manager.CheckpointAsync();
        }
        var checkpoint = manager.LastCompletedCheckpointVersion;

        await manager.InitializeAsync(checkpointVersion: checkpoint);

        Assert.Equal(checkpoint, manager.LastCompletedCheckpointVersion);
        Assert.Equal("checkpointed", manager.Metadata);
    }

    [Fact]
    public async Task DefaultStorageIsIsolatedBetweenLiveStreamsWithTheSameName()
    {
        var name = "temporary-same-name-" + Guid.NewGuid().ToString("N");
        using var first = CreateManager(name);
        using var second = CreateManager(name);
        await first.InitializeAsync();
        await second.InitializeAsync();
        first.Metadata = "first";
        second.Metadata = "second";

        await first.CheckpointAsync();
        await second.CheckpointAsync();

        Assert.Equal(1, first.LastCompletedCheckpointVersion);
        Assert.Equal(1, second.LastCompletedCheckpointVersion);
    }

    [Fact]
    public async Task DefaultStorageCanRestartAfterStoppingAFailedStream()
    {
        var name = "temporary-stop-restart-" + Guid.NewGuid().ToString("N");
        using var manager = CreateManager(name);
        await manager.InitializeAsync();
        manager.Metadata = "checkpointed";
        await manager.CheckpointAsync();
        var failedRunCheckpoint = manager.LastCompletedCheckpointVersion;
        manager.Dispose();

        await manager.InitializeAsync(checkpointVersion: failedRunCheckpoint);

        Assert.True(manager.Initialized);
        Assert.Equal(0, manager.LastCompletedCheckpointVersion);
        Assert.Null(manager.Metadata);
    }
}
