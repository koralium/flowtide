using System.Diagnostics.Metrics;
using System.Reflection;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirFaultTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DefaultStorageCleansUpAndRecoversAfterAWorkerWriteFailure(bool recover)
    {
        string name = "temporary-worker-failure-" + Guid.NewGuid().ToString("N");
        string streamDirectory = Path.GetFullPath(Path.Combine(StateManagerSync.DefaultStorageDirectory, name));
        var manager = new StateManagerSync<string>(new StateManagerOptions(),
            NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
        IReservoirStorageProvider? provider = null;
        ReservoirPersistentStorage? storage = null;
        try
        {
            await manager.InitializeAsync();
            storage = (ReservoirPersistentStorage)typeof(StateManagerSync)
                .GetField("m_persistentStorage", Fields)!.GetValue(manager)!;
            provider = (IReservoirStorageProvider)typeof(ReservoirPersistentStorage)
                .GetField("_fileProvider", Fields)!.GetValue(storage)!;
            var handler = (CheckpointHandler)typeof(ReservoirPersistentStorage)
                .GetField("_checkpointHandler", Fields)!.GetValue(storage)!;
            handler.ForceSnapshotNext_Test();
            // The provider keeps its files in a folder of its own
            var temporary = provider as FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk.TemporaryDiskProvider
                ?? (FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk.TemporaryDiskProvider)provider.GetType().GetField("_internalProvider", Fields)!.GetValue(provider)!;
            streamDirectory = Path.Combine(temporary.RootDirectory, name);
            var root = temporary.RootDirectory;

            // A directory deterministically prevents opening this data file.
            string obstruction = Path.Combine(streamDirectory, "default", "dataFile_0.data");
            Directory.CreateDirectory(obstruction);
            var writeError = await Record.ExceptionAsync(() => manager.CheckpointAsync().AsTask());
            Assert.NotNull(writeError);
            Assert.True(writeError is IOException or UnauthorizedAccessException, writeError.ToString());
            Directory.Delete(obstruction);

            if (recover)
            {
                var recoveryError = await Record.ExceptionAsync(() => manager.InitializeAsync(checkpointVersion: 0));
                Assert.Null(recoveryError);
                Assert.True(manager.Initialized);
            }
            else
            {
                _ = Record.Exception(manager.Dispose);
                Assert.False(File.Exists(Path.Combine(streamDirectory, "streamVersions.json")),
                    "Disposal left the temporary metadata file open after the worker failed.");
                // Files are unlinked on Linux, the folder shows the dispose
                Assert.False(Directory.Exists(root), "Disposal left the temporary storage after the worker failed.");
            }
        }
        finally
        {
            _ = Record.Exception(manager.Dispose);
            if (provider != null)
            {
                _ = Record.Exception(provider.Dispose);
            }
            if (storage != null)
            {
                ((Meter?)typeof(ReservoirPersistentStorage).GetField("_meter", Fields)!.GetValue(storage))?.Dispose();
                ((IDisposable?)typeof(ReservoirPersistentStorage).GetField("_adminSession", Fields)!.GetValue(storage))?.Dispose();
            }
            if (Directory.Exists(streamDirectory))
            {
                Directory.Delete(streamDirectory, true);
            }
        }
    }
}
