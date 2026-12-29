using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirFailedWriteCommitTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task ACommitAfterARejectedMergedFileDoesNotWaitForever()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "failed-write-commit-" + Guid.NewGuid().ToString("N")));
        var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = provider, MaxFileSize = 100 });
        try
        {
            await storage.InitializeAsync(new StorageInitializationMetadata("s", NullLoggerFactory.Instance, GlobalMemoryManager.Instance));
            var versionDirectory = Path.Combine(provider.RootDirectory, "s", "default");
            for (int id = 0; id < 8; id++)
            {
                Directory.CreateDirectory(Path.Combine(versionDirectory, $"dataFile_{id}.data"));
            }

            // Two commits fill a merged file, its write fails
            await WriteAndCommit(storage, 1);
            await WriteAndCommit(storage, 2);
            var handler = (CheckpointHandler)typeof(ReservoirPersistentStorage).GetField("_checkpointHandler", Fields)!.GetValue(storage)!;
            var tasks = (Task[])typeof(CheckpointHandler).GetField("_writeTasks", Fields)!.GetValue(handler)!;
            var failure = await Record.ExceptionAsync(() => Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.True(failure is IOException or UnauthorizedAccessException, failure?.ToString() ?? "The write unexpectedly succeeded.");

            // Commits go on until a merged file is rejected
            Exception? rejected = null;
            for (long key = 3; key < 10 && rejected == null; key++)
            {
                rejected = await Record.ExceptionAsync(() => WriteAndCommit(storage, key).WaitAsync(TimeSpan.FromSeconds(5)));
            }
            Assert.NotNull(rejected);
            Assert.IsNotType<TimeoutException>(rejected);

            // A later commit fails or finishes, it does not wait
            var later = await Record.ExceptionAsync(() => WriteAndCommit(storage, 20).WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.IsNotType<TimeoutException>(later);
        }
        finally
        {
            _ = Record.Exception(storage.Dispose);
            _ = Record.Exception(provider.Dispose);
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static async Task WriteAndCommit(ReservoirPersistentStorage storage, long key)
    {
        var session = storage.CreateSession();
        await session.Write(key, new SerializableObject(new byte[60]));
        await session.Commit();
    }
}
