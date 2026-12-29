using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirFailedWriteOlderValueTests
{
    [Fact]
    public async Task AFailedFlushDoesNotSilentlyRestoreAnOlderPageValue()
    {
        const BindingFlags fields = BindingFlags.Instance | BindingFlags.NonPublic;
        var directory = Path.GetFullPath(Path.Combine("data", "failed-write-read-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("failed-write-read-" + Guid.NewGuid().ToString("N"));
        using var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = provider,
            MaxFileSize = 128
        });
        try
        {
            await storage.InitializeAsync(new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, memory));
            var handler = (CheckpointHandler)typeof(ReservoirPersistentStorage)
                .GetField("_checkpointHandler", fields)!.GetValue(storage)!;
            handler.ForceSnapshotNext_Test();
            using var session = storage.CreateSession();
            var previous = Enumerable.Repeat((byte)1, 256).ToArray();
            var latest = Enumerable.Repeat((byte)2, 256).ToArray();
            await session.Write(2, new SerializableObject(previous));
            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            Assert.Equal(previous, (await session.Read(2)).ToArray());

            var nextId = (ulong)typeof(CheckpointHandler)
                .GetField("_nextFileId", fields)!.GetValue(handler)!;
            Directory.CreateDirectory(Path.Combine(provider.RootDirectory, "stream", "default", $"dataFile_{nextId}.data"));
            await session.Write(2, new SerializableObject(latest));
            var tasks = (Task[])typeof(CheckpointHandler)
                .GetField("_writeTasks", fields)!.GetValue(handler)!;
            var writeFailure = await Record.ExceptionAsync(() => Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(writeFailure is IOException or UnauthorizedAccessException, writeFailure?.ToString() ?? "The write unexpectedly succeeded.");

            byte[]? observed = null;
            var readFailure = await Record.ExceptionAsync(async () =>
            {
                observed = (await session.Read(2)).ToArray();
            });
            Assert.True(readFailure != null || latest.SequenceEqual(observed!),
                "A failed background flush silently served the previous checkpoint's value.");
        }
        finally
        {
            storage.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
