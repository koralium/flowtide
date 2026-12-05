using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirFailedWriteReadTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task APageInAFailedWriteIsNotReadFromItsOlderFile()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "failed-write-read-" + Guid.NewGuid().ToString("N")));
        var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = provider });
        try
        {
            await storage.InitializeAsync(new StorageInitializationMetadata("s", NullLoggerFactory.Instance, GlobalMemoryManager.Instance));
            var session = (ReservoirPersistentSession)storage.CreateSession();

            // Version 1 is checkpointed into a file
            await session.Write(3, new SerializableObject(new byte[] { 1, 2, 3 }));
            await session.Commit();
            await storage.CheckpointAsync(new byte[] { 1 }, false);

            // The next data files cannot be opened
            var versionDirectory = Path.Combine(provider.RootDirectory, "s", "default");
            for (int id = 0; id < 8; id++)
            {
                var path = Path.Combine(versionDirectory, $"dataFile_{id}.data");
                if (!File.Exists(path))
                {
                    Directory.CreateDirectory(path);
                }
            }

            // Version 2 goes to a file whose write fails
            await session.Write(3, new SerializableObject(new byte[] { 4, 5, 6 }));
            await session.SendBlobFile_Testing();
            var handler = (CheckpointHandler)typeof(ReservoirPersistentStorage).GetField("_checkpointHandler", Fields)!.GetValue(storage)!;
            var tasks = (Task[])typeof(CheckpointHandler).GetField("_writeTasks", Fields)!.GetValue(handler)!;
            var failure = await Record.ExceptionAsync(() => Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.True(failure is IOException or UnauthorizedAccessException, failure?.ToString() ?? "The write unexpectedly succeeded.");

            // Version 2 or a failed read, never version 1
            byte[]? read = null;
            var readError = await Record.ExceptionAsync(async () => read = (await session.Read(3)).ToArray());
            if (readError == null)
            {
                Assert.Equal(new byte[] { 4, 5, 6 }, read);
            }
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
}
