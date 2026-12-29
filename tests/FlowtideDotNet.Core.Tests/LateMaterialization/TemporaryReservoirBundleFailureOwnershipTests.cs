using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirBundleFailureOwnershipTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task FailedBundleCheckpointReturnsItsDetachedFilesAtDisposal()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "failed-bundle-ownership-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("failed-bundle-ownership-" + Guid.NewGuid().ToString("N"));
        using var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider, MaxFileSize = 1024 });
        BlobFileWriter? blob = null;
        bool disposed = false;
        try
        {
            await storage.InitializeAsync(new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, memory));
            var session = (ReservoirPersistentSession)storage.CreateSession();
            await session.Write(2, new SerializableObject(new byte[80]));
            blob = (BlobFileWriter)typeof(ReservoirPersistentSession).GetField("_fileWriter", Fields)!.GetValue(session)!;
            await session.Commit();
            var bundleId = (1UL << 63) | 1UL;
            Directory.CreateDirectory(Path.Combine(provider.RootDirectory, "stream", "default", $"dataFile_{bundleId}.data"));

            var failure = await Record.ExceptionAsync(() => storage.CheckpointAsync(new byte[] { 1 }, false).AsTask());
            Assert.True(failure is IOException or UnauthorizedAccessException, failure?.ToString() ?? "The bundle write unexpectedly succeeded.");
            storage.Dispose();
            disposed = true;

            var rents = (int)typeof(BlobFileWriter).GetField("_rentCounter", Fields)!.GetValue(blob)!;
            Assert.Equal(0, rents);
            Assert.Equal(0, memory.GetAllocatedMemory());
        }
        finally
        {
            if (!disposed) storage.Dispose();
            if (blob != null && blob.TryRent())
            {
                blob.Return();
                blob.Return();
            }
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
