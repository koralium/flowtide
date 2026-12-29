using System.Reflection;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirAdminSessionTests
{
    [Fact]
    public async Task ReinitializingReturnsThePreviousAdminSessionWriter()
    {
        const BindingFlags fields = BindingFlags.Instance | BindingFlags.NonPublic;
        var directory = Path.GetFullPath(Path.Combine("data", "admin-session-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("admin-session-" + Guid.NewGuid().ToString("N"));
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new TemporaryDiskProvider(directory)
        });
        BlobFileWriter? previous = null;
        try
        {
            var metadata = new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, memory);
            await storage.InitializeAsync(metadata);
            var admin = (ReservoirPersistentSession)typeof(ReservoirPersistentStorage)
                .GetField("_adminSession", fields)!.GetValue(storage)!;
            previous = (BlobFileWriter)typeof(ReservoirPersistentSession)
                .GetField("_fileWriter", fields)!.GetValue(admin)!;

            await storage.InitializeAsync(metadata);

            bool stillOwned = previous.TryRent();
            if (stillOwned) previous.Return();
            Assert.False(stillOwned, "Reinitialization retained the old admin session's writer.");
        }
        finally
        {
            storage.Dispose();
            // Return a leaked rent if the assertion caught one.
            if (previous != null && previous.TryRent())
            {
                previous.Return();
                previous.Return();
            }
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
        Assert.Equal(0, memory.GetAllocatedMemory());
    }
}
