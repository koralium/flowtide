using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirCommitDuringCheckpointTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task ACommitQueuedOnTheMergeLockIsRefusedOnceACheckpointStarts()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "commit-during-checkpoint-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("commit-during-checkpoint-" + Guid.NewGuid().ToString("N"));
        using var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider, MaxFileSize = 64 * 1024 });
        var flag = typeof(ReservoirPersistentStorage).GetField("_takingCheckpoint", Fields)!;
        try
        {
            await storage.InitializeAsync(new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, memory));
            var mergeLock = (SemaphoreSlim)typeof(ReservoirPersistentStorage)
                .GetField("_mergedBlobLock", Fields)!.GetValue(storage)!;
            using var session = storage.CreateSession();
            await session.Write(3, new SerializableObject(new byte[80]));

            // The commit queues behind a holder of the merge lock
            await mergeLock.WaitAsync();
            Task commit;
            try
            {
                commit = session.Commit();
                Assert.False(commit.IsCompleted);

                // A checkpoint starts while the commit waits
                flag.SetValue(storage, true);
            }
            finally
            {
                mergeLock.Release();
            }

            var failure = await Assert.ThrowsAsync<InvalidOperationException>(() => commit.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.Contains("taking checkpoint", failure.Message);
            var merged = (MergedBlobFileWriter)typeof(ReservoirPersistentStorage)
                .GetField("_mergedBlobFileWriter", Fields)!.GetValue(storage)!;
            Assert.DoesNotContain(3L, merged.PageIds.ToArray());
            // The refused page is still read from its own file
            Assert.Equal(new byte[80], (await session.Read(3)).ToArray());
        }
        finally
        {
            flag.SetValue(storage, false);
            storage.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
