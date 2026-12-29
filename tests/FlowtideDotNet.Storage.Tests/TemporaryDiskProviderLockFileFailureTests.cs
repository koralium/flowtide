using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using System.Buffers;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Tests;

public class TemporaryDiskProviderLockFileFailureTests
{
    [LinuxOnlyFact]
    public async Task AFailedMarkerWriteRemovesItsLockFile()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "provider-marker-failure", Guid.NewGuid().ToString("N")));
        var provider = new TemporaryDiskProvider(directory);
        var live = provider.RootDirectory + ".live";
        try
        {
            await provider.InitializeAsync(new StorageProviderContext("stream", "default", GlobalMemoryManager.Instance));
            // The lock file opens, every write to it fails
            Directory.CreateDirectory(directory);
            File.CreateSymbolicLink(live, "/dev/full");

            var failed = PipeReader.Create(new ReadOnlySequence<byte>(new byte[] { 1, 2, 3, 4 }));
            var failure = await Assert.ThrowsAnyAsync<IOException>(() => provider.WriteDataFileAsync(1, 0, 4, false, failed));
            Assert.Contains(".Flush(", failure.StackTrace);
            Assert.DoesNotContain(".Dispose(", failure.StackTrace);

            Assert.False(File.Exists(live), "A lock file without its marker was left behind.");

            var retried = PipeReader.Create(new ReadOnlySequence<byte>(new byte[] { 5, 6, 7, 8 }));
            await provider.WriteDataFileAsync(1, 0, 4, false, retried);
            var marker = new FileInfo(live);
            Assert.Null(marker.LinkTarget);
            Assert.Equal(TemporaryDiskProvider.LiveMarker.Length, marker.Length);
            Assert.Equal(new byte[] { 5, 6, 7, 8 }, (await provider.GetMemoryAsync(1, 0, 4, 0)).ToArray());
        }
        finally
        {
            provider.Dispose();
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    [LinuxOnlyFact]
    public async Task ALockFileASweepTookBeforeItsProviderIsRemoved()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "provider-lock-taken", Guid.NewGuid().ToString("N")));
        var provider = new TemporaryDiskProvider(directory);
        var live = provider.RootDirectory + ".live";
        try
        {
            await provider.InitializeAsync(new StorageProviderContext("stream", "default", GlobalMemoryManager.Instance));
            Directory.CreateDirectory(directory);
            // A sweep locks the new file before its provider does
            using (var sweep = new FileStream(live, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None))
            {
                var input = PipeReader.Create(new ReadOnlySequence<byte>(new byte[] { 1, 2, 3, 4 }));
                await Assert.ThrowsAnyAsync<IOException>(() => provider.WriteDataFileAsync(1, 0, 4, false, input));
            }
            provider.Dispose();

            Assert.False(File.Exists(live), "An empty lock file no sweep takes was left behind.");
        }
        finally
        {
            provider.Dispose();
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }
}
