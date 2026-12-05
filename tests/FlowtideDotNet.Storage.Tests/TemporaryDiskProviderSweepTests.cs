using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using System.Buffers;
using System.IO.Pipelines;
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests;

public class TemporaryDiskProviderSweepTests
{
    [Fact]
    public async Task ALiveProvidersFolderIsNotSweptAfterADay()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"tdp-live-sweep-{Guid.NewGuid():N}");
        var live = new TemporaryDiskProvider(directory);
        try
        {
            await live.InitializeAsync(new StorageProviderContext("stream", "default", GlobalMemoryManager.Instance));
            var reader = PipeReader.Create(new ReadOnlySequence<byte>(new byte[] { 1, 2, 3, 4 }));
            await live.WriteDataFileAsync(1, 0, 4, false, reader);

            // A stream two days old, its files still open
            Directory.SetLastWriteTimeUtc(live.RootDirectory, DateTime.UtcNow.AddDays(-2));
            using var neighbour = new TemporaryDiskProvider(directory);

            Assert.True(Directory.Exists(live.RootDirectory), "A new provider removed the folder of a live one.");
        }
        finally
        {
            live.Dispose();
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    [Fact]
    public void SweepDoesNotDeleteUserDirectoryWithLiveFile()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"tdp-user-live-{Guid.NewGuid():N}");
        try
        {
            var userFolder = Path.Combine(directory, "my-app");
            Directory.CreateDirectory(userFolder);
            var userData = Path.Combine(userFolder, "keep.txt");
            File.WriteAllText(userData, "important");
            var userLive = Path.Combine(directory, "my-app.live");
            File.WriteAllText(userLive, "marker");

            using var provider = new TemporaryDiskProvider(directory);

            Assert.True(Directory.Exists(userFolder), "Sweep deleted a non-GUID user directory.");
            Assert.True(File.Exists(userData), "Sweep deleted a file inside a non-GUID user directory.");
            Assert.True(File.Exists(userLive), "Sweep deleted a non-GUID .live file.");
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    [Fact]
    public void ASweepLeavesAUsersOwnFolderBesideALiveFile()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"tdp-user-folder-{Guid.NewGuid():N}");
        try
        {
            // A user's folder and a .live file of its name
            var userFolder = Path.Combine(directory, "reports");
            Directory.CreateDirectory(userFolder);
            File.WriteAllText(Path.Combine(userFolder, "keep.txt"), "user data");
            File.WriteAllText(userFolder + ".live", "");

            using var provider = new TemporaryDiskProvider(directory);

            Assert.True(File.Exists(Path.Combine(userFolder, "keep.txt")), "The sweep deleted a folder the provider did not name.");
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    [Fact]
    public void ADeadProvidersFolderAndLockFileAreRemovedByTheNextProvider()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"tdp-dead-sweep-{Guid.NewGuid():N}");
        try
        {
            // A killed process leaves its folders and an unheld lock file
            var dead = Path.Combine(directory, Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(Path.Combine(dead, "stream", "default", "checkpoints"));
            File.WriteAllBytes(dead + ".live", TemporaryDiskProvider.LiveMarker);

            using var provider = new TemporaryDiskProvider(directory);

            Assert.False(Directory.Exists(dead), "A dead provider's folder was left behind.");
            Assert.False(File.Exists(dead + ".live"), "A dead provider's lock file was left behind.");
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    [Fact]
    public async Task ADeadProvidersOwnMarkerLetsItsFolderBeSwept()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "provider-written-marker", Guid.NewGuid().ToString("N")));
        var abandoned = new TemporaryDiskProvider(directory);
        try
        {
            await abandoned.InitializeAsync(new StorageProviderContext("stream", "default", GlobalMemoryManager.Instance));
            var reader = PipeReader.Create(new ReadOnlySequence<byte>(new byte[] { 1, 2, 3, 4 }));
            await abandoned.WriteDataFileAsync(1, 0, 4, false, reader);

            // A killed process closes handles without removing its directories.
            const BindingFlags fields = BindingFlags.Instance | BindingFlags.NonPublic;
            var files = (Dictionary<string, FileStream>)typeof(TemporaryDiskProvider)
                .GetField("_openFiles", fields)!.GetValue(abandoned)!;
            foreach (var file in files.Values)
            {
                file.Dispose();
            }
            var live = (FileStream)typeof(TemporaryDiskProvider)
                .GetField("_live", fields)!.GetValue(abandoned)!;
            live.Dispose();
            Assert.True(Directory.Exists(abandoned.RootDirectory));
            Assert.True(File.Exists(abandoned.RootDirectory + ".live"));

            using var neighbour = new TemporaryDiskProvider(directory);

            Assert.False(Directory.Exists(abandoned.RootDirectory), "The provider's own marker did not authorize cleanup.");
            Assert.False(File.Exists(abandoned.RootDirectory + ".live"), "The provider's own marker was left behind.");
        }
        finally
        {
            abandoned.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Fact]
    public async Task AProviderThatDiesWithoutDisposeIsSweptByTheNext()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"tdp-killed-sweep-{Guid.NewGuid():N}");
        var dead = new TemporaryDiskProvider(directory);
        try
        {
            await dead.InitializeAsync(new StorageProviderContext("stream", "default", GlobalMemoryManager.Instance));
            var reader = PipeReader.Create(new ReadOnlySequence<byte>(new byte[] { 1, 2, 3, 4 }));
            await dead.WriteDataFileAsync(1, 0, 4, false, reader);

            // A killed process: the system closes its handles, nothing else runs
            var fields = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;
            var openFiles = (Dictionary<string, FileStream>)typeof(TemporaryDiskProvider).GetField("_openFiles", fields)!.GetValue(dead)!;
            foreach (var file in openFiles.Values)
            {
                file.Dispose();
            }
            ((FileStream)typeof(TemporaryDiskProvider).GetField("_live", fields)!.GetValue(dead)!).Dispose();

            using var next = new TemporaryDiskProvider(directory);

            Assert.False(Directory.Exists(dead.RootDirectory), "The folder of a provider that died was left behind.");
            Assert.False(File.Exists(dead.RootDirectory + ".live"), "The lock file of a provider that died was left behind.");
        }
        finally
        {
            dead.Dispose();
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    [Fact]
    public async Task ADisposedProviderLeavesNothingInItsDirectory()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"tdp-dispose-live-{Guid.NewGuid():N}");
        try
        {
            var provider = new TemporaryDiskProvider(directory);
            await provider.InitializeAsync(new StorageProviderContext("stream", "default", GlobalMemoryManager.Instance));
            var reader = PipeReader.Create(new ReadOnlySequence<byte>(new byte[] { 1, 2, 3, 4 }));
            await provider.WriteDataFileAsync(1, 0, 4, false, reader);
            Assert.NotEmpty(Directory.EnumerateFileSystemEntries(directory));

            provider.Dispose();

            Assert.Empty(Directory.EnumerateFileSystemEntries(directory));
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }
}
