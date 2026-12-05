using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirRejectedBlobTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task RejectedRolledFileIsReturnedWhenStorageIsDisposed()
    {
        using var fixture = new FaultFixture();
        await fixture.InitializeAndFailWorker();
        var session = (ReservoirPersistentSession)fixture.Storage.CreateSession();
        var rejected = (BlobFileWriter)typeof(ReservoirPersistentSession)
            .GetField("_fileWriter", Fields)!.GetValue(session)!;
        try
        {
            var failure = await Record.ExceptionAsync(() => session.Write(3, new SerializableObject(new byte[256])));
            Assert.NotNull(failure);
            session.Dispose();
            fixture.Storage.Dispose();
            fixture.StorageDisposed = true;

            bool stillOwned = rejected.TryRent();
            if (stillOwned) rejected.Return();
            Assert.False(stillOwned, "The rolled file rejected by the failed channel retained its owner rent.");
            Assert.Equal(0, fixture.Memory.GetAllocatedMemory());
        }
        finally
        {
            // Return the leaked rent after checking the production disposal.
            if (rejected.TryRent())
            {
                rejected.Return();
                rejected.Return();
            }
            session.Dispose();
        }
    }

    [Fact]
    public async Task RejectedMergedFileDoesNotBlockAnotherSessionCommit()
    {
        using var fixture = new FaultFixture();
        await fixture.InitializeAndFailWorker();
        using var first = fixture.Storage.CreateSession();
        using var second = fixture.Storage.CreateSession();
        var mergeLock = (SemaphoreSlim)typeof(ReservoirPersistentStorage)
            .GetField("_mergedBlobLock", Fields)!.GetValue(fixture.Storage)!;
        Task? pending = null;
        try
        {
            await first.Write(3, new SerializableObject(new byte[80]));
            Assert.NotNull(await Record.ExceptionAsync(() => first.Commit()));
            await second.Write(4, new SerializableObject(new byte[80]));
            pending = second.Commit();
            var failure = await Record.ExceptionAsync(() => pending.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.NotNull(failure);
            Assert.IsNotType<TimeoutException>(failure);
        }
        finally
        {
            // Release the stranded waiter before the fixture is disposed.
            if (pending != null && !pending.IsCompleted)
            {
                mergeLock.Release();
                _ = await Record.ExceptionAsync(() => pending.WaitAsync(TimeSpan.FromSeconds(5)));
            }
        }
    }

    [Fact]
    public async Task RejectedMergedCommitDoesNotDoubleReturnOrCorruptRentCounter()
    {
        using var fixture = new FaultFixture();
        await fixture.InitializeAndFailWorker();
        var session = (ReservoirPersistentSession)fixture.Storage.CreateSession();
        var writer = (BlobFileWriter)typeof(ReservoirPersistentSession)
            .GetField("_fileWriter", Fields)!.GetValue(session)!;

        await session.Write(3, new SerializableObject(new byte[80]));
        Assert.NotNull(await Record.ExceptionAsync(() => session.Commit()));

        // Session and storage return the merged writer once, not twice
        session.Dispose();
        fixture.Storage.Dispose();
        fixture.StorageDisposed = true;

        bool rentedAfterDispose = writer.TryRent();
        if (rentedAfterDispose) writer.Return();
        Assert.False(rentedAfterDispose, "Double Return decremented _rentCounter below zero, allowing TryRent() on a disposed BlobFileWriter.");
    }

    private sealed class FaultFixture : IDisposable
    {
        private readonly string _directory = Path.GetFullPath(Path.Combine("data", "rejected-blob-" + Guid.NewGuid().ToString("N")));
        private readonly TemporaryDiskProvider _provider;
        public StreamMemoryManager Memory { get; } = new("rejected-blob-" + Guid.NewGuid().ToString("N"));
        public ReservoirPersistentStorage Storage { get; }
        public bool StorageDisposed { get; set; }

        public FaultFixture()
        {
            _provider = new TemporaryDiskProvider(_directory);
            Storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = _provider,
                MaxFileSize = 128
            });
        }

        public async Task InitializeAndFailWorker()
        {
            await Storage.InitializeAsync(new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, Memory));
            var handler = (CheckpointHandler)typeof(ReservoirPersistentStorage)
                .GetField("_checkpointHandler", Fields)!.GetValue(Storage)!;
            handler.ForceSnapshotNext_Test();
            Directory.CreateDirectory(Path.Combine(_provider.RootDirectory, "stream", "default", "dataFile_0.data"));
            using var session = Storage.CreateSession();
            await session.Write(2, new SerializableObject(new byte[256]));
            var tasks = (Task[])typeof(CheckpointHandler)
                .GetField("_writeTasks", Fields)!.GetValue(handler)!;
            var failure = await Record.ExceptionAsync(() => Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(failure is IOException or UnauthorizedAccessException, failure?.ToString() ?? "The write unexpectedly succeeded.");
        }

        public void Dispose()
        {
            if (!StorageDisposed) Storage.Dispose();
            Memory.Dispose();
            if (Directory.Exists(_directory)) Directory.Delete(_directory, true);
        }
    }
}
