using System.Buffers;
using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirWorkerFailureTests
{
    [Fact]
    public async Task FaultedWorkerReleasesActiveFileDuringDispose()
    {
        using var fixture = new FaultFixture();
        var file = await fixture.FailFirstWrite();
        fixture.Handler.Dispose();

        bool stillRented = file.TryRent();
        if (stillRented)
        {
            file.Return();
        }
        Assert.False(stillRented, "The failed worker still owns the file after disposal.");
    }

    [Fact]
    public async Task FaultedWorkerReleasesNativeScratchBuffersDuringDispose()
    {
        using var fixture = new FaultFixture();
        var file = await fixture.FailFirstWrite();
        fixture.Handler.Dispose();
        // Release the captured file independently of its failed owner.
        ReleaseIfOwned(file);

        Assert.Equal(0, fixture.Memory.GetAllocatedMemory());
    }

    [Fact]
    public async Task FaultedWorkerReleasesQueuedFilesDuringDispose()
    {
        using var fixture = new FaultFixture();
        await fixture.FailWriteWithQueuedFiles();
        fixture.Handler.Dispose();

        Assert.Equal(5, fixture.Files.Count);
        for (int i = 1; i < fixture.Files.Count; i++)
        {
            var file = fixture.Files[i];
            bool stillRented = file.TryRent();
            if (stillRented)
            {
                file.Return();
            }
            Assert.False(stillRented, "Disposal retained a file from the failed worker's queue.");
        }
    }

    [Fact]
    public async Task FaultedWorkerRejectsFurtherEnqueues()
    {
        using var fixture = new FaultFixture();
        await fixture.FailFirstWrite();

        Task? pending = null;
        Exception? enqueueFailure = null;
        try
        {
            for (int i = 0; i < 5; i++)
            {
                pending = fixture.Handler.EnqueueFileAsync(fixture.CreateFile(i + 2));
                // The worker is already faulted, so no consumer can progress.
                enqueueFailure = await Record.ExceptionAsync(() => pending.WaitAsync(TimeSpan.FromSeconds(5)));
                if (enqueueFailure != null)
                {
                    break;
                }
            }
            Assert.NotNull(enqueueFailure);
            Assert.IsNotType<TimeoutException>(enqueueFailure);
        }
        finally
        {
            fixture.Handler.Dispose();
            if (pending != null)
            {
                _ = await Record.ExceptionAsync(() => pending);
            }
        }
    }

    [Fact]
    public async Task FaultedWorkerDoesNotDeadlockMergedBlobLockOnSubsequentCommit()
    {
        var name = "merged-lock-fault-" + Guid.NewGuid().ToString("N");
        var parentDirectory = Path.GetFullPath(Path.Combine("data", name));
        using var memory = new StreamMemoryManager(name);
        var provider = new TemporaryDiskProvider(parentDirectory);
        var builder = new ReservoirBuilder();
        builder.SetStorage(provider);
        builder.SetMaxDataFileSize(64);
        var storage = new ReservoirPersistentStorage(builder);
        try
        {
            await storage.InitializeAsync(new FlowtideDotNet.Storage.Persistence.StorageInitializationMetadata(
                name,
                NullLoggerFactory.Instance,
                memory,
                null));

            Directory.CreateDirectory(Path.Combine(provider.RootDirectory, name, "default", "dataFile_0.data"));

            using var session1 = storage.CreateSession();
            using var session2 = storage.CreateSession();

            // A full file makes the worker write dataFile_0.data and fail
            await session1.Write(10, new SerializableObject(new byte[128]));

            var handler = (CheckpointHandler)typeof(ReservoirPersistentStorage)
                .GetField("_checkpointHandler", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(storage)!;
            var tasks = (Task[])typeof(CheckpointHandler)
                .GetField("_writeTasks", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(handler)!;
            var workerFailure = await Record.ExceptionAsync(() => Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(workerFailure is IOException or UnauthorizedAccessException, workerFailure?.ToString() ?? "Worker did not fault.");

            // A non-full commit pushes _mergedBlobFileWriter over MaxDataFileSize and triggers EnqueueFileAsync.
            await session1.Write(11, new SerializableObject(new byte[40]));
            var firstCommitFailure = await Record.ExceptionAsync(() => session1.Commit());
            Assert.NotNull(firstCommitFailure);

            // A second session committing must not hang forever on _mergedBlobLock.
            await session2.Write(12, new SerializableObject(new byte[16]));
            var secondCommitFailure = await Record.ExceptionAsync(() => session2.Commit().WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.IsNotType<TimeoutException>(secondCommitFailure);
        }
        finally
        {
            storage.Dispose();
            if (Directory.Exists(parentDirectory))
            {
                Directory.Delete(parentDirectory, true);
            }
        }
    }

    private static void ReleaseIfOwned(BlobFileWriter file)
    {
        if (file.TryRent())
        {
            file.Return();
            file.Return();
        }
    }

    private sealed class FaultFixture : IDisposable
    {
        private readonly TemporaryDiskProvider _provider;
        private readonly List<BlobFileWriter> _files = new();
        private readonly IMemoryAllocator _allocator;
        private readonly string _parentDirectory;

        public StreamMemoryManager Memory { get; }
        public CheckpointHandler Handler { get; }
        public IReadOnlyList<BlobFileWriter> Files => _files;

        public FaultFixture()
        {
            var name = "worker-fault-" + Guid.NewGuid().ToString("N");
            _parentDirectory = Path.GetFullPath(Path.Combine("data", name));
            Memory = new StreamMemoryManager(name);
            _allocator = Memory.CreateOperatorMemoryManager("reservoir");
            _provider = new TemporaryDiskProvider(_parentDirectory);
            _provider.InitializeAsync(new StorageProviderContext("stream", "version", _allocator)).GetAwaiter().GetResult();
            Directory.CreateDirectory(Path.Combine(_provider.RootDirectory, "stream", "version", "dataFile_0.data"));
            Handler = new CheckpointHandler(_provider, MemoryPool<byte>.Shared, _allocator, 5, NullLogger.Instance, null);
            Handler.ForceSnapshotNext_Test();
        }

        public BlobFileWriter CreateFile(long pageId)
        {
            var file = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, _allocator);
            file.Write(pageId, new SerializableObject(new byte[4]));
            file.Finish();
            _files.Add(file);
            return file;
        }

        public async Task<BlobFileWriter> FailFirstWrite()
        {
            var file = CreateFile(1);
            await Handler.EnqueueFileAsync(file);
            await ObserveWorkerFailure();
            return file;
        }

        public async Task FailWriteWithQueuedFiles()
        {
            var writeGate = (SemaphoreSlim)typeof(TemporaryDiskProvider)
                .GetField("_writeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(_provider)!;
            await writeGate.WaitAsync();
            try
            {
                // One worker waits at the gate; four files fill its queue.
                for (int i = 0; i < 5; i++)
                {
                    await Handler.EnqueueFileAsync(CreateFile(i + 1)).WaitAsync(TimeSpan.FromSeconds(5));
                }
            }
            finally
            {
                writeGate.Release();
            }
            await ObserveWorkerFailure();
        }

        private async Task ObserveWorkerFailure()
        {
            var tasks = (Task[])typeof(CheckpointHandler)
                .GetField("_writeTasks", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Handler)!;
            var failure = await Record.ExceptionAsync(() => Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(failure is IOException or UnauthorizedAccessException, failure?.ToString() ?? "The write unexpectedly succeeded.");
        }

        public void Dispose()
        {
            Handler.Dispose();
            foreach (var file in _files)
            {
                ReleaseIfOwned(file);
            }
            _provider.Dispose();
            Memory.Dispose();
            if (Directory.Exists(_parentDirectory))
            {
                Directory.Delete(_parentDirectory, true);
            }
        }
    }
}
