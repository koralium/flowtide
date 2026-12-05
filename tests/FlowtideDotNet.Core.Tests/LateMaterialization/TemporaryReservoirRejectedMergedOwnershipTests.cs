using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirRejectedMergedOwnershipTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task RejectedMergedFileIsNotReturnedTwiceAtDisposal()
    {
        using var fixture = new Fixture();
        await fixture.InitializeAndFailWorker();
        var session = (ReservoirPersistentSession)fixture.Storage.CreateSession();
        await session.Write(3, new SerializableObject(new byte[80]));
        var rejected = (BlobFileWriter)typeof(ReservoirPersistentSession)
            .GetField("_fileWriter", Fields)!.GetValue(session)!;
        Assert.NotNull(await Record.ExceptionAsync(() => session.Commit()));

        fixture.Storage.Dispose();
        fixture.StorageDisposed = true;

        var rents = (int)typeof(BlobFileWriter).GetField("_rentCounter", Fields)!.GetValue(rejected)!;
        Assert.Equal(0, rents);
        Assert.False(rejected.TryRent(), "A disposed rejected blob must not become rentable again.");
    }

    [Fact]
    public async Task DisposingARejectedMergedSessionDoesNotExposeOlderValues()
    {
        using var fixture = new Fixture();
        await fixture.InitializeAndFailWorker();
        var session = fixture.Storage.CreateSession();
        var latest = Enumerable.Repeat((byte)2, 80).ToArray();
        await session.Write(3, new SerializableObject(latest));
        Assert.NotNull(await Record.ExceptionAsync(() => session.Commit()));
        Assert.Equal(latest, (await session.Read(3)).ToArray());
        session.Dispose();

        using var reader = fixture.Storage.CreateSession();
        byte[]? observed = null;
        var failure = await Record.ExceptionAsync(async () => observed = (await reader.Read(3)).ToArray());
        Assert.True(failure != null || latest.SequenceEqual(observed!),
            "Disposing a rejected merged session silently exposed its previous checkpoint value.");
    }

    private sealed class Fixture : IDisposable
    {
        private readonly string _directory = Path.GetFullPath(Path.Combine("data", "rejected-merged-ownership-" + Guid.NewGuid().ToString("N")));
        private readonly TemporaryDiskProvider _provider;
        private readonly StreamMemoryManager _memory = new("rejected-merged-ownership-" + Guid.NewGuid().ToString("N"));
        public ReservoirPersistentStorage Storage { get; }
        public bool StorageDisposed { get; set; }

        public Fixture()
        {
            _provider = new TemporaryDiskProvider(_directory);
            Storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = _provider, MaxFileSize = 128 });
        }

        public async Task InitializeAndFailWorker()
        {
            await Storage.InitializeAsync(new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, _memory));
            var handler = (CheckpointHandler)typeof(ReservoirPersistentStorage)
                .GetField("_checkpointHandler", Fields)!.GetValue(Storage)!;
            handler.ForceSnapshotNext_Test();
            using var seed = Storage.CreateSession();
            await seed.Write(3, new SerializableObject(Enumerable.Repeat((byte)1, 256).ToArray()));
            await seed.Commit();
            await Storage.CheckpointAsync(new byte[] { 1 }, false);

            var nextId = (ulong)typeof(CheckpointHandler).GetField("_nextFileId", Fields)!.GetValue(handler)!;
            Directory.CreateDirectory(Path.Combine(_provider.RootDirectory, "stream", "default", $"dataFile_{nextId}.data"));
            await seed.Write(2, new SerializableObject(new byte[256]));
            var tasks = (Task[])typeof(CheckpointHandler).GetField("_writeTasks", Fields)!.GetValue(handler)!;
            var failure = await Record.ExceptionAsync(() => Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.True(failure is IOException or UnauthorizedAccessException, failure?.ToString() ?? "The write unexpectedly succeeded.");
        }

        public void Dispose()
        {
            if (!StorageDisposed) Storage.Dispose();
            _memory.Dispose();
            if (Directory.Exists(_directory)) Directory.Delete(_directory, true);
        }
    }
}
