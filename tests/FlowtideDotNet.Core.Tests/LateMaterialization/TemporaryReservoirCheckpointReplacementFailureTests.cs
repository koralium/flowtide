using System.Buffers;
using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.TemporaryDisk;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirCheckpointReplacementFailureTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    // Bundle checkpoint, and one after a rolled file
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AFailedReplacementLeavesAnOpenMergedFileAndNoCheckpointWithoutItsPages(bool afterARolledFile)
    {
        var directory = Path.GetFullPath(Path.Combine("data", "checkpoint-replacement-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("checkpoint-replacement-" + Guid.NewGuid().ToString("N"));
        using var provider = new TemporaryDiskProvider(directory);
        var pool = new FailNextRent();
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider, MaxFileSize = 4096, MemoryPool = pool });
        var mergedField = typeof(ReservoirPersistentStorage).GetField("_mergedBlobFileWriter", Fields)!;
        try
        {
            await storage.InitializeAsync(new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, memory));
            using var session = storage.CreateSession();
            var small = Enumerable.Range(1, 40).Select(x => (byte)x).ToArray();
            var large = Enumerable.Range(0, 3000).Select(x => (byte)x).ToArray();
            if (afterARolledFile)
            {
                // Two commits past the size: the second rolls a file
                await session.Write(10, new SerializableObject(large));
                await session.Commit();
                await session.Write(11, new SerializableObject(large));
                await session.Commit();
            }
            await session.Write(2, new SerializableObject(small));
            await session.Commit();
            var before = (MergedBlobFileWriter)mergedField.GetValue(storage)!;

            // The replacement file of the checkpoint cannot be made (skip the 2 rents of _adminSession's replacement BlobFileWriter).
            pool.ArmFailAfter(skipRents: 2);
            var failure = await Assert.ThrowsAsync<OutOfMemoryException>(() => storage.CheckpointAsync(new byte[] { 1 }, false).AsTask());
            Assert.Equal(FailNextRent.Message, failure.Message);
            Assert.False(pool.IsArmed);

            // The same file stays in place, unfinished, with its pages
            var after = (MergedBlobFileWriter)mergedField.GetValue(storage)!;
            Assert.Same(before, after);
            Assert.Contains(2L, after.PageIds.ToArray());
            await session.Write(3, new SerializableObject(small));
            await session.Commit();
            Assert.Contains(3L, after.PageIds.ToArray());

            // A later checkpoint fails, or it keeps the pages
            var retry = await Record.ExceptionAsync(() => storage.CheckpointAsync(new byte[] { 2 }, false).AsTask());
            if (retry == null)
            {
                Assert.Equal(small, (await storage.ReadAsync(2)).ToArray());
                Assert.Equal(small, (await storage.ReadAsync(3)).ToArray());
            }
        }
        finally
        {
            storage.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    private sealed class FailNextRent : MemoryPool<byte>
    {
        internal const string Message = "Injected replacement file allocation failure.";
        private int _armed;
        private int _skipRents;

        public bool IsArmed => Volatile.Read(ref _armed) != 0;

        public void ArmFailAfter(int skipRents)
        {
            Volatile.Write(ref _skipRents, skipRents);
            Volatile.Write(ref _armed, 1);
        }

        public override int MaxBufferSize => Shared.MaxBufferSize;

        public override IMemoryOwner<byte> Rent(int minBufferSize = -1)
        {
            if (Volatile.Read(ref _armed) != 0)
            {
                if (Interlocked.Decrement(ref _skipRents) >= 0)
                {
                    return Shared.Rent(minBufferSize);
                }
                if (Interlocked.Exchange(ref _armed, 0) != 0)
                {
                    throw new OutOfMemoryException(Message);
                }
            }
            return Shared.Rent(minBufferSize);
        }

        protected override void Dispose(bool disposing)
        {
        }
    }
}
