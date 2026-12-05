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

public class TemporaryReservoirMergeAllocationReadTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task APageMergedAfterAFailedMergeReadsItsOwnBytes()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "merge-allocation-read-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("merge-allocation-read-" + Guid.NewGuid().ToString("N"));
        using var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider, MaxFileSize = 1024 });
        try
        {
            await storage.InitializeAsync(new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, memory));
            var allocator = (IMemoryAllocator)typeof(ReservoirPersistentStorage)
                .GetField("_memoryAllocator", Fields)!.GetValue(storage)!;
            var pool = (MemoryPool<byte>)typeof(ReservoirPersistentStorage)
                .GetField("_memoryPool", Fields)!.GetValue(storage)!;
            var mergedField = typeof(ReservoirPersistentStorage).GetField("_mergedBlobFileWriter", Fields)!;
            var previous = (MergedBlobFileWriter)mergedField.GetValue(storage)!;
            Assert.Empty(previous.PageIds);
            mergedField.SetValue(storage, new MergedBlobFileWriter(pool, new FailFirstAllocation(allocator)));
            previous.Return();

            var session = (ReservoirPersistentSession)storage.CreateSession();
            await session.Write(2, new SerializableObject(new byte[80]));
            var failure = await Record.ExceptionAsync(() => session.Commit());
            Assert.IsType<OutOfMemoryException>(failure);

            // The next merge must not land on the failed one's bytes
            var expected = Enumerable.Range(1, 80).Select(x => (byte)x).ToArray();
            await session.Write(3, new SerializableObject(expected));
            await session.Commit();
            Assert.Equal(expected, (await session.Read(3)).ToArray());
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            Assert.Equal(expected, (await session.Read(3)).ToArray());
        }
        finally
        {
            storage.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    private sealed class FailFirstAllocation(IMemoryAllocator inner) : IMemoryAllocator
    {
        internal const string FailureMessage = "Injected merged page index allocation failure.";
        private int _remainingFailures = 1;

        public FlowtideMemory AllocateMemory(int size)
        {
            if (Interlocked.Exchange(ref _remainingFailures, 0) == 1)
            {
                throw new OutOfMemoryException(FailureMessage);
            }
            return inner.AllocateMemory(size);
        }

        public void Realloc(ref FlowtideMemory memory, int size)
        {
            if (memory.IsNull)
            {
                memory = AllocateMemory(size);
                return;
            }
            inner.Realloc(ref memory, size);
        }

        public IMemoryOwner<byte> Allocate(int size, int alignment) => inner.Allocate(size, alignment);
        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => inner.Realloc(memory, size, alignment);
        public void Free(ref FlowtideMemory memory) => inner.Free(ref memory);
        public void RegisterAllocationToMetrics(int size) => inner.RegisterAllocationToMetrics(size);
        public void RegisterFreeToMetrics(int size) => inner.RegisterFreeToMetrics(size);
    }
}
