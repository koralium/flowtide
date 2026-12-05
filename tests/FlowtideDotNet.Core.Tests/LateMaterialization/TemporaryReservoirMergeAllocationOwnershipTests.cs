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

public class TemporaryReservoirMergeAllocationOwnershipTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task AMergeAllocationFailureDoesNotReturnItsBlobTwice()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "merge-allocation-ownership-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("merge-allocation-ownership-" + Guid.NewGuid().ToString("N"));
        using var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider, MaxFileSize = 1024 });
        bool disposed = false;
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
            var blob = (BlobFileWriter)typeof(ReservoirPersistentSession)
                .GetField("_fileWriter", Fields)!.GetValue(session)!;

            var failure = await Record.ExceptionAsync(() => session.Commit());
            var allocationFailure = Assert.IsType<OutOfMemoryException>(failure);
            Assert.Equal(FailFirstAllocation.FailureMessage, allocationFailure.Message);

            storage.Dispose();
            disposed = true;

            var rents = (int)typeof(BlobFileWriter).GetField("_rentCounter", Fields)!.GetValue(blob)!;
            Assert.Equal(0, rents);
            Assert.Equal(0, memory.GetAllocatedMemory());
        }
        finally
        {
            if (!disposed) storage.Dispose();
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
