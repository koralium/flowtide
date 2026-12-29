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

public class TemporaryReservoirRollFinishFailureTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Fact]
    public async Task AFailedRollCannotCheckpointWithoutEarlierCommittedPages()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "roll-finish-failure-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("roll-finish-failure-" + Guid.NewGuid().ToString("N"));
        using var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider, MaxFileSize = 5184 });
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
            var injected = new FailNextGrowth(allocator);
            var merged = new MergedBlobFileWriter(pool, injected);
            mergedField.SetValue(storage, merged);
            previous.Return();

            using var session = storage.CreateSession();
            var expected = Enumerable.Range(1, 40).Select(x => (byte)x).ToArray();
            for (int i = 0; i < 127; i++)
            {
                await session.Write(2 + i, new SerializableObject(expected));
                if (i == 63) await session.Commit();
            }
            await session.Commit();
            Assert.Equal(127, merged.PageIds.Count);
            Assert.Equal(128 * sizeof(int), merged.PageOffsets.Memory.Length);

            await session.Write(129, new SerializableObject(new byte[40]));
            injected.Fail = true;
            var failure = await Assert.ThrowsAsync<OutOfMemoryException>(() => session.Commit());
            Assert.Equal(FailNextGrowth.Message, failure.Message);
            Assert.False(injected.Fail);

            await storage.CheckpointAsync(new byte[] { 1 }, false);

            // Read the persisted mapping, bypassing temporary memory.
            Assert.Equal(expected, (await storage.ReadAsync(2)).ToArray());
        }
        finally
        {
            storage.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    private sealed class FailNextGrowth(IMemoryAllocator inner) : IMemoryAllocator
    {
        internal const string Message = "Injected terminal offset allocation failure.";
        public bool Fail;

        public FlowtideMemory AllocateMemory(int size) => inner.AllocateMemory(size);
        public void Realloc(ref FlowtideMemory memory, int size)
        {
            if (Fail)
            {
                Fail = false;
                throw new OutOfMemoryException(Message);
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
