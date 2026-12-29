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

public class TemporaryReservoirSegmentCloneFailureTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(2)]
    public void AFailedSegmentCloneLeavesTheMergedFileUnchanged(int failedDataSegment)
    {
        using var pool = new ThrowingMemoryPool();
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var existing = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var failed = new BlobFileWriter(_ => { }, pool, GlobalMemoryManager.Instance);
        try
        {
            existing.Write(1, new SerializableObject(new byte[80]));
            merged.AddBlobFile(existing);
            failed.Write(2, new SerializableObject(new byte[40_000]));
            var ids = merged.PageIds.ToArray();
            var offsets = merged.PageOffsets.ToArray();
            var checksums = merged.Crc32s.ToArray();
            var end = merged.End;
            int endIndex = merged.EndIndex;
            long length = merged.WrittenData.Length;
            pool.FailNextMemoryAccess(failedDataSegment + 1);

            var failure = Assert.Throws<OutOfMemoryException>(() => merged.AddBlobFile(failed));
            Assert.Equal(ThrowingMemoryPool.FailureMessage, failure.Message);
            Assert.Equal(ids, merged.PageIds.ToArray());
            Assert.Equal(offsets, merged.PageOffsets.ToArray());
            Assert.Equal(checksums, merged.Crc32s.ToArray());
            Assert.Same(end, merged.End);
            Assert.Null(end.Next);
            Assert.Equal(endIndex, merged.EndIndex);
            Assert.Equal(length, merged.WrittenData.Length);
            Assert.False(merged.Holds(failed));
        }
        finally
        {
            if (!merged.Holds(existing)) existing.Return();
            if (!merged.Holds(failed)) failed.Return();
            merged.Return();
        }
    }

    [Fact]
    public async Task APageMergedAfterASegmentCloneFailureReadsItsOwnBytes()
    {
        var directory = Path.GetFullPath(Path.Combine("data", "segment-clone-failure-" + Guid.NewGuid().ToString("N")));
        using var memory = new StreamMemoryManager("segment-clone-failure-" + Guid.NewGuid().ToString("N"));
        using var pool = new ThrowingMemoryPool();
        using var provider = new TemporaryDiskProvider(directory);
        var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider, MaxFileSize = 64 * 1024 });
        try
        {
            await storage.InitializeAsync(new StorageInitializationMetadata("stream", NullLoggerFactory.Instance, memory));
            var allocator = (IMemoryAllocator)typeof(ReservoirPersistentStorage)
                .GetField("_memoryAllocator", Fields)!.GetValue(storage)!;
            var session = (ReservoirPersistentSession)storage.CreateSession();
            var previousBytes = Enumerable.Repeat((byte)9, 80).ToArray();
            await session.Write(4, new SerializableObject(previousBytes));
            await session.Commit();

            var writerField = typeof(ReservoirPersistentSession).GetField("_fileWriter", Fields)!;
            var previous = (BlobFileWriter)writerField.GetValue(session)!;
            var done = (Action<PagesFile>)typeof(BlobFileWriter).GetField("doneFunc", Fields)!.GetValue(previous)!;
            writerField.SetValue(session, new BlobFileWriter(done, pool, allocator));
            previous.Return();
            await session.Write(2, new SerializableObject(new byte[20_000]));
            pool.FailNextMemoryAccess(2);

            var failure = await Assert.ThrowsAsync<OutOfMemoryException>(() => session.Commit());
            Assert.Equal(ThrowingMemoryPool.FailureMessage, failure.Message);

            var expected = Enumerable.Range(1, 80).Select(x => (byte)x).ToArray();
            await session.Write(3, new SerializableObject(expected));
            await session.Commit();
            Assert.Equal(expected, (await session.Read(3)).ToArray());
            await storage.CheckpointAsync(new byte[] { 1 }, false);
            Assert.Equal(previousBytes, (await session.Read(4)).ToArray());
            Assert.Equal(expected, (await session.Read(3)).ToArray());
        }
        finally
        {
            storage.Dispose();
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    private sealed class ThrowingMemoryPool : MemoryPool<byte>
    {
        internal const string FailureMessage = "Injected segment clone allocation failure.";
        private readonly List<ThrowingMemoryOwner> _owners = new();

        public override int MaxBufferSize => int.MaxValue;

        public override IMemoryOwner<byte> Rent(int minBufferSize = -1)
        {
            var owner = new ThrowingMemoryOwner(Math.Max(minBufferSize, 1));
            _owners.Add(owner);
            return owner;
        }

        internal void FailNextMemoryAccess(int ownerIndex)
        {
            _owners[ownerIndex].FailNextAccess = true;
        }

        protected override void Dispose(bool disposing) { }

        private sealed class ThrowingMemoryOwner(int size) : IMemoryOwner<byte>
        {
            private readonly byte[] _bytes = new byte[size];
            internal bool FailNextAccess;

            public Memory<byte> Memory
            {
                get
                {
                    if (FailNextAccess)
                    {
                        FailNextAccess = false;
                        throw new OutOfMemoryException(FailureMessage);
                    }
                    return _bytes;
                }
            }

            public void Dispose() { }
        }
    }
}
