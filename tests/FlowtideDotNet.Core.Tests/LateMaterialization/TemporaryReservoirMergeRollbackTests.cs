using System.Buffers;
using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirMergeRollbackTests
{
    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    public void AFailedIndexGrowthKeepsTheThreeListsAligned(int failingCall)
    {
        var allocator = new FailOnCall(GlobalMemoryManager.Instance);
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, allocator);
        var first = NewBlob(100, 64);
        var second = NewBlob(200, 100);
        var third = NewBlob(300, 2);
        try
        {
            // Each list is allocated once, with room for 128
            merged.AddBlobFile(first);
            Assert.Equal(3, allocator.Calls);

            // 100 more pages grow ids, then offsets, then checksums
            allocator.FailAt = allocator.Calls + failingCall;
            var failure = Assert.Throws<OutOfMemoryException>(() => merged.AddBlobFile(second));
            Assert.Equal(FailOnCall.Message, failure.Message);
            Assert.False(merged.Holds(second));
            Assert.Equal(64, merged.PageIds.Count);
            Assert.Equal(64, merged.PageOffsets.Count);
            Assert.Equal(64, merged.Crc32s.Count);

            merged.AddBlobFile(third);
            merged.Finish();
            for (int i = 0; i < 64; i++)
            {
                Assert.Equal(PageBytes(100 + i), ReadPage(merged, 100 + i));
            }
            Assert.Equal(PageBytes(300), ReadPage(merged, 300));
            Assert.Equal(PageBytes(301), ReadPage(merged, 301));
        }
        finally
        {
            if (!merged.Holds(second)) second.Return();
            merged.Return();
        }
    }

    [Fact]
    public void APageMergedAfterAFailedLinkReadsItsOwnBytes()
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var failed = NewBlob(1, 1);
        var next = NewBlob(2, 1);
        try
        {
            // Stands in for a clone allocation failing inside the link loop
            var nextProperty = typeof(ReadOnlySequenceSegment<byte>).GetProperty("Next")!;
            nextProperty.GetSetMethod(true)!.Invoke(failed.CurrentSegment, new object[] { new ForeignSegment() });
            Assert.Throws<InvalidOperationException>(() => merged.AddBlobFile(failed));

            merged.AddBlobFile(next);
            merged.Finish();
            Assert.Equal(PageBytes(2), ReadPage(merged, 2));
            Assert.Single(merged.PageIds.Span.ToArray());
        }
        finally
        {
            if (!merged.Holds(failed)) failed.Return();
            merged.Return();
        }
    }

    [Fact]
    public void APageMergedAfterACancelledSequenceBatchReadsItsOwnBytes()
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var next = NewBlob(20, 1);
        var after = NewBlob(30, 1);
        try
        {
            // A compaction batch that fails after its first page
            merged.StartAddingSequences(2);
            merged.AddSequence(10, 0, new ReadOnlySequence<byte>(new byte[8]));
            merged.CancelAddingSequences();

            merged.AddBlobFile(next);
            merged.AddBlobFile(after);
            merged.Finish();
            Assert.Equal(PageBytes(20), ReadPage(merged, 20));
            Assert.Equal(2, merged.PageIds.Count);
        }
        finally
        {
            if (!merged.Holds(next)) next.Return();
            if (!merged.Holds(after)) after.Return();
            merged.Return();
        }
    }

    private static BlobFileWriter NewBlob(long firstId, int pages)
    {
        var blob = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        for (int i = 0; i < pages; i++)
        {
            blob.Write(firstId + i, new SerializableObject(PageBytes(firstId + i)));
        }
        return blob;
    }

    private static byte[] PageBytes(long pageId)
    {
        return Enumerable.Range(0, 40).Select(x => (byte)(pageId * 7 + x)).ToArray();
    }

    private static byte[] ReadPage(MergedBlobFileWriter merged, long pageId)
    {
        var ids = merged.PageIds.Span.ToArray();
        int index = Array.IndexOf(ids, pageId);
        Assert.True(index >= 0, $"Page {pageId} is not in the merged file");
        int start = merged.PageOffsets[index];
        int end = merged.PageOffsets[index + 1];
        return merged.WrittenData.Slice(start, end - start).ToArray();
    }

    private sealed class ForeignSegment : ReadOnlySequenceSegment<byte>
    {
    }

    private sealed class FailOnCall(IMemoryAllocator inner) : IMemoryAllocator
    {
        internal const string Message = "Injected merged index growth failure.";
        public int Calls;
        public int FailAt = -1;

        private void Count()
        {
            if (++Calls == FailAt)
            {
                throw new OutOfMemoryException(Message);
            }
        }

        public FlowtideMemory AllocateMemory(int size)
        {
            Count();
            return inner.AllocateMemory(size);
        }

        public void Realloc(ref FlowtideMemory memory, int size)
        {
            if (memory.IsNull)
            {
                memory = AllocateMemory(size);
                return;
            }
            Count();
            inner.Realloc(ref memory, size);
        }

        public IMemoryOwner<byte> Allocate(int size, int alignment) => inner.Allocate(size, alignment);
        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => inner.Realloc(memory, size, alignment);
        public void Free(ref FlowtideMemory memory) => inner.Free(ref memory);
        public void RegisterAllocationToMetrics(int size) => inner.RegisterAllocationToMetrics(size);
        public void RegisterFreeToMetrics(int size) => inner.RegisterFreeToMetrics(size);
    }
}
