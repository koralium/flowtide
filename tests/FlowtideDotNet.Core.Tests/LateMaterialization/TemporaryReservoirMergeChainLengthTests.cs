using System.Buffers;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirMergeChainLengthTests
{
    [Fact]
    public void AMultiSegmentBlobMergedAfterAnotherKeepsTheFileLength()
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var small = NewBlob(1, 1, 40);
        var large = NewBlob(10, 6, 6000);
        var after = NewBlob(20, 1, 40);
        try
        {
            merged.AddBlobFile(small);
            merged.AddBlobFile(large);
            merged.AddBlobFile(after);

            // The roll decision reads this length before Finish
            long data = small.WrittenLength + large.WrittenLength + after.WrittenLength;
            Assert.Equal(64 + data, merged.WrittenData.Length);
            Assert.Equal(64 + data, merged.FileSize);

            merged.Finish();
            Assert.Equal(PageBytes(1, 40), ReadPage(merged, 1));
            for (int i = 0; i < 6; i++)
            {
                Assert.Equal(PageBytes(10 + i, 6000), ReadPage(merged, 10 + i));
            }
            Assert.Equal(PageBytes(20, 40), ReadPage(merged, 20));
        }
        finally
        {
            if (!merged.Holds(small)) small.Return();
            if (!merged.Holds(large)) large.Return();
            if (!merged.Holds(after)) after.Return();
            merged.Return();
        }
    }

    private static BlobFileWriter NewBlob(long firstId, int pages, int size)
    {
        var blob = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        for (int i = 0; i < pages; i++)
        {
            blob.Write(firstId + i, new SerializableObject(PageBytes(firstId + i, size)));
        }
        return blob;
    }

    private static byte[] PageBytes(long pageId, int size)
    {
        return Enumerable.Range(0, size).Select(x => (byte)(pageId * 7 + x)).ToArray();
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
}
