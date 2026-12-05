using System.Buffers;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirMergeRunningIndexTests
{
    [Fact]
    public void EverySegmentIndexIsRightBeforeFinishAfterASequenceBatch()
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var large = NewBlob(10, 6, 6000);
        var small = NewBlob(20, 1, 40);
        try
        {
            merged.StartAddingSequences(2);
            merged.AddSequence(1, 0, new ReadOnlySequence<byte>(PageBytes(1, 5000)));
            merged.AddSequence(2, 0, new ReadOnlySequence<byte>(PageBytes(2, 3000)));
            merged.FinishAddingSequences();
            int before = AssertRunningIndexes(merged);

            // The large blob spans several data segments
            merged.AddBlobFile(large);
            int afterLarge = AssertRunningIndexes(merged);
            Assert.True(afterLarge - before >= 2, $"Expected a multi segment blob, got {afterLarge - before} segments");

            // A single segment blob after a multi segment one
            merged.AddBlobFile(small);
            int afterSmall = AssertRunningIndexes(merged);
            Assert.Equal(afterLarge + 1, afterSmall);

            long data = 8000 + large.WrittenLength + small.WrittenLength;
            Assert.Equal(64 + data, merged.WrittenData.Length);
            Assert.Equal(64 + data, merged.FileSize);

            merged.Finish();
            Assert.Equal(PageBytes(1, 5000), ReadPage(merged, 1));
            Assert.Equal(PageBytes(2, 3000), ReadPage(merged, 2));
            for (int i = 0; i < 6; i++)
            {
                Assert.Equal(PageBytes(10 + i, 6000), ReadPage(merged, 10 + i));
            }
            Assert.Equal(PageBytes(20, 40), ReadPage(merged, 20));
        }
        finally
        {
            if (!merged.Holds(large)) large.Return();
            if (!merged.Holds(small)) small.Return();
            merged.Return();
        }
    }

    // Walks head to end, each index is the sum before it
    private static int AssertRunningIndexes(MergedBlobFileWriter merged)
    {
        long expected = 0;
        int count = 0;
        BufferSegment? segment = merged.Head;
        while (segment != null)
        {
            Assert.Equal(expected, segment.RunningIndex);
            expected += segment.Length;
            count++;
            if (ReferenceEquals(segment, merged.End))
            {
                break;
            }
            segment = segment._next;
        }
        Assert.Same(merged.End, segment);
        return count;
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
