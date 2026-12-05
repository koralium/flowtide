using System.Buffers;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirMergeSequenceLengthTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(16_384)]
    [InlineData(16_385)]
    [InlineData(36_000)]
    public void ABlobMergedAfterASequenceBatchKeepsTheFileLength(int blobSize)
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var first = NewBlob();
        var blob = NewBlob();
        var after = NewBlob();
        var firstBytes = Enumerable.Repeat((byte)11, 40).ToArray();
        var sequenceBytes = Enumerable.Range(0, 17_001).Select(x => (byte)x).ToArray();
        var blobBytes = Enumerable.Range(0, blobSize).Select(x => (byte)(x * 7)).ToArray();
        var afterBytes = Enumerable.Repeat((byte)33, 40).ToArray();
        try
        {
            first.Write(1, new SerializableObject(firstBytes));
            merged.AddBlobFile(first);
            merged.StartAddingSequences(1);
            merged.AddSequence(2, 0, new ReadOnlySequence<byte>(sequenceBytes));
            merged.FinishAddingSequences();
            AssertLengthAndIndexes(merged, 64 + firstBytes.Length + sequenceBytes.Length);

            blob.Write(3, new SerializableObject(blobBytes));
            merged.AddBlobFile(blob);
            AssertLengthAndIndexes(merged, 64 + firstBytes.Length + sequenceBytes.Length + blobBytes.Length);

            after.Write(4, new SerializableObject(afterBytes));
            merged.AddBlobFile(after);
            AssertLengthAndIndexes(merged, 64 + firstBytes.Length + sequenceBytes.Length + blobBytes.Length + afterBytes.Length);
            merged.Finish();

            AssertPage(merged, 0, firstBytes);
            AssertPage(merged, 1, sequenceBytes);
            AssertPage(merged, 2, blobBytes);
            AssertPage(merged, 3, afterBytes);
        }
        finally
        {
            if (!merged.Holds(first)) first.Return();
            if (!merged.Holds(blob)) blob.Return();
            if (!merged.Holds(after)) after.Return();
            merged.Return();
        }
    }

    private static BlobFileWriter NewBlob() =>
        new(_ => { }, MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);

    private static void AssertLengthAndIndexes(MergedBlobFileWriter merged, long expected)
    {
        Assert.Equal(expected, merged.WrittenData.Length);
        Assert.Equal(expected, merged.FileSize);
        long running = 0;
        for (ReadOnlySequenceSegment<byte>? segment = merged.Head; segment != null; segment = segment.Next)
        {
            Assert.Equal(running, segment.RunningIndex);
            running += segment.Memory.Length;
        }
        Assert.Equal(expected, running);
    }

    private static void AssertPage(MergedBlobFileWriter merged, int index, byte[] expected)
    {
        int start = merged.PageOffsets[index];
        int length = merged.PageOffsets[index + 1] - start;
        Assert.Equal(expected, merged.WrittenData.Slice(start, length).ToArray());
    }
}
