using System.Buffers;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirMergeUnchangedTests
{
    [Fact]
    public void FailedSegmentLinkInAddBlobFileLeavesMergedWriterUnchanged()
    {
        using var memory = new StreamMemoryManager("merge-segment-link-" + Guid.NewGuid().ToString("N"));
        var allocator = memory.CreateOperatorMemoryManager("reservoir");
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, allocator);
        var failingBlob = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, allocator);
        var goodBlob = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, allocator);
        try
        {
            var failingBytes = Enumerable.Repeat((byte)0xAA, 64).ToArray();
            failingBlob.Write(2, new SerializableObject(failingBytes));

            // A foreign next segment makes the linking throw
            var nextProp = typeof(ReadOnlySequenceSegment<byte>).GetProperty(nameof(ReadOnlySequenceSegment<byte>.Next))!;
            nextProp.SetValue(failingBlob.DataStartSegment, new ForeignSegment(new byte[16]));

            var failure = Record.Exception(() => merged.AddBlobFile(failingBlob));
            Assert.IsType<InvalidOperationException>(failure);

            // A failed merge must leave the index, ownership, and offset untouched.
            Assert.Empty(merged.PageIds);
            Assert.Empty(merged.PageOffsets);
            Assert.Empty(merged.Crc32s);
            Assert.False(merged.Holds(failingBlob));

            var expected = Enumerable.Range(1, 64).Select(x => (byte)x).ToArray();
            goodBlob.Write(3, new SerializableObject(expected));
            merged.AddBlobFile(goodBlob);
            merged.Finish();

            var bytes = merged.WrittenData.ToArray();
            var offset = merged.PageOffsets[0];
            var length = merged.PageOffsets[1] - offset;
            Assert.Equal(expected, bytes.AsSpan(offset, length).ToArray());
        }
        finally
        {
            if (!merged.Holds(failingBlob)) failingBlob.Return();
            if (!merged.Holds(goodBlob)) goodBlob.Return();
            merged.Return();
        }
    }

    [Fact]
    public void CancelAddingSequencesRollsBackIndexAndGlobalOffset()
    {
        using var memory = new StreamMemoryManager("cancel-sequences-" + Guid.NewGuid().ToString("N"));
        var allocator = memory.CreateOperatorMemoryManager("reservoir");
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, allocator);
        var goodBlob = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, allocator);
        try
        {
            var canceledBytes = Enumerable.Repeat((byte)0xBB, 80).ToArray();
            merged.StartAddingSequences(2);
            merged.AddSequence(2, 0x12345678u, new ReadOnlySequence<byte>(canceledBytes));
            merged.CancelAddingSequences();

            // A cancelled batch drops its bytes, its index and offset too
            Assert.Empty(merged.PageIds);
            Assert.Empty(merged.PageOffsets);
            Assert.Empty(merged.Crc32s);

            var expected = Enumerable.Range(1, 64).Select(x => (byte)x).ToArray();
            goodBlob.Write(3, new SerializableObject(expected));
            merged.AddBlobFile(goodBlob);
            merged.Finish();

            var bytes = merged.WrittenData.ToArray();
            var offset = merged.PageOffsets[0];
            var length = merged.PageOffsets[1] - offset;
            Assert.True(offset + length <= bytes.Length, $"Page range [{offset}, {offset + length}) exceeds file size {bytes.Length}.");
            Assert.Equal(expected, bytes.AsSpan(offset, length).ToArray());
        }
        finally
        {
            if (!merged.Holds(goodBlob)) goodBlob.Return();
            merged.Return();
        }
    }

    private sealed class ForeignSegment : ReadOnlySequenceSegment<byte>
    {
        public ForeignSegment(ReadOnlyMemory<byte> memory)
        {
            Memory = memory;
        }
    }
}
