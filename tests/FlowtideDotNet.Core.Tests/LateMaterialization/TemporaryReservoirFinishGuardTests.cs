using System.Buffers;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirFinishGuardTests
{
    [Fact]
    public void FinishingTwiceRejectsWithoutChangingOffsetsOrBytes()
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var blob = new BlobFileWriter(_ => { }, MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        try
        {
            blob.Write(2, new SerializableObject(new byte[] { 1, 2, 3 }));
            merged.AddBlobFile(blob);
            merged.Finish();
            var offsets = merged.PageOffsets.ToArray();
            var bytes = merged.WrittenData.ToArray();
            Assert.Throws<InvalidOperationException>(() => merged.Finish());
            Assert.Equal(offsets, merged.PageOffsets.ToArray());
            Assert.Equal(bytes, merged.WrittenData.ToArray());
        }
        finally
        {
            if (!merged.Holds(blob)) blob.Return();
            merged.Return();
        }
    }

    [Fact]
    public void AFinishedWriterRejectsStartingASequenceBatch()
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        try
        {
            merged.Finish();
            Assert.Throws<InvalidOperationException>(() => merged.StartAddingSequences(1));
        }
        finally
        {
            merged.Return();
        }
    }
}
