using System.Buffers;
using System.Reflection;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class TemporaryReservoirFinishRetryTests
{
    private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;

    // A failed view leaves the offsets as they were
    [Fact]
    public void AFinishFailingOnItsViewsTakesBackTheEndOffset()
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var first = NewBlob(10, 3, 6000);
        try
        {
            merged.AddBlobFile(first);
            int pages = merged.PageIds.Count;
            Assert.Equal(pages, merged.PageOffsets.Count);

            FailPageIdsView(merged, () => Assert.ThrowsAny<ArgumentOutOfRangeException>(() => merged.Finish()));

            Assert.Equal(pages, merged.PageOffsets.Count);
        }
        finally
        {
            if (!merged.Holds(first)) first.Return();
            merged.Return();
        }
    }

    // More pages after a failed finish, then a whole file
    [Fact]
    public void AFinishRetriedAfterMorePagesReadsEveryPage()
    {
        var merged = new MergedBlobFileWriter(MemoryPool<byte>.Shared, GlobalMemoryManager.Instance);
        var first = NewBlob(10, 3, 6000);
        var second = NewBlob(20, 2, 500);
        try
        {
            merged.AddBlobFile(first);
            FailPageIdsView(merged, () => Assert.ThrowsAny<ArgumentOutOfRangeException>(() => merged.Finish()));

            merged.AddBlobFile(second);
            merged.Finish();

            for (int i = 0; i < 3; i++)
            {
                Assert.Equal(PageBytes(10 + i, 6000), ReadPage(merged, 10 + i));
            }
            for (int i = 0; i < 2; i++)
            {
                Assert.Equal(PageBytes(20 + i, 500), ReadPage(merged, 20 + i));
            }
        }
        finally
        {
            if (!merged.Holds(first)) first.Return();
            if (!merged.Holds(second)) second.Return();
            merged.Return();
        }
    }

    // Page ids without memory: their view throws, then restored
    private static void FailPageIdsView(MergedBlobFileWriter merged, Action action)
    {
        var listField = typeof(PrimitiveList<long>).GetField("_list", Fields)!;
        object list = listField.GetValue(merged.PageIds)!;
        var memoryField = list.GetType().GetField("_memory", Fields)!;
        object saved = memoryField.GetValue(list)!;
        memoryField.SetValue(list, Activator.CreateInstance(memoryField.FieldType));
        listField.SetValue(merged.PageIds, list);
        try
        {
            action();
        }
        finally
        {
            memoryField.SetValue(list, saved);
            listField.SetValue(merged.PageIds, list);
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
