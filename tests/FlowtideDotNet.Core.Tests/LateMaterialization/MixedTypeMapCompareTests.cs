using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class MixedTypeMapCompareTests
{
    [Fact]
    public async Task VerifyingMapsAgainstAMixedTypeHeapPageDoesNotBoxEachValue()
    {
        using var stream = await RowHeapTests.Open();
        var layout = new RowStoreHostLayout(1, [], [], [0])
        {
            DeferredPositions = [0],
            StoredColumnOfPosition = [0]
        };
        using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout,
            new RowHeapOptions(), GlobalMemoryManager.Instance);
        using var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance)]);
        using var page = new EventBatchData([Column.Create(GlobalMemoryManager.Instance)]);
        var map = new MapValue(Enumerable.Range(0, 10)
            .Select(i => new KeyValuePair<IDataValue, IDataValue>(new StringValue("k" + i), new Int64Value(i))).ToArray());
        batch.Columns[0].Add(map);
        page.Columns[0].Add(map);
        page.Columns[0].Add(new MapValue(new KeyValuePair<IDataValue, IDataValue>(new StringValue("k"), new StringValue("mixed"))));
        using var firstWeights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
        firstWeights.Add(1);
        firstWeights.Add(1);
        using var firstReferences = Column.Create(GlobalMemoryManager.Instance);
        await store.ApplyAsync(page, firstWeights, firstReferences);
        using var nextWeights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
        nextWeights.Add(1);
        using var nextReferences = Column.Create(GlobalMemoryManager.Instance);
        await store.ApplyAsync(batch, nextWeights, nextReferences);
        Assert.Equal(firstReferences.GetValueAt(0, default).AsLong, nextReferences.GetValueAt(0, default).AsLong);
        Assert.Equal(1, store.VerifiedRows);
        typeof(RowContentStore).GetField("_verifyBatch", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, batch);
        typeof(RowContentStore).GetField("_rows", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, new int[] { 0 });
        typeof(RowContentStore).GetField("_rowOrder", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(store, new int[] { 0 });
        IRowHeapVisitor visitor = store;
        int[] pageRows = [0];
        Assert.Equal(0, batch.Columns[0].CompareTo(page.Columns[0], 0, 0));
        for (int i = 0; i < 100; i++)
        {
            visitor.VisitRows(page, pageRows, 0, 1);
        }

        long allocated = long.MaxValue;
        for (int attempt = 0; attempt < 3; attempt++)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 1_000; i++)
            {
                visitor.VisitRows(page, pageRows, 0, 1);
            }
            allocated = Math.Min(allocated, GC.GetAllocatedBytesForCurrentThread() - before);
        }

        Assert.True(allocated == 0, $"Verifying 1,000 ten-element maps against a mixed-type heap page allocated {allocated} managed bytes.");
    }
}
