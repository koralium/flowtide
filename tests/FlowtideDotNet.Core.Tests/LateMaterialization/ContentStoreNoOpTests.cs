using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class ContentStoreNoOpTests
{
    private static async Task<RowContentStore> Store(RowHeapTests.Stream stream)
    {
        var layout = new RowStoreHostLayout(2, [0], [0], [1])
        {
            DeferredPositions = [1],
            StoredColumnOfPosition = [0]
        };
        var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout,
            new RowHeapOptions(), GlobalMemoryManager.Instance);
        store.HashHookForTests = _ => 7;
        return store;
    }

    private static async Task<ulong[]> Apply(RowContentStore store, params (string Text, int Weight)[] rows)
    {
        var allocator = GlobalMemoryManager.Instance;
        using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]);
        using var weights = new PrimitiveList<int>(allocator);
        foreach (var row in rows)
        {
            batch.Columns[0].Add(new Int64Value(1));
            batch.Columns[1].Add(new StringValue(row.Text));
            weights.Add(row.Weight);
        }
        using var references = Column.Create(allocator);
        await store.ApplyAsync(batch, weights, references);
        return Enumerable.Range(0, rows.Length).Select(i => (ulong)references.GetValueAt(i, default).AsLong).ToArray();
    }

    private static async Task Checkpoint(RowHeapTests.Stream stream, RowContentStore store)
    {
        await store.BeginCheckpointAsync();
        await store.CheckpointAsync();
        await stream.Manager.CheckpointAsync();
    }

    [Fact]
    public async Task CancellationWithinEachStoredContentDoesNotRewriteSharedEntry()
    {
        using var stream = await Open();
        using var store = await Store(stream);
        var first = await Apply(store, ("a", 1), ("b", 2), ("c", -3));

        var current = await Apply(store, ("b", 4), ("a", -9), ("c", -2), ("a", 9), ("b", -4), ("c", 2));

        Assert.Equal(new[] { first[1], first[0], first[2], first[0], first[1], first[2] }, current);
        Assert.Equal(0, store.LastWrites);
        Assert.Equal(0, store.LastLeafHits);
        Assert.Equal(3, store.Store.RowCount);
        Assert.Equal(0, store.Store.WaitingRows);
        await Apply(store, ("a", -1), ("b", -2), ("c", 3));
        await Checkpoint(stream, store);
        await Checkpoint(stream, store);
        foreach (var reference in first)
        {
            Assert.False(store.Store.Heap.IsLive(reference));
        }
    }

    [Fact]
    public async Task CancellationAcrossDifferentContentsStillWritesTheirChangedWeights()
    {
        using var stream = await Open();
        using var store = await Store(stream);
        var first = await Apply(store, ("a", 1), ("b", 1));

        var current = await Apply(store, ("a", -1), ("b", 1));

        Assert.Equal(first, current);
        Assert.Equal(1, store.LastWrites);
        Assert.Equal(1, store.Store.WaitingRows);
        var last = await Apply(store, ("b", -2));
        Assert.Equal(first[1], last[0]);
        await Checkpoint(stream, store);
        await Checkpoint(stream, store);
        Assert.False(store.Store.Heap.IsLive(first[0]));
        Assert.False(store.Store.Heap.IsLive(first[1]));
    }

    [Fact]
    public async Task UnmatchedNetZeroContentIsAppendedAndRetiredWithoutReplacingLiveContents()
    {
        using var stream = await Open();
        using var store = await Store(stream);
        var first = await Apply(store, ("a", 1), ("b", 1));

        var current = await Apply(store, ("c", 1), ("a", 1), ("c", -1), ("a", -1));

        Assert.Equal(current[0], current[2]);
        Assert.NotEqual(first[0], current[0]);
        Assert.NotEqual(first[1], current[0]);
        Assert.Equal(first[0], current[1]);
        Assert.Equal(first[0], current[3]);
        Assert.Equal(3, store.Store.RowCount);
        Assert.Equal(1, store.Store.WaitingRows);
        Assert.True(store.Store.Heap.IsLive(current[0]));
        await Checkpoint(stream, store);
        await Checkpoint(stream, store);
        Assert.False(store.Store.Heap.IsLive(current[0]));
        Assert.True(store.Store.Heap.IsLive(first[0]));
        Assert.True(store.Store.Heap.IsLive(first[1]));
        var again = await Apply(store, ("a", 1), ("b", 1));
        Assert.Equal(first, again);
    }
}
