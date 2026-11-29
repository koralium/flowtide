using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class ContentStoreUnchangedEntryTests
{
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

    [Fact]
    public async Task EntryWithSeveralContentsIsNotWrittenWhenNoWeightChanges()
    {
        using var stream = await Open();
        var layout = new RowStoreHostLayout(2, [0], [0], [1])
        {
            DeferredPositions = [1],
            StoredColumnOfPosition = [0]
        };
        using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);
        store.HashHookForTests = _ => 7;
        var original = await Apply(store, ("a", 1), ("b", 1));

        var again = await Apply(store, ("a", 1), ("b", 1), ("a", -1), ("b", -1));
        Assert.Equal(0, store.LastWrites);
        Assert.Equal(new[] { original[0], original[1], original[0], original[1] }, again);

        var removed = await Apply(store, ("b", -1));
        Assert.Equal(1, store.LastWrites);
        Assert.Equal(original[1], removed[0]);
        var last = await Apply(store, ("a", -1));
        Assert.Equal(original[0], last[0]);
    }
}
