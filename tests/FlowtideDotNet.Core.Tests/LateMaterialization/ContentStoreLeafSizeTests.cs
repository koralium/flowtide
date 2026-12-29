using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Reflection;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class ContentStoreLeafSizeTests
{
    [Fact]
    public async Task CollisionBucketValuesCountTowardBulkLeafSizing()
    {
        var allocator = GlobalMemoryManager.Instance;
        using var stream = await Open();
        var layout = new RowStoreHostLayout(2, [0], [0], [1]);
        using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), allocator);
        store.HashHookForTests = _ => 0;
        using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]);
        using var weights = new PrimitiveList<int>(allocator);
        for (int key = 0; key < 128; key++)
        {
            for (int content = 0; content < 64; content++)
            {
                batch.Columns[0].Add(new Int64Value(key));
                batch.Columns[1].Add(new Int64Value(content));
                weights.Add(1);
            }
        }
        using var references = Column.Create(allocator);
        await store.ApplyAsync(batch, weights, references);

        var field = typeof(RowContentStore).GetField("_tree", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(store)!;
        using var iterator = tree.CreateIterator();
        await iterator.SeekFirst();
        var sizes = new List<int>();
        await foreach (var page in iterator)
        {
            sizes.Add(page.CurrentPage.ByteSize);
        }

        Assert.True(sizes.Max() <= 2 * 32 * 1024, $"128 separate collision buckets occupy leaf sizes [{string.Join(", ", sizes)}] despite a 32768-byte target.");
    }
}
