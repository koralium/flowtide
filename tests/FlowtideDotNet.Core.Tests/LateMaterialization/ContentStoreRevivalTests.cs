using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Hash;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Tree;
using System.Reflection;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class ContentStoreRevivalTests
{
    private const long OtherSecond = -7683720539166127268L;

    private static RowStoreHostLayout Layout() => new(3, [0], [0], [1, 2])
    {
        DeferredPositions = [1, 2],
        StoredColumnOfPosition = [0, 1]
    };

    private static async Task Apply(RowContentStore store, long first, long second, int weight)
    {
        var allocator = GlobalMemoryManager.Instance;
        using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
        batch.Columns[0].Add(new Int64Value(1));
        batch.Columns[1].Add(new Int64Value(first));
        batch.Columns[2].Add(new Int64Value(second));
        using var weights = new PrimitiveList<int>(allocator);
        weights.Add(weight);
        using var references = Column.Create(allocator);
        await store.ApplyAsync(batch, weights, references);
    }

    private static ulong Hash(long first, long second)
    {
        var allocator = GlobalMemoryManager.Instance;
        using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]);
        batch.Columns[0].Add(new Int64Value(first));
        batch.Columns[1].Add(new Int64Value(second));
        return RowIdentityHash.HashRow(batch.Columns, [0, 1], 0);
    }

    private static async Task<int> Entries(RowContentStore store)
    {
        var field = typeof(RowContentStore).GetField("_tree", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(store)!;
        using var iterator = tree.CreateIterator();
        await iterator.SeekFirst();
        int count = 0;
        await foreach (var page in iterator)
        {
            foreach (var entry in page)
            {
                count++;
            }
        }
        return count;
    }

    private static async Task Checkpoint(RowHeapTests.Stream stream, RowContentStore store)
    {
        await store.BeginCheckpointAsync();
        await store.CheckpointAsync();
        await stream.Manager.CheckpointAsync();
    }

    [Fact]
    public async Task AlternatingRevivalOfTwoNaturallyCollidingRowsKeepsIndexBounded()
    {
        Assert.Equal(Hash(0, 0), Hash(1, OtherSecond));
        using var stream = await Open();
        using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
        await Apply(store, 0, 0, 1);
        await Apply(store, 1, OtherSecond, 1);
        var counts = new List<int>();
        for (int cycle = 0; cycle < 20; cycle++)
        {
            await Apply(store, 0, 0, -1);
            await Apply(store, 0, 0, 1);
            await Apply(store, 1, OtherSecond, -1);
            await Apply(store, 1, OtherSecond, 1);
            await Checkpoint(stream, store);
            counts.Add(await Entries(store));
        }

        Assert.True(counts[^1] <= counts[0], $"Two live contents retained {counts[0]} index entries after one cycle and {counts[^1]} after twenty cycles, using their natural hashes.");
    }

    [Fact]
    public async Task CollidingRowsLeaveNoEntryAcrossACheckpointAndRestart()
    {
        var provider = new MemoryFileProvider();
        ulong third = Hash(2, 0);
        using (var stream = await Open(provider))
        {
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            await Checkpoint(stream, store);
            store.HashHookForTests = h => h == third ? 8UL : 7UL;
            await Apply(store, 0, 0, 1);
            await Apply(store, 2, 0, 1);
            await Apply(store, 1, OtherSecond, 1);
            await Apply(store, 1, OtherSecond, -1);
            await Apply(store, 0, 0, -1);
            await Checkpoint(stream, store);
        }
        using (var stream = await Open(provider))
        {
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = h => h == third ? 8UL : 7UL;
            await Apply(store, 2, 0, -1);

            Assert.Equal(0, await Entries(store));
        }
    }
}
