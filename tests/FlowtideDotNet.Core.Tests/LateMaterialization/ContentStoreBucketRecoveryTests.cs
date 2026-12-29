using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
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

public class ContentStoreBucketRecoveryTests
{
    private static async Task<RowContentStore> Store(RowHeapTests.Stream stream)
    {
        var layout = new RowStoreHostLayout(2, [0], [0], [1]);
        var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout,
            new RowHeapOptions() { PageTargetBytes = 2000, WriteQueueCapacity = 1 }, GlobalMemoryManager.Instance);
        store.HashHookForTests = _ => 0;
        return store;
    }

    private static async Task<ulong[]> Apply(RowContentStore store, IReadOnlyList<(int Key, int Content)> rows, int weight)
    {
        var allocator = GlobalMemoryManager.Instance;
        using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]);
        using var weights = new PrimitiveList<int>(allocator);
        foreach (var row in rows)
        {
            batch.Columns[0].Add(new Int64Value(row.Key));
            batch.Columns[1].Add(new Int64Value(row.Content));
            weights.Add(weight);
        }
        using var references = Column.Create(allocator);
        await store.ApplyAsync(batch, weights, references);
        var result = new ulong[rows.Count];
        for (int i = 0; i < result.Length; i++)
        {
            result[i] = (ulong)references.GetValueAt(i, default).AsLong;
        }
        return result;
    }

    private static async Task<(int Leaves, int Entries)> Counts(RowContentStore store)
    {
        var field = typeof(RowContentStore).GetField("_tree", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(store)!;
        using var iterator = tree.CreateIterator();
        await iterator.SeekFirst();
        int leaves = 0;
        int entries = 0;
        await foreach (var page in iterator)
        {
            leaves++;
            foreach (var entry in page)
            {
                entries++;
            }
        }
        return (leaves, entries);
    }

    private static async Task Checkpoint(RowHeapTests.Stream stream, RowContentStore store)
    {
        await store.BeginCheckpointAsync();
        await store.CheckpointAsync();
        await stream.Manager.CheckpointAsync();
    }

    [Fact]
    public async Task MixedCollisionBucketsSurviveLeafSplitsRestartAndRemoval()
    {
        var rows = new List<(int Key, int Content)>();
        for (int key = 0; key < 512; key++)
        {
            for (int content = 0; content < (key % 2 == 0 ? 64 : 1); content++)
            {
                rows.Add((key, content));
            }
        }
        var provider = new MemoryFileProvider();
        var first = new Dictionary<(int Key, int Content), ulong>();
        using (var stream = await Open(provider, cachePages: 64))
        {
            using var store = await Store(stream);
            var references = await Apply(store, rows, 1);
            Assert.Equal(rows.Count, references.Distinct().Count());
            for (int i = 0; i < rows.Count; i++)
            {
                first.Add(rows[i], references[i]);
            }
            var counts = await Counts(store);
            Assert.Equal(512, counts.Entries);
            Assert.True(counts.Leaves > 1, $"Expected split collision-bucket leaves, got {counts.Leaves}.");
            await Checkpoint(stream, store);
        }

        using (var stream = await Open(provider, cachePages: 64))
        {
            using var store = await Store(stream);
            var random = new Random(31);
            var removed = rows.Where(row => row.Content > 0).OrderBy(_ => random.Next()).ToArray();
            var references = await Apply(store, removed, -1);
            for (int i = 0; i < removed.Length; i++)
            {
                Assert.Equal(first[removed[i]], references[i]);
            }
            Assert.True(store.VerifyColdLoads > 0);
            Assert.Equal(512, (await Counts(store)).Entries);
            await Checkpoint(stream, store);
        }

        using (var stream = await Open(provider, cachePages: 64))
        {
            using var store = await Store(stream);
            var removed = rows.Where(row => row.Content == 0).Reverse().ToArray();
            var references = await Apply(store, removed, -1);
            for (int i = 0; i < removed.Length; i++)
            {
                Assert.Equal(first[removed[i]], references[i]);
            }
            Assert.Equal(0, (await Counts(store)).Entries);
            await Checkpoint(stream, store);
        }
    }
}
