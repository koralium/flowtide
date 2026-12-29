using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.LateMaterialization;

public class UnionColumnCompareTests
{
    [Fact]
    public void NestedUnionComparisonKeepsTheOuterStructValue()
    {
        using var left = Column.Create(GlobalMemoryManager.Instance);
        using var right = Column.Create(GlobalMemoryManager.Instance);
        var innerHeader = StructHeader.Create("n");
        var outerHeader = StructHeader.Create("child", "tail");
        left.Add(new StructValue(outerHeader, new StructValue(innerHeader, new Int64Value(3)), new Int64Value(4)));
        left.Add(new StringValue("outer union"));
        left.Add(new StructValue(outerHeader, new StructValue(innerHeader, new StringValue("inner union")), new Int64Value(4)));
        right.Add(new StructValue(outerHeader, new StructValue(innerHeader, new Int64Value(3)), new Int64Value(5)));
        right.Add(new StructValue(outerHeader, new StructValue(innerHeader, new Int64Value(3)), new Int64Value(4)));
        for (int i = 0; i < left.Count; i++)
        {
            for (int j = 0; j < right.Count; j++)
            {
                int expected = DataValueComparer.CompareTo(left.GetValueAt(i, default), right.GetValueAt(j, default));
                Assert.Equal(Math.Sign(expected), Math.Sign(left.CompareTo(right, i, j)));
                Assert.Equal(-Math.Sign(expected), Math.Sign(right.CompareTo(left, j, i)));
            }
        }
    }

    [Theory]
    [InlineData("map", false)]
    [InlineData("map", true)]
    [InlineData("list", false)]
    [InlineData("list", true)]
    [InlineData("struct", false)]
    [InlineData("struct", true)]
    public async Task VerifyingNestedValuesAcrossUnionRepresentationDoesNotAllocate(string kind, bool mixedBatch)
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
        var elements = Enumerable.Range(0, 10).Select(i => (IDataValue)new Int64Value(i)).ToArray();
        IDataValue value = kind switch
        {
            "map" => new MapValue(elements.Select((item, i) => new KeyValuePair<IDataValue, IDataValue>(new StringValue("k" + i), item)).ToArray()),
            "list" => new ListValue(elements),
            "struct" => new StructValue(StructHeader.Create(Enumerable.Range(0, 10).Select(i => "k" + i).ToArray()), elements),
            _ => throw new ArgumentOutOfRangeException(nameof(kind))
        };
        batch.Columns[0].Add(value);
        page.Columns[0].Add(value);
        if (mixedBatch)
        {
            batch.Columns[0].Add(new StringValue("mixed"));
        }
        else
        {
            page.Columns[0].Add(new StringValue("mixed"));
        }
        using var firstWeights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
        for (int i = 0; i < page.Count; i++)
        {
            firstWeights.Add(1);
        }
        using var firstReferences = Column.Create(GlobalMemoryManager.Instance);
        await store.ApplyAsync(page, firstWeights, firstReferences);
        using var nextWeights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
        for (int i = 0; i < batch.Count; i++)
        {
            nextWeights.Add(1);
        }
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

        Assert.True(allocated == 0, $"Verifying 1,000 {kind} values across union/concrete columns (mixed batch={mixedBatch}) allocated {allocated} managed bytes.");
    }
}
