using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class SeparatorSearchFormRuleTests
{
    private static EventBatchData Batch(params (long First, long Second)[] rows)
    {
        var first = new Column(GlobalMemoryManager.Instance);
        var second = new Column(GlobalMemoryManager.Instance);
        foreach (var row in rows)
        {
            first.Add(new Int64Value(row.First));
            second.Add(new Int64Value(row.Second));
        }
        return new EventBatchData(new IColumn[] { first, second });
    }

    [Theory]
    [InlineData(false, JoinComparisonType.LessThan)]
    [InlineData(true, JoinComparisonType.LessThan)]
    [InlineData(false, JoinComparisonType.LessThanOrEqual)]
    [InlineData(true, JoinComparisonType.LessThanOrEqual)]
    public void ALeadingInequalityWithMorePositionsIsRefused(bool multiJoin, JoinComparisonType op)
    {
        // Rows past the inequality are not ordered by the second column
        var order = new List<int> { 0, 1 };
        var operators = new List<JoinComparisonType> { op, JoinComparisonType.Equal };
        IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer = multiJoin
            ? new MultiJoinSearchComparer(order, order, operators)
            : new MergeJoinSearchComparer(order, order, operators);
        var treeComparer = new MergeJoinInsertComparer(order, 2);
        Assert.False(treeComparer.TryValidateSeparatorSearch(comparer, SeparatorSearchPath.BulkBoundary, out var reason));
        Assert.Contains("not the last position", reason);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ReadingASearchFormCannotExposeWritableExecutionColumns(bool multiJoin)
    {
        var columns = new List<int> { 0 };
        IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer = multiJoin
            ? new MultiJoinSearchComparer(columns, columns)
            : new MergeJoinSearchComparer(columns, columns);
        var form = (ISeparatorSearchForm)comparer;
        using var keys = new ColumnKeyStorageContainer(2, Batch((10, 1), (20, 2), (30, 3)), 3);
        using var probe = Batch((20, 0));
        var key = new ColumnRowReference { referenceBatch = probe, RowIndex = 0 };
        Assert.Equal(1, comparer.FindIndex(in key, in keys));

        if (form.SearchTreeColumns is int[] writable)
        {
            writable[0] = 1;
        }

        Assert.Equal(1, comparer.FindIndex(in key, in keys));
    }
}
