using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.Operators;

public sealed class BEpsilonCascadeIdentityReviewTests
{
    [Fact]
    public void BEpsilonCascadePendingSpillSurvivesForegroundDescentAndBucketRecreation()
    {
        var alloc = GlobalMemoryManager.Instance;
        var key = Column.Create(alloc);
        key.Add(new Int64Value(1));
        var weights = new PrimitiveList<int>(alloc, 1);
        weights.Add(1);
        var iterations = new PrimitiveList<uint>(alloc, 1);
        iterations.Add(0);
        var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { key }));
        batch.Rent(1);
        var indices = new PrimitiveList<int>(alloc, 1);
        indices.Add(0);
        var foldedWeights = new PrimitiveList<int>(alloc, 1);
        foldedWeights.Add(1);
        using var entry = new BEpsilonIncomingBatch(batch, batch.EventBatchData, indices, foldedWeights, 1, 100);
        var slices = new List<BEpsilonMemSlice> { new(entry, 0, 1) };
        var to20 = new List<(int, long, long, int, int)> { (0, 20, -1, 0, 1) };
        var buckets = new BEpsilonSiblingBuckets(100, 10_000, 1024);

        // The background cascade has routed to height-2 node 20 and is paused before committing its spill.
        var cascadeWork = new List<BEpsilonSpillWorkItem>();
        buckets.PrepareChildSpillWorkForCascade(slices, to20, new List<long> { 20 }, 10, 2, 100, cascadeWork, out _);
        var originalTarget = Assert.Single(cascadeWork).Target;

        // A sparse foreground flush descends through node 20 while the cascade's disk spill is pending.
        var frontier = new List<BEpsilonBucket>();
        buckets.AttachRoutedInternalSlices(slices, to20, 10, 2, frontier, new HashSet<long>());
        Assert.Same(originalTarget, Assert.Single(frontier));
        var l1Order = new List<long>();
        buckets.DetachInternalAndRouteChildren(originalTarget,
            new List<(int, long, long, int, int)> { (0, 30, -1, 0, 1) },
            new List<long> { 30 }, 20, 1, null, null, l1Order);
        var foregroundWork = new List<BEpsilonSpillWorkItem>();
        buckets.RefreshOrderAndDetachSpillWork(l1Order, foregroundWork, out _);
        buckets.CommitSpilledPages(foregroundWork,
            new[] { new List<BEpsilonBufferPageRef> { new(101, 0) } }, new long[1], false);

        // A later broad flush stops at height 2 and recreates node 20 before the old spill completes.
        var nextFrontier = new List<BEpsilonBucket>();
        buckets.AttachRoutedInternalSlices(slices, to20, 10, 2, nextFrontier, new HashSet<long>());
        var replacementWork = new List<BEpsilonSpillWorkItem>();
        buckets.RefreshOrderAndDetachSpillWork(new List<long>(), replacementWork, out _);
        buckets.CommitSpilledPages(replacementWork,
            new[] { new List<BEpsilonBufferPageRef> { new(102, 0) } }, new long[1], false);

        // Both independently owned spills must remain visible after the paused background work resumes.
        buckets.CommitSpilledPages(cascadeWork,
            new[] { new List<BEpsilonBufferPageRef> { new(103, 0) } }, new long[1], true);
        var drainedPages = new List<long>();
        while (buckets.TryTakeNextBucketImmediate() is { } item)
        {
            drainedPages.AddRange(item.Pages.Select(p => p.PageId));
            buckets.ReleaseInFlightBytes(item.ByteSize, item);
        }
        Assert.Equal(new long[] { 101, 102, 103 }, drainedPages.OrderBy(p => p));
        Assert.Equal(0, buckets.TotalBufferedBytes);
    }

    [Fact]
    public void BEpsilonTreeBudgetMustNotGrowFromChurnWithNoLiveBuckets()
    {
        var buckets = new BEpsilonSiblingBuckets(4L * 1024 * 1024, 0, 240 * 1024);
        long initialBudget = buckets.EffectiveMaxBufferedBytes;
        for (int i = 0; i < 10; i++)
        {
            buckets.RecordDrainedLeafBytes(8L * 1024 * 1024 * 1024);
        }
        Assert.Equal(0, buckets.BucketCount);
        Assert.Equal(0, buckets.TotalBufferedBytes);
        Assert.Equal(initialBudget, buckets.EffectiveMaxBufferedBytes);
    }
}
