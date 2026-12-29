// Licensed under the Apache License, Version 2.0 (the "License")
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests;

public class BPlusTreeBulkSearchRentCleanupReviewTests
{
    private sealed class GroupTenComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
    {
        private readonly long _divisor;
        public GroupTenComparer(long divisor) => _divisor = divisor;
        public bool SeekNextPageForValue => true;
        public int CompareTo(in long x, in long y) => (x / _divisor).CompareTo(y / _divisor);
        public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index)
            => (key / _divisor).CompareTo(keyContainer.Get(index) / _divisor);
        public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer)
            => FindBoundries(in key, in keyContainer, 0, keyContainer.Count - 1).lowerBounds;
        public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex)
        {
            long target = key / _divisor;
            int lo = startIndex, hi = endIndex, first = -1;
            while (lo <= hi)
            {
                int mid = lo + ((hi - lo) >> 1);
                long v = keyContainer.Get(mid) / _divisor;
                if (v == target) { first = mid; hi = mid - 1; }
                else if (v < target) lo = mid + 1;
                else hi = mid - 1;
            }
            if (first < 0) return new FindBoundriesResult(~lo, ~lo);
            int last = first;
            lo = first + 1;
            hi = endIndex;
            while (lo <= hi)
            {
                int mid = lo + ((hi - lo) >> 1);
                if (keyContainer.Get(mid) / _divisor == target) { last = mid; lo = mid + 1; }
                else hi = mid - 1;
            }
            return new FindBoundriesResult(first, last);
        }
    }

    private sealed class ThrowingBulkComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
    {
        private readonly PrimitiveListComparer<long> _inner = new();
        public bool SeekNextPageForValue => true;
        public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
        public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
        public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
        public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex)
            => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
        public void FindBoundriesBulk(ReadOnlySpan<long> keys, ReadOnlySpan<int> sortedLookup, in PrimitiveListKeyContainer<long> keyContainer, Span<int> lowerBounds, Span<int> upperBounds, Span<int> lookupBuffer)
            => throw new InvalidOperationException("Simulated comparer failure");
    }

    private sealed class RouteToLeftmostComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>, IRouteToLeftmost
    {
        private readonly PrimitiveListComparer<long> _inner = new();
        public bool RouteToLeftmost => true;
        public bool SeekNextPageForValue => true;
        public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
        public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
        public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
        public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex)
            => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
    }

    internal static BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> CreateTree(
        IStateClient<IBPlusTreeNode, BPlusTreeMetadata> client,
        IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>? comparer = null)
    {
        return new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
            client,
            new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
            {
                BucketSize = 8,
                PageSizeBytes = 256,
                Comparer = comparer ?? new PrimitiveListComparer<long>(),
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_VisitPlanHasExactSiblingRanges()
    {
        using var client = new PartialFailureClient();
        var comparer = new PrimitiveListComparer<long>();
        var tree = CreateTree(client, comparer);
        (long[] keys, long[] expected)[] cases =
        [
            ([5], [2]),
            ([10, 10, 20], [2, 3, 4]),
            ([30], [4, 5]),
            ([99], [5]),
            ([5, 25], [2, 4])
        ];
        foreach (var (keys, expected) in cases)
        {
            var mappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var plan = new List<long>();
            var mappingPlanIndices = new List<int>();
            await tree.RouteBatchWithVisitPlanRootAsync(keys, keys.Length,
                Enumerable.Range(0, keys.Length).ToArray(), comparer, mappings,
                new int[keys.Length], new int[keys.Length], new int[keys.Length], plan, mappingPlanIndices);
            Assert.Equal(expected, plan);
            Assert.Equal(mappings.Count, mappingPlanIndices.Count);
            for (int i = 0; i < mappings.Count; i++)
            {
                Assert.Equal(mappings[i].LeafId, plan[mappingPlanIndices[i]]);
            }
        }
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_PrefetchRespectsCombinedHeldAndWaveRentBudget()
    {
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 4, cacheLastTwo: true))
        {
            var comparer = new PrimitiveListComparer<long>();
            var tree = CreateTree(client, comparer);
            using var searcher = tree.CreateBulkSearcher(comparer);
            var keys = new long[] { 5, 15, 25, 35 };
            await searcher.Start(keys, keys.Length);
            int visited = 0;
            while (await searcher.MoveNextLeaf())
            {
                visited++;
            }
            Assert.Equal(4, visited);
            Assert.True(client.BatchFetchCalls > 0);
            Assert.True(client.MaxObservedExternalRents <= client.MaxHeldPages,
                $"Peak external rents {client.MaxObservedExternalRents} exceeded budget {client.MaxHeldPages}");
            Assert.Equal(0, client.CurrentExternalRents());
        }

        // Five leaves with MaxHeldPages=6 and three cached tail leaves (3 held + 2 cold wave <= 6; dropping -_activeHeldCount peaks at 8).
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 6, cachedLeafIds: [4, 5]))
        {
            client.AppendLeaf(6, separatorForPrevious: 40, key: 45, cached: true);
            var comparer = new PrimitiveListComparer<long>();
            var tree = CreateTree(client, comparer);
            using var searcher = tree.CreateBulkSearcher(comparer);
            long[] keys = [5, 15, 25, 35, 45];
            await searcher.Start(keys, keys.Length);
            int visited = 0;
            while (await searcher.MoveNextLeaf())
            {
                visited++;
            }
            Assert.Equal(5, visited);
            Assert.True(client.BatchFetchCalls > 0);
            Assert.True(client.MaxObservedExternalRents <= client.MaxHeldPages,
                $"Peak external rents {client.MaxObservedExternalRents} exceeded budget {client.MaxHeldPages}");
            Assert.Equal(0, client.CurrentExternalRents());
        }
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_BatchFailureReleasesStartHeldRentsBeforeDispose()
    {
        using var client = new PartialFailureClient();
        var comparer = new PrimitiveListComparer<long>();
        var tree = CreateTree(client, comparer);
        using var searcher = tree.CreateBulkSearcher(comparer);
        var keys = new long[] { 5, 15, 25, 35 };
        await searcher.Start(keys, keys.Length);
        Assert.Equal(2, client.LastLeaf.RentCount);

        await Assert.ThrowsAsync<IOException>(async () => await searcher.MoveNextLeaf());

        Assert.Equal(1, client.BatchFetchCalls);
        Assert.Equal(1, client.FirstLeaf.RentCount);
        Assert.Equal(1, client.LastLeaf.RentCount);
        Assert.Equal(0, client.CurrentExternalRents());
        // Disable batch failure before retrying so missing terminal-abort state fails by Assert.False rather than throwing.
        client.FailBatch = false;
        Assert.False(await searcher.MoveNextLeaf());
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_CarryOverWaveFailure_ReleasesCurrentCachedWaveAndPartialRentsBeforeDispose()
    {
        // All 4 leaves share group 0 under GroupTenComparer(100): leaves 2 and 5 are cached, leaves 3 and 4 are cold.
        using var client = new PartialFailureClient(failBatch: true, maxHeldPages: 8, cachedLeafIds: [2, 5]);
        var groupComparer = new GroupTenComparer(100);
        var tree = CreateTree(client);
        using var searcher = tree.CreateBulkSearcher(groupComparer);
        long[] keys = [5];
        await searcher.Start(keys, keys.Length);

        // Leaf 2 is held from Start -> MoveNextLeaf #1 succeeds with _currentLeaf = leaf 2 and carry-over into leaf 3.
        Assert.True(await searcher.MoveNextLeaf());
        Assert.Equal(2, searcher.CurrentLeaf.Id);

        // MoveNextLeaf #2 triggers carry-over wave [3 (cold), 4 (cold), 5 (cached)], populates results[0]=leaf 3, then throws.
        await Assert.ThrowsAsync<IOException>(async () => await searcher.MoveNextLeaf());

        // Every leaf (_currentLeaf=2, partial result=3, cached wave leaf=5) must be released before Dispose().
        Assert.Equal(1, client.BatchFetchCalls);
        Assert.Equal(0, client.CurrentExternalRents());
        // Failed pass is terminal: retrying MoveNextLeaf returns false cleanly.
        Assert.False(await searcher.MoveNextLeaf());
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_WaveFallbackGetValueFailure_ReleasesWaveHeldAndCurrentRentsBeforeDispose()
    {
        // Batch fetch returns null for target leaf 3 (forcing GetValue fallback) while populating leaf 4, and leaf 5 is cached.
        using var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8, cachedLeafIds: [2, 5])
        {
            OmitFirstBatchResultAndThrowFallbackGetValue = true
        };
        var tree = CreateTree(client);
        using var searcher = tree.CreateBulkSearcher(new GroupTenComparer(100));
        await searcher.Start([5], 1);
        Assert.True(await searcher.MoveNextLeaf());
        Assert.Equal(2, searcher.CurrentLeaf.Id);

        await Assert.ThrowsAsync<IOException>(async () => await searcher.MoveNextLeaf());

        Assert.Equal(1, client.BatchFetchCalls);
        Assert.Equal(0, client.CurrentExternalRents());
        Assert.False(await searcher.MoveNextLeaf());
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_MidWaveRestartAndTerminalFalse_ReleaseWaveRentsBeforeDispose()
    {
        using var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8, cachedLeafIds: [5]);
        var comparer = new PrimitiveListComparer<long>();
        var tree = CreateTree(client, comparer);
        using var searcher = tree.CreateBulkSearcher(comparer);
        long[] keys = [5, 15, 25, 35];

        // 1. Mid-wave restart: MoveNextLeaf #1 prefetches wave [2, 3, 4, 5], consumes 2, leaves 3..5 rented in wave.
        await searcher.Start(keys, keys.Length);
        Assert.True(await searcher.MoveNextLeaf());
        Assert.Equal(1, client.BatchFetchCalls);
        Assert.True(client.CurrentExternalRents() >= 3);

        // Restarting with a single cold key immediately releases all prior wave and current rents.
        long[] singleCold = [15];
        await searcher.Start(singleCold, singleCold.Length);
        Assert.Equal(0, client.CurrentExternalRents());

        // 2. Terminal false releases unvisited trailing wave leaves before Dispose().
        using var groupClient = new PartialFailureClient(failBatch: false, maxHeldPages: 8, cachedLeafIds: []);
        var groupTree = CreateTree(groupClient);
        using var groupSearcher = groupTree.CreateBulkSearcher(new GroupTenComparer(100));
        // Leaf 3 gets key 150 (outside group 0) so carry-over stops at leaf 3 while wave still holds leaves 4 and 5.
        groupClient.SetLeafKey(3, 150);
        await groupSearcher.Start([5], 1);
        Assert.True(await groupSearcher.MoveNextLeaf());
        Assert.True(await groupSearcher.MoveNextLeaf());
        Assert.True(groupClient.CurrentExternalRents() >= 2);
        Assert.False(await groupSearcher.MoveNextLeaf());
        Assert.Equal(0, groupClient.CurrentExternalRents());
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_WaveSkip_MissCountLt2_MaxHeld2_AndRouteToLeftmost_PreserveZeroExternalRents()
    {
        // 1. TryTakeWaveLeaf skips unvisited leaf 4 when jumping from leaf 3 to leaf 5, releasing leaf 4 immediately.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8, cachedLeafIds: []))
        {
            client.SetRootSeparator(2, 250);
            client.SetLeafKey(3, 150);
            client.SetLeafKey(4, 200);
            client.SetLeafKey(5, 350);
            var tree = CreateTree(client);
            using var searcher = tree.CreateBulkSearcher(new GroupTenComparer(100));
            long[] keys = [5, 350];
            await searcher.Start(keys, keys.Length);
            Assert.True(await searcher.MoveNextLeaf());
            Assert.Equal(2, searcher.CurrentLeaf.Id);
            Assert.Equal(2, client.GetLeaf(4).RentCount);
            Assert.True(await searcher.MoveNextLeaf());
            Assert.Equal(3, searcher.CurrentLeaf.Id);
            Assert.Equal(2, client.GetLeaf(4).RentCount);
            // Leaf 3 key 150 stops carry-over for group 0, so MoveNextLeaf jumps directly to mapping 1 (leaf 5), skipping leaf 4.
            Assert.True(await searcher.MoveNextLeaf());
            Assert.Equal(5, searcher.CurrentLeaf.Id);
            Assert.Equal(1, client.GetLeaf(4).RentCount);
            Assert.False(await searcher.MoveNextLeaf());
            Assert.Equal(0, client.CurrentExternalRents());
        }

        // 2. missCount < 2 (only leaf 2 cold, leaves 3..5 cached) aborts wave cleanly with 0 batch fetches and 0 leaks.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8, cachedLeafIds: [3, 4, 5]))
        {
            var tree = CreateTree(client);
            using var searcher = tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            long[] keys = [5, 15, 25, 35];
            await searcher.Start(keys, keys.Length);
            int visited = 0;
            while (await searcher.MoveNextLeaf()) visited++;
            Assert.Equal(4, visited);
            Assert.Equal(0, client.BatchFetchCalls);
            Assert.Equal(0, client.CurrentExternalRents());
        }

        // 3. MaxHeldPages == 2 keeps combined external rents <= 2 and completes cleanly.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 2, cachedLeafIds: []))
        {
            var tree = CreateTree(client);
            using var searcher = tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            long[] keys = [5, 15, 25, 35];
            await searcher.Start(keys, keys.Length);
            int visited = 0;
            while (await searcher.MoveNextLeaf()) visited++;
            Assert.Equal(4, visited);
            Assert.True(client.MaxObservedExternalRents <= 2);
            Assert.Equal(0, client.CurrentExternalRents());
        }

        // 4. IRouteToLeftmost on a spilled tree runs cleanly with zero leaked rents.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8, cachedLeafIds: []))
        {
            var tree = CreateTree(client);
            using var searcher = tree.CreateBulkSearcher(new RouteToLeftmostComparer());
            long[] keys = [5];
            await searcher.Start(keys, keys.Length);
            int matches = 0;
            while (await searcher.MoveNextLeaf())
            {
                matches += searcher.CurrentResults.Count(r => r.Found);
            }
            Assert.Equal(1, matches);
            Assert.Equal(0, client.CurrentExternalRents());
        }
    }

    [Fact]
    public async Task RouteBatchWithVisitPlan_ExceptionAndDepthZero_AndTryPreparePlanWaveMidLoopThrow_ReleaseRents()
    {
        // 1. Throwing comparer inside RouteBatchWithVisitPlanInternalAsync returns internal node via try/finally.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8))
        {
            var tree = CreateTree(client);
            var keys = new long[] { 5, 15 };
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await tree.RouteBatchWithVisitPlanRootAsync(
                    keys, keys.Length, [0, 1], new ThrowingBulkComparer(),
                    new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>(),
                    new int[2], new int[2], new int[2], new List<long>()));
            Assert.Equal(0, client.CurrentExternalRents());
        }

        // 2. Depth == 0 routes directly to root leaf with empty visitPlan.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8, depthZero: true))
        {
            var tree = CreateTree(client);
            var mappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var plan = new List<long>();
            await tree.RouteBatchWithVisitPlanRootAsync(
                new long[] { 5 }, 1, [0], new PrimitiveListComparer<long>(), mappings, new int[1], new int[1], new int[1], plan);
            Assert.Single(mappings);
            Assert.Empty(plan);
        }

        // 3. TryGetCachedValue throwing mid-loop in TryPreparePlanWave releases already-rented wave leaves immediately.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8, cachedLeafIds: [3], throwCachedProbeOnLeafId: 4))
        {
            var tree = CreateTree(client);
            using var searcher = tree.CreateBulkSearcher(new GroupTenComparer(100));
            client.EnableCachedProbeThrow = false;
            await searcher.Start([5], 1);
            client.EnableCachedProbeThrow = true;
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await searcher.MoveNextLeaf());
            // Wave slot 1 (leaf 3) rented before leaf 4 threw must be returned immediately (leaf 3 keeps only its owner rent = 1).
            Assert.Equal(1, client.GetLeaf(3).RentCount);
            searcher.Dispose();
            Assert.Equal(0, client.CurrentExternalRents());
        }

        // 4. TryPrepareMappingWave mid-loop probe throw releases earlier cached wave rents immediately.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 10, cachedLeafIds: [3, 4, 5], throwCachedProbeOnLeafId: 9))
        {
            // Append leaves 6..9: MaxHeldPages=10 caps Start holds at 5 (leaves 3..7), leaving 8 (cached) and 9 (throws) unprobed.
            client.AppendLeaf(6, separatorForPrevious: 40, key: 45, cached: true);
            client.AppendLeaf(7, separatorForPrevious: 50, key: 55, cached: true);
            client.AppendLeaf(8, separatorForPrevious: 60, key: 65, cached: true);
            client.AppendLeaf(9, separatorForPrevious: 70, key: 75, cached: false);
            var tree = CreateTree(client);
            using var searcher = tree.CreateFirstMatchBulkSearcher(new PrimitiveListComparer<long>());
            client.EnableCachedProbeThrow = false;
            await searcher.Start([5, 15, 25, 35, 45, 55, 65, 75], 8);
            Assert.Equal(2, client.GetLeaf(7).RentCount);
            Assert.Equal(1, client.GetLeaf(8).RentCount);
            client.EnableCachedProbeThrow = true;
            // Wave budget = 10 - 5 - 1 = 4 (scanLimit = 8): slot 0 = cold leaf 2, slot 1 = cached leaf 8 (rented), slot 2 = leaf 9 (throws).
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await searcher.MoveNextLeaf());
            Assert.Equal(1, client.GetLeaf(8).RentCount);
            searcher.Dispose();
            Assert.Equal(0, client.CurrentExternalRents());
        }

        // 5. Held mapping duplicate wave rent is released immediately when TakeHeldLeaf_Spilled consumes the held leaf.
        using (var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8, cachedLeafIds: [5]))
        {
            var tree = CreateTree(client);
            using var searcher = tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            await searcher.Start([5, 15, 25, 35], 4);
            Assert.Equal(2, client.GetLeaf(5).RentCount);
            // Wave 1 populates [2, 3, 4, 5], adding a duplicate wave rent on held leaf 5 (RentCount == 3).
            Assert.True(await searcher.MoveNextLeaf());
            Assert.Equal(3, client.GetLeaf(5).RentCount);
            Assert.True(await searcher.MoveNextLeaf());
            Assert.True(await searcher.MoveNextLeaf());
            // MoveNextLeaf #4 takes held leaf 5 as _currentLeaf and immediately releases the duplicate wave slot (RentCount == 2, not 3).
            Assert.True(await searcher.MoveNextLeaf());
            Assert.Equal(5, searcher.CurrentLeaf.Id);
            Assert.Equal(2, client.GetLeaf(5).RentCount);
            Assert.False(await searcher.MoveNextLeaf());
            Assert.Equal(0, client.CurrentExternalRents());
        }
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_FirstWaveThenUnplannedLeaf_KeepsRentsWithinMaxHeldPages()
    {
        // All leaves cold. Key 7 routes to leaf 2, misses there and carries over to unmapped leaf 3.
        using var client = new PartialFailureClient(failBatch: false, maxHeldPages: 3, cachedLeafIds: []);
        var comparer = new PrimitiveListComparer<long>();
        var tree = CreateTree(client, comparer);
        using var searcher = tree.CreateFirstMatchBulkSearcher(comparer);
        long[] keys = [7, 25, 35];
        await searcher.Start(keys, keys.Length);
        int found = 0;
        while (await searcher.MoveNextLeaf())
        {
            found += searcher.CurrentResults.Count(r => r.Found);
        }
        Assert.Equal(2, found);
        Assert.Equal(1, client.BatchFetchCalls);
        Assert.True(client.MaxObservedExternalRents <= client.MaxHeldPages,
            $"Peak external rents {client.MaxObservedExternalRents} exceeded budget {client.MaxHeldPages}");
        Assert.Equal(0, client.CurrentExternalRents());
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_MappingWave_DoesNotBatchFetchCachedLeavesSkippedByHoldCap()
    {
        // Only leaf 2 is cold. MaxHeldPages 4 caps Start holds at 1 (leaf 3), leaving cached leaves 4 and 5 unprobed at Start.
        using var client = new PartialFailureClient(failBatch: false, maxHeldPages: 4, cachedLeafIds: [3, 4, 5]);
        var comparer = new PrimitiveListComparer<long>();
        var tree = CreateTree(client, comparer);
        using var searcher = tree.CreateFirstMatchBulkSearcher(comparer);
        long[] keys = [5, 15, 25, 35];
        await searcher.Start(keys, keys.Length);
        int visited = 0;
        while (await searcher.MoveNextLeaf())
        {
            visited++;
        }
        Assert.Equal(4, visited);
        // One real miss forms no wave.
        Assert.Equal(0, client.BatchFetchCalls);
        Assert.Equal(0, client.CurrentExternalRents());
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_OversizedLeafVisitPlan_IsTrimmedOnNextStartAndDispose()
    {
        using var client = new PartialFailureClient(failBatch: false, maxHeldPages: 8);
        var tree = CreateTree(client);
        using var searcher = tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
        var planField = searcher.GetType().GetField("_leafVisitPlan", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var indexField = searcher.GetType().GetField("_mappingPlanIndices", BindingFlags.Instance | BindingFlags.NonPublic)!;

        // Seed oversized plan and index lists (> 4096 capacity) to verify ResetPlanBuffers releases both.
        planField.SetValue(searcher, new List<long>(8192));
        indexField.SetValue(searcher, new List<int>(8192));
        await searcher.Start([5], 1);
        var planAfterStart = (List<long>?)planField.GetValue(searcher);
        var indicesAfterStart = (List<int>?)indexField.GetValue(searcher);
        Assert.NotNull(planAfterStart);
        Assert.NotNull(indicesAfterStart);
        Assert.True(planAfterStart!.Capacity <= 4096);
        Assert.True(indicesAfterStart!.Capacity <= 4096);

        planField.SetValue(searcher, new List<long>(8192));
        indexField.SetValue(searcher, new List<int>(8192));
        searcher.Dispose();
        Assert.Null(planField.GetValue(searcher));
        Assert.Null(indexField.GetValue(searcher));
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_SingleMappingLongCachedContinuationPrefix_StillBatchesColdTail()
    {
        // Single L1 parent with 280 leaves all in group 0: first 270 cached, final 10 cold (pins carry-over cursor advance past 256).
        using var client = new PartialFailureClient(failBatch: false, maxHeldPages: 16, cachedLeafIds: [2, 3, 4, 5]);
        for (long id = 6; id <= 281; id++)
        {
            long sep = (id - 2) * 10;
            client.AppendLeaf(id, separatorForPrevious: sep, key: sep + 5, cached: id <= 271);
        }
        var tree = CreateTree(client);
        using var searcher = tree.CreateBulkSearcher(new GroupTenComparer(100_000));
        await searcher.Start([5], 1);
        int visited = 0;
        while (await searcher.MoveNextLeaf())
        {
            visited++;
        }
        Assert.Equal(280, visited);
        Assert.True(client.BatchFetchCalls > 0, "Carry-over misses after >256 consecutive cached continuation leaves were not batch-fetched");
        Assert.Equal(0, client.CurrentExternalRents());
    }

    [Fact]
    public async Task BPlusTreeBulkSearch_HoldMappedLeavesSpilled_ThrowingProbeReleasesEarlierHeldRentsBeforeDispose()
    {
        using var client = new PartialFailureClient(failBatch: false, maxHeldPages: 10, cachedLeafIds: [2, 3, 4], throwCachedProbeOnLeafId: 4);
        var tree = CreateTree(client);
        using var searcher = tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
        await Assert.ThrowsAsync<InvalidOperationException>(async () => await searcher.Start([5, 15, 25, 35], 4));
        Assert.Equal(0, client.CurrentExternalRents());
    }

    internal sealed class PartialFailureClient : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>, IDisposable
    {
        private readonly Dictionary<long, IBPlusTreeNode> _nodes = new();
        private readonly HashSet<long> _cachedLeafIds;
        private readonly int _maxHeldPages;
        private readonly long _throwCachedProbeOnLeafId;
        public bool FailBatch { get; set; }
        public bool EnableCachedProbeThrow { get; set; } = true;
        public bool OmitFirstBatchResultAndThrowFallbackGetValue { get; set; }
        public int MaxObservedExternalRents { get; private set; }
        public LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> FirstLeaf => GetLeaf(2);
        public LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> LastLeaf => GetLeaf(5);
        public int BatchFetchCalls { get; private set; }

        public LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> GetLeaf(long id) =>
            (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)_nodes[id];

        public void SetLeafKey(long id, long newKey)
        {
            var leaf = GetLeaf(id);
            leaf.keys.RemoveAt(0);
            leaf.keys.Insert(0, newKey);
        }

        public void SetRootSeparator(int index, long newKey)
        {
            var root = (InternalNode<long, long, PrimitiveListKeyContainer<long>>)_nodes[1];
            root.keys.RemoveAt(index);
            root.keys.Insert(index, newKey);
        }

        public void AppendLeaf(long id, long separatorForPrevious, long key, bool cached)
        {
            var root = (InternalNode<long, long, PrimitiveListKeyContainer<long>>)_nodes[1];
            var prevLeaf = GetLeaf(root.children[root.children.Count - 1]);
            prevLeaf.next = id;
            root.keys.Add(separatorForPrevious);
            root.children.Add(id);

            var leafKeys = new PrimitiveListKeyContainer<long>(GlobalMemoryManager.Instance);
            leafKeys.Add(key);
            var values = new PrimitiveListValueContainer<long>(GlobalMemoryManager.Instance);
            values.Insert(0, key);
            var leaf = new LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(id, leafKeys, values)
            {
                previous = prevLeaf.Id,
                next = 0
            };
            _nodes.Add(id, leaf);
            if (cached)
            {
                _cachedLeafIds.Add(id);
            }
        }

        public int CurrentExternalRents() =>
            _nodes.Values.Cast<BaseNode<long, PrimitiveListKeyContainer<long>>>().Sum(node => node.RentCount - 1);

        public PartialFailureClient(
            bool failBatch = true,
            int maxHeldPages = 8,
            bool cacheLastTwo = false,
            long[]? cachedLeafIds = null,
            bool depthZero = false,
            long throwCachedProbeOnLeafId = -1)
        {
            FailBatch = failBatch;
            _maxHeldPages = maxHeldPages;
            _throwCachedProbeOnLeafId = throwCachedProbeOnLeafId;
            _cachedLeafIds = cachedLeafIds != null
                ? new HashSet<long>(cachedLeafIds)
                : cacheLastTwo
                    ? new HashSet<long> { 4, 5 }
                    : new HashSet<long> { 5 };

            if (depthZero)
            {
                var leafKeys = new PrimitiveListKeyContainer<long>(GlobalMemoryManager.Instance);
                leafKeys.Add(5);
                var values = new PrimitiveListValueContainer<long>(GlobalMemoryManager.Instance);
                values.Insert(0, 5);
                var leaf = new LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(2, leafKeys, values);
                _nodes.Add(2, leaf);
                Metadata = BPlusTreeMetadata.Create(8, 2, 2, 256, new(), new(), 0);
                return;
            }

            var rootKeys = new PrimitiveListKeyContainer<long>(GlobalMemoryManager.Instance);
            rootKeys.Add(10);
            rootKeys.Add(20);
            rootKeys.Add(30);
            var root = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(1, rootKeys, GlobalMemoryManager.Instance);
            for (long id = 2; id <= 5; id++)
            {
                root.children.Add(id);
                var leafKeys = new PrimitiveListKeyContainer<long>(GlobalMemoryManager.Instance);
                leafKeys.Add((id - 2) * 10 + 5);
                var values = new PrimitiveListValueContainer<long>(GlobalMemoryManager.Instance);
                values.Insert(0, (id - 2) * 10 + 5);
                var leaf = new LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(id, leafKeys, values)
                {
                    previous = id == 2 ? 0 : id - 1,
                    next = id == 5 ? 0 : id + 1
                };
                _nodes.Add(id, leaf);
            }
            _nodes.Add(1, root);
            Metadata = BPlusTreeMetadata.Create(8, 1, 2, 256, new(), new(), 1);
        }

        public BPlusTreeMetadata? Metadata { get; set; }
        public int BPlusTreePageSize => 8;
        public int BPlusTreePageSizeBytes => 256;
        public long CacheMisses => 0;
        public int MaxHeldPages => _maxHeldPages;
        public bool HasSpilledPages => true;
        public long GetNewPageId() => throw new NotSupportedException();
        public bool AddOrUpdate(in long key, IBPlusTreeNode value) => throw new NotSupportedException();
        public Task WaitForNotFullAsync() => Task.CompletedTask;
        public ValueTask Commit() => ValueTask.CompletedTask;
        public void Delete(in long key) => throw new NotSupportedException();
        public ValueTask Reset(bool clearMetadata) => throw new NotSupportedException();
        public ValueTask<bool> PrepareClearAsync() => throw new NotSupportedException();
        public bool IsStored(long pageId) => throw new NotSupportedException();
        public ValueTask ClearAsync(List<long>? storedPages) => throw new NotSupportedException();
        public Task InitializeSerializerAsync() => Task.CompletedTask;

        public ValueTask<IBPlusTreeNode?> GetValue(in long key)
        {
            if (OmitFirstBatchResultAndThrowFallbackGetValue && BatchFetchCalls > 0)
            {
                throw new IOException("Simulated fallback GetValue failure");
            }
            var node = _nodes[key];
            Assert.True(node.TryRent());
            RecordRentPeak();
            return ValueTask.FromResult<IBPlusTreeNode?>(node);
        }

        public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value)
        {
            if (EnableCachedProbeThrow && key == _throwCachedProbeOnLeafId)
            {
                throw new InvalidOperationException("Simulated probe failure mid-wave");
            }
            if (_cachedLeafIds.Contains(key))
            {
                value = _nodes[key];
                Assert.True(value.TryRent());
                RecordRentPeak();
                return true;
            }
            value = null;
            return false;
        }

        public ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results)
        {
            BatchFetchCalls++;
            Assert.True(keys.Length >= 2);
            if (OmitFirstBatchResultAndThrowFallbackGetValue)
            {
                results[0] = null;
                for (int i = 1; i < keys.Length; i++)
                {
                    var node = _nodes[keys.Span[i]];
                    Assert.True(node.TryRent());
                    RecordRentPeak();
                    results[i] = node;
                }
                return ValueTask.CompletedTask;
            }
            results[0] = GetValue(keys.Span[0]).Result;
            if (FailBatch)
            {
                throw new IOException("Deterministic partial batch failure");
            }
            for (int i = 1; i < keys.Length; i++)
            {
                results[i] = GetValue(keys.Span[i]).Result;
            }
            return ValueTask.CompletedTask;
        }

        private void RecordRentPeak()
        {
            int rents = CurrentExternalRents();
            MaxObservedExternalRents = Math.Max(MaxObservedExternalRents, rents);
        }

        public void Dispose()
        {
            foreach (var node in _nodes.Values)
            {
                node.Return();
            }
        }
    }
}
