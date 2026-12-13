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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.Sort;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Aggregate.Column;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Window.Bulk;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class BPlusTreeSortedRoutingDifferentialTests
    {
        private readonly struct UpsertIntMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 16 * (i + 1);
                }
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        private sealed class CountingColumnComparer<TKeyContainer> : IBplusTreeComparer<ColumnRowReference, TKeyContainer>
            where TKeyContainer : IKeyContainer<ColumnRowReference>
        {
            private readonly IBplusTreeComparer<ColumnRowReference, TKeyContainer> _inner;

            public int FindBoundriesCalls { get; private set; }
            public int FindBoundriesBulkCalls { get; private set; }

            public CountingColumnComparer(IBplusTreeComparer<ColumnRowReference, TKeyContainer> inner)
            {
                _inner = inner;
            }

            public void ResetCounts()
            {
                FindBoundriesCalls = 0;
                FindBoundriesBulkCalls = 0;
            }

            public bool SeekNextPageForValue => _inner.SeekNextPageForValue;

            public int CompareTo(in ColumnRowReference x, in ColumnRowReference y) => _inner.CompareTo(in x, in y);

            public int CompareTo(in ColumnRowReference key, in TKeyContainer keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);

            public int FindIndex(in ColumnRowReference key, in TKeyContainer keyContainer) => _inner.FindIndex(in key, in keyContainer);

            public FindBoundriesResult FindBoundries(in ColumnRowReference key, in TKeyContainer keyContainer, int startIndex, int endIndex)
            {
                FindBoundriesCalls++;
                return _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
            }

            public void FindBoundriesBulk(
                ReadOnlySpan<ColumnRowReference> keys,
                ReadOnlySpan<int> sortedLookup,
                in TKeyContainer keyContainer,
                Span<int> lowerBounds,
                Span<int> upperBounds,
                Span<int> lookupBuffer)
            {
                FindBoundriesBulkCalls++;
                _inner.FindBoundriesBulk(keys, sortedLookup, in keyContainer, lowerBounds, upperBounds, lookupBuffer);
            }
        }

        private static EventBatchData BuildBatch(int count, Func<int, (IDataValue col0, IDataValue col1)> rowFactory)
        {
            var col0 = Column.Create(GlobalMemoryManager.Instance);
            var col1 = Column.Create(GlobalMemoryManager.Instance);
            for (int i = 0; i < count; i++)
            {
                var (v0, v1) = rowFactory(i);
                col0.Add(v0);
                col1.Add(v1);
            }
            return new EventBatchData(new IColumn[] { col0, col1 });
        }

        private static (ColumnRowReference[] keys, int[] sortedIndices, int[] duplicateTags) PrepareSortedBatch(
            EventBatchData batch,
            int count,
            int[] sortColumns,
            SortColumnDirection[]? directions,
            IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>? eqComparer = null)
        {
            var keys = new ColumnRowReference[count];
            var sortedIndices = new int[count];
            for (int i = 0; i < count; i++)
            {
                keys[i] = new ColumnRowReference { referenceBatch = batch, RowIndex = i };
                sortedIndices[i] = i;
            }

            var cols = new IColumn[sortColumns.Length];
            for (int i = 0; i < sortColumns.Length; i++)
            {
                cols[i] = batch.Columns[sortColumns[i]];
            }

            var sorter = new BatchSorter(sortColumns.Length, directions);
            var span = sortedIndices.AsSpan();
            sorter.SortData(cols, ref span);

            var tags = new int[count];
            if (count > 0)
            {
                int group = 0;
                tags[0] = 0;
                var left = new DataValueContainer();
                var right = new DataValueContainer();
                for (int i = 1; i < count; i++)
                {
                    bool diff = false;
                    if (eqComparer != null)
                    {
                        diff = eqComparer.CompareTo(in keys[sortedIndices[i - 1]], in keys[sortedIndices[i]]) != 0;
                    }
                    else
                    {
                        for (int c = 0; c < sortColumns.Length; c++)
                        {
                            cols[c].GetValueAt(sortedIndices[i - 1], left, default);
                            cols[c].GetValueAt(sortedIndices[i], right, default);
                            if (DataValueComparer.CompareTo(left, right) != 0)
                            {
                                diff = true;
                                break;
                            }
                        }
                    }
                    if (diff) group++;
                    tags[i] = group;
                }
            }
            return (keys, sortedIndices, tags);
        }

        private static async Task AssertDifferentialRouting<TKeyContainer>(
            BPlusTree<ColumnRowReference, int, TKeyContainer, PrimitiveListValueContainer<int>> tree,
            CountingColumnComparer<TKeyContainer> countingComparer,
            ColumnRowReference[] keys,
            int[] sortedIndices,
            bool expectFastNoBulk,
            bool expectMultiLeaf)
            where TKeyContainer : IKeyContainer<ColumnRowReference>
        {
            int n = keys.Length;
            var baseline = new List<BPlusTree<ColumnRowReference, int, TKeyContainer, PrimitiveListValueContainer<int>>.LeafBatchMapping>();
            var fast = new List<BPlusTree<ColumnRowReference, int, TKeyContainer, PrimitiveListValueContainer<int>>.LeafBatchMapping>();
            var lo = new int[n];
            var hi = new int[n];
            var lkp = new int[n];

            countingComparer.ResetCounts();
            await tree.RouteBatchRootAsync(keys, n, sortedIndices, countingComparer, baseline, lo, hi, lkp);
            Assert.True(countingComparer.FindBoundriesBulkCalls > 0);
            Assert.Equal(0, countingComparer.FindBoundriesCalls);

            countingComparer.ResetCounts();
            await tree.RouteSortedBatchRootAsync(keys, n, sortedIndices, countingComparer, fast, lo, hi, lkp);
            if (expectFastNoBulk)
            {
                Assert.Equal(0, countingComparer.FindBoundriesBulkCalls);
                Assert.True(countingComparer.FindBoundriesCalls > 0);
            }
            if (expectMultiLeaf)
            {
                Assert.True(fast.Count > 1);
            }

            Assert.Equal(baseline.Count, fast.Count);
            for (int i = 0; i < baseline.Count; i++)
            {
                Assert.Equal(baseline[i].LeafId, fast[i].LeafId);
                Assert.Equal(baseline[i].Offset, fast[i].Offset);
                Assert.Equal(baseline[i].Length, fast[i].Length);
                Assert.Equal(baseline[i].ParentId, fast[i].ParentId);
            }
        }

        [Fact]
        public async Task ColumnComparer_DenseSingleAndSparseRouting_MatchesBaseline()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("diff_col_cmp"), "diff_col_cmp", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var comparer = new FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnComparer(2);
            var counting = new CountingColumnComparer<ColumnKeyStorageContainer>(comparer);
            var client = stateManager.GetOrCreateClient("node1");
            var tree = (BPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)
                await client.GetOrCreateTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>("t",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
                    {
                        PageSizeBytes = 256,
                        UseByteBasedPageSizes = true,
                        Comparer = comparer,
                        KeySerializer = new ColumnStoreSerializer(2, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            // Seed tree with nulls, ints, and mixed-type union values in col1.
            using var seedBatch = BuildBatch(1_200, i =>
            {
                IDataValue v0 = i < 20 ? NullValue.Instance : new Int64Value(i * 10L);
                IDataValue v1 = (i % 4) switch
                {
                    0 => NullValue.Instance,
                    1 => new Int64Value(i),
                    2 => new StringValue($"s{i % 50:D3}"),
                    _ => new DoubleValue(i * 0.5)
                };
                return (v0, v1);
            });
            var (seedKeys, seedIdx, seedTags) = PrepareSortedBatch(seedBatch, 1_200, new[] { 0, 1 }, null);
            var inserter = tree.CreateBulkInserter();
            await inserter.ApplyBatch(seedKeys, new int[1_200], 1_200, seedIdx, seedTags, new UpsertIntMutator(), 1_200 * 16);
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);

            // Dense multi-child batch (including duplicates and mixed types).
            using var denseBatch = BuildBatch(800, i => (new Int64Value(4_000L + (i / 2)), i % 3 == 0 ? NullValue.Instance : new StringValue($"s{i % 10:D3}")));
            var (denseKeys, denseIdx, _) = PrepareSortedBatch(denseBatch, 800, new[] { 0, 1 }, null);
            await AssertDifferentialRouting(tree, counting, denseKeys, denseIdx, expectFastNoBulk: true, expectMultiLeaf: true);

            // Single-child pure append beyond rightmost key.
            using var appendBatch = BuildBatch(64, i => (new Int64Value(500_000L + i), new Int64Value(i)));
            var (appendKeys, appendIdx, _) = PrepareSortedBatch(appendBatch, 64, new[] { 0, 1 }, null);
            await AssertDifferentialRouting(tree, counting, appendKeys, appendIdx, expectFastNoBulk: true, expectMultiLeaf: false);

            // Wide sparse batch spanning nulls and full key space.
            using var sparseBatch = BuildBatch(120, i => (i < 10 ? NullValue.Instance : new Int64Value(i * 100L), new Int64Value(i)));
            var (sparseKeys, sparseIdx, _) = PrepareSortedBatch(sparseBatch, 120, new[] { 0, 1 }, null);
            await AssertDifferentialRouting(tree, counting, sparseKeys, sparseIdx, expectFastNoBulk: false, expectMultiLeaf: true);
        }

        [Fact]
        public async Task MergeJoinAndAggregateComparers_SortedRouting_MatchesBaseline()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("diff_mj_agg"), "diff_mj_agg", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var client = stateManager.GetOrCreateClient("node1");

            // MergeJoinInsertComparer with reordered comparison columns [1, 0].
            var mjComparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2);
            var mjCounting = new CountingColumnComparer<ColumnKeyStorageContainer>(mjComparer);
            var mjTree = (BPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)
                await client.GetOrCreateTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>("mj",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
                    {
                        PageSizeBytes = 256,
                        UseByteBasedPageSizes = true,
                        Comparer = mjComparer,
                        KeySerializer = new ColumnStoreSerializer(2, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            using var mjSeed = BuildBatch(1_000, i => (new Int64Value(i % 25), i < 15 ? NullValue.Instance : new Int64Value(i * 10L)));
            var (mjSeedKeys, mjSeedIdx, mjSeedTags) = PrepareSortedBatch(mjSeed, 1_000, new[] { 1, 0 }, null, mjComparer);
            await mjTree.CreateBulkInserter().ApplyBatch(mjSeedKeys, new int[1_000], 1_000, mjSeedIdx, mjSeedTags, new UpsertIntMutator(), 1_000 * 16);
            Assert.True(mjTree.m_stateClient.Metadata!.Depth >= 2);

            using var mjProbe = BuildBatch(700, i => (new Int64Value(i % 10), new Int64Value(2_000L + (i / 2))));
            var (mjProbeKeys, mjProbeIdx, _) = PrepareSortedBatch(mjProbe, 700, new[] { 1, 0 }, null, mjComparer);
            await AssertDifferentialRouting(mjTree, mjCounting, mjProbeKeys, mjProbeIdx, expectFastNoBulk: true, expectMultiLeaf: true);

            // AggregateInsertComparer over AggregateKeyStorageContainer with nulls and duplicates.
            var aggComparer = new AggregateInsertComparer(2);
            var aggCounting = new CountingColumnComparer<AggregateKeyStorageContainer>(aggComparer);
            var aggTree = (BPlusTree<ColumnRowReference, int, AggregateKeyStorageContainer, PrimitiveListValueContainer<int>>)
                await client.GetOrCreateTree<ColumnRowReference, int, AggregateKeyStorageContainer, PrimitiveListValueContainer<int>>("agg",
                    new BPlusTreeOptions<ColumnRowReference, int, AggregateKeyStorageContainer, PrimitiveListValueContainer<int>>()
                    {
                        PageSizeBytes = 256,
                        UseByteBasedPageSizes = true,
                        Comparer = aggComparer,
                        KeySerializer = new AggregateKeySerializer(2, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            using var aggSeed = BuildBatch(1_000, i => (i < 15 ? NullValue.Instance : new Int64Value(i * 10L), new StringValue($"g{i % 20:D2}")));
            var (aggSeedKeys, aggSeedIdx, aggSeedTags) = PrepareSortedBatch(aggSeed, 1_000, new[] { 0, 1 }, null);
            await aggTree.CreateBulkInserter().ApplyBatch(aggSeedKeys, new int[1_000], 1_000, aggSeedIdx, aggSeedTags, new UpsertIntMutator(), 1_000 * 16);
            Assert.True(aggTree.m_stateClient.Metadata!.Depth >= 2);

            using var aggProbe = BuildBatch(700, i => (new Int64Value(3_000L + (i / 2)), new StringValue($"g{i % 20:D2}")));
            var (aggProbeKeys, aggProbeIdx, _) = PrepareSortedBatch(aggProbe, 700, new[] { 0, 1 }, null);
            await AssertDifferentialRouting(aggTree, aggCounting, aggProbeKeys, aggProbeIdx, expectFastNoBulk: true, expectMultiLeaf: true);
        }

        [Fact]
        public async Task BulkWindowInsertComparer_DescendingNullsLast_MatchesBaseline()
        {
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 100000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("diff_win_cmp"), "diff_win_cmp", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var directions = new[] { SortColumnDirection.AscendingNullsFirst, SortColumnDirection.DescendingNullsLast };
            var leftVal = new DataValueContainer();
            var rightVal = new DataValueContainer();
            int OrderCompare(EventBatchData a, int ai, EventBatchData b, int bi)
            {
                a.Columns[1].GetValueAt(ai, leftVal, default);
                b.Columns[1].GetValueAt(bi, rightVal, default);
                if (leftVal.IsNull && rightVal.IsNull) return 0;
                if (leftVal.IsNull) return 1;
                if (rightVal.IsNull) return -1;
                return -DataValueComparer.CompareTo(leftVal, rightVal);
            }

            var winComparer = new BulkWindowInsertComparer(
                OrderCompare,
                new[] { 0 },
                Array.Empty<int>(),
                new[] { 0, 1 },
                directions);
            var winCounting = new CountingColumnComparer<ColumnKeyStorageContainer>(winComparer);

            var client = stateManager.GetOrCreateClient("node1");
            var winTree = (BPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)
                await client.GetOrCreateTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>("win",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
                    {
                        PageSizeBytes = 256,
                        UseByteBasedPageSizes = true,
                        Comparer = winComparer,
                        KeySerializer = new ColumnStoreSerializer(2, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            using var seedBatch = BuildBatch(1_000, i =>
            {
                IDataValue part = i < 20 ? NullValue.Instance : new Int64Value(i / 50);
                IDataValue ord = (i % 15 == 0) ? NullValue.Instance : new Int64Value((i * 37) % 10_000);
                return (part, ord);
            });
            var (seedKeys, seedIdx, seedTags) = PrepareSortedBatch(seedBatch, 1_000, new[] { 0, 1 }, directions, winComparer);
            await winTree.CreateBulkInserter().ApplyBatch(seedKeys, new int[1_000], 1_000, seedIdx, seedTags, new UpsertIntMutator(), 1_000 * 16);
            Assert.True(winTree.m_stateClient.Metadata!.Depth >= 2);

            // Dense batch spanning one partition's descending order values (plus nulls-last tail).
            using var denseBatch = BuildBatch(600, i => (new Int64Value(5), i % 20 == 0 ? NullValue.Instance : new Int64Value(i * 15L)));
            var (denseKeys, denseIdx, _) = PrepareSortedBatch(denseBatch, 600, new[] { 0, 1 }, directions, winComparer);
            await AssertDifferentialRouting(winTree, winCounting, denseKeys, denseIdx, expectFastNoBulk: true, expectMultiLeaf: true);

            // Sparse batch across all partitions including null partition and null order keys.
            using var sparseBatch = BuildBatch(120, i => (i < 10 ? NullValue.Instance : new Int64Value(i % 20), i % 7 == 0 ? NullValue.Instance : new Int64Value(i * 80L)));
            var (sparseKeys, sparseIdx, _) = PrepareSortedBatch(sparseBatch, 120, new[] { 0, 1 }, directions, winComparer);
            await AssertDifferentialRouting(winTree, winCounting, sparseKeys, sparseIdx, expectFastNoBulk: false, expectMultiLeaf: true);
        }
    }
}
