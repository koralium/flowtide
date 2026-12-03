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
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public class BPlusTreeBulkSearchTests : IDisposable
    {
        private readonly BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> _tree;
        private readonly StateManagerSync _stateManager;

        public BPlusTreeBulkSearchTests()
        {
            (_tree, _stateManager) = Init().GetAwaiter().GetResult();
        }

        private static async Task<(BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>, StateManagerSync)> Init()
        {
            var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("bulk_search_test"), "bulk_search_test", GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var nodeClient = stateManager.GetOrCreateClient("node1");
            var tree = await nodeClient.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("tree",
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                {
                    PageSizeBytes = 100,
                    UseByteBasedPageSizes = true,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });

            return ((BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)tree, stateManager);
        }

        public void Dispose()
        {
            _stateManager?.Dispose();
        }

        private async Task InsertKeys(params long[] keys)
        {
            foreach (var key in keys)
            {
                await _tree.Upsert(key, key * 10);
            }
        }

        private async Task InsertRange(long start, long count)
        {
            for (long i = start; i < start + count; i++)
            {
                await _tree.Upsert(i, i * 10);
            }
        }

        /// <summary>
        /// Collects all results from a bulk search into a dictionary keyed by the original key index.
        /// </summary>
        private async Task<Dictionary<int, List<BulkSearchKeyResult>>> CollectAllResults<TComparer>(
            IBplusTreeBulkSearch<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>, TComparer> searcher)
            where TComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
        {
            var allResults = new Dictionary<int, List<BulkSearchKeyResult>>();
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    if (!allResults.TryGetValue(result.KeyIndex, out var list))
                    {
                        list = new List<BulkSearchKeyResult>();
                        allResults[result.KeyIndex] = list;
                    }
                    list.Add(result);
                }
            }
            return allResults;
        }

        [Fact]
        public async Task SearchEmptyTree_ReturnsNotFound()
        {
            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 1, 2, 3 };
            await searcher.Start(keys, keys.Length);

            var results = await CollectAllResults(searcher);

            // All keys should appear with Found == false
            foreach (var kvp in results)
            {
                Assert.Single(kvp.Value);
                Assert.False(kvp.Value[0].Found);
            }
        }

        [Fact]
        public async Task SearchSingleKey_Found()
        {
            await InsertKeys(5);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 5 };
            await searcher.Start(keys, keys.Length);

            var results = await CollectAllResults(searcher);

            Assert.True(results.ContainsKey(0));
            Assert.True(results[0][0].Found);
            Assert.Equal(0, results[0][0].LowerBound);
            Assert.Equal(0, results[0][0].UpperBound);
        }

        [Fact]
        public async Task SearchSingleKey_NotFound()
        {
            await InsertKeys(5);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 3 };
            await searcher.Start(keys, keys.Length);

            var results = await CollectAllResults(searcher);

            Assert.True(results.ContainsKey(0));
            Assert.False(results[0][0].Found);
        }

        [Fact]
        public async Task SearchMultipleKeys_MixedFoundAndNotFound()
        {
            await InsertKeys(1, 3, 5, 7, 9);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 1, 2, 5, 8, 9 };
            await searcher.Start(keys, keys.Length);

            var results = await CollectAllResults(searcher);

            // key[0]=1 found, key[1]=2 not found, key[2]=5 found, key[3]=8 not found, key[4]=9 found
            Assert.Contains(results[0], r => r.Found);   // 1
            Assert.True(results[1].All(r => !r.Found));   // 2
            Assert.Contains(results[2], r => r.Found);   // 5
            Assert.True(results[3].All(r => !r.Found));   // 8
            Assert.Contains(results[4], r => r.Found);   // 9
        }

        [Fact]
        public async Task SearchAcrossMultipleLeaves()
        {
            // Insert enough keys to span multiple leaves (page size is 100 bytes, longs are 8 bytes each)
            await InsertRange(0, 100);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 0, 50, 99 };
            await searcher.Start(keys, keys.Length);

            var results = await CollectAllResults(searcher);

            Assert.Contains(results[0], r => r.Found);   // 0
            Assert.Contains(results[1], r => r.Found);   // 50
            Assert.Contains(results[2], r => r.Found);   // 99
        }

        [Fact]
        public async Task SearchWithUnsortedKeys_StillReturnsCorrectKeyIndex()
        {
            await InsertKeys(10, 20, 30);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            // Keys in reverse order
            var keys = new long[] { 30, 10, 20 };
            await searcher.Start(keys, keys.Length);

            var results = await CollectAllResults(searcher);

            // KeyIndex should map back to original positions
            Assert.Contains(results[0], r => r.Found);  // key[0]=30
            Assert.Contains(results[1], r => r.Found);  // key[1]=10
            Assert.Contains(results[2], r => r.Found);  // key[2]=20
        }

        [Fact]
        public async Task SearchCanBeReused()
        {
            await InsertKeys(1, 2, 3);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());

            // First search
            var keys1 = new long[] { 1, 4 };
            await searcher.Start(keys1, keys1.Length);
            var results1 = await CollectAllResults(searcher);
            Assert.Contains(results1[0], r => r.Found);   // 1
            Assert.True(results1[1].All(r => !r.Found));   // 4

            // Second search reusing the same searcher
            var keys2 = new long[] { 2, 3, 5 };
            await searcher.Start(keys2, keys2.Length);
            var results2 = await CollectAllResults(searcher);
            Assert.Contains(results2[0], r => r.Found);   // 2
            Assert.Contains(results2[1], r => r.Found);   // 3
            Assert.True(results2[2].All(r => !r.Found));   // 5
        }

        [Fact]
        public async Task SearchAllKeysFound_LargeTree()
        {
            await InsertRange(0, 500);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 0, 100, 200, 300, 400, 499 };
            await searcher.Start(keys, keys.Length);

            var results = await CollectAllResults(searcher);

            for (int i = 0; i < keys.Length; i++)
            {
                Assert.True(results.ContainsKey(i), $"Key index {i} (value {keys[i]}) missing from results");
                Assert.True(results[i].Any(r => r.Found), $"Key {keys[i]} should be found");
            }
        }

        [Fact]
        public async Task SearchAllKeysNotFound_LargeTree()
        {
            // Insert only even numbers
            for (long i = 0; i < 200; i += 2)
            {
                await _tree.Upsert(i, i * 10);
            }

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            // Search for odd numbers
            var keys = new long[] { 1, 3, 5, 99, 101, 199 };
            await searcher.Start(keys, keys.Length);

            var results = await CollectAllResults(searcher);

            for (int i = 0; i < keys.Length; i++)
            {
                Assert.True(results.ContainsKey(i), $"Key index {i} (value {keys[i]}) missing from results");
                Assert.True(results[i].All(r => !r.Found), $"Key {keys[i]} should not be found");
            }
        }

        [Fact]
        public async Task SearchPartialKeyLength()
        {
            await InsertKeys(1, 2, 3, 4, 5);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 1, 2, 3, 4, 5 };
            // Only search first 2 keys
            await searcher.Start(keys, 2);

            var results = await CollectAllResults(searcher);

            // Only key indices 0 and 1 should have results
            Assert.True(results.ContainsKey(0));
            Assert.True(results.ContainsKey(1));
            Assert.Contains(results[0], r => r.Found);
            Assert.Contains(results[1], r => r.Found);
        }

        [Fact]
        public async Task MoveNextLeaf_ReturnsFalseOnEmptyTree()
        {
            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 1 };
            await searcher.Start(keys, keys.Length);

            // Should get at least one leaf call
            int leafCount = 0;
            while (await searcher.MoveNextLeaf())
            {
                leafCount++;
                Assert.NotNull(searcher.CurrentLeaf);
            }
            // Even on empty tree the root leaf exists, so we may get 1 leaf
            Assert.True(leafCount >= 1);
        }

        [Fact]
        public async Task CurrentLeafHasAccessibleKeysAndValues()
        {
            await InsertKeys(10, 20, 30);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 10 };
            await searcher.Start(keys, keys.Length);

            Assert.True(await searcher.MoveNextLeaf());

            var leaf = searcher.CurrentLeaf;
            Assert.True(leaf.keys.Count > 0);
            Assert.True(leaf.values.Count > 0);

            // The found result should let us index into the leaf
            var result = searcher.CurrentResults[0];
            if (result.Found)
            {
                var foundKey = leaf.keys.Get(result.LowerBound);
                var foundValue = leaf.values.Get(result.LowerBound);
                Assert.Equal(10, foundKey);
                Assert.Equal(100, foundValue);
            }
        }

        [Fact]
        public async Task SearchValueCanBeReadFromLeaf()
        {
            await InsertRange(0, 200);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = new long[] { 42, 99, 150 };
            await searcher.Start(keys, keys.Length);

            var foundValues = new Dictionary<long, long>();
            while (await searcher.MoveNextLeaf())
            {
                var leaf = searcher.CurrentLeaf;
                for (int i = 0; i < searcher.CurrentResults.Count; i++)
                {
                    var result = searcher.CurrentResults[i];
                    if (result.Found)
                    {
                        var key = keys[result.KeyIndex];
                        var value = leaf.values.Get(result.LowerBound);
                        foundValues[key] = value;
                    }
                }
            }

            Assert.Equal(420, foundValues[42]);
            Assert.Equal(990, foundValues[99]);
            Assert.Equal(1500, foundValues[150]);
        }

        /// <summary>
        /// A comparer that groups keys by integer division, simulating a prefix comparer.
        /// Keys with the same (key / divisor) value are treated as equal.
        /// Used to test carry-over behavior with partial/prefix matching.
        /// </summary>
        private class GroupComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
        {
            private readonly long _divisor;

            public GroupComparer(long divisor) { _divisor = divisor; }

            public bool SeekNextPageForValue => true;

            public int CompareTo(in long x, in long y) =>
                (x / _divisor).CompareTo(y / _divisor);

            public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index) =>
                (key / _divisor).CompareTo(keyContainer.Get(index) / _divisor);

            public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer)
            {
                long keyGroup = key / _divisor;
                int lo = 0, hi = keyContainer.Count - 1;
                int result = -1;
                while (lo <= hi)
                {
                    int mid = lo + ((hi - lo) >> 1);
                    long midGroup = keyContainer.Get(mid) / _divisor;
                    int cmp = midGroup.CompareTo(keyGroup);
                    if (cmp == 0) { result = mid; hi = mid - 1; } // narrow left to find leftmost
                    else if (cmp < 0) lo = mid + 1;
                    else hi = mid - 1;
                }
                return result >= 0 ? result : ~lo;
            }

            public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex)
            {
                long keyGroup = key / _divisor;

                // Find lower bound (leftmost match)
                int lo = startIndex, hi = endIndex;
                bool found = false;
                while (lo <= hi)
                {
                    int mid = lo + ((hi - lo) >> 1);
                    long midGroup = keyContainer.Get(mid) / _divisor;
                    int cmp = midGroup.CompareTo(keyGroup);
                    if (cmp == 0) { found = true; hi = mid - 1; }
                    else if (cmp < 0) lo = mid + 1;
                    else hi = mid - 1;
                }
                int lowerBound = lo;
                if (!found) return new FindBoundriesResult(~lo, ~lo);

                // Quick single-match check
                if (lowerBound < endIndex)
                {
                    if (keyContainer.Get(lowerBound + 1) / _divisor != keyGroup)
                        return new FindBoundriesResult(lowerBound, lowerBound);
                }
                else
                {
                    return new FindBoundriesResult(lowerBound, lowerBound);
                }

                // Find upper bound (rightmost match)
                lo = lowerBound + 1;
                hi = endIndex;
                while (lo <= hi)
                {
                    int mid = lo + ((hi - lo) >> 1);
                    long midGroup = keyContainer.Get(mid) / _divisor;
                    if (midGroup.CompareTo(keyGroup) <= 0) lo = mid + 1;
                    else hi = mid - 1;
                }
                return new FindBoundriesResult(lowerBound, lo - 1);
            }
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        public async Task FirstMatchOnly_EachKeyIsAnsweredOnceByItsFirstRow(int seed)
        {
            var random = new Random(seed);
            var present = new SortedSet<long>();
            for (long i = 0; i < 1000; i++)
            {
                await _tree.Upsert(i, i * 10);
                present.Add(i);
            }
            // Holes, so a group's first row can start the next leaf
            for (long i = 0; i < 1000; i++)
            {
                if (random.Next(3) != 0)
                {
                    await _tree.Delete(i);
                    present.Remove(i);
                }
            }
            const long divisor = 7;
            var searcher = _tree.CreateFirstMatchBulkSearcher(new GroupComparer(divisor));
            var keys = Enumerable.Range(0, 150).Select(i => i * divisor).ToArray();
            await searcher.Start(keys, keys.Length);

            var answers = new Dictionary<int, long?>();
            int leaves = 0;
            int carried = 0;
            while (await searcher.MoveNextLeaf())
            {
                leaves++;
                foreach (var result in searcher.CurrentResults)
                {
                    if (result.Found)
                    {
                        // A found key is done, it is never carried on
                        Assert.False(result.ContinuesToNextLeaf);
                        answers.Add(result.KeyIndex, searcher.CurrentLeaf.keys.Get(result.LowerBound));
                    }
                    else if (!result.ContinuesToNextLeaf)
                    {
                        answers.Add(result.KeyIndex, null);
                    }
                    else
                    {
                        carried++;
                    }
                }
            }
            searcher.Dispose();

            Assert.True(leaves > 3);
            // Some key was looked for past its leaf's end
            Assert.True(carried > 0);
            for (int i = 0; i < keys.Length; i++)
            {
                long group = keys[i] / divisor;
                var rows = present.GetViewBetween(group * divisor, group * divisor + divisor - 1);
                Assert.True(answers.TryGetValue(i, out var answer), $"group {group} got no answer");
                Assert.Equal(rows.Count == 0 ? null : rows.Min, answer);
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task FirstMatch_StartedAgainWithAKeyCarried_AnswersOnlyTheNewKeys(bool sorted)
        {
            await InsertRange(0, 200);
            const long divisor = 7;
            // The first leaf's last group loses its rows there
            long last;
            using (var plain = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>()))
            {
                await plain.Start([0], 1);
                Assert.True(await plain.MoveNextLeaf());
                last = plain.CurrentLeaf.keys.Get(plain.CurrentLeaf.keys.Count - 1);
            }
            long group = last / divisor;
            for (long key = group * divisor; key <= last; key++)
            {
                await _tree.Delete(key);
            }
            using var searcher = _tree.CreateFirstMatchBulkSearcher(new GroupComparer(divisor));
            var first = new long[] { group * divisor };
            await searcher.Start(first, 1);
            Assert.True(await searcher.MoveNextLeaf());
            var pending = Assert.Single(searcher.CurrentResults);
            Assert.False(pending.Found);
            Assert.True(pending.ContinuesToNextLeaf);

            // Started again while that key is still carried
            var second = new long[] { 150, 100 };
            if (sorted)
            {
                await searcher.Start(second, 2, [1, 0]);
            }
            else
            {
                await searcher.Start(second, 2);
            }
            var answers = new List<(int Key, long Row)>();
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    Assert.True(result.Found);
                    Assert.False(result.ContinuesToNextLeaf);
                    answers.Add((result.KeyIndex, searcher.CurrentLeaf.keys.Get(result.LowerBound)));
                }
            }
            Assert.Equal([(1, 98L), (0, 147L)], answers);
        }

        [Fact]
        public async Task CarryOver_KeyAtLastIndex_ContinuesToNextLeaf()
        {
            // Insert enough keys to span multiple leaves
            await InsertRange(0, 100);

            var searcher = _tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
            var keys = Enumerable.Range(0, 100).Select(i => (long)i).ToArray();
            await searcher.Start(keys, keys.Length);

            var allResults = await CollectAllResults(searcher);
            searcher.Dispose();

            // The last key of each non-last leaf matches at the leaf's end, so it is flagged
            // ContinuesToNextLeaf=true. Carry-over exists to pick up *additional* matches in the next
            // leaf when a value spans the boundary (covered by CarryOver_GroupComparer_FindsAllMatchesAcrossLeaves).
            // For a unique key there is nothing more to find in the next leaf, so it must NOT produce a
            // second, not-found result there.
            var carryOverKeys = allResults
                .Where(kvp => kvp.Value.Any(r => r.ContinuesToNextLeaf))
                .Select(kvp => kvp.Key)
                .ToList();

            Assert.NotEmpty(carryOverKeys);

            foreach (var kvp in allResults)
            {
                Assert.Single(kvp.Value);
                Assert.True(kvp.Value[0].Found,
                    $"Key {keys[kvp.Key]} exists and must be found exactly once, with no spurious not-found duplicate");
            }
        }

        [Fact]
        public async Task CarryOver_IntermediateLeaf_IsVisited()
        {
            // Insert enough keys to span at least 4 leaves
            await InsertRange(0, 100);

            // Phase 1: Identify leaf boundaries by doing a full search
            var comparer = new PrimitiveListComparer<long>();
            var scout = _tree.CreateBulkSearcher(comparer);
            var allKeys = Enumerable.Range(0, 100).Select(i => (long)i).ToArray();
            await scout.Start(allKeys, allKeys.Length);

            var perLeafResults = new List<List<BulkSearchKeyResult>>();
            while (await scout.MoveNextLeaf())
            {
                perLeafResults.Add(scout.CurrentResults.ToList());
            }
            scout.Dispose();

            Assert.True(perLeafResults.Count >= 3, $"Need at least 3 leaves, got {perLeafResults.Count}");

            // Find the last key of leaf 0 (triggers carry-over)
            var lastResultInLeaf0 = perLeafResults[0].Last();
            Assert.True(lastResultInLeaf0.ContinuesToNextLeaf, "Last key of leaf 0 should carry over");
            long carryOverKey = allKeys[lastResultInLeaf0.KeyIndex];

            // Pick a key from leaf 2 (skipping leaf 1 entirely in the mapping)
            var midResultInLeaf2 = perLeafResults[2][perLeafResults[2].Count / 2];
            long distantKey = allKeys[midResultInLeaf2.KeyIndex];

            // Phase 2: Search for just the carry-over key and the distant key.
            // RouteBatchRootAsync will create mappings for leaf0 and leaf2 only (none for leaf1).
            var searcher = _tree.CreateBulkSearcher(comparer);
            var testKeys = new long[] { carryOverKey, distantKey };
            await searcher.Start(testKeys, testKeys.Length);

            int leavesVisited = 0;
            var testResults = new Dictionary<int, List<BulkSearchKeyResult>>();
            while (await searcher.MoveNextLeaf())
            {
                leavesVisited++;
                foreach (var result in searcher.CurrentResults)
                {
                    if (!testResults.TryGetValue(result.KeyIndex, out var list))
                    {
                        list = new List<BulkSearchKeyResult>();
                        testResults[result.KeyIndex] = list;
                    }
                    list.Add(result);
                }
            }
            searcher.Dispose();

            // Should visit 3 leaves: leaf0 (carry-over key found), leaf1 (intermediate carry-over),
            // leaf2 (distant key found). Without the intermediate leaf fix, only 2 would be visited.
            Assert.Equal(3, leavesVisited);

            // Both keys should be found
            Assert.True(
                testResults.Values.SelectMany(v => v).Any(r => r.Found && testKeys[r.KeyIndex] == carryOverKey),
                $"Carry-over key {carryOverKey} should be found");
            Assert.True(
                testResults.Values.SelectMany(v => v).Any(r => r.Found && testKeys[r.KeyIndex] == distantKey),
                $"Distant key {distantKey} should be found");
        }

        [Fact]
        public async Task CarryOver_GroupComparer_FindsAllMatchesAcrossLeaves()
        {
            // Insert 200 unique keys spanning many leaves
            await InsertRange(0, 200);

            // GroupComparer with divisor 10: treats keys 0-9 as group 0, 10-19 as group 1, etc.
            // Groups that straddle leaf boundaries require correct carry-over to find all members.
            var divisor = 10L;
            var groupComparer = new GroupComparer(divisor);
            var searcher = _tree.CreateBulkSearcher(groupComparer);

            // Search for one representative key per group (20 groups)
            var searchKeys = Enumerable.Range(0, 20).Select(g => (long)(g * divisor)).ToArray();
            await searcher.Start(searchKeys, searchKeys.Length);

            var groupMatchCounts = new Dictionary<long, int>();
            while (await searcher.MoveNextLeaf())
            {
                for (int i = 0; i < searcher.CurrentResults.Count; i++)
                {
                    var result = searcher.CurrentResults[i];
                    if (result.Found)
                    {
                        long group = searchKeys[result.KeyIndex] / divisor;
                        int matchCount = result.UpperBound - result.LowerBound + 1;
                        if (!groupMatchCounts.ContainsKey(group))
                            groupMatchCounts[group] = 0;
                        groupMatchCounts[group] += matchCount;
                    }
                }
            }
            searcher.Dispose();

            // Every group should have exactly 10 matches (keys g*10 through g*10+9).
            // If carry-over is broken (including the ~count carry-over for prefix comparers),
            // groups straddling leaf boundaries would report fewer than 10.
            for (int g = 0; g < 20; g++)
            {
                Assert.True(groupMatchCounts.ContainsKey(g), $"Group {g} not found in results");
                Assert.Equal(10, groupMatchCounts[g]);
            }
        }

        private sealed class SeekFlagsComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
        {
            private readonly PrimitiveListComparer<long> _inner = new();
            public SeekFlagsComparer(bool next, bool previous) { SeekNextPageForValue = next; SeekPreviousPageForValue = previous; }
            public bool SeekNextPageForValue { get; }
            public bool SeekPreviousPageForValue { get; }
            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
            public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
            public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
            public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
        }

        [Theory]
        [InlineData(false, true)]
        [InlineData(false, false)]
        [InlineData(true, true)]
        public async Task FirstMatch_IsRefusedForAComparerThatCannotGiveOneAnswer(bool seekNext, bool seekPrevious)
        {
            var nodeClient = _stateManager.GetOrCreateClient("node_prev");
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await nodeClient.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("tree_prev",
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                {
                    PageSizeBytes = 100,
                    UseByteBasedPageSizes = true,
                    UsePreviousPointers = true,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });

            for (long i = 0; i < 100; i++)
            {
                await tree.Upsert(i, i * 10);
            }

            // It must seek the next page and not the previous
            Assert.Throws<ArgumentException>(() => tree.CreateFirstMatchBulkSearcher(new SeekFlagsComparer(seekNext, seekPrevious)));
        }
    }
}
