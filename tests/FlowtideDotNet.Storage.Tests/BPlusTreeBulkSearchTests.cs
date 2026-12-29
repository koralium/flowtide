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
using FlowtideDotNet.Storage.StateManager.Internal;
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

        private sealed class SpyStateClient : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>
        {
            private readonly IStateClient<IBPlusTreeNode, BPlusTreeMetadata> _inner;
            private readonly Dictionary<long, IBPlusTreeNode> _observedNodes = new();

            public int BatchFetchCalls { get; private set; }
            public int MaxBatchFetchSize { get; private set; }
            public HashSet<long> BatchFetchedKeys { get; } = new();
            public List<long[]> BatchFetchHistory { get; } = new();
            public List<long> GetValueKeys { get; } = new();
            public int MaxObservedExternalRents { get; private set; }
            public bool ThrowPartialOnNextBatchFetch { get; set; }
            public bool ForceCacheMisses { get; set; }
            public HashSet<long>? ForcedMissIds { get; set; }
            public bool ForceSpilled { get; set; }

            public SpyStateClient(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner)
            {
                _inner = inner;
            }

            public void ResetStats()
            {
                BatchFetchCalls = 0;
                MaxBatchFetchSize = 0;
                BatchFetchedKeys.Clear();
                BatchFetchHistory.Clear();
                GetValueKeys.Clear();
                MaxObservedExternalRents = 0;
                _observedNodes.Clear();
                ThrowPartialOnNextBatchFetch = false;
            }

            private void TrackNode(long key, IBPlusTreeNode? node)
            {
                if (node != null)
                {
                    _observedNodes[key] = node;
                    int rents = CurrentObservedExternalRents();
                    if (rents > MaxObservedExternalRents)
                    {
                        MaxObservedExternalRents = rents;
                    }
                }
            }

            public int CurrentObservedExternalRents()
            {
                int total = 0;
                foreach (var node in _observedNodes.Values)
                {
                    if (node is not BaseNode<long, PrimitiveListKeyContainer<long>> bn || bn.RentCount <= 1)
                    {
                        continue;
                    }
                    total += bn.RentCount - 1;
                }
                return total;
            }

            public BPlusTreeMetadata? Metadata { get => _inner.Metadata; set => _inner.Metadata = value; }
            public long GetNewPageId() => _inner.GetNewPageId();
            public bool AddOrUpdate(in long key, IBPlusTreeNode value) => _inner.AddOrUpdate(in key, value);
            public Task WaitForNotFullAsync() => _inner.WaitForNotFullAsync();

            public ValueTask<IBPlusTreeNode?> GetValue(in long key)
            {
                return GetValueAsync(key);
            }

            private async ValueTask<IBPlusTreeNode?> GetValueAsync(long key)
            {
                GetValueKeys.Add(key);
                var node = await _inner.GetValue(in key);
                TrackNode(key, node);
                return node;
            }

            public ValueTask Commit() => _inner.Commit();
            public void Delete(in long key) => _inner.Delete(in key);
            public ValueTask Reset(bool clearMetadata) => _inner.Reset(clearMetadata);
            public ValueTask<bool> PrepareClearAsync() => _inner.PrepareClearAsync();
            public bool IsStored(long pageId) => _inner.IsStored(pageId);
            public ValueTask ClearAsync(List<long>? storedPages) => _inner.ClearAsync(storedPages);
            public int BPlusTreePageSize => _inner.BPlusTreePageSize;
            public int BPlusTreePageSizeBytes => _inner.BPlusTreePageSizeBytes;
            public long CacheMisses => _inner.CacheMisses;
            public long DirectHits => _inner.DirectHits;
            public void SetFetchCounters(Tree.Diagnostics.PageFetchCounters counters, Func<IBPlusTreeNode, int> kindOf) => _inner.SetFetchCounters(counters, kindOf);
            public int MaxHeldPages => _inner.MaxHeldPages;

            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value)
            {
                if (ForceCacheMisses || (ForcedMissIds != null && ForcedMissIds.Contains(key)))
                {
                    value = null;
                    return false;
                }
                bool hit = _inner.TryGetCachedValue(in key, out value);
                if (hit)
                {
                    TrackNode(key, value);
                }
                return hit;
            }

            public Task InitializeSerializerAsync() => _inner.InitializeSerializerAsync();
            public bool HasSpilledPages => ForceSpilled || _inner.HasSpilledPages;
            public ValueTask TryWarmPageAsync(long key) => _inner.TryWarmPageAsync(key);

            public async ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results)
            {
                BatchFetchCalls++;
                if (keys.Length > MaxBatchFetchSize)
                {
                    MaxBatchFetchSize = keys.Length;
                }
                var copy = keys.ToArray();
                BatchFetchHistory.Add(copy);
                for (int i = 0; i < copy.Length; i++)
                {
                    BatchFetchedKeys.Add(copy[i]);
                }
                if (ThrowPartialOnNextBatchFetch)
                {
                    ThrowPartialOnNextBatchFetch = false;
                    // Rent the first page into results[0], then throw to verify caller cleanup.
                    results[0] = await _inner.GetValue(keys.Span[0]);
                    TrackNode(keys.Span[0], results[0]);
                    throw new IOException("Simulated partial batch read failure");
                }
                await _inner.FetchUncachedBatchAsync(keys, results);
                for (int i = 0; i < copy.Length; i++)
                {
                    TrackNode(copy[i], results[i]);
                }
            }
        }

        private sealed class BackwardPrimitiveComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
        {
            private readonly PrimitiveListComparer<long> _inner = new();
            public bool SeekNextPageForValue => false;
            public bool SeekPreviousPageForValue => true;
            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
            public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
            public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer) => _inner.FindIndex(in key, in keyContainer);
            public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex)
                => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);
        }

        private static async Task<(StateManagerSync stateManager, FileCachePersistentStorage persistent, StreamMemoryManager streamMem, BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> tree, SpyStateClient spy)> CreateSpilledTestTree(
            string localDir,
            int cachePageCount,
            bool usePreviousPointers,
            int rowCount)
        {
            Directory.CreateDirectory(localDir);
            var streamMem = new StreamMemoryManager("bulk_search_spill");
            var alloc = streamMem.CreateOperatorMemoryManager("bulk_search_op");
            var persistent = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(localDir, "p") });
            var stateManager = new StateManagerSync<object>(
                new StateManagerOptions
                {
                    CachePageCount = cachePageCount,
                    MinCachePageCount = Math.Max(8, cachePageCount / 2),
                    DefaultBPlusTreePageSizeBytes = 256,
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(localDir, "t") }
                },
                NullLoggerFactory.Instance,
                new Meter("bulk_search_spill_test"),
                "bulk_search_spill",
                GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();

            var client = stateManager.GetOrCreateClient("spill_node");
            var options = new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
            {
                PageSizeBytes = 256,
                UseByteBasedPageSizes = true,
                UsePreviousPointers = usePreviousPointers,
                Comparer = new PrimitiveListComparer<long>(),
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(alloc),
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(alloc),
                MemoryAllocator = alloc
            };
            var rawTree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>("spill_tree", options);

            for (long i = 0; i < rowCount; i++)
            {
                await rawTree.Upsert(i, i * 3);
            }

            var spy = new SpyStateClient(rawTree.m_stateClient);
            var spiedTree = new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(spy, rawTree.m_options);
            return (stateManager, persistent, streamMem, spiedTree, spy);
        }

        [Fact]
        public async Task SpilledContinuationPrefetch_MultiLeafGroups_BatchesContinuationsAndHasZeroLeak()
        {
            string localDir = Path.Combine(Path.GetTempPath(), $"bulk_search_cont_{Guid.NewGuid():N}");
            var (stateManager, persistent, streamMem, tree, spy) = await CreateSpilledTestTree(localDir, cachePageCount: 32, usePreviousPointers: false, rowCount: 2_400);
            try
            {
                Assert.True(spy.HasSpilledPages);
                Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);

                const long divisor = 60;
                const int groupCount = 40;
                var searchKeys = new List<long>();
                for (int g = 0; g < groupCount; g += 2)
                {
                    searchKeys.Add(g * divisor);
                }
                searchKeys.Add(1 * divisor);
                searchKeys.Add(3 * divisor);
                searchKeys.Add(9999 * divisor);
                var keyArr = searchKeys.ToArray();

                // Collect direct-mapping and visit-plan leaf IDs to distinguish continuation and cross-L1 leaves.
                var groupComparer = new GroupComparer(divisor);
                var sorted = Enumerable.Range(0, keyArr.Length).ToArray();
                Array.Sort(sorted, (a, b) => groupComparer.CompareTo(in keyArr[a], in keyArr[b]));
                var directMappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var visitPlan = new List<long>();
                await tree.RouteBatchWithVisitPlanRootAsync(keyArr, keyArr.Length, sorted, groupComparer, directMappings, new int[keyArr.Length], new int[keyArr.Length], new int[keyArr.Length], visitPlan);
                var directLeafIds = directMappings.Select(m => m.LeafId).ToHashSet();
                var plannedLeafIds = visitPlan.ToHashSet();

                spy.ResetStats();
                using (var searcher = tree.CreateBulkSearcher(groupComparer))
                {
                    await searcher.Start(keyArr, keyArr.Length);
                    var foundByKey = new Dictionary<int, List<long>>();
                    var visitedLeafIds = new List<long>();
                    while (await searcher.MoveNextLeaf())
                    {
                        visitedLeafIds.Add(searcher.CurrentLeaf.Id);
                        var results = searcher.CurrentResults;
                        for (int i = 0; i < results.Count; i++)
                        {
                            var r = results[i];
                            if (!r.Found)
                            {
                                continue;
                            }
                            if (!foundByKey.TryGetValue(r.KeyIndex, out var list))
                            {
                                list = new List<long>();
                                foundByKey[r.KeyIndex] = list;
                            }
                            for (int idx = r.LowerBound; idx <= r.UpperBound; idx++)
                            {
                                list.Add(searcher.CurrentLeaf.keys.Get(idx));
                            }
                        }
                    }

                    // All rents must be released on MoveNextLeaf() == false before Dispose().
                    Assert.Equal(0, spy.CurrentObservedExternalRents());
                    Assert.True(visitedLeafIds.Count >= 80, $"Expected multi-leaf continuation traversal (>= 80 leaves), got {visitedLeafIds.Count}");
                    Assert.True(spy.BatchFetchCalls > 0);
                    Assert.True(spy.MaxBatchFetchSize >= 2);
                    Assert.True(spy.MaxBatchFetchSize <= spy.MaxHeldPages - 1);
                    Assert.True(spy.MaxObservedExternalRents <= spy.MaxHeldPages);
                    Assert.Contains(spy.BatchFetchedKeys, id => !directLeafIds.Contains(id));
                    // Verify cross-L1-parent continuation leaves outside visitPlan fell back to GetValue.
                    var crossParentLeaves = visitedLeafIds.Where(id => !plannedLeafIds.Contains(id)).ToList();
                    Assert.NotEmpty(crossParentLeaves);
                    Assert.Contains(crossParentLeaves, id => spy.GetValueKeys.Contains(id));

                    for (int k = 0; k < keyArr.Length; k++)
                    {
                        long group = keyArr[k] / divisor;
                        if (group >= groupCount)
                        {
                            Assert.False(foundByKey.ContainsKey(k));
                            continue;
                        }
                        Assert.True(foundByKey.TryGetValue(k, out var rows), $"Group {group} missing");
                        Assert.Equal((int)divisor, rows!.Count);
                        for (int r = 0; r < divisor; r++)
                        {
                            Assert.Equal(group * divisor + r, rows[r]);
                        }
                    }

                    // Restart mid-wave and assert wave release before Dispose().
                    spy.ResetStats();
                    spy.ForceCacheMisses = true;
                    await searcher.Start(keyArr, keyArr.Length);
                    Assert.True(await searcher.MoveNextLeaf());
                    Assert.True(spy.BatchFetchCalls > 0);
                    Assert.True(spy.CurrentObservedExternalRents() >= 2);
                    await searcher.Start(Array.Empty<long>(), 0);
                    Assert.Equal(0, spy.CurrentObservedExternalRents());
                    spy.ForceCacheMisses = false;
                    await searcher.Start(new long[] { 10 * divisor, 20 * divisor }, 2);
                    Assert.True(await searcher.MoveNextLeaf());
                }

                stateManager.Dispose();
                persistent.Dispose();
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                stateManager.Dispose();
                persistent.Dispose();
                streamMem.Dispose();
                try { Directory.Delete(localDir, true); } catch { }
            }
        }

        [Fact]
        public async Task SpilledMappingPrefetch_FirstMatch_PrefetchesBeyondHeldLimitAndHasZeroLeak()
        {
            string localDir = Path.Combine(Path.GetTempPath(), $"bulk_search_first_{Guid.NewGuid():N}");
            var (stateManager, persistent, streamMem, tree, spy) = await CreateSpilledTestTree(localDir, cachePageCount: 32, usePreviousPointers: false, rowCount: 2_400);
            try
            {
                Assert.True(spy.HasSpilledPages);
                // 80 keys spaced across ~200 leaves (> MaxHeldPages = 16).
                var searchKeys = Enumerable.Range(0, 80).Select(i => i * 30L).Append(99_999L).ToArray();
                var sorted = Enumerable.Range(0, searchKeys.Length).ToArray();
                var mappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                await tree.RouteBatchRootAsync(searchKeys, searchKeys.Length, sorted, new PrimitiveListComparer<long>(), mappings, new int[searchKeys.Length], new int[searchKeys.Length], new int[searchKeys.Length]);
                Assert.True(mappings.Count > spy.MaxHeldPages * 2);
                var beyondHeldIds = mappings.Skip(spy.MaxHeldPages).Select(m => m.LeafId).ToHashSet();

                spy.ResetStats();
                using (var firstSearcher = tree.CreateFirstMatchBulkSearcher(new PrimitiveListComparer<long>()))
                {
                    await firstSearcher.Start(searchKeys, searchKeys.Length);
                    var found = new Dictionary<int, long>();
                    while (await firstSearcher.MoveNextLeaf())
                    {
                        var results = firstSearcher.CurrentResults;
                        for (int i = 0; i < results.Count; i++)
                        {
                            var r = results[i];
                            if (r.Found)
                            {
                                found.Add(r.KeyIndex, firstSearcher.CurrentLeaf.values.Get(r.LowerBound));
                            }
                        }
                    }
                    Assert.Equal(0, spy.CurrentObservedExternalRents());
                    Assert.Equal(80, found.Count);
                    for (int i = 0; i < 80; i++)
                    {
                        Assert.Equal(searchKeys[i] * 3, found[i]);
                    }
                    Assert.False(found.ContainsKey(80));
                    Assert.True(spy.BatchFetchCalls > 0);
                    Assert.True(spy.MaxBatchFetchSize >= 2);
                    Assert.True(spy.MaxBatchFetchSize <= spy.MaxHeldPages - 1);
                    Assert.True(spy.MaxObservedExternalRents <= spy.MaxHeldPages);
                    // Prove multi-page prefetch fired strictly beyond the initial MaxHeldPages window.
                    Assert.Contains(spy.BatchFetchHistory, batch => batch.Count(id => beyondHeldIds.Contains(id)) >= 2);
                }

                stateManager.Dispose();
                persistent.Dispose();
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                stateManager.Dispose();
                persistent.Dispose();
                streamMem.Dispose();
                try { Directory.Delete(localDir, true); } catch { }
            }
        }

        [Fact]
        public async Task SpilledMappingPrefetch_BackwardSearch_PrefetchesBeyondHeldLimitAndHasZeroLeak()
        {
            string localDir = Path.Combine(Path.GetTempPath(), $"bulk_search_back_{Guid.NewGuid():N}");
            var (stateManager, persistent, streamMem, tree, spy) = await CreateSpilledTestTree(localDir, cachePageCount: 32, usePreviousPointers: true, rowCount: 2_400);
            try
            {
                Assert.True(spy.HasSpilledPages);
                // 80 keys spaced across ~200 leaves (> MaxHeldPages = 16).
                var searchKeys = Enumerable.Range(0, 80).Select(i => i * 30L).Append(99_999L).ToArray();
                var backwardComparer = new BackwardPrimitiveComparer();
                var sorted = Enumerable.Range(0, searchKeys.Length).ToArray();
                var mappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                await tree.RouteBatchRootAsync(searchKeys, searchKeys.Length, sorted, backwardComparer, mappings, new int[searchKeys.Length], new int[searchKeys.Length], new int[searchKeys.Length]);
                mappings.Reverse();
                Assert.True(mappings.Count > spy.MaxHeldPages * 2);
                var reversedIndexByLeaf = new Dictionary<long, int>();
                for (int i = 0; i < mappings.Count; i++)
                {
                    reversedIndexByLeaf[mappings[i].LeafId] = i;
                }
                var beyondHeldIds = mappings.Skip(spy.MaxHeldPages).Select(m => m.LeafId).ToHashSet();

                spy.ResetStats();
                using (var backSearcher = tree.CreateBulkSearcher(backwardComparer))
                {
                    await backSearcher.Start(searchKeys, searchKeys.Length);
                    var found = new Dictionary<int, long>();
                    while (await backSearcher.MoveNextLeaf())
                    {
                        var results = backSearcher.CurrentResults;
                        for (int i = 0; i < results.Count; i++)
                        {
                            var r = results[i];
                            if (r.Found)
                            {
                                found.Add(r.KeyIndex, backSearcher.CurrentLeaf.values.Get(r.LowerBound));
                            }
                        }
                    }
                    Assert.Equal(0, spy.CurrentObservedExternalRents());
                    Assert.Equal(80, found.Count);
                    for (int i = 0; i < 80; i++)
                    {
                        Assert.Equal(searchKeys[i] * 3, found[i]);
                    }
                    Assert.False(found.ContainsKey(80));
                    Assert.True(spy.BatchFetchCalls > 0);
                    Assert.True(spy.MaxBatchFetchSize >= 2);
                    Assert.True(spy.MaxBatchFetchSize <= spy.MaxHeldPages - 1);
                    Assert.True(spy.MaxObservedExternalRents <= spy.MaxHeldPages);
                    // Prove multi-page batches fire beyond MaxHeldPages and follow reversed traversal order.
                    Assert.Contains(spy.BatchFetchHistory, batch => batch.Count(id => beyondHeldIds.Contains(id)) >= 2);
                    foreach (var batch in spy.BatchFetchHistory)
                    {
                        for (int i = 1; i < batch.Length; i++)
                        {
                            Assert.True(reversedIndexByLeaf[batch[i - 1]] < reversedIndexByLeaf[batch[i]]);
                        }
                    }
                }

                stateManager.Dispose();
                persistent.Dispose();
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                stateManager.Dispose();
                persistent.Dispose();
                streamMem.Dispose();
                try { Directory.Delete(localDir, true); } catch { }
            }
        }

        [Fact]
        public async Task SpilledPrefetch_WarmedEarlyMappedLeaves_StillPrefetchesContinuationWaves()
        {
            string localDir = Path.Combine(Path.GetTempPath(), $"bulk_search_warm_{Guid.NewGuid():N}");
            var (stateManager, persistent, streamMem, tree, spy) = await CreateSpilledTestTree(localDir, cachePageCount: 32, usePreviousPointers: false, rowCount: 2_400);
            try
            {
                Assert.True(spy.HasSpilledPages);
                const long divisor = 60;
                var groupComparer = new GroupComparer(divisor);
                var searchKeys = Enumerable.Range(0, 20).Select(g => g * 2 * divisor).ToArray();
                var sorted = Enumerable.Range(0, searchKeys.Length).ToArray();
                var directMappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                await tree.RouteBatchRootAsync(searchKeys, searchKeys.Length, sorted, groupComparer, directMappings, new int[searchKeys.Length], new int[searchKeys.Length], new int[searchKeys.Length]);

                // Warm the first MaxHeldPages mapped start-leaves so HoldMappedLeaves caps holds and preserves wave budget.
                int warmCount = Math.Min(spy.MaxHeldPages, directMappings.Count);
                for (int i = 0; i < warmCount; i++)
                {
                    var leaf = await tree.m_stateClient.GetValue(directMappings[i].LeafId);
                    leaf?.Return();
                }

                spy.ResetStats();
                using (var searcher = tree.CreateBulkSearcher(groupComparer))
                {
                    await searcher.Start(searchKeys, searchKeys.Length);
                    // Visit the first group's start leaf and continuation leaves.
                    for (int step = 0; step < 5; step++)
                    {
                        Assert.True(await searcher.MoveNextLeaf());
                    }
                    Assert.True(spy.BatchFetchCalls > 0, "Expected continuation wave prefetch even when early mapped start-leaves were cached");
                    Assert.True(spy.MaxObservedExternalRents <= spy.MaxHeldPages);
                }

                stateManager.Dispose();
                persistent.Dispose();
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                stateManager.Dispose();
                persistent.Dispose();
                streamMem.Dispose();
                try { Directory.Delete(localDir, true); } catch { }
            }
        }

        [Fact]
        public async Task SpilledPrefetch_BatchFetchException_ReleasesPartialResultsAndWaveLeaves()
        {
            string localDir = Path.Combine(Path.GetTempPath(), $"bulk_search_err_{Guid.NewGuid():N}");
            var (stateManager, persistent, streamMem, tree, spy) = await CreateSpilledTestTree(localDir, cachePageCount: 32, usePreviousPointers: false, rowCount: 2_400);
            try
            {
                Assert.True(spy.HasSpilledPages);
                var groupComparer = new GroupComparer(60);
                var searchKeys = Enumerable.Range(0, 20).Select(g => g * 120L).ToArray();
                var sorted = Enumerable.Range(0, searchKeys.Length).ToArray();
                var directMappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
                var visitPlan = new List<long>();
                await tree.RouteBatchWithVisitPlanRootAsync(searchKeys, searchKeys.Length, sorted, groupComparer, directMappings, new int[searchKeys.Length], new int[searchKeys.Length], new int[searchKeys.Length], visitPlan);
                // Warm a continuation leaf inside wave 1 so TryPreparePlanWave populates a cached _waveLeaves slot before the throw.
                Assert.True(visitPlan.Count >= 4);
                var warmed = await tree.m_stateClient.GetValue(visitPlan[2]);
                warmed?.Return();

                using (var searcher = tree.CreateBulkSearcher(groupComparer))
                {
                    await searcher.Start(searchKeys, searchKeys.Length);
                    spy.ThrowPartialOnNextBatchFetch = true;
                    await Assert.ThrowsAsync<IOException>(async () =>
                    {
                        while (await searcher.MoveNextLeaf())
                        {
                            // Intentionally advance until the injected partial batch-fetch IOException is thrown.
                        }
                    });
                    // Verify all tracked rents (partial results, cached wave leaves, held leaves) dropped to 0 before Dispose().
                    Assert.Equal(0, spy.CurrentObservedExternalRents());
                }

                stateManager.Dispose();
                persistent.Dispose();
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                stateManager.Dispose();
                persistent.Dispose();
                streamMem.Dispose();
                try { Directory.Delete(localDir, true); } catch { }
            }
        }

        [Fact]
        public async Task RouteBatchWithVisitPlanRootAsync_ProducesExactMappingsAndDeduplicatedContinuationPlan()
        {
            await InsertRange(0, 600);
            Assert.True(_tree.m_stateClient.Metadata!.Depth >= 2);

            const long divisor = 30;
            var groupComparer = new GroupComparer(divisor);
            var keys = new long[] { 0, 30, 90, 270, 540, 9_999 };
            var sorted = Enumerable.Range(0, keys.Length).ToArray();
            var baseline = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var planned = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var visitPlan = new List<long>();
            var mappingPlanIndices = new List<int>();

            await _tree.RouteBatchRootAsync(keys, keys.Length, sorted, groupComparer, baseline, new int[keys.Length], new int[keys.Length], new int[keys.Length]);
            await _tree.RouteBatchWithVisitPlanRootAsync(keys, keys.Length, sorted, groupComparer, planned, new int[keys.Length], new int[keys.Length], new int[keys.Length], visitPlan, mappingPlanIndices);

            Assert.Equal(baseline.Count, planned.Count);
            Assert.Equal(baseline.Count, mappingPlanIndices.Count);
            for (int i = 0; i < baseline.Count; i++)
            {
                Assert.Equal(baseline[i].LeafId, planned[i].LeafId);
                Assert.Equal(baseline[i].Offset, planned[i].Offset);
                Assert.Equal(baseline[i].Length, planned[i].Length);
                Assert.Equal(baseline[i].ParentId, planned[i].ParentId);
                Assert.Equal(baseline[i].LeafId, visitPlan[mappingPlanIndices[i]]);
            }

            // Plan must be deduplicated, include continuation siblings, and exclude unqueried gap leaves.
            Assert.Equal(visitPlan.Count, visitPlan.Distinct().Count());
            Assert.True(visitPlan.Count > baseline.Count);
            var allLeafIds = new List<long>();
            var cur = await _tree.LeftLeaf();
            while (cur != null)
            {
                allLeafIds.Add(cur.Id);
                long nextId = cur.next;
                cur.Return();
                cur = nextId == 0 ? null : (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>?)await _tree.m_stateClient.GetValue(nextId);
            }
            Assert.True(visitPlan.Count < allLeafIds.Count);
        }

        [Fact]
        public async Task UnspilledBulkSearch_WithUncachedProbes_DoesNotInvokeBatchPrefetchOrAllocate()
        {
            await InsertRange(0, 600);
            var spy = new SpyStateClient(_tree.m_stateClient) { ForceCacheMisses = true };
            Assert.False(spy.HasSpilledPages);

            var spiedTree = new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(spy, _tree.m_options);
            var keys = Enumerable.Range(0, 20).Select(g => g * 30L).ToArray();
            using (var searcher = spiedTree.CreateBulkSearcher(new GroupComparer(30)))
            {
                await searcher.Start(keys, keys.Length);
                int matches = 0;
                while (await searcher.MoveNextLeaf())
                {
                    var results = searcher.CurrentResults;
                    for (int i = 0; i < results.Count; i++)
                    {
                        var r = results[i];
                        if (r.Found) matches += r.UpperBound - r.LowerBound + 1;
                    }
                }
                Assert.Equal(600, matches);
            }

            var pointKeys = Enumerable.Range(0, 60).Select(i => i * 10L).ToArray();
            using (var firstSearcher = spiedTree.CreateFirstMatchBulkSearcher(new PrimitiveListComparer<long>()))
            {
                await firstSearcher.Start(pointKeys, pointKeys.Length);
                int found = 0;
                while (await firstSearcher.MoveNextLeaf())
                {
                    var results = firstSearcher.CurrentResults;
                    for (int i = 0; i < results.Count; i++)
                    {
                        if (results[i].Found) found++;
                    }
                }
                Assert.Equal(60, found);
            }

            using (var backSearcher = spiedTree.CreateBulkSearcher(new BackwardPrimitiveComparer()))
            {
                await backSearcher.Start(pointKeys, pointKeys.Length);
                int found = 0;
                while (await backSearcher.MoveNextLeaf())
                {
                    var results = backSearcher.CurrentResults;
                    for (int i = 0; i < results.Count; i++)
                    {
                        if (results[i].Found) found++;
                    }
                }
                Assert.Equal(60, found);
            }
            Assert.Equal(0, spy.BatchFetchCalls);

            // Verify unspilled passes never allocate prefetch/spilled buffers, and allocate zero bytes in Release.
            using var warmSearcher = _tree.CreateBulkSearcher(new GroupComparer(30));
            var sorted = Enumerable.Range(0, keys.Length).ToArray();
            await warmSearcher.Start(keys, keys.Length, sorted);
            while (await warmSearcher.MoveNextLeaf())
            {
                // Intentionally drain all leaves to warm searcher buffers before measuring allocations.
            }

            var searcherType = warmSearcher.GetType();
            const System.Reflection.BindingFlags privateInst = System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic;
            Assert.Null(searcherType.GetField("_leafVisitPlan", privateInst)!.GetValue(warmSearcher));
            Assert.Null(searcherType.GetField("_mappingPlanIndices", privateInst)!.GetValue(warmSearcher));
            Assert.Null(searcherType.GetField("_waveIds", privateInst)!.GetValue(warmSearcher));
            Assert.Null(searcherType.GetField("_prefetchKeys", privateInst)!.GetValue(warmSearcher));
            Assert.Null(searcherType.GetField("_spilledCarryOverRead", privateInst)!.GetValue(warmSearcher));
            Assert.Null(searcherType.GetField("_spilledCarryOverWrite", privateInst)!.GetValue(warmSearcher));

#if !DEBUG
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            await warmSearcher.Start(keys, keys.Length, sorted);
            while (await warmSearcher.MoveNextLeaf())
            {
                // Intentionally drain all leaves to verify zero per-pass managed allocation in Release.
            }
            long allocAfter = GC.GetAllocatedBytesForCurrentThread();
            Assert.Equal(0L, allocAfter - allocBefore);
#endif
        }

        [Fact]
        public async Task SpilledContinuationPrefetch_AfterLongCachedPrefix_StillBatchesContinuationMisses()
        {
            await InsertRange(0, 6000);
            var spy = new SpyStateClient(_tree.m_stateClient) { ForceSpilled = true };
            var spiedTree = new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(spy, _tree.m_options);

            const long divisor = 30;
            var groupComparer = new GroupComparer(divisor);
            var keys = Enumerable.Range(0, 200).Select(g => g * divisor).ToArray();
            var sorted = Enumerable.Range(0, keys.Length).ToArray();
            var mappings = new List<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>.LeafBatchMapping>();
            var plan = new List<long>();
            await spiedTree.RouteBatchWithVisitPlanRootAsync(keys, keys.Length, sorted, groupComparer, mappings, new int[keys.Length], new int[keys.Length], new int[keys.Length], plan);
            var mappingIds = mappings.Select(m => m.LeafId).ToHashSet();
            Assert.True(plan.Count > 400, $"Plan too short for the scenario: {plan.Count}");

            // First 300 plan entries and all mapped leaves stay cached; later continuation leaves miss.
            var coldContinuations = plan.Skip(300).Where(id => !mappingIds.Contains(id)).ToHashSet();
            Assert.True(coldContinuations.Count >= 2);
            spy.ForcedMissIds = coldContinuations;
            spy.ResetStats();

            using (var searcher = spiedTree.CreateBulkSearcher(groupComparer))
            {
                await searcher.Start(keys, keys.Length);
                int matches = 0;
                while (await searcher.MoveNextLeaf())
                {
                    var results = searcher.CurrentResults;
                    for (int i = 0; i < results.Count; i++)
                    {
                        var r = results[i];
                        if (r.Found) matches += r.UpperBound - r.LowerBound + 1;
                    }
                }
                Assert.Equal(6000, matches);
            }

            Assert.True(spy.BatchFetchCalls > 0, "Continuation misses after a long cached plan prefix were each read alone");
            Assert.Contains(spy.BatchFetchedKeys, id => coldContinuations.Contains(id));
        }

        [Fact]
        public async Task SpilledPlanBuffers_AreReusedAcrossStarts_ForLargeBatches()
        {
            await InsertRange(0, 6000);
            var spy = new SpyStateClient(_tree.m_stateClient) { ForceSpilled = true };
            var spiedTree = new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(spy, _tree.m_options);
            var groupComparer = new GroupComparer(30);
            var keys = Enumerable.Range(0, 3000).Select(i => (long)i * 2).ToArray();

            using var searcher = spiedTree.CreateBulkSearcher(groupComparer);
            var planField = searcher.GetType().GetField("_leafVisitPlan", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;

            await searcher.Start(keys, keys.Length);
            var firstPlan = planField.GetValue(searcher);
            while (await searcher.MoveNextLeaf()) { }

            // Same batch again: the plan list sized for it should be reused, not reallocated.
            await searcher.Start(keys, keys.Length);
            var secondPlan = planField.GetValue(searcher);
            while (await searcher.MoveNextLeaf()) { }

            Assert.NotNull(firstPlan);
            Assert.Same(firstPlan, secondPlan);
        }
    }
}
