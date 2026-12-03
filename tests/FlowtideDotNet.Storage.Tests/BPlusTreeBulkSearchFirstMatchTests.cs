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
    public class BPlusTreeBulkSearchFirstMatchTests : IDisposable
    {
        private readonly BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> _tree;
        private readonly StateManagerSync _stateManager;
        public BPlusTreeBulkSearchFirstMatchTests()
        {
            (_tree, _stateManager) = Init().GetAwaiter().GetResult();
        }

        private static async Task<(BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>, StateManagerSync)> Init()
        {
            var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions())
            }, NullLoggerFactory.Instance, new Meter("bulk_search_first_match"), "bulk_search_first_match", GlobalMemoryManager.Instance);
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

        private sealed class PrefixComparer : IBplusTreeComparer<long, PrimitiveListKeyContainer<long>>
        {
            private readonly Func<long, long> _group;

            public PrefixComparer(long divisor) : this(x => x / divisor) { }

            // Groups rows by a function that never decreases
            public PrefixComparer(Func<long, long> group) { _group = group; }

            public bool SeekNextPageForValue => true;

            public int CompareTo(in long x, in long y) => _group(x).CompareTo(_group(y));

            public int CompareTo(in long key, in PrimitiveListKeyContainer<long> keyContainer, in int index) =>
                _group(key).CompareTo(_group(keyContainer.Get(index)));

            public int FindIndex(in long key, in PrimitiveListKeyContainer<long> keyContainer)
            {
                var r = FindBoundries(key, keyContainer, 0, keyContainer.Count - 1);
                return r.lowerBounds;
            }

            public FindBoundriesResult FindBoundries(in long key, in PrimitiveListKeyContainer<long> keyContainer, int startIndex, int endIndex)
            {
                long g = _group(key);
                int lo = startIndex, hi = endIndex;
                bool found = false;
                while (lo <= hi)
                {
                    int mid = lo + ((hi - lo) >> 1);
                    int cmp = _group(keyContainer.Get(mid)).CompareTo(g);
                    if (cmp == 0) { found = true; hi = mid - 1; }
                    else if (cmp < 0) lo = mid + 1;
                    else hi = mid - 1;
                }
                if (!found) return new FindBoundriesResult(~lo, ~lo);
                int lower = lo;
                lo = lower; hi = endIndex;
                while (lo <= hi)
                {
                    int mid = lo + ((hi - lo) >> 1);
                    if (_group(keyContainer.Get(mid)) <= g) lo = mid + 1;
                    else hi = mid - 1;
                }
                return new FindBoundriesResult(lower, lo - 1);
            }
        }

        // The leaves in order: id, first and last row
        private async Task<List<(long Id, long First, long Last)>> Leaves()
        {
            var leaves = new List<(long Id, long First, long Last)>();
            long id = _tree.m_stateClient.Metadata!.Left;
            while (id != 0)
            {
                var leaf = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)(await _tree.m_stateClient.GetValue(id))!;
                int count = leaf.keys.Count;
                leaves.Add((id, count > 0 ? leaf.keys.Get(0) : -1, count > 0 ? leaf.keys.Get(count - 1) : -1));
                id = leaf.next;
                leaf.Return();
            }
            return leaves;
        }

        private async Task AssertNoLeafRentLeft()
        {
            long id = _tree.m_stateClient.Metadata!.Left;
            while (id != 0)
            {
                var leaf = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)(await _tree.m_stateClient.GetValue(id))!;
                var next = leaf.next;
                leaf.Return();
                // Only the cache's own rent is left
                Assert.Equal(1, leaf.RentCount);
                id = next;
            }
        }

        private static async Task<(Dictionary<int, long?> answers, int carried)> Answers(
            IBplusTreeBulkSearch<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>, PrefixComparer> searcher,
            long[] keys, int count, int[] sorted, List<int> order)
        {
            await searcher.Start(keys, count, sorted);
            var answers = new Dictionary<int, long?>();
            int carried = 0;
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    if (result.Found)
                    {
                        // A found key is never carried on
                        Assert.False(result.ContinuesToNextLeaf);
                        Assert.True(answers.TryAdd(result.KeyIndex, searcher.CurrentLeaf.keys.Get(result.LowerBound)), $"key {result.KeyIndex} answered twice");
                        order.Add(result.KeyIndex);
                    }
                    else if (!result.ContinuesToNextLeaf)
                    {
                        Assert.True(answers.TryAdd(result.KeyIndex, null), $"key {result.KeyIndex} answered twice");
                        order.Add(result.KeyIndex);
                    }
                    else
                    {
                        carried++;
                    }
                }
            }
            return (answers, carried);
        }

        [Theory]
        [InlineData(1, 1, 0)]
        [InlineData(2, 3, 0)]
        [InlineData(3, 7, 1)]
        [InlineData(5, 7, 2)]
        [InlineData(6, 3, 2)]
        [InlineData(8, 1, 3)]
        public async Task FirstMatchOnly_AnswersEveryKeyOnceInKeyOrder_AfterRunsOfDeletes(int seed, long divisor, int deletePattern)
        {
            var random = new Random(seed);
            const int rows = 3000;
            var present = new SortedSet<long>();
            for (long i = 0; i < rows; i++)
            {
                await _tree.Upsert(i, i);
                present.Add(i);
            }
            // Runs of deletes leave stale separators and thin leaves
            for (long i = 0; i < rows;)
            {
                int run = deletePattern switch
                {
                    0 => 1,
                    1 => random.Next(1, 30),
                    2 => random.Next(1, 200),
                    _ => random.Next(1, 600)
                };
                bool delete = deletePattern switch
                {
                    0 => random.Next(3) != 0,
                    _ => random.Next(2) == 0
                };
                for (long j = i; j < Math.Min(rows, i + run); j++)
                {
                    if (delete)
                    {
                        await _tree.Delete(j);
                        present.Remove(j);
                    }
                }
                i += run;
            }

            var searcher = _tree.CreateFirstMatchBulkSearcher(new PrefixComparer(divisor));
            long maxGroup = (rows + 50) / divisor + 2;
            var keys = new List<long>();
            for (long g = 0; g <= maxGroup; g++)
            {
                // Every group, some keys of a group not at its start
                keys.Add(g * divisor + (divisor > 1 ? random.Next((int)divisor) : 0));
            }
            var keyArray = keys.ToArray();

            // Slices with restarts mid-way, like the sink
            int[] sorted = new int[keyArray.Length];
            int totalCarried = 0;
            for (int round = 0; round < 3; round++)
            {
                int slice = round switch { 0 => keyArray.Length, 1 => 17, _ => 5 };
                for (int from = 0; from < keyArray.Length; from += slice)
                {
                    int n = Math.Min(slice, keyArray.Length - from);
                    for (int i = 0; i < n; i++)
                    {
                        sorted[i] = from + i;
                    }
                    // Started again part way, keys may be carried then
                    await searcher.Start(keyArray, n, sorted);
                    if (await searcher.MoveNextLeaf())
                    {
                        await searcher.MoveNextLeaf();
                    }
                    for (int i = 0; i < n; i++)
                    {
                        sorted[i] = from + i;
                    }
                    var order = new List<int>();
                    var (answers, carried) = await Answers(searcher, keyArray, n, sorted, order);
                    totalCarried += carried;
                    for (int i = 0; i < n; i++)
                    {
                        int k = from + i;
                        long g = keyArray[k] / divisor;
                        var groupRows = present.GetViewBetween(g * divisor, g * divisor + divisor - 1);
                        Assert.True(answers.TryGetValue(k, out var answer), $"group {g} got no answer (slice {slice})");
                        Assert.Equal(groupRows.Count == 0 ? null : groupRows.Min, answer);
                    }
                    // Answers come in key order
                    for (int i = 1; i < order.Count; i++)
                    {
                        Assert.True(order[i - 1] < order[i], $"answer for {order[i]} came after {order[i - 1]}");
                    }
                }
            }
            searcher.Dispose();
            // Some key was looked for past its leaf's end
            Assert.True(totalCarried > 0);
            await AssertNoLeafRentLeft();
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task FirstMatch_ACarriedKeyFoundToTheEndOfTheNextLeafIsNotCarriedFurther(bool nextLeafMapped)
        {
            for (long i = 0; i < 300; i++)
            {
                await _tree.Upsert(i, i);
            }
            var before = await Leaves();
            Assert.True(before.Count >= 6, $"Only {before.Count} leaves");
            long s = before[2].Last;
            long t = before[3].Last;
            // The separators after leaves 2 and 3 go stale
            await _tree.Delete(s);
            await _tree.Delete(t);
            var after = await Leaves();
            Assert.Equal(before.Select(l => l.Id), after.Select(l => l.Id));
            Assert.Equal(s - 1, after[2].Last);
            Assert.Equal((s + 1, t - 1), (after[3].First, after[3].Last));

            // One group fills leaf 3, from s up to t
            var searcher = _tree.CreateFirstMatchBulkSearcher(new PrefixComparer(x => x < s ? x - s : x < t ? 0 : x - t + 1));
            // s goes to leaf 2, t to leaf 3
            long[] keys = nextLeafMapped ? [s, t] : [s];
            await searcher.Start(keys, keys.Length, [0, 1]);
            var seen = new List<(int Leaf, int Key, long? Row, bool Continues)>();
            while (await searcher.MoveNextLeaf())
            {
                int leaf = after.FindIndex(l => l.Id == searcher.CurrentLeaf.Id);
                foreach (var r in searcher.CurrentResults)
                {
                    seen.Add((leaf, r.KeyIndex, r.Found ? searcher.CurrentLeaf.keys.Get(r.LowerBound) : null, r.ContinuesToNextLeaf));
                }
            }
            searcher.Dispose();

            // s is answered by leaf 3's first row, not leaf 4
            var expected = new List<(int Leaf, int Key, long? Row, bool Continues)> { (2, 0, null, true), (3, 0, s + 1, false) };
            if (nextLeafMapped)
            {
                // Key t: not in leaf 4
                expected.Add((3, 1, null, true));
                expected.Add((4, 1, null, false));
            }
            Assert.Equal(expected, seen);
            await AssertNoLeafRentLeft();
        }
    }
}
