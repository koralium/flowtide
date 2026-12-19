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

using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // Each kind of search against a sorted model, over stale separators
    public class SeparatorSearchFormTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose()
        {
            _fixture.Dispose();
        }

        private static async Task<long?> First(IBPlusTreeIterator<long, string, ListKeyContainer<long>, ListValueContainer<string>> iterator)
        {
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    return row.Key;
                }
            }
            return null;
        }

        private static long? AtOrAbove(SortedSet<long> model, long probe)
        {
            var view = model.GetViewBetween(probe, long.MaxValue);
            return view.Count > 0 ? view.Min : null;
        }

        private static long? AtOrBelow(SortedSet<long> model, long probe)
        {
            var view = model.GetViewBetween(long.MinValue, probe);
            return view.Count > 0 ? view.Max : null;
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AForwardSeekStartsAtTheFirstRowAtOrAboveTheProbe(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_form_forward_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            for (long probe = -5; probe <= 3005; probe++)
            {
                using var iterator = tree.CreateIterator();
                await iterator.Seek(probe);
                Assert.True(AtOrAbove(model, probe) == await First(iterator), $"probe {probe}");
            }

            // Every probe must return its iterator's page rent
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await typed.m_stateClient.GetValue(typed.m_stateClient.Metadata!.Left))!;
            try
            {
                Assert.Equal(2, leaf.RentCount);
            }
            finally
            {
                leaf.Return();
            }
        }

        // An equality prefix seek starts at its group's first row
        [Fact]
        public async Task AForwardSeekWithAGroupComparerStartsAtTheGroupsFirstRow()
        {
            var tree = await _fixture.LongTree("check_form_forward_group", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 900, 1);
            var comparer = new LongGroupComparer(10);

            for (long probe = -15; probe <= 915; probe++)
            {
                long groupStart = probe < 0 ? -((-probe + 9) / 10) * 10 : probe / 10 * 10;
                using var iterator = tree.CreateIterator();
                await iterator.Seek(probe, comparer);
                Assert.True(AtOrAbove(model, groupStart) == await First(iterator), $"probe {probe}");
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AForwardSeekReadsEveryRowFromThereOn(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_form_forward_all_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            foreach (long probe in new long[] { -5, 0, 5, 995, 1500, 2985, 3005 })
            {
                using var iterator = tree.CreateIterator();
                await iterator.Seek(probe);
                var read = new List<long>();
                await foreach (var page in iterator)
                {
                    foreach (var row in page)
                    {
                        read.Add(row.Key);
                    }
                }
                Assert.Equal(model.GetViewBetween(probe, long.MaxValue), read);
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABackwardSeekOfARowThatExistsReadsDownFromThatRow(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_form_backward_hit_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            foreach (var probe in model)
            {
                using var iterator = tree.CreateBackwardIterator();
                await iterator.Seek(probe);
                Assert.True(probe == await First(iterator), $"probe {probe}");
            }
            // And every row below it, in falling order
            using var all = tree.CreateBackwardIterator();
            await all.Seek(model.Max);
            var read = new List<long>();
            await foreach (var page in all)
            {
                foreach (var row in page)
                {
                    read.Add(row.Key);
                }
            }
            Assert.Equal(model.Reverse(), read);
        }

        // Nothing below the first row, the last row above them all
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABackwardSeekOfAMissingKeyStartsAtTheRowBelowIt(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_form_backward_miss_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            int misses = 0;
            for (long probe = -5; probe <= 3005; probe++)
            {
                if (model.Contains(probe))
                {
                    continue;
                }
                misses++;
                using var iterator = tree.CreateBackwardIterator();
                await iterator.Seek(probe);
                Assert.True(AtOrBelow(model, probe) == await First(iterator), $"probe {probe}");
            }
            Assert.True(misses > 2000, misses.ToString());
        }

        // From any miss every row below it is read, in falling order
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABackwardSeekOfAMissingKeyReadsEveryRowBelowIt(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_form_backward_miss_all_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var leaves = await LeafRows(tree);

            // Below a leaf's first row, inside a leaf, past the last row
            foreach (long probe in new long[] { -5, leaves[2][0] - 1, leaves[2][1] + 1, leaves[^1][0] - 1, 3005 })
            {
                Assert.DoesNotContain(probe, model);
                using var iterator = tree.CreateBackwardIterator();
                await iterator.Seek(probe);
                var read = new List<long>();
                await foreach (var page in iterator)
                {
                    foreach (var row in page)
                    {
                        read.Add(row.Key);
                    }
                }
                Assert.True(model.GetViewBetween(long.MinValue, probe).Reverse().SequenceEqual(read), $"probe {probe}: {read.Count} rows");
            }
        }

        private static async Task<List<List<long>>> LeafRows(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            var typed = (FlowtideDotNet.Storage.Tree.Internal.BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            var leaves = new List<List<long>>();
            long id = typed.m_stateClient.Metadata!.Left;
            while (id != 0)
            {
                var leaf = (FlowtideDotNet.Storage.Tree.Internal.LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await typed.m_stateClient.GetValue(id))!;
                var rows = new List<long>();
                for (int i = 0; i < leaf.keys.Count; i++)
                {
                    rows.Add(leaf.keys.Get(i));
                }
                leaves.Add(rows);
                id = leaf.next;
                leaf.Return();
            }
            return leaves;
        }

        // A second seek does not start where the first one did
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AReusedBackwardSeekBelowALeafsFirstRowStartsInTheLeafBefore(bool byteSized)
        {
            var tree = await _fixture.LongTree($"check_form_backward_reuse_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var leaves = await LeafRows(tree);
            var target = leaves[2];
            Assert.True(leaves[3].Count > 2 && target.Count > 2);

            using var iterator = tree.CreateBackwardIterator();
            await iterator.Seek(leaves[3][2]);
            Assert.Equal(leaves[3][2], await First(iterator));
            // Below the target leaf's first row, above the leaf before
            long probe = target[0] - 1;
            Assert.Equal(leaves[1][^1], AtOrBelow(model, probe));
            await iterator.Seek(probe);
            Assert.Equal(leaves[1][^1], await First(iterator));
            // And below every row it has nothing, whatever it held before
            await iterator.Seek(model.Max);
            await iterator.Seek(model.Min - 1);
            Assert.Null(await First(iterator));
        }

        private int _leavesOfWidestMatch;

        private async Task<Dictionary<int, List<long>>> Matches(IBplusTreeBulkSearch<long, string, ListKeyContainer<long>, ListValueContainer<string>, LongGroupComparer> searcher, long[] probes)
        {
            var matches = new Dictionary<int, List<long>>();
            var leaves = new Dictionary<int, int>();
            _leavesOfWidestMatch = 0;
            await searcher.Start(probes, probes.Length);
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    if (!matches.TryGetValue(result.KeyIndex, out var rows))
                    {
                        rows = new List<long>();
                        matches.Add(result.KeyIndex, rows);
                    }
                    for (int i = result.LowerBound; result.Found && i <= result.UpperBound; i++)
                    {
                        rows.Add(searcher.CurrentLeaf.keys.Get(i));
                    }
                    if (result.Found)
                    {
                        leaves[result.KeyIndex] = leaves.GetValueOrDefault(result.KeyIndex) + 1;
                        _leavesOfWidestMatch = Math.Max(_leavesOfWidestMatch, leaves[result.KeyIndex]);
                    }
                }
            }
            return matches;
        }

        [Theory]
        [InlineData(1)]
        [InlineData(3)]
        public async Task ABulkSearchGathersEveryRowOfAProbesGroupAcrossLeaves(int step)
        {
            var tree = await _fixture.LongTree($"check_form_bulk_{step}", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 900, step);
            // Groups across leaves, empty groups, one past the end
            var probes = Enumerable.Range(-1, 300).Select(x => (long)x * 10).ToArray();

            using var searcher = tree.CreateBulkSearcher(new LongGroupComparer(10));
            var matches = await Matches(searcher, probes);

            int spanning = 0;
            for (int i = 0; i < probes.Length; i++)
            {
                var expected = model.GetViewBetween(probes[i], probes[i] + 9).ToList();
                matches.TryGetValue(i, out var rows);
                Assert.True(expected.SequenceEqual(rows ?? new List<long>()), $"probe {probes[i]}: {string.Join(",", rows ?? new List<long>())}");
                spanning += expected.Count;
            }
            Assert.True(spanning > 0);
            // Dense keys: some group's rows lie in two leaves
            Assert.True(step != 1 || _leavesOfWidestMatch > 1, _leavesOfWidestMatch.ToString());
        }

        [Theory]
        [InlineData(1)]
        [InlineData(3)]
        public async Task AFirstMatchSearchAnswersTheFirstRowOfAProbesGroup(int step)
        {
            var tree = await _fixture.LongTree($"check_form_first_{step}", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 900, step);
            var probes = Enumerable.Range(-1, 300).Select(x => (long)x * 10).ToArray();

            using var searcher = tree.CreateFirstMatchBulkSearcher(new LongGroupComparer(10));
            var answers = new Dictionary<int, long>();
            var carried = new HashSet<int>();
            await searcher.Start(probes, probes.Length);
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    if (result.Found)
                    {
                        // A found probe is done, it is not carried on
                        Assert.False(result.ContinuesToNextLeaf);
                        answers.Add(result.KeyIndex, searcher.CurrentLeaf.keys.Get(result.LowerBound));
                    }
                    else if (result.ContinuesToNextLeaf)
                    {
                        carried.Add(result.KeyIndex);
                    }
                }
            }
            // Some probe found its first row only in a later leaf
            Assert.Contains(carried, x => answers.ContainsKey(x));

            for (int i = 0; i < probes.Length; i++)
            {
                var group = model.GetViewBetween(probes[i], probes[i] + 9);
                Assert.True(group.Count > 0 == answers.ContainsKey(i), $"probe {probes[i]}");
                if (group.Count > 0)
                {
                    Assert.Equal(group.Min, answers[i]);
                }
            }
        }

        [Fact]
        public async Task AnExactBulkSearchFindsExactlyTheRowsThatExist()
        {
            var tree = await _fixture.LongTree("check_form_bulk_exact", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var probes = Enumerable.Range(-5, 3011).Select(x => (long)x).ToArray();

            using var searcher = tree.CreateBulkSearcher(new LongGroupComparer(1));
            var found = new HashSet<long>();
            await searcher.Start(probes, probes.Length);
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    if (result.Found)
                    {
                        Assert.Equal(probes[result.KeyIndex], searcher.CurrentLeaf.keys.Get(result.LowerBound));
                        Assert.Equal(result.LowerBound, result.UpperBound);
                        Assert.True(found.Add(probes[result.KeyIndex]));
                    }
                }
            }
            Assert.Equal(model, found.OrderBy(x => x));
        }

        // It routes by the depth, which every tree keeps
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABulkSearchOfADeepTreeSizedByKeyCountFindsItsRows(bool firstMatch)
        {
            var tree = await _fixture.LongTree($"check_form_bulk_count_{firstMatch}", byteSized: false);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.True(report.Depth >= 2, report.Depth.ToString());
            var probes = Enumerable.Range(-5, 3011).Select(x => (long)x).ToArray();

            using var searcher = firstMatch ? tree.CreateFirstMatchBulkSearcher(new LongGroupComparer(1)) : tree.CreateBulkSearcher(new LongGroupComparer(1));
            var found = new List<long>();
            await searcher.Start(probes, probes.Length);
            while (await searcher.MoveNextLeaf())
            {
                foreach (var result in searcher.CurrentResults)
                {
                    if (result.Found)
                    {
                        found.Add(searcher.CurrentLeaf.keys.Get(result.LowerBound));
                    }
                }
            }
            Assert.Equal(model, found);
        }

        // Test comparer only: join seeks ignore inequalities, use bulk
        [Fact]
        public async Task AForwardSeekWithAnInequalityStartsAtTheFirstRowFromTheProbeOn()
        {
            var tree = await _fixture.LongTree("check_form_seek_at_least", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            for (long probe = -5; probe <= 3005; probe += 7)
            {
                using var iterator = tree.CreateIterator();
                await iterator.Seek(probe, new LongAtLeastComparer());
                Assert.True(AtOrAbove(model, probe) == await First(iterator), $"probe {probe}");
            }
        }

        // Exact only: GetValue, GetKey and writes take no comparer
        [Fact]
        public async Task AScalarLookupAnswersTheExactKeyOnlyNeverARowAboveIt()
        {
            var tree = await _fixture.LongTree("check_form_scalar_exact", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            // Each is a missing key with rows above it
            foreach (long probe in new long[] { -5, 5, 995, 1501 })
            {
                Assert.NotNull(AtOrAbove(model, probe));
                Assert.DoesNotContain(probe, model);
                Assert.False((await tree.GetValue(probe)).found);
                Assert.False((await tree.GetKey(probe)).found);
            }
        }

        // Each probe gathers every row at or above it
        [Fact]
        public async Task ABulkSearchWithATerminalInequalityGathersEveryRowFromTheProbeOn()
        {
            var tree = await _fixture.LongTree("check_form_at_least", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            foreach (long probe in new long[] { -5, 0, 995, 1500, 2985, 3005 })
            {
                using var searcher = tree.CreateBulkSearcher(new LongAtLeastComparer());
                var rows = new List<long>();
                await searcher.Start([probe], 1);
                while (await searcher.MoveNextLeaf())
                {
                    foreach (var result in searcher.CurrentResults)
                    {
                        for (int i = result.LowerBound; result.Found && i <= result.UpperBound; i++)
                        {
                            rows.Add(searcher.CurrentLeaf.keys.Get(i));
                        }
                    }
                }
                Assert.True(model.GetViewBetween(probe, long.MaxValue).SequenceEqual(rows), $"probe {probe}: {rows.Count} rows");
            }
        }

        // Routed to the leftmost leaf, it reads the whole tree
        [Fact]
        public async Task ABulkSearchRoutedToTheLeftmostLeafReadsEveryRow()
        {
            var tree = await _fixture.LongTree("check_form_leftmost", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);

            var comparer = new LongEveryRowComparer();
            using var searcher = tree.CreateBulkSearcher(comparer);
            var rows = new List<long>();
            int leaves = 0;
            await searcher.Start([1500L], 1);
            while (await searcher.MoveNextLeaf())
            {
                leaves++;
                foreach (var result in searcher.CurrentResults)
                {
                    for (int i = result.LowerBound; result.Found && i <= result.UpperBound; i++)
                    {
                        rows.Add(searcher.CurrentLeaf.keys.Get(i));
                    }
                }
            }
            Assert.Equal(model, rows);
            Assert.True(leaves > 10, leaves.ToString());
            // One batch search, the first leaf: no internal page
            Assert.Equal(1, comparer.BatchSearches);
        }

        // Each of the two holds the leaf and gives it back
        [Fact]
        public async Task ACloneOfABackwardSeekHoldsItsLeafWithItsOwnRent()
        {
            var tree = await _fixture.LongTree("check_form_clone", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            async Task<int> LeftmostRents()
            {
                var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await typed.m_stateClient.GetValue(typed.m_stateClient.Metadata!.Left))!;
                int rents = leaf.RentCount - 1;
                leaf.Return();
                return rents;
            }

            int before = await LeftmostRents();
            var iterator = tree.CreateBackwardIterator();
            await iterator.Seek(model.Min);
            Assert.Equal(before + 1, await LeftmostRents());
            var clone = tree.CreateBackwardIterator();
            iterator.CloneSeekResultTo(clone);
            Assert.Equal(before + 2, await LeftmostRents());
            // The clone outlives its source
            iterator.Dispose();
            Assert.Equal(before + 1, await LeftmostRents());
            Assert.Equal(model.Min, await First(clone));
            clone.Dispose();
            Assert.Equal(before, await LeftmostRents());

            // A seek that found nothing clones to nothing
            using var none = tree.CreateBackwardIterator();
            await none.Seek(model.Min - 1);
            using var cloneOfNone = tree.CreateBackwardIterator();
            none.CloneSeekResultTo(cloneOfNone);
            Assert.Null(await First(cloneOfNone));
        }
    }
}
