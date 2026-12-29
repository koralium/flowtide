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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Routing over pages of prefixes, checked against the rule
    public class ColumnSeparatorRoutingTests
    {
        private const int Columns = 3;
        // The tree compares column 1, then 0, then 2
        private static readonly int[] Order = { 1, 0, 2 };

        // Every key over a small domain; -1 stands for null
        private static List<long[]> Domain(int[] values)
        {
            var keys = new List<long[]>();
            foreach (var a in values)
            {
                foreach (var b in values)
                {
                    foreach (var c in values)
                    {
                        // By position: a is position 0
                        keys.Add(new[] { a, (long)b, c });
                    }
                }
            }
            return keys;
        }

        private static IDataValue Value(long v) => v < 0 ? NullValue.Instance : new Int64Value(v);

        // A batch of keys given by position
        private static EventBatchData Batch(List<long[]> keys, int positions = Columns)
        {
            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            foreach (var key in keys)
            {
                for (int p = 0; p < Columns; p++)
                {
                    columns[Order[p]].Add(p < positions ? Value(key[p]) : NullValue.Instance);
                }
            }
            return new EventBatchData(columns);
        }

        // Nulls first, as the tree orders them
        private static int Compare(long[] x, long[] y, int positions)
        {
            for (int p = 0; p < positions; p++)
            {
                int c = x[p].CompareTo(y[p]);
                if (c != 0)
                {
                    return c;
                }
            }
            return 0;
        }

        // The child a search goes to: the separators below
        private static int ExpectedChild(List<long[]> separators, int[] lengths, long[] probe, int searchPositions)
        {
            int below = 0;
            for (int i = 0; i < separators.Count; i++)
            {
                // A prefix sorts after every key that starts with it
                if (Compare(separators[i], probe, Math.Min(lengths[i], searchPositions)) < 0)
                {
                    below++;
                }
            }
            return below;
        }

        private sealed class Page : IDisposable
        {
            public required ColumnKeyStorageContainer Keys;
            public required List<long[]> Separators;
            public required int[] Lengths;

            public void Dispose() => Keys.Dispose();
        }

        // Sorted keys, each full or a prefix that separates
        private static Page BuildPage(Random random, List<long[]> domain, MergeJoinInsertComparer comparer, bool poison, bool prefixesOnly = false)
        {
            var sorted = domain.OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, Columns))).ToList();
            var picked = sorted.Where(_ => random.Next(3) == 0).ToList();
            if (prefixesOnly)
            {
                // Neighbours differ before the last position
                picked = picked.GroupBy(x => (x[0], x[1])).Select(x => x.First()).ToList();
            }
            var serializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            var lengths = new int[picked.Count];
            using var rows = Batch(picked);
            for (int i = 0; i < picked.Count; i++)
            {
                int length = prefixesOnly ? random.Next(1, Columns) : Columns;
                if (i + 1 < picked.Count && (prefixesOnly || random.Next(4) != 0))
                {
                    // The first position where the next key differs must be held
                    int differs = 0;
                    while (picked[i][differs] == picked[i + 1][differs])
                    {
                        differs++;
                    }
                    length = random.Next(differs + 1, prefixesOnly ? Columns : Columns + 1);
                }
                lengths[i] = length;
                keys.InsertShortened(i, new ColumnRowReference { referenceBatch = rows, RowIndex = i }, length);
            }
            if (poison)
            {
                // Omitted cells get values that would break the order if compared
                for (int i = 0; i < picked.Count; i++)
                {
                    for (int c = 0; c < Columns; c++)
                    {
                        if (keys.IsOmitted(c, i) && keys._data.Columns[c].Type == ArrowTypeId.Int64)
                        {
                            keys._data.Columns[c].UpdateAt(i, new Int64Value(random.Next(2) == 0 ? -1000 : 1000));
                        }
                    }
                }
            }
            return new Page { Keys = keys, Separators = picked, Lengths = lengths };
        }

        private static int Child(int found) => found < 0 ? ~found : found;

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(true, true)]
        public void AFullKeyIsRoutedAsTheRuleSays(bool withNulls, bool poison)
        {
            var domain = Domain(withNulls ? new[] { -1, 0, 1, 2 } : new[] { 0, 1, 2 });
            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            using var probes = Batch(domain);
            var random = new Random(17);
            for (int round = 0; round < 300; round++)
            {
                using var page = BuildPage(random, domain, comparer, poison);
                if (page.Separators.Count == 0)
                {
                    continue;
                }
                for (int i = 0; i < domain.Count; i++)
                {
                    int found = comparer.FindIndex(new ColumnRowReference { referenceBatch = probes, RowIndex = i }, page.Keys);
                    int expected = ExpectedChild(page.Separators, page.Lengths, domain[i], Columns);
                    Assert.True(expected == Child(found), $"page {round}, key {string.Join(",", domain[i])}: {Child(found)} for {expected}");
                    // Found exactly only on a full separator equal to the key
                    bool exact = expected < page.Separators.Count && page.Lengths[expected] == Columns && Compare(page.Separators[expected], domain[i], Columns) == 0;
                    Assert.Equal(exact, found >= 0);
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void ManyFullKeysAreRoutedAsTheRuleSays(bool poison)
        {
            var domain = Domain(new[] { -1, 0, 1, 2 });
            var sorted = domain.OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, Columns))).ToList();
            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            using var probes = Batch(sorted);
            var keys = new ColumnRowReference[sorted.Count];
            var lookup = new int[sorted.Count];
            for (int i = 0; i < sorted.Count; i++)
            {
                keys[i] = new ColumnRowReference { referenceBatch = probes, RowIndex = i };
                lookup[i] = i;
            }
            var lower = new int[sorted.Count];
            var upper = new int[sorted.Count];
            var buffer = new int[sorted.Count * 4 + 64];
            var random = new Random(23);
            for (int round = 0; round < 300; round++)
            {
                using var page = BuildPage(random, domain, comparer, poison);
                if (page.Separators.Count == 0)
                {
                    continue;
                }
                ((IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>)comparer).FindBoundriesBulk(keys, lookup, page.Keys, lower, upper, buffer);
                for (int i = 0; i < sorted.Count; i++)
                {
                    int expected = ExpectedChild(page.Separators, page.Lengths, sorted[i], Columns);
                    Assert.True(expected == Child(lower[i]), $"page {round}, key {string.Join(",", sorted[i])}: {Child(lower[i])} for {expected}");
                }
            }
        }

        [Theory]
        [InlineData(1, false)]
        [InlineData(2, false)]
        [InlineData(3, false)]
        [InlineData(1, true)]
        [InlineData(2, true)]
        [InlineData(3, true)]
        public void AnEqualityPrefixIsRoutedToItsFirstChild(int searchPositions, bool poison)
        {
            var domain = Domain(new[] { 0, 1, 2 });
            var insert = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            // The probe's columns are the searched positions in order
            var probeKeys = domain.Select(x => x.Take(searchPositions).ToArray()).Distinct(new SequenceComparer()).OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, searchPositions))).ToList();
            var probeColumns = new IColumn[searchPositions];
            for (int p = 0; p < searchPositions; p++)
            {
                probeColumns[p] = new Column(GlobalMemoryManager.Instance);
                foreach (var key in probeKeys)
                {
                    probeColumns[p].Add(Value(key[p]));
                }
            }
            using var probes = new EventBatchData(probeColumns);
            var search = new MergeJoinSearchComparer(Order.Take(searchPositions).ToList(), Enumerable.Range(0, searchPositions).ToList());
            var keys = new ColumnRowReference[probeKeys.Count];
            var lookup = new int[probeKeys.Count];
            for (int i = 0; i < probeKeys.Count; i++)
            {
                keys[i] = new ColumnRowReference { referenceBatch = probes, RowIndex = i };
                lookup[i] = i;
            }
            var lower = new int[probeKeys.Count];
            var upper = new int[probeKeys.Count];
            var buffer = new int[probeKeys.Count * 4 + 64];
            var random = new Random(31);
            for (int round = 0; round < 300; round++)
            {
                using var page = BuildPage(random, domain, insert, poison);
                if (page.Separators.Count == 0)
                {
                    continue;
                }
                ((IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>)search).FindBoundriesBulk(keys, lookup, page.Keys, lower, upper, buffer);
                for (int i = 0; i < probeKeys.Count; i++)
                {
                    int expected = ExpectedChild(page.Separators, page.Lengths, probeKeys[i], searchPositions);
                    int found = search.FindIndex(keys[i], page.Keys);
                    Assert.True(expected == Child(found), $"page {round}, scalar {string.Join(",", probeKeys[i])}: {Child(found)} for {expected}");
                    Assert.True(expected == Child(lower[i]), $"page {round}, bulk {string.Join(",", probeKeys[i])}: {Child(lower[i])} for {expected}");
                }
            }
        }

        // The same separators as full keys, 9 where cut
        private static ColumnKeyStorageContainer FullKeyPage(Page page)
        {
            var filled = new List<long[]>();
            for (int i = 0; i < page.Separators.Count; i++)
            {
                var key = (long[])page.Separators[i].Clone();
                for (int p = page.Lengths[i]; p < Columns; p++)
                {
                    key[p] = 9;
                }
                filled.Add(key);
            }
            var keys = new ColumnStoreSerializer(Columns, GlobalMemoryManager.Instance).CreateEmpty();
            using var rows = Batch(filled);
            for (int i = 0; i < filled.Count; i++)
            {
                keys.Add(new ColumnRowReference { referenceBatch = rows, RowIndex = i });
            }
            return keys;
        }

        public static IEnumerable<object[]> Searches()
        {
            foreach (var comparer in new[] { "merge", "multi", "multi-nulls" })
            {
                foreach (int positions in new[] { 1, 2, 3 })
                {
                    foreach (var last in new FlowtideDotNet.Substrait.Relations.JoinComparisonType?[] { null, FlowtideDotNet.Substrait.Relations.JoinComparisonType.LessThan, FlowtideDotNet.Substrait.Relations.JoinComparisonType.LessThanOrEqual, FlowtideDotNet.Substrait.Relations.JoinComparisonType.GreaterThan, FlowtideDotNet.Substrait.Relations.JoinComparisonType.GreaterThanOrEqual })
                    {
                        yield return new object[] { comparer, positions, last?.ToString() ?? "Equal" };
                    }
                }
            }
        }

        // A page of prefixes routes as its full keys
        [Theory]
        [MemberData(nameof(Searches))]
        public void ASearchRoutesAsOverFullKeys(string kind, int searchPositions, string lastComparison)
        {
            var domain = Domain(new[] { -1, 0, 1, 2 });
            var insert = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            var probeKeys = domain.Select(x => x.Take(searchPositions).ToArray()).Distinct(new SequenceComparer()).OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, searchPositions))).ToList();
            var probeColumns = new IColumn[searchPositions];
            for (int p = 0; p < searchPositions; p++)
            {
                probeColumns[p] = new Column(GlobalMemoryManager.Instance);
                foreach (var key in probeKeys)
                {
                    probeColumns[p].Add(Value(key[p]));
                }
            }
            using var probes = new EventBatchData(probeColumns);
            var last = Enum.Parse<FlowtideDotNet.Substrait.Relations.JoinComparisonType>(lastComparison);
            List<FlowtideDotNet.Substrait.Relations.JoinComparisonType>? comparisons = null;
            if (last != FlowtideDotNet.Substrait.Relations.JoinComparisonType.Equal)
            {
                comparisons = Enumerable.Repeat(FlowtideDotNet.Substrait.Relations.JoinComparisonType.Equal, searchPositions - 1).Append(last).ToList();
            }
            var self = Order.Take(searchPositions).ToList();
            var reference = Enumerable.Range(0, searchPositions).ToList();
            IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> search = kind == "merge"
                ? new MergeJoinSearchComparer(self, reference, comparisons)
                : new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinSearchComparer(self, reference, comparisons) { MatchNulls = kind == "multi-nulls" };
            var keys = new ColumnRowReference[probeKeys.Count];
            var lookup = new int[probeKeys.Count];
            for (int i = 0; i < probeKeys.Count; i++)
            {
                keys[i] = new ColumnRowReference { referenceBatch = probes, RowIndex = i };
                lookup[i] = i;
            }
            var lower = new int[probeKeys.Count];
            var upper = new int[probeKeys.Count];
            var fullLower = new int[probeKeys.Count];
            var fullUpper = new int[probeKeys.Count];
            var buffer = new int[probeKeys.Count * 4 + 64];
            var random = new Random(41);
            for (int round = 0; round < 200; round++)
            {
                using var page = BuildPage(random, domain, insert, poison: round % 2 == 0);
                if (page.Separators.Count == 0)
                {
                    continue;
                }
                using var full = FullKeyPage(page);
                search.FindBoundriesBulk(keys, lookup, page.Keys, lower, upper, buffer);
                search.FindBoundriesBulk(keys, lookup, full, fullLower, fullUpper, buffer);
                for (int i = 0; i < probeKeys.Count; i++)
                {
                    Assert.True(Child(fullLower[i]) == Child(lower[i]), $"page {round}, bulk {string.Join(",", probeKeys[i])}: {Child(lower[i])} for {Child(fullLower[i])}");
                    if (comparisons == null)
                    {
                        int expected = search.FindIndex(keys[i], full);
                        int found = search.FindIndex(keys[i], page.Keys);
                        Assert.True(Child(expected) == Child(found), $"page {round}, scalar {string.Join(",", probeKeys[i])}: {Child(found)} for {Child(expected)}");
                    }
                }
            }
        }

        // The sink's comparers route prefixes as full keys
        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        public void TheSinkComparersRouteAsOverFullKeys(int searchPositions)
        {
            var domain = Domain(new[] { -1, 0, 1, 2 });
            var layoutComparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            var insert = new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeInsertComparer(
                new List<KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>> { new(1, null) }, Columns);
            var search = new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeSearchComparer(
                Order.Take(searchPositions).Select(x => new KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>(x, null)).ToList(),
                Order.Take(searchPositions).Select(x => new KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>(x, null)).ToList());
            using var probes = Batch(domain);
            var random = new Random(53);
            for (int round = 0; round < 200; round++)
            {
                using var page = BuildPage(random, domain, layoutComparer, poison: round % 2 == 0);
                if (page.Separators.Count == 0)
                {
                    continue;
                }
                using var full = FullKeyPage(page);
                for (int i = 0; i < domain.Count; i++)
                {
                    var key = new ColumnRowReference { referenceBatch = probes, RowIndex = i };
                    Assert.True(Child(insert.FindIndex(key, full)) == Child(insert.FindIndex(key, page.Keys)), $"page {round}, insert {string.Join(",", domain[i])}");
                    Assert.True(Child(search.FindIndex(key, full)) == Child(search.FindIndex(key, page.Keys)), $"page {round}, search {string.Join(",", domain[i])}");
                }
            }
        }

        private static ColumnSeparatorKeyContainer CutPage(int[] lengths, params long[][] rows)
        {
            var serializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, new MergeJoinInsertComparer([1], Columns));
            var page = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            using var batch = Batch(rows.ToList());
            for (int i = 0; i < rows.Length; i++)
            {
                page.InsertShortened(i, new ColumnRowReference { referenceBatch = batch, RowIndex = i }, lengths[i]);
            }
            return page;
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public void AllShortenedPagesCompleteWithNegativePlacement(int length)
        {
            using var page = CutPage([length, length, length], [0, 0, 0], [1, 2, 0], [2, 0, 0]);
            Assert.Equal(length, page.SeparatorLengths!.MaxLength);
            using var probes = Batch([[1, 2, 3]]);
            var key = new ColumnRowReference { referenceBatch = probes, RowIndex = 0 };
            var writeColumns = Order.Select(x => new KeyValuePair<int, FlowtideDotNet.Substrait.Expressions.ReferenceSegment?>(x, null)).ToList();
            IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>[] searches =
            [
                new MergeJoinInsertComparer([1], Columns),
                new MergeJoinSearchComparer(Order.ToList(), Order.ToList()),
                new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinSearchComparer(Order.ToList(), Order.ToList()),
                new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinSearchComparer(Order.ToList(), Order.ToList()) { MatchNulls = true },
                new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeInsertComparer([new(1, null)], Columns),
                new FlowtideDotNet.Core.Operators.Write.Column.WriteTreeSearchComparer(writeColumns, writeColumns)
            ];
            for (int i = 0; i < searches.Length; i++)
            {
                Assert.Equal(~1, searches[i].FindIndex(key, page));
                if (i < 4)
                {
                    int[] lower = [0];
                    int[] upper = [0];
                    searches[i].FindBoundriesBulk([key], [0], page, lower, upper, new int[68]);
                    Assert.Equal(~1, lower[0]);
                    Assert.Equal(~1, upper[0]);
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void NullBeyondMaximumLengthIsDecidedByTheLeaf(bool matchNulls)
        {
            using var page = CutPage([1], [1, 0, 0]);
            using var probes = Batch([[1, -1, 3]]);
            var key = new ColumnRowReference { referenceBatch = probes, RowIndex = 0 };
            var search = new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinSearchComparer(Order.ToList(), Order.ToList()) { MatchNulls = matchNulls };
            Assert.Equal(~0, search.FindIndex(key, page));
            Assert.True(search.noMatch);
            using var leaf = new ColumnStoreSerializer(Columns, GlobalMemoryManager.Instance).CreateEmpty();
            leaf.Add(key);
            Assert.Equal(0, search.FindIndex(key, leaf));
            Assert.Equal(!matchNulls, search.noMatch);
        }

        [Fact]
        public void SingleBatchRoutingSkipsPoisonedOmittedCells()
        {
            using var page = CutPage([1, 3], [0, 0, 0], [1, 1, 1]);
            page._data.Columns[0].UpdateAt(0, new Int64Value(-1000));
            page._data.Columns[2].UpdateAt(0, new Int64Value(1000));
            using var probes = Batch([[0, 5, 5]]);
            var key = new ColumnRowReference { referenceBatch = probes, RowIndex = 0 };
            var comparer = new MergeJoinInsertComparer([1], Columns);
            int[] lower = [0];
            int[] upper = [0];
            ((FlowtideDotNet.Storage.Tree.Internal.IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer>)comparer)
                .FindBoundriesForSingleBatch(key, [0], page, lower, upper, new int[68]);
            Assert.Equal(~0, lower[0]);
            Assert.Equal(~0, upper[0]);
        }

        [Theory]
        [InlineData("insert")]
        [InlineData("merge")]
        [InlineData("multi")]
        public void ContainerComparisonHonorsTheVirtualSuffix(string kind)
        {
            using var page = CutPage([1, 3], [0, 0, 0], [1, 1, 1]);
            using var probes = Batch([[0, 5, 5]]);
            var key = new ColumnRowReference { referenceBatch = probes, RowIndex = 0 };
            IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> comparer = kind switch
            {
                "insert" => new MergeJoinInsertComparer([1], Columns),
                "merge" => new MergeJoinSearchComparer(Order.ToList(), Order.ToList()),
                _ => new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinSearchComparer(Order.ToList(), Order.ToList())
            };
            Assert.True(comparer.CompareTo(key, page, 0) < 0, "A full probe sorts before its prefix separator.");
        }

        [Fact]
        public void AFinishedBatchStopsBeforeTheNextColumn()
        {
            using var page = CutPage([1, 3], [0, 0, 0], [1, 1, 1]);
            using var probes = Batch([[1, 2, 9]]);
            var inputs = new TrackedColumns(probes.Columns);
            var search = new FlowtideDotNet.Core.ColumnStore.BoundarySearching.ColumnBoundarySearch(Order, Order);
            int[] lower = [0];
            int[] upper = [0];
            search.SearchBoundries(page._data.Columns, inputs, [0], lower, upper, 0, 1, false, new int[68], page.SeparatorLengths);
            Assert.Equal(~2, lower[0]);
            Assert.Equal(0, inputs.Reads[2]);
        }

        [Fact]
        public void OffsetRoutingLeavesBoundsBeyondTheLookupUnsearched()
        {
            using var page = CutPage([1, 3], [0, 0, 0], [10, 0, 0]);
            using var probes = Batch([[5, 0, 0]]);
            using var offsets = new FlowtideDotNet.Storage.DataStructures.PrimitiveList<int>(GlobalMemoryManager.Instance);
            offsets.Add(0);
            var input = new ColumnWithOffset(probes.Columns[Order[0]], offsets);
            var inputs = probes.Columns.ToArray();
            inputs[Order[0]] = input;

            // Both integer columns use the same narrow width
            var treeState = page._data.Columns[Order[0]].GetColumnState();
            var inputState = input.GetColumnState();
            Assert.True(FlowtideDotNet.Core.ColumnStore.BoundarySearching.ColumnBoundarySearchDelegates.TryGetDelegate(
                FlowtideDotNet.Core.ColumnStore.BoundarySearching.ColumnBoundarySearchDelegates.GetKey(treeState, inputState), out _));

            // Backing arrays safely contain any extra kernel writes
            int[] lower = [0, 0];
            int[] upper = [0, 0];
            int[] scratch = [0, 0];
            var search = new FlowtideDotNet.Core.ColumnStore.BoundarySearching.ColumnBoundarySearch(Order, Order);
            search.SearchBoundries(page._data.Columns, inputs, [0], lower, upper, 0, 1, false, scratch, page.SeparatorLengths);

            Assert.Equal(~1, lower[0]);
            Assert.Equal(~1, upper[0]);
            Assert.Equal(0, lower[1]);
            Assert.Equal(1, upper[1]);
        }

        [Fact]
        public async Task InternalPrintingOmitsPoisonedSuffixes()
        {
            var page = CutPage([1, 3], [0, 0, 0], [1, 1, 1]);
            using var node = new FlowtideDotNet.Storage.Tree.Internal.InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer>(1, page, GlobalMemoryManager.Instance);
            page._data.Columns[0].UpdateAt(0, new Int64Value(-1000));
            var text = new System.Text.StringBuilder();
            await node.Print(text, _ => throw new InvalidOperationException("This fixture has no child nodes."));
            Assert.DoesNotContain("-1000", text.ToString());
        }

        private sealed class TrackedColumns(IReadOnlyList<IColumn> columns) : IReadOnlyList<IColumn>
        {
            public readonly int[] Reads = new int[columns.Count];
            public int Count => columns.Count;
            public IColumn this[int index]
            {
                get
                {
                    Reads[index]++;
                    return columns[index];
                }
            }
            public IEnumerator<IColumn> GetEnumerator() => columns.GetEnumerator();
            System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
        }

        // Debug output shows what a separator holds, not its placeholders
        [Fact]
        public void APrefixIsPrintedWithoutItsPlaceholders()
        {
            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            var serializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            using var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            using var rows = Batch(new List<long[]> { new long[] { 4, 5, 6 }, new long[] { 7, 8, 9 } });
            keys.InsertShortened(0, new ColumnRowReference { referenceBatch = rows, RowIndex = 0 }, 1);
            keys.InsertShortened(1, new ColumnRowReference { referenceBatch = rows, RowIndex = 1 }, Columns);
            Assert.Equal("4 (1 of 3)", keys.PrintKey(0));
            Assert.Equal("7, 8, 9", keys.PrintKey(1));
        }

        // Sorted routing asks about ranges and about one separator at a time
        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(true, true)]
        public void ARangeOfAPageIsSearchedAsTheRuleSays(bool poison, bool prefixesOnly)
        {
            var domain = Domain(new[] { -1, 0, 1, 2 });
            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            using var probes = Batch(domain);
            var random = new Random(61);
            for (int round = 0; round < 150; round++)
            {
                using var page = BuildPage(random, domain, comparer, poison, prefixesOnly);
                int count = page.Separators.Count;
                if (count == 0)
                {
                    continue;
                }
                for (int i = 0; i < domain.Count; i++)
                {
                    var key = new ColumnRowReference { referenceBatch = probes, RowIndex = i };
                    int child = ExpectedChild(page.Separators, page.Lengths, domain[i], Columns);
                    int from = random.Next(child + 1);
                    if (from < count)
                    {
                        int to = random.Next(from, count);
                        var found = comparer.FindBoundries(key, page.Keys, from, to);
                        Assert.Equal(Math.Min(child, to + 1), Child(found.lowerBounds));
                        // Full keys differ: both bounds name one separator
                        Assert.Equal(found.lowerBounds, found.upperBounds);
                    }
                    int one = random.Next(count);
                    // Above the separator, or at or below it
                    int expected = child > one ? one + 1 : one;
                    Assert.Equal(expected, Child(comparer.FindBoundries(key, page.Keys, one, one).lowerBounds));
                }
            }
        }

        private sealed class SequenceComparer : IEqualityComparer<long[]>
        {
            public bool Equals(long[]? x, long[]? y) => x!.SequenceEqual(y!);

            public int GetHashCode(long[] obj) => obj.Aggregate(17, (h, v) => h * 31 + v.GetHashCode());
        }

        [Fact]
        public void CompareToHonorsShortenedSeparatorsAndIgnoresPlaceholders()
        {
            var domain = new List<long[]> { new long[] { 1, 0, 0 }, new long[] { 1, 5, 0 }, new long[] { 2, 0, 0 } };
            var insert = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            var mergeSearch = new MergeJoinSearchComparer(Order.ToList(), new List<int> { 1, 0, 2 });
            var multiSearch = new FlowtideDotNet.Core.Operators.Join.MultiJoin.MultiJoinSearchComparer(Order.ToList(), new List<int> { 1, 0, 2 });
            var serializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, insert);
            using var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            using var rows = Batch(domain);
            // Separator 0 holds position 0 alone: value 1
            keys.InsertShortened(0, new ColumnRowReference { referenceBatch = rows, RowIndex = 0 }, 1);
            keys.InsertShortened(1, new ColumnRowReference { referenceBatch = rows, RowIndex = 2 }, Columns);
            // Poison omitted column 0 (position 1) at index 0
            keys._data.Columns[0].UpdateAt(0, new Int64Value(-1000));

            var probe = new ColumnRowReference { referenceBatch = rows, RowIndex = 1 }; // (1, 5, 0)
            // Under virtual ordering, (1, 5, 0) < (1, +inf, +inf)
            Assert.True(insert.CompareTo(in probe, keys, 0) < 0, "MergeJoinInsertComparer.CompareTo read omitted placeholder");
            Assert.True(mergeSearch.CompareTo(in probe, keys, 0) < 0, "MergeJoinSearchComparer.CompareTo read omitted placeholder");
            Assert.True(multiSearch.CompareTo(in probe, keys, 0) < 0, "MultiJoinSearchComparer.CompareTo read omitted placeholder");
        }
    }
}
