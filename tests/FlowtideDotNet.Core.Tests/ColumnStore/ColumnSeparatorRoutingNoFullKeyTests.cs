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
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Pages where no separator is a full key
    public class ColumnSeparatorRoutingNoFullKeyTests
    {
        private const int Columns = 3;
        // The tree compares column 1, then 0, then 2
        private static readonly int[] Order = { 1, 0, 2 };

        private static List<long[]> Domain(long[] values)
        {
            var keys = new List<long[]>();
            foreach (var a in values)
            {
                foreach (var b in values)
                {
                    foreach (var c in values)
                    {
                        keys.Add(new[] { a, b, c });
                    }
                }
            }
            return keys;
        }

        private static IDataValue Value(long v) => v < 0 ? NullValue.Instance : new Int64Value(v);

        // Physical columns from keys given by position
        private static EventBatchData Batch(List<long[]> keys)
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
                    columns[Order[p]].Add(Value(key[p]));
                }
            }
            return new EventBatchData(columns);
        }

        // Probe columns are the searched positions in order
        private static EventBatchData ProbeBatch(List<long[]> keys, int positions)
        {
            var columns = new IColumn[positions];
            for (int p = 0; p < positions; p++)
            {
                columns[p] = new Column(GlobalMemoryManager.Instance);
                foreach (var key in keys)
                {
                    columns[p].Add(Value(key[p]));
                }
            }
            return new EventBatchData(columns);
        }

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

        private static int ExpectedChild(List<long[]> separators, int[] lengths, long[] probe, int searchPositions)
        {
            int below = 0;
            for (int i = 0; i < separators.Count; i++)
            {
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
            public required ColumnKeyStorageContainer Full;
            public required List<long[]> Separators;
            public required int[] Lengths;

            public void Dispose()
            {
                Keys.Dispose();
                Full.Dispose();
            }
        }

        // Separators of one or two positions, the last one too
        private static Page BuildPage(Random random, long[] values, MergeJoinInsertComparer comparer, bool poison)
        {
            var prefixes = new List<long[]>();
            foreach (var a in values)
            {
                foreach (var b in values)
                {
                    if (random.Next(3) == 0)
                    {
                        prefixes.Add(new[] { a, b, values[random.Next(values.Length)] });
                    }
                }
            }
            // Sometimes one separator per first value
            if (random.Next(3) == 0)
            {
                prefixes = prefixes.GroupBy(x => x[0]).Select(g => g.First()).ToList();
            }
            var serializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            var lengths = new int[prefixes.Count];
            using var rows = Batch(prefixes);
            for (int i = 0; i < prefixes.Count; i++)
            {
                int differs = 0;
                if (i + 1 < prefixes.Count)
                {
                    while (prefixes[i][differs] == prefixes[i + 1][differs])
                    {
                        differs++;
                    }
                }
                // Never the full key
                lengths[i] = random.Next(differs + 1, Columns);
                keys.InsertShortened(i, new ColumnRowReference { referenceBatch = rows, RowIndex = i }, lengths[i]);
            }
            if (poison)
            {
                for (int i = 0; i < prefixes.Count; i++)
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
            // The same page as full keys, 9 where cut
            var filled = new List<long[]>();
            for (int i = 0; i < prefixes.Count; i++)
            {
                var key = (long[])prefixes[i].Clone();
                for (int p = lengths[i]; p < Columns; p++)
                {
                    key[p] = 9;
                }
                filled.Add(key);
            }
            var full = new ColumnStoreSerializer(Columns, GlobalMemoryManager.Instance).CreateEmpty();
            using var fullRows = Batch(filled);
            for (int i = 0; i < filled.Count; i++)
            {
                full.Add(new ColumnRowReference { referenceBatch = fullRows, RowIndex = i });
            }
            return new Page { Keys = keys, Full = full, Separators = prefixes, Lengths = lengths };
        }

        private static int Child(int found) => found < 0 ? ~found : found;

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(true, true)]
        public void AFullKeyIsRoutedAsTheRuleSays(bool withNulls, bool poison)
        {
            long[] values = withNulls ? new long[] { -1, 0, 1, 2 } : new long[] { 0, 1, 2 };
            var domain = Domain(values).OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, Columns))).ToList();
            var insert = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            var writeInsert = new WriteTreeInsertComparer(new List<KeyValuePair<int, ReferenceSegment?>> { new(1, null) }, Columns);
            using var probes = Batch(domain);
            var keys = new ColumnRowReference[domain.Count];
            var lookup = new int[domain.Count];
            for (int i = 0; i < domain.Count; i++)
            {
                keys[i] = new ColumnRowReference { referenceBatch = probes, RowIndex = i };
                lookup[i] = i;
            }
            var lower = new int[domain.Count];
            var upper = new int[domain.Count];
            var batchLower = new int[domain.Count];
            var batchUpper = new int[domain.Count];
            var buffer = new int[domain.Count * 4 + 64];
            var random = new Random(61);
            int routed = 0;
            for (int round = 0; round < 300; round++)
            {
                using var page = BuildPage(random, values, insert, poison);
                if (page.Separators.Count == 0)
                {
                    continue;
                }
                Assert.True(page.Keys.SeparatorLengths!.MaxLength < Columns);
                ((IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>)insert).FindBoundriesBulk(keys, lookup, page.Keys, lower, upper, buffer);
                ((IBatchKeyBoundaryComparer<ColumnRowReference, ColumnKeyStorageContainer>)insert).FindBoundriesForSingleBatch(keys[0], lookup, page.Keys, batchLower, batchUpper, buffer);
                for (int i = 0; i < domain.Count; i++)
                {
                    int expected = ExpectedChild(page.Separators, page.Lengths, domain[i], Columns);
                    int found = insert.FindIndex(keys[i], page.Keys);
                    Assert.True(expected == Child(found), $"page {round}, scalar {string.Join(",", domain[i])}: {Child(found)} for {expected}");
                    // No separator is full, so nothing is an exact hit
                    Assert.True(found < 0, $"page {round}, scalar {string.Join(",", domain[i])}: exact hit {found}");
                    Assert.True(expected == Child(writeInsert.FindIndex(keys[i], page.Keys)), $"page {round}, sink insert {string.Join(",", domain[i])}");
                    Assert.True(expected == Child(lower[i]), $"page {round}, bulk {string.Join(",", domain[i])}: {Child(lower[i])} for {expected}");
                    Assert.True(expected == Child(batchLower[i]), $"page {round}, batch {string.Join(",", domain[i])}: {Child(batchLower[i])} for {expected}");
                    routed++;
                }
            }
            Assert.True(routed > 0);
        }

        public static IEnumerable<object[]> Searches()
        {
            foreach (var kind in new[] { "merge", "multi", "multi-nulls", "sink" })
            {
                foreach (int positions in new[] { 1, 2, 3 })
                {
                    foreach (var last in new JoinComparisonType?[] { null, JoinComparisonType.LessThan, JoinComparisonType.LessThanOrEqual, JoinComparisonType.GreaterThan, JoinComparisonType.GreaterThanOrEqual })
                    {
                        if (kind == "sink" && last != null)
                        {
                            continue;
                        }
                        yield return new object[] { kind, positions, last?.ToString() ?? "Equal" };
                    }
                }
            }
        }

        // Searches route as over the same page of full keys
        [Theory]
        [MemberData(nameof(Searches))]
        public void ASearchRoutesAsOverFullKeys(string kind, int searchPositions, string lastComparison)
        {
            long[] values = { -1, 0, 1, 2 };
            var insert = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            var probeKeys = Domain(values).Select(x => x.Take(searchPositions).ToArray()).DistinctBy(x => string.Join(",", x))
                .OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, searchPositions))).ToList();
            using var probes = ProbeBatch(probeKeys, searchPositions);
            var last = Enum.Parse<JoinComparisonType>(lastComparison);
            List<JoinComparisonType>? comparisons = null;
            if (last != JoinComparisonType.Equal)
            {
                comparisons = Enumerable.Repeat(JoinComparisonType.Equal, searchPositions - 1).Append(last).ToList();
            }
            var self = Order.Take(searchPositions).ToList();
            var reference = Enumerable.Range(0, searchPositions).ToList();
            IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> search = kind switch
            {
                "merge" => new MergeJoinSearchComparer(self, reference, comparisons),
                "multi" => new MultiJoinSearchComparer(self, reference, comparisons),
                "multi-nulls" => new MultiJoinSearchComparer(self, reference, comparisons) { MatchNulls = true },
                _ => new WriteTreeSearchComparer(
                    self.Select(x => new KeyValuePair<int, ReferenceSegment?>(x, null)).ToList(),
                    reference.Select(x => new KeyValuePair<int, ReferenceSegment?>(x, null)).ToList()),
            };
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
            var random = new Random(67);
            for (int round = 0; round < 200; round++)
            {
                using var page = BuildPage(random, values, insert, poison: round % 2 == 0);
                if (page.Separators.Count == 0)
                {
                    continue;
                }
                if (kind != "sink")
                {
                    search.FindBoundriesBulk(keys, lookup, page.Keys, lower, upper, buffer);
                    search.FindBoundriesBulk(keys, lookup, page.Full, fullLower, fullUpper, buffer);
                }
                for (int i = 0; i < probeKeys.Count; i++)
                {
                    if (kind != "sink")
                    {
                        Assert.True(Child(fullLower[i]) == Child(lower[i]), $"page {round}, bulk {string.Join(",", probeKeys[i])}: {Child(lower[i])} for {Child(fullLower[i])}");
                    }
                    if (comparisons == null)
                    {
                        int expected = search.FindIndex(keys[i], page.Full);
                        int found = search.FindIndex(keys[i], page.Keys);
                        Assert.True(Child(expected) == Child(found), $"page {round}, scalar {string.Join(",", probeKeys[i])}: {Child(found)} for {Child(expected)}");
                    }
                }
            }
        }
    }
}
