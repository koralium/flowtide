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
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // The scalar boundary search over pages of cut separators
    public class ColumnSeparatorScalarBoundaryTests
    {
        private const int Columns = 3;
        private static readonly int[] Order = { 1, 0, 2 };

        private static List<long[]> Domain(int[] values)
        {
            var keys = new List<long[]>();
            foreach (var a in values)
            {
                foreach (var b in values)
                {
                    foreach (var c in values)
                    {
                        keys.Add(new[] { a, (long)b, c });
                    }
                }
            }
            return keys;
        }

        private static IDataValue Value(long v) => v < 0 ? NullValue.Instance : new Int64Value(v);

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

        // A cut separator is below a key when its held prefix is
        private static bool Below(long[] separator, int length, long[] probe)
        {
            return Compare(separator, probe, length) < 0;
        }

        private static (ColumnSeparatorKeyContainer keys, List<long[]> separators, int[] lengths) BuildPage(Random random, List<long[]> domain, MergeJoinInsertComparer comparer, bool poison)
        {
            var sorted = domain.OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, Columns))).ToList();
            var picked = sorted.Where(_ => random.Next(3) == 0).ToList();
            var serializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
            serializer.UseSeparators(FlowtideDotNet.Storage.Tree.SeparatorMode.Truncated, comparer);
            var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            var lengths = new int[picked.Count];
            using var rows = Batch(picked);
            for (int i = 0; i < picked.Count; i++)
            {
                int length = Columns;
                if (i + 1 < picked.Count && random.Next(4) != 0)
                {
                    int differs = 0;
                    while (picked[i][differs] == picked[i + 1][differs])
                    {
                        differs++;
                    }
                    length = random.Next(differs + 1, Columns + 1);
                }
                lengths[i] = length;
                keys.InsertShortened(i, new ColumnRowReference { referenceBatch = rows, RowIndex = i }, length);
            }
            if (poison)
            {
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
            return (keys, picked, lengths);
        }

        private static int Child(int found) => found < 0 ? ~found : found;

        // Whole page, a tail of it and one separator, as sorted routing asks
        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(true, true)]
        public void BoundariesOverCutSeparatorsFollowTheRule(bool withNulls, bool poison)
        {
            var domain = Domain(withNulls ? new[] { -1, 0, 1, 2 } : new[] { 0, 1, 2 });
            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            using var probes = Batch(domain);
            var random = new Random(29);
            for (int round = 0; round < 200; round++)
            {
                var (keys, separators, lengths) = BuildPage(random, domain, comparer, poison);
                using (keys)
                {
                    int n = separators.Count;
                    if (n == 0)
                    {
                        continue;
                    }
                    for (int i = 0; i < domain.Count; i++)
                    {
                        var probe = new ColumnRowReference { referenceBatch = probes, RowIndex = i };
                        int below = 0;
                        for (int s = 0; s < n; s++)
                        {
                            if (Below(separators[s], lengths[s], domain[i]))
                            {
                                below++;
                            }
                        }
                        string what = $"page {round}, key {string.Join(",", domain[i])}";
                        Assert.True(below == Child(comparer.FindBoundries(probe, keys, 0, n - 1).lowerBounds), $"{what}: whole page");
                        for (int c = 0; c < n; c++)
                        {
                            int one = comparer.FindBoundries(probe, keys, c, c).lowerBounds;
                            bool right = one < 0 && ~one > c;
                            Assert.True(right == Below(separators[c], lengths[c], domain[i]), $"{what}: separator {c} alone");
                            // A tail from an index at or before the key's child
                            if (c <= below)
                            {
                                Assert.True(below == Child(comparer.FindBoundries(probe, keys, c, n - 1).lowerBounds), $"{what}: tail from {c}");
                            }
                        }
                    }
                }
            }
        }
    }
}
