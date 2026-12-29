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
    // A tied range of hundreds of separators, the pivot search's size
    public class ColumnSeparatorRoutingWideRangeTests
    {
        private const int Columns = 3;
        // The tree compares column 1, then 0, then 2
        private static readonly int[] Order = { 1, 0, 2 };

        private static EventBatchData Batch(IReadOnlyList<long[]> keys)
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
                    columns[Order[p]].Add(new Int64Value(key[p]));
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

        private static int Child(int found) => found < 0 ? ~found : found;

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void AWideTiedRangeIsRoutedAsTheRuleSays(bool poison)
        {
            // Cuts of one and two positions, then a full key
            var separators = new List<long[]> { new long[] { 3, 0, 0 } };
            var lengths = new List<int> { 1 };
            for (int k = 0; k < 200; k++)
            {
                separators.Add(new long[] { 5, 2 * k + 1, 0 });
                lengths.Add(2);
            }
            separators.Add(new long[] { 5, 999, 0 });
            lengths.Add(1);
            separators.Add(new long[] { 7, 1, 1 });
            lengths.Add(3);

            var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns);
            var serializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
            serializer.UseSeparators(SeparatorMode.Truncated, comparer);
            using var keys = (ColumnSeparatorKeyContainer)serializer.CreateEmptyInternal();
            using (var rows = Batch(separators))
            {
                for (int i = 0; i < separators.Count; i++)
                {
                    keys.InsertShortened(i, new ColumnRowReference { referenceBatch = rows, RowIndex = i }, lengths[i]);
                }
            }
            if (poison)
            {
                var random = new Random(71);
                for (int i = 0; i < separators.Count; i++)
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

            // Probes on both sides of every separator, none null
            var probes = new List<long[]>();
            foreach (var a in new long[] { 2, 3, 4, 5, 6, 7, 8 })
            {
                for (long b = 0; b <= 402; b++)
                {
                    probes.Add(new long[] { a, b, 0 });
                    probes.Add(new long[] { a, b, 2 });
                }
            }
            probes = probes.OrderBy(x => x, Comparer<long[]>.Create((x, y) => Compare(x, y, Columns))).ToList();
            using var probeRows = Batch(probes);
            var probeKeys = Enumerable.Range(0, probes.Count).Select(i => new ColumnRowReference { referenceBatch = probeRows, RowIndex = i }).ToArray();
            var lookup = Enumerable.Range(0, probes.Count).ToArray();
            var lower = new int[probes.Count];
            var upper = new int[probes.Count];
            var buffer = new int[probes.Count * 4 + 64];

            ((IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>)comparer).FindBoundriesBulk(probeKeys, lookup, keys, lower, upper, buffer);
            var prefix = new MergeJoinSearchComparer(new List<int> { 1, 0 }, new List<int> { 1, 0 });
            var prefixLower = new int[probes.Count];
            var prefixUpper = new int[probes.Count];
            ((IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>)prefix).FindBoundriesBulk(probeKeys, lookup, keys, prefixLower, prefixUpper, buffer);
            for (int i = 0; i < probes.Count; i++)
            {
                int expected = 0;
                int expectedPrefix = 0;
                for (int s = 0; s < separators.Count; s++)
                {
                    if (Compare(separators[s], probes[i], lengths[s]) < 0)
                    {
                        expected++;
                    }
                    if (Compare(separators[s], probes[i], Math.Min(lengths[s], 2)) < 0)
                    {
                        expectedPrefix++;
                    }
                }
                string at = string.Join(",", probes[i]);
                Assert.True(expected == Child(lower[i]), $"bulk {at}: {Child(lower[i])} for {expected}");
                Assert.True(expected == Child(comparer.FindIndex(probeKeys[i], keys)), $"scalar {at}");
                Assert.True(expectedPrefix == Child(prefixLower[i]), $"prefix bulk {at}: {Child(prefixLower[i])} for {expectedPrefix}");
                Assert.True(expectedPrefix == Child(prefix.FindIndex(probeKeys[i], keys)), $"prefix scalar {at}");
            }
        }
    }
}
