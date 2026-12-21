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
    public class SeparatorCutTests
    {
        private sealed class PositionComparer : IBPlusTreeCutComparer<int[]>
        {
            public bool TryGetSizeSlack(in int[] oldRow, in int[] newRow, out int slack)
            {
                slack = 0;
                return true;
            }

            public int DecidingPositions(in int[] left, in int[] right)
            {
                for (int p = 0; p < left.Length; p++)
                {
                    if (left[p] != right[p])
                    {
                        return p + 1;
                    }
                }
                return left.Length + 1;
            }
        }

        private readonly struct SizedRows(List<int[]> rows, int[] before) : ICutRows<int[]>
        {
            public int[] Row(int index) => rows[index];

            public int BytesBetween(int from, int to) => before[to] - before[from];
        }

        private static (List<int[]> rows, int[] before) Build(Random random, int count, int domain)
        {
            var rows = new List<int[]>();
            for (int i = 0; i < count; i++)
            {
                rows.Add(new[] { random.Next(domain), random.Next(domain), random.Next(domain * 4) });
            }
            rows.Sort((x, y) => x[0] != y[0] ? x[0].CompareTo(y[0]) : x[1] != y[1] ? x[1].CompareTo(y[1]) : x[2].CompareTo(y[2]));
            var before = new int[count + 1];
            for (int i = 0; i < count; i++)
            {
                before[i + 1] = before[i] + random.Next(1, 40);
            }
            return (rows, before);
        }

        [Fact]
        public void TheChosenCutIsTheBestOfTheRange()
        {
            var comparer = new PositionComparer();
            var random = new Random(5);
            int moved = 0;
            for (int round = 0; round < 5000; round++)
            {
                var (rows, before) = Build(random, random.Next(4, 60), random.Next(1, 7));
                var view = new SizedRows(rows, before);
                int low = random.Next(1, rows.Count);
                int high = random.Next(low, rows.Count);
                int target = random.Next(low, high + 1);

                int best = target;
                for (int cut = low; cut <= high; cut++)
                {
                    int positions = comparer.DecidingPositions(rows[cut - 1], rows[cut]);
                    int bestPositions = comparer.DecidingPositions(rows[best - 1], rows[best]);
                    int distance = Math.Abs(before[cut] - before[target]);
                    int bestDistance = Math.Abs(before[best] - before[target]);
                    if (positions < bestPositions || (positions == bestPositions && (distance < bestDistance || (distance == bestDistance && cut < best))))
                    {
                        best = cut;
                    }
                }

                int chosen = SeparatorCut.Choose(comparer, in view, low, high, target);
                Assert.True(best == chosen, $"round {round}: cut {chosen} of [{low}, {high}] around {target}, expected {best}");
                moved += chosen == target ? 0 : 1;
            }
            Assert.True(moved > 1000, $"{moved} cuts moved");
        }

        [Fact]
        public void AnAdjustedCutStaysInItsBounds()
        {
            var comparer = new PositionComparer();
            var random = new Random(9);
            int moved = 0;
            for (int round = 0; round < 5000; round++)
            {
                var (rows, before) = Build(random, random.Next(20, 200), random.Next(1, 7));
                var view = new SizedRows(rows, before);
                int total = before[rows.Count];
                int cut = random.Next(8, rows.Count - 7);
                // Bounds the first cut itself keeps
                int least = random.Next(0, before[cut] + 1);
                int most = random.Next(before[cut], total + 1);
                int adjusted = SeparatorCut.Adjust(comparer, in view, cut, 8, rows.Count - 8, least, most, total / 2);

                Assert.InRange(adjusted, 8, rows.Count - 8);
                Assert.InRange(before[adjusted], least, most);
                Assert.True(Math.Abs(before[adjusted] - before[cut]) <= total / 20, $"round {round}: moved {before[adjusted] - before[cut]} of {total} bytes");
                Assert.True(comparer.DecidingPositions(rows[adjusted - 1], rows[adjusted]) <= comparer.DecidingPositions(rows[cut - 1], rows[cut]));
                moved += adjusted == cut ? 0 : 1;
            }
            Assert.True(moved > 500, $"{moved} cuts moved");
        }

        [Fact]
        public void ACutOutsideItsBoundsIsLeftAlone()
        {
            var (rows, before) = Build(new Random(1), 20, 2);
            var view = new SizedRows(rows, before);
            Assert.Equal(3, SeparatorCut.Adjust(new PositionComparer(), in view, 3, 8, 12, 0, int.MaxValue, 100));
            Assert.Equal(15, SeparatorCut.Adjust(new PositionComparer(), in view, 15, 8, 12, 0, int.MaxValue, 100));
        }

        [Fact]
        public void AdjustRespectsMostBytesWhenInitialCutExceedsIt()
        {
            // 285 uniform 10-byte rows where rows around cut=190 share prefix (1, 0, *)
            var rows = new List<int[]>(285);
            var before = new int[286];
            for (int i = 0; i < 285; i++)
            {
                rows.Add(new[] { i < 86 ? 0 : 1, 0, i });
                before[i + 1] = before[i] + 10;
            }
            var view = new SizedRows(rows, before);

            // Split 0 moved early to 860 bytes; split 1 has cut=190 (1900 B) > mostBytes=1860
            int adjusted = SeparatorCut.Adjust(new PositionComparer(), in view, cut: 190, low: 94, high: 277, leastBytes: 1850, mostBytes: 1860, share: 950);
            Assert.InRange(before[adjusted], 1850, 1860);
        }

        // Some rows larger than a page, and cuts that start out of bounds
        [Fact]
        public void ACutOutOfItsByteBoundsIsBroughtInWhenItCanBe()
        {
            var comparer = new PositionComparer();
            var random = new Random(23);
            int brought = 0;
            int left = 0;
            for (int round = 0; round < 5000; round++)
            {
                var (rows, before) = Build(random, random.Next(20, 100), random.Next(1, 7));
                int giant = random.Next(rows.Count);
                for (int i = giant + 1; i < before.Length; i++)
                {
                    before[i] += 900;
                }
                var view = new SizedRows(rows, before);
                int cut = random.Next(8, rows.Count - 7);
                int least = random.Next(0, before[rows.Count]);
                int most = least + random.Next(0, 400);
                int adjusted = SeparatorCut.Adjust(comparer, in view, cut, 8, rows.Count - 8, least, most, 1000);
                bool possible = Enumerable.Range(8, rows.Count - 15).Any(x => before[x] >= least && before[x] <= most);
                if (possible)
                {
                    Assert.InRange(adjusted, 8, rows.Count - 8);
                    Assert.InRange(before[adjusted], least, most);
                    brought += before[cut] < least || before[cut] > most ? 1 : 0;
                }
                else
                {
                    Assert.Equal(cut, adjusted);
                    left++;
                }
            }
            Assert.True(brought > 500 && left > 100, $"{brought} brought in, {left} left");
        }

        // A range's size, as a column with a validity bitmap gives it
        private readonly struct BitmapSizedRows(List<int[]> rows) : ICutRows<int[]>
        {
            public int[] Row(int index) => rows[index];

            public int BytesBetween(int from, int to) => to > from ? to - from + ((to - 1 - from + 31) / 32) * 4 : 0;
        }

        // Range sizes do not add up; bounds hold from row zero
        [Fact]
        public void AChosenCutKeepsItsByteBoundsWhenRangeSizesDoNotAddUp()
        {
            var rows = Enumerable.Range(0, 200).Select(i => new[] { i < 65 ? 0 : 1, 0, i }).ToList();
            var view = new BitmapSizedRows(rows);
            int least = view.BytesBetween(0, 66) - 4;
            int adjusted = SeparatorCut.Adjust(new PositionComparer(), in view, 66, 8, 190, least, 10000, 100);
            Assert.InRange(view.BytesBetween(0, adjusted), least, 10000);
        }

        // A comparer that breaks the rule cannot push a cut out of range
        private sealed class InconsistentComparer : IBPlusTreeCutComparer<int[]>
        {
            public bool TryGetSizeSlack(in int[] oldRow, in int[] newRow, out int slack)
            {
                slack = 0;
                return true;
            }

            private bool _asked;

            public int DecidingPositions(in int[] left, in int[] right)
            {
                int answer = _asked ? 2 : 1;
                _asked = true;
                return answer;
            }
        }

        [Fact]
        public void AnInconsistentComparerKeepsTheCutInRange()
        {
            var (rows, before) = Build(new Random(1), 20, 2);
            var view = new SizedRows(rows, before);
            Assert.Equal(10, SeparatorCut.Choose(new InconsistentComparer(), in view, 8, 12, 10));
        }
    }
}
