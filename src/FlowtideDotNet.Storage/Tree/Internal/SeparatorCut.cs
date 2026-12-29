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

namespace FlowtideDotNet.Storage.Tree.Internal
{
    /// <summary>
    /// Rows in key order, as a split sees them.
    /// </summary>
    internal interface ICutRows<K>
    {
        K Row(int index);

        /// <summary>
        /// The bytes of the rows from one index up to another.
        /// </summary>
        int BytesBetween(int from, int to);
    }

    /// <summary>
    /// Picks where to split: near the byte target, where neighbours
    /// differ early. A cut at i leaves the first i rows to the left.
    /// </summary>
    internal static class SeparatorCut
    {
        /// <summary>
        /// The cut in [low, high] with the fewest deciding positions,
        /// among those the nearest to the target, which is in the range.
        /// </summary>
        public static int Choose<K, TRows>(IBPlusTreeCutComparer<K> comparer, in TRows rows, int low, int high, int target)
            where TRows : struct, ICutRows<K>
        {
            if (low >= high)
            {
                return target;
            }
            // Sorted rows: the fewest anywhere is what tells the ends apart
            int fewest = comparer.DecidingPositions(rows.Row(low - 1), rows.Row(high));
            if (comparer.DecidingPositions(rows.Row(target - 1), rows.Row(target)) <= fewest)
            {
                return target;
            }

            // Both edges of the rows alike with the target in those positions
            var anchor = rows.Row(target);
            int from = low - 1;
            int to = target;
            while (from < to)
            {
                int middle = (from + to) / 2;
                if (comparer.DecidingPositions(rows.Row(middle), in anchor) > fewest)
                {
                    to = middle;
                }
                else
                {
                    from = middle + 1;
                }
            }
            int leftEdge = from;

            from = target + 1;
            to = high + 1;
            while (from < to)
            {
                int middle = (from + to) / 2;
                if (comparer.DecidingPositions(in anchor, rows.Row(middle)) > fewest)
                {
                    from = middle + 1;
                }
                else
                {
                    to = middle;
                }
            }
            int rightEdge = from;

            if (leftEdge < low)
            {
                return rightEdge <= high ? rightEdge : target;
            }
            if (rightEdge > high)
            {
                return leftEdge;
            }
            return rows.BytesBetween(leftEdge, target) <= rows.BytesBetween(target, rightEdge) ? leftEdge : rightEdge;
        }

        /// <summary>
        /// The lowest index, not under low, with at most these bytes up to the cut.
        /// Steps out from the cut, so only rows near it are measured.
        /// </summary>
        private static int Left<K, TRows>(in TRows rows, int cut, int low, int bytes)
            where TRows : struct, ICutRows<K>
        {
            int fits = cut;
            int step = 1;
            while (fits > low)
            {
                int next = Math.Max(low, cut - step);
                if (rows.BytesBetween(next, cut) > bytes)
                {
                    int over = next;
                    while (fits - over > 1)
                    {
                        int middle = (over + fits) / 2;
                        if (rows.BytesBetween(middle, cut) > bytes)
                        {
                            over = middle;
                        }
                        else
                        {
                            fits = middle;
                        }
                    }
                    return fits;
                }
                fits = next;
                step *= 2;
            }
            return fits;
        }

        /// <summary>
        /// The same to the right of the cut.
        /// </summary>
        private static int Right<K, TRows>(in TRows rows, int cut, int high, int bytes)
            where TRows : struct, ICutRows<K>
        {
            int fits = cut;
            int step = 1;
            while (fits < high)
            {
                int next = Math.Min(high, cut + step);
                if (rows.BytesBetween(cut, next) > bytes)
                {
                    int over = next;
                    while (over - fits > 1)
                    {
                        int middle = (over + fits) / 2;
                        if (rows.BytesBetween(cut, middle) > bytes)
                        {
                            over = middle;
                        }
                        else
                        {
                            fits = middle;
                        }
                    }
                    return fits;
                }
                fits = next;
                step *= 2;
            }
            return fits;
        }

        // The first index in [low, high] with these bytes before it, or high
        private static int FirstWithBytes<K, TRows>(in TRows rows, int low, int high, int bytes)
            where TRows : struct, ICutRows<K>
        {
            while (low < high)
            {
                int middle = (low + high) / 2;
                if (rows.BytesBetween(0, middle) >= bytes)
                {
                    high = middle;
                }
                else
                {
                    low = middle + 1;
                }
            }
            return low;
        }

        /// <summary>
        /// Moves a cut within a tenth of a page's share of bytes.
        /// The bounds say which cuts are legal; a cut outside them in bytes is first brought in.
        /// </summary>
        public static int Adjust<K, TRows>(IBPlusTreeCutComparer<K> comparer, in TRows rows, int cut, int low, int high, int leastBytes, int mostBytes, int share)
            where TRows : struct, ICutRows<K>
        {
            if (cut < low || cut > high)
            {
                return cut;
            }
            int target = cut;
            int bytes = rows.BytesBetween(0, cut);
            if (bytes > mostBytes)
            {
                target = Math.Max(low, FirstWithBytes<K, TRows>(in rows, low, cut, mostBytes + 1) - 1);
                bytes = rows.BytesBetween(0, target);
            }
            else if (bytes < leastBytes)
            {
                target = FirstWithBytes<K, TRows>(in rows, cut, high, leastBytes);
                bytes = rows.BytesBetween(0, target);
            }
            if (bytes < leastBytes || bytes > mostBytes)
            {
                // No cut here keeps both sides in their pages
                return cut;
            }
            int window = share / 10;
            int first = Left<K, TRows>(in rows, target, low, Math.Min(window, bytes - leastBytes));
            int last = Right<K, TRows>(in rows, target, high, Math.Min(window, mostBytes - bytes));
            int chosen = Choose(comparer, in rows, first, last, target);
            if (chosen != target)
            {
                // Range sizes are rounded one by one and do not add up
                bytes = rows.BytesBetween(0, chosen);
                if (bytes < leastBytes || bytes > mostBytes)
                {
                    return target;
                }
            }
            return chosen;
        }
    }
}
