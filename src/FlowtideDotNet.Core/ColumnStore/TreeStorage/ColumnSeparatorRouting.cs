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

using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Core.ColumnStore.TreeStorage
{
    /// <summary>
    /// Routing over a page whose separators may be prefixes.
    /// A prefix sorts after every key that starts with it.
    /// </summary>
    internal static class ColumnSeparatorRouting
    {
        /// <summary>
        /// The page's lengths when a separator is shortened, else null.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static ColumnSeparatorLengths? Shortened(ColumnKeyStorageContainer keys)
        {
            // A sealed type: one compare for a plain page
            if (keys is ColumnSeparatorKeyContainer separators)
            {
                var lengths = separators.SeparatorLengths;
                return lengths != null && lengths.ShortenedCount > 0 ? lengths : null;
            }
            return null;
        }

        /// <summary>
        /// True when a separator holds no more positions than searched.
        /// A key tied with it has no row after it.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static bool EndsWithin(ColumnKeyStorageContainer keys, int index, int positions)
        {
            if (keys is ColumnSeparatorKeyContainer separators)
            {
                var lengths = separators.SeparatorLengths;
                return lengths != null && lengths.GetLength(index) <= positions;
            }
            return false;
        }

        /// <summary>
        /// Before a position is compared: drops the separator that ends there.
        /// It is last in a range tied on earlier positions.
        /// False: no separator is left, and the result is set.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static bool Step(ColumnSeparatorLengths lengths, int position, int start, ref int end, out int result)
        {
            result = 0;
            if (position > 0 && lengths.EndsAt(position) && lengths.GetRaw(end) == position)
            {
                int ended = end;
                end--;
                if (end < start)
                {
                    // The key sorts before the separator that ended
                    result = ~ended;
                    return false;
                }
            }
            return true;
        }
    }
}
