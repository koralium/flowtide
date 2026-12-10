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
    // An inequality: a probe matches every row from it on
    internal sealed class LongAtLeastComparer : IBplusTreeComparer<long, ListKeyContainer<long>>
    {
        public bool SeekNextPageForValue => true;

        public int CompareTo(in long x, in long y) => x.CompareTo(y);

        public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => keyContainer.Get(index) >= key ? 0 : 1;

        public int FindIndex(in long key, in ListKeyContainer<long> keyContainer)
        {
            return FindBoundries(key, keyContainer, 0, keyContainer.Count - 1).lowerBounds;
        }

        public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex)
        {
            int lower = startIndex;
            while (lower <= endIndex && keyContainer.Get(lower) < key)
            {
                lower++;
            }
            return lower > endIndex ? new FindBoundriesResult(~lower, ~lower) : new FindBoundriesResult(lower, endIndex);
        }
    }

    // Matches every row, and is routed to the leftmost leaf
    internal sealed class LongEveryRowComparer : IBplusTreeComparer<long, ListKeyContainer<long>>, IRouteToLeftmost
    {
        public bool RouteToLeftmost => true;

        public bool SeekNextPageForValue => true;

        public int CompareTo(in long x, in long y) => 0;

        public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => 0;

        public int FindIndex(in long key, in ListKeyContainer<long> keyContainer) => keyContainer.Count > 0 ? 0 : ~0;

        public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex)
        {
            return endIndex < startIndex ? new FindBoundriesResult(~startIndex, ~startIndex) : new FindBoundriesResult(startIndex, endIndex);
        }

        // Pages searched for a batch: routing would add internal pages
        public int BatchSearches { get; private set; }

        public void FindBoundriesBulk(ReadOnlySpan<long> keys, ReadOnlySpan<int> sortedLookup, in ListKeyContainer<long> keyContainer, Span<int> lowerBounds, Span<int> upperBounds, Span<int> lookupBuffer)
        {
            BatchSearches++;
            for (int i = 0; i < sortedLookup.Length; i++)
            {
                var bounds = FindBoundries(keys[sortedLookup[i]], keyContainer, 0, keyContainer.Count - 1);
                lowerBounds[i] = bounds.lowerBounds;
                upperBounds[i] = bounds.upperBounds;
            }
        }
    }
}
