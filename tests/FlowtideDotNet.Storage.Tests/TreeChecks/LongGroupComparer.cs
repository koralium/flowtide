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

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // Keys of one group are equal; size one is exact
    internal sealed class LongGroupComparer(long size) : IBplusTreeComparer<long, ListKeyContainer<long>>
    {
        private long Group(long key) => key < 0 ? (key - (size - 1)) / size : key / size;

        public bool SeekNextPageForValue => true;

        public int CompareTo(in long x, in long y) => Group(x).CompareTo(Group(y));

        public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => Group(key).CompareTo(Group(keyContainer.Get(index)));

        public int FindIndex(in long key, in ListKeyContainer<long> keyContainer)
        {
            var bounds = FindBoundries(key, keyContainer, 0, keyContainer.Count - 1);
            return bounds.lowerBounds;
        }

        public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex)
        {
            long group = Group(key);
            int lower = startIndex;
            while (lower <= endIndex && Group(keyContainer.Get(lower)) < group)
            {
                lower++;
            }
            if (lower > endIndex || Group(keyContainer.Get(lower)) != group)
            {
                return new FindBoundriesResult(~lower, ~lower);
            }
            int upper = lower;
            while (upper < endIndex && Group(keyContainer.Get(upper + 1)) == group)
            {
                upper++;
            }
            return new FindBoundriesResult(lower, upper);
        }
    }
}
