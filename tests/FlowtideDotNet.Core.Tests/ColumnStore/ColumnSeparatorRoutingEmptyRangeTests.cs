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
using FlowtideDotNet.Core.ColumnStore.BoundarySearching;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Over no separators every key goes to the start
    public class ColumnSeparatorRoutingEmptyRangeTests
    {
        private static readonly int[] Order = { 1, 0, 2 };

        private static IColumn[] Columns(params long[] values)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
                foreach (var v in values)
                {
                    columns[c].Add(new Int64Value(v));
                }
            }
            return columns;
        }

        [Fact]
        public void EmptyLengthsPlaceEveryKeyAtTheStart()
        {
            var page = Columns();
            var probes = Columns(1, 2);
            using var lengths = new ColumnSeparatorLengths(3, GlobalMemoryManager.Instance);
            var search = new ColumnBoundarySearch(Order, Order);
            // Longer than the keys, as a rented buffer may be
            int[] lower = new int[4];
            int[] upper = new int[4];
            search.SearchBoundries(page, probes, [0, 1], lower, upper, 0, -1, false, new int[4], lengths);
            Assert.Equal(~0, lower[0]);
            Assert.Equal(~0, upper[0]);
            Assert.Equal(~0, lower[1]);
            Assert.Equal(~0, upper[1]);
        }
    }
}
