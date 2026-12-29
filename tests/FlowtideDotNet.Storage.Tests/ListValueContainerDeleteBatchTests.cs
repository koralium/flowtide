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

namespace FlowtideDotNet.Storage.Tests
{
    public class ListValueContainerDeleteBatchTests
    {
        private static List<int> After(int count, params int[] positions)
        {
            var container = new ListValueContainer<int>();
            for (int i = 0; i < count; i++)
            {
                container.Insert(i, i * 10);
            }
            container.DeleteBatch(positions);
            var left = new List<int>();
            for (int i = 0; i < container.Count; i++)
            {
                left.Add(container.Get(i));
            }
            return left;
        }

        [Fact]
        public void NoPositionRemovesNothing()
        {
            Assert.Equal([0, 10, 20], After(3));
        }

        [Fact]
        public void TheFirstTheLastAndOneBetweenAreRemoved()
        {
            Assert.Equal([10, 20, 40, 50], After(7, 0, 3, 6));
        }

        [Fact]
        public void NeighbouringPositionsAreRemoved()
        {
            Assert.Equal([0, 40], After(5, 1, 2, 3));
        }

        [Fact]
        public void EveryPositionLeavesNothing()
        {
            Assert.Empty(After(4, 0, 1, 2, 3));
        }

        [Fact]
        public void RandomPositionsLeaveTheOthersInOrder()
        {
            var random = new Random(4);
            for (int round = 0; round < 200; round++)
            {
                int count = 1 + random.Next(60);
                var positions = Enumerable.Range(0, count).Where(_ => random.Next(3) == 0).ToArray();
                var expected = Enumerable.Range(0, count).Where(x => !positions.Contains(x)).Select(x => x * 10).ToList();
                Assert.Equal(expected, After(count, positions));
            }
        }
    }
}
