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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // Batches whose estimate is short leave the tree sound
    public class ShortEstimateBatchWriteTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose()
        {
            _fixture.Dispose();
        }

        // Counts a share of each row; a negative value deletes
        private readonly struct ShortEstimate : IRowMutator<long, long>
        {
            private readonly int _rowsPerEstimatedRow;

            public ShortEstimate(int rowsPerEstimatedRow)
            {
                _rowsPerEstimatedRow = rowsPerEstimatedRow;
            }

            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = Math.Max(1, 16 * (i + 1) / _rowsPerEstimatedRow);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                if (incomingData < 0)
                {
                    return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        [Theory]
        [InlineData(1, 512, 1)]
        [InlineData(2, 512, 4)]
        [InlineData(3, 1024, 6)]
        [InlineData(4, 1024, 12)]
        [InlineData(5, 2048, 8)]
        [InlineData(6, 4096, 20)]
        public async Task RandomBatchesWithShortEstimatesStaySound(int seed, int pageSize, int divisor)
        {
            var tree = await _fixture.PrimitiveTree($"short_estimate_{seed}", pageSize);
            await Run(tree, seed, pageSize, divisor, 400);
        }

        private static async Task Run(IBPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> tree, int seed, int pageSize, int divisor, int rounds)
        {
            var concrete = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)tree;
            var inserter = tree.CreateBulkInserter();
            var random = new Random(seed);
            var model = new SortedDictionary<long, long>();
            long nextAppend = 1_000_000;
            int batches = 0;
            int depth = 0;

            async Task Check()
            {
                var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                report.AssertSound();
                Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
                depth = Math.Max(depth, report.Depth);
            }

            for (int round = 0; round < rounds; round++)
            {
                var numbers = new List<long>();
                int kind = random.Next(100);
                if (kind < 50)
                {
                    // In order after the last row
                    int count = random.Next(1, 600);
                    for (int i = 0; i < count; i++)
                    {
                        nextAppend += random.Next(1, 4);
                        numbers.Add(nextAppend);
                    }
                }
                else
                {
                    // Anywhere: inserts, updates and deletes
                    int count = random.Next(1, 300);
                    var seen = new HashSet<long>();
                    var present = model.Keys.ToList();
                    for (int i = 0; i < count; i++)
                    {
                        long number = random.Next(2) == 0 && present.Count > 0
                            ? present[random.Next(present.Count)]
                            : random.Next(0, (int)nextAppend + 2000);
                        if (seen.Add(number))
                        {
                            numbers.Add(number);
                        }
                    }
                    nextAppend = Math.Max(nextAppend, numbers.Max());
                }
                var values = new long[numbers.Count];
                for (int i = 0; i < numbers.Count; i++)
                {
                    bool delete = kind >= 50 && random.Next(100) < 45;
                    values[i] = delete ? -1 : round * 10_000_000L + numbers[i];
                    if (delete)
                    {
                        model.Remove(numbers[i]);
                    }
                    else
                    {
                        model[numbers[i]] = values[i];
                    }
                }
                await inserter.ApplyBatch(numbers.ToArray(), values, numbers.Count, new ShortEstimate(divisor), Math.Max(1, numbers.Count * 16 / divisor));
                batches++;
                if (random.Next(4) == 0)
                {
                    // A single write between batches
                    long single = random.Next(0, (int)nextAppend);
                    await tree.Upsert(single, round);
                    model[single] = round;
                }
                if (round % 5 == 0 || round > rounds - 10)
                {
                    await Check();
                }
            }
            await Check();
            Assert.True(depth >= 2, depth.ToString());
        }
    }
}
