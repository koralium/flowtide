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
    // Seeded runs: grow, empty, regrow, lose a range
    public class BPlusTreeRandomizedInvariantTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();
        private readonly Xunit.Abstractions.ITestOutputHelper _output;

        public BPlusTreeRandomizedInvariantTests(Xunit.Abstractions.ITestOutputHelper output)
        {
            _output = output;
        }

        public void Dispose()
        {
            _fixture.Dispose();
        }

        // What a run reached, asserted so no seed loses it
        private sealed class Reach
        {
            public int DeepestBeforeEmpty;
            public int DepthWhenEmpty = -1;
            public int DeepestAfterEmpty;
            public int LargestInternalPageKeys;
            public readonly HashSet<string> SizeViolations = new HashSet<string>();

            public void See<K, V>(TreeCheckReport<K, V> report, bool afterEmpty)
            {
                if (afterEmpty)
                {
                    DeepestAfterEmpty = Math.Max(DeepestAfterEmpty, report.Depth);
                }
                else
                {
                    DeepestBeforeEmpty = Math.Max(DeepestBeforeEmpty, report.Depth);
                }
                LargestInternalPageKeys = Math.Max(LargestInternalPageKeys, report.LargestInternalPageKeys);
                foreach (var violation in report.SizeViolations)
                {
                    SizeViolations.Add(violation);
                }
            }
        }

        // One run: churn, empty, churn, cut a range out, churn
        private static async Task Run<K, TKeyContainer>(
            IBPlusTree<K, string, TKeyContainer, ListValueContainer<string>> tree,
            int seed, int keySpace, Func<long, Random, K> keyOf, Func<K, long> numberOf, Reach reach)
            where TKeyContainer : IKeyContainer<K>
        {
            var model = new SortedDictionary<long, string>();
            var random = new Random(seed);
            int op = 0;
            async Task Check(bool afterEmpty)
            {
                var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                report.AssertSound();
                Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (numberOf(x.Key), x.Value)));
                reach.See(report, afterEmpty);
            }
            async Task Churn(int operations, bool afterEmpty)
            {
                for (int i = 0; i < operations; i++, op++)
                {
                    long number = random.Next(keySpace);
                    if (random.Next(100) < 30)
                    {
                        await tree.Delete(keyOf(number, random));
                        model.Remove(number);
                    }
                    else
                    {
                        string value = $"{number}:{op}";
                        await tree.Upsert(keyOf(number, random), value);
                        model[number] = value;
                    }
                    if (op % 499 == 0)
                    {
                        await Check(afterEmpty);
                    }
                }
                await Check(afterEmpty);
            }

            await Churn(7000, false);
            // Every row goes: the tree collapses to one leaf
            foreach (var number in model.Keys.OrderBy(_ => random.Next()).ToList())
            {
                await tree.Delete(keyOf(number, random));
                model.Remove(number);
                if (model.Count % 97 == 0)
                {
                    await Check(false);
                }
            }
            var empty = await BPlusTreeInvariantChecker.CheckAsync(tree);
            empty.AssertSound();
            Assert.Empty(empty.Rows);
            Assert.Equal(1, empty.LeafPages);
            reach.DepthWhenEmpty = empty.Depth;

            await Churn(7000, true);
            // A run of neighbours goes: whole leaves and their parents empty
            foreach (var number in model.Keys.Where(x => x > keySpace / 5 && x < keySpace * 4 / 5).ToList())
            {
                await tree.Delete(keyOf(number, random));
                model.Remove(number);
            }
            await Check(true);
            await Churn(6000, true);
        }

        [Theory]
        [InlineData(1, 8, 2000, 3)]
        [InlineData(2, 16, 4000, 2)]
        [InlineData(3, 64, 20000, 2)]
        public async Task ATreeSizedByKeyCountStaysSoundThroughRandomWrites(int seed, int bucketSize, int keySpace, int depth)
        {
            var tree = await _fixture.CountTree($"check_random_count_{seed}", bucketSize);
            var reach = new Reach();

            await Run(tree, seed, keySpace, (number, _) => number, x => x, reach);

            Assert.True(reach.DeepestBeforeEmpty >= depth, reach.DeepestBeforeEmpty.ToString());
            Assert.Equal(0, reach.DepthWhenEmpty);
            Assert.True(reach.DeepestAfterEmpty >= depth, reach.DeepestAfterEmpty.ToString());
            Assert.Empty(reach.SizeViolations);
        }

        [Theory]
        [InlineData(1, 512)]
        [InlineData(2, 768)]
        [InlineData(3, 1024)]
        public async Task ATreeSizedByBytesStaysSoundThroughRandomWrites(int seed, int pageSizeBytes)
        {
            var tree = await _fixture.ByteTree($"check_random_bytes_{seed}", pageSizeBytes);
            var sizes = new Dictionary<long, long>();
            // A key keeps the size it was first given
            KeyValuePair<long, long> KeyOf(long number, Random random)
            {
                if (!sizes.TryGetValue(number, out long bytes))
                {
                    int kind = random.Next(100);
                    // Mostly small, some near a page, a few larger
                    bytes = kind < 85 ? random.Next(8, 16) : kind < 97 ? random.Next(pageSizeBytes / 2, pageSizeBytes + 1) : pageSizeBytes + random.Next(1, 200);
                    sizes[number] = bytes;
                }
                return new KeyValuePair<long, long>(number, bytes);
            }
            var reach = new Reach();

            await Run(tree, seed, 3000, KeyOf, x => x.Key, reach);

            Assert.True(reach.DeepestBeforeEmpty >= 2, reach.DeepestBeforeEmpty.ToString());
            Assert.Equal(0, reach.DepthWhenEmpty);
            Assert.True(reach.DeepestAfterEmpty >= 2, reach.DeepestAfterEmpty.ToString());
            // Pages over 16 separators exist: the size rule applies
            Assert.True(reach.LargestInternalPageKeys > 16, reach.LargestInternalPageKeys.ToString());
            // Known until the sizing repairs, then this must be empty
            Assert.NotEmpty(reach.SizeViolations);
            _output.WriteLine($"{reach.SizeViolations.Count} internal pages over their size: {string.Join("; ", reach.SizeViolations.Take(5))}");
        }

        // A negative value deletes the row, any other is written
        private struct WriteOrDelete : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 16 * (i + 1);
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
        [InlineData(1, 128)]
        [InlineData(2, 256)]
        [InlineData(3, 512)]
        public async Task ATreeStaysSoundThroughRandomBatchWrites(int seed, int pageSizeBytes)
        {
            var tree = await _fixture.PrimitiveTree($"check_random_batch_{seed}", pageSizeBytes);
            var inserter = tree.CreateBulkInserter();
            var model = new SortedDictionary<long, long>();
            var random = new Random(seed);
            var reach = new Reach();
            int batches = 0;
            async Task Check(bool afterEmpty)
            {
                var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
                report.AssertSound();
                Assert.Equal(model.Select(x => (x.Key, x.Value)), report.Rows.Select(x => (x.Key, x.Value)));
                reach.See(report, afterEmpty);
            }
            // The same key twice in a batch carries the same write
            async Task Apply(List<long> keys, Func<long, long> valueOf)
            {
                var values = keys.Select(valueOf).ToArray();
                for (int i = 0; i < keys.Count; i++)
                {
                    if (values[i] < 0)
                    {
                        model.Remove(keys[i]);
                    }
                    else
                    {
                        model[keys[i]] = values[i];
                    }
                }
                await inserter.ApplyBatch(keys.ToArray(), values, keys.Count, new WriteOrDelete(), keys.Count * 16);
                batches++;
            }
            async Task Churn(int operations, bool afterEmpty)
            {
                for (int done = 0; done < operations;)
                {
                    int count = random.Next(1, 200);
                    var keys = new List<long>();
                    for (int i = 0; i < count; i++)
                    {
                        // One in ten repeats a key of this batch
                        keys.Add(keys.Count > 0 && random.Next(10) == 0 ? keys[random.Next(keys.Count)] : random.Next(3000));
                    }
                    var writes = keys.Distinct().ToDictionary(x => x, x => random.Next(100) < 30 ? -1L : batches * 1000L + x);
                    await Apply(keys, x => writes[x]);
                    done += count;
                    // A single write between batches, as a stream mixes them
                    long single = random.Next(3000);
                    await tree.Upsert(single, batches);
                    model[single] = batches;
                    if (batches % 7 == 0)
                    {
                        await Check(afterEmpty);
                    }
                }
                await Check(afterEmpty);
            }

            await Churn(7000, false);
            // Runs of neighbours go batch by batch until nothing is left
            while (model.Count > 0)
            {
                await Apply(model.Keys.Take(random.Next(50, 400)).ToList(), _ => -1);
                await Check(false);
            }
            var empty = await BPlusTreeInvariantChecker.CheckAsync(tree);
            Assert.Equal(1, empty.LeafPages);
            reach.DepthWhenEmpty = empty.Depth;
            await Churn(7000, true);
            await Apply(model.Keys.Where(x => x > 600 && x < 2400).ToList(), _ => -1);
            await Check(true);
            await Churn(6000, true);

            Assert.True(reach.DeepestBeforeEmpty >= 2, reach.DeepestBeforeEmpty.ToString());
            Assert.Equal(0, reach.DepthWhenEmpty);
            Assert.True(reach.DeepestAfterEmpty >= 2, reach.DeepestAfterEmpty.ToString());
            _output.WriteLine($"{reach.SizeViolations.Count} internal pages over their size: {string.Join("; ", reach.SizeViolations.Take(5))}");
        }
    }
}
