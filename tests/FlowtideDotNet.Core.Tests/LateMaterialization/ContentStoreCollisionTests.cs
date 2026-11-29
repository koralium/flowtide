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
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Tree;
using System.Reflection;
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class ContentStoreCollisionTests
    {
        private static Task<ulong[]> Apply(RowContentStore store, params (string Text, int Weight)[] rows)
        {
            return ApplyKey(store, 1, rows);
        }

        private static async Task<ulong[]> ApplyKey(RowContentStore store, long key, params (string Text, int Weight)[] rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                batch.Columns[0].Add(new Int64Value(key));
                batch.Columns[1].Add(new StringValue(row.Text));
                weights.Add(row.Weight);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            return Enumerable.Range(0, rows.Length).Select(i => (ulong)references.GetValueAt(i, default).AsLong).ToArray();
        }

        [Fact]
        public async Task ReplacingACollidingRowInOneBatchKeepsTheOtherReachable()
        {
            using var stream = await Open();
            var layout = new RowStoreHostLayout(2, [0], [0], [1])
            {
                DeferredPositions = [1],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = _ => 7;

            var original = await Apply(store, ("a", 1), ("b", 1));
            var replacement = await Apply(store, ("b", -1), ("c", 1));
            Assert.Equal(original[1], replacement[0]);
            var removed = await Apply(store, ("a", -1));
            Assert.Equal(original[0], removed[0]);
            var found = await Apply(store, ("c", 1));

            Assert.Equal(replacement[1], found[0]);
        }

        [Fact]
        public async Task NetZeroCollidingBatchesDoNotAccumulateIndexEntries()
        {
            using var stream = await Open();
            var layout = new RowStoreHostLayout(2, [0], [0], [1])
            {
                DeferredPositions = [1],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = _ => 7;
            var field = typeof(RowContentStore).GetField("_tree", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(store)!;
            var counts = new List<int>();

            for (int cycle = 0; cycle < 5; cycle++)
            {
                await ApplyKey(store, cycle, ("a", 1), ("a", -1), ("b", 1), ("b", -1));
                await store.BeginCheckpointAsync();
                await store.CheckpointAsync();
                await stream.Manager.CheckpointAsync();
                int count = 0;
                using var iterator = tree.CreateIterator();
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    foreach (var entry in page)
                    {
                        count++;
                    }
                }
                counts.Add(count);
            }

            Assert.True(counts[^1] <= counts[0], $"Zero live identities retained {counts[0]} index entries after one batch and {counts[^1]} after five.");
        }
    }
}
