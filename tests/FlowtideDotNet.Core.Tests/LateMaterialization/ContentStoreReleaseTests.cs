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

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    // A release by reference takes back only what is stored
    public class ContentStoreReleaseTests
    {
        private static RowStoreHostLayout Layout()
        {
            return new RowStoreHostLayout(3, [], [0, 1], [2])
            {
                DeferredPositions = [2],
                StoredColumnOfPosition = [0]
            };
        }

        private static async Task<ulong> AcquireText(RowContentStore store, string text)
        {
            using var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
            batch.Columns[0].Add(new Int64Value(1));
            batch.Columns[1].Add(new StringValue("note"));
            batch.Columns[2].Add(new StringValue(text));
            using var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            weights.Add(1);
            using var references = Column.Create(GlobalMemoryManager.Instance);
            await store.AcquireAsync(batch, weights, references);
            return (ulong)references.GetValueAt(0, default).AsLong;
        }

        private static async Task<List<long>> Weights(RowContentStore store)
        {
            var field = typeof(RowContentStore).GetField("_tree", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(store)!;
            var weights = new List<long>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var entry in page)
                {
                    weights.Add(entry.Value.referenceBatch.Columns[1].GetValueAt(entry.Value.RowIndex, default).AsLong);
                }
            }
            return weights;
        }

        [Fact]
        public async Task ANullReferenceNoRowHoldsIsNotTakenBack()
        {
            using var stream = await RowHeapTests.Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            await AcquireText(store, "a");

            // No row of nulls was ever acquired
            using var nothing = Column.Create(GlobalMemoryManager.Instance);
            nothing.Add(NullValue.Instance);
            var released = await Record.ExceptionAsync(() => store.ReleaseAsync(nothing, 1).AsTask());

            var weights = await Weights(store);
            Assert.True(released != null || weights.All(x => x > 0), $"A release of nothing stored left weights [{string.Join(", ", weights)}]");
        }

        [Fact]
        public async Task AContentIsNotTakenBackMoreTimesThanHeld()
        {
            using var stream = await RowHeapTests.Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            ulong reference = await AcquireText(store, "a");
            await AcquireText(store, "b");

            // Held once, given back twice
            using var twice = Column.Create(GlobalMemoryManager.Instance);
            twice.Add(new RowRefValue(reference));
            twice.Add(new RowRefValue(reference));
            var released = await Record.ExceptionAsync(() => store.ReleaseAsync(twice, 2).AsTask());

            var weights = await Weights(store);
            Assert.True(released != null || weights.All(x => x > 0), $"An over-release left weights [{string.Join(", ", weights)}]");
        }

        private static async Task Release(RowContentStore store, ulong reference)
        {
            using var once = Column.Create(GlobalMemoryManager.Instance);
            once.Add(new RowRefValue(reference));
            await store.ReleaseAsync(once, 1);
        }

        [Fact]
        public async Task AGoneCopyIsNotTakenBackFromANewerEqualOne()
        {
            using var stream = await RowHeapTests.Open();
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", Layout(), new RowHeapOptions(), GlobalMemoryManager.Instance);
            ulong first = await AcquireText(store, "a");
            await AcquireText(store, "a");
            await Release(store, first);
            await Release(store, first);

            // The first copy is gone, an equal one is stored anew
            ulong second = await AcquireText(store, "a");
            Assert.NotEqual(first, second);
            var released = await Record.ExceptionAsync(() => Release(store, first));

            var weights = await Weights(store);
            Assert.True(released != null || weights.SequenceEqual([1L]), $"A gone copy given back left weights [{string.Join(", ", weights)}]");
        }
    }
}
