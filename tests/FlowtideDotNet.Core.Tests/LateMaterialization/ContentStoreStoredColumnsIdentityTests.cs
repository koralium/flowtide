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
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    // The layout an own store gets: no key columns
    public class ContentStoreStoredColumnsIdentityTests
    {
        // A key and a note stay, a text is stored
        private static EventBatchData Rows(params (long key, string note, string text)[] rows)
        {
            var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
            foreach (var (key, note, text) in rows)
            {
                batch.Columns[0].Add(new Int64Value(key));
                batch.Columns[1].Add(new StringValue(note));
                batch.Columns[2].Add(new StringValue(text));
            }
            return batch;
        }

        private static async Task<long[]> Apply(RowContentStore store, EventBatchData batch, params int[] weights)
        {
            using var list = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            foreach (var weight in weights)
            {
                list.Add(weight);
            }
            using var references = Column.Create(GlobalMemoryManager.Instance);
            await store.ApplyAsync(batch, list, references);
            return Enumerable.Range(0, batch.Count).Select(x => references.GetValueAt(x, default).AsLong).ToArray();
        }

        [Fact]
        public async Task RowsWithEqualStoredValuesShareOneReferenceWhateverTheyKeep()
        {
            using var stream = await RowHeapTests.Open();
            var layout = new RowStoreHostLayout(3, [], [0, 1], [2])
            {
                DeferredPositions = [2],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);

            using var first = Rows((1, "a", "same"), (2, "b", "same"), (3, "c", "other"));
            var references = await Apply(store, first, 1, 1, 1);

            // Two keys, one stored text: one copy
            Assert.Equal(references[0], references[1]);
            Assert.NotEqual(references[0], references[2]);

            // A kept column changes: the stored text keeps its reference
            using var changed = Rows((1, "a", "same"), (1, "z", "same"));
            var after = await Apply(store, changed, -1, 1);
            Assert.Equal(references[0], after[1]);

            // A later batch finds the copy the others still hold
            using var again = Rows((9, "q", "same"));
            Assert.Equal(references[0], (await Apply(store, again, 1))[0]);
        }

        [Fact]
        public async Task ARowIsTakenBackByItsReferenceAlone()
        {
            using var stream = await RowHeapTests.Open();
            var layout = new RowStoreHostLayout(3, [], [0, 1], [2])
            {
                DeferredPositions = [2],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);
            using var first = Rows((1, "a", "same"), (2, "b", "same"), (3, "c", "other"));
            var references = await Apply(store, first, 1, 1, 1);

            // One of two rows with the text goes: the copy stays
            using var two = Column.Create(GlobalMemoryManager.Instance);
            two.Add(new RowRefValue((ulong)references[0]));
            two.Add(new RowRefValue((ulong)references[2]));
            await store.ReleaseAsync(two, 2);
            using var again = Rows((4, "d", "same"), (5, "e", "other"));
            var after = await Apply(store, again, 1, 1);
            Assert.Equal(references[0], after[0]);
            // The only row with the other text went: a new copy
            Assert.NotEqual(references[2], after[1]);

            // A null reference stands for a row of nulls that was stored
            using var empty = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
            empty.Columns[0].Add(new Int64Value(6));
            empty.Columns[1].Add(new StringValue("f"));
            empty.Columns[2].Add(NullValue.Instance);
            using var one = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            one.Add(1);
            using var given = Column.Create(GlobalMemoryManager.Instance);
            await store.ApplyAsync(empty, one, given);
            Assert.Equal(ArrowTypeId.Null, given.GetTypeAt(0, default));
            using var nothing = Column.Create(GlobalMemoryManager.Instance);
            nothing.Add(NullValue.Instance);
            await store.ReleaseAsync(nothing, 1);
        }

        [Fact]
        public async Task AllNullRowInUnionTypedStoredColumnGetsNullReference()
        {
            using var stream = await RowHeapTests.Open();
            var layout = new RowStoreHostLayout(2, [], [0], [1])
            {
                DeferredPositions = [1],
                StoredColumnOfPosition = [0]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);

            var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
            batch.Columns[0].Add(new Int64Value(1));
            batch.Columns[1].Add(new StringValue("a"));
            batch.Columns[0].Add(new Int64Value(2));
            batch.Columns[1].Add(new Int64Value(42));
            batch.Columns[0].Add(new Int64Value(3));
            batch.Columns[1].Add(NullValue.Instance);

            using (batch)
            {
                Assert.Equal(ArrowTypeId.Union, batch.Columns[1].Type);
                using var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
                weights.Add(1);
                weights.Add(1);
                weights.Add(1);
                using var references = Column.Create(GlobalMemoryManager.Instance);
                await store.ApplyAsync(batch, weights, references);

                Assert.Equal(ArrowTypeId.RowRef, references.GetTypeAt(0, default));
                Assert.Equal(ArrowTypeId.RowRef, references.GetTypeAt(1, default));
                Assert.Equal(ArrowTypeId.Null, references.GetTypeAt(2, default));
            }
        }
    }
}
