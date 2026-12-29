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
using static FlowtideDotNet.Core.Tests.LateMaterialization.RowHeapTests;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    public class ContentStoreWithoutKeptColumnsTests
    {
        private static IDataValue Ref(ulong? value)
        {
            return value.HasValue ? new RowRefValue(value.Value) : NullValue.Instance;
        }

        // Rows of two references, nothing kept
        private static async Task<ulong[]> Apply(RowContentStore store, params (ulong? First, ulong? Second, int Weight)[] rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                batch.Columns[0].Add(Ref(row.First));
                batch.Columns[1].Add(Ref(row.Second));
                weights.Add(row.Weight);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            return Enumerable.Range(0, rows.Length).Select(i => (ulong)references.GetValueAt(i, default).AsLong).ToArray();
        }

        // Every hash collides, so only a read back tells rows apart
        [Fact]
        public async Task RowsOfReferencesAreToldApartWhenEveryHashCollides()
        {
            using var stream = await Open();
            var layout = new RowStoreHostLayout(2, [], [], [0, 1])
            {
                DeferredPositions = [0, 1],
                StoredColumnOfPosition = [0, 1]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "identities", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);
            store.HashHookForTests = _ => 7;

            var first = await Apply(store, (1, 2, 1), (1, 2, 1), (1, 3, 1), (null, 2, 1));
            Assert.Equal(first[0], first[1]);
            Assert.Equal(3, first.Distinct().Count());
            Assert.True(store.Collisions > 0);

            long verified = store.VerifiedRows;
            var again = await Apply(store, (1, 3, 1), (null, 2, 1));
            Assert.Equal(new[] { first[2], first[3] }, again);
            Assert.True(store.VerifiedRows > verified);

            // Two rows share a copy, it goes with the last
            Assert.Equal(first[0], Assert.Single(await Apply(store, (1, 2, -1))));
            Assert.Equal(first[0], Assert.Single(await Apply(store, (1, 2, -1))));
            var renewed = await Apply(store, (1, 2, 1), (1, 3, -1));
            Assert.DoesNotContain(renewed[0], new[] { first[2], first[3] });
            Assert.Equal(first[2], renewed[1]);
            Assert.Equal(first[3], Assert.Single(await Apply(store, (null, 2, -1))));
        }
    }
}
