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
    // A row of nulls gets the null reference
    public class ContentStoreNullRowTests
    {
        private static async Task<List<IDataValue>> Apply(RowContentStore store, IDataValue[][] rows)
        {
            var allocator = GlobalMemoryManager.Instance;
            using var batch = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            using var weights = new PrimitiveList<int>(allocator);
            foreach (var row in rows)
            {
                for (int c = 0; c < 4; c++)
                {
                    batch.Columns[c].Add(row[c]);
                }
                weights.Add(1);
            }
            using var references = Column.Create(allocator);
            await store.ApplyAsync(batch, weights, references);
            var result = new List<IDataValue>();
            for (int i = 0; i < rows.Length; i++)
            {
                result.Add(references.GetValueAt(i, default));
            }
            return result;
        }

        [Fact]
        public async Task ARowOfNullsGetsTheNullReferenceBesideAColumnOfMixedTypes()
        {
            using var stream = await RowHeapTests.Open();
            var layout = new RowStoreHostLayout(4, [], [0, 1], [2, 3])
            {
                DeferredPositions = [2, 3],
                StoredColumnOfPosition = [0, 1]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "nulls", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);

            // Column 2 holds a number and a text: a union column
            var references = await Apply(store,
            [
                [new Int64Value(1), new Int64Value(0), new Int64Value(7), new StringValue("a")],
                [new Int64Value(2), new Int64Value(0), new StringValue("x"), new StringValue("b")],
                [new Int64Value(3), new Int64Value(0), NullValue.Instance, NullValue.Instance],
            ]);

            Assert.Equal(ArrowTypeId.RowRef, references[0].Type);
            Assert.Equal(ArrowTypeId.RowRef, references[1].Type);
            // As a row an outer join pads: one group with it
            Assert.Equal(ArrowTypeId.Null, references[2].Type);
        }

        [Fact]
        public async Task ARowOfNullsGetsTheNullReferenceInBatchesMergedAsTheBufferDoes()
        {
            using var stream = await RowHeapTests.Open();
            var layout = new RowStoreHostLayout(4, [], [0, 1], [2, 3])
            {
                DeferredPositions = [2, 3],
                StoredColumnOfPosition = [0, 1]
            };
            using var store = await RowContentStore.CreateAsync(stream.Client, "nulls", "rows", layout, new RowHeapOptions(), GlobalMemoryManager.Instance);
            var allocator = GlobalMemoryManager.Instance;

            // Two typed batches: numbers, then texts and a row of nulls
            using var first = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            first.Columns[0].Add(new Int64Value(1));
            first.Columns[1].Add(new Int64Value(0));
            first.Columns[2].Add(new Int64Value(7));
            first.Columns[3].Add(new StringValue("a"));
            using var second = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            second.Columns[0].Add(new Int64Value(2));
            second.Columns[1].Add(new Int64Value(0));
            second.Columns[2].Add(NullValue.Instance);
            second.Columns[3].Add(NullValue.Instance);
            second.Columns[0].Add(new Int64Value(3));
            second.Columns[1].Add(new Int64Value(0));
            second.Columns[2].Add(new StringValue("x"));
            second.Columns[3].Add(new StringValue("b"));
            Assert.Equal(1, ((Column)second.Columns[2]).NullCounter);

            // As DeferredInsertBuffer.TakePending joins them
            using var merged = new EventBatchData([Column.Create(allocator), Column.Create(allocator), Column.Create(allocator), Column.Create(allocator)]);
            for (int c = 0; c < 4; c++)
            {
                merged.Columns[c].InsertRangeFrom(0, first.Columns[c], 0, 1);
                merged.Columns[c].InsertRangeFrom(1, second.Columns[c], 0, 2);
            }
            using var weights = new PrimitiveList<int>(allocator);
            weights.Add(1);
            weights.Add(1);
            weights.Add(1);
            using var references = Column.Create(allocator);
            await store.ApplyAsync(merged, weights, references);

            Assert.Equal(ArrowTypeId.Null, merged.Columns[2].GetTypeAt(1, default));
            Assert.Equal(ArrowTypeId.Null, merged.Columns[3].GetTypeAt(1, default));
            Assert.Equal(ArrowTypeId.Null, references.GetValueAt(1, default).Type);
        }
    }
}
