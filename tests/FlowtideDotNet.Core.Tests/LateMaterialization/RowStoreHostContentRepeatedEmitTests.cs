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
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    // A content host sends a repeated kept column at every position
    public class RowStoreHostContentRepeatedEmitTests
    {
        // k, n, n again, text, note
        private static readonly List<int> Emit = [0, 1, 1, 2, 3];

        private static (RowStoreHostLayout Layout, List<int> EmitList) Layouts(bool rowStore)
        {
            var content = new RowStoreDefinition() { Name = "texts", StoredColumns = rowStore ? [3] : [3, 4] };
            var keyed = rowStore ? new RowStoreDefinition() { Name = "t", StoredColumns = [4] } : null;
            return RowStoreHost.ReadLayouts(keyed, content, "t", 4, [0], Emit);
        }

        private static EventBatchData Rows(params (long key, long number, string text, string note)[] rows)
        {
            var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
            foreach (var (key, number, text, note) in rows)
            {
                batch.Columns[0].Add(new Int64Value(key));
                batch.Columns[1].Add(new Int64Value(number));
                batch.Columns[2].Add(new StringValue(text));
                batch.Columns[3].Add(new StringValue(note));
            }
            return batch;
        }

        private static List<string> Lines(EventBatchWeighted? batch, int width)
        {
            var lines = new List<string>();
            if (batch == null)
            {
                return lines;
            }
            Assert.Equal(width, batch.EventBatchData.Columns.Count);
            for (int i = 0; i < batch.Count; i++)
            {
                // The reference columns are left out
                lines.Add(string.Join("|", batch.EventBatchData.Columns.Take(3).Select(x => x.GetValueAt(i, default).ToString())));
            }
            batch.Weights.Dispose();
            batch.Iterations.Dispose();
            return lines;
        }

        private static PrimitiveList<int> Ones(int count)
        {
            var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            for (int i = 0; i < count; i++)
            {
                weights.Add(1);
            }
            return weights;
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ARepeatedKeptColumnIsSentAtBothPositionsInInsertsAndDeletes(bool rowStore)
        {
            using var stream = await RowHeapTests.Open();
            var (layout, emit) = Layouts(rowStore);
            int width = rowStore ? 5 : 4;
            using var host = await RowStoreHost.CreateAsync(stream.Client, "keys", "rows", layout, new RowStoreOptions() { Mode = RowStoreMode.Keyed }, GlobalMemoryManager.Instance);

            using var first = Rows((1, 10, "a", "x"), (2, 20, "b", "y"));
            using (var weights = Ones(2))
            {
                var (inserts, deletes) = host.CreateBatches(first, await host.ApplyAsync(first, weights, null), emit);
                Assert.Equal(["1|10|10", "2|20|20"], Lines(inserts, width));
                Assert.Empty(Lines(deletes, width));
            }

            // Only the kept column changes, then only the content
            using var second = Rows((1, 11, "a", "x"), (2, 20, "c", "y"));
            using (var weights = Ones(2))
            {
                var (inserts, deletes) = host.CreateBatches(second, await host.ApplyAsync(second, weights, null), emit);
                Assert.Equal(["1|11|11", "2|20|20"], Lines(inserts, width));
                Assert.Equal(["1|10|10", "2|20|20"], Lines(deletes, width).OrderBy(x => x).ToList());
            }

            // A removal by key sends the kept column twice too
            var keys = new Column[] { Column.Create(GlobalMemoryManager.Instance) };
            keys[0].Add(new Int64Value(1));
            var result = host.CreateResult();
            await host.RemoveAsync(new EventBatchData(keys), 1, result);
            var removed = host.CreateDeleteBatch(keys, result, emit);
            Assert.Equal(["1|11|11"], Lines(removed, width));
            keys[0].Dispose();
        }
    }
}
