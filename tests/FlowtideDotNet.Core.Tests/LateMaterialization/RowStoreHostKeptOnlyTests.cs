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
    // A host with no stored column: rows by key, no reference
    public class RowStoreHostKeptOnlyTests
    {
        private static EventBatchData Rows(params (long key, long number, string text)[] rows)
        {
            var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
            foreach (var (key, number, text) in rows)
            {
                batch.Columns[0].Add(new Int64Value(key));
                batch.Columns[1].Add(new Int64Value(number));
                batch.Columns[2].Add(new StringValue(text));
            }
            return batch;
        }

        private static List<string> Lines(EventBatchWeighted? batch)
        {
            var lines = new List<string>();
            if (batch == null)
            {
                return lines;
            }
            for (int i = 0; i < batch.Count; i++)
            {
                var values = batch.EventBatchData.Columns.Select(x => x.GetValueAt(i, default).ToString());
                lines.Add(batch.Weights[i] + ":" + string.Join("|", values));
            }
            // Views of the input, which the test disposes
            batch.Weights.Dispose();
            batch.Iterations.Dispose();
            return lines;
        }

        private static async Task<(List<string> Inserts, List<string> Deletes)> Apply(RowStoreHost host, EventBatchData batch, params int[] rowWeights)
        {
            using var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            foreach (var weight in rowWeights)
            {
                weights.Add(weight);
            }
            var result = await host.ApplyAsync(batch, weights, null);
            var (inserts, deletes) = host.CreateBatches(batch, result, [0, 1, 2]);
            return (Lines(inserts), Lines(deletes));
        }

        [Fact]
        public async Task RowsAreKeptByKeyAndSentWithoutAReference()
        {
            using var stream = await RowHeapTests.Open();
            var layout = new RowStoreHostLayout(3, [0], [1, 2], []) { KeptOnly = true };
            using var host = await RowStoreHost.CreateAsync(stream.Client, "keys", "rows", layout, new RowStoreOptions() { Mode = RowStoreMode.Keyed }, GlobalMemoryManager.Instance);

            using var first = Rows((1, 10, "a"), (2, 20, "b"));
            var loaded = await Apply(host, first, 1, 1);
            Assert.Equal(2, loaded.Inserts.Count);
            Assert.Empty(loaded.Deletes);
            // Key, number and text: three columns, no reference
            Assert.Equal(2, loaded.Inserts[0].Count(x => x == '|'));

            // The same row again is no change
            using var same = Rows((1, 10, "a"));
            var again = await Apply(host, same, 1);
            Assert.Empty(again.Inserts);
            Assert.Empty(again.Deletes);

            // A kept column changes: old row out, new in
            using var changed = Rows((1, 11, "a"));
            var updated = await Apply(host, changed, 1);
            Assert.Single(updated.Inserts);
            var gone = Assert.Single(updated.Deletes);
            Assert.Contains("10", gone);

            await host.BeginCheckpointAsync();
            await host.CheckpointAsync();

            using var removed = Rows((2, 0, ""));
            var deleted = await Apply(host, removed, -1);
            Assert.Empty(deleted.Inserts);
            Assert.Contains("20", Assert.Single(deleted.Deletes));
        }

        [Fact]
        public async Task AHostWithoutStoredColumnsMustBeAskedFor()
        {
            using var stream = await RowHeapTests.Open();
            var layout = new RowStoreHostLayout(3, [0], [1, 2], []);
            await Assert.ThrowsAsync<InvalidOperationException>(() => RowStoreHost.CreateAsync(stream.Client, "keys", "rows", layout, new RowStoreOptions() { Mode = RowStoreMode.Keyed }, GlobalMemoryManager.Instance));
        }
    }
}
