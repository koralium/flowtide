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
    // An append-only host with a content store and no row store
    public class AppendContentAloneHostTests
    {
        private static readonly List<int> Emit = [0, 1, 2, 3];

        private static (RowStoreHostLayout Layout, List<int> EmitList) Layouts(bool keyed)
        {
            var content = new RowStoreDefinition() { Name = "texts", StoredColumns = [2, 3] };
            return RowStoreHost.ReadLayouts(null, content, "t", 4, keyed ? [0] : [], Emit);
        }

        private static EventBatchData Rows(params (long key, long number, string? text, string? note)[] rows)
        {
            var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
            foreach (var (key, number, text, note) in rows)
            {
                batch.Columns[0].Add(new Int64Value(key));
                batch.Columns[1].Add(new Int64Value(number));
                if (text == null) { batch.Columns[2].Add(NullValue.Instance); } else { batch.Columns[2].Add(new StringValue(text)); }
                if (note == null) { batch.Columns[3].Add(NullValue.Instance); } else { batch.Columns[3].Add(new StringValue(note)); }
            }
            return batch;
        }

        private static async Task<List<string[]>> Apply(RowStoreHost host, bool keyed, EventBatchData batch, int count)
        {
            using var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            for (int i = 0; i < count; i++)
            {
                weights.Add(1);
            }
            var result = await host.ApplyAsync(batch, weights, null);
            var (inserts, deletes) = host.CreateBatches(batch, result, Layouts(keyed).EmitList);
            Assert.Null(deletes);
            var lines = new List<string[]>();
            for (int i = 0; i < inserts!.Count; i++)
            {
                lines.Add(inserts.EventBatchData.Columns.Select(x => x.GetValueAt(i, default).ToString()!).ToArray());
            }
            inserts.Weights.Dispose();
            inserts.Iterations.Dispose();
            return lines;
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task EqualTextsShareOneReferenceAndNullTextsHaveTheNullReference(bool keyed)
        {
            using var stream = await RowHeapTests.Open();
            using var host = await RowStoreHost.CreateAsync(stream.Client, "keys", "rows", Layouts(keyed).Layout, new RowStoreOptions() { Mode = RowStoreMode.Append }, GlobalMemoryManager.Instance);
            using var first = Rows((1, 10, "a", "x"), (2, 20, "a", "x"), (3, 30, "b", "x"), (4, 40, null, null));
            var lines = await Apply(host, keyed, first, 4);
            // Key, number and the content reference
            Assert.All(lines, x => Assert.Equal(3, x.Length));
            Assert.Equal(lines[0][2], lines[1][2]);
            Assert.NotEqual(lines[0][2], lines[2][2]);
            Assert.Equal("null", lines[3][2].ToLowerInvariant());
            await host.BeginCheckpointAsync();
            await host.CheckpointAsync();

            // A later row finds the stored texts
            using var later = Rows((5, 50, "b", "x"), (6, 60, null, null));
            var again = await Apply(host, keyed, later, 2);
            Assert.Equal(lines[2][2], again[0][2]);
            Assert.Equal("null", again[1][2].ToLowerInvariant());
            Assert.Equal(0, host.ContentReleased);
        }
    }
}
