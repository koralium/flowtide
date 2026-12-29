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
    // A host whose content columns share a reference by their values
    public class RowStoreHostContentTests
    {
        // k, n, text, note: the two texts are the content
        private static readonly List<int> Emit = [0, 1, 2, 3];

        private static (RowStoreHostLayout Layout, List<int> EmitList) Layouts(bool rowStore)
        {
            var content = new RowStoreDefinition() { Name = "texts", StoredColumns = rowStore ? [2] : [2, 3] };
            var keyed = rowStore ? new RowStoreDefinition() { Name = "t", StoredColumns = [3] } : null;
            return RowStoreHost.ReadLayouts(keyed, content, "t", 4, [0], Emit);
        }

        private static Task<RowStoreHost> Host(RowHeapTests.Stream stream, bool rowStore = false, RowStoreMode mode = RowStoreMode.Keyed)
        {
            return RowStoreHost.CreateAsync(stream.Client, "keys", "rows", Layouts(rowStore).Layout, new RowStoreOptions() { Mode = mode }, GlobalMemoryManager.Instance);
        }

        private static EventBatchData Rows(params (long key, long number, string? text, string? note)[] rows)
        {
            var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
            foreach (var (key, number, text, note) in rows)
            {
                batch.Columns[0].Add(new Int64Value(key));
                batch.Columns[1].Add(new Int64Value(number));
                Text(batch.Columns[2], text);
                Text(batch.Columns[3], note);
            }
            return batch;
        }

        private static void Text(IColumn column, string? text)
        {
            if (text == null)
            {
                column.Add(NullValue.Instance);
            }
            else
            {
                column.Add(new StringValue(text));
            }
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
                lines.Add(string.Join("|", values));
            }
            // Views of the input, which the test disposes
            batch.Weights.Dispose();
            batch.Iterations.Dispose();
            return lines;
        }

        private static async Task<(List<string> Inserts, List<string> Deletes)> Apply(RowStoreHost host, bool rowStore, EventBatchData batch, params int[] rowWeights)
        {
            using var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
            foreach (var weight in rowWeights)
            {
                weights.Add(weight);
            }
            var result = await host.ApplyAsync(batch, weights, null);
            var (inserts, deletes) = host.CreateBatches(batch, result, Layouts(rowStore).EmitList);
            return (Lines(inserts), Lines(deletes));
        }

        // Without a row store the last column is the content reference
        private static string Reference(string line) => line.Split('|')[^1];

        [Fact]
        public async Task EqualTextsShareAReferenceAndARowSentAgainTouchesNothing()
        {
            using var stream = await RowHeapTests.Open();
            using var host = await Host(stream);

            using var first = Rows((1, 10, "a", "x"), (2, 20, "a", "x"), (3, 30, "b", "x"));
            var loaded = await Apply(host, false, first, 1, 1, 1);
            Assert.Equal(3, loaded.Inserts.Count);
            // Key, number and one reference: the texts are not sent
            Assert.Equal(2, loaded.Inserts[0].Count(x => x == '|'));
            Assert.Equal(Reference(loaded.Inserts[0]), Reference(loaded.Inserts[1]));
            Assert.NotEqual(Reference(loaded.Inserts[0]), Reference(loaded.Inserts[2]));
            Assert.Equal(3, host.ContentAcquired);

            // The same rows again: no output, no store call
            using var same = Rows((1, 10, "a", "x"), (3, 30, "b", "x"));
            var again = await Apply(host, false, same, 1, 1);
            Assert.Empty(again.Inserts);
            Assert.Empty(again.Deletes);
            Assert.Equal(3, host.ContentAcquired);
            Assert.Equal(0, host.ContentReleased);
        }

        [Fact]
        public async Task AChangedNumberKeepsTheReferenceAndAChangedTextTakesAnother()
        {
            using var stream = await RowHeapTests.Open();
            using var host = await Host(stream);
            using var first = Rows((1, 10, "a", "x"), (2, 20, "a", "x"));
            var loaded = await Apply(host, false, first, 1, 1);
            string shared = Reference(loaded.Inserts[0]);

            // Only the number changes: sent anew, same reference
            using var number = Rows((1, 11, "a", "x"));
            var renumbered = await Apply(host, false, number, 1);
            Assert.Equal(shared, Reference(Assert.Single(renumbered.Inserts)));
            Assert.Equal(shared, Reference(Assert.Single(renumbered.Deletes)));
            Assert.Equal(2, host.ContentAcquired);
            Assert.Equal(0, host.ContentReleased);

            // The text changes: another reference, the old given back
            using var text = Rows((1, 11, "c", "x"));
            var retexted = await Apply(host, false, text, 1);
            Assert.NotEqual(shared, Reference(Assert.Single(retexted.Inserts)));
            Assert.Equal(shared, Reference(Assert.Single(retexted.Deletes)));
            Assert.Equal(3, host.ContentAcquired);
            Assert.Equal(1, host.ContentReleased);

            // Key 2 still holds the texts: a new row finds them
            using var third = Rows((3, 30, "a", "x"));
            Assert.Equal(shared, Reference(Assert.Single((await Apply(host, false, third, 1)).Inserts)));
        }

        [Fact]
        public async Task TheLastKeyOfATextGivesItsCopyBack()
        {
            using var stream = await RowHeapTests.Open();
            using var host = await Host(stream);
            using var first = Rows((1, 10, "a", "x"), (2, 20, "a", "x"));
            var loaded = await Apply(host, false, first, 1, 1);
            string shared = Reference(loaded.Inserts[0]);

            using var one = Rows((1, 0, null, null));
            var removed = await Apply(host, false, one, -1);
            Assert.Equal(shared, Reference(Assert.Single(removed.Deletes)));
            using var two = Rows((2, 0, null, null));
            await Apply(host, false, two, -1);
            Assert.Equal(2, host.ContentReleased);
            await host.BeginCheckpointAsync();
            await host.CheckpointAsync();

            // No key held the texts any more: they are stored anew
            using var back = Rows((3, 30, "a", "x"));
            Assert.NotEqual(shared, Reference(Assert.Single((await Apply(host, false, back, 1)).Inserts)));
        }

        [Fact]
        public async Task ARowOfNullTextsHasTheNullReference()
        {
            using var stream = await RowHeapTests.Open();
            using var host = await Host(stream);
            using var first = Rows((1, 10, null, null), (2, 20, "a", null));
            var loaded = await Apply(host, false, first, 1, 1);
            Assert.Equal("null", Reference(loaded.Inserts[0]).ToLowerInvariant());
            Assert.NotEqual("null", Reference(loaded.Inserts[1]).ToLowerInvariant());

            // Sent again is no change, a text there is one
            using var same = Rows((1, 10, null, null));
            Assert.Empty((await Apply(host, false, same, 1)).Inserts);
            using var text = Rows((1, 10, "a", null));
            var changed = await Apply(host, false, text, 1);
            Assert.Equal(Reference(loaded.Inserts[1]), Reference(Assert.Single(changed.Inserts)));
        }

        [Fact]
        public async Task ALookedUpRowHasItsTextsBack()
        {
            using var stream = await RowHeapTests.Open();
            using var host = await Host(stream);
            using var first = Rows((1, 10, "a", "x"), (2, 20, null, null), (3, 30, "b", "y"));
            await Apply(host, false, first, 1, 1, 1);

            using var keys = new EventBatchData([Column.Create(GlobalMemoryManager.Instance)]);
            keys.Columns[0].Add(new Int64Value(3));
            keys.Columns[0].Add(new Int64Value(1));
            keys.Columns[0].Add(new Int64Value(2));
            var (rows, found) = await host.LookupManyAsync(keys, 3);
            Assert.Equal(3, found);
            var lines = new List<string>();
            for (int i = 0; i < found; i++)
            {
                lines.Add(string.Join("|", rows!.Select(x => x.GetValueAt(i, default).ToString())));
            }
            foreach (var column in rows!)
            {
                column.Dispose();
            }
            Assert.Contains("1|10|a|x", lines);
            Assert.Contains("3|30|b|y", lines);
            Assert.Contains(lines, x => x.StartsWith("2|20|", StringComparison.Ordinal) && !x.Contains('a') && !x.Contains('b'));
        }

        [Fact]
        public async Task ARowStoreBesideItKeepsItsOwnReference()
        {
            using var stream = await RowHeapTests.Open();
            using var host = await Host(stream, rowStore: true);
            using var first = Rows((1, 10, "a", "x"), (2, 20, "a", "y"));
            var loaded = await Apply(host, true, first, 1, 1);
            // Key, number, content reference, row store reference
            var one = loaded.Inserts[0].Split('|');
            var two = loaded.Inserts[1].Split('|');
            Assert.Equal(4, one.Length);
            Assert.Equal(one[2], two[2]);
            Assert.NotEqual(one[3], two[3]);

            // The note changes: a new row reference, the same content reference
            using var note = Rows((1, 10, "a", "x2"));
            var changed = Assert.Single((await Apply(host, true, note, 1)).Inserts).Split('|');
            Assert.Equal(one[2], changed[2]);
            Assert.NotEqual(one[3], changed[3]);
            Assert.Equal(2, host.ContentAcquired);
            Assert.Equal(0, host.ContentReleased);
        }

        [Fact]
        public async Task AnAppendOnlyHostGivesEveryRowItsContent()
        {
            using var stream = await RowHeapTests.Open();
            using var host = await Host(stream, rowStore: true, mode: RowStoreMode.Append);
            using var first = Rows((1, 10, "a", "x"), (2, 20, "a", "y"), (3, 30, "b", "z"));
            var loaded = await Apply(host, true, first, 1, 1, 1);
            var lines = loaded.Inserts.Select(x => x.Split('|')).ToList();
            Assert.Equal(lines[0][2], lines[1][2]);
            Assert.NotEqual(lines[0][2], lines[2][2]);

            // Rows are only added: a later one finds the stored text
            using var later = Rows((4, 40, "b", "w"));
            Assert.Equal(lines[2][2], Assert.Single((await Apply(host, true, later, 1)).Inserts).Split('|')[2]);
            Assert.Equal(4, host.ContentAcquired);
            Assert.Equal(0, host.ContentReleased);
        }

        [Theory]
        [InlineData(1, false)]
        [InlineData(3, false)]
        [InlineData(1, true)]
        [InlineData(3, true)]
        public async Task ABatchThatFailsInTheContentStoreLeavesBothStoresAtTheCheckpoint(int failingCall, bool rowStore)
        {
            // Call 1 is the acquire, call 3 the release
            var provider = new FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk.MemoryFileProvider();
            string shared;
            using (var stream = await RowHeapTests.Open(provider))
            {
                using var host = await Host(stream, rowStore);
                using var first = Rows((1, 10, "a", "x"), (2, 20, "a", "x"), (3, 30, "b", "x"));
                shared = (await Apply(host, rowStore, first, 1, 1, 1)).Inserts[0].Split('|')[2];
                await host.BeginCheckpointAsync();
                await host.CheckpointAsync();
                await stream.Manager.CheckpointAsync();

                int calls = 0;
                host.Content!.HashHookForTests = hash => ++calls == failingCall ? throw new InvalidOperationException("stopped") : hash;
                using var second = Rows((2, 20, "c", "changed"), (4, 40, "d", "new"));
                await Assert.ThrowsAsync<InvalidOperationException>(() => Apply(host, rowStore, second, 1, 1));
                // Half a batch may be stored: nothing more is taken
                using var third = Rows((5, 50, "e", "x"));
                await Assert.ThrowsAsync<InvalidOperationException>(() => Apply(host, rowStore, third, 1));
                await Assert.ThrowsAsync<InvalidOperationException>(() => host.BeginCheckpointAsync());
                await Assert.ThrowsAsync<InvalidOperationException>(() => host.CheckpointAsync());
            }

            using var reopened = await RowHeapTests.Open(provider);
            using var restored = await Host(reopened, rowStore);
            // Key 2 still holds its texts, and they are still shared
            using var same = Rows((2, 20, "a", "x"));
            Assert.Empty((await Apply(restored, rowStore, same, 1)).Inserts);
            using var more = Rows((4, 40, "a", "x"), (5, 50, "b", "x"));
            var added = await Apply(restored, rowStore, more, 1, 1);
            Assert.Equal(shared, added.Inserts[0].Split('|')[2]);

            // Every key goes: each content is given back once a key
            using var all = Rows((1, 0, null, null), (2, 0, null, null), (3, 0, null, null), (4, 0, null, null), (5, 0, null, null));
            Assert.Equal(5, (await Apply(restored, rowStore, all, -1, -1, -1, -1, -1)).Deletes.Count);
            Assert.Equal(5, restored.ContentReleased);
            for (int i = 0; i < 2; i++)
            {
                await restored.BeginCheckpointAsync();
                await restored.CheckpointAsync();
                await reopened.Manager.CheckpointAsync();
            }
            Assert.Equal(0, restored.Content!.Store.WaitingRows);
            Assert.Equal(0, restored.Content.Store.RowCount);
            if (rowStore)
            {
                Assert.Equal(0, restored.Store.WaitingRows);
                Assert.Equal(0, restored.Store.RowCount);
            }
        }

        [Fact]
        public async Task AnotherSetOfContentColumnsIsRefusedOverStoredState()
        {
            using var stream = await RowHeapTests.Open();
            using (var host = await Host(stream))
            {
                using var first = Rows((1, 10, "a", "x"));
                await Apply(host, false, first, 1);
                await host.BeginCheckpointAsync();
                await host.CheckpointAsync();
                await stream.Manager.CheckpointAsync();
            }
            var other = RowStoreHost.ReadLayouts(null, new RowStoreDefinition() { Name = "texts", StoredColumns = [3] }, "t", 4, [0], Emit).Layout;
            await Assert.ThrowsAsync<InvalidOperationException>(() => RowStoreHost.CreateAsync(stream.Client, "keys", "rows", other, new RowStoreOptions() { Mode = RowStoreMode.Keyed }, GlobalMemoryManager.Instance));
        }

        [Theory]
        [InlineData(0, "stores no column")]
        [InlineData(1, "a key column")]
        [InlineData(2, "twice")]
        [InlineData(3, "stored or sent, not both")]
        [InlineData(4, "is in row store")]
        public void ALayoutThatCannotWorkIsRefused(int shape, string reason)
        {
            RowStoreDefinition content;
            RowStoreDefinition? keyed = null;
            var emit = Emit;
            switch (shape)
            {
                case 0:
                    content = new RowStoreDefinition() { Name = "texts", StoredColumns = [] };
                    break;
                case 1:
                    content = new RowStoreDefinition() { Name = "texts", StoredColumns = [0] };
                    break;
                case 2:
                    // The text is sent at two positions and both are stored
                    emit = [0, 1, 2, 2];
                    content = new RowStoreDefinition() { Name = "texts", StoredColumns = [2, 3] };
                    break;
                case 3:
                    emit = [0, 1, 2, 2];
                    content = new RowStoreDefinition() { Name = "texts", StoredColumns = [2] };
                    break;
                default:
                    content = new RowStoreDefinition() { Name = "texts", StoredColumns = [2] };
                    keyed = new RowStoreDefinition() { Name = "t", StoredColumns = [2] };
                    break;
            }
            var exception = Assert.Throws<InvalidOperationException>(() => RowStoreHost.ReadLayouts(keyed, content, "t", 4, [0], emit));
            Assert.Contains(reason, exception.Message);
        }
    }
}
