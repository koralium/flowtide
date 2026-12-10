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
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    // The content store's counts follow the keys that hold each content
    public class RowStoreHostContentCountTests
    {
        private static readonly List<int> Emit = [0, 1, 2, 3];
        private static readonly string?[] Texts = ["a", "b", null];
        private static readonly string?[] Notes = ["x", "y", null];
        private static readonly int[] RowWeights = [1, 1, 1, -1, 0];

        private static (RowStoreHostLayout Layout, List<int> EmitList) Layouts(bool rowStore)
        {
            var content = new RowStoreDefinition() { Name = "texts", StoredColumns = rowStore ? [2] : [2, 3] };
            var keyed = rowStore ? new RowStoreDefinition() { Name = "t", StoredColumns = [3] } : null;
            return RowStoreHost.ReadLayouts(keyed, content, "t", 4, [0], Emit);
        }

        private static Task<RowStoreHost> Host(RowHeapTests.Stream stream, bool rowStore)
        {
            return RowStoreHost.CreateAsync(stream.Client, "keys", "rows", Layouts(rowStore).Layout, new RowStoreOptions() { Mode = RowStoreMode.Keyed }, GlobalMemoryManager.Instance);
        }

        private static void Add(IColumn column, string? text)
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

        // Live weight of every stored content, by its reference
        private static async Task<Dictionary<ulong, long>> ContentWeights(RowStoreHost host)
        {
            var field = typeof(RowContentStore).GetField("_tree", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var tree = (IBPlusTree<ColumnRowReference, ColumnRowReference, NormalizeKeyStorage, NormalizeValueStorage>)field.GetValue(host.Content)!;
            var weights = new Dictionary<ulong, long>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var entry in page)
                {
                    var columns = entry.Value.referenceBatch.Columns;
                    int at = entry.Value.RowIndex;
                    weights[(ulong)columns[0].GetValueAt(at, default).AsLong] = columns[1].GetValueAt(at, default).AsLong;
                    var others = columns[2].GetValueAt(at, default);
                    if (others.Type == ArrowTypeId.List)
                    {
                        var list = others.AsList;
                        for (int k = 0; k + 1 < list.Count; k += 2)
                        {
                            weights[(ulong)list.GetAt(k).AsLong] = list.GetAt(k + 1).AsLong;
                        }
                    }
                }
            }
            return weights;
        }

        // Content reference each stored key holds, null for all-null texts
        private static async Task<Dictionary<long, ulong?>> KeyReferences(RowStoreHost host)
        {
            int slot = host.Layout.KeptColumns.IndexOf(host.Layout.ContentColumns![0]);
            var held = new Dictionary<long, ulong?>();
            using var iterator = host.CreateKeyIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var entry in page)
                {
                    long key = entry.Key.referenceBatch.Columns[0].GetValueAt(entry.Key.RowIndex, default).AsLong;
                    var value = entry.Value.referenceBatch.Columns[slot].GetValueAt(entry.Value.RowIndex, default);
                    held[key] = value.Type == ArrowTypeId.Null ? null : (ulong)value.AsLong;
                }
            }
            return held;
        }

        private static async Task CheckCounts(RowStoreHost host, Dictionary<long, (long Number, string? Text, string? Note)> model, bool rowStore, string step)
        {
            var held = await KeyReferences(host);
            Assert.True(model.Keys.OrderBy(x => x).SequenceEqual(held.Keys.OrderBy(x => x)), $"{step}: keys [{string.Join(",", held.Keys.OrderBy(x => x))}], expected [{string.Join(",", model.Keys.OrderBy(x => x))}]");
            var weights = await ContentWeights(host);
            var byReference = held.Values.Where(x => x != null).GroupBy(x => x!.Value).ToDictionary(x => x.Key, x => (long)x.Count());
            foreach (var (reference, count) in byReference)
            {
                Assert.True(weights.TryGetValue(reference, out var weight), $"{step}: reference {reference} is held by {count} keys and is not stored");
                Assert.True(weight == count, $"{step}: reference {reference} has weight {weight}, {count} keys hold it");
            }
            long nullKeys = held.Values.Count(x => x == null);
            long rest = weights.Where(x => !byReference.ContainsKey(x.Key)).Sum(x => x.Value);
            // The all-null content is counted under a reference no key holds
            Assert.True(rest == nullKeys, $"{step}: contents no key holds have weight {rest}, {nullKeys} keys hold the null reference");
            Assert.True(weights.Values.All(x => x > 0), $"{step}: a stored content has weight {string.Join(",", weights.Values)}");

            // Lookups give the model's values back
            if (model.Count == 0)
            {
                return;
            }
            using var keys = new EventBatchData([Column.Create(GlobalMemoryManager.Instance)]);
            foreach (var key in model.Keys.OrderBy(x => x))
            {
                keys.Columns[0].Add(new Int64Value(key));
            }
            var (rows, found) = await host.LookupManyAsync(keys, model.Count);
            Assert.Equal(model.Count, found);
            try
            {
                for (int i = 0; i < found; i++)
                {
                    long key = rows![0].GetValueAt(i, default).AsLong;
                    var expected = model[key];
                    Assert.Equal(expected.Number, rows[1].GetValueAt(i, default).AsLong);
                    var text = rows[2].GetValueAt(i, default);
                    Assert.Equal(expected.Text, text.Type == ArrowTypeId.Null ? null : text.AsString.ToString());
                    var note = rows[3].GetValueAt(i, default);
                    Assert.Equal(expected.Note, note.Type == ArrowTypeId.Null ? null : note.AsString.ToString());
                }
            }
            finally
            {
                foreach (var column in rows!)
                {
                    column.Dispose();
                }
            }
        }

        // Views of the input, which the test disposes
        private static void Release(EventBatchWeighted? batch)
        {
            if (batch != null)
            {
                batch.Weights.Dispose();
                batch.Iterations.Dispose();
            }
        }

        private static async Task Checkpoint(RowHeapTests.Stream stream, RowStoreHost host)
        {
            await host.BeginCheckpointAsync();
            await host.CheckpointAsync();
            await stream.Manager.CheckpointAsync();
        }

        public static IEnumerable<object[]> Seeds()
        {
            for (int seed = 1; seed <= 25; seed++)
            {
                yield return [seed, false, false];
                yield return [seed, true, false];
                yield return [seed, false, true];
                yield return [seed, true, true];
            }
        }

        // Rows whose text is b do not pass
        private static bool NotB(EventBatchData batch, int row)
        {
            var value = batch.Columns[2].GetValueAt(row, default);
            return value.Type == ArrowTypeId.Null || value.AsString.ToString() != "b";
        }

        [Theory]
        [MemberData(nameof(Seeds))]
        public async Task CountsFollowTheKeysThroughBatchesRemovalsAndRestarts(int seed, bool rowStore, bool collide)
        {
            var random = new Random(seed);
            var provider = new MemoryFileProvider();
            var stream = await RowHeapTests.Open(provider);
            var host = await Host(stream, rowStore);
            if (collide)
            {
                // Every content under one hash
                host.Content!.HashHookForTests = _ => 7;
            }
            var model = new Dictionary<long, (long Number, string? Text, string? Note)>();
            var saved = new Dictionary<long, (long Number, string? Text, string? Note)>();
            try
            {
                for (int step = 0; step < 250; step++)
                {
                    int action = random.Next(10);
                    if (action == 0)
                    {
                        // Two checkpoints free every retired copy
                        await Checkpoint(stream, host);
                        await Checkpoint(stream, host);
                        saved = new Dictionary<long, (long Number, string? Text, string? Note)>(model);
                        var counted = await ContentWeights(host);
                        Assert.True(host.Content!.Store.WaitingRows == 0, $"checkpoint at {step}: {host.Content.Store.WaitingRows} rows wait");
                        Assert.True(host.Content.Store.RowCount == counted.Count, $"checkpoint at {step}: {host.Content.Store.RowCount} stored copies, {counted.Count} counted contents");
                        foreach (var reference in counted.Keys)
                        {
                            Assert.True(host.Content.Store.Heap.IsLive(reference), $"checkpoint at {step}: counted content {reference} is freed");
                        }
                        continue;
                    }
                    if (action == 1)
                    {
                        // Back to the last checkpoint
                        host.Dispose();
                        stream.Dispose();
                        stream = await RowHeapTests.Open(provider);
                        host = await Host(stream, rowStore);
                        if (collide)
                        {
                            host.Content!.HashHookForTests = _ => 7;
                        }
                        model = new Dictionary<long, (long Number, string? Text, string? Note)>(saved);
                        await CheckCounts(host, model, rowStore, $"restart at {step}");
                        continue;
                    }
                    if (action == 2 && model.Count > 0)
                    {
                        // A reload that lacks some keys
                        var gone = model.Keys.Where(x => random.Next(2) == 0).OrderBy(x => x).ToList();
                        if (gone.Count > 0)
                        {
                            var keyColumn = Column.Create(GlobalMemoryManager.Instance);
                            foreach (var key in gone)
                            {
                                keyColumn.Add(new Int64Value(key));
                                model.Remove(key);
                            }
                            var result = host.CreateResult();
                            await host.RemoveAsync(new EventBatchData([keyColumn]), gone.Count, result);
                            var deletes = host.CreateDeleteBatch([keyColumn], result, Layouts(rowStore).EmitList);
                            Release(deletes);
                            keyColumn.Dispose();
                            await CheckCounts(host, model, rowStore, $"remove at {step}");
                        }
                        continue;
                    }
                    bool filtered = random.Next(3) == 0;
                    bool zeroIsRow = random.Next(3) == 0;
                    int rows = 1 + random.Next(8);
                    using var batch = new EventBatchData([Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance), Column.Create(GlobalMemoryManager.Instance)]);
                    using var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
                    for (int i = 0; i < rows; i++)
                    {
                        long key = random.Next(6);
                        long number = random.Next(3);
                        string? text = Texts[random.Next(Texts.Length)];
                        string? note = Notes[random.Next(Notes.Length)];
                        int weight = RowWeights[random.Next(RowWeights.Length)];
                        batch.Columns[0].Add(new Int64Value(key));
                        batch.Columns[1].Add(new Int64Value(number));
                        Add(batch.Columns[2], text);
                        Add(batch.Columns[3], note);
                        weights.Add(weight);
                        // The last row of a key that does something wins
                        bool isRow = weight > 0 || (weight == 0 && zeroIsRow);
                        bool passes = !filtered || text != "b";
                        if (isRow && passes)
                        {
                            model[key] = (number, text, note);
                        }
                        else if (isRow || weight < 0)
                        {
                            model.Remove(key);
                        }
                    }
                    var applied = await host.ApplyAsync(batch, weights, filtered ? NotB : null, zeroIsRow);
                    var (inserts, deletes2) = host.CreateBatches(batch, applied, Layouts(rowStore).EmitList);
                    Release(inserts);
                    Release(deletes2);
                    await CheckCounts(host, model, rowStore, $"batch at {step}");
                }
            }
            finally
            {
                host.Dispose();
                stream.Dispose();
            }
        }
    }
}
