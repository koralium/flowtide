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
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // Repeated keys in batches, and string keys, cut against full keys
    public class ColumnTruncatedSeparatorBatchAndStringTests
    {
        private static async Task<StateManagerSync<object>> Manager(string name, string directory)
        {
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            return manager;
        }

        private static async Task<ColumnTree> Open(StateManagerSync<object> manager, string name, SeparatorMode mode, int pageSize, List<int> order)
        {
            return (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree(name,
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(order, 3),
                    SeparatorMode = mode,
                    KeySerializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = pageSize
                });
        }

        private static string Show(ColumnRowReference row)
        {
            var parts = new string[3];
            for (int c = 0; c < 3; c++)
            {
                var v = row.referenceBatch.Columns[c].GetValueAt(row.RowIndex, default);
                parts[c] = v.Type == ArrowTypeId.Null ? "null" : v.Type == ArrowTypeId.String ? v.AsString.ToString() : v.AsLong.ToString();
            }
            return string.Join("|", parts);
        }

        private static async Task<List<string>> Scan(ColumnTree tree)
        {
            var rows = new List<string>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    rows.Add($"{Show(row.Key)}={row.Value}");
                }
            }
            return rows;
        }

        // Internal pages over the page size with more than 16 keys
        private static async Task<(int pages, int over, int cut)> InternalFit(ColumnTree tree, int pageSize)
        {
            int pages = 0, over = 0, cut = 0;
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    pages++;
                    cut += inner.keys.SeparatorLengths?.ShortenedCount ?? 0;
                    if (inner.GetByteSize() > pageSize && inner.keys.Count > 16)
                    {
                        over++;
                    }
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                node.Return();
            }
            return (pages, over, cut);
        }

        private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                if (incomingData == 0)
                {
                    return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        private static EventBatchData LongRows(List<long[]> keys)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            foreach (var key in keys)
            {
                for (int c = 0; c < 3; c++)
                {
                    if (key[c] < 0) { columns[c].Add(NullValue.Instance); } else { columns[c].Add(new Int64Value(key[c])); }
                }
            }
            return new EventBatchData(columns);
        }

        // A batch may hold a key many times, upserts and deletes
        [Theory]
        [InlineData(256, 21)]
        [InlineData(512, 22)]
        [InlineData(1024, 23)]
        public async Task BatchesThatRepeatKeysReadTheSameWithCutSeparators(int pageSize, int seed)
        {
            string directory = $"./data/temp/truncated_repeats_{Guid.NewGuid():N}";
            using var manager = await Manager("truncated_repeats", directory);
            var order = new List<int> { 1 };
            var cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, order);
            var full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, order);
            var random = new Random(seed);
            for (int batch = 1; batch <= 150; batch++)
            {
                int size = random.Next(4) == 0 ? random.Next(300, 900) : random.Next(1, 60);
                bool shrink = batch is > 60 and < 100;
                var arrived = new List<long[]>();
                var values = new List<int>();
                for (int i = 0; i < size; i++)
                {
                    long[] key = arrived.Count > 0 && random.Next(3) == 0
                        ? arrived[random.Next(arrived.Count)]
                        : new long[] { random.Next(-1, 8), random.Next(-1, 60), random.Next(-1, 12) };
                    arrived.Add(key);
                    values.Add(random.Next(shrink ? 2 : 4) == 0 ? 0 : batch * 1000 + i + 1);
                }
                using var rows = LongRows(arrived);
                foreach (var tree in new[] { cut, full })
                {
                    var references = Enumerable.Range(0, arrived.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
                    await tree.CreateBulkInserter().ApplyBatch(references, values.ToArray(), references.Length, new SetMutator(), rows.GetByteSize() + references.Length * sizeof(int));
                }
                if (batch % 10 == 0 || batch == 150)
                {
                    var cutRows = await Scan(cut);
                    var fullRows = await Scan(full);
                    Assert.True(cutRows.SequenceEqual(fullRows), $"batch {batch}: {cutRows.Count} rows cut, {fullRows.Count} full; first difference at {cutRows.Zip(fullRows).TakeWhile(p => p.First == p.Second).Count()}");
                }
            }
            var fit = await InternalFit(cut, pageSize);
            Assert.Equal(0, fit.over);
            Assert.True(fit.cut > 0, "No separator was cut.");
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }

        private static EventBatchData StringRow(string first, long second, string? third)
        {
            var columns = new IColumn[3];
            for (int c = 0; c < 3; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            columns[0].Add(new StringValue(first));
            columns[1].Add(new Int64Value(second));
            if (third == null) { columns[2].Add(NullValue.Instance); } else { columns[2].Add(new StringValue(third)); }
            return new EventBatchData(columns);
        }

        // String keys that share long prefixes; lookups and scans agree
        [Theory]
        [InlineData(512, 31)]
        [InlineData(1024, 32)]
        [InlineData(2048, 33)]
        public async Task StringKeysWithSharedPrefixesReadTheSameWithCutSeparators(int pageSize, int seed)
        {
            string directory = $"./data/temp/truncated_strings_{Guid.NewGuid():N}";
            using var manager = await Manager("truncated_strings", directory);
            var order = new List<int> { 0, 1 };
            var cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, order);
            var full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, order);
            var random = new Random(seed);
            for (int step = 1; step <= 15000; step++)
            {
                string first = "group_" + new string('x', 20) + random.Next(0, 25).ToString("D3");
                long second = random.Next(0, 40);
                string? third = random.Next(6) == 0 ? null : "tail_" + random.Next(0, 6);
                using var row = StringRow(first, second, third);
                var reference = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
                bool delete = step is > 6000 and < 10000 ? random.Next(3) != 0 : random.Next(5) == 0;
                foreach (var tree in new[] { cut, full })
                {
                    if (delete)
                    {
                        await tree.Delete(reference);
                    }
                    else
                    {
                        await tree.Upsert(reference, step);
                    }
                }
                if (step % 53 == 0)
                {
                    string probeFirst = "group_" + new string('x', 20) + random.Next(0, 26).ToString("D3");
                    using var probe = StringRow(probeFirst, random.Next(0, 41), random.Next(6) == 0 ? null : "tail_" + random.Next(0, 7));
                    var probeRef = new ColumnRowReference { referenceBatch = probe, RowIndex = 0 };
                    var a = await cut.GetValue(probeRef);
                    var b = await full.GetValue(probeRef);
                    Assert.True(a.found == b.found && a.value == b.value, $"step {step}: lookup {Show(probeRef)} cut {a}, full {b}");
                }
                if (step % 2500 == 0)
                {
                    var cutRows = await Scan(cut);
                    var fullRows = await Scan(full);
                    Assert.True(cutRows.SequenceEqual(fullRows), $"step {step}: {cutRows.Count} rows cut, {fullRows.Count} full");
                }
                if (step == 5000 || step == 11000)
                {
                    await cut.Commit();
                    await full.Commit();
                    await manager.CheckpointAsync();
                    await manager.InitializeAsync();
                    cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, order);
                    full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, order);
                }
            }
            var cutFit = await InternalFit(cut, pageSize);
            var fullFit = await InternalFit(full, pageSize);
            Assert.True(cutFit.cut > 0, "No separator was cut.");
            Assert.True(cutFit.over <= fullFit.over, $"cut: {cutFit.over} of {cutFit.pages} internal pages over the size; full: {fullFit.over} of {fullFit.pages}");
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
            // A state mode skips a key with no positions
        [Fact]
        public async Task AnEligibleTreeWithNoKeyPositionsKeepsFullKeysUnderAStateMode()
        {
            string directory = $"./data/temp/truncated_zero_columns_{Guid.NewGuid():N}";
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                SeparatorModeOverride = SeparatorMode.Truncated,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, new Meter("truncated_zero_columns"), "truncated_zero_columns", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (ColumnTree)await manager.GetOrCreateClient("sink").GetOrCreateTree("output",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int>(), 0),
                    SeparatorEligible = true,
                    KeySerializer = new ColumnSeparatorStoreSerializer(0, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true
                });
            Assert.Equal(SeparatorMode.FullKeys, tree.m_separatorMode);
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
            // Restored to an earlier checkpoint, reopened as an operator would
        [Theory]
        [InlineData(256, 41)]
        [InlineData(512, 42)]
        public async Task ACutTreeRolledBackToACheckpointReadsAndWritesAsBefore(int pageSize, int seed)
        {
            string directory = $"./data/temp/truncated_rollback_{Guid.NewGuid():N}";
            using var manager = await Manager("truncated_rollback", directory);
            var order = new List<int> { 1 };
            var cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, order);
            var full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, order);
            var random = new Random(seed);
            List<string>? saved = null;
            for (int step = 1; step <= 14000; step++)
            {
                var key = new long[] { random.Next(-1, 6), random.Next(0, 50), random.Next(-1, 10) };
                using var row = LongRows(new List<long[]> { key });
                var reference = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
                bool delete = random.Next(4) == 0;
                foreach (var tree in new[] { cut, full })
                {
                    if (delete)
                    {
                        await tree.Delete(reference);
                    }
                    else
                    {
                        await tree.Upsert(reference, step);
                    }
                }
                if (step == 3000 || step == 9000)
                {
                    await cut.Commit();
                    await full.Commit();
                    await manager.CheckpointAsync();
                    saved = await Scan(full);
                }
                if (step == 6000 || step == 12000)
                {
                    // Writes since the checkpoint are dropped
                    await manager.InitializeAsync();
                    cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, order);
                    full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, order);
                    var cutRows = await Scan(cut);
                    var fullRows = await Scan(full);
                    Assert.True(fullRows.SequenceEqual(saved!), $"step {step}: full tree is not the checkpoint");
                    Assert.True(cutRows.SequenceEqual(saved!), $"step {step}: {cutRows.Count} rows cut, {saved!.Count} saved");
                }
                if (step % 71 == 0)
                {
                    var probe = new long[] { random.Next(-1, 7), random.Next(0, 51), random.Next(-1, 11) };
                    using var probeRow = LongRows(new List<long[]> { probe });
                    var probeRef = new ColumnRowReference { referenceBatch = probeRow, RowIndex = 0 };
                    var a = await cut.GetValue(probeRef);
                    var b = await full.GetValue(probeRef);
                    Assert.True(a.found == b.found && a.value == b.value, $"step {step}: lookup cut {a}, full {b}");
                }
            }
            Assert.True((await Scan(cut)).SequenceEqual(await Scan(full)));
            Assert.True((await InternalFit(cut, pageSize)).cut > 0, "No separator was cut.");
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }
}
