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
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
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
    // A tree that cuts separators, against full keys and a model
    public class ColumnTruncatedSeparatorDifferentialTests
    {
        private const int Columns = 3;
        // The tree compares column 1, then 0, then 2
        private static readonly int[] Order = { 1, 0, 2 };

        private static EventBatchData Row(long[] key)
        {
            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            for (int p = 0; p < Columns; p++)
            {
                if (key[p] < 0)
                {
                    columns[Order[p]].Add(NullValue.Instance);
                }
                else
                {
                    columns[Order[p]].Add(new Int64Value(key[p]));
                }
            }
            return new EventBatchData(columns);
        }

        private static long[] Read(ColumnRowReference row)
        {
            var key = new long[Columns];
            for (int p = 0; p < Columns; p++)
            {
                var value = row.referenceBatch.Columns[Order[p]].GetValueAt(row.RowIndex, default);
                key[p] = value.Type == ArrowTypeId.Null ? -1 : value.AsLong;
            }
            return key;
        }

        private sealed class KeyOrder : IComparer<long[]>
        {
            public int Compare(long[]? x, long[]? y)
            {
                for (int p = 0; p < Columns; p++)
                {
                    int c = x![p].CompareTo(y![p]);
                    if (c != 0)
                    {
                        return c;
                    }
                }
                return 0;
            }
        }

        private static async Task<ColumnTree> Open(StateManagerSync<object> manager, string name, SeparatorMode mode, int pageSize, ColumnSeparatorStoreSerializer serializer, bool previousPointers = false, bool cutChoice = true)
        {
            return (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree(name,
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns),
                    SeparatorMode = mode,
                    SeparatorCutChoice = cutChoice,
                    KeySerializer = serializer,
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UsePreviousPointers = previousPointers,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = pageSize
                });
        }

        private static async Task<List<(long[] key, int value)>> Scan(ColumnTree tree)
        {
            var rows = new List<(long[], int)>();
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    rows.Add((Read(row.Key), row.Value));
                }
            }
            return rows;
        }

        // The separators of every internal page: how many, how many cut
        private static async Task<(int separators, int cut, int depth)> Separators(ColumnTree tree)
        {
            int separators = 0;
            int cut = 0;
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    separators += inner.keys.Count;
                    cut += inner.keys.SeparatorLengths?.ShortenedCount ?? 0;
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                node.Return();
            }
            return (separators, cut, tree.m_stateClient.Metadata!.Depth);
        }

        // Two keys or separators; a prefix sorts after all it starts
        private static int CompareCut(long[] x, int heldX, long[] y, int heldY)
        {
            int positions = Math.Min(heldX, heldY);
            for (int p = 0; p < positions; p++)
            {
                int c = x[p].CompareTo(y[p]);
                if (c != 0)
                {
                    return c;
                }
            }
            return heldX == heldY ? 0 : (heldX < heldY ? 1 : -1);
        }

        // Every page's keys are in order and within their separators
        private static async Task AssertStructure(ColumnTree tree, string what)
        {
            int leaves = 0;
            async Task Visit(long id, (long[] key, int held)? lower, (long[] key, int held)? upper, int depth)
            {
                var node = (await tree.m_stateClient.GetValue(id))!;
                var keys = new List<(long[] key, int held)>();
                var children = new List<long>();
                bool leaf;
                try
                {
                    var container = ((BaseNode<ColumnRowReference, ColumnKeyStorageContainer>)node).keys;
                    leaf = node is not InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer>;
                    for (int i = 0; i < container.Count; i++)
                    {
                        int held = leaf ? Columns : container.SeparatorLengths?.GetLength(i) ?? Columns;
                        keys.Add((Read(container.Get(i)), held));
                    }
                    if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                    {
                        Assert.True(inner.children.Count == inner.keys.Count + 1, $"{what}: page {id} has {inner.keys.Count} separators and {inner.children.Count} children");
                        Assert.True(inner.keys.Count <= 16 || inner.GetByteSize() <= tree.m_stateClient.Metadata!.PageSizeBytes,
                            $"{what}: page {id} has {inner.keys.Count} separators and {inner.GetByteSize()} bytes for a {tree.m_stateClient.Metadata!.PageSizeBytes}-byte page");
                        for (int i = 0; i < inner.children.Count; i++)
                        {
                            children.Add(inner.children[i]);
                        }
                    }
                }
                finally
                {
                    node.Return();
                }
                for (int i = 0; i < keys.Count; i++)
                {
                    string shown = $"{string.Join(",", keys[i].key.Take(keys[i].held))}";
                    if (i > 0)
                    {
                        Assert.True(CompareCut(keys[i - 1].key, keys[i - 1].held, keys[i].key, keys[i].held) < 0, $"{what}: page {id}, key {i} ({shown}) is not above the one before");
                    }
                    if (lower.HasValue)
                    {
                        Assert.True(CompareCut(keys[i].key, keys[i].held, lower.Value.key, lower.Value.held) > 0, $"{what}: page {id}, key {i} ({shown}) is not above the separator to its left");
                    }
                    if (upper.HasValue)
                    {
                        Assert.True(CompareCut(keys[i].key, keys[i].held, upper.Value.key, upper.Value.held) <= 0, $"{what}: page {id}, key {i} ({shown}) is above the separator to its right");
                    }
                }
                if (leaf)
                {
                    leaves++;
                    Assert.True(depth == tree.m_stateClient.Metadata!.Depth, $"{what}: leaf {id} at depth {depth}");
                    return;
                }
                for (int i = 0; i < children.Count; i++)
                {
                    await Visit(children[i], i > 0 ? keys[i - 1] : lower, i < keys.Count ? keys[i] : upper, depth + 1);
                }
            }
            await Visit(tree.m_stateClient.Metadata!.Root, null, null, 0);
            Assert.True(leaves > 0);
        }

        private static void AssertSame(SortedDictionary<long[], int> model, List<(long[] key, int value)> rows, string what)
        {
            Assert.True(model.Count == rows.Count, $"{what}: {rows.Count} rows for {model.Count}");
            int i = 0;
            foreach (var pair in model)
            {
                Assert.True(pair.Key.SequenceEqual(rows[i].key) && pair.Value == rows[i].value,
                    $"{what}: row {i} is {string.Join(",", rows[i].key)}={rows[i].value}, expected {string.Join(",", pair.Key)}={pair.Value}");
                i++;
            }
        }

        [Theory]
        [InlineData(256)]
        [InlineData(512)]
        public async Task BackwardGapSeeksAroundCutBoundariesSurviveRecovery(int pageSize)
        {
            string directory = $"./data/temp/truncated_backward_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_backward");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 10000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_backward", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize,
                    new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance), previousPointers: true);
                var full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize,
                    new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance), previousPointers: true);
                var order = new KeyOrder();
                var model = new SortedDictionary<long[], int>(order);

                for (int pass = 0; pass < 2; pass++)
                {
                    for (int i = pass * 640; i < (pass + 1) * 640; i++)
                    {
                        var key = new long[] { i / 80 * 2, i % 80 * 2, i * 2 };
                        using var row = Row(key);
                        var reference = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
                        await cut.Upsert(reference, i);
                        await full.Upsert(reference, i);
                        model[key] = i;
                    }
                    for (int i = pass; i < 640; i += 7)
                    {
                        var key = new long[] { i / 80 * 2, i % 80 * 2, i * 2 };
                        using var row = Row(key);
                        var reference = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
                        await cut.Delete(reference);
                        await full.Delete(reference);
                        model.Remove(key);
                    }

                    async Task CheckGaps()
                    {
                        Assert.True((await Separators(cut)).cut > 0);
                        var probes = new List<long[]> { new long[] { -1, -1, -1 }, new long[] { 100, 100, 10000 } };
                        using (var scan = cut.CreateIterator())
                        {
                            await scan.SeekFirst();
                            await foreach (var page in scan)
                            {
                                var first = page.First();
                                var gap = Read(first.Key);
                                gap[2]--;
                                Assert.False(model.ContainsKey(gap));
                                probes.Add(gap);
                            }
                        }
                        Assert.True(probes.Count > 10);
                        foreach (var tree in new[] { cut, full })
                        {
                            using var backward = tree.CreateBackwardIterator();
                            foreach (var probe in probes)
                            {
                                using var row = Row(probe);
                                await backward.Seek(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                                var actual = new List<(long[] key, int value)>();
                                await foreach (var page in backward)
                                {
                                    foreach (var item in page)
                                    {
                                        actual.Add((Read(item.Key), item.Value));
                                    }
                                }
                                var expected = model.Where(pair => order.Compare(pair.Key, probe) <= 0).Reverse().ToArray();
                                Assert.Equal(expected.Length, actual.Count);
                                for (int i = 0; i < expected.Length; i++)
                                {
                                    Assert.Equal(expected[i].Key, actual[i].key);
                                    Assert.Equal(expected[i].Value, actual[i].value);
                                }
                            }
                        }
                    }

                    await CheckGaps();
                    await cut.Commit();
                    await full.Commit();
                    await manager.CheckpointAsync();
                    await manager.InitializeAsync();
                    cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize,
                        new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance), previousPointers: true);
                    full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize,
                        new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance), previousPointers: true);
                    await CheckGaps();
                }
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        [Theory]
        [InlineData(256, 1, false)]
        [InlineData(512, 2, false)]
        [InlineData(1024, 3, false)]
        [InlineData(256, 4, true)]
        [InlineData(512, 5, true)]
        public async Task AHistoryOfWritesReadsTheSameWithCutSeparators(int pageSize, int seed, bool withNulls)
        {
            string directory = $"./data/temp/truncated_differential_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_differential");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_differential", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var cutSerializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
                var fullSerializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
                var cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, cutSerializer);
                var full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, fullSerializer);
                var model = new SortedDictionary<long[], int>(new KeyOrder());
                var random = new Random(seed);
                int low = withNulls ? -1 : 0;

                for (int step = 1; step <= 12000; step++)
                {
                    // Many keys share their first positions
                    var key = new long[] { random.Next(low, 40), random.Next(low, 12), random.Next(low, 6) };
                    using var row = Row(key);
                    var reference = new ColumnRowReference { referenceBatch = row, RowIndex = 0 };
                    // Grow, shrink hard, grow again
                    bool delete = step is > 5000 and < 8000 ? random.Next(4) != 0 : random.Next(5) == 0;
                    if (delete)
                    {
                        await cut.Delete(reference);
                        await full.Delete(reference);
                        model.Remove(key);
                    }
                    else
                    {
                        await cut.Upsert(reference, step);
                        await full.Upsert(reference, step);
                        model[key] = step;
                    }

                    if (step % 97 == 0)
                    {
                        // A key that is there, and one that may not be
                        var probe = new long[] { random.Next(low, 41), random.Next(low, 13), random.Next(low, 7) };
                        using var probeRow = Row(probe);
                        var (found, value) = await cut.GetValue(new ColumnRowReference { referenceBatch = probeRow, RowIndex = 0 });
                        Assert.True(model.TryGetValue(probe, out var expected) == found, $"step {step}: {string.Join(",", probe)} found {found}");
                        if (found)
                        {
                            Assert.Equal(expected, value);
                        }
                    }
                    if (step % 1500 == 0)
                    {
                        AssertSame(model, await Scan(cut), $"step {step}, cut");
                        AssertSame(model, await Scan(full), $"step {step}, full");
                        await AssertStructure(cut, $"step {step}, cut");
                        await AssertStructure(full, $"step {step}, full");
                    }
                    if (step == 4500 || step == 9000)
                    {
                        // Saved and read again from the saved pages
                        await cut.Commit();
                        await full.Commit();
                        await manager.CheckpointAsync();
                        await manager.InitializeAsync();
                        cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, cutSerializer);
                        full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, fullSerializer);
                        AssertSame(model, await Scan(cut), $"step {step}, cut restored");
                        AssertSame(model, await Scan(full), $"step {step}, full restored");
                    }
                }

                var cutPages = await Separators(cut);
                var fullPages = await Separators(full);
                Assert.True(cutPages.depth >= 1, "The run must build internal pages.");
                Assert.True(cutPages.cut > 0, $"No separator of {cutPages.separators} was cut.");
                Assert.Equal(0, fullPages.cut);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // Replaces a key's value; zero deletes the key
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

        private static EventBatchData Rows(List<long[]> keys)
        {
            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            foreach (var key in keys)
            {
                for (int p = 0; p < Columns; p++)
                {
                    if (key[p] < 0)
                    {
                        columns[Order[p]].Add(NullValue.Instance);
                    }
                    else
                    {
                        columns[Order[p]].Add(new Int64Value(key[p]));
                    }
                }
            }
            return new EventBatchData(columns);
        }

        // Batches of keys; some split a leaf several ways
        [Theory]
        [InlineData(256, 11, false)]
        [InlineData(512, 12, false)]
        [InlineData(1024, 13, true)]
        [InlineData(256, 14, true)]
        public async Task BatchesOfWritesReadTheSameWithCutSeparators(int pageSize, int seed, bool withNulls)
        {
            string directory = $"./data/temp/truncated_differential_bulk_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_differential_bulk");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_differential_bulk", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var cutSerializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
                var fullSerializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance);
                var cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, cutSerializer);
                var full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, fullSerializer);
                var model = new SortedDictionary<long[], int>(new KeyOrder());
                var random = new Random(seed);
                int low = withNulls ? -1 : 0;

                for (int batch = 1; batch <= 120; batch++)
                {
                    // Small and large batches; later ones mostly delete
                    int size = random.Next(4) == 0 ? random.Next(300, 900) : random.Next(1, 60);
                    bool shrink = batch is > 50 and < 80;
                    var picked = new SortedDictionary<long[], int>(new KeyOrder());
                    for (int i = 0; i < size; i++)
                    {
                        var key = new long[] { random.Next(low, 60), random.Next(low, 12), random.Next(low, 8) };
                        picked[key] = random.Next(shrink ? 4 : 6) < (shrink ? 3 : 1) ? 0 : batch * 1000 + i;
                    }
                    var keys = picked.Keys.ToList();
                    // The batch arrives unsorted
                    var arrival = Enumerable.Range(0, keys.Count).OrderBy(_ => random.Next()).ToList();
                    var arrived = arrival.Select(x => keys[x]).ToList();
                    using var rows = Rows(arrived);
                    foreach (var tree in new[] { cut, full })
                    {
                        var references = Enumerable.Range(0, arrived.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
                        var values = arrived.Select(x => picked[x]).ToArray();
                        await tree.CreateBulkInserter().ApplyBatch(references, values, references.Length, new SetMutator(), rows.GetByteSize() + references.Length * sizeof(int));
                    }
                    foreach (var pair in picked)
                    {
                        if (pair.Value == 0)
                        {
                            model.Remove(pair.Key);
                        }
                        else
                        {
                            model[pair.Key] = pair.Value;
                        }
                    }
                    if (batch % 10 == 0)
                    {
                        AssertSame(model, await Scan(cut), $"batch {batch}, cut");
                        AssertSame(model, await Scan(full), $"batch {batch}, full");
                        await AssertStructure(cut, $"batch {batch}, cut");
                        await AssertStructure(full, $"batch {batch}, full");
                    }
                    if (batch == 40 || batch == 90)
                    {
                        await cut.Commit();
                        await full.Commit();
                        await manager.CheckpointAsync();
                        await manager.InitializeAsync();
                        cut = await Open(manager, "cut", SeparatorMode.Truncated, pageSize, cutSerializer);
                        full = await Open(manager, "full", SeparatorMode.FullKeys, pageSize, fullSerializer);
                        AssertSame(model, await Scan(cut), $"batch {batch}, cut restored");
                    }
                }
                var cutPages = await Separators(cut);
                Assert.True(cutPages.cut > 0, $"No separator of {cutPages.separators} was cut.");
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // An eligible tree runs in the process mode
        [Fact]
        public async Task AnEligibleTreeTakesTheProcessMode()
        {
            string directory = $"./data/temp/truncated_process_mode_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_process_mode");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_process_mode", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns),
                        SeparatorEligible = true,
                        KeySerializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true
                    });
                var started = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_SEPARATOR_MODE");
                var expected = string.IsNullOrWhiteSpace(started) ? SeparatorMode.Truncated : Enum.Parse<SeparatorMode>(started, ignoreCase: true);
                Assert.Equal(expected, tree.m_separatorMode);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // A tree loaded in batches cuts its separators
        [Fact]
        public async Task ATreeLoadedInBatchesCutsItsSeparators()
        {
            string directory = $"./data/temp/truncated_bulk_load_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_bulk_load");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_bulk_load", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = await Open(manager, "cut", SeparatorMode.Truncated, 512, new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance));
                var model = new SortedDictionary<long[], int>(new KeyOrder());
                var random = new Random(71);
                for (int batch = 1; batch <= 8; batch++)
                {
                    var picked = new SortedDictionary<long[], int>(new KeyOrder());
                    for (int i = 0; i < 2000; i++)
                    {
                        picked[new long[] { random.Next(0, 500), random.Next(0, 50), random.Next(0, 8) }] = batch * 10000 + i;
                    }
                    var keys = picked.Keys.ToList();
                    using var rows = Rows(keys);
                    var references = Enumerable.Range(0, keys.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
                    var values = keys.Select(x => picked[x]).ToArray();
                    await tree.CreateBulkInserter().ApplyBatch(references, values, references.Length, new SetMutator(), rows.GetByteSize() + references.Length * sizeof(int));
                    foreach (var pair in picked)
                    {
                        model[pair.Key] = pair.Value;
                    }
                }
                AssertSame(model, await Scan(tree), "loaded");
                await AssertStructure(tree, "loaded");
                var pages = await Separators(tree);
                // Most neighbours differ in their first or second position
                Assert.True(pages.cut * 2 > pages.separators, $"{pages.cut} of {pages.separators} separators were cut.");
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // Positions held by all separators, leaves and their largest size
        private static async Task<(int positions, int separators, int leaves, int largest)> Cuts(ColumnTree tree)
        {
            int positions = 0;
            int separators = 0;
            int leaves = 0;
            int largest = 0;
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    separators += inner.keys.Count;
                    for (int i = 0; i < inner.keys.Count; i++)
                    {
                        positions += inner.keys.SeparatorLengths?.GetLength(i) ?? Columns;
                    }
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                else
                {
                    leaves++;
                    var leaf = (LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)node;
                    largest = Math.Max(largest, leaf.GetByteSize());
                }
                node.Return();
            }
            return (positions, separators, leaves, largest);
        }

        // Leaves split near the middle where the separator is short
        [Theory]
        [InlineData(1, false)]
        [InlineData(1, true)]
        [InlineData(400, false)]
        [InlineData(6000, false)]
        [InlineData(6000, true)]
        public async Task ChosenCutsHoldFewerPositions(int batchSize, bool sorted)
        {
            const int pageSize = 4096;
            string directory = $"./data/temp/truncated_cut_choice_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_cut_choice");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_cut_choice", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var chosen = await Open(manager, "chosen", SeparatorMode.Truncated, pageSize, new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance));
                var middle = await Open(manager, "middle", SeparatorMode.Truncated, pageSize, new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance), cutChoice: false);

                // About eight rows share the first two positions
                var random = new Random(83);
                var model = new SortedDictionary<long[], int>(new KeyOrder());
                while (model.Count < 24000)
                {
                    model[new long[] { random.Next(300), random.Next(10), random.Next(100000) }] = model.Count + 1;
                }
                var arrival = sorted ? model.Keys.ToList() : model.Keys.OrderBy(_ => random.Next()).ToList();
                foreach (var tree in new[] { chosen, middle })
                {
                    foreach (var keys in arrival.Chunk(batchSize))
                    {
                        using var rows = Rows(keys.ToList());
                        if (batchSize == 1)
                        {
                            await tree.Upsert(new ColumnRowReference { referenceBatch = rows, RowIndex = 0 }, model[keys[0]]);
                            continue;
                        }
                        var references = Enumerable.Range(0, keys.Length).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
                        var values = keys.Select(x => model[x]).ToArray();
                        await tree.CreateBulkInserter().ApplyBatch(references, values, references.Length, new SetMutator(), rows.GetByteSize() + references.Length * sizeof(int));
                    }
                    AssertSame(model, await Scan(tree), "loaded");
                    await AssertStructure(tree, "loaded");
                }

                var with = await Cuts(chosen);
                var without = await Cuts(middle);
                string seen = $"with {with}, without {without}";
                double withAverage = (double)with.positions / with.separators;
                double withoutAverage = (double)without.positions / without.separators;
                Assert.True(withAverage < withoutAverage * 0.8, seen);
                Assert.True(with.leaves <= without.leaves * 1.05, seen);
                // Both split by estimated sizes; a cut moves a tenth
                Assert.True(with.largest <= Math.Max(pageSize, without.largest) * 1.1, seen);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // The join's search without the early stop
        private sealed class ReadsOnComparer(MergeJoinSearchComparer inner) : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>, ISeparatorSearchForm
        {
            private readonly IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> _inner = inner;
            private readonly ISeparatorSearchForm _form = inner;

            public IReadOnlyList<int> SearchTreeColumns => _form.SearchTreeColumns;

            public IReadOnlyList<JoinComparisonType>? SearchComparisonTypes => _form.SearchComparisonTypes;

            public bool SearchesInBulk => true;

            public bool SearchesNestedPaths => false;

            public bool SeekNextPageForValue => true;

            public int CompareTo(in ColumnRowReference x, in ColumnRowReference y) => _inner.CompareTo(in x, in y);

            public int CompareTo(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);

            public int FindIndex(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer) => _inner.FindIndex(in key, in keyContainer);

            public FindBoundriesResult FindBoundries(in ColumnRowReference key, in ColumnKeyStorageContainer keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

            public void FindBoundriesBulk(ReadOnlySpan<ColumnRowReference> keys, ReadOnlySpan<int> sortedLookup, in ColumnKeyStorageContainer keyContainer, Span<int> lowerBounds, Span<int> upperBounds, Span<int> lookupBuffer)
            {
                _inner.FindBoundriesBulk(keys, sortedLookup, in keyContainer, lowerBounds, upperBounds, lookupBuffer);
            }
        }

        // Rows found per searched key, and the leaves read
        private static async Task<(int[] rows, int leaves)> Search<TComparer>(
            IBplusTreeBulkSearch<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>, TComparer> searcher,
            EventBatchData batch,
            int count,
            Action<int, long[]> check)
            where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>
        {
            // Longer than the batch: an operator reuses its arrays
            var references = Enumerable.Range(0, count + 5).Select(x => new ColumnRowReference { referenceBatch = batch, RowIndex = x }).ToArray();
            // Sorted by the positions searched, as an operator does
            var rows = new int[count];
            int leaves = 0;
            await searcher.Start(references, count, Enumerable.Range(0, count).ToArray());
            while (await searcher.MoveNextLeaf())
            {
                leaves++;
                foreach (var result in searcher.CurrentResults)
                {
                    if (!result.Found)
                    {
                        continue;
                    }
                    for (int i = result.LowerBound; i <= result.UpperBound; i++)
                    {
                        check(result.KeyIndex, Read(searcher.CurrentLeaf.keys.Get(i)));
                        rows[result.KeyIndex]++;
                    }
                }
            }
            return (rows, leaves);
        }

        // The first positions alone, in order, as the sink searches
        private static EventBatchData KeyColumns(List<long[]> keys, int positions)
        {
            var columns = new IColumn[positions];
            for (int p = 0; p < positions; p++)
            {
                columns[p] = new Column(GlobalMemoryManager.Instance);
                foreach (var key in keys)
                {
                    if (key[p] < 0)
                    {
                        columns[p].Add(NullValue.Instance);
                        continue;
                    }
                    columns[p].Add(new Int64Value(key[p]));
                }
            }
            return new EventBatchData(columns);
        }

        // A search stops at the separator that ends its key
        [Theory]
        [InlineData(1000000, 1)]
        [InlineData(1000000, 2)]
        [InlineData(40, 3)]
        public async Task ASearchOfACutTreeFindsEveryRowAndReadsFewerLeaves(int cachedPages, int seed)
        {
            string directory = $"./data/temp/truncated_search_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_search");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = cachedPages,
                    MinCachePageCount = Math.Min(cachedPages, 1000),
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_search", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = await Open(manager, "cut", SeparatorMode.Truncated, 1024, new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance));
                var model = new SortedDictionary<long[], int>(new KeyOrder());
                var random = new Random(seed);
                var order = Enumerable.Range(1, Columns).Select(x => Order.Take(x).ToList()).ToList();
                // One searcher of each kind serves every batch
                var joins = order.Select(x => tree.CreateBulkSearcher(new MergeJoinSearchComparer(x, x))).ToList();
                var readsOn = order.Select(x => tree.CreateBulkSearcher(new ReadsOnComparer(new MergeJoinSearchComparer(x, x)))).ToList();
                var withNulls = order.Select(x => tree.CreateBulkSearcher(new MultiJoinSearchComparer(x, x) { MatchNulls = true })).ToList();
                var sinks = order.Select(x => tree.CreateFirstMatchBulkSearcher(new WriteTreeBulkSearchComparer(x))).ToList();
                var above = tree.CreateBulkSearcher(new MergeJoinSearchComparer(order[0], order[0], new List<JoinComparisonType> { JoinComparisonType.GreaterThan }));
                int leaves = 0;
                int leavesReadOn = 0;
                var depths = new List<int>();
                bool spilled = false;
                for (int round = 1; round <= 16; round++)
                {
                    // From one leaf to two levels above them, and back
                    int writes = round == 1 ? 10 : round == 2 ? 100 : round < 15 ? 1500 : 0;
                    var picked = new SortedDictionary<long[], int>(new KeyOrder());
                    for (int i = 0; i < writes; i++)
                    {
                        // Null and the first few fill several leaves
                        long first = random.Next(12) == 0 ? -1 : random.Next(300);
                        picked[new long[] { first, random.Next(first < 5 ? 2 : 12), random.Next(first < 5 ? 4000 : 6) }] = random.Next(round % 3 == 0 ? 2 : 6) == 0 ? 0 : round * 10000 + i;
                    }
                    if (round >= 15)
                    {
                        // Down to a few rows
                        foreach (var key in model.Keys.Skip(round == 15 ? 100 : 5).ToList())
                        {
                            picked[key] = 0;
                        }
                    }
                    // Deletes leave separators no row equals any more
                    else if (round % 3 == 0)
                    {
                        foreach (var key in model.Keys.Where(_ => random.Next(3) == 0).ToList())
                        {
                            picked[key] = 0;
                        }
                    }
                    var keys = picked.Keys.ToList();
                    using (var batch = Rows(keys))
                    {
                        var references = Enumerable.Range(0, keys.Count).Select(x => new ColumnRowReference { referenceBatch = batch, RowIndex = x }).ToArray();
                        var values = keys.Select(x => picked[x]).ToArray();
                        await tree.CreateBulkInserter().ApplyBatch(references, values, references.Length, new SetMutator(), batch.GetByteSize() + references.Length * sizeof(int));
                    }
                    foreach (var pair in picked)
                    {
                        if (pair.Value == 0)
                        {
                            model.Remove(pair.Key);
                        }
                        else
                        {
                            model[pair.Key] = pair.Value;
                        }
                    }
                    depths.Add(tree.m_stateClient.Metadata!.Depth);
                    spilled |= tree.m_stateClient.HasSpilledPages;
                    for (int positions = 1; positions <= Columns; positions++)
                    {
                        var counts = model.Keys.GroupBy(x => string.Join(",", x.Take(positions))).ToDictionary(x => x.Key, x => x.Count());
                        // Batches grow and shrink; some keys repeat or are not there
                        foreach (int size in new[] { 1, 1, 400, 1, 7, 1, 60 })
                        {
                            var searched = Enumerable.Range(0, size).Select(_ => new long[] { random.Next(-1, size == 7 ? 6 : 302), random.Next(12), random.Next(7) })
                                .OrderBy(x => x, new KeyOrder()).ToList();
                            var expected = searched.Select(x => counts.GetValueOrDefault(string.Join(",", x.Take(positions)))).ToArray();
                            // A join's null matches nothing
                            var expectedJoin = searched.Select((x, i) => x[0] < 0 ? 0 : expected[i]).ToArray();
                            void Same(int key, long[] row) => Assert.Equal(searched[key].Take(positions), row.Take(positions));
                            using var rows = Rows(searched);
                            using var keyColumns = KeyColumns(searched, positions);

                            var join = await Search(joins[positions - 1], rows, size, Same);
                            Assert.Equal(expectedJoin, join.rows);
                            var on = await Search(readsOn[positions - 1], rows, size, Same);
                            Assert.Equal(expectedJoin, on.rows);
                            Assert.True(join.leaves <= on.leaves, $"round {round}: {join.leaves} leaves read for {on.leaves}");
                            leaves += join.leaves;
                            leavesReadOn += on.leaves;
                            Assert.Equal(expected, (await Search(withNulls[positions - 1], rows, size, Same)).rows);
                            var found = new HashSet<int>();
                            await Search(sinks[positions - 1], keyColumns, size, (key, row) =>
                            {
                                Same(key, row);
                                found.Add(key);
                            });
                            Assert.Equal(Enumerable.Range(0, size).Where(x => expectedJoin[x] > 0), found.Order());
                        }
                    }
                    // An inequality reads to the end of the tree
                    var bound = new List<long[]> { new long[] { random.Next(300), 0, 0 } };
                    using var boundRows = Rows(bound);
                    var greater = await Search(above, boundRows, 1, (_, row) => Assert.True(row[0] > bound[0][0]));
                    Assert.Equal(model.Keys.Count(x => x[0] > bound[0][0]), greater.rows[0]);
                }
                // The small cache takes the search's other path
                Assert.Equal(cachedPages < 1000, spilled);
                string seen = string.Join(",", depths);
                Assert.True(depths[0] == 0 && depths.Contains(1) && depths.Max() >= 2 && depths[^1] == 0, seen);
                Assert.True(leaves < leavesReadOn, $"{leaves} leaves read for {leavesReadOn}");
                joins.ForEach(x => x.Dispose());
                readsOn.ForEach(x => x.Dispose());
                withNulls.ForEach(x => x.Dispose());
                sinks.ForEach(x => x.Dispose());
                above.Dispose();
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // The inserter's estimated bytes, summed over the keys
        private static int[] SizePrefixSums(List<long[]> keys)
        {
            using var rows = Rows(keys);
            var references = Enumerable.Range(0, keys.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
            var sums = new int[keys.Count];
            FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(references, Enumerable.Range(0, keys.Count).ToArray(), sums);
            return sums;
        }

        // Estimated bytes of each leaf, in key order
        private static async Task<List<int>> PieceBytes(ColumnTree tree, int[] sums)
        {
            var pieces = new List<int>();
            int before = 0;
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                int rows = page.Count();
                if (rows == 0)
                {
                    continue;
                }
                int end = before + rows;
                pieces.Add(sums[end - 1] - (before > 0 ? sums[before - 1] : 0));
                before = end;
            }
            return pieces;
        }

        // A cut moved left must not overfill the next piece
        [Fact]
        public async Task EveryPieceOfASeveralWaySplitFitsItsPage()
        {
            const int pageSize = 4096;
            string directory = $"./data/temp/truncated_cut_pieces_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_cut_pieces");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_cut_pieces", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var chosen = await Open(manager, "chosen", SeparatorMode.Truncated, pageSize, new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance));
                var middle = await Open(manager, "middle", SeparatorMode.Truncated, pageSize, new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance), cutChoice: false);

                // Wide values: every row costs the same bytes
                const long wide = 1L << 40;
                var candidates = Enumerable.Range(0, 4000).Select(i => new long[] { wide, wide, wide + i }).ToList();
                var sums = SizePrefixSums(candidates);
                // Three pieces of about 0.95 pages each
                int count = Array.FindIndex(sums, x => x > 2.85 * pageSize);
                // Only short separator: just inside the first cut's window
                int edge = Array.FindIndex(sums, x => x >= 0.87 * pageSize) + 1;
                var keys = Enumerable.Range(0, count).Select(i => new long[] { i < edge ? wide : wide + 1, wide, wide + i }).ToList();
                sums = SizePrefixSums(keys);
                var model = new SortedDictionary<long[], int>(new KeyOrder());
                foreach (var key in keys)
                {
                    model[key] = (int)(key[2] - wide) + 1;
                }

                foreach (var tree in new[] { chosen, middle })
                {
                    using var rows = Rows(keys);
                    var references = Enumerable.Range(0, keys.Count).Select(x => new ColumnRowReference { referenceBatch = rows, RowIndex = x }).ToArray();
                    var values = keys.Select(x => model[x]).ToArray();
                    await tree.CreateBulkInserter().ApplyBatch(references, values, references.Length, new SetMutator(), rows.GetByteSize() + references.Length * sizeof(int));
                    AssertSame(model, await Scan(tree), "loaded");
                    await AssertStructure(tree, "loaded");
                }

                // Pieces measured as the inserter measures them
                var withPieces = await PieceBytes(chosen, sums);
                var withoutPieces = await PieceBytes(middle, sums);
                string seen = $"rows {count}, edge {edge}, total {sums[count - 1]}: with [{string.Join(", ", withPieces)}], without [{string.Join(", ", withoutPieces)}]";
                // Splitting by bytes alone fits every piece
                Assert.True(withoutPieces.Count == 3 && withoutPieces.Max() <= pageSize, seen);
                // The first cut moves to the short separator
                Assert.True(withPieces[0] < withoutPieces[0], seen);
                Assert.True(withPieces.Max() <= pageSize, seen);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // N-way split with tight budget (~0.95 * PageSizeBytes) must keep every leaf within PageSizeBytes
        [Fact]
        public async Task NWaySplitWithCutChoiceFitsEveryLeafInPageSize()
        {
            const int pageSize = 4096;
            string directory = $"./data/temp/truncated_nway_oversize_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_nway_oversize");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 100000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_nway_oversize", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var chosen = await Open(manager, "chosen", SeparatorMode.Truncated, pageSize, new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance), cutChoice: true);
                var middle = await Open(manager, "middle", SeparatorMode.Truncated, pageSize, new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance), cutChoice: false);

                // Use 64-bit values (> int.MaxValue) so IntegerColumn stays at 8 bytes/col (3*8 + 4 = 28 B/row)
                // 555 rows * 28 B = 15,540 B ~= 3.79 * 4096 => numNodes = 4, targetPerNode ~= 3885 (~0.95 * pageSize)
                const int rowCount = 555;
                const int earlyEdge = 127; // ~3556 B (~0.87 * pageSize): pulls split 0 to the low edge of its 10% window
                const long big = 1L << 40;
                var keys = new List<long[]>(rowCount);
                for (int i = 0; i < rowCount; i++)
                {
                    // Group 0 ends at earlyEdge; all remaining rows share positions 0 and 1 so split 1 stays at unadjusted cumulative cut
                    keys.Add(new long[] { big + (i < earlyEdge ? 0 : 1), big, big + i });
                }

                using var batch = Rows(keys);
                var references = Enumerable.Range(0, rowCount).Select(x => new ColumnRowReference { referenceBatch = batch, RowIndex = x }).ToArray();
                var values = Enumerable.Range(1, rowCount).ToArray();
                int batchBytes = batch.GetByteSize() + rowCount * sizeof(int);
                Assert.True(batchBytes > 3 * pageSize && batchBytes < 4 * pageSize, $"Expected 4-way split, batchBytes={batchBytes}");

                await middle.CreateBulkInserter().ApplyBatch(references, values, rowCount, new SetMutator(), batchBytes);
                await chosen.CreateBulkInserter().ApplyBatch(references, values, rowCount, new SetMutator(), batchBytes);

                var without = await Cuts(middle);
                var with = await Cuts(chosen);
                Assert.Equal(4, without.leaves);
                Assert.Equal(4, with.leaves);
                Assert.True(without.largest <= pageSize, $"Control exceeded pageSize: {without}");
                Assert.True(with.largest <= pageSize, $"Cut choice produced oversized leaf: {with} vs control {without} (pageSize={pageSize})");
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // A tree with no columns keeps full keys
        [Fact]
        public async Task ZeroColumnEligibleTreeRetainsFullKeysUnderOverride()
        {
            string directory = $"./data/temp/truncated_zero_col_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_zero_col");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                    SeparatorModeOverride = SeparatorMode.Truncated
                }, NullLoggerFactory.Instance, meter, "truncated_zero_col", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("zero_col",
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
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // A multi-level columnar tree written in FullKeys upgrades cleanly to Truncated and survives FullKeys override as Lengths
        [Fact]
        public async Task MultiLevelColumnarTree_UpgradesFromFullKeysToTruncated_SurvivesInsertsDeletesAndFullKeysOverride()
        {
            string directory = $"./data/temp/truncated_upgrade_{Guid.NewGuid():N}";
            string storageDirectory = $"{directory}_storage";
            try
            {
                var model = new SortedDictionary<long[], int>(new KeyOrder());

                async Task<(StateManagerSync<object> Manager, ReservoirPersistentStorage Storage, Meter Meter, ColumnTree Tree)> OpenPersistent(SeparatorMode? overrideMode)
                {
                    var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                    {
                        FileProvider = new LocalDiskProvider(storageDirectory)
                    });
                    var meter = new Meter($"truncated_upgrade_{Guid.NewGuid():N}");
                    var manager = new StateManagerSync<object>(new StateManagerOptions
                    {
                        CachePageCount = 1000,
                        PersistentStorage = storage,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                        SeparatorModeOverride = overrideMode
                    }, NullLoggerFactory.Instance, meter, "truncated_upgrade", GlobalMemoryManager.Instance);
                    await manager.InitializeAsync();
                    var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("col_upgrade",
                        new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                        {
                            Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, Columns),
                            SeparatorEligible = true,
                            KeySerializer = new ColumnSeparatorStoreSerializer(Columns, GlobalMemoryManager.Instance),
                            ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                            MemoryAllocator = GlobalMemoryManager.Instance,
                            UseByteBasedPageSizes = true,
                            PageSizeBytes = 512
                        });
                    return (manager, storage, meter, tree);
                }

                // 1. Write a multi-level columnar tree under FullKeys and checkpoint.
                {
                    var (manager, storage, meter, tree) = await OpenPersistent(SeparatorMode.FullKeys);
                    try
                    {
                        Assert.Equal(SeparatorMode.FullKeys, tree.m_separatorMode);
                        Assert.Null(tree.m_stateClient.Metadata!.SeparatorFingerprint);
                        var initialKeys = new List<long[]>(4500);
                        var initialVals = new int[4500];
                        for (int i = 0; i < 4500; i++)
                        {
                            var key = new long[] { i * 10L, i % 17, i * 3L };
                            initialKeys.Add(key);
                            initialVals[i] = i + 1;
                            model[key] = i + 1;
                        }
                        using (var batch = Rows(initialKeys))
                        {
                            var refs = Enumerable.Range(0, initialKeys.Count).Select(x => new ColumnRowReference { referenceBatch = batch, RowIndex = x }).ToArray();
                            await tree.CreateBulkInserter().ApplyBatch(refs, initialVals, refs.Length, new SetMutator(), batch.GetByteSize() + refs.Length * sizeof(int));
                        }
                        Assert.True(tree.m_stateClient.Metadata!.Depth >= 2, $"Expected Depth >= 2, got {tree.m_stateClient.Metadata!.Depth}");
                        Assert.Equal(0, (await Separators(tree)).cut);
                        await tree.Commit();
                        await manager.CheckpointAsync();
                    }
                    finally
                    {
                        manager.Dispose();
                        storage.Dispose();
                        meter.Dispose();
                    }
                }

                // 2. Cold-reopen with defaults, insert inside existing ranges, delete a contiguous span to force merges, and checkpoint.
                var envMode = Environment.GetEnvironmentVariable("FLOWTIDE_TEST_SEPARATOR_MODE");
                var expectedDefault = string.IsNullOrWhiteSpace(envMode)
                    ? SeparatorMode.Truncated
                    : Enum.Parse<SeparatorMode>(envMode, ignoreCase: true);
                async Task<int> CountInternalPages(ColumnTree t)
                {
                    int internalPages = 0;
                    var pending = new Stack<long>();
                    pending.Push(t.m_stateClient.Metadata!.Root);
                    while (pending.Count > 0)
                    {
                        var node = (await t.m_stateClient.GetValue(pending.Pop()))!;
                        if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                        {
                            internalPages++;
                            for (int c = 0; c < inner.children.Count; c++)
                            {
                                pending.Push(inner.children[c]);
                            }
                        }
                        node.Return();
                    }
                    return internalPages;
                }
                {
                    var (manager, storage, meter, tree) = await OpenPersistent(overrideMode: null);
                    try
                    {
                        Assert.Equal(expectedDefault, tree.m_separatorMode);
                        Assert.Equal(model.Count, (await Scan(tree)).Count);
                        if (expectedDefault != SeparatorMode.FullKeys)
                        {
                            Assert.NotNull(tree.m_stateClient.Metadata!.SeparatorFingerprint);
                        }
                        for (int i = 0; i < 600; i++)
                        {
                            var key = new long[] { i * 10L + 5L, i % 13, i * 7L + 1L };
                            using var row = Row(key);
                            await tree.Upsert(new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, 10000 + i);
                            model[key] = 10000 + i;
                        }
                        int leavesBeforeDeletes = (await Cuts(tree)).leaves;
                        int internalBeforeDeletes = await CountInternalPages(tree);
                        // Delete a contiguous middle span so leaves and internal pages both merge while keeping Depth >= 2.
                        var toDelete = model.Keys.Skip(800).Take(3000).ToList();
                        foreach (var key in toDelete)
                        {
                            using var row = Row(key);
                            await tree.Delete(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                            model.Remove(key);
                        }
                        int leavesAfterDeletes = (await Cuts(tree)).leaves;
                        int internalAfterDeletes = await CountInternalPages(tree);
                        Assert.True(leavesAfterDeletes < leavesBeforeDeletes, $"Expected leaf merges: {leavesBeforeDeletes} before, {leavesAfterDeletes} after");
                        Assert.True(internalAfterDeletes < internalBeforeDeletes, $"Expected internal merges: {internalBeforeDeletes} before, {internalAfterDeletes} after");
                        Assert.True(tree.m_stateClient.Metadata!.Depth >= 2, $"Expected Depth >= 2 after mutations, got {tree.m_stateClient.Metadata!.Depth}");
                        if (expectedDefault == SeparatorMode.Truncated)
                        {
                            Assert.True((await Separators(tree)).cut > 0, "Expected upgraded tree to write cut separators on post-upgrade splits/merges.");
                        }
                        await AssertStructure(tree, "after upgrade mutations");
                        await tree.Commit();
                        await manager.CheckpointAsync();
                    }
                    finally
                    {
                        manager.Dispose();
                        storage.Dispose();
                        meter.Dispose();
                    }
                }

                // 3. Cold-reopen with defaults and with FullKeys override (runs as Lengths once fingerprint is stored).
                foreach (var reopenOverride in new SeparatorMode?[] { null, SeparatorMode.FullKeys })
                {
                    var (manager, storage, meter, tree) = await OpenPersistent(reopenOverride);
                    try
                    {
                        var expectedReopen = reopenOverride == SeparatorMode.FullKeys
                            ? (expectedDefault == SeparatorMode.FullKeys ? SeparatorMode.FullKeys : SeparatorMode.Lengths)
                            : expectedDefault;
                        Assert.Equal(expectedReopen, tree.m_separatorMode);
                        if (expectedDefault == SeparatorMode.Truncated)
                        {
                            Assert.True((await Separators(tree)).cut > 0, "Expected cut separators to survive cold reopen.");
                        }
                        await AssertStructure(tree, $"reopen override={reopenOverride}");
                        var scanned = await Scan(tree);
                        Assert.Equal(model.Count, scanned.Count);
                        int idx = 0;
                        foreach (var kv in model)
                        {
                            Assert.Equal(kv.Key, scanned[idx].key);
                            Assert.Equal(kv.Value, scanned[idx].value);
                            idx++;
                        }
                        using var searcher = tree.CreateBulkSearcher(new MergeJoinSearchComparer(new List<int> { 1 }, new List<int> { 1 }));
                        var allJoinKeys = model.Keys.Select(k => k[0]).Distinct().OrderBy(k => k).ToList();
                        int stride = Math.Max(1, allJoinKeys.Count / 40);
                        var probeKeys = allJoinKeys.Where((_, i) => i % stride == 0).ToList();
                        var probeCols = new IColumn[Columns];
                        for (int c = 0; c < Columns; c++)
                        {
                            probeCols[c] = new Column(GlobalMemoryManager.Instance);
                        }
                        foreach (var pk in probeKeys)
                        {
                            probeCols[1].Add(new Int64Value(pk));
                            probeCols[0].Add(NullValue.Instance);
                            probeCols[2].Add(NullValue.Instance);
                        }
                        using var probeBatch = new EventBatchData(probeCols);
                        var (rowsFound, _) = await Search(searcher, probeBatch, probeKeys.Count, (keyIndex, foundKey) =>
                        {
                            Assert.Equal(probeKeys[keyIndex], foundKey[0]);
                        });
                        for (int i = 0; i < probeKeys.Count; i++)
                        {
                            int expectedCount = model.Keys.Count(k => k[0] == probeKeys[i]);
                            Assert.Equal(expectedCount, rowsFound[i]);
                        }
                    }
                    finally
                    {
                        manager.Dispose();
                        storage.Dispose();
                        meter.Dispose();
                    }
                }
            }
            finally
            {
                foreach (var dir in new[] { directory, storageDirectory })
                {
                    if (Directory.Exists(dir))
                    {
                        Directory.Delete(dir, true);
                    }
                }
            }
        }
    }
}
