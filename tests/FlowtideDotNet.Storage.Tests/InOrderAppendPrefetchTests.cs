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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using LongTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>>;
using LongLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>>;

namespace FlowtideDotNet.Storage.Tests
{
    // Appends through the prefetch loop, with spilled leaves
    public sealed class InOrderAppendPrefetchTests
    {
        private const int PageSize = 512;

        // A key and a value of 8 bytes each
        private struct RowMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 16 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
                => GenericWriteOperation.Upsert;
        }

        private static (int[] sorted, int[] tags) Sorted(long[] keys)
        {
            var sorted = Enumerable.Range(0, keys.Length).ToArray();
            Array.Sort(sorted, (a, b) => keys[a].CompareTo(keys[b]));
            return (sorted, Enumerable.Range(0, keys.Length).ToArray());
        }

        private static async Task<List<(long id, long previous, int count, int bytes, long first, long last)>> Leaves(LongTree tree)
        {
            var result = new List<(long, long, int, int, long, long)>();
            long id = tree.m_stateClient.Metadata!.Left;
            while (id != 0)
            {
                var leaf = (LongLeaf)(await tree.m_stateClient.GetValue(id))!;
                result.Add((leaf.Id, leaf.previous, leaf.keys.Count, leaf.GetByteSize(), leaf.keys.Get(0), leaf.keys.Get(leaf.keys.Count - 1)));
                id = leaf.next;
                leaf.Return();
            }
            return result;
        }

        [Fact]
        public async Task AppendsWithSpilledLeavesShapeTheTreeAsThePlainLoop()
        {
            string dir = Path.Combine(Path.GetTempPath(), $"in_order_prefetch_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                using var streamMem = new StreamMemoryManager("in_order_prefetch");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = new StateManagerOptions
                {
                    CachePageCount = 160,
                    MinCachePageCount = 0,
                    PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "persist") }),
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "temp") },
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = true, LocalDirectory = Path.Combine(dir, "spill") }
                };
                using var meter = new Meter("in_order_prefetch");
                using (options.PersistentStorage)
                using (var manager = new StateManagerSync<object>(options, NullLoggerFactory.Instance, meter, "in_order_prefetch", streamMem))
                {
                    await manager.InitializeAsync();
                    await manager.CacheTable.StopCleanupTask();
                    var client = manager.GetOrCreateClient("node1");
                    BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> TreeOptions() => new()
                    {
                        PageSizeBytes = PageSize,
                        UseByteBasedPageSizes = true,
                        UsePreviousPointers = true,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(mem),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(mem),
                        MemoryAllocator = mem
                    };
                    var plain = (LongTree)await client.GetOrCreateTree("plain", TreeOptions());
                    var prefetched = (LongTree)await client.GetOrCreateTree("prefetched", TreeOptions());
                    var plainInserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(plain);
                    var prefetchInserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(prefetched);
                    var model = new SortedDictionary<long, long>();

                    async Task Write(long[] keys, long[] values)
                    {
                        var (sorted, tags) = Sorted(keys);
                        await plainInserter.ApplyBatch(keys, (long[])values.Clone(), keys.Length, (int[])sorted.Clone(), (int[])tags.Clone(), new RowMutator(), keys.Length * 16);
                        await prefetchInserter.ApplyBatchWithLeafPrefetch(keys, (long[])values.Clone(), keys.Length, sorted, tags, new RowMutator(), keys.Length * 16);
                        for (int i = 0; i < keys.Length; i++)
                        {
                            model[keys[i]] = values[i];
                        }
                    }

                    // Loaded in order, small batch after small batch
                    long next = 0;
                    for (int b = 0; b < 600; b++)
                    {
                        var keys = Enumerable.Range(0, 5).Select(_ => next += 10).ToArray();
                        await Write(keys, keys.Select(k => k + 1).ToArray());
                    }

                    // Spilled, then cold updates and appends in one batch
                    for (int round = 0; round < 3; round++)
                    {
                        for (int i = 0; i < 64; i++)
                        {
                            await manager.CacheTable.ForceCleanup();
                        }
                        if (manager.SpillStoreForTests != null)
                        {
                            await manager.SpillStoreForTests.FlushAllAsync();
                        }
                        Assert.True(prefetched.m_stateClient.HasSpilledPages);
                        var updates = model.Keys.Where((_, i) => i % 37 == 0).ToArray();
                        var appends = Enumerable.Range(0, 7 + round * 400).Select(_ => next += 10).ToArray();
                        var keys = updates.Concat(appends).Reverse().ToArray();
                        await Write(keys, keys.Select(k => k + 2 + round).ToArray());
                    }

                    var a = await Leaves(plain);
                    var p = await Leaves(prefetched);
                    string summary = string.Join(", ", p.Select(l => $"{l.count}/{l.bytes}"));
                    Assert.Equal(a.Select(x => (x.count, x.bytes, x.first, x.last)), p.Select(x => (x.count, x.bytes, x.first, x.last)));
                    for (int i = 0; i < p.Count; i++)
                    {
                        Assert.True(p[i].bytes <= PageSize, summary);
                        Assert.Equal(i == 0 ? 0 : p[i - 1].id, p[i].previous);
                        if (i > 0)
                        {
                            Assert.True(p[i - 1].last < p[i].first, summary);
                        }
                    }
                    // Leaves before the last are filled, not halved
                    Assert.True(p.Take(p.Count - 1).Count(x => x.bytes >= PageSize * 3 / 4) >= (p.Count - 1) * 9 / 10, summary);

                    var rows = new List<(long, long)>();
                    using var iterator = prefetched.CreateIterator();
                    await iterator.SeekFirst();
                    await foreach (var page in iterator)
                    {
                        foreach (var kv in page)
                        {
                            rows.Add((kv.Key, kv.Value));
                        }
                    }
                    Assert.Equal(model.Select(x => (x.Key, x.Value)), rows);
                }
            }
            finally
            {
                try
                {
                    Directory.Delete(dir, true);
                }
                catch (IOException)
                {
                }
            }
        }

        // A value of -1 deletes the row
        private struct DeleteMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 16 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                if (incomingData == -1)
                {
                    return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task BulkDeletesSpareASmallLastLeafOnlyWithInOrderSplits(bool inOrder)
        {
            string dir = Path.Combine(Path.GetTempPath(), $"in_order_prefetch_delete_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                using var streamMem = new StreamMemoryManager("in_order_prefetch_delete");
                var mem = streamMem.CreateOperatorMemoryManager("tree");
                var options = new StateManagerOptions
                {
                    CachePageCount = 160,
                    MinCachePageCount = 0,
                    InOrderLeafSplits = inOrder,
                    PersistentStorage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "persist") }),
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "temp") },
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = true, LocalDirectory = Path.Combine(dir, "spill") }
                };
                using var meter = new Meter("in_order_prefetch_delete");
                using (options.PersistentStorage)
                using (var manager = new StateManagerSync<object>(options, NullLoggerFactory.Instance, meter, "in_order_prefetch_delete", streamMem))
                {
                    await manager.InitializeAsync();
                    await manager.CacheTable.StopCleanupTask();
                    var client = manager.GetOrCreateClient("node1");
                    BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> TreeOptions() => new()
                    {
                        PageSizeBytes = PageSize,
                        UseByteBasedPageSizes = true,
                        UsePreviousPointers = true,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(mem),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(mem),
                        MemoryAllocator = mem
                    };
                    var plain = (LongTree)await client.GetOrCreateTree("plain", TreeOptions());
                    var prefetched = (LongTree)await client.GetOrCreateTree("prefetched", TreeOptions());
                    var plainInserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(plain);
                    var prefetchInserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(prefetched);
                    var model = new SortedDictionary<long, long>();

                    async Task Write(long[] keys, long[] values)
                    {
                        var (sorted, tags) = Sorted(keys);
                        await plainInserter.ApplyBatch(keys, (long[])values.Clone(), keys.Length, (int[])sorted.Clone(), (int[])tags.Clone(), new DeleteMutator(), keys.Length * 16);
                        await prefetchInserter.ApplyBatchWithLeafPrefetch(keys, (long[])values.Clone(), keys.Length, sorted, tags, new DeleteMutator(), keys.Length * 16);
                        for (int i = 0; i < keys.Length; i++)
                        {
                            if (values[i] == -1)
                            {
                                model.Remove(keys[i]);
                            }
                            else
                            {
                                model[keys[i]] = values[i];
                            }
                        }
                    }

                    long next = 0;
                    for (int b = 0; b < 600; b++)
                    {
                        var keys = Enumerable.Range(0, 5).Select(_ => next += 10).ToArray();
                        await Write(keys, keys.Select(k => k + 1).ToArray());
                    }
                    // The last leaf holds well over a small leaf
                    while ((await Leaves(prefetched))[^1].count < 16)
                    {
                        var keys = Enumerable.Range(0, 5).Select(_ => next += 10).ToArray();
                        await Write(keys, keys.Select(k => k + 1).ToArray());
                    }

                    // Updates, and the last leaf cut to five rows
                    var before = await Leaves(prefetched);
                    var lastLeaf = before[^1];
                    var lastKeys = model.Keys.Where(k => k >= lastLeaf.first).ToArray();
                    Assert.Equal(lastLeaf.count, lastKeys.Length);
                    var deletes = lastKeys.Skip(5).ToArray();
                    var updates = model.Keys.Where((k, i) => i % 37 == 0 && k < lastLeaf.first).ToArray();
                    var batchKeys = updates.Concat(deletes).Reverse().ToArray();
                    var batchValues = batchKeys.Select(k => k >= lastLeaf.first ? -1L : k + 7).ToArray();

                    // Spill after reading the leaves, so the batch runs cold
                    for (int i = 0; i < 64; i++)
                    {
                        await manager.CacheTable.ForceCleanup();
                    }
                    if (manager.SpillStoreForTests != null)
                    {
                        await manager.SpillStoreForTests.FlushAllAsync();
                    }
                    Assert.True(prefetched.m_stateClient.HasSpilledPages);
                    long missesBefore = prefetched.CacheMisses;
                    await Write(batchKeys, batchValues);
                    // The batch read spilled leaves back
                    Assert.True(prefetched.CacheMisses > missesBefore);

                    var a = await Leaves(plain);
                    var p = await Leaves(prefetched);
                    string summary = string.Join(", ", p.Select(l => $"{l.count}/{l.bytes}"));
                    Assert.Equal(a.Select(x => (x.count, x.bytes, x.first, x.last)), p.Select(x => (x.count, x.bytes, x.first, x.last)));
                    for (int i = 0; i < p.Count; i++)
                    {
                        Assert.True(p[i].bytes <= PageSize, summary);
                        Assert.Equal(i == 0 ? 0 : p[i - 1].id, p[i].previous);
                    }
                    if (inOrder)
                    {
                        // Five rows are under a third, the leaf stays
                        Assert.Equal(before.Count, p.Count);
                        Assert.Equal((5, lastLeaf.first), (p[^1].count, p[^1].first));
                    }
                    else
                    {
                        // Without the switch the small last leaf merges or borrows
                        Assert.NotEqual((5, lastLeaf.first), (p[^1].count, p[^1].first));
                    }

                    var rows = new List<(long, long)>();
                    using var iterator = prefetched.CreateIterator();
                    await iterator.SeekFirst();
                    await foreach (var page in iterator)
                    {
                        foreach (var kv in page)
                        {
                            rows.Add((kv.Key, kv.Value));
                        }
                    }
                    Assert.Equal(model.Select(x => (x.Key, x.Value)), rows);
                }
            }
            finally
            {
                try
                {
                    Directory.Delete(dir, true);
                }
                catch (IOException)
                {
                }
            }
        }
    }
}
