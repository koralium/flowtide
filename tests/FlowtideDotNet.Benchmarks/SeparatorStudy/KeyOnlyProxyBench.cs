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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Globalization;

namespace FlowtideDotNet.Benchmarks.SeparatorStudy
{
    /// <summary>
    /// The same rows, keyed on the whole row or the key.
    /// Key-only has the internal pages compact separators would give.
    /// Loaded with a large cache, probed through the given one.
    /// Pages are evicted between probe batches only, to 70% of cache.
    /// hold=internal keeps every internal page in the cache.
    /// Usage: --separator-proxy shape=whole|keyonly rows=N cache=PAGES lookups=N counts=on|off hold=none|internal dir=PATH
    /// </summary>
    internal static class KeyOnlyProxyBench
    {
        private const int Columns = 20;
        private const int BatchSize = 1000;

        private static long LeafVisits;

        private delegate ValueTask<int> Search(ColumnRowReference[] probe, int count);

        public static async Task<int> Run(string[] args)
        {
            string shape = Argument(args, "shape", "whole");
            int rows = int.Parse(Argument(args, "rows", "200000"), CultureInfo.InvariantCulture);
            int cache = int.Parse(Argument(args, "cache", "1000000"), CultureInfo.InvariantCulture);
            int lookups = int.Parse(Argument(args, "lookups", "200000"), CultureInfo.InvariantCulture);
            string directory = Argument(args, "dir", "./data/separator_proxy");
            // Off: timed without the fetch counters attached
            bool counts = Argument(args, "counts", "on") == "on";
            // A control: what a cache that keeps internal pages would read
            bool holdInternal = Argument(args, "hold", "none") == "internal";
            bool keyOnly = shape == "keyonly";

            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
            }
            var random = new Random(123);
            for (int i = 0; i < rows; i++)
            {
                columns[0].Add(new Int64Value(i));
                for (int c = 1; c < Columns; c++)
                {
                    if (c % 2 == 0)
                    {
                        columns[c].Add(new Int64Value(random.Next()));
                    }
                    else
                    {
                        columns[c].Add(new StringValue($"value-{c}-{random.Next(1000000)}"));
                    }
                }
            }
            var whole = new EventBatchData(columns);
            var keys = new EventBatchData([columns[0]]);

            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(directory, "pages") });

            // Loaded in the cache, then written: the load is not measured
            TreeCensus census;
            var loader = Manager(storage, directory, 1000000, new TreeDiagnosticsRecorder(), out var loadRecorder);
            bool loaded = false;
            try
            {
                await loader.InitializeAsync();
                var (upsert, _, commit, _) = await Open(loader, keyOnly, whole, keys);
                for (int i = 0; i < rows; i++)
                {
                    await upsert(i);
                }
                await commit();
                await loader.CheckpointAsync();
                census = (await loadRecorder!.TakeCensusAsync())[0];
                loaded = true;
            }
            finally
            {
                loader.Dispose();
                if (!loaded)
                {
                    whole.Dispose();
                }
            }

            var manager = Manager(storage, directory, cache, counts ? new TreeDiagnosticsRecorder() : null, out var measured);
            int foundRows = 0;
            var heldPages = new List<FlowtideDotNet.Storage.StateManager.Internal.ICacheObject>();
            try
            {
                await manager.InitializeAsync();
                // Evicted here between batches, not by the timer
                await manager.CacheTable.StopCleanupTask();
                var (_, search, _, hold) = await Open(manager, keyOnly, whole, keys);
                int held = holdInternal ? await hold(heldPages) : 0;
                foundRows = await Probe(manager, measured, search, shape + (holdInternal ? "+held" + held : ""), rows, cache, lookups, census);
            }
            finally
            {
                foreach (var page in heldPages)
                {
                    page.Return();
                }
                manager.Dispose();
                whole.Dispose();
            }
            return foundRows == ((lookups + BatchSize - 1) / BatchSize) * BatchSize ? 0 : 1;
        }

        private static async Task<int> Probe(StateManagerSync<object> manager, TreeDiagnosticsRecorder? measured, Search search, string shape, int rows, int cache, int lookups, TreeCensus census)
        {
            int warmRounds = Math.Max(1, lookups / BatchSize / 2);
            int rounds = (lookups + BatchSize - 1) / BatchSize;
            var probes = new ColumnRowReference[warmRounds + rounds][];
            try
            {
                Fill(probes, rows);
                return await Measure(manager, measured, search, shape, rows, cache, census, probes, warmRounds, rounds);
            }
            finally
            {
                foreach (var probe in probes)
                {
                    probe?[0].referenceBatch.Dispose();
                }
            }
        }

        // Probes of random keys, sorted as a join sends them.
        // The search reads probe i as row i of its batch.
        private static void Fill(ColumnRowReference[][] probes, int rows)
        {
            var probeRandom = new Random(456);
            var picks = new int[BatchSize];
            for (int r = 0; r < probes.Length; r++)
            {
                for (int k = 0; k < BatchSize; k++)
                {
                    picks[k] = probeRandom.Next(rows);
                }
                Array.Sort(picks);
                var column = new Column(GlobalMemoryManager.Instance);
                for (int k = 0; k < BatchSize; k++)
                {
                    column.Add(new Int64Value(picks[k]));
                }
                var batch = new EventBatchData([column]);
                var probe = new ColumnRowReference[BatchSize];
                for (int k = 0; k < BatchSize; k++)
                {
                    probe[k] = new ColumnRowReference() { referenceBatch = batch, RowIndex = k };
                }
                probes[r] = probe;
            }
        }

        private static async Task<int> Measure(StateManagerSync<object> manager, TreeDiagnosticsRecorder? measured, Search search, string shape, int rows, int cache, TreeCensus census, ColumnRowReference[][] probes, int warmRounds, int rounds)
        {
            int next = 0;
            int peakPages = 0;
            var watch = new Stopwatch();
            async ValueTask<int> Round()
            {
                watch.Start();
                int found = await search(probes[next++], BatchSize);
                watch.Stop();
                peakPages = Math.Max(peakPages, manager.CacheTable.Count);
                // Not timed. One pass trims to 70% of the cache size.
                for (int pass = 0; pass < 50 && manager.CacheTable.Count > cache; pass++)
                {
                    await manager.CacheTable.ForceCleanup();
                }
                return found;
            }
            // An unmeasured pass settles the cache and the compiled code
            for (int warm = 0; warm < warmRounds; warm++)
            {
                await Round();
            }
            measured?.ResetFetches();
            peakPages = 0;
            int foundRows = 0;
            long visitsBefore = LeafVisits;
            watch.Reset();
            for (int done = 0; done < rounds; done++)
            {
                foundRows += await Round();
            }
            double lookupSeconds = watch.Elapsed.TotalSeconds;
            int lookups = rounds * BatchSize;
            // What the cache really held when a batch started
            int pagesAfter = manager.CacheTable.Count;

            var culture = CultureInfo.InvariantCulture;
            var text = string.Create(culture, $"RESULT shape={shape} rows={rows} cache={cache} counts={(measured != null ? "on" : "off")} depth={census.WalkedDepth} leafPages={census.LeafPages} internalPages={census.InternalPages} lookupsPerSecond={lookups / lookupSeconds:F0} found={foundRows} leafVisits={LeafVisits - visitsBefore} peakPages={peakPages} pagesAtBatchStart={pagesAfter}");
            if (measured != null)
            {
                var fetches = measured.GetFetches()[0];
                text += string.Create(culture, $" directHits={fetches.DirectHits} leafShared={fetches.Leaf.SharedCacheHits} leafReads={fetches.Leaf.Reads} internalShared={fetches.Internal.SharedCacheHits} internalReads={fetches.Internal.Reads}");
            }
            Console.WriteLine(text);
            Console.Write(TreeCensusReport.Write([census]));
            return foundRows;
        }

        private static StateManagerSync<object> Manager(FileCachePersistentStorage storage, string directory, int cache, TreeDiagnosticsRecorder? recorder, out TreeDiagnosticsRecorder? used)
        {
            used = recorder;
            return new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = cache,
                MinCachePageCount = Math.Min(cache, 1000),
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(directory, "spill") },
                TreeDiagnostics = recorder
            }, NullLoggerFactory.Instance, new System.Diagnostics.Metrics.Meter("separator_proxy"), "separator_proxy", GlobalMemoryManager.Instance);
        }

        // Rents every internal page, the caller returns them
        private static async ValueTask<int> HoldInternalPages<K, V, TKeyContainer, TValueContainer>(IBPlusTree<K, V, TKeyContainer, TValueContainer> tree, List<FlowtideDotNet.Storage.StateManager.Internal.ICacheObject> held)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            var client = ((FlowtideDotNet.Storage.Tree.Internal.BPlusTree<K, V, TKeyContainer, TValueContainer>)tree).m_stateClient;
            var pending = new Queue<(long Id, int Depth)>();
            if (client.Metadata!.Depth > 0)
            {
                pending.Enqueue((client.Metadata.Root, client.Metadata.Depth));
            }
            while (pending.Count > 0)
            {
                var (id, depth) = pending.Dequeue();
                var node = (FlowtideDotNet.Storage.Tree.Internal.InternalNode<K, V, TKeyContainer>)(await client.GetValue(id))!;
                held.Add(node);
                for (int i = 0; depth > 1 && i < node.children.Count; i++)
                {
                    pending.Enqueue((node.children[i], depth - 1));
                }
            }
            return held.Count;
        }

        private static async Task<(Func<int, ValueTask> Upsert, Search Search, Func<ValueTask> Commit, Func<List<FlowtideDotNet.Storage.StateManager.Internal.ICacheObject>, ValueTask<int>> Hold)> Open(StateManagerSync<object> stateManager, bool keyOnly, EventBatchData whole, EventBatchData keys)
        {
            var client = stateManager.GetOrCreateClient("node1");
            if (keyOnly)
            {
                var tree = await client.GetOrCreateTree("rows", new BPlusTreeOptions<ColumnRowReference, ColumnRowReference, ColumnKeyStorageContainer, NormalizeValueStorage>()
                {
                    UseByteBasedPageSizes = true,
                    Comparer = new ColumnComparer(1),
                    KeySerializer = new ColumnStoreSerializer(1, GlobalMemoryManager.Instance),
                    // The whole row as value: leaves of the same size
                    ValueSerializer = new NormalizeValueSerializer(Enumerable.Range(0, Columns).ToList(), GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
                var searcher = tree.CreateBulkSearcher(new ColumnComparer(1));
                return (i => tree.Upsert(new ColumnRowReference() { referenceBatch = keys, RowIndex = i }, new ColumnRowReference() { referenceBatch = whole, RowIndex = i }),
                    (probe, count) => Find(searcher, probe, count), tree.Commit, held => HoldInternalPages(tree, held));
            }
            else
            {
                var tree = await client.GetOrCreateTree("rows", new BPlusTreeOptions<ColumnRowReference, ColumnRowReference, ColumnKeyStorageContainer, NormalizeValueStorage>()
                {
                    UseByteBasedPageSizes = true,
                    Comparer = new ColumnComparer(Columns),
                    KeySerializer = new ColumnStoreSerializer(Columns, GlobalMemoryManager.Instance),
                    // The key column as value, stored as key-only stores it
                    ValueSerializer = new NormalizeValueSerializer([0], GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
                // Probed on the key column, as a join does
                var searcher = tree.CreateBulkSearcher(new ColumnComparer(1));
                return (i => tree.Upsert(new ColumnRowReference() { referenceBatch = whole, RowIndex = i }, new ColumnRowReference() { referenceBatch = keys, RowIndex = i }),
                    (probe, count) => Find(searcher, probe, count), tree.Commit, held => HoldInternalPages(tree, held));
            }
        }

        private static async ValueTask<int> Find<V, TValueContainer>(IBplusTreeBulkSearch<ColumnRowReference, V, ColumnKeyStorageContainer, TValueContainer, ColumnComparer> searcher, ColumnRowReference[] probe, int count)
            where TValueContainer : IValueContainer<V>
        {
            int found = 0;
            await searcher.Start(probe, count);
            while (await searcher.MoveNextLeaf())
            {
                LeafVisits++;
                var results = searcher.CurrentResults;
                for (int r = 0; r < results.Count; r++)
                {
                    found += results[r].UpperBound >= 0 ? 1 : 0;
                }
            }
            return found;
        }

        private static string Argument(string[] args, string name, string fallback)
        {
            foreach (var arg in args)
            {
                if (arg.StartsWith(name + "=", StringComparison.Ordinal))
                {
                    return arg.Substring(name.Length + 1);
                }
            }
            return fallback;
        }
    }
}
