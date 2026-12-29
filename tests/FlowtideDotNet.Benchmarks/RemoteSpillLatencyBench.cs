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

using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.IO.Pipelines;

namespace FlowtideDotNet.Benchmarks;

/// <summary>
/// Reproduces Azure remote spill read latency bottlenecks with deterministic simulated RTT.
/// </summary>
public static class RemoteSpillLatencyBench
{
    public static async Task<int> Run(string[] args)
    {
        int readDelayMs = ParseIntArg(args, "--read-delay-ms", 25);
        int uploadDelayMs = ParseIntArg(args, "--upload-delay-ms", 15);
        int rowCount = ParseIntArg(args, "--rows", 1_000_000);
        int cachePages = ParseIntArg(args, "--cache-pages", 48);
        long localTargetBytes = ParseLongArg(args, "--local-target-mb", 4) * 1024L * 1024L;
        int remoteBlobBytes = ParseIntArg(args, "--remote-blob-kb", 512) * 1024;
        int lookupKeysCount = ParseIntArg(args, "--lookup-keys", 2_000);
        long? readCacheBytes = HasArg(args, "--read-cache-mb")
            ? ParseLongArg(args, "--read-cache-mb", 0) * 1024L * 1024L
            : null;
        int bandwidthMBs = ParseIntArg(args, "--bandwidth-mbs", 100);

        Console.WriteLine($"[RemoteSpillBench] readDelay={readDelayMs}ms uploadDelay={uploadDelayMs}ms bw={bandwidthMBs}MB/s rows={rowCount:N0} cachePages={cachePages} localTarget={localTargetBytes / (1024 * 1024)}MiB remoteBlob={remoteBlobBytes / 1024}KiB readCache={(readCacheBytes.HasValue ? $"{readCacheBytes.Value / (1024 * 1024)}MiB" : "auto")}");

        await RunSkewedHotColdScenario(readDelayMs, uploadDelayMs, bandwidthMBs, rowCount, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes, lookupKeysCount);
        await RunLocalHotRetentionScenario(readDelayMs, uploadDelayMs, bandwidthMBs, rowCount, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes, lookupKeysCount);
        await RunRepeatedRemoteLookupScenario(readDelayMs, uploadDelayMs, bandwidthMBs, rowCount, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes, lookupKeysCount);
        await RunBackgroundCommitOverlapScenario(readDelayMs, uploadDelayMs, bandwidthMBs, rowCount, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes, lookupKeysCount);
        await RunPointLookupScenario(readDelayMs, uploadDelayMs, bandwidthMBs, rowCount, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes, Math.Min(200, lookupKeysCount));

        return 0;
    }

    private static async Task RunSkewedHotColdScenario(
        int readDelayMs,
        int uploadDelayMs,
        int bandwidthMBs,
        int rowCount,
        int cachePages,
        long localTargetBytes,
        int remoteBlobBytes,
        long? readCacheBytes,
        int lookupKeysCount)
    {
        Console.WriteLine("\n=== Scenario 1: Skewed Hot/Cold Workload Under Ongoing Soft Offload (tests read-recency + local retention) ===");
        using var env = await BenchEnv.CreateAsync("s1-skewed", readDelayMs, uploadDelayMs, bandwidthMBs, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes);
        await env.LoadRowsAsync(rowCount);
        await env.WaitForRemoteOffloadAsync();
        env.PrintStorageState("After initial load + offload");

        // Hot range: first 10% of key space (~100k rows ≈ 2 MiB, fits easily inside 4 MiB local target).
        int hotLimit = Math.Max(1, rowCount / 10);
        var rng = new Random(101);
        long[] hotKeys = new long[lookupKeysCount];
        for (int i = 0; i < hotKeys.Length; i++)
        {
            hotKeys[i] = rng.NextInt64(0, hotLimit);
        }

        // Cold update batches to keep triggering soft offload sweeps between hot read rounds.
        const int coldUpdateCount = 60_000;
        var searcher = env.Tree.CreateBulkSearcher(new PrimitiveListComparer<long>());

        for (int round = 1; round <= 4; round++)
        {
            // Mutate cold range (upper 80% of keys) to generate new local spill above localTargetBytes.
            long coldStart = hotLimit + ((long)(round - 1) * coldUpdateCount) % (rowCount - hotLimit - coldUpdateCount);
            await env.BulkUpsertRangeAsync(coldStart, coldUpdateCount, round * 1_000_000L);
            await env.WaitForRemoteOffloadAsync();

            var snap = env.ResetCounters();
            var sw = Stopwatch.StartNew();
            int found = await RunBulkSearchAsync(searcher, hotKeys);
            sw.Stop();
            var stats = env.CaptureStats(snap, sw.Elapsed);
            Console.WriteLine($"  Round {round} hot BulkSearch ({found:N0} rows): {stats.Format(found)}");
        }
    }

    private static async Task RunLocalHotRetentionScenario(
        int readDelayMs,
        int uploadDelayMs,
        int bandwidthMBs,
        int rowCount,
        int cachePages,
        long localTargetBytes,
        int remoteBlobBytes,
        long? readCacheBytes,
        int lookupKeysCount)
    {
        Console.WriteLine("\n=== Scenario 1b: Hot Keys Starting on Local SSD Under Cold-Write Soft Offload (CLOCK read-recency) ===");
        using var env = await BenchEnv.CreateAsync("s1b-clock", readDelayMs, uploadDelayMs, bandwidthMBs, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes);
        await env.LoadRowsAsync(rowCount);
        await env.WaitForRemoteOffloadAsync();

        // Write a hot 10% range last so its tiles start resident on local SSD before cold writes trigger offload sweeps.
        int hotStart = rowCount - Math.Max(1, rowCount / 10);
        await env.BulkUpsertRangeAsync(hotStart, rowCount - hotStart, 9_000_000L);
        await env.WaitForRemoteOffloadAsync();
        env.PrintStorageState("After hot tail write");

        var rng = new Random(102);
        long[] hotKeys = new long[lookupKeysCount];
        for (int i = 0; i < hotKeys.Length; i++)
        {
            hotKeys[i] = rng.NextInt64(hotStart, rowCount);
        }

        const int coldUpdateCount = 120_000;
        var searcher = env.Tree.CreateBulkSearcher(new PrimitiveListComparer<long>());

        for (int round = 1; round <= 4; round++)
        {
            // Probe hot range first (marks hot tiles recently read on local SSD).
            var snap = env.ResetCounters();
            var sw = Stopwatch.StartNew();
            int found = await RunBulkSearchAsync(searcher, hotKeys);
            sw.Stop();
            var stats = env.CaptureStats(snap, sw.Elapsed);
            Console.WriteLine($"  Round {round} hot BulkSearch ({found:N0} rows): {stats.Format(found)}");

            // Now push >2 MiB of cold updates to force soft offload sweeps across local tiles.
            long coldStart = ((long)(round - 1) * coldUpdateCount) % (hotStart - coldUpdateCount);
            await env.BulkUpsertRangeAsync(coldStart, coldUpdateCount, round * 2_000_000L);
            await env.WaitForRemoteOffloadAsync();
        }
    }

    private static async Task RunRepeatedRemoteLookupScenario(
        int readDelayMs,
        int uploadDelayMs,
        int bandwidthMBs,
        int rowCount,
        int cachePages,
        long localTargetBytes,
        int remoteBlobBytes,
        long? readCacheBytes,
        int lookupKeysCount)
    {
        Console.WriteLine("\n=== Scenario 2: Repeated BulkSearch on Same Remote-Spilled Keys (tests local promotion / sticky Azure reads) ===");
        using var env = await BenchEnv.CreateAsync("s2-repeated", readDelayMs, uploadDelayMs, bandwidthMBs, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes);
        await env.LoadRowsAsync(rowCount);
        await env.WaitForRemoteOffloadAsync();
        env.PrintStorageState("After initial load + offload");

        // Pick keys spread across the full tree so ~75%+ reside on remote spill and exceed RAM cache (48 pages).
        var rng = new Random(202);
        long[] keys = new long[lookupKeysCount];
        for (int i = 0; i < keys.Length; i++)
        {
            keys[i] = rng.NextInt64(0, rowCount);
        }

        var searcher = env.Tree.CreateBulkSearcher(new PrimitiveListComparer<long>());
        for (int round = 1; round <= 3; round++)
        {
            var snap = env.ResetCounters();
            var sw = Stopwatch.StartNew();
            int found = await RunBulkSearchAsync(searcher, keys);
            sw.Stop();
            var stats = env.CaptureStats(snap, sw.Elapsed);
            Console.WriteLine($"  Round {round} BulkSearch ({found:N0} rows): {stats.Format(found)}");
        }
    }

    private static async Task RunBackgroundCommitOverlapScenario(
        int readDelayMs,
        int uploadDelayMs,
        int bandwidthMBs,
        int rowCount,
        int cachePages,
        long localTargetBytes,
        int remoteBlobBytes,
        long? readCacheBytes,
        int lookupKeysCount)
    {
        Console.WriteLine("\n=== Scenario 3: Foreground BulkSearch Before vs During Active Background Commit + Commit Walk ===");
        using var env = await BenchEnv.CreateAsync("s3-commit", readDelayMs, uploadDelayMs, bandwidthMBs, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes);
        await env.LoadRowsAsync(rowCount);
        await env.WaitForRemoteOffloadAsync();
        env.PrintStorageState("After initial load + offload");

        var rng = new Random(303);
        long[] keysA = new long[lookupKeysCount];
        long[] keysB = new long[lookupKeysCount];
        for (int i = 0; i < lookupKeysCount; i++)
        {
            keysA[i] = rng.NextInt64(0, rowCount);
            keysB[i] = rng.NextInt64(0, rowCount);
        }

        var searcher = env.Tree.CreateBulkSearcher(new PrimitiveListComparer<long>());

        // Baseline BEFORE commit (m_generation == null -> batch prefetch enabled).
        {
            var snap = env.ResetCounters();
            var sw = Stopwatch.StartNew();
            int found = await RunBulkSearchAsync(searcher, keysA);
            sw.Stop();
            var stats = env.CaptureStats(snap, sw.Elapsed);
            Console.WriteLine($"  BEFORE Commit BulkSearch ({found:N0} rows): {stats.Format(found)}");
        }

        // Start background commit and pause the walk on its first page so foreground BulkSearch is guaranteed to overlap it.
        var walkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var walkRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int walkPaused = 0;
        env.Manager.PageWriteHookForTests = (_, _) =>
        {
            if (Interlocked.Exchange(ref walkPaused, 1) == 0)
            {
                walkEntered.TrySetResult();
                return walkRelease.Task;
            }
            return Task.CompletedTask;
        };

        var commitSnap = env.ResetCounters();
        var commitSw = Stopwatch.StartNew();
        try
        {
            await env.Tree.Commit();
            await walkEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Run foreground BulkSearch while the background commit generation is actively held open.
            var fgSnap = env.ResetCounters();
            var fgSw = Stopwatch.StartNew();
            int found = await RunBulkSearchAsync(searcher, keysB);
            fgSw.Stop();
            var fgStats = env.CaptureStats(fgSnap, fgSw.Elapsed);
            Console.WriteLine($"  DURING Commit BulkSearch ({found:N0} rows): {fgStats.Format(found)}");
        }
        finally
        {
            walkRelease.TrySetResult();
            env.Manager.PageWriteHookForTests = null;
        }

        // Wait for CheckpointAsync to drain the background commit walk.
        await env.Manager.CheckpointAsync();
        commitSw.Stop();
        var commitStats = env.CaptureStats(commitSnap, commitSw.Elapsed);
        Console.WriteLine($"  TOTAL Commit+Checkpoint (incl. fg overlap): elapsed={commitSw.Elapsed.TotalSeconds:F2}s remoteGETs={commitStats.RemoteGets} remoteMB={commitStats.RemoteReadBytes / (1024.0 * 1024.0):F2}");
    }

    private static async Task RunPointLookupScenario(
        int readDelayMs,
        int uploadDelayMs,
        int bandwidthMBs,
        int rowCount,
        int cachePages,
        long localTargetBytes,
        int remoteBlobBytes,
        long? readCacheBytes,
        int pointKeyCount)
    {
        Console.WriteLine("\n=== Scenario 4: Single-Key Point Lookups (Iterator.Seek) on Remote-Spilled Pages ===");
        using var env = await BenchEnv.CreateAsync("s4-point", readDelayMs, uploadDelayMs, bandwidthMBs, cachePages, localTargetBytes, remoteBlobBytes, readCacheBytes);
        await env.LoadRowsAsync(rowCount);
        await env.WaitForRemoteOffloadAsync();
        env.PrintStorageState("After initial load + offload");

        var rng = new Random(404);
        long[] keys = new long[pointKeyCount];
        for (int i = 0; i < keys.Length; i++)
        {
            keys[i] = rng.NextInt64(0, rowCount);
        }

        var comparer = new PrimitiveListComparer<long>();
        using var iterator = env.Tree.CreateIterator();

        for (int round = 1; round <= 2; round++)
        {
            var snap = env.ResetCounters();
            var sw = Stopwatch.StartNew();
            int found = 0;
            for (int i = 0; i < keys.Length; i++)
            {
                await iterator.Seek(keys[i], comparer);
                await foreach (var _ in iterator)
                {
                    found++;
                    break;
                }
            }
            sw.Stop();
            var stats = env.CaptureStats(snap, sw.Elapsed);
            Console.WriteLine($"  Round {round} Iterator.Seek ({found:N0} rows): {stats.Format(found)}");
        }
    }

    private static async Task<int> RunBulkSearchAsync(
        IBplusTreeBulkSearch<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>, PrimitiveListComparer<long>> searcher,
        long[] keys)
    {
        await searcher.Start(keys, keys.Length);
        int found = 0;
        while (await searcher.MoveNextLeaf())
        {
            var res = searcher.CurrentResults;
            for (int i = 0; i < res.Count; i++)
            {
                if (res[i].Found)
                {
                    found++;
                }
            }
        }
        return found;
    }

    private static bool HasArg(string[] args, string name)
    {
        for (int i = 0; i < args.Length - 1; i++)
        {
            if (args[i] == name)
            {
                return true;
            }
        }
        return false;
    }

    private static int ParseIntArg(string[] args, string name, int defaultValue)
    {
        for (int i = 0; i < args.Length - 1; i++)
        {
            if (args[i] == name && int.TryParse(args[i + 1], out int v))
            {
                return v;
            }
        }
        return defaultValue;
    }

    private static long ParseLongArg(string[] args, string name, long defaultValue)
    {
        for (int i = 0; i < args.Length - 1; i++)
        {
            if (args[i] == name && long.TryParse(args[i + 1], out long v))
            {
                return v;
            }
        }
        return defaultValue;
    }

    private readonly record struct MetricSnapshot(
        long RemoteGets,
        long RemoteReadBytes,
        long RemoteWholeBlobReads,
        long RemoteUploads,
        double TempReadMsSum,
        long TempReadCount);

    private readonly record struct PhaseStats(
        TimeSpan Elapsed,
        long RemoteGets,
        long RemoteReadBytes,
        long RemoteWholeBlobReads,
        long RemoteUploads,
        double TempReadMsSum,
        long TempReadCount)
    {
        public string Format(int rows)
        {
            double secs = Math.Max(0.0001, Elapsed.TotalSeconds);
            double rowsPerSec = rows / secs;
            double msSumRate = TempReadMsSum / secs;
            double avgReadMs = TempReadCount > 0 ? TempReadMsSum / TempReadCount : 0;
            long totalGets = RemoteGets + RemoteWholeBlobReads;
            double avgGetKiB = totalGets > 0 ? (RemoteReadBytes / 1024.0) / totalGets : 0;
            return $"{rowsPerSec,8:N0} rows/s | elapsed={secs:F2}s | remoteGETs={totalGets,4} (range={RemoteGets},blob={RemoteWholeBlobReads}, avg={avgGetKiB:F1}KiB) | tempReadSumRate={msSumRate:F0}ms/s avgTempRead={avgReadMs:F2}ms (n={TempReadCount})";
        }
    }

    private sealed class BenchEnv : IDisposable
    {
        private readonly string _dir;
        private readonly ReservoirPersistentStorage _reservoir;
        private readonly Meter _meter;
        private readonly MeterListener _listener;
        private readonly DelayedRemoteProvider _remoteProvider;
        private readonly long _localTargetBytes;

        private long _tempReadCount;
        private long _tempReadMsMicros;
        private long _lastLocalBytes;
        private long _lastRemoteBytes;

        public StateManagerSync<StateManagerMetadata> Manager { get; }
        public BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> Tree { get; }

        private BenchEnv(
            string dir,
            ReservoirPersistentStorage reservoir,
            Meter meter,
            MeterListener listener,
            DelayedRemoteProvider remoteProvider,
            long localTargetBytes,
            StateManagerSync<StateManagerMetadata> manager,
            BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> tree)
        {
            _dir = dir;
            _reservoir = reservoir;
            _meter = meter;
            _listener = listener;
            _remoteProvider = remoteProvider;
            _localTargetBytes = localTargetBytes;
            Manager = manager;
            Tree = tree;
        }

        public static async Task<BenchEnv> CreateAsync(
            string name,
            int readDelayMs,
            int uploadDelayMs,
            int bandwidthMBs,
            int cachePages,
            long localTargetBytes,
            int remoteBlobBytes,
            long? readCacheBytes)
        {
            string dir = Path.Combine(Path.GetTempPath(), "flowtide-remote-spill-bench", $"{name}-{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);

            var reservoir = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            var remoteProvider = new DelayedRemoteProvider(readDelayMs, uploadDelayMs, bandwidthMBs);
            var meterName = $"remote-spill-bench-{Guid.NewGuid():N}";
            var meter = new Meter(meterName);

            long tempReadCount = 0;
            long tempReadMsMicros = 0;
            long lastLocalBytes = 0;
            long lastRemoteBytes = 0;
            BenchEnv? holder = null;

            var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == meterName)
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<float>((inst, val, tags, state) =>
            {
                if (inst.Name == "flowtide_temporary_read_ms")
                {
                    if (holder != null)
                    {
                        Interlocked.Increment(ref holder._tempReadCount);
                        Interlocked.Add(ref holder._tempReadMsMicros, (long)(val * 1000.0));
                    }
                    else
                    {
                        Interlocked.Increment(ref tempReadCount);
                        Interlocked.Add(ref tempReadMsMicros, (long)(val * 1000.0));
                    }
                }
            });
            listener.SetMeasurementEventCallback<long>((inst, val, tags, state) =>
            {
                if (inst.Name == "flowtide_spill_local_bytes")
                {
                    if (holder != null) Volatile.Write(ref holder._lastLocalBytes, val);
                    else Volatile.Write(ref lastLocalBytes, val);
                }
                else if (inst.Name == "flowtide_spill_remote_bytes")
                {
                    if (holder != null) Volatile.Write(ref holder._lastRemoteBytes, val);
                    else Volatile.Write(ref lastRemoteBytes, val);
                }
            });
            listener.Start();

            var options = new StateManagerOptions
            {
                PersistentStorage = reservoir,
                BackgroundCommit = true,
                CachePageCount = cachePages,
                MinCachePageCount = Math.Max(16, cachePages / 2),
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = dir },
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    LocalDirectory = Path.Combine(dir, "spill"),
                    LocalOffloadTargetBytes = localTargetBytes,
                    RemoteStorageProvider = remoteProvider,
                    RemoteBlobTargetBytesForTests = remoteBlobBytes,
                    RemoteReadCacheBytes = readCacheBytes
                }
            };

            var manager = new StateManagerSync<StateManagerMetadata>(
                options,
                NullLoggerFactory.Instance,
                meter,
                name,
                GlobalMemoryManager.Instance);
            await manager.InitializeAsync();

            var client = manager.GetOrCreateClient("bench_op");
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                await client.GetOrCreateTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                    "tree",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = 32 * 1024,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            var env = new BenchEnv(dir, reservoir, meter, listener, remoteProvider, localTargetBytes, manager, tree);
            env._tempReadCount = tempReadCount;
            env._tempReadMsMicros = tempReadMsMicros;
            env._lastLocalBytes = lastLocalBytes;
            env._lastRemoteBytes = lastRemoteBytes;
            holder = env;
            return env;
        }

        private struct UpsertMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 8 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        public async Task LoadRowsAsync(int rowCount)
        {
            const int batchSize = 10_000;
            var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(Tree);
            long[] keys = new long[batchSize];
            long[] vals = new long[batchSize];

            // Disable upload delay during bulk setup so setup finishes quickly; enable afterward.
            _remoteProvider.DelayEnabled = false;
            try
            {
                for (int offset = 0; offset < rowCount; offset += batchSize)
                {
                    int n = Math.Min(batchSize, rowCount - offset);
                    for (int i = 0; i < n; i++)
                    {
                        long k = offset + i;
                        keys[i] = k;
                        vals[i] = k * 17;
                    }
                    await inserter.ApplyBatch(keys, vals, n, new UpsertMutator(), n * 8);
                }
            }
            finally
            {
                _remoteProvider.DelayEnabled = true;
            }
        }

        public async Task BulkUpsertRangeAsync(long startKey, int count, long valBase)
        {
            const int batchSize = 10_000;
            var inserter = new BPlusTreeBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(Tree);
            long[] keys = new long[batchSize];
            long[] vals = new long[batchSize];

            for (int offset = 0; offset < count; offset += batchSize)
            {
                int n = Math.Min(batchSize, count - offset);
                for (int i = 0; i < n; i++)
                {
                    keys[i] = startKey + offset + i;
                    vals[i] = valBase + offset + i;
                }
                await inserter.ApplyBatch(keys, vals, n, new UpsertMutator(), n * 8);
            }
        }

        public async Task WaitForRemoteOffloadAsync()
        {
            // Wait for background proactive remote offload to settle below the configured local target.
            long prevRemote = -1;
            int stableTicks = 0;
            bool settled = false;
            for (int i = 0; i < 60; i++)
            {
                _listener.RecordObservableInstruments();
                long local = Volatile.Read(ref _lastLocalBytes);
                long remote = Volatile.Read(ref _lastRemoteBytes);
                if (remote > 0 && remote == prevRemote && local <= _localTargetBytes)
                {
                    if (++stableTicks >= 3)
                    {
                        settled = true;
                        break;
                    }
                }
                else
                {
                    stableTicks = 0;
                }
                prevRemote = remote;
                await Task.Delay(50);
            }
            if (!settled)
            {
                _listener.RecordObservableInstruments();
                long local = Volatile.Read(ref _lastLocalBytes);
                long remote = Volatile.Read(ref _lastRemoteBytes);
                if (local > _localTargetBytes)
                {
                    Console.WriteLine($"  [WaitForRemoteOffloadAsync] timed out with local={local / (1024.0 * 1024.0):F2}MiB > target={_localTargetBytes / (1024.0 * 1024.0):F2}MiB remote={remote / (1024.0 * 1024.0):F2}MiB");
                }
            }
        }

        public void PrintStorageState(string label)
        {
            _listener.RecordObservableInstruments();
            long local = Volatile.Read(ref _lastLocalBytes);
            long remote = Volatile.Read(ref _lastRemoteBytes);
            Console.WriteLine($"  [{label}] localSpill={local / (1024.0 * 1024.0):F2}MiB remoteSpill={remote / (1024.0 * 1024.0):F2}MiB uploads={_remoteProvider.UploadCalls}");
        }

        public MetricSnapshot ResetCounters()
        {
            return new MetricSnapshot(
                _remoteProvider.ReadRangeCalls,
                _remoteProvider.ReadRangeBytes,
                _remoteProvider.ReadWholeBlobCalls,
                _remoteProvider.UploadCalls,
                Interlocked.Read(ref _tempReadMsMicros) / 1000.0,
                Interlocked.Read(ref _tempReadCount));
        }

        public PhaseStats CaptureStats(MetricSnapshot start, TimeSpan elapsed)
        {
            return new PhaseStats(
                elapsed,
                _remoteProvider.ReadRangeCalls - start.RemoteGets,
                _remoteProvider.ReadRangeBytes - start.RemoteReadBytes,
                _remoteProvider.ReadWholeBlobCalls - start.RemoteWholeBlobReads,
                _remoteProvider.UploadCalls - start.RemoteUploads,
                (Interlocked.Read(ref _tempReadMsMicros) / 1000.0) - start.TempReadMsSum,
                Interlocked.Read(ref _tempReadCount) - start.TempReadCount);
        }

        public void Dispose()
        {
            _listener.Dispose();
            Manager.Dispose();
            _reservoir.Dispose();
            _meter.Dispose();
            try
            {
                if (Directory.Exists(_dir))
                {
                    Directory.Delete(_dir, recursive: true);
                }
            }
            catch
            {
            }
        }
    }

    private sealed class DelayedRemoteProvider : MemoryFileProvider
    {
        private readonly int _readDelayMs;
        private readonly int _uploadDelayMs;
        private readonly int _bandwidthMBs;
        private long _readRangeCalls;
        private long _readRangeBytes;
        private long _readWholeBlobCalls;
        private long _uploadCalls;

        public volatile bool DelayEnabled = true;

        public long ReadRangeCalls => Interlocked.Read(ref _readRangeCalls);
        public long ReadRangeBytes => Interlocked.Read(ref _readRangeBytes);
        public long ReadWholeBlobCalls => Interlocked.Read(ref _readWholeBlobCalls);
        public long UploadCalls => Interlocked.Read(ref _uploadCalls);

        public DelayedRemoteProvider(int readDelayMs, int uploadDelayMs, int bandwidthMBs)
        {
            _readDelayMs = readDelayMs;
            _uploadDelayMs = uploadDelayMs;
            _bandwidthMBs = bandwidthMBs;
        }

        private int ComputeReadDelayMs(int bytes)
        {
            int bwMs = _bandwidthMBs > 0 ? (int)((bytes * 1000L) / (_bandwidthMBs * 1024L * 1024L)) : 0;
            return _readDelayMs + bwMs;
        }

        public override async ValueTask ReadDataFileRangeAsync(
            ulong fileId,
            long offset,
            Memory<byte> destination,
            CancellationToken cancellationToken = default)
        {
            if (DelayEnabled)
            {
                int delay = ComputeReadDelayMs(destination.Length);
                if (delay > 0)
                {
                    await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                }
            }
            Interlocked.Increment(ref _readRangeCalls);
            Interlocked.Add(ref _readRangeBytes, destination.Length);
            await base.ReadDataFileRangeAsync(fileId, offset, destination, cancellationToken).ConfigureAwait(false);
        }

        public override async Task<PipeReader> ReadDataFileAsync(ulong fileId, int fileSize, CancellationToken cancellationToken = default)
        {
            if (DelayEnabled)
            {
                int delay = ComputeReadDelayMs(fileSize);
                if (delay > 0)
                {
                    await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                }
            }
            Interlocked.Increment(ref _readWholeBlobCalls);
            Interlocked.Add(ref _readRangeBytes, fileSize);
            return await base.ReadDataFileAsync(fileId, fileSize, cancellationToken).ConfigureAwait(false);
        }

        public override async Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundle, PipeReader data, CancellationToken cancellationToken = default)
        {
            if (DelayEnabled && _uploadDelayMs > 0)
            {
                await Task.Delay(_uploadDelayMs, cancellationToken).ConfigureAwait(false);
            }
            Interlocked.Increment(ref _uploadCalls);
            await base.WriteDataFileAsync(fileId, crc64, size, isBundle, data, cancellationToken).ConfigureAwait(false);
        }
    }
}
