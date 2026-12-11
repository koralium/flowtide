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

using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Benchmarks.Write
{
    /// <summary>
    /// CLI benchmark reproducing ColumnGroupedWriteOperator B-epsilon DirectLeafFallback and low cache hit rate (--sink-bepsilon).
    /// </summary>
    internal static class SinkBEpsilonBench
    {
        private const string Usage =
            "Usage: --sink-bepsilon " +
            "[--rows 3000000] [--cols 16] [--payload-bytes 24] [--cache-pages 1500] " +
            "[--batch-size 4096] [--window 500000] [--staged-mb 0] [--min-swap-mb 32] " +
            "[--l1-flush-mb 0] [--max-group-mb 0] [--root-wait-ms -1] [--upper-lock 1] [--chunk-delay-ms 0] [--sample-ms 0] [--prepop-rows 0] [--skip-upload 0] [--timeout-sec 600] [--seed 42]\n" +
            "  --chunk-delay-ms N : drainer sleeps N ms per chunk while holding the L1 lock (only until ingest completes),\n" +
            "                       simulating slow leaf writes so root-flush stalls on the foreground become visible.\n" +
            "  --sample-ms N      : print live ingest/drain telemetry every N ms while ingest is running (e.g. 1000).\n" +
            "  --prepop-rows N    : pre-populate m_tree with N sorted evenly-spaced rows + watermark before timed random ingest.\n" +
            "  --skip-upload 0|1  : skip enumerating UploadChanges (useful when focusing on ingest/drain).";

        private sealed class Options
        {
            public long Rows { get; set; } = 3_000_000;
            public int Cols { get; set; } = 16;
            public int PayloadBytes { get; set; } = 24;
            public int CachePages { get; set; } = 1_500;
            public int BatchSize { get; set; } = 4_096;
            public long WindowRows { get; set; } = 500_000;
            public int StagedMb { get; set; } = 0;
            public int MinSwapMb { get; set; } = 32;
            public int L1FlushMb { get; set; } = 0;
            public int MaxGroupMb { get; set; } = 0;
            public int RootWaitMs { get; set; } = -1;
            public bool UpperLock { get; set; } = true;
            public int ChunkDelayMs { get; set; }
            public int SampleMs { get; set; }
            public long PrepopRows { get; set; }
            public bool SkipUpload { get; set; }
            public bool ForceTopLevel { get; set; }
            public long BurstRows { get; set; }
            public long TrickleRps { get; set; }
            public bool SplitKeyspace { get; set; }
            public int TimeoutSec { get; set; } = 600;
            public long Seed { get; set; } = 42;

            public static Options Parse(string[] args)
            {
                var opt = new Options();
                for (int i = 1; i < args.Length; i++)
                {
                    string arg = args[i];
                    if (arg == "--help" || arg == "-h")
                    {
                        throw new ArgumentException(Usage);
                    }
                    if (i + 1 >= args.Length)
                    {
                        throw new ArgumentException($"Missing value for {arg}");
                    }
                    string val = args[++i];
                    switch (arg)
                    {
                        case "--rows": opt.Rows = long.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--cols": opt.Cols = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--payload-bytes": opt.PayloadBytes = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--cache-pages": opt.CachePages = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--batch-size": opt.BatchSize = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--window": opt.WindowRows = long.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--staged-mb": opt.StagedMb = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--min-swap-mb": opt.MinSwapMb = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--l1-flush-mb": opt.L1FlushMb = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--max-group-mb": opt.MaxGroupMb = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--root-wait-ms": opt.RootWaitMs = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--upper-lock": opt.UpperLock = int.Parse(val, CultureInfo.InvariantCulture) != 0; break;
                        case "--chunk-delay-ms": opt.ChunkDelayMs = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--sample-ms": opt.SampleMs = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--prepop-rows": opt.PrepopRows = long.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--skip-upload": opt.SkipUpload = int.Parse(val, CultureInfo.InvariantCulture) != 0; break;
                        case "--force-top-level": opt.ForceTopLevel = int.Parse(val, CultureInfo.InvariantCulture) != 0; break;
                        case "--burst-rows": opt.BurstRows = long.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--trickle-rps": opt.TrickleRps = long.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--split-keyspace": opt.SplitKeyspace = int.Parse(val, CultureInfo.InvariantCulture) != 0; break;
                        case "--timeout-sec": opt.TimeoutSec = int.Parse(val, CultureInfo.InvariantCulture); break;
                        case "--seed": opt.Seed = long.Parse(val, CultureInfo.InvariantCulture); break;
                        default: throw new ArgumentException($"Unknown option '{arg}'.\n{Usage}");
                    }
                }
                if (opt.Rows <= 0) throw new ArgumentException("--rows must be >= 1.");
                if (opt.Cols <= 0) throw new ArgumentException("--cols must be >= 1.");
                if (opt.PayloadBytes < 0) throw new ArgumentException("--payload-bytes must be >= 0.");
                if (opt.CachePages <= 0) throw new ArgumentException("--cache-pages must be >= 1.");
                if (opt.BatchSize <= 0) throw new ArgumentException("--batch-size must be >= 1.");
                if (opt.WindowRows <= 0) throw new ArgumentException("--window must be >= 1.");
                if (opt.StagedMb < 0) throw new ArgumentException("--staged-mb must be >= 0.");
                if (opt.MinSwapMb <= 0) throw new ArgumentException("--min-swap-mb must be >= 1.");
                if (opt.L1FlushMb < 0) throw new ArgumentException("--l1-flush-mb must be >= 0.");
                if (opt.MaxGroupMb < 0) throw new ArgumentException("--max-group-mb must be >= 0.");
                if (opt.RootWaitMs < -1) throw new ArgumentException("--root-wait-ms must be >= -1.");
                if (opt.ChunkDelayMs < 0) throw new ArgumentException("--chunk-delay-ms must be >= 0.");
                if (opt.TimeoutSec <= 0) throw new ArgumentException("--timeout-sec must be >= 1.");
                return opt;
            }
        }

        private sealed class BenchSource : ReadBaseOperator
        {
            private readonly Options _opt;
            private readonly byte[][] _stringPool;
            private readonly TaskCompletionSource _ingestDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly Task _prepopGate;
            public long StartTs;
            public long GenTicks;

            public BenchSource(Options opt, Task prepopGate)
                : base(new DataflowBlockOptions { BoundedCapacity = 16 })
            {
                _opt = opt;
                _prepopGate = prepopGate;
                _stringPool = PrebuildStringPool(opt.PayloadBytes);
            }

            public override string DisplayName => "BenchSource";
            public Task IngestDone => _ingestDone.Task;

            public override Task DeleteAsync() => Task.CompletedTask;
            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
            protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string> { "src" });
            protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;

            protected override Task SendInitial(IngressOutput<StreamEventBatch> output)
            {
                _ = RunTask(ProduceAsync, taskCreationOptions: TaskCreationOptions.LongRunning);
                return Task.CompletedTask;
            }

            private async Task ProduceAsync(IngressOutput<StreamEventBatch> output, object? state)
            {
                ulong rngState = (ulong)_opt.Seed;

                await output.EnterCheckpointLock();
                try
                {
                    if (_opt.PrepopRows > 0)
                    {
                        long prepopSent = 0;
                        long step = Math.Max(1L, long.MaxValue / (_opt.PrepopRows + 1));
                        while (prepopSent < _opt.PrepopRows && !output.CancellationToken.IsCancellationRequested)
                        {
                            int count = (int)Math.Min(_opt.BatchSize, _opt.PrepopRows - prepopSent);
                            var columns = new IColumn[_opt.Cols];
                            for (int c = 0; c < _opt.Cols; c++)
                            {
                                columns[c] = Column.Create(MemoryAllocator);
                            }
                            var weights = new PrimitiveList<int>(MemoryAllocator, count);
                            var iterations = new PrimitiveList<uint>(MemoryAllocator, count);

                            for (int i = 0; i < count; i++)
                            {
                                long seq = prepopSent + i + 1;
                                long pk = seq * step;
                                ulong z = (ulong)seq * 0x9E3779B97F4A7C15UL;
                                columns[0].Add(new Int64Value(pk));
                                for (int c = 1; c < _opt.Cols; c++)
                                {
                                    if ((c & 1) == 1)
                                    {
                                        columns[c].Add(new StringValue(_stringPool[(int)((z >> ((c % 5) * 8)) & 1023)]));
                                    }
                                    else
                                    {
                                        columns[c].Add(new Int64Value((long)(z ^ (ulong)(c * 31))));
                                    }
                                }
                                weights.Add(1);
                                iterations.Add(0);
                            }
                            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(columns)));
                            await output.SendAsync(batch);
                            prepopSent += count;
                        }
                        await output.SendWatermark(new Watermark("src", LongWatermarkValue.Create(1)));
                        await _prepopGate.WaitAsync(output.CancellationToken);
                    }

                    StartTs = Stopwatch.GetTimestamp();
                    long sent = 0;
                    long trickleStartTs = 0;
                    long trickleSent = 0;
                    const long HalfKeyspace = 1L << 62;
                    while (sent < _opt.Rows && !output.CancellationToken.IsCancellationRequested)
                    {
                        bool inTrickle = _opt.TrickleRps > 0 && sent >= _opt.BurstRows;
                        if (inTrickle)
                        {
                            if (trickleStartTs == 0)
                            {
                                trickleStartTs = Stopwatch.GetTimestamp();
                            }
                            double targetSec = (double)trickleSent / _opt.TrickleRps;
                            double elapsedSec = Stopwatch.GetElapsedTime(trickleStartTs).TotalSeconds;
                            if (targetSec > elapsedSec)
                            {
                                int delayMs = (int)Math.Ceiling((targetSec - elapsedSec) * 1000.0);
                                if (delayMs > 0)
                                {
                                    await Task.Delay(delayMs, output.CancellationToken);
                                }
                            }
                        }

                        long tGen = Stopwatch.GetTimestamp();
                        int count = (int)Math.Min(_opt.BatchSize, _opt.Rows - sent);
                        var columns = new IColumn[_opt.Cols];
                        for (int c = 0; c < _opt.Cols; c++)
                        {
                            columns[c] = Column.Create(MemoryAllocator);
                        }
                        var weights = new PrimitiveList<int>(MemoryAllocator, count);
                        var iterations = new PrimitiveList<uint>(MemoryAllocator, count);

                        for (int i = 0; i < count; i++)
                        {
                            ulong z = (rngState += 0x9E3779B97F4A7C15UL);
                            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
                            z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
                            z ^= z >> 31;
                            long pk = (long)(z & 0x7FFF_FFFF_FFFF_FFFFUL);
                            if (_opt.SplitKeyspace)
                            {
                                long halfVal = pk & (HalfKeyspace - 1);
                                pk = inTrickle ? (HalfKeyspace + halfVal) : halfVal;
                            }

                            columns[0].Add(new Int64Value(pk));
                            for (int c = 1; c < _opt.Cols; c++)
                            {
                                if ((c & 1) == 1)
                                {
                                    columns[c].Add(new StringValue(_stringPool[(int)((z >> ((c % 5) * 8)) & 1023)]));
                                }
                                else
                                {
                                    columns[c].Add(new Int64Value((long)(z ^ (ulong)(c * 31))));
                                }
                            }
                            weights.Add(1);
                            iterations.Add(0);
                        }

                        var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(columns)));
                        GenTicks += Stopwatch.GetTimestamp() - tGen;
                        await output.SendAsync(batch);
                        sent += count;
                        if (inTrickle)
                        {
                            trickleSent += count;
                        }
                    }

                    _ingestDone.TrySetResult();
                    await output.SendWatermark(new Watermark("src", LongWatermarkValue.Create(_opt.PrepopRows > 0 ? 2 : 1)));
                }
                catch (Exception ex)
                {
                    _ingestDone.TrySetException(ex);
                    throw;
                }
                finally
                {
                    output.ExitCheckpointLock();
                }
            }
        }

        private sealed class BenchGroupedSink : ColumnGroupedWriteOperator
        {
            private readonly IReadOnlyList<int> _primaryKeys;
            private readonly Options _opt;
            private readonly StorageMetricsCollector _collector;
            private readonly TaskCompletionSource _watermarkDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _prepopDone = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private int _inPrepop;
            private long _prepopIngested;
            private long _prepopStartTs;
            private long _ingested;
            private long _nextReport;
            private long _startTs;
            private long _winStartTs;
            private long _winRows;
            public long UploadedRows;
            public long WatermarkStartTs;
            public long UploadStartTs;
            public long WatermarkEndTs;
            public long IngestStartTs => _startTs;
            public long IngestEndTs;
            private int _ingestComplete;
            private long _activeReceiveStartTs;
            private readonly List<long> _receiveTicks = new(1024);
            public long IngestedRows => Volatile.Read(ref _ingested);
            public bool IsIngestComplete => Volatile.Read(ref _ingestComplete) != 0;
            public bool IsPrepopActive => Volatile.Read(ref _inPrepop) != 0;
            public Task PrepopDone => _prepopDone.Task;
            public double ActiveReceiveMs
            {
                get
                {
                    long s = Volatile.Read(ref _activeReceiveStartTs);
                    return s == 0 ? 0 : Stopwatch.GetElapsedTime(s).TotalMilliseconds;
                }
            }

            public void CancelPrepopGate() => _prepopDone.TrySetCanceled();

            public (long BufferedBytes, long InFlightBytes, long CapBytes, long LiveRawBytes, int LiveL1Buckets, long L1Bytes, long MaxL1Bytes, int LiveL2Buckets, long L2Bytes, long MaxL2Bytes, int LiveL3Buckets, long L3Bytes, long MaxL3Bytes) SampleBEpsilonDetail()
            {
                var coord = typeof(ColumnGroupedWriteOperator).GetField("_stagedCoordinator", BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(this);
                if (coord == null) return default;
                var arr = coord.GetType().GetField("_bEpsilon", BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(coord) as Array;
                var beps = arr != null && arr.Length > 0 ? arr.GetValue(0) : null;
                if (beps == null) return default;
                var bt = beps.GetType();
                long raw = (long)(bt.GetProperty("LiveRawBytes")?.GetValue(beps) ?? 0L);
                var snapMethod = bt.GetMethod("GetTelemetrySnapshot", BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Instance);
                if (snapMethod == null) return default;
                var snap = snapMethod.Invoke(beps, null);
                if (snap == null) return default;
                var st = snap.GetType();
                return (
                    (long)(st.GetField("BufferedBytes")?.GetValue(snap) ?? 0L),
                    (long)(st.GetField("InFlightBytes")?.GetValue(snap) ?? 0L),
                    (long)(st.GetField("CapBytes")?.GetValue(snap) ?? 0L),
                    raw,
                    (int)(st.GetField("LiveL1Buckets")?.GetValue(snap) ?? 0),
                    (long)(st.GetField("L1Bytes")?.GetValue(snap) ?? 0L),
                    (long)(st.GetField("MaxL1Bytes")?.GetValue(snap) ?? 0L),
                    (int)(st.GetField("LiveL2Buckets")?.GetValue(snap) ?? 0),
                    (long)(st.GetField("L2Bytes")?.GetValue(snap) ?? 0L),
                    (long)(st.GetField("MaxL2Bytes")?.GetValue(snap) ?? 0L),
                    (int)(st.GetField("LiveL3Buckets")?.GetValue(snap) ?? 0),
                    (long)(st.GetField("L3Bytes")?.GetValue(snap) ?? 0L),
                    (long)(st.GetField("MaxL3Bytes")?.GetValue(snap) ?? 0L));
            }

            public string DescribeTreeGeometry()
            {
                var tree = typeof(ColumnGroupedWriteOperator).GetField("m_tree", BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(this);
                if (tree == null) return "tree=null";
                int depth = (int)(tree.GetType().GetProperty("RoutingDepth")?.GetValue(tree) ?? -1);
                var stateClient = tree.GetType().GetField("m_stateClient", BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(tree);
                var meta = stateClient?.GetType().GetProperty("Metadata")?.GetValue(stateClient);
                int metaDepth = (int)(meta?.GetType().GetProperty("Depth")?.GetValue(meta) ?? -1);
                long rootId = (long)(meta?.GetType().GetProperty("Root")?.GetValue(meta) ?? -1L);
                int rootChildren = -1;
                if (stateClient != null && rootId >= 0)
                {
                    var getVal = stateClient.GetType().GetMethod("TryGetCachedValue", BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance);
                    if (getVal != null)
                    {
                        object?[] invokeArgs = [rootId, null];
                        if ((bool)(getVal.Invoke(stateClient, invokeArgs) ?? false) && invokeArgs[1] != null)
                        {
                            var node = invokeArgs[1]!;
                            try
                            {
                                var childrenProp = node.GetType().GetField("children");
                                var childrenVal = childrenProp?.GetValue(node);
                                rootChildren = (int)(childrenVal?.GetType().GetProperty("Count")?.GetValue(childrenVal) ?? -1);
                            }
                            finally
                            {
                                node.GetType().GetMethod("Return")?.Invoke(node, null);
                            }
                        }
                    }
                }
                return $"depth={metaDepth} (routingDepth={depth}) rootChildren={rootChildren}";
            }

            public BenchGroupedSink(WriteRelation relation, IReadOnlyList<int> primaryKeys, Options opt, StorageMetricsCollector collector)
                : base(ExecutionMode.OnWatermark, relation, new ExecutionDataflowBlockOptions { BoundedCapacity = 16, MaxDegreeOfParallelism = 1 })
            {
                _primaryKeys = primaryKeys;
                _opt = opt;
                _collector = collector;
                _nextReport = opt.WindowRows;
                _inPrepop = opt.PrepopRows > 0 ? 1 : 0;
                if (opt.ChunkDelayMs > 0)
                {
                    int delay = opt.ChunkDelayMs;
                    // Runs inside the drainer while it holds the L1 lock, before the chunk is written to the tree.
                    StagedDrainChunkHookForTests = _ =>
                    {
                        if (Volatile.Read(ref _inPrepop) == 0 && Volatile.Read(ref _ingestComplete) == 0)
                        {
                            Thread.Sleep(delay);
                        }
                    };
                }
            }

            /// <summary>
            /// Sorted per-batch foreground receive durations (time the sink spent inside OnRecieve per input batch).
            /// </summary>
            public long[] SortedReceiveTicks()
            {
                var arr = _receiveTicks.ToArray();
                Array.Sort(arr);
                return arr;
            }

            public override string DisplayName => "BenchGroupedSink";
            public Task WatermarkDone => _watermarkDone.Task;
            protected override bool FetchExistingData => false;
            protected override bool UsesBackgroundSend => false;
            protected override ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns() => ValueTask.FromResult(_primaryKeys);
            protected override void Checkpoint(long checkpointTime) { }

            private bool _appliedForceTopLevel;

            private void MaybeApplyForceTopLevel()
            {
                if (!_opt.ForceTopLevel || _appliedForceTopLevel) return;
                var coord = typeof(ColumnGroupedWriteOperator).GetField("_stagedCoordinator", BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(this);
                var arr = coord?.GetType().GetField("_bEpsilon", BindingFlags.NonPublic | BindingFlags.Instance)?.GetValue(coord) as Array;
                var beps = arr != null && arr.Length > 0 ? arr.GetValue(0) : null;
                if (beps != null)
                {
                    beps.GetType().GetMethod("SetMultiLevelBufferingForTests", BindingFlags.NonPublic | BindingFlags.Instance)?.Invoke(beps, [true]);
                    _appliedForceTopLevel = true;
                }
            }

            protected override async Task OnRecieve(StreamEventBatch msg, long time)
            {
                try
                {
                    if (Volatile.Read(ref _inPrepop) != 0)
                    {
                        if (_prepopStartTs == 0)
                        {
                            _prepopStartTs = Stopwatch.GetTimestamp();
                        }
                        await base.OnRecieve(msg, time);
                        _prepopIngested += msg.Data.Weights.Count;
                        return;
                    }
                    if (_startTs == 0)
                    {
                        _startTs = Stopwatch.GetTimestamp();
                        _winStartTs = _startTs;
                    }
                    int batchCount = msg.Data.Weights.Count;
                    long recvStart = Stopwatch.GetTimestamp();
                    Volatile.Write(ref _activeReceiveStartTs, recvStart);
                    try
                    {
                        await base.OnRecieve(msg, time);
                        MaybeApplyForceTopLevel();
                    }
                    finally
                    {
                        Volatile.Write(ref _activeReceiveStartTs, 0);
                    }
                    long recvEnd = Stopwatch.GetTimestamp();
                    _receiveTicks.Add(recvEnd - recvStart);
                    Interlocked.Add(ref _ingested, batchCount);
                    _winRows += batchCount;
                    if (_ingested >= _opt.Rows && IngestEndTs == 0)
                    {
                        IngestEndTs = recvEnd;
                        Volatile.Write(ref _ingestComplete, 1);
                    }

                    if (_ingested >= _nextReport || _ingested >= _opt.Rows)
                    {
                        long now = Stopwatch.GetTimestamp();
                        double winSec = Math.Max(1e-6, Stopwatch.GetElapsedTime(_winStartTs, now).TotalSeconds);
                        double avgSec = Math.Max(1e-6, Stopwatch.GetElapsedTime(_startTs, now).TotalSeconds);

                        long bkts = StagedBucketCountForTests;
                        double bufMb = StagedBufferedBytesForTests / (1024.0 * 1024.0);
                        var snap = _collector.Snapshot();

                        Console.WriteLine(string.Format(
                            CultureInfo.InvariantCulture,
                            "{0,10:N0} | {1,9:N0} | {2,9:N0} | {3,10:N0} | {4,5:N0} | {5,5:N0} | {6,5:N0} | {7,4:N0} | {8,6:F0} | {9,4:N0} | {10,5:N0}/{11,-5:N0} | {12,5:F1}% | {13,8:F0} | {14,8:F0}",
                            _ingested,
                            _winRows / winSec,
                            _ingested / avgSec,
                            DeferredRowsForTests,
                            Volatile.Read(ref BEpsilonStats.RootFlushes),
                            Volatile.Read(ref BEpsilonStats.DirectLeafFlushes),
                            Volatile.Read(ref BEpsilonStats.L1NodeFlushes),
                            bkts,
                            bufMb,
                            StagedSwapsCount,
                            snap.Size,
                            snap.MaxSize,
                            snap.HitPct,
                            snap.TmpReadMs,
                            snap.TmpWriteMs));

                        _winStartTs = now;
                        _winRows = 0;
                        _nextReport += _opt.WindowRows;
                    }
                }
                catch (Exception ex)
                {
                    if (Volatile.Read(ref _inPrepop) != 0)
                    {
                        _prepopDone.TrySetException(ex);
                    }
                    _watermarkDone.TrySetException(ex);
                    throw;
                }
            }

            protected override async Task OnWatermark(Watermark watermark)
            {
                if (Volatile.Read(ref _inPrepop) != 0)
                {
                    try
                    {
                        await base.OnWatermark(watermark);
                        double prepopSec = _prepopStartTs > 0 ? Stopwatch.GetElapsedTime(_prepopStartTs).TotalSeconds : 0;
                        Console.WriteLine(string.Format(
                            CultureInfo.InvariantCulture,
                            "  [prepop done] rows={0:N0} in {1:F2}s ({2:N0} rows/s) | {3}",
                            _prepopIngested,
                            prepopSec,
                            _prepopIngested / Math.Max(1e-6, prepopSec),
                            DescribeTreeGeometry()));
                        BEpsilonStats.Reset();
                        Volatile.Write(ref _uploadStarted, 0);
                        Volatile.Write(ref _inPrepop, 0);
                        _prepopDone.TrySetResult();
                    }
                    catch (Exception ex)
                    {
                        _prepopDone.TrySetException(ex);
                        _watermarkDone.TrySetException(ex);
                        throw;
                    }
                    return;
                }
                using var drainTickerCts = new CancellationTokenSource();
                Task? drainTicker = null;
                try
                {
                    WatermarkStartTs = Stopwatch.GetTimestamp();
                    long prevDeferred = DeferredRowsForTests;
                    long prevTs = WatermarkStartTs;
                    drainTicker = Task.Run(async () =>
                    {
                        try
                        {
                            while (!drainTickerCts.IsCancellationRequested && Volatile.Read(ref _uploadStarted) == 0)
                            {
                                await Task.Delay(3000, drainTickerCts.Token).ConfigureAwait(false);
                                if (Volatile.Read(ref _uploadStarted) != 0)
                                {
                                    break;
                                }
                                long now = Stopwatch.GetTimestamp();
                                long curDef = DeferredRowsForTests;
                                double dt = Math.Max(0.001, Stopwatch.GetElapsedTime(prevTs, now).TotalSeconds);
                                double elapsed = Stopwatch.GetElapsedTime(WatermarkStartTs, now).TotalSeconds;
                                double drnRate = Math.Max(0, prevDeferred - curDef) / dt;
                                var snap = _collector.Snapshot();
                                long bkts = StagedBucketCountForTests;
                                long bufBytes = StagedBufferedBytesForTests;
                                Console.WriteLine(string.Format(
                                    CultureInfo.InvariantCulture,
                                    "  [wmDrain +{0,5:F1}s] Drn r/s={1,9:N0} | Deferred={2,11:N0} | L2C={3,4:N0} | L1Drn={4,5:N0} | Bkt={5,4:N0} | BufMB={6,6:F0} | Hit%={7,5:F1}% | TmpRms={8,8:F0} | TmpWms={9,8:F0}",
                                    elapsed,
                                    drnRate,
                                    curDef,
                                    Volatile.Read(ref BEpsilonStats.InternalCascades),
                                    Volatile.Read(ref BEpsilonStats.L1NodeFlushes),
                                    bkts,
                                    bufBytes / (1024.0 * 1024.0),
                                    snap.HitPct,
                                    snap.TmpReadMs,
                                    snap.TmpWriteMs));
                                prevDeferred = curDef;
                                prevTs = now;
                            }
                        }
                        catch (OperationCanceledException)
                        {
                        }
                    });
                    await base.OnWatermark(watermark);
                    WatermarkEndTs = Stopwatch.GetTimestamp();
                    _watermarkDone.TrySetResult();
                }
                catch (Exception ex)
                {
                    if (Volatile.Read(ref _inPrepop) != 0)
                    {
                        _prepopDone.TrySetException(ex);
                    }
                    _watermarkDone.TrySetException(ex);
                    throw;
                }
                finally
                {
                    drainTickerCts.Cancel();
                    if (drainTicker != null)
                    {
                        try { await drainTicker; } catch { }
                    }
                }
            }

            private int _uploadStarted;

            protected override async Task UploadChanges(IAsyncEnumerable<ColumnWriteOperation> rows, Watermark watermark, bool isInitialData, CancellationToken cancellationToken)
            {
                if (Volatile.Read(ref _inPrepop) != 0 || _opt.SkipUpload)
                {
                    Volatile.Write(ref _uploadStarted, 1);
                    UploadStartTs = Stopwatch.GetTimestamp();
                    return;
                }
                Volatile.Write(ref _uploadStarted, 1);
                UploadStartTs = Stopwatch.GetTimestamp();
                await foreach (var _ in rows)
                {
                    UploadedRows++;
                }
            }
        }

        private sealed class BenchFailureListener : IFailureListener
        {
            private readonly TaskCompletionSource _failed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public Task FailedTask => _failed.Task;

            public void OnFailure(StreamFailureNotification notification)
            {
                _failed.TrySetException(notification.Exception
                    ?? new InvalidOperationException($"Stream '{notification.StreamName}' failed without an exception."));
            }
        }

        private sealed class StorageMetricsCollector : IDisposable
        {
            private readonly MeterListener _listener = new();
            private readonly string _meterPrefix;
            private long _cacheSize;
            private long _cacheMaxSize;
            private long _cacheHits;
            private long _cacheMisses;
            private double _hitRatio;
            private double _tmpReadMs;
            private long _tmpReadCount;
            private double _tmpWriteMs;
            private long _tmpWriteCount;
            private readonly Dictionary<string, (double ReadMs, long ReadOps, double WriteMs, long WriteOps)> _byClient = new(StringComparer.Ordinal);
            private readonly object _lock = new();

            public StorageMetricsCollector(string meterPrefix)
            {
                _meterPrefix = meterPrefix;
                _listener.InstrumentPublished = (inst, listener) =>
                {
                    if (inst.Meter.Name.StartsWith(_meterPrefix, StringComparison.Ordinal))
                    {
                        listener.EnableMeasurementEvents(inst);
                    }
                };
                _listener.SetMeasurementEventCallback<long>(OnLong);
                _listener.SetMeasurementEventCallback<int>(OnInt);
                _listener.SetMeasurementEventCallback<float>(OnFloat);
                _listener.SetMeasurementEventCallback<double>(OnDouble);
                _listener.Start();
            }

            private void OnLong(Instrument inst, long val, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
            {
                switch (inst.Name)
                {
                    case "flowtide_lru_table_size": Volatile.Write(ref _cacheSize, val); break;
                    case "flowtide_lru_table_max_size": Volatile.Write(ref _cacheMaxSize, val); break;
                    case "flowtide_lru_table_cache_hits": Volatile.Write(ref _cacheHits, val); break;
                    case "flowtide_lru_table_cache_misses": Volatile.Write(ref _cacheMisses, val); break;
                }
            }

            private void OnInt(Instrument inst, int val, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
            {
                switch (inst.Name)
                {
                    case "flowtide_lru_table_size": Volatile.Write(ref _cacheSize, val); break;
                    case "flowtide_lru_table_max_size": Volatile.Write(ref _cacheMaxSize, val); break;
                    case "flowtide_lru_table_cache_hits": Volatile.Write(ref _cacheHits, val); break;
                    case "flowtide_lru_table_cache_misses": Volatile.Write(ref _cacheMisses, val); break;
                }
            }

            private void OnFloat(Instrument inst, float val, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
            {
                string? client = null;
                for (int i = 0; i < tags.Length; i++)
                {
                    if (tags[i].Key == "state_client")
                    {
                        client = tags[i].Value?.ToString();
                        break;
                    }
                }
                lock (_lock)
                {
                    switch (inst.Name)
                    {
                        case "flowtide_lru_table_cache_hits_percentage": _hitRatio = val; break;
                        case "flowtide_temporary_read_ms":
                            _tmpReadMs += val;
                            _tmpReadCount++;
                            if (client != null)
                            {
                                _byClient.TryGetValue(client, out var cur);
                                _byClient[client] = (cur.ReadMs + val, cur.ReadOps + 1, cur.WriteMs, cur.WriteOps);
                            }
                            break;
                        case "flowtide_temporary_write_ms":
                            _tmpWriteMs += val;
                            _tmpWriteCount++;
                            if (client != null)
                            {
                                _byClient.TryGetValue(client, out var cur);
                                _byClient[client] = (cur.ReadMs, cur.ReadOps, cur.WriteMs + val, cur.WriteOps + 1);
                            }
                            break;
                    }
                }
            }

            private void OnDouble(Instrument inst, double val, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
            {
                lock (_lock)
                {
                    if (inst.Name == "flowtide_lru_table_cache_hits_percentage")
                    {
                        _hitRatio = val;
                    }
                }
            }

            public (long Size, long MaxSize, double HitPct, long TotalHits, long TotalMisses, double TmpReadMs, long TmpReadCount, double TmpWriteMs, long TmpWriteCount) Snapshot()
            {
                _listener.RecordObservableInstruments();
                lock (_lock)
                {
                    return (
                        Volatile.Read(ref _cacheSize),
                        Volatile.Read(ref _cacheMaxSize),
                        _hitRatio * 100.0,
                        Volatile.Read(ref _cacheHits),
                        Volatile.Read(ref _cacheMisses),
                        _tmpReadMs,
                        _tmpReadCount,
                        _tmpWriteMs,
                        _tmpWriteCount);
                }
            }

            public Dictionary<string, (double ReadMs, long ReadOps, double WriteMs, long WriteOps)> SnapshotByClient()
            {
                lock (_lock)
                {
                    return new Dictionary<string, (double, long, double, long)>(_byClient, StringComparer.Ordinal);
                }
            }

            public void Dispose() => _listener.Dispose();
        }

        private static WriteRelation MakeWriteRelation(int cols)
        {
            var names = Enumerable.Range(0, cols).Select(i => $"c{i}").ToList();
            return new WriteRelation
            {
                Input = new ReadRelation
                {
                    NamedTable = new NamedTable { Names = new List<string> { "src" } },
                    BaseSchema = new NamedStruct { Names = names }
                },
                NamedObject = new NamedTable { Names = new List<string> { "sink_out" } },
                TableSchema = new NamedStruct { Names = names }
            };
        }

        private static byte[][] PrebuildStringPool(int payloadBytes)
        {
            const int poolSize = 1024;
            var pool = new byte[poolSize][];
            var rng = new Random(999);
            int len = Math.Max(8, payloadBytes);
            for (int i = 0; i < poolSize; i++)
            {
                var buf = new byte[len];
                for (int j = 0; j < len; j++)
                {
                    buf[j] = (byte)('a' + rng.Next(26));
                }
                pool[i] = buf;
            }
            return pool;
        }

        public static async Task<int> Run(string[] args)
        {
            Options opt;
            try
            {
                opt = Options.Parse(args);
            }
            catch (Exception ex) when (ex is ArgumentException or FormatException or OverflowException)
            {
                Console.Error.WriteLine(ex.Message);
                return 1;
            }

            int prevRootWait = ColumnGroupedWriteOperator.StagedDefaults.RootFlushL1WaitMs;
            bool prevUpperLock = ColumnGroupedWriteOperator.StagedDefaults.UpperLevelLocking;
            long prevMaxBytes = ColumnGroupedWriteOperator.StagedTreeMaxBytes;
            long prevMinSwap = ColumnGroupedWriteOperator.StagedTreeMinSwapBytes;
            long prevL1Flush = ColumnGroupedWriteOperator.StagedDefaults.L1FlushBytes;
            long prevMaxGroup = ColumnGroupedWriteOperator.StagedDefaults.MaxGroupFlushBytes;

            string tempDir = Path.Combine(Path.GetTempPath(), $"flowtide-sink-beps-{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);
            string streamName = $"sink_beps_{Guid.NewGuid():N}";

            try
            {
                if (opt.RootWaitMs >= 0)
                {
                    ColumnGroupedWriteOperator.StagedDefaults.RootFlushL1WaitMs = opt.RootWaitMs;
                }
                ColumnGroupedWriteOperator.StagedDefaults.UpperLevelLocking = opt.UpperLock;
                if (opt.L1FlushMb > 0)
                {
                    ColumnGroupedWriteOperator.StagedDefaults.L1FlushBytes = opt.L1FlushMb * 1024L * 1024L;
                }
                if (opt.MaxGroupMb > 0)
                {
                    ColumnGroupedWriteOperator.StagedDefaults.MaxGroupFlushBytes = opt.MaxGroupMb * 1024L * 1024L;
                }
                int effectiveRootWait = ColumnGroupedWriteOperator.StagedDefaults.RootFlushL1WaitMs;
                long effectiveL1FlushMb = ColumnGroupedWriteOperator.StagedDefaults.L1FlushBytes / (1024L * 1024L);
                long effectiveMaxGroupMb = ColumnGroupedWriteOperator.StagedDefaults.MaxGroupFlushBytes / (1024L * 1024L);
                ColumnGroupedWriteOperator.StagedTreeMaxBytes = opt.StagedMb > 0 ? opt.StagedMb * 1024L * 1024L : 0;
                ColumnGroupedWriteOperator.StagedTreeMinSwapBytes = opt.MinSwapMb * 1024L * 1024L;
                BEpsilonStats.Enabled = true;
                BEpsilonStats.Reset();

                using var collector = new StorageMetricsCollector($"flowtide.{streamName}");
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });

                var sink = new BenchGroupedSink(MakeWriteRelation(opt.Cols), new[] { 0 }, opt, collector);
                var source = new BenchSource(opt, opt.PrepopRows > 0 ? sink.PrepopDone : Task.CompletedTask);
                source.LinkTo(sink);

                int approxRowBytes = 8 + ((opt.Cols - 1) / 2) * opt.PayloadBytes + (opt.Cols / 2) * 8;
                Console.WriteLine($"Sink B-Epsilon Benchmark (ColumnGroupedWriteOperator)");
                Console.WriteLine($"  prepop={opt.PrepopRows:N0}  rows={opt.Rows:N0}  cols={opt.Cols} (~{approxRowBytes} B/row)  batch={opt.BatchSize:N0}  cachePages={opt.CachePages:N0}");
                Console.WriteLine($"  minSwap={opt.MinSwapMb} MB  l1Flush={effectiveL1FlushMb} MB  maxGroup={effectiveMaxGroupMb} MB  rootFlushL1WaitMs={effectiveRootWait}  upperLock={(opt.UpperLock ? "on" : "off")}  chunkDelayMs={opt.ChunkDelayMs}  stagedCap={(opt.StagedMb > 0 ? opt.StagedMb + " MB" : "default (auto-scaled)")}");
                Console.WriteLine();
                Console.WriteLine(
                    $"{"Ingested",10} | {"Win r/s",9} | {"Avg r/s",9} | {"Deferred",10} | {"RootF",5} | {"DirFB",5} | {"L1Drn",5} | {"Bkt",4} | {"BufMB",6} | {"Swp",4} | {"Cache",11} | {"Hit%",6} | {"TmpRms",8} | {"TmpWms",8}");
                Console.WriteLine(new string('-', 136));

                var failureListener = new BenchFailureListener();
                var stream = new DataflowStreamBuilder(streamName)
                    .AddIngressBlock("src", source)
                    .AddEgressBlock("sink", sink)
                    .AddFailureListener(failureListener)
                    .SetMinimumTimeBetweenCheckpoint(TimeSpan.FromDays(1))
                    .WithStateOptions(new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = opt.CachePages,
                        MinCachePageCount = Math.Min(64, opt.CachePages),
                        TemporaryStorageOptions = new FileCacheOptions
                        {
                            DirectoryPath = Path.Combine(tempDir, "tmp")
                        }
                    })
                    .Build();

                (long Size, long MaxSize, double HitPct, long TotalHits, long TotalMisses, double TmpReadMs, long TmpReadCount, double TmpWriteMs, long TmpWriteCount) endSnap;
                Dictionary<string, (double ReadMs, long ReadOps, double WriteMs, long WriteOps)> clientSnaps;
                using var samplerCts = new CancellationTokenSource();
                Task? samplerTask = null;
                try
                {
                    await stream.StartAsync();
                    if (opt.SampleMs > 0)
                    {
                        int interval = opt.SampleMs;
                        samplerTask = Task.Run(async () =>
                        {
                            long prevIng = 0;
                            long prevDef = 0;
                            long t0 = Stopwatch.GetTimestamp();
                            try
                            {
                                while (!samplerCts.IsCancellationRequested && !sink.IsIngestComplete)
                                {
                                    await Task.Delay(interval, samplerCts.Token).ConfigureAwait(false);
                                    if (sink.IsPrepopActive)
                                    {
                                        t0 = Stopwatch.GetTimestamp();
                                        continue;
                                    }
                                    if (sink.IsIngestComplete) break;
                                    double sec = Stopwatch.GetElapsedTime(t0).TotalSeconds;
                                    long ing = sink.IngestedRows;
                                    long def = sink.DeferredRowsForTests;
                                    var d = sink.SampleBEpsilonDetail();
                                    double inRecv = sink.ActiveReceiveMs;
                                    Console.WriteLine(string.Format(
                                        CultureInfo.InvariantCulture,
                                        "  [t={0,5:F1}s] +ing={1,8:N0} | def={2,10:N0} (d={3,9:+#,0;-#,0;0}) | buf={4,5:F0}MB inf={5,4:F0}MB cap={6,5:F0}MB | L1={7,4}({8,4:F0}MB max={9,3:F0}) L2={10,3}({11,4:F0}MB max={12,3:F0}) L3={13,2}({14,4:F0}MB max={19,3:F0}) | L2C={15,3} L1D={16,4} P1={17,4} | inRecv={18,6:F0}ms",
                                        sec,
                                        ing - prevIng,
                                        def,
                                        def - prevDef,
                                        d.BufferedBytes / (1024.0 * 1024.0),
                                        d.InFlightBytes / (1024.0 * 1024.0),
                                        d.CapBytes / (1024.0 * 1024.0),
                                        d.LiveL1Buckets,
                                        d.L1Bytes / (1024.0 * 1024.0),
                                        d.MaxL1Bytes / (1024.0 * 1024.0),
                                        d.LiveL2Buckets,
                                        d.L2Bytes / (1024.0 * 1024.0),
                                        d.MaxL2Bytes / (1024.0 * 1024.0),
                                        d.LiveL3Buckets,
                                        d.L3Bytes / (1024.0 * 1024.0),
                                        Volatile.Read(ref BEpsilonStats.InternalCascades),
                                        Volatile.Read(ref BEpsilonStats.L1NodeFlushes),
                                        Volatile.Read(ref BEpsilonStats.Pass1Compactions),
                                        inRecv,
                                        d.MaxL3Bytes / (1024.0 * 1024.0)));
                                    prevIng = ing;
                                    prevDef = def;
                                }
                            }
                            catch (OperationCanceledException) { }
                            catch (Exception ex)
                            {
                                Console.WriteLine($"  [sampler error] {ex.GetType().Name}: {ex.Message}");
                            }
                        });
                    }
                    var sourceFailure = source.IngestDone.ContinueWith(
                        static t => t.IsFaulted ? t : Task.Delay(Timeout.Infinite),
                        TaskScheduler.Default).Unwrap();
                    var timeoutTask = Task.Delay(TimeSpan.FromSeconds(opt.TimeoutSec));
                    var completed = await Task.WhenAny(sink.WatermarkDone, failureListener.FailedTask, sourceFailure, timeoutTask);
                    if (completed == timeoutTask)
                    {
                        throw new TimeoutException($"SinkBEpsilonBench timed out after {opt.TimeoutSec}s.");
                    }
                    await completed;
                    // Snapshot observable metrics after watermark completion and before stream/meter disposal.
                    endSnap = collector.Snapshot();
                    clientSnaps = collector.SnapshotByClient();
                }
                finally
                {
                    sink.CancelPrepopGate();
                    samplerCts.Cancel();
                    if (samplerTask != null)
                    {
                        try { await samplerTask; } catch { }
                    }
                    await stream.DisposeAsync();
                }

                double totalSec = Stopwatch.GetElapsedTime(source.StartTs, sink.WatermarkEndTs).TotalSeconds;
                double wmDrainSec = sink.UploadStartTs > 0
                    ? Stopwatch.GetElapsedTime(sink.WatermarkStartTs, sink.UploadStartTs).TotalSeconds
                    : Stopwatch.GetElapsedTime(sink.WatermarkStartTs, sink.WatermarkEndTs).TotalSeconds;
                double uploadSec = sink.UploadStartTs > 0
                    ? Stopwatch.GetElapsedTime(sink.UploadStartTs, sink.WatermarkEndTs).TotalSeconds
                    : 0;
                double ingestAndDrainSec = sink.UploadStartTs > 0
                    ? Stopwatch.GetElapsedTime(source.StartTs, sink.UploadStartTs).TotalSeconds
                    : totalSec;

                long rootF = Volatile.Read(ref BEpsilonStats.RootFlushes);
                long directFb = Volatile.Read(ref BEpsilonStats.DirectLeafFlushes);
                long l2Casc = Volatile.Read(ref BEpsilonStats.InternalCascades);
                long pass1 = Volatile.Read(ref BEpsilonStats.Pass1Compactions);
                long l1Drn = Volatile.Read(ref BEpsilonStats.L1NodeFlushes);
                double fbPct = rootF > 0 ? (100.0 * directFb / rootF) : 0.0;

                Console.WriteLine(new string('-', 136));
                Console.WriteLine(string.Format(
                    CultureInfo.InvariantCulture,
                    "Ingest+Drain     : {0:N0} rows in {1:F2}s ({2:N0} rows/s) | wmDrain={3:F2}s | upload={4:F2}s (total={5:F2}s, {6:N0} rows/s)",
                    opt.Rows, ingestAndDrainSec, opt.Rows / Math.Max(1e-6, ingestAndDrainSec), wmDrainSec, uploadSec, totalSec, opt.Rows / Math.Max(1e-6, totalSec)));
                Console.WriteLine(string.Format(
                    CultureInfo.InvariantCulture,
                    "B-Epsilon Stats  : RootFlushes={0:N0} | DirectLeafFallbacks={1:N0} ({2:F1}%) | L2Cascades={3:N0} | L1BucketDrains={4:N0} | Pass1={7:N0} | PeakBuf={5:F1} MB | Swaps={6:N0}",
                    rootF, directFb, fbPct, l2Casc, l1Drn, Volatile.Read(ref BEpsilonStats.PeakBufferedBytes) / (1024.0 * 1024.0), sink.StagedSwapsCount, pass1));
                double tickMs = 1000.0 / Stopwatch.Frequency;
                Console.WriteLine(string.Format(
                    CultureInfo.InvariantCulture,
                    "Root Flush Locks : L1Waits={0:N0} ({5:F0}ms) | UpperLockRoutes={1:N0} | UpperReadWait={2:F0}ms | UpperWrites={3:N0} | UpperWriteWait={4:F0}ms",
                    Volatile.Read(ref BEpsilonStats.RootFlushL1Waits),
                    Volatile.Read(ref BEpsilonStats.UpperLockRoutes),
                    Volatile.Read(ref BEpsilonStats.UpperLockReadWaitTicks) * tickMs,
                    Volatile.Read(ref BEpsilonStats.UpperLockWriteAcquisitions),
                    Volatile.Read(ref BEpsilonStats.UpperLockWriteWaitTicks) * tickMs,
                    Volatile.Read(ref BEpsilonStats.RootFlushL1WaitTicks) * tickMs));
                {
                    var recv = sink.SortedReceiveTicks();
                    double Pct(double p) => recv.Length == 0 ? 0 : recv[Math.Min(recv.Length - 1, (int)Math.Ceiling(p * recv.Length) - 1)] * tickMs;
                    double recvTotalMs = 0;
                    for (int r = 0; r < recv.Length; r++) recvTotalMs += recv[r] * tickMs;
                    double ingestSec = sink.IngestEndTs > 0
                        ? Stopwatch.GetElapsedTime(sink.IngestStartTs, sink.IngestEndTs).TotalSeconds
                        : 0;
                    Console.WriteLine(string.Format(
                        CultureInfo.InvariantCulture,
                        "Foreground       : ingest={0:F2}s ({1:N0} rows/s) | batch receive p50={2:F2}ms p99={3:F1}ms max={4:F1}ms | total in receive={5:F0}ms ({6:N0} batches)",
                        ingestSec, ingestSec > 0 ? opt.Rows / ingestSec : 0, Pct(0.50), Pct(0.99), recv.Length > 0 ? recv[^1] * tickMs : 0, recvTotalMs, recv.Length));
                }
                Console.WriteLine(string.Format(
                    CultureInfo.InvariantCulture,
                    "Stage Breakdown  : SrcGen={0:F0}ms | Sort={1:F0}ms | Route={2:F0}ms | BufWrite={3:F0}ms ({4:N0}p) | BufRead={5:F0}ms ({6:N0}p) | Emit={7:F0}ms",
                    source.GenTicks * tickMs,
                    Volatile.Read(ref BEpsilonStats.SortTicks) * tickMs,
                    Volatile.Read(ref BEpsilonStats.RouteTicks) * tickMs,
                    Volatile.Read(ref BEpsilonStats.BufferWriteTicks) * tickMs,
                    Volatile.Read(ref BEpsilonStats.BufferPagesWritten),
                    Volatile.Read(ref BEpsilonStats.BufferReadTicks) * tickMs,
                    Volatile.Read(ref BEpsilonStats.BufferPagesRead),
                    Volatile.Read(ref BEpsilonStats.EmitTicks) * tickMs));
                double overallHitPct = (endSnap.TotalHits + endSnap.TotalMisses) > 0
                    ? 100.0 * endSnap.TotalHits / (endSnap.TotalHits + endSnap.TotalMisses)
                    : 100.0;
                Console.WriteLine(string.Format(
                    CultureInfo.InvariantCulture,
                    "Cache & Temp I/O : HitPct={0:F1}% (hits={1:N0} misses={2:N0}) | TmpRead={3:F0}ms ({4:N0} ops) | TmpWrite={5:F0}ms ({6:N0} ops)",
                    overallHitPct, endSnap.TotalHits, endSnap.TotalMisses, endSnap.TmpReadMs, endSnap.TmpReadCount, endSnap.TmpWriteMs, endSnap.TmpWriteCount));
                foreach (var kv in clientSnaps.OrderByDescending(k => k.Value.ReadMs + k.Value.WriteMs))
                {
                    Console.WriteLine(string.Format(
                        CultureInfo.InvariantCulture,
                        "  client={0,-28} | TmpRead={1,8:F0}ms ({2,7:N0} ops) | TmpWrite={3,8:F0}ms ({4,7:N0} ops)",
                        kv.Key, kv.Value.ReadMs, kv.Value.ReadOps, kv.Value.WriteMs, kv.Value.WriteOps));
                }

                return 0;
            }
            finally
            {
                ColumnGroupedWriteOperator.StagedDefaults.RootFlushL1WaitMs = prevRootWait;
                ColumnGroupedWriteOperator.StagedDefaults.UpperLevelLocking = prevUpperLock;
                ColumnGroupedWriteOperator.StagedDefaults.L1FlushBytes = prevL1Flush;
                ColumnGroupedWriteOperator.StagedDefaults.MaxGroupFlushBytes = prevMaxGroup;
                ColumnGroupedWriteOperator.StagedTreeMaxBytes = prevMaxBytes;
                ColumnGroupedWriteOperator.StagedTreeMinSwapBytes = prevMinSwap;
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }
    }
}
