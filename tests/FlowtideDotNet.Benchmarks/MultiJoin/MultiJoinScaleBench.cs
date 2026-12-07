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
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Connectors;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Lineage;
using FlowtideDotNet.Core.Operators.Aggregate.Bulk;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Core.Operators.Window.Bulk;
using FlowtideDotNet.Core.Operators.Read;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Core.Optimizer;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Persistence;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text;
using System.Threading.Tasks.Dataflow;
using EngineStream = FlowtideDotNet.Base.Engine.DataflowStream;

namespace FlowtideDotNet.Benchmarks.MultiJoin
{
    /// <summary>
    /// CLI benchmark reproducing the MultiJoin out-of-cache slowdown (--multi-join-scale).
    /// </summary>
    internal static class MultiJoinScaleBench
    {
        private const string Usage =
            "Usage: --multi-join-scale " +
            "[--rows 5000000] [--accounts 100000] [--dim2 20000] " +
            "[--cache-pages 15000] [--payload-bytes 180] [--batch-size 4096] " +
            "[--window 250000] [--shape chain|star|merge|agg|agg-minmax|win|win-desc|sink] [--lookup-updates 5000] " +
            "[--checkpoint-every 0] [--staged on|off] [--staged-mb 0] [--min-swap-mb 32] [--drain-pages 32] " +
            "[--sequential] [--exec-mode onwatermark|oncheckpoint|hybrid] [--state-dir path] [--memory-state] [--seed 42]";

        private sealed class Options
        {
            public long Rows { get; set; } = 5_000_000;
            public int Accounts { get; set; } = 100_000;
            public int Dim2 { get; set; } = 20_000;
            public int CachePages { get; set; } = 15_000;
            public int PayloadBytes { get; set; } = 180;
            public int BatchSize { get; set; } = 4_096;
            public long WindowRows { get; set; } = 250_000;
            public string Shape { get; set; } = "chain";
            public int LookupUpdates { get; set; } = 5_000;
            public long CheckpointEvery { get; set; } = 0;
            public bool Staged { get; set; } = true;
            public int StagedMb { get; set; } = 0;
            public int MinSwapMb { get; set; } = 32;
            public int DrainPages { get; set; } = 32;
            public bool Sequential { get; set; }
            public ExecutionMode ExecMode { get; set; } = ExecutionMode.OnWatermark;
            public string? StateDirectory { get; set; }
            public bool MemoryState { get; set; }
            public long Seed { get; set; } = 42;

            public static Options Parse(string[] args)
            {
                var opt = new Options();
                for (int i = 1; i < args.Length; i++)
                {
                    string arg = args[i];
                    if (arg == "--memory-state")
                    {
                        opt.MemoryState = true;
                        continue;
                    }
                    if (arg == "--sequential")
                    {
                        opt.Sequential = true;
                        continue;
                    }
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
                        case "--rows":
                            opt.Rows = long.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--accounts":
                            opt.Accounts = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--dim2":
                        case "--customers":
                        case "--products":
                            opt.Dim2 = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--cache-pages":
                            opt.CachePages = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--payload-bytes":
                            opt.PayloadBytes = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--batch-size":
                            opt.BatchSize = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--window":
                            opt.WindowRows = long.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--shape":
                            opt.Shape = val.ToLowerInvariant();
                            if (opt.Shape != "chain" && opt.Shape != "star" && opt.Shape != "merge" && opt.Shape != "agg" && opt.Shape != "agg-minmax" && opt.Shape != "win" && opt.Shape != "win-desc" && opt.Shape != "sink")
                            {
                                throw new ArgumentException($"Unknown shape '{val}', expected 'chain', 'star', 'merge', 'agg', 'agg-minmax', 'win', 'win-desc', or 'sink'.");
                            }
                            break;
                        case "--lookup-updates":
                            opt.LookupUpdates = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--checkpoint-every":
                            opt.CheckpointEvery = long.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--staged":
                            if (val.Equals("on", StringComparison.OrdinalIgnoreCase) || val.Equals("true", StringComparison.OrdinalIgnoreCase) || val == "1")
                            {
                                opt.Staged = true;
                            }
                            else if (val.Equals("off", StringComparison.OrdinalIgnoreCase) || val.Equals("false", StringComparison.OrdinalIgnoreCase) || val == "0")
                            {
                                opt.Staged = false;
                            }
                            else
                            {
                                throw new ArgumentException($"Invalid --staged value '{val}', expected 'on' or 'off'.");
                            }
                            break;
                        case "--staged-mb":
                            opt.StagedMb = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--min-swap-mb":
                            opt.MinSwapMb = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--drain-pages":
                            opt.DrainPages = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--exec-mode":
                            if (val.Equals("onwatermark", StringComparison.OrdinalIgnoreCase))
                            {
                                opt.ExecMode = ExecutionMode.OnWatermark;
                            }
                            else if (val.Equals("oncheckpoint", StringComparison.OrdinalIgnoreCase))
                            {
                                opt.ExecMode = ExecutionMode.OnCheckpoint;
                            }
                            else if (val.Equals("hybrid", StringComparison.OrdinalIgnoreCase))
                            {
                                opt.ExecMode = ExecutionMode.Hybrid;
                            }
                            else
                            {
                                throw new ArgumentException($"Invalid --exec-mode value '{val}', expected 'onwatermark', 'oncheckpoint', or 'hybrid'.");
                            }
                            break;
                        case "--state-dir":
                            opt.StateDirectory = val;
                            break;
                        case "--seed":
                            opt.Seed = long.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        default:
                            throw new ArgumentException($"Unknown option: {arg}");
                    }
                }
                if (opt.Rows <= 0) throw new ArgumentException("--rows must be > 0.");
                if (opt.Accounts <= 0) throw new ArgumentException("--accounts must be > 0.");
                if (opt.Dim2 <= 0) throw new ArgumentException("--dim2 must be > 0.");
                if (opt.CachePages <= 0) throw new ArgumentException("--cache-pages must be > 0.");
                if (opt.PayloadBytes < 0) throw new ArgumentException("--payload-bytes must be >= 0.");
                if (opt.BatchSize <= 0) throw new ArgumentException("--batch-size must be > 0.");
                if (opt.WindowRows <= 0) throw new ArgumentException("--window must be > 0.");
                if (opt.LookupUpdates < 0) throw new ArgumentException("--lookup-updates must be >= 0.");
                if (opt.CheckpointEvery < 0) throw new ArgumentException("--checkpoint-every must be >= 0.");
                if (opt.StagedMb < 0) throw new ArgumentException("--staged-mb must be >= 0.");
                if (opt.MinSwapMb < 0) throw new ArgumentException("--min-swap-mb must be >= 0.");
                if (opt.DrainPages <= 0) throw new ArgumentException("--drain-pages must be > 0.");
                return opt;
            }
        }

        private sealed class MetricsSnapshot
        {
            public long Timestamp;
            public long SinkRows;
            public long CachePages;
            public long CacheHits;
            public long CacheMisses;
            public long SmallEvictions;
            public long DeferredRows;
            public double InsertMs;
            public long InsertCalls;
            public double StagedInsertMs;
            public long StagedSwaps;
            public double LookupMs;
            public long LookupCalls;
            public double TmpReadMs;
            public long TmpReadCalls;
            public double TmpWriteMs;
            public long TmpWriteCalls;
            public double PersistReadMs;
        }

        private sealed class MetricsTracker : IDisposable
        {
            private readonly string _meterPrefix;
            private readonly MeterListener _listener;
            private readonly object _lock = new object();

            private long _cachePages;
            private long _cacheHits;
            private long _cacheMisses;
            private long _smallEvictions;
            private long _deferredRows;

            private double _insertMs;
            private long _insertCalls;
            private double _stagedInsertMs;
            private long _stagedSwaps;
            private double _lookupMs;
            private long _lookupCalls;
            private double _tmpReadMs;
            private long _tmpReadCalls;
            private double _tmpWriteMs;
            private long _tmpWriteCalls;
            private double _persistReadMs;

            public MetricsTracker(string streamName)
            {
                _meterPrefix = $"flowtide.{streamName}";
                _listener = new MeterListener();
                _listener.InstrumentPublished = (instrument, listener) =>
                {
                    string name = instrument.Meter.Name;
                    if (name == _meterPrefix || name.StartsWith(_meterPrefix + ".", StringComparison.Ordinal))
                    {
                        listener.EnableMeasurementEvents(instrument);
                    }
                };
                _listener.SetMeasurementEventCallback<long>(OnLong);
                _listener.SetMeasurementEventCallback<int>(OnInt);
                _listener.SetMeasurementEventCallback<float>(OnFloat);
                _listener.SetMeasurementEventCallback<double>(OnDouble);
                _listener.Start();
            }

            private void OnLong(Instrument instrument, long value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
            {
                switch (instrument.Name)
                {
                    case "flowtide_lru_table_size":
                        Volatile.Write(ref _cachePages, value);
                        break;
                    case "flowtide_cache_read_hits":
                        Volatile.Write(ref _cacheHits, value);
                        break;
                    case "flowtide_cache_read_misses":
                        Volatile.Write(ref _cacheMisses, value);
                        break;
                    case "flowtide_s3fifo_small_queue_evictions":
                        Volatile.Write(ref _smallEvictions, value);
                        break;
                    case "flowtide_deferred_rows":
                        Volatile.Write(ref _deferredRows, value);
                        break;
                    case "flowtide_staged_swaps":
                        Volatile.Write(ref _stagedSwaps, value);
                        break;
                }
            }

            private void OnInt(Instrument instrument, int value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
            {
                OnLong(instrument, value, tags, state);
            }

            private void OnFloat(Instrument instrument, float value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
            {
                OnDouble(instrument, value, tags, state);
            }

            private void OnDouble(Instrument instrument, double value, ReadOnlySpan<KeyValuePair<string, object?>> tags, object? state)
            {
                switch (instrument.Name)
                {
                    case "flowtide_insert_ms":
                        lock (_lock) { _insertMs += value; _insertCalls++; }
                        break;
                    case "flowtide_staged_insert_ms":
                        lock (_lock) { _stagedInsertMs += value; }
                        break;
                    case "flowtide_lookup_ms":
                        lock (_lock) { _lookupMs += value; _lookupCalls++; }
                        break;
                    case "flowtide_temporary_read_ms":
                        lock (_lock) { _tmpReadMs += value; _tmpReadCalls++; }
                        break;
                    case "flowtide_temporary_write_ms":
                        lock (_lock) { _tmpWriteMs += value; _tmpWriteCalls++; }
                        break;
                    case "flowtide_persistence_read_ms":
                        lock (_lock) { _persistReadMs += value; }
                        break;
                }
            }

            public MetricsSnapshot Snapshot(long sinkRows)
            {
                _listener.RecordObservableInstruments();
                lock (_lock)
                {
                    return new MetricsSnapshot()
                    {
                        Timestamp = Stopwatch.GetTimestamp(),
                        SinkRows = sinkRows,
                        CachePages = Volatile.Read(ref _cachePages),
                        CacheHits = Volatile.Read(ref _cacheHits),
                        CacheMisses = Volatile.Read(ref _cacheMisses),
                        SmallEvictions = Volatile.Read(ref _smallEvictions),
                        DeferredRows = Volatile.Read(ref _deferredRows),
                        InsertMs = _insertMs,
                        InsertCalls = _insertCalls,
                        StagedInsertMs = _stagedInsertMs,
                        StagedSwaps = Volatile.Read(ref _stagedSwaps),
                        LookupMs = _lookupMs,
                        LookupCalls = _lookupCalls,
                        TmpReadMs = _tmpReadMs,
                        TmpReadCalls = _tmpReadCalls,
                        TmpWriteMs = _tmpWriteMs,
                        TmpWriteCalls = _tmpWriteCalls,
                        PersistReadMs = _persistReadMs
                    };
                }
            }

            public void Dispose()
            {
                _listener.Dispose();
            }
        }

        private sealed class BenchControl
        {
            private readonly Options _options;
            private readonly MetricsTracker _metrics;
            private readonly string _dim2Name;
            private readonly object _windowLock = new object();

            private long _loadSinkRows;
            private long _lookupSinkRows;
            private ulong _sinkXor;
            private ulong _sinkSum;
            private long _sinkDeletes;
            private bool _inLookupPhase;
            private long _nextWindowTarget;
            private MetricsSnapshot? _loadStart;
            private MetricsSnapshot? _prevWindow;

            public List<(long Rows, double WindowRowsPerSec, double HitPct, double InsertMs, double TmpIoMs)> Windows { get; } = new();

            public TaskCompletionSource DimensionsReady { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource LoadDone { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource StartLookupPhase { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public TaskCompletionSource LookupDone { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public long LoadSinkRows => Interlocked.Read(ref _loadSinkRows);
            public long LookupSinkRows => Interlocked.Read(ref _lookupSinkRows);
            public ulong SinkChecksum
            {
                get
                {
                    lock (_windowLock)
                    {
                        return _sinkXor ^ (_sinkSum * 0x9E3779B97F4A7C15UL);
                    }
                }
            }
            public long SinkDeletes => Interlocked.Read(ref _sinkDeletes);

            public void RecordSinkUploadHash(ulong xorHash, ulong sumHash, long deletes)
            {
                lock (_windowLock)
                {
                    _sinkXor ^= xorHash;
                    _sinkSum += sumHash;
                }
                if (deletes > 0)
                {
                    Interlocked.Add(ref _sinkDeletes, deletes);
                }
            }

            public BenchControl(Options options, MetricsTracker metrics, string dim2Name)
            {
                _options = options;
                _metrics = metrics;
                _dim2Name = dim2Name;
                _nextWindowTarget = options.WindowRows;
            }

            public void MarkLoadStart()
            {
                lock (_windowLock)
                {
                    _loadStart = _metrics.Snapshot(0);
                    _prevWindow = _loadStart;
                }
            }

            public void EnterLookupPhase()
            {
                Volatile.Write(ref _inLookupPhase, true);
                StartLookupPhase.TrySetResult();
            }

            public void OnSinkRows(int count)
            {
                if (Volatile.Read(ref _inLookupPhase))
                {
                    Interlocked.Add(ref _lookupSinkRows, count);
                    return;
                }

                long total = Interlocked.Add(ref _loadSinkRows, count);
                if (total >= Volatile.Read(ref _nextWindowTarget))
                {
                    lock (_windowLock)
                    {
                        if (total >= _nextWindowTarget && _prevWindow != null && _loadStart != null)
                        {
                            PrintWindow(total);
                            while (_nextWindowTarget <= total)
                            {
                                _nextWindowTarget += _options.WindowRows;
                            }
                        }
                    }
                }
            }

            public void PrintFinalWindowIfNeeded()
            {
                lock (_windowLock)
                {
                    long total = Interlocked.Read(ref _loadSinkRows);
                    if (_prevWindow != null && _loadStart != null && total > _prevWindow.SinkRows)
                    {
                        PrintWindow(total);
                    }
                }
            }

            private void PrintWindow(long totalRows)
            {
                var cur = _metrics.Snapshot(totalRows);
                var prev = _prevWindow!;
                var start = _loadStart!;

                double winSec = Math.Max(1e-6, Stopwatch.GetElapsedTime(prev.Timestamp, cur.Timestamp).TotalSeconds);
                double avgSec = Math.Max(1e-6, Stopwatch.GetElapsedTime(start.Timestamp, cur.Timestamp).TotalSeconds);
                long dRows = cur.SinkRows - prev.SinkRows;
                double winRps = dRows / winSec;
                double avgRps = cur.SinkRows / avgSec;

                long dHits = cur.CacheHits - prev.CacheHits;
                long dMiss = cur.CacheMisses - prev.CacheMisses;
                double hitPct = (dHits + dMiss) > 0 ? 100.0 * dHits / (dHits + dMiss) : 100.0;
                double dInsertMs = cur.InsertMs - prev.InsertMs;
                double dLookupMs = cur.LookupMs - prev.LookupMs;
                double dTmpR = cur.TmpReadMs - prev.TmpReadMs;
                double dTmpW = cur.TmpWriteMs - prev.TmpWriteMs;
                long dEvict = cur.SmallEvictions - prev.SmallEvictions;
                double rssMb = Environment.WorkingSet / (1024.0 * 1024.0);

                Windows.Add((totalRows, winRps, hitPct, dInsertMs, dTmpR + dTmpW));

                Console.WriteLine(string.Format(
                    CultureInfo.InvariantCulture,
                    "{0,10:N0} | {1,10:N0} | {2,10:N0} | {3,8:F0} | {4,8:F0} | {5,7:N0}/{6,-6:N0} | {7,6:F1}% | {8,9:N0} | {9,7:F0} | {10,7:F0} | {11,8:N0} | {12,6:F0}",
                    totalRows,
                    winRps,
                    avgRps,
                    dInsertMs,
                    dLookupMs,
                    cur.CachePages,
                    _options.CachePages,
                    hitPct,
                    dMiss,
                    dTmpR,
                    dTmpW,
                    dEvict,
                    rssMb));

                _prevWindow = cur;
            }

            public void OnSinkWatermark(Watermark watermark)
            {
                long txWm = GetWatermarkValue(watermark, "transactions");
                if (_options.Shape == "agg" || _options.Shape == "agg-minmax" || _options.Shape == "win" || _options.Shape == "win-desc" || _options.Shape == "sink")
                {
                    if (txWm >= 1)
                    {
                        DimensionsReady.TrySetResult();
                    }
                    if (txWm >= 2)
                    {
                        LoadDone.TrySetResult();
                    }
                    return;
                }
                long accWm = GetWatermarkValue(watermark, "accounts");
                bool dim2Ready = _options.Shape == "merge" || GetWatermarkValue(watermark, _dim2Name) >= 1;

                if (txWm >= 1 && accWm >= 1 && dim2Ready)
                {
                    DimensionsReady.TrySetResult();
                }
                if (txWm >= 2)
                {
                    LoadDone.TrySetResult();
                }
                if (accWm >= 3)
                {
                    LookupDone.TrySetResult();
                }
            }

            private static long GetWatermarkValue(Watermark watermark, string name)
            {
                if (watermark.Watermarks.TryGetValue(name, out var val) && val is LongWatermarkValue l)
                {
                    return l.Value;
                }
                return 0;
            }
        }

        private sealed class BenchSourceFactory : RegexConnectorSourceFactory
        {
            private readonly Options _options;
            private readonly BenchControl _control;

            public BenchSourceFactory(Options options, BenchControl control) : base("*")
            {
                _options = options;
                _control = control;
            }

            public override IStreamIngressVertex CreateSource(ReadRelation readRelation, IFunctionsRegister functionsRegister, DataflowBlockOptions dataflowBlockOptions)
            {
                string table = readRelation.NamedTable.DotSeperated;
                return new BenchSourceOperator(table, readRelation.BaseSchema.Names, _options, _control, dataflowBlockOptions);
            }

            public override TableLineageMetadata GetLineageMetadata(ReadRelation readRelation, bool includeSchema)
            {
                return new TableLineageMetadata("mjbench", readRelation.NamedTable.DotSeperated, default);
            }
        }

        private sealed class BenchSourceOperator : ReadBaseOperator
        {
            private readonly string _table;
            private readonly List<string> _columns;
            private readonly Options _options;
            private readonly BenchControl _control;

            public BenchSourceOperator(string table, List<string> columns, Options options, BenchControl control, DataflowBlockOptions blockOptions)
                : base(blockOptions)
            {
                _table = table;
                _columns = columns;
                _options = options;
                _control = control;
            }

            public override string DisplayName => $"BenchRead({_table})";

            public override Task DeleteAsync() => Task.CompletedTask;

            public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;

            protected override Task<IReadOnlySet<string>> GetWatermarkNames()
            {
                return Task.FromResult<IReadOnlySet<string>>(new HashSet<string>() { _table });
            }

            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
            {
                return Task.CompletedTask;
            }

            protected override Task<object> OnCheckpoint(long checkpointTime)
            {
                return Task.FromResult<object>(new object());
            }

            protected override async Task SendInitial(IngressOutput<StreamEventBatch> output)
            {
                await output.EnterCheckpointLock();
                try
                {
                    if (_table == "accounts")
                    {
                        await SendAccountsInitial(output);
                    }
                    else if (_table == "customers" || _table == "products")
                    {
                        await SendDim2Initial(output);
                    }
                    await output.SendWatermark(new Watermark(_table, LongWatermarkValue.Create(1)));
                }
                finally
                {
                    output.ExitCheckpointLock();
                }

                if (_table == "transactions")
                {
                    if (_options.Shape == "sink" && _options.ExecMode != ExecutionMode.OnWatermark)
                    {
                        _control.DimensionsReady.TrySetResult();
                    }
                    _ = RunTask(StreamTransactionsAsync);
                }
                else if (_table == "accounts" && _options.LookupUpdates > 0)
                {
                    _ = RunTask(SendAccountLookupUpdatesAsync);
                }
            }

            private async Task SendAccountsInitial(IngressOutput<StreamEventBatch> output)
            {
                int total = _options.Accounts;
                int batchSize = Math.Min(_options.BatchSize, total);
                var nameBuf = new byte[32];
                for (int start = 0; start < total; start += batchSize)
                {
                    int count = Math.Min(batchSize, total - start);
                    var cols = new IColumn[_columns.Count];
                    var weights = new PrimitiveList<int>(MemoryAllocator, count);
                    var iterations = new PrimitiveList<uint>(MemoryAllocator, count);
                    for (int c = 0; c < cols.Length; c++)
                    {
                        cols[c] = Column.Create(MemoryAllocator);
                    }
                    for (int i = 0; i < count; i++)
                    {
                        long id = start + i;
                        weights.Add(1);
                        iterations.Add(0);
                        for (int c = 0; c < _columns.Count; c++)
                        {
                            switch (_columns[c])
                            {
                                case "account_id":
                                    cols[c].Add(new Int64Value(id));
                                    break;
                                case "customer_id":
                                    cols[c].Add(new Int64Value(Mix64(id ^ 0x12345678L) % _options.Dim2));
                                    break;
                                case "account_name":
                                    int len = FormatPrefixed(nameBuf, "acc_"u8, id);
                                    cols[c].Add(new StringValue(nameBuf.AsMemory(0, len)));
                                    break;
                                default:
                                    cols[c].Add(new Int64Value(id));
                                    break;
                            }
                        }
                    }
                    await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols))));
                }
            }

            private async Task SendDim2Initial(IngressOutput<StreamEventBatch> output)
            {
                int total = _options.Dim2;
                int batchSize = Math.Min(_options.BatchSize, total);
                var nameBuf = new byte[32];
                for (int start = 0; start < total; start += batchSize)
                {
                    int count = Math.Min(batchSize, total - start);
                    var cols = new IColumn[_columns.Count];
                    var weights = new PrimitiveList<int>(MemoryAllocator, count);
                    var iterations = new PrimitiveList<uint>(MemoryAllocator, count);
                    for (int c = 0; c < cols.Length; c++)
                    {
                        cols[c] = Column.Create(MemoryAllocator);
                    }
                    for (int i = 0; i < count; i++)
                    {
                        long id = start + i;
                        weights.Add(1);
                        iterations.Add(0);
                        for (int c = 0; c < _columns.Count; c++)
                        {
                            switch (_columns[c])
                            {
                                case "customer_id":
                                case "product_id":
                                    cols[c].Add(new Int64Value(id));
                                    break;
                                case "customer_name":
                                    int cLen = FormatPrefixed(nameBuf, "cust_"u8, id);
                                    cols[c].Add(new StringValue(nameBuf.AsMemory(0, cLen)));
                                    break;
                                case "product_name":
                                    int pLen = FormatPrefixed(nameBuf, "prod_"u8, id);
                                    cols[c].Add(new StringValue(nameBuf.AsMemory(0, pLen)));
                                    break;
                                default:
                                    cols[c].Add(new Int64Value(id));
                                    break;
                            }
                        }
                    }
                    await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols))));
                }
            }

            private async Task StreamTransactionsAsync(IngressOutput<StreamEventBatch> output, object? state)
            {
                await _control.DimensionsReady.Task.WaitAsync(output.CancellationToken);
                _control.MarkLoadStart();

                int payloadLen = Math.Max(16, _options.PayloadBytes);
                var payloadBuf = new byte[payloadLen];
                Array.Fill(payloadBuf, (byte)'x');

                long total = _options.Rows;
                int batchSize = _options.BatchSize;
                long seed = _options.Seed;
                long accounts = _options.Accounts;
                long dim2 = _options.Dim2;
                long sinceCheckpoint = 0;
                long watermarkVal = 1;

                await output.EnterCheckpointLock();
                bool lockHeld = true;
                try
                {
                    for (long start = 0; start < total && !output.CancellationToken.IsCancellationRequested; start += batchSize)
                    {
                        int count = (int)Math.Min(batchSize, total - start);
                        var cols = new IColumn[_columns.Count];
                        var weights = new PrimitiveList<int>(MemoryAllocator, count);
                        var iterations = new PrimitiveList<uint>(MemoryAllocator, count);
                        for (int c = 0; c < cols.Length; c++)
                        {
                            cols[c] = Column.Create(MemoryAllocator);
                        }

                        for (int i = 0; i < count; i++)
                        {
                            long txId = start + i;
                            weights.Add(1);
                            iterations.Add(0);
                            for (int c = 0; c < _columns.Count; c++)
                            {
                                switch (_columns[c])
                                {
                                    case "tx_id":
                                        cols[c].Add(new Int64Value(txId));
                                        break;
                                    case "tx_date":
                                        // Arrives ordered by transaction date + tx_id
                                        cols[c].Add(new Int64Value(20260101L + (txId / 100_000L)));
                                        break;
                                    case "account_id":
                                        // Sequential (monotonic) or uniform random key uncorrelated with arrival order
                                        long accountId = _options.Sequential
                                            ? Math.Min(accounts - 1, txId / Math.Max(1L, (total + accounts - 1) / accounts))
                                            : Mix64(txId ^ seed) % accounts;
                                        cols[c].Add(new Int64Value(accountId));
                                        break;
                                    case "product_id":
                                        cols[c].Add(new Int64Value(Mix64((txId ^ seed) + unchecked((long)0x9E3779B97F4A7C15UL)) % dim2));
                                        break;
                                    case "amount":
                                        cols[c].Add(new Int64Value((txId * 37L) % 100_000L));
                                        break;
                                    case "payload":
                                        Utf8Formatter.TryFormat(txId, payloadBuf, out _, new System.Buffers.StandardFormat('X', 16));
                                        cols[c].Add(new StringValue(payloadBuf));
                                        break;
                                    default:
                                        cols[c].Add(new Int64Value(txId));
                                        break;
                                }
                            }
                        }

                        await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols))));
                        sinceCheckpoint += count;

                        if (_options.CheckpointEvery > 0 && sinceCheckpoint >= _options.CheckpointEvery && start + count < total)
                        {
                            sinceCheckpoint = 0;
                            output.ExitCheckpointLock();
                            lockHeld = false;
                            ScheduleCheckpoint(TimeSpan.Zero);
                            await Task.Yield();
                            await output.EnterCheckpointLock();
                            lockHeld = true;
                        }
                    }

                    watermarkVal = 2;
                    await output.SendWatermark(new Watermark(_table, LongWatermarkValue.Create(watermarkVal)));
                }
                finally
                {
                    if (lockHeld)
                    {
                        output.ExitCheckpointLock();
                    }
                }

                if (_options.Shape == "sink" && _options.ExecMode != ExecutionMode.OnWatermark)
                {
                    ScheduleCheckpoint(TimeSpan.Zero);
                }
            }

            private async Task SendAccountLookupUpdatesAsync(IngressOutput<StreamEventBatch> output, object? state)
            {
                await _control.StartLookupPhase.Task.WaitAsync(output.CancellationToken);

                int totalUpdates = _options.LookupUpdates;
                int batchSize = 256;
                var nameBuf = new byte[32];

                await output.EnterCheckpointLock();
                try
                {
                    for (int start = 0; start < totalUpdates && !output.CancellationToken.IsCancellationRequested; start += batchSize)
                    {
                        int count = Math.Min(batchSize, totalUpdates - start);
                        int rows = count * 2; // delete old + insert updated
                        var cols = new IColumn[_columns.Count];
                        var weights = new PrimitiveList<int>(MemoryAllocator, rows);
                        var iterations = new PrimitiveList<uint>(MemoryAllocator, rows);
                        for (int c = 0; c < cols.Length; c++)
                        {
                            cols[c] = Column.Create(MemoryAllocator);
                        }

                        for (int i = 0; i < count; i++)
                        {
                            long accId = Mix64((start + i) ^ 0x55AA55AA55AAL) % _options.Accounts;
                            long custId = Mix64(accId ^ 0x12345678L) % _options.Dim2;

                            // Retract old row
                            weights.Add(-1);
                            iterations.Add(0);
                            AppendAccountRow(cols, nameBuf, accId, custId, "acc_"u8);

                            // Insert updated row
                            weights.Add(1);
                            iterations.Add(0);
                            AppendAccountRow(cols, nameBuf, accId, custId, "upd_"u8);
                        }

                        await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols))));
                    }

                    await output.SendWatermark(new Watermark(_table, LongWatermarkValue.Create(3)));
                }
                finally
                {
                    output.ExitCheckpointLock();
                }
            }

            private void AppendAccountRow(IColumn[] cols, byte[] nameBuf, long accId, long custId, ReadOnlySpan<byte> prefix)
            {
                for (int c = 0; c < _columns.Count; c++)
                {
                    switch (_columns[c])
                    {
                        case "account_id":
                            cols[c].Add(new Int64Value(accId));
                            break;
                        case "customer_id":
                            cols[c].Add(new Int64Value(custId));
                            break;
                        case "account_name":
                            int len = FormatPrefixed(nameBuf, prefix, accId);
                            cols[c].Add(new StringValue(nameBuf.AsMemory(0, len)));
                            break;
                        default:
                            cols[c].Add(new Int64Value(accId));
                            break;
                    }
                }
            }

            private static int FormatPrefixed(byte[] buffer, ReadOnlySpan<byte> prefix, long id)
            {
                prefix.CopyTo(buffer);
                Utf8Formatter.TryFormat(id, buffer.AsSpan(prefix.Length), out int written);
                return prefix.Length + written;
            }

            private static long Mix64(long value)
            {
                ulong z = (ulong)value + 0x9E3779B97F4A7C15UL;
                z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
                z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
                z ^= z >> 31;
                return (long)(z & 0x7FFF_FFFF_FFFF_FFFFUL);
            }
        }

        private sealed class BenchSinkFactory : RegexConnectorSinkFactory
        {
            private readonly Options _options;
            private readonly BenchControl _control;

            public BenchSinkFactory(Options options, BenchControl control) : base("*")
            {
                _options = options;
                _control = control;
            }

            public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            {
                if (_options.Shape == "sink")
                {
                    return new BenchGroupedSinkOperator(_options.ExecMode, _control, writeRelation, dataflowBlockOptions);
                }
                return new BenchSinkOperator(_control, dataflowBlockOptions);
            }

            public override TableLineageMetadata GetLineageMetadata(WriteRelation writeRelation, bool includeSchema)
            {
                return new TableLineageMetadata("mjbench", writeRelation.NamedObject.DotSeperated, default);
            }
        }

        private sealed class BenchGroupedSinkOperator : ColumnGroupedWriteOperator
        {
            private readonly BenchControl _control;
            private static readonly IReadOnlyList<int> PrimaryKeys = new[] { 0, 1 };

            public BenchGroupedSinkOperator(ExecutionMode execMode, BenchControl control, WriteRelation writeRelation, ExecutionDataflowBlockOptions options)
                : base(execMode, writeRelation, options)
            {
                _control = control;
            }

            public override string DisplayName => "ColumnGroupedWrite";

            protected override ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns()
            {
                return ValueTask.FromResult(PrimaryKeys);
            }

            protected override void Checkpoint(long checkpointTime)
            {
            }

            private static ulong MixHash(ulong value)
            {
                value += 0x9E3779B97F4A7C15UL;
                value = (value ^ (value >> 30)) * 0xBF58476D1CE4E5B9UL;
                value = (value ^ (value >> 27)) * 0x94D049BB133111EBUL;
                return value ^ (value >> 31);
            }

            private static ulong HashOperation(in ColumnWriteOperation op, DataValueContainer val)
            {
                var cols = op.EventBatchData.Columns;
                ulong h = op.IsDeleted ? 0xD1B54A32D192ED03UL : 0x517CC1B727220A95UL;
                for (int c = 0; c < cols.Count; c++)
                {
                    cols[c].GetValueAt(op.Index, val, default);
                    if (val.Type == ArrowTypeId.Int64)
                    {
                        h = MixHash(h ^ (ulong)val.AsLong);
                    }
                    else if (val.Type == ArrowTypeId.String)
                    {
                        var span = val.AsString.Span;
                        h = MixHash(h ^ (ulong)span.Length);
                        int prefixLen = Math.Min(span.Length, 16);
                        for (int b = 0; b < prefixLen; b++)
                        {
                            h = MixHash(h ^ span[b]);
                        }
                    }
                }
                return h;
            }

            protected override async Task UploadChanges(IAsyncEnumerable<ColumnWriteOperation> rows, Watermark watermark, bool isInitialData, CancellationToken cancellationToken)
            {
                int batch = 0;
                ulong localXor = 0;
                ulong localSum = 0;
                long localDeletes = 0;
                var val = new DataValueContainer();
                await foreach (var op in rows)
                {
                    if (op.IsDeleted)
                    {
                        localDeletes++;
                    }
                    ulong h = HashOperation(op, val);
                    localXor ^= h;
                    localSum += h;

                    batch++;
                    if (batch == 4096)
                    {
                        _control.OnSinkRows(batch);
                        batch = 0;
                    }
                }
                if (batch > 0)
                {
                    _control.OnSinkRows(batch);
                }
                _control.RecordSinkUploadHash(localXor, localSum, localDeletes);
                _control.OnSinkWatermark(watermark);
            }
        }

        private sealed class BenchSinkOperator : WriteBaseOperator
        {
            private readonly BenchControl _control;

            public BenchSinkOperator(BenchControl control, ExecutionDataflowBlockOptions options) : base(options)
            {
                _control = control;
            }

            public override string DisplayName => "BenchSink";

            public override Task Compact() => Task.CompletedTask;

            public override Task DeleteAsync() => Task.CompletedTask;

            protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient)
            {
                return Task.CompletedTask;
            }

            protected override Task OnCheckpoint(long checkpointTime)
            {
                return Task.CompletedTask;
            }

            protected override Task OnRecieve(StreamEventBatch msg, long time)
            {
                _control.OnSinkRows(msg.Data.Count);
                return Task.CompletedTask;
            }

            protected override Task OnWatermark(Watermark watermark)
            {
                _control.OnSinkWatermark(watermark);
                return Task.CompletedTask;
            }
        }

        public static async Task<int> Run(string[] args)
        {
            Options options;
            try
            {
                options = Options.Parse(args);
            }
            catch (ArgumentException ex)
            {
                Console.Error.WriteLine(ex.Message);
                return 2;
            }

            string dim2Name = options.Shape == "chain" ? "customers" : "products";
            string streamName = $"mj-scale-{Guid.NewGuid():N}";
            string runDir = Path.Join(options.StateDirectory ?? Path.GetTempPath(), $"flowtide-{streamName}");
            Directory.CreateDirectory(runDir);

            bool prevBuffering = MultiJoinOperator.StagedTreeBuffering;
            long prevMinSwap = MultiJoinOperator.StagedTreeMinSwapBytes;
            long prevMaxBytes = MultiJoinOperator.StagedTreeMaxBytes;
            int prevDrainPages = MultiJoinOperator.StagedTreeDrainPages;
            bool prevMergeBuffering = ColumnBulkMergeJoin.StagedTreeBuffering;
            long prevMergeMinSwap = ColumnBulkMergeJoin.StagedTreeMinSwapBytes;
            long prevMergeMaxBytes = ColumnBulkMergeJoin.StagedTreeMaxBytes;
            int prevMergeDrainPages = ColumnBulkMergeJoin.StagedTreeDrainPages;
            bool prevAggBuffering = BulkAggregateOperator.StagedTreeBuffering;
            long prevAggMinSwap = BulkAggregateOperator.StagedTreeMinSwapBytes;
            long prevAggMaxBytes = BulkAggregateOperator.StagedTreeMaxBytes;
            int prevAggDrainPages = BulkAggregateOperator.StagedTreeDrainPages;
            bool prevWinBuffering = BulkWindowOperator.StagedTreeBuffering;
            long prevWinMinSwap = BulkWindowOperator.StagedTreeMinSwapBytes;
            long prevWinMaxBytes = BulkWindowOperator.StagedTreeMaxBytes;
            int prevWinDrainPages = BulkWindowOperator.StagedTreeDrainPages;
            bool prevWriteBuffering = ColumnGroupedWriteOperator.StagedTreeBuffering;
            long prevWriteMinSwap = ColumnGroupedWriteOperator.StagedTreeMinSwapBytes;
            long prevWriteMaxBytes = ColumnGroupedWriteOperator.StagedTreeMaxBytes;
            int prevWriteDrainPages = ColumnGroupedWriteOperator.StagedTreeDrainPages;

            string stagedDesc = !options.Staged
                ? "off"
                : options.StagedMb == 0
                    ? $"on (unbounded, minSwap={options.MinSwapMb} MB, {options.DrainPages} pages/chunk)"
                    : $"on (cap={options.StagedMb} MB, minSwap={options.MinSwapMb} MB, {options.DrainPages} pages/chunk)";
            Console.WriteLine($"MultiJoin Scale Benchmark ({options.Shape})");
            Console.WriteLine($"  rows={options.Rows:N0}  accounts={options.Accounts:N0}  {dim2Name}={options.Dim2:N0}  payloadBytes={options.PayloadBytes}  batchSize={options.BatchSize:N0}  order={(options.Sequential ? "sequential" : "scattered")}  execMode={options.ExecMode}");
            Console.WriteLine($"  cachePages={options.CachePages:N0} (~{options.CachePages * 32.0 / 1024.0:F0} MB)  staged={stagedDesc}  window={options.WindowRows:N0}  lookupUpdates={options.LookupUpdates:N0}");
            Console.WriteLine($"  stateDir={runDir}  persistent={(options.MemoryState ? "memory" : "disk")}  tempFileCache=disk");
            Console.WriteLine();

            var failures = new ConcurrentQueue<string>();

            try
            {
                MultiJoinOperator.StagedTreeBuffering = options.Staged;
                MultiJoinOperator.StagedTreeMinSwapBytes = (long)options.MinSwapMb * 1024L * 1024L;
                MultiJoinOperator.StagedTreeMaxBytes = (long)options.StagedMb * 1024L * 1024L;
                MultiJoinOperator.StagedTreeDrainPages = options.DrainPages;
                ColumnBulkMergeJoin.StagedTreeBuffering = options.Staged;
                ColumnBulkMergeJoin.StagedTreeMinSwapBytes = (long)options.MinSwapMb * 1024L * 1024L;
                ColumnBulkMergeJoin.StagedTreeMaxBytes = (long)options.StagedMb * 1024L * 1024L;
                ColumnBulkMergeJoin.StagedTreeDrainPages = options.DrainPages;
                BulkAggregateOperator.StagedTreeBuffering = options.Staged;
                BulkAggregateOperator.StagedTreeMinSwapBytes = (long)options.MinSwapMb * 1024L * 1024L;
                BulkAggregateOperator.StagedTreeMaxBytes = (long)options.StagedMb * 1024L * 1024L;
                BulkAggregateOperator.StagedTreeDrainPages = options.DrainPages;
                BulkWindowOperator.StagedTreeBuffering = options.Staged;
                BulkWindowOperator.StagedTreeMinSwapBytes = (long)options.MinSwapMb * 1024L * 1024L;
                BulkWindowOperator.StagedTreeMaxBytes = (long)options.StagedMb * 1024L * 1024L;
                BulkWindowOperator.StagedTreeDrainPages = options.DrainPages;
                ColumnGroupedWriteOperator.StagedTreeBuffering = options.Staged;
                ColumnGroupedWriteOperator.StagedTreeMinSwapBytes = (long)options.MinSwapMb * 1024L * 1024L;
                ColumnGroupedWriteOperator.StagedTreeMaxBytes = (long)options.StagedMb * 1024L * 1024L;
                ColumnGroupedWriteOperator.StagedTreeDrainPages = options.DrainPages;

                var plan = BuildPlan(options);
                using var metrics = new MetricsTracker(streamName);
                var control = new BenchControl(options, metrics, dim2Name);

                var connectors = new ConnectorManager();
                connectors.AddSource(new BenchSourceFactory(options, control));
                connectors.AddSink(new BenchSinkFactory(options, control));

                using var reservoir = new ReservoirPersistentStorage(new ReservoirStorageOptions()
                {
                    FileProvider = options.MemoryState
                        ? new MemoryFileProvider()
                        : new LocalDiskProvider(Path.Join(runDir, "state"))
                });

                var builder = new FlowtideBuilder(streamName);
                var stream = builder
                    .AddPlan(plan, false)
                    .SetLateMaterialization(LateMaterializationMode.Off)
                    .AddConnectorManager(connectors)
                    .WithFailureListener(err => failures.Enqueue(err?.ToString() ?? "stream failure"))
                    .SetMinimumTimeBetweenCheckpoint((options.CheckpointEvery > 0 || (options.Shape == "sink" && options.ExecMode != ExecutionMode.OnWatermark)) ? TimeSpan.Zero : TimeSpan.FromDays(1))
                    .WithStateOptions(new StateManagerOptions()
                    {
                        CachePageCount = options.CachePages,
                        MinCachePageCount = Math.Min(1000, options.CachePages),
                        PersistentStorage = reservoir,
                        TemporaryStorageOptions = new FileCacheOptions()
                        {
                            DirectoryPath = Path.Join(runDir, "tmp")
                        }
                    })
                    .Build();

                try
                {
                    var graph = stream.GetDiagnosticsGraph();
                    bool isAggShape = options.Shape == "agg" || options.Shape == "agg-minmax";
                    bool isWinShape = options.Shape == "win" || options.Shape == "win-desc";
                    bool isSinkShape = options.Shape == "sink";
                    bool isSingleInputShape = isAggShape || isWinShape || isSinkShape;
                    string expectedOp = isAggShape ? "Aggregation" : isWinShape ? "BulkWindowOperator" : isSinkShape ? "ColumnGroupedWrite" : options.Shape == "merge" ? "Merge Join Bulk" : "Multi Join";
                    bool hasExpectedOp = graph.Nodes.Values.Any(n => n.DisplayName == expectedOp);
                    Console.WriteLine("Operators: " + string.Join(", ", graph.Nodes.Values.Select(n => n.DisplayName)));
                    if (!hasExpectedOp)
                    {
                        throw new InvalidOperationException($"Plan did not produce a {expectedOp} operator.");
                    }
                    Console.WriteLine();

                    Console.WriteLine(
                        "      Rows |  Win row/s |  Avg row/s |   Ins ms |   Lkp ms |   CachePages  |   Hit% |    Misses |  TmpRms |  TmpWms |    Evict | RSS MB");
                    Console.WriteLine(new string('-', 132));

                    await stream.StartAsync();

                    await WaitOrFail(control.DimensionsReady.Task, failures);
                    var loadStartTs = Stopwatch.GetTimestamp();
                    var startSnap = metrics.Snapshot(0);

                    await WaitOrFail(control.LoadDone.Task, failures);
                    control.PrintFinalWindowIfNeeded();
                    var loadEndSnap = metrics.Snapshot(control.LoadSinkRows);
                    double loadSec = Stopwatch.GetElapsedTime(loadStartTs).TotalSeconds;

                    if (isAggShape || options.Shape == "win-desc")
                    {
                        if (control.LoadSinkRows <= 0 || control.LoadSinkRows > options.Accounts)
                        {
                            throw new InvalidOperationException($"Expected 1..{options.Accounts:N0} output rows in Phase 1, got {control.LoadSinkRows:N0}.");
                        }
                    }
                    else if (control.LoadSinkRows != options.Rows)
                    {
                        throw new InvalidOperationException($"Expected {options.Rows:N0} output rows in Phase 1, got {control.LoadSinkRows:N0}.");
                    }
                    if (isSinkShape && control.SinkDeletes != 0)
                    {
                        throw new InvalidOperationException($"Expected 0 deleted rows in insert-only sink load, got {control.SinkDeletes:N0}.");
                    }
                    using var proc = Process.GetCurrentProcess();
                    Console.WriteLine(new string('-', 132));
                    long totalHits = loadEndSnap.CacheHits - startSnap.CacheHits;
                    long totalMiss = loadEndSnap.CacheMisses - startSnap.CacheMisses;
                    double totalHitPct = (totalHits + totalMiss) > 0 ? 100.0 * totalHits / (totalHits + totalMiss) : 100.0;
                    long throughputRows = isSingleInputShape ? options.Rows : control.LoadSinkRows;
                    string checksumSuffix = isSinkShape ? $" | checksum=0x{control.SinkChecksum:X16}" : string.Empty;
                    Console.WriteLine(string.Format(
                        CultureInfo.InvariantCulture,
                        "Phase 1 (Load)   : {0:N0} rows (out={13:N0}) in {1:F2}s ({2:N0} rows/s) | ins={3:F0}ms ({4:N0} calls) stgIns={11:F0}ms ({12:N0} swaps) lkp={5:F0}ms tmpR={6:F0}ms tmpW={7:F0}ms | hit={8:F1}% misses={9:N0} | peakRSS={10:F0} MB{14}",
                        throughputRows,
                        loadSec,
                        throughputRows / Math.Max(1e-6, loadSec),
                        loadEndSnap.InsertMs - startSnap.InsertMs,
                        loadEndSnap.InsertCalls - startSnap.InsertCalls,
                        loadEndSnap.LookupMs - startSnap.LookupMs,
                        loadEndSnap.TmpReadMs - startSnap.TmpReadMs,
                        loadEndSnap.TmpWriteMs - startSnap.TmpWriteMs,
                        totalHitPct,
                        totalMiss,
                        proc.PeakWorkingSet64 / (1024.0 * 1024.0),
                        loadEndSnap.StagedInsertMs - startSnap.StagedInsertMs,
                        loadEndSnap.StagedSwaps - startSnap.StagedSwaps,
                        control.LoadSinkRows,
                        checksumSuffix));

                    if (!isSinkShape && control.Windows.Count >= 4)
                    {
                        int quarter = Math.Max(1, control.Windows.Count / 4);
                        double earlyRps = control.Windows.Take(quarter).Average(w => w.WindowRowsPerSec);
                        double lateRps = control.Windows.Skip(control.Windows.Count - quarter).Average(w => w.WindowRowsPerSec);
                        double ratio = lateRps > 0 ? earlyRps / lateRps : double.PositiveInfinity;
                        Console.WriteLine(string.Format(
                            CultureInfo.InvariantCulture,
                            "Cliff summary    : early avg={0:N0} rows/s -> late avg={1:N0} rows/s ({2:F2}x slowdown)",
                            earlyRps,
                            lateRps,
                            ratio));
                    }

                    if (!isSingleInputShape && options.LookupUpdates > 0)
                    {
                        var lkpStartSnap = metrics.Snapshot(0);
                        long lkpStartTs = Stopwatch.GetTimestamp();
                        control.EnterLookupPhase();
                        await WaitOrFail(control.LookupDone.Task, failures);
                        double lkpSec = Stopwatch.GetElapsedTime(lkpStartTs).TotalSeconds;
                        var lkpEndSnap = metrics.Snapshot(control.LookupSinkRows);

                        long lHits = lkpEndSnap.CacheHits - lkpStartSnap.CacheHits;
                        long lMiss = lkpEndSnap.CacheMisses - lkpStartSnap.CacheMisses;
                        double lHitPct = (lHits + lMiss) > 0 ? 100.0 * lHits / (lHits + lMiss) : 100.0;

                        Console.WriteLine(string.Format(
                            CultureInfo.InvariantCulture,
                            "Phase 2 (Lookups): {0:N0} acct updates -> {1:N0} joined rows in {2:F2}s ({3:N0} out/s) | lkp={4:F0}ms ins={5:F0}ms tmpR={6:F0}ms | hit={7:F1}% misses={8:N0}",
                            options.LookupUpdates,
                            control.LookupSinkRows,
                            lkpSec,
                            control.LookupSinkRows / Math.Max(1e-6, lkpSec),
                            lkpEndSnap.LookupMs - lkpStartSnap.LookupMs,
                            lkpEndSnap.InsertMs - lkpStartSnap.InsertMs,
                            lkpEndSnap.TmpReadMs - lkpStartSnap.TmpReadMs,
                            lHitPct,
                            lMiss));
                    }

                    return 0;
                }
                finally
                {
                    await stream.DisposeAsync();
                }
            }
            finally
            {
                MultiJoinOperator.StagedTreeBuffering = prevBuffering;
                MultiJoinOperator.StagedTreeMinSwapBytes = prevMinSwap;
                MultiJoinOperator.StagedTreeMaxBytes = prevMaxBytes;
                MultiJoinOperator.StagedTreeDrainPages = prevDrainPages;
                ColumnBulkMergeJoin.StagedTreeBuffering = prevMergeBuffering;
                ColumnBulkMergeJoin.StagedTreeMinSwapBytes = prevMergeMinSwap;
                ColumnBulkMergeJoin.StagedTreeMaxBytes = prevMergeMaxBytes;
                ColumnBulkMergeJoin.StagedTreeDrainPages = prevMergeDrainPages;
                BulkAggregateOperator.StagedTreeBuffering = prevAggBuffering;
                BulkAggregateOperator.StagedTreeMinSwapBytes = prevAggMinSwap;
                BulkAggregateOperator.StagedTreeMaxBytes = prevAggMaxBytes;
                BulkAggregateOperator.StagedTreeDrainPages = prevAggDrainPages;
                BulkWindowOperator.StagedTreeBuffering = prevWinBuffering;
                BulkWindowOperator.StagedTreeMinSwapBytes = prevWinMinSwap;
                BulkWindowOperator.StagedTreeMaxBytes = prevWinMaxBytes;
                BulkWindowOperator.StagedTreeDrainPages = prevWinDrainPages;
                ColumnGroupedWriteOperator.StagedTreeBuffering = prevWriteBuffering;
                ColumnGroupedWriteOperator.StagedTreeMinSwapBytes = prevWriteMinSwap;
                ColumnGroupedWriteOperator.StagedTreeMaxBytes = prevWriteMaxBytes;
                ColumnGroupedWriteOperator.StagedTreeDrainPages = prevWriteDrainPages;
                if (Directory.Exists(runDir))
                {
                    try
                    {
                        Directory.Delete(runDir, true);
                    }
                    catch
                    {
                        // Best-effort cleanup of temp directory
                    }
                }
            }
        }

        private static async Task WaitOrFail(Task task, ConcurrentQueue<string> failures)
        {
            while (!task.IsCompleted)
            {
                if (!failures.IsEmpty)
                {
                    throw new InvalidOperationException(string.Join(Environment.NewLine, failures));
                }
                await Task.WhenAny(task, Task.Delay(50));
            }
            await task;
            if (!failures.IsEmpty)
            {
                throw new InvalidOperationException(string.Join(Environment.NewLine, failures));
            }
        }

        private static FlowtideDotNet.Substrait.Plan BuildPlan(Options options)
        {
            var builder = new SqlPlanBuilder();
            if (options.Shape == "chain")
            {
                builder.AddTableDefinition("transactions", new NamedStruct()
                {
                    Names = new List<string>() { "tx_id", "tx_date", "account_id", "amount", "payload" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type(), new StringType()
                        }
                    }
                });
                builder.AddTableDefinition("accounts", new NamedStruct()
                {
                    Names = new List<string>() { "account_id", "customer_id", "account_name" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new Int64Type(), new StringType()
                        }
                    }
                });
                builder.AddTableDefinition("customers", new NamedStruct()
                {
                    Names = new List<string>() { "customer_id", "customer_name" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new StringType()
                        }
                    }
                });
                builder.Sql(@"
                    INSERT INTO output
                    SELECT t.tx_id, t.tx_date, t.amount, t.payload, a.account_name, c.customer_name
                    FROM transactions t
                    INNER JOIN accounts a ON t.account_id = a.account_id
                    INNER JOIN customers c ON a.customer_id = c.customer_id");
            }
            else if (options.Shape == "agg" || options.Shape == "agg-minmax")
            {
                builder.AddTableDefinition("transactions", new NamedStruct()
                {
                    Names = new List<string>() { "tx_id", "tx_date", "account_id", "amount", "payload" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type(), new StringType()
                        }
                    }
                });
                if (options.Shape == "agg-minmax")
                {
                    builder.Sql(@"
                        INSERT INTO output
                        SELECT t.account_id, COUNT(*), SUM(t.amount), MIN(t.amount), MAX(t.amount)
                        FROM transactions t
                        GROUP BY t.account_id");
                }
                else
                {
                    builder.Sql(@"
                        INSERT INTO output
                        SELECT t.account_id, COUNT(*), SUM(t.amount)
                        FROM transactions t
                        GROUP BY t.account_id");
                }
            }
            else if (options.Shape == "win" || options.Shape == "win-desc")
            {
                builder.AddTableDefinition("transactions", new NamedStruct()
                {
                    Names = new List<string>() { "tx_id", "tx_date", "account_id", "amount", "payload" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type(), new StringType()
                        }
                    }
                });
                if (options.Shape == "win-desc")
                {
                    builder.Sql(@"
                        INSERT INTO output
                        SELECT t.account_id, t.tx_id, t.amount
                        FROM transactions t
                        WHERE ROW_NUMBER() OVER (PARTITION BY t.account_id ORDER BY t.tx_id DESC) = 1");
                }
                else
                {
                    builder.Sql(@"
                        INSERT INTO output
                        SELECT t.account_id, t.tx_id,
                               ROW_NUMBER() OVER (PARTITION BY t.account_id ORDER BY t.tx_id) AS rn,
                               SUM(t.amount) OVER (PARTITION BY t.account_id ORDER BY t.tx_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum
                        FROM transactions t");
                }
            }
            else if (options.Shape == "sink")
            {
                builder.AddTableDefinition("transactions", new NamedStruct()
                {
                    Names = new List<string>() { "tx_id", "tx_date", "account_id", "amount", "payload" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type(), new StringType()
                        }
                    }
                });
                builder.Sql(@"
                    INSERT INTO output
                    SELECT t.account_id, t.tx_id, t.tx_date, t.amount, t.payload
                    FROM transactions t");
            }
            else if (options.Shape == "merge")
            {
                builder.AddTableDefinition("transactions", new NamedStruct()
                {
                    Names = new List<string>() { "tx_id", "tx_date", "account_id", "amount", "payload" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type(), new StringType()
                        }
                    }
                });
                builder.AddTableDefinition("accounts", new NamedStruct()
                {
                    Names = new List<string>() { "account_id", "account_name" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new StringType()
                        }
                    }
                });
                builder.Sql(@"
                    INSERT INTO output
                    SELECT t.tx_id, t.tx_date, t.amount, t.payload, a.account_name
                    FROM transactions t
                    INNER JOIN accounts a ON t.account_id = a.account_id");
            }
            else
            {
                builder.AddTableDefinition("transactions", new NamedStruct()
                {
                    Names = new List<string>() { "tx_id", "tx_date", "account_id", "product_id", "amount", "payload" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type(), new Int64Type(), new StringType()
                        }
                    }
                });
                builder.AddTableDefinition("accounts", new NamedStruct()
                {
                    Names = new List<string>() { "account_id", "account_name" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new StringType()
                        }
                    }
                });
                builder.AddTableDefinition("products", new NamedStruct()
                {
                    Names = new List<string>() { "product_id", "product_name" },
                    Struct = new Struct()
                    {
                        Types = new List<SubstraitBaseType>()
                        {
                            new Int64Type(), new StringType()
                        }
                    }
                });
                builder.Sql(@"
                    INSERT INTO output
                    SELECT t.tx_id, t.tx_date, t.amount, t.payload, a.account_name, p.product_name
                    FROM transactions t
                    INNER JOIN accounts a ON t.account_id = a.account_id
                    INNER JOIN products p ON t.product_id = p.product_id");
            }

            return PlanOptimizer.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { MultiJoin = true });
        }
    }
}
