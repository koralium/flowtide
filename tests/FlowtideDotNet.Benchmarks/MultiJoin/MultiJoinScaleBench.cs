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
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Sql;
using FlowtideDotNet.Substrait.Type;
using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Runtime.CompilerServices;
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
            "[--cache-pages 15000] [--payload-bytes 180] [--dim-payload-bytes 0] [--batch-size 4096] " +
            "[--window 250000] [--shape chain|chain-left|star|star-left|merge|merge-left|agg|agg-minmax|win|win-desc|sink] [--lookup-updates 5000] " +
            "[--checkpoint-every 0] [--staged on|off] [--staged-mb 0] [--min-swap-mb 32] [--drain-pages 32] " +
            "[--sequential] [--dim-order sequential|scattered] [--early-dim-load] [--sink-accounting auto|count-only|weighted] " +
            "[--exec-mode onwatermark|oncheckpoint|hybrid] [--separator-mode full|lengths|truncated] [--diagnostics] [--state-dir path] [--memory-state] [--seed 42] [--verify-harness]";

        internal sealed class Options
        {
            public long Rows { get; set; } = 5_000_000;
            public int Accounts { get; set; } = 100_000;
            public int Dim2 { get; set; } = 20_000;
            public int CachePages { get; set; } = 15_000;
            public int PayloadBytes { get; set; } = 180;
            public int DimPayloadBytes { get; set; } = 0;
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
            public string DimOrder { get; set; } = "sequential";
            public bool EarlyDimLoad { get; set; }
            public string SinkAccounting { get; set; } = "auto";
            public ExecutionMode ExecMode { get; set; } = ExecutionMode.OnWatermark;
            public SeparatorMode? SeparatorModeOverride { get; set; }
            public bool Diagnostics { get; set; }
            public string? StateDirectory { get; set; }
            public bool MemoryState { get; set; }
            public long Seed { get; set; } = 42;
            public bool VerifyHarness { get; set; }

            public bool IsSingleInputShape =>
                Shape == "agg" || Shape == "agg-minmax" || Shape == "win" || Shape == "win-desc" || Shape == "sink";

            public bool UseWeightedSink =>
                SinkAccounting == "weighted" ||
                (SinkAccounting == "auto" && Shape.EndsWith("-left", StringComparison.Ordinal));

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
                    if (arg == "--early-dim-load")
                    {
                        opt.EarlyDimLoad = true;
                        continue;
                    }
                    if (arg == "--verify-harness")
                    {
                        opt.VerifyHarness = true;
                        continue;
                    }
                    if (arg == "--diagnostics")
                    {
                        opt.Diagnostics = true;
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
                        case "--dim-payload-bytes":
                            opt.DimPayloadBytes = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--batch-size":
                            opt.BatchSize = int.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--window":
                            opt.WindowRows = long.Parse(val, CultureInfo.InvariantCulture);
                            break;
                        case "--shape":
                            opt.Shape = val.ToLowerInvariant();
                            if (opt.Shape != "chain" && opt.Shape != "chain-left" && opt.Shape != "star" && opt.Shape != "star-left" && opt.Shape != "merge" && opt.Shape != "merge-left" && opt.Shape != "agg" && opt.Shape != "agg-minmax" && opt.Shape != "win" && opt.Shape != "win-desc" && opt.Shape != "sink")
                            {
                                throw new ArgumentException($"Unknown shape '{val}', expected 'chain', 'chain-left', 'star', 'star-left', 'merge', 'merge-left', 'agg', 'agg-minmax', 'win', 'win-desc', or 'sink'.");
                            }
                            break;
                        case "--dim-order":
                            opt.DimOrder = val.ToLowerInvariant();
                            if (opt.DimOrder != "sequential" && opt.DimOrder != "scattered")
                            {
                                throw new ArgumentException($"Invalid --dim-order value '{val}', expected 'sequential' or 'scattered'.");
                            }
                            break;
                        case "--sink-accounting":
                            opt.SinkAccounting = val.ToLowerInvariant();
                            if (opt.SinkAccounting != "auto" && opt.SinkAccounting != "count-only" && opt.SinkAccounting != "weighted")
                            {
                                throw new ArgumentException($"Invalid --sink-accounting value '{val}', expected 'auto', 'count-only', or 'weighted'.");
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
                        case "--separator-mode":
                            if (val.Equals("full", StringComparison.OrdinalIgnoreCase) || val.Equals("fullkeys", StringComparison.OrdinalIgnoreCase))
                            {
                                opt.SeparatorModeOverride = SeparatorMode.FullKeys;
                            }
                            else if (val.Equals("lengths", StringComparison.OrdinalIgnoreCase))
                            {
                                opt.SeparatorModeOverride = SeparatorMode.Lengths;
                            }
                            else if (val.Equals("truncated", StringComparison.OrdinalIgnoreCase))
                            {
                                opt.SeparatorModeOverride = SeparatorMode.Truncated;
                            }
                            else
                            {
                                throw new ArgumentException($"Invalid --separator-mode value '{val}', expected 'full', 'lengths', or 'truncated'.");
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
                if (opt.DimPayloadBytes < 0) throw new ArgumentException("--dim-payload-bytes must be >= 0.");
                if (opt.BatchSize <= 0) throw new ArgumentException("--batch-size must be > 0.");
                if (opt.WindowRows <= 0) throw new ArgumentException("--window must be > 0.");
                if (opt.LookupUpdates < 0) throw new ArgumentException("--lookup-updates must be >= 0.");
                if (opt.CheckpointEvery < 0) throw new ArgumentException("--checkpoint-every must be >= 0.");
                if (opt.StagedMb < 0) throw new ArgumentException("--staged-mb must be >= 0.");
                if (opt.MinSwapMb < 0) throw new ArgumentException("--min-swap-mb must be >= 0.");
                if (opt.DrainPages <= 0) throw new ArgumentException("--drain-pages must be > 0.");
                if (opt.EarlyDimLoad && opt.IsSingleInputShape)
                {
                    throw new ArgumentException($"--early-dim-load is not supported for single-input shape '{opt.Shape}'.");
                }
                if (opt.SinkAccounting == "weighted" && opt.Shape == "sink")
                {
                    throw new ArgumentException("--sink-accounting weighted is not supported for shape 'sink'.");
                }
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
            public long StagedBufferedBytes;
            public long StagedBuckets;
            public long WaveSwitches;
            public long NullableStagedBatches;
            public double StagedBackpressureMs;
            public double StagedRootFlushMs;
            public double SecondaryInsertMs;
            public double SecondaryBarrierMs;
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
            private readonly struct TagKey : IEquatable<TagKey>
            {
                private readonly KeyValuePair<string, object?>[] _pairs;
                private readonly int _hash;

                public TagKey(ReadOnlySpan<KeyValuePair<string, object?>> tags)
                {
                    if (tags.Length == 0)
                    {
                        _pairs = Array.Empty<KeyValuePair<string, object?>>();
                        _hash = 0;
                        return;
                    }
                    var arr = tags.ToArray();
                    if (arr.Length > 1)
                    {
                        Array.Sort(arr, static (a, b) => StringComparer.Ordinal.Compare(a.Key, b.Key));
                    }
                    _pairs = arr;
                    var hc = new HashCode();
                    for (int i = 0; i < arr.Length; i++)
                    {
                        hc.Add(arr[i].Key, StringComparer.Ordinal);
                        hc.Add(arr[i].Value);
                    }
                    _hash = hc.ToHashCode();
                }

                public bool Equals(TagKey other)
                {
                    if (_hash != other._hash || _pairs.Length != other._pairs.Length)
                    {
                        return false;
                    }
                    for (int i = 0; i < _pairs.Length; i++)
                    {
                        if (!string.Equals(_pairs[i].Key, other._pairs[i].Key, StringComparison.Ordinal) ||
                            !Equals(_pairs[i].Value, other._pairs[i].Value))
                        {
                            return false;
                        }
                    }
                    return true;
                }

                public override bool Equals(object? obj) => obj is TagKey other && Equals(other);
                public override int GetHashCode() => _hash;
            }

            private readonly struct SeriesKey : IEquatable<SeriesKey>
            {
                private readonly Instrument _instrument;
                private readonly TagKey _tags;
                private readonly int _hash;

                public SeriesKey(Instrument instrument, TagKey tags)
                {
                    _instrument = instrument;
                    _tags = tags;
                    _hash = HashCode.Combine(RuntimeHelpers.GetHashCode(instrument), tags.GetHashCode());
                }

                public bool Equals(SeriesKey other) => ReferenceEquals(_instrument, other._instrument) && _tags.Equals(other._tags);
                public override bool Equals(object? obj) => obj is SeriesKey other && Equals(other);
                public override int GetHashCode() => _hash;
            }

            private readonly string _meterPrefix;
            private readonly MeterListener _listener;
            private readonly object _lock = new object();
            private readonly Dictionary<string, Dictionary<SeriesKey, long>> _seriesByMetric = new(StringComparer.Ordinal);

            private double _insertMs;
            private long _insertCalls;
            private double _stagedInsertMs;
            private double _stagedBackpressureMs;
            private double _stagedRootFlushMs;
            private double _secondaryInsertMs;
            private double _secondaryBarrierMs;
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
                string name = instrument.Name;
                switch (name)
                {
                    case "flowtide_lru_table_size":
                    case "flowtide_cache_read_hits":
                    case "flowtide_cache_read_misses":
                    case "flowtide_s3fifo_small_queue_evictions":
                    case "flowtide_deferred_rows":
                    case "flowtide_staged_swaps":
                    case "flowtide_staged_buffered_bytes":
                    case "flowtide_staged_buckets":
                    case "flowtide_outer_wave_switches":
                    case "flowtide_outer_nullable_staged_batches":
                    {
                        var key = new SeriesKey(instrument, new TagKey(tags));
                        lock (_lock)
                        {
                            if (!_seriesByMetric.TryGetValue(name, out var map))
                            {
                                map = new Dictionary<SeriesKey, long>();
                                _seriesByMetric[name] = map;
                            }
                            if (instrument.IsObservable)
                            {
                                map[key] = value;
                            }
                            else
                            {
                                map.TryGetValue(key, out long cur);
                                map[key] = cur + value;
                            }
                        }
                        break;
                    }
                }
            }

            private long SumMetricLocked(string name)
            {
                if (!_seriesByMetric.TryGetValue(name, out var map))
                {
                    return 0;
                }
                long total = 0;
                foreach (var v in map.Values)
                {
                    total += v;
                }
                return total;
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
                    case "flowtide_staged_backpressure_ms":
                        lock (_lock) { _stagedBackpressureMs += value; }
                        break;
                    case "flowtide_staged_root_flush_ms":
                        lock (_lock) { _stagedRootFlushMs += value; }
                        break;
                    case "flowtide_secondary_insert_ms":
                        lock (_lock) { _secondaryInsertMs += value; }
                        break;
                    case "flowtide_secondary_barrier_ms":
                        lock (_lock) { _secondaryBarrierMs += value; }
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
                        CachePages = SumMetricLocked("flowtide_lru_table_size"),
                        CacheHits = SumMetricLocked("flowtide_cache_read_hits"),
                        CacheMisses = SumMetricLocked("flowtide_cache_read_misses"),
                        SmallEvictions = SumMetricLocked("flowtide_s3fifo_small_queue_evictions"),
                        DeferredRows = SumMetricLocked("flowtide_deferred_rows"),
                        InsertMs = _insertMs,
                        InsertCalls = _insertCalls,
                        StagedInsertMs = _stagedInsertMs,
                        StagedSwaps = SumMetricLocked("flowtide_staged_swaps"),
                        StagedBufferedBytes = SumMetricLocked("flowtide_staged_buffered_bytes"),
                        StagedBuckets = SumMetricLocked("flowtide_staged_buckets"),
                        WaveSwitches = SumMetricLocked("flowtide_outer_wave_switches"),
                        NullableStagedBatches = SumMetricLocked("flowtide_outer_nullable_staged_batches"),
                        StagedBackpressureMs = _stagedBackpressureMs,
                        StagedRootFlushMs = _stagedRootFlushMs,
                        SecondaryInsertMs = _secondaryInsertMs,
                        SecondaryBarrierMs = _secondaryBarrierMs,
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
                lock (_lock)
                {
                    _seriesByMetric.Clear();
                }
            }
        }

        private sealed class PhaseAccounting
        {
            private long _emittedRows;
            private long _positiveRows;
            private long _negativeRows;
            private long _positiveWeightMass;
            private long _negativeWeightMass;
            private long _netWeight;
            private long _netNullDimWeight;
            private long _nullDimPositiveRows;

            public long EmittedRows => Interlocked.Read(ref _emittedRows);
            public long PositiveRows => Interlocked.Read(ref _positiveRows);
            public long NegativeRows => Interlocked.Read(ref _negativeRows);
            public long PositiveWeightMass => Interlocked.Read(ref _positiveWeightMass);
            public long NegativeWeightMass => Interlocked.Read(ref _negativeWeightMass);
            public long NetWeight => Interlocked.Read(ref _netWeight);
            public long NetNullDimWeight => Interlocked.Read(ref _netNullDimWeight);
            public long NullDimPositiveRows => Interlocked.Read(ref _nullDimPositiveRows);

            public long AddCountOnly(int count) => Interlocked.Add(ref _emittedRows, count);

            public long AddWeighted(
                int count,
                long positiveRows,
                long negativeRows,
                long positiveWeightMass,
                long negativeWeightMass,
                long netWeight,
                long netNullDimWeight = 0,
                long nullDimPositiveRows = 0)
            {
                if (positiveRows != 0) Interlocked.Add(ref _positiveRows, positiveRows);
                if (negativeRows != 0) Interlocked.Add(ref _negativeRows, negativeRows);
                if (positiveWeightMass != 0) Interlocked.Add(ref _positiveWeightMass, positiveWeightMass);
                if (negativeWeightMass != 0) Interlocked.Add(ref _negativeWeightMass, negativeWeightMass);
                if (netWeight != 0) Interlocked.Add(ref _netWeight, netWeight);
                if (netNullDimWeight != 0) Interlocked.Add(ref _netNullDimWeight, netNullDimWeight);
                if (nullDimPositiveRows != 0) Interlocked.Add(ref _nullDimPositiveRows, nullDimPositiveRows);
                return Interlocked.Add(ref _emittedRows, count);
            }
        }

        private sealed class BenchControl
        {
            private readonly Options _options;
            private readonly MetricsTracker _metrics;
            private readonly string _dim2Name;
            private readonly object _windowLock = new object();

            private readonly PhaseAccounting _loadAccounting = new();
            private readonly PhaseAccounting _lookupAccounting = new();
            private int _dimSourcesSent;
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

            public PhaseAccounting LoadAccounting => _loadAccounting;
            public PhaseAccounting LookupAccounting => _lookupAccounting;
            public long LoadSinkRows => _loadAccounting.EmittedRows;
            public long LoadSinkNetWeight => _loadAccounting.NetWeight;
            public long LoadSinkRetractions => _loadAccounting.NegativeRows;
            public long LookupSinkRows => _lookupAccounting.EmittedRows;
            public MetricsSnapshot? LoadStartSnapshot
            {
                get
                {
                    lock (_windowLock)
                    {
                        return _loadStart;
                    }
                }
            }

            public void MarkDimensionSourceSent()
            {
                int expected = (_options.Shape == "merge" || _options.Shape == "merge-left") ? 1 : 2;
                if (Interlocked.Increment(ref _dimSourcesSent) >= expected)
                {
                    DimensionsReady.TrySetResult();
                }
            }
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
                    _lookupAccounting.AddCountOnly(count);
                    return;
                }
                long total = _loadAccounting.AddCountOnly(count);
                MaybePrintWindow(total);
            }

            public void OnSinkRowsWeighted(
                int count,
                long positiveRows,
                long negativeRows,
                long positiveWeightMass,
                long negativeWeightMass,
                long netWeight,
                long netNullDimWeight,
                long nullDimPositiveRows)
            {
                if (Volatile.Read(ref _inLookupPhase))
                {
                    _lookupAccounting.AddWeighted(count, positiveRows, negativeRows, positiveWeightMass, negativeWeightMass, netWeight, netNullDimWeight, nullDimPositiveRows);
                    return;
                }
                long total = _loadAccounting.AddWeighted(count, positiveRows, negativeRows, positiveWeightMass, negativeWeightMass, netWeight, netNullDimWeight, nullDimPositiveRows);
                MaybePrintWindow(total);
            }

            private void MaybePrintWindow(long total)
            {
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
                    long total = _loadAccounting.EmittedRows;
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
                bool dim2Ready = _options.Shape == "merge" || _options.Shape == "merge-left" || GetWatermarkValue(watermark, _dim2Name) >= 1;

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
                if (_options.EarlyDimLoad && _table == "transactions")
                {
                    // Realistic initial-load mode: transactions does NOT emit an empty Watermark(1) or InitialDataDoneEvent
                    // before loading; it streams directly inside SendInitial right after dimension sources finish sending.
                    await StreamTransactionsAsync(output, null);
                    return;
                }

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

                if (_options.EarlyDimLoad && (_table == "accounts" || _table == "customers" || _table == "products"))
                {
                    _control.MarkDimensionSourceSent();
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

            private static long NextCoprime(long start, long modulus)
            {
                long candidate = Math.Max(1, start % Math.Max(1, modulus));
                while (Gcd(candidate, modulus) != 1)
                {
                    candidate++;
                    if (candidate >= modulus)
                    {
                        candidate = 1;
                    }
                }
                return candidate;
            }

            private static long Gcd(long a, long b)
            {
                while (b != 0)
                {
                    long t = a % b;
                    a = b;
                    b = t;
                }
                return a;
            }

            private async Task SendAccountsInitial(IngressOutput<StreamEventBatch> output)
            {
                int total = _options.Accounts;
                int batchSize = Math.Min(_options.BatchSize, total);
                long stride = (_options.DimOrder == "scattered" && total > 1)
                    ? NextCoprime(total / 3 + 7, total)
                    : 1;
                int nameBufLen = Math.Max(64, _options.DimPayloadBytes);
                var nameBuf = new byte[nameBufLen];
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
                        long seq = start + i;
                        long id = stride == 1 ? seq : (seq * stride) % total;
                        long custId = Mix64(id ^ 0x12345678L) % _options.Dim2;
                        weights.Add(1);
                        iterations.Add(0);
                        AppendAccountRow(cols, nameBuf, id, custId, version: 0);
                    }
                    await output.SendAsync(new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols))));
                }
            }

            private async Task SendDim2Initial(IngressOutput<StreamEventBatch> output)
            {
                int total = _options.Dim2;
                int batchSize = Math.Min(_options.BatchSize, total);
                long stride = (_options.DimOrder == "scattered" && total > 1)
                    ? NextCoprime(total / 3 + 11, total)
                    : 1;
                int nameBufLen = Math.Max(64, _options.DimPayloadBytes);
                var nameBuf = new byte[nameBufLen];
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
                        long seq = start + i;
                        long id = stride == 1 ? seq : (seq * stride) % total;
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
                                {
                                    int emitLen = FormatCanonicalName(nameBuf, "cust_"u8, id, version: 0, _options.DimPayloadBytes, (byte)'d');
                                    cols[c].Add(new StringValue(nameBuf.AsMemory(0, emitLen)));
                                    break;
                                }
                                case "product_name":
                                {
                                    int emitLen = FormatCanonicalName(nameBuf, "prod_"u8, id, version: 0, _options.DimPayloadBytes, (byte)'d');
                                    cols[c].Add(new StringValue(nameBuf.AsMemory(0, emitLen)));
                                    break;
                                }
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
                var nameBuf = new byte[Math.Max(64, _options.DimPayloadBytes)];
                var accountVersions = new int[_options.Accounts];
                long seed = _options.Seed;

                await output.EnterCheckpointLock();
                try
                {
                    for (int start = 0; start < totalUpdates && !output.CancellationToken.IsCancellationRequested; start += batchSize)
                    {
                        int count = Math.Min(batchSize, totalUpdates - start);
                        int rows = count * 2; // delete current version + insert next version
                        var cols = new IColumn[_columns.Count];
                        var weights = new PrimitiveList<int>(MemoryAllocator, rows);
                        var iterations = new PrimitiveList<uint>(MemoryAllocator, rows);
                        for (int c = 0; c < cols.Length; c++)
                        {
                            cols[c] = Column.Create(MemoryAllocator);
                        }

                        for (int i = 0; i < count; i++)
                        {
                            long accId = Mix64(((start + i) ^ seed) ^ 0x55AA55AA55AAL) % _options.Accounts;
                            long custId = Mix64(accId ^ 0x12345678L) % _options.Dim2;
                            int prevVersion = accountVersions[accId];
                            int nextVersion = prevVersion + 1;
                            accountVersions[accId] = nextVersion;

                            // Retract exact previous version
                            weights.Add(-1);
                            iterations.Add(0);
                            AppendAccountRow(cols, nameBuf, accId, custId, prevVersion);

                            // Insert distinct next version
                            weights.Add(1);
                            iterations.Add(0);
                            AppendAccountRow(cols, nameBuf, accId, custId, nextVersion);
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

            private void AppendAccountRow(IColumn[] cols, byte[] nameBuf, long accId, long custId, int version)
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
                        {
                            int emitLen = FormatCanonicalName(nameBuf, "acc_"u8, accId, version, _options.DimPayloadBytes, (byte)'a');
                            cols[c].Add(new StringValue(nameBuf.AsMemory(0, emitLen)));
                            break;
                        }
                        default:
                            cols[c].Add(new Int64Value(accId));
                            break;
                    }
                }
            }

            internal static int FormatCanonicalName(byte[] buffer, ReadOnlySpan<byte> initialPrefix, long id, int version, int dimPayloadBytes, byte padByte)
            {
                int pos = 0;
                if (version == 0)
                {
                    initialPrefix.CopyTo(buffer);
                    pos = initialPrefix.Length;
                    Utf8Formatter.TryFormat(id, buffer.AsSpan(pos), out int idWritten);
                    pos += idWritten;
                }
                else
                {
                    "upd_"u8.CopyTo(buffer);
                    pos = 4;
                    Utf8Formatter.TryFormat(id, buffer.AsSpan(pos), out int idWritten);
                    pos += idWritten;
                    "_v"u8.CopyTo(buffer.AsSpan(pos));
                    pos += 2;
                    Utf8Formatter.TryFormat(version, buffer.AsSpan(pos), out int verWritten);
                    pos += verWritten;
                }
                int emitLen = dimPayloadBytes > pos ? dimPayloadBytes : pos;
                if (emitLen > pos)
                {
                    buffer.AsSpan(pos, emitLen - pos).Fill(padByte);
                }
                return emitLen;
            }

            internal static long Mix64(long value)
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
            private readonly Action<StreamEventBatch>? _onVerifyBatch;

            public BenchSinkFactory(Options options, BenchControl control, Action<StreamEventBatch>? onVerifyBatch = null) : base("*")
            {
                _options = options;
                _control = control;
                _onVerifyBatch = onVerifyBatch;
            }

            public override IStreamEgressVertex CreateSink(WriteRelation writeRelation, IFunctionsRegister functionsRegister, ExecutionDataflowBlockOptions dataflowBlockOptions)
            {
                if (_options.Shape == "sink")
                {
                    return new BenchGroupedSinkOperator(_options.ExecMode, _control, writeRelation, dataflowBlockOptions);
                }
                int firstDimCol = _options.IsSingleInputShape ? int.MaxValue : 4;
                if (_onVerifyBatch != null)
                {
                    return new VerifyingWeightedBenchSinkOperator(_control, firstDimCol, _onVerifyBatch, dataflowBlockOptions);
                }
                if (_options.UseWeightedSink)
                {
                    return new WeightedBenchSinkOperator(_control, firstDimCol, dataflowBlockOptions);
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

        private sealed class WeightedBenchSinkOperator : WriteBaseOperator
        {
            private readonly BenchControl _control;
            private readonly int _firstDimCol;

            public WeightedBenchSinkOperator(BenchControl control, int firstDimCol, ExecutionDataflowBlockOptions options) : base(options)
            {
                _control = control;
                _firstDimCol = firstDimCol;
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
                AccumulateWeightedBatch(msg, _firstDimCol, _control);
                return Task.CompletedTask;
            }

            protected override Task OnWatermark(Watermark watermark)
            {
                _control.OnSinkWatermark(watermark);
                return Task.CompletedTask;
            }
        }

        private sealed class VerifyingWeightedBenchSinkOperator : WriteBaseOperator
        {
            private readonly BenchControl _control;
            private readonly int _firstDimCol;
            private readonly Action<StreamEventBatch> _onVerifyBatch;

            public VerifyingWeightedBenchSinkOperator(
                BenchControl control,
                int firstDimCol,
                Action<StreamEventBatch> onVerifyBatch,
                ExecutionDataflowBlockOptions options) : base(options)
            {
                _control = control;
                _firstDimCol = firstDimCol;
                _onVerifyBatch = onVerifyBatch;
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
                _onVerifyBatch(msg);
                AccumulateWeightedBatch(msg, _firstDimCol, _control);
                return Task.CompletedTask;
            }

            protected override Task OnWatermark(Watermark watermark)
            {
                _control.OnSinkWatermark(watermark);
                return Task.CompletedTask;
            }
        }

        private static void AccumulateWeightedBatch(StreamEventBatch msg, int firstDimCol, BenchControl control)
        {
            var weights = msg.Data.Weights.Span;
            var cols = msg.Data.EventBatchData.Columns;
            bool checkDimNulls = firstDimCol < cols.Count;
            long posRows = 0;
            long negRows = 0;
            long posMass = 0;
            long negMass = 0;
            long netWeight = 0;
            long netNullDimWeight = 0;
            long nullDimPosRows = 0;
            for (int i = 0; i < weights.Length; i++)
            {
                int w = weights[i];
                netWeight += w;
                if (w > 0)
                {
                    posRows++;
                    posMass += w;
                }
                else if (w < 0)
                {
                    negRows++;
                    negMass += -(long)w;
                }
                if (checkDimNulls)
                {
                    for (int c = firstDimCol; c < cols.Count; c++)
                    {
                        if (cols[c].GetTypeAt(i, default) == ArrowTypeId.Null)
                        {
                            netNullDimWeight += w;
                            if (w > 0)
                            {
                                nullDimPosRows++;
                            }
                            break;
                        }
                    }
                }
            }
            control.OnSinkRowsWeighted(msg.Data.Count, posRows, negRows, posMass, negMass, netWeight, netNullDimWeight, nullDimPosRows);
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

            if (options.VerifyHarness)
            {
                return await VerifyHarnessSelfTestAsync();
            }

            return await RunWithOptionsAsync(options, onVerifyBatch: null, onLoadEndSnapshot: null);
        }

        private static async Task<int> RunWithOptionsAsync(
            Options options,
            Action<StreamEventBatch>? onVerifyBatch,
            Action<MetricsSnapshot>? onLoadEndSnapshot)
        {

            string dim2Name = (options.Shape == "chain" || options.Shape == "chain-left") ? "customers" : "products";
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
            Console.WriteLine($"  rows={options.Rows:N0}  accounts={options.Accounts:N0}  {dim2Name}={options.Dim2:N0}  payloadBytes={options.PayloadBytes}  dimPayloadBytes={options.DimPayloadBytes}  batchSize={options.BatchSize:N0}");
            Console.WriteLine($"  order={(options.Sequential ? "sequential" : "scattered")}  dimOrder={options.DimOrder}  earlyDimLoad={options.EarlyDimLoad}  sinkAccounting={(options.UseWeightedSink ? "weighted" : "count-only")}  seed={options.Seed}  execMode={options.ExecMode}");
            Console.WriteLine($"  cachePages={options.CachePages:N0} (~{options.CachePages * 32.0 / 1024.0:F0} MB)  staged={stagedDesc}  window={options.WindowRows:N0}  lookupUpdates={options.LookupUpdates:N0}");
            Console.WriteLine($"  stateDir={runDir}  persistent={(options.MemoryState ? "memory" : "disk")}  tempFileCache=disk");
            Console.WriteLine();

            var failures = new ConcurrentQueue<string>();

            bool prevBEpsilonStatsEnabled = FlowtideDotNet.Core.Operators.BEpsilonStats.Enabled;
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
                connectors.AddSink(new BenchSinkFactory(options, control, onVerifyBatch));

                using var reservoir = new ReservoirPersistentStorage(new ReservoirStorageOptions()
                {
                    FileProvider = options.MemoryState
                        ? new MemoryFileProvider()
                        : new LocalDiskProvider(Path.Join(runDir, "state"))
                });

                var treeDiagnostics = options.Diagnostics ? new TreeDiagnosticsRecorder() : null;
                if (options.Diagnostics)
                {
                    FlowtideDotNet.Core.Operators.BEpsilonStats.Reset();
                    FlowtideDotNet.Core.Operators.BEpsilonStats.Enabled = true;
                }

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
                        SeparatorModeOverride = options.SeparatorModeOverride,
                        TreeDiagnostics = treeDiagnostics,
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
                    string expectedOp = isAggShape ? "Aggregation" : isWinShape ? "BulkWindowOperator" : isSinkShape ? "ColumnGroupedWrite" : (options.Shape == "merge" || options.Shape == "merge-left") ? "Merge Join Bulk" : "Multi Join";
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

                    long wholeRunStartTs = Stopwatch.GetTimestamp();
                    await stream.StartAsync();

                    await WaitOrFail(control.DimensionsReady.Task, failures);
                    var fallbackStartSnap = metrics.Snapshot(0);

                    await WaitOrFail(control.LoadDone.Task, failures);
                    control.PrintFinalWindowIfNeeded();
                    var startSnap = control.LoadStartSnapshot ?? fallbackStartSnap;
                    var loadEndSnap = metrics.Snapshot(control.LoadSinkRows);
                    double loadSec = Math.Max(1e-6, Stopwatch.GetElapsedTime(startSnap.Timestamp, loadEndSnap.Timestamp).TotalSeconds);
                    double wholeLoadSec = Math.Max(1e-6, Stopwatch.GetElapsedTime(wholeRunStartTs, loadEndSnap.Timestamp).TotalSeconds);

                    bool isLeftShape = options.Shape.EndsWith("-left", StringComparison.Ordinal);
                    if (isAggShape || options.Shape == "win-desc")
                    {
                        if (control.LoadSinkRows <= 0 || control.LoadSinkRows > options.Accounts)
                        {
                            throw new InvalidOperationException($"Expected 1..{options.Accounts:N0} output rows in Phase 1, got {control.LoadSinkRows:N0}.");
                        }
                    }
                    else if (options.UseWeightedSink)
                    {
                        if (control.LoadAccounting.NetWeight != options.Rows)
                        {
                            throw new InvalidOperationException($"Expected net weight {options.Rows:N0} in Phase 1, got {control.LoadAccounting.NetWeight:N0} (emitted={control.LoadAccounting.EmittedRows:N0}, pos={control.LoadAccounting.PositiveRows:N0}, neg={control.LoadAccounting.NegativeRows:N0}).");
                        }
                        if (!isSingleInputShape && control.LoadAccounting.NetNullDimWeight != 0)
                        {
                            throw new InvalidOperationException($"Expected 0 net NULL-dimension rows in Phase 1 complete-dimension load, got {control.LoadAccounting.NetNullDimWeight:N0} (nullPos={control.LoadAccounting.NullDimPositiveRows:N0}).");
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
                    long inputRows = options.Rows;
                    long emittedRows = control.LoadAccounting.EmittedRows;
                    string extraSuffix = isSinkShape
                        ? $" | checksum=0x{control.SinkChecksum:X16}"
                        : options.UseWeightedSink
                            ? string.Format(
                                CultureInfo.InvariantCulture,
                                " | pos={0:N0}(mass={1:N0}) neg={2:N0}(mass={3:N0}) net={4:N0} nullDims={5:N0} amp={6:F3}x",
                                control.LoadAccounting.PositiveRows,
                                control.LoadAccounting.PositiveWeightMass,
                                control.LoadAccounting.NegativeRows,
                                control.LoadAccounting.NegativeWeightMass,
                                control.LoadAccounting.NetWeight,
                                control.LoadAccounting.NetNullDimWeight,
                                (double)emittedRows / Math.Max(1, inputRows))
                            : string.Empty;
                    Console.WriteLine(string.Format(
                        CultureInfo.InvariantCulture,
                        "Phase 1 (Load)   : in={0:N0} ({1:N0} in/s) out={2:N0} ({3:N0} out/s) in {4:F2}s (whole={5:F2}s) | ins={6:F0}ms ({7:N0} calls) stgIns={8:F0}ms ({9:N0} swaps, waves={10:N0} nullStg={11:N0} bp={12:F0}ms rf={13:F0}ms) secIns={14:F0}ms secBar={15:F0}ms lkp={16:F0}ms tmpR={17:F0}ms tmpW={18:F0}ms | hit={19:F1}% misses={20:N0} | peakRSS={21:F0} MB{22}",
                        inputRows,
                        inputRows / loadSec,
                        emittedRows,
                        emittedRows / loadSec,
                        loadSec,
                        wholeLoadSec,
                        loadEndSnap.InsertMs - startSnap.InsertMs,
                        loadEndSnap.InsertCalls - startSnap.InsertCalls,
                        loadEndSnap.StagedInsertMs - startSnap.StagedInsertMs,
                        loadEndSnap.StagedSwaps,
                        loadEndSnap.WaveSwitches,
                        loadEndSnap.NullableStagedBatches,
                        loadEndSnap.StagedBackpressureMs - startSnap.StagedBackpressureMs,
                        loadEndSnap.StagedRootFlushMs - startSnap.StagedRootFlushMs,
                        loadEndSnap.SecondaryInsertMs - startSnap.SecondaryInsertMs,
                        loadEndSnap.SecondaryBarrierMs - startSnap.SecondaryBarrierMs,
                        loadEndSnap.LookupMs - startSnap.LookupMs,
                        loadEndSnap.TmpReadMs - startSnap.TmpReadMs,
                        loadEndSnap.TmpWriteMs - startSnap.TmpWriteMs,
                        totalHitPct,
                        totalMiss,
                        proc.PeakWorkingSet64 / (1024.0 * 1024.0),
                        extraSuffix));
                    onLoadEndSnapshot?.Invoke(loadEndSnap);
                    if (options.Diagnostics)
                    {
                        Console.WriteLine(string.Format(
                            CultureInfo.InvariantCulture,
                            "BEpsilonStats    : rootFlushes={0} directLeaf={1} l1Flushes={2} cascades={3} pass1={4} bufPagesW={5} bufPagesR={6} peakBufMB={7:F1} upperRoutes={8} rfL1Waits={9}",
                            FlowtideDotNet.Core.Operators.BEpsilonStats.RootFlushes,
                            FlowtideDotNet.Core.Operators.BEpsilonStats.DirectLeafFlushes,
                            FlowtideDotNet.Core.Operators.BEpsilonStats.L1NodeFlushes,
                            FlowtideDotNet.Core.Operators.BEpsilonStats.InternalCascades,
                            FlowtideDotNet.Core.Operators.BEpsilonStats.Pass1Compactions,
                            FlowtideDotNet.Core.Operators.BEpsilonStats.BufferPagesWritten,
                            FlowtideDotNet.Core.Operators.BEpsilonStats.BufferPagesRead,
                            FlowtideDotNet.Core.Operators.BEpsilonStats.PeakBufferedBytes / (1024.0 * 1024.0),
                            FlowtideDotNet.Core.Operators.BEpsilonStats.UpperLockRoutes,
                            FlowtideDotNet.Core.Operators.BEpsilonStats.RootFlushL1Waits));
                    }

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
                        double lkpSec = Math.Max(1e-6, Stopwatch.GetElapsedTime(lkpStartTs).TotalSeconds);
                        var lkpEndSnap = metrics.Snapshot(control.LookupSinkRows);

                        if (options.UseWeightedSink)
                        {
                            if (control.LookupAccounting.NetWeight != 0)
                            {
                                throw new InvalidOperationException($"Expected Phase 2 paired-update net weight delta 0, got {control.LookupAccounting.NetWeight:N0} (pos={control.LookupAccounting.PositiveRows:N0}, neg={control.LookupAccounting.NegativeRows:N0}).");
                            }
                            if (control.LookupAccounting.NetNullDimWeight != 0)
                            {
                                throw new InvalidOperationException($"Expected Phase 2 net NULL-dimension delta 0, got {control.LookupAccounting.NetNullDimWeight:N0}.");
                            }
                        }

                        long lHits = lkpEndSnap.CacheHits - lkpStartSnap.CacheHits;
                        long lMiss = lkpEndSnap.CacheMisses - lkpStartSnap.CacheMisses;
                        double lHitPct = (lHits + lMiss) > 0 ? 100.0 * lHits / (lHits + lMiss) : 100.0;
                        string lkpWeightSuffix = options.UseWeightedSink
                            ? string.Format(
                                CultureInfo.InvariantCulture,
                                " | pos={0:N0}(mass={1:N0}) neg={2:N0}(mass={3:N0}) net={4:N0} nullDims={5:N0} waves={6:N0}",
                                control.LookupAccounting.PositiveRows,
                                control.LookupAccounting.PositiveWeightMass,
                                control.LookupAccounting.NegativeRows,
                                control.LookupAccounting.NegativeWeightMass,
                                control.LookupAccounting.NetWeight,
                                control.LookupAccounting.NetNullDimWeight,
                                lkpEndSnap.WaveSwitches - lkpStartSnap.WaveSwitches)
                            : string.Empty;

                        Console.WriteLine(string.Format(
                            CultureInfo.InvariantCulture,
                            "Phase 2 (Lookups): {0:N0} acct updates -> {1:N0} emitted rows in {2:F2}s ({3:N0} out/s) | lkp={4:F0}ms ins={5:F0}ms tmpR={6:F0}ms | hit={7:F1}% misses={8:N0}{9}",
                            options.LookupUpdates,
                            control.LookupSinkRows,
                            lkpSec,
                            control.LookupSinkRows / lkpSec,
                            lkpEndSnap.LookupMs - lkpStartSnap.LookupMs,
                            lkpEndSnap.InsertMs - lkpStartSnap.InsertMs,
                            lkpEndSnap.TmpReadMs - lkpStartSnap.TmpReadMs,
                            lHitPct,
                            lMiss,
                            lkpWeightSuffix));
                    }

                    // Tree census after measured lookup phase.
                    if (options.Diagnostics && treeDiagnostics != null)
                    {
                        var census = await treeDiagnostics.TakeCensusAsync();
                        Console.WriteLine(FlowtideDotNet.Benchmarks.SeparatorStudy.TreeCensusReport.Write(census));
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
                FlowtideDotNet.Core.Operators.BEpsilonStats.Enabled = prevBEpsilonStatsEnabled;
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

        private static async Task<int> VerifyHarnessSelfTestAsync()
        {
            // 1. Canonical row formatting across decreasing decimal widths and repeated versions
            var buf = new byte[64];
            int l1 = BenchSourceOperator.FormatCanonicalName(buf, "acc_"u8, 12345, 0, 16, (byte)'a');
            string s1 = Encoding.UTF8.GetString(buf, 0, l1);
            int l2 = BenchSourceOperator.FormatCanonicalName(buf, "acc_"u8, 7, 0, 16, (byte)'a');
            string s2 = Encoding.UTF8.GetString(buf, 0, l2);
            if (s1 != "acc_12345aaaaaaa" || s2 != "acc_7aaaaaaaaaaa")
            {
                throw new InvalidOperationException($"Canonical formatting failed: '{s1}', '{s2}'.");
            }
            int l3 = BenchSourceOperator.FormatCanonicalName(buf, "acc_"u8, 7, 1, 16, (byte)'a');
            string s3 = Encoding.UTF8.GetString(buf, 0, l3);
            int l4 = BenchSourceOperator.FormatCanonicalName(buf, "acc_"u8, 7, 2, 16, (byte)'a');
            string s4 = Encoding.UTF8.GetString(buf, 0, l4);
            if (s3 != "upd_7_v1aaaaaaaa" || s4 != "upd_7_v2aaaaaaaa")
            {
                throw new InvalidOperationException($"Versioned formatting failed: '{s3}', '{s4}'.");
            }

            // 2. Option validation (negative dim payload, single-input early-dim-load, and sink weighted accounting rejected)
            foreach (var bad in new[]
            {
                new[] { "--multi-join-scale", "--dim-payload-bytes", "-1" },
                new[] { "--multi-join-scale", "--shape", "sink", "--early-dim-load" },
                new[] { "--multi-join-scale", "--shape", "agg", "--early-dim-load" },
                new[] { "--multi-join-scale", "--shape", "win", "--early-dim-load" },
                new[] { "--multi-join-scale", "--shape", "sink", "--sink-accounting", "weighted" }
            })
            {
                bool threw = false;
                try { Options.Parse(bad); } catch (ArgumentException) { threw = true; }
                if (!threw)
                {
                    throw new InvalidOperationException($"Expected ArgumentException for: {string.Join(' ', bad)}");
                }
            }

            // 3. MetricsTracker observable latest-absolute AND push-counter delta aggregation across instruments and tag series
            string testStream = $"verify-{Guid.NewGuid():N}";
            long vA = 4;
            long vB = 7;
            long vC1 = 0;
            long vC2 = 0;
            long waveCount = 3;
            long nullStgCount = 6;
            using (var meter1 = new Meter($"flowtide.{testStream}.v1"))
            using (var meter2 = new Meter($"flowtide.{testStream}.v2"))
            using (var tracker = new MetricsTracker(testStream))
            {
                meter1.CreateObservableCounter("flowtide_staged_buffered_bytes", () => vA);
                meter2.CreateObservableCounter("flowtide_staged_buffered_bytes", () => vB);
                var snap1 = tracker.Snapshot(0);
                var snap2 = tracker.Snapshot(0);
                if (snap1.StagedBufferedBytes != 11 || snap2.StagedBufferedBytes != 11)
                {
                    throw new InvalidOperationException($"Expected 11 on initial & repeat collection, got {snap1.StagedBufferedBytes}, {snap2.StagedBufferedBytes}.");
                }
                vA = 5;
                vB = 9;
                var snap3 = tracker.Snapshot(0);
                if (snap3.StagedBufferedBytes != 14)
                {
                    throw new InvalidOperationException($"Expected 14 after update, got {snap3.StagedBufferedBytes}.");
                }
                // Push Counter<long> (such as real flowtide_staged_swaps) must accumulate deltas without double-counting on repeat snapshots
                var pushSwaps1 = meter1.CreateCounter<long>("flowtide_staged_swaps");
                var pushSwaps2 = meter2.CreateCounter<long>("flowtide_staged_swaps");
                pushSwaps1.Add(1);
                pushSwaps1.Add(1);
                pushSwaps2.Add(3);
                var pSnap1 = tracker.Snapshot(0);
                var pSnap2 = tracker.Snapshot(0);
                if (pSnap1.StagedSwaps != 5 || pSnap2.StagedSwaps != 5)
                {
                    throw new InvalidOperationException($"Expected push counter sum 5 across snapshots, got {pSnap1.StagedSwaps}, {pSnap2.StagedSwaps}.");
                }
                pushSwaps1.Add(2);
                var pSnap3 = tracker.Snapshot(0);
                if (pSnap3.StagedSwaps != 7)
                {
                    throw new InvalidOperationException($"Expected push counter sum 7 after +2, got {pSnap3.StagedSwaps}.");
                }
                // Distinct tag series on the same instrument + outer wave/nullable gauges
                vC1 = 3;
                vC2 = 8;
                meter1.CreateObservableCounter("flowtide_deferred_rows", () => new[]
                {
                    new Measurement<long>(vC1, new KeyValuePair<string, object?>("op", "a")),
                    new Measurement<long>(vC2, new KeyValuePair<string, object?>("op", "b"))
                });
                meter1.CreateObservableGauge("flowtide_outer_wave_switches", () => waveCount);
                meter1.CreateObservableGauge("flowtide_outer_nullable_staged_batches", () => nullStgCount);
                var snap4 = tracker.Snapshot(0);
                var snap5 = tracker.Snapshot(0);
                if (snap4.DeferredRows != 11 || snap5.DeferredRows != 11 ||
                    snap4.WaveSwitches != 3 || snap5.WaveSwitches != 3 ||
                    snap4.NullableStagedBatches != 6 || snap5.NullableStagedBatches != 6)
                {
                    throw new InvalidOperationException($"Expected deferred=11, waves=3, nullStg=6; got deferred={snap4.DeferredRows}/{snap5.DeferredRows}, waves={snap4.WaveSwitches}, nullStg={snap4.NullableStagedBatches}.");
                }
            }

            // 4. Exact signed-row + deletion-identity oracle across all three -left shapes with multi-digit IDs
            long totalVerifiedDeletions = 0;
            foreach (var shape in new[] { "chain-left", "star-left", "merge-left" })
            {
                var verifyOptions = Options.Parse(new[]
                {
                    "--multi-join-scale",
                    "--shape", shape,
                    "--rows", "200",
                    "--accounts", "12",
                    "--dim2", "6",
                    "--cache-pages", "200",
                    "--early-dim-load",
                    "--dim-order", "scattered",
                    "--dim-payload-bytes", "64",
                    "--lookup-updates", "30",
                    "--sink-accounting", "weighted",
                    "--memory-state",
                    "--seed", "42"
                });
                var (deletions, _) = await RunOracleVerificationAsync(verifyOptions);
                totalVerifiedDeletions += deletions;
            }

            // 5. Nullable-input staging admission + B-epsilon swap preflight with exact oracle parity across all three -left shapes
            long totalStagingNullBatches = 0;
            long totalStagingSwaps = 0;
            foreach (var shape in new[] { "chain-left", "star-left", "merge-left" })
            {
                var stagingOptions = Options.Parse(new[]
                {
                    "--multi-join-scale",
                    "--shape", shape,
                    "--rows", "1000",
                    "--accounts", "35000",
                    "--dim2", "200",
                    "--cache-pages", "64",
                    "--batch-size", "512",
                    "--min-swap-mb", "1",
                    "--early-dim-load",
                    "--dim-order", "scattered",
                    "--dim-payload-bytes", "2048",
                    "--lookup-updates", "200",
                    "--sink-accounting", "weighted",
                    "--memory-state",
                    "--seed", "42"
                });
                var (stagingDeletions, stagingSnap) = await RunOracleVerificationAsync(stagingOptions);
                totalVerifiedDeletions += stagingDeletions;
                if (stagingSnap == null || stagingSnap.NullableStagedBatches <= 0 || stagingSnap.StagedSwaps <= 0)
                {
                    throw new InvalidOperationException(
                        $"Expected nullable-input Tier-3 staging admission and swaps in staging preflight for {shape}, got nullStg={stagingSnap?.NullableStagedBatches ?? -1}, swaps={stagingSnap?.StagedSwaps ?? -1}.");
                }
                totalStagingNullBatches += stagingSnap.NullableStagedBatches;
                totalStagingSwaps += stagingSnap.StagedSwaps;
            }

            Console.WriteLine(
                $"HARNESS VERIFY OK (shapes=chain-left,star-left,merge-left+all-staging, verifiedDeletions={totalVerifiedDeletions}, stagingNullBatches={totalStagingNullBatches}, stagingSwaps={totalStagingSwaps})");
            return 0;
        }

        private static async Task<(long VerifiedDeletions, MetricsSnapshot? LoadEndSnapshot)> RunOracleVerificationAsync(Options verifyOptions)
        {
            var liveMultiset = new Dictionary<string, long>(StringComparer.Ordinal);
            var multisetLock = new object();
            long verifiedDeletions = 0;
            var container = new DataValueContainer();
            MetricsSnapshot? loadEndSnap = null;
            int rc = await RunWithOptionsAsync(
                verifyOptions,
                batch =>
                {
                    var data = batch.Data.EventBatchData;
                    var weights = batch.Data.Weights.Span;
                    lock (multisetLock)
                    {
                        for (int r = 0; r < batch.Data.Count; r++)
                        {
                            var cols = new string[data.Columns.Count];
                            for (int c = 0; c < data.Columns.Count; c++)
                            {
                                data.Columns[c].GetValueAt(r, container, default);
                                cols[c] = container.IsNull
                                    ? "<NULL>"
                                    : container.Type == ArrowTypeId.Int64
                                        ? container.AsLong.ToString(CultureInfo.InvariantCulture)
                                        : container.AsString.ToString();
                            }
                            string rowKey = string.Join("|", cols);
                            int w = weights[r];
                            liveMultiset.TryGetValue(rowKey, out long cur);
                            if (w < 0)
                            {
                                if (cur < -(long)w)
                                {
                                    throw new InvalidOperationException($"Deletion identity failed ({verifyOptions.Shape}): retracted nonexistent/underflow row '{rowKey}' (weight={w}, active={cur}).");
                                }
                                verifiedDeletions++;
                            }
                            long next = cur + w;
                            if (next == 0)
                            {
                                liveMultiset.Remove(rowKey);
                            }
                            else
                            {
                                liveMultiset[rowKey] = next;
                            }
                        }
                    }
                },
                snap => loadEndSnap = snap);
            if (rc != 0)
            {
                throw new InvalidOperationException($"Preflight benchmark ({verifyOptions.Shape}) returned {rc}.");
            }
            if (verifyOptions.LookupUpdates > 0 && verifiedDeletions == 0)
            {
                throw new InvalidOperationException($"Expected Phase 2 repeated updates ({verifyOptions.Shape}) to emit verified deletions.");
            }

            var expectedVersions = new int[verifyOptions.Accounts];
            for (int i = 0; i < verifyOptions.LookupUpdates; i++)
            {
                long accId = BenchSourceOperator.Mix64((i ^ verifyOptions.Seed) ^ 0x55AA55AA55AAL) % verifyOptions.Accounts;
                expectedVersions[accId]++;
            }
            var expectedMultiset = new Dictionary<string, long>(StringComparer.Ordinal);
            var payloadBuf = new byte[Math.Max(16, verifyOptions.PayloadBytes)];
            Array.Fill(payloadBuf, (byte)'x');
            var nameBuf = new byte[Math.Max(64, verifyOptions.DimPayloadBytes)];
            for (long txId = 0; txId < verifyOptions.Rows; txId++)
            {
                long txDate = 20260101L + (txId / 100_000L);
                long accId = BenchSourceOperator.Mix64(txId ^ verifyOptions.Seed) % verifyOptions.Accounts;
                long amount = (txId * 37L) % 100_000L;
                Utf8Formatter.TryFormat(txId, payloadBuf, out _, new System.Buffers.StandardFormat('X', 16));
                string payload = Encoding.UTF8.GetString(payloadBuf);
                int accLen = BenchSourceOperator.FormatCanonicalName(nameBuf, "acc_"u8, accId, expectedVersions[accId], verifyOptions.DimPayloadBytes, (byte)'a');
                string accName = Encoding.UTF8.GetString(nameBuf, 0, accLen);
                string key;
                if (verifyOptions.Shape == "merge-left")
                {
                    key = $"{txId}|{txDate}|{amount}|{payload}|{accName}";
                }
                else if (verifyOptions.Shape == "star-left")
                {
                    long prodId = BenchSourceOperator.Mix64((txId ^ verifyOptions.Seed) + unchecked((long)0x9E3779B97F4A7C15UL)) % verifyOptions.Dim2;
                    int prodLen = BenchSourceOperator.FormatCanonicalName(nameBuf, "prod_"u8, prodId, 0, verifyOptions.DimPayloadBytes, (byte)'d');
                    string prodName = Encoding.UTF8.GetString(nameBuf, 0, prodLen);
                    key = $"{txId}|{txDate}|{amount}|{payload}|{accName}|{prodName}";
                }
                else
                {
                    long custId = BenchSourceOperator.Mix64(accId ^ 0x12345678L) % verifyOptions.Dim2;
                    int custLen = BenchSourceOperator.FormatCanonicalName(nameBuf, "cust_"u8, custId, 0, verifyOptions.DimPayloadBytes, (byte)'d');
                    string custName = Encoding.UTF8.GetString(nameBuf, 0, custLen);
                    key = $"{txId}|{txDate}|{amount}|{payload}|{accName}|{custName}";
                }
                expectedMultiset[key] = expectedMultiset.TryGetValue(key, out long c) ? c + 1 : 1;
            }
            if (liveMultiset.Count != expectedMultiset.Count)
            {
                throw new InvalidOperationException($"Oracle row count mismatch ({verifyOptions.Shape}): actual={liveMultiset.Count}, expected={expectedMultiset.Count}.");
            }
            foreach (var kv in expectedMultiset)
            {
                if (!liveMultiset.TryGetValue(kv.Key, out long actualWeight) || actualWeight != kv.Value)
                {
                    throw new InvalidOperationException($"Oracle row mismatch ({verifyOptions.Shape}) for '{kv.Key}': expected={kv.Value}, actual={actualWeight}.");
                }
            }
            return (verifiedDeletions, loadEndSnap);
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
            if (options.Shape == "chain" || options.Shape == "chain-left")
            {
                string joinKw = options.Shape == "chain-left" ? "LEFT JOIN" : "INNER JOIN";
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
                builder.Sql($@"
                    INSERT INTO output
                    SELECT t.tx_id, t.tx_date, t.amount, t.payload, a.account_name, c.customer_name
                    FROM transactions t
                    {joinKw} accounts a ON t.account_id = a.account_id
                    {joinKw} customers c ON a.customer_id = c.customer_id");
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
            else if (options.Shape == "merge" || options.Shape == "merge-left")
            {
                string joinKw = options.Shape == "merge-left" ? "LEFT JOIN" : "INNER JOIN";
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
                builder.Sql($@"
                    INSERT INTO output
                    SELECT t.tx_id, t.tx_date, t.amount, t.payload, a.account_name
                    FROM transactions t
                    {joinKw} accounts a ON t.account_id = a.account_id");
            }
            else
            {
                string joinKw = options.Shape == "star-left" ? "LEFT JOIN" : "INNER JOIN";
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
                builder.Sql($@"
                    INSERT INTO output
                    SELECT t.tx_id, t.tx_date, t.amount, t.payload, a.account_name, p.product_name
                    FROM transactions t
                    {joinKw} accounts a ON t.account_id = a.account_id
                    {joinKw} products p ON t.product_id = p.product_id");
            }

            return PlanOptimizer.Optimize(builder.GetPlan(), new PlanOptimizerSettings() { MultiJoin = true });
        }
    }
}
