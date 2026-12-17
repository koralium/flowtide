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

using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Per-operator-type defaults for Tier-2 deferred buffering and Tier-3 staged trees.
    /// </summary>
    internal sealed class StagedTreeDefaults
    {
        public string? DisableSwitchName { get; }
        public bool Buffering;
        public long MinSwapBytes = 32L * 1024 * 1024;
        public long MaxBytes;
        public int DrainPages = 32;
        public long L1FlushBytes = 4L * 1024 * 1024;
        public long MaxGroupFlushBytes = 12L * 1024 * 1024;
        public int BufferPageBytes = 240 * 1024;
        public int RootFlushL1WaitMs = 500;
        public bool UpperLevelLocking = true;
        public bool EnableWaveScheduling;
        public int MaxPeerCoalesceMs = 150;
        public long MaxPeerCoalesceBytes = 8L * 1024 * 1024;
        public int WaveMinMs = 250;
        public int WaveMaxMs = 1500;
        public long WaveMaxBytes = 256L * 1024 * 1024;
        public int OuterJoinWaveMaxMs = 250;
        public long OuterJoinWaveMaxBytes = 64L * 1024 * 1024;
        public int NullableIdleFlushMs = 500;
        public bool StageEveryBatch;
        public bool DeferEveryBatch;
        public Action? L1LockContendedHookForTests;
        public Action? WaitDrainChannelHookForTests;
        public Action? ChannelWriteBlockedHookForTests;

        public StagedTreeDefaults(string? disableSwitchName = null)
        {
            DisableSwitchName = disableSwitchName;
            Buffering = disableSwitchName == null
                || !(AppContext.TryGetSwitch(disableSwitchName, out bool disabled) && disabled);
        }
    }

    /// <summary>
    /// Describes one input managed by a <see cref="StagedTreeCoordinator"/>.
    /// </summary>
    internal readonly struct StagedTreeInputSpec
    {
        public List<int> KeyOrder { get; }
        public int ColumnCount { get; }
        public string TreeNamePrefix { get; }
        public DeferredInsertBuffer? Defer { get; }
        public StagedTree? Staged { get; }
        public bool AlignChunksToKeyOrder { get; }
        public bool KeepZeroWeightTombstones { get; }
        public bool IsOuterJoinNullableSide { get; }

        public StagedTreeInputSpec(
            List<int> keyOrder,
            int columnCount,
            string treeNamePrefix,
            DeferredInsertBuffer? defer = null,
            StagedTree? staged = null,
            bool alignChunksToKeyOrder = false,
            bool keepZeroWeightTombstones = false,
            bool isOuterJoinNullableSide = false)
        {
            KeyOrder = keyOrder;
            ColumnCount = columnCount;
            TreeNamePrefix = treeNamePrefix;
            Defer = defer;
            Staged = staged;
            AlignChunksToKeyOrder = alignChunksToKeyOrder;
            KeepZeroWeightTombstones = keepZeroWeightTombstones;
            IsOuterJoinNullableSide = isOuterJoinNullableSide;
        }
    }

    /// <summary>
    /// Writes pre-sorted staged drain outputs to the coordinator's bounded channel with rent safety and cancellation.
    /// </summary>
    internal readonly struct StagedDrainWriter
    {
        private readonly ChannelWriter<StreamEventBatch> _writer;
        private readonly StagedTreeCoordinator _coordinator;

        public CancellationToken CancellationToken { get; }

        public bool LastGroupContinues { get; }

        internal StagedDrainWriter(ChannelWriter<StreamEventBatch> writer, StagedTreeCoordinator coordinator, CancellationToken ct, bool lastGroupContinues = false)
        {
            _writer = writer;
            _coordinator = coordinator;
            CancellationToken = ct;
            LastGroupContinues = lastGroupContinues;
        }

        public ValueTask WriteAsync(StreamEventBatch part)
        {
            part.Rent(1);
            try
            {
                CancellationToken.ThrowIfCancellationRequested();
                if (_writer.TryWrite(part))
                {
                    return ValueTask.CompletedTask;
                }
            }
            catch
            {
                part.Return();
                throw;
            }
            return WriteSlowAsync(part);
        }

        private async ValueTask WriteSlowAsync(StreamEventBatch part)
        {
            try
            {
                _coordinator.OnChannelWriteBlocked();
                await _writer.WriteAsync(part, CancellationToken);
            }
            catch
            {
                part.Return();
                throw;
            }
        }
    }

    internal delegate IAsyncEnumerable<StreamEventBatch> StagedProcessDirectDelegate(int targetId, StreamEventBatch msg, long time);

    internal delegate Task StagedProcessChunkDelegate(int targetId, EventBatchWeighted chunk, StagedDrainWriter writer);

    /// <summary>
    /// Coordinates Tier-2 deferred buffering and Tier-3 double-buffered ephemeral B+ tree staging across N inputs of a bulk operator.
    /// </summary>
    internal sealed partial class StagedTreeCoordinator : IAsyncDisposable
    {
        private const int DrainChannelCapacity = 4;

        private sealed class L1LockToken
        {
            public bool Held;
        }

        private readonly StagedTreeDefaults _defaults;
        private readonly TaskScheduler _scheduler;
        private readonly bool _stagedSupported;
        private readonly bool _separateTier2Iterations;
        private readonly uint[]? _pendingIterations;
        private readonly DeferredInsertBuffer[] _defers;
        private readonly StagedTree[] _staged;
        private readonly BEpsilonTreeStage?[] _bEpsilon;
        private readonly IBPlusTreeKeyRouter<ColumnRowReference>?[] _keyRouters;
        private readonly BEpsilonUpperLevelLock?[] _upperLocks;
        private readonly IBPlusTreeUpperLevelGuardHost?[] _upperHosts;
        private long _upperLockRouteCount;
        private readonly Func<EventBatchData, EventBatchData>?[] _projectRoutingBatches;
        private readonly bool[] _alignChunksToKeyOrder;
        private readonly bool[] _isOuterJoinNullableSide;
        private readonly bool _hasOuterJoinNullableInputs;
        private readonly long[] _countedDeferRows;
        private readonly long[] _peerCoalesceStartTicks;
        private readonly bool _waveSchedulingEnabled;
        private readonly int _rootFlushL1WaitMs;
        private readonly long _l1FlushBytesOverride;
        private readonly long _maxGroupFlushBytesOverride;
        private readonly StagedProcessDirectDelegate _processDirect;
        private readonly StagedProcessChunkDelegate _processChunk;
        private readonly Action? _abandonLookups;
        private readonly Action<int>? _onChannelOutputYielded;
        private readonly Func<bool>? _hasExtraStagedData;
        private readonly Func<CancellationToken, Task>? _flushExtraStagedDataAsync;
        private readonly Action? _onWatermarkClearExtra;
        private readonly Action? _onIdleFlushClearExtra;
        private readonly Func<Task>? _onAbortExtraAsync;
        private readonly Func<long>? _getExtraBufferedBytes;
        private readonly Func<int>? _getExtraBucketCount;
        private readonly Func<int, bool>? _shouldCoalesceTier2ForPeer;

        // Wave drain scheduler state (used only when _waveSchedulingEnabled && _drainingCount > 1)
        private readonly object _waveLock = new object();
        private readonly bool[] _waveWaiting;
        private readonly TaskCompletionSource<bool>?[] _waveWakeTcs;
        private int _activeWaveOwner = -1;
        private int _lastNonNullableWaveOwner = -1;
        private int _lastNullableWaveOwner = -1;
        private long _waveStartTicks;
        private long _waveBytesDrained;
        private long _lastBarrierMsBits;
        private long _waveSwitches;
        private int _peerCoalescedCount;

        private const int FlagSecondaryActive = 1;
        private const int FlagPeerCoalesced = 2;

        private IStateManagerClient? _stateManagerClient;
        private IMemoryAllocator? _allocator;
        private IMeter? _metrics;
        private SemaphoreSlim? _l1Lock;
        private readonly L1LockToken _l1LockToken = new L1LockToken();
        private readonly List<Task> _drainWaits = new List<Task>();
        private List<Task>? _pendingSpillTasks;
        private CancellationTokenSource? _abandonCts;
        private int _stagedActiveCount;
        private int _drainingCount;
        private bool _hasStagedData;
        private int _secondaryExtensionFlags;
        private volatile bool _aborted;
        private long _lastReceiveTime;
        private long _deferredRows;
        private bool _deferredRowsGauge;
        private bool _stagedObservablesRegistered;
        private ICounter<long>? _stagedSwaps;
        private ICounter<long>? _stagedDirectFallbacks;
        private IHistogram<float>? _stagedInsertMs;
        private IHistogram<float>? _stagedBackpressureMs;
        private IHistogram<float>? _stagedRootFlushMs;

        private long _stagedSwapsCount;
        private long _stagedDirectFallbacksCount;
        private long _l1LockContentions;
        private long _stagedChannelWaitReuses;
        private long _finishStagedDrainEntries;
        private long _channelWritesBlocked;
        private long _rootFlushL1WaitCount;
        private long _routingTimeoutPumpedOutputs;

        // Per-instance test overrides (null falls back to the operator defaults)
        private bool? _stagedTreeBufferingOverride;
        internal bool? StagedTreeBufferingOverride
        {
            get => _stagedTreeBufferingOverride;
            set
            {
                if (_drainingCount != 0)
                {
                    throw new InvalidOperationException("StagedTreeBufferingOverride cannot be changed while drains are active.");
                }
                _stagedTreeBufferingOverride = value;
                ReconfigureAllUpperLevelLocks();
            }
        }
        internal bool? StageEveryBatchOverride;
        internal bool? DeferEveryBatchOverride;
        internal long? StagedTreeMaxBytesOverride;
        internal long? StagedTreeMinSwapBytesOverride;
        internal int? StagedTreeDrainPagesOverride;
        internal int? MaxPeerCoalesceMsOverride;
        internal int? WaveMinMsOverride;
        internal int? WaveMaxMsOverride;
        internal long? WaveMaxBytesOverride;
        internal int? OuterJoinWaveMaxMsOverride;
        internal long? OuterJoinWaveMaxBytesOverride;
        private bool? _upperLevelLockingOverride;
        internal bool? UpperLevelLockingOverride
        {
            get => _upperLevelLockingOverride;
            set
            {
                if (_drainingCount != 0)
                {
                    throw new InvalidOperationException("UpperLevelLockingOverride cannot be changed while drains are active.");
                }
                _upperLevelLockingOverride = value;
                ReconfigureAllUpperLevelLocks();
            }
        }

        private void ReconfigureAllUpperLevelLocks()
        {
            for (int i = 0; i < _keyRouters.Length; i++)
            {
                if (_keyRouters[i] != null)
                {
                    ConfigureUpperLevelLock(i, _keyRouters[i]);
                }
            }
        }

        internal Action? L1LockContendedHookForTests;
        internal Action? WaitDrainChannelHookForTests;
        internal Action? ChannelWriteBlockedHookForTests;
        internal Action<int>? StagedDrainChunkHookForTests;
        internal Action<int>? OnSpillWorkItemForTests;
        internal Action<int>? OnSpillWorkItemAfterWriteForTests;
        internal Action? OnParallelSpillCancelForTests;
        internal Action? OnSpillRollbackStartForTests;
        internal BEpsilonTreeStage.SpillWorkerBudget? SpillWorkerBudgetForTests;
        internal Func<long>? TimestampProviderForTests;
        internal Action<CancellationTokenSource>? OnRootFlushWaitCtsCreatedForTests;
        internal Action? OnRootFlushL1WaitQueuedForTests;

        private long GetTimestamp() => TimestampProviderForTests != null ? TimestampProviderForTests() : Stopwatch.GetTimestamp();

        private double GetElapsedMs(long startTicks) => TimestampProviderForTests != null
            ? Stopwatch.GetElapsedTime(startTicks, TimestampProviderForTests()).TotalMilliseconds
            : Stopwatch.GetElapsedTime(startTicks).TotalMilliseconds;

        public bool IsStagedEnabled => _stagedSupported && (StagedTreeBufferingOverride ?? _defaults.Buffering);

        private bool EffectiveStageEveryBatch => StageEveryBatchOverride ?? _defaults.StageEveryBatch;

        private bool EffectiveDeferEveryBatch => DeferEveryBatchOverride ?? _defaults.DeferEveryBatch;

        private long EffectiveMaxBytes => StagedTreeMaxBytesOverride ?? _defaults.MaxBytes;

        private long EffectiveMinSwapBytes => StagedTreeMinSwapBytesOverride ?? _defaults.MinSwapBytes;

        private int EffectiveDrainPages => StagedTreeDrainPagesOverride ?? _defaults.DrainPages;

        private int EffectiveMaxPeerCoalesceMs => MaxPeerCoalesceMsOverride ?? _defaults.MaxPeerCoalesceMs;

        private int EffectiveWaveMinMs => WaveMinMsOverride ?? _defaults.WaveMinMs;

        private int EffectiveWaveMaxMs => WaveMaxMsOverride ?? _defaults.WaveMaxMs;

        private long EffectiveWaveMaxBytes => WaveMaxBytesOverride ?? _defaults.WaveMaxBytes;

        private int EffectiveOuterJoinWaveMaxMs => OuterJoinWaveMaxMsOverride ?? _defaults.OuterJoinWaveMaxMs;

        private long EffectiveOuterJoinWaveMaxBytes => OuterJoinWaveMaxBytesOverride ?? _defaults.OuterJoinWaveMaxBytes;

        private int EffectiveEmitChunkRows => EffectiveDrainPages <= 2 ? Math.Max(8, EffectiveDrainPages * 8) : 4096;

        public void SetKeyRouter(
            int targetId,
            IBPlusTreeKeyRouter<ColumnRowReference>? keyRouter,
            Func<EventBatchData, EventBatchData>? projectRoutingBatch = null)
        {
            _keyRouters[targetId] = keyRouter;
            _projectRoutingBatches[targetId] = projectRoutingBatch;
            _bEpsilon[targetId]?.SetKeyRouter(keyRouter, projectRoutingBatch);
            ConfigureUpperLevelLock(targetId, keyRouter);
        }

        private void ConfigureUpperLevelLock(int targetId, IBPlusTreeKeyRouter<ColumnRowReference>? keyRouter)
        {
            var previousHost = _upperHosts[targetId];
            var previousLock = _upperLocks[targetId];
            if (previousHost != null && ReferenceEquals(previousHost.UpperLevelGuard, previousLock))
            {
                previousHost.UpperLevelGuard = null;
            }
            _upperHosts[targetId] = null;
            _upperLocks[targetId] = null;

            if (IsStagedEnabled &&
                (UpperLevelLockingOverride ?? _defaults.UpperLevelLocking) &&
                keyRouter is IBPlusTreeUpperLevelGuardHost host &&
                host.SupportsConcurrentRouting)
            {
                // Allocate a fresh upper-level lock per registration/restart so state never carries over.
                var upperLock = new BEpsilonUpperLevelLock();
                host.UpperLevelGuard = upperLock;
                _upperHosts[targetId] = host;
                _upperLocks[targetId] = upperLock;
            }
            _bEpsilon[targetId]?.SetUpperLevelCascadeGuard(_upperLocks[targetId], _upperHosts[targetId]);
        }

        public int InputCount => _staged.Length;

        public DeferredInsertBuffer GetDefer(int input) => _defers[input];

        public StagedTree GetStaged(int input) => _staged[input];

        public bool IsBuffering(int input) => _defers[input].Buffering;

        public bool NextFlushHitByteCeiling(int input) => _staged[input].NextFlushHitByteCeiling;

        public bool TakeNextFlushHitByteCeiling(int input)
        {
            var staged = _staged[input];
            if (!staged.NextFlushHitByteCeiling)
            {
                return false;
            }
            staged.NextFlushHitByteCeiling = false;
            return true;
        }

        public bool IsStagedActive(int input) => _staged[input].Active;

        public bool ShouldEscalate(int input) => _staged[input].ShouldEscalate;

        public bool IsStagedDraining(int input) => _staged[input].IsDraining;

        public long StagedSwapsCount => Volatile.Read(ref _stagedSwapsCount);

        internal long StagedDirectFallbacksCountForTests => Volatile.Read(ref _stagedDirectFallbacksCount);

        internal long TotalBufferedBytesForTests => GetTotalBufferedBytes();

        internal long InFlightBytesForTests
        {
            get
            {
                long total = 0;
                for (int i = 0; i < _bEpsilon.Length; i++)
                {
                    var stage = Volatile.Read(ref _bEpsilon[i]);
                    if (stage != null)
                    {
                        total += stage.InFlightBytes;
                    }
                }
                return total;
            }
        }

        internal long TotalBucketCountForTests => GetTotalBucketCount();

        internal long ParallelSpillCountForTests(int input) => Volatile.Read(ref _bEpsilon[input])?.ParallelSpillCountForTests ?? 0;

        internal int LastSpillWorkCountForTests(int input) => Volatile.Read(ref _bEpsilon[input])?.LastSpillWorkCountForTests ?? 0;

        internal int LastSpillWorkerCountForTests(int input) => Volatile.Read(ref _bEpsilon[input])?.LastSpillWorkerCountForTests ?? 0;

        internal long SpillRollbackFreedPagesForTests(int input) => Volatile.Read(ref _bEpsilon[input])?.SpillRollbackFreedPagesForTests ?? 0;

        internal int RootFlushL1WaitMsForTests => _rootFlushL1WaitMs;

        internal long UpperLockRouteCountForTests => Volatile.Read(ref _upperLockRouteCount);

        internal BEpsilonUpperLevelLock? UpperLevelLockForTests(int input) => _upperLocks[input];

        public long L1LockContentionsForTests => Volatile.Read(ref _l1LockContentions);

        public long StagedChannelWaitReusesForTests => Volatile.Read(ref _stagedChannelWaitReuses);

        public long FinishStagedDrainEntriesForTests => Volatile.Read(ref _finishStagedDrainEntries);

        public long ChannelWritesBlockedForTests => Volatile.Read(ref _channelWritesBlocked);

        public long RootFlushL1WaitCountForTests => Volatile.Read(ref _rootFlushL1WaitCount);

        public long RoutingTimeoutPumpedOutputsForTests => Volatile.Read(ref _routingTimeoutPumpedOutputs);

        public long WaveSwitchesForTests => _outerWave != null ? _outerWave.WaveSwitches : Volatile.Read(ref _waveSwitches);

        public void SetSecondaryActive(bool active)
        {
            if (active)
            {
                Interlocked.Or(ref _secondaryExtensionFlags, FlagSecondaryActive);
            }
            else
            {
                Interlocked.And(ref _secondaryExtensionFlags, ~FlagSecondaryActive);
            }
        }

        public bool HasSecondaryExtensionsActive => Volatile.Read(ref _secondaryExtensionFlags) != 0;

        internal int ActiveWaveOwnerForTests => _outerWave != null ? _outerWave.VolatileOwner : Volatile.Read(ref _activeWaveOwner);

        internal bool IsWaveWaitingForTests(int targetId)
        {
            if (_outerWave != null)
            {
                return _outerWave.IsWaitingForTests(targetId);
            }
            if (!_waveSchedulingEnabled)
            {
                return false;
            }
            lock (_waveLock)
            {
                return _waveWaiting[targetId];
            }
        }

        public bool L1LockAvailableForTests => _l1Lock != null && _l1Lock.CurrentCount == 1;

        public void RecordBackpressureMs(float ms) => _stagedBackpressureMs?.Record(ms);

        public void RecordRootFlushMs(float ms) => _stagedRootFlushMs?.Record(ms);

        public void RecordBarrierDurationMs(double ms)
        {
            if (ms <= 0)
            {
                return;
            }
            double prev = BitConverter.Int64BitsToDouble(Volatile.Read(ref _lastBarrierMsBits));
            double next = prev <= 0 ? ms : (prev * 0.7 + ms * 0.3);
            Volatile.Write(ref _lastBarrierMsBits, BitConverter.DoubleToInt64Bits(next));
        }

        internal bool IsAbortedForTests => _aborted;

        internal bool IsAbandonRequestedForTests => _abandonCts?.IsCancellationRequested ?? false;

        internal Task? GetDrainTaskForTests(int targetId = 0) => _staged[targetId].DrainTask;

        internal Task? LastPendingSpillTaskForTests => _pendingSpillTasks is { Count: > 0 } ? _pendingSpillTasks[^1] : null;

        private bool HasExtraStagedData() => _hasExtraStagedData != null && _hasExtraStagedData();

        public bool HasDeferredRows
        {
            get
            {
                for (int i = 0; i < _defers.Length; i++)
                {
                    if (_defers[i].HasPending)
                    {
                        return true;
                    }
                    var staged = _staged[i];
                    if (staged.HasActiveData || staged.IsDraining || (_bEpsilon[i]?.HasData ?? false))
                    {
                        return true;
                    }
                }
                return HasExtraStagedData();
            }
        }

        public long DeferredRowsForTests => Volatile.Read(ref _deferredRows);

        public StagedTreeCoordinator(
            IReadOnlyList<StagedTreeInputSpec> inputs,
            StagedTreeDefaults defaults,
            TaskScheduler scheduler,
            StagedProcessDirectDelegate processDirect,
            StagedProcessChunkDelegate processChunk,
            Action? abandonLookups = null,
            Action<int>? onChannelOutputYielded = null,
            bool stagedSupported = true,
            bool separateTier2Iterations = false,
            Func<bool>? hasExtraStagedData = null,
            Func<CancellationToken, Task>? flushExtraStagedDataAsync = null,
            Action? onWatermarkClearExtra = null,
            Action? onIdleFlushClearExtra = null,
            Func<Task>? onAbortExtraAsync = null,
            Func<long>? getExtraBufferedBytes = null,
            Func<int>? getExtraBucketCount = null,
            Func<int, bool>? shouldCoalesceTier2ForPeer = null,
            bool enableWaveScheduling = false,
            int rootFlushL1WaitMs = -1,
            long l1FlushBytesOverride = 0,
            long maxGroupFlushBytesOverride = 0,
            OuterInputPlan? outerInputPlan = null,
            TimeProvider? timeProvider = null,
            Func<int, bool>? hasExtraStagedDataForInput = null,
            Func<int, CancellationToken, Task>? flushExtraStagedDataForInputAsync = null,
            Action<int>? onInputWatermarkClearExtra = null,
            Action<int>? throwIfExtraFaultedForInput = null)
        {
            _defaults = defaults;
            _scheduler = scheduler;
            _stagedSupported = stagedSupported;
            _separateTier2Iterations = separateTier2Iterations;
            _pendingIterations = separateTier2Iterations ? new uint[inputs.Count] : null;
            _waveSchedulingEnabled = enableWaveScheduling || defaults.EnableWaveScheduling;
            _rootFlushL1WaitMs = rootFlushL1WaitMs >= 0 ? rootFlushL1WaitMs : defaults.RootFlushL1WaitMs;
            _l1FlushBytesOverride = l1FlushBytesOverride;
            _maxGroupFlushBytesOverride = maxGroupFlushBytesOverride;
            _processDirect = processDirect;
            _processChunk = processChunk;
            _abandonLookups = abandonLookups;
            _onChannelOutputYielded = onChannelOutputYielded;
            _hasExtraStagedData = hasExtraStagedData;
            _flushExtraStagedDataAsync = flushExtraStagedDataAsync;
            _onWatermarkClearExtra = onWatermarkClearExtra;
            _onIdleFlushClearExtra = onIdleFlushClearExtra;
            _onAbortExtraAsync = onAbortExtraAsync;
            _getExtraBufferedBytes = getExtraBufferedBytes;
            _getExtraBucketCount = getExtraBucketCount;
            _shouldCoalesceTier2ForPeer = shouldCoalesceTier2ForPeer;

            _defers = new DeferredInsertBuffer[inputs.Count];
            _staged = new StagedTree[inputs.Count];
            _bEpsilon = new BEpsilonTreeStage?[inputs.Count];
            _keyRouters = new IBPlusTreeKeyRouter<ColumnRowReference>?[inputs.Count];
            _upperLocks = new BEpsilonUpperLevelLock?[inputs.Count];
            _upperHosts = new IBPlusTreeUpperLevelGuardHost?[inputs.Count];
            _projectRoutingBatches = new Func<EventBatchData, EventBatchData>?[inputs.Count];
            _alignChunksToKeyOrder = new bool[inputs.Count];
            _isOuterJoinNullableSide = new bool[inputs.Count];
            _countedDeferRows = new long[inputs.Count];
            _peerCoalesceStartTicks = shouldCoalesceTier2ForPeer != null ? new long[inputs.Count] : Array.Empty<long>();
            _waveWaiting = _waveSchedulingEnabled ? new bool[inputs.Count] : Array.Empty<bool>();
            _waveWakeTcs = _waveSchedulingEnabled ? new TaskCompletionSource<bool>?[inputs.Count] : Array.Empty<TaskCompletionSource<bool>?>();
            bool anyNullable = false;
            for (int i = 0; i < inputs.Count; i++)
            {
                var spec = inputs[i];
                _defers[i] = spec.Defer ?? new DeferredInsertBuffer();
                _staged[i] = spec.Staged ?? new StagedTree(spec.KeyOrder, spec.ColumnCount, spec.TreeNamePrefix, spec.KeepZeroWeightTombstones);
                _alignChunksToKeyOrder[i] = spec.AlignChunksToKeyOrder;
                _isOuterJoinNullableSide[i] = spec.IsOuterJoinNullableSide;
                anyNullable |= spec.IsOuterJoinNullableSide;
            }
            _hasOuterJoinNullableInputs = anyNullable;
            InitializeOuterFields(
                outerInputPlan,
                timeProvider,
                hasExtraStagedDataForInput,
                flushExtraStagedDataForInputAsync,
                onInputWatermarkClearExtra,
                throwIfExtraFaultedForInput);
        }

        internal StagedTreeDefaults Defaults => _defaults;

        public async Task InitializeOrRestore(IStateManagerClient stateManagerClient, IMemoryAllocator allocator, IMeter metrics, CancellationToken vertexCancellation = default)
        {
            _stateManagerClient = stateManagerClient;
            _allocator = allocator;
            _metrics = metrics;
            if (IsStagedEnabled)
            {
                _stagedSwaps ??= metrics.CreateCounter<long>("staged_swaps");
                _stagedDirectFallbacks ??= metrics.CreateCounter<long>("staged_direct_fallbacks");
                _stagedInsertMs ??= metrics.CreateHistogram<float>("staged_insert_ms");
                _stagedBackpressureMs ??= metrics.CreateHistogram<float>("staged_backpressure_ms");
                _stagedRootFlushMs ??= metrics.CreateHistogram<float>("staged_root_flush_ms");
                if (!_stagedObservablesRegistered)
                {
                    _stagedObservablesRegistered = true;
                    metrics.CreateObservableGauge<long>("staged_buffered_bytes", GetTotalBufferedBytes);
                    metrics.CreateObservableGauge<long>("staged_buckets", GetTotalBucketCount);
                }
            }
            if (!_deferredRowsGauge)
            {
                _deferredRowsGauge = true;
                metrics.CreateObservableGauge<long>("deferred_rows", () => Volatile.Read(ref _deferredRows));
            }

            // Release previous-generation drainers and lookups before recreating per-generation resources
            await AbandonStagedDrainsAsync();
            Array.Clear(_countedDeferRows);
            Array.Clear(_peerCoalesceStartTicks);
            _peerCoalescedCount = 0;
            ResetWaveState();
            ResetOuterState();
            if (_pendingIterations != null)
            {
                Array.Clear(_pendingIterations);
            }
            Volatile.Write(ref _deferredRows, 0);
            _aborted = false;
            _abandonCts?.Dispose();
            _abandonCts = vertexCancellation.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(vertexCancellation)
                : new CancellationTokenSource();
            _l1Lock?.Dispose();
            _l1Lock = new SemaphoreSlim(1, 1);
            _abandonLookups?.Invoke();

            for (int i = 0; i < _defers.Length; i++)
            {
                _defers[i].ReturnPending();
                _defers[i].ExitBuffering();
                if (_stagedSupported)
                {
                    await _staged[i].InitializeAsync(stateManagerClient, allocator);
                }
            }
        }

        public void EnsureFlushedForCheckpoint(string? message = null)
        {
            if (_aborted)
            {
                throw new InvalidOperationException("Staged drain was aborted before completion; operator must be restored before checkpointing.");
            }
            if (HasDeferredRows)
            {
                throw new InvalidOperationException(message ?? "Deferred operator data pending at checkpoint, OnCheckpointFlush should have flushed it.");
            }
        }

        private long GetTotalBufferedBytes()
        {
            long total = 0;
            for (int i = 0; i < _bEpsilon.Length; i++)
            {
                var beps = Volatile.Read(ref _bEpsilon[i]);
                if (beps != null)
                {
                    total += beps.TotalTrackedBytes;
                }
            }
            if (_getExtraBufferedBytes != null)
            {
                total += _getExtraBufferedBytes();
            }
            return total;
        }

        private long GetTotalBucketCount()
        {
            long total = 0;
            for (int i = 0; i < _bEpsilon.Length; i++)
            {
                var beps = Volatile.Read(ref _bEpsilon[i]);
                if (beps != null)
                {
                    total += beps.BucketCount;
                }
            }
            if (_getExtraBucketCount != null)
            {
                total += _getExtraBucketCount();
            }
            return total;
        }

        public bool ShouldBypassRound(IReadOnlyList<RoundMessage<StreamEventBatch>> messages)
        {
            if (_drainingCount != 0 || _hasStagedData || (EffectiveStageEveryBatch && IsStagedEnabled))
            {
                return true;
            }
            for (int i = 0; i < messages.Count; i++)
            {
                int id = messages[i].TargetId;
                if (_defers[id].Buffering || (_stagedActiveCount > 0 && _staged[id].Active))
                {
                    return true;
                }
            }
            return false;
        }

        private bool HasExpiredCoalescedPeer(int excludeTargetId)
        {
            int maxMs = EffectiveMaxPeerCoalesceMs;
            for (int i = 0; i < _peerCoalesceStartTicks.Length; i++)
            {
                if (i == excludeTargetId)
                {
                    continue;
                }
                long start = _peerCoalesceStartTicks[i];
                if (start != 0 && (maxMs <= 0 || GetElapsedMs(start) >= maxMs))
                {
                    return true;
                }
            }
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryRoute(int targetId, StreamEventBatch msg, long time, [NotNullWhen(true)] out IAsyncEnumerable<StreamEventBatch>? routed)
        {
            _lastReceiveTime = time;
            bool iterationsChecked = false;
            if (_hasStagedData || _drainingCount > 0)
            {
                iterationsChecked = true;
                if (HasNonZeroIterations(msg.Data.Iterations))
                {
                    routed = FlushAllAndProcess(targetId, msg, time);
                    return true;
                }
            }
            if (_stagedActiveCount > 0 && _staged[targetId].Active)
            {
                routed = StageBatch(targetId, msg, time, iterationsChecked);
                return true;
            }
            if (EffectiveStageEveryBatch && IsStagedEnabled)
            {
                routed = StageBatch(targetId, msg, time, iterationsChecked);
                return true;
            }
            if (_defers[targetId].Buffering || EffectiveDeferEveryBatch)
            {
                routed = BufferBatch(targetId, msg);
                return true;
            }
            if (_drainingCount > 0)
            {
                routed = ProcessWithL1Lock(targetId, msg, time);
                return true;
            }
            routed = null;
            return false;
        }

        public bool TryRouteWithSecondaries(int targetId, StreamEventBatch msg, long time, [NotNullWhen(true)] out IAsyncEnumerable<StreamEventBatch>? routed)
        {
            _lastReceiveTime = time;
            int excludeId = msg.Data.Weights.Count > 0 ? targetId : -1;
            if (_peerCoalescedCount > 0 && HasExpiredCoalescedPeer(excludeId))
            {
                routed = FlushExpiredPeersAndRoute(targetId, msg, time, excludeId);
                return true;
            }
            return TryRouteCoreWithSecondaryExtensions(targetId, msg, time, out routed);
        }

        private bool TryRouteCoreWithSecondaryExtensions(int targetId, StreamEventBatch msg, long time, [NotNullWhen(true)] out IAsyncEnumerable<StreamEventBatch>? routed)
        {
            bool iterationsChecked = false;
            if (_hasStagedData || _drainingCount > 0 || HasExtraStagedData())
            {
                iterationsChecked = true;
                if (HasNonZeroIterations(msg.Data.Iterations))
                {
                    routed = FlushAllAndProcess(targetId, msg, time);
                    return true;
                }
            }
            if (_stagedActiveCount > 0 && _staged[targetId].Active)
            {
                routed = StageBatch(targetId, msg, time, iterationsChecked);
                return true;
            }
            if (EffectiveStageEveryBatch && IsStagedEnabled)
            {
                routed = StageBatch(targetId, msg, time, iterationsChecked);
                return true;
            }
            if (_defers[targetId].Buffering || EffectiveDeferEveryBatch)
            {
                routed = BufferBatch(targetId, msg, peerCoalescing: false, forceFlush: false);
                return true;
            }
            bool peerCoalesce = _shouldCoalesceTier2ForPeer != null && IsStagedEnabled && EffectiveMaxPeerCoalesceMs > 0 && _shouldCoalesceTier2ForPeer(targetId);
            if (peerCoalesce || _defers[targetId].HasPending)
            {
                routed = BufferBatch(targetId, msg, peerCoalescing: peerCoalesce, forceFlush: !peerCoalesce);
                return true;
            }
            if (_drainingCount > 0)
            {
                routed = ProcessWithL1Lock(targetId, msg, time);
                return true;
            }
            routed = null;
            return false;
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushExpiredPeersAndRoute(int targetId, StreamEventBatch msg, long time, int excludeTargetId)
        {
            bool completed = false;
            try
            {
                if ((_hasStagedData || _drainingCount > 0 || HasExtraStagedData()) && HasNonZeroIterations(msg.Data.Iterations))
                {
                    await foreach (var part in FlushAllAndProcess(targetId, msg, time))
                    {
                        yield return part;
                    }
                    completed = true;
                    yield break;
                }

                int maxMs = EffectiveMaxPeerCoalesceMs;
                for (int i = 0; i < _peerCoalesceStartTicks.Length; i++)
                {
                    if (i == excludeTargetId)
                    {
                        continue;
                    }
                    long start = _peerCoalesceStartTicks[i];
                    if (start != 0 && (maxMs <= 0 || GetElapsedMs(start) >= maxMs))
                    {
                        await foreach (var part in FlushPendingSide(i))
                        {
                            yield return part;
                        }
                    }
                }

                var next = TryRouteCoreWithSecondaryExtensions(targetId, msg, time, out var routed)
                    ? routed
                    : _processDirect(targetId, msg, time);
                await foreach (var part in next)
                {
                    yield return part;
                }
                completed = true;
            }
            finally
            {
                if (!completed)
                {
                    _aborted = true;
                }
            }
        }

        public void RecordPrimaryBatch(int targetId, int rowCount, int leafHits, long primaryCacheMissesDelta, bool wasBuffering, bool hitByteCeiling)
        {
            RecordPrimaryBatch(targetId, rowCount, leafHits, rowCount, leafHits, primaryCacheMissesDelta, wasBuffering, hitByteCeiling);
        }

        public void RecordPrimaryBatch(int targetId, int deferRows, int deferLeafHits, int primaryRows, int primaryLeafHits, long primaryCacheMissesDelta, bool wasBuffering, bool hitByteCeiling)
        {
            _defers[targetId].OnBatchApplied(deferRows, deferLeafHits);
            if (_stagedSupported && (wasBuffering || hitByteCeiling))
            {
                _staged[targetId].RecordPrimaryFlush(primaryRows, primaryLeafHits, primaryCacheMissesDelta, wasBuffering, hitByteCeiling);
            }
        }

        private bool HasAnyPendingTier2()
        {
            for (int i = 0; i < _defers.Length; i++)
            {
                if (_defers[i].HasPending)
                {
                    return true;
                }
            }
            return false;
        }

        public IAsyncEnumerable<StreamEventBatch> OnWatermark()
        {
            if (_aborted)
            {
                throw new InvalidOperationException("Staged drain was aborted before completion; operator must be restored before emitting a watermark.");
            }
            if (!_hasStagedData && _drainingCount == 0 && !HasAnyPendingTier2() && !HasExtraStagedData())
            {
                for (int i = 0; i < _defers.Length; i++)
                {
                    _defers[i].ExitBuffering();
                    _staged[i].ClearEscalation();
                }
                ClearIdlePrimaryBufferTempAllocations();
                _stagedActiveCount = 0;
                _onWatermarkClearExtra?.Invoke();
                return EmptyAsyncEnumerable<StreamEventBatch>.Instance;
            }
            return OnWatermarkSlow();
        }

        private async IAsyncEnumerable<StreamEventBatch> OnWatermarkSlow()
        {
            bool completed = false;
            try
            {
                await foreach (var batch in FlushAllSlow())
                {
                    yield return batch;
                }
                for (int i = 0; i < _defers.Length; i++)
                {
                    _defers[i].ExitBuffering();
                    _staged[i].ClearEscalation();
                }
                _stagedActiveCount = 0;
                _onWatermarkClearExtra?.Invoke();
                completed = true;
            }
            finally
            {
                if (!completed)
                {
                    _aborted = true;
                }
            }
        }

        private void ClearIdlePrimaryBufferTempAllocations()
        {
            if (_aborted || (_pendingSpillTasks != null && _pendingSpillTasks.Count > 0))
            {
                return;
            }
            for (int i = 0; i < _bEpsilon.Length; i++)
            {
                var beps = _bEpsilon[i];
                if (beps != null && !beps.HasData)
                {
                    beps.ClearIdleBufferTempAllocations();
                }
            }
        }

        public IAsyncEnumerable<StreamEventBatch> FlushAll()
        {
            if (!_hasStagedData && _drainingCount == 0 && !HasAnyPendingTier2() && !HasExtraStagedData())
            {
                ClearIdlePrimaryBufferTempAllocations();
                _onIdleFlushClearExtra?.Invoke();
                return EmptyAsyncEnumerable<StreamEventBatch>.Instance;
            }
            return FlushAllSlow();
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushAllSlow()
        {
            bool completed = false;
            try
            {
                if (_hasStagedData || _drainingCount > 0)
                {
                    for (int i = 0; i < _staged.Length; i++)
                    {
                        await foreach (var batch in FlushStaged(i))
                        {
                            yield return batch;
                        }
                    }
                    _hasStagedData = false;
                }
                else
                {
                    ClearIdlePrimaryBufferTempAllocations();
                }
                for (int i = 0; i < _defers.Length; i++)
                {
                    if (_defers[i].HasPending)
                    {
                        await foreach (var batch in FlushPendingSide(i))
                        {
                            yield return batch;
                        }
                    }
                }
                if (_flushExtraStagedDataAsync != null)
                {
                    await _flushExtraStagedDataAsync(_abandonCts?.Token ?? CancellationToken.None);
                }
                completed = true;
            }
            finally
            {
                if (!completed)
                {
                    _aborted = true;
                }
            }
        }

        internal void OnChannelWriteBlocked()
        {
            Interlocked.Increment(ref _channelWritesBlocked);
            (ChannelWriteBlockedHookForTests ?? _defaults.ChannelWriteBlockedHookForTests)?.Invoke();
        }

        private void ClearStagedEscalation()
        {
            for (int i = 0; i < _staged.Length; i++)
            {
                _staged[i].ClearEscalation();
            }
            _stagedActiveCount = 0;
            _onWatermarkClearExtra?.Invoke();
        }

        private void ActivateStaged(int targetId)
        {
            var staged = _staged[targetId];
            if (!staged.Active)
            {
                staged.Active = true;
                _stagedActiveCount++;
            }
        }

        private static bool HasNonZeroIterations(PrimitiveList<uint> iterations)
        {
            return iterations.Span.IndexOfAnyExcept(0u) >= 0;
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushAllAndProcess(int targetId, StreamEventBatch msg, long time)
        {
            bool completed = false;
            try
            {
                await foreach (var part in FlushAll())
                {
                    yield return part;
                }
                // Pause Tier-3 escalation for feedback loop iterations
                ClearStagedEscalation();
                await foreach (var part in _processDirect(targetId, msg, time))
                {
                    yield return part;
                }
                completed = true;
            }
            finally
            {
                if (!completed)
                {
                    _aborted = true;
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> BufferBatch(int targetId, StreamEventBatch msg, bool peerCoalescing = false, bool forceFlush = false)
        {
            int count = msg.Data.Weights.Count;
            if (count == 0)
            {
                yield break;
            }
            bool completed = false;
            try
            {
                if (_drainingCount > 0)
                {
                    await ThrowIfAnyDrainerFaulted();
                    while (TryTakeAvailableOutput(out var preReady))
                    {
                        _onChannelOutputYielded?.Invoke(preReady!.Data.Weights.Count);
                        try
                        {
                            yield return preReady!;
                        }
                        finally
                        {
                            preReady!.Return();
                        }
                    }
                }
                var buffer = _defers[targetId];
                if (_separateTier2Iterations)
                {
                    uint incomingIteration = msg.Data.Iterations[0];
                    if (buffer.HasPending && incomingIteration != _pendingIterations![targetId])
                    {
                        await foreach (var batch in FlushPendingSide(targetId))
                        {
                            yield return batch;
                        }
                        if (_stagedActiveCount > 0 && _staged[targetId].Active)
                        {
                            await foreach (var batch in StageBatch(targetId, msg, _lastReceiveTime, iterationsChecked: false))
                            {
                                yield return batch;
                            }
                            completed = true;
                            yield break;
                        }
                    }
                    _pendingIterations![targetId] = incomingIteration;
                }
                if (peerCoalescing && _peerCoalesceStartTicks[targetId] == 0)
                {
                    long ts = GetTimestamp();
                    _peerCoalesceStartTicks[targetId] = ts == 0 ? 1 : ts;
                    if (++_peerCoalescedCount == 1)
                    {
                        Interlocked.Or(ref _secondaryExtensionFlags, FlagPeerCoalesced);
                    }
                }
                bool shouldFlush = buffer.Add(msg.Data) || forceFlush;
                if (!shouldFlush && peerCoalescing &&
                    (buffer.PendingBytes >= _defaults.MaxPeerCoalesceBytes ||
                     GetElapsedMs(_peerCoalesceStartTicks[targetId]) >= EffectiveMaxPeerCoalesceMs))
                {
                    shouldFlush = true;
                }
                if (IsStagedEnabled)
                {
                    _countedDeferRows[targetId] += count;
                    Interlocked.Add(ref _deferredRows, count);
                }
                if (shouldFlush)
                {
                    await foreach (var batch in FlushPendingSide(targetId))
                    {
                        yield return batch;
                    }
                }
                completed = true;
            }
            finally
            {
                if (!completed)
                {
                    _aborted = true;
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushPendingSide(int targetId)
        {
            if (_peerCoalesceStartTicks.Length > 0 && _peerCoalesceStartTicks[targetId] != 0)
            {
                _peerCoalesceStartTicks[targetId] = 0;
                if (--_peerCoalescedCount == 0)
                {
                    Interlocked.And(ref _secondaryExtensionFlags, ~FlagPeerCoalesced);
                }
            }
            var buffer = _defers[targetId];
            if (!buffer.HasPending)
            {
                yield break;
            }

            bool stagedEnabled = IsStagedEnabled;
            var staged = _staged[targetId];
            if (stagedEnabled)
            {
                staged.NextFlushHitByteCeiling = buffer.PendingBytes >= DeferredInsertBuffer.MaxPendingBytes;
            }

            // One sort, probe and insert amortized over all pending rows
            var combined = buffer.TakePending(_allocator!);
            long counted = _countedDeferRows[targetId];
            if (counted != 0)
            {
                _countedDeferRows[targetId] = 0;
                Interlocked.Add(ref _deferredRows, -counted);
            }
            bool completed = false;
            try
            {
                var combinedMsg = new StreamEventBatch(combined);
                var enumerable = _drainingCount > 0
                    ? ProcessWithL1Lock(targetId, combinedMsg, _lastReceiveTime)
                    : _processDirect(targetId, combinedMsg, _lastReceiveTime);
                await foreach (var batch in enumerable)
                {
                    yield return batch;
                }
                completed = true;
            }
            finally
            {
                if (!completed)
                {
                    _aborted = true;
                }
                if (stagedEnabled)
                {
                    staged.NextFlushHitByteCeiling = false;
                }
                combined.Return();
            }
            if (stagedEnabled && !EffectiveDeferEveryBatch && staged.ShouldEscalate)
            {
                ActivateStaged(targetId);
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> StageBatch(int targetId, StreamEventBatch msg, long time, bool iterationsChecked)
        {
            int count = msg.Data.Weights.Count;
            if (count == 0)
            {
                yield break;
            }
            bool completed = false;
            try
            {
                if (!iterationsChecked && HasNonZeroIterations(msg.Data.Iterations))
                {
                    if (!_hasStagedData && _drainingCount == 0 && !HasAnyPendingTier2() && !HasExtraStagedData())
                    {
                        // Nothing is staged, draining, or pending in Tier-2; preserve iteration directly and pause escalation
                        ClearStagedEscalation();
                        await foreach (var part in _processDirect(targetId, msg, time))
                        {
                            yield return part;
                        }
                        completed = true;
                        yield break;
                    }
                    await foreach (var part in FlushAllAndProcess(targetId, msg, time))
                    {
                        yield return part;
                    }
                    completed = true;
                    yield break;
                }

                // Pump ready outputs before adding
                if (_drainingCount > 0)
                {
                    await ThrowIfAnyDrainerFaulted();
                    while (TryTakeAvailableOutput(out var preReady))
                    {
                        _onChannelOutputYielded?.Invoke(preReady!.Data.Weights.Count);
                        try
                        {
                            yield return preReady!;
                        }
                        finally
                        {
                            preReady!.Return();
                        }
                    }
                }

                var staged = _staged[targetId];
                var beps = GetOrCreateBEpsilon(targetId);
                _stagedInsertMs ??= _metrics!.CreateHistogram<float>("staged_insert_ms");
                long started = Stopwatch.GetTimestamp();
                long batchBytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(msg.Data.EventBatchData, count) + (long)count * sizeof(int);
                long batchCanceled = beps.AddBatch(msg.Data, batchBytes);
                _hasStagedData = true;
                _stagedInsertMs.Record((float)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                Interlocked.Add(ref _deferredRows, count - batchCanceled);

                // Drain any outputs already produced by background drainers
                if (_drainingCount > 0)
                {
                    await ThrowIfAnyDrainerFaulted();
                    while (TryTakeAvailableOutput(out var ready))
                    {
                        _onChannelOutputYielded?.Invoke(ready!.Data.Weights.Count);
                        try
                        {
                            yield return ready!;
                        }
                        finally
                        {
                            ready!.Return();
                        }
                    }
                }

                completed = true;

                if (staged.IsDraining && staged.DrainTask!.IsCompleted)
                {
                    await foreach (var part in FinishStagedDrain(targetId))
                    {
                        yield return part;
                    }
                }

                if (beps.ShouldFlushRoot)
                {
                    var ct = _abandonCts!.Token;

                    // Deadlock-free backpressure: pump all active DrainChannels while waiting for buffer space.
                    completed = false;
                    long bpStart = 0;
                    while (beps.IsBufferBackpressured && staged.IsDraining)
                    {
                        if (bpStart == 0 && _stagedBackpressureMs != null)
                        {
                            bpStart = Stopwatch.GetTimestamp();
                        }
                        ct.ThrowIfCancellationRequested();
                        Interlocked.Increment(ref _finishStagedDrainEntries);
                        await ThrowIfAnyDrainerFaulted();
                        bool yieldedAny = false;
                        while (TryTakeAvailableOutput(out var preReady))
                        {
                            yieldedAny = true;
                            _onChannelOutputYielded?.Invoke(preReady!.Data.Weights.Count);
                            try
                            {
                                yield return preReady!;
                            }
                            finally
                            {
                                preReady!.Return();
                            }
                        }
                        if (!beps.IsBufferBackpressured)
                        {
                            break;
                        }
                        if (!yieldedAny)
                        {
                            await WaitAnyDrainChannelOrTask(beps.WaitForBufferSpaceAsync(ct));
                        }
                    }
                    if (bpStart != 0)
                    {
                        _stagedBackpressureMs!.Record((float)Stopwatch.GetElapsedTime(bpStart).TotalMilliseconds);
                    }
                    completed = true;

                    await foreach (var part in FlushBEpsilonRootAsync(targetId, beps, isFinalWatermarkFlush: false, ct))
                    {
                        yield return part;
                    }

                    if (_drainingCount > 0)
                    {
                        completed = false;
                        await ThrowIfAnyDrainerFaulted();
                        while (TryTakeAvailableOutput(out var ready))
                        {
                            _onChannelOutputYielded?.Invoke(ready!.Data.Weights.Count);
                            try
                            {
                                yield return ready!;
                            }
                            finally
                            {
                                ready!.Return();
                            }
                        }
                        completed = true;
                    }
                }
            }
            finally
            {
                if (!completed)
                {
                    _aborted = true;
                }
            }
        }

        private BEpsilonTreeStage GetOrCreateBEpsilon(int targetId)
        {
            var existing = _bEpsilon[targetId];
            if (existing != null)
            {
                return existing;
            }
            var staged = _staged[targetId];
            var created = new BEpsilonTreeStage(
                _stateManagerClient ?? throw new InvalidOperationException("StagedTreeCoordinator used before InitializeOrRestore."),
                _allocator ?? throw new InvalidOperationException("StagedTreeCoordinator used before InitializeOrRestore."),
                staged.KeyOrder.ToList(),
                staged.ColumnCount,
                staged.NamePrefix,
                staged.KeepZeroWeightTombstones,
                _alignChunksToKeyOrder[targetId],
                rootFlushBytes: EffectiveMinSwapBytes,
                l1FlushBytes: _l1FlushBytesOverride > 0 ? _l1FlushBytesOverride : _defaults.L1FlushBytes,
                globalMaxBufferedBytes: EffectiveMaxBytes,
                bufferPageTargetBytes: _defaults.BufferPageBytes,
                scheduler: _scheduler,
                emitChunkRows: EffectiveEmitChunkRows,
                maxGroupFlushBytes: _maxGroupFlushBytesOverride > 0 ? _maxGroupFlushBytesOverride : _defaults.MaxGroupFlushBytes);
            if (_keyRouters[targetId] != null)
            {
                created.SetKeyRouter(_keyRouters[targetId], _projectRoutingBatches[targetId]);
            }
            created.SetUpperLevelCascadeGuard(_upperLocks[targetId], _upperHosts[targetId]);
            created.OnSpillWorkItemForTests = OnSpillWorkItemForTests;
            created.OnSpillWorkItemAfterWriteForTests = OnSpillWorkItemAfterWriteForTests;
            created.OnParallelSpillCancelForTests = OnParallelSpillCancelForTests;
            created.OnSpillRollbackStartForTests = OnSpillRollbackStartForTests;
            if (SpillWorkerBudgetForTests != null)
            {
                created.SpillWorkerBudgetForTests = SpillWorkerBudgetForTests;
            }
            Volatile.Write(ref _bEpsilon[targetId], created);
            staged.BEpsilon = created;
            return created;
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushBEpsilonRootAsync(
            int targetId,
            BEpsilonTreeStage beps,
            bool isFinalWatermarkFlush,
            [EnumeratorCancellation] CancellationToken ct)
        {
            var staged = _staged[targetId];
            long rootFlushStart = _stagedRootFlushMs != null ? Stopwatch.GetTimestamp() : 0;
            BEpsilonTreeStage.RootFlushPlan plan = default;
            bool planHandedOff = false;
            bool flushCommitted = false;
            try
            {
                plan = beps.DetachLiveBatchesToPlan();
                if (plan.RootSlices != null && plan.RootSlices.Count > 0)
                {
                    if (beps.HasKeyRouter)
                    {
                        var l1Lock = _l1Lock!;
                        bool routed = false;
                        if (_drainingCount > 0)
                        {
                            // Upper-level locking: route under the tree's upper read lock while the drainer keeps writing
                            // leaves under l1Lock. Only falls back to l1Lock when the tree has no upper level yet.
                            bool upperRouteAttempted = false;
                            var upperLock = _upperLocks[targetId];
                            var upperHost = _upperHosts[targetId];
                            if (upperLock != null && upperHost != null && ReferenceEquals(beps.KeyRouter, upperHost))
                            {
                                upperRouteAttempted = true;
                                const int MaxWarmRounds = 32;
                                var missingPageIds = new List<long>(8);
                                HashSet<long>? previouslyWarmed = null;
                                bool countedRoute = false;
                                bool depthTooShallow = false;
                                for (int attempt = 0; attempt <= MaxWarmRounds; attempt++)
                                {
                                    await ThrowIfAnyDrainerFaulted();
                                    missingPageIds.Clear();
                                    await upperLock.EnterReadAsync(ct);
                                    try
                                    {
                                        // Depth only changes inside height >= 2 / root split-merge mutations under the upper write lock.
                                        // At depth < 2 there is no L1 internal level yet, so skip waiting on _l1Lock and fall back directly.
                                        if (upperHost.RoutingDepth < 2)
                                        {
                                            depthTooShallow = true;
                                            break;
                                        }
                                        if (!countedRoute)
                                        {
                                            countedRoute = true;
                                            Interlocked.Increment(ref _upperLockRouteCount);
                                            BEpsilonStats.Increment(ref BEpsilonStats.UpperLockRoutes);
                                        }
                                        routed = beps.TryRoutePlanFromCache(ref plan, ct, missingPageIds, allowFrontierFallback: false);
                                    }
                                    finally
                                    {
                                        upperLock.ExitRead();
                                    }
                                    if (routed)
                                    {
                                        break;
                                    }
                                    if (attempt == MaxWarmRounds || !BEpsilonTreeStage.RecordWarmBatchIfProgress(missingPageIds, ref previouslyWarmed))
                                    {
                                        break;
                                    }
                                    await beps.WarmKeyRouterNodesAsync(missingPageIds, ct);
                                }
                                if (!routed && !depthTooShallow && beps.IsMultiLevelBufferingActive)
                                {
                                    for (int fallbackAttempt = 0; fallbackAttempt < 2 && !routed; fallbackAttempt++)
                                    {
                                        await ThrowIfAnyDrainerFaulted();
                                        missingPageIds.Clear();
                                        await upperLock.EnterReadAsync(ct);
                                        try
                                        {
                                            if (upperHost.RoutingDepth < 2)
                                            {
                                                depthTooShallow = true;
                                                break;
                                            }
                                            routed = beps.TryRoutePlanFromCache(ref plan, ct, missingPageIds, allowFrontierFallback: true);
                                        }
                                        finally
                                        {
                                            upperLock.ExitRead();
                                        }
                                        if (!routed && fallbackAttempt == 0 && missingPageIds.Count == 1 && missingPageIds[0] >= 0)
                                        {
                                            ct.ThrowIfCancellationRequested();
                                            await beps.WarmKeyRouterNodeAsync(missingPageIds[0]);
                                        }
                                        else
                                        {
                                            break;
                                        }
                                    }
                                }
                            }

                            if (!upperRouteAttempted)
                            {
                            var token = _l1LockToken;
                            token.Held = false;
                            try
                            {
                                if (l1Lock.Wait(0))
                                {
                                    token.Held = true;
                                }
                                else if (_rootFlushL1WaitMs > 0)
                                {
                                    Interlocked.Increment(ref _rootFlushL1WaitCount);
                                    BEpsilonStats.Increment(ref BEpsilonStats.RootFlushL1Waits);
                                    long l1WaitStart = Stopwatch.GetTimestamp();
                                    await foreach (var ready in AcquireL1LockAndDrain(token, countContention: false, timeoutMs: _rootFlushL1WaitMs))
                                    {
                                        yield return ready;
                                    }
                                    BEpsilonStats.Add(ref BEpsilonStats.RootFlushL1WaitTicks, Stopwatch.GetTimestamp() - l1WaitStart);
                                }
                                await ThrowIfAnyDrainerFaulted();
                                if (token.Held)
                                {
                                    // Single-pass cache-first route under exclusive _l1Lock.
                                    try
                                    {
                                        plan = await beps.RoutePlanAsync(plan, ct);
                                        routed = true;
                                    }
                                    catch (FlowtidePersistentStorageException)
                                    {
                                        // Persistent storage read failure; fall back to direct leaf spill.
                                    }
                                }
                            }
                            finally
                            {
                                if (token.Held)
                                {
                                    token.Held = false;
                                    l1Lock.Release();
                                }
                            }
                            }
                        }
                        else
                        {
                            // No drainer active: foreground owns L1 and SyncStateClient exclusively.
                            try
                            {
                                plan = await beps.RoutePlanAsync(plan, ct);
                                routed = true;
                            }
                            catch (FlowtidePersistentStorageException)
                            {
                                // Persistent storage read failure; fall back to direct leaf spill.
                            }
                        }
                        if (!routed)
                        {
                            plan.DirectLeafFallback = true;
                        }
                    }
                    else
                    {
                        plan.DirectLeafFallback = true;
                    }
                    if (plan.DirectLeafFallback)
                    {
                        _stagedDirectFallbacks ??= _metrics!.CreateCounter<long>("staged_direct_fallbacks");
                        _stagedDirectFallbacks.Add(1);
                        Interlocked.Increment(ref _stagedDirectFallbacksCount);
                    }
                }

                long spillCanceled;
                if (_drainingCount > 0 &&
                    plan.RootSlices != null &&
                    plan.RootSlices.Count > 0)
                {
                    var capturedPlan = plan;
                    var spillTask = Task.Factory.StartNew(
                        () => beps.SpillAndCommitPlanAsync(capturedPlan, isFinalWatermarkFlush, _allocator!, ct).AsTask(),
                        CancellationToken.None,
                        TaskCreationOptions.None,
                        _scheduler).Unwrap();
                    planHandedOff = true;
                    (_pendingSpillTasks ??= new List<Task>(2)).Add(spillTask);
                    bool spillCompleted = false;
                    try
                    {
                        while (!spillTask.IsCompleted)
                        {
                            await ThrowIfAnyDrainerFaulted();
                            bool yieldedAny = false;
                            while (TryTakeAvailableOutput(out var ready))
                            {
                                yieldedAny = true;
                                _onChannelOutputYielded?.Invoke(ready!.Data.Weights.Count);
                                try
                                {
                                    yield return ready!;
                                }
                                finally
                                {
                                    ready!.Return();
                                }
                            }
                            if (spillTask.IsCompleted)
                            {
                                break;
                            }
                            if (!yieldedAny)
                            {
                                await WaitAnyDrainChannelOrTask(spillTask, invokeWaitHook: false);
                            }
                        }
                        spillCanceled = await spillTask;
                        spillCompleted = true;
                    }
                    finally
                    {
                        if (spillCompleted)
                        {
                            _pendingSpillTasks?.Remove(spillTask);
                        }
                        else
                        {
                            _aborted = true;
                            _abandonCts?.Cancel();
                            _ = spillTask.ContinueWith(static t => _ = t.Exception, TaskScheduler.Default);
                        }
                    }
                }
                else
                {
                    planHandedOff = true;
                    spillCanceled = await beps.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush, _allocator!, ct);
                }
                if (spillCanceled != 0)
                {
                    Interlocked.Add(ref _deferredRows, -spillCanceled);
                }
                flushCommitted = true;
            }
            finally
            {
                if (_stagedRootFlushMs != null)
                {
                    _stagedRootFlushMs.Record((float)Stopwatch.GetElapsedTime(rootFlushStart).TotalMilliseconds);
                }
                if (!planHandedOff)
                {
                    beps.DisposePlan(ref plan);
                }
                if (!flushCommitted)
                {
                    _aborted = true;
                }
            }

            if (!staged.IsDraining && beps.HasDrainableWork)
            {
                StartBEpsilonDrain(targetId, beps, countSwap: true);
            }
            else if (!isFinalWatermarkFlush)
            {
                _stagedSwaps ??= _metrics!.CreateCounter<long>("staged_swaps");
                _stagedSwaps.Add(1);
                Interlocked.Increment(ref _stagedSwapsCount);
            }
        }

        private Task ThrowIfAnyDrainerFaulted(int excludeInput = -1)
        {
            for (int i = 0; i < _staged.Length; i++)
            {
                if (i == excludeInput)
                {
                    continue;
                }
                var task = _staged[i].DrainTask;
                if (task != null && (task.IsFaulted || task.IsCanceled))
                {
                    _aborted = true;
                    _abandonCts?.Cancel();
                    return task;
                }
            }
            return Task.CompletedTask;
        }

        private bool TryTakeAvailableOutput(out StreamEventBatch? ready)
        {
            if (_drainingCount == 0)
            {
                ready = null;
                return false;
            }
            for (int i = 0; i < _staged.Length; i++)
            {
                var channel = _staged[i].DrainChannel;
                if (channel != null && channel.Reader.TryRead(out ready))
                {
                    return true;
                }
            }
            ready = null;
            return false;
        }

        private Task WaitAnyDrainChannelOrTask(Task primary, int excludeInput = -1, bool invokeWaitHook = true)
        {
            _drainWaits.Clear();
            for (int i = 0; i < _staged.Length; i++)
            {
                var staged = _staged[i];
                var channel = staged.DrainChannel;
                if (channel != null)
                {
                    var pending = staged.PendingWaitToRead;
                    if (pending != null)
                    {
                        if (!pending.IsCompleted)
                        {
                            Interlocked.Increment(ref _stagedChannelWaitReuses);
                            if (_drainWaits.Count == 0)
                            {
                                _drainWaits.Add(primary);
                            }
                            _drainWaits.Add(pending);
                        }
                        else
                        {
                            _ = pending.Exception;
                            staged.PendingWaitToRead = null;
                            if (!channel.Reader.Completion.IsCompleted)
                            {
                                var waitTask = channel.Reader.WaitToReadAsync().AsTask();
                                staged.PendingWaitToRead = waitTask;
                                if (_drainWaits.Count == 0)
                                {
                                    _drainWaits.Add(primary);
                                }
                                _drainWaits.Add(waitTask);
                            }
                        }
                    }
                    else if (!channel.Reader.Completion.IsCompleted)
                    {
                        var waitTask = channel.Reader.WaitToReadAsync().AsTask();
                        staged.PendingWaitToRead = waitTask;
                        if (_drainWaits.Count == 0)
                        {
                            _drainWaits.Add(primary);
                        }
                        _drainWaits.Add(waitTask);
                    }
                }
                if (i != excludeInput)
                {
                    var siblingTask = staged.DrainTask;
                    if (siblingTask != null)
                    {
                        if (!siblingTask.IsCompleted)
                        {
                            if (_drainWaits.Count == 0)
                            {
                                _drainWaits.Add(primary);
                            }
                            _drainWaits.Add(siblingTask);
                        }
                        else if (!siblingTask.IsCompletedSuccessfully)
                        {
                            _drainWaits.Clear();
                            return Task.CompletedTask;
                        }
                    }
                }
            }
            if (_drainWaits.Count == 0)
            {
                return primary;
            }
            Task wait = _drainWaits.Count == 2
                ? Task.WhenAny(_drainWaits[0], _drainWaits[1])
                : Task.WhenAny(_drainWaits);
            _drainWaits.Clear();
            if (invokeWaitHook)
            {
                (WaitDrainChannelHookForTests ?? _defaults.WaitDrainChannelHookForTests)?.Invoke();
            }
            return wait;
        }

        private static async ValueTask LetGoOfUnread(ChannelReader<StreamEventBatch> reader)
        {
            try
            {
                while (await reader.WaitToReadAsync().ConfigureAwait(false))
                {
                    while (reader.TryRead(out var unread))
                    {
                        unread.Return();
                    }
                }
            }
            catch
            {
                // The drainer task itself carries any non-cancellation failure
            }
        }

        private static async ValueTask DrainAndClearChannel(Channel<StreamEventBatch> channel, Task<bool>? pendingWait)
        {
            while (channel.Reader.TryRead(out var unread))
            {
                unread.Return();
            }
            if (pendingWait != null)
            {
                try
                {
                    await pendingWait.ConfigureAwait(false);
                }
                catch
                {
                    // Observed here; the drainer task itself carries the failure
                }
            }
            await LetGoOfUnread(channel.Reader).ConfigureAwait(false);
        }

        private async IAsyncEnumerable<StreamEventBatch> AcquireL1LockAndDrain(L1LockToken token, bool countContention = true, int timeoutMs = -1)
        {
            var l1Lock = _l1Lock!;
            if (countContention)
            {
                Interlocked.Increment(ref _l1LockContentions);
                (L1LockContendedHookForTests ?? _defaults.L1LockContendedHookForTests)?.Invoke();
            }

            using var waitCts = timeoutMs > 0 ? new CancellationTokenSource(timeoutMs) : new CancellationTokenSource();
            if (timeoutMs > 0)
            {
                OnRootFlushWaitCtsCreatedForTests?.Invoke(waitCts);
            }
            var waitTask = l1Lock.WaitAsync(waitCts.Token);
            if (timeoutMs > 0)
            {
                OnRootFlushL1WaitQueuedForTests?.Invoke();
            }
            try
            {
                while (!waitTask.IsCompleted)
                {
                    await ThrowIfAnyDrainerFaulted();
                    bool drainedAny = false;
                    while ((timeoutMs <= 0 || (!waitTask.IsCompleted && !waitCts.IsCancellationRequested)) && TryTakeAvailableOutput(out var ready))
                    {
                        drainedAny = true;
                        if (timeoutMs > 0)
                        {
                            Interlocked.Increment(ref _routingTimeoutPumpedOutputs);
                        }
                        _onChannelOutputYielded?.Invoke(ready!.Data.Weights.Count);
                        try
                        {
                            yield return ready!;
                        }
                        finally
                        {
                            ready!.Return();
                        }
                    }
                    if (waitTask.IsCompleted || (timeoutMs > 0 && waitCts.IsCancellationRequested))
                    {
                        break;
                    }
                    if (!drainedAny)
                    {
                        try
                        {
                            await WaitAnyDrainChannelOrTask(waitTask, invokeWaitHook: countContention);
                        }
                        catch (OperationCanceledException) when (timeoutMs > 0 && waitCts.IsCancellationRequested)
                        {
                            break;
                        }
                    }
                }
                if (timeoutMs > 0)
                {
                    var waitStatus = waitTask.Status;
                    if (waitStatus != TaskStatus.RanToCompletion && waitStatus != TaskStatus.Faulted)
                    {
                        yield break;
                    }
                }
                await waitTask;
                token.Held = true;
            }
            finally
            {
                if (!token.Held)
                {
                    waitCts.Cancel();
                    if (waitTask.IsCompletedSuccessfully)
                    {
                        l1Lock.Release();
                    }
                    else
                    {
                        _ = waitTask.ContinueWith(static (t, state) =>
                        {
                            _ = t.Exception;
                            if (t.IsCompletedSuccessfully)
                            {
                                try
                                {
                                    ((SemaphoreSlim)state!).Release();
                                }
                                catch (ObjectDisposedException)
                                {
                                }
                            }
                        }, l1Lock, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
                    }
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> ProcessWithL1Lock(int targetId, StreamEventBatch msg, long time)
        {
            bool completed = false;
            if (_drainingCount == 0)
            {
                try
                {
                    await foreach (var part in _processDirect(targetId, msg, time))
                    {
                        yield return part;
                    }
                    completed = true;
                }
                finally
                {
                    if (!completed)
                    {
                        _aborted = true;
                    }
                }
                yield break;
            }

            var l1Lock = _l1Lock!;
            var token = _l1LockToken;
            token.Held = false;
            try
            {
                await ThrowIfAnyDrainerFaulted();
                if (l1Lock.Wait(0))
                {
                    token.Held = true;
                }
                else
                {
                    await foreach (var ready in AcquireL1LockAndDrain(token))
                    {
                        yield return ready;
                    }
                }
                await ThrowIfAnyDrainerFaulted();
                await foreach (var part in _processDirect(targetId, msg, time))
                {
                    yield return part;
                }
                completed = true;
            }
            finally
            {
                if (!completed)
                {
                    _aborted = true;
                }
                if (token.Held)
                {
                    if (!completed)
                    {
                        _abandonLookups?.Invoke();
                    }
                    token.Held = false;
                    l1Lock.Release();
                }
            }
        }

        private void StartBEpsilonDrain(int targetId, BEpsilonTreeStage beps, bool countSwap)
        {
            var staged = _staged[targetId];
            var l1Lock = _l1Lock ?? throw new InvalidOperationException("StagedTreeCoordinator used before InitializeOrRestore.");
            var abandonCts = _abandonCts ?? throw new InvalidOperationException("StagedTreeCoordinator used before InitializeOrRestore.");
            var abandonToken = abandonCts.Token;
            CancellationTokenSource? drainCts = null;
            Channel<StreamEventBatch> channel;
            Task drainTask;
            Interlocked.Increment(ref _drainingCount);
            try
            {
                drainCts = CancellationTokenSource.CreateLinkedTokenSource(abandonToken);
                channel = Channel.CreateBounded<StreamEventBatch>(new BoundedChannelOptions(DrainChannelCapacity)
                {
                    SingleWriter = true,
                    SingleReader = true,
                    FullMode = BoundedChannelFullMode.Wait
                });
                drainTask = _outerWave != null
                    ? Task.Factory.StartNew(
                        () => DrainBEpsilonOuterAsync(targetId, beps, channel.Writer, l1Lock, drainCts.Token, abandonToken),
                        CancellationToken.None,
                        TaskCreationOptions.None,
                        _scheduler).Unwrap()
                    : Task.Factory.StartNew(
                        () => DrainBEpsilonAsync(targetId, beps, channel.Writer, l1Lock, drainCts.Token, abandonToken),
                        CancellationToken.None,
                        TaskCreationOptions.None,
                        _scheduler).Unwrap();
            }
            catch
            {
                Interlocked.Decrement(ref _drainingCount);
                drainCts?.Dispose();
                throw;
            }
            staged.DrainCts = drainCts;
            staged.DrainChannel = channel;
            staged.DrainTask = drainTask;
            if (countSwap)
            {
                _stagedSwaps ??= _metrics!.CreateCounter<long>("staged_swaps");
                _stagedSwaps.Add(1);
                Interlocked.Increment(ref _stagedSwapsCount);
            }
        }

        private void ResetWaveState()
        {
            if (!_waveSchedulingEnabled)
            {
                return;
            }
            lock (_waveLock)
            {
                _activeWaveOwner = -1;
                _lastNonNullableWaveOwner = -1;
                _lastNullableWaveOwner = -1;
                _waveStartTicks = 0;
                _waveBytesDrained = 0;
                Array.Clear(_waveWaiting);
                for (int i = 0; i < _waveWakeTcs.Length; i++)
                {
                    var tcs = _waveWakeTcs[i];
                    _waveWakeTcs[i] = null;
                    tcs?.TrySetResult(true);
                }
            }
        }

        private ValueTask AcquireWaveTurnAsync(int targetId, CancellationToken ct)
        {
            if (!_waveSchedulingEnabled || (Volatile.Read(ref _drainingCount) <= 1 && Volatile.Read(ref _activeWaveOwner) < 0))
            {
                return ValueTask.CompletedTask;
            }
            return AcquireWaveTurnSlowAsync(targetId, ct);
        }

        private async ValueTask AcquireWaveTurnSlowAsync(int targetId, CancellationToken ct)
        {
            while (true)
            {
                Task<bool> waitTask;
                lock (_waveLock)
                {
                    if (_activeWaveOwner == targetId)
                    {
                        _waveWaiting[targetId] = false;
                        return;
                    }
                    if (_activeWaveOwner < 0)
                    {
                        if (Volatile.Read(ref _drainingCount) <= 1)
                        {
                            return;
                        }
                        _activeWaveOwner = targetId;
                        if (_isOuterJoinNullableSide[targetId])
                        {
                            _lastNullableWaveOwner = targetId;
                        }
                        else
                        {
                            _lastNonNullableWaveOwner = targetId;
                        }
                        _waveStartTicks = Stopwatch.GetTimestamp();
                        _waveBytesDrained = 0;
                        _waveWaiting[targetId] = false;
                        return;
                    }
                    _waveWaiting[targetId] = true;
                    var tcs = _waveWakeTcs[targetId];
                    if (tcs == null || tcs.Task.IsCompleted)
                    {
                        tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                        _waveWakeTcs[targetId] = tcs;
                    }
                    waitTask = tcs.Task;
                }

                try
                {
                    await waitTask.WaitAsync(ct);
                }
                catch
                {
                    lock (_waveLock)
                    {
                        _waveWaiting[targetId] = false;
                        if (_activeWaveOwner == targetId)
                        {
                            HandOffWaveLocked(targetId);
                        }
                    }
                    throw;
                }
            }
        }

        private void RecordWaveBytesAndMaybeYield(int targetId, long chunkBytes)
        {
            if (!_waveSchedulingEnabled || Volatile.Read(ref _activeWaveOwner) != targetId)
            {
                return;
            }
            lock (_waveLock)
            {
                if (_activeWaveOwner != targetId)
                {
                    return;
                }
                _waveBytesDrained += chunkBytes;
                if (!HasAnyOtherWaiterLocked(targetId))
                {
                    return;
                }

                double elapsedMs = Stopwatch.GetElapsedTime(_waveStartTicks).TotalMilliseconds;
                bool thisIsPreserved = _hasOuterJoinNullableInputs && !_isOuterJoinNullableSide[targetId];
                int maxWaveMs = thisIsPreserved ? EffectiveOuterJoinWaveMaxMs : EffectiveWaveMaxMs;
                long maxWaveBytes = thisIsPreserved ? EffectiveOuterJoinWaveMaxBytes : EffectiveWaveMaxBytes;
                int waveMinMs = EffectiveWaveMinMs;
                double lastBarrierMs = BitConverter.Int64BitsToDouble(Volatile.Read(ref _lastBarrierMsBits));
                double targetWaveMs = Math.Clamp(Math.Max(waveMinMs, 4.0 * lastBarrierMs), waveMinMs, Math.Max(waveMinMs, maxWaveMs));

                bool peerBackpressured = HasWaitingHalfFullPeerLocked(targetId);
                bool nullablePeerWaiting = thisIsPreserved && elapsedMs >= Math.Min(50, maxWaveMs) && HasWaitingNullablePeerLocked(targetId);
                bool budgetReached = elapsedMs >= targetWaveMs || _waveBytesDrained >= maxWaveBytes;

                if (peerBackpressured || nullablePeerWaiting || budgetReached)
                {
                    HandOffWaveLocked(targetId);
                }
            }
        }

        private void ReleaseWaveWhenIdle(int targetId)
        {
            if (!_waveSchedulingEnabled || Volatile.Read(ref _activeWaveOwner) != targetId)
            {
                return;
            }
            lock (_waveLock)
            {
                if (_activeWaveOwner == targetId)
                {
                    HandOffWaveLocked(targetId);
                }
            }
        }

        private void ReleaseWaveOnExit(int targetId)
        {
            if (!_waveSchedulingEnabled)
            {
                return;
            }
            lock (_waveLock)
            {
                _waveWaiting[targetId] = false;
                if (_activeWaveOwner == targetId)
                {
                    HandOffWaveLocked(targetId);
                }
            }
        }

        private bool HasAnyOtherWaiterLocked(int excludeId)
        {
            for (int i = 0; i < _waveWaiting.Length; i++)
            {
                if (i != excludeId && _waveWaiting[i])
                {
                    return true;
                }
            }
            return false;
        }

        private bool HasWaitingHalfFullPeerLocked(int excludeId)
        {
            for (int i = 0; i < _waveWaiting.Length; i++)
            {
                if (i != excludeId && _waveWaiting[i] && (Volatile.Read(ref _bEpsilon[i])?.IsHalfFull ?? false))
                {
                    return true;
                }
            }
            return false;
        }

        private bool HasWaitingNullablePeerLocked(int excludeId)
        {
            for (int i = 0; i < _waveWaiting.Length; i++)
            {
                if (i != excludeId && _waveWaiting[i] && _isOuterJoinNullableSide[i])
                {
                    return true;
                }
            }
            return false;
        }

        private void HandOffWaveLocked(int previousOwner)
        {
            int n = _waveWaiting.Length;
            int chosen = -1;

            // Priority 1: waiting peer under >= 50% backpressure (prefer nullable side on tie)
            for (int step = 1; step <= n; step++)
            {
                int idx = (previousOwner + step) % n;
                if (idx != previousOwner && _waveWaiting[idx] && (Volatile.Read(ref _bEpsilon[idx])?.IsHalfFull ?? false))
                {
                    if (chosen < 0 || (_isOuterJoinNullableSide[idx] && !_isOuterJoinNullableSide[chosen]))
                    {
                        chosen = idx;
                    }
                }
            }

            // Priority 2: when handing off from a non-nullable side, prefer the next waiting outer-join nullable-side peer
            if (chosen < 0 && _hasOuterJoinNullableInputs && !_isOuterJoinNullableSide[previousOwner])
            {
                int start = _lastNullableWaveOwner >= 0 ? _lastNullableWaveOwner : previousOwner;
                for (int step = 1; step <= n; step++)
                {
                    int idx = (start + step) % n;
                    if (idx != previousOwner && _waveWaiting[idx] && _isOuterJoinNullableSide[idx])
                    {
                        chosen = idx;
                        break;
                    }
                }
            }

            // Priority 3: when handing off from a nullable side, rotate fairly across waiting non-nullable peers
            if (chosen < 0 && _hasOuterJoinNullableInputs && _isOuterJoinNullableSide[previousOwner])
            {
                int start = _lastNonNullableWaveOwner >= 0 ? _lastNonNullableWaveOwner : previousOwner;
                for (int step = 1; step <= n; step++)
                {
                    int idx = (start + step) % n;
                    if (idx != previousOwner && _waveWaiting[idx] && !_isOuterJoinNullableSide[idx])
                    {
                        chosen = idx;
                        break;
                    }
                }
            }

            // Priority 4: round-robin any remaining waiting peer
            if (chosen < 0)
            {
                for (int step = 1; step <= n; step++)
                {
                    int idx = (previousOwner + step) % n;
                    if (idx != previousOwner && _waveWaiting[idx])
                    {
                        chosen = idx;
                        break;
                    }
                }
            }

            if (chosen >= 0)
            {
                _activeWaveOwner = chosen;
                if (_isOuterJoinNullableSide[chosen])
                {
                    _lastNullableWaveOwner = chosen;
                }
                else
                {
                    _lastNonNullableWaveOwner = chosen;
                }
                _waveStartTicks = Stopwatch.GetTimestamp();
                _waveBytesDrained = 0;
                _waveWaiting[chosen] = false;
                Interlocked.Increment(ref _waveSwitches);
                var tcs = _waveWakeTcs[chosen];
                _waveWakeTcs[chosen] = null;
                tcs?.TrySetResult(true);
            }
            else
            {
                _activeWaveOwner = -1;
                _waveStartTicks = 0;
                _waveBytesDrained = 0;
            }
        }

        private async Task ConsumeDrainChunksAsync(
            int targetId,
            BEpsilonTreeStage beps,
            Channel<BEpsilonChunkResult> chunkChannel,
            ChannelWriter<StreamEventBatch> output,
            SemaphoreSlim l1Lock,
            CancellationToken ct)
        {
            bool holdingLock = false;
            try
            {
                await foreach (var item in chunkChannel.Reader.ReadAllAsync(ct))
                {
                    if (item.CanceledRows != 0)
                    {
                        Interlocked.Add(ref _deferredRows, -item.CanceledRows);
                    }
                    var chunk = item.Chunk;
                    if (chunk == null)
                    {
                        if (item.ReleaseBytes > 0)
                        {
                            beps.ReleaseInFlightBytes(item.ReleaseBytes);
                        }
                        if (holdingLock && !item.LastGroupContinues)
                        {
                            holdingLock = false;
                            l1Lock.Release();
                        }
                        continue;
                    }

                    bool lastGroupContinues = item.LastGroupContinues;
                    var writer = new StagedDrainWriter(output, this, ct, lastGroupContinues);
                    try
                    {
                        if (!holdingLock)
                        {
                            await l1Lock.WaitAsync(ct);
                            holdingLock = true;
                        }
                        bool chunkCompleted = false;
                        try
                        {
                            StagedDrainChunkHookForTests?.Invoke(targetId);
                            await _processChunk(targetId, chunk, writer);
                            chunkCompleted = true;
                        }
                        finally
                        {
                            if (!chunkCompleted)
                            {
                                _abandonLookups?.Invoke();
                            }
                        }
                        Interlocked.Add(ref _deferredRows, -chunk.Count);
                        if (item.ReleaseBytes > 0)
                        {
                            beps.ReleasePartialInFlightBytes(item.ReleaseBytes);
                        }
                    }
                    finally
                    {
                        chunk.Return();
                        if (!lastGroupContinues && holdingLock)
                        {
                            holdingLock = false;
                            l1Lock.Release();
                        }
                    }
                }
            }
            finally
            {
                if (holdingLock)
                {
                    holdingLock = false;
                    l1Lock.Release();
                }
            }
        }

        private async Task ConsumeDrainChunksWithWavesAsync(
            int targetId,
            BEpsilonTreeStage beps,
            Channel<BEpsilonChunkResult> chunkChannel,
            ChannelWriter<StreamEventBatch> output,
            SemaphoreSlim l1Lock,
            CancellationToken ct)
        {
            bool holdingLock = false;
            try
            {
                while (true)
                {
                    if (!chunkChannel.Reader.TryRead(out var item))
                    {
                        if (!holdingLock)
                        {
                            ReleaseWaveWhenIdle(targetId);
                        }
                        if (!await chunkChannel.Reader.WaitToReadAsync(ct))
                        {
                            break;
                        }
                        continue;
                    }

                    if (item.CanceledRows != 0)
                    {
                        Interlocked.Add(ref _deferredRows, -item.CanceledRows);
                    }
                    var chunk = item.Chunk;
                    if (chunk == null)
                    {
                        if (item.ReleaseBytes > 0)
                        {
                            beps.ReleaseInFlightBytes(item.ReleaseBytes);
                        }
                        if (holdingLock && !item.LastGroupContinues)
                        {
                            holdingLock = false;
                            l1Lock.Release();
                        }
                        continue;
                    }

                    bool lastGroupContinues = item.LastGroupContinues;
                    var writer = new StagedDrainWriter(output, this, ct, lastGroupContinues);
                    long chunkBytes = 0;
                    try
                    {
                        if (!holdingLock)
                        {
                            await AcquireWaveTurnAsync(targetId, ct);
                            await l1Lock.WaitAsync(ct);
                            holdingLock = true;
                        }
                        if (!lastGroupContinues && Volatile.Read(ref _activeWaveOwner) == targetId)
                        {
                            chunkBytes = chunk.EventBatchData.GetByteSize() + (long)chunk.Count * sizeof(int);
                        }
                        bool chunkCompleted = false;
                        try
                        {
                            StagedDrainChunkHookForTests?.Invoke(targetId);
                            await _processChunk(targetId, chunk, writer);
                            chunkCompleted = true;
                        }
                        finally
                        {
                            if (!chunkCompleted)
                            {
                                _abandonLookups?.Invoke();
                            }
                        }
                        Interlocked.Add(ref _deferredRows, -chunk.Count);
                        if (item.ReleaseBytes > 0)
                        {
                            beps.ReleasePartialInFlightBytes(item.ReleaseBytes);
                        }
                    }
                    finally
                    {
                        chunk.Return();
                        if (!lastGroupContinues && holdingLock)
                        {
                            holdingLock = false;
                            l1Lock.Release();
                        }
                    }
                    if (!lastGroupContinues)
                    {
                        RecordWaveBytesAndMaybeYield(targetId, chunkBytes);
                    }
                }
            }
            finally
            {
                if (holdingLock)
                {
                    holdingLock = false;
                    l1Lock.Release();
                }
                ReleaseWaveOnExit(targetId);
            }
        }

        private async Task DrainBEpsilonAsync(
            int targetId,
            BEpsilonTreeStage beps,
            ChannelWriter<StreamEventBatch> output,
            SemaphoreSlim l1Lock,
            CancellationToken ct,
            CancellationToken abandonToken)
        {
            Exception? completionError = null;
            Channel<BEpsilonChunkResult>? chunkChannel = null;
            CancellationTokenSource? producerCts = null;
            Task? producerTask = null;
            try
            {
                chunkChannel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                producerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                producerTask = Task.Factory.StartNew(
                    () => beps.RunContinuousElevatorProducerAsync(chunkChannel.Writer, _allocator!, producerCts.Token, incrementalInFlightRelease: true),
                    CancellationToken.None,
                    TaskCreationOptions.None,
                    _scheduler).Unwrap();
                if (_waveSchedulingEnabled)
                {
                    await ConsumeDrainChunksWithWavesAsync(targetId, beps, chunkChannel, output, l1Lock, ct);
                }
                else
                {
                    await ConsumeDrainChunksAsync(targetId, beps, chunkChannel, output, l1Lock, ct);
                }
                await producerTask;
            }
            catch (OperationCanceledException ex) when (ct.IsCancellationRequested && !abandonToken.IsCancellationRequested)
            {
                completionError = ex;
                producerCts?.Cancel();
                if (chunkChannel != null)
                {
                    while (chunkChannel.Reader.TryRead(out var leftover))
                    {
                        leftover.Chunk?.Return();
                    }
                }
                if (producerTask != null)
                {
                    try
                    {
                        await producerTask;
                    }
                    catch
                    {
                    }
                }
                if (chunkChannel != null)
                {
                    while (chunkChannel.Reader.TryRead(out var leftover))
                    {
                        leftover.Chunk?.Return();
                    }
                }
                long remaining = beps.TotalStagedRows;
                if (remaining != 0)
                {
                    Interlocked.Add(ref _deferredRows, -remaining);
                }
                try
                {
                    await beps.ClearOnAbortAsync();
                }
                catch (Exception clearEx)
                {
                    completionError = clearEx;
                    throw;
                }
                throw;
            }
            catch (Exception ex)
            {
                completionError = ex;
                producerCts?.Cancel();
                if (chunkChannel != null)
                {
                    while (chunkChannel.Reader.TryRead(out var leftover))
                    {
                        leftover.Chunk?.Return();
                    }
                }
                if (producerTask != null)
                {
                    try
                    {
                        await producerTask;
                    }
                    catch
                    {
                    }
                }
                if (chunkChannel != null)
                {
                    while (chunkChannel.Reader.TryRead(out var leftover))
                    {
                        leftover.Chunk?.Return();
                    }
                }
                throw;
            }
            finally
            {
                producerCts?.Cancel();
                producerCts?.Dispose();
                beps.ClearInFlightBytes();
                output.TryComplete(completionError);
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FinishStagedDrain(int targetId)
        {
            var staged = _staged[targetId];
            if (!staged.IsDraining)
            {
                yield break;
            }
            Interlocked.Increment(ref _finishStagedDrainEntries);
            var task = staged.DrainTask!;
            var channel = staged.DrainChannel!;
            var drainCts = staged.DrainCts;
            bool finished = false;
            bool handedOut = false;
            try
            {
                // Pump ALL active drain channels while waiting so a sibling drainer holding _l1Lock can never stall
                while (!task.IsCompleted)
                {
                    await ThrowIfAnyDrainerFaulted(excludeInput: targetId);
                    bool drainedAny = false;
                    while (TryTakeAvailableOutput(out var ready))
                    {
                        drainedAny = true;
                        _onChannelOutputYielded?.Invoke(ready!.Data.Weights.Count);
                        handedOut = true;
                        try
                        {
                            yield return ready!;
                            handedOut = false;
                        }
                        finally
                        {
                            ready!.Return();
                        }
                    }
                    if (task.IsCompleted)
                    {
                        break;
                    }
                    await ThrowIfAnyDrainerFaulted(excludeInput: targetId);
                    if (!drainedAny)
                    {
                        await WaitAnyDrainChannelOrTask(task, excludeInput: targetId);
                    }
                }

                // Drain any remaining items written to this input's channel before task completed
                while (channel.Reader.TryRead(out var tail))
                {
                    _onChannelOutputYielded?.Invoke(tail.Data.Weights.Count);
                    handedOut = true;
                    try
                    {
                        yield return tail;
                        handedOut = false;
                    }
                    finally
                    {
                        tail.Return();
                    }
                }
                finished = true;
            }
            finally
            {
                var pendingWait = staged.PendingWaitToRead;
                staged.PendingWaitToRead = null;
                staged.DrainCts = null;
                if (staged.DrainTask != null)
                {
                    staged.DrainTask = null;
                    staged.DrainChannel = null;
                    Interlocked.Decrement(ref _drainingCount);
                }
                try
                {
                    if (!finished)
                    {
                        // Consumer stopped early or threw while holding a batch: cancel only this drain and block checkpointing until restore
                        _aborted = true;
                        drainCts?.Cancel();
                        await DrainAndClearChannel(channel, pendingWait);
                        await task.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default);
                        if (_pendingSpillTasks != null && _pendingSpillTasks.Count > 0)
                        {
                            var spills = _pendingSpillTasks.ToArray();
                            _pendingSpillTasks.Clear();
                            for (int s = 0; s < spills.Length; s++)
                            {
                                await spills[s].ContinueWith(static x => _ = x.Exception, TaskScheduler.Default);
                            }
                        }
                        var abortedBeps = _bEpsilon[targetId];
                        if (abortedBeps != null)
                        {
                            long remaining = abortedBeps.TotalStagedRows;
                            if (remaining != 0)
                            {
                                Interlocked.Add(ref _deferredRows, -remaining);
                            }
                            await abortedBeps.DisposeAsync();
                            Volatile.Write(ref _bEpsilon[targetId], null);
                            staged.BEpsilon = null;
                        }
                        if (handedOut && task.IsFaulted)
                        {
                            _abandonCts?.Cancel();
                            await task;
                        }
                    }
                    else
                    {
                        await DrainAndClearChannel(channel, pendingWait);
                        if (task.IsFaulted || task.IsCanceled)
                        {
                            _aborted = true;
                            _abandonCts?.Cancel();
                        }
                        await task;
                    }
                }
                finally
                {
                    drainCts?.Dispose();
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushStaged(int targetId)
        {
            var staged = _staged[targetId];
            var beps = _bEpsilon[targetId];
            if (beps != null && (beps.HasData || staged.IsDraining))
            {
                var ct = _abandonCts!.Token;

                if (beps.HasLiveRawBatches)
                {
                    await foreach (var part in FlushBEpsilonRootAsync(targetId, beps, isFinalWatermarkFlush: true, ct))
                    {
                        yield return part;
                    }
                }
                else
                {
                    beps.MarkDrainingToWatermark();
                }

                while (staged.IsDraining || (!_aborted && beps.HasBufferedData && beps.HasDrainableWork))
                {
                    if (!staged.IsDraining)
                    {
                        StartBEpsilonDrain(targetId, beps, countSwap: true);
                    }
                    await foreach (var part in FinishStagedDrain(targetId))
                    {
                        yield return part;
                    }
                }

                long rem = beps.TotalStagedRows;
                if (rem != 0 || beps.HasData)
                {
                    // Fail before emitting a watermark that misses rows.
                    bool wasAborted = _aborted;
                    _aborted = true;
                    _abandonCts?.Cancel();
                    throw new InvalidOperationException(
                        $"Staged data remained after the final watermark drain of input {targetId} ({rem} rows, earlier abort: {wasAborted}).");
                }
                beps.ResetForNextWatermark();
            }
            else if (beps != null && !_aborted && (_pendingSpillTasks == null || _pendingSpillTasks.Count == 0))
            {
                beps.ClearIdleBufferTempAllocations();
            }

            if (staged.IsDraining)
            {
                await foreach (var part in FinishStagedDrain(targetId))
                {
                    yield return part;
                }
            }
        }

        private async Task AbandonStagedDrainsAsync()
        {
            _abandonCts?.Cancel();
            _drainWaits.Clear();
            List<Task>? pending = null;
            if (_pendingSpillTasks != null && _pendingSpillTasks.Count > 0)
            {
                pending ??= new List<Task>();
                for (int s = 0; s < _pendingSpillTasks.Count; s++)
                {
                    pending.Add(_pendingSpillTasks[s].ContinueWith(static x => _ = x.Exception, TaskScheduler.Default));
                }
                _pendingSpillTasks.Clear();
            }
            List<CancellationTokenSource>? drainCtsList = null;
            for (int i = 0; i < _staged.Length; i++)
            {
                var staged = _staged[i];
                var channel = staged.DrainChannel;
                var task = staged.DrainTask;
                var pendingWait = staged.PendingWaitToRead;
                var drainCts = staged.DrainCts;
                staged.DrainChannel = null;
                staged.DrainTask = null;
                staged.PendingWaitToRead = null;
                staged.DrainCts = null;
                if (drainCts != null)
                {
                    (drainCtsList ??= new List<CancellationTokenSource>()).Add(drainCts);
                }
                if (channel != null)
                {
                    (pending ??= new List<Task>()).Add(DrainAndClearChannel(channel, pendingWait).AsTask());
                }
                else if (pendingWait != null)
                {
                    (pending ??= new List<Task>()).Add(pendingWait.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default));
                }
                if (task != null)
                {
                    (pending ??= new List<Task>()).Add(task.ContinueWith(static x => _ = x.Exception, TaskScheduler.Default));
                }
            }
            Volatile.Write(ref _drainingCount, 0);
            if (pending != null)
            {
                await Task.WhenAll(pending);
            }
            if (drainCtsList != null)
            {
                foreach (var cts in drainCtsList)
                {
                    cts.Dispose();
                }
            }
            Exception? firstDisposeError = null;
            for (int i = 0; i < _staged.Length; i++)
            {
                if (_bEpsilon[i] != null)
                {
                    var bepsToDispose = _bEpsilon[i]!;
                    Volatile.Write(ref _bEpsilon[i], null);
                    _staged[i].BEpsilon = null;
                    try
                    {
                        await bepsToDispose.DisposeAsync();
                    }
                    catch (Exception ex)
                    {
                        firstDisposeError ??= ex;
                    }
                }
                // Do not call Tree.Clear() on stale previous-client trees; fresh EnsureTrees clears new clients
                _staged[i].ResetInMemory();
            }
            if (_onAbortExtraAsync != null)
            {
                try
                {
                    await _onAbortExtraAsync();
                }
                catch (Exception ex)
                {
                    firstDisposeError ??= ex;
                }
            }
            ResetWaveState();
            ResetOuterState();
            Array.Clear(_peerCoalesceStartTicks);
            _peerCoalescedCount = 0;
            _stagedActiveCount = 0;
            _hasStagedData = false;
            Volatile.Write(ref _secondaryExtensionFlags, 0);
            if (firstDisposeError != null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(firstDisposeError);
            }
        }

        public async ValueTask DisposeAsync()
        {
            try
            {
                await AbandonStagedDrainsAsync();
            }
            finally
            {
                _abandonCts?.Dispose();
                _abandonCts = null;
                _abandonLookups?.Invoke();
                for (int i = 0; i < _defers.Length; i++)
                {
                    _defers[i].ReturnPending();
                    _defers[i].ExitBuffering();
                }
                Array.Clear(_countedDeferRows);
                if (_pendingIterations != null)
                {
                    Array.Clear(_pendingIterations);
                }
                Volatile.Write(ref _deferredRows, 0);
                for (int i = 0; i < _upperHosts.Length; i++)
                {
                    var host = _upperHosts[i];
                    if (host != null && ReferenceEquals(host.UpperLevelGuard, _upperLocks[i]))
                    {
                        host.UpperLevelGuard = null;
                    }
                    _upperHosts[i] = null;
                    _upperLocks[i] = null;
                }
                _l1Lock?.Dispose();
                _l1Lock = null;
            }
        }
    }
}
