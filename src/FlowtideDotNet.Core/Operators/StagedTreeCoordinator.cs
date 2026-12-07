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
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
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

        public StagedTreeInputSpec(
            List<int> keyOrder,
            int columnCount,
            string treeNamePrefix,
            DeferredInsertBuffer? defer = null,
            StagedTree? staged = null,
            bool alignChunksToKeyOrder = false,
            bool keepZeroWeightTombstones = false)
        {
            KeyOrder = keyOrder;
            ColumnCount = columnCount;
            TreeNamePrefix = treeNamePrefix;
            Defer = defer;
            Staged = staged;
            AlignChunksToKeyOrder = alignChunksToKeyOrder;
            KeepZeroWeightTombstones = keepZeroWeightTombstones;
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
    internal sealed class StagedTreeCoordinator : IAsyncDisposable
    {
        private const int DrainChannelCapacity = 64;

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
        private readonly bool[] _alignChunksToKeyOrder;
        private readonly long[] _countedDeferRows;
        private readonly StagedProcessDirectDelegate _processDirect;
        private readonly StagedProcessChunkDelegate _processChunk;
        private readonly Action? _abandonLookups;
        private readonly Action<int>? _onChannelOutputYielded;

        private IMemoryAllocator? _allocator;
        private IMeter? _metrics;
        private SemaphoreSlim? _l1Lock;
        private readonly L1LockToken _l1LockToken = new L1LockToken();
        private readonly List<Task> _drainWaits = new List<Task>();
        private CancellationTokenSource? _abandonCts;
        private int _stagedActiveCount;
        private int _drainingCount;
        private bool _hasStagedData;
        private volatile bool _aborted;
        private long _lastReceiveTime;
        private long _deferredRows;
        private bool _deferredRowsGauge;
        private ICounter<long>? _stagedSwaps;
        private IHistogram<float>? _stagedInsertMs;

        private long _stagedSwapsCount;
        private long _l1LockContentions;
        private long _stagedChannelWaitReuses;
        private long _finishStagedDrainEntries;
        private long _channelWritesBlocked;

        // Per-instance test overrides (null falls back to the operator defaults)
        internal bool? StagedTreeBufferingOverride;
        internal bool? StageEveryBatchOverride;
        internal bool? DeferEveryBatchOverride;
        internal long? StagedTreeMaxBytesOverride;
        internal long? StagedTreeMinSwapBytesOverride;
        internal int? StagedTreeDrainPagesOverride;

        internal Action? L1LockContendedHookForTests;
        internal Action? WaitDrainChannelHookForTests;
        internal Action? ChannelWriteBlockedHookForTests;
        internal Action<int>? StagedDrainChunkHookForTests;

        public bool IsStagedEnabled => _stagedSupported && (StagedTreeBufferingOverride ?? _defaults.Buffering);

        private bool EffectiveStageEveryBatch => StageEveryBatchOverride ?? _defaults.StageEveryBatch;

        private bool EffectiveDeferEveryBatch => DeferEveryBatchOverride ?? _defaults.DeferEveryBatch;

        private long EffectiveMaxBytes => StagedTreeMaxBytesOverride ?? _defaults.MaxBytes;

        private long EffectiveMinSwapBytes => StagedTreeMinSwapBytesOverride ?? _defaults.MinSwapBytes;

        private int EffectiveDrainPages => StagedTreeDrainPagesOverride ?? _defaults.DrainPages;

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

        public long L1LockContentionsForTests => Volatile.Read(ref _l1LockContentions);

        public long StagedChannelWaitReusesForTests => Volatile.Read(ref _stagedChannelWaitReuses);

        public long FinishStagedDrainEntriesForTests => Volatile.Read(ref _finishStagedDrainEntries);

        public long ChannelWritesBlockedForTests => Volatile.Read(ref _channelWritesBlocked);

        public bool L1LockAvailableForTests => _l1Lock != null && _l1Lock.CurrentCount == 1;

        internal bool IsAbortedForTests => _aborted;

        internal Task? GetDrainTaskForTests(int targetId = 0) => _staged[targetId].DrainTask;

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
                    if (staged.HasActiveData || staged.IsDraining || staged.DrainingIndex >= 0)
                    {
                        return true;
                    }
                }
                return false;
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
            bool separateTier2Iterations = false)
        {
            _defaults = defaults;
            _scheduler = scheduler;
            _stagedSupported = stagedSupported;
            _separateTier2Iterations = separateTier2Iterations;
            _pendingIterations = separateTier2Iterations ? new uint[inputs.Count] : null;
            _processDirect = processDirect;
            _processChunk = processChunk;
            _abandonLookups = abandonLookups;
            _onChannelOutputYielded = onChannelOutputYielded;

            _defers = new DeferredInsertBuffer[inputs.Count];
            _staged = new StagedTree[inputs.Count];
            _alignChunksToKeyOrder = new bool[inputs.Count];
            _countedDeferRows = new long[inputs.Count];
            for (int i = 0; i < inputs.Count; i++)
            {
                var spec = inputs[i];
                _defers[i] = spec.Defer ?? new DeferredInsertBuffer();
                _staged[i] = spec.Staged ?? new StagedTree(spec.KeyOrder, spec.ColumnCount, spec.TreeNamePrefix, spec.KeepZeroWeightTombstones);
                _alignChunksToKeyOrder[i] = spec.AlignChunksToKeyOrder;
            }
        }

        internal StagedTreeDefaults Defaults => _defaults;

        public async Task InitializeOrRestore(IStateManagerClient stateManagerClient, IMemoryAllocator allocator, IMeter metrics, CancellationToken vertexCancellation = default)
        {
            _allocator = allocator;
            _metrics = metrics;
            if (IsStagedEnabled)
            {
                _stagedSwaps ??= metrics.CreateCounter<long>("staged_swaps");
                _stagedInsertMs ??= metrics.CreateHistogram<float>("staged_insert_ms");
            }
            if (!_deferredRowsGauge)
            {
                _deferredRowsGauge = true;
                metrics.CreateObservableGauge<long>("deferred_rows", () => Volatile.Read(ref _deferredRows));
            }

            // Release previous-generation drainers and lookups before recreating per-generation resources
            await AbandonStagedDrainsAsync();
            Array.Clear(_countedDeferRows);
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
            if (!_hasStagedData && _drainingCount == 0 && !HasAnyPendingTier2())
            {
                for (int i = 0; i < _defers.Length; i++)
                {
                    _defers[i].ExitBuffering();
                    _staged[i].ClearEscalation();
                }
                _stagedActiveCount = 0;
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

        public IAsyncEnumerable<StreamEventBatch> FlushAll()
        {
            if (!_hasStagedData && _drainingCount == 0 && !HasAnyPendingTier2())
            {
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

        private async IAsyncEnumerable<StreamEventBatch> BufferBatch(int targetId, StreamEventBatch msg)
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
                bool shouldFlush = buffer.Add(msg.Data);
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
                    if (!_hasStagedData && _drainingCount == 0 && !HasAnyPendingTier2())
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
                _stagedInsertMs ??= _metrics!.CreateHistogram<float>("staged_insert_ms");
                long started = Stopwatch.GetTimestamp();
                await staged.AddBatch(msg.Data.EventBatchData, msg.Data.Weights, count, _allocator!);
                _hasStagedData = true;
                _stagedInsertMs.Record((float)Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                Interlocked.Add(ref _deferredRows, count);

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

                // Incoming batch is now safely accepted and all pre/post-pump outputs were delivered;
                // a scheduler failure in StartStagedDrain reverts the swap cleanly without losing data,
                // while an early stop inside FinishStagedDrain latches _aborted directly.
                completed = true;

                long minSwapBytes = EffectiveMinSwapBytes;
                long maxBytes = EffectiveMaxBytes;
                if (staged.IsDraining)
                {
                    if (staged.DrainTask!.IsCompleted)
                    {
                        await foreach (var part in FinishStagedDrain(targetId))
                        {
                            yield return part;
                        }
                        if (staged.ActiveBytes >= minSwapBytes)
                        {
                            StartStagedDrain(targetId);
                        }
                    }
                    else if (maxBytes > 0 && staged.ActiveBytes >= maxBytes)
                    {
                        await foreach (var part in FinishStagedDrain(targetId))
                        {
                            yield return part;
                        }
                        StartStagedDrain(targetId);
                    }
                }
                else if (staged.ActiveBytes >= minSwapBytes)
                {
                    StartStagedDrain(targetId);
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

        private Task WaitAnyDrainChannelOrTask(Task primary, int excludeInput = -1)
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
            (WaitDrainChannelHookForTests ?? _defaults.WaitDrainChannelHookForTests)?.Invoke();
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

        private async IAsyncEnumerable<StreamEventBatch> AcquireL1LockAndDrain(L1LockToken token)
        {
            var l1Lock = _l1Lock!;
            Interlocked.Increment(ref _l1LockContentions);
            (L1LockContendedHookForTests ?? _defaults.L1LockContendedHookForTests)?.Invoke();

            using var waitCts = new CancellationTokenSource();
            var waitTask = l1Lock.WaitAsync(waitCts.Token);
            try
            {
                while (!waitTask.IsCompleted)
                {
                    await ThrowIfAnyDrainerFaulted();
                    bool drainedAny = false;
                    while (TryTakeAvailableOutput(out var ready))
                    {
                        drainedAny = true;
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
                    if (waitTask.IsCompleted)
                    {
                        break;
                    }
                    if (!drainedAny)
                    {
                        await WaitAnyDrainChannelOrTask(waitTask);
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

        private void StartStagedDrain(int targetId)
        {
            var staged = _staged[targetId];
            if (!staged.HasActiveData)
            {
                return;
            }
            var l1Lock = _l1Lock ?? throw new InvalidOperationException("StagedTreeCoordinator used before InitializeOrRestore.");
            var abandonCts = _abandonCts ?? throw new InvalidOperationException("StagedTreeCoordinator used before InitializeOrRestore.");
            var abandonToken = abandonCts.Token;
            long previousBytes = staged.ActiveBytes;
            var (draining, stagedRows) = staged.SwapForDrain();
            CancellationTokenSource? drainCts = null;
            Channel<StreamEventBatch> channel;
            Task drainTask;
            try
            {
                drainCts = CancellationTokenSource.CreateLinkedTokenSource(abandonToken);
                channel = Channel.CreateBounded<StreamEventBatch>(new BoundedChannelOptions(DrainChannelCapacity)
                {
                    SingleWriter = true,
                    SingleReader = true,
                    FullMode = BoundedChannelFullMode.Wait
                });
                drainTask = Task.Factory.StartNew(
                    () => DrainStagedTreeAsync(targetId, draining, stagedRows, channel.Writer, l1Lock, drainCts.Token, abandonToken),
                    CancellationToken.None,
                    TaskCreationOptions.None,
                    _scheduler).Unwrap();
            }
            catch
            {
                drainCts?.Dispose();
                staged.RevertSwap(previousBytes);
                throw;
            }
            staged.DrainCts = drainCts;
            staged.DrainChannel = channel;
            staged.DrainTask = drainTask;
            _drainingCount++;
            _stagedSwaps ??= _metrics!.CreateCounter<long>("staged_swaps");
            _stagedSwaps.Add(1);
            Interlocked.Increment(ref _stagedSwapsCount);
        }

        private async Task DrainStagedTreeAsync(int targetId, MultiJoinTreeWriter draining, long stagedRows, ChannelWriter<StreamEventBatch> output, SemaphoreSlim l1Lock, CancellationToken ct, CancellationToken abandonToken)
        {
            long drainedRows = 0;
            bool reconciled = false;
            Exception? completionError = null;
            try
            {
                using (var iter = draining.Tree.CreateIterator())
                {
                    await iter.SeekFirst();
                    await using var enumerator = iter.GetAsyncEnumerator(ct);
                    int columnCount = _staged[targetId].ColumnCount;
                    int drainPages = EffectiveDrainPages;
                    bool alignToKeyOrder = _alignChunksToKeyOrder[targetId];
                    var keyOrder = _staged[targetId].KeyOrder;
                    var keyAlignedCursor = alignToKeyOrder ? new StagedTree.KeyAlignedCursor() : null;
                    bool holdingLock = false;

                    try
                    {
                        while (true)
                        {
                            ct.ThrowIfCancellationRequested();
                            var chunk = alignToKeyOrder
                                ? await StagedTree.ReadKeyAlignedSortedChunk(enumerator, keyOrder, columnCount, drainPages, _allocator!, keyAlignedCursor!, ct)
                                : await StagedTree.ReadSortedChunk(enumerator, columnCount, drainPages, _allocator!);
                            if (chunk == null)
                            {
                                break;
                            }
                            bool lastGroupContinues = alignToKeyOrder && keyAlignedCursor!.LastGroupContinues;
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
                                drainedRows += chunk.Count;
                                Interlocked.Add(ref _deferredRows, -chunk.Count);
                            }
                            finally
                            {
                                chunk.Return();
                                // Defense-in-depth safety net: keep l1Lock held while a split hot group continues into the
                                // next chunk so even test-override paths toggling staging mid-drain cannot interleave a
                                // foreground batch against transient weight-0 state.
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

                long canceled = stagedRows - drainedRows;
                if (canceled != 0)
                {
                    Interlocked.Add(ref _deferredRows, -canceled);
                }
                reconciled = true;
                await _staged[targetId].ClearDraining();
            }
            catch (OperationCanceledException ex) when (ct.IsCancellationRequested && !abandonToken.IsCancellationRequested)
            {
                completionError = ex;
                if (!reconciled)
                {
                    long remaining = stagedRows - drainedRows;
                    if (remaining != 0)
                    {
                        Interlocked.Add(ref _deferredRows, -remaining);
                    }
                }
                try
                {
                    await _staged[targetId].ClearDraining();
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
                throw;
            }
            finally
            {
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
                    _drainingCount--;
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
            if (staged.IsDraining)
            {
                await foreach (var part in FinishStagedDrain(targetId))
                {
                    yield return part;
                }
            }
            if (staged.HasActiveData)
            {
                StartStagedDrain(targetId);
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
            _drainingCount = 0;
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
            for (int i = 0; i < _staged.Length; i++)
            {
                // Do not call Tree.Clear() on stale previous-client trees; fresh EnsureTrees clears new clients
                _staged[i].ResetInMemory();
            }
            _stagedActiveCount = 0;
            _hasStagedData = false;
        }

        public async ValueTask DisposeAsync()
        {
            await AbandonStagedDrainsAsync();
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
            _l1Lock?.Dispose();
            _l1Lock = null;
        }
    }
}
