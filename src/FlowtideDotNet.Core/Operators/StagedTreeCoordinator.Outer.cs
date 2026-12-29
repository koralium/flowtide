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

using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators
{
    internal enum OuterDrainReason : byte
    {
        InputWatermark = 0,
        CombinedWatermark = 1,
        CheckpointOrLocking = 2,
        QuietExpiry = 3
    }

    internal sealed partial class StagedTreeCoordinator
    {
        private OuterInputPlan? _outerInputPlan;
        private OuterWaveScheduler? _outerWave;
        private TimeProvider _timeProvider = TimeProvider.System;
        private long[] _outerArrivalTicks = Array.Empty<long>();
        private bool[] _outerArrivalValid = Array.Empty<bool>();
        private long _outerNullableStagedBatches;
        private bool _outerMetricsRegistered;

        private Func<int, bool>? _hasExtraStagedDataForInput;
        private Func<int, CancellationToken, Task>? _flushExtraStagedDataForInputAsync;
        private Action<int>? _onInputWatermarkClearExtra;
        private Action<int>? _throwIfExtraFaultedForInput;

        internal int? NullableIdleFlushMsOverride;
        internal Action? OnResetOuterStateForTests;

        internal bool IsOuterMode => _outerInputPlan != null;

        internal OuterInputPlan? OuterPlan => _outerInputPlan;

        internal OuterWaveScheduler? OuterWaveForTests => _outerWave;

        internal bool WaveSchedulingEnabledForTests => _outerWave != null || _waveSchedulingEnabled;

        internal bool IsDrainingToWatermarkForTests(int targetId) => _bEpsilon[targetId]?.IsDrainingToWatermark ?? false;

        internal bool HasPrimaryStagedOrBufferedDataForTests(int targetId)
            => (_bEpsilon[targetId]?.HasData ?? false) || _defers[targetId].HasPending || _staged[targetId].IsDraining;

        internal int EffectiveNullableIdleFlushMs => NullableIdleFlushMsOverride ?? _defaults.NullableIdleFlushMs;

        internal bool HasPeerCoalescedInputs => _peerCoalescedCount > 0;

        private void InitializeOuterFields(
            OuterInputPlan? outerInputPlan,
            TimeProvider? timeProvider,
            Func<int, bool>? hasExtraStagedDataForInput,
            Func<int, CancellationToken, Task>? flushExtraStagedDataForInputAsync,
            Action<int>? onInputWatermarkClearExtra,
            Action<int>? throwIfExtraFaultedForInput)
        {
            _timeProvider = timeProvider ?? TimeProvider.System;
            _hasExtraStagedDataForInput = hasExtraStagedDataForInput;
            _flushExtraStagedDataForInputAsync = flushExtraStagedDataForInputAsync;
            _onInputWatermarkClearExtra = onInputWatermarkClearExtra;
            _throwIfExtraFaultedForInput = throwIfExtraFaultedForInput;

            if (outerInputPlan == null && _hasOuterJoinNullableInputs)
            {
                outerInputPlan = OuterInputPlan.FromMask(_isOuterJoinNullableSide);
            }
            if (outerInputPlan != null && outerInputPlan.HasNullableInputs)
            {
                _outerInputPlan = outerInputPlan;
                int n = _defers.Length;
                _outerArrivalTicks = new long[n];
                _outerArrivalValid = new bool[n];
                _outerWave = new OuterWaveScheduler(
                    outerInputPlan,
                    IsOuterInputHalfFull,
                    GetOuterTimestamp,
                    GetOuterElapsedMs,
                    () => EffectiveWaveMinMs,
                    () => EffectiveWaveMaxMs,
                    () => EffectiveWaveMaxBytes,
                    () => EffectiveOuterJoinWaveMaxMs,
                    () => EffectiveOuterJoinWaveMaxBytes,
                    () => BitConverter.Int64BitsToDouble(Volatile.Read(ref _lastBarrierMsBits)));
            }
        }

        private void ResetOuterState()
        {
            if (_outerArrivalValid.Length > 0)
            {
                Array.Clear(_outerArrivalTicks);
                Array.Clear(_outerArrivalValid);
            }
            Volatile.Write(ref _outerNullableStagedBatches, 0);
            _outerWave?.Reset();
            if (_outerInputPlan != null && _metrics != null && !_outerMetricsRegistered)
            {
                _outerMetricsRegistered = true;
                _metrics.CreateObservableGauge<long>("outer_wave_switches", () => _outerWave?.WaveSwitches ?? 0);
                _metrics.CreateObservableGauge<long>("outer_nullable_staged_batches", () => Volatile.Read(ref _outerNullableStagedBatches));
            }
            OnResetOuterStateForTests?.Invoke();
        }

        private bool IsOuterInputHalfFull(int input)
        {
            return Volatile.Read(ref _bEpsilon[input])?.IsHalfFull ?? false;
        }

        internal long GetOuterTimestamp()
        {
            return TimestampProviderForTests?.Invoke() ?? _timeProvider.GetTimestamp();
        }

        internal double GetOuterElapsedMs(long startTicks)
        {
            return GetOuterElapsedMs(startTicks, GetOuterTimestamp());
        }

        internal double GetOuterElapsedMs(long startTicks, long nowTicks)
        {
            if (TimestampProviderForTests != null)
            {
                return Stopwatch.GetElapsedTime(startTicks, nowTicks).TotalMilliseconds;
            }
            return _timeProvider.GetElapsedTime(startTicks, nowTicks).TotalMilliseconds;
        }

        private long AddOuterDelayMs(long startTicks, int delayMs)
        {
            long freq = TimestampProviderForTests != null ? Stopwatch.Frequency : _timeProvider.TimestampFrequency;
            long deltaTicks = (long)Math.Ceiling(delayMs * (freq / 1000.0));
            return startTicks + deltaTicks;
        }

        public void RecordOuterArrival(int targetId, long timestamp)
        {
            if (_outerArrivalValid.Length == 0)
            {
                return;
            }
            _outerArrivalTicks[targetId] = timestamp;
            _outerArrivalValid[targetId] = true;
        }

        public bool HasUnfinishedOuterWork(int input)
        {
            if (_defers[input].HasPending ||
                _staged[input].IsDraining ||
                (_bEpsilon[input]?.HasData ?? false) ||
                (_hasExtraStagedDataForInput != null && _hasExtraStagedDataForInput(input)))
            {
                return true;
            }
            return _pendingSpillTasks != null && _pendingSpillTasks.Count > 0;
        }

        public bool IsOuterInputQuietExpired(int input, long nowTimestamp)
        {
            int maxMs = EffectiveNullableIdleFlushMs;
            if (maxMs <= 0 || _outerInputPlan == null || !_outerInputPlan.IsNullable(input) || !_outerArrivalValid[input])
            {
                return false;
            }
            if (GetOuterElapsedMs(_outerArrivalTicks[input], nowTimestamp) < maxMs)
            {
                return false;
            }
            return HasUnfinishedOuterWork(input);
        }

        public bool HasAnyExpiredOuterNullablePeer(int excludeTargetId, long nowTimestamp)
        {
            int maxMs = EffectiveNullableIdleFlushMs;
            if (maxMs <= 0 || _outerInputPlan == null)
            {
                return false;
            }
            var order = _outerInputPlan.PreferredOrder;
            for (int idx = 0; idx < order.Length; idx++)
            {
                int i = order[idx];
                if (i == excludeTargetId)
                {
                    continue;
                }
                if (IsOuterInputQuietExpired(i, nowTimestamp))
                {
                    return true;
                }
            }
            return false;
        }

        public long? GetEarliestOuterIdleDeadlineTimestamp()
        {
            if (_aborted)
            {
                return null;
            }
            int maxMs = EffectiveNullableIdleFlushMs;
            if (maxMs <= 0 || _outerInputPlan == null)
            {
                return null;
            }
            if (!_hasStagedData && _drainingCount == 0 && !HasAnyPendingTier2() && !HasExtraStagedData() &&
                (_pendingSpillTasks == null || _pendingSpillTasks.Count == 0))
            {
                return null;
            }
            long? earliest = null;
            for (int i = 0; i < _outerArrivalValid.Length; i++)
            {
                if (!_outerInputPlan.IsNullable(i) || !_outerArrivalValid[i])
                {
                    continue;
                }
                if (!HasUnfinishedOuterWork(i))
                {
                    continue;
                }
                long due = AddOuterDelayMs(_outerArrivalTicks[i], maxMs);
                if (earliest == null || due < earliest.Value)
                {
                    earliest = due;
                }
            }
            return earliest;
        }

        public bool CanMergeDirectOuterParticipant(int targetId, bool useSecondaries)
        {
            if (_drainingCount != 0 || _hasStagedData || (EffectiveStageEveryBatch && IsStagedEnabled))
            {
                return false;
            }
            if (_defers[targetId].Buffering || _defers[targetId].HasPending || EffectiveDeferEveryBatch)
            {
                return false;
            }
            if (_stagedActiveCount > 0 && _staged[targetId].Active)
            {
                return false;
            }
            if (useSecondaries)
            {
                if (HasExtraStagedData())
                {
                    return false;
                }
                if (_shouldCoalesceTier2ForPeer != null && IsStagedEnabled && EffectiveMaxPeerCoalesceMs > 0 && _shouldCoalesceTier2ForPeer(targetId))
                {
                    return false;
                }
            }
            return true;
        }

        public bool HasExpiredPeerCoalescedNonParticipant(bool[] participants)
        {
            if (_peerCoalescedCount == 0)
            {
                return false;
            }
            int maxMs = EffectiveMaxPeerCoalesceMs;
            for (int i = 0; i < _peerCoalesceStartTicks.Length; i++)
            {
                if (participants[i])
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

        public async IAsyncEnumerable<StreamEventBatch> FlushExpiredPeerCoalescedNonParticipantsAsync(bool[] participants)
        {
            if (_peerCoalescedCount == 0)
            {
                yield break;
            }
            int maxMs = EffectiveMaxPeerCoalesceMs;
            var order = _outerInputPlan!.PreferredOrder;
            for (int idx = 0; idx < order.Length; idx++)
            {
                int i = order[idx];
                if (participants[i] || i >= _peerCoalesceStartTicks.Length)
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
        }

        public bool TryRouteOuterSingle(
            int targetId,
            StreamEventBatch msg,
            long time,
            bool useSecondaries,
            [NotNullWhen(true)] out IAsyncEnumerable<StreamEventBatch>? routed)
        {
            _lastReceiveTime = time;
            long now = GetOuterTimestamp();
            bool nonEmpty = msg.Data.Weights.Count > 0;
            if (nonEmpty)
            {
                RecordOuterArrival(targetId, now);
            }
            int excludeId = nonEmpty ? targetId : -1;
            bool expiredNullable = HasAnyExpiredOuterNullablePeer(excludeId, now);
            bool expiredPeerCoalesce = useSecondaries && _peerCoalescedCount > 0 && HasExpiredCoalescedPeer(excludeId);
            if (expiredNullable || expiredPeerCoalesce)
            {
                routed = FlushExpiredPeersAndRouteOuterAsync(targetId, msg, time, useSecondaries, excludeId, now);
                return true;
            }
            return TryRouteOuterAdmittedCore(targetId, msg, time, useSecondaries, out routed);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool TryRouteOuterAdmittedCore(
            int targetId,
            StreamEventBatch msg,
            long time,
            bool useSecondaries,
            [NotNullWhen(true)] out IAsyncEnumerable<StreamEventBatch>? routed)
        {
            _lastReceiveTime = time;
            bool iterationsChecked = false;
            if (_hasStagedData || _drainingCount > 0 || HasAnyPendingTier2() || (useSecondaries && HasExtraStagedData()))
            {
                iterationsChecked = true;
                if (HasNonZeroIterations(msg.Data.Iterations))
                {
                    routed = FlushAllOuterAndProcessAsync(targetId, msg, time);
                    return true;
                }
            }
            if (_stagedActiveCount > 0 && _staged[targetId].Active)
            {
                bool nonZeroIter = !iterationsChecked && HasNonZeroIterations(msg.Data.Iterations);
                if (!nonZeroIter && _outerInputPlan!.IsNullable(targetId) && msg.Data.Weights.Count > 0)
                {
                    Interlocked.Increment(ref _outerNullableStagedBatches);
                }
                routed = StageBatch(targetId, msg, time, iterationsChecked: !nonZeroIter);
                return true;
            }
            if (EffectiveStageEveryBatch && IsStagedEnabled)
            {
                bool nonZeroIter = !iterationsChecked && HasNonZeroIterations(msg.Data.Iterations);
                if (!nonZeroIter && _outerInputPlan!.IsNullable(targetId) && msg.Data.Weights.Count > 0)
                {
                    Interlocked.Increment(ref _outerNullableStagedBatches);
                }
                routed = StageBatch(targetId, msg, time, iterationsChecked: !nonZeroIter);
                return true;
            }
            if (useSecondaries)
            {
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
            }
            else
            {
                if (_defers[targetId].Buffering || EffectiveDeferEveryBatch)
                {
                    routed = BufferBatch(targetId, msg);
                    return true;
                }
            }
            if (_drainingCount > 0)
            {
                routed = ProcessWithL1Lock(targetId, msg, time);
                return true;
            }
            routed = null;
            return false;
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushExpiredPeersAndRouteOuterAsync(
            int targetId,
            StreamEventBatch msg,
            long time,
            bool useSecondaries,
            int excludeTargetId,
            long nowTimestamp)
        {
            bool completed = false;
            try
            {
                if ((_hasStagedData || _drainingCount > 0 || HasAnyPendingTier2() || (useSecondaries && HasExtraStagedData())) &&
                    HasNonZeroIterations(msg.Data.Iterations))
                {
                    await foreach (var part in FlushAllOuterAndProcessAsync(targetId, msg, time))
                    {
                        yield return part;
                    }
                    completed = true;
                    yield break;
                }

                await foreach (var part in DrainExpiredOuterInputsAsync(nowTimestamp, excludeTargetId))
                {
                    yield return part;
                }

                if (useSecondaries && _peerCoalescedCount > 0)
                {
                    int maxMs = EffectiveMaxPeerCoalesceMs;
                    var order = _outerInputPlan!.PreferredOrder;
                    for (int idx = 0; idx < order.Length; idx++)
                    {
                        int i = order[idx];
                        if (i == excludeTargetId || i >= _peerCoalesceStartTicks.Length)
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
                }

                var next = TryRouteOuterAdmittedCore(targetId, msg, time, useSecondaries, out var routed)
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

        private async IAsyncEnumerable<StreamEventBatch> FlushAllOuterAndProcessAsync(int targetId, StreamEventBatch msg, long time)
        {
            bool completed = false;
            try
            {
                await foreach (var part in FlushAllOuterAsync(OuterDrainReason.CheckpointOrLocking))
                {
                    yield return part;
                }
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

        public async IAsyncEnumerable<StreamEventBatch> DrainExpiredOuterInputsAsync(long nowTimestamp, int excludeTargetId = -1)
        {
            if (_outerInputPlan == null)
            {
                yield break;
            }
            var order = _outerInputPlan.PreferredOrder;
            for (int idx = 0; idx < order.Length; idx++)
            {
                int i = order[idx];
                if (i == excludeTargetId)
                {
                    continue;
                }
                if (IsOuterInputQuietExpired(i, nowTimestamp))
                {
                    await foreach (var part in DrainOuterInputAsync(i, OuterDrainReason.QuietExpiry))
                    {
                        yield return part;
                    }
                }
            }
        }

        private bool HasAnyFaultedOuterDrainer()
        {
            for (int i = 0; i < _staged.Length; i++)
            {
                var t = _staged[i].DrainTask;
                if (t != null && t.IsCompleted && !t.IsCompletedSuccessfully)
                {
                    return true;
                }
            }
            return false;
        }

        public IAsyncEnumerable<StreamEventBatch> OnOuterInputWatermark(int targetId)
        {
            if (!_aborted && !HasAnyFaultedOuterDrainer() && !HasUnfinishedOuterWork(targetId)
                && (_drainingCount == 0 || _onInputWatermarkClearExtra == null))
            {
                bool ok = false;
                try
                {
                    _throwIfExtraFaultedForInput?.Invoke(targetId);
                    ClearIdlePrimaryBufferTempAllocationsForInput(targetId);
                    _onInputWatermarkClearExtra?.Invoke(targetId);
                    ClearEscalationForInput(targetId);
                    ok = true;
                }
                finally
                {
                    if (!ok)
                    {
                        _aborted = true;
                    }
                }
                return EmptyAsyncEnumerable<StreamEventBatch>.Instance;
            }
            return DrainOuterInputAsync(targetId, OuterDrainReason.InputWatermark);
        }

        public async IAsyncEnumerable<StreamEventBatch> DrainOuterInputAsync(int targetId, OuterDrainReason reason)
        {
            if (_aborted)
            {
                throw new InvalidOperationException("Staged drain was aborted before completion; operator must be restored before draining.");
            }
            long scopeToken = _outerWave != null ? _outerWave.BeginDrainScope(targetId) : 0;
            bool completed = false;
            try
            {
                await ThrowIfAnyDrainerFaulted();
                _throwIfExtraFaultedForInput?.Invoke(targetId);

                bool hasStagedOrDraining = (_bEpsilon[targetId]?.HasData ?? false) || _staged[targetId].IsDraining;
                if (hasStagedOrDraining)
                {
                    await foreach (var batch in FlushStaged(targetId))
                    {
                        yield return batch;
                    }
                    RefreshHasStagedData();
                }
                else
                {
                    ClearIdlePrimaryBufferTempAllocationsForInput(targetId);
                }

                if (_defers[targetId].HasPending)
                {
                    await foreach (var batch in FlushPendingSide(targetId))
                    {
                        yield return batch;
                    }
                }

                bool clearEscalation = reason == OuterDrainReason.InputWatermark || reason == OuterDrainReason.CombinedWatermark;
                await foreach (var batch in FlushExtraStagedDataForInputWithL1Lock(targetId, clearEscalation))
                {
                    yield return batch;
                }

                RefreshHasStagedData();
                if (clearEscalation)
                {
                    ClearEscalationForInput(targetId);
                }
                completed = true;
            }
            finally
            {
                _outerWave?.EndDrainScope(scopeToken);
                if (!completed)
                {
                    _aborted = true;
                }
            }
        }

        public IAsyncEnumerable<StreamEventBatch> FlushAllOuterAsync(OuterDrainReason reason)
        {
            if (!_aborted &&
                !HasAnyFaultedOuterDrainer() &&
                !_hasStagedData &&
                _drainingCount == 0 &&
                !HasAnyPendingTier2() &&
                !HasExtraStagedData() &&
                (_pendingSpillTasks == null || _pendingSpillTasks.Count == 0))
            {
                bool ok = false;
                try
                {
                    var order = _outerInputPlan!.PreferredOrder;
                    bool clearEscalation = reason == OuterDrainReason.InputWatermark || reason == OuterDrainReason.CombinedWatermark;
                    for (int idx = 0; idx < order.Length; idx++)
                    {
                        int id = order[idx];
                        _throwIfExtraFaultedForInput?.Invoke(id);
                        ClearIdlePrimaryBufferTempAllocationsForInput(id);
                        if (clearEscalation)
                        {
                            _onInputWatermarkClearExtra?.Invoke(id);
                            ClearEscalationForInput(id);
                        }
                    }
                    if (reason == OuterDrainReason.CombinedWatermark)
                    {
                        if (_peerCoalesceStartTicks.Length > 0)
                        {
                            Array.Clear(_peerCoalesceStartTicks);
                            _peerCoalescedCount = 0;
                            Interlocked.And(ref _secondaryExtensionFlags, ~FlagPeerCoalesced);
                        }
                        if (_onInputWatermarkClearExtra == null)
                        {
                            _onWatermarkClearExtra?.Invoke();
                        }
                    }
                    else if (reason == OuterDrainReason.CheckpointOrLocking)
                    {
                        if (_peerCoalesceStartTicks.Length > 0)
                        {
                            Array.Clear(_peerCoalesceStartTicks);
                            _peerCoalescedCount = 0;
                            Interlocked.And(ref _secondaryExtensionFlags, ~FlagPeerCoalesced);
                        }
                    }
                    ok = true;
                }
                finally
                {
                    if (!ok)
                    {
                        _aborted = true;
                    }
                }
                return EmptyAsyncEnumerable<StreamEventBatch>.Instance;
            }
            return FlushAllOuterSlowAsync(reason);
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushAllOuterSlowAsync(OuterDrainReason reason)
        {
            if (_aborted)
            {
                throw new InvalidOperationException("Staged drain was aborted before completion; operator must be restored before flushing.");
            }
            bool completed = false;
            try
            {
                var order = _outerInputPlan!.PreferredOrder;
                for (int idx = 0; idx < order.Length; idx++)
                {
                    int id = order[idx];
                    await foreach (var batch in DrainOuterInputAsync(id, reason))
                    {
                        yield return batch;
                    }
                }
                if (reason == OuterDrainReason.CombinedWatermark)
                {
                    if (_peerCoalesceStartTicks.Length > 0)
                    {
                        Array.Clear(_peerCoalesceStartTicks);
                        _peerCoalescedCount = 0;
                        Interlocked.And(ref _secondaryExtensionFlags, ~FlagPeerCoalesced);
                    }
                    if (_onInputWatermarkClearExtra == null)
                    {
                        _onWatermarkClearExtra?.Invoke();
                    }
                }
                else if (reason == OuterDrainReason.CheckpointOrLocking)
                {
                    if (_peerCoalesceStartTicks.Length > 0)
                    {
                        Array.Clear(_peerCoalesceStartTicks);
                        _peerCoalescedCount = 0;
                        Interlocked.And(ref _secondaryExtensionFlags, ~FlagPeerCoalesced);
                    }
                }
                if (_hasExtraStagedDataForInput == null && _flushExtraStagedDataAsync != null)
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

        public async IAsyncEnumerable<StreamEventBatch> FlushInputSecondariesOnlyOuterAsync(int targetId)
        {
            if (_aborted)
            {
                throw new InvalidOperationException("Staged drain was aborted before completion; operator must be restored.");
            }
            long scopeToken = 0;
            bool completed = false;
            try
            {
                _throwIfExtraFaultedForInput?.Invoke(targetId);
                if (_hasExtraStagedDataForInput == null || !_hasExtraStagedDataForInput(targetId))
                {
                    completed = true;
                    yield break;
                }
                scopeToken = _outerWave != null ? _outerWave.BeginDrainScope(targetId) : 0;
                await foreach (var part in FlushExtraStagedDataForInputWithL1Lock(targetId, clearEscalation: false))
                {
                    yield return part;
                }
                completed = true;
            }
            finally
            {
                _outerWave?.EndDrainScope(scopeToken);
                if (!completed)
                {
                    _aborted = true;
                }
            }
        }

        private void RefreshHasStagedData()
        {
            bool any = false;
            for (int i = 0; i < _bEpsilon.Length; i++)
            {
                var beps = _bEpsilon[i];
                if (beps != null && beps.HasData)
                {
                    any = true;
                    break;
                }
            }
            _hasStagedData = any;
        }

        private void ClearIdlePrimaryBufferTempAllocationsForInput(int targetId)
        {
            if (_aborted || (_pendingSpillTasks != null && _pendingSpillTasks.Count > 0))
            {
                return;
            }
            var beps = _bEpsilon[targetId];
            if (beps != null && !beps.HasData && !_staged[targetId].IsDraining)
            {
                beps.ClearIdleBufferTempAllocations();
            }
        }

        private void ClearEscalationForInput(int targetId)
        {
            _defers[targetId].ExitBuffering();
            if (_staged[targetId].Active)
            {
                _stagedActiveCount--;
            }
            _staged[targetId].ClearEscalation();
            if (targetId < _peerCoalesceStartTicks.Length && _peerCoalesceStartTicks[targetId] != 0)
            {
                _peerCoalesceStartTicks[targetId] = 0;
                _peerCoalescedCount--;
                if (_peerCoalescedCount == 0)
                {
                    Interlocked.And(ref _secondaryExtensionFlags, ~FlagPeerCoalesced);
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> FlushExtraStagedDataForInputWithL1Lock(int targetId, bool clearEscalation)
        {
            _throwIfExtraFaultedForInput?.Invoke(targetId);
            bool hasExtra = _hasExtraStagedDataForInput != null && _hasExtraStagedDataForInput(targetId);
            bool needClear = clearEscalation && _onInputWatermarkClearExtra != null;
            if (!hasExtra && !needClear)
            {
                yield break;
            }
            var ct = _abandonCts?.Token ?? CancellationToken.None;
            if (_drainingCount == 0)
            {
                if (hasExtra && _flushExtraStagedDataForInputAsync != null)
                {
                    await _flushExtraStagedDataForInputAsync(targetId, ct);
                }
                if (needClear)
                {
                    _onInputWatermarkClearExtra?.Invoke(targetId);
                }
                yield break;
            }

            var l1Lock = _l1Lock!;
            var token = _l1LockToken;
            token.Held = false;
            bool completed = false;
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
                _throwIfExtraFaultedForInput?.Invoke(targetId);
                if (_hasExtraStagedDataForInput != null && _hasExtraStagedDataForInput(targetId) && _flushExtraStagedDataForInputAsync != null)
                {
                    await _flushExtraStagedDataForInputAsync(targetId, ct);
                }
                if (needClear)
                {
                    _onInputWatermarkClearExtra?.Invoke(targetId);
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
                    token.Held = false;
                    l1Lock.Release();
                }
            }
        }

        internal Task ConsumeDrainChunksOuterForTestsAsync(
            int targetId,
            BEpsilonTreeStage beps,
            Channel<BEpsilonChunkResult> chunkChannel,
            ChannelWriter<StreamEventBatch> output,
            SemaphoreSlim l1Lock,
            CancellationToken ct)
            => ConsumeDrainChunksOuterAsync(targetId, beps, chunkChannel, output, l1Lock, ct);

        private async Task ConsumeDrainChunksOuterAsync(
            int targetId,
            BEpsilonTreeStage beps,
            Channel<BEpsilonChunkResult> chunkChannel,
            ChannelWriter<StreamEventBatch> output,
            SemaphoreSlim l1Lock,
            CancellationToken ct)
        {
            var scheduler = _outerWave!;
            bool holdingLock = false;
            bool hasReservedGroup = false;
            long groupToken = 0;
            long groupBytes = 0;
            try
            {
                while (true)
                {
                    if (!chunkChannel.Reader.TryRead(out var item))
                    {
                        bool hasNext;
                        if (!holdingLock && !hasReservedGroup)
                        {
                            scheduler.SetConsumerWaiting(targetId, true);
                            if (scheduler.VolatileOwner == targetId)
                            {
                                scheduler.TryReleaseIdleOwner(targetId, beps, chunkChannel.Reader);
                            }
                            try
                            {
                                hasNext = await chunkChannel.Reader.WaitToReadAsync(ct);
                            }
                            finally
                            {
                                scheduler.SetConsumerWaiting(targetId, false);
                            }
                        }
                        else
                        {
                            hasNext = await chunkChannel.Reader.WaitToReadAsync(ct);
                        }
                        if (!hasNext)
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
                        if (!item.LastGroupContinues)
                        {
                            if (holdingLock)
                            {
                                holdingLock = false;
                                l1Lock.Release();
                            }
                            if (hasReservedGroup)
                            {
                                long completedToken = groupToken;
                                long completedBytes = groupBytes;
                                hasReservedGroup = false;
                                groupToken = 0;
                                groupBytes = 0;
                                scheduler.CompleteWaveGroup(targetId, completedToken, completedBytes);
                            }
                        }
                        continue;
                    }

                    bool lastGroupContinues = item.LastGroupContinues;
                    var writer = new StagedDrainWriter(output, this, ct, lastGroupContinues);
                    try
                    {
                        if (!hasReservedGroup)
                        {
                            groupToken = await scheduler.AcquireWaveGroupAsync(targetId, ct);
                            hasReservedGroup = true;
                            groupBytes = 0;
                        }
                        if (!holdingLock)
                        {
                            await l1Lock.WaitAsync(ct);
                            holdingLock = true;
                        }
                        groupBytes += chunk.EventBatchData.GetByteSize() + (long)chunk.Count * sizeof(int);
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
                    if (!lastGroupContinues && hasReservedGroup)
                    {
                        long completedToken = groupToken;
                        long completedBytes = groupBytes;
                        hasReservedGroup = false;
                        groupToken = 0;
                        groupBytes = 0;
                        scheduler.CompleteWaveGroup(targetId, completedToken, completedBytes);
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
                if (hasReservedGroup)
                {
                    long cancelToken = groupToken;
                    hasReservedGroup = false;
                    groupToken = 0;
                    scheduler.CancelWaveGroup(targetId, cancelToken);
                }
                scheduler.ReleaseOnExit(targetId);
            }
        }

        private async Task DrainBEpsilonOuterAsync(
            int targetId,
            BEpsilonTreeStage beps,
            ChannelWriter<StreamEventBatch> output,
            SemaphoreSlim l1Lock,
            CancellationToken ct,
            CancellationToken abandonToken)
        {
            var scheduler = _outerWave!;
            bool isNullable = _outerInputPlan!.IsNullable(targetId);
            Exception? completionError = null;
            Channel<BEpsilonChunkResult>? chunkChannel = null;
            CancellationTokenSource? producerCts = null;
            Task? producerTask = null;
            try
            {
                chunkChannel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                producerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                Action onProducerParkedIdle = () =>
                {
                    if (scheduler.VolatileOwner == targetId)
                    {
                        scheduler.TryReleaseIdleOwner(targetId, beps, chunkChannel.Reader);
                    }
                };
                producerTask = Task.Factory.StartNew(
                    () => beps.RunContinuousElevatorProducerOuterAsync(
                        chunkChannel.Writer,
                        _allocator!,
                        drainIdleSubThreshold: isNullable,
                        onProducerParkedIdle: onProducerParkedIdle,
                        producerCts.Token,
                        incrementalInFlightRelease: true),
                    CancellationToken.None,
                    TaskCreationOptions.None,
                    _scheduler).Unwrap();
                await ConsumeDrainChunksOuterAsync(targetId, beps, chunkChannel, output, l1Lock, ct);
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
                        // Preserve primary cancellation error while ensuring producer task completes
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
                        // Preserve primary drain failure while ensuring producer task completes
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
    }
}
