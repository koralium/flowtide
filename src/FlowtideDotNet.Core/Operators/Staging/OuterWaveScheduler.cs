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

using System.Diagnostics;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Operators
{
    internal enum OuterWaveGrantKind : byte
    {
        None = 0,
        Urgent = 1,
        Overdue = 2,
        Relief = 3,
        Nullable = 4,
        Preserved = 5
    }

    /// <summary>Bounded-fairness 5-tier wave scheduler used exclusively by outer joins.</summary>
    internal sealed class OuterWaveScheduler
    {
        public const int OverdueQuantaThreshold = 4;

        private readonly OuterInputPlan _plan;
        private readonly Func<int, bool> _isInputHalfFull;
        private readonly Func<long> _getTimestamp;
        private readonly Func<long, double> _getElapsedMs;
        private readonly Func<int> _getWaveMinMs;
        private readonly Func<int> _getWaveMaxMs;
        private readonly Func<long> _getWaveMaxBytes;
        private readonly Func<int> _getOuterWaveMaxMs;
        private readonly Func<long> _getOuterWaveMaxBytes;
        private readonly Func<double> _getLastBarrierMs;

        private readonly object _waveLock = new();
        private readonly bool[] _ready;
        private readonly bool[] _hasReadyEpoch;
        private readonly long[] _readySinceQ;
        private readonly long[] _readyTicket;
        private readonly TaskCompletionSource<bool>?[] _waiterSignals;
        private readonly bool[] _consumerWaiting;
        private readonly bool[] _awaitingAcquire;

        private int _owner = -1;
        private OuterWaveGrantKind _grantKind = OuterWaveGrantKind.None;
        private int _reservedInput = -1;
        private long _reservedGroupToken;
        private long _nextGroupToken = 1;

        private int _urgentInput = -1;
        private long _urgentScopeToken;
        private long _nextScopeToken = 1;

        private long _completedNonUrgentQuanta;
        private long _nextReadyTicket = 1;
        private bool _grantStarted;
        private long _grantStartTicks;
        private long _grantBytes;
        private bool _grantProductive;

        private int _reliefCursor = -1;
        private int _nullableCursor = -1;
        private int _preservedCursor = -1;

        private long _waveSwitches;
        private long _waveLockAcquisitionsForTests;

        internal Action<int, long>? OnUrgentPublishedForTests;
        internal Action<int, OuterWaveGrantKind>? OnGrantSelectedForTests;

        public OuterWaveScheduler(
            OuterInputPlan plan,
            Func<int, bool> isInputHalfFull,
            Func<long> getTimestamp,
            Func<long, double> getElapsedMs,
            Func<int> getWaveMinMs,
            Func<int> getWaveMaxMs,
            Func<long> getWaveMaxBytes,
            Func<int> getOuterWaveMaxMs,
            Func<long> getOuterWaveMaxBytes,
            Func<double> getLastBarrierMs)
        {
            _plan = plan;
            _isInputHalfFull = isInputHalfFull;
            _getTimestamp = getTimestamp;
            _getElapsedMs = getElapsedMs;
            _getWaveMinMs = getWaveMinMs;
            _getWaveMaxMs = getWaveMaxMs;
            _getWaveMaxBytes = getWaveMaxBytes;
            _getOuterWaveMaxMs = getOuterWaveMaxMs;
            _getOuterWaveMaxBytes = getOuterWaveMaxBytes;
            _getLastBarrierMs = getLastBarrierMs;

            int n = plan.NullableMask.Length;
            _ready = new bool[n];
            _hasReadyEpoch = new bool[n];
            _readySinceQ = new long[n];
            _readyTicket = new long[n];
            _waiterSignals = new TaskCompletionSource<bool>?[n];
            _consumerWaiting = new bool[n];
            _awaitingAcquire = new bool[n];
        }

        public int VolatileOwner => Volatile.Read(ref _owner);

        public int VolatileUrgentInput => Volatile.Read(ref _urgentInput);

        public OuterWaveGrantKind CurrentGrantKindForTests
        {
            get
            {
                lock (_waveLock)
                {
                    return _grantKind;
                }
            }
        }

        public long CompletedNonUrgentQuantaForTests => Volatile.Read(ref _completedNonUrgentQuanta);

        public long WaveSwitches => Volatile.Read(ref _waveSwitches);

        public bool IsWaitingForTests(int input)
        {
            lock (_waveLock)
            {
                return _ready[input] && _owner != input;
            }
        }

        public long WaveLockAcquisitionsForTests => Volatile.Read(ref _waveLockAcquisitionsForTests);

        public void ResetWaveLockAcquisitionsForTests() => Interlocked.Exchange(ref _waveLockAcquisitionsForTests, 0);

        public void SetConsumerWaiting(int input, bool waiting)
        {
            Volatile.Write(ref _consumerWaiting[input], waiting);
        }

        public void Reset()
        {
            lock (_waveLock)
            {
                Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                Volatile.Write(ref _owner, -1);
                _grantKind = OuterWaveGrantKind.None;
                _reservedInput = -1;
                _reservedGroupToken = 0;
                Volatile.Write(ref _urgentInput, -1);
                _urgentScopeToken = 0;
                Volatile.Write(ref _completedNonUrgentQuanta, 0);
                Volatile.Write(ref _waveSwitches, 0);
                _nextReadyTicket = 1;
                _grantStarted = false;
                _grantStartTicks = 0;
                _grantBytes = 0;
                _grantProductive = false;
                _reliefCursor = -1;
                _nullableCursor = -1;
                _preservedCursor = -1;
                Array.Clear(_ready);
                Array.Clear(_hasReadyEpoch);
                Array.Clear(_readySinceQ);
                Array.Clear(_readyTicket);
                Array.Clear(_consumerWaiting);
                Array.Clear(_awaitingAcquire);
                for (int i = 0; i < _waiterSignals.Length; i++)
                {
                    var tcs = _waiterSignals[i];
                    _waiterSignals[i] = null;
                    tcs?.TrySetResult(true);
                }
            }
        }

        /// <summary>Publishes exclusive single-foreground urgency for one input and returns its scope token.</summary>
        public long BeginDrainScope(int input)
        {
            long token;
            lock (_waveLock)
            {
                Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                if (_urgentInput >= 0)
                {
                    throw new InvalidOperationException($"Concurrent foreground outer drain scope already active for input {_urgentInput}.");
                }
                token = _nextScopeToken++;
                Volatile.Write(ref _urgentInput, input);
                _urgentScopeToken = token;

                ReconcileConsumerWaitingLocked();
                if (_reservedInput < 0 && _ready[input])
                {
                    if (_owner != input || _grantKind != OuterWaveGrantKind.Urgent)
                    {
                        HandOffWaveLocked(_owner);
                    }
                }
            }
            OnUrgentPublishedForTests?.Invoke(input, token);
            return token;
        }

        public void EndDrainScope(long scopeToken)
        {
            if (scopeToken == 0)
            {
                return;
            }
            lock (_waveLock)
            {
                Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                if (_urgentScopeToken != scopeToken)
                {
                    return;
                }
                Volatile.Write(ref _urgentInput, -1);
                _urgentScopeToken = 0;
                if (_reservedInput < 0 && _owner >= 0 && _grantKind == OuterWaveGrantKind.Urgent)
                {
                    HandOffWaveLocked(_owner);
                }
            }
        }

        public async ValueTask<long> AcquireWaveGroupAsync(int input, CancellationToken ct)
        {
            while (true)
            {
                Task<bool> waitTask;
                lock (_waveLock)
                {
                    Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                    if (ct.IsCancellationRequested)
                    {
                        _awaitingAcquire[input] = false;
                        ClearReadyLocked(input);
                        _waiterSignals[input] = null;
                        if (_owner == input && _reservedInput < 0)
                        {
                            HandOffWaveLocked(input);
                        }
                        ct.ThrowIfCancellationRequested();
                    }
                    _awaitingAcquire[input] = true;
                    MarkReadyLocked(input);

                    if (_reservedInput < 0)
                    {
                        if (_owner < 0)
                        {
                            ReconcileConsumerWaitingLocked();
                            SelectAndAssignOwnerLocked(-1);
                        }
                        else if (_owner != input)
                        {
                            if (_urgentInput >= 0 && _ready[_urgentInput] && _owner != _urgentInput)
                            {
                                HandOffWaveLocked(_owner);
                            }
                            else if (_grantKind == OuterWaveGrantKind.Urgent && _owner != _urgentInput)
                            {
                                HandOffWaveLocked(_owner);
                            }
                            else if ((_grantKind == OuterWaveGrantKind.Nullable || _grantKind == OuterWaveGrantKind.Preserved) &&
                                     HasHigherPriorityOrdinaryCandidateLocked(_grantKind))
                            {
                                HandOffWaveLocked(_owner);
                            }
                        }
                        else if (_grantKind == OuterWaveGrantKind.Urgent && _owner != _urgentInput)
                        {
                            HandOffWaveLocked(_owner);
                        }
                    }

                    if (_owner == input && _reservedInput < 0)
                    {
                        _awaitingAcquire[input] = false;
                        if (!_grantStarted)
                        {
                            _grantStarted = true;
                            _hasReadyEpoch[input] = false;
                            _grantStartTicks = _getTimestamp();
                            _grantBytes = 0;
                            _grantProductive = false;
                        }
                        long token = _nextGroupToken++;
                        _reservedInput = input;
                        _reservedGroupToken = token;
                        return token;
                    }

                    var tcs = _waiterSignals[input];
                    if (tcs == null || tcs.Task.IsCompleted)
                    {
                        tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                        _waiterSignals[input] = tcs;
                    }
                    waitTask = tcs.Task;
                }

                try
                {
                    await waitTask.WaitAsync(ct).ConfigureAwait(false);
                }
                catch
                {
                    lock (_waveLock)
                    {
                        Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                        _awaitingAcquire[input] = false;
                        ClearReadyLocked(input);
                        _waiterSignals[input] = null;
                        if (_owner == input && _reservedInput < 0)
                        {
                            HandOffWaveLocked(input);
                        }
                    }
                    throw;
                }
            }
        }

        public void CompleteWaveGroup(int input, long groupToken, long accumulatedBytes)
        {
            lock (_waveLock)
            {
                Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                Debug.Assert(_owner == input && _reservedInput == input && _reservedGroupToken == groupToken);
                if (_reservedInput != input || _reservedGroupToken != groupToken)
                {
                    return;
                }
                _reservedInput = -1;
                _reservedGroupToken = 0;
                _grantBytes += accumulatedBytes;
                _grantProductive = true;
                RecordWaveBytesAndMaybeYieldLocked();
            }
        }

        public void CancelWaveGroup(int input, long groupToken)
        {
            lock (_waveLock)
            {
                Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                if (_reservedInput == input && _reservedGroupToken == groupToken)
                {
                    _reservedInput = -1;
                    _reservedGroupToken = 0;
                }
                ClearReadyLocked(input);
                if (_owner == input && _reservedInput < 0)
                {
                    HandOffWaveLocked(input);
                }
            }
        }

        public void TryReleaseIdleOwner(int input, BEpsilonTreeStage beps, ChannelReader<BEpsilonChunkResult> reader)
        {
            if (Volatile.Read(ref _owner) != input)
            {
                return;
            }
            lock (_waveLock)
            {
                Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                if (_owner == input &&
                    _reservedInput < 0 &&
                    beps.IsOuterProducerParkedIdle &&
                    reader.Count == 0 &&
                    Volatile.Read(ref _consumerWaiting[input]))
                {
                    ClearReadyLocked(input);
                    HandOffWaveLocked(input);
                }
            }
        }

        public void ReleaseOnExit(int input)
        {
            lock (_waveLock)
            {
                Interlocked.Increment(ref _waveLockAcquisitionsForTests);
                Volatile.Write(ref _consumerWaiting[input], false);
                _awaitingAcquire[input] = false;
                ClearReadyLocked(input);
                _waiterSignals[input] = null;
                if (_owner == input && _reservedInput < 0)
                {
                    HandOffWaveLocked(input);
                }
            }
        }

        private void MarkReadyLocked(int input)
        {
            _ready[input] = true;
            if (!_hasReadyEpoch[input] && !(_owner == input && _grantStarted))
            {
                _hasReadyEpoch[input] = true;
                _readySinceQ[input] = _completedNonUrgentQuanta;
                _readyTicket[input] = _nextReadyTicket++;
            }
        }

        private void ReconcileConsumerWaitingLocked()
        {
            for (int i = 0; i < _ready.Length; i++)
            {
                if (_ready[i] && !_awaitingAcquire[i] && Volatile.Read(ref _consumerWaiting[i]))
                {
                    ClearReadyLocked(i);
                }
            }
        }

        private void ClearReadyLocked(int input)
        {
            _ready[input] = false;
            _hasReadyEpoch[input] = false;
        }

        private void FinishGrantLocked()
        {
            if (_grantKind != OuterWaveGrantKind.None &&
                _grantKind != OuterWaveGrantKind.Urgent &&
                _grantProductive)
            {
                Volatile.Write(ref _completedNonUrgentQuanta, _completedNonUrgentQuanta + 1);
            }
            _grantStarted = false;
            _grantStartTicks = 0;
            _grantBytes = 0;
            _grantProductive = false;
        }

        private void RefreshReadinessIntervalsLocked()
        {
            for (int i = 0; i < _ready.Length; i++)
            {
                if (_ready[i] && !_hasReadyEpoch[i])
                {
                    _hasReadyEpoch[i] = true;
                    _readySinceQ[i] = _completedNonUrgentQuanta;
                    _readyTicket[i] = _nextReadyTicket++;
                }
            }
        }

        private void RecordWaveBytesAndMaybeYieldLocked()
        {
            if (_urgentInput >= 0 && _ready[_urgentInput] && _owner != _urgentInput)
            {
                HandOffWaveLocked(_owner);
                return;
            }
            if (_owner == _urgentInput)
            {
                _grantKind = OuterWaveGrantKind.Urgent;
                return;
            }
            if (_grantKind == OuterWaveGrantKind.Urgent)
            {
                // Urgent scope ended while reserved; reclassify without counting an ordinary quantum
                HandOffWaveLocked(_owner);
                return;
            }
            if (IsGrantBudgetReachedLocked())
            {
                HandOffWaveLocked(_owner);
                return;
            }
            if (_grantKind == OuterWaveGrantKind.Relief || _grantKind == OuterWaveGrantKind.Overdue)
            {
                // Protected grants retain priority across threshold changes until budget or urgent preemption
                return;
            }
            if (HasHigherPriorityOrdinaryCandidateLocked(_grantKind))
            {
                HandOffWaveLocked(_owner);
            }
        }

        private bool IsGrantBudgetReachedLocked()
        {
            double elapsedMs = _getElapsedMs(_grantStartTicks);
            if (_grantKind == OuterWaveGrantKind.Nullable)
            {
                int waveMinMs = _getWaveMinMs();
                int waveMaxMs = _getWaveMaxMs();
                double lastBarrierMs = _getLastBarrierMs();
                double targetWaveMs = Math.Clamp(Math.Max(waveMinMs, 4.0 * lastBarrierMs), waveMinMs, Math.Max(waveMinMs, waveMaxMs));
                return elapsedMs >= targetWaveMs || _grantBytes >= _getWaveMaxBytes();
            }
            int outerMaxMs = _getOuterWaveMaxMs();
            long outerMaxBytes = _getOuterWaveMaxBytes();
            return elapsedMs >= outerMaxMs || _grantBytes >= outerMaxBytes;
        }

        private bool HasHigherPriorityOrdinaryCandidateLocked(OuterWaveGrantKind currentKind)
        {
            for (int i = 0; i < _ready.Length; i++)
            {
                if (!_ready[i] || (!_awaitingAcquire[i] && Volatile.Read(ref _consumerWaiting[i])))
                {
                    continue;
                }
                if (_hasReadyEpoch[i] && (_completedNonUrgentQuanta - _readySinceQ[i]) >= OverdueQuantaThreshold)
                {
                    return true;
                }
                if (_isInputHalfFull(i))
                {
                    return true;
                }
                if (currentKind == OuterWaveGrantKind.Preserved && _plan.IsNullable(i))
                {
                    return true;
                }
            }
            return false;
        }

        private void HandOffWaveLocked(int previousOwner)
        {
            Debug.Assert(_reservedInput < 0);
            FinishGrantLocked();
            ReconcileConsumerWaitingLocked();
            RefreshReadinessIntervalsLocked();
            SelectAndAssignOwnerLocked(previousOwner);
            if (previousOwner >= 0 && _owner != previousOwner && !_awaitingAcquire[previousOwner])
            {
                ClearReadyLocked(previousOwner);
            }
        }

        private void SelectAndAssignOwnerLocked(int previousOwner)
        {
            (int chosen, OuterWaveGrantKind kind) = SelectOuterWaveOwnerLocked();
            Volatile.Write(ref _owner, chosen);
            _grantKind = kind;
            _grantStarted = false;
            _grantStartTicks = 0;
            _grantBytes = 0;
            _grantProductive = false;

            if (chosen >= 0)
            {
                if (previousOwner >= 0 && chosen != previousOwner)
                {
                    Interlocked.Increment(ref _waveSwitches);
                }
                OnGrantSelectedForTests?.Invoke(chosen, kind);
                var tcs = _waiterSignals[chosen];
                _waiterSignals[chosen] = null;
                tcs?.TrySetResult(true);
            }
        }

        private (int Input, OuterWaveGrantKind Kind) SelectOuterWaveOwnerLocked()
        {
            int n = _ready.Length;

            // 1. Current foreground-awaited urgent target
            if (_urgentInput >= 0 && _ready[_urgentInput])
            {
                return (_urgentInput, OuterWaveGrantKind.Urgent);
            }

            // 2. Oldest overdue waiter (Q - readySinceQ >= 4, oldest readySinceQ then oldest readyTicket)
            int overdueBest = -1;
            long overdueBestQ = long.MaxValue;
            long overdueBestTicket = long.MaxValue;
            for (int i = 0; i < n; i++)
            {
                if (!_ready[i] || !_hasReadyEpoch[i])
                {
                    continue;
                }
                if (_completedNonUrgentQuanta - _readySinceQ[i] >= OverdueQuantaThreshold)
                {
                    if (_readySinceQ[i] < overdueBestQ ||
                        (_readySinceQ[i] == overdueBestQ && _readyTicket[i] < overdueBestTicket))
                    {
                        overdueBest = i;
                        overdueBestQ = _readySinceQ[i];
                        overdueBestTicket = _readyTicket[i];
                    }
                }
            }
            if (overdueBest >= 0)
            {
                return (overdueBest, OuterWaveGrantKind.Overdue);
            }

            // 3. Round-robin relief across all half-full ready inputs
            for (int step = 1; step <= n; step++)
            {
                int idx = (_reliefCursor + step) % n;
                if (_ready[idx] && _isInputHalfFull(idx))
                {
                    _reliefCursor = idx;
                    return (idx, OuterWaveGrantKind.Relief);
                }
            }

            // 4. Round-robin nullable service
            for (int step = 1; step <= n; step++)
            {
                int idx = (_nullableCursor + step) % n;
                if (_ready[idx] && _plan.IsNullable(idx))
                {
                    _nullableCursor = idx;
                    return (idx, OuterWaveGrantKind.Nullable);
                }
            }

            // 5. Round-robin preserved service
            for (int step = 1; step <= n; step++)
            {
                int idx = (_preservedCursor + step) % n;
                if (_ready[idx] && !_plan.IsNullable(idx))
                {
                    _preservedCursor = idx;
                    return (idx, OuterWaveGrantKind.Preserved);
                }
            }

            return (-1, OuterWaveGrantKind.None);
        }
    }
}
