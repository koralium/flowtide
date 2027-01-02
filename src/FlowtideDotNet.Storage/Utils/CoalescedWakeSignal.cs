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
using System.Threading.Tasks.Sources;

namespace FlowtideDotNet.Storage.Utils
{
    /// <summary>
    /// Allocation-free, single-waiter coalesced wake signal backed by <see cref="ManualResetValueTaskSourceCore{TResult}"/>.
    /// The owning loop registers its <see cref="CancellationToken"/> once via <c>CancellationToken.UnsafeRegister</c>
    /// calling <see cref="Cancel"/>, avoiding per-wait <see cref="CancellationTokenRegistration"/> and Task allocations.
    /// </summary>
    internal sealed class CoalescedWakeSignal : IValueTaskSource
    {
        private readonly object _gate = new object();
        private ManualResetValueTaskSourceCore<bool> _core = new ManualResetValueTaskSourceCore<bool>
        {
            RunContinuationsAsynchronously = true
        };
        private bool _signaled;
        private bool _waiting;
        private bool _canceled;
        private CancellationToken _canceledToken;

        public void Set()
        {
            lock (_gate)
            {
                if (_waiting)
                {
                    _waiting = false;
                    _signaled = false;
                    _core.SetResult(true);
                    return;
                }
                _signaled = true;
            }
        }

        public void Reset()
        {
            lock (_gate)
            {
                Debug.Assert(!_waiting);
                _signaled = false;
            }
        }

        public void Cancel(CancellationToken cancellationToken)
        {
            lock (_gate)
            {
                _canceled = true;
                _canceledToken = cancellationToken;
                if (_waiting)
                {
                    _waiting = false;
                    _core.SetException(new OperationCanceledException(cancellationToken));
                }
            }
        }

        public ValueTask WaitAsync(CancellationToken cancellationToken)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return ValueTask.FromCanceled(cancellationToken);
            }

            lock (_gate)
            {
                if (_canceled || cancellationToken.IsCancellationRequested)
                {
                    var effectiveToken = cancellationToken.IsCancellationRequested ? cancellationToken : _canceledToken;
                    return effectiveToken.IsCancellationRequested
                        ? ValueTask.FromCanceled(effectiveToken)
                        : ValueTask.FromCanceled(new CancellationToken(canceled: true));
                }
                if (_signaled)
                {
                    _signaled = false;
                    return ValueTask.CompletedTask;
                }
                Debug.Assert(!_waiting);
                _core.Reset();
                _waiting = true;
                return new ValueTask(this, _core.Version);
            }
        }

        void IValueTaskSource.GetResult(short token)
        {
            _core.GetResult(token);
        }

        ValueTaskSourceStatus IValueTaskSource.GetStatus(short token)
        {
            return _core.GetStatus(token);
        }

        void IValueTaskSource.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
        {
            _core.OnCompleted(continuation, state, token, flags);
        }
    }

    /// <summary>
    /// Shared <see cref="ITimer"/> due-time normalization across scheduler and cache cleanup loops.
    /// </summary>
    internal static class TimerDelayHelper
    {
        // ITimer.Change rejects dueTime > uint.MaxValue - 2 ms (~49.7 days); clamp finite sleeps to 1 day and re-arm seamlessly.
        internal static readonly TimeSpan MaxTimerDueTime = TimeSpan.FromDays(1);

        internal static TimeSpan NormalizeTimerDueTime(TimeProvider timeProvider, TimeSpan delay)
        {
            if (delay == Timeout.InfiniteTimeSpan || delay <= TimeSpan.Zero)
            {
                return delay;
            }
            if (delay > MaxTimerDueTime)
            {
                delay = MaxTimerDueTime;
            }
            if (ReferenceEquals(timeProvider, TimeProvider.System))
            {
                // System.Threading.Timer truncates sub-millisecond due times downward; round up to whole ms so we do not wake early.
                var remTicks = delay.Ticks % TimeSpan.TicksPerMillisecond;
                if (remTicks != 0)
                {
                    delay = TimeSpan.FromTicks(delay.Ticks + (TimeSpan.TicksPerMillisecond - remTicks));
                }
            }
            return delay;
        }
    }

    /// <summary>
    /// Lock-free-fast-path wait-count observer for deterministic <c>FakeTimeProvider</c> tests.
    /// Production loops never take a monitor lock when no test observer is waiting.
    /// </summary>
    internal sealed class LoopWaitObserver
    {
        private readonly object _lock = new object();
        private long _count;
        private int _hasWaiters;
        private List<(long AfterCount, TaskCompletionSource<long> Tcs)>? _waiters;

        public long Count => Volatile.Read(ref _count);

        public void NotifyWaiting()
        {
            // Atomic full-barrier increment pairs with Interlocked.Exchange(ref _hasWaiters, 1) in WaitAsync (Dekker).
            var next = Interlocked.Increment(ref _count);
            if (Volatile.Read(ref _hasWaiters) == 0)
            {
                return;
            }
            SignalWaiters(next);
        }

        public Task<long> WaitAsync(long afterCount)
        {
            var current = Volatile.Read(ref _count);
            if (current > afterCount)
            {
                return Task.FromResult(current);
            }

            lock (_lock)
            {
                Interlocked.Exchange(ref _hasWaiters, 1);
                current = Volatile.Read(ref _count);
                if (current > afterCount)
                {
                    if (_waiters == null || _waiters.Count == 0)
                    {
                        Volatile.Write(ref _hasWaiters, 0);
                    }
                    return Task.FromResult(current);
                }
                var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
                (_waiters ??= new List<(long, TaskCompletionSource<long>)>()).Add((afterCount, tcs));
                return tcs.Task;
            }
        }

        private void SignalWaiters(long count)
        {
            List<TaskCompletionSource<long>>? toSignal = null;
            lock (_lock)
            {
                if (_waiters != null)
                {
                    for (int i = _waiters.Count - 1; i >= 0; i--)
                    {
                        if (count > _waiters[i].AfterCount)
                        {
                            (toSignal ??= new List<TaskCompletionSource<long>>()).Add(_waiters[i].Tcs);
                            _waiters.RemoveAt(i);
                        }
                    }
                    if (_waiters.Count == 0)
                    {
                        Volatile.Write(ref _hasWaiters, 0);
                    }
                }
                else
                {
                    Volatile.Write(ref _hasWaiters, 0);
                }
            }
            if (toSignal != null)
            {
                for (int i = 0; i < toSignal.Count; i++)
                {
                    toSignal[i].TrySetResult(count);
                }
            }
        }
    }
}
