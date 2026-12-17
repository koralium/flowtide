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

namespace FlowtideDotNet.Core.Tests.Operators
{
    internal sealed class ManualTimeProvider : TimeProvider
    {
        private readonly object _lock = new();
        private readonly List<ManualTimer> _timers = new();
        private long _ticks;

        public ManualTimeProvider(long initialTicks = 0)
        {
            _ticks = initialTicks;
        }

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            lock (_lock)
            {
                return _ticks;
            }
        }

        public override DateTimeOffset GetUtcNow()
        {
            return new DateTimeOffset(DateTimeOffset.UnixEpoch.Ticks + GetTimestamp(), TimeSpan.Zero);
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(this, callback, state);
            timer.Change(dueTime, period);
            lock (_lock)
            {
                _timers.Add(timer);
            }
            return timer;
        }

        public void Advance(TimeSpan delta)
        {
            if (delta < TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(delta));
            }
            List<(ManualTimer Timer, TimerCallback Callback, object? State)>? toFire = null;
            lock (_lock)
            {
                _ticks += delta.Ticks;
                for (int i = 0; i < _timers.Count; i++)
                {
                    var t = _timers[i];
                    if (t.TryFireLocked(_ticks, out var cb, out var st))
                    {
                        t.BeginCallbackLocked();
                        (toFire ??= new List<(ManualTimer, TimerCallback, object?)>()).Add((t, cb, st));
                    }
                }
            }
            if (toFire != null)
            {
                for (int i = 0; i < toFire.Count; i++)
                {
                    var entry = toFire[i];
                    try
                    {
                        entry.Callback(entry.State);
                    }
                    finally
                    {
                        entry.Timer.EndCallback();
                    }
                }
            }
        }

        private void RemoveTimer(ManualTimer timer)
        {
            lock (_lock)
            {
                _timers.Remove(timer);
            }
        }

        private sealed class ManualTimer : ITimer
        {
            private readonly ManualTimeProvider _owner;
            private readonly TimerCallback _callback;
            private readonly object? _state;
            private long? _dueTicks;
            private long _periodTicks = Timeout.Infinite;
            private bool _disposed;
            private int _activeCallbacks;
            private TaskCompletionSource? _drainedTcs;

            public ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state)
            {
                _owner = owner;
                _callback = callback;
                _state = state;
            }

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                bool fireNow = false;
                lock (_owner._lock)
                {
                    if (_disposed)
                    {
                        return false;
                    }
                    if (dueTime == Timeout.InfiniteTimeSpan)
                    {
                        _dueTicks = null;
                        _periodTicks = Timeout.Infinite;
                        return true;
                    }
                    long now = _owner._ticks;
                    _dueTicks = now + Math.Max(0, dueTime.Ticks);
                    _periodTicks = period == Timeout.InfiniteTimeSpan ? Timeout.Infinite : Math.Max(0, period.Ticks);
                    if (_dueTicks.Value <= now)
                    {
                        fireNow = true;
                        _dueTicks = _periodTicks > 0 ? now + _periodTicks : null;
                        BeginCallbackLocked();
                    }
                }
                if (fireNow)
                {
                    ThreadPool.UnsafeQueueUserWorkItem(static s =>
                    {
                        var timer = (ManualTimer)s!;
                        try
                        {
                            timer._callback(timer._state);
                        }
                        finally
                        {
                            timer.EndCallback();
                        }
                    }, this);
                }
                return true;
            }

            public void BeginCallbackLocked()
            {
                _activeCallbacks++;
            }

            public void EndCallback()
            {
                TaskCompletionSource? toSignal = null;
                lock (_owner._lock)
                {
                    if (--_activeCallbacks == 0 && _disposed)
                    {
                        toSignal = _drainedTcs;
                    }
                }
                toSignal?.TrySetResult();
            }

            public bool TryFireLocked(long now, out TimerCallback callback, out object? state)
            {
                if (!_disposed && _dueTicks.HasValue && _dueTicks.Value <= now)
                {
                    _dueTicks = _periodTicks > 0 ? now + _periodTicks : null;
                    callback = _callback;
                    state = _state;
                    return true;
                }
                callback = null!;
                state = null;
                return false;
            }

            public void Dispose()
            {
                lock (_owner._lock)
                {
                    _disposed = true;
                    _dueTicks = null;
                }
                _owner.RemoveTimer(this);
            }

            public ValueTask DisposeAsync()
            {
                Task? waitTask = null;
                lock (_owner._lock)
                {
                    _disposed = true;
                    _dueTicks = null;
                    if (_activeCallbacks > 0)
                    {
                        _drainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        waitTask = _drainedTcs.Task;
                    }
                }
                _owner.RemoveTimer(this);
                return waitTask != null ? new ValueTask(waitTask) : ValueTask.CompletedTask;
            }
        }
    }
}
