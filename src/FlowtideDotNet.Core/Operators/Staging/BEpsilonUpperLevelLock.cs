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

using FlowtideDotNet.Storage.Tree.Internal;
using System.Diagnostics;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>
    /// Async, non-thread-affine, writer-preferring reader/writer lock over a B+ tree's upper internal levels
    /// (every internal level above the lowest one, plus root/depth metadata).
    ///
    /// Root-flush routing takes it as a reader and can run while the drainer writes leaves under the coordinator's
    /// l1Lock. The drainer takes it as the writer only around its split/merge phase. Lock order is always
    /// l1Lock before the upper lock, and readers never acquire l1Lock while holding it.
    /// </summary>
    internal sealed class BEpsilonUpperLevelLock : IBPlusTreeUpperLevelGuard
    {
        private readonly object _gate = new();
        private readonly Queue<TaskCompletionSource> _readerWaiters = new();
        private readonly Queue<TaskCompletionSource> _writerWaiters = new();
        private int _readers;
        private bool _writerHeld;
        private int _writersWaiting;

        private long _readAcquisitions;
        private long _readContended;
        private long _readWaitTicks;
        private long _writeAcquisitions;
        private long _writeContended;
        private long _writeWaitTicks;

        internal long ReadAcquisitions => Interlocked.Read(ref _readAcquisitions);
        internal long ReadContended => Interlocked.Read(ref _readContended);
        internal double ReadWaitMs => Stopwatch.GetElapsedTime(0, Interlocked.Read(ref _readWaitTicks)).TotalMilliseconds;
        internal long WriteAcquisitions => Interlocked.Read(ref _writeAcquisitions);
        internal long WriteContended => Interlocked.Read(ref _writeContended);
        internal double WriteWaitMs => Stopwatch.GetElapsedTime(0, Interlocked.Read(ref _writeWaitTicks)).TotalMilliseconds;

        internal int ActiveReadersForTests
        {
            get
            {
                lock (_gate)
                {
                    return _readers;
                }
            }
        }

        internal bool WriterHeldForTests
        {
            get
            {
                lock (_gate)
                {
                    return _writerHeld;
                }
            }
        }

        internal int WritersWaitingForTests
        {
            get
            {
                lock (_gate)
                {
                    return _writersWaiting;
                }
            }
        }

        public ValueTask EnterReadAsync(CancellationToken ct = default)
        {
            ct.ThrowIfCancellationRequested();
            TaskCompletionSource tcs;
            lock (_gate)
            {
                if (!_writerHeld && _writersWaiting == 0)
                {
                    _readers++;
                    Interlocked.Increment(ref _readAcquisitions);
                    return ValueTask.CompletedTask;
                }
                tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _readerWaiters.Enqueue(tcs);
                Interlocked.Increment(ref _readContended);
            }
            return WaitAsync(tcs, isWriter: false, ct);
        }

        public void ExitRead()
        {
            lock (_gate)
            {
                Debug.Assert(_readers > 0);
                _readers--;
                if (_readers == 0)
                {
                    TryGrantLocked();
                }
            }
        }

        public ValueTask EnterUpperWriteAsync()
        {
            TaskCompletionSource tcs;
            lock (_gate)
            {
                if (!_writerHeld && _readers == 0)
                {
                    _writerHeld = true;
                    Interlocked.Increment(ref _writeAcquisitions);
                    BEpsilonStats.Increment(ref BEpsilonStats.UpperLockWriteAcquisitions);
                    return ValueTask.CompletedTask;
                }
                tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _writerWaiters.Enqueue(tcs);
                _writersWaiting++;
                Interlocked.Increment(ref _writeContended);
            }
            return WaitAsync(tcs, isWriter: true, CancellationToken.None);
        }

        public void ExitUpperWrite()
        {
            lock (_gate)
            {
                Debug.Assert(_writerHeld);
                _writerHeld = false;
                TryGrantLocked();
            }
        }

        private async ValueTask WaitAsync(TaskCompletionSource tcs, bool isWriter, CancellationToken ct)
        {
            long start = Stopwatch.GetTimestamp();
            CancellationTokenRegistration reg = default;
            if (ct.CanBeCanceled)
            {
                reg = ct.Register(static state =>
                {
                    var (self, waiter, writer) = ((BEpsilonUpperLevelLock, TaskCompletionSource, bool))state!;
                    self.CancelWaiter(waiter, writer);
                }, (this, tcs, isWriter));
            }
            try
            {
                await tcs.Task.ConfigureAwait(false);
            }
            finally
            {
                reg.Dispose();
                long waited = Stopwatch.GetTimestamp() - start;
                if (isWriter)
                {
                    Interlocked.Add(ref _writeWaitTicks, waited);
                    BEpsilonStats.Add(ref BEpsilonStats.UpperLockWriteWaitTicks, waited);
                }
                else
                {
                    Interlocked.Add(ref _readWaitTicks, waited);
                    BEpsilonStats.Add(ref BEpsilonStats.UpperLockReadWaitTicks, waited);
                }
            }
            if (isWriter)
            {
                Interlocked.Increment(ref _writeAcquisitions);
                BEpsilonStats.Increment(ref BEpsilonStats.UpperLockWriteAcquisitions);
            }
            else
            {
                Interlocked.Increment(ref _readAcquisitions);
            }
        }

        private void CancelWaiter(TaskCompletionSource tcs, bool isWriter)
        {
            lock (_gate)
            {
                // A waiter that was already granted keeps its slot; the caller releases it normally.
                if (tcs.Task.IsCompleted)
                {
                    return;
                }
                tcs.TrySetCanceled();
                if (isWriter)
                {
                    _writersWaiting--;
                }
                TryGrantLocked();
            }
        }

        private void TryGrantLocked()
        {
            if (_writerHeld)
            {
                return;
            }
            if (_writersWaiting > 0)
            {
                if (_readers != 0)
                {
                    return;
                }
                while (_writerWaiters.Count > 0)
                {
                    var w = _writerWaiters.Dequeue();
                    if (w.Task.IsCompleted)
                    {
                        continue;
                    }
                    _writersWaiting--;
                    _writerHeld = true;
                    w.TrySetResult();
                    return;
                }
            }
            while (_readerWaiters.Count > 0)
            {
                var r = _readerWaiters.Dequeue();
                if (r.Task.IsCompleted)
                {
                    continue;
                }
                _readers++;
                r.TrySetResult();
            }
        }
    }
}
