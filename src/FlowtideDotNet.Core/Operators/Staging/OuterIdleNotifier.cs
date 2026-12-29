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
using FlowtideDotNet.Base.Vertices;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>Generation-bound coalesced idle trigger notifier for outer joins.</summary>
    internal sealed class OuterIdleNotifier
    {
        public const string IdleTriggerName = "__flowtide_outer_idle__";

        internal sealed class IdleNotification
        {
            public IdleNotification(Generation ownerGeneration, long notificationId)
            {
                OwnerGeneration = ownerGeneration;
                NotificationId = notificationId;
            }

            public Generation OwnerGeneration { get; }
            public long NotificationId { get; }
            public bool SendSettled;
            public bool Accepted;
            public bool HandlerStarted;
            public bool Acknowledged;
            public Task? SendFinished;
        }

        internal sealed class Generation
        {
            public Generation(long generationId, ControlTargetLease lease, CancellationTokenSource postingCts)
            {
                GenerationId = generationId;
                Lease = lease;
                PostingCts = postingCts;
            }

            public long GenerationId { get; }
            public ControlTargetLease Lease { get; }
            public CancellationTokenSource PostingCts { get; }
            public ITimer? Timer;
            public long? NextDueTimestamp;
            public long? ArmedDueTimestamp;
            public IdleNotification? Outstanding;
            public bool Stopping;
        }

        private readonly TimeProvider _timeProvider;
        private readonly Func<ControlTargetLease, TriggerEvent, CancellationToken, Task<bool>> _sendFunc;
        private readonly object _gate = new();
        private readonly List<Generation> _pendingJoinGenerations = new();

        private Generation? _current;
        private volatile bool _hasPendingWork;
        private long _nextGenerationId = 1;
        private long _nextNotificationId = 1;

        public OuterIdleNotifier(
            TimeProvider? timeProvider = null,
            Func<ControlTargetLease, TriggerEvent, CancellationToken, Task<bool>>? sendFunc = null)
        {
            _timeProvider = timeProvider ?? TimeProvider.System;
            _sendFunc = sendFunc ?? DefaultSendAsync;
        }

        public TimeProvider TimeProvider => _timeProvider;

        public bool HasPendingWork => _hasPendingWork;

        public bool AutonomousTimerEnabled { get; set; } = true;

        internal bool HasOutstandingNotificationForTests
        {
            get
            {
                lock (_gate)
                {
                    return _current?.Outstanding != null;
                }
            }
        }

        internal long? NextDueTimestampForTests
        {
            get
            {
                lock (_gate)
                {
                    return _current?.NextDueTimestamp;
                }
            }
        }

        private static Task<bool> DefaultSendAsync(ControlTargetLease lease, TriggerEvent ev, CancellationToken ct)
        {
            return lease.SendAsync(ev, ct);
        }

        public void Activate(ControlTargetLease? lease)
        {
            if (lease == null || !AutonomousTimerEnabled)
            {
                return;
            }
            var postingCts = CancellationTokenSource.CreateLinkedTokenSource(lease.BlockLifetimeToken);
            var gen = new Generation(_nextGenerationId++, lease, postingCts);
            gen.Timer = _timeProvider.CreateTimer(OnTimerCallback, gen, Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            CancellationTokenSource? oldCts = null;
            lock (_gate)
            {
                if (_current != null)
                {
                    var old = _current;
                    old.Stopping = true;
                    if (old.ArmedDueTimestamp != null)
                    {
                        old.Timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                        old.ArmedDueTimestamp = null;
                    }
                    _pendingJoinGenerations.Add(old);
                    oldCts = old.PostingCts;
                }
                _current = gen;
                _hasPendingWork = false;
            }
            if (oldCts != null)
            {
                try
                {
                    oldCts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // Expected if prior generation CTS was already disposed during teardown
                }
            }
        }

        public void InvalidateSynchronously()
        {
            CancellationTokenSource? toCancel = null;
            lock (_gate)
            {
                if (_current != null)
                {
                    var gen = _current;
                    _current = null;
                    gen.Stopping = true;
                    if (gen.ArmedDueTimestamp != null)
                    {
                        gen.Timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                        gen.ArmedDueTimestamp = null;
                    }
                    _pendingJoinGenerations.Add(gen);
                    toCancel = gen.PostingCts;
                }
            }
            if (toCancel != null)
            {
                try
                {
                    toCancel.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // Expected if generation CTS was already disposed during teardown
                }
            }
        }

        public async ValueTask StopAndJoinAllAsync()
        {
            List<Generation>? toJoin = null;
            lock (_gate)
            {
                if (_current != null)
                {
                    var gen = _current;
                    _current = null;
                    gen.Stopping = true;
                    if (gen.ArmedDueTimestamp != null)
                    {
                        gen.Timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                        gen.ArmedDueTimestamp = null;
                    }
                    _pendingJoinGenerations.Add(gen);
                }
                if (_pendingJoinGenerations.Count > 0)
                {
                    toJoin = new List<Generation>(_pendingJoinGenerations);
                    _pendingJoinGenerations.Clear();
                }
            }
            if (toJoin == null)
            {
                return;
            }
            for (int i = 0; i < toJoin.Count; i++)
            {
                var gen = toJoin[i];
                try
                {
                    gen.PostingCts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                    // Expected if generation CTS was already disposed during teardown
                }
                if (gen.Timer != null)
                {
                    await gen.Timer.DisposeAsync().ConfigureAwait(false);
                }
                Task? sendFinished;
                lock (_gate)
                {
                    sendFinished = gen.Outstanding?.SendFinished;
                }
                if (sendFinished != null)
                {
                    try
                    {
                        await sendFinished.ConfigureAwait(false);
                    }
                    catch
                    {
                        // Post completion errors are observed on OnSendResult
                    }
                }
                gen.PostingCts.Dispose();
            }
        }

        public void RequestArm(long? dueTimestamp)
        {
            if (dueTimestamp == null && !_hasPendingWork)
            {
                return;
            }
            IdleNotification? immediateNotif = null;
            TaskCompletionSource? immediateTcs = null;
            lock (_gate)
            {
                var gen = _current;
                if (gen == null || gen.Stopping)
                {
                    _hasPendingWork = false;
                    return;
                }
                gen.NextDueTimestamp = dueTimestamp;
                if (gen.Outstanding == null)
                {
                    ArmOrReserveLocked(gen, dueTimestamp, out immediateNotif, out immediateTcs);
                }
                _hasPendingWork = gen.NextDueTimestamp != null || gen.ArmedDueTimestamp != null || gen.Outstanding != null;
            }
            if (immediateNotif != null)
            {
                _ = PostNotificationAsync(immediateNotif, immediateTcs!);
            }
        }

        public bool TryBeginHandleTrigger(object? state, out IdleNotification? notification)
        {
            if (state is not IdleNotification notif)
            {
                notification = null;
                return false;
            }
            lock (_gate)
            {
                var gen = notif.OwnerGeneration;
                if (!ReferenceEquals(_current, gen) ||
                    gen.Stopping ||
                    !ReferenceEquals(gen.Outstanding, notif) ||
                    notif.HandlerStarted)
                {
                    notification = null;
                    return false;
                }
                notif.HandlerStarted = true;
                notification = notif;
                return true;
            }
        }

        public void AcknowledgeTrigger(IdleNotification notif, long? nextDueTimestamp)
        {
            IdleNotification? immediateNotif = null;
            TaskCompletionSource? immediateTcs = null;
            lock (_gate)
            {
                var gen = notif.OwnerGeneration;
                if (!ReferenceEquals(_current, gen) ||
                    gen.Stopping ||
                    !ReferenceEquals(gen.Outstanding, notif))
                {
                    return;
                }
                gen.NextDueTimestamp = nextDueTimestamp;
                notif.Acknowledged = true;
                FinishIfAcknowledgedLocked(gen, notif, out immediateNotif, out immediateTcs);
                _hasPendingWork = gen.NextDueTimestamp != null || gen.ArmedDueTimestamp != null || gen.Outstanding != null;
            }
            if (immediateNotif != null)
            {
                _ = PostNotificationAsync(immediateNotif, immediateTcs!);
            }
        }

        public void FailTrigger(IdleNotification notif)
        {
            lock (_gate)
            {
                var gen = notif.OwnerGeneration;
                if (ReferenceEquals(_current, gen))
                {
                    gen.Stopping = true;
                    gen.NextDueTimestamp = null;
                    _hasPendingWork = false;
                    if (gen.ArmedDueTimestamp != null)
                    {
                        gen.Timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                        gen.ArmedDueTimestamp = null;
                    }
                }
            }
        }

        private void OnTimerCallback(object? state)
        {
            var gen = (Generation)state!;
            IdleNotification notif;
            TaskCompletionSource sendFinishedTcs;
            lock (_gate)
            {
                gen.ArmedDueTimestamp = null;
                if (!ReferenceEquals(_current, gen) || gen.Stopping || gen.Outstanding != null)
                {
                    return;
                }
                if (gen.NextDueTimestamp == null)
                {
                    return;
                }
                long now = _timeProvider.GetTimestamp();
                long due = gen.NextDueTimestamp.Value;
                if (now < due)
                {
                    ArmTimerLocked(gen, due, now);
                    return;
                }
                notif = new IdleNotification(gen, _nextNotificationId++);
                sendFinishedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                notif.SendFinished = sendFinishedTcs.Task;
                gen.Outstanding = notif;
            }
            _ = PostNotificationAsync(notif, sendFinishedTcs);
        }

        private async Task PostNotificationAsync(IdleNotification notif, TaskCompletionSource sendFinishedTcs)
        {
            var gen = notif.OwnerGeneration;
            var triggerEvent = new TriggerEvent(IdleTriggerName, notif);
            bool accepted = false;
            Exception? error = null;
            try
            {
                accepted = await _sendFunc(gen.Lease, triggerEvent, gen.PostingCts.Token).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                error = ex;
            }
            try
            {
                OnSendResult(notif, accepted, error);
            }
            catch
            {
                // Contain fault-callback errors so fire-and-forget post tasks never fault unobserved
            }
            finally
            {
                sendFinishedTcs.TrySetResult();
            }
        }

        private void OnSendResult(IdleNotification notif, bool accepted, Exception? error)
        {
            ControlTargetLease? faultLease = null;
            Exception? faultEx = null;
            IdleNotification? immediateNotif = null;
            TaskCompletionSource? immediateTcs = null;
            lock (_gate)
            {
                var gen = notif.OwnerGeneration;
                if (!ReferenceEquals(_current, gen) || !ReferenceEquals(gen.Outstanding, notif))
                {
                    return;
                }
                notif.SendSettled = true;
                if (accepted && error == null)
                {
                    notif.Accepted = true;
                    FinishIfAcknowledgedLocked(gen, notif, out immediateNotif, out immediateTcs);
                    _hasPendingWork = gen.NextDueTimestamp != null || gen.ArmedDueTimestamp != null || gen.Outstanding != null;
                }
                else
                {
                    bool stoppingOrTerminal = gen.Stopping || gen.PostingCts.IsCancellationRequested || gen.Lease.IsStoppingOrTerminal;
                    gen.Stopping = true;
                    if (gen.ArmedDueTimestamp != null)
                    {
                        gen.Timer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                        gen.ArmedDueTimestamp = null;
                    }
                    if (!stoppingOrTerminal)
                    {
                        faultLease = gen.Lease;
                        faultEx = error ?? new InvalidOperationException("Outer-join idle notification was rejected by a live target.");
                    }
                }
            }
            if (immediateNotif != null)
            {
                _ = PostNotificationAsync(immediateNotif, immediateTcs!);
            }
            faultLease?.FaultCapturedLifetime(faultEx!);
        }

        private void FinishIfAcknowledgedLocked(
            Generation gen,
            IdleNotification notif,
            out IdleNotification? immediateNotif,
            out TaskCompletionSource? immediateTcs)
        {
            immediateNotif = null;
            immediateTcs = null;
            if (ReferenceEquals(_current, gen) &&
                !gen.Stopping &&
                ReferenceEquals(gen.Outstanding, notif) &&
                notif.SendSettled &&
                notif.Accepted &&
                notif.Acknowledged)
            {
                gen.Outstanding = null;
                ArmOrReserveLocked(gen, gen.NextDueTimestamp, out immediateNotif, out immediateTcs);
            }
        }

        private void ArmOrReserveLocked(
            Generation gen,
            long? dueTimestamp,
            out IdleNotification? immediateNotif,
            out TaskCompletionSource? immediateTcs)
        {
            immediateNotif = null;
            immediateTcs = null;
            if (gen.Timer == null)
            {
                return;
            }
            if (dueTimestamp == null)
            {
                if (gen.ArmedDueTimestamp != null)
                {
                    gen.Timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                    gen.ArmedDueTimestamp = null;
                }
                return;
            }
            long now = _timeProvider.GetTimestamp();
            if (dueTimestamp.Value <= now)
            {
                if (gen.ArmedDueTimestamp != null)
                {
                    gen.Timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                    gen.ArmedDueTimestamp = null;
                }
                immediateNotif = new IdleNotification(gen, _nextNotificationId++);
                immediateTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                immediateNotif.SendFinished = immediateTcs.Task;
                gen.Outstanding = immediateNotif;
                return;
            }
            // Only re-arm timer when disarmed or deadline moved earlier; a later deadline re-arms cleanly on fire
            if (gen.ArmedDueTimestamp == null || dueTimestamp.Value < gen.ArmedDueTimestamp.Value)
            {
                ArmTimerLocked(gen, dueTimestamp.Value, now);
            }
        }

        private void ArmTimerLocked(Generation gen, long dueTimestamp, long now)
        {
            if (gen.Timer == null)
            {
                return;
            }
            TimeSpan delay = _timeProvider.GetElapsedTime(now, dueTimestamp);
            if (delay <= TimeSpan.Zero)
            {
                delay = TimeSpan.FromTicks(1);
            }
            else if (delay > TimeSpan.FromDays(1))
            {
                delay = TimeSpan.FromDays(1);
            }
            gen.Timer.Change(delay, Timeout.InfiniteTimeSpan);
            gen.ArmedDueTimestamp = dueTimestamp;
        }
    }
}
