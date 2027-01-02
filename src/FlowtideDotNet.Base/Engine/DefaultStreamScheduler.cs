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

using FlowtideDotNet.Base.Engine.Internal.StateMachine;
using FlowtideDotNet.Storage.Utils;
using Microsoft.Extensions.Logging;
using System.Collections.Concurrent;
using System.Reflection;

namespace FlowtideDotNet.Base.Engine
{
    /// <summary>
    /// The default <see cref="IStreamScheduler"/> implementation that dispatches trigger events
    /// to stream operators at configurable recurring intervals.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Scheduling is backed by a monotonic min-heap priority queue keyed on the next fire timestamp,
    /// together with a dictionary mapping each <c>(operatorName, triggerName)</c> pair to its active
    /// registration. When <see cref="Schedule"/> is called, the trigger's first fire time is set to
    /// <c>now + interval</c> on the scheduler's <see cref="TimeProvider"/> (unless the same trigger was
    /// removed with the same interval and has not been expired by a tick, in which case it keeps its
    /// previous due time so streams restarting faster than the interval still fire it) and any active
    /// tick loop is woken immediately if the new trigger is earlier than its current sleep target. On
    /// each <see cref="Tick"/> call, all entries due at or before the tick's monotonic snapshot are
    /// dequeued, re-enqueued at their next interval, and dispatched via the
    /// <see cref="IStreamTriggerCaller"/> supplied at <see cref="Initialize"/>.
    /// </para>
    /// <para>
    /// <see cref="Tick"/> is not called automatically; it must be driven externally. When using
    /// <see cref="DataflowStream.RunAsync"/>, <c>DistributedFlowtideStream</c>, or Orleans substream
    /// grains, an event-driven loop sleeps until the next trigger is due (and parks indefinitely with
    /// zero periodic wakeups when no triggers are scheduled), waking immediately on <see cref="Schedule"/>,
    /// <see cref="RemoveSchedule"/>, or cancellation. Custom <see cref="IStreamScheduler"/> implementations
    /// or hosting scenarios that call <see cref="DataflowStream.StartAsync"/> directly are responsible
    /// for driving <see cref="Tick"/> at the desired resolution.
    /// </para>
    /// <para>
    /// All public members are declared <see langword="virtual"/> so that derived classes can override
    /// individual scheduling behaviours without replacing the entire implementation. Subclasses that do
    /// not override <see cref="UsesAdaptiveTicking"/> are ticked at the fixed <c>10 ms</c> cadence so
    /// custom <see cref="Tick"/> overrides continue to run on schedule.
    /// </para>
    /// </remarks>
    public class DefaultStreamScheduler : IStreamScheduler
    {
        private sealed class ScheduleRegistration
        {
            public ScheduleRegistration(string operatorName, string triggerName, TimeSpan interval, long ownerGeneration)
            {
                OperatorName = operatorName;
                TriggerName = triggerName;
                Interval = interval;
                OwnerGeneration = ownerGeneration;
            }

            public string OperatorName { get; }
            public string TriggerName { get; }
            public TimeSpan Interval { get; }
            public long OwnerGeneration { get; }
            public long NextFireTimestamp { get; set; }
        }

        private static readonly ConcurrentDictionary<Type, bool> s_tickOverriddenCache = new ConcurrentDictionary<Type, bool>();
        private static readonly ConcurrentDictionary<Type, bool> s_removeScheduleOverriddenCache = new ConcurrentDictionary<Type, bool>();

        internal const int MinTickIntervalMs = 10;
        internal static readonly TimeSpan MaxTimerDueTime = TimerDelayHelper.MaxTimerDueTime;

        private readonly TimeProvider _timeProvider;
        private IStreamTriggerCaller? _streamTriggerCaller;
        private readonly Dictionary<(string OperatorName, string TriggerName), ScheduleRegistration> _existingSchedules;
        private readonly Dictionary<(string OperatorName, string TriggerName), (TimeSpan Interval, long DueTimestamp)> _removedDeadlines;
        private readonly PriorityQueue<ScheduleRegistration, long> _queue;
        private readonly List<CoalescedWakeSignal> _wakeSignals = new List<CoalescedWakeSignal>(1);
        private readonly object _lock = new object();

        // Ticks so far, tests pin the loops' pace on it.
        private long _ticks;

        // Deterministic wait observation for tests using FakeTimeProvider.
        private readonly LoopWaitObserver _waitObserver = new LoopWaitObserver();
        private long _lastArmedDelayTicks = Timeout.InfiniteTimeSpan.Ticks;

        internal long TicksForTests => Volatile.Read(ref _ticks);

        internal long LoopWaitCountForTests => _waitObserver.Count;

        internal TimeSpan LastArmedDelayForTests => TimeSpan.FromTicks(Volatile.Read(ref _lastArmedDelayTicks));

        internal int QueueCountForTests
        {
            get
            {
                lock (_lock)
                {
                    return _queue.Count;
                }
            }
        }

        /// <summary>
        /// Initializes a new instance of <see cref="DefaultStreamScheduler"/> with an empty schedule.
        /// </summary>
        public DefaultStreamScheduler()
            : this(TimeProvider.System)
        {
        }

        /// <summary>
        /// Initializes a new instance of <see cref="DefaultStreamScheduler"/> using the specified
        /// monotonic <see cref="TimeProvider"/>.
        /// </summary>
        /// <param name="timeProvider">The time provider used for monotonic scheduling and timer creation.</param>
        public DefaultStreamScheduler(TimeProvider timeProvider)
        {
            ArgumentNullException.ThrowIfNull(timeProvider);
            _timeProvider = timeProvider;
            _existingSchedules = new Dictionary<(string, string), ScheduleRegistration>();
            _removedDeadlines = new Dictionary<(string, string), (TimeSpan, long)>();
            _queue = new PriorityQueue<ScheduleRegistration, long>();
        }

        /// <summary>
        /// Indicates whether the built-in tick loop may sleep until the next scheduled trigger instead of
        /// polling at the fixed 10 ms cadence. Defaults to <see langword="true"/> only for the exact
        /// <see cref="DefaultStreamScheduler"/> type so subclasses overriding <see cref="Tick"/> keep
        /// running at the fixed cadence unless they opt in. Derived classes overriding this property
        /// should return a constant value for the lifetime of an instance.
        /// </summary>
        protected virtual bool UsesAdaptiveTicking => GetType() == typeof(DefaultStreamScheduler);

        /// <summary>
        /// Connects this scheduler to the stream engine, supplying the caller used to dispatch
        /// trigger events when their scheduled time arrives.
        /// </summary>
        /// <remarks>
        /// Called automatically by <c>StreamContext</c> immediately after the scheduler is assigned
        /// to the stream. Must be called before <see cref="Tick"/> can dispatch any triggers.
        /// </remarks>
        /// <param name="streamTriggerCaller">
        /// The <see cref="IStreamTriggerCaller"/> provided by the stream engine that routes trigger
        /// events to the appropriate operator vertices.
        /// </param>
        public virtual void Initialize(IStreamTriggerCaller streamTriggerCaller)
        {
            lock (_lock)
            {
                _streamTriggerCaller = streamTriggerCaller;
            }
        }

        /// <summary>
        /// Removes a previously registered trigger schedule so that it is no longer dispatched.
        /// </summary>
        /// <remarks>
        /// Removes the active registration, remembers its remaining due deadline in case it is
        /// scheduled again with the same interval before expiring on a tick, immediately discards
        /// the queue when no schedules remain, compacts stale queue entries when dead entries exceed
        /// live entries, and wakes any active tick loop when the next due deadline changed.
        /// </remarks>
        /// <param name="triggerName">The name of the trigger to remove.</param>
        /// <param name="operatorName">The name of the operator that owns the trigger.</param>
        /// <returns>A completed task.</returns>
        public virtual Task RemoveSchedule(string triggerName, string operatorName)
        {
            ArgumentNullException.ThrowIfNull(triggerName);
            ArgumentNullException.ThrowIfNull(operatorName);

            RemoveScheduleCore(triggerName, operatorName, expectedGeneration: 0);
            return Task.CompletedTask;
        }

        /// <summary>
        /// Removes a registration only when its <c>OwnerGeneration</c> matches <paramref name="expectedGeneration"/>,
        /// preventing a late cleanup from an invalidated run from deleting a successor run's live schedule.
        /// </summary>
        internal Task RemoveScheduleIfGeneration(string triggerName, string operatorName, long expectedGeneration)
        {
            ArgumentNullException.ThrowIfNull(triggerName);
            ArgumentNullException.ThrowIfNull(operatorName);

            RemoveScheduleCore(triggerName, operatorName, expectedGeneration);
            return Task.CompletedTask;
        }

        private void RemoveScheduleCore(string triggerName, string operatorName, long expectedGeneration)
        {
            CoalescedWakeSignal? singleSignal = null;
            CoalescedWakeSignal[]? multipleSignals = null;
            lock (_lock)
            {
                var key = (operatorName, triggerName);
                if (!_existingSchedules.TryGetValue(key, out var existing))
                {
                    return;
                }
                if (expectedGeneration != 0 && existing.OwnerGeneration != expectedGeneration)
                {
                    return;
                }

                PruneStaleHead_NoLock();
                var wasHead = _queue.TryPeek(out var head, out _) && ReferenceEquals(head, existing);

                _existingSchedules.Remove(key);
                if (expectedGeneration == 0)
                {
                    // Remember the due deadline so a stream restarting faster than the interval keeps its time.
                    _removedDeadlines[key] = (existing.Interval, existing.NextFireTimestamp);
                    if (_removedDeadlines.Count > Math.Max(16, _existingSchedules.Count * 2))
                    {
                        PruneExpiredRemovedDeadlines_NoLock(_timeProvider.GetTimestamp());
                    }
                }
                if (_existingSchedules.Count == 0)
                {
                    _queue.Clear();
                    _queue.TrimExcess();
                    SnapshotWakeSignals_NoLock(out singleSignal, out multipleSignals);
                }
                else
                {
                    PruneStaleHead_NoLock();
                    if (_queue.Count > Math.Max(16, _existingSchedules.Count * 2))
                    {
                        CompactQueue_NoLock();
                    }
                    if (wasHead)
                    {
                        SnapshotWakeSignals_NoLock(out singleSignal, out multipleSignals);
                    }
                }
            }

            WakeSignals(singleSignal, multipleSignals);
        }

        /// <summary>
        /// Registers a recurring trigger that will be dispatched at the specified interval.
        /// </summary>
        /// <remarks>
        /// The trigger is enqueued immediately with a first fire time of <c>now + interval</c> on the
        /// scheduler's monotonic <see cref="TimeProvider"/>. A removed trigger scheduled again with the
        /// same interval before its remembered deadline expires on a tick keeps its previous due time,
        /// so a stream that restarts more often than the interval still runs it. On each subsequent fire,
        /// it is automatically re-enqueued at <c>now + interval</c> from the moment it was dequeued. The
        /// pair <c>(operatorName, triggerName)</c> must be unique; registering a duplicate key throws
        /// <see cref="ArgumentException"/>. Non-positive intervals throw
        /// <see cref="ArgumentOutOfRangeException"/>.
        /// </remarks>
        /// <param name="triggerName">The name identifying the trigger within the operator.</param>
        /// <param name="operatorName">The name of the operator that owns the trigger.</param>
        /// <param name="interval">The positive recurring interval at which the trigger should fire.</param>
        /// <returns>A completed task.</returns>
        public virtual Task Schedule(string triggerName, string operatorName, TimeSpan interval)
        {
            ArgumentNullException.ThrowIfNull(triggerName);
            ArgumentNullException.ThrowIfNull(operatorName);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero);

            var ownerGeneration = StreamContext.AmbientRegistrationGeneration;
            var registration = new ScheduleRegistration(operatorName, triggerName, interval, ownerGeneration);
            CoalescedWakeSignal? singleSignal = null;
            CoalescedWakeSignal[]? multipleSignals = null;

            lock (_lock)
            {
                var key = (operatorName, triggerName);
                var hadExisting = _existingSchedules.TryGetValue(key, out var existing);
                if (hadExisting)
                {
                    if (ownerGeneration != 0 && existing!.OwnerGeneration != 0)
                    {
                        if (ownerGeneration < existing.OwnerGeneration)
                        {
                            // Stale late registration from an older run superseded by a newer run.
                            return Task.CompletedTask;
                        }
                        if (ownerGeneration == existing.OwnerGeneration)
                        {
                            // Same generation duplicate: preserve ArgumentException contract.
                            _existingSchedules.Add(key, registration);
                        }
                    }
                    else
                    {
                        // Direct caller duplicate: preserve ArgumentException contract.
                        _existingSchedules.Add(key, registration);
                    }
                }

                // Compute timestamp before mutating _existingSchedules so a throwing TimeProvider leaves state intact.
                var now = _timeProvider.GetTimestamp();
                var dueTimestamp = !hadExisting &&
                    _removedDeadlines.TryGetValue(key, out var remembered) &&
                    remembered.Interval == interval
                    ? remembered.DueTimestamp
                    : AddToTimestamp(now, interval);
                registration.NextFireTimestamp = dueTimestamp;

                _removedDeadlines.Remove(key);
                PruneStaleHead_NoLock();
                var hadHead = _queue.TryPeek(out var prevHead, out var prevHeadDue);
                var replacedHead = hadExisting && hadHead && ReferenceEquals(prevHead, existing);

                _existingSchedules[key] = registration;
                _queue.Enqueue(registration, dueTimestamp);
                if (hadExisting)
                {
                    PruneStaleHead_NoLock();
                    if (_queue.Count > Math.Max(16, _existingSchedules.Count * 2))
                    {
                        CompactQueue_NoLock();
                    }
                }

                if (!hadHead || replacedHead || dueTimestamp < prevHeadDue)
                {
                    SnapshotWakeSignals_NoLock(out singleSignal, out multipleSignals);
                }
            }

            WakeSignals(singleSignal, multipleSignals);
            return Task.CompletedTask;
        }

        /// <summary>
        /// Computes how long an event-driven loop should wait before the next trigger is due.
        /// Returns <see cref="Timeout.InfiniteTimeSpan"/> when no triggers are registered,
        /// <see cref="TimeSpan.Zero"/> when a trigger is already due, or the fixed 10 ms interval
        /// when <see cref="UsesAdaptiveTicking"/> is <see langword="false"/>.
        /// </summary>
        internal TimeSpan TimeToNextTick()
        {
            if (!UsesAdaptiveTicking)
            {
                return TimeSpan.FromMilliseconds(MinTickIntervalMs);
            }

            return TimeToNextAdaptiveTick();
        }

        private TimeSpan TimeToNextAdaptiveTick()
        {
            lock (_lock)
            {
                PruneStaleHead_NoLock();
                if (!_queue.TryPeek(out _, out var dueTimestamp))
                {
                    return Timeout.InfiniteTimeSpan;
                }
                return GetRemainingDelay(_timeProvider.GetTimestamp(), dueTimestamp);
            }
        }

        /// <summary>
        /// Checks the schedule queue and dispatches all triggers whose fire time has passed.
        /// </summary>
        /// <remarks>
        /// <para>
        /// A single monotonic timestamp is captured at the start of the tick so every trigger due at or
        /// before that instant is dispatched at most once per call. Each due trigger is dequeued,
        /// re-enqueued at <c>now + interval</c>, and dispatched via <see cref="IStreamTriggerCaller.CallTrigger(string, string, object?)"/>
        /// outside the scheduler lock. Removed schedules are silently discarded.
        /// </para>
        /// <para>
        /// This method must be called externally to advance the scheduler. When using
        /// <see cref="DataflowStream.RunAsync"/>, it is driven automatically by the event-driven tick loop.
        /// </para>
        /// </remarks>
        /// <returns>A task that completes when all overdue triggers for this tick have been dispatched.</returns>
        public virtual Task Tick()
        {
            return TickCore(CancellationToken.None);
        }

        internal Task TickCore(CancellationToken cancellationToken)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return Task.CompletedTask;
            }

            Interlocked.Increment(ref _ticks);
            var snapshotNow = _timeProvider.GetTimestamp();
            if (_removedDeadlines.Count > 0)
            {
                lock (_lock)
                {
                    if (_removedDeadlines.Count > 0)
                    {
                        PruneExpiredRemovedDeadlines_NoLock(snapshotNow);
                    }
                }
            }

            while (!cancellationToken.IsCancellationRequested)
            {
                if (!TryDequeueNextDue(snapshotNow, out var registration, out var caller))
                {
                    return Task.CompletedTask;
                }

                if (caller != null)
                {
                    var dispatchTask = DispatchTriggerAsync(caller, registration);
                    if (!dispatchTask.IsCompletedSuccessfully)
                    {
                        return ContinueTickCoreAsync(dispatchTask, snapshotNow, cancellationToken);
                    }
                }
            }

            return Task.CompletedTask;
        }

        private async Task ContinueTickCoreAsync(Task pendingDispatch, long snapshotNow, CancellationToken cancellationToken)
        {
            await pendingDispatch.ConfigureAwait(false);

            while (!cancellationToken.IsCancellationRequested)
            {
                if (!TryDequeueNextDue(snapshotNow, out var registration, out var caller))
                {
                    return;
                }

                if (caller != null)
                {
                    await DispatchTriggerAsync(caller, registration).ConfigureAwait(false);
                }
            }
        }

        private bool TryDequeueNextDue(long snapshotNow, out ScheduleRegistration registration, out IStreamTriggerCaller? caller)
        {
            lock (_lock)
            {
                while (_queue.TryPeek(out var candidate, out var dueTimestamp))
                {
                    if (!IsLiveRegistration_NoLock(candidate))
                    {
                        _queue.Dequeue();
                        continue;
                    }
                    if (dueTimestamp > snapshotNow)
                    {
                        break;
                    }
                    var currentNow = _timeProvider.GetTimestamp();
                    if (currentNow < snapshotNow)
                    {
                        currentNow = snapshotNow;
                    }
                    var nextDue = AddToTimestamp(currentNow, candidate.Interval);
                    candidate.NextFireTimestamp = nextDue;
                    _queue.Dequeue();
                    _queue.Enqueue(candidate, nextDue);
                    registration = candidate;
                    caller = _streamTriggerCaller;
                    return true;
                }
                registration = null!;
                caller = null;
                return false;
            }
        }

        private void PruneExpiredRemovedDeadlines_NoLock(long nowTimestamp)
        {
            foreach (var entry in _removedDeadlines)
            {
                if (entry.Value.DueTimestamp <= nowTimestamp)
                {
                    _removedDeadlines.Remove(entry.Key);
                }
            }
        }

        /// <summary>
        /// Drives this scheduler using a single-owner loop-local timer and coalesced wake signal.
        /// Sleeps with zero periodic wakeups when idle and wakes immediately on schedule changes or cancellation.
        /// </summary>
        internal async Task RunTickLoopAsync(CancellationToken cancellationToken, ILogger? logger = null, bool swallowTickExceptions = false)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return;
            }

            var adaptive = UsesAdaptiveTicking;
            var callVirtualTick = !adaptive || HasTickOverride(GetType());
            var wakeSignal = new CoalescedWakeSignal();
            using var cancelRegistration = cancellationToken.UnsafeRegister(
                static (state, ct) => ((CoalescedWakeSignal)state!).Cancel(ct),
                wakeSignal);

            // Fixed-cadence subclasses are ticked strictly by their 10 ms timer and must not be woken early by Schedule/RemoveSchedule.
            if (adaptive)
            {
                RegisterWakeSignal(wakeSignal);
            }
            try
            {
                using var timer = _timeProvider.CreateTimer(
                    static state => ((CoalescedWakeSignal)state!).Set(),
                    wakeSignal,
                    Timeout.InfiniteTimeSpan,
                    Timeout.InfiniteTimeSpan);

                var fixedInterval = TimeSpan.FromMilliseconds(MinTickIntervalMs);

                try
                {
                    while (!cancellationToken.IsCancellationRequested)
                    {
                        if (!adaptive)
                        {
                            wakeSignal.Reset();
                            timer.Change(fixedInterval, Timeout.InfiniteTimeSpan);
                            NotifyLoopWaiting(fixedInterval);
                            await wakeSignal.WaitAsync(cancellationToken).ConfigureAwait(false);
                            timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                            if (cancellationToken.IsCancellationRequested)
                            {
                                break;
                            }
                            await ExecuteLoopTickAsync(cancellationToken, logger, swallowTickExceptions, callVirtualTick: true).ConfigureAwait(false);
                            continue;
                        }

                        // Reset BEFORE inspecting the queue so any Schedule/RemoveSchedule after this point wakes the wait.
                        wakeSignal.Reset();
                        var delay = TimerDelayHelper.NormalizeTimerDueTime(_timeProvider, TimeToNextAdaptiveTick());
                        if (delay == Timeout.InfiniteTimeSpan || delay > TimeSpan.Zero)
                        {
                            timer.Change(delay, Timeout.InfiniteTimeSpan);
                            NotifyLoopWaiting(delay);
                            await wakeSignal.WaitAsync(cancellationToken).ConfigureAwait(false);
                            timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                            continue;
                        }

                        var ticksBefore = Volatile.Read(ref _ticks);
                        await ExecuteLoopTickAsync(cancellationToken, logger, swallowTickExceptions, callVirtualTick).ConfigureAwait(false);
                        if (callVirtualTick && Volatile.Read(ref _ticks) == ticksBefore && !cancellationToken.IsCancellationRequested)
                        {
                            // A virtual Tick() override deferred base.Tick() or threw before reaching TickCore;
                            // wait one fixed interval so a still-due head cannot busy-spin synchronously.
                            wakeSignal.Reset();
                            timer.Change(fixedInterval, Timeout.InfiniteTimeSpan);
                            NotifyLoopWaiting(fixedInterval);
                            await wakeSignal.WaitAsync(cancellationToken).ConfigureAwait(false);
                            timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                        }
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Clean shutdown requested by the owning loop session or host.
                }
            }
            finally
            {
                if (adaptive)
                {
                    UnregisterWakeSignal(wakeSignal);
                }
            }
        }

        internal Task<long> WaitForLoopWaitAsync(long afterCount)
        {
            return _waitObserver.WaitAsync(afterCount);
        }

        private void NotifyLoopWaiting(TimeSpan armedDelay)
        {
            Volatile.Write(ref _lastArmedDelayTicks, armedDelay.Ticks);
            _waitObserver.NotifyWaiting();
        }

        private static bool HasTickOverride(Type type)
        {
            if (type == typeof(DefaultStreamScheduler))
            {
                return false;
            }
            return s_tickOverriddenCache.GetOrAdd(type, static t =>
            {
                var method = t.GetMethod(nameof(Tick), BindingFlags.Instance | BindingFlags.Public, Type.EmptyTypes);
                return method != null && method.DeclaringType != typeof(DefaultStreamScheduler);
            });
        }

        internal static bool HasRemoveScheduleOverride(Type type)
        {
            if (type == typeof(DefaultStreamScheduler))
            {
                return false;
            }
            return s_removeScheduleOverriddenCache.GetOrAdd(type, static t =>
            {
                var map = t.GetInterfaceMap(typeof(IStreamScheduler));
                for (int i = 0; i < map.InterfaceMethods.Length; i++)
                {
                    if (map.InterfaceMethods[i].Name == nameof(IStreamScheduler.RemoveSchedule))
                    {
                        return map.TargetMethods[i].DeclaringType != typeof(DefaultStreamScheduler);
                    }
                }
                return true;
            });
        }

        private async Task ExecuteLoopTickAsync(CancellationToken cancellationToken, ILogger? logger, bool swallowTickExceptions, bool callVirtualTick)
        {
            try
            {
                if (callVirtualTick)
                {
                    await Tick().ConfigureAwait(false);
                }
                else
                {
                    await TickCore(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception e) when (swallowTickExceptions)
            {
                // A trigger dispatch can fail while a stream is failing over; the loop keeps running for the stream.
                logger?.LogDebug(e, "Trigger tick failed, retrying at the next scheduled interval.");
            }
        }

        private static Task DispatchTriggerAsync(IStreamTriggerCaller caller, ScheduleRegistration registration)
        {
            if (caller is StreamContext streamContext)
            {
                return streamContext.CallScheduledTrigger(registration.OperatorName, registration.TriggerName, state: null, registration.OwnerGeneration);
            }
            if (registration.OwnerGeneration != 0)
            {
                return DispatchThroughWrapperAsync(caller, registration);
            }
            return caller.CallTrigger(registration.OperatorName, registration.TriggerName, null);
        }

        private static async Task DispatchThroughWrapperAsync(IStreamTriggerCaller caller, ScheduleRegistration registration)
        {
            var previous = StreamContext.SwapAmbientDispatchGeneration(registration.OwnerGeneration);
            try
            {
                await caller.CallTrigger(registration.OperatorName, registration.TriggerName, null).ConfigureAwait(false);
            }
            finally
            {
                StreamContext.SwapAmbientDispatchGeneration(previous);
            }
        }

        private bool IsLiveRegistration_NoLock(ScheduleRegistration candidate)
        {
            return _existingSchedules.TryGetValue((candidate.OperatorName, candidate.TriggerName), out var current)
                && ReferenceEquals(current, candidate);
        }

        private void PruneStaleHead_NoLock()
        {
            while (_queue.TryPeek(out var candidate, out _) && !IsLiveRegistration_NoLock(candidate))
            {
                _queue.Dequeue();
            }
        }

        private void CompactQueue_NoLock()
        {
            var live = new List<(ScheduleRegistration Element, long Priority)>(_existingSchedules.Count);
            while (_queue.TryDequeue(out var candidate, out var priority))
            {
                if (IsLiveRegistration_NoLock(candidate))
                {
                    live.Add((candidate, priority));
                }
            }
            _queue.TrimExcess();
            _queue.EnqueueRange(live);
        }

        private long AddToTimestamp(long timestamp, TimeSpan delta)
        {
            if (delta <= TimeSpan.Zero)
            {
                return timestamp;
            }
            var freq = _timeProvider.TimestampFrequency;
            Int128 deltaTimestamps;
            if (freq == TimeSpan.TicksPerSecond)
            {
                deltaTimestamps = delta.Ticks;
            }
            else
            {
                // Exact ceiling division without signed long or IEEE-754 double overflow.
                Int128 numerator = (Int128)delta.Ticks * freq;
                deltaTimestamps = (numerator + (TimeSpan.TicksPerSecond - 1)) / TimeSpan.TicksPerSecond;
                if (deltaTimestamps < 1)
                {
                    deltaTimestamps = 1;
                }
            }
            Int128 due = (Int128)timestamp + deltaTimestamps;
            if (due >= long.MaxValue)
            {
                return long.MaxValue;
            }
            return (long)due;
        }

        private TimeSpan GetRemainingDelay(long nowTimestamp, long dueTimestamp)
        {
            if (dueTimestamp <= nowTimestamp)
            {
                return TimeSpan.Zero;
            }
            var freq = _timeProvider.TimestampFrequency;
            if (freq <= 0)
            {
                return TimeSpan.FromTicks(1);
            }
            Int128 diff = (Int128)dueTimestamp - nowTimestamp;
            if (freq == TimeSpan.TicksPerSecond)
            {
                return diff >= TimeSpan.MaxValue.Ticks
                    ? TimeSpan.MaxValue
                    : TimeSpan.FromTicks((long)diff);
            }
            // Ceiling division matches AddToTimestamp and prevents downward truncation on sub-tick clocks.
            Int128 ticks = (diff * TimeSpan.TicksPerSecond + (freq - 1)) / freq;
            if (ticks >= TimeSpan.MaxValue.Ticks)
            {
                return TimeSpan.MaxValue;
            }
            if (ticks <= 0)
            {
                return TimeSpan.FromTicks(1);
            }
            return TimeSpan.FromTicks((long)ticks);
        }

        private void RegisterWakeSignal(CoalescedWakeSignal signal)
        {
            lock (_lock)
            {
                _wakeSignals.Add(signal);
            }
        }

        private void UnregisterWakeSignal(CoalescedWakeSignal signal)
        {
            lock (_lock)
            {
                _wakeSignals.Remove(signal);
            }
        }

        private void SnapshotWakeSignals_NoLock(out CoalescedWakeSignal? singleSignal, out CoalescedWakeSignal[]? multipleSignals)
        {
            var count = _wakeSignals.Count;
            if (count == 0)
            {
                singleSignal = null;
                multipleSignals = null;
            }
            else if (count == 1)
            {
                singleSignal = _wakeSignals[0];
                multipleSignals = null;
            }
            else
            {
                singleSignal = null;
                multipleSignals = _wakeSignals.ToArray();
            }
        }

        private static void WakeSignals(CoalescedWakeSignal? singleSignal, CoalescedWakeSignal[]? multipleSignals)
        {
            if (singleSignal != null)
            {
                singleSignal.Set();
                return;
            }
            if (multipleSignals != null)
            {
                foreach (var signal in multipleSignals)
                {
                    signal.Set();
                }
            }
        }
    }
}
