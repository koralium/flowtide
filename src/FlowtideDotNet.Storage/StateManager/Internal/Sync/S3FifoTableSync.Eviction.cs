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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Utils;
using Microsoft.Extensions.Logging;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.StateManager.Internal.Sync
{
    // The background cleanup pass, victim selection and the ghost queue.
    internal partial class S3FifoTableSync
    {
        // Isolated on distinct 64-byte cache lines so background sleep state never false-shares with m_count or hit counters.
        [StructLayout(LayoutKind.Explicit, Size = 256)]
        private struct PaddedSleepState
        {
            // 0 = active pace (producers do one read-only check and skip waking), 1 = sleeping/backed-off/parked.
            [FieldOffset(64)]
            public int Sleeping;

            // Monotonic wake generation bumped by WakeCleanupTask; Dekker-checked after Sleeping = 1.
            [FieldOffset(128)]
            public long WakeGeneration;

            // Monotonic sequence bumped on existing-key AddCore updates; Dekker-checked after Sleeping = 1.
            [FieldOffset(192)]
            public long UpdateSequence;
        }

        private static readonly TimeSpan ActiveCleanupInterval = TimeSpan.FromMilliseconds(CleanupIntervalMs);
        private static readonly TimeSpan QuietBeforeRestDelay = TimeSpan.FromSeconds(1);
        private static readonly TimeSpan IdleDeepCleanDelay = TimeSpan.FromSeconds(10);
        private static readonly TimeSpan IdleDeepCleanMaxRetryDelay = TimeSpan.FromSeconds(60);
        private static readonly TimeSpan MemoryCheckInterval = TimeSpan.FromSeconds(1);
        private static readonly TimeSpan HeldBackOffInitialDelay = TimeSpan.FromMilliseconds(20);
        private static readonly TimeSpan HeldBackOffMaxDelay = TimeSpan.FromMilliseconds(1000);

        private readonly CoalescedWakeSignal m_wakeSignal = new CoalescedWakeSignal();
        private PaddedSleepState m_sleepState;
        private long m_lastWakeTimestamp;
        private int m_activeWaiters;

        // Single-owner cleanup loop state (only written by the cleanup loop / stopped-table test passes).
        private long m_lastActivityTimestamp;
        private long m_lastHitChangeTimestamp;
        private long m_lastPassTimestamp;
        private long m_lastObservedSequence;
        private long m_lastObservedWakeGen;
        private long m_lastObservedUpdateSequence;
        private bool m_idleDeepCleanDone;
        private TimeSpan m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
        private TimeSpan m_heldBackOffDelay;
        private long m_plannedDelayTicks = TimeSpan.FromMilliseconds(CleanupIntervalMs).Ticks;

        // Deterministic wait observation for tests using FakeTimeProvider.
        private readonly LoopWaitObserver m_waitObserver = new LoopWaitObserver();
        private long m_cleanupPassCount;

        internal bool IsRestingForTests => Volatile.Read(ref m_sleepState.Sleeping) != 0;

        internal TimeSpan PlannedCleanupDelayForTests => TimeSpan.FromTicks(Volatile.Read(ref m_plannedDelayTicks));

        internal TimeSpan HeldBackOffDelayForTests => m_heldBackOffDelay;

        internal long CleanupWaitCountForTests => m_waitObserver.Count;

        internal long CleanupPassCountForTests => Volatile.Read(ref m_cleanupPassCount);

        internal Task<long> WaitForCleanupWaitAsync(long afterCount)
        {
            return m_waitObserver.WaitAsync(afterCount);
        }

        private void NotifyCleanupLoopWaiting()
        {
            m_waitObserver.NotifyWaiting();
        }

        private void StartCleanupTask()
        {
            var task = Task.Run(CleanupTask)
                .ContinueWith((completed) =>
                {
                    if (m_cleanupTokenSource.IsCancellationRequested)
                    {
                        // Do not start a new task if we are cancelled
                        return;
                    }
                    if (completed.IsFaulted)
                    {
                        logger.ExceptionInLruTableCleanup(completed.Exception, m_streamName);
                    }
                    else
                    {
                        logger.CleanupTaskClosedWithoutError(m_streamName);
                    }
                    if (!completed.IsCompletedSuccessfully)
                    {
                        StartCleanupTask();
                    }
                }, CancellationToken.None, TaskContinuationOptions.None, TaskScheduler.Default);
            Volatile.Write(ref m_cleanupTask, task);
        }

        private async Task CleanupTask()
        {
            var token = m_cleanupTokenSource.Token;
            using var cancelRegistration = token.UnsafeRegister(
                static (state, ct) => ((CoalescedWakeSignal)state!).Cancel(ct),
                m_wakeSignal);

            // Single-owner loop-local ITimer: never mutated from any other thread.
            using var timer = m_timeProvider.CreateTimer(
                static state => ((CoalescedWakeSignal)state!).Set(),
                m_wakeSignal,
                Timeout.InfiniteTimeSpan,
                Timeout.InfiniteTimeSpan);

            // A fresh or restarted loop always starts active, never resting, backed off, or deep-clean-parked.
            ResetLoopStateOnStart();

            while (true)
            {
                token.ThrowIfCancellationRequested();

                var delay = TimeSpan.FromTicks(Volatile.Read(ref m_plannedDelayTicks));
                if ((delay == Timeout.InfiniteTimeSpan || delay > TimeSpan.Zero) &&
                    TryPrepareCleanupWait(timer, delay, out var isSleepingWait))
                {
                    // Await directly inside CleanupTask's once-boxed state machine so active 10 ms waits
                    // allocate zero bytes per pass (no per-wait async Task wrapper allocation).
                    try
                    {
                        await m_wakeSignal.WaitAsync(token).ConfigureAwait(false);
                    }
                    finally
                    {
                        timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                    }

                    if (TryPreparePacedActiveWait(timer, isSleepingWait, token))
                    {
                        try
                        {
                            await m_wakeSignal.WaitAsync(token).ConfigureAwait(false);
                        }
                        finally
                        {
                            timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
                        }
                    }
                }

                token.ThrowIfCancellationRequested();

                // Acquire outside the try, a failed wait must not release.
                await _fullLock.WaitAsync(token).ConfigureAwait(false);
                try
                {
                    await RunCleanupPassCore().ConfigureAwait(false);
                }
                finally
                {
                    _fullLock.Release();
                }
            }
        }

        private void ResetLoopStateOnStart()
        {
            var now = m_timeProvider.GetTimestamp();
            m_lastActivityTimestamp = now;
            m_lastHitChangeTimestamp = now;
            m_lastPassTimestamp = now;
            m_idleDeepCleanDone = false;
            m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
            m_heldBackOffDelay = TimeSpan.Zero;
            Volatile.Write(ref m_plannedDelayTicks, ActiveCleanupInterval.Ticks);
            Interlocked.Exchange(ref m_sleepState.Sleeping, 0);
        }

        internal bool TryPrepareCleanupWait(ITimer timer, TimeSpan delay, out bool isSleepingWait)
        {
            isSleepingWait = delay == Timeout.InfiniteTimeSpan || delay > ActiveCleanupInterval;
            var activeDelay = delay;

            m_wakeSignal.Reset();

            if (isSleepingWait)
            {
                // Dekker fence: publish Sleeping = 1 (full fence), then re-check all producer signals
                // against the end-of-pass snapshots so no Add/Update/Wait/Delete wakeup can be lost.
                Interlocked.Exchange(ref m_sleepState.Sleeping, 1);
                if (HasPendingWakeSinceLastPass())
                {
                    Interlocked.Exchange(ref m_sleepState.Sleeping, 0);
                    if (Volatile.Read(ref m_activeWaiters) > 0)
                    {
                        return false;
                    }
                    var elapsedSincePass = GetElapsedSince(m_lastPassTimestamp, m_timeProvider.GetTimestamp());
                    if (elapsedSincePass >= ActiveCleanupInterval)
                    {
                        return false;
                    }
                    activeDelay = ActiveCleanupInterval - elapsedSincePass;
                    isSleepingWait = false;
                }
            }
            else if (Volatile.Read(ref m_sleepState.Sleeping) != 0)
            {
                Interlocked.Exchange(ref m_sleepState.Sleeping, 0);
            }

            timer.Change(TimerDelayHelper.NormalizeTimerDueTime(m_timeProvider, activeDelay), Timeout.InfiniteTimeSpan);
            NotifyCleanupLoopWaiting();
            return true;
        }

        /// <summary>
        /// If a held-backed-off sleep was woken early by producer Adds/Updates before ActiveCleanupInterval
        /// elapsed since the last pass (and no Wait() caller is blocked), arms the timer for the remaining
        /// active interval so steady Adds into an all-held cache cannot drive unpaced 0 ms eviction passes.
        /// </summary>
        private bool TryPreparePacedActiveWait(ITimer timer, bool isSleepingWait, CancellationToken token)
        {
            if (!isSleepingWait ||
                token.IsCancellationRequested ||
                m_heldBackOffDelay <= TimeSpan.Zero ||
                Volatile.Read(ref m_activeWaiters) != 0)
            {
                return false;
            }

            var elapsedSincePass = GetElapsedSince(m_lastPassTimestamp, m_timeProvider.GetTimestamp());
            if (elapsedSincePass >= ActiveCleanupInterval)
            {
                return false;
            }

            var remainingActiveDelay = ActiveCleanupInterval - elapsedSincePass;
            if (Volatile.Read(ref m_sleepState.Sleeping) != 0)
            {
                Interlocked.Exchange(ref m_sleepState.Sleeping, 0);
            }
            m_wakeSignal.Reset();
            timer.Change(TimerDelayHelper.NormalizeTimerDueTime(m_timeProvider, remainingActiveDelay), Timeout.InfiniteTimeSpan);
            NotifyCleanupLoopWaiting();
            return true;
        }

        private bool HasPendingWakeSinceLastPass()
        {
            return Volatile.Read(ref m_sleepState.WakeGeneration) != m_lastObservedWakeGen
                || m_correlationClock.CurrentSequence() != m_lastObservedSequence
                || Volatile.Read(ref m_sleepState.UpdateSequence) != m_lastObservedUpdateSequence
                || Volatile.Read(ref m_activeWaiters) > 0
                || NeedsCompaction()
                || (m_idleDeepCleanDone && Volatile.Read(ref m_pagesFreedSinceCollect) > 0);
        }

        /// <summary>
        /// One turn of the cleanup loop, tests drive it on a stopped table.
        /// Updates resting/planned delay state using the table's monotonic TimeProvider.
        /// </summary>
        internal Task RunCleanupPass()
        {
            var task = RunCleanupPassCore();
            if (task.IsCompletedSuccessfully)
            {
                ApplySleepingStateForTestPass(task.Result);
                return Task.CompletedTask;
            }
            return FinishRunCleanupPassAsync(task);
        }

        private async Task FinishRunCleanupPassAsync(ValueTask<TimeSpan> task)
        {
            var delay = await task.ConfigureAwait(false);
            ApplySleepingStateForTestPass(delay);
        }

        private void ApplySleepingStateForTestPass(TimeSpan delay)
        {
            var isSleeping = delay == Timeout.InfiniteTimeSpan || delay > ActiveCleanupInterval;
            if (isSleeping)
            {
                if (Volatile.Read(ref m_sleepState.Sleeping) == 0)
                {
                    Interlocked.Exchange(ref m_sleepState.Sleeping, 1);
                }
                if (HasPendingWakeSinceLastPass())
                {
                    Interlocked.Exchange(ref m_sleepState.Sleeping, 0);
                }
            }
            else if (Volatile.Read(ref m_sleepState.Sleeping) != 0)
            {
                Interlocked.Exchange(ref m_sleepState.Sleeping, 0);
            }
        }

        private ValueTask<TimeSpan> RunCleanupPassCore()
        {
            Interlocked.Increment(ref m_cleanupPassCount);
            var now = m_timeProvider.GetTimestamp();
            SyncActivityState(now);
            var cleanupTask = CleanupAtTimestamp(now);
            if (cleanupTask.IsCompletedSuccessfully)
            {
                var nextDelay = ComputeNextDelay(now, cleanupTask.Result);
                Volatile.Write(ref m_plannedDelayTicks, nextDelay.Ticks);
                return new ValueTask<TimeSpan>(nextDelay);
            }
            return FinishRunCleanupPassCoreAsync(now, cleanupTask);
        }

        private async ValueTask<TimeSpan> FinishRunCleanupPassCoreAsync(long now, ValueTask<CleanupPassOutcome> cleanupTask)
        {
            var outcome = await cleanupTask.ConfigureAwait(false);
            var nextDelay = ComputeNextDelay(now, outcome);
            Volatile.Write(ref m_plannedDelayTicks, nextDelay.Ticks);
            return nextDelay;
        }

        /// <summary>
        /// Wakes a sleeping, backed-off, or parked cleanup loop back to active pace.
        /// Safe to call from any thread without touching the loop-local timer.
        /// </summary>
        private void WakeCleanupTask()
        {
            Volatile.Write(ref m_lastWakeTimestamp, m_timeProvider.GetTimestamp());
            Interlocked.Increment(ref m_sleepState.WakeGeneration);
            if (Interlocked.Exchange(ref m_sleepState.Sleeping, 0) != 0)
            {
                m_wakeSignal.Set();
            }
        }

        /// <summary>
        /// Used for unit testing
        /// </summary>
        internal async Task StopCleanupTask()
        {
            m_cleanupTokenSource.Cancel();
            var task = Volatile.Read(ref m_cleanupTask);
            if (task != null)
            {
                await task;
            }
        }

        private void SyncActivityState(long now)
        {
            var wakeGen = Volatile.Read(ref m_sleepState.WakeGeneration);
            if (wakeGen != m_lastObservedWakeGen)
            {
                m_lastObservedWakeGen = wakeGen;
                var wakeTimestamp = Volatile.Read(ref m_lastWakeTimestamp);
                ResetBackOff();
                m_idleDeepCleanDone = false;
                m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
                if (wakeTimestamp > m_lastActivityTimestamp)
                {
                    m_lastActivityTimestamp = wakeTimestamp;
                }
                if (wakeTimestamp > m_lastHitChangeTimestamp)
                {
                    m_lastHitChangeTimestamp = wakeTimestamp;
                }
                m_lastSeenCacheHits = TotalCacheHits() + ExternalCacheHits();
            }

            var sequence = m_correlationClock.CurrentSequence();
            if (sequence != m_lastObservedSequence)
            {
                m_lastObservedSequence = sequence;
                ResetBackOff();
                var resetHitTimer = m_idleDeepCleanDone || m_idleDeepCleanRetryDelay > IdleDeepCleanDelay;
                m_idleDeepCleanDone = false;
                m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
                if (resetHitTimer)
                {
                    m_lastHitChangeTimestamp = now;
                    m_lastSeenCacheHits = TotalCacheHits() + ExternalCacheHits();
                }
                m_lastActivityTimestamp = now;
            }

            var updateSequence = Volatile.Read(ref m_sleepState.UpdateSequence);
            if (updateSequence != m_lastObservedUpdateSequence)
            {
                m_lastObservedUpdateSequence = updateSequence;
                ResetBackOff();
                var resetHitTimer = m_idleDeepCleanDone || m_idleDeepCleanRetryDelay > IdleDeepCleanDelay;
                m_idleDeepCleanDone = false;
                m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
                if (resetHitTimer)
                {
                    m_lastHitChangeTimestamp = now;
                    m_lastSeenCacheHits = TotalCacheHits() + ExternalCacheHits();
                }
                m_lastActivityTimestamp = now;
            }
        }

        private bool NeedsCompaction()
        {
            lock (m_queueLock)
            {
                var stale = m_smallStaleCount + m_mainStaleCount;
                if (stale < CompactionMinimumStaleCount)
                {
                    return false;
                }
                var live = (m_smallQueue.Count + m_mainQueue.Count) - stale;
                return stale >= live;
            }
        }

        /// <summary>
        /// How far the small queue is over its share, below the threshold.
        /// Caps an early drain so an add storm cannot keep one running.
        /// </summary>
        private int SmallQueueOverflow(int currentCount)
        {
            // A cache at MinSize is left alone, real pressure crosses the floor instead.
            var headroom = currentCount - tableOptions.MinSize;
            if (headroom <= 0)
            {
                return 0;
            }
            int liveSmall;
            lock (m_queueLock)
            {
                liveSmall = m_smallQueue.Count - m_smallStaleCount;
            }
            return Math.Min(liveSmall - SmallQueueTargetSize(), headroom);
        }

        private void AdvanceBackOff()
        {
            if (m_heldBackOffDelay == TimeSpan.Zero)
            {
                m_heldBackOffDelay = HeldBackOffInitialDelay;
            }
            else
            {
                var doubledMs = Math.Min(m_heldBackOffDelay.TotalMilliseconds * 2, HeldBackOffMaxDelay.TotalMilliseconds);
                m_heldBackOffDelay = TimeSpan.FromMilliseconds(doubledMs);
            }
        }

        private void ResetBackOff()
        {
            m_heldBackOffDelay = TimeSpan.Zero;
        }

        private TimeSpan RemainingUntilIdleDeepClean(long now)
        {
            var elapsed = GetElapsedSince(m_lastHitChangeTimestamp, now);
            var remaining = m_idleDeepCleanRetryDelay - elapsed;
            return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
        }

        private TimeSpan GetElapsedSince(long startTimestamp, long nowTimestamp)
        {
            if (nowTimestamp <= startTimestamp)
            {
                return TimeSpan.Zero;
            }
            return m_timeProvider.GetElapsedTime(startTimestamp, nowTimestamp);
        }

        private int CorrelationWindowSize()
        {
            return Volatile.Read(ref maxSize) / 40;
        }

        private int GhostCapacity()
        {
            // Half a cache worth of evicted keys.
            // Never sized off the shares, that would feed the split its own output.
            return Math.Max(1, Volatile.Read(ref maxSize) / 2);
        }

        internal int GhostCapacityForTests => GhostCapacity();

        private readonly struct CleanupPassOutcome
        {
            public CleanupPassOutcome(int postCount, bool pressureShrank)
            {
                PostCount = postCount;
                PressureShrank = pressureShrank;
            }

            public int PostCount { get; }
            public bool PressureShrank { get; }
        }

        private Task Cleanup()
        {
            var now = m_timeProvider.GetTimestamp();
            SyncActivityState(now);
            var task = CleanupAtTimestamp(now);
            return task.IsCompletedSuccessfully ? Task.CompletedTask : task.AsTask();
        }

        private ValueTask<CleanupPassOutcome> CleanupAtTimestamp(long now)
        {
            var currentCount = Volatile.Read(ref m_count);

            // Insert paced, so they run before the pass is judged idle on hits.
            if (tableOptions.AdaptiveSmallQueueSize)
            {
                lock (m_queueLock)
                {
                    AdaptSmallTarget();
                }
            }
            AgeMainQueue(currentCount);

            PlanEviction(now, currentCount, out var toBeRemovedCount, out var isCleanup, out var isIdleDeepClean, out var pressureShrank);
            var coreTask = CleanupCore(now, currentCount, toBeRemovedCount, isCleanup, pressureShrank);
            if (coreTask.IsCompletedSuccessfully)
            {
                return new ValueTask<CleanupPassOutcome>(CompletePassAfterCore(now, currentCount, isCleanup, isIdleDeepClean, pressureShrank));
            }
            return FinishCleanupAtTimestampAsync(now, currentCount, coreTask, isCleanup, isIdleDeepClean, pressureShrank);
        }

        private async ValueTask<CleanupPassOutcome> FinishCleanupAtTimestampAsync(long now, int preCount, Task coreTask, bool isCleanup, bool isIdleDeepClean, bool pressureShrank)
        {
            await coreTask.ConfigureAwait(false);
            return CompletePassAfterCore(now, preCount, isCleanup, isIdleDeepClean, pressureShrank);
        }

        private CleanupPassOutcome CompletePassAfterCore(long now, int preCount, bool isCleanup, bool isIdleDeepClean, bool pressureShrank)
        {
            if (isCleanup || pressureShrank)
            {
                // A deep clean or pressure shrink hands back what was freed immediately.
                CollectIfPagesFreed();
            }
            var postCount = Volatile.Read(ref m_count);
            if (isIdleDeepClean)
            {
                var idleMaintenancePending = tableOptions.IdleDeepClean?.Invoke() ?? false;
                if (postCount <= tableOptions.MinSize && !idleMaintenancePending)
                {
                    m_idleDeepCleanDone = true;
                    m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
                }
                else
                {
                    // Either held/declined pages remain above MinSize or SpillStore has follow-up idle
                    // maintenance. Keep 10 s retries while maintenance or evictions make progress;
                    // back off consecutive zero-progress held-page retries up to 60 s so permanently
                    // held working sets (e.g., MetricSeries leaves) do not rescan every 10 s.
                    m_idleDeepCleanDone = false;
                    m_lastHitChangeTimestamp = now;
                    if (idleMaintenancePending || postCount < preCount)
                    {
                        m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
                    }
                    else
                    {
                        var doubled = TimeSpan.FromTicks(m_idleDeepCleanRetryDelay.Ticks * 2);
                        m_idleDeepCleanRetryDelay = doubled <= IdleDeepCleanMaxRetryDelay ? doubled : IdleDeepCleanMaxRetryDelay;
                    }
                }
            }
            return new CleanupPassOutcome(postCount, pressureShrank);
        }

        private TimeSpan ComputeNextDelay(long now, CleanupPassOutcome outcome)
        {
            m_lastPassTimestamp = now;

            if (NeedsCompaction())
            {
                return ActiveCleanupInterval;
            }

            if (m_idleDeepCleanDone && Volatile.Read(ref m_pagesFreedSinceCollect) > 0)
            {
                m_idleDeepCleanDone = false;
                m_lastHitChangeTimestamp = now;
                m_lastSeenCacheHits = TotalCacheHits() + ExternalCacheHits();
            }

            var postCount = outcome.PostCount;
            var hasEvictionWork = postCount > Volatile.Read(ref cleanupStart)
                || (tableOptions.DrainSmallQueueEarly && SmallQueueOverflow(postCount) > 0);

            if (hasEvictionWork)
            {
                if (Volatile.Read(ref m_activeWaiters) > 0)
                {
                    // Wait() callers rely on full active cadence across all wait passes.
                    return ActiveCleanupInterval;
                }
                if (m_heldBackOffDelay > TimeSpan.Zero && !outcome.PressureShrank)
                {
                    var delay = m_heldBackOffDelay;
                    if (!m_idleDeepCleanDone && postCount <= Volatile.Read(ref cleanupStart))
                    {
                        var toDeepClean = RemainingUntilIdleDeepClean(now);
                        if (toDeepClean < delay)
                        {
                            delay = toDeepClean;
                        }
                    }
                    return delay > ActiveCleanupInterval ? delay : ActiveCleanupInterval;
                }
                return ActiveCleanupInterval;
            }

            // Stay at active cadence for QuietBeforeRestDelay after recent activity so bursts avoid wake overhead.
            if (GetElapsedSince(m_lastActivityTimestamp, now) < QuietBeforeRestDelay)
            {
                return ActiveCleanupInterval;
            }

            if (!m_idleDeepCleanDone)
            {
                var toDeepClean = RemainingUntilIdleDeepClean(now);
                if (maxMemoryUsageInBytes > 0 && postCount > 0 && toDeepClean > MemoryCheckInterval)
                {
                    return MemoryCheckInterval;
                }
                return toDeepClean > ActiveCleanupInterval ? toDeepClean : ActiveCleanupInterval;
            }

            if (maxMemoryUsageInBytes > 0 && postCount > 0)
            {
                return MemoryCheckInterval;
            }

            return Timeout.InfiniteTimeSpan;
        }

        /// <summary>
        /// Runs a forced collection once per batch of freed pages.
        /// </summary>
        private void CollectIfPagesFreed()
        {
            if (Interlocked.Exchange(ref m_pagesFreedSinceCollect, 0) > 0)
            {
                Interlocked.Increment(ref m_collectCalls);
                FlowtideMemoryAllocation.Collect();
            }
        }

        private Task CleanupCore(long now, int currentCount, int toBeRemovedCount, bool isCleanup, bool pressureShrank)
        {
            // Evicting passes too, sustained pressure never reaches an idle pass
            CompactQueuesIfNeeded();
            var smallQueueOverflow = 0;
            if (toBeRemovedCount <= 0)
            {
                if (!tableOptions.DrainSmallQueueEarly)
                {
                    // Nothing to free, evicting here throws away configured capacity.
                    return Task.CompletedTask;
                }
                smallQueueOverflow = SmallQueueOverflow(currentCount);
                if (smallQueueOverflow <= 0)
                {
                    return Task.CompletedTask;
                }
            }

            return CleanupCoreEvictAsync(now, currentCount, toBeRemovedCount, smallQueueOverflow, isCleanup, pressureShrank);
        }

        private async Task CleanupCoreEvictAsync(long now, int currentCount, int toBeRemovedCount, int smallQueueOverflow, bool isCleanup, bool pressureShrank)
        {

            // Memory-pressure shrink immediately resets any held-page backoff.
            if (pressureShrank)
            {
                ResetBackOff();
            }

            // Rent the scratch set so the 10ms cadence does not allocate.
            var scratch = Interlocked.Exchange(ref m_cleanupScratch, null) ?? new CleanupScratch();
            try
            {
                Exception? evictException;
                int evictedCount;
                int versionMismatches = 0;
                int reclaimHeldFailures = 0;
                int declinedCount = 0;
                bool sawHeldPage;
                try
                {
                    SelectVictims(scratch, toBeRemovedCount, currentCount - toBeRemovedCount, smallQueueOverflow, out sawHeldPage);
                    if (scratch.Victims.Count == 0)
                    {
                        if (!isCleanup && sawHeldPage)
                        {
                            AdvanceBackOff();
                        }
                        return;
                    }

                    HashSet<S3FifoCacheEntry>? failedVictims;
                    (failedVictims, evictException) = await RunEvictHandlers(scratch, isCleanup).ConfigureAwait(false);
                    declinedCount = failedVictims?.Count ?? 0;
                    evictedCount = RemoveOrRequeueVictims(scratch, failedVictims, out versionMismatches, out reclaimHeldFailures);
                    if (evictedCount > 0 && !isCleanup)
                    {
                        // Real eviction work resets the quiet timer; scheduled idle deep clean must not wake a resting table.
                        m_lastActivityTimestamp = now;
                    }
                }
                catch
                {
                    // Selected victims are out of the queues. Stranded, they could never be evicted again.
                    // Handlers still running would race the salvage and the scratch reset.
                    try
                    {
                        await Task.WhenAll(scratch.EvictTasks).ConfigureAwait(false);
                    }
                    catch
                    {
                        // Their failures are the ones being handled.
                    }
                    RequeueUnprocessedVictims(scratch);
                    throw;
                }

                if (evictException != null)
                {
                    // Rethrow after the victims are rehomed, so cleanup restarts.
                    ExceptionDispatchInfo.Capture(evictException).Throw();
                }

                if (evictedCount > 0)
                {
                    ResetBackOff();
                }
                else if (!isCleanup && reclaimHeldFailures > 0 && versionMismatches == 0 && declinedCount == 0)
                {
                    AdvanceBackOff();
                }
            }
            finally
            {
                scratch.Reset();
                Volatile.Write(ref m_cleanupScratch, scratch);
            }
        }

        /// <summary>
        /// Puts back every victim the failed pass neither removed nor requeued, and records
        /// the ghost entries of the ones it did remove.
        /// </summary>
        private void RequeueUnprocessedVictims(CleanupScratch scratch)
        {
            var index = 0;
            var ghostIndex = 0;
            while (true)
            {
                bool done;
                lock (m_queueLock)
                {
                    var operationBudget = SelectionOperationBudget;
                    while (index < scratch.Victims.Count && operationBudget > 0)
                    {
                        operationBudget--;
                        var candidate = scratch.Victims[index++];
                        var entry = candidate.Entry;
                        lock (entry)
                        {
                            // Removed or already rehomed by the phase that threw.
                            if (entry.Removed || entry.Location != S3FifoQueueLocation.None)
                            {
                                continue;
                            }
                            if (candidate.FromSmallQueue)
                            {
                                entry.Location = S3FifoQueueLocation.Small;
                                m_smallQueue.Enqueue(entry);
                            }
                            else
                            {
                                entry.Location = S3FifoQueueLocation.Main;
                                m_mainQueue.Enqueue(entry);
                            }
                        }
                    }
                    while (ghostIndex < scratch.GhostInserts.Count && operationBudget > 0)
                    {
                        operationBudget--;
                        var ghostInsert = scratch.GhostInserts[ghostIndex++];
                        // A record already applied by the phase that threw is replaced, not doubled.
                        AddToGhost(ghostInsert.Key, ghostInsert.Reused, ghostInsert.FromMain, ref operationBudget);
                    }
                    done = index >= scratch.Victims.Count
                        && ghostIndex >= scratch.GhostInserts.Count
                        && (!GhostOverCapacity() || TrimGhost(ref operationBudget));
                }
                if (done)
                {
                    break;
                }
                Thread.Yield();
            }
        }

        /// <summary>
        /// The collections one cleanup pass works through, reused between passes.
        /// A concurrent test driven pass rents nothing and builds a fresh set.
        /// </summary>
        private sealed class CleanupScratch
        {
            public readonly List<EvictionCandidate> Victims = new List<EvictionCandidate>();
            public readonly Dictionary<ICacheEvictHandler, List<(S3FifoCacheEntry, long)>> VictimsByHandler = new Dictionary<ICacheEvictHandler, List<(S3FifoCacheEntry, long)>>();
            public readonly List<Task<int>> EvictTasks = new List<Task<int>>();
            public readonly List<List<(S3FifoCacheEntry, long)>> EvictTaskGroups = new List<List<(S3FifoCacheEntry, long)>>();
            public readonly List<S3FifoCacheEntry> RequeueToSmall = new List<S3FifoCacheEntry>();
            public readonly List<S3FifoCacheEntry> RequeueToMain = new List<S3FifoCacheEntry>();
            public readonly List<(long Key, bool Reused, bool FromMain)> GhostInserts = new List<(long, bool, bool)>();
            public readonly Stack<List<(S3FifoCacheEntry, long)>> HandlerListPool = new Stack<List<(S3FifoCacheEntry, long)>>();

            public void Reset()
            {
                Victims.Clear();
                GhostInserts.Clear();
                RequeueToSmall.Clear();
                RequeueToMain.Clear();
                EvictTasks.Clear();
                EvictTaskGroups.Clear();
                foreach (var list in VictimsByHandler.Values)
                {
                    list.Clear();
                    HandlerListPool.Push(list);
                }
                VictimsByHandler.Clear();
                // A rare deep clean must not pin its huge backing arrays forever.
                TrimIfOversized(Victims);
                TrimIfOversized(GhostInserts);
                TrimIfOversized(RequeueToSmall);
                TrimIfOversized(RequeueToMain);
                TrimIfOversized(EvictTasks);
                TrimIfOversized(EvictTaskGroups);
                foreach (var list in HandlerListPool)
                {
                    TrimIfOversized(list);
                }
            }

            private const int TrimAboveCapacity = 65536;

            private static void TrimIfOversized<T>(List<T> list)
            {
                if (list.Capacity > TrimAboveCapacity)
                {
                    list.TrimExcess();
                }
            }
        }

        /// <summary>
        /// The parked scratch set, exchanged out by the pass that runs.
        /// </summary>
        private CleanupScratch? m_cleanupScratch = new CleanupScratch();

        /// <summary>
        /// Decides how much this pass evicts.
        /// Covers the monotonic idle deep clean and the memory driven resize.
        /// Idle on hits plans nothing, the drain below the threshold still runs.
        /// </summary>
        private void PlanEviction(long now, int currentCount, out int toBeRemovedCount, out bool isCleanup, out bool isIdleDeepClean, out bool pressureShrank)
        {
            int cleanupStartLocal = Volatile.Read(ref cleanupStart);
            isCleanup = false;
            isIdleDeepClean = false;
            pressureShrank = false;
            if (currentCount <= cleanupStartLocal)
            {
                // Fast path hits count, that stream is active and not idle.
                var cacheHitsLocal = TotalCacheHits() + ExternalCacheHits();
                if (m_lastSeenCacheHits == cacheHitsLocal)
                {
                    if (!m_idleDeepCleanDone && GetElapsedSince(m_lastHitChangeTimestamp, now) >= m_idleDeepCleanRetryDelay)
                    {
                        // Do not mark m_idleDeepCleanDone until CleanupCore completes without throwing,
                        // reaches MinSize, and SpillStore reports no follow-up idle maintenance.
                        isIdleDeepClean = true;
                        if (currentCount > 0)
                        {
                            // No cache hits during the idle window, clear down to MinSize.
                            isCleanup = true;
                            cleanupStartLocal = tableOptions.MinSize;
                        }
                        else
                        {
                            // Idle with an empty cache, hand any freed pages back to the OS.
                            CollectIfPagesFreed();
                            toBeRemovedCount = 0;
                            return;
                        }
                    }
                    else
                    {
                        toBeRemovedCount = 0;
                        // Whenever memory-capped with resident pages, check for external memory pressure shrink
                        // on every quiet/idle 1 s wakeup rather than waiting for the 10 s idle deep clean.
                        if (maxMemoryUsageInBytes > 0 && currentCount > 0)
                        {
                            TryResizeForMemoryLimit(currentCount, shrinkOnly: true, ref toBeRemovedCount, ref pressureShrank);
                        }
                        return;
                    }
                }
                else
                {
                    // Falls through to the memory check, pages may have grown since maxSize.
                    // Do not bump m_lastActivityTimestamp so read-active memory-capped streams stay at
                    // 1 Hz MemoryCheckInterval rather than spinning at 100 Hz.
                    m_lastSeenCacheHits = cacheHitsLocal;
                    m_lastHitChangeTimestamp = now;
                    m_idleDeepCleanDone = false;
                    m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
                }
            }
            else
            {
                // Over threshold: actively working, never considered idle.
                m_lastSeenCacheHits = TotalCacheHits() + ExternalCacheHits();
                m_lastHitChangeTimestamp = now;
                m_idleDeepCleanDone = false;
                m_idleDeepCleanRetryDelay = IdleDeepCleanDelay;
            }

            toBeRemovedCount = currentCount - cleanupStartLocal;
            if (maxMemoryUsageInBytes > 0 && !isCleanup && currentCount > 0)
            {
                TryResizeForMemoryLimit(currentCount, shrinkOnly: false, ref toBeRemovedCount, ref pressureShrank);
            }
        }

        private void TryResizeForMemoryLimit(int currentCount, bool shrinkOnly, ref int toBeRemovedCount, ref bool pressureShrank)
        {
            var usedMemory = _memoryAllocationStats.GetAllocatedMemory();
            if (usedMemory <= 0)
            {
                return;
            }

            var avgItemSizeBytes = Math.Max(16 * 1024.0, (double)usedMemory / currentCount);
            var targetMemoryBytes = maxMemoryUsageInBytes * 0.80;

            var rawIdealMaxSize = (int)Math.Floor(targetMemoryBytes / avgItemSizeBytes);

            // Taken so a reservation cannot slip in under a shrink
            lock (m_reserveLock)
            {
                // Reserved pages stay within their share of the cache
                var minAllowedSize = Math.Max(100, m_reservedHeldPages * HeldPagesShare);
                var idealMaxSize = Math.Max(minAllowedSize, rawIdealMaxSize);
                if (shrinkOnly && idealMaxSize >= maxSize)
                {
                    return;
                }

                var tolerance = idealMaxSize * 0.20;

                if (Math.Abs(maxSize - idealMaxSize) > tolerance)
                {
                    var previousMaxSize = maxSize;
                    int cleanupSize = Resize(idealMaxSize);
                    if (idealMaxSize < previousMaxSize)
                    {
                        pressureShrank = true;
                    }

                    // Replan on the new threshold, the old evicts a grow.
                    toBeRemovedCount = currentCount - cleanupSize;
                }
            }
        }

        /// <summary>
        /// Runs the eviction scans in chunks, filling scratch with the owned victims.
        /// targetCacheSize is what the cache holds once this pass is done.
        /// </summary>
        private void SelectVictims(CleanupScratch scratch, int toBeRemovedCount, int targetCacheSize, int smallQueueOverflow, out bool sawHeldPage)
        {
            // Selected in chunks so Add and Delete are not stalled.
            var victims = scratch.Victims;
            var drainSmallQueueOnly = toBeRemovedCount <= 0;
            sawHeldPage = false;

            int smallHeldStreak = 0;
            int mainHeldStreak = 0;
            bool smallExhausted = false;
            bool mainExhausted = false;
            long passBudget;
            lock (m_queueLock)
            {
                // Readers re-pump frequencies between chunks, so the pass gets its own budget.
                passBudget = ((long)m_smallQueue.Count + m_mainQueue.Count) * (S3FifoCacheEntry.MaxFrequency + 2) + SelectionOperationBudget;
            }

            while (true)
            {
                bool finished;
                lock (m_queueLock)
                {
                    m_selectionLockAcquisitions++;
                    finished = drainSmallQueueOnly
                        ? TrySelectSmallQueueOverflowVictims(victims, smallQueueOverflow, SelectionOperationBudget, ref smallHeldStreak, ref mainHeldStreak, ref smallExhausted, ref mainExhausted, ref sawHeldPage)
                        : TrySelectVictims(victims, toBeRemovedCount, targetCacheSize, SelectionOperationBudget, ref smallHeldStreak, ref mainHeldStreak, ref smallExhausted, ref mainExhausted, ref sawHeldPage);
                }
                if (finished)
                {
                    break;
                }
                passBudget -= SelectionOperationBudget;
                if (passBudget <= 0)
                {
                    // Proceed with the victims found so far, the next pass continues the drain.
                    break;
                }
                // An immediate retake wins the monitor race, yield instead.
                Thread.Yield();
            }
        }

        /// <summary>
        /// Fans the victims out to their evict handlers and awaits them.
        /// Returns the victims whose handler failed or declined, and the failure.
        /// </summary>
        private async Task<(HashSet<S3FifoCacheEntry>? FailedVictims, Exception? EvictException)> RunEvictHandlers(CleanupScratch scratch, bool isCleanup)
        {
            var groupedValues = scratch.VictimsByHandler;
            foreach (var candidate in scratch.Victims)
            {
                if (!groupedValues.TryGetValue(candidate.Entry.EvictHandler, out var list))
                {
                    list = scratch.HandlerListPool.Count > 0
                        ? scratch.HandlerListPool.Pop()
                        : new List<(S3FifoCacheEntry, long)>();
                    groupedValues.Add(candidate.Entry.EvictHandler, list);
                }
                list.Add((candidate.Entry, candidate.Version));
            }

            var evictTasks = scratch.EvictTasks;
            var evictTaskGroups = scratch.EvictTaskGroups;
            foreach (var group in groupedValues)
            {
                evictTaskGroups.Add(group.Value);
                // The state overload spares a closure per handler, the handlers wait for their locks without a thread.
                evictTasks.Add(Task.Factory.StartNew(
                    static state =>
                    {
                        var (handler, victimsForHandler, cleanup) = ((ICacheEvictHandler, List<(S3FifoCacheEntry, long)>, bool))state!;
                        return handler.Evict(victimsForHandler, cleanup);
                    },
                    (group.Key, group.Value, isCleanup)).Unwrap());
            }

            Exception? evictException = null;
            try
            {
                await Task.WhenAll(evictTasks).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                evictException = e;
            }

            // Victims past what the handler got to were never serialized, so keep them cached.
            HashSet<S3FifoCacheEntry>? failedVictims = null;
            for (int i = 0; i < evictTasks.Count; i++)
            {
                var group = evictTaskGroups[i];
                // A faulted handler vouches for nothing.
                var handled = evictTasks[i].IsCompletedSuccessfully ? evictTasks[i].Result : 0;
                for (int j = handled; j < group.Count; j++)
                {
                    failedVictims ??= new HashSet<S3FifoCacheEntry>();
                    failedVictims.Add(group[j].Item1);
                }
            }
            return (failedVictims, evictException);
        }

        /// <summary>
        /// Removes each victim or puts it back, then applies the requeues and
        /// ghost inserts in chunks. Returns how many were removed.
        /// </summary>
        private int RemoveOrRequeueVictims(CleanupScratch scratch, HashSet<S3FifoCacheEntry>? failedVictims, out int versionMismatches, out int reclaimHeldFailures)
        {
            var evictedCount = 0;
            versionMismatches = 0;
            reclaimHeldFailures = 0;
            var requeueToSmall = scratch.RequeueToSmall;
            var requeueToMain = scratch.RequeueToMain;
            var ghostInserts = scratch.GhostInserts;
            foreach (var candidate in scratch.Victims)
            {
                var entry = candidate.Entry;
                lock (entry)
                {
                    if (entry.Removed)
                    {
                        // Deleted during eviction, requeuing would resurrect a dead slot.
                        continue;
                    }
                    if (failedVictims != null && failedVictims.Contains(entry))
                    {
                        // Its handler failed, put it back for a later retry.
                        if (candidate.FromSmallQueue)
                        {
                            requeueToSmall.Add(entry);
                        }
                        else
                        {
                            requeueToMain.Add(entry);
                        }
                        continue;
                    }
                    if (candidate.Version != entry.Version)
                    {
                        // Modified while serializing, so the copy is stale. It is being used.
                        // A write is not reuse, back where it came from.
                        versionMismatches++;
                        if (candidate.FromSmallQueue)
                        {
                            requeueToSmall.Add(entry);
                        }
                        else
                        {
                            requeueToMain.Add(entry);
                        }
                        continue;
                    }
                    // Only evict pages nothing else references.
                    // Evicting a held page lets a reload make a second diverging copy.
                    bool reclaimed;
                    try
                    {
                        reclaimed = entry.Value.TryReclaimForEviction();
                    }
                    catch
                    {
                        // The claim won and the dispose threw. The page is gone either way, a
                        // requeue would poison its key with an entry no rent can take.
                        if (entry.Value.RentCount == 0)
                        {
                            Volatile.Write(ref entry.Removed, true);
                            entry.Value.RemovedFromCache = true;
                            if (m_cache.TryRemove(new KeyValuePair<long, S3FifoCacheEntry>(entry.Key, entry)))
                            {
                                Interlocked.Decrement(ref m_count);
                            }
                        }
                        throw;
                    }
                    if (!reclaimed)
                    {
                        // Being held is not proven reuse, back where it came from.
                        reclaimHeldFailures++;
                        if (candidate.FromSmallQueue)
                        {
                            requeueToSmall.Add(entry);
                        }
                        else
                        {
                            requeueToMain.Add(entry);
                        }
                        continue;
                    }
                    Volatile.Write(ref entry.Removed, true);
                    entry.Value.RemovedFromCache = true;
                    // By pair, a stale victim must not take a re-added entry with it.
                    if (m_cache.TryRemove(new KeyValuePair<long, S3FifoCacheEntry>(entry.Key, entry)))
                    {
                        Interlocked.Decrement(ref m_count);
                        Interlocked.Increment(ref m_pagesFreedSinceCollect);
                        evictedCount++;
                        if (candidate.FromSmallQueue)
                        {
                            // Read the reuse bit here, a late hit still earns ghost credit.
                            ghostInserts.Add((entry.Key, Volatile.Read(ref entry.Frequency) >= 1, false));
                            m_smallQueueEvictions++;
                        }
                        else if (tableOptions.AdaptiveSmallQueueSize)
                        {
                            // Only for the adaptive split, a hit says main was too small.
                            ghostInserts.Add((entry.Key, true, true));
                        }
                    }
                }
            }

            if (requeueToSmall.Count > 0 || requeueToMain.Count > 0 || ghostInserts.Count > 0)
            {
                // Chunked like selection, one long hold stalls Add and Delete.
                int smallIndex = 0;
                int mainIndex = 0;
                int ghostIndex = 0;
                while (true)
                {
                    bool done;
                    lock (m_queueLock)
                    {
                        var operationBudget = SelectionOperationBudget;
                        while (smallIndex < requeueToSmall.Count && operationBudget > 0)
                        {
                            operationBudget--;
                            var entry = requeueToSmall[smallIndex++];
                            lock (entry)
                            {
                                // Deleted after the removal phase, enqueuing resurrects a dead slot.
                                if (!entry.Removed)
                                {
                                    entry.Location = S3FifoQueueLocation.Small;
                                    m_smallQueue.Enqueue(entry);
                                }
                            }
                        }
                        while (mainIndex < requeueToMain.Count && operationBudget > 0)
                        {
                            operationBudget--;
                            var entry = requeueToMain[mainIndex++];
                            lock (entry)
                            {
                                // Same delete race as the small requeue above.
                                if (!entry.Removed)
                                {
                                    entry.Location = S3FifoQueueLocation.Main;
                                    m_mainQueue.Enqueue(entry);
                                }
                            }
                        }
                        while (ghostIndex < ghostInserts.Count && operationBudget > 0)
                        {
                            operationBudget--;
                            var ghostInsert = ghostInserts[ghostIndex++];
                            AddToGhost(ghostInsert.Key, ghostInsert.Reused, ghostInsert.FromMain, ref operationBudget);
                        }
                        // Requeues can spend the budget the inserts trim with, the pass finishes that trim
                        done = smallIndex >= requeueToSmall.Count
                            && mainIndex >= requeueToMain.Count
                            && ghostIndex >= ghostInserts.Count
                            && (!GhostOverCapacity() || TrimGhost(ref operationBudget));
                    }
                    if (done)
                    {
                        break;
                    }
                    Thread.Yield();
                }
            }
            return evictedCount;
        }

        /// <summary>
        /// Max queue operations per lock hold during selection.
        /// </summary>
        private const int SelectionOperationBudget = 256;

        /// <summary>
        /// Lock acquisitions spent on selection, tests check batches are chunked.
        /// </summary>
        private long m_selectionLockAcquisitions;

        internal long SelectionLockAcquisitionsForTests => Volatile.Read(ref m_selectionLockAcquisitions);

        /// <summary>
        /// Scans until enough victims, nothing evictable, or budget spent.
        /// Victims are only dequeued here, they stay readable until removal.
        /// Must be called under the queue lock.
        /// </summary>
        /// <returns>
        /// True when selection is complete, false when the budget ran out
        /// and the caller should reacquire the lock.
        /// </returns>
        private bool TrySelectVictims(
            List<EvictionCandidate> victims,
            int toBeRemovedCount,
            int targetCacheSize,
            int operationBudget,
            ref int smallHeldStreak,
            ref int mainHeldStreak,
            ref bool smallExhausted,
            ref bool mainExhausted,
            ref bool sawHeldPage)
        {
            // Share off what the pass leaves behind, so a shrink drains small too.
            var smallTarget = SmallQueuePressureShare(Math.Min(Volatile.Read(ref maxSize), targetCacheSize));
            while (victims.Count < toBeRemovedCount)
            {
                if (operationBudget <= 0)
                {
                    return false;
                }
                var liveSmall = m_smallQueue.Count - m_smallStaleCount;
                var liveMain = m_mainQueue.Count - m_mainStaleCount;
                var canEvictMain = !mainExhausted && liveMain > 0;
                var canEvictSmall = !smallExhausted && liveSmall > 0;
                if (!canEvictSmall && !canEvictMain)
                {
                    return true;
                }
                bool foundVictim;
                // An aged-out, unheld main head is weaker than the small head and can be evicted directly.
                if (canEvictMain && TryEvictAgedOutMainHead(victims, ref operationBudget))
                {
                    mainHeldStreak = 0;
                    continue;
                }
                if (operationBudget <= 0)
                {
                    return false;
                }
                if (liveSmall <= smallTarget)
                {
                    foundVictim = TryEvictOneFromMain(victims, ref operationBudget, ref mainHeldStreak, ref mainExhausted, ref sawHeldPage)
                        || TryEvictOneFromSmall(victims, ref operationBudget, ref smallHeldStreak, ref mainHeldStreak, ref smallExhausted, ref mainExhausted, ref sawHeldPage);
                }
                else
                {
                    foundVictim = TryEvictOneFromSmall(victims, ref operationBudget, ref smallHeldStreak, ref mainHeldStreak, ref smallExhausted, ref mainExhausted, ref sawHeldPage)
                        || TryEvictOneFromMain(victims, ref operationBudget, ref mainHeldStreak, ref mainExhausted, ref sawHeldPage);
                }
                if (!foundVictim && operationBudget > 0 &&
                    (mainExhausted || (m_mainQueue.Count - m_mainStaleCount) <= 0) &&
                    (smallExhausted || (m_smallQueue.Count - m_smallStaleCount) <= 0))
                {
                    // Both queues are truly empty or held-exhausted (do not abort if TryEvictOneFromSmall
                    // promoted an unheld page into an exhausted main queue).
                    return true;
                }
            }
            return true;
        }

        private bool TrySelectSmallQueueOverflowVictims(
            List<EvictionCandidate> victims,
            int overflowCount,
            int operationBudget,
            ref int smallHeldStreak,
            ref int mainHeldStreak,
            ref bool smallExhausted,
            ref bool mainExhausted,
            ref bool sawHeldPage)
        {
            var smallTarget = SmallQueueTargetSize();
            while (victims.Count < overflowCount)
            {
                if (operationBudget <= 0)
                {
                    return false;
                }
                // The drain grows main, so pay with an aged-out unheld main head first without touching hot main pages.
                if (!mainExhausted && TryEvictAgedOutMainHead(victims, ref operationBudget))
                {
                    mainHeldStreak = 0;
                    continue;
                }
                if (operationBudget <= 0)
                {
                    return false;
                }
                if ((m_smallQueue.Count - m_smallStaleCount) <= smallTarget)
                {
                    // Small is back at its share, main has nothing aged out.
                    return true;
                }
                if (!TryEvictOneFromSmall(victims, ref operationBudget, ref smallHeldStreak, ref mainHeldStreak, ref smallExhausted, ref mainExhausted, ref sawHeldPage))
                {
                    // Either the budget ran out mid scan, or the queue holds nothing evictable.
                    return operationBudget > 0;
                }
            }
            return true;
        }

        private bool TryEvictOneFromSmall(
            List<EvictionCandidate> victims,
            ref int operationBudget,
            ref int smallHeldStreak,
            ref int mainHeldStreak,
            ref bool smallExhausted,
            ref bool mainExhausted,
            ref bool sawHeldPage)
        {
            while (m_smallQueue.Count > 0 && operationBudget > 0)
            {
                if (smallExhausted)
                {
                    return false;
                }
                operationBudget--;
                var entry = m_smallQueue.Dequeue();
                lock (entry)
                {
                    if (entry.Removed)
                    {
                        entry.Location = S3FifoQueueLocation.None;
                        if (m_smallStaleCount > 0)
                        {
                            m_smallStaleCount--;
                        }
                        continue;
                    }
                    if (Volatile.Read(ref entry.Frequency) > 1)
                    {
                        // Two counted hits promote, the same bar as the ghost path.
                        // One hit leaves through ghost and completes the pair there.
                        entry.Location = S3FifoQueueLocation.Main;
                        m_mainQueue.Enqueue(entry);
                        smallHeldStreak = 0;
                        // Only un-exhaust main when promoting an unheld page; promoting a held page into an
                        // all-held main queue cannot make main evictable and would cause O(S*M) rescans.
                        if (entry.Value.RentCount <= 1)
                        {
                            mainExhausted = false;
                            mainHeldStreak = 0;
                        }
                        m_smallQueuePromotions++;
                        continue;
                    }
                    if (entry.Value.RentCount > 1)
                    {
                        // Held externally (e.g., active B+ tree leaf or iterator); rotate past without serializing or spilling.
                        sawHeldPage = true;
                        m_smallQueue.Enqueue(entry);
                        smallHeldStreak++;
                        var liveSmall = m_smallQueue.Count - m_smallStaleCount;
                        if (smallHeldStreak >= Math.Max(1, liveSmall))
                        {
                            smallExhausted = true;
                            return false;
                        }
                        continue;
                    }
                    smallHeldStreak = 0;
                    entry.Location = S3FifoQueueLocation.None;
                    victims.Add(new EvictionCandidate(entry, entry.Version, fromSmallQueue: true));
                    return true;
                }
            }
            return false;
        }

        private bool TryEvictOneFromMain(
            List<EvictionCandidate> victims,
            ref int operationBudget,
            ref int mainHeldStreak,
            ref bool mainExhausted,
            ref bool sawHeldPage)
        {
            // Every step evicts an unheld page, drops a stale slot, rotates a held entry (preserving its
            // frequency and stopping after one full held-only lap), or decrements an unheld page's frequency.
            while (m_mainQueue.Count > 0 && operationBudget > 0)
            {
                if (mainExhausted)
                {
                    return false;
                }
                operationBudget--;
                var entry = m_mainQueue.Dequeue();
                lock (entry)
                {
                    if (entry.Removed)
                    {
                        entry.Location = S3FifoQueueLocation.None;
                        if (m_mainStaleCount > 0)
                        {
                            m_mainStaleCount--;
                        }
                        continue;
                    }
                    if (entry.Value.RentCount > 1)
                    {
                        // Check RentCount BEFORE decrementing Frequency so held hot pages keep their frequency
                        // and mixed held/unheld queues only exhaust main after a full lap with zero unheld progress.
                        sawHeldPage = true;
                        m_mainQueue.Enqueue(entry);
                        mainHeldStreak++;
                        var liveMain = m_mainQueue.Count - m_mainStaleCount;
                        if (mainHeldStreak >= Math.Max(1, liveMain))
                        {
                            mainExhausted = true;
                            return false;
                        }
                        continue;
                    }
                    mainHeldStreak = 0;
                    if (Volatile.Read(ref entry.Frequency) > 0)
                    {
                        // Second chance, back to the tail with one point less.
                        Interlocked.Decrement(ref entry.Frequency);
                        m_mainQueue.Enqueue(entry);
                        continue;
                    }
                    entry.Location = S3FifoQueueLocation.None;
                    victims.Add(new EvictionCandidate(entry, entry.Version, fromSmallQueue: false));
                    return true;
                }
            }
            return false;
        }

        /// <summary>
        /// The trim is bounded by the budget, the pass finishes the excess.
        /// Must be called under the queue lock.
        /// </summary>
        private void AddToGhost(long key, bool reused, bool fromMain, ref int operationBudget)
        {
            if (m_cache.ContainsKey(key))
            {
                // Resident again before this insert, so no ghost record.
                return;
            }
            var sequence = ++m_ghostSequence;
            ref var membership = ref CollectionsMarshal.GetValueRefOrAddDefault(m_ghostKeys, key, out var alreadyRemembered);
            if (alreadyRemembered)
            {
                // Evicted again while the earlier membership is still live, so replace it.
                DropGhostMembership(membership.FromMain);
            }
            membership = new GhostValue(sequence, reused, fromMain);
            if (fromMain)
            {
                m_ghostMainEntries++;
                m_mainEvictionsSeen++;
            }
            else
            {
                m_ghostSmallEntries++;
                m_smallEvictionsSeen++;
            }
            m_ghostQueue.Enqueue(new GhostRecord(key, sequence));
            TrimGhost(ref operationBudget);
        }

        /// <summary>
        /// Trims the oldest records back to capacity, false when the budget ran out first.
        /// Must be called under the queue lock.
        /// </summary>
        private bool TrimGhost(ref int operationBudget)
        {
            var capacity = GhostCapacity();
            while (m_ghostQueue.Count > 0)
            {
                if (operationBudget <= 0)
                {
                    return false;
                }
                var oldest = m_ghostQueue.Peek();
                if (!m_ghostKeys.TryGetValue(oldest.Key, out var storedValue) || storedValue.Sequence != oldest.Sequence)
                {
                    // Re-admitted or replaced, a dead slot. Drop it for free.
                    operationBudget--;
                    m_ghostQueue.Dequeue();
                    continue;
                }
                if (m_ghostKeys.Count <= capacity && m_ghostQueue.Count <= capacity * 2)
                {
                    // Room for the live memberships, buried dead slots can wait.
                    break;
                }
                operationBudget--;
                m_ghostQueue.Dequeue();
                // Aged out never re-admitted, a one hit wonder.
                m_ghostKeys.Remove(oldest.Key);
                DropGhostMembership(storedValue.FromMain);
                if (!storedValue.FromMain)
                {
                    m_oneHitWonders++;
                    RecordGhostExpiry();
                }
            }
            return true;
        }

        /// <summary>
        /// True when inserts that ran out of budget left the ghost over capacity.
        /// Must be called under the queue lock.
        /// </summary>
        private bool GhostOverCapacity()
        {
            var capacity = GhostCapacity();
            return m_ghostKeys.Count > capacity || m_ghostQueue.Count > capacity * 2;
        }

        /// <summary>
        /// Forgets the ghost queue and every piece of evidence built on it.
        /// Must be called under the queue lock.
        /// </summary>
        private void ResetGhostState()
        {
            m_ghostQueue.Clear();
            m_ghostKeys.Clear();
            m_ghostSmallEntries = 0;
            m_ghostMainEntries = 0;
            m_pendingGrowPermille = 0;
            m_pendingShrinkPermille = 0;
            m_expiryCredit = 0;
            m_expiryForgiveness = 0;
        }

        /// <summary>
        /// A remembered ghost key is gone, wanted again, aged out or replaced.
        /// Must be called under the queue lock.
        /// </summary>
        private void DropGhostMembership(bool fromMain)
        {
            if (fromMain)
            {
                if (m_ghostMainEntries > 0)
                {
                    m_ghostMainEntries--;
                }
            }
            else if (m_ghostSmallEntries > 0)
            {
                m_ghostSmallEntries--;
            }
        }

        private void CompactQueuesIfNeeded()
        {
            bool compactSmall;
            bool compactMain;
            lock (m_queueLock)
            {
                var stale = m_smallStaleCount + m_mainStaleCount;
                if (stale < CompactionMinimumStaleCount)
                {
                    return;
                }
                var live = (m_smallQueue.Count + m_mainQueue.Count) - stale;
                if (stale < live)
                {
                    return;
                }
                // A queue without stale slots is not rotated, its FIFO order stays put
                compactSmall = m_smallStaleCount > 0;
                compactMain = m_mainStaleCount > 0;
            }
            if (compactSmall)
            {
                CompactQueue(m_smallQueue, small: true);
            }
            if (compactMain)
            {
                CompactQueue(m_mainQueue, small: false);
            }
        }

        /// <summary>
        /// Removes stale slots from a queue, chunked so it does not stall writers.
        /// Adds between chunks drift the FIFO order, which is accepted here.
        /// Stale counters drop per slot, a reset would lose in flight counts.
        /// </summary>
        private void CompactQueue(Queue<S3FifoCacheEntry> queue, bool small)
        {
            int remaining;
            lock (m_queueLock)
            {
                remaining = queue.Count;
            }
            while (remaining > 0)
            {
                lock (m_queueLock)
                {
                    // An upper bound, a concurrent pass can drain the queue between chunks.
                    remaining = Math.Min(remaining, queue.Count);
                    var operationBudget = SelectionOperationBudget;
                    while (remaining > 0 && operationBudget > 0)
                    {
                        operationBudget--;
                        remaining--;
                        var entry = queue.Dequeue();
                        // Removed is written under this lock, a volatile read is enough.
                        if (!Volatile.Read(ref entry.Removed))
                        {
                            queue.Enqueue(entry);
                        }
                        else
                        {
                            entry.Location = S3FifoQueueLocation.None;
                            if (small)
                            {
                                if (m_smallStaleCount > 0)
                                {
                                    m_smallStaleCount--;
                                }
                            }
                            else if (m_mainStaleCount > 0)
                            {
                                m_mainStaleCount--;
                            }
                        }
                    }
                }
                if (remaining > 0)
                {
                    Thread.Yield();
                }
            }
        }

    }
}
