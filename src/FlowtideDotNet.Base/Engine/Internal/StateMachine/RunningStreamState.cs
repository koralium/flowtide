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
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace FlowtideDotNet.Base.Engine.Internal.StateMachine
{
    internal class RunningStreamState : StreamStateMachineState
    {
        private Task? _initialBatchTask;
        private TaskCompletionSource? _initialPlaceholderTask;
        private readonly object _lock = new object();
        private HashSet<string>? nonCheckpointedEgresses;
        private HashSet<string>? waitingForDependencies;
        // Initialized at declaration since a dependency done signal from another substream
        // can arrive before Initialize has run on this state.
        private readonly HashSet<string> _preCompletedDependencies = new HashSet<string>();
        private Checkpoint? _currentCheckpoint;
        private bool _doingCheckpoint = false;
        // Cancelled on failure, the streams waited for may never get there.
        private readonly CancellationTokenSource _agreementAbort = new CancellationTokenSource();
        // Dependency of every cycle when other streams are connected: the version is agreed.
        private const string VersionAgreementDependency = "$version_agreement";
        // Set by a deferred stop, a stopped peer may never relay the agreement.
        private readonly TaskCompletionSource _stopRequested = new(TaskCreationOptions.RunContinuationsAsynchronously);
        // The cycle stopped waiting for agreement, its version must not be committed or compacted.
        private volatile bool _agreementSkippedForStop;
        private bool _initialCheckpointTaken = false;
        private bool _compactionStarted = false;
        // The transition swaps the state before Initialize runs, a cycle must not start before its setup.
        private bool _initialized;

        public override void EgressCheckpointDone(string name, ILockingEvent? lockingEvent)
        {
            Debug.Assert(_context != null, nameof(_context));

            if (_context.IsDisposed)
            {
                // A late ack must not commit while a dispose runs
                return;
            }

            if (lockingEvent != null && lockingEvent is not ICheckpointEvent)
            {
                // A late acknowledgement of a non checkpoint locking event, for example an
                // init watermarks event from the starting phase. Counting it would commit an
                // in-flight checkpoint before the barrier reached the egress.
                return;
            }

            lock (_context._checkpointLock)
            {
                if (nonCheckpointedEgresses == null)
                {
                    // No checkpoint has started in this state instance yet, the
                    // acknowledgement belongs to a cycle of a previous state instance and is
                    // ignored.
                    return;
                }
                nonCheckpointedEgresses.Remove(name);

                // Check if all egresses has done their checkpoint
                if (nonCheckpointedEgresses.Count == 0)
                {
                    StartCheckpointDoneTask();
                }
            }
        }

        public override void EgressDependenciesDone(string name, ILockingEvent? lockingEvent)
        {
            Debug.Assert(_context != null, nameof(_context));

            if (lockingEvent != null && lockingEvent is not ICheckpointEvent)
            {
                // See EgressCheckpointDone, a non checkpoint locking event must not be counted
                // towards checkpoint completion.
                return;
            }

            lock (_context._checkpointLock)
            {
                if (waitingForDependencies == null || !waitingForDependencies.Contains(name))
                {
                    if (name == VersionAgreementDependency)
                    {
                        // Belongs to one version only, it must never complete another cycle early.
                        return;
                    }
                    // This stream has not yet started checkpointing, but a dependency is already done
                    // Add it to pre completed
                    _context._logger.LogDebug("Operator {Operator} has completed dependencies before checkpoint started on stream {Stream}, marking as precompleted.", name, _context.streamName);
                    _preCompletedDependencies.Add(name);
                    return;
                }
                waitingForDependencies.Remove(name);
                _context._logger.LogDebug("Dependencies done for operator {Operator} on stream {Stream}, remaining: [{Remaining}], initial checkpoint taken: {InitialCheckpointTaken}", name, _context.streamName, string.Join(",", waitingForDependencies), _initialCheckpointTaken);

                // Check if all egresses has done their dependencies. Do not start
                // compaction once a teardown has moved the stream out of the running state,
                // it would write the state manager the teardown is about to dispose.
                // A dispose leaves the state, so check it here
                if (waitingForDependencies.Count > 0 || !_initialCheckpointTaken || _compactionStarted || _context.currentState != StreamStateValue.Running || _context.IsDisposed || _agreementAbort.IsCancellationRequested)
                {
                    return;
                }
                _compactionStarted = true;
                // The compaction is claimed as an in-flight state manager write here, at the
                // decision under the checkpoint lock, not when the thread pool runs the task:
                // a failure teardown's write wait could otherwise read zero in the scheduling
                // gap and dispose the state manager the queued compaction is about to write.
                // DoCompaction releases the count.
                System.Threading.Interlocked.Increment(ref _context._stateManagerWriteCount);
            }

            Task.Factory.StartNew(async (state) =>
            {
                var run = (RunningStreamState)state!;
                Debug.Assert(run._context != null);

                try
                {
                    await DoCompaction();
                }
                catch(Exception e)
                {
                    if (run._context.IsCurrentState(run)) await run._context.OnFailure(e);
                    return;
                }

                // Finish the checkpoint
                run.CheckpointCompleted();
                run._context._logger.CheckpointDone(_context.streamName);
            }, this, default, TaskCreationOptions.None, TaskScheduler.Default)
                .Unwrap();
        }

        private void StartCheckpointDoneTask()
        {
            Debug.Assert(_context != null, nameof(_context));

            _context._logger.StartCheckpointDoneTask(_context.streamName);
            // The commit is claimed as an in-flight state manager write here, at the decision
            // (the caller holds the checkpoint lock), not when the thread pool runs the task:
            // a failure teardown's write wait could otherwise read zero in the scheduling gap
            // and dispose the state manager the queued commit is about to write. On a fault
            // the task body releases the claim; on success it carries into the continuation,
            // which either releases it when the cycle returns to waiting for acknowledgements
            // or hands it over as the compaction claim. The deferred-stop watchdog would
            // otherwise read zero in the continuation's scheduling gap and fail a checkpoint
            // that is completing cleanly.
            System.Threading.Interlocked.Increment(ref _context._stateManagerWriteCount);
            Task.Factory.StartNew(async (state) =>
            {
                var run = (RunningStreamState)state!;
                Debug.Assert(run._context != null, nameof(_context));
                Debug.Assert(run._currentCheckpoint != null, nameof(_context));
                Debug.Assert(run.waitingForDependencies != null);

                try
                {
                    // Holds the task in the window between being scheduled and starting its
                    // work, the window a failure teardown races.
                    var scheduledHook = StreamContext.CheckpointCommitScheduledHookForTests;
                    if (scheduledHook != null)
                    {
                        await scheduledHook(run._context.streamName);
                    }

                    // Write the latest state
                    run._context._lastState = new StreamState(
                        run._currentCheckpoint.CheckpointTime,
                        _context._streamVersionInformation?.Hash ?? string.Empty);

                    run._context._stateManager.Metadata = run._context._lastState;

                    await _context.ForEachBlockAsync(async (key, block) =>
                    {
                        if (!run._context.IsCurrentState(run)) return;
                        await block.BeforeSaveCheckpoint();
                    });

                    if (!run._context.IsCurrentState(run)) return;

                    var commitHook = StreamContext.CheckpointCommitHookForTests;
                    if (commitHook != null)
                    {
                        await commitHook(run._context.streamName, run._context._stateManager.LastCompletedCheckpointVersion);
                    }

                    // Take state checkpoint
                    _context._logger.StartingStateManagerCheckpoint(_context.streamName);
                    await run._context._stateManager.CheckpointAsync(false);
                    _context._logger.StateManagerCheckpointDone(_context.streamName);

                    if (_context._notificationReciever != null)
                    {
                        _context._notificationReciever.OnCheckpointComplete(run._context._stateManager.LastCompletedCheckpointVersion);
                    }

                    await _context.ForEachIngressBlockAsync((key, block) =>
                    {
                        if (run._context.IsCurrentState(run) && block is IStreamIngressVertex streamIngressVertex)
                        {
                            return streamIngressVertex.CheckpointDone(run._context._stateManager.LastCompletedCheckpointVersion);
                        }
                        return Task.CompletedTask;
                    });
                    await _context.ForEachEgressBlockAsync((key, block) =>
                    {
                        return run._context.IsCurrentState(run) ? block.CheckpointDone(run._context._stateManager.LastCompletedCheckpointVersion) : Task.CompletedTask;
                    });
                    if (run._context.IsCurrentState(run)) run.WaitForVersionAgreementDependency(run._context._stateManager.LastCompletedCheckpointVersion);
                }
                catch
                {
                    // Faults and cancellation release here. Neither may enter the
                    // continuation's success path and release the same claim again.
                    System.Threading.Interlocked.Decrement(ref run._context._stateManagerWriteCount);
                    throw;
                }
            }, this)
                .Unwrap()
                 .ContinueWith(async (t, state) =>
                 {
                     RunningStreamState @this = (RunningStreamState)state!;
                     Debug.Assert(@this.waitingForDependencies != null);
                     if (t.IsFaulted || t.IsCanceled)
                     {
                         if (_context.IsCurrentState(@this))
                             await _context.OnFailure(t.Exception ?? (Exception)new TaskCanceledException(t));
                         return;
                     }

                     var gapHook = StreamContext.CheckpointPostCommitGapHookForTests;
                     if (gapHook != null)
                     {
                         await gapHook(_context.streamName);
                     }

                     lock (_context._checkpointLock)
                     {
                         _initialCheckpointTaken = true;
                         // Check if all egresses has done their dependencies. Do not start
                         // compaction once a teardown has moved the stream out of the running
                         // state, it would write the state manager the teardown disposes.
                         if (@this.waitingForDependencies.Count > 0 || _compactionStarted || !_context.IsCurrentState(@this))
                         {
                             // Releases the commit claim carried from the task body, the cycle
                             // now waits for acknowledgements (or a teardown owns the stream)
                             // and holds no in-flight write.
                             System.Threading.Interlocked.Decrement(ref _context._stateManagerWriteCount);
                             return;
                         }
                         _compactionStarted = true;
                         // The commit claim carried from the task body becomes the compaction
                         // claim, with no released gap in between that a deferred-stop
                         // watchdog could misread as an idle hang. DoCompaction releases it.
                     }

                     try
                     {
                         await DoCompaction();
                     }
                     catch (Exception e)
                     {
                         if (_context.IsCurrentState(this)) await _context.OnFailure(e);
                         return;
                     }


                     // Finish the checkpoint
                     @this.CheckpointCompleted();
                     _context._logger.CheckpointDone(_context.streamName);
                 }, this)
                 .Unwrap();
        }

        /// <summary>
        /// Waits outside the compaction claim, a stop deferred behind the cycle can still time
        /// out on it. Completes the agreement dependency like a peer acknowledgement would.
        /// </summary>
        private void WaitForVersionAgreementDependency(long version)
        {
            Debug.Assert(_context != null);
            if (!_context.HasVersionAgreements)
            {
                return;
            }
            _ = Task.Run(async () =>
            {
                try
                {
                    using var released = CancellationTokenSource.CreateLinkedTokenSource(_agreementAbort.Token);
                    var agreed = _context.WaitForVersionAgreement(version, released.Token);
                    if (!await AgreedWithinStopGrace(agreed))
                    {
                        _agreementSkippedForStop = true;
                        released.Cancel();
                        // Abandoned, a late fault must not go unobserved.
                        _ = agreed.ContinueWith(static t => _ = t.Exception, TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously);
                        _context._logger.LogDebug("Stream {stream} stops without waiting for version {version} to be agreed, the next start commits it.", _context.streamName, version);
                    }
                    else
                    {
                        await agreed;
                    }
                }
                catch (OperationCanceledException)
                {
                    // A failure or a dispose ended the cycle.
                    return;
                }
                catch (Exception e)
                {
                    if (_context.IsCurrentState(this)) await _context.OnFailure(e);
                    return;
                }
                // This instance, a successor state has its own cycle and its own dependencies.
                EgressDependenciesDone(VersionAgreementDependency, null);
            });
        }

        // How long a deferred stop waits for the agreement before its cycle skips it.
        internal static readonly TimeSpan StopAgreementReleaseGrace = TimeSpan.FromSeconds(1);

        // Test override per stream name, null keeps the default
        internal static Func<string, TimeSpan?>? StopAgreementReleaseGraceForTests;

        // Agreement first; after a stop, a grace from the later of the stop and this wait's start.
        private async Task<bool> AgreedWithinStopGrace(Task agreed)
        {
            Debug.Assert(_context != null);
            if (await Task.WhenAny(agreed, _stopRequested.Task) == agreed)
            {
                return true;
            }
            using var grace = new CancellationTokenSource();
            var graceTime = StopAgreementReleaseGraceForTests?.Invoke(_context.streamName) ?? StopAgreementReleaseGrace;
            var first = await Task.WhenAny(agreed, Task.Delay(graceTime, grace.Token));
            grace.Cancel();
            return first == agreed;
        }

        private async Task DoCompaction()
        {
            Debug.Assert(_context != null);

            // The in-flight write count for this compaction was taken at the decision point
            // that scheduled the task, not here: a failure teardown's write wait could
            // otherwise read zero in the scheduling gap and dispose the state manager the
            // queued compaction is about to write. This method releases the count.
            try
            {
                // A stop skipped the agreement, the version may still be rolled back.
                if (_agreementSkippedForStop) return;

                // Every connected stream is durable at it, the agreement was a dependency of the
                // cycle. Committed here so it lands before the next checkpoint prepares.
                await _context.CommitVersionOnEgresses(_context._stateManager.LastCompletedCheckpointVersion, this);

                if (!_context.IsCurrentState(this)) return;

                // Holds the task in the window between being scheduled and starting its work,
                // the window a failure teardown races.
                var scheduledHook = StreamContext.CompactionScheduledHookForTests;
                if (scheduledHook != null)
                {
                    await scheduledHook(_context.streamName);
                }

                var compactionHook = StreamContext.CompactionHookForTests;
                if (compactionHook != null)
                {
                    await compactionHook(_context.streamName);
                }

                if (!_context.IsCurrentState(this)) return;

                // After writing do compaction
                _context._logger.StartingCompactionOnVertices(_context.streamName);
                List<Task> tasks = new List<Task>();
                foreach (var ingressNode in _context.ingressBlocks)
                {
                    tasks.Add(ingressNode.Value.Compact());
                }
                foreach (var block in _context.propagatorBlocks)
                {
                    tasks.Add(block.Value.Compact());
                }
                foreach (var block in _context.egressBlocks)
                {
                    tasks.Add(block.Value.Compact());
                }

                await Task.WhenAll(tasks);

                if (!_context.IsCurrentState(this)) return;
                await _context._stateManager.Compact();
                _context._logger.CompactionDoneOnVertices(_context.streamName);
            }
            finally
            {
                System.Threading.Interlocked.Decrement(ref _context._stateManagerWriteCount);
            }
        }

        private void CheckpointCompleted(bool checkpointCommitted = true)
        {
            Debug.Assert(_context != null, nameof(_context));
            StreamStateValue? wishTransition = null;
            lock (_context._checkpointLock)
            {
                // A callback can acknowledge failure and finish normally after its run
                // has been fenced. It must not complete a successor's checkpoint.
                // Initial-data completion also releases its own placeholder during stop,
                // so fence it by placeholder identity rather than current state.
                if (checkpointCommitted)
                {
                    if (!_context.IsCurrentState(this)) return;
                }
                else if (_initialPlaceholderTask == null || !ReferenceEquals(_context.checkpointTask, _initialPlaceholderTask))
                {
                    return;
                }
                if (_context.RawStatus == StreamStatus.Failing)
                {
                    // If the stream was in the failure status, we can now set it to running to mark that it is operational
                    _context.SetStatus(StreamStatus.Running);
                }
                // Proven when a checkpoint commits above the restore version.
                // Initial data lands here too, without committing anything
                if (_context._stateManager.LastCompletedCheckpointVersion > _context._checkpointVersionAtLastFailure)
                {
                    System.Threading.Volatile.Write(ref _context._consecutiveFailures, 0);
                }
                if (checkpointCommitted)
                {
                    _context._minimumIntervalThrottleArmed = true;
                }
                if (_context.checkpointTask != null)
                {
                    if (!checkpointCommitted)
                    {
                        _initialPlaceholderTask = null;
                    }
                    _context.AbsorbCoveredPendingSchedule_NoLock();
                    _context.checkpointTask.SetResult();
                    _context.checkpointTask = null;
                    _currentCheckpoint = null;
                    _context._runningCheckpointVersion = default;

                    if (_context._wantedState == StreamStateValue.NotStarted ||
                        _context._wantedState == StreamStateValue.Deleting)
                    {
                        // A stop or delete was requested, a completed cycle is a safe point
                        // to honor it. Must not depend on a checkpoint being in progress,
                        // initial data completion also lands here without one.
                        _doingCheckpoint = false;
                        if (_context._wantedState == StreamStateValue.NotStarted ||
                            _context.currentState == StreamStateValue.Stopping)
                        {
                            // A stop that arrived while this placeholder held the checkpoint
                            // slot already transitioned the stream to Stopping, whose
                            // Initialize could only queue its stop cycle as inQueueCheckpoint
                            // because the slot was taken. Now that the slot is free the queued
                            // cycle must be promoted to a real schedule: the TransitionTo below
                            // is then a no-op (already Stopping) and nothing else would ever
                            // start the stop drain, hanging the stop forever. A failed
                            // promotion means a schedule already exists, fine during a stop, so
                            // it does not throw. A delete needs no promotion, it tears down
                            // directly in the deleting state and runs no checkpoint cycle, so
                            // scheduling one would only leave a checkpoint the deleting state
                            // ignores.
                            // A delete on a queued stop still needs the drain.
                            // Bypass the interval, a stop must never wait for it.
                            if (_context.inQueueCheckpoint.HasValue)
                            {
                                _context.CancelPendingSchedule_NoLock();
                            }
                            TryPromoteQueuedCheckpoint(forStopDrain: true);
                        }
                        // The transition takes the context lock and must not run under the
                        // checkpoint lock: checkpoint done acknowledgements from other
                        // substreams take the context lock first and the checkpoint lock
                        // second, transitioning here would deadlock with them.
                        wishTransition = _context._wantedState == StreamStateValue.Deleting
                            ? StreamStateValue.Deleting
                            : StreamStateValue.Stopping;
                    }
                    else
                    {
                        _doingCheckpoint = false;
                        if (_context.inQueueCheckpoint.HasValue && _context._scheduleCheckpointTask != null)
                        {
                            // Supersede any timer armed before this cycle finished (including one
                            // already firing and waiting on _contextLock): preserve both its uncovered
                            // obligation and any earlier deadline in the queued request, and cleanly
                            // cancel/dispose its CTS.
                            var supersededTime = _context._triggerCheckpointTime;
                            var superseded = _context.StripCoveredVersion_NoLock(_context.CancelPendingSchedule_NoLock());
                            if (!superseded.IsEmpty)
                            {
                                _context._queuedSchedule = _context._queuedSchedule.Merge(superseded);
                                if (supersededTime.HasValue)
                                {
                                    var supersededOffset = new DateTimeOffset(supersededTime.Value, TimeSpan.Zero);
                                    if (supersededOffset < _context.inQueueCheckpoint.Value)
                                    {
                                        _context.inQueueCheckpoint = supersededOffset;
                                    }
                                }
                            }
                        }
                        var promoted = TryPromoteQueuedCheckpoint();
                        Debug.Assert(
                            promoted || _context.IsDisposed || !_context.IsCurrentState(this),
                            "Queued checkpoint could not be promoted while stream is running.");
                    }
                }
            }
            if (wishTransition.HasValue)
            {
                TransitionTo(wishTransition.Value);
            }
        }

        /// <summary>
        /// Promotes a checkpoint that was queued while a cycle held the checkpoint slot to a
        /// real schedule, now that the slot is free. Returns true when nothing was queued, when
        /// the queued obligation is already covered or merged into an earlier live timer, or when
        /// a new schedule timer was armed. Returns false only when the stream is disposed or no
        /// longer in this running state. Must be called while holding the checkpoint lock.
        /// </summary>
        /// <param name="forStopDrain">True for a stop drain.</param>
        private bool TryPromoteQueuedCheckpoint(bool forStopDrain = false)
        {
            Debug.Assert(_context != null, nameof(_context));
            Debug.Assert(_context.checkpointTask == null, "TryPromoteQueuedCheckpoint must only run when no checkpoint holds the slot.");
            if (!_context.inQueueCheckpoint.HasValue)
            {
                return true;
            }
            if (_context.IsDisposed || (!forStopDrain && !_context.IsCurrentState(this)))
            {
                return false;
            }
            // A version would leak past the stop.
            var obligation = forStopDrain
                ? StreamContext.CheckpointScheduleObligation.FromVersion(null)
                : _context._queuedSchedule;
            // The queued deadline can carry a clamp.
            var span = forStopDrain
                ? TimeSpan.FromMilliseconds(1)
                : _context.inQueueCheckpoint.Value.Subtract(DateTimeOffset.UtcNow);
            if (span.TotalMilliseconds < 0)
            {
                span = TimeSpan.FromMilliseconds(1);
            }
            var outcome = _context.ScheduleCheckpointIn_NoLock(span, obligation, forStopDrain);
            if (outcome != StreamContext.ScheduleCheckpointResult.Disposed)
            {
                _context._queuedSchedule = default;
                _context.inQueueCheckpoint = null;
                return true;
            }
            return false;
        }

        public override Task Initialize(StreamStateValue previousState)
        {
            Debug.Assert(_context != null, nameof(_context));

            if (_context.RawStatus != StreamStatus.Failing)
            {
                // Failure status is removed when a checkpoint has been made, since a failure could happen in the middle of doing a checkpoint
                _context.SetStatus(StreamStatus.Running);
            }

            // Apply the pause gates when the stream was paused before it started or while
            // it recovered, the stream then comes up with its data paths gated.
            _context.SyncPauseGates();

            _context._logger.StreamIsInRunningState(_context.streamName);
            lock (_lock)
            {
                if (_initialBatchTask != null)
                {
                    return Task.CompletedTask;
                }

                lock (_context._checkpointLock)
                {
                    // Reset the checkpoint version after the stream is in a running state
                    _context._restoreCheckpointVersion = default;

                    // The first checkpoint after every start should be instant.
                    _context._minimumIntervalThrottleArmed = false;

                    // Dependencies done signals that arrived while the stream was starting are
                    // consumed by the first checkpoint
                    foreach (var earlyDependency in _context._earlyDependenciesDone)
                    {
                        _preCompletedDependencies.Add(earlyDependency);
                    }
                    _context._earlyDependenciesDone.Clear();

                    // Drop any startup-armed version requests already completed before this run.
                    _context.AbsorbCoveredPendingSchedule_NoLock();
                    _context.StripCoveredQueuedSchedule_NoLock();

                    if (_context._dataflowStreamOptions.WaitForCheckpointAfterInitialData)
                    {
                        // Set the checkpoint task to stop any other checkpoint from happening.
                        // _runningCheckpointVersion stays null: this is only a placeholder.
                        _initialPlaceholderTask = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        _context.checkpointTask = _initialPlaceholderTask;
                        _context._runningCheckpointVersion = default;
                    }
                    _initialized = true;
                    // A timer may have elapsed while the stream was starting. With an
                    // initial-data placeholder its completion promotes the request;
                    // without one, this transition must do so itself.
                    if (!_context._dataflowStreamOptions.WaitForCheckpointAfterInitialData)
                    {
                        TryPromoteQueuedCheckpoint();
                    }
                }

                _initialBatchTask = Task.Factory.StartNew(async () =>
                {
                    List<Task> tasks = new List<Task>();
                    foreach (var block in _context.ingressBlocks)
                    {
                        var key = block.Key;
                        // Signal to ingress blocks that all has been initialized and it can now start accepting data
                        tasks.Add(block.Value.InitializationCompleted().ContinueWith(t =>
                        {
                            _context._logger.LogDebug("Ingress {operator} completed its initial data, faulted: {faulted}", key, t.IsFaulted);
                            return t;
                        }).Unwrap());
                    }
                    await Task.WhenAll(tasks);
                    _context._logger.LogDebug("All ingress blocks completed their initial data");
                })
                    .Unwrap()
                    .ContinueWith((t) =>
                    {
                        lock (_lock)
                        {
                            _initialBatchTask = null;
                        }
                        if (t.IsFaulted)
                        {
                            return _context.OnFailure(t.Exception);
                        }
                        if (_context._dataflowStreamOptions.WaitForCheckpointAfterInitialData)
                        {
                            // Just clearing the placeholder, nothing was checkpointed.
                            CheckpointCompleted(checkpointCommitted: false);
                        }

                        return Task.CompletedTask;
                    })
                    .Unwrap();
            }
            return Task.CompletedTask;
        }

        public override Task OnFailure()
        {
            // A cycle waiting for the other streams would hold up the teardown.
            _agreementAbort.Cancel();
            return TransitionTo(StreamStateValue.Failure);
        }

        public override Task TriggerCheckpoint(bool isScheduled = false)
        {
            Debug.Assert(_context != null, nameof(_context));

            StreamStateValue? wishTransition = null;
            lock (_context._checkpointLock)
            {
                // If we are stopping or deleting, we should not do a checkpoint
                if (_context._wantedState == StreamStateValue.NotStarted ||
                    _context._wantedState == StreamStateValue.Deleting)
                {
                    // A stop or delete has been requested, no new checkpoint should start.
                    // The wish must be honored here, between checkpoints nothing else picks
                    // it up and the caller would wait forever.
                    if (isScheduled && !_context.TryConsumeFiringSchedule(out _))
                    {
                        // Superseded timer, a newer schedule owns the request.
                        return Task.CompletedTask;
                    }
                    if (_doingCheckpoint)
                    {
                        // A checkpoint is already in progress, its completion honors the
                        // wish.
                        return Task.CompletedTask;
                    }
                    wishTransition = _context._wantedState == StreamStateValue.Deleting
                        ? StreamStateValue.Deleting
                        : StreamStateValue.Stopping;
                }
            }
            if (wishTransition.HasValue)
            {
                // The transition takes the context lock and must run outside the checkpoint
                // lock, see CheckpointCompleted.
                TransitionTo(wishTransition.Value);
                return Task.CompletedTask;
            }
            return TriggerCheckpoint_StartCore(isScheduled);
        }

        private Task TriggerCheckpoint_StartCore(bool isScheduled)
        {
            Debug.Assert(_context != null, nameof(_context));
            StreamStateValue wishTransition;
            lock (_context._checkpointLock)
            {
                StreamContext.CheckpointScheduleObligation firedObligation = default;
                // Same lock scope as the cycle start, a replacement cannot interleave.
                if (isScheduled && !_context.TryConsumeFiringSchedule(out firedObligation))
                {
                    return Task.CompletedTask;
                }
                // The wish is re-checked under the lock: a stop or delete can set it between
                // the callers check and this point, starting a checkpoint here would then run
                // it concurrently with the stopping or deleting state working on the same
                // blocks and state manager.
                if (_context._wantedState == StreamStateValue.NotStarted ||
                    _context._wantedState == StreamStateValue.Deleting)
                {
                    if (_doingCheckpoint)
                    {
                        // A checkpoint is already in progress, its completion honors the wish.
                        return Task.CompletedTask;
                    }
                    wishTransition = _context._wantedState == StreamStateValue.Deleting
                        ? StreamStateValue.Deleting
                        : StreamStateValue.Stopping;
                }
                else
                {
                    if (!_initialized)
                    {
                        // A peer's barrier can schedule a cycle between the transition and Initialize: started now it
                        // would be overwritten by the initial data placeholder and run beside the next cycle.
                        var requeue = isScheduled ? firedObligation : StreamContext.CheckpointScheduleObligation.FromVersion(null);
                        _context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), requeue);
                        return Task.CompletedTask;
                    }
                    // A version-only timer armed during startup may already be covered once Running.
                    // Check before flipping _doingCheckpoint so a covered timer neither starts a
                    // spurious cycle nor marks the initial-data placeholder as an active checkpoint.
                    if (isScheduled && _context.IsObligationFullyCovered_NoLock(firedObligation))
                    {
                        return Task.CompletedTask;
                    }
                    // The wish check and the checkpoint start must share one lock scope. If
                    // the lock is released in between, a completing cycle can clear
                    // _doingCheckpoint and the new cycle would run without the flag that
                    // defers stop and delete while a checkpoint writes state.
                    _doingCheckpoint = true;

                    // Only support a single concurrent checkpoint for now for simplicity
                    if (_context.checkpointTask != null)
                    {
                        // Enqueue the checkpoint as soon as possible, preserving the firing timer's
                        // own obligation so covered version requests are dropped and uncovered
                        // requests keep their required version or unconditional status.
                        var requeue = isScheduled ? firedObligation : StreamContext.CheckpointScheduleObligation.FromVersion(null);
                        _context.TryScheduleCheckpointIn_NoLock(TimeSpan.FromMilliseconds(1), requeue);
                        return _context.checkpointTask.Task;
                    }
                    _context._logger.StartingCheckpoint(_context.streamName);

                    _initialCheckpointTaken = false;
                    _compactionStarted = false;
                    nonCheckpointedEgresses = new HashSet<string>();
                    waitingForDependencies = new HashSet<string>();
                    foreach (var key in _context.egressBlocks.Keys)
                    {
                        nonCheckpointedEgresses.Add(key);
                        waitingForDependencies.Add(key);
                    }
                    foreach(var key in _context.ingressBlocks.Keys)
                    {
                        waitingForDependencies.Add(key);
                    }
                    if (_context.HasVersionAgreements)
                    {
                        // Direct peers acknowledge, streams further away may not be durable yet.
                        waitingForDependencies.Add(VersionAgreementDependency);
                    }
                    foreach(var precompleted in _preCompletedDependencies)
                    {
                        waitingForDependencies.Remove(precompleted);
                    }
                    _preCompletedDependencies.Clear();
                    _context._logger.LogDebug("Checkpoint started on stream {Stream}, waiting for dependencies: [{Waiting}]", _context.streamName, string.Join(",", waitingForDependencies));
                    _context.checkpointTask = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var newTime = _context.producingTime + 1;
                    var checkpoint = new Checkpoint(_context.producingTime, newTime, _context._stateManager.CurrentVersion);
                    _context.producingTime = newTime;
                    _currentCheckpoint = checkpoint;
                    // Must be published before DoLockingEvent below so any concurrent or re-entrant
                    // version-qualified request sees this cycle as running under _checkpointLock.
                    _context._runningCheckpointVersion = checkpoint.CheckpointVersion;
                    // Absorb any already-armed timer whose only obligation is covered by this cycle
                    // while preserving unconditional and later-version obligations.
                    _context.AbsorbCoveredPendingSchedule_NoLock();
                    if (isScheduled && firedObligation.RequiredVersion.HasValue && firedObligation.RequiredVersion.Value > checkpoint.CheckpointVersion)
                    {
                        var nextVersion = checkpoint.CheckpointVersion + 1;
                        if (firedObligation.RequiredVersion.Value > nextVersion)
                        {
                            _context._logger.LogWarning(
                                "Stream {stream} checkpoint schedule requested version {requestedVersion} while starting version {runningVersion}; capping follow-up to {nextVersion}.",
                                _context.streamName,
                                firedObligation.RequiredVersion.Value,
                                checkpoint.CheckpointVersion,
                                nextVersion);
                        }
                        _context.TryScheduleCheckpointIn_NoLock(
                            TimeSpan.FromMilliseconds(1),
                            nextVersion);
                    }

                    foreach (var ingress in _context.ingressBlocks)
                    {
                        ingress.Value.DoLockingEvent(checkpoint);
                    }
                    return _context.checkpointTask.Task;
                }
            }
            // The transition takes the context lock and must run outside the checkpoint
            // lock, see CheckpointCompleted.
            TransitionTo(wishTransition);
            return Task.CompletedTask;
        }

        public override Task CallTrigger(string operatorName, string triggerName, object? state)
        {
            Debug.Assert(_context != null, nameof(_context));
            return _context.CallTrigger_Internal(operatorName, triggerName, state);
        }

        public override Task CallTrigger(string triggerName, object? state)
        {
            Debug.Assert(_context != null, nameof(_context));
            return _context.CallTrigger_Internal(triggerName, state);
        }

        public override Task AddTrigger(string operatorName, string triggerName, TimeSpan? schedule = null)
        {
            Debug.Assert(_context != null, nameof(_context));
            return _context.AddTrigger_Internal(operatorName, triggerName, schedule);
        }

        public override Task StartAsync()
        {
            return Task.CompletedTask;
        }

        public override Task DeleteAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            _context._wantedState = StreamStateValue.Deleting;
            lock (_context._checkpointLock)
            {
                if (_doingCheckpoint)
                {
                    // A checkpoint is in progress, deleting now would run concurrently with
                    // the state manager checkpoint and corrupt it. The wish is honored when
                    // the checkpoint completes, with the same bounded watchdog as a
                    // deferred stop.
                    _context._logger.LogDebug("Delete requested while a checkpoint is in progress, the delete runs when the checkpoint completes");
                    ArmDeferredWishWatchdog(_context, this, ObservedTask(_context, forDelete: true), forDelete: true);
                    return Task.CompletedTask;
                }
            }
            return TransitionTo(StreamStateValue.Deleting);
        }

        private static TaskCompletionSource? ObservedTask(StreamContext context, bool forDelete)
        {
            lock (context._checkpointLock)
            {
                return forDelete ? context._deleteTask : context._stopTask;
            }
        }

        /// <summary>
        /// Bounds a stop or delete that was deferred behind an in-progress checkpoint. The
        /// checkpoint can hang forever when another substream died mid cycle, a dead
        /// substream produces healthy looking empty fetches so nothing else detects it.
        /// After the drain timeout the stream fails so the failure handling honors the
        /// wish. The identity check makes sure the watchdog only fires for the request it
        /// was armed for, not for a later one after the stream was stopped and started
        /// again in the meantime. A checkpoint inside its local commit work is never
        /// interrupted, it is progressing and the wish is honored at its completion,
        /// failing there would run the failure teardown concurrently with the state
        /// manager checkpoint. A cycle that has decided to complete (compaction claimed,
        /// or the wish transition already chosen) is likewise left alone, only the wait
        /// for another substream's acknowledgements can hang.
        /// </summary>
        // Internal so tests can shorten it, holding a checkpoint across several watchdog
        // polls otherwise takes seconds per test.
        internal static TimeSpan DeferredWishWatchdogPollInterval = TimeSpan.FromSeconds(1);

        private static void ArmDeferredWishWatchdog(StreamContext context, RunningStreamState run, TaskCompletionSource? observedTask, bool forDelete)
        {
            var operation = forDelete ? "delete" : "stop";
            // A stop keeps the checkpoint, a delete needs no grace.
            var grace = forDelete ? DeferredWishWatchdogPollInterval : context._dataflowStreamOptions.StopDrainTimeout;
            _ = Task.Run(async () =>
            {
                await Task.Delay(grace);
                while (WatchdogStillWaiting(context, run, observedTask, forDelete) && context.currentState == StreamStateValue.Running)
                {
                    if (System.Threading.Volatile.Read(ref context._stateManagerWriteCount) > 0)
                    {
                        await Task.Delay(DeferredWishWatchdogPollInterval);
                        continue;
                    }
                    context._logger.LogWarning("The {operation} timed out waiting for the in-progress checkpoint on stream {stream}, failing the stream to complete it.", operation, context.streamName);
                    await context.OnFailure(new OperationCanceledException($"The {operation} timed out waiting for a checkpoint to complete."));
                    return;
                }
            });
        }

        /// <summary>
        /// Watchdog check for a deferred stop or delete. The checkpoint lock can itself be
        /// part of the hang the watchdog exists to break, so when it cannot be taken within
        /// a second the fields are read without it, a stale read only risks a spurious
        /// recovery, never a lost stop or delete.
        /// </summary>
        private static bool WatchdogStillWaiting(StreamContext context, RunningStreamState run, TaskCompletionSource? observedTask, bool forDelete)
        {
            bool lockTaken = false;
            try
            {
                Monitor.TryEnter(context._checkpointLock, TimeSpan.FromSeconds(1), ref lockTaken);
                if (!run._doingCheckpoint || run._compactionStarted)
                {
                    // The cycle has decided to complete: the wish transition was chosen when
                    // the checkpoint flag cleared, or compaction was claimed and completion
                    // follows it locally. The wish is honored at that completion, firing now
                    // would fail a cleanly completing checkpoint. New cycles cannot start
                    // while the wish is set, so neither flag can revert.
                    return false;
                }
                var wantedState = forDelete ? StreamStateValue.Deleting : StreamStateValue.NotStarted;
                var task = forDelete ? context._deleteTask : context._stopTask;
                return context._wantedState == wantedState && task != null && ReferenceEquals(task, observedTask);
            }
            finally
            {
                if (lockTaken)
                {
                    Monitor.Exit(context._checkpointLock);
                }
            }
        }

        public override Task StopAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            _context._wantedState = StreamStateValue.NotStarted;
            lock (_context._checkpointLock)
            {
                if (_doingCheckpoint)
                {
                    _context._logger.LogDebug("Stop requested while a checkpoint is in progress, the stop runs when the checkpoint completes");
                    ArmDeferredWishWatchdog(_context, this, ObservedTask(_context, forDelete: false), forDelete: false);
                    // Lets the agreement wait start its grace, a peer that stopped first may never relay it.
                    _stopRequested.TrySetResult();
                    return Task.CompletedTask;
                }
            }
            _context._logger.LogDebug("Stop requested, transitioning to stopping");

            // Never transition under the checkpoint lock, acks take context first.
            TransitionTo(StreamStateValue.Stopping);
            return Task.CompletedTask;
        }

    }
}
