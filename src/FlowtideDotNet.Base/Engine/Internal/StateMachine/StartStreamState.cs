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

using FlowtideDotNet.Base.Exceptions;
using FlowtideDotNet.Base.Utils;
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace FlowtideDotNet.Base.Engine.Internal.StateMachine
{
    internal class StartStreamState : StreamStateMachineState
    {
        private readonly object _lock = new object();
        private Task? _runningTask;
        private HashSet<string>? nonInitEgresses;
        private HashSet<string>? waitingForDependencies;
        // Cancelled when a failure supersedes this start. The start task itself keeps
        // running after the state machine transitions away; unobserved it would continue
        // initializing and start source and fetch tasks that nothing ever faults or awaits,
        // and every following restart then dies on the running tasks it left behind.
        private readonly CancellationTokenSource _startAbort = new CancellationTokenSource();

        // The version the blocks of this start initialize at, committed once it is agreed.
        private long _restoreVersion;
        private bool _initEventsDone;

        // The block generation this start created; the abandon may only claim the created
        // flag while the context still holds this generation, later it describes a
        // successor start's blocks.
        private int _myBlockGeneration;

        public override Task AddTrigger(string operatorName, string triggerName, TimeSpan? schedule = null)
        {
            Debug.Assert(_context != null, nameof(_context));
            return _context.AddTrigger_Internal(operatorName, triggerName, schedule);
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

        public override Task DeleteAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            // Transitioning to deleting directly would run the delete concurrently with the
            // in-flight start, both paths work on the same blocks and state manager. The
            // start is aborted through the failure path, the failure handling cleans up and
            // then honors the delete wish, see StopAsync for the same pattern.
            _context._wantedState = StreamStateValue.Deleting;
            _ = Task.Run(() => _context.OnFailure(new OperationCanceledException("The stream was deleted while it was starting.")));
            return Task.CompletedTask;
        }

        public override void EgressCheckpointDone(string name, ILockingEvent? lockingEvent)
        {
            Debug.Assert(_context != null, nameof(_context));

            if (lockingEvent is not InitWatermarksEvent)
            {
                // During startup the only checkpoint done this state tracks is the init
                // watermarks event it injects. A checkpoint event here is stale: a checkpoint
                // that was in flight when the aborted generation failed can have its
                // acknowledgement delivered late, after the stream restarted into this state
                // (a parallel egress fires it from an unconditional continuation). Counting it
                // would drop an egress from the init tracking before its real init watermarks
                // event was handled, firing InitEventsDone and transitioning to running before
                // watermark initialization completed.
                return;
            }

            lock (_context._checkpointLock)
            {
                if (nonInitEgresses == null || waitingForDependencies == null)
                {
                    // The init tracking sets are created near the end of startup, just before
                    // the init watermarks event is injected. An acknowledgement arriving before
                    // that cannot be one this state is waiting for, so it is ignored (dropping
                    // the removal below that would otherwise dereference a null set).
                    return;
                }
                nonInitEgresses.Remove(name);

                // Check if all egresses has done their checkpoint
                if (nonInitEgresses.Count == 0 && waitingForDependencies.Count == 0)
                {
                    _context._logger.WatermarkSystemInitialized(_context.streamName);
                    InitEventsDone();
                }
            }
        }

        public override void EgressDependenciesDone(string name, ILockingEvent? lockingEvent)
        {
            Debug.Assert(_context != null, nameof(_context));
            lock (_context._checkpointLock)
            {
                if (waitingForDependencies == null || !waitingForDependencies.Remove(name))
                {
                    // An extra signal during startup, for example a checkpoint acknowledgement
                    // from another substream that arrived before or during initialization.
                    // It must not be lost, the first checkpoint in the running state consumes it.
                    _context._earlyDependenciesDone.Add(name);
                    if (waitingForDependencies == null)
                    {
                        return;
                    }
                }

                // Check if all egresses has done their checkpoint
                if (nonInitEgresses != null && nonInitEgresses.Count == 0 && waitingForDependencies.Count == 0)
                {
                    _context._logger.WatermarkSystemInitialized(_context.streamName);
                    InitEventsDone();
                }
            }
        }

        private void InitEventsDone()
        {
            // Called under the checkpoint lock, more than once if a late signal arrives.
            if (_initEventsDone)
            {
                return;
            }
            _initEventsDone = true;
            // Claimed at the decision like a compaction, a teardown waits for the commit below.
            System.Threading.Interlocked.Increment(ref _context!._stateManagerWriteCount);
            _ = Task.Run(FinishStart);
        }

        /// <summary>
        /// Waits for the version every connected stream has. Restores that one if it is lower, else commits this one and runs.
        /// </summary>
        private async Task FinishStart()
        {
            Debug.Assert(_context != null, nameof(_context));
            bool committed = false;
            long? comeDownTo = null;
            try
            {
                try
                {
                    long? groupVersion;
                    _context._waitingForVersionAgreementAtStart = true;
                    try
                    {
                        groupVersion = await _context.WaitForGroupVersion(_startAbort.Token);
                    }
                    finally
                    {
                        _context._waitingForVersionAgreementAtStart = false;
                    }
                    StreamContext.GroupVersionReadHookForTests?.Invoke(_context.streamName, groupVersion);
                    if (StartAborted() || RollbackPending())
                    {
                        return;
                    }
                    if (groupVersion.HasValue && groupVersion.Value < _restoreVersion)
                    {
                        // Not every connected stream has this version, so it was never completed everywhere: the group
                        // starts at the highest version all have.
                        _context._logger.LogInformation("Stream {stream} restored version {version} but the connected streams only all have version {groupVersion}, restarting at that one.", _context.streamName, _restoreVersion, groupVersion.Value);
                        // Restarted below, after the write claim is released: the teardown waits for it.
                        comeDownTo = groupVersion.Value;
                        return;
                    }
                    // The streams above the group's version come down first, nobody runs before the group is at one version.
                    long? loweredTo;
                    _context._waitingForVersionAgreementAtStart = true;
                    try
                    {
                        loweredTo = await _context.WaitForGroupSettled(_startAbort.Token);
                    }
                    finally
                    {
                        _context._waitingForVersionAgreementAtStart = false;
                    }
                    if (StartAborted() || RollbackPending())
                    {
                        return;
                    }
                    if (loweredTo.HasValue && loweredTo.Value < _restoreVersion)
                    {
                        // A connected stream came back below the version read, the group starts at the lower one.
                        _context._logger.LogInformation("Stream {stream} read the group's version {version} but a connected stream came back below it, restarting at {groupVersion}.", _context.streamName, _restoreVersion, loweredTo.Value);
                        comeDownTo = loweredTo.Value;
                        return;
                    }
                    // The claims report a drop only below this start's own version.
                    Debug.Assert(!loweredTo.HasValue, "A lowered group version at or above the restore version.");
                    await _context.CommitVersionOnEgresses(_restoreVersion, this);
                    committed = true;
                }
                finally
                {
                    System.Threading.Interlocked.Decrement(ref _context._stateManagerWriteCount);
                    if (comeDownTo.HasValue && !StartAborted())
                    {
                        var comeDownVersion = comeDownTo.Value;
                        _context.ForEachVersionAgreement(agreement => agreement.ComingDownTo(comeDownVersion));
                        await _context.FailAndRollback(null, comeDownVersion);
                    }
                }
                if (StartAborted() || RollbackPending())
                {
                    // Superseded while the sinks committed, the failure on its way decides.
                    return;
                }
                // A stale transition is ignored, the context checks the calling state.
                await _context.TransitionToRunning(this);
                if (_context.currentState == StreamStateValue.Running)
                {
                    _context.ForEachVersionAgreement(agreement => agreement.StartCompleted());
                }
            }
            catch (OperationCanceledException) when (_startAbort.IsCancellationRequested || _context.IsDisposed)
            {
                // A failure, stop, delete or dispose superseded this start.
            }
            catch (Exception e)
            {
                if (_startAbort.IsCancellationRequested || _context.IsDisposed)
                {
                    // An error of a start that is already over must not fail its successor.
                    _context._logger.LogWarning(e, "The superseded start of stream {stream} failed while it finished, committed: {committed}.", _context.streamName, committed);
                    return;
                }
                await _context.OnFailure(e);
            }
        }

        private bool RollbackPending()
        {
            Debug.Assert(_context != null, nameof(_context));
            lock (_context._checkpointLock)
            {
                // Lowered by a peer after this start restored, the failure is on its way.
                return _context._restoreCheckpointVersion.HasValue && _context._restoreCheckpointVersion.Value < _restoreVersion;
            }
        }

        public override async Task Initialize(StreamStateValue previousState)
        {
            Debug.Assert(_context != null, nameof(_context));
            _context._logger.StartingStream(_context.streamName);

            if (_context.RawStatus != StreamStatus.Failing)
            {
                // We only set starting if we are not failing.
                // Failure goes directly to running if everything is ok.
                _context.SetStatus(StreamStatus.Starting);
            }

            if (previousState == StreamStateValue.NotStarted)
            {
                await StartStream();
            }
            else
            {
                lock (_lock)
                {
                    if (_runningTask == null)
                    {
                        _runningTask = Task.Factory.StartNew(async () =>
                        {
                            await StartStream();
                        })
                            .Unwrap()
                            .ContinueWith(async (t, state) =>
                            {
                                StartStreamState run = (StartStreamState)state!;
                                Debug.Assert(run._context != null, nameof(_context));
                                // An aborted start was torn down already, its fault would fail a successor start.
                                if (t.IsFaulted && !run._startAbort.IsCancellationRequested)
                                {
                                    // Wait some time between starting up.
                                    await Task.Delay(100);
                                    await run._context.OnFailure(t.Exception);
                                }
                            }, this)
                            .Unwrap();
                    }
                }
            }
        }

        public override Task OnFailure()
        {
            // Cancelled before the transition so the in-flight start observes it before the
            // failure teardown reads what the start has created.
            _startAbort.Cancel();
            // On failures, transition to the failure state
            return TransitionTo(StreamStateValue.Failure);
        }

        public override Task StartAsync()
        {
            return Task.CompletedTask;
        }

        public override Task TriggerCheckpoint(bool isScheduled = false)
        {
            Debug.Assert(_context != null, nameof(_context));
            if (isScheduled)
            {
                lock (_context._checkpointLock)
                {
                    // Keep an elapsed request until startup completes. Retrying on a
                    // ten-second timer can exceed a connected peer's stop deadline.
                    if (_context.TryConsumeFiringSchedule(out var firedObligation))
                    {
                        if (!_context.inQueueCheckpoint.HasValue)
                        {
                            _context.inQueueCheckpoint = DateTimeOffset.UtcNow;
                            _context._queuedSchedule = firedObligation;
                        }
                        else
                        {
                            _context._queuedSchedule = _context._queuedSchedule.Merge(firedObligation);
                        }
                    }
                }
            }
            // Will do no checkpoints during startup
            return Task.CompletedTask;
        }

        private async Task StartStream()
        {
            Debug.Assert(_context != null, nameof(_context));

            var beforeGateHook = StreamContext.StartupBeforeGateRegistrationHookForTests;
            if (beforeGateHook != null)
            {
                await beforeGateHook(_context.streamName);
            }

            // Serialize the state manager region across starts.
            var initGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Task? predecessorInitGate;
            lock (_context._blockClaimLock)
            {
                predecessorInitGate = _context._inFlightStartInitGate;
                _context._inFlightStartInitGate = initGate.Task;
            }

            try
            {
                if (predecessorInitGate != null)
                {
                    await predecessorInitGate;
                }

                // A superseded start must skip the shared setup.
                if (StartAborted())
                {
                    return;
                }

                // Clear all triggers, they have to be readded by the stream
                await _context.ClearTriggers();
                // Enable trigger registration
                _context.EnableTriggerRegistration();


                long? restoreVersion;
                lock (_context._checkpointLock)
                {
                    restoreVersion = _context._restoreCheckpointVersion;
                }

                // This start creates the blocks below; a failure before that must not run the
                // block teardown.
                lock (_context._blockClaimLock)
                {
                    _context._blocksCreated = 0;
                }

                if (StartAborted())
                {
                    return;
                }

                // Initialize state
                await _context._stateManager.InitializeAsync(_context._streamVersionInformation, restoreVersion);

                if (StartAborted())
                {
                    return;
                }
                _context._lastState = _context._stateManager.Metadata;
                _context._startCheckpointVersion = _context._stateManager.CurrentVersion;
                if (_context._lastState == null)
                {
                    _context._lastState = await _context.stateHandler.LoadLatestState(_context.streamName);
                    if (_context._lastState == null)
                    {
                        _context._lastState = StreamState.NullState;
                    }
                }
                else
                {
                    if (_context._streamVersionInformation != null)
                    {
                        _context._logger.CheckingStreamHashConsistency(_context.streamName);
                        if (_context._streamVersionInformation.Hash != _context._lastState.StreamHash)
                        {
                            throw new InvalidOperationException("Stream plan hash stored in storage is different than the hash used.");
                        }
                    }
                }

                // Seed the producing time with the wall clock so checkpoint times stay unique
                // across a rollback. The restored time comes from the state manager metadata,
                // which rolls back together with the state, so seeding with restored time + 1
                // alone would mint the same times as the aborted epoch, whose barriers can still
                // be in flight in exchange queues and messages between substreams. The pairing of
                // checkpoint barriers between substreams relies on the times being unique. The
                // max guards against a wall clock that moved backwards.
                _context.producingTime = Math.Max(_context._lastState.Time + 1, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

                if (StartAborted())
                {
                    return;
                }

                // Create the blocks
                _context._logger.SettingUpBlocks(_context.streamName);
                _context.ForEachBlock((key, block) =>
                {
                    block.Setup(_context.streamName, key);
                    block.CreateBlock();
                });
                lock (_context._blockClaimLock)
                {
                    _context._blockGeneration++;
                    _myBlockGeneration = _context._blockGeneration;
                    _context._blocksCreated = 1;
                }
                // Link the blocks
                _context._logger.LinkingBlocks(_context.streamName);
                _context.ForEachBlock((key, block) =>
                {
                    block.Link();
                });

                var blockInitHook = StreamContext.StartupDuringBlockInitHookForTests;
                if (blockInitHook != null)
                {
                    await blockInitHook(_context.streamName);
                }

                if (StartAborted())
                {
                    // Abandon before initializing the blocks.
                    await AbandonStartedBlocks();
                    return;
                }

                _restoreVersion = _context._stateManager.LastCompletedCheckpointVersion;
                // Claims from an earlier run must not count, version numbers are reused.
                _context.ForEachVersionAgreement(agreement => agreement.ResetAgreement());

                try
                {
                    _context._logger.InitializingPropagatorBLocks(_context.streamName);
                    foreach (var block in _context.propagatorBlocks)
                    {
                        if (StartAborted())
                        {
                            // Superseded: a failure leaves the blocks to its teardown, a dispose has the abandon below take them.
                            break;
                        }
                        TagList tags = new TagList()
                        {
                            { "stream", _context.streamName },
                            { "operator", block.Key }
                        };
                        var blockStateClient = _context._stateManager.GetOrCreateClient(block.Key, tags);
                        VertexHandler vertexHandler = new VertexHandler(
                            _context.streamName,
                            block.Key,
                            _context.TryScheduleCheckpointIn,
                            _context.AddTrigger,
                            _context._streamMetrics.GetOrCreateVertexMeter(block.Key, () => block.Value.DisplayName),
                            blockStateClient,
                            _context.loggerFactory,
                            _context._streamMemoryManager.CreateOperatorMemoryManager(block.Key),
                            (exception, version) => _context.RequestFailure(_myBlockGeneration, exception, version),
                            _context._dataflowStreamOptions.StopDrainTimeout);
                        await block.Value.Initialize(block.Key, _context._stateManager.LastCompletedCheckpointVersion, _context._stateManager.CurrentVersion, vertexHandler, _context._streamVersionInformation);
                        if (StartAborted())
                        {
                            await AbandonStartedBlocks();
                            return;
                        }
                    }

                    _context._logger.InitializingEgressBlocks(_context.streamName);
                    foreach (var block in _context.egressBlocks)
                    {
                        if (StartAborted())
                        {
                            // Superseded: a failure leaves the blocks to its teardown, a dispose has the abandon below take them.
                            break;
                        }
                        TagList tags = new TagList()
                        {
                            { "stream", _context.streamName },
                            { "operator", block.Key }
                        };
                        var blockStateClient = _context._stateManager.GetOrCreateClient(block.Key, tags);
                        VertexHandler vertexHandler = new VertexHandler(
                            _context.streamName,
                            block.Key,
                            _context.TryScheduleCheckpointIn,
                            _context.AddTrigger,
                            _context._streamMetrics.GetOrCreateVertexMeter(block.Key, () => block.Value.DisplayName),
                            blockStateClient,
                            _context.loggerFactory,
                            _context._streamMemoryManager.CreateOperatorMemoryManager(block.Key),
                            (exception, version) => _context.RequestFailure(_myBlockGeneration, exception, version),
                            _context._dataflowStreamOptions.StopDrainTimeout);
                        await block.Value.Initialize(block.Key, _context._stateManager.LastCompletedCheckpointVersion, _context._stateManager.CurrentVersion, vertexHandler, _context._streamVersionInformation);
                        if (StartAborted())
                        {
                            await AbandonStartedBlocks();
                            return;
                        }
                        block.Value.SetCheckpointDoneFunction(_context.EgressCheckpointDone, _context.EgressDependenciesDone);
                    }

                    _context._logger.InitializingIngressBlocks(_context.streamName);
                    foreach (var block in _context.ingressBlocks)
                    {
                        if (StartAborted())
                        {
                            // Superseded: a failure leaves the blocks to its teardown, a dispose has the abandon below take them.
                            break;
                        }
                        TagList tags = new TagList()
                        {
                            { "stream", _context.streamName },
                            { "operator", block.Key }
                        };
                        var blockStateClient = _context._stateManager.GetOrCreateClient(block.Key, tags);
                        VertexHandler vertexHandler = new VertexHandler(
                            _context.streamName,
                            block.Key,
                            _context.TryScheduleCheckpointIn,
                            _context.AddTrigger,
                            _context._streamMetrics.GetOrCreateVertexMeter(block.Key, () => block.Value.DisplayName),
                            blockStateClient,
                            _context.loggerFactory,
                            _context._streamMemoryManager.CreateOperatorMemoryManager(block.Key),
                            (exception, version) => _context.RequestFailure(_myBlockGeneration, exception, version),
                            _context._dataflowStreamOptions.StopDrainTimeout);
                        await block.Value.Initialize(block.Key, _context._stateManager.LastCompletedCheckpointVersion, _context._stateManager.CurrentVersion, vertexHandler, _context._streamVersionInformation);
                        if (StartAborted())
                        {
                            await AbandonStartedBlocks();
                            return;
                        }
                        block.Value.SetDependenciesDoneFunction(_context.EgressDependenciesDone);
                    }
                }
                catch (Exception e)
                {
                    if (StartAborted() || _context.IsDisposed)
                    {
                        // An error of a start that is already over must not fail its successor.
                        _context._logger.LogDebug(e, "The superseded start of stream {stream} failed while initializing its blocks.", _context.streamName);
                        await AbandonStartedBlocks();
                        return;
                    }
                    await _context.OnFailure(e);
                    return;
                }

                if (StartAborted())
                {
                    await AbandonStartedBlocks();
                    return;
                }

                // Initialized, not merely restored. Announced inside the gate: a successor start
                // resets the agreement only after this, a superseded start cannot announce into it.
                _context.ForEachVersionAgreement(agreement => agreement.AnnounceInitialized(_restoreVersion));
            }
            finally
            {
                // A successor may now run its own setup.
                initGate.TrySetResult();
            }

            var completionTasks = _context.GetCompletionTasks();

            var failureWatchers = new Task[completionTasks.Count];
            var watcherState = new FailureWatcherState(_context, _myBlockGeneration);
            for (int i = 0; i < completionTasks.Count; i++)
            {
                failureWatchers[i] = completionTasks[i].ContinueWith(
                    static (completed, state) =>
                    {
                        if (!completed.IsFaulted)
                        {
                            return Task.CompletedTask;
                        }
                        var watcher = (FailureWatcherState)state!;
                        if (watcher.Context.IsBlockStopException(completed.Exception))
                        {
                            return Task.CompletedTask;
                        }
                        if (Interlocked.Exchange(ref watcher.Reported, 1) != 0)
                        {
                            return Task.CompletedTask;
                        }
                        return watcher.Context.RequestFailure(watcher.Generation, completed.Exception, null);
                    },
                    watcherState,
                    CancellationToken.None,
                    global::DataflowStream.dataflow.Internal.Common.GetContinuationOptions(),
                    TaskScheduler.Default).Unwrap();
            }
            _context._onFailureTask = Task.WhenAll(failureWatchers);

            // Run an init locking event through the stream to initialize information such as watermarks.
            // Watermark initialization must go through this flow so all blocks know what watermarks will pass through it.
            // Since a source can be joined with itself some blocks will get the same watermark from multiple inputs.
            _context._logger.InitializingWatermarkSystem(_context.streamName);
            var startupHook = StreamContext.StartupBeforeInitTrackingHookForTests;
            if (startupHook != null)
            {
                await startupHook(_context.streamName);
            }
            if (StartAborted())
            {
                await AbandonStartedBlocks();
                return;
            }
            nonInitEgresses = _context.egressBlocks.Keys.ToHashSet();
            waitingForDependencies = _context.egressBlocks.Keys.Union(_context.ingressBlocks.Keys).ToHashSet();
            foreach (var ingress in _context.ingressBlocks)
            {
                ingress.Value.DoLockingEvent(new InitWatermarksEvent());
            }
        }

        /// <summary>
        /// True when a failure superseded this start. The start abandons itself at the next
        /// phase boundary instead of continuing to initialize a stream the state machine has
        /// already moved away from.
        /// </summary>
        private bool StartAborted()
        {
            Debug.Assert(_context != null, nameof(_context));
            if (_context.IsDisposed)
            {
                // A start still running when the dispose landed is abandoned
                _context._logger.LogInformation("The start of stream {stream} was superseded by a dispose, abandoning it.", _context.streamName);
                return true;
            }
            if (!_startAbort.IsCancellationRequested)
            {
                return false;
            }
            _context._logger.LogInformation("The start of stream {stream} was superseded by a failure, abandoning it.", _context.streamName);
            return true;
        }

        /// <summary>
        /// Tears down the blocks this start created when a dispose abandoned it; exactly one
        /// party cleans, a dispose must not run twice.
        /// Only the blocks THIS start created may be claimed: when the abandon runs late the
        /// teardown has already cleaned them and a successor start's blocks own the flag -
        /// touching those faults the successor mid start and wedges the stream.
        /// </summary>
        private sealed class FailureWatcherState
        {
            public readonly StreamContext Context;
            public readonly int Generation;
            public int Reported;

            public FailureWatcherState(StreamContext context, int generation)
            {
                Context = context;
                Generation = generation;
            }
        }

        private async Task AbandonStartedBlocks()
        {
            Debug.Assert(_context != null, nameof(_context));
            if (_startAbort.IsCancellationRequested && !_context.IsDisposed)
            {
                // The failure teardown claims them after this start's gate and calls OnFailure.
                return;
            }
            await _context._blockTeardownGate.WaitAsync();
            try
            {
                lock (_context._blockClaimLock)
                {
                    if (_context._blockGeneration != _myBlockGeneration || _context._blocksCreated == 0)
                    {
                        return;
                    }
                    _context._blocksCreated = 0;
                }
                _context.ForEachBlock((key, block) =>
                {
                    block.Fault(new BlockStopException("The start was abandoned, the stream was disposed."));
                });
                await _context.WaitForBlocksToComplete("Start");
                await _context.WaitForVertexCancellation();
                await _context.ForEachBlockAsync(async (key, block) =>
                {
                    await block.DisposeAsync();
                });
            }
            finally { _context._blockTeardownGate.Release(); }

        }

        public override Task StopAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            _context._wantedState = StreamStateValue.NotStarted;
            // Failure path aborts the start, honors stop wish, nothing committed.
            _ = Task.Run(() => _context.OnFailure(new OperationCanceledException("The stream was stopped while it was starting.")));
            return Task.CompletedTask;
        }
    }
}
