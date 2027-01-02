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
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Metrics.Counter;
using FlowtideDotNet.Base.Metrics.Gauge;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Base.Engine.Internal.StateMachine
{
    internal class StreamContext : IStreamTriggerCaller, IAsyncDisposable
    {
        private static readonly ActivitySource s_exceptionActivitySource = new ActivitySource("FlowtideDotNet.Base.StreamException");

        internal readonly string streamName;
        internal readonly string version;
        internal readonly Dictionary<string, IStreamVertex> propagatorBlocks;
        internal readonly Dictionary<string, IStreamIngressVertex> ingressBlocks;
        internal readonly Dictionary<string, IStreamEgressVertex> egressBlocks;
        internal readonly Dictionary<string, IStreamVertex> _blockLookup;
        internal readonly IStateHandler stateHandler;
        internal readonly StreamMetrics _streamMetrics;
        internal readonly StreamNotificationReceiver? _notificationReciever;
        private readonly StateManagerOptions stateManagerOptions;
        private readonly ILoggerFactory? loggerFactory1;
        internal readonly ILoggerFactory loggerFactory;
        internal readonly object _checkpointLock;
        internal readonly Dictionary<string, List<OperatorTrigger>> _triggers;
        internal readonly object _triggerLock;
        private sealed class CustomScheduleKeyGate
        {
            public readonly SemaphoreSlim Semaphore = new SemaphoreSlim(1, 1);
            public int ActiveUsers;
            public bool DeferredClearRemoval;
        }

        private Dictionary<(string OperatorName, string TriggerName), CustomScheduleKeyGate>? _customScheduleKeyGates;
        private CancellationTokenSource? _triggerRegistrationCts;
        internal readonly IStreamScheduler _streamScheduler;
        private readonly object _contextLock = new object();
        internal readonly StreamVersionInformation? _streamVersionInformation;
        internal readonly DataflowStreamOptions _dataflowStreamOptions;
        internal readonly IStreamMemoryManager _streamMemoryManager;
        private readonly Meter _contextMeter;
        internal long? _restoreCheckpointVersion;
        // Cancelled by the dispose, ends waits for the other streams.
        private readonly CancellationTokenSource _disposeCancellation = new CancellationTokenSource();

        internal StreamState? _lastState;
        internal long producingTime = 0;
        internal Task? _onFailureTask;
        internal TaskCompletionSource? checkpointTask;
        internal DateTimeOffset? inQueueCheckpoint;
        // CheckpointVersion of the currently running real checkpoint cycle (never set for the
        // initial-data placeholder). Guarded by _checkpointLock.
        internal long? _runningCheckpointVersion;
        // Obligation carried by the armed schedule timer (_scheduleCheckpointTask). Guarded by _checkpointLock.
        internal CheckpointScheduleObligation _pendingSchedule;
        // Obligation carried by inQueueCheckpoint. Guarded by _checkpointLock.
        internal CheckpointScheduleObligation _queuedSchedule;

        internal readonly struct CheckpointScheduleObligation
        {
            public bool HasUnconditional { get; }
            public long? RequiredVersion { get; }

            public CheckpointScheduleObligation(bool hasUnconditional, long? requiredVersion)
            {
                HasUnconditional = hasUnconditional;
                RequiredVersion = requiredVersion;
            }

            public static CheckpointScheduleObligation FromVersion(long? checkpointVersion) =>
                checkpointVersion.HasValue
                    ? new(hasUnconditional: false, requiredVersion: checkpointVersion.Value)
                    : new(hasUnconditional: true, requiredVersion: null);

            public bool IsEmpty => !HasUnconditional && !RequiredVersion.HasValue;

            public CheckpointScheduleObligation Merge(CheckpointScheduleObligation other)
            {
                long? requiredVersion = RequiredVersion.HasValue && other.RequiredVersion.HasValue
                    ? Math.Max(RequiredVersion.Value, other.RequiredVersion.Value)
                    : RequiredVersion ?? other.RequiredVersion;
                return new CheckpointScheduleObligation(HasUnconditional || other.HasUnconditional, requiredVersion);
            }
        }

        /// <summary>
        /// Dependencies done signals that arrived while the stream was still starting, for
        /// example checkpoint acknowledgements from other substreams. They are consumed by the
        /// first checkpoint in the running state. Guarded by <see cref="_checkpointLock"/>.
        /// </summary>
        internal readonly HashSet<string> _earlyDependenciesDone = new HashSet<string>();

        internal TaskCompletionSource? _stopTask;
        // Completed when a requested delete has fully finished, guarded by _checkpointLock.
        internal TaskCompletionSource? _deleteTask;

        private StreamStateMachineState? _state = null;

        internal Task? _scheduleCheckpointTask;
        internal DateTime? _triggerCheckpointTime;
        internal CancellationTokenSource? _scheduleCheckpointCancelSource;
        // Timer whose trigger is in flight, guarded by _contextLock.
        private CancellationTokenSource? _firingSchedule;

        // Volatile, written and read under different locks.
        internal volatile StreamStateValue currentState;
        // Per-run tick loop session, guarded by _contextLock. Cancelled on NotStarted/Deleting/Deleted/Dispose.
        private RunLoopSession? _activeRunSession;
        // Volatile: written by stop/delete on caller threads, read by the state machine on its own
        // threads, often outside locks. The honoring points tolerate the check-then-act window by
        // re-checking at every safe point.
        internal volatile StreamStateValue _wantedState;

        // Counts state manager writes in flight (checkpoint commit and compaction). A teardown must
        // wait for zero before faulting/disposing, or it corrupts the state manager. A counter, not a
        // flag, so overlapping spans across a failure epoch don't let one finishing clear the guard.
        internal int _stateManagerWriteCount;

        // A disposed context is terminal, volatile to avoid taking _contextLock
        private volatile bool _disposed;

        // True only after a coordinated graceful stop finishes without faulting or timing out.
        private volatile bool _lastStopWasClean;

        // Once a dispose has claimed the teardown
        private int _disposeClaimed;

        // Disposed last, after the teardown.
        private readonly IAsyncDisposable[] _ownedResources;

        // Failures in a row since the last proven recovery
        internal int _consecutiveFailures;
        // A failure of this stream itself waits to be counted, restarts for a connected stream's recovery are not counted.
        internal int _realFailurePending;

        // The version the stream came back at
        internal long _checkpointVersionAtLastFailure = -1;

        // One while the vertices' dataflow blocks exist, set after every CreateBlock pass and
        // zeroed when a start begins. A failure before the blocks were created (for example
        // storage initialization) must skip the block teardown, the operations assume created
        // blocks. Torn down by exactly one party: a superseded start and the failure teardown
        // can race to clean the same blocks, so the cleaner CLAIMS the flag under the claim
        // lock and a dispose is never run twice. The generation counts CreateBlock passes: a
        // superseded start may only claim while the generation still matches the one it
        // created, otherwise the flag describes a successor start's blocks - claiming those
        // faulted the successor mid start and wedged the stream. All flag and generation
        // transitions happen under _blockClaimLock; they are cold control-plane paths.
        internal int _blocksCreated;
        internal int _blockGeneration;
        internal readonly SemaphoreSlim _blockTeardownGate = new(1, 1);
        internal readonly object _blockClaimLock = new object();
        private int _vertexCancellationGeneration = -1;
        private Task _vertexCancellationTask = Task.CompletedTask;

        // Serializes the state manager region across starts. Guarded by _blockClaimLock.
        internal Task? _inFlightStartInitGate;

        // Test hooks, null in production. Each gets the stream name so a test can filter to its own
        // stream: CheckpointCommitHookForTests awaits inside the commit (so a test can hold a write in
        // flight), CompactionScheduledHookForTests awaits at the entry of a scheduled compaction task
        // (so a test can hold it in the gap between being scheduled and doing its work),
        // CompactionHookForTests awaits inside the compaction write, BeforeFailureDisposeForTests
        // fires as the failure teardown disposes blocks, and RestoreVersionForTests reports the
        // rollback version.
        internal static Func<string, long, Task>? CheckpointCommitHookForTests;
        internal static Func<string, Task>? CheckpointCommitScheduledHookForTests;
        // Awaited in the commit task's continuation before the compaction decision, so a test
        // can hold the cycle in the scheduling gap between the commit and its completion.
        internal static Func<string, Task>? CheckpointPostCommitGapHookForTests;
        internal static Func<string, Task>? CompactionScheduledHookForTests;
        internal static Func<string, Task>? CompactionHookForTests;
        internal static Action<string>? BeforeFailureDisposeForTests;
        internal static Action<string, long>? RestoreVersionForTests;
        // Awaited during startup after the blocks are initialized but before the init tracking
        // sets are created and the init watermarks event is injected, so a test can hold the
        // stream in the Starting phase and deliver a spurious egress checkpoint done into that
        // window.
        internal static Func<string, Task>? StartupBeforeInitTrackingHookForTests;
        // Test hook: park during block setup.
        internal static Func<string, Task>? StartupDuringBlockInitHookForTests;
        // Test hook: park before gate registration.
        internal static Func<string, Task>? StartupBeforeGateRegistrationHookForTests;
        // Test hook: park after a delete gives up.
        internal static Func<string, Task>? DeleteGaveUpHookForTests;
        // Test hook: blocks a fired schedule timer before it triggers.
        internal static Action<string>? ScheduledCheckpointFiredHookForTests;
        // Test hook: the start read the group's version.
        internal static Action<string, long?>? GroupVersionReadHookForTests;

        private StreamStatus _streamStatus;

        internal object _pauseLock = new object();
        private StreamStatus _statusBeforePause;
        internal TaskCompletionSource? _pauseSource;
        private IOptionsMonitor<FlowtidePauseOptions>? _pauseMonitor;

        /// <summary>
        /// Enables or disables trigger registration, used often during failures
        /// </summary>
        private bool _triggersEnabled = true;
        // Monotonic trigger generation guarded by _triggerLock; incremented on cancel/clear so late
        // scheduled dispatches from a prior run cannot execute in a successor run.
        private long _triggerGeneration = 1;

        private static readonly AsyncLocal<long> s_ambientRegistrationGeneration = new AsyncLocal<long>();
        private static readonly AsyncLocal<long> s_ambientDispatchGeneration = new AsyncLocal<long>();

        internal static long AmbientRegistrationGeneration => s_ambientRegistrationGeneration.Value;

        internal static long SwapAmbientDispatchGeneration(long generation)
        {
            var previous = s_ambientDispatchGeneration.Value;
            s_ambientDispatchGeneration.Value = generation;
            return previous;
        }

        private sealed class RunLoopSession
        {
            private readonly object _gate = new object();
            private CancellationTokenSource? _cts;
            private Task? _loopTask;
            private bool _cancelled;

            public bool TryJoinOrStart(out Task? existingLoop, out TaskCompletionSource? ownedCompletion)
            {
                lock (_gate)
                {
                    if (_loopTask != null)
                    {
                        existingLoop = _loopTask;
                        ownedCompletion = null;
                        return false;
                    }
                    if (_cancelled)
                    {
                        existingLoop = null;
                        ownedCompletion = null;
                        return false;
                    }
                    ownedCompletion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _loopTask = ownedCompletion.Task;
                    existingLoop = null;
                    return true;
                }
            }

            public CancellationToken AttachCancellation(out CancellationTokenSource? ownedCts)
            {
                lock (_gate)
                {
                    if (_cancelled)
                    {
                        ownedCts = null;
                        return new CancellationToken(canceled: true);
                    }
                    _cts = new CancellationTokenSource();
                    ownedCts = _cts;
                    return _cts.Token;
                }
            }

            public void Cancel()
            {
                CancellationTokenSource? cts;
                lock (_gate)
                {
                    if (_cancelled)
                    {
                        return;
                    }
                    _cancelled = true;
                    cts = _cts;
                }
                if (cts != null)
                {
                    try
                    {
                        cts.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
            }

            public void DetachLoop(CancellationTokenSource? ownedCts)
            {
                lock (_gate)
                {
                    _loopTask = null;
                    if (ReferenceEquals(_cts, ownedCts))
                    {
                        _cts = null;
                    }
                }
                ownedCts?.Dispose();
            }
        }

        internal FlowtideDotNet.Storage.StateManager.StateManagerSync<StreamState> _stateManager;
        internal readonly ILogger<StreamContext> _logger;

        // Armed by a committed checkpoint, gates the minimum interval.
        internal bool _minimumIntervalThrottleArmed = false;

        // Test variable
        internal long _startCheckpointVersion = 0;

        public StreamStatus Status => _streamStatus;

        /// <summary>
        /// The status the state machine recorded, ignoring the Paused mask. Internal
        /// protocol checks, for example Failing until a checkpoint proves the recovery,
        /// must read this, the masked Status would corrupt them while paused.
        /// </summary>
        internal StreamStatus RawStatus
        {
            get
            {
                lock (_pauseLock)
                {
                    return _pauseSource != null ? _statusBeforePause : _streamStatus;
                }
            }
        }

        public FlowtideHealth Health
        {
            get
            {
                switch (Status)
                {
                    case StreamStatus.Failing:
                        return FlowtideHealth.Unhealthy;
                    case StreamStatus.Running:
                        return FlowtideHealth.Healthy;
                    case StreamStatus.Paused:
                        if (currentState == StreamStateValue.Running)
                        {
                            return FlowtideHealth.Healthy;
                        }
                        if (currentState == StreamStateValue.Failure)
                        {
                            return FlowtideHealth.Unhealthy;
                        }
                        return FlowtideHealth.Degraded;
                    case StreamStatus.Starting:
                        return FlowtideHealth.Degraded;
                    case StreamStatus.Stopped:
                        return FlowtideHealth.Unhealthy;
                    case StreamStatus.Degraded:
                        return FlowtideHealth.Degraded;
                    default:
                        return FlowtideHealth.Unhealthy;
                }
            }
        }


        public StreamContext(
            string streamName,
            string version,
            Dictionary<string, IStreamVertex> propagatorBlocks,
            Dictionary<string, IStreamIngressVertex> ingressBlocks,
            Dictionary<string, IStreamEgressVertex> egressBlocks,
            IStateHandler stateHandler,
            StreamState? fromState,
            IStreamScheduler streamScheduler,
            StreamNotificationReceiver? notificationReciever,
            StateManagerOptions stateManagerOptions,
            ILoggerFactory? loggerFactory,
            StreamVersionInformation? streamVersionInformation,
            DataflowStreamOptions dataflowStreamOptions,
            IStreamMemoryManager streamMemoryManager,
            IOptionsMonitor<FlowtidePauseOptions>? pauseMonitor,
            IAsyncDisposable[] ownedResources)
        {
            this.streamName = streamName;
            this.version = version;
            this.propagatorBlocks = propagatorBlocks;
            this.ingressBlocks = ingressBlocks;
            this.egressBlocks = egressBlocks;
            this.stateHandler = stateHandler;
            _lastState = fromState;
            _streamScheduler = streamScheduler;
            _streamMetrics = new StreamMetrics(streamName);
            _notificationReciever = notificationReciever;
            this.stateManagerOptions = stateManagerOptions;
            loggerFactory1 = loggerFactory;
            _streamVersionInformation = streamVersionInformation;
            this._dataflowStreamOptions = dataflowStreamOptions;
            _streamMemoryManager = streamMemoryManager;
            _ownedResources = ownedResources;
            _contextMeter = new Meter($"flowtide.{streamName}");
            _contextMeter.CreateObservableGauge<float>("flowtide_health", () =>
            {
                var val = 0.0f;
                switch (Health)
                {
                    case FlowtideHealth.Healthy:
                        val = 1.0f;
                        break;
                    case FlowtideHealth.Unhealthy:
                        val = 0.0f;
                        break;
                    case FlowtideHealth.Degraded:
                        val = 0.5f;
                        break;
                    default:
                        val = 0.0f;
                        break;
                }
                return new Measurement<float>(val, new KeyValuePair<string, object?>("stream", streamName));
            });
            _contextMeter.CreateObservableGauge<int>("flowtide_status", () =>
            {
                return new Measurement<int>((int)Status, new KeyValuePair<string, object?>("stream", streamName));
            });
            _contextMeter.CreateObservableGauge<int>("flowtide_state", () =>
            {
                return new Measurement<int>((int)currentState, new KeyValuePair<string, object?>("stream", streamName));
            });
            _contextMeter.CreateObservableGauge<int>("flowtide_wanted_state", () =>
            {
                return new Measurement<int>((int)_wantedState, new KeyValuePair<string, object?>("stream", streamName));
            });
            _contextMeter.CreateObservableGauge<long>("flowtide_stream_checkpoint_version", () =>
            {
                Debug.Assert(_stateManager != null, nameof(_stateManager));
                return new Measurement<long>(_stateManager.CurrentVersion, new KeyValuePair<string, object?>("stream", streamName));
            });
            // Meter that tells which version the stream started on, useful for testing
            _contextMeter.CreateObservableGauge<long>("flowtide_stream_start_checkpoint_version", () =>
            {
                return new Measurement<long>(_startCheckpointVersion, new KeyValuePair<string, object?>("stream", streamName));
            });
            if (loggerFactory == null)
            {
                this.loggerFactory = new NullLoggerFactory();
            }
            else
            {
                this.loggerFactory = loggerFactory;
            }
            _logger = this.loggerFactory.CreateLogger<StreamContext>();

            _checkpointLock = new object();

            _stateManager = new FlowtideDotNet.Storage.StateManager.StateManagerSync<StreamState>(stateManagerOptions, this.loggerFactory, new Meter($"flowtide.{streamName}.storage"), streamName, _streamMemoryManager, OnFailure);


            _streamScheduler.Initialize(this);
            // Trigger init
            _triggers = new Dictionary<string, List<OperatorTrigger>>();
            _triggerLock = new object();

            _blockLookup = new Dictionary<string, IStreamVertex>();
            foreach (var block in ingressBlocks)
            {
                _blockLookup.Add(block.Key, block.Value);
            }
            foreach (var block in propagatorBlocks)
            {
                _blockLookup.Add(block.Key, block.Value);
            }
            foreach (var block in egressBlocks)
            {
                _blockLookup.Add(block.Key, block.Value);
            }

            currentState = StreamStateValue.NotStarted;
            _state = new NotStartedStreamState();
            _state.SetContext(this);
            _pauseMonitor = pauseMonitor;

            if (_pauseMonitor != null)
            {
                if (_pauseMonitor.CurrentValue.IsPaused)
                {
                    Pause();
                }
                _pauseMonitor.OnChange((opt) =>
                {
                    if (opt.IsPaused)
                    {
                        Pause();
                    }
                    else
                    {
                        Resume();
                    }
                });
            }
        }

        internal bool IsCurrentState(StreamStateMachineState state) => !_disposed && ReferenceEquals(Volatile.Read(ref _state), state) && state.AllowsPublication;

        internal bool IsCurrentStateInstance(StreamStateMachineState state)
        {
            lock (_contextLock)
            {
                return !_disposed && ReferenceEquals(_state, state);
            }
        }

        internal bool IsCurrentStateInstanceVolatile(StreamStateMachineState state) =>
            !_disposed && ReferenceEquals(Volatile.Read(ref _state), state);

        // True once disposed, the context is then terminal
        internal bool IsDisposed => _disposed;

        internal bool LastStopWasClean => _lastStopWasClean && !_disposed;

        private (bool Transitioned, StreamStateValue Previous, RunLoopSession? CancelledSession) TrySwapState_NoLock(
            StreamStateMachineState current,
            StreamStateMachineState state,
            StreamStateValue newValue,
            RunLoopSession? incomingRunSession = null)
        {
            Debug.Assert(Monitor.IsEntered(_contextLock));
            if (_disposed && newValue != StreamStateValue.NotStarted && newValue != StreamStateValue.Deleted)
            {
                // A disposed stream only transitions to a resting state
                _logger.LogDebug("Ignoring the transition to {state} on stream {stream}, the stream has been disposed.", newValue, streamName);
                return (false, currentState, null);
            }
            if (current != _state)
            {
                // The calling state has already been replaced, for example a delete
                // transitioned away while the failure handling still had a transition
                // scheduled. A stale transition must not swap the state, and it must not
                // update the reported state or notify about a transition that never
                // happens.
                return (false, currentState, null);
            }
            var previous = currentState;
            currentState = newValue;
            RunLoopSession? cancelledSession = null;
            if (newValue == StreamStateValue.Starting)
            {
                _lastStopWasClean = false;
                if (incomingRunSession != null)
                {
                    cancelledSession = _activeRunSession;
                    _activeRunSession = incomingRunSession;
                }
                else
                {
                    _activeRunSession ??= new RunLoopSession();
                }
            }
            else if (newValue == StreamStateValue.Failure)
            {
                _lastStopWasClean = false;
            }
            else if (newValue == StreamStateValue.NotStarted ||
                     newValue == StreamStateValue.Deleting ||
                     newValue == StreamStateValue.Deleted)
            {
                if (newValue != StreamStateValue.NotStarted)
                {
                    _lastStopWasClean = false;
                }
                cancelledSession = _activeRunSession;
                _activeRunSession = null;
            }
            this._state = state;
            this._state.SetContext(this);
            return (true, previous, cancelledSession);
        }

        private void NotifyStateChange(StreamStateValue newValue)
        {
            if (_notificationReciever != null)
            {
                try
                {
                    //The notification reciever exceptions should not interupt the transitions
                    _notificationReciever.OnStreamStateChange(newValue);
                }
                catch
                {
                    // All errors are catched so notification reciever cant break the stream
                }
            }
        }

        private Task TransitionTo(StreamStateMachineState current, StreamStateMachineState state, StreamStateValue newValue)
        {
            bool transitioned;
            StreamStateValue previous;
            RunLoopSession? cancelledSession;
            lock (_contextLock)
            {
                (transitioned, previous, cancelledSession) = TrySwapState_NoLock(current, state, newValue);
            }

            cancelledSession?.Cancel();
            if (!transitioned)
            {
                return Task.CompletedTask;
            }

            NotifyStateChange(newValue);
            return state.Initialize(previous);
        }

        /// <summary>
        /// Completes a stop transition atomically under <c>_contextLock -&gt; _checkpointLock</c>, cancelling
        /// the detached run session immediately after unlocking and before notifying listeners so a listener
        /// awaiting <c>RunAsync</c> cannot deadlock. When a delete is already pending, transitions directly
        /// into <see cref="StreamStateValue.Deleting"/> so a reentrant <c>NotStarted</c> listener cannot
        /// steal the stream and hang <see cref="DeleteAsync"/>. Callers must hold <c>_blockTeardownGate</c>,
        /// which this method releases before notifying listeners or exiting.
        /// </summary>
        internal async Task TransitionToNotStartedAndCompleteStop(
            StreamStateMachineState current,
            bool logStopped = false,
            bool cleanStop = false)
        {
            bool gateStillHeld = true;
            try
            {
                bool transitioned;
                StreamStateValue previous;
                RunLoopSession? cancelledSession;
                TaskCompletionSource? detachedStopTask = null;
                TaskCompletionSource? detachedDeleteTask = null;
                bool deletePending;
                StreamStateMachineState nextState;
                Exception? recreateError = null;
                List<IStreamVertex>? partiallyCreatedBlocks = null;

                lock (_contextLock)
                {
                    lock (_checkpointLock)
                    {
                        deletePending = _deleteTask != null;
                    }

                    if (deletePending)
                    {
                        var deletingState = new DeletingStreamState();
                        nextState = deletingState;
                        (transitioned, previous, cancelledSession) = TrySwapState_NoLock(current, nextState, StreamStateValue.Deleting);
                        if (transitioned)
                        {
                            _lastStopWasClean = false;
                            SetStatus(StreamStatus.Deleting);
                            lock (_checkpointLock)
                            {
                                detachedStopTask = _stopTask;
                                _stopTask = null;
                            }
                            // Blocks were disposed by stopping/failure teardown; recreate them inside a guarded
                            // region so any CreateBlock failure cannot orphan cancelledSession or detachedStopTask,
                            // and any partially recreated blocks are cleaned up cleanly.
                            var created = new List<IStreamVertex>();
                            try
                            {
                                ForEachBlock((key, block) =>
                                {
                                    block.Setup(streamName, key);
                                    block.CreateBlock();
                                    created.Add(block);
                                });
                                lock (_blockClaimLock)
                                {
                                    _blockGeneration++;
                                    _blocksCreated = 1;
                                }
                            }
                            catch (Exception ex)
                            {
                                recreateError = ex;
                                if (created.Count > 0)
                                {
                                    partiallyCreatedBlocks = created;
                                }
                                lock (_checkpointLock)
                                {
                                    detachedDeleteTask = _deleteTask;
                                    _deleteTask = null;
                                }
                            }
                        }
                    }
                    else
                    {
                        nextState = new NotStartedStreamState();
                        (transitioned, previous, cancelledSession) = TrySwapState_NoLock(current, nextState, StreamStateValue.NotStarted);
                        if (transitioned)
                        {
                            // Re-check current.AllowsPublication inside _contextLock atomically with the state
                            // swap so a late OnFailure admitted just before the lock cannot publish a clean stop.
                            _lastStopWasClean = cleanStop && current.AllowsPublication && !_disposed;
                            SetStatus(StreamStatus.Stopped);
                            lock (_checkpointLock)
                            {
                                detachedStopTask = _stopTask;
                                _stopTask = null;
                            }
                        }
                    }
                }

                cancelledSession?.Cancel();
                if (!transitioned)
                {
                    return;
                }

                try
                {
                    if (deletePending)
                    {
                        if (logStopped)
                        {
                            _logger.StoppedStream(streamName);
                        }
                        if (partiallyCreatedBlocks != null)
                        {
                            await CleanupPartiallyCreatedBlocksCoreAsync(partiallyCreatedBlocks).ConfigureAwait(false);
                        }
                        // Release _blockTeardownGate before notifying Deleting or invoking DeletingStreamState.Initialize
                        // so a Deleting listener calling DeleteAsync() or RunDeleteWithRetries() can acquire it cleanly.
                        if (gateStillHeld)
                        {
                            gateStillHeld = false;
                            _blockTeardownGate.Release();
                        }
                        if (recreateError != null)
                        {
                            NotifyStateChange(StreamStateValue.Deleting);
                            detachedDeleteTask?.TrySetException(recreateError);
                        }
                        else
                        {
                            NotifyStateChange(StreamStateValue.Deleting);
                            await nextState.Initialize(previous).ConfigureAwait(false);
                        }
                    }
                    else
                    {
                        // Release _blockTeardownGate before notifying NotStarted so a listener synchronously
                        // awaiting DeleteAsync() or a RunAsync()+DisposeAsync() host cannot deadlock.
                        if (gateStillHeld)
                        {
                            gateStillHeld = false;
                            _blockTeardownGate.Release();
                        }
                        NotifyStateChange(StreamStateValue.NotStarted);
                        if (logStopped)
                        {
                            _logger.StoppedStream(streamName);
                        }
                    }
                }
                finally
                {
                    detachedStopTask?.TrySetResult();
                }
            }
            finally
            {
                if (gateStillHeld)
                {
                    _blockTeardownGate.Release();
                }
            }
        }

        internal async Task CleanupPartiallyCreatedBlocksCoreAsync(List<IStreamVertex> createdBlocks)
        {
            foreach (var block in createdBlocks)
            {
                try
                {
                    block.Fault(new BlockStopException("Cleaning up partially created blocks after recreation failure."));
                }
                catch
                {
                }
            }
            foreach (var block in createdBlocks)
            {
                try
                {
                    await block.DisposeAsync().ConfigureAwait(false);
                }
                catch
                {
                }
            }
        }

        internal async Task RunWithSchedulerAsync(DefaultStreamScheduler streamScheduler)
        {
            // A pause that was refused while a stop or delete was pending must still apply
            // to the next start, matching StartAsync.
            if (_pauseMonitor?.CurrentValue.IsPaused == true)
            {
                Pause();
            }

            RunLoopSession? session = null;
            TaskCompletionSource? loopCompletion = null;
            Task? existingLoop = null;
            StreamStateMachineState? startedState = null;
            StreamStateValue previousState = default;
            RunLoopSession? cancelledSession = null;
            StreamStateMachineState? fallbackState = null;

            lock (_contextLock)
            {
                if (_disposed || currentState == StreamStateValue.Deleted)
                {
                    return;
                }

                if (currentState == StreamStateValue.NotStarted)
                {
                    _wantedState = StreamStateValue.Running;
                    Volatile.Write(ref _consecutiveFailures, 0);
                    Volatile.Write(ref _checkpointVersionAtLastFailure, -1);

                    var candidateSession = new RunLoopSession();
                    candidateSession.TryJoinOrStart(out _, out loopCompletion);
                    var nextState = new StartStreamState();
                    var swap = TrySwapState_NoLock(_state!, nextState, StreamStateValue.Starting, incomingRunSession: candidateSession);
                    if (!swap.Transitioned)
                    {
                        return;
                    }
                    session = candidateSession;
                    startedState = nextState;
                    previousState = swap.Previous;
                    cancelledSession = swap.CancelledSession;
                }
                else if (currentState == StreamStateValue.Starting ||
                         currentState == StreamStateValue.Running ||
                         currentState == StreamStateValue.Failure)
                {
                    _activeRunSession ??= new RunLoopSession();
                    if (_activeRunSession.TryJoinOrStart(out existingLoop, out loopCompletion))
                    {
                        session = _activeRunSession;
                    }
                }
                else
                {
                    fallbackState = _state;
                }
            }

            cancelledSession?.Cancel();

            if (fallbackState != null)
            {
                await fallbackState.StartAsync().ConfigureAwait(false);
                return;
            }

            if (existingLoop != null)
            {
                await existingLoop.ConfigureAwait(false);
                return;
            }

            if (session == null || loopCompletion == null)
            {
                return;
            }

            CancellationTokenSource? ownedCts = null;
            Exception? failure = null;
            try
            {
                if (startedState != null)
                {
                    NotifyStateChange(StreamStateValue.Starting);
                    await startedState.Initialize(previousState).ConfigureAwait(false);
                }

                var token = session.AttachCancellation(out ownedCts);
                await streamScheduler.RunTickLoopAsync(token, _logger, swallowTickExceptions: true).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failure = ex;
                throw;
            }
            finally
            {
                session.DetachLoop(ownedCts);
                if (failure != null)
                {
                    loopCompletion.TrySetException(failure);
                    // Observe faulted completion when no joining RunAsync caller awaits loopCompletion.Task.
                    _ = loopCompletion.Task.Exception;
                }
                else
                {
                    loopCompletion.TrySetResult();
                }
            }
        }

        // Swap and Initialize in one lock scope, a stop must not see Running before its placeholder.
        internal Task TransitionToRunning(StreamStateMachineState current)
        {
            lock (_contextLock)
            {
                return TransitionTo(current, StreamStateValue.Running);
            }
        }

        public Task TransitionTo(StreamStateMachineState current, StreamStateValue newState)
        {
            switch (newState)
            {
                case StreamStateValue.Starting:
                    return TransitionTo(current, new StartStreamState(), newState);
                case StreamStateValue.Failure:
                    return TransitionTo(current, new FailureStreamState(), newState);
                case StreamStateValue.Running:
                    return TransitionTo(current, new RunningStreamState(), newState);
                case StreamStateValue.Deleting:
                    return TransitionTo(current, new DeletingStreamState(), newState);
                case StreamStateValue.Deleted:
                    return TransitionTo(current, new DeletedStreamState(), newState);
                case StreamStateValue.Stopping:
                    return TransitionTo(current, new StoppingStreamState(), newState);
                case StreamStateValue.NotStarted:
                    return TransitionTo(current, new NotStartedStreamState(), newState);
            }
            return Task.CompletedTask;
        }

        public Task CallTrigger(string triggerName, object? state)
        {
            lock (_contextLock)
            {
                Debug.Assert(_state != null, "CallTrigger while not in a state");
                return _state.CallTrigger(triggerName, state);
            }
        }

        public Task CallTrigger(string operatorName, string triggerName, object? state)
        {
            var dispatchGeneration = s_ambientDispatchGeneration.Value;
            if (dispatchGeneration != 0)
            {
                // Consume and clear immediately so child tasks or cross-stream calls inside operator handlers cannot inherit it.
                s_ambientDispatchGeneration.Value = 0;
                return CallScheduledTrigger(operatorName, triggerName, state, dispatchGeneration);
            }
            lock (_contextLock)
            {
                return _state!.CallTrigger(operatorName, triggerName, state);
            }
        }

        internal Task CallScheduledTrigger(string operatorName, string triggerName, object? state, long ownerGeneration)
        {
            lock (_contextLock)
            {
                if (_disposed ||
                    currentState == StreamStateValue.NotStarted ||
                    currentState == StreamStateValue.Stopping ||
                    currentState == StreamStateValue.Deleting ||
                    currentState == StreamStateValue.Deleted)
                {
                    return Task.CompletedTask;
                }
                return CallTrigger_Internal(operatorName, triggerName, state, requiredGeneration: ownerGeneration);
            }
        }

        internal void SetStatus(StreamStatus status)
        {
            lock (_pauseLock)
            {
                if (_pauseSource != null && status != StreamStatus.Paused)
                {
                    // A paused stream keeps showing Paused. Transitions that happen while
                    // paused, for example a recovery, are recorded and become the visible
                    // status again at the resume.
                    _statusBeforePause = status;
                    return;
                }
                _streamStatus = status;
            }
        }

        internal Task CallTrigger_Internal(string triggerName, object? state)
        {
            List<Task>? tasks = null;
            var triggerEvent = new TriggerEvent(triggerName, state);
            lock (_triggerLock)
            {
                if (_triggers.TryGetValue(triggerName, out var list))
                {
                    tasks = new List<Task>();

                    foreach (var opName in list)
                    {
                        if (_blockLookup.TryGetValue(opName.OperatorName, out var vertex))
                        {
                            tasks.Add(vertex.QueueTrigger(triggerEvent));
                        }
                    }
                }
            }
            if (tasks != null)
            {
                return Task.WhenAll(tasks);
            }
            return Task.CompletedTask;
        }

        internal Task CallTrigger_Internal(string operatorName, string triggerName, object? state, long requiredGeneration = 0)
        {
            Task? task = null;
            lock (_triggerLock)
            {
                if (requiredGeneration != 0 && (_triggerGeneration != requiredGeneration || !_triggersEnabled))
                {
                    return Task.CompletedTask;
                }
                if (_triggers.TryGetValue(triggerName, out var operatorTriggers) &&
                    operatorTriggers.Any(x => x.OperatorName == operatorName) &&
                    _blockLookup.TryGetValue(operatorName, out var vertex))
                {
                    task = vertex.QueueTrigger(new TriggerEvent(triggerName, state));
                }
            }

            if (task != null)
            {
                return task;
            }
            return Task.CompletedTask;
        }

        internal void ForEachBlock(Action<string, IStreamVertex> action)
        {
            foreach (var block in _blockLookup)
            {
                action(block.Key, block.Value);
            }
        }

        internal async Task ForEachBlockAsync(Func<string, IStreamVertex, Task> action)
        {
            foreach (var block in _blockLookup)
            {
                await action(block.Key, block.Value);
            }
        }

        internal async Task ForEachIngressBlockAsync(Func<string, IStreamVertex, Task> action)
        {
            foreach (var block in ingressBlocks)
            {
                await action(block.Key, block.Value);
            }
        }

        internal async Task ForEachEgressBlockAsync(Func<string, IStreamEgressVertex, Task> action)
        {
            foreach (var block in egressBlocks)
            {
                await action(block.Key, block.Value);
            }
        }

        /// <summary>
        /// Completes once every stream connected to this one is durable at the version.
        /// A stream with no connections agrees with itself at once.
        /// </summary>
        internal async Task WaitForVersionAgreement(long version, CancellationToken cancellationToken)
        {
            // A dispose must not leave the wait, and what re-sends for it, running forever.
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCancellation.Token);
            List<Task>? waits = null;
            foreach (var block in _blockLookup)
            {
                if (block.Value is IStreamVersionAgreement agreement)
                {
                    waits ??= new List<Task>();
                    waits.Add(agreement.WhenVersionAgreed(version, linked.Token));
                }
            }
            if (waits != null)
            {
                await Task.WhenAll(waits);
            }
        }

        internal bool HasVersionAgreements
        {
            get
            {
                foreach (var block in _blockLookup)
                {
                    if (block.Value is IStreamVersionAgreement)
                    {
                        return true;
                    }
                }
                return false;
            }
        }

        /// <summary>
        /// True while a start has initialized everything and only waits for the other streams.
        /// </summary>
        internal volatile bool _waitingForVersionAgreementAtStart;

        internal bool IsVersionAgreed(long version)
        {
            foreach (var block in _blockLookup)
            {
                if (block.Value is IStreamVersionAgreement agreement && !agreement.IsVersionAgreed(version))
                {
                    return false;
                }
            }
            return true;
        }

        internal void ForEachVersionAgreement(Action<IStreamVersionAgreement> action)
        {
            foreach (var block in _blockLookup)
            {
                if (block.Value is IStreamVersionAgreement agreement)
                {
                    action(agreement);
                }
            }
        }

        /// <summary>
        /// The version every connected stream has, once all of them announced theirs. Null without connected streams.
        /// </summary>
        internal async Task<long?> WaitForGroupVersion(CancellationToken cancellationToken)
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCancellation.Token);
            List<Task<long?>>? waits = null;
            foreach (var block in _blockLookup)
            {
                if (block.Value is IStreamVersionAgreement agreement)
                {
                    waits ??= new List<Task<long?>>();
                    waits.Add(agreement.WhenGroupVersionKnown(linked.Token));
                }
            }
            if (waits == null)
            {
                return null;
            }
            long? lowest = null;
            foreach (var known in await Task.WhenAll(waits))
            {
                if (known.HasValue && (!lowest.HasValue || known.Value < lowest.Value))
                {
                    lowest = known;
                }
            }
            return lowest;
        }

        /// <summary>
        /// Null once every directly connected stream started its run at the group's version, else the lowest version that fell below this start.
        /// </summary>
        internal async Task<long?> WaitForGroupSettled(CancellationToken cancellationToken)
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCancellation.Token);
            List<Task<long?>>? waits = null;
            foreach (var block in _blockLookup)
            {
                if (block.Value is IStreamVersionAgreement agreement)
                {
                    waits ??= new List<Task<long?>>();
                    waits.Add(agreement.WhenGroupSettled(linked.Token));
                }
            }
            if (waits == null)
            {
                return null;
            }
            long? lowest = null;
            foreach (var lowered in await Task.WhenAll(waits))
            {
                if (lowered.HasValue && (!lowest.HasValue || lowered.Value < lowest.Value))
                {
                    lowest = lowered;
                }
            }
            return lowest;
        }

        internal async Task CommitVersionOnEgresses(long version, StreamStateMachineState run)
        {
            _logger.LogDebug("Committing version {version} on the egresses of stream {stream}", version, streamName);
            foreach (var block in egressBlocks.Values)
            {
                if (!IsCurrentState(run)) return;
                await block.CommitVersion(version);
            }
        }

        // Waits for every block, logs the ones still open
        internal async Task WaitForBlocksToComplete(string phase)
        {
            var blocks = new List<(string Name, Task Completion)>();
            foreach (var block in propagatorBlocks)
            {
                blocks.Add(($"{block.Key} ({block.Value.DisplayName})", block.Value.Completion));
            }
            foreach (var block in ingressBlocks)
            {
                blocks.Add(($"{block.Key} ({block.Value.DisplayName})", block.Value.Completion));
            }
            foreach (var block in egressBlocks)
            {
                blocks.Add(($"{block.Key} ({block.Value.DisplayName})", block.Value.Completion));
            }
            // A faulted block is a completed block here
            var all = Task.WhenAll(blocks.Select(x => x.Completion)).ContinueWith(t => { });
            using (var timeout = new CancellationTokenSource())
            {
                var delay = Task.Delay(_dataflowStreamOptions.StopDrainTimeout, timeout.Token);
                if (await Task.WhenAny(all, delay) != all)
                {
                    var open = string.Join(", ", blocks.Where(x => !x.Completion.IsCompleted).Select(x => x.Name));
                    _logger.LogWarning("{phase} of stream {stream} is still waiting for these blocks to complete after {timeout}: {blocks}", phase, streamName, _dataflowStreamOptions.StopDrainTimeout, open);
                }
                timeout.Cancel();
            }
            await all;
        }

        internal List<Task> GetCompletionTasks()
        {
            List<Task> completionTasks = new List<Task>();

            foreach (var block in propagatorBlocks)
            {
                completionTasks.Add(block.Value.Completion);
            }
            foreach (var block in ingressBlocks)
            {
                completionTasks.Add(block.Value.Completion);
            }
            foreach (var block in egressBlocks)
            {
                completionTasks.Add(block.Value.Completion);
            }
            return completionTasks;
        }

        // Kept as a distinct two argument method (not an optional parameter) so it stays usable
        // as an Action<TimeSpan, long?> method group, the vertex handler schedules through it.
        internal void TryScheduleCheckpointIn(TimeSpan timeSpan, long? checkpointVersion)
        {
            TryScheduleCheckpointIn(timeSpan, checkpointVersion, bypassMinimumInterval: false);
        }

        internal void TryScheduleCheckpointIn(TimeSpan timeSpan, long? checkpointVersion, bool bypassMinimumInterval)
        {
            lock (_checkpointLock)
            {
                TryScheduleCheckpointIn_NoLock(timeSpan, checkpointVersion, bypassMinimumInterval);
            }
        }

        internal enum ScheduleCheckpointResult
        {
            Scheduled,
            MergedIntoExisting,
            Covered,
            Disposed
        }

        internal bool TryScheduleCheckpointIn_NoLock(TimeSpan timeSpan, long? checkpointVersion, bool bypassMinimumInterval = false)
        {
            return ScheduleCheckpointIn_NoLock(timeSpan, CheckpointScheduleObligation.FromVersion(checkpointVersion), bypassMinimumInterval) == ScheduleCheckpointResult.Scheduled;
        }

        internal bool TryScheduleCheckpointIn_NoLock(TimeSpan timeSpan, CheckpointScheduleObligation obligation, bool bypassMinimumInterval = false)
        {
            return ScheduleCheckpointIn_NoLock(timeSpan, obligation, bypassMinimumInterval) == ScheduleCheckpointResult.Scheduled;
        }

        internal bool IsVersionCovered_NoLock(long checkpointVersion)
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            if (_runningCheckpointVersion.HasValue && checkpointVersion <= _runningCheckpointVersion.Value)
            {
                return true;
            }
            // Only use CurrentVersion as a completed-version watermark once Running/Stopping;
            // during StartStreamState or FailureStreamState the state manager may still hold a pre-rollback version.
            if ((currentState == StreamStateValue.Running || currentState == StreamStateValue.Stopping) &&
                checkpointVersion < _stateManager.CurrentVersion)
            {
                return true;
            }
            return false;
        }

        internal CheckpointScheduleObligation StripCoveredVersion_NoLock(CheckpointScheduleObligation obligation)
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            if (obligation.RequiredVersion.HasValue && IsVersionCovered_NoLock(obligation.RequiredVersion.Value))
            {
                return new CheckpointScheduleObligation(obligation.HasUnconditional, null);
            }
            return obligation;
        }

        internal bool IsObligationFullyCovered_NoLock(CheckpointScheduleObligation obligation)
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            return StripCoveredVersion_NoLock(obligation).IsEmpty;
        }

        internal ScheduleCheckpointResult ScheduleCheckpointIn_NoLock(TimeSpan timeSpan, CheckpointScheduleObligation obligation, bool bypassMinimumInterval = false)
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            if (_disposed)
            {
                // The schedule rearms itself, a disposed stream must not schedule
                return ScheduleCheckpointResult.Disposed;
            }

            // Drop any version requirement already covered by a running or completed checkpoint.
            obligation = StripCoveredVersion_NoLock(obligation);

            if (obligation.IsEmpty)
            {
                return ScheduleCheckpointResult.Covered;
            }

            // Minimum interval throttles running checkpoints only, a stop bypasses it.
            if (!bypassMinimumInterval &&
                _dataflowStreamOptions.MinimumTimeBetweenCheckpoints != null &&
                _minimumIntervalThrottleArmed &&
                _dataflowStreamOptions.MinimumTimeBetweenCheckpoints.Value.CompareTo(timeSpan) > 0)
            {
                timeSpan = _dataflowStreamOptions.MinimumTimeBetweenCheckpoints.Value;
            }

            // UTC, local time is ambiguous in the DST fall-back hour.
            var triggerTime = DateTime.UtcNow.Add(timeSpan);

            // Check if a checkpoint is already running, if so, add that a checkpoint is waiting
            // This is required so checkpoints are not missed.
            if (checkpointTask != null)
            {
                if (inQueueCheckpoint.HasValue && inQueueCheckpoint.Value.CompareTo(triggerTime) <= 0)
                {
                    _queuedSchedule = _queuedSchedule.Merge(obligation);
                    return ScheduleCheckpointResult.MergedIntoExisting;
                }
                else
                {
                    _queuedSchedule = inQueueCheckpoint.HasValue
                        ? _queuedSchedule.Merge(obligation)
                        : obligation;
                    inQueueCheckpoint = triggerTime;
                    return ScheduleCheckpointResult.Scheduled;
                }
            }

            CheckpointScheduleObligation merged;
            if (_scheduleCheckpointTask != null)
            {
                if (_scheduleCheckpointTask.IsCompleted)
                {
                    // A completed timer task whose CTS is still current was never consumed
                    // (for example, if a hook faulted before state dispatch). Replace it rather
                    // than merging into a dead timer, and run any overdue obligation promptly.
                    var dead = StripCoveredVersion_NoLock(CancelPendingSchedule_NoLock());
                    merged = dead.Merge(obligation);
                    if (!dead.IsEmpty)
                    {
                        var overdueDelay = TimeSpan.FromMilliseconds(1);
                        if (!bypassMinimumInterval &&
                            _dataflowStreamOptions.MinimumTimeBetweenCheckpoints != null &&
                            _minimumIntervalThrottleArmed &&
                            _dataflowStreamOptions.MinimumTimeBetweenCheckpoints.Value.CompareTo(overdueDelay) > 0)
                        {
                            overdueDelay = _dataflowStreamOptions.MinimumTimeBetweenCheckpoints.Value;
                        }
                        if (overdueDelay < timeSpan)
                        {
                            timeSpan = overdueDelay;
                            triggerTime = DateTime.UtcNow.Add(timeSpan);
                        }
                    }
                }
                else if (_triggerCheckpointTime!.Value.CompareTo(triggerTime) <= 0)
                {
                    // Keep the earlier live timer while merging any uncovered obligation.
                    _pendingSchedule = _pendingSchedule.Merge(obligation);
                    return ScheduleCheckpointResult.MergedIntoExisting;
                }
                else
                {
                    // Cancel previous, and do a new schedule preserving uncovered obligations.
                    var previous = StripCoveredVersion_NoLock(CancelPendingSchedule_NoLock());
                    merged = previous.Merge(obligation);
                }
            }
            else
            {
                merged = obligation;
            }
            _pendingSchedule = merged;
            _triggerCheckpointTime = triggerTime;
            var cancelSource = new CancellationTokenSource();
            _scheduleCheckpointCancelSource = cancelSource;
            _scheduleCheckpointTask = Task.Delay(timeSpan, cancelSource.Token)
                .ContinueWith(t => TriggerScheduledCheckpoint(cancelSource), cancelSource.Token);
            return ScheduleCheckpointResult.Scheduled;
        }

        internal void ClearSchedulingState_NoLock()
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            inQueueCheckpoint = null;
            _queuedSchedule = default;
            _runningCheckpointVersion = default;
            CancelPendingSchedule_NoLock();
        }

        internal CheckpointScheduleObligation CancelPendingSchedule_NoLock()
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            var previous = _pendingSchedule;
            _pendingSchedule = default;
            if (_scheduleCheckpointCancelSource != null)
            {
                _scheduleCheckpointCancelSource.Cancel();
                _scheduleCheckpointCancelSource.Dispose();
                _scheduleCheckpointCancelSource = null;
            }
            _scheduleCheckpointTask = null;
            _triggerCheckpointTime = null;
            return previous;
        }

        internal void AbsorbCoveredPendingSchedule_NoLock()
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            if (_scheduleCheckpointTask == null)
            {
                return;
            }
            var remaining = StripCoveredVersion_NoLock(_pendingSchedule);
            if (remaining.IsEmpty)
            {
                CancelPendingSchedule_NoLock();
            }
            else
            {
                _pendingSchedule = remaining;
            }
        }

        internal void StripCoveredQueuedSchedule_NoLock()
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            if (!inQueueCheckpoint.HasValue)
            {
                return;
            }
            var remaining = StripCoveredVersion_NoLock(_queuedSchedule);
            if (remaining.IsEmpty)
            {
                _queuedSchedule = default;
                inQueueCheckpoint = null;
            }
            else
            {
                _queuedSchedule = remaining;
            }
        }

        private void TriggerScheduledCheckpoint(CancellationTokenSource schedule)
        {
            ScheduledCheckpointFiredHookForTests?.Invoke(streamName);
            lock (_contextLock)
            {
                _firingSchedule = schedule;
                try
                {
                    _state!.TriggerCheckpoint(true);
                }
                finally
                {
                    _firingSchedule = null;
                }
            }
        }

        /// <summary>
        /// Consumes the firing schedule timer, false when it was superseded.
        /// </summary>
        internal bool TryConsumeFiringSchedule(out CheckpointScheduleObligation obligation)
        {
            Debug.Assert(Monitor.IsEntered(_checkpointLock));

            if (_firingSchedule == null || !ReferenceEquals(_scheduleCheckpointCancelSource, _firingSchedule))
            {
                obligation = default;
                return false;
            }
            var consumed = _scheduleCheckpointCancelSource;
            obligation = _pendingSchedule;
            _pendingSchedule = default;
            _scheduleCheckpointTask = null;
            _triggerCheckpointTime = null;
            _scheduleCheckpointCancelSource = null;
            consumed?.Dispose();
            return true;
        }

        internal Task AddTrigger(string operatorName, string triggerName, TimeSpan? schedule = null)
        {
            StreamStateMachineState state;
            lock (_contextLock)
            {
                Debug.Assert(_state != null, nameof(_state));
                state = _state;
            }
            return state.AddTrigger(operatorName, triggerName, schedule);
        }

        internal Task AddTrigger_Internal(string operatorName, string triggerName, TimeSpan? schedule = null)
        {
            long registrationGeneration = 0;
            bool shouldSchedule = false;
            CancellationToken registrationAbortToken = default;

            lock (_contextLock)
            {
                if (_disposed ||
                    currentState == StreamStateValue.NotStarted ||
                    currentState == StreamStateValue.Stopping ||
                    currentState == StreamStateValue.Deleting ||
                    currentState == StreamStateValue.Deleted)
                {
                    return Task.CompletedTask;
                }

                lock (_triggerLock)
                {
                    if (!_triggersEnabled)
                    {
                        return Task.CompletedTask;
                    }
                    if (!_triggers.TryGetValue(triggerName, out var list))
                    {
                        list = new List<OperatorTrigger>();
                        _triggers.Add(triggerName, list);
                    }
                    if (!list.Any(x => x.OperatorName == operatorName))
                    {
                        list.Add(new OperatorTrigger(operatorName, schedule));
                        if (schedule.HasValue)
                        {
                            registrationGeneration = _triggerGeneration;
                            shouldSchedule = true;
                            if (!UsesDefaultGenerationRemoval)
                            {
                                _triggerRegistrationCts ??= new CancellationTokenSource();
                                registrationAbortToken = _triggerRegistrationCts.Token;
                            }
                        }
                    }
                }
            }

            if (shouldSchedule)
            {
                return RegisterScheduledTriggerAsync(operatorName, triggerName, schedule!.Value, registrationGeneration, registrationAbortToken);
            }
            return Task.CompletedTask;
        }

        private bool UsesDefaultGenerationRemoval =>
            _streamScheduler is DefaultStreamScheduler defaultScheduler &&
            !DefaultStreamScheduler.HasRemoveScheduleOverride(defaultScheduler.GetType());

        private CustomScheduleKeyGate AcquireCustomScheduleKeyGate(string operatorName, string triggerName)
        {
            lock (_triggerLock)
            {
                _customScheduleKeyGates ??= new Dictionary<(string OperatorName, string TriggerName), CustomScheduleKeyGate>();
                var key = (operatorName, triggerName);
                if (!_customScheduleKeyGates.TryGetValue(key, out var gate))
                {
                    gate = new CustomScheduleKeyGate();
                    _customScheduleKeyGates.Add(key, gate);
                }
                gate.ActiveUsers++;
                return gate;
            }
        }

        private void ReleaseCustomScheduleKeyGate(string operatorName, string triggerName, CustomScheduleKeyGate gate)
        {
            bool disposeSemaphore = false;
            lock (_triggerLock)
            {
                gate.ActiveUsers--;
                if (gate.ActiveUsers == 0 &&
                    _customScheduleKeyGates != null &&
                    _customScheduleKeyGates.TryGetValue((operatorName, triggerName), out var current) &&
                    ReferenceEquals(current, gate))
                {
                    _customScheduleKeyGates.Remove((operatorName, triggerName));
                    disposeSemaphore = true;
                }
            }
            if (disposeSemaphore)
            {
                gate.Semaphore.Dispose();
            }
        }

        private async Task ReleaseCustomScheduleKeyGateHoldingSemaphoreAsync(
            CustomScheduleKeyGate gate,
            string triggerName,
            string operatorName,
            bool suppressRemovalException = false,
            bool skipDeferredRemoval = false)
        {
            bool semaphoreReleased = false;
            try
            {
                while (true)
                {
                    lock (_triggerLock)
                    {
                        if (skipDeferredRemoval || !gate.DeferredClearRemoval)
                        {
                            gate.DeferredClearRemoval = false;
                            gate.Semaphore.Release();
                            semaphoreReleased = true;
                            return;
                        }
                        gate.DeferredClearRemoval = false;
                    }

                    try
                    {
                        await _streamScheduler.RemoveSchedule(triggerName, operatorName).ConfigureAwait(false);
                        // gate.Semaphore was held exclusively across RemoveSchedule so no successor
                        // Schedule could run; clear any concurrent DeferredClearRemoval on exit.
                        skipDeferredRemoval = true;
                    }
                    catch (Exception ex) when (suppressRemovalException)
                    {
                        _logger.LogWarning(ex, "Deferred custom schedule removal failed for trigger {trigger} on operator {operator} of stream {stream}.", triggerName, operatorName, streamName);
                    }
                }
            }
            finally
            {
                if (!semaphoreReleased)
                {
                    lock (_triggerLock)
                    {
                        gate.DeferredClearRemoval = false;
                        gate.Semaphore.Release();
                    }
                }
            }
        }

        private async Task RegisterScheduledTriggerAsync(
            string operatorName,
            string triggerName,
            TimeSpan schedule,
            long registrationGeneration,
            CancellationToken registrationAbortToken)
        {
            if (UsesDefaultGenerationRemoval)
            {
                await RegisterDefaultScheduledTriggerAsync((DefaultStreamScheduler)_streamScheduler, operatorName, triggerName, schedule, registrationGeneration).ConfigureAwait(false);
                return;
            }

            // For custom IStreamScheduler implementations and DefaultStreamScheduler subclasses overriding
            // RemoveSchedule, serialize Schedule and RemoveSchedule per (operator, trigger) key so
            // a stale generation's cleanup can never collide with, delete, or duplicate a successor's registration.
            var keyGate = AcquireCustomScheduleKeyGate(operatorName, triggerName);
            try
            {
                try
                {
                    await keyGate.Semaphore.WaitAsync(registrationAbortToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (registrationAbortToken.IsCancellationRequested)
                {
                    RollbackTriggerRegistration(operatorName, triggerName, registrationGeneration);
                    return;
                }

                bool suppressDeferredRemovalError = false;
                bool skipDeferredRemoval = false;
                try
                {
                    lock (_triggerLock)
                    {
                        if (_triggerGeneration != registrationGeneration || !_triggersEnabled)
                        {
                            suppressDeferredRemovalError = true;
                            return;
                        }
                    }

                    var previousGeneration = s_ambientRegistrationGeneration.Value;
                    s_ambientRegistrationGeneration.Value = registrationGeneration;
                    Task scheduleTask;
                    try
                    {
                        scheduleTask = _streamScheduler.Schedule(triggerName, operatorName, schedule);
                    }
                    catch
                    {
                        suppressDeferredRemovalError = true;
                        lock (_triggerLock)
                        {
                            keyGate.DeferredClearRemoval = true;
                        }
                        RollbackTriggerRegistration(operatorName, triggerName, registrationGeneration);
                        throw;
                    }
                    finally
                    {
                        s_ambientRegistrationGeneration.Value = previousGeneration;
                    }

                    try
                    {
                        await scheduleTask.ConfigureAwait(false);
                    }
                    catch
                    {
                        suppressDeferredRemovalError = true;
                        lock (_triggerLock)
                        {
                            keyGate.DeferredClearRemoval = true;
                        }
                        RollbackTriggerRegistration(operatorName, triggerName, registrationGeneration);
                        throw;
                    }

                    bool invalidated;
                    lock (_triggerLock)
                    {
                        invalidated = _triggerGeneration != registrationGeneration || !_triggersEnabled || keyGate.DeferredClearRemoval;
                        if (invalidated)
                        {
                            keyGate.DeferredClearRemoval = false;
                        }
                    }
                    if (invalidated)
                    {
                        try
                        {
                            await _streamScheduler.RemoveSchedule(triggerName, operatorName).ConfigureAwait(false);
                            // keyGate.Semaphore was held exclusively across RemoveSchedule so no successor
                            // Schedule ran; skip any DeferredClearRemoval set concurrently by ClearTriggers().
                            skipDeferredRemoval = true;
                        }
                        catch
                        {
                            suppressDeferredRemovalError = true;
                            throw;
                        }
                    }
                }
                finally
                {
                    await ReleaseCustomScheduleKeyGateHoldingSemaphoreAsync(
                        keyGate,
                        triggerName,
                        operatorName,
                        suppressRemovalException: suppressDeferredRemovalError,
                        skipDeferredRemoval: skipDeferredRemoval).ConfigureAwait(false);
                }
            }
            finally
            {
                ReleaseCustomScheduleKeyGate(operatorName, triggerName, keyGate);
            }
        }

        private async Task RegisterDefaultScheduledTriggerAsync(
            DefaultStreamScheduler defaultScheduler,
            string operatorName,
            string triggerName,
            TimeSpan schedule,
            long registrationGeneration)
        {
            var previousGeneration = s_ambientRegistrationGeneration.Value;
            s_ambientRegistrationGeneration.Value = registrationGeneration;
            Task scheduleTask;
            try
            {
                scheduleTask = _streamScheduler.Schedule(triggerName, operatorName, schedule);
            }
            catch
            {
                s_ambientRegistrationGeneration.Value = previousGeneration;
                await RemoveDefaultScheduleOnFailureAsync(defaultScheduler, triggerName, operatorName, registrationGeneration).ConfigureAwait(false);
                RollbackTriggerRegistration(operatorName, triggerName, registrationGeneration);
                throw;
            }
            finally
            {
                s_ambientRegistrationGeneration.Value = previousGeneration;
            }

            try
            {
                await scheduleTask.ConfigureAwait(false);
            }
            catch
            {
                await RemoveDefaultScheduleOnFailureAsync(defaultScheduler, triggerName, operatorName, registrationGeneration).ConfigureAwait(false);
                RollbackTriggerRegistration(operatorName, triggerName, registrationGeneration);
                throw;
            }

            bool invalidated;
            lock (_triggerLock)
            {
                invalidated = _triggerGeneration != registrationGeneration || !_triggersEnabled;
            }
            if (invalidated)
            {
                // A stop, failure, clear, or dispose raced Schedule outside locks; clean up only our own generation's schedule.
                await defaultScheduler.RemoveScheduleIfGeneration(triggerName, operatorName, registrationGeneration).ConfigureAwait(false);
            }
        }

        private async Task RemoveDefaultScheduleOnFailureAsync(
            DefaultStreamScheduler defaultScheduler,
            string triggerName,
            string operatorName,
            long registrationGeneration)
        {
            try
            {
                await defaultScheduler.RemoveScheduleIfGeneration(triggerName, operatorName, registrationGeneration).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to remove partial default schedule '{trigger}' for operator '{operator}' on stream '{stream}' after Schedule faulted.", triggerName, operatorName, streamName);
            }
        }

        private void RollbackTriggerRegistration(string operatorName, string triggerName, long registrationGeneration)
        {
            lock (_triggerLock)
            {
                if (_triggerGeneration != registrationGeneration)
                {
                    return;
                }
                if (_triggers.TryGetValue(triggerName, out var list))
                {
                    list.RemoveAll(x => x.OperatorName == operatorName);
                    if (list.Count == 0)
                    {
                        _triggers.Remove(triggerName);
                    }
                }
            }
        }

        internal void CancelTriggerRegistration()
        {
            CancellationTokenSource? ctsToCancel;
            lock (_triggerLock)
            {
                _triggersEnabled = false;
                _triggerGeneration++;
                ctsToCancel = _triggerRegistrationCts;
                _triggerRegistrationCts = null;
            }
            ctsToCancel?.Cancel();
        }

        internal void EnableTriggerRegistration()
        {
            lock (_triggerLock)
            {
                if (_disposed)
                {
                    // Every start enables this again, a disposed stream stays off
                    return;
                }
                _triggersEnabled = true;
            }
        }

        internal async Task ClearTriggers()
        {
            List<(string TriggerName, string OperatorName)>? toRemove = null;
            CancellationTokenSource? ctsToCancel;
            lock (_triggerLock)
            {
                _triggerGeneration++;
                ctsToCancel = _triggerRegistrationCts;
                _triggerRegistrationCts = null;
                if (_triggers.Count > 0)
                {
                    toRemove = new List<(string, string)>();
                    foreach (var trigger in _triggers)
                    {
                        foreach (var val in trigger.Value)
                        {
                            if (val.Interval.HasValue)
                            {
                                toRemove.Add((trigger.Key, val.OperatorName));
                            }
                        }
                    }
                    _triggers.Clear();
                }
            }

            ctsToCancel?.Cancel();

            if (toRemove != null && toRemove.Count > 0)
            {
                var useDefaultRemoval = UsesDefaultGenerationRemoval;
                var removeTriggerTasks = new List<Task>(toRemove.Count);
                foreach (var (triggerName, operatorName) in toRemove)
                {
                    removeTriggerTasks.Add(useDefaultRemoval
                        ? _streamScheduler.RemoveSchedule(triggerName, operatorName)
                        : RemoveCustomScheduleForClearAsync(operatorName, triggerName));
                }
                await Task.WhenAll(removeTriggerTasks).ConfigureAwait(false);
            }
        }

        private async Task RemoveCustomScheduleForClearAsync(string operatorName, string triggerName)
        {
            var keyGate = AcquireCustomScheduleKeyGate(operatorName, triggerName);
            try
            {
                bool acquired;
                lock (_triggerLock)
                {
                    if (keyGate.Semaphore.Wait(0))
                    {
                        acquired = true;
                        keyGate.DeferredClearRemoval = false;
                    }
                    else
                    {
                        // An in-flight operation already holds keyGate.Semaphore. Record the deferred removal
                        // atomically under _triggerLock so the current holder executes RemoveSchedule strictly
                        // serialized before releasing the gate — without deadlocking StopAsync/DisposeAsync
                        // against a blocked custom Schedule or invoking RemoveSchedule concurrently.
                        acquired = false;
                        keyGate.DeferredClearRemoval = true;
                    }
                }

                if (acquired)
                {
                    try
                    {
                        await _streamScheduler.RemoveSchedule(triggerName, operatorName).ConfigureAwait(false);
                    }
                    finally
                    {
                        await ReleaseCustomScheduleKeyGateHoldingSemaphoreAsync(keyGate, triggerName, operatorName).ConfigureAwait(false);
                    }
                }
            }
            finally
            {
                ReleaseCustomScheduleKeyGate(operatorName, triggerName, keyGate);
            }
        }

        internal void EgressCheckpointDone(string name, ILockingEvent? lockingEvent)
        {
            lock (_contextLock)
            {
                _logger.CallingEgressCheckpointDone(streamName, currentState.ToString());
                _state!.EgressCheckpointDone(name, lockingEvent);
            }
        }

        internal void EgressDependenciesDone(string name)
        {
            // Signals without a locking event come from checkpoint acknowledgement paths and
            // are always treated as checkpoint related.
            EgressDependenciesDone(name, null);
        }

        internal void EgressDependenciesDone(string name, ILockingEvent? lockingEvent)
        {
            lock (_contextLock)
            {
                _state!.EgressDependenciesDone(name, lockingEvent);
            }
        }

        internal Task TriggerCheckpoint(bool isScheduled = false)
        {
            lock (_contextLock)
            {
                _state!.TriggerCheckpoint(isScheduled);
            }
            return Task.CompletedTask;
        }

        internal Task OnFailure(Exception? e)
        {
            // Ingore block stop exceptions
            // Since they are sent by the failure state to stop running blocks
            if (IsBlockStopException(e))
            {
                return Task.CompletedTask;
            }
            if (_disposed)
            {
                // The failure state reenters itself without going through TransitionTo
                _logger.LogDebug("Ignoring a failure on stream {stream}, the stream has been disposed.", streamName);
                return Task.CompletedTask;
            }
            if (e != null)
            {
                // Counted by the restart that follows, a coordination restart in between does not hide it.
                Interlocked.Exchange(ref _realFailurePending, 1);
            }
            var activity = s_exceptionActivitySource.StartActivity("StreamFailure", ActivityKind.Internal, null);

            if (activity != null)
            {
                activity.SetStatus(ActivityStatusCode.Error);
                activity.SetTag("stream", streamName);
                if (e != null)
                {
                    activity.SetTag("exception", e);
                }
                activity.Stop();
                activity.Dispose();
            }

            // The local restore version is not captured here. A checkpoint may still be
            // committing, capturing the last completed version now would discard it. The
            // failure teardown decides the version after the commit settles, see
            // FailureStreamState.StopAndDispose. A peer requested rollback still caps it
            // through FailAndRollback.

            _logger.StreamError(e, streamName);
            lock (_contextLock)
            {
                if (_notificationReciever != null)
                {
                    _notificationReciever.OnFailure(e);
                }

                return _state!.OnFailure();
            }
        }

        internal bool IsBlockStopException(Exception? exception)
        {
            bool tearingDown = currentState is StreamStateValue.Deleting or StreamStateValue.Stopping;
            return IsBlockStopExceptionCore(exception, tearingDown, hasBlockStop: false);
        }

        private static bool ContainsBlockStopException(Exception exception)
        {
            if (exception is BlockStopException)
            {
                return true;
            }
            if (exception is AggregateException aggregate)
            {
                for (int i = 0; i < aggregate.InnerExceptions.Count; i++)
                {
                    if (ContainsBlockStopException(aggregate.InnerExceptions[i]))
                    {
                        return true;
                    }
                }
            }
            return false;
        }

        private static bool IsBlockStopExceptionCore(Exception? exception, bool tearingDown, bool hasBlockStop)
        {
            if (exception == null)
            {
                return false;
            }
            if (exception is BlockStopException)
            {
                return true;
            }
            if (tearingDown && hasBlockStop && (exception is OperationCanceledException or ObjectDisposedException))
            {
                return true;
            }
            if (exception is AggregateException aggregate)
            {
                if (aggregate.InnerExceptions.Count == 0)
                {
                    return false;
                }
                bool containsStop = hasBlockStop || ContainsBlockStopException(aggregate);
                for (int i = 0; i < aggregate.InnerExceptions.Count; i++)
                {
                    if (!IsBlockStopExceptionCore(aggregate.InnerExceptions[i], tearingDown, containsStop))
                    {
                        return false;
                    }
                }
                return true;
            }
            return false;
        }

        internal Task StartAsync()
        {
            // A pause that was refused while a stop or delete was pending must still apply
            // to the next start. The options monitor only fires on changes, so the current
            // value is read here, otherwise the stream would run while the configuration
            // says paused.
            if (_pauseMonitor?.CurrentValue.IsPaused == true)
            {
                Pause();
            }
            return _state!.StartAsync();
        }

        internal Task DeleteAsync()
        {
            // The caller awaits the actual deletion, not just the transition into the
            // deleting state. The delete itself runs as a background task, deleting states
            // that only start it would let the caller dispose the stream while the delete
            // still works on the blocks and the state manager.
            Task result;
            lock (_checkpointLock)
            {
                if (_disposed)
                {
                    return Task.FromException(new ObjectDisposedException(nameof(DataflowStream), $"The stream `{streamName}` has been disposed."));
                }
                if (_deleteTask == null)
                {
                    _deleteTask = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                }
                result = _deleteTask.Task;
            }
            // The delete supersedes a pause. The resume runs after the delete task is
            // created, a pause that races this call either sees the pending delete and is
            // refused or is cleared here, a paused source would freeze the teardown.
            Resume();
            lock (_contextLock)
            {
                if (!_disposed)
                {
                    _ = _state!.DeleteAsync();
                }
            }
            return result;
        }

        internal Task StopAsync()
        {
            // The context lock must never be taken inside the checkpoint lock: the state
            // machine takes the context lock first and the checkpoint lock second, for
            // example when checkpoint acknowledgements from other substreams arrive, nesting
            // them in the opposite order here deadlocks with those paths and every later
            // lock taker piles up behind them, freezing the whole stream.
            Task result;
            bool dispatchStop = false;
            lock (_checkpointLock)
            {
                if (_disposed)
                {
                    return Task.FromException(new ObjectDisposedException(nameof(DataflowStream), $"The stream `{streamName}` has been disposed."));
                }
                if (_stopTask == null)
                {
                    _stopTask = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    dispatchStop = true;
                }
                result = _stopTask.Task;
            }
            if (dispatchStop)
            {
                // The stop supersedes a pause. The resume runs after the stop task is
                // created, a pause that races this call either sees the pending stop and is
                // refused or is cleared here, a paused source would freeze the stop drain.
                Resume();
                lock (_contextLock)
                {
                    if (!_disposed)
                    {
                        _ = _state!.StopAsync();
                    }
                }
            }
            return result;
        }

        /// <summary>
        /// Disposes the stream, faults and joins active blocks, then releases their resources.
        /// The stream cannot be started again after this.
        /// </summary>
        /// <returns></returns>
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposeClaimed, 1) == 1)
            {
                // A second dispose has nothing left to tear down
                return;
            }
            try
            {
                await DisposeStreamAsync();
            }
            finally
            {
                // Undisposed meters keep reporting and root the stream.
                _contextMeter.Dispose();
                _streamMetrics.Dispose();

                // Last, teardown transitions still reach the listeners.
                await DisposeOwnedResources();
            }
        }

        private async Task DisposeOwnedResources()
        {
            foreach (var resource in _ownedResources)
            {
                try
                {
                    // Blocking hosts would deadlock on a captured context.
                    await resource.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    // An owned resource never fails the dispose.
                    _logger.LogWarning(e, "Failed to dispose a resource owned by stream {stream}.", streamName);
                }
            }
        }

        private async Task DisposeStreamAsync()
        {
            // Marked first, a failing stream would otherwise restart forever
            _disposed = true;
            _lastStopWasClean = false;
            RunLoopSession? activeSession;
            lock (_contextLock)
            {
                activeSession = _activeRunSession;
                _activeRunSession = null;
            }
            activeSession?.Cancel();
            _disposeCancellation.Cancel();
            RequestVertexCancellation();
            // A message parked at a pause gate would hold block completion forever
            Resume();
            ForEachVersionAgreement(agreement => agreement.AbortPendingOperations());
            _wantedState = StreamStateValue.NotStarted;

            CancelTriggerRegistration();
            try
            {
                await ClearTriggers();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Clearing scheduled triggers during dispose failed for stream {stream}.", streamName);
            }

            lock (_checkpointLock)
            {
                if (checkpointTask != null)
                {
                    checkpointTask.SetCanceled();
                    checkpointTask = null;
                }
                // Cancel the schedule chain, it rearms itself
                ClearSchedulingState_NoLock();
            }

            await WaitForStateManagerToSettle("Dispose");

            await _blockTeardownGate.WaitAsync();
            try
            {
                bool blocksClaimed;
                lock (_blockClaimLock)
                {
                    blocksClaimed = _blocksCreated == 1;
                    _blocksCreated = 0;
                }
                if (blocksClaimed)
                {
                    // Completing or disposing never-created blocks throws; a stream whose start
                    // failed before creating them (or whose failure teardown already disposed
                    // them) has nothing left to complete.
                    ForEachBlock((key, block) =>
                    {
                        block.Fault(new BlockStopException("The stream was disposed."));
                    });

                    await WaitForBlocksToComplete("Dispose");
                    await ForEachBlockAsync(async (key, block) =>
                    {
                        await block.DisposeAsync();
                    });
                }

                _stateManager.Dispose();

                _streamMemoryManager.Dispose();
            }
            finally
            {
                // Always fail pending teardown waiters even if block/state disposal throws.
                FailTeardownWaiters(new ObjectDisposedException(nameof(DataflowStream), $"The stream `{streamName}` was disposed while a stop or delete was pending."));
                _blockTeardownGate.Release();
            }

        }

        /// <summary>
        /// Requests cancellation once per run, without releasing callback or storage ownership.
        /// </summary>
        internal void RequestVertexCancellation()
        {
            lock (_blockClaimLock)
            {
                if (_blocksCreated == 0 || _vertexCancellationGeneration == _blockGeneration) return;
                _vertexCancellationGeneration = _blockGeneration;
                // CancelAsync marks each token now and invokes its handlers outside engine
                // locks. Handlers may themselves request failure. Retain their lifetime too.
                var cancellations = new List<Task>();
                ForEachBlock((_, block) =>
                {
                    if (block is IStreamVertexCancellation cancellation)
                        cancellations.Add(cancellation.CancelPendingOperations());
                });
                _vertexCancellationTask = ObserveVertexCancellation(Task.WhenAll(cancellations));
            }
        }

        private async Task ObserveVertexCancellation(Task cancellation)
        {
            try { await cancellation.ConfigureAwait(false); }
            catch (Exception e)
            {
                // CancelAsync still invokes every handler when one throws. Once all have
                // settled, failure teardown can continue and release the run's resources.
                _logger.LogWarning(e, "A vertex cancellation handler failed on stream {stream}.", streamName);
            }
        }

        internal Task WaitForVertexCancellation()
        {
            lock (_blockClaimLock) return _vertexCancellationTask;
        }

        /// <summary>
        /// Waits for initialization, writes, callbacks and cancellation handlers to settle.
        /// A timeout stops background walks but never grants ownership to a successor.
        /// </summary>
        internal async Task WaitForStateManagerToSettle(string phase)
        {
            var waitStart = Stopwatch.GetTimestamp();
            bool warned = false;
            while (true)
            {
                Task? startInitGate;
                Task vertexCancellation;
                lock (_blockClaimLock)
                {
                    startInitGate = _inFlightStartInitGate;
                    vertexCancellation = _vertexCancellationTask;
                }
                // The gate spans the start's whole state manager region
                bool startSettled = startInitGate == null || startInitGate.IsCompleted;
                // Claimed under the checkpoint lock before the task is scheduled, so a zero read
                // under it cannot race a claim decided before this teardown.
                bool writesSettled;
                lock (_checkpointLock)
                {
                    writesSettled = Volatile.Read(ref _stateManagerWriteCount) == 0;
                }
                // Walks start at the barrier, after the stop request they are the manager's dispose to release.
                bool walksSettled = warned || !_stateManager.HasCommitsInFlight;
                if (startSettled && writesSettled && vertexCancellation.IsCompleted && walksSettled)
                {
                    return;
                }
                if (!warned && Stopwatch.GetElapsedTime(waitStart) > _dataflowStreamOptions.StopDrainTimeout)
                {
                    _logger.LogWarning("{phase} of stream {stream} is still waiting for initialization, callbacks or a state manager write after {timeout}, the state manager may be wedged on storage; ownership is retained until they settle.", phase, streamName, _dataflowStreamOptions.StopDrainTimeout);
                    // Walks give up at their next page, a checkpoint joined on them can then settle.
                    _stateManager.RequestStopCommits();
                    warned = true;
                }
                await Task.Delay(10);
            }
        }

        public StreamGraph GetGraph()
        {
            var metricsSnapshot = _streamMetrics.GetSnapshot();
            Dictionary<string, GraphNode> nodes = new Dictionary<string, GraphNode>();
            List<GraphEdge> edges = new List<GraphEdge>();
            // Get links
            foreach (var block in _blockLookup)
            {
                GraphNode? graphNode = null;
                if (metricsSnapshot.TryGetValue(block.Key, out var value))
                {
                    graphNode = new GraphNode(block.Key, block.Value.DisplayName, value.Counters, value.Gauges);
                }
                else
                {
                    graphNode = new GraphNode(block.Key, block.Value.DisplayName, new List<CounterSnapshot>(), new List<GaugeSnapshot>());
                }
                nodes.Add(block.Key, graphNode);

                var links = block.Value.GetLinks();

                foreach (var link in links)
                {
                    if (link is IStreamVertex streamVertex)
                    {
                        edges.Add(new GraphEdge(block.Key, streamVertex.Name));
                    }
                    else if (link is MultipleInputTargetHolder target)
                    {
                        edges.Add(new GraphEdge(block.Key, target.OperatorName));
                    }
                }
            }

            return new StreamGraph(nodes, edges, currentState);
        }

        internal ValueTask CheckForPauseAsync()
        {
            lock (_pauseLock)
            {
                if (_pauseSource != null)
                {
                    return new ValueTask(_pauseSource.Task);
                }
            }
            return ValueTask.CompletedTask;
        }

        internal void CheckForPause()
        {
            Task? task = default;
            lock (_pauseLock)
            {
                if (_pauseSource != null)
                {
                    task = _pauseSource.Task;
                }
            }
            if (task != null)
            {
                task.Wait();
            }
        }

        public void Pause()
        {
            lock (_pauseLock)
            {
                if (_pauseSource != null)
                {
                    return;
                }
                if (_stopTask != null || _deleteTask != null || _disposed)
                {
                    // A stop, delete or dispose supersedes the pause. Gating the sources here would
                    // freeze the drain, a parked source can hold the ingress checkpoint
                    // lock that the stop cycle needs to inject its barrier.
                    return;
                }
                if (currentState == StreamStateValue.Stopping ||
                    currentState == StreamStateValue.Deleting ||
                    currentState == StreamStateValue.Deleted)
                {
                    // The task check above misses a teardown whose caller tasks were already
                    // completed or failed, for example a delete that gave up. Pausing here
                    // would mask the terminal status as Paused forever, nothing resumes a
                    // deleted stream.
                    return;
                }
                _pauseSource = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _statusBeforePause = Status;
                SetStatus(StreamStatus.Paused);
            }
            // The pause marker is the source of truth and the vertex gates are derived from
            // it, they are applied here and re-applied by SyncPauseGates when the stream
            // enters the running state for vertices that were rebuilt or not present yet.
            ForEachBlock((id, block) => block.Pause());
            bool cleared;
            lock (_pauseLock)
            {
                cleared = _pauseSource == null;
            }
            if (cleared)
            {
                // A concurrent resume won the race after the gates were applied, undo them.
                ForEachBlock((id, block) => block.Resume());
            }
        }

        public void Resume()
        {
            lock (_pauseLock)
            {
                if (_pauseSource == null)
                {
                    return;
                }
                // The marker must be cleared before the status is restored, SetStatus
                // records instead of writes while the marker is set.
                _pauseSource.SetResult();
                _pauseSource = null;
                SetStatus(_statusBeforePause);
            }
            // Release the gates directly from the block registry, the state here can be
            // failure or starting since a paused stream parks its recovery until the resume,
            // and the gates survive on the reused operators across a block rebuild.
            // Resuming a vertex that is not paused is a no-op.
            ForEachBlock((id, block) => block.Resume());
            bool marked;
            lock (_pauseLock)
            {
                marked = _pauseSource != null;
            }
            if (marked)
            {
                // A newer pause raced this resume and its gates were just released,
                // re-apply them, the same undo protocol as Pause uses for the
                // symmetric race.
                ForEachBlock((id, block) => block.Pause());
                bool cleared;
                lock (_pauseLock)
                {
                    cleared = _pauseSource == null;
                }
                if (cleared)
                {
                    ForEachBlock((id, block) => block.Resume());
                }
            }
        }

        /// <summary>
        /// Applies the vertex gates when the pause marker is set, called when the stream
        /// enters the running state, a pause requested while starting or failing only marks
        /// the context. Nothing is released when the marker is not set, gates are only ever
        /// applied together with the marker. The visible status is owned by Pause and
        /// Resume, SetStatus keeps it at Paused while the marker is set.
        /// </summary>
        internal void SyncPauseGates()
        {
            bool paused;
            lock (_pauseLock)
            {
                paused = _pauseSource != null;
            }
            if (paused)
            {
                ForEachBlock((id, block) => block.Pause());
                lock (_pauseLock)
                {
                    paused = _pauseSource != null;
                }
                if (!paused)
                {
                    // A concurrent resume won the race, undo the gates.
                    ForEachBlock((id, block) => block.Resume());
                }
            }
        }

        /// <summary>
        /// Fails the tasks that stop and delete callers await. Used when a teardown gives
        /// up, the callers must observe the failure instead of waiting forever. The stop
        /// task is failed too, a delete implies the stop and a stop caller must not
        /// outwait a failed delete.
        /// </summary>
        internal void FailTeardownWaiters(Exception exception)
        {
            TaskCompletionSource? deleteTask;
            TaskCompletionSource? stopTask;
            lock (_checkpointLock)
            {
                deleteTask = _deleteTask;
                _deleteTask = null;
                stopTask = _stopTask;
                _stopTask = null;
            }
            deleteTask?.TrySetException(exception);
            stopTask?.TrySetException(exception);
        }

        internal Task RequestFailure(int blockGeneration, Exception? exception, long? restoreVersion)
        {
            lock (_contextLock)
            {
                lock (_blockClaimLock)
                {
                    if (_disposed || _blocksCreated == 0 || _blockGeneration != blockGeneration)
                    {
                        return Task.CompletedTask;
                    }
                }
                return FailAndRollback(exception, restoreVersion);
            }
        }

        internal Task FailAndRollback(Exception? exception, long? restoreVersion = default)
        {
            lock (_checkpointLock)
            {
                if (restoreVersion.HasValue)
                {
                    // A peer requested rollback version, it caps how far the teardown can
                    // roll forward. The local last completed version is decided later, after
                    // any in-flight commit settled, see FailureStreamState.StopAndDispose.
                    if (!_restoreCheckpointVersion.HasValue || _restoreCheckpointVersion.Value > restoreVersion.Value)
                    {
                        _restoreCheckpointVersion = restoreVersion.Value;
                    }
                }
            }
            if (restoreVersion.HasValue && currentState == StreamStateValue.NotStarted)
            {
                lock (_checkpointLock)
                {
                    // Stopped, capped by what is stored, applied at next start.
                    var completed = _stateManager.LastCompletedCheckpointVersion;
                    if (_restoreCheckpointVersion.HasValue && _restoreCheckpointVersion.Value > completed)
                    {
                        _restoreCheckpointVersion = completed;
                    }
                }
                _logger.LogDebug("Stream {stream} is stopped, a peer requested a rollback to {version}, it applies at the next start.", streamName, restoreVersion.Value);
                return Task.CompletedTask;
            }
            if (!restoreVersion.HasValue && exception == null && currentState == StreamStateValue.NotStarted)
            {
                // A peer recovers, a stopped stream joins its wave at the next start.
                _logger.LogDebug("Stream {stream} is stopped, a peer recovers, the versions are compared at the next start.", streamName);
                return Task.CompletedTask;
            }
            return OnFailure(exception);
        }
    }
}
