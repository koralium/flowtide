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
using FlowtideDotNet.Core;
using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Operators.Exchange;
using FlowtideDotNet.DependencyInjection;
using FlowtideDotNet.Cluster.Orleans.Interfaces;
using FlowtideDotNet.Cluster.Orleans.Internal;
using FlowtideDotNet.Cluster.Orleans.Messages;
using FlowtideDotNet.Substrait;
using Microsoft.Extensions.Logging;
using Orleans.Runtime;
using FlowtideDotNet.DependencyInjection.Internal;
using Microsoft.Extensions.DependencyInjection;
using FlowtideDotNet.Storage;
using Orleans.Concurrency;

namespace FlowtideDotNet.Cluster.Orleans.Grains
{
    // Reentrant so the grain can serve fetches from the other substreams while it runs a
    // long operation itself, two stopping grains would otherwise deadlock waiting for each
    // other to serve the stop drain fetches. The handlers only read fields set at startup
    // and delegate to the stream which does its own synchronization.
    [Reentrant]
    [KeepAlive]
    internal class SubStreamGrain : Grain, ISubStreamGrain, IRemindable, IGrainMigrationParticipant
    {
        // Keeps the substream running across silo failures. KeepAlive only protects a live
        // activation, if all substream grains were on a lost silo no call ever reactivates
        // them, the reminder fires on a surviving silo and resumes the stream.
        private const string KeepAliveReminderName = "flowtide_keepalive";

        private readonly IPersistentState<SubStreamGrainStorage> _state;
        private readonly ConnectorManagerFactory _connectorManagerFactory;
        private readonly ILoggerFactory _loggerFactory;
        private readonly ILogger<SubStreamGrain> _logger;
        private readonly IGrainFactory _grainFactory;
        private readonly Action<string, string, IFlowtideStorageBuilder> _storageBuilder;
        private sealed class BackgroundRunState
        {
            public volatile bool TickLoopEntered;
        }

        private readonly FlowtideOrleansOptions _options;
        private Base.Engine.DataflowStream? _stream;
        private OrleansCommunicationFactory? _orleansCommunicationFactory;
        private CancellationTokenSource? _tickCancellation;
        private Task? _tickLoopTask;
        private BackgroundRunState? _backgroundRunState;
        // A migration is pending: the stream was handed off and must not restart here, the
        // migrated activation resumes it. Cleared by the reminder if the runtime skipped it.
        private bool _migrating;
        // Stopped cleanly for a handoff, carried to the next activation.
        private bool _handoffCompletedCleanly;

        public SubStreamGrain(
            [PersistentState("substream", "stream_metadata")] IPersistentState<SubStreamGrainStorage> state,
            ConnectorManagerFactory connectorManagerFactory,
            ILoggerFactory loggerFactory,
            IGrainFactory grainFactory,
            Action<string, string, IFlowtideStorageBuilder> storageBuilder,
            FlowtideOrleansOptions options)
        {
            this._state = state;
            this._connectorManagerFactory = connectorManagerFactory;
            this._loggerFactory = loggerFactory;
            this._logger = loggerFactory.CreateLogger<SubStreamGrain>();
            this._grainFactory = grainFactory;
            this._storageBuilder = storageBuilder;
            this._options = options;
        }

        public async Task CheckpointDone(CheckpointDoneRequest request)
        {
            if (_orleansCommunicationFactory == null ||
                !_orleansCommunicationFactory.handlers.TryGetValue(request.Requestor, out var handler))
            {
                // The stream has not started yet, nothing waits for this notification
                return;
            }
            await handler.TargetCheckpointDone(request.CheckpointVersion, request.CheckpointEpoch, request.CoversPeerStopBarrier);
        }

        // Test seam: drops durability claims arriving at an activation (grain key, activation id).
        internal static Func<string, string, bool>? DropDurabilityClaimForTests;

        public async Task DurabilityClaim(DurabilityClaimRequest request)
        {
            if (DropDurabilityClaimForTests?.Invoke(this.GetPrimaryKeyString(), ((IGrainBase)this).GrainContext.ActivationId.ToString()) == true) return;
            if (_orleansCommunicationFactory == null ||
                !_orleansCommunicationFactory.handlers.TryGetValue(request.Requestor, out var handler))
            {
                // The stream has not started yet, the claim is sent again later
                return;
            }
            await handler.TargetDurabilityClaim(request.Version, request.Radius, request.InitVersion, new RecoveryWave(request.WaveCounter, request.WaveId), request.SenderCheckpointEpoch, request.TargetCheckpointEpoch, request.RequestReply);
        }

        public Task FailAndRecoverAsync(FailAndRecoverRequest request)
        {
            if (_orleansCommunicationFactory == null ||
                !_orleansCommunicationFactory.handlers.TryGetValue(request.Requestor, out var handler))
            {
                // The stream has not started yet, there is nothing to recover.
                return Task.CompletedTask;
            }
            if (!_peerFetchEpochs.TryGetValue(request.Requestor, out var announcedEpoch))
            {
                // Without an announcement the requestor cannot be told apart from a zombie.
                // Refused; a live requestor re-runs the handshake on its restart, which
                // reconciles the versions.
                _logger.LogDebug("Refusing fail and recover of wave {wave} from {requestor}, no fetch epoch has been announced to this activation.", request.WaveCounter, request.Requestor);
                return Task.CompletedTask;
            }
            if (request.FetchEpoch < announcedEpoch)
            {
                // A rollback request from an abandoned instance: applying it would drag the
                // live stream back to the zombie's restore point, discarding committed
                // progress on both substreams. A live requestor bumps its epoch on failure
                // before notifying, so a legitimate request is never below the announcement.
                _logger.LogDebug("Refusing fail and recover of wave {wave} from {requestor} with fetch epoch {requestEpoch}, announced epoch is {announcedEpoch}.", request.WaveCounter, request.Requestor, request.FetchEpoch, announcedEpoch);
                return Task.CompletedTask;
            }
            // Acknowledge immediately, awaiting the recovery would time the caller out
            _ = Task.Run(async () =>
            {
                try
                {
                    await handler.FailAndRecover(new RecoveryWave(request.WaveCounter, request.WaveId));
                }
                catch (Exception e)
                {
                    _logger.LogWarning(e, "Fail and recover of substream {substream} failed, the initialize handshake reconciles the versions at the next start.", this.GetPrimaryKeyString());
                }
            });
            return Task.CompletedTask;
        }

        public async Task<FetchDataResponse> FetchDataAsync(FetchDataRequest request)
        {
            if (_orleansCommunicationFactory == null ||
                !_orleansCommunicationFactory.handlers.TryGetValue(request.Requestor, out var handler))
            {
                // No stream runs on this activation (e.g. a stop cleared the grain state while a peer
                // still fetches). Marked unknown so the fetcher fails and recovers instead of reading
                // an empty response as a healthy poll and starving forever.
                return new FetchDataResponse(default) { RequestorUnknown = true };
            }
            if (!_peerFetchEpochs.TryGetValue(request.Requestor, out var announcedEpoch))
            {
                // This activation has never seen an epoch announcement from the requestor,
                // for example after a reactivation on another silo. The requestor is told so
                // it can fail and recover, the handshake then re-announces the epoch.
                _logger.LogDebug("Refusing fetch from {requestor} with fetch epoch {requestEpoch}, no epoch has been announced to this activation.", request.Requestor, request.FetchEpoch);
                return new FetchDataResponse(default) { RequestorUnknown = true };
            }
            if (announcedEpoch != request.FetchEpoch)
            {
                // Fetch from a stale epoch (an abandoned instance, or from before a rollback); serving
                // it would hand events to a consumer that discards them. Marked unknown so a live
                // fetcher that landed here after an overwrite fails and recovers instead of starving.
                _logger.LogDebug("Refusing fetch from {requestor} with fetch epoch {requestEpoch}, announced epoch is {announcedEpoch}.", request.Requestor, request.FetchEpoch, announcedEpoch);
                return new FetchDataResponse(default) { RequestorUnknown = true };
            }
            var data = await handler.GetData(request.TargetIds, request.NumberOfEvents, default);
            // Handed over live: nothing is serialized here. A same-silo requestor consumes
            // these events with zero copies; only when the response actually crosses a silo
            // boundary does the payload codec write the wire format.
            return new FetchDataResponse(SubstreamEventsPayload.FromLive(data));
        }

        public async Task<GetEventsResponse> GetEventsAsync(GetEventsRequest request)
        {
            if (_stream == null)
            {
                return new GetEventsResponse(0, new List<IStreamEvent>(), true);
            }
            var msg = new ExchangeFetchDataMessage()
            {
                FromEventId = request.FromEventId
            };
            await _stream.CallTrigger($"exchange_{request.ExchangeTargetId}", msg);
            if (msg.OutEvents == null)
            {
                // The trigger has not been registered yet, treat the stream as not started
                return new GetEventsResponse(0, new List<IStreamEvent>(), true);
            }
            return new GetEventsResponse(msg.LastEventId, msg.OutEvents, false);
        }

        // The teardown in progress, stop and delete share it. The grain is reentrant, so a
        // retried or interleaved call must await the same teardown instead of starting a
        // second one, and while it is set the stream must not be rebuilt, a keep alive
        // reminder or start could otherwise run a new stream over the same storage that the
        // teardown still works on.
        private Task? _teardownTask;
        private bool _teardownIsDelete;
        private int _pendingTeardownCount;
        private int _pendingDeleteCount;
        private long _teardownGeneration;
        private (string StreamName, string SubstreamName, string PlanJson)? _pendingDeleteIdentity;

        public async Task StopStreamAsync()
        {
            _teardownGeneration++;
            _pendingTeardownCount++;
            try
            {
                while (_migrationTask is { IsCompleted: false } migration)
                {
                    try
                    {
                        await migration;
                    }
                    catch
                    {
                    }
                }
                if (_teardownTask == null ||
                    (_teardownTask.IsCompleted && !_teardownTask.IsCompletedSuccessfully))
                {
                    // Stopping supersedes any settled migration handoff so a subsequent start on the
                    // same activation rebuilds cleanly without announcing a stale clean handoff.
                    _teardownTask = null;
                    _teardownIsDelete = false;
                    _migrating = false;
                    _handoffCompletedCleanly = false;
                    _teardownTask = StopStreamCore();
                }
                await AwaitTeardown();
            }
            finally
            {
                _pendingTeardownCount--;
            }
        }

        private void CancelTickLoop()
        {
            var cts = _tickCancellation;
            var loopTask = _tickLoopTask;
            _tickCancellation = null;
            _tickLoopTask = null;
            _backgroundRunState = null;
            if (cts == null)
            {
                return;
            }
            cts.Cancel();
            if (loopTask == null || loopTask.IsCompleted)
            {
                cts.Dispose();
            }
            else
            {
                _ = loopTask.ContinueWith(
                    static (t, state) =>
                    {
                        _ = t.Exception;
                        ((CancellationTokenSource)state!).Dispose();
                    },
                    cts,
                    TaskScheduler.Default);
            }
        }

        private async Task CancelAndWaitTickLoopAsync(TimeSpan timeout, bool onlyWaitIfTickLoopEntered = false)
        {
            var cts = _tickCancellation;
            var loopTask = _tickLoopTask;
            var runState = _backgroundRunState;
            _tickCancellation = null;
            _tickLoopTask = null;
            _backgroundRunState = null;
            if (cts == null)
            {
                return;
            }
            cts.Cancel();
            if (loopTask == null || loopTask.IsCompleted)
            {
                cts.Dispose();
                return;
            }
            if (onlyWaitIfTickLoopEntered && runState != null && !runState.TickLoopEntered)
            {
                _ = loopTask.ContinueWith(
                    static (t, state) =>
                    {
                        _ = t.Exception;
                        ((CancellationTokenSource)state!).Dispose();
                    },
                    cts,
                    TaskScheduler.Default);
                return;
            }
            using var delayCts = new CancellationTokenSource();
            var delayTask = Task.Delay(timeout, delayCts.Token);
            var finished = await Task.WhenAny(loopTask, delayTask);
            if (finished == loopTask)
            {
                delayCts.Cancel();
                _ = loopTask.Exception;
                cts.Dispose();
            }
            else
            {
                _ = loopTask.ContinueWith(
                    static (t, state) =>
                    {
                        _ = t.Exception;
                        ((CancellationTokenSource)state!).Dispose();
                    },
                    cts,
                    TaskScheduler.Default);
            }
        }

        private async Task StopStreamCore()
        {
            if (_stream != null)
            {
                var stream = _stream;
                _stream = null;
                // Cancel the startup/tick token FIRST so any background StartAsync in flight knows
                // stop was requested, then stop the stream, drain any running tick loop, and always
                // dispose the detached stream so a late StartAsync cannot leave an orphaned zombie.
                _tickCancellation?.Cancel();
                try
                {
                    await stream.StopAsync();
                }
                finally
                {
                    await CancelAndWaitTickLoopAsync(TimeSpan.FromSeconds(2), onlyWaitIfTickLoopEntered: true);
                    await stream.DisposeAsync();
                }
            }
            else
            {
                await CancelAndWaitTickLoopAsync(TimeSpan.FromSeconds(2), onlyWaitIfTickLoopEntered: true);
            }
            // Clear the communication factory and announced epochs now the stream is gone, so
            // a peer fetch that races in before deactivation takes FetchDataAsync's 'no stream
            // runs' RequestorUnknown fast-path instead of being routed into the torn-down
            // exchange point. A restart rebuilds the factory and re-runs the handshake.
            _orleansCommunicationFactory = null;
            _peerFetchEpochs.Clear();
            // Snapshot stream identity before ClearStateAsync() wipes _state.State so a concurrent
            // DeleteStreamAsync() arriving before or during ClearStateAsync() can still rebuild
            // the stream handle and delete persistent storage.
            if (_state.State.StreamName != null &&
                _state.State.SubstreamName != null &&
                _state.State.PlanJson != null)
            {
                _pendingDeleteIdentity = (_state.State.StreamName, _state.State.SubstreamName, _state.State.PlanJson);
            }
            var reminder = await this.GetReminder(KeepAliveReminderName);
            if (reminder != null)
            {
                await this.UnregisterReminder(reminder);
            }
            // Clear the grain state so a reactivation does not start the stream again, the
            // stream state itself stays in its storage and a new start resumes from it.
            await _state.ClearStateAsync();
            if (_pendingDeleteCount == 0)
            {
                _pendingDeleteIdentity = null;
                DeactivateOnIdle();
            }
        }

        public async Task DeleteStreamAsync()
        {
            _teardownGeneration++;
            _pendingTeardownCount++;
            _pendingDeleteCount++;
            try
            {
                while (true)
                {
                    if (_migrationTask is { IsCompleted: false } migration)
                    {
                        try
                        {
                            await migration;
                        }
                        catch
                        {
                        }
                        continue;
                    }
                    if (_teardownTask is { IsCompleted: false } existingTeardown && !_teardownIsDelete)
                    {
                        // A non-delete StopStreamCore is running; wait for it to finish stopping the
                        // active stream (it snapshots _pendingDeleteIdentity before ClearStateAsync and
                        // keeps the activation alive while _pendingDeleteCount > 0), then delete.
                        try
                        {
                            await existingTeardown;
                        }
                        catch
                        {
                        }
                        continue;
                    }
                    break;
                }
                if (_teardownTask == null ||
                    (_teardownTask.IsCompleted && (!_teardownIsDelete || !_teardownTask.IsCompletedSuccessfully)))
                {
                    // Clear any completed prior stop or faulted delete and any settled migration handoff
                    // flags so BuildStream instantiates the stream handle and DeleteStreamCore deletes storage.
                    _teardownTask = null;
                    _teardownIsDelete = false;
                    _migrating = false;
                    _handoffCompletedCleanly = false;
                    // A reactivated grain (or one whose state was just cleared by StopStreamCore) may not
                    // have built the stream yet; build the stream instance without launching a background
                    // start or tick loop so DeleteStreamCore can reach its state storage directly.
                    BuildStream(allowPendingDeleteIdentity: true);
                    _teardownIsDelete = true;
                    _teardownTask = DeleteStreamCore();
                }
                await AwaitTeardown();
            }
            finally
            {
                _pendingDeleteCount--;
                _pendingTeardownCount--;
            }
        }

        private async Task DeleteStreamCore()
        {
            if (_stream != null)
            {
                var stream = _stream;
                _stream = null;
                _tickCancellation?.Cancel();
                // The engine handles delete in any state and completes when the state is
                // deleted. The tick loop is cancelled before disposal, and dispose runs even
                // when the delete throws so storage handles are always released.
                try
                {
                    await stream.DeleteAsync();
                }
                finally
                {
                    await CancelAndWaitTickLoopAsync(TimeSpan.FromSeconds(2), onlyWaitIfTickLoopEntered: true);
                    await stream.DisposeAsync();
                }
            }
            else
            {
                await CancelAndWaitTickLoopAsync(TimeSpan.FromSeconds(2), onlyWaitIfTickLoopEntered: true);
            }
            // See StopStreamCore: drop the communication factory and epochs so a racing peer
            // fetch hits the RequestorUnknown fast-path rather than the deleted exchange point.
            _orleansCommunicationFactory = null;
            _peerFetchEpochs.Clear();
            var reminder = await this.GetReminder(KeepAliveReminderName);
            if (reminder != null)
            {
                await this.UnregisterReminder(reminder);
            }
            await _state.ClearStateAsync();
            _pendingDeleteIdentity = null;
            DeactivateOnIdle();
        }

        private async Task AwaitTeardown()
        {
            var teardown = _teardownTask!;
            try
            {
                await teardown;
            }
            catch
            {
                // A failed teardown may be retried, the next call starts a fresh attempt.
                // Only the observed task is cleared, a retry may already have replaced it.
                if (ReferenceEquals(_teardownTask, teardown))
                {
                    _teardownTask = null;
                    _teardownIsDelete = false;
                }
                throw;
            }
            // Cleared on success too: the grain state is already cleared, and a stale
            // completed teardown must not refuse a fresh start on this activation.
            if (ReferenceEquals(_teardownTask, teardown))
            {
                _teardownTask = null;
                _teardownIsDelete = false;
            }
        }

        // The most recent stream failure on this activation, surfaced through GetStatusAsync.
        // Failures do not propagate out of StartAsync, the stream retries them in the
        // background, so they are captured through the failure listener.
        private volatile string? _lastFailure;
        // Checked across the handoff, a failed stop is not clean.
        private int _failureCount;

        public Task<SubstreamStatus> GetStatusAsync()
        {
            var stream = _stream;
            return Task.FromResult(new SubstreamStatus
            {
                SubstreamName = _state.State.SubstreamName,
                IsStarted = _state.RecordExists,
                State = stream?.State,
                Health = stream?.Health,
                LastFailure = _lastFailure,
                ActivationId = ((IGrainBase)this).GrainContext.ActivationId.ToString()
            });
        }

        // Stream state observed by the previous keep alive reminder tick, used to detect a
        // stream that is stuck in the same non running state for a whole reminder period.
        private Base.Engine.StreamStateValue? _reminderObservedState;

        // Consecutive keep alive ticks that saw the current stream in the start agreement wait.
        private int _agreementWaitTicks;

        // Fetch epoch per requestor substream, announced through the initialize handshake.
        // Fetches from any other epoch are refused, see FetchDataRequest.FetchEpoch. Only
        // accessed from grain turns.
        private readonly Dictionary<string, long> _peerFetchEpochs = new Dictionary<string, long>();

        // Test seam: the fetch epoch currently announced for a requestor, so the epoch
        // fencing decision can be asserted without wiring up a live communication factory.
        internal bool TryGetAnnouncedFetchEpoch(string requestor, out long epoch) => _peerFetchEpochs.TryGetValue(requestor, out epoch);

        // True while MigrateAsync itself is executing stop/dispose teardown on this activation.
        private bool _migrationInProgress;
        private Task? _migrationTask;

        public Task ReceiveReminder(string reminderName, TickStatus status)
        {
            // Delivering the reminder activates the grain, which resumes the stream when
            // none is running. A stream stuck in the same non running state for a whole
            // reminder period, for example when a recovery hangs on a lost silo, is
            // recreated by deactivating the grain.
            var stream = _stream;
            if (stream == null)
            {
                if (_migrationInProgress || _pendingTeardownCount > 0 || _teardownTask is { IsCompleted: false })
                {
                    // MigrateAsync or a queued/active teardown owns this activation; do not
                    // start a second stream concurrently against the same persistent storage.
                    return Task.CompletedTask;
                }
                if (_migrating)
                {
                    // The runtime never moved the activation (e.g. placement picked the same
                    // silo). Restart locally rather than stay down, still announcing the handoff.
                    _logger.LogWarning("Substream {substream} requested a migration that never happened, resuming the stream locally.", this.GetPrimaryKeyString());
                    _migrating = false;
                }
                StartStream();
                return Task.CompletedTask;
            }
            var state = stream.State;
            if (stream.IsWaitingForConnectedStreams)
            {
                // Waiting for another substream is tolerated for a bounded number of ticks, a wait that never ends needs a new activation.
                _reminderObservedState = null;
                if (++_agreementWaitTicks > Math.Max(1, _options.AgreementWaitReminderTicks))
                {
                    _logger.LogWarning(
                        "Substream {substream} has been waiting for the start agreement for {ticks} reminder ticks, recreating it.",
                        this.GetPrimaryKeyString(), _agreementWaitTicks);
                    _agreementWaitTicks = 0;
                    DeactivateOnIdle();
                }
                return Task.CompletedTask;
            }
            _agreementWaitTicks = 0;
            if (state != Base.Engine.StreamStateValue.Running &&
                _reminderObservedState == state)
            {
                _logger.LogWarning(
                    "Substream {substream} has been stuck in state {state} for a whole reminder period, recreating it.",
                    this.GetPrimaryKeyString(), state);
                _reminderObservedState = null;
                DeactivateOnIdle();
                return Task.CompletedTask;
            }
            _reminderObservedState = state;
            return Task.CompletedTask;
        }

        public override async Task OnDeactivateAsync(DeactivationReason reason, CancellationToken cancellationToken)
        {
            await CancelAndWaitTickLoopAsync(TimeSpan.FromSeconds(2), onlyWaitIfTickLoopEntered: true);
            if (_stream != null)
            {
                var stream = _stream;
                _stream = null;
                // The grain is deactivating, tear down locally instead of running the
                // coordinated stop, the stop drain needs fetches from other substreams which
                // a shutting down silo blocks. The next activation resumes from the last
                // checkpoint and the initialize handshake reconciles the versions.
                // Bounded wait, the dispose can hang on in flight calls to lost silos and
                // must not stall the deactivation.
                var disposeTask = stream.DisposeAsync().AsTask();
                await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromSeconds(5), cancellationToken));
            }
            await base.OnDeactivateAsync(reason, cancellationToken);
        }

        public async Task MigrateAsync()
        {
            // Must run here, in a normal reentrant call, not in OnDeactivateAsync: once
            // deactivation starts incoming calls queue for the next activation, so the peers
            // could no longer fetch or ack the stop barrier and the drain would never complete.
            long teardownGeneration = _teardownGeneration;
            bool teardownActiveAtEntry = _pendingTeardownCount > 0 || _teardownTask != null;
            if (_migrationTask is { IsCompleted: false })
            {
                // A concurrent MigrateAsync() must await the in-flight migration instead of
                // calling MigrateOnIdle() mid-drain (which sets State=Deactivating and blocks peers).
                while (_migrationTask is { IsCompleted: false } activeMigration)
                {
                    try
                    {
                        await activeMigration;
                    }
                    catch
                    {
                    }
                }
            }
            else
            {
                var stream = _stream;
                if (stream != null && _teardownTask == null && _pendingTeardownCount == 0 && !_migrating && !_migrationInProgress)
                {
                    var migration = RunMigrateAsync(stream);
                    _migrationTask = migration;
                    try
                    {
                        await migration;
                    }
                    finally
                    {
                        if (ReferenceEquals(_migrationTask, migration))
                        {
                            _migrationTask = null;
                        }
                    }
                }
            }
            // Do not call MigrateOnIdle() when a stop or delete ran/was queued/is active or grain state was
            // already cleared: calling MigrateOnIdle() transitions Orleans ActivationData to Deactivating,
            // making teardown's DeactivateOnIdle() a no-op (migrating an empty [KeepAlive] grain or
            // resurrecting a stream on transient delete failure) and blocking peer calls during active drains.
            if (!teardownActiveAtEntry &&
                _teardownGeneration == teardownGeneration &&
                _teardownTask == null &&
                _pendingTeardownCount == 0 &&
                !_migrationInProgress &&
                _state.RecordExists)
            {
                this.MigrateOnIdle();
            }
        }

        private async Task RunMigrateAsync(Base.Engine.DataflowStream stream)
        {
            _migrating = true;
            _migrationInProgress = true;
            bool keepMigrating = false;
            try
            {
                // Snapshot Running state and failure count BEFORE cancelling startup/tick token,
                // and require stream.LastStopWasClean so Failure transitions (including races during
                // failure notification) or timed-out faulted stops can never claim a clean handoff.
                var wasRunning = stream.State == Base.Engine.StreamStateValue.Running;
                var failuresBeforeHandoff = Volatile.Read(ref _failureCount);
                _tickCancellation?.Cancel();
                var handoff = stream.StopAsync();
                // Last resort bound, above the default stop drain timeout.
                Task finished;
                using (var handoffDelayCts = new CancellationTokenSource())
                {
                    finished = await Task.WhenAny(handoff, Task.Delay(TimeSpan.FromSeconds(60), handoffDelayCts.Token));
                    if (finished == handoff)
                    {
                        handoffDelayCts.Cancel();
                    }
                }
                // Take ownership of the stream teardown either way: null it so a following
                // OnDeactivateAsync does not dispose it concurrently with the handoff's own
                // stop, which would race a checkpoint write against the dispose.
                _stream = null;
                await CancelAndWaitTickLoopAsync(TimeSpan.FromSeconds(2), onlyWaitIfTickLoopEntered: true);
                if (wasRunning && finished == handoff && !handoff.IsFaulted &&
                    stream.State == Base.Engine.StreamStateValue.NotStarted &&
                    stream.LastStopWasClean &&
                    Volatile.Read(ref _failureCount) == failuresBeforeHandoff)
                {
                    var disposeTask = stream.DisposeAsync().AsTask();
                    using var disposeDelayCts = new CancellationTokenSource();
                    if (await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromSeconds(5), disposeDelayCts.Token)) == disposeTask)
                    {
                        disposeDelayCts.Cancel();
                        await disposeTask;
                        _handoffCompletedCleanly = true;
                        keepMigrating = true;
                        _logger.LogInformation("Substream {substream} completed its handoff stop and migrates cleanly.", this.GetPrimaryKeyString());
                    }
                    else
                    {
                        _ = ObserveBackgroundDisposeAsync(disposeTask);
                        _logger.LogWarning("Substream {substream} timed out disposing its stream during handoff, migrating through the recovery path instead.", this.GetPrimaryKeyString());
                    }
                }
                else
                {
                    // Stop did not finish cleanly, migrate unplanned; keep _migrating/_migrationInProgress
                    // active across the bounded 5 s disposal wait so reentrant StartStreamAsync/ReceiveReminder
                    // cannot construct a second stream concurrently against the same storage.
                    _logger.LogWarning("Substream {substream} could not complete its handoff stop, migrating through the recovery path instead.", this.GetPrimaryKeyString());
                    if (finished == handoff)
                    {
                        _ = handoff.Exception;
                        var disposeTask = stream.DisposeAsync().AsTask();
                        using var disposeDelayCts = new CancellationTokenSource();
                        if (await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromSeconds(5), disposeDelayCts.Token)) == disposeTask)
                        {
                            disposeDelayCts.Cancel();
                            await disposeTask;
                        }
                        else
                        {
                            _ = ObserveBackgroundDisposeAsync(disposeTask);
                        }
                    }
                    else
                    {
                        _ = DisposeAfterHandoff(handoff, stream);
                    }
                }
            }
            catch (Exception e)
            {
                _handoffCompletedCleanly = false;
                keepMigrating = false;
                _logger.LogWarning(e, "Substream {substream} handoff stop failed, migrating through the recovery path instead.", this.GetPrimaryKeyString());
            }
            finally
            {
                _migrationInProgress = false;
                if (!keepMigrating)
                {
                    _migrating = false;
                }
            }
        }

        private async Task ObserveBackgroundDisposeAsync(Task disposeTask)
        {
            var substreamKey = this.GetPrimaryKeyString();
            try
            {
                await disposeTask.ConfigureAwait(false);
            }
            catch (Exception e)
            {
                _logger.LogWarning(e, "Substream {substream} failed to dispose its stream after the handoff dispose bound elapsed.", substreamKey);
            }
        }

        // Disposes a handed-off stream once its (possibly still running) handoff has settled,
        // so the stop and the dispose never run against the stream at the same time. Only used
        // when the outer bound elapsed and the stream was detached from the grain.
        private async Task DisposeAfterHandoff(Task handoff, Base.Engine.DataflowStream stream)
        {
            try
            {
                await handoff;
            }
            catch (Exception e)
            {
                _logger.LogWarning(e, "Substream {substream} handoff drain faulted after the migration proceeded.", this.GetPrimaryKeyString());
            }
            try
            {
                await stream.DisposeAsync();
            }
            catch (Exception e)
            {
                _logger.LogWarning(e, "Substream {substream} failed to dispose a handed-off stream.", this.GetPrimaryKeyString());
            }
        }

        void IGrainMigrationParticipant.OnDehydrate(IDehydrationContext dehydrationContext)
        {
            // The peers' fetch epochs must survive: nothing rolls back, so they keep fetching
            // with the announced epochs and an activation without the table would refuse them.
            dehydrationContext.TryAddValue("flowtide.peerFetchEpochs", _peerFetchEpochs);
            dehydrationContext.TryAddValue("flowtide.cleanHandoff", _handoffCompletedCleanly);
        }

        void IGrainMigrationParticipant.OnRehydrate(IRehydrationContext rehydrationContext)
        {
            if (rehydrationContext.TryGetValue<Dictionary<string, long>>("flowtide.peerFetchEpochs", out var epochs) && epochs != null)
            {
                foreach (var kvp in epochs)
                {
                    _peerFetchEpochs[kvp.Key] = kvp.Value;
                }
            }
            if (rehydrationContext.TryGetValue<bool>("flowtide.cleanHandoff", out var cleanHandoff))
            {
                _handoffCompletedCleanly = cleanHandoff;
            }
        }

        public async Task<InitSubstreamResponse> InitializeSubstreamRequest(InitSubstreamRequest request)
        {
            // Older epoch, stale or clock behind, answer with the record.
            if (_peerFetchEpochs.TryGetValue(request.Requestor, out var recordedEpoch) &&
                request.FetchEpoch < recordedEpoch)
            {
                _logger.LogWarning(
                    "Refusing stale initialize handshake from {requestor} with fetch epoch {requestEpoch}, a newer epoch {recordedEpoch} is already announced to this activation.",
                    request.Requestor, request.FetchEpoch, recordedEpoch);
                return new InitSubstreamResponse(false, true, request.RestorePoint, recordedFetchEpoch: recordedEpoch);
            }

            // Only fetches from the announced epoch are served, recorded even when the
            // stream has not started so the epoch is known as soon as it does.
            _peerFetchEpochs[request.Requestor] = request.FetchEpoch;
            if (_orleansCommunicationFactory == null ||
                !_orleansCommunicationFactory.handlers.TryGetValue(request.Requestor, out var handler))
            {
                return new InitSubstreamResponse(true, false, request.RestorePoint, recordedFetchEpoch: request.FetchEpoch);
            }
            var response = await handler.TargetInitializeRequest(request.RestorePoint, request.CheckpointEpoch, request.CleanHandoff, new RecoveryWave(request.WaveCounter, request.WaveId));
            // NotStarted must survive the wire: it signals a transient state where the
            // requestor retries with backoff; a plain failure would make it fail and recover
            // instead, needlessly rolling back both substreams on a clean handoff reconnect.
            return new InitSubstreamResponse(response.NotStarted, response.Success, response.RestoreVersion, response.CheckpointEpoch, recordedFetchEpoch: request.FetchEpoch, recordedCheckpointEpoch: response.RecordedCheckpointEpoch, cleanReconnect: response.CleanReconnect, peerDraining: response.PeerDraining, waveCounter: response.Wave.Counter, waveId: response.Wave.Id, peerInInit: response.PeerInInit);
        }

        /// <summary>
        /// Installs the communication factory without starting a stream, so a test can drive
        /// the handshake mapping through a wired handler.
        /// </summary>
        internal void SetCommunicationFactoryForTests(OrleansCommunicationFactory factory)
        {
            _orleansCommunicationFactory = factory;
        }

        public override async Task OnActivateAsync(CancellationToken cancellationToken)
        {
            // Format parsing alone misclassifies old keys whose stream name is a small
            // integer, when state exists the key must match the persisted names exactly.
            var key = this.GetPrimaryKeyString();
            bool legacyKey = !SubStreamGrainKey.TryParse(key, out _, out _);
            if (!legacyKey && _state.RecordExists &&
                _state.State.StreamName != null && _state.State.SubstreamName != null)
            {
                legacyKey = !SubStreamGrainKey.MatchesState(key, _state.State.StreamName, _state.State.SubstreamName);
            }
            if (legacyKey)
            {
                // The activation was reached through a key in the old format, typically by a
                // reminder persisted before the key format changed. It must not run a
                // stream, stop and delete route through the new key and could never reach
                // it. The reminder and grain state are removed so the identity dies out, the
                // streams own state storage is untouched and a start under the new key
                // resumes from it.
                _logger.LogWarning(
                    "Substream grain key '{key}' uses an old format, cleaning up its reminder and state. Start the stream again to run it under the current key format.",
                    this.GetPrimaryKeyString());
                var reminder = await this.GetReminder(KeepAliveReminderName);
                if (reminder != null)
                {
                    await this.UnregisterReminder(reminder);
                }
                await _state.ClearStateAsync();
                DeactivateOnIdle();
                await base.OnActivateAsync(cancellationToken);
                return;
            }
            StartStream();
            await base.OnActivateAsync(cancellationToken);
        }

        public async Task StartStreamAsync(StartStreamMessage startStreamMessage)
        {
            if (_teardownTask is { IsCompleted: false } || _pendingTeardownCount > 0)
            {
                // The grain is reentrant, a start interleaving a running stop or delete at
                // their await points would re-persist state and re-register the reminder
                // the teardown is removing, resurrecting the stream it tears down.
                throw new InvalidOperationException(
                    $"Substream '{this.GetPrimaryKeyString()}' is stopping or being deleted, start it again when the teardown has completed.");
            }
            if (_state.RecordExists)
            {
                // The stream grain already rejects a changed plan, but a direct start with a
                // different plan must not be silently ignored either.
                if (!string.Equals(_state.State.PlanJson, startStreamMessage.PlanJson, StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        $"Substream '{this.GetPrimaryKeyString()}' is already started with a different plan. Stop the stream before starting it with a new plan.");
                }
                // Same plan, make sure the stream is running
                StartStream();
                return;
            }

            _pendingDeleteIdentity = null;
            _state.State.PlanJson = startStreamMessage.PlanJson;
            _state.State.StreamName = startStreamMessage.StreamName;
            _state.State.SubstreamName = startStreamMessage.SubstreamName;
            await _state.WriteStateAsync();

            // One minute is the smallest period Orleans reminders allow
            await this.RegisterOrUpdateReminder(KeepAliveReminderName, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));

            StartStream();
        }

        private Base.Engine.DataflowStream? BuildStream(bool allowPendingDeleteIdentity = false)
        {
            var streamName = _state.State.StreamName ?? (allowPendingDeleteIdentity ? _pendingDeleteIdentity?.StreamName : null);
            var planJson = _state.State.PlanJson ?? (allowPendingDeleteIdentity ? _pendingDeleteIdentity?.PlanJson : null);
            var substreamName = _state.State.SubstreamName ?? (allowPendingDeleteIdentity ? _pendingDeleteIdentity?.SubstreamName : null);
            if (_stream != null || _teardownTask != null || _migrating || _migrationInProgress ||
                streamName == null || planJson == null || substreamName == null)
            {
                return null;
            }
            // One-shot: the clean handoff only describes the state the previous activation
            // left behind, the next start after this one is an ordinary restart again.
            var announceCleanHandoff = _handoffCompletedCleanly;
            _handoffCompletedCleanly = false;
            ServiceCollection serviceCollection = new ServiceCollection();
            serviceCollection.AddKeyedSingleton(streamName, new FileCacheOptions()
            {
                // Unique path per activation, after a silo failure a new activation can start
                // while the old activations files are not released yet.
                DirectoryPath = $"./temp/{this.GetPrimaryKeyString()}/{Guid.NewGuid():N}"
            });
            var storageBuild = new FlowtideStorageBuilder(streamName, serviceCollection);
            _storageBuilder(streamName, substreamName, storageBuild);

            var stateManagerOptions = storageBuild.Build(serviceCollection.BuildServiceProvider());

            // The plan was prepared centrally by the stream grain, every substream grain runs
            // the exact same plan. Each build deserializes its own fresh instance: building a
            // stream mutates the plan in place, so an instance must never be shared between
            // substreams or reused across builds.
            var connectorManager = _connectorManagerFactory.Create(streamName);
            var plan = new SubstraitDeserializer().Deserialize(planJson);

            FlowtideBuilder flowtideBuilder = new FlowtideBuilder(this.GetPrimaryKeyString());
            flowtideBuilder.AddPlan(plan, false);
            flowtideBuilder.AddConnectorManager(connectorManager);
            flowtideBuilder.WithStateOptions(stateManagerOptions);

            _orleansCommunicationFactory = new OrleansCommunicationFactory(streamName, _grainFactory);
            // Grain timers cannot be used, the stream re-registers triggers during failure
            // recovery outside any grain turn which fails with an activation access
            // violation. The default scheduler is ticked by a loop below instead.
            var scheduler = new Base.Engine.DefaultStreamScheduler();
            flowtideBuilder.WithScheduler(scheduler);
            flowtideBuilder.WithLoggerFactory(_loggerFactory);
            // Failures are retried in the background and never propagate to a grain call, the
            // listener captures them so GetStatusAsync can report why a stream is unhealthy.
            flowtideBuilder.WithFailureListener(e =>
            {
                Interlocked.Increment(ref _failureCount);
                // Record a null-exception coordinated rollback only when it is the sole
                // failure, it must not overwrite the informative cause it is recovering from.
                if (e != null || _lastFailure == null)
                {
                    _lastFailure = e?.ToString() ?? "The stream was rolled back by a coordinated recovery.";
                }
            });
            flowtideBuilder.SetDistributedOptions(new DistributedOptions(
                substreamName,
                new PullExchangeReadFactory(streamName, _grainFactory),
                _orleansCommunicationFactory)
            {
                AnnounceCleanHandoff = announceCleanHandoff
            });
            // Applied last so user configuration can override the defaults set above.
            _options.ConfigureBuilder?.Invoke(streamName, substreamName, flowtideBuilder);

            _stream = flowtideBuilder.Build();
            _agreementWaitTicks = 0;
            return _stream;
        }

        private void StartStream()
        {
            var stream = BuildStream();
            if (stream == null)
            {
                return;
            }
            // Read the final scheduler off the built stream in case ConfigureBuilder replaced it.
            var activeScheduler = stream.Scheduler as Base.Engine.DefaultStreamScheduler;
            CancelTickLoop();
            var cts = new CancellationTokenSource();
            var runState = new BackgroundRunState();
            _tickCancellation = cts;
            _backgroundRunState = runState;
            var tickToken = cts.Token;
            // Task.Run so the stream runs on the thread pool, Task.Factory.StartNew from a
            // grain turn would capture the activation scheduler and a single synchronous
            // wait in the stream would then block the whole activation.
            _lastFailure = null;
            _tickLoopTask = Task.Run(async () =>
            {
                if (tickToken.IsCancellationRequested)
                {
                    return;
                }
                try
                {
                    await stream.StartAsync().ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    if (tickToken.IsCancellationRequested)
                    {
                        return;
                    }
                    // The task is fire and forget, without logging here the exception is
                    // never observed. The failure is also kept so GetStatusAsync can report
                    // why the stream did not start.
                    _lastFailure = e.ToString();
                    _logger.LogError(e, "Starting the stream for substream {substream} failed.", this.GetPrimaryKeyString());
                    return;
                }
                if (tickToken.IsCancellationRequested)
                {
                    // Stop or delete raced StartAsync; ensure an active non-disposed stream cannot stay running.
                    if (stream.State != Base.Engine.StreamStateValue.NotStarted &&
                        stream.State != Base.Engine.StreamStateValue.Deleted)
                    {
                        try
                        {
                            await stream.StopAsync().ConfigureAwait(false);
                        }
                        catch
                        {
                        }
                    }
                    return;
                }
                if (activeScheduler == null)
                {
                    return;
                }
                runState.TickLoopEntered = true;
                // Drive the scheduler's trigger dispatch on an event-driven loop; StartAsync does
                // not tick it and no recurring trigger would ever fire without the loop.
                await activeScheduler.RunTickLoopAsync(tickToken, _logger, swallowTickExceptions: true).ConfigureAwait(false);
            });
        }
    }
}
