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
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.StateManager;
using System.Runtime.ExceptionServices;

namespace FlowtideDotNet.Core.Operators
{
    /// <summary>Shared outer-join lifecycle, predecessor cleanup, and idle-trigger helper.</summary>
    internal sealed class OuterOperatorLifecycle
    {
        private readonly StagedTreeCoordinator _coordinator;
        private readonly OuterIdleNotifier _idleNotifier;
        private readonly string _operatorName;
        private readonly List<Task> _pendingPredecessorCleanups = new();
        private bool _generationInitialized;

        internal Action? OnDisposeWaitingPredecessorForTests;
        internal Action? OnDisposeAfterPredecessorJoinForTests;
        internal Func<string, Task>? ForegroundBoundaryHookForTests;

        public OuterOperatorLifecycle(
            StagedTreeCoordinator coordinator,
            string operatorName,
            TimeProvider? timeProvider = null,
            Func<ControlTargetLease, TriggerEvent, CancellationToken, Task<bool>>? idleSendFunc = null)
        {
            _coordinator = coordinator;
            _operatorName = operatorName;
            _idleNotifier = new OuterIdleNotifier(timeProvider, idleSendFunc);
        }

        public OuterIdleNotifier IdleNotifier => _idleNotifier;

        public bool HasPendingIdleWork => _idleNotifier.HasPendingWork;

        public void OnBlockReplacing(ForegroundLifetime previousLifetime)
        {
            if (previousLifetime.IsActorLive)
            {
                if (_generationInitialized)
                {
                    throw new InvalidOperationException($"Cannot replace outer {_operatorName} blocks while the previous foreground actor is still live.");
                }
                // Uninitialized predecessor from a failed sibling CreateBlock will be cancelled by InitializeBlock; join both actor and cleanup before state init
                _pendingPredecessorCleanups.Add(ObserveCanceledActorAsync(previousLifetime.ActorCompletion));
            }
            if (!previousLifetime.CleanupCompletion.IsCompletedSuccessfully)
            {
                _pendingPredecessorCleanups.Add(previousLifetime.CleanupCompletion);
            }
            _generationInitialized = false;
            _idleNotifier.InvalidateSynchronously();
        }

        private static async Task ObserveCanceledActorAsync(Task actorCompletion)
        {
            try
            {
                await actorCompletion.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected when InitializeBlock cancels an uninitialized predecessor generation
            }
        }

        public async Task AwaitPendingPredecessorCleanupsAsync()
        {
            if (_pendingPredecessorCleanups.Count == 0)
            {
                return;
            }
            var snapshot = _pendingPredecessorCleanups.ToArray();
            try
            {
                await Task.WhenAll(snapshot).ConfigureAwait(false);
            }
            finally
            {
                for (int i = _pendingPredecessorCleanups.Count - 1; i >= 0; i--)
                {
                    if (_pendingPredecessorCleanups[i].IsCompleted)
                    {
                        _pendingPredecessorCleanups.RemoveAt(i);
                    }
                }
            }
        }

        public async Task InitializeOrRestoreAsync(
            IStateManagerClient stateManagerClient,
            Func<IStateManagerClient, Task> baseInitializeAsync,
            Func<Exception?, ValueTask> quiesceCurrentForegroundAsync,
            Func<ValueTask> disposePartialStateAsync,
            Func<ControlTargetLease?> getControlTargetLease)
        {
            await _idleNotifier.StopAndJoinAllAsync().ConfigureAwait(false);
            try
            {
                await AwaitPendingPredecessorCleanupsAsync().ConfigureAwait(false);
                _generationInitialized = true;
                await baseInitializeAsync(stateManagerClient).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _generationInitialized = false;
                await _idleNotifier.StopAndJoinAllAsync().ConfigureAwait(false);
                await quiesceCurrentForegroundAsync(ex).ConfigureAwait(false);
                try
                {
                    await disposePartialStateAsync().ConfigureAwait(false);
                }
                catch
                {
                    // Preserve original initialization failure
                }
                throw;
            }
            _idleNotifier.Activate(getControlTargetLease());
            RearmIdleNotifier();
        }

        public async ValueTask DisposeAsync(
            Func<ValueTask> quiesceCurrentForegroundAsync,
            Func<ValueTask> baseDisposeAsync)
        {
            _generationInitialized = false;
            Exception? firstError = null;
            try
            {
                await _idleNotifier.StopAndJoinAllAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                firstError ??= ex;
            }
            try
            {
                if (_pendingPredecessorCleanups.Count > 0)
                {
                    OnDisposeWaitingPredecessorForTests?.Invoke();
                }
                await AwaitPendingPredecessorCleanupsAsync().ConfigureAwait(false);
                OnDisposeAfterPredecessorJoinForTests?.Invoke();
            }
            catch (Exception ex)
            {
                firstError ??= ex;
            }
            try
            {
                await quiesceCurrentForegroundAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                firstError ??= ex;
            }
            try
            {
                await baseDisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                firstError ??= ex;
            }
            if (firstError != null)
            {
                ExceptionDispatchInfo.Capture(firstError).Throw();
            }
        }

        public IAsyncEnumerable<StreamEventBatch> DrainAndRearm(IAsyncEnumerable<StreamEventBatch> source, string boundaryKind = "drain")
        {
            var hook = ForegroundBoundaryHookForTests;
            if (hook != null)
            {
                return DrainAndRearmHookedAsync(source, boundaryKind, hook);
            }
            if (ReferenceEquals(source, EmptyAsyncEnumerable<StreamEventBatch>.Instance))
            {
                RearmIdleNotifier();
                return EmptyAsyncEnumerable<StreamEventBatch>.Instance;
            }
            return DrainAndRearmSlowAsync(source);
        }

        private async IAsyncEnumerable<StreamEventBatch> DrainAndRearmHookedAsync(IAsyncEnumerable<StreamEventBatch> source, string boundaryKind, Func<string, Task> hook)
        {
            bool completed = false;
            bool yieldedFirst = false;
            try
            {
                await hook($"{boundaryKind}:enter").ConfigureAwait(false);
                await foreach (var part in source)
                {
                    yield return part;
                    if (!yieldedFirst)
                    {
                        yieldedFirst = true;
                        await hook($"{boundaryKind}:yield").ConfigureAwait(false);
                    }
                }
                completed = true;
            }
            finally
            {
                try
                {
                    await hook($"{boundaryKind}:dispose").ConfigureAwait(false);
                }
                finally
                {
                    if (completed)
                    {
                        RearmIdleNotifier();
                    }
                    else
                    {
                        _idleNotifier.InvalidateSynchronously();
                    }
                }
            }
        }

        private async IAsyncEnumerable<StreamEventBatch> DrainAndRearmSlowAsync(IAsyncEnumerable<StreamEventBatch> source)
        {
            bool completed = false;
            try
            {
                await foreach (var part in source)
                {
                    yield return part;
                }
                completed = true;
            }
            finally
            {
                if (completed)
                {
                    RearmIdleNotifier();
                }
                else
                {
                    _idleNotifier.InvalidateSynchronously();
                }
            }
        }

        public async IAsyncEnumerable<StreamEventBatch> HandleOuterIdleTriggerAsync(object? state)
        {
            var hook = ForegroundBoundaryHookForTests;
            if (hook != null)
            {
                await hook("trigger:enter").ConfigureAwait(false);
            }
            if (!_idleNotifier.TryBeginHandleTrigger(state, out var notif) || notif == null)
            {
                if (hook != null)
                {
                    await hook("trigger:dispose").ConfigureAwait(false);
                }
                yield break;
            }
            bool completed = false;
            try
            {
                long now = _coordinator.GetOuterTimestamp();
                await foreach (var part in _coordinator.DrainExpiredOuterInputsAsync(now))
                {
                    yield return part;
                }
                completed = true;
            }
            finally
            {
                try
                {
                    if (hook != null)
                    {
                        await hook("trigger:dispose").ConfigureAwait(false);
                    }
                }
                finally
                {
                    if (completed)
                    {
                        _idleNotifier.AcknowledgeTrigger(notif, _coordinator.GetEarliestOuterIdleDeadlineTimestamp());
                    }
                    else
                    {
                        _idleNotifier.FailTrigger(notif);
                    }
                }
            }
        }

        public void RearmIdleNotifier()
        {
            _idleNotifier.RequestArm(_coordinator.GetEarliestOuterIdleDeadlineTimestamp());
        }

        public void InvalidateIdleNotifierSynchronously()
        {
            _idleNotifier.InvalidateSynchronously();
        }
    }
}
