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
using Microsoft.Extensions.Logging;
using System.Diagnostics;

namespace FlowtideDotNet.Base.Engine.Internal.StateMachine
{
    internal class DeletingStreamState : StreamStateMachineState
    {
        // Bounds the retries so a delete that keeps failing surfaces the failure to the
        // callers instead of retrying forever, 20 attempts with the 500ms delay gives
        // transient storage faults ten seconds to clear. Internal so tests can shorten them.
        internal static int MaxDeleteAttempts = 20;
        internal static TimeSpan DeleteRetryDelay = TimeSpan.FromMilliseconds(500);

        private readonly object _lock = new object();
        private Task? _deleteTask;
        private bool _completed;

        public override Task AddTrigger(string operatorName, string triggerName, TimeSpan? schedule = null)
        {
            return Task.CompletedTask;
        }

        public override Task CallTrigger(string operatorName, string triggerName, object? state)
        {
            return Task.CompletedTask;
        }

        public override Task CallTrigger(string triggerName, object? state)
        {
            return Task.CompletedTask;
        }

        public override void EgressCheckpointDone(string name, ILockingEvent? lockingEvent)
        {
            // Ignore
        }

        public override void EgressDependenciesDone(string name, ILockingEvent? lockingEvent)
        {
            // Ignore
        }

        public override Task Initialize(StreamStateValue previousState)
        {
            Debug.Assert(_context != null, nameof(_context));
            // Check current state instance before taking locks to preserve _contextLock -> _checkpointLock/_lock ordering.
            if (!_context.IsCurrentStateInstance(this))
            {
                return Task.CompletedTask;
            }
            lock (_context._checkpointLock)
            {
                _context.ClearSchedulingState_NoLock();
            }
            // The delete supersedes a pause, the teardown must never park on the pause marker.
            lock (_lock)
            {
                // Re-check under _lock so a Deleting listener or concurrent DeleteAsync that already
                // finished deletion cannot have StreamStatus.Deleted clobbered or start a second delete.
                if (_completed || !_context.IsCurrentStateInstanceVolatile(this))
                {
                    return Task.CompletedTask;
                }
                // A single task owns every attempt. It is only replaced once it has
                // completed, so a concurrent delete or a retry can never start a second
                // teardown running against the same blocks and state manager.
                if (_deleteTask != null && !_deleteTask.IsCompleted)
                {
                    return Task.CompletedTask;
                }
                _context.CancelTriggerRegistration();
                if (_context.Status != StreamStatus.Deleting)
                {
                    _context.SetStatus(StreamStatus.Deleting);
                }
                _deleteTask = Task.Run(RunDeleteWithRetries);
            }
            return Task.CompletedTask;
        }

        private async Task RunDeleteWithRetries()
        {
            Debug.Assert(_context != null, nameof(_context));
            Exception? lastError = null;
            for (int attempt = 1; attempt <= MaxDeleteAttempts; attempt++)
            {
                if (_context.IsDisposed || !_context.IsCurrentStateInstance(this))
                {
                    return;
                }
                try
                {
                    if (attempt > 1)
                    {
                        // Wait before recreating blocks inside DeleteEntireStream under _blockTeardownGate.
                        await Task.Delay(DeleteRetryDelay);
                        if (_context.IsDisposed || !_context.IsCurrentStateInstance(this))
                        {
                            return;
                        }
                    }
                    await DeleteEntireStream();
                    return;
                }
                catch (Exception e)
                {
                    if (_context.IsDisposed || !_context.IsCurrentStateInstance(this))
                    {
                        return;
                    }
                    lastError = e;
                    // A silently retried delete looks like a hung delete from the outside,
                    // every failed attempt is logged.
                    _context._logger.LogWarning(e, "Delete attempt {attempt} failed on stream {stream}.", attempt, _context.streamName);
                }
            }
            // Every attempt failed, surface it to the callers instead of retrying forever.
            // The stream stays in the deleting state, a new delete call restarts the
            // attempts and a stop is honored by StopAsync since the blocks are torn down.
            _context._logger.LogError(lastError, "Deleting the stream {stream} failed after {attempts} attempts, giving up. A new delete call starts fresh attempts.", _context.streamName, MaxDeleteAttempts);
            lock (_lock)
            {
                // Cleared before the waiters wake, IsCompleted lies until this returns.
                _deleteTask = null;
            }
            _context.FailTeardownWaiters(lastError!);

            // Test hook: park after the give-up.
            var gaveUpHook = StreamContext.DeleteGaveUpHookForTests;
            if (gaveUpHook != null)
            {
                await gaveUpHook(_context.streamName);
            }
        }

        private async Task DeleteEntireStream()
        {
            Debug.Assert(_context != null, nameof(_context));

            _context.CancelTriggerRegistration();
            await _context.ClearTriggers();

            bool completedDelete = false;
            await _context._blockTeardownGate.WaitAsync();
            try
            {
                if (_context.IsDisposed || !_context.IsCurrentStateInstance(this))
                {
                    return;
                }

                bool needsCreate;
                lock (_context._blockClaimLock)
                {
                    needsCreate = _context._blocksCreated == 0;
                }
                if (needsCreate)
                {
                    var created = new List<Vertices.IStreamVertex>();
                    try
                    {
                        _context.ForEachBlock((key, block) =>
                        {
                            block.Setup(_context.streamName, key);
                            block.CreateBlock();
                            created.Add(block);
                        });
                        lock (_context._blockClaimLock)
                        {
                            _context._blockGeneration++;
                            _context._blocksCreated = 1;
                        }
                    }
                    catch
                    {
                        await _context.CleanupPartiallyCreatedBlocksCoreAsync(created);
                        throw;
                    }
                }

                bool blocksClaimed;
                lock (_context._blockClaimLock)
                {
                    blocksClaimed = _context._blocksCreated == 1;
                    _context._blocksCreated = 0;
                }

                if (blocksClaimed)
                {
                    // The blocks are faulted, not completed: a delete can land on a pipeline with
                    // in flight data that has nowhere to go, and graceful completion then waits
                    // forever for a drain that cannot happen. Discarding is always correct here,
                    // the delete destroys all state anyway.
                    _context.ForEachBlock((key, block) =>
                    {
                        block.Fault(new BlockStopException("Faulting block due to stream deletion."));
                    });

                    await _context.WaitForBlocksToComplete("Delete");

                    await _context.ForEachBlockAsync(async (key, block) =>
                    {
                        await block.DisposeAsync();
                    });
                }

                // Call delete on all blocks
                await _context.ForEachBlockAsync(async (key, block) =>
                {
                    await block.DeleteAsync();
                });

                await _context.WaitForStateManagerToSettle("Delete");
                _context._stateManager.Dispose();

                lock (_context._checkpointLock)
                {
                    _context.ClearSchedulingState_NoLock();
                }

                lock (_lock)
                {
                    _completed = true;
                }
                completedDelete = true;
            }
            finally
            {
                _context._blockTeardownGate.Release();
            }

            if (completedDelete)
            {
                await TransitionTo(StreamStateValue.Deleted);
            }
        }

        public override Task OnFailure()
        {
            return Task.CompletedTask;
        }

        public override Task StartAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            // Starting a stream that is being deleted is a caller error, silently reporting
            // success would let a restart loop believe the stream came back while it stays
            // deleted.
            throw new NotSupportedException($"Stream '{_context.streamName}' is being deleted and cannot be started.");
        }

        public override Task TriggerCheckpoint(bool isScheduled = false)
        {
            Debug.Assert(_context != null, nameof(_context));
            if (isScheduled)
            {
                lock (_context._checkpointLock)
                {
                    _context.TryConsumeFiringSchedule(out _);
                }
            }
            return Task.CompletedTask;
        }

        public override Task DeleteAsync()
        {
            // Restarts the attempts when an earlier delete gave up, while a delete runs
            // this is a no-op through the running task guard in Initialize.
            return Initialize(StreamStateValue.Deleting);
        }

        public override Task StopAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            bool canCompleteStop;
            lock (_lock)
            {
                // Complete the stop immediately when no delete task is currently running (either before
                // Initialize starts the first attempt, or after a previous delete explicitly gave up).
                // While a delete task is running (or once deletion completed), DeletedStreamState or
                // FailTeardownWaiters owns completing the stop task.
                canCompleteStop = _deleteTask == null && !_completed;
            }
            if (!canCompleteStop)
            {
                return Task.CompletedTask;
            }
            // No delete task is active (either Initialize has not started it yet or a prior attempt
            // gave up). Complete the stop waiter now so callers (including Deleting listeners) do not
            // wait forever; shares the checkpoint lock with DeletedStreamState so only one completes it.
            lock (_context._checkpointLock)
            {
                if (_context._stopTask != null)
                {
                    _context._stopTask.SetResult();
                    _context._stopTask = null;
                }
            }
            return Task.CompletedTask;
        }
    }
}
