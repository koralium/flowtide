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

using System.Diagnostics;

namespace FlowtideDotNet.Base.Engine.Internal.StateMachine
{
    internal class NotStartedStreamState : StreamStateMachineState
    {
        public override Task AddTrigger(string operatorName, string triggerName, TimeSpan? schedule = null)
        {
            throw new NotSupportedException("Stream not started");
        }

        public override Task CallTrigger(string operatorName, string triggerName, object? state)
        {
            throw new NotSupportedException("Stream not started");
        }

        public override Task CallTrigger(string triggerName, object? state)
        {
            throw new NotSupportedException("Stream not started");
        }

        public override Task DeleteAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            if (!_context.IsCurrentStateInstance(this))
            {
                return Task.CompletedTask;
            }

            // Blocks must be created before delete can be called
            _context.ForEachBlock((key, block) =>
            {
                block.Setup(_context.streamName, key);
                block.CreateBlock();
            });
            lock (_context._blockClaimLock)
            {
                _context._blockGeneration++;
                _context._blocksCreated = 1;
            }
            return TransitionTo(StreamStateValue.Deleting);
        }

        public override void EgressCheckpointDone(string name, ILockingEvent? lockingEvent)
        {

        }

        public override void EgressDependenciesDone(string name, ILockingEvent? lockingEvent)
        {
        }

        public override Task Initialize(StreamStateValue previousState)
        {
            Debug.Assert(_context != null, nameof(_context));
            if (!_context.IsCurrentStateInstance(this))
            {
                return Task.CompletedTask;
            }
            _context.SetStatus(StreamStatus.Stopped);

            // A delete requested while the stream was stopping is honored now that the stop
            // has finished, the delete task the caller awaits would otherwise never complete.
            bool deletePending;
            lock (_context._checkpointLock)
            {
                deletePending = _context._deleteTask != null;
            }
            if (deletePending)
            {
                return DeleteAsync();
            }
            return Task.CompletedTask;
        }

        public override Task OnFailure()
        {
            return Task.CompletedTask;
        }

        public override Task StartAsync()
        {
            Debug.Assert(_context != null);
            _context._wantedState = StreamStateValue.Running;
            // A new start gets a fresh restart budget
            System.Threading.Volatile.Write(ref _context._consecutiveFailures, 0);
            System.Threading.Volatile.Write(ref _context._checkpointVersionAtLastFailure, -1);
            return TransitionTo(StreamStateValue.Starting);
        }

        public override Task StopAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            // The stream is already stopped, but the stop task the caller awaits was created
            // before this state was consulted and must still be completed, the caller would
            // otherwise wait forever for a stop that has nothing to do.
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
    }
}
