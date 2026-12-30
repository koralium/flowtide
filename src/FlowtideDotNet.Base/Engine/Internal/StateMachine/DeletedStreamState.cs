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
    internal class DeletedStreamState : StreamStateMachineState
    {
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

        public override Task DeleteAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            // The stream is already deleted, but the delete task the caller awaits was
            // created before this state was consulted and must still be completed.
            lock (_context._checkpointLock)
            {
                if (_context._deleteTask != null)
                {
                    _context._deleteTask.SetResult();
                    _context._deleteTask = null;
                }
            }
            return Task.CompletedTask;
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
            _context.SetStatus(StreamStatus.Deleted);
            lock (_context._checkpointLock)
            {
                // The caller of DeleteAsync awaits this, the delete has fully finished.
                if (_context._deleteTask != null)
                {
                    _context._deleteTask.SetResult();
                    _context._deleteTask = null;
                }
                // A delete implies the stop, a stop that raced the delete must also
                // complete or its caller waits forever.
                if (_context._stopTask != null)
                {
                    _context._stopTask.SetResult();
                    _context._stopTask = null;
                }
            }
            return Task.CompletedTask;
        }

        public override Task OnFailure()
        {
            return Task.CompletedTask;
        }

        public override Task StartAsync()
        {
            return Task.CompletedTask;
        }

        public override Task StopAsync()
        {
            Debug.Assert(_context != null, nameof(_context));
            // A deleted stream is stopped. The stop task the caller awaits was created
            // before this state was consulted and must be completed, throwing here would
            // orphan it and every later stop call would await it forever.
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
