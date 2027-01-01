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

using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Vertices
{
    /// <summary>Captures one block generation's concrete control endpoints and fault lifetime.</summary>
    internal sealed class ControlTargetLease
    {
        private readonly ITargetBlock<IStreamEvent>[] _targets;
        private readonly Task _actorCompletion;
        private readonly Action<Exception> _faultEndpoint;

        internal ControlTargetLease(
            ITargetBlock<IStreamEvent>[] targets,
            CancellationToken blockLifetimeToken,
            Task actorCompletion,
            Action<Exception> faultEndpoint)
        {
            _targets = targets;
            BlockLifetimeToken = blockLifetimeToken;
            _actorCompletion = actorCompletion;
            _faultEndpoint = faultEndpoint;
        }

        internal ControlTargetLease(
            ITargetBlock<IStreamEvent> target,
            CancellationToken blockLifetimeToken,
            Task actorCompletion,
            Action<Exception> faultEndpoint)
            : this(new[] { target }, blockLifetimeToken, actorCompletion, faultEndpoint)
        {
        }

        public CancellationToken BlockLifetimeToken { get; }

        public bool IsStoppingOrTerminal =>
            BlockLifetimeToken.IsCancellationRequested ||
            _actorCompletion.IsCompleted;

        public async Task<bool> SendAsync(IStreamEvent streamEvent, CancellationToken cancellationToken)
        {
            for (int i = 0; i < _targets.Length; i++)
            {
                var target = _targets[i];
                if (target.Completion.IsCompleted)
                {
                    continue;
                }
                if (await target.SendAsync(streamEvent, cancellationToken).ConfigureAwait(false))
                {
                    return true;
                }
            }
            return false;
        }

        public void FaultCapturedLifetime(Exception exception)
        {
            _faultEndpoint(exception);
        }
    }

    /// <summary>Separates a block generation's actor termination from asynchronous cleanup completion.</summary>
    internal readonly struct ForegroundLifetime
    {
        public static ForegroundLifetime Completed => new(Task.CompletedTask, Task.CompletedTask);

        public ForegroundLifetime(Task actorCompletion, Task cleanupCompletion)
        {
            ActorCompletion = actorCompletion;
            CleanupCompletion = cleanupCompletion;
        }

        public Task ActorCompletion { get; }

        public Task CleanupCompletion { get; }

        public bool IsActorLive => ActorCompletion != null && !ActorCompletion.IsCompleted;
    }

    /// <summary>Copies Dataflow options for serial outer execution without mutating caller options.</summary>
    internal static class MultipleInputBlockOptionsHelper
    {
        public static ExecutionDataflowBlockOptions CloneForSerialOuter(ExecutionDataflowBlockOptions options)
        {
            return new ExecutionDataflowBlockOptions()
            {
                TaskScheduler = options.TaskScheduler,
                CancellationToken = options.CancellationToken,
                BoundedCapacity = options.BoundedCapacity,
                NameFormat = options.NameFormat,
                EnsureOrdered = options.EnsureOrdered,
                MaxMessagesPerTask = options.MaxMessagesPerTask,
                SingleProducerConstrained = options.SingleProducerConstrained,
                MaxDegreeOfParallelism = 1
            };
        }
    }
}
