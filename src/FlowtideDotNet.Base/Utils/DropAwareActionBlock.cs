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

using DataflowStream.dataflow.Internal;
using DataflowStream.dataflow.Internal.Extensions;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Utils
{
    /// <summary>
    /// Async action block backed by internal <see cref="TargetCore{TInput}"/> that invokes a drop
    /// callback for accepted queued messages discarded on fault or cancellation.
    /// </summary>
    internal sealed class DropAwareActionBlock<TInput> : ITargetBlock<TInput>, IDebuggerDisplay
    {
        private readonly TargetCore<TInput> _target;
        private readonly Func<TInput, Task> _action;

        public DropAwareActionBlock(
            Func<TInput, Task> action,
            ExecutionDataflowBlockOptions dataflowBlockOptions,
            Action<TInput>? onMessageDropped = null)
        {
            ArgumentNullException.ThrowIfNull(action);
            ArgumentNullException.ThrowIfNull(dataflowBlockOptions);

            _action = action;
            var options = dataflowBlockOptions.DefaultOrClone();
            _target = new TargetCore<TInput>(
                this,
                ProcessMessageWithTask,
                reorderingBuffer: null,
                options,
                TargetCoreOptions.UsesAsyncCompletion | TargetCoreOptions.RepresentsBlockCompletion,
                onMessageDropped);

            Common.WireCancellationToComplete(
                options.CancellationToken,
                _target.Completion,
                static state => ((TargetCore<TInput>)state!).Complete(null, dropPendingMessages: true),
                _target);
        }

        public int InputCount => _target.InputCount;

        public Task Completion => _target.Completion;

        public bool Post(TInput item) =>
            _target.OfferMessage(Common.SingleMessageHeader, item, source: null, consumeToAccept: false) == DataflowMessageStatus.Accepted;

        public void Complete() => _target.Complete(null, dropPendingMessages: false);

        public void Fault(Exception exception)
        {
            ArgumentNullException.ThrowIfNull(exception);
            _target.Complete(exception, dropPendingMessages: true);
        }

        DataflowMessageStatus ITargetBlock<TInput>.OfferMessage(
            DataflowMessageHeader messageHeader,
            TInput messageValue,
            ISourceBlock<TInput>? source,
            bool consumeToAccept)
        {
            return _target.OfferMessage(messageHeader, messageValue, source, consumeToAccept);
        }

        object IDebuggerDisplay.Content => $"DropAwareActionBlock, InputCount={InputCount}";

        private void ProcessMessageWithTask(KeyValuePair<TInput, long> messageWithId)
        {
            Task? task;
            try
            {
                task = _action(messageWithId.Key);
            }
            catch (Exception exc)
            {
                try
                {
                    if (!Common.IsCooperativeCancellation(exc))
                    {
                        Common.StoreDataflowMessageValueIntoExceptionData(exc, messageWithId.Key);
                        _target.Complete(exc, dropPendingMessages: true, storeExceptionEvenIfAlreadyCompleting: true);
                    }
                }
                finally
                {
                    _target.SignalOneAsyncMessageCompleted(boundingCountChange: -1);
                }
                return;
            }

            if (task == null || task.IsCompletedSuccessfully)
            {
                _target.SignalOneAsyncMessageCompleted(boundingCountChange: -1);
                return;
            }

            if (task.IsCompleted)
            {
                CompleteAsyncOperation(task);
                return;
            }

            task.ContinueWith(
                static (completed, state) => ((DropAwareActionBlock<TInput>)state!).CompleteAsyncOperation(completed),
                this,
                CancellationToken.None,
                Common.GetContinuationOptions(TaskContinuationOptions.ExecuteSynchronously),
                TaskScheduler.Default);
        }

        private void CompleteAsyncOperation(Task completed)
        {
            try
            {
                if (completed.IsFaulted)
                {
                    var exc = completed.Exception!;
                    _target.Complete(exc, dropPendingMessages: true, storeExceptionEvenIfAlreadyCompleting: true, unwrapInnerExceptions: true);
                }
            }
            finally
            {
                _target.SignalOneAsyncMessageCompleted(boundingCountChange: -1);
            }
        }
    }
}
