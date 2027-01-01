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
using FlowtideDotNet.Base.Utils;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.dataflow
{
    /// <summary>
    /// An implementation of broadcast block that does not drop messages when under backpressure.
    /// </summary>
    /// <typeparam name="T"></typeparam>
    internal class GuaranteedBroadcastBlock<T> : IPropagatorBlock<T, T>
    {
        private readonly TransformManyBlock<T, KeyValuePair<int, T>> multiplierBlock;
        private readonly ExecutionDataflowBlockOptions executionDataflowBlockOptions;
        private readonly Action<Exception>? _onFault;
        private int _faultReported;
        private readonly List<TransformBlock<KeyValuePair<int, T>, T>> _linkBlocks = new List<TransformBlock<KeyValuePair<int, T>, T>>();
        private readonly HashSet<ITargetBlock<T>> _targets = new HashSet<ITargetBlock<T>>();
        private int _linkCount;
        private Task? _completion;

        public GuaranteedBroadcastBlock(ExecutionDataflowBlockOptions executionDataflowBlockOptions, Action<Exception>? onFault = null)
        {
            this.executionDataflowBlockOptions = executionDataflowBlockOptions.DefaultOrClone();
            _onFault = onFault;
            multiplierBlock = new TransformManyBlock<T, KeyValuePair<int, T>>(MultiplyFunction, this.executionDataflowBlockOptions);
            AttachFaultCallback(multiplierBlock.Completion);
        }

        private void AttachFaultCallback(Task completion)
        {
            completion.ContinueWith(
                static (completed, state) =>
                {
                    var self = (GuaranteedBroadcastBlock<T>)state!;
                    var ex = VertexOutput.UnwrapSingle(completed.Exception!);
                    self.FaultInnerBlocks(ex);
                    if (Interlocked.Exchange(ref self._faultReported, 1) == 0)
                    {
                        self._onFault?.Invoke(ex);
                    }
                },
                this,
                CancellationToken.None,
                Common.GetContinuationOptions() | TaskContinuationOptions.OnlyOnFaulted,
                TaskScheduler.Default);
        }

        private void FaultInnerBlocks(Exception exception)
        {
            (multiplierBlock as IDataflowBlock).Fault(exception);
            TransformBlock<KeyValuePair<int, T>, T>[] links;
            lock (_linkBlocks)
            {
                links = _linkBlocks.ToArray();
            }
            for (int i = 0; i < links.Length; i++)
            {
                (links[i] as IDataflowBlock).Fault(exception);
            }
        }

        private IEnumerable<KeyValuePair<int, T>> MultiplyFunction(T input)
        {
            var count = Volatile.Read(ref _linkCount);
            var arr = new KeyValuePair<int, T>[count];
            for (int i = 0; i < count; i++)
            {
                arr[i] = new KeyValuePair<int, T>(i, input);
            }
            return arr;
        }

        public Task Completion
        {
            get
            {
                var completion = Volatile.Read(ref _completion);
                if (completion != null)
                {
                    return completion;
                }
                lock (_linkBlocks)
                {
                    if (_completion == null)
                    {
                        Task created;
                        if (multiplierBlock.Completion.IsCompleted)
                        {
                            if (_linkBlocks.Count == 0)
                            {
                                created = multiplierBlock.Completion;
                            }
                            else
                            {
                                var tasks = new Task[_linkBlocks.Count + 1];
                                tasks[0] = multiplierBlock.Completion;
                                for (int i = 0; i < _linkBlocks.Count; i++)
                                {
                                    tasks[i + 1] = _linkBlocks[i].Completion;
                                }
                                created = Task.WhenAll(tasks);
                            }
                        }
                        else
                        {
                            created = multiplierBlock.Completion.ContinueWith(
                                static (completed, state) =>
                                {
                                    var self = (GuaranteedBroadcastBlock<T>)state!;
                                    TransformBlock<KeyValuePair<int, T>, T>[] links;
                                    lock (self._linkBlocks)
                                    {
                                        if (self._linkBlocks.Count == 0)
                                        {
                                            return completed;
                                        }
                                        links = self._linkBlocks.ToArray();
                                    }
                                    var tasks = new Task[links.Length + 1];
                                    tasks[0] = completed;
                                    for (int i = 0; i < links.Length; i++)
                                    {
                                        tasks[i + 1] = links[i].Completion;
                                    }
                                    return Task.WhenAll(tasks);
                                },
                                this,
                                CancellationToken.None,
                                Common.GetContinuationOptions(),
                                TaskScheduler.Default).Unwrap();
                        }
                        if (!ReferenceEquals(created, multiplierBlock.Completion))
                        {
                            created.ContinueWith(
                                static completed => _ = completed.Exception,
                                CancellationToken.None,
                                Common.GetContinuationOptions() | TaskContinuationOptions.OnlyOnFaulted,
                                TaskScheduler.Default);
                        }
                        Volatile.Write(ref _completion, created);
                    }
                    return _completion;
                }
            }
        }

        public void Complete()
        {
            multiplierBlock.Complete();
        }

        public T? ConsumeMessage(DataflowMessageHeader messageHeader, ITargetBlock<T> target, out bool messageConsumed)
        {
            throw new NotImplementedException();
        }

        public void Fault(Exception exception)
        {
            FaultInnerBlocks(exception);
        }

        public IDisposable LinkTo(ITargetBlock<T> target, DataflowLinkOptions linkOptions)
        {
            TransformBlock<KeyValuePair<int, T>, T> transformBlock;
            int index;
            lock (_linkBlocks)
            {
                if (_targets.Contains(target))
                {
                    return default!;
                }
                _targets.Add(target);
                index = _linkBlocks.Count;
                transformBlock = new TransformBlock<KeyValuePair<int, T>, T>(kvp => kvp.Value, executionDataflowBlockOptions);
                _linkBlocks.Add(transformBlock);
                Volatile.Write(ref _linkCount, _linkBlocks.Count);
            }
            AttachFaultCallback(transformBlock.Completion);
            transformBlock.LinkTo(target, linkOptions);
            multiplierBlock.LinkTo(transformBlock, new DataflowLinkOptions()
            {
                PropagateCompletion = true
            }, kvp => kvp.Key == index);
            return default!;
        }

        public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, T messageValue, ISourceBlock<T>? source, bool consumeToAccept)
        {
            return (multiplierBlock as ITargetBlock<T>).OfferMessage(messageHeader, messageValue, source, consumeToAccept);
        }

        public void ReleaseReservation(DataflowMessageHeader messageHeader, ITargetBlock<T> target)
        {
            throw new NotImplementedException();
        }

        public bool ReserveMessage(DataflowMessageHeader messageHeader, ITargetBlock<T> target)
        {
            throw new NotImplementedException();
        }
    }
}
