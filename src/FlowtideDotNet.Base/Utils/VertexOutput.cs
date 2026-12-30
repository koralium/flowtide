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
using FlowtideDotNet.Base.Vertices;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;
using System.Threading.Tasks.Sources;

namespace FlowtideDotNet.Base.Utils
{
    /// <summary>Single-producer bounded source block backed by SourceCore with zero-allocation backpressure wakeup.</summary>
    internal sealed class BoundedOutputSource : IReceivableSourceBlock<IStreamEvent>, IValueTaskSource<bool>
    {
        private static readonly Exception s_sourceFaultAbort = new OperationCanceledException("Vertex output faulted.");

        private readonly SourceCore<IStreamEvent> _source;
        private readonly int _boundedCapacity;
        private readonly CancellationTokenSource _outputCancel;
        private readonly CancellationTokenRegistration _producerCancelReg;
        private readonly CancellationTokenRegistration _optionsCancelReg;
        private readonly Action<IList<IStreamEvent>>? _onMessagesDropped;
        private readonly object _waitLock = new object();
        private ManualResetValueTaskSourceCore<bool> _waiter;
        private IDataflowBlock? _inputBlock;
        private Action? _cancelVertex;
        private Exception? _pendingFault;
        private int _count;
        private bool _disposed;
        private bool _inputCompleted;
        private bool _cancelRequested;
        private bool _terminalSignaled;
        private bool _abandoned;
        private volatile bool _waiting;
        private volatile bool _stopped;
        private volatile bool _sourceFaulted;

        public BoundedOutputSource(
            ExecutionDataflowBlockOptions options,
            CancellationToken producerCancel,
            Action<IList<IStreamEvent>>? onMessagesDropped = null)
        {
            _boundedCapacity = options.BoundedCapacity;
            _onMessagesDropped = onMessagesDropped;
            _outputCancel = new CancellationTokenSource();
            _waiter.RunContinuationsAsynchronously = true;

            var sourceOptions = new DataflowBlockOptions
            {
                BoundedCapacity = options.BoundedCapacity,
                TaskScheduler = options.TaskScheduler,
                MaxMessagesPerTask = options.MaxMessagesPerTask,
                CancellationToken = _outputCancel.Token
            };

            Action<ISourceBlock<IStreamEvent>, int>? onItemsRemoved = _boundedCapacity > 0
                ? static (owningSource, removed) => ((BoundedOutputSource)owningSource).OnItemsRemoved(removed)
                : null;

            _source = new SourceCore<IStreamEvent>(
                this,
                sourceOptions,
                static owningSource => ((BoundedOutputSource)owningSource).OnSourceException(),
                onItemsRemoved,
                itemCountingFunc: null,
                static (owningSource, dropped) => ((BoundedOutputSource)owningSource).OnMessagesDropped(dropped));

            if (options.CancellationToken.CanBeCanceled)
            {
                _optionsCancelReg = options.CancellationToken.Register(
                    static state => ((BoundedOutputSource)state!).OnBlockCancelRequested(),
                    this);
            }
            if (producerCancel.CanBeCanceled && producerCancel != options.CancellationToken)
            {
                _producerCancelReg = producerCancel.Register(
                    static state => ((BoundedOutputSource)state!).StopProducer(),
                    this);
            }

            // Dispose CTS/registrations only after SourceCore has finished reading _outputCancel.Token.
            _source.Completion.ContinueWith(
                static (_, state) => ((BoundedOutputSource)state!).DisposeInternal(),
                this,
                CancellationToken.None,
                Common.GetContinuationOptions(),
                TaskScheduler.Default);
        }

        internal bool IsStopped => _stopped;
        internal bool SourceFaulted => _sourceFaulted;
        internal bool IsInputCompleted { get { lock (_waitLock) { return _inputCompleted; } } }

        internal void AttachInput(IDataflowBlock inputBlock, Action? cancelVertex)
        {
            bool alreadyFaulted;
            lock (_waitLock)
            {
                _inputBlock = inputBlock;
                _cancelVertex = cancelVertex;
                alreadyFaulted = _sourceFaulted;
            }
            if (alreadyFaulted)
            {
                try
                {
                    cancelVertex?.Invoke();
                }
                catch (Exception ex)
                {
                    _source.TryAddException(ex);
                }
                inputBlock.Fault(s_sourceFaultAbort);
            }
        }

        public int Count => _source.Completion.IsCompleted
            ? 0
            : (_boundedCapacity > 0 ? Math.Max(0, Volatile.Read(ref _count)) : _source.OutputCount);

        public Task Completion => _source.Completion;

        public bool TryPost(IStreamEvent item)
        {
            if (_stopped)
            {
                return false;
            }
            if (_boundedCapacity > 0)
            {
                int next = Interlocked.Increment(ref _count);
                if (next > _boundedCapacity)
                {
                    Interlocked.Decrement(ref _count);
                    return false;
                }
            }
            if (!_source.TryAddMessage(item))
            {
                if (_boundedCapacity > 0)
                {
                    Interlocked.Decrement(ref _count);
                }
                StopProducer();
                return false;
            }
            return true;
        }

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        public async ValueTask<bool> SendSlowAsync(IStreamEvent item)
        {
            while (true)
            {
                if (TryPost(item))
                {
                    return true;
                }
                if (_stopped)
                {
                    return false;
                }

                short token;
                lock (_waitLock)
                {
                    if (_stopped)
                    {
                        return false;
                    }
                    if (Volatile.Read(ref _count) < _boundedCapacity)
                    {
                        continue;
                    }
                    _waiter.Reset();
                    token = _waiter.Version;
                    _waiting = true;
                }

                Interlocked.MemoryBarrier();
                if (_stopped)
                {
                    SignalWaiter(false);
                }
                else if (Volatile.Read(ref _count) < _boundedCapacity)
                {
                    SignalWaiter(true);
                }

                if (!await new ValueTask<bool>(this, token).ConfigureAwait(false))
                {
                    return false;
                }
            }
        }

        private void OnItemsRemoved(int removed)
        {
            int remaining = Interlocked.Add(ref _count, -removed);
            if (_waiting && remaining < _boundedCapacity)
            {
                SignalWaiter(true);
            }
        }

        internal void StopProducer()
        {
            _stopped = true;
            Interlocked.MemoryBarrier();
            SignalWaiter(false);
        }

        private void OnMessagesDropped(List<IStreamEvent> dropped)
        {
            _onMessagesDropped?.Invoke(dropped);
        }

        private void OnSourceException()
        {
            IDataflowBlock? input;
            Action? cancelVertex;
            bool inputAlreadyDone;
            lock (_waitLock)
            {
                if (_sourceFaulted)
                {
                    return;
                }
                _sourceFaulted = true;
                input = _inputBlock;
                cancelVertex = _cancelVertex;
                inputAlreadyDone = _inputCompleted;
            }
            StopProducer();
            try
            {
                cancelVertex?.Invoke();
            }
            catch (Exception ex)
            {
                // Contain throwing operator cancellation callbacks so input teardown and source completion still run.
                _source.TryAddException(ex);
            }
            if (input != null && !inputAlreadyDone)
            {
                input.Fault(s_sourceFaultAbort);
            }
            else
            {
                _source.Complete();
            }
        }

        private void OnBlockCancelRequested()
        {
            bool runLateCancel = false;
            lock (_waitLock)
            {
                _cancelRequested = true;
                if (_inputCompleted && !_terminalSignaled)
                {
                    _terminalSignaled = true;
                    runLateCancel = true;
                }
            }
            StopProducer();
            if (runLateCancel)
            {
                _source.TryCancel(CancelOutputTokenSafe);
            }
        }

        private void SignalWaiter(bool result)
        {
            lock (_waitLock)
            {
                if (!_waiting)
                {
                    return;
                }
                _waiting = false;
                _waiter.SetResult(result);
            }
        }

        /// <summary>Marks the input as completed and settles how the output ends.</summary>
        /// <returns>True if it ends with the fault, or cancelled when there is no fault.</returns>
        internal bool MarkInputCompleted(Task input, out Exception? fault)
        {
            fault = null;
            lock (_waitLock)
            {
                _inputCompleted = true;
                if (_terminalSignaled || _sourceFaulted)
                {
                    return false;
                }
                bool cancelled = _abandoned || input.IsCanceled;
                if (!cancelled)
                {
                    fault = input.IsFaulted ? VertexOutput.UnwrapSingle(input.Exception!) : _pendingFault;
                    cancelled = fault == null && _cancelRequested;
                }
                // Settled here, a later cancel must not replace a fault.
                _terminalSignaled = cancelled || fault != null;
                return _terminalSignaled;
            }
        }

        /// <summary>Ends the output with the fault, or cancelled without one.</summary>
        internal void EndSource(Exception? fault)
        {
            StopProducer();
            if (fault != null)
            {
                _source.TryFault(fault);
            }
            else
            {
                _source.TryCancel(CancelOutputTokenSafe);
            }
        }

        internal void RecordFault(Exception exception)
        {
            Exception? faultToSignal = null;
            lock (_waitLock)
            {
                _pendingFault ??= exception;
                if (_inputCompleted && !_terminalSignaled)
                {
                    _terminalSignaled = true;
                    faultToSignal = _pendingFault;
                }
            }
            StopProducer();
            if (faultToSignal != null)
            {
                _source.TryFault(faultToSignal);
            }
        }

        internal void CompleteFromInput()
        {
            lock (_waitLock)
            {
                if (_terminalSignaled)
                {
                    return;
                }
            }
            _source.Complete();
        }

        internal void FaultSource(Exception exception)
        {
            lock (_waitLock)
            {
                if (_terminalSignaled)
                {
                    return;
                }
                _terminalSignaled = true;
            }
            EndSource(exception);
        }

        internal void CancelSource()
        {
            lock (_waitLock)
            {
                if (_terminalSignaled)
                {
                    return;
                }
                _terminalSignaled = true;
            }
            EndSource(null);
        }

        internal void Abandon()
        {
            IDataflowBlock? input;
            Action? cancelVertex;
            bool hasActiveInput;
            lock (_waitLock)
            {
                _abandoned = true;
                input = _inputBlock;
                cancelVertex = _cancelVertex;
                hasActiveInput = input != null && !_inputCompleted;
            }
            StopProducer();
            _producerCancelReg.Dispose();
            _optionsCancelReg.Dispose();
            try
            {
                cancelVertex?.Invoke();
            }
            catch
            {
            }
            if (hasActiveInput)
            {
                input!.Fault(s_sourceFaultAbort);
            }
            else if (!_source.Completion.IsCompleted)
            {
                CancelSource();
            }
        }

        private void CancelOutputTokenSafe()
        {
            lock (_waitLock)
            {
                if (!_disposed)
                {
                    _outputCancel.Cancel();
                }
            }
        }

        private void DisposeInternal()
        {
            StopProducer();
            _producerCancelReg.Dispose();
            _optionsCancelReg.Dispose();
            lock (_waitLock)
            {
                _disposed = true;
                _outputCancel.Dispose();
            }
        }

        public void Complete()
        {
            IDataflowBlock? input;
            bool inputDone;
            lock (_waitLock)
            {
                input = _inputBlock;
                inputDone = _inputCompleted;
            }
            if (input != null && !inputDone)
            {
                input.Complete();
                return;
            }
            StopProducer();
            _source.Complete();
        }

        public void Fault(Exception exception)
        {
            IDataflowBlock? input;
            lock (_waitLock)
            {
                input = _inputBlock;
            }
            if (input != null)
            {
                RecordFault(exception);
                input.Fault(exception);
                return;
            }
            FaultSource(exception);
        }

        public IDisposable LinkTo(ITargetBlock<IStreamEvent> target, DataflowLinkOptions linkOptions)
            => _source.LinkTo(target, linkOptions);

        public IStreamEvent? ConsumeMessage(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target, out bool messageConsumed)
            => _source.ConsumeMessage(messageHeader, target, out messageConsumed);

        public bool ReserveMessage(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target)
            => _source.ReserveMessage(messageHeader, target);

        public void ReleaseReservation(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target)
            => _source.ReleaseReservation(messageHeader, target);

        public bool TryReceive(Predicate<IStreamEvent>? filter, [MaybeNullWhen(false)] out IStreamEvent item)
            => _source.TryReceive(filter, out item);

        public bool TryReceiveAll([NotNullWhen(true)] out IList<IStreamEvent>? items)
            => _source.TryReceiveAll(out items);

        bool IValueTaskSource<bool>.GetResult(short token) => _waiter.GetResult(token);
        ValueTaskSourceStatus IValueTaskSource<bool>.GetStatus(short token) => _waiter.GetStatus(token);
        void IValueTaskSource<bool>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
            => _waiter.OnCompleted(continuation, state, token, flags);
    }

    internal static class VertexOutput
    {
        public static BoundedOutputSource CreateOutput<T>(
            ExecutionDataflowBlockOptions options,
            CancellationToken producerCancel,
            Func<int> getLinkCount)
        {
            return new BoundedOutputSource(
                options,
                producerCancel,
                dropped => ReturnMessages<T>(dropped, getLinkCount()));
        }

        public static void CancelSafe(CancellationTokenSource? cts)
        {
            if (cts == null)
            {
                return;
            }
            try
            {
                if (!cts.IsCancellationRequested)
                {
                    cts.Cancel();
                }
            }
            catch (ObjectDisposedException)
            {
            }
        }

        public static void CancelAndDisposeSafe(CancellationTokenSource? cts)
        {
            if (cts == null)
            {
                return;
            }
            try
            {
                if (!cts.IsCancellationRequested)
                {
                    cts.Cancel();
                }
            }
            catch
            {
            }
            finally
            {
                cts.Dispose();
            }
        }

        public static Task CancelPendingOperationsSafe(CancellationTokenSource? cts)
        {
            if (cts == null)
            {
                return Task.CompletedTask;
            }
            try
            {
                return cts.CancelAsync();
            }
            catch (ObjectDisposedException)
            {
                return Task.CompletedTask;
            }
        }

        internal static Exception UnwrapSingle(Exception exception)
        {
            if (exception is AggregateException agg && agg.InnerExceptions.Count == 1)
            {
                return agg.InnerExceptions[0];
            }
            return exception;
        }

        public static void LinkCompletion(
            IDataflowBlock inputBlock,
            BoundedOutputSource output,
            Action? cancelVertex = null)
        {
            output.AttachInput(inputBlock, cancelVertex);
            inputBlock.Completion.ContinueWith(static (completed, state) =>
            {
                var outSource = (BoundedOutputSource)state!;
                if (outSource.MarkInputCompleted(completed, out var fault))
                {
                    outSource.EndSource(fault);
                }
                else
                {
                    outSource.CompleteFromInput();
                }
            }, output, CancellationToken.None, Common.GetContinuationOptions(), TaskScheduler.Default);
        }

        public static void FaultVertex(
            IDataflowBlock inputBlock,
            BoundedOutputSource output,
            Exception exception)
        {
            var fault = UnwrapSingle(exception);
            output.RecordFault(fault);
            inputBlock.Fault(fault);
        }

        internal static void ReturnMessages<T>(IList<IStreamEvent> pendingMessages, int linkCount)
        {
            for (int i = 0; i < pendingMessages.Count; i++)
            {
                if (pendingMessages[i] is StreamMessage<T> streamMessage && streamMessage.Data is IRentable rentable)
                {
                    ReturnRent(rentable, linkCount);
                }
            }
        }

        public static void ReturnRent(IRentable rentable, int count)
        {
            for (int i = 0; i < count; i++)
            {
                rentable.Return();
            }
        }

        public static Task SendEventAsync(BoundedOutputSource output, IStreamEvent streamEvent)
        {
            if (output.TryPost(streamEvent))
            {
                return Task.CompletedTask;
            }
            return SendEventSlowAsync(output, streamEvent);
        }

        private static async Task SendEventSlowAsync(BoundedOutputSource output, IStreamEvent streamEvent)
        {
            await output.SendSlowAsync(streamEvent).ConfigureAwait(false);
        }

        public static Task EmitDataAsync<T>(
            IAsyncEnumerable<T> source,
            BoundedOutputSource output,
            IRentable? inputRentable,
            int linkCount,
            long time,
            PauseGate? pauseGate,
            CancellationToken ct)
        {
            if (pauseGate != null && pauseGate.IsPaused)
            {
                return EmitPausedAsync(source, output, inputRentable, linkCount, time, pauseGate, ct);
            }
            return EmitDataUnpausedAsync(source, output, inputRentable, linkCount, time);
        }

        private static Task EmitDataUnpausedAsync<T>(
            IAsyncEnumerable<T> source,
            BoundedOutputSource output,
            IRentable? inputRentable,
            int linkCount,
            long time)
        {
            if (ReferenceEquals(source, EmptyAsyncEnumerable<T>.Instance))
            {
                inputRentable?.Return();
                return Task.CompletedTask;
            }
            if (source is null)
            {
                inputRentable?.Return();
                throw new NullReferenceException();
            }
            if (source.GetType() == typeof(SingleAsyncEnumerable<T>))
            {
                var item = ((SingleAsyncEnumerable<T>)source).Current;
                var outRentable = item as IRentable;
                if (outRentable != null)
                {
                    try
                    {
                        outRentable.Rent(linkCount);
                    }
                    catch
                    {
                        inputRentable?.Return();
                        throw;
                    }
                }
                var msg = new StreamMessage<T>(item, time);
                if (output.TryPost(msg))
                {
                    inputRentable?.Return();
                    return Task.CompletedTask;
                }
                return SendSingleSlowAsync(output, msg, outRentable, linkCount, inputRentable);
            }
            return EmitManyWithInputReturnAsync(source, output, inputRentable, linkCount, time);
        }

        private static async Task EmitPausedAsync<T>(
            IAsyncEnumerable<T> source,
            BoundedOutputSource output,
            IRentable? inputRentable,
            int linkCount,
            long time,
            PauseGate pauseGate,
            CancellationToken ct)
        {
            IRentable? preRentedSingle = null;
            bool isSingle = source != null && source.GetType() == typeof(SingleAsyncEnumerable<T>);
            if (isSingle && ((SingleAsyncEnumerable<T>)source!).Current is IRentable singleRentable)
            {
                try
                {
                    singleRentable.Rent(1);
                    preRentedSingle = singleRentable;
                }
                catch
                {
                    inputRentable?.Return();
                    throw;
                }
            }
            try
            {
                var pauseTask = pauseGate.PauseTask;
                if (pauseTask != null)
                {
                    await pauseTask.WaitAsync(ct).ConfigureAwait(false);
                }
            }
            catch
            {
                preRentedSingle?.Return();
                inputRentable?.Return();
                throw;
            }
            if (output.IsStopped)
            {
                preRentedSingle?.Return();
                inputRentable?.Return();
                return;
            }
            if (isSingle)
            {
                var item = ((SingleAsyncEnumerable<T>)source!).Current;
                if (preRentedSingle != null)
                {
                    if (linkCount > 1)
                    {
                        try
                        {
                            preRentedSingle.Rent(linkCount - 1);
                        }
                        catch
                        {
                            preRentedSingle.Return();
                            inputRentable?.Return();
                            throw;
                        }
                    }
                    else if (linkCount == 0)
                    {
                        preRentedSingle.Return();
                        preRentedSingle = null;
                    }
                }
                var msg = new StreamMessage<T>(item, time);
                if (output.TryPost(msg))
                {
                    inputRentable?.Return();
                    return;
                }
                await SendSingleSlowAsync(output, msg, preRentedSingle, linkCount, inputRentable).ConfigureAwait(false);
                return;
            }
            await EmitDataUnpausedAsync(source!, output, inputRentable, linkCount, time).ConfigureAwait(false);
        }

        private static async Task SendSingleSlowAsync(
            BoundedOutputSource output,
            IStreamEvent msg,
            IRentable? outRentable,
            int linkCount,
            IRentable? inputRentable)
        {
            bool sent = false;
            try
            {
                sent = await output.SendSlowAsync(msg).ConfigureAwait(false);
            }
            finally
            {
                if (!sent && outRentable != null)
                {
                    ReturnRent(outRentable, linkCount);
                }
                inputRentable?.Return();
            }
        }

        private static async Task EmitManyWithInputReturnAsync<T>(
            IAsyncEnumerable<T> source,
            BoundedOutputSource output,
            IRentable? inputRentable,
            int linkCount,
            long time)
        {
            try
            {
                if (!output.IsStopped)
                {
                    await EmitManyLoopAsync(source, output, linkCount, time).ConfigureAwait(false);
                }
            }
            finally
            {
                inputRentable?.Return();
            }
        }

        public static ValueTask<bool> EmitManyCheckedAsync<T>(
            IAsyncEnumerable<T> source,
            BoundedOutputSource output,
            int linkCount,
            long time)
        {
            if (output.IsStopped)
            {
                if (source != null && source.GetType() == typeof(SingleAsyncEnumerable<T>) && ((SingleAsyncEnumerable<T>)source).Current is IRentable singleRentable)
                {
                    singleRentable.Rent(1);
                    singleRentable.Return();
                }
                return new ValueTask<bool>(false);
            }
            if (ReferenceEquals(source, EmptyAsyncEnumerable<T>.Instance))
            {
                return new ValueTask<bool>(true);
            }
            if (source.GetType() == typeof(SingleAsyncEnumerable<T>))
            {
                return EmitOneAsync(((SingleAsyncEnumerable<T>)source).Current, output, linkCount, time);
            }
            return EmitManyLoopAsync(source, output, linkCount, time);
        }

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        private static async ValueTask<bool> EmitManyLoopAsync<T>(
            IAsyncEnumerable<T> source,
            BoundedOutputSource output,
            int linkCount,
            long time)
        {
            await foreach (var item in source.ConfigureAwait(false))
            {
                if (!await EmitOneAsync(item, output, linkCount, time).ConfigureAwait(false))
                {
                    return false;
                }
            }
            return !output.IsStopped;
        }

        private static ValueTask<bool> EmitOneAsync<T>(
            T item,
            BoundedOutputSource output,
            int linkCount,
            long time)
        {
            var outRentable = item as IRentable;
            outRentable?.Rent(linkCount);
            var msg = new StreamMessage<T>(item, time);
            if (output.TryPost(msg))
            {
                return new ValueTask<bool>(true);
            }
            return EmitOneSlowAsync(output, msg, outRentable, linkCount);
        }

        [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
        private static async ValueTask<bool> EmitOneSlowAsync(
            BoundedOutputSource output,
            IStreamEvent msg,
            IRentable? outRentable,
            int linkCount)
        {
            bool sent = false;
            try
            {
                sent = await output.SendSlowAsync(msg).ConfigureAwait(false);
            }
            finally
            {
                if (!sent && outRentable != null)
                {
                    ReturnRent(outRentable, linkCount);
                }
            }
            return sent;
        }
    }
}
