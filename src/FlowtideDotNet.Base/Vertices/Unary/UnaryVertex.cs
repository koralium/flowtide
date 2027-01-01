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

using DataflowStream.dataflow.Internal.Extensions;
using FlowtideDotNet.Base.dataflow;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Text;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Vertices
{
    /// <summary>
    /// Base class for stream vertices that have a single input stream and one or more output streams.
    /// </summary>
    /// <typeparam name="T">The type of the underlying data payload processed by this vertex.</typeparam>
    /// <remarks>
    /// This vertex acts as an <see cref="IPropagatorBlock{IStreamEvent, IStreamEvent}"/> in the TPL Dataflow pipeline.
    /// It handles common stream lifecycle events: restoring state, processing messages, forwarding watermarks, 
    /// managing backpressure, and handling locking/checkpoint sequences. Derived classes must implement 
    /// custom data processing logic using <see cref="OnRecieve(T, long)"/>
    /// </remarks>
    public abstract class UnaryVertex<T> : IPropagatorBlock<IStreamEvent, IStreamEvent>, IStreamVertex, IStreamVertexCancellation
    {
        private sealed class GenerationState
        {
            public readonly IDataflowBlock InputBlock;
            public readonly BoundedOutputSource? OutputBlock;
            public readonly IDataflowBlock? BroadcastBlock;
            public readonly CancellationTokenSource Cts;

            public GenerationState(
                IDataflowBlock inputBlock,
                BoundedOutputSource? outputBlock,
                IDataflowBlock? broadcastBlock,
                CancellationTokenSource cts)
            {
                InputBlock = inputBlock;
                OutputBlock = outputBlock;
                BroadcastBlock = broadcastBlock;
                Cts = cts;
            }

            public Task GetCompletion() => OutputBlock?.Completion ?? InputBlock.Completion;
        }

        private TransformManyBlock<IStreamEvent, IStreamEvent>? _transformBlock;
        private DropAwareActionBlock<IStreamEvent>? _actionBlock;
        private BoundedOutputSource? _outputBlock;
        private ParallelSource<IStreamEvent>? _parallelSource;
        private ParallelUnaryTarget<IStreamEvent>? _parallelTarget;
        private ITargetBlock<IStreamEvent>? _targetBlock;
        private ISourceBlock<IStreamEvent>? _sourceBlock;
        private volatile GenerationState? _generation;
        private readonly ExecutionDataflowBlockOptions executionDataflowBlockOptions;
        private readonly List<(ITargetBlock<IStreamEvent>, DataflowLinkOptions)> _links = new List<(ITargetBlock<IStreamEvent>, DataflowLinkOptions)>();
        private long _currentTime = 0;
        private IVertexHandler? _vertexHandler;
        private bool _isHealthy = true;
        private readonly PauseGate _pauseGate = new PauseGate();

        private string? _name;
        
        /// <summary>
        /// Gets the configured name of the vertex.
        /// </summary>
        public string Name => _name ?? throw new InvalidOperationException("Name can only be fetched after initialize or setup method calls");

        private string? _streamName;
        protected string StreamName => _streamName ?? throw new InvalidOperationException("StreamName can only be fetched after initialize or setup method calls");

        /// <summary>
        /// Gets the display name for the specific vertex type, used mainly in logging and metrics.
        /// </summary>
        public abstract string DisplayName { get; }

        protected IMeter Metrics => _vertexHandler?.Metrics ?? throw new InvalidOperationException("Metrics can only be fetched after or during initialize");

        private ILogger? _logger;
        
        /// <summary>
        /// Gets the logger instance associated with this vertex.
        /// </summary>
        public ILogger Logger => _logger ?? throw new InvalidOperationException("Logger can only be fetched after or during initialize");

        private StreamVersionInformation? _streamVersion;
        
        /// <summary>
        /// Gets the version information of the currently running stream.
        /// </summary>
        public StreamVersionInformation? StreamVersion => _streamVersion;
        private volatile CancellationTokenSource? _cancelToken = new CancellationTokenSource();

        protected CancellationToken CancellationToken => _cancelToken?.Token ?? CancellationToken.None;

        protected IMemoryAllocator MemoryAllocator => _vertexHandler?.MemoryManager ?? throw new NotSupportedException("Initialize must be called before accessing memory allocator");

        protected UnaryVertex(ExecutionDataflowBlockOptions executionDataflowBlockOptions)
        {
            this.executionDataflowBlockOptions = executionDataflowBlockOptions.DefaultOrClone();
        }

        private bool ShouldWait()
        {
            // After a fault nothing takes the output
            if (_cancelToken?.IsCancellationRequested == true)
            {
                return false;
            }
            return executionDataflowBlockOptions.BoundedCapacity > 0 &&
                _transformBlock?.OutputCount >= executionDataflowBlockOptions.BoundedCapacity;
        }

        [MemberNotNull(nameof(_targetBlock), nameof(_sourceBlock))]
        private void InitializeBlocks()
        {
            var previousGeneration = Interlocked.Exchange(ref _generation, null);
            var previousOutput = previousGeneration?.OutputBlock ?? _outputBlock;
            var previousCancel = Interlocked.Exchange(ref _cancelToken, null);
            previousOutput?.Abandon();
            VertexOutput.CancelAndDisposeSafe(previousCancel);

            var callerToken = executionDataflowBlockOptions.CancellationToken;
            var cancelToken = callerToken.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(callerToken)
                : new CancellationTokenSource();
            _cancelToken = cancelToken;
            var ct = cancelToken.Token;

            IDataflowBlock currentInputBlock;
            BoundedOutputSource? currentOutput = null;

            if (executionDataflowBlockOptions.GetSupportsParallelExecution())
            {
                if (!executionDataflowBlockOptions.EnsureOrdered)
                {
                    throw new NotSupportedException("Events must be ordered to ensure that checkpointing still works");
                }
                var transformBlock = new TransformManyBlock<IStreamEvent, IStreamEvent>(CancellationFault.Wrap<IStreamEvent, IStreamEvent>(this, ct, (streamEvent) =>
                {
                    if (streamEvent is ILockingEvent ev)
                    {
                        Logger.LockingEventInOperator(StreamName, Name);
                        return Passthrough(streamEvent);
                    }
                    if (streamEvent is LockingEventPrepare lockingEventPrepare)
                    {
                        return HandleLockEventPrepare(lockingEventPrepare);
                    }
                    if (streamEvent is TriggerEvent triggerEvent)
                    {
                        var enumerator = OnTrigger(triggerEvent.Name, triggerEvent.State);
                        return new AsyncEnumerableDowncast<T, IStreamEvent>(enumerator, (source) =>
                        {
                            if (source is IRentable rentable)
                            {
                                rentable.Rent(_links.Count);
                            }
                            return new StreamMessage<T>(source, _currentTime);
                        });
                    }
                    if (streamEvent is StreamMessage<T> streamMessage)
                    {
                        var enumerator = OnRecieve(streamMessage.Data, streamMessage.Time);
                        if (_pauseGate.IsPaused)
                        {
                            enumerator = WaitForPause(enumerator, ct);
                        }
                        if (streamMessage.Data is IRentable inputRentable)
                        {
                            return new AsyncEnumerableReturnRentable<T, IStreamEvent>(inputRentable, enumerator, (source) =>
                            {
                                if (source is IRentable rentable)
                                {
                                    rentable.Rent(_links.Count);
                                }
                                return new StreamMessage<T>(source, streamMessage.Time);
                            });
                        }
                        else
                        {
                            return new AsyncEnumerableDowncast<T, IStreamEvent>(enumerator, (source) =>
                            {
                                if (source is IRentable rentable)
                                {
                                    rentable.Rent(_links.Count);
                                }
                                return new StreamMessage<T>(source, streamMessage.Time);
                            });
                        }
                    }
                    if (streamEvent is Watermark watermark)
                    {
                        return new AsyncEnumerableWithWait<IStreamEvent, IStreamEvent>(HandleWatermark(watermark), (s) => s, ShouldWait);
                    }
                    if (streamEvent is InitialDataDoneEvent initialDataDoneEvent)
                    {
                        return Passthrough(initialDataDoneEvent);
                    }

                    throw new NotSupportedException();
                }), executionDataflowBlockOptions);

                // Create the source for parallel execution to check for checkpoint events and link it.
                var parallelSource = new ParallelSource<IStreamEvent>(HandleCheckpointParallel, CheckpointSentParallel, executionDataflowBlockOptions);
                transformBlock.LinkTo(parallelSource, new DataflowLinkOptions() { PropagateCompletion = true });

                var parallelTarget = new ParallelUnaryTarget<IStreamEvent>(executionDataflowBlockOptions);
                parallelTarget.LinkTo(transformBlock, new DataflowLinkOptions() { PropagateCompletion = true });

                _transformBlock = transformBlock;
                _parallelSource = parallelSource;
                _parallelTarget = parallelTarget;
                _actionBlock = null;
                _outputBlock = null;
                _targetBlock = parallelTarget;
                _sourceBlock = parallelSource;
                currentInputBlock = transformBlock;
            }
            else
            {
                var outputBlock = VertexOutput.CreateOutput<T>(executionDataflowBlockOptions, ct, () => _links.Count, expectAttachedInput: true);
                var actionBlock = new DropAwareActionBlock<IStreamEvent>(
                    CancellationFault.Wrap<IStreamEvent>(this, ct, (streamEvent) => ProcessEventSingleAsync(streamEvent, outputBlock, ct)),
                    executionDataflowBlockOptions,
                    onMessageDropped: static ev => VertexOutput.ReturnEvent(ev, 1));
                VertexOutput.LinkCompletion(actionBlock, outputBlock, () => VertexOutput.CancelSafe(cancelToken));

                _outputBlock = outputBlock;
                _actionBlock = actionBlock;
                _transformBlock = null;
                _parallelSource = null;
                _parallelTarget = null;
                _targetBlock = actionBlock;
                _sourceBlock = outputBlock;
                currentInputBlock = actionBlock;
                currentOutput = outputBlock;
            }

            IDataflowBlock? broadcastBlock = null;
            if (_links.Count > 1)
            {
                var broadcast = new GuaranteedBroadcastBlock<IStreamEvent>(
                    new ExecutionDataflowBlockOptions()
                    {
                        BoundedCapacity = executionDataflowBlockOptions.BoundedCapacity,
                        TaskScheduler = executionDataflowBlockOptions.TaskScheduler,
                        CancellationToken = ct
                    },
                    onFault: ex =>
                    {
                        VertexOutput.FaultVertex(currentInputBlock, currentOutput, ex);
                        VertexOutput.CancelSafeSwallow(cancelToken);
                    });
                broadcastBlock = broadcast;
                var existingSource = _sourceBlock;
                _sourceBlock = broadcast;
                existingSource.LinkTo(broadcast, new DataflowLinkOptions() { PropagateCompletion = true });
            }

            _generation = new GenerationState(
                currentInputBlock,
                currentOutput,
                broadcastBlock,
                cancelToken);
        }

        private Task ProcessEventSingleAsync(IStreamEvent streamEvent, BoundedOutputSource outputBlock, CancellationToken ct)
        {
            if (outputBlock.IsStopped)
            {
                if (streamEvent is StreamMessage<T> dropped && dropped.Data is IRentable droppedRentable)
                {
                    droppedRentable.Return();
                }
                return Task.CompletedTask;
            }
            if (streamEvent is StreamMessage<T> streamMessage)
            {
                var inputRentable = streamMessage.Data as IRentable;
                if (_pauseGate.IsPaused)
                {
                    return ProcessPausedReceiveSingleAsync(streamMessage, inputRentable, outputBlock, ct);
                }
                IAsyncEnumerable<T> enumerator;
                try
                {
                    enumerator = OnRecieve(streamMessage.Data, streamMessage.Time);
                }
                catch
                {
                    inputRentable?.Return();
                    throw;
                }
                return VertexOutput.EmitDataAsync(enumerator, outputBlock, inputRentable, _links.Count, streamMessage.Time, _pauseGate, ct);
            }
            if (streamEvent is Watermark watermark)
            {
                return ProcessWatermarkSingleAsync(watermark, outputBlock);
            }
            if (streamEvent is ILockingEvent ev)
            {
                Logger.LockingEventInOperator(StreamName, Name);
                return ProcessCheckpointSingleAsync(ev, outputBlock);
            }
            if (streamEvent is LockingEventPrepare lockingEventPrepare)
            {
                return ProcessLockEventPrepareSingleAsync(lockingEventPrepare, outputBlock);
            }
            if (streamEvent is TriggerEvent triggerEvent)
            {
                var enumerator = OnTrigger(triggerEvent.Name, triggerEvent.State);
                return VertexOutput.EmitDataAsync(enumerator, outputBlock, null, _links.Count, _currentTime, null, ct);
            }
            if (streamEvent is InitialDataDoneEvent initialDataDoneEvent)
            {
                return VertexOutput.SendEventAsync(outputBlock, initialDataDoneEvent);
            }
            throw new NotSupportedException();
        }

        private async Task ProcessPausedReceiveSingleAsync(
            StreamMessage<T> streamMessage,
            IRentable? inputRentable,
            BoundedOutputSource outputBlock,
            CancellationToken ct)
        {
            try
            {
                var pauseTask = _pauseGate.PauseTask;
                if (pauseTask != null)
                {
                    await pauseTask.WaitAsync(ct).ConfigureAwait(false);
                }
            }
            catch
            {
                inputRentable?.Return();
                throw;
            }
            if (outputBlock.IsStopped)
            {
                inputRentable?.Return();
                return;
            }
            IAsyncEnumerable<T> enumerator;
            try
            {
                enumerator = OnRecieve(streamMessage.Data, streamMessage.Time);
            }
            catch
            {
                inputRentable?.Return();
                throw;
            }
            await VertexOutput.EmitDataAsync(enumerator, outputBlock, inputRentable, _links.Count, streamMessage.Time, _pauseGate, ct).ConfigureAwait(false);
        }

        private async Task ProcessWatermarkSingleAsync(Watermark watermark, BoundedOutputSource outputBlock)
        {
            if (await VertexOutput.EmitManyCheckedAsync(OnWatermark(watermark), outputBlock, _links.Count, _currentTime).ConfigureAwait(false))
            {
                await VertexOutput.SendEventAsync(outputBlock, watermark).ConfigureAwait(false);
            }
        }

        private async Task ProcessCheckpointSingleAsync(ILockingEvent checkpointEvent, BoundedOutputSource outputBlock)
        {
            if (checkpointEvent is ICheckpointEvent)
            {
                if (!await VertexOutput.EmitManyCheckedAsync(OnCheckpointFlush(), outputBlock, _links.Count, _currentTime).ConfigureAwait(false))
                {
                    return;
                }
            }
            if (outputBlock.IsStopped)
            {
                return;
            }
            var transformedCheckpoint = await HandleCheckpoint(checkpointEvent).ConfigureAwait(false);
            await VertexOutput.SendEventAsync(outputBlock, transformedCheckpoint).ConfigureAwait(false);
        }

        private async Task ProcessLockEventPrepareSingleAsync(LockingEventPrepare prepare, BoundedOutputSource outputBlock)
        {
            if (await VertexOutput.EmitManyCheckedAsync(OnLockingEventPrepare(), outputBlock, _links.Count, _currentTime).ConfigureAwait(false))
            {
                await VertexOutput.SendEventAsync(outputBlock, prepare).ConfigureAwait(false);
            }
        }

        private async IAsyncEnumerable<IStreamEvent> HandleWatermark(Watermark watermark)
        {
            await foreach (var e in OnWatermark(watermark))
            {
                if (e is IRentable rentable)
                {
                    rentable.Rent(_links.Count);
                }
                yield return new StreamMessage<T>(e, _currentTime);
            }
            yield return watermark;
        }

        protected virtual IAsyncEnumerable<T> OnWatermark(Watermark watermark)
        {
            return EmptyAsyncEnumerable<T>.Instance;
        }

        /// <summary>
        /// Asynchronously initializes the vertex, wiring up metrics, dependencies, and persistent state retrieval.
        /// </summary>
        /// <param name="name">The name assigned to the vertex.</param>
        /// <param name="restoreTime">The time representing the last known good state to restore from.</param>
        /// <param name="newTime">The new logical stream execution time.</param>
        /// <param name="vertexHandler">The handler containing stream environment references like state client and metrics.</param>
        /// <param name="streamVersionInformation">Configuration tracking the overall version of stream changes.</param>
        public async Task Initialize(string name, long restoreTime, long newTime, IVertexHandler vertexHandler, StreamVersionInformation? streamVersionInformation)
        {
            _name = name;
            _streamName = vertexHandler.StreamName;
            _vertexHandler = vertexHandler;

            _logger = vertexHandler.LoggerFactory.CreateLogger(DisplayName);
            _streamVersion = streamVersionInformation;
            _cancelToken ??= new CancellationTokenSource();

            await InitializeOrRestore(vertexHandler.StateClient);

            Metrics.CreateObservableGauge("busy", () =>
            {
                var action = _actionBlock;
                var transform = _transformBlock;
                int inputCount = action?.InputCount ?? transform?.InputCount ?? 0;
                return ((float)inputCount) / executionDataflowBlockOptions.BoundedCapacity;
            });
            Metrics.CreateObservableGauge("backpressure", () =>
            {
                var output = _outputBlock;
                var transform = _transformBlock;
                int outputCount = output?.Count ?? transform?.OutputCount ?? 0;
                return ((float)outputCount) / executionDataflowBlockOptions.BoundedCapacity;
            });
            Metrics.CreateObservableGauge("health", () =>
            {
                return _isHealthy ? 1 : 0;
            });
            Metrics.CreateObservableGauge("metadata", () =>
            {
                TagList tags = new TagList()
                {
                    { "id", Name }
                };
                var links = GetLinks();
                StringBuilder outputLinks = new StringBuilder();
                outputLinks.Append('[');
                foreach (var link in links)
                {
                    if (link is IStreamVertex streamVertex)
                    {
                        outputLinks.Append(streamVertex.Name);
                    }
                    else if (link is MultipleInputTargetHolder target)
                    {
                        outputLinks.Append(target.OperatorName);
                    }
                    outputLinks.Append(',');
                }
                outputLinks.Remove(outputLinks.Length - 1, 1);
                outputLinks.Append(']');
                tags.Add("links", outputLinks.ToString());
                return new Measurement<int>(1, tags);
            });

            Metrics.CreateObservableGauge("link", () =>
            {
                var links = GetLinks();

                List<Measurement<int>> measurements = new List<Measurement<int>>();

                foreach (var link in links)
                {
                    TagList tags = new TagList
                    {
                        { "source", Name }
                    };
                    if (link is IStreamVertex streamVertex)
                    {
                        tags.Add("target", streamVertex.Name);
                        tags.Add("id", streamVertex.Name + "-" + Name);
                    }
                    else if (link is MultipleInputTargetHolder target)
                    {
                        tags.Add("target", target.OperatorName);
                        tags.Add("id", target.OperatorName + "-" + Name);
                    }
                    measurements.Add(new Measurement<int>(1, tags));
                }
                return measurements;
            });

            _currentTime = newTime;
        }

        protected void SetHealth(bool healthy)
        {
            _isHealthy = healthy;
        }

        protected Task RegisterTrigger(string name, TimeSpan? scheduleInterval = null)
        {
            if (_vertexHandler == null)
            {
                throw new NotSupportedException("Cannot register trigger before initialize is called");
            }
            return _vertexHandler.RegisterTrigger(name, scheduleInterval);
        }

        /// <summary>
        /// Requests the operator to compact its persistent storage.
        /// </summary>
        public abstract Task Compact();

        protected abstract Task InitializeOrRestore(IStateManagerClient stateManagerClient);

        /// <summary>
        /// Flush data before the checkpoint event is forwarded, not called in parallel mode
        /// </summary>
        protected virtual IAsyncEnumerable<T> OnCheckpointFlush()
        {
            return EmptyAsyncEnumerable<T>.Instance;
        }

        private async IAsyncEnumerable<IStreamEvent> HandleLockEventPrepare(LockingEventPrepare prepare)
        {
            await foreach (var e in OnLockingEventPrepare())
            {
                if (e is IRentable rentable)
                {
                    rentable.Rent(_links.Count);
                }
                yield return new StreamMessage<T>(e, _currentTime);
            }
            yield return prepare;
        }

        protected virtual IAsyncEnumerable<T> OnLockingEventPrepare()
        {
            return EmptyAsyncEnumerable<T>.Instance;
        }

        private async Task<ILockingEvent> HandleCheckpointParallel(ILockingEvent checkpointEvent)
        {
            return await HandleCheckpoint(checkpointEvent);
        }

        private void CheckpointSentParallel()
        {
            _parallelTarget!.ReleaseCheckpoint();
        }

        private async IAsyncEnumerable<T> WaitForPause(
            IAsyncEnumerable<T> input,
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
        {
            var task = _pauseGate.PauseTask;
            if (task != null)
            {
                await task.WaitAsync(ct).ConfigureAwait(false);
            }

            await foreach (var element in input)
            {
                yield return element;
            }
        }

        internal protected virtual async Task<ILockingEvent> HandleCheckpoint(ILockingEvent lockingEvent)
        {
            if (lockingEvent is ICheckpointEvent checkpointEvent)
            {
                Logger.CheckpointInOperator(StreamName, Name);
                _currentTime = checkpointEvent.NewTime;
                await OnCheckpoint();
                return checkpointEvent;
            }
            return lockingEvent;
        }

        /// <summary>
        /// Called when the vertex receives data. Determines how incoming data is processed and sent downstream.
        /// </summary>
        /// <param name="msg">The message payload received.</param>
        /// <param name="time">The stream logical time when the message was generated.</param>
        /// <returns>An asynchronous stream of new outgoing payloads.</returns>
        public abstract IAsyncEnumerable<T> OnRecieve(T msg, long time);

        /// <summary>
        /// Executed when an actual checkpoint boundary occurs. Derived classes can clear state or commit offsets.
        /// </summary>
        public abstract Task OnCheckpoint();

        /// <summary>
        /// Fired when an internal registered trigger interval or manual call activates.
        /// </summary>
        /// <param name="name">The name identifying the current trigger.</param>
        /// <param name="state">Associated state.</param>
        /// <returns>Data elements generated directly as a result of the trigger.</returns>
        public virtual IAsyncEnumerable<T> OnTrigger(string name, object? state)
        {
            return Empty();
        }

        private IAsyncEnumerable<T> Empty()
        {
            return EmptyAsyncEnumerable<T>.Instance;
        }

        private IAsyncEnumerable<IStreamEvent> Passthrough(IStreamEvent streamEvent)
        {
            return new SingleAsyncEnumerable<IStreamEvent>(streamEvent);
        }

        /// <summary>
        /// Gets a task that represents the completion of the vertex processing block.
        /// </summary>
        public Task Completion => _generation?.GetCompletion() ?? _outputBlock?.Completion ?? _transformBlock?.Completion ?? throw new InvalidOperationException("Completion can only be fetched after CreateBlocks.");

        /// <summary>
        /// Signals to the dataflow block that it should not process any new elements and complete its execution gracefully.
        /// </summary>
        public void Complete()
        {
            var gen = _generation;
            if (gen != null)
            {
                gen.InputBlock.Complete();
                return;
            }
            if (_actionBlock != null)
            {
                _actionBlock.Complete();
                return;
            }
            Debug.Assert(_transformBlock != null, nameof(_transformBlock));
            _transformBlock.Complete();
        }

        /// <summary>
        /// Consumes a message from this block. Mostly used via underlying TPL dataflow interfaces.
        /// </summary>
        public IStreamEvent? ConsumeMessage(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target, out bool messageConsumed)
        {
            if (_parallelSource != null)
            {
                return (_parallelSource as ISourceBlock<IStreamEvent>).ConsumeMessage(messageHeader, target, out messageConsumed);
            }
            Debug.Assert(_outputBlock != null, nameof(_outputBlock));
            return _outputBlock.ConsumeMessage(messageHeader, target, out messageConsumed);
        }

        Task IStreamVertexCancellation.CancelPendingOperations() => VertexOutput.CancelPendingOperationsSafe(_cancelToken);

        /// <summary>
        /// Puts the underlying block immediately into a faulted state due to a severe exception.
        /// </summary>
        /// <param name="exception">The triggering exception.</param>
        public void Fault(Exception exception)
        {
            ArgumentNullException.ThrowIfNull(exception);
            var gen = _generation;
            if (gen == null)
            {
                // The block is created first at start, a failure before that (for example
                // storage initialization) has nothing to fault.
                return;
            }
            var unwrapped = VertexOutput.UnwrapSingle(exception);
            VertexOutput.FaultVertex(gen.InputBlock, gen.OutputBlock, unwrapped);
            gen.BroadcastBlock?.Fault(unwrapped);
            VertexOutput.CancelSafeSwallow(gen.Cts);
        }

        /// <summary>
        /// Links the output of this vertex to a new target block.
        /// </summary>
        /// <param name="target">The target block.</param>
        /// <param name="linkOptions">Link behavior options.</param>
        /// <returns>Null, breaking a link is not possible in a stream</returns>
        public IDisposable LinkTo(ITargetBlock<IStreamEvent> target, DataflowLinkOptions linkOptions)
        {
            for (int i = 0; i < _links.Count; i++)
            {
                if (ReferenceEquals(_links[i].Item1, target))
                {
                    return default!;
                }
            }
            _links.Add((target, linkOptions));
            return default!;
        }

        private IDisposable LinkTo_Internal(ITargetBlock<IStreamEvent> target, DataflowLinkOptions linkOptions)
        {
            Debug.Assert(_sourceBlock != null, nameof(_sourceBlock));
            return _sourceBlock.LinkTo(target, linkOptions);
        }

        /// <summary>
        /// Offers a message to this block. Generally called automatically by preceding linked blocks.
        /// </summary>
        public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, IStreamEvent messageValue, ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
        {
            Debug.Assert(_targetBlock != null, nameof(_targetBlock));
            return _targetBlock.OfferMessage(messageHeader, messageValue, source, consumeToAccept);
        }

        /// <summary>
        /// Releases a previously reserved message.
        /// </summary>
        public void ReleaseReservation(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target)
        {
            Debug.Assert(_sourceBlock != null, nameof(_sourceBlock));
            _sourceBlock.ReleaseReservation(messageHeader, target);
        }

        /// <summary>
        /// Reserves a message that is about to be consumed.
        /// </summary>
        public bool ReserveMessage(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target)
        {
            Debug.Assert(_sourceBlock != null, nameof(_sourceBlock));
            return _sourceBlock.ReserveMessage(messageHeader, target);
        }

        /// <summary>
        /// Enqueues an execution trigger.
        /// </summary>
        /// <param name="triggerEvent">The event data concerning the trigger schedule and state.</param>
        public Task QueueTrigger(TriggerEvent triggerEvent)
        {
            Debug.Assert(_targetBlock != null, nameof(_targetBlock));
            return _targetBlock.SendAsync(triggerEvent);
        }

        /// <summary>
        /// Disposes internal async resources asynchronously.
        /// </summary>
        public virtual ValueTask DisposeAsync()
        {
            var gen = Interlocked.Exchange(ref _generation, null);
            var cts = Interlocked.Exchange(ref _cancelToken, null);
            (gen?.OutputBlock ?? _outputBlock)?.Abandon();
            VertexOutput.CancelAndDisposeSafe(gen?.Cts ?? cts);
            return ValueTask.CompletedTask;
        }

        /// <summary>
        /// Translates logical linkages created over Setup/Initialize phases to physical Dataflow block links.
        /// </summary>
        public void Link()
        {
            if (_links.Count > 0)
            {
                foreach (var link in _links)
                {
                    LinkTo_Internal(link.Item1, link.Item2);
                }
            }
        }

        /// <summary>
        /// Instantiates underlying processing blocks. Must be called before linkages or message pushing.
        /// </summary>
        public void CreateBlock()
        {
            InitializeBlocks();
        }

        /// <summary>
        /// Initiates the deletion process, allowing derived classes to clean up disk storage or other unmanaged environments permanently.
        /// </summary>
        public abstract Task DeleteAsync();

        /// <summary>
        /// Sets up the basic identifying information for the vertex within the pipeline.
        /// </summary>
        /// <param name="streamName">The globally scoped stream name.</param>
        /// <param name="operatorName">The explicit component name associated tightly with state storage.</param>
        public void Setup(string streamName, string operatorName)
        {
            _name = operatorName;
            _streamName = streamName;
        }

        /// <summary>
        /// Fetches the current targets attached to this node.
        /// </summary>
        public IEnumerable<ITargetBlock<IStreamEvent>> GetLinks()
        {
            return _links.Select(x => x.Item1);
        }

        /// <summary>
        /// Halts current processing. Used during debug or suspension states.
        /// </summary>
        public void Pause()
        {
            _pauseGate.Pause();
        }

        /// <summary>
        /// Resumes processing of events queued while suspended.
        /// </summary>
        public void Resume()
        {
            _pauseGate.Resume();
        }

        /// <summary>
        /// A notification hook invoked prior to finalizing changes in persistent stores for a checkpoint.
        /// Can be used cautiously to record minimal forward state markers (e.g. streaming offsets).
        /// </summary>
        public virtual Task BeforeSaveCheckpoint()
        {
            return Task.CompletedTask;
        }

        /// <summary>
        /// Indicates a rollback behavior hook whenever a previous version is targeted for restoring due to errors.
        /// </summary>
        /// <param name="rollbackVersion">The version that the stream will be rolled back to.</param>
        public virtual Task OnFailure(long rollbackVersion)
        {
            return Task.CompletedTask;
        }
    }
}
