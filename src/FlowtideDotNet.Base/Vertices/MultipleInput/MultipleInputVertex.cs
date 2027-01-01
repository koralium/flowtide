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
using FlowtideDotNet.Base.dataflow;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Vertices
{
    /// <summary>
    /// Vertex capable of receiving and processing input from multiple distinct upstream sources concurrently.
    /// </summary>
    /// <typeparam name="T">The underlying data type of the stream messages being processed.</typeparam>
    /// <remarks>
    /// This vertex acts as an <see cref="ISourceBlock{IStreamEvent}"/> emitting a unified output after accepting and coordinating multiple inputs.
    /// It heavily manages stream coordination by synchronizing <see cref="Watermark"/>s, <see cref="ILockingEvent"/>s (checkpoints), 
    /// and <see cref="InitialDataDoneEvent"/>s across all configured input targets. This ensures the operator advances its logical state 
    /// only when all discrete input branches have reached an agreed-upon synchronization point. Derived classes implement 
    /// <see cref="OnRecieve(int, T, long)"/> to provide specific processing logic per target.
    /// </remarks>
    public abstract class MultipleInputVertex<T> : ISourceBlock<IStreamEvent>, IStreamVertex, IStreamVertexCancellation
    {
        private sealed class GenerationState
        {
            public readonly IDataflowBlock InputBlock;
            public readonly BoundedOutputSource? OutputBlock;
            public readonly IDataflowBlock? BroadcastBlock;
            public readonly MultipleInputTarget<IStreamEvent>[] Targets;
            public readonly CancellationTokenSource Cts;
            public readonly CancellationToken Token;

            public GenerationState(
                IDataflowBlock inputBlock,
                BoundedOutputSource? outputBlock,
                IDataflowBlock? broadcastBlock,
                MultipleInputTarget<IStreamEvent>[] targets,
                CancellationTokenSource cts,
                CancellationToken token)
            {
                InputBlock = inputBlock;
                OutputBlock = outputBlock;
                BroadcastBlock = broadcastBlock;
                Targets = targets;
                Cts = cts;
                Token = token;
            }

            public Task GetCompletion() => OutputBlock?.Completion ?? InputBlock.Completion;
        }

        private readonly MultipleInputTargetHolder[] _targetHolders;
        private TransformManyBlock<KeyValuePair<int, IStreamEvent>, IStreamEvent>? _transformBlock;
        private DropAwareActionBlock<KeyValuePair<int, IStreamEvent>>? _actionBlock;
        private BoundedOutputSource? _outputBlock;
        private ISourceBlock<IStreamEvent>? _sourceBlock;
        private volatile GenerationState? _generation;
        private int _generationId;

        private ILockingEvent?[]? _targetInCheckpoint;
        private ILockingEvent[]? _lastSeenCheckpointEvents;
        private readonly object _targetCheckpointLock;
        private Guid?[]? _targetLockingPrepare;
        private bool[]? _expectsLockingPrepare;

        private IReadOnlySet<string>[]? _targetWatermarkNames;
        private Watermark[]? _targetWatermarks;
        private Watermark? _currentWatermark;
        private Watermark? _previousWatermark;
        private bool[]? _targetSentDataSinceLastWatermark;
        private bool[]? _targetSentWatermark;
        private bool _isInIteration = false;

        private ParallelSource<IStreamEvent>? _parallelSource;
        private long _currentTime;
        private readonly int targetCount;
        private readonly ExecutionDataflowBlockOptions executionDataflowBlockOptions;
        private readonly List<(ITargetBlock<IStreamEvent>, DataflowLinkOptions)> _links = new List<(ITargetBlock<IStreamEvent>, DataflowLinkOptions)>();
        private bool _isHealthy = true;
        private volatile CancellationTokenSource? tokenSource;
        protected CancellationToken CancellationToken => tokenSource?.Token ?? CancellationToken.None;
        private ForegroundLifetime _currentForegroundLifetime = ForegroundLifetime.Completed;
        private ControlTargetLease? _currentControlTargetLease;
        private IMemoryAllocator? _memoryAllocator;
        private readonly PauseGate _pauseGate = new PauseGate();
        private bool _initialWatermarkSent;

        private string? _name;

        /// <summary>
        /// Gets the configured explicit identifier name of the vertex.
        /// </summary>
        public string Name => _name ?? throw new InvalidOperationException("Name can only be fetched after initialize or setup method calls");

        private string? _streamName;
        protected string StreamName => _streamName ?? throw new InvalidOperationException("StreamName can only be fetched after initialize or setup method calls");

        /// <summary>
        /// Gets the display name for the specific vertex type, largely used for logging and metrics visualization.
        /// </summary>
        public abstract string DisplayName { get; }

        private IMeter? _metrics;
        protected IMeter Metrics => _metrics ?? throw new InvalidOperationException("Metrics can only be fetched after or during initialize");

        private ILogger? _logger;

        /// <summary>
        /// Gets the logger instance associated with this vertex.
        /// </summary>
        public ILogger Logger => _logger ?? throw new InvalidOperationException("Logger can only be fetched after or during initialize");

        private StreamVersionInformation? _streamVersion;

        /// <summary>
        /// Gets the stream version information.
        /// </summary>
        public StreamVersionInformation? StreamVersion => _streamVersion;

        protected IMemoryAllocator MemoryAllocator => _memoryAllocator ?? throw new InvalidOperationException("Memory allocator can only be fetched after initialization.");

        protected float Backpressure => ((float)(_outputBlock?.Count ?? _transformBlock?.OutputCount ?? throw new InvalidOperationException("OutputCount can only be fetched after initialization."))) / executionDataflowBlockOptions.BoundedCapacity;

#if DEBUG_WRITE
        // Debug data
        private StreamWriter? allInput;
        private bool _debugFileOpened;
#endif

        /// <summary>
        /// Initializes a new instance of the <see cref="MultipleInputVertex{T}"/> class.
        /// </summary>
        /// <param name="targetCount">The exact expected number of distinct upstream sources this operator must bind to.</param>
        /// <param name="executionDataflowBlockOptions">Configuration options covering block capacities and parallel properties.</param>
        protected MultipleInputVertex(int targetCount, ExecutionDataflowBlockOptions executionDataflowBlockOptions)
        {
            _targetCheckpointLock = new object();
            var clone = executionDataflowBlockOptions.DefaultOrClone();
            clone.EnsureOrdered = true;
            this.targetCount = targetCount;
            this.executionDataflowBlockOptions = clone;
            _targetHolders = new MultipleInputTargetHolder[targetCount];

            for (int i = 0; i < targetCount; i++)
            {
                _targetHolders[i] = new MultipleInputTargetHolder(i, clone);
            }
        }

        private void InitializeBlock()
        {
            var previousLifetime = _currentForegroundLifetime;
            OnBlockReplacing(previousLifetime);
            var previousGeneration = Interlocked.Exchange(ref _generation, null);
            var previousOutput = previousGeneration?.OutputBlock ?? _outputBlock;
            var previousTokenSource = Interlocked.Exchange(ref tokenSource, null);
            previousOutput?.Abandon();
            VertexOutput.CancelAndDisposeSafe(previousTokenSource);
            int generationId;
            bool[] generationSentDataSinceLastWatermark;
            lock (_targetCheckpointLock)
            {
                generationId = Interlocked.Increment(ref _generationId);
                _targetInCheckpoint = new ILockingEvent[targetCount];
                _lastSeenCheckpointEvents = null;
                _targetLockingPrepare = new Guid?[targetCount];
                _expectsLockingPrepare = new bool[targetCount];
                _targetWatermarks = new Watermark[targetCount];
                generationSentDataSinceLastWatermark = new bool[targetCount];
                _targetSentDataSinceLastWatermark = generationSentDataSinceLastWatermark;
                _targetSentWatermark = new bool[targetCount];
                _currentWatermark = null;
                _previousWatermark = null;
                _initialWatermarkSent = false;
                _isInIteration = false;

                for (int i = 0; i < generationSentDataSinceLastWatermark.Length; i++)
                {
                    // We set this to true for the initial data, so all inputs have time to send their initial data before the first watermark is sent.
                    // If a target does not send any data, it will still send an InitialDataDoneEvent which will handle that input.
                    generationSentDataSinceLastWatermark[i] = true;
                }
            }

            var callerToken = executionDataflowBlockOptions.CancellationToken;
            var cts = callerToken.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(callerToken)
                : new CancellationTokenSource();
            tokenSource = cts;
            var ct = cts.Token;

            var generationOptions = executionDataflowBlockOptions.DefaultOrClone();
            generationOptions.CancellationToken = ct;

            var capturedTargets = new MultipleInputTarget<IStreamEvent>[_targetHolders.Length];
            ITargetBlock<KeyValuePair<int, IStreamEvent>> inputTarget;
            BoundedOutputSource? currentOutput = null;

            if (generationOptions.GetSupportsParallelExecution())
            {
                var transformBlock = new TransformManyBlock<KeyValuePair<int, IStreamEvent>, IStreamEvent>(CancellationFault.Wrap<KeyValuePair<int, IStreamEvent>, IStreamEvent>(this, ct, (r) =>
                {
                    if (r.Value is ILockingEvent ev)
                    {
#if DEBUG_WRITE
                        allInput?.WriteLine($"Received locking event {ev.GetType().Name} from target {r.Key}");
                        allInput?.Flush();
#endif
                        Logger.ReceivedLockingEventOnTarget(Name, ev.GetType().Name, r.Key);
                        if (TargetInCheckpoint(r.Key, ev, out var checkpoints))
                        {
                            _lastSeenCheckpointEvents = checkpoints;
                            return Passthrough(r.Value);
                        }
                        return Empty();
                    }
                    if (r.Value is LockingEventPrepare lockingEventPrepare)
                    {
                        return HandleLockingEventPrepare(r.Key, lockingEventPrepare);
                    }
                    if (r.Value is TriggerEvent triggerEvent)
                    {
                        var enumerator = OnTrigger(triggerEvent.Name, triggerEvent.State);
                        if (_pauseGate.IsPaused)
                        {
                            enumerator = WaitForPause(enumerator, ct);
                        }
                        return new AsyncEnumerableDowncast<T, IStreamEvent>(enumerator, (source) =>
                        {
                            if (source is IRentable rentable)
                            {
                                rentable.Rent(_links.Count);
                            }
                            return new StreamMessage<T>(source, _currentTime);
                        });
                    }
                    if (r.Value is StreamMessage<T> streamMessage)
                    {
                        Debug.Assert(_targetSentDataSinceLastWatermark != null);
                        _targetSentDataSinceLastWatermark[r.Key] = true;
                        IAsyncEnumerable<T> enumerator;
                        try
                        {
                            enumerator = OnRecieve(r.Key, streamMessage.Data, streamMessage.Time);
                        }
                        catch
                        {
                            (streamMessage.Data as IRentable)?.Return();
                            throw;
                        }
                        if (_pauseGate.IsPaused)
                        {
                            enumerator = WaitForPause(enumerator, ct);
                        }

                        if (streamMessage.Data is IRentable rentable)
                        {
                            return new AsyncEnumerableReturnRentable<T, IStreamEvent>(rentable, enumerator, (source) =>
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
                    if (r.Value is Watermark watermark)
                    {
                        return HandleWatermark(r.Key, watermark, generationId);
                    }
                    if (r.Value is InitialDataDoneEvent initialDataDone)
                    {
                        return HandleInitialDataDoneEvent(r.Key, initialDataDone, generationId);
                    }
                    throw new NotSupportedException();
                }), generationOptions);

                var parallelSource = new ParallelSource<IStreamEvent>(
                    ev => HandleCheckpoint(ev, _lastSeenCheckpointEvents, generationId),
                    () => ReleaseCheckpoints(capturedTargets),
                    generationOptions);
                transformBlock.LinkTo(parallelSource, new DataflowLinkOptions()
                {
                    PropagateCompletion = true
                });
                _transformBlock = transformBlock;
                _parallelSource = parallelSource;
                _actionBlock = null;
                _outputBlock = null;
                _sourceBlock = parallelSource;
                inputTarget = transformBlock;
            }
            else
            {
                var outputBlock = VertexOutput.CreateOutput<T>(generationOptions, ct, () => _links.Count, expectAttachedInput: true);
                var actionBlock = new DropAwareActionBlock<KeyValuePair<int, IStreamEvent>>(
                    CancellationFault.Wrap<KeyValuePair<int, IStreamEvent>>(this, ct, (r) => ProcessEventSingleAsync(r, outputBlock, capturedTargets, generationSentDataSinceLastWatermark, ct, generationId)),
                    generationOptions,
                    onMessageDropped: VertexOutput.ReturnKeyedEvent);
                VertexOutput.LinkCompletion(actionBlock, outputBlock, () => VertexOutput.CancelSafe(cts));
                _outputBlock = outputBlock;
                _actionBlock = actionBlock;
                _transformBlock = null;
                _parallelSource = null;
                _sourceBlock = outputBlock;
                inputTarget = actionBlock;
                currentOutput = outputBlock;
            }

            IDataflowBlock? broadcastBlock = null;
            if (_links.Count > 1)
            {
                var broadcast = new GuaranteedBroadcastBlock<IStreamEvent>(
                    new ExecutionDataflowBlockOptions()
                    {
                        BoundedCapacity = generationOptions.BoundedCapacity,
                        TaskScheduler = generationOptions.TaskScheduler,
                        CancellationToken = ct
                    },
                    onFault: ex =>
                    {
                        VertexOutput.FaultVertex((IDataflowBlock)inputTarget, currentOutput, ex);
                        VertexOutput.CancelSafeSwallow(cts);
                    });
                broadcastBlock = broadcast;
                var existingSource = _sourceBlock;
                _sourceBlock = broadcast;
                existingSource.LinkTo(broadcast, new DataflowLinkOptions() { PropagateCompletion = true });
            }

            var coordinator = new MultiInputCompletionCoordinator(
                _targetHolders.Length,
                (IDataflowBlock)inputTarget,
                currentOutput,
                onInputFault: ex =>
                {
                    broadcastBlock?.Fault(ex);
                    VertexOutput.CancelSafeSwallow(cts);
                    for (int i = 0; i < capturedTargets.Length; i++)
                    {
                        capturedTargets[i]?.Complete();
                    }
                },
                onAllCompleted: () => inputTarget.Complete());

            for (int i = 0; i < _targetHolders.Length; i++)
            {
                var t = _targetHolders[i];
                t.Initialize(generationOptions, coordinator.SignalFault);
                capturedTargets[i] = t.CurrentTargetInstance!;
                // No completion, the first finished input would close the others
                t.LinkTo(inputTarget, new DataflowLinkOptions());
                coordinator.Attach(t.Completion);
            }

            _generation = new GenerationState(
                (IDataflowBlock)inputTarget,
                currentOutput,
                broadcastBlock,
                capturedTargets,
                cts,
                ct);
            _currentForegroundLifetime = new ForegroundLifetime(((IDataflowBlock)inputTarget).Completion, Task.CompletedTask);
            _currentControlTargetLease = null;
        }

        private ControlTargetLease? CreateControlTargetLease()
        {
            var gen = _generation;
            if (gen == null || gen.Targets.Length == 0)
            {
                return null;
            }
            var capturedTargets = new ITargetBlock<IStreamEvent>[gen.Targets.Length];
            for (int i = 0; i < gen.Targets.Length; i++)
            {
                capturedTargets[i] = gen.Targets[i];
            }
            return new ControlTargetLease(
                capturedTargets,
                gen.Token,
                gen.InputBlock.Completion,
                ex =>
                {
                    var unwrapped = VertexOutput.UnwrapSingle(ex);
                    VertexOutput.FaultVertex(gen.InputBlock, gen.OutputBlock, unwrapped);
                    gen.BroadcastBlock?.Fault(unwrapped);
                    VertexOutput.CancelSafeSwallow(gen.Cts);
                });
        }

        /// <summary>Called synchronously before CreateBlock replaces the current block generation.</summary>
        internal virtual void OnBlockReplacing(ForegroundLifetime previousLifetime)
        {
        }

        internal ForegroundLifetime CurrentForegroundLifetime => _currentForegroundLifetime;

        internal ControlTargetLease? CurrentControlTargetLease => _currentControlTargetLease ??= CreateControlTargetLease();

        internal async ValueTask QuiesceCurrentForegroundAsync(Exception? fault = null)
        {
            var lifetime = _currentForegroundLifetime;
            var gen = _generation;
            if (fault != null)
            {
                // Fault before completing targets so input completion cannot race ahead and resolve RanToCompletion.
                Fault(fault);
                if (gen != null)
                {
                    for (int i = 0; i < gen.Targets.Length; i++)
                    {
                        gen.Targets[i]?.Complete();
                    }
                }
                else
                {
                    foreach (var target in _targetHolders)
                    {
                        target.TryComplete();
                    }
                }
            }
            else
            {
                (gen?.OutputBlock ?? _outputBlock)?.Abandon();
                VertexOutput.CancelSafeSwallow(gen?.Cts ?? tokenSource);
                if (gen != null)
                {
                    for (int i = 0; i < gen.Targets.Length; i++)
                    {
                        gen.Targets[i]?.Complete();
                    }
                }
                else
                {
                    foreach (var target in _targetHolders)
                    {
                        target.TryComplete();
                    }
                }
                (gen?.InputBlock ?? _actionBlock as IDataflowBlock ?? _transformBlock)?.Complete();
            }
            try
            {
                await lifetime.ActorCompletion.ConfigureAwait(false);
            }
            catch
            {
                // Observe actor fault or cancellation during teardown
            }
            if (gen != null)
            {
                for (int i = 0; i < gen.Targets.Length; i++)
                {
                    var target = gen.Targets[i];
                    if (target != null)
                    {
                        try { await target.Completion.ConfigureAwait(false); } catch { }
                    }
                }
            }
            var outputBlock = gen?.OutputBlock ?? _outputBlock;
            if (outputBlock != null)
            {
                try { await outputBlock.Completion.ConfigureAwait(false); } catch { }
            }
        }

        private Task ProcessEventSingleAsync(
            KeyValuePair<int, IStreamEvent> r,
            BoundedOutputSource outputBlock,
            MultipleInputTarget<IStreamEvent>[] capturedTargets,
            bool[] targetSentDataSinceLastWatermark,
            CancellationToken ct,
            int generationId)
        {
            if (outputBlock.IsStopped)
            {
                if (r.Value is StreamMessage<T> dropped && dropped.Data is IRentable droppedRentable)
                {
                    droppedRentable.Return();
                }
                return Task.CompletedTask;
            }
            if (r.Value is StreamMessage<T> streamMessage)
            {
                targetSentDataSinceLastWatermark[r.Key] = true;
                var inputRentable = streamMessage.Data as IRentable;
                if (_pauseGate.IsPaused)
                {
                    return ProcessPausedReceiveSingleAsync(r.Key, streamMessage, inputRentable, outputBlock, ct);
                }
                IAsyncEnumerable<T> enumerator;
                try
                {
                    enumerator = OnRecieve(r.Key, streamMessage.Data, streamMessage.Time);
                }
                catch
                {
                    inputRentable?.Return();
                    throw;
                }
                return VertexOutput.EmitDataAsync(enumerator, outputBlock, inputRentable, _links.Count, streamMessage.Time, _pauseGate, ct);
            }
            if (r.Value is Watermark watermark)
            {
                return ProcessWatermarkSingleAsync(r.Key, watermark, outputBlock, generationId);
            }
            if (r.Value is ILockingEvent ev)
            {
#if DEBUG_WRITE
                allInput?.WriteLine($"Received locking event {ev.GetType().Name} from target {r.Key}");
                allInput?.Flush();
#endif
                Logger.ReceivedLockingEventOnTarget(Name, ev.GetType().Name, r.Key);
                if (TargetInCheckpoint(r.Key, ev, out var checkpoints))
                {
                    _lastSeenCheckpointEvents = checkpoints;
                    return ProcessCheckpointSingleAsync(ev, outputBlock, capturedTargets, checkpoints, generationId);
                }
                return Task.CompletedTask;
            }
            if (r.Value is LockingEventPrepare lockingEventPrepare)
            {
                return ProcessLockingEventPrepareSingleAsync(r.Key, lockingEventPrepare, outputBlock);
            }
            if (r.Value is TriggerEvent triggerEvent)
            {
                if (_pauseGate.IsPaused)
                {
                    return ProcessPausedTriggerSingleAsync(triggerEvent, outputBlock, ct);
                }
                var enumerator = OnTrigger(triggerEvent.Name, triggerEvent.State);
                return VertexOutput.EmitDataAsync(enumerator, outputBlock, null, _links.Count, _currentTime, _pauseGate, ct);
            }
            if (r.Value is InitialDataDoneEvent initialDataDone)
            {
                return ProcessInitialDataDoneSingleAsync(r.Key, initialDataDone, outputBlock, generationId);
            }
            throw new NotSupportedException();
        }

        private async Task ProcessPausedReceiveSingleAsync(
            int targetId,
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
                enumerator = OnRecieve(targetId, streamMessage.Data, streamMessage.Time);
            }
            catch
            {
                inputRentable?.Return();
                throw;
            }
            await VertexOutput.EmitDataAsync(enumerator, outputBlock, inputRentable, _links.Count, streamMessage.Time, _pauseGate, ct).ConfigureAwait(false);
        }

        private async Task ProcessPausedTriggerSingleAsync(
            TriggerEvent triggerEvent,
            BoundedOutputSource outputBlock,
            CancellationToken ct)
        {
            var pauseTask = _pauseGate.PauseTask;
            if (pauseTask != null)
            {
                await pauseTask.WaitAsync(ct).ConfigureAwait(false);
            }
            if (outputBlock.IsStopped)
            {
                return;
            }
            var enumerator = OnTrigger(triggerEvent.Name, triggerEvent.State);
            await VertexOutput.EmitDataAsync(enumerator, outputBlock, null, _links.Count, _currentTime, _pauseGate, ct).ConfigureAwait(false);
        }

        private async Task ProcessLockingEventPrepareSingleAsync(int targetId, LockingEventPrepare lockingEventPrepare, BoundedOutputSource outputBlock)
        {
            if (!TryPrepareLockingEvent(targetId, lockingEventPrepare))
            {
                return;
            }
            if (await VertexOutput.EmitManyCheckedAsync(OnLockingEventPrepare(), outputBlock, _links.Count, _currentTime).ConfigureAwait(false))
            {
                await VertexOutput.SendEventAsync(outputBlock, lockingEventPrepare).ConfigureAwait(false);
            }
        }

        private async Task ProcessInitialDataDoneSingleAsync(int targetId, InitialDataDoneEvent initialDataDoneEvent, BoundedOutputSource outputBlock, int generationId)
        {
            if (Volatile.Read(ref _generationId) != generationId)
            {
                return;
            }
            if (!TryResolveInitialDataDone(targetId, generationId, out bool emitInitialMarker, out var emittedWatermark, out bool watermarkChanged, out bool stale))
            {
                if (!stale && !_isInIteration)
                {
                    await VertexOutput.EmitManyCheckedAsync(OnInputWatermark(targetId), outputBlock, _links.Count, _currentTime).ConfigureAwait(false);
                }
                return;
            }
            if (emitInitialMarker)
            {
                if (!await VertexOutput.EmitManyCheckedAsync(OnInputWatermark(targetId), outputBlock, _links.Count, _currentTime).ConfigureAwait(false))
                {
                    return;
                }
                await VertexOutput.SendEventAsync(outputBlock, initialDataDoneEvent).ConfigureAwait(false);
                return;
            }
            if (watermarkChanged)
            {
                if (!await VertexOutput.EmitManyCheckedAsync(OnWatermark(emittedWatermark!), outputBlock, _links.Count, _currentTime).ConfigureAwait(false))
                {
                    return;
                }
                lock (_targetCheckpointLock)
                {
                    if (Volatile.Read(ref _generationId) != generationId)
                    {
                        return;
                    }
                    _previousWatermark = emittedWatermark;
                }
            }
            else if (!await VertexOutput.EmitManyCheckedAsync(OnInputWatermark(targetId), outputBlock, _links.Count, _currentTime).ConfigureAwait(false))
            {
                return;
            }
            await VertexOutput.SendEventAsync(outputBlock, emittedWatermark!).ConfigureAwait(false);
        }

        private bool TryResolveInitialDataDone(int targetId, int generationId, out bool emitInitialMarker, out Watermark? emittedWatermark, out bool watermarkChanged, out bool stale)
        {
            lock (_targetCheckpointLock)
            {
                emitInitialMarker = false;
                emittedWatermark = null;
                watermarkChanged = false;
                if (Volatile.Read(ref _generationId) != generationId)
                {
                    stale = true;
                    return false;
                }
                stale = false;
                Debug.Assert(_targetWatermarkNames != null, nameof(_targetWatermarkNames));
                Debug.Assert(_targetWatermarks != null, nameof(_targetWatermarks));
                Debug.Assert(_targetSentWatermark != null);
                Debug.Assert(_targetSentDataSinceLastWatermark != null);

                if (_initialWatermarkSent || _isInIteration)
                {
                    return false;
                }

                _targetSentWatermark[targetId] = true;

                for (int i = 0; i < _targetSentDataSinceLastWatermark.Length; i++)
                {
                    if (_targetSentDataSinceLastWatermark[i] && !_targetSentWatermark[i])
                    {
                        return false;
                    }
                }
                for (int i = 0; i < _targetSentDataSinceLastWatermark.Length; i++)
                {
                    _targetSentDataSinceLastWatermark[i] = false;
                    _targetSentWatermark[i] = false;
                }

                bool hasRecievedWatermark = false;
                for (int i = 0; i < _targetWatermarks.Length; i++)
                {
                    if (_targetWatermarks[i] != null)
                    {
                        hasRecievedWatermark = true;
                        break;
                    }
                }
                _initialWatermarkSent = true;
                emitInitialMarker = !hasRecievedWatermark || (_currentWatermark == null);
                if (!emitInitialMarker)
                {
                    emittedWatermark = _currentWatermark;
                    watermarkChanged = !emittedWatermark!.Equals(_previousWatermark);
                }
                return true;
            }
        }

        private async Task ProcessWatermarkSingleAsync(int targetId, Watermark watermark, BoundedOutputSource outputBlock, int generationId)
        {
            if (Volatile.Read(ref _generationId) != generationId)
            {
                return;
            }
            var newWatermark = UpdateWatermarkState(targetId, watermark, generationId, out var emittedWatermark, out bool watermarkChanged, out bool stale);
            if (stale)
            {
                return;
            }
            if (newWatermark != null && watermarkChanged)
            {
                if (!await VertexOutput.EmitManyCheckedAsync(OnWatermark(newWatermark), outputBlock, _links.Count, _currentTime).ConfigureAwait(false))
                {
                    return;
                }
                lock (_targetCheckpointLock)
                {
                    if (Volatile.Read(ref _generationId) != generationId)
                    {
                        return;
                    }
                    _previousWatermark = emittedWatermark;
                    _initialWatermarkSent = true;
                }
                await VertexOutput.SendEventAsync(outputBlock, emittedWatermark!).ConfigureAwait(false);
                return;
            }
            if (!_isInIteration)
            {
                await VertexOutput.EmitManyCheckedAsync(OnInputWatermark(targetId), outputBlock, _links.Count, _currentTime).ConfigureAwait(false);
            }
        }

        private async Task ProcessCheckpointSingleAsync(
            ILockingEvent checkpointEvent,
            BoundedOutputSource outputBlock,
            MultipleInputTarget<IStreamEvent>[] capturedTargets,
            ILockingEvent[]? checkpoints,
            int generationId)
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
            var transformedEvent = await HandleCheckpoint(checkpointEvent, checkpoints, generationId).ConfigureAwait(false);
            ReleaseCheckpoints(capturedTargets);
            await VertexOutput.SendEventAsync(outputBlock, transformedEvent).ConfigureAwait(false);
        }

        private bool TryPrepareLockingEvent(int targetId, LockingEventPrepare lockingEventPrepare)
        {
            Debug.Assert(_targetInCheckpoint != null);
            Debug.Assert(_targetLockingPrepare != null);
            Debug.Assert(_expectsLockingPrepare != null);
            _isInIteration = true;
            _targetLockingPrepare[targetId] = lockingEventPrepare.Id;
            if (lockingEventPrepare.IsInitEvent)
            {
                _expectsLockingPrepare[targetId] = true;
            }

            bool allInCheckpoint = true;
            for (int i = 0; i < _targetInCheckpoint.Length; i++)
            {
                if (_targetLockingPrepare[i] != null)
                {
                    continue;
                }
                if (_targetInCheckpoint[i] == null)
                {
                    allInCheckpoint = false;
                }
            }
            if (!allInCheckpoint)
            {
                lockingEventPrepare.OtherInputsNotInCheckpoint = true;
            }

            if (!lockingEventPrepare.IsInitEvent)
            {
                for (int i = 0; i < _targetLockingPrepare.Length; i++)
                {
                    if (_expectsLockingPrepare[i] && (_targetLockingPrepare[i] != lockingEventPrepare.Id))
                    {
                        return false;
                    }
                }
            }
            return true;
        }

        private Watermark? UpdateWatermarkState(int targetId, Watermark watermark, int generationId, out Watermark? emittedWatermark, out bool watermarkChanged, out bool stale)
        {
            lock (_targetCheckpointLock)
            {
                emittedWatermark = null;
                watermarkChanged = false;
                if (Volatile.Read(ref _generationId) != generationId)
                {
                    stale = true;
                    return null;
                }
                stale = false;
                Debug.Assert(_targetWatermarkNames != null, nameof(_targetWatermarkNames));
                Debug.Assert(_targetWatermarks != null, nameof(_targetWatermarks));
                Debug.Assert(_targetSentWatermark != null);
                Debug.Assert(_targetSentDataSinceLastWatermark != null);

#if DEBUG_WRITE
                allInput?.WriteLine($"Watermark: {JsonSerializer.Serialize(watermark)} from target {targetId}");
                allInput?.Flush();
#endif

                if (_currentWatermark == null)
                {
                    _currentWatermark = new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty, watermark.StartTime)
                    {
                        SourceOperatorId = watermark.SourceOperatorId
                    };
                    _previousWatermark = _currentWatermark;
                }
                _targetSentWatermark[targetId] = true;
                _targetWatermarks[targetId] = watermark;

                var currentDict = _currentWatermark.Watermarks;
                foreach (var kv in watermark.Watermarks)
                {
                    AbstractWatermarkValue? watermarkValue = kv.Value;
                    for (int i = 0; i < _targetWatermarkNames.Length; i++)
                    {
                        if (_targetWatermarkNames[i].Contains(kv.Key))
                        {
                            if (_targetWatermarks[i] != null &&
                                _targetWatermarks[i].Watermarks.TryGetValue(kv.Key, out var otherTargetOffset))
                            {
                                watermarkValue = AbstractWatermarkValue.Min(watermarkValue, otherTargetOffset);
                            }
                            else
                            {
                                watermarkValue = null;
                            }
                        }
                    }
                    if (watermarkValue != null)
                    {
                        currentDict = currentDict.SetItem(kv.Key, watermarkValue);
                    }
                }
                var newWatermark = new Watermark(currentDict, watermark.StartTime)
                {
                    SourceOperatorId = watermark.SourceOperatorId
                };

                if (!newWatermark.Equals(_currentWatermark))
                {
                    _currentWatermark = newWatermark;
                }

                if (!_isInIteration)
                {
                    for (int i = 0; i < _targetSentDataSinceLastWatermark.Length; i++)
                    {
                        if (_targetSentDataSinceLastWatermark[i] && !_targetSentWatermark[i])
                        {
#if DEBUG_WRITE
                            allInput?.WriteLine($"Not sending watermark because target {i} has sent data but not watermark since last watermark");
                            allInput?.Flush();
#endif
                            return null;
                        }
                    }
                    for (int i = 0; i < _targetSentDataSinceLastWatermark.Length; i++)
                    {
                        _targetSentDataSinceLastWatermark[i] = false;
                        _targetSentWatermark[i] = false;
                    }
                }
                emittedWatermark = _currentWatermark;
                watermarkChanged = !emittedWatermark.Equals(_previousWatermark);
                return newWatermark;
            }
        }

        private IAsyncEnumerable<IStreamEvent> HandleLockingEventPrepare(int targetId, LockingEventPrepare lockingEventPrepare)
        {
            if (!TryPrepareLockingEvent(targetId, lockingEventPrepare))
            {
                return EmptyAsyncEnumerable<IStreamEvent>.Instance;
            }
            return FlushAndForwardPrepare(lockingEventPrepare);
        }

        private async IAsyncEnumerable<IStreamEvent> FlushAndForwardPrepare(LockingEventPrepare lockingEventPrepare)
        {
            await foreach (var e in OnLockingEventPrepare())
            {
                if (e is IRentable rentable)
                {
                    rentable.Rent(_links.Count);
                }
                yield return new StreamMessage<T>(e, _currentTime);
            }
            yield return lockingEventPrepare;
        }

        protected virtual IAsyncEnumerable<T> OnLockingEventPrepare()
        {
            return EmptyAsyncEnumerable<T>.Instance;
        }

        private async IAsyncEnumerable<IStreamEvent> HandleInitialDataDoneEvent(int targetId, InitialDataDoneEvent initialDataDoneEvent, int generationId)
        {
            if (Volatile.Read(ref _generationId) != generationId)
            {
                yield break;
            }
            if (!TryResolveInitialDataDone(targetId, generationId, out bool emitInitialMarker, out var emittedWatermark, out bool watermarkChanged, out bool stale))
            {
                if (!stale && !_isInIteration)
                {
                    await foreach (var e in OnInputWatermark(targetId))
                    {
                        if (e is IRentable rentable)
                        {
                            rentable.Rent(_links.Count);
                        }
                        yield return new StreamMessage<T>(e, _currentTime);
                    }
                }
                yield break;
            }
            if (emitInitialMarker)
            {
                await foreach (var e in OnInputWatermark(targetId))
                {
                    if (e is IRentable rentable)
                    {
                        rentable.Rent(_links.Count);
                    }
                    yield return new StreamMessage<T>(e, _currentTime);
                }
                // If no watermark was sent, send an empty one
                yield return initialDataDoneEvent;
                yield break;
            }

            if (watermarkChanged)
            {
                await foreach (var e in OnWatermark(emittedWatermark!))
                {
                    if (e is IRentable rentable)
                    {
                        rentable.Rent(_links.Count);
                    }
                    yield return new StreamMessage<T>(e, _currentTime);
                }
                lock (_targetCheckpointLock)
                {
                    if (Volatile.Read(ref _generationId) != generationId)
                    {
                        yield break;
                    }
                    _previousWatermark = emittedWatermark;
                }
            }
            else
            {
                await foreach (var e in OnInputWatermark(targetId))
                {
                    if (e is IRentable rentable)
                    {
                        rentable.Rent(_links.Count);
                    }
                    yield return new StreamMessage<T>(e, _currentTime);
                }
            }

            yield return emittedWatermark!;
        }

        private async IAsyncEnumerable<IStreamEvent> HandleWatermark(int targetId, Watermark watermark, int generationId)
        {
            if (Volatile.Read(ref _generationId) != generationId)
            {
                yield break;
            }
            var newWatermark = UpdateWatermarkState(targetId, watermark, generationId, out var emittedWatermark, out bool watermarkChanged, out bool stale);
            if (stale)
            {
                yield break;
            }
            // Only emit watermark when values changed
            if (newWatermark != null && watermarkChanged)
            {
                await foreach (var e in OnWatermark(newWatermark))
                {
                    if (e is IRentable rentable)
                    {
                        rentable.Rent(_links.Count);
                    }
                    yield return new StreamMessage<T>(e, _currentTime);
                }
                lock (_targetCheckpointLock)
                {
                    if (Volatile.Read(ref _generationId) != generationId)
                    {
                        yield break;
                    }
                    _previousWatermark = emittedWatermark;
                    _initialWatermarkSent = true;
                }
                yield return emittedWatermark!;
                yield break;
            }
            if (!_isInIteration)
            {
                await foreach (var e in OnInputWatermark(targetId))
                {
                    if (e is IRentable rentable)
                    {
                        rentable.Rent(_links.Count);
                    }
                    yield return new StreamMessage<T>(e, _currentTime);
                }
            }
        }

        protected virtual IAsyncEnumerable<T> OnWatermark(Watermark watermark)
        {
            return EmptyAsyncEnumerable<T>.Instance;
        }

        /// <summary>Flushes a single input on its watermark or initial-data marker without forwarding watermarks early.</summary>
        protected virtual IAsyncEnumerable<T> OnInputWatermark(int targetId)
        {
            return EmptyAsyncEnumerable<T>.Instance;
        }

        /// <summary>
        /// Flush data before the aligned checkpoint event is forwarded, not called in parallel mode
        /// </summary>
        protected virtual IAsyncEnumerable<T> OnCheckpointFlush()
        {
            return EmptyAsyncEnumerable<T>.Instance;
        }

        private async Task<ILockingEvent> HandleCheckpoint(ILockingEvent lockingEvent, ILockingEvent[]? checkpoints, int generationId)
        {
            if (Volatile.Read(ref _generationId) != generationId)
            {
                return lockingEvent;
            }
            Debug.Assert(_targetLockingPrepare != null);
            // Reset all targets that was in the locking prepare state
            for (int i = 0; i < _targetLockingPrepare.Length; i++)
            {
                _targetLockingPrepare[i] = default;
            }

            if (lockingEvent is ICheckpointEvent checkpointEvent)
            {
                _currentTime = checkpointEvent.NewTime;
                await OnCheckpoint();
                _lastSeenCheckpointEvents = null;
                return checkpointEvent;
            }
            if (lockingEvent is InitWatermarksEvent initWatermarksEvent)
            {
                var seenEvents = checkpoints ?? _lastSeenCheckpointEvents;
                Debug.Assert(seenEvents != null, nameof(_lastSeenCheckpointEvents));

                HashSet<string> uniqueNames = new HashSet<string>();
                List<IReadOnlySet<string>> targetsWatermarks = new List<IReadOnlySet<string>>();
                foreach (var e in seenEvents)
                {
                    if (e is InitWatermarksEvent previous)
                    {
                        foreach (var name in previous.WatermarkNames)
                        {
                            uniqueNames.Add(name);
                        }
                        initWatermarksEvent = initWatermarksEvent.AddWatermarkNames(previous.WatermarkNames);
                        targetsWatermarks.Add(previous.WatermarkNames);
                    }
                    else
                    {
                        targetsWatermarks.Add(new HashSet<string>());
                    }
                }
                lock (_targetCheckpointLock)
                {
                    if (Volatile.Read(ref _generationId) != generationId)
                    {
                        return initWatermarksEvent;
                    }
                    _targetWatermarkNames = targetsWatermarks.ToArray();
                    _currentWatermark = new Watermark(uniqueNames.Select(x => new KeyValuePair<string, AbstractWatermarkValue>(x, null!)).ToImmutableDictionary(), DateTimeOffset.UtcNow);
                }


                return initWatermarksEvent;
            }
            return lockingEvent;
        }

        private static void ReleaseCheckpoints(MultipleInputTarget<IStreamEvent>[] targets)
        {
            for (int i = 0; i < targets.Length; i++)
            {
                targets[i]?.ReleaseCheckpoint();
            }
        }

        private IAsyncEnumerable<IStreamEvent> Passthrough(IStreamEvent streamEvent)
        {
            return new SingleAsyncEnumerable<IStreamEvent>(streamEvent);
        }

        private IAsyncEnumerable<IStreamEvent> Empty()
        {
            return EmptyAsyncEnumerable<IStreamEvent>.Instance;
        }

        /// <summary>
        /// Handles custom logic executed when the operator processes a queued trigger event.
        /// </summary>
        /// <param name="name">The name identifier distinguishing the associated trigger execution.</param>
        /// <param name="state">Associated state.</param>
        /// <returns>Asynchronous stream of response data payloads generated autonomously by the trigger.</returns>
        public virtual IAsyncEnumerable<T> OnTrigger(string name, object? state)
        {
            return EmptyAsyncEnumerable<T>.Instance;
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

        private bool TargetInCheckpoint(int targetId, ILockingEvent checkpointEvent, out ILockingEvent[]? checkpoints)
        {
            lock (_targetCheckpointLock)
            {
                Debug.Assert(_targetInCheckpoint != null, nameof(_targetInCheckpoint));
                Logger.TargetInCheckpoint(targetId, StreamName, Name);
                _targetInCheckpoint[targetId] = checkpointEvent;

                bool allInCheckpoint = true;

                for (int i = 0; i < _targetInCheckpoint.Length; i++)
                {
                    if (_targetInCheckpoint[i] == null)
                    {
                        allInCheckpoint = false;
                        break;
                    }
                }

                if (allInCheckpoint)
                {
                    Logger.CheckpointInOperator(StreamName, Name);

                    for (int i = 0; i < _targetInCheckpoint.Length; i++)
                    {
                        if (_targetInCheckpoint[i]!.GetType() != checkpointEvent.GetType())
                        {
                            // The aligned locking events have different types, the inputs have
                            // received different amounts of locking events and every alignment
                            // from here on pairs unrelated events, which corrupts checkpoint
                            // consistency between the inputs.
                            Logger.LogError(
                                "Operator {operatorId} aligned locking events of different types, target {targetId} has {targetEventType} while target {completingTargetId} has {completingEventType}. The inputs have diverged in locking event counts.",
                                Name, i, _targetInCheckpoint[i]!.GetType().Name, targetId, checkpointEvent.GetType().Name);
                        }
                    }

                    // Create a new array here, have already checked that noone is null in the array
#pragma warning disable CS8619 // Nullability of reference types in value doesn't match target type.
                    checkpoints = _targetInCheckpoint.ToArray();
#pragma warning restore CS8619 // Nullability of reference types in value doesn't match target type.
                    // Reset
                    for (int i = 0; i < _targetInCheckpoint.Length; i++)
                    {
                        _targetInCheckpoint[i] = null;
                    }
                    return true;
                }
                checkpoints = null;
                return false;
            }
        }

        /// <summary>
        /// Executed when an actual checkpoint boundary occurs. Derived classes can clear state or commit offsets.
        /// </summary>
        public abstract Task OnCheckpoint();

        /// <summary>
        /// Subscribes to incoming payload data mapped to specific stream branches allowing the operator to parse multiplexed elements efficiently.
        /// </summary>
        /// <param name="targetId">The identifier reflecting which specific target/source yielded the event.</param>
        /// <param name="msg">The strongly-typed message payload received</param>
        /// <param name="time">The stream logical time when the message was generated.</param>
        /// <returns>An asynchronous stream of new outgoing payloads.</returns>
        public abstract IAsyncEnumerable<T> OnRecieve(int targetId, T msg, long time);

        /// <summary>
        /// Gets a task that represents the completion of the vertex processing block.
        /// </summary>
        public Task Completion => _generation?.GetCompletion() ?? _outputBlock?.Completion ?? _parallelSource?.Completion ?? _transformBlock?.Completion ?? throw new InvalidOperationException("Completion can only be fetched after create blocks method.");

        /// <summary>
        /// The input targets for the vertex
        /// </summary>
        public MultipleInputTargetHolder[] Targets => _targetHolders;

        /// <summary>
        /// Signals to the dataflow block that it should not process any new elements and complete its execution gracefully.
        /// </summary>
        public void Complete()
        {
            var gen = _generation;
            if (gen != null)
            {
                // Cancel before completing targets so ControlTargetLease.IsStoppingOrTerminal is true
                // before any target declines new control sends.
                VertexOutput.CancelSafe(gen.Cts);
                for (int i = 0; i < gen.Targets.Length; i++)
                {
                    gen.Targets[i]?.Complete();
                }
                gen.InputBlock.Complete();
                return;
            }

            Debug.Assert(_actionBlock != null || _transformBlock != null, nameof(_transformBlock));
            VertexOutput.CancelSafe(tokenSource);
            foreach (var target in _targetHolders)
            {
                target.Complete();
            }
            if (_actionBlock != null)
            {
                _actionBlock.Complete();
            }
            else
            {
                _transformBlock!.Complete();
            }
        }

        /// <summary>
        /// Consumes a message from this block. Mostly used via underlying TPL dataflow interfaces.
        /// </summary>
        public IStreamEvent? ConsumeMessage(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target, out bool messageConsumed)
        {
            Debug.Assert(_sourceBlock != null, nameof(_sourceBlock));
            return _sourceBlock.ConsumeMessage(messageHeader, target, out messageConsumed);
        }

        Task IStreamVertexCancellation.CancelPendingOperations() =>
            VertexOutput.CancelPendingOperationsSafe(tokenSource);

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
        /// Releases a previously reserved message.
        /// </summary>
        public void ReleaseReservation(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target)
        {
            if (_parallelSource != null)
            {
                (_parallelSource as ISourceBlock<IStreamEvent>).ReleaseReservation(messageHeader, target);
                return;
            }
            Debug.Assert(_outputBlock != null, nameof(_outputBlock));
            _outputBlock.ReleaseReservation(messageHeader, target);
        }

        /// <summary>
        /// Reserves a message that is about to be consumed.
        /// </summary>
        public bool ReserveMessage(DataflowMessageHeader messageHeader, ITargetBlock<IStreamEvent> target)
        {
            Debug.Assert(_sourceBlock != null, nameof(_sourceBlock));
            return (_sourceBlock as ISourceBlock<IStreamEvent>).ReserveMessage(messageHeader, target);
        }

        /// <summary>
        /// Asynchronously initializes the vertex, wiring up metrics, dependencies, and persistent state retrieval.
        /// </summary>
        /// <param name="name">The name assigned to the vertex.</param>
        /// <param name="restoreTime">The time representing the last known good state to restore from.</param>
        /// <param name="newTime">The new logical stream execution time.</param>
        /// <param name="vertexHandler">The handler containing stream environment references like state client and metrics.</param>
        /// <param name="streamVersionInformation">Configuration tracking the overall version of stream changes.</param>
        public Task Initialize(string name, long restoreTime, long newTime, IVertexHandler vertexHandler, StreamVersionInformation? streamVersionInformation)
        {
            _memoryAllocator = vertexHandler.MemoryManager;
            _name = name;
            _streamName = vertexHandler.StreamName;
            _metrics = vertexHandler.Metrics;
            _logger = vertexHandler.LoggerFactory.CreateLogger(DisplayName);
            _streamVersion = streamVersionInformation;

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


#if DEBUG_WRITE
            // Debug data
            if (allInput != null)
            {
                allInput.WriteLine("Restart");
            }
            else
            {
                if (!Directory.Exists("debugwrite"))
                {
                    Directory.CreateDirectory("debugwrite");
                }
                // Closed on dispose, a recovering stream appends
                allInput = new StreamWriter($"debugwrite/{StreamName}-{Name}.vertex.txt", append: _debugFileOpened);
                if (_debugFileOpened)
                {
                    allInput.WriteLine("Restart");
                }
                _debugFileOpened = true;
            }
#endif

            return InitializeOrRestore(vertexHandler.StateClient);
        }

        protected void SetHealth(bool healthy)
        {
            _isHealthy = healthy;
        }

        protected abstract Task InitializeOrRestore(IStateManagerClient stateManagerClient);

        /// <summary>
        /// Requests the operator to compact its persistent storage.
        /// </summary>
        public abstract Task Compact();

        /// <summary>
        /// Enqueues an execution trigger.
        /// </summary>
        /// <param name="triggerEvent">The event data concerning the trigger schedule and state.</param>
        public async Task QueueTrigger(TriggerEvent triggerEvent)
        {
            // Trigger injection routes through any open input target so it stays checkpoint-gated
            // even after input 0 has completed independently.
            for (int i = 0; i < _targetHolders.Length; i++)
            {
                var target = _targetHolders[i].CurrentTarget;
                if (target == null || target.Completion.IsCompleted)
                {
                    continue;
                }
                if (await target.SendAsync(triggerEvent).ConfigureAwait(false))
                {
                    return;
                }
            }
        }

        /// <summary>
        /// Disposes internal async resources asynchronously.
        /// </summary>
        public virtual async ValueTask DisposeAsync()
        {
            var gen = Interlocked.Exchange(ref _generation, null);
            var cts = Interlocked.Exchange(ref tokenSource, null);
            (gen?.OutputBlock ?? _outputBlock)?.Abandon();
            VertexOutput.CancelAndDisposeSafe(gen?.Cts ?? cts);
            if (gen != null)
            {
                for (int i = 0; i < gen.Targets.Length; i++)
                {
                    gen.Targets[i]?.Complete();
                }
                for (int i = 0; i < gen.Targets.Length; i++)
                {
                    var target = gen.Targets[i];
                    if (target != null)
                    {
                        try { await target.Completion.ConfigureAwait(false); } catch { }
                    }
                }
            }
#if DEBUG_WRITE
            allInput?.Dispose();
            allInput = null;
#endif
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
            InitializeBlock();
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

            foreach (var target in Targets)
            {
                target.Setup(operatorName);
            }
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
