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

using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Metrics.Internal;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Tracing;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

[Collection("Ingress cleanup order")]
public class IngressStopCancellationTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    // Run alone, with FeatureFlags=#DEBUG_WRITE#INGRESS_PUBLICATION_PROBE
#if INGRESS_PUBLICATION_PROBE
    [Fact]
    public async Task RestartPublishesOnlyInitializedStateToExistingGauges()
    {
        using var handler = new Handler();
        using var listener = new MeterListener();
        var existingGaugeIsLive = false;
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == "ingress-stop" && instrument.Name == "flowtide_backpressure")
                meterListener.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<float>((_, _, _, _) => existingGaugeIsLive = true);
        listener.Start();
        var source = new Source(new DataflowBlockOptions());
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);
        source.Complete();
        await Drain(source);
        await source.DisposeAsync();
        listener.RecordObservableInstruments();
        Assert.True(existingGaugeIsLive);

        var previousState = State(source);
        bool observedConstruction = false;
        bool exposedIncompleteState = false;
        using var construction = new ConstructionListener();
        construction.OnBlockCreated = () =>
        {
            observedConstruction = true;
            var state = State(source);
            if (!ReferenceEquals(previousState, state) && state.GetType().GetField("_block")!.GetValue(state) is null)
                exposedIncompleteState = true;
        };
        source.CreateBlock();
        construction.OnBlockCreated = null;
        try
        {
            Assert.True(observedConstruction, "Dataflow construction event was not observed.");
            Assert.False(exposedIncompleteState,
                "Existing live gauges can observe replacement state before its block is initialized.");
        }
        finally
        {
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
        }
    }
#endif

    [Fact]
    public async Task CancelledBlockRejectsWorkBeforeCompletionCallbackRuns()
    {
        using var tokenSource = new CancellationTokenSource();
        using var handler = new Handler();
        var source = new Source(new DataflowBlockOptions { CancellationToken = tokenSource.Token });
        var scheduler = new HeldScheduler();
        var create = Task.Factory.StartNew(source.CreateBlock, default, TaskCreationOptions.None, scheduler);
        await scheduler.RunNext();
        await create;
        await source.Initialize("source", 0, 1, handler, null);
        tokenSource.Cancel();
        try { await Block(source).Completion.WaitAsync(Timeout); }
        catch (OperationCanceledException) { }
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            var work = source.Work(_ => release.Task);
            Assert.Same(Task.CompletedTask, work);
        }
        finally
        {
            release.TrySetResult();
            await scheduler.RunNext();
            await Drain(source);
            await source.DisposeAsync();
        }
    }

    [Fact]
    public async Task ThrowingBlockDiagnosticStillCancelsWaitingWorker()
    {
        using var handler = new Handler(new ThrowingLoggerFactory());
        var source = new Source(new DataflowBlockOptions());
        var scheduler = new HeldScheduler();
        var create = Task.Factory.StartNew(source.CreateBlock, default, TaskCreationOptions.None, scheduler);
        await scheduler.RunNext();
        await create;
        await source.Initialize("source", 0, 1, handler, null);
        var entered = new TaskCompletionSource<CancellationToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = source.Work(async output =>
        {
            entered.SetResult(output.CancellationToken);
            await Task.Delay(System.Threading.Timeout.Infinite, output.CancellationToken);
        });
        var workerToken = await entered.Task.WaitAsync(Timeout);
        _ = source.Work(_ => Task.FromException(new InvalidOperationException("worker failed")));

        try
        {
            // The held callback has fully finished before checking cancellation.
            var callback = await scheduler.RunNext();
            _ = callback.Exception;
            Assert.True(workerToken.IsCancellationRequested,
                "A failed block diagnostic skipped sibling-worker cancellation.");
        }
        finally
        {
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task StopCancelsBeforeEndingTheBlock(bool stopByFault)
    {
        using var handler = new Handler();
        var source = new Source(new DataflowBlockOptions());
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);
        var block = Block(source);
        var observedCancellation = false;
        var blockAcceptedDuringCancellation = false;
        CancellationTokenRegistration registration = default;
        try
        {
            await source.Work(output =>
            {
                registration = output.CancellationToken.Register(() =>
                {
                    observedCancellation = output.CancellationToken.IsCancellationRequested;
                    // Probe admission without using the cancelled output token.
                    blockAcceptedDuringCancellation = block.Post(new StreamMessage<string>("probe", 1));
                    block.TryReceive(out _);
                });
                return Task.CompletedTask;
            }).WaitAsync(Timeout);

            if (stopByFault) source.Fault(new InvalidOperationException("stop"));
            else source.Complete();

            Assert.True(observedCancellation);
            Assert.True(blockAcceptedDuringCancellation,
                "The block ended before the explicit stop's cancellation callbacks ran.");
        }
        finally
        {
            registration.Dispose();
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
        }
    }

    private static BufferBlock<IStreamEvent> Block(Source source)
    {
        var state = State(source);
        return (BufferBlock<IStreamEvent>)state.GetType().GetField("_block")!.GetValue(state)!;
    }

    private static object State(Source source) =>
        typeof(IngressVertex<string>).GetField("_ingressState", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(source)!;

    private static async Task Drain(Source source)
    {
        try { await source.Completion.WaitAsync(Timeout); }
        catch (OperationCanceledException) { }
        catch (AggregateException) { }
        catch (InvalidOperationException) { }
    }

    private sealed class HeldScheduler : TaskScheduler
    {
        private readonly ConcurrentQueue<Task> _tasks = new();
        private readonly SemaphoreSlim _queued = new(0);
        protected override IEnumerable<Task> GetScheduledTasks() => _tasks.ToArray();
        protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        protected override void QueueTask(Task task) { _tasks.Enqueue(task); _queued.Release(); }
        public async Task<Task> RunNext()
        {
            Assert.True(await _queued.WaitAsync(Timeout), "The expected continuation was not queued.");
            Assert.True(_tasks.TryDequeue(out var task));
            Assert.True(TryExecuteTask(task!));
            return task!;
        }
    }

    private sealed class ConstructionListener : EventListener
    {
        public Action? OnBlockCreated { get; set; }
        protected override void OnEventSourceCreated(EventSource eventSource)
        {
            if (eventSource.Name == "System.Threading.Tasks.Dataflow.DataflowEventSource" &&
                eventSource.GetType().Assembly == typeof(BufferBlock<>).Assembly)
                EnableEvents(eventSource, EventLevel.Verbose);
        }
        protected override void OnEventWritten(EventWrittenEventArgs eventData)
        {
            if (eventData.EventName == "DataflowBlockCreated")
                OnBlockCreated?.Invoke();
        }
    }

    private sealed class ThrowingLoggerFactory : ILoggerFactory
    {
        public ILogger CreateLogger(string categoryName) => new ThrowingLogger();
        public void AddProvider(ILoggerProvider provider) { }
        public void Dispose() { }
    }

    private sealed class ThrowingLogger : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state,
            Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (formatter(state, exception) == "Block failure")
                throw new IOException("diagnostic sink failed");
        }
    }

    private sealed class Handler : IVertexHandler, IDisposable
    {
        public Handler(ILoggerFactory? loggerFactory = null) => LoggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
        public string OperatorId => "source";
        public string StreamName => "ingress-stop";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("ingress-stop"), new TagList(), () => "source");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory { get; }
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
        public void Dispose() => Metrics.Dispose();
    }

    private sealed class Source(DataflowBlockOptions options) : IngressVertex<string>(options)
    {
        public Task Work(Func<IngressOutput<string>, Task> work) => RunTask((output, _) => work(output));
        public override string DisplayName => "stop source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }
}
