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
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

public class IngressStopCallbackTests
{
    [Fact]
    public async Task CompleteWithThrowingCancellationCallbackStillCompletesBlock()
    {
        using var handler = new Handler();
        var source = new Source();
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);

        var registered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = source.Run((output, _) =>
        {
            output.CancellationToken.Register(() => throw new InvalidOperationException("callback boom"));
            registered.TrySetResult();
            return Task.CompletedTask;
        });
        await registered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        try
        {
            source.Complete();
        }
        catch (AggregateException)
        {
            // Expected if Cancel() propagates the callback exception.
        }

        // The block is completed although the callback threw
        await source.Completion.WaitAsync(TimeSpan.FromSeconds(2));
        await source.DisposeAsync();
    }

    [Fact]
    public async Task CompleteWithCancellationCallbackAccessingCompletionDoesNotDeadlock()
    {
        using var handler = new Handler();
        var source = new Source();
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);

        var registered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _ = source.Run((output, _) =>
        {
            output.CancellationToken.Register(() =>
            {
                // Needs the vertex lock from another thread
                var fetched = Task.Run(() => { _ = source.Completion; }).Wait(TimeSpan.FromSeconds(2));
                if (!fetched)
                {
                    throw new TimeoutException("Deadlock: Completion blocked on _stateLock held across Cancel().");
                }
            });
            registered.TrySetResult();
            return Task.CompletedTask;
        });
        await registered.Task.WaitAsync(TimeSpan.FromSeconds(5));

        source.Complete();
        await source.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        await source.DisposeAsync();
    }

    [Fact]
    public async Task ThrowingLoggerInCleanupStillUnlistsFinishedTask()
    {
        using var handler = new Handler(new ThrowingLoggerFactory());
        var source = new Source();
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);

        // A task cancelled on its own makes the cleanup log
        _ = source.Run((_, _) => Task.FromCanceled(new CancellationToken(true)));

        var completion = source.Completion;
        try
        {
            await completion.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (Exception e) when (e is not TimeoutException)
        {
            // The task's fault or cancellation, not a hang
        }
        Assert.True(completion.IsCompleted);
        await source.DisposeAsync();

        // A failed log call still leaves the finished task unlisted
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);
        source.Complete();
        await source.Completion.WaitAsync(TimeSpan.FromSeconds(5));
        await source.DisposeAsync();
    }

    [Fact]
    public async Task FaultBeforeInitializeDoesNotThrowInBlockCompletionContinuation()
    {
        var scheduler = new HeldScheduler();
        var source = new Source();
        var create = Task.Factory.StartNew(source.CreateBlock, default, TaskCreationOptions.None, scheduler);
        await scheduler.RunNext();
        await create;

        // A fault before Initialize: the completion callback has no logger
        source.Fault(new InvalidOperationException("early abort"));
        await scheduler.RunNext();
        await source.DisposeAsync();
    }

    private sealed class HeldScheduler : TaskScheduler
    {
        private readonly ConcurrentQueue<Task> _tasks = new();
        private readonly SemaphoreSlim _queued = new(0);
        protected override IEnumerable<Task> GetScheduledTasks() => _tasks.ToArray();
        protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        protected override void QueueTask(Task task) { _tasks.Enqueue(task); _queued.Release(); }
        public async Task RunNext()
        {
            Assert.True(await _queued.WaitAsync(TimeSpan.FromSeconds(5)), "The expected continuation was not queued.");
            Assert.True(_tasks.TryDequeue(out var task));
            Assert.True(TryExecuteTask(task!));
            await task!;
        }
    }

    private sealed class ThrowingLoggerFactory : ILoggerFactory
    {
        public void AddProvider(ILoggerProvider provider) { }
        public ILogger CreateLogger(string categoryName) => new ThrowingLogger();
        public void Dispose() { }
    }

    private sealed class ThrowingLogger : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => throw new ObjectDisposedException("logger disposed");
    }

    private sealed class Handler : IVertexHandler, IDisposable
    {
        private readonly Meter _meter = new("ingress-cleanup-audit");
        public Handler(ILoggerFactory? loggerFactory = null)
        {
            LoggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
            Metrics = new FlowtideMeter(_meter, new TagList(), () => "source");
        }
        public string OperatorId => "source";
        public string StreamName => "ingress-cleanup-audit";
        public IMeter Metrics { get; }
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory { get; }
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
        public void Dispose() => _meter.Dispose();
    }

    private sealed class Source() : IngressVertex<string>(new DataflowBlockOptions())
    {
        public Task Run(Func<IngressOutput<string>, object?, Task> fn) => RunTask(fn);
        public override string DisplayName => "audit source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }
}
