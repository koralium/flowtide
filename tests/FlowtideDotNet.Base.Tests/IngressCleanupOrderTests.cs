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
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

[CollectionDefinition("Ingress cleanup order", DisableParallelization = true)]
public class IngressCleanupOrderCollection { }

[Collection("Ingress cleanup order")]
public class IngressCleanupOrderTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task CompletionWaitsForBlockedCleanup()
    {
        using var handler = new Handler();
        var source = new Source();
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);
        var entered = Gate();
        var release = Gate();
        var worker = source.Work(async output =>
        {
            entered.TrySetResult();
            await release.Task;
        });
        Task? completion = null;
        try
        {
            await entered.Task.WaitAsync(Timeout);
            await Task.Run(() =>
            {
                lock (Field<object>(source, "_stateLock"))
                {
                    source.Complete();
                    release.TrySetResult();
                    Assert.True(worker.Wait(Timeout));
                    Assert.True(Block(source).Completion.Wait(Timeout));
                    completion = source.Completion;
                    Assert.False(completion.IsCompleted, "Cleanup cannot remove its entries until this lock is released.");
                }
            });
            await completion!.WaitAsync(Timeout);
            await source.DisposeAsync();
            source.CreateBlock();
            await source.Initialize("source", 0, 2, handler, null);
            var executed = false;
            await source.Work(_ => { executed = true; return Task.CompletedTask; }).WaitAsync(Timeout);
            Assert.True(executed);
        }
        finally
        {
            release.TrySetResult();
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
        }
    }

    [Theory]
    [InlineData("fault")]
    [InlineData("stray-cancel")]
    [InlineData("stop-cancel")]
    public async Task CleanupPreservesOutcomeAndAllowsRestart(string outcome)
    {
        using var handler = new Handler();
        var source = new Source();
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);
        var entered = Gate();
        var release = Gate();
        var worker = source.Work(async output =>
        {
            entered.TrySetResult();
            await release.Task;
            if (outcome == "fault") throw new InvalidOperationException("worker fault");
            await Task.FromCanceled(outcome == "stop-cancel" ? output.CancellationToken : new CancellationToken(true));
        });
        try
        {
            await entered.Task.WaitAsync(Timeout);
            var completion = source.Completion;
            if (outcome == "stop-cancel") source.Complete();
            release.TrySetResult();
            await Assert.ThrowsAnyAsync<Exception>(() => completion.WaitAsync(Timeout));
            Assert.True(completion.IsCompleted);
            Assert.Equal(outcome == "stop-cancel", completion.IsCanceled);
            Assert.Equal(outcome != "stop-cancel", completion.IsFaulted);
            await source.DisposeAsync();
            source.CreateBlock();
            await source.Initialize("source", 0, 2, handler, null);
            var executed = false;
            await source.Work(_ => { executed = true; return Task.CompletedTask; }).WaitAsync(Timeout);
            Assert.True(executed);
        }
        finally
        {
            release.TrySetResult();
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
        }
    }

    [Fact]
    public async Task DiagnosticFailureCannotLeaveCompletedWorkRegistered()
    {
        using var handler = new Handler { LoggerFactory = new ThrowingLoggerFactory() };
        var source = new Source();
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);
        var entered = Gate();
        var release = Gate();
        var worker = source.Work(async output =>
        {
            entered.TrySetResult();
            await release.Task;
            await Task.FromCanceled(new CancellationToken(true));
        });
        try
        {
            await entered.Task.WaitAsync(Timeout);
            Task cleanup;
            lock (Field<object>(source, "_stateLock"))
            {
                cleanup = Assert.Single(Field<Dictionary<int, Task>>(source, "_taskCleanups")).Value;
            }
            release.TrySetResult();
            try { await cleanup.WaitAsync(Timeout); }
            catch (IOException) { }
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
            source.CreateBlock();
            await source.Initialize("source", 0, 2, handler, null);
        }
        finally
        {
            release.TrySetResult();
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
        }
    }

    private static TaskCompletionSource Gate() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static T Field<T>(Source source, string name) =>
        (T)typeof(IngressVertex<string>).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(source)!;
    private static BufferBlock<IStreamEvent> Block(Source source)
    {
        var state = Field<object>(source, "_ingressState");
        return (BufferBlock<IStreamEvent>)state.GetType().GetField("_block")!.GetValue(state)!;
    }
    private static async Task Drain(Source source)
    {
        try { await source.Completion.WaitAsync(Timeout); }
        catch (OperationCanceledException) { }
        catch (AggregateException) { }
        catch (InvalidOperationException) { }
        catch (IOException) { }
    }

    private sealed class Handler : IVertexHandler, IDisposable
    {
        public string OperatorId => "source";
        public string StreamName => "ingress-cleanup";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("ingress-cleanup"), new TagList(), () => "source");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory { get; init; } = NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
        public void Dispose() => Metrics.Dispose();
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
            if (formatter(state, exception).Contains("task was canceled without cancellation being requested"))
                throw new IOException("diagnostic sink failed");
        }
    }

    private sealed class Source() : IngressVertex<string>(new DataflowBlockOptions())
    {
        public Task Work(Func<IngressOutput<string>, Task> work) => RunTask((output, _) => work(output));
        public override string DisplayName => "cleanup source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }
}
