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

[Collection("Ingress cleanup order")]
public class IngressTaskAdmissionTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Theory]
    [InlineData("before initialize")]
    [InlineData("after complete")]
    [InlineData("after fault")]
    public async Task WorkIsRejectedOutsideTheRunningState(string stage)
    {
        using var handler = new Handler();
        var source = new Source();
        source.CreateBlock();
        try
        {
            if (stage != "before initialize")
            {
                await source.Initialize("source", 0, 1, handler, null);
                if (stage == "after complete") source.Complete();
                else source.Fault(new InvalidOperationException("stop"));
            }
            var executed = false;
            var refused = source.Work(_ => { executed = true; return Task.CompletedTask; });
            Assert.Same(Task.CompletedTask, refused);
            await refused.WaitAsync(Timeout);
            Assert.False(executed);
        }
        finally
        {
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
        }
    }

    [Fact]
    public async Task WorkCanceledBeforeExecutionIsUnlistedBeforeRestart()
    {
        using var handler = new Handler();
        var source = new Source();
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);
        try
        {
            await ((IStreamVertexCancellation)source).CancelPendingOperations().WaitAsync(Timeout);
            var executed = false;
            Task worker;
            Task completion;
            lock (StateLock(source))
            {
                worker = source.Work(_ => { executed = true; return Task.CompletedTask; });
                source.Complete();
                completion = source.Completion;
            }
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => worker.WaitAsync(Timeout));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => completion.WaitAsync(Timeout));
            Assert.True(completion.IsCanceled);
            Assert.False(executed);
            await RestartAndProbe(source, handler);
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
    public async Task CompletionWaitsForAnAdmittedChild(bool stopByFault)
    {
        using var handler = new Handler();
        var source = new Source();
        source.CreateBlock();
        await source.Initialize("source", 0, 1, handler, null);
        var childEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseChild = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            var parent = source.Work(output =>
            {
                _ = source.Work(async _ =>
                {
                    childEntered.TrySetResult();
                    await releaseChild.Task;
                });
                return Task.CompletedTask;
            });
            await childEntered.Task.WaitAsync(Timeout);
            await parent.WaitAsync(Timeout);
            if (stopByFault) source.Fault(new InvalidOperationException("stop"));
            else source.Complete();
            var completion = source.Completion;
            Assert.False(completion.IsCompleted);
            releaseChild.TrySetResult();
            if (stopByFault)
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => completion.WaitAsync(Timeout));
                Assert.True(completion.IsFaulted);
            }
            else
            {
                await completion.WaitAsync(Timeout);
                Assert.True(completion.IsCompletedSuccessfully);
            }
            await RestartAndProbe(source, handler);
        }
        finally
        {
            releaseChild.TrySetResult();
            source.Complete();
            await Drain(source);
            await source.DisposeAsync();
        }
    }

    private static object StateLock(Source source) =>
        typeof(IngressVertex<string>).GetField("_stateLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(source)!;

    private static async Task RestartAndProbe(Source source, Handler handler)
    {
        await source.DisposeAsync();
        source.CreateBlock();
        await source.Initialize("source", 0, 2, handler, null);
        var executed = false;
        await source.Work(_ => { executed = true; return Task.CompletedTask; }).WaitAsync(Timeout);
        Assert.True(executed);
    }

    private static async Task Drain(Source source)
    {
        try { await source.Completion.WaitAsync(Timeout); }
        catch (OperationCanceledException) { }
        catch (InvalidOperationException) { }
    }

    private sealed class Handler : IVertexHandler, IDisposable
    {
        public string OperatorId => "source";
        public string StreamName => "ingress-admission";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("ingress-admission"), new TagList(), () => "source");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
        public void Dispose() => Metrics.Dispose();
    }

    private sealed class Source() : IngressVertex<string>(new DataflowBlockOptions())
    {
        public Task Work(Func<IngressOutput<string>, Task> work) => RunTask((output, _) => work(output));
        public override string DisplayName => "admission source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }
}
