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

public class IngressCancelledBlockTaskTests
{
    [Fact]
    public async Task ATaskIsRefusedOnceTheBlockIsCancelled()
    {
        using var meter = new Meter("ingress-cancelled-block");
        var handler = new Handler(meter);
        using var blockCancel = new CancellationTokenSource();
        var source = new Source(new DataflowBlockOptions { CancellationToken = blockCancel.Token });
        var scheduler = new HeldScheduler();
        var create = Task.Factory.StartNew(source.CreateBlock, default, TaskCreationOptions.None, scheduler);
        await scheduler.RunNext();
        await create;
        await source.Initialize("source", 0, 1, handler, null);

        // The block ends, the callback closing the gate is held
        blockCancel.Cancel();
        await source.Completion.WaitAsync(TimeSpan.FromSeconds(10)).ContinueWith(_ => { });
        Assert.True(source.Completion.IsCompleted);

        var executed = false;
        await source.Run((_, _) => { executed = true; return Task.CompletedTask; }).WaitAsync(TimeSpan.FromSeconds(10));
        Assert.False(executed, "A task ran after the completion was reported done");
        Assert.True(source.Completion.IsCompleted);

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
            Assert.True(await _queued.WaitAsync(TimeSpan.FromSeconds(10)), "The expected continuation was not queued.");
            Assert.True(_tasks.TryDequeue(out var task));
            Assert.True(TryExecuteTask(task!));
            await task!;
        }
    }

    private sealed class Handler(Meter meter) : IVertexHandler
    {
        public string OperatorId => "source";
        public string StreamName => "ingress-cancelled-block";
        public IMeter Metrics { get; } = new FlowtideMeter(meter, new TagList(), () => "source");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
    }

    private sealed class Source(DataflowBlockOptions options) : IngressVertex<string>(options)
    {
        public Task Run(Func<IngressOutput<string>, object?, Task> fn) => RunTask(fn);
        public override string DisplayName => "cancelled block source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }
}
