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
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

public class IngressCompletionTaskPathsTests
{
    [Theory]
    [InlineData("finishes", false)]
    [InlineData("finishes", true)]
    [InlineData("throws", false)]
    [InlineData("throws", true)]
    [InlineData("starts another", false)]
    [InlineData("starts another", true)]
    public async Task AnIngressInitializesAgainAfterEveryTaskPath(string taskKind, bool stopByFault)
    {
        using var meter = new Meter("ingress-task-paths");
        var handler = new Handler(meter);
        var source = new Source();
        for (int run = 0; run < 500; run++)
        {
            source.CreateBlock();
            // Throws when a finished task is still listed as running
            await source.Initialize("source", 0, 1, handler, null);
            var started = new List<Task>();
            for (int i = 0; i < 4; i++)
            {
                started.Add(taskKind switch
                {
                    "finishes" => source.Work((_, _) => Task.CompletedTask),
                    "throws" => source.Work((_, _) => throw new InvalidOperationException("task failed")),
                    _ => source.Work((_, _) => { _ = source.Work((_, _) => Task.CompletedTask); return Task.CompletedTask; }),
                });
            }
            if (taskKind == "throws")
            {
                // Let a task fail before the stop cancels the rest
                await Task.WhenAny(started).ContinueWith(_ => { });
            }
            if (stopByFault)
            {
                source.Fault(new InvalidOperationException("stop"));
            }
            else
            {
                source.Complete();
            }
            var completion = source.Completion;
            await completion.WaitAsync(TimeSpan.FromSeconds(10)).ContinueWith(_ => { });
            Assert.True(completion.IsCompleted);
            await source.DisposeAsync();
        }
    }

    private sealed class Handler(Meter meter) : IVertexHandler
    {
        public string OperatorId => "source";
        public string StreamName => "ingress-task-paths";
        public IMeter Metrics { get; } = new FlowtideMeter(meter, new TagList(), () => "source");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
    }

    private sealed class Source() : IngressVertex<string>(new DataflowBlockOptions())
    {
        public Task Work(Func<IngressOutput<string>, object?, Task> work) => RunTask(work);
        public override string DisplayName => "task paths source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }
}
