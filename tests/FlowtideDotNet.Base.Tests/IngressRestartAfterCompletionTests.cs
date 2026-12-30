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

public class IngressRestartAfterCompletionTests
{
    [Fact]
    public async Task AnIngressInitializesAgainAsSoonAsItsCompletionIsDone()
    {
        var source = new Source();
        using var handler = new Handler();
        for (int run = 0; run < 2000; run++)
        {
            source.CreateBlock();
            // Throws when a finished task is still listed as running
            await source.Initialize("source", 0, 1, handler, null);
            for (int i = 0; i < 4; i++)
            {
                _ = source.Work();
            }
            source.Complete();
            try
            {
                await source.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch (OperationCanceledException)
            {
                // A task the stop cancelled, the completion is still done
            }
            await source.DisposeAsync();
        }
    }

    private sealed class Handler : IVertexHandler, IDisposable
    {
        public void Dispose() => Metrics.Dispose();
        public string OperatorId => "source";
        public string StreamName => "ingress-restart";
        public FlowtideMeter Metrics { get; } = new FlowtideMeter(new Meter("ingress-restart"), new TagList(), () => "source");
        IMeter IVertexHandler.Metrics => Metrics;
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
    }

    private sealed class Source() : IngressVertex<string>(new DataflowBlockOptions())
    {
        public Task Work() => RunTask((_, _) => Task.CompletedTask);
        public override string DisplayName => "empty source";
        protected override Task OnCheckpoint(long checkpointTime) => Task.CompletedTask;
        protected override Task SendInitial(IngressOutput<string> output) => Task.CompletedTask;
        protected override Task<IReadOnlySet<string>> GetWatermarkNames() => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>());
        protected override Task InitializeOrRestore(long restoreTime, IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task OnTrigger(string triggerName, object? state) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }
}
