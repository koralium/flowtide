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
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

// Regression tests for stray checkpoint cancellation.
// - the stock TransformManyBlock actors (parallel MultipleInputVertex, FixedPointVertex) still discard
//   accepted queued inputs on fault without returning their input rent;
// - a canceled parallel checkpoint completes the vertex instead of faulting it;
// - parallel vertex Completion finishes while operator code of the generation still runs.
public class VertexStrayCheckpointCancellationTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    // A cancellation the stream did not request must fault the vertex, as CancellationFault.Wrap does
    // in single-thread mode. In parallel mode ParallelSource.ProcessCheckpoint maps a canceled
    // checkpoint task to a graceful Complete(), so the vertex Completion (now the ParallelSource)
    // ends RanToCompletion while the checkpoint is never forwarded and the inputs stay gated.
    [Theory]
    [InlineData(1)]
    public async Task StrayCanceledCheckpoint_FaultsTheVertex(int maxDop)
    {
        var vertex = new StrayCancelCheckpointVertex(maxDop);
        await StartAsync(vertex);
        try
        {
            Assert.True(await vertex.Targets[0].SendAsync(new Checkpoint(0, 1, 1)).WaitAsync(Timeout));
            Assert.True(await vertex.Targets[1].SendAsync(new Checkpoint(0, 1, 1)).WaitAsync(Timeout));
            await vertex.Entered.Task.WaitAsync(Timeout);
            vertex.Release.TrySetResult();
            await Record.ExceptionAsync(() => vertex.Completion.WaitAsync(Timeout));
            Assert.True(vertex.Completion.IsFaulted, $"Completion was {vertex.Completion.Status}");
        }
        finally
        {
            vertex.Release.TrySetResult();
            await vertex.DisposeAsync();
        }
    }

    private static async Task StartAsync(IStreamVertex vertex)
    {
        vertex.Setup("review-b", "op");
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
    }

    private sealed class Payload : IRentable
    {
        public int Outstanding;
        public int Returns;
        public void Rent(int count) => Interlocked.Add(ref Outstanding, count);
        public void Return() { Interlocked.Decrement(ref Outstanding); Interlocked.Increment(ref Returns); }
    }

    private sealed class StrayCancelCheckpointVertex : MultipleInputVertex<Payload>
    {
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public StrayCancelCheckpointVertex(int maxDop) : base(2, new ExecutionDataflowBlockOptions
        { BoundedCapacity = 2, MaxDegreeOfParallelism = maxDop })
        {
        }

        public override string DisplayName => "review-b-stray-cancel-checkpoint";

        public override IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
            => EmptyAsyncEnumerable<Payload>.Instance;

        public override async Task OnCheckpoint()
        {
            Entered.TrySetResult();
            await Release.Task;
            // Not the vertex token: for example a client timeout surfacing as TaskCanceledException.
            throw new OperationCanceledException("stray cancellation in checkpoint");
        }

        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class Handler : IVertexHandler
    {
        public string OperatorId => "op";
        public string StreamName => "review-b";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("review-b"), new TagList(), () => "test");
        public IStateManagerClient StateClient => null!;
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception = null, long? restoreVersion = default) => Task.CompletedTask;
    }
}
