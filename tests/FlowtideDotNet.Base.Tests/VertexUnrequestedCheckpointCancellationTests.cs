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

public class VertexUnrequestedCheckpointCancellationTests
{
    [Theory]
    [InlineData(1)]
    public async Task UnrequestedCheckpointCancellationFaultsTheVertex(int maxDop)
    {
        var vertex = new CanceledCheckpointVertex(maxDop);
        vertex.Setup("review-a-round2", "op");
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
        try
        {
            Assert.True(await vertex.Targets[0].SendAsync(new Checkpoint(0, 1, 1)));
            Assert.True(await vertex.Targets[1].SendAsync(new Checkpoint(0, 1, 1)));
            await vertex.CheckpointEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // Both modes must apply CancellationFault's established stray-cancellation policy.
            var error = await Assert.ThrowsAsync<InvalidOperationException>(
                () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.IsAssignableFrom<OperationCanceledException>(error.InnerException);
            Assert.True(vertex.Completion.IsFaulted);
        }
        finally
        {
            vertex.Fault(new InvalidOperationException("cleanup"));
            await vertex.DisposeAsync();
        }
    }

    private sealed class CanceledCheckpointVertex : MultipleInputVertex<string>
    {
        public readonly TaskCompletionSource CheckpointEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public CanceledCheckpointVertex(int maxDop) : base(2, new ExecutionDataflowBlockOptions
        {
            MaxDegreeOfParallelism = maxDop,
            BoundedCapacity = 2
        }) { }
        public override string DisplayName => "review-a-canceled-checkpoint";
        public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => EmptyAsyncEnumerable<string>.Instance;
        public override Task OnCheckpoint()
        {
            CheckpointEntered.TrySetResult();
            return Task.FromCanceled(new CancellationToken(canceled: true));
        }
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class Handler : IVertexHandler
    {
        public string OperatorId => "op";
        public string StreamName => "review-a-round2";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("review-a-round2"), new TagList(), () => "test");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception = null, long? restoreVersion = default) => Task.CompletedTask;
    }
}
