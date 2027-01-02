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

public class VertexFaultPriorityAndRentTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task RecordedFaultSurvivesCanceledInput(bool viaVertex)
    {
        using var cts = new CancellationTokenSource();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var options = new ExecutionDataflowBlockOptions { CancellationToken = cts.Token };
        var input = new ActionBlock<int>(async _ => { entered.SetResult(); await release.Task; }, options);
        var output = new BoundedOutputSource(options, CancellationToken.None);
        VertexOutput.LinkCompletion(input, output);
        Assert.True(input.Post(1));
        await entered.Task.WaitAsync(Timeout);
        var error = new InvalidOperationException("recorded real fault");
        try
        {
            cts.Cancel();
            if (viaVertex) VertexOutput.FaultVertex(input, output, error);
            else output.Fault(error);
        }
        finally { release.TrySetResult(); }
        var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => output.Completion.WaitAsync(Timeout));
        Assert.Same(error, observed);
    }

    [Fact]
    public async Task FaultRecordedBeforeCancellationSurvivesCanceledInput()
    {
        using var cts = new CancellationTokenSource();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var options = new ExecutionDataflowBlockOptions { CancellationToken = cts.Token };
        var input = new ActionBlock<int>(async _ => { entered.SetResult(); await release.Task; }, options);
        var output = new BoundedOutputSource(options, CancellationToken.None);
        VertexOutput.LinkCompletion(input, output);
        Assert.True(input.Post(1));
        await entered.Task.WaitAsync(Timeout);
        var error = new InvalidOperationException("fault recorded before cancellation");
        try { output.RecordFault(error); cts.Cancel(); }
        finally { release.TrySetResult(); }
        var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => output.Completion.WaitAsync(Timeout));
        Assert.Same(error, observed);
    }

    [Fact]
    public async Task FaultedInputHolderReturnsAcceptedBufferedRent()
    {
        var target = new MultipleInputTarget<IStreamEvent>(0, new DataflowBlockOptions { BoundedCapacity = 1 });
        var payload = new Payload();
        payload.Rent(1);
        Assert.True(target.Post(new StreamMessage<Payload>(payload, 0)));
        ((IDataflowBlock)target).Fault(new InvalidOperationException("holder fault"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => target.Completion.WaitAsync(Timeout));
        Assert.Equal(0, payload.Outstanding);
        Assert.Equal(1, payload.Returns);
    }

    [Theory]
    [InlineData(1)]
    public async Task ReceiveEnumerationFailureReturnsInputRent(int maxDop)
    {
        var vertex = new ReceiveFailureVertex(maxDop);
        await Initialize(vertex);
        var payload = new Payload();
        payload.Rent(1);
        try
        {
            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<Payload>(payload, 0)).WaitAsync(Timeout));
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
            Assert.Same(vertex.Error, observed);
        }
        finally { await vertex.DisposeAsync(); }
        Assert.Equal(0, payload.Outstanding);
        Assert.Equal(1, payload.Returns);
    }

    [Theory]
    [InlineData(1)]
    public async Task PublicMultiInputFaultSurvivesItsOwnCancellation(int maxDop)
    {
        var vertex = new GatedVertex(maxDop, 2);
        await Initialize(vertex);
        var payload = new Payload();
        payload.Rent(1);
        Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<Payload>(payload, 0)));
        await vertex.Entered.Task.WaitAsync(Timeout);
        var error = new InvalidOperationException("public real fault");
        try { vertex.Fault(error); }
        finally { vertex.Release.TrySetResult(); }
        try
        {
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
            Assert.Same(error, observed);
        }
        finally { await vertex.DisposeAsync(); }
    }

    [Theory]
    [InlineData(1)]
    public async Task CheckpointCallbackFailureFaultsVertex(int maxDop)
    {
        var vertex = new CheckpointFailureVertex(maxDop);
        await Initialize(vertex);
        try
        {
            Assert.True(await vertex.Targets[0].SendAsync(new Checkpoint(0, 1, 1)).WaitAsync(Timeout));
            Assert.True(await vertex.Targets[1].SendAsync(new Checkpoint(0, 1, 1)).WaitAsync(Timeout));
            await vertex.Entered.Task.WaitAsync(Timeout);
            vertex.Release.TrySetResult();
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
            Assert.Same(vertex.Error, observed);
        }
        finally { vertex.Release.TrySetResult(); await vertex.DisposeAsync(); }
    }

    [Fact]
    public async Task FaultedActorReturnsAcceptedQueuedInputRent()
    {
        var vertex = new GatedVertex(1, 2);
        await Initialize(vertex);
        var active = new Payload();
        var queued = new Payload();
        active.Rent(1);
        queued.Rent(1);
        Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<Payload>(active, 0)));
        await vertex.Entered.Task.WaitAsync(Timeout);
        // Post directly to the real actor to deterministically transfer queue ownership.
        var actor = (DropAwareActionBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputVertex<Payload>)
            .GetField("_actionBlock", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
            .GetValue(vertex)!;
        Assert.True(actor.Post(new KeyValuePair<int, IStreamEvent>(0, new StreamMessage<Payload>(queued, 0))));
        try
        {
            vertex.Targets[1].Fault(new InvalidOperationException("other input fault"));
            await Assert.ThrowsAnyAsync<Exception>(() => vertex.Targets[1].Completion.WaitAsync(Timeout));
            // Explicitly faulting the actor also makes the ownership repro independent
            // of the holder's fault-continuation scheduling.
            ((IDataflowBlock)actor).Fault(new InvalidOperationException("actor fault"));
        }
        finally { vertex.Release.TrySetResult(); }
        try
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => actor.Completion.WaitAsync(Timeout));
            Assert.Equal(0, queued.Outstanding);
            Assert.Equal(1, queued.Returns);
        }
        finally { await vertex.DisposeAsync(); }
    }

    private sealed class Payload : IRentable
    {
        public int Outstanding;
        public int Returns;
        public void Rent(int count) => Interlocked.Add(ref Outstanding, count);
        public void Return() { Interlocked.Decrement(ref Outstanding); Interlocked.Increment(ref Returns); }
    }

    private sealed class GatedVertex : MultipleInputVertex<Payload>
    {
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public GatedVertex(int maxDop, int capacity) : base(2, new ExecutionDataflowBlockOptions
        { BoundedCapacity = capacity, MaxDegreeOfParallelism = maxDop }) { }
        public override string DisplayName => "review-a-gated";
        public override async IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
        { Entered.TrySetResult(); await Release.Task; yield break; }
        public override Task OnCheckpoint() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class CheckpointFailureVertex : MultipleInputVertex<Payload>
    {
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly InvalidOperationException Error = new("checkpoint real fault");
        public CheckpointFailureVertex(int maxDop) : base(2, new ExecutionDataflowBlockOptions
        { BoundedCapacity = 2, MaxDegreeOfParallelism = maxDop }) { }
        public override string DisplayName => "review-a-checkpoint";
        public override IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
            => EmptyAsyncEnumerable<Payload>.Instance;
        public override async Task OnCheckpoint()
        { Entered.TrySetResult(); await Release.Task; throw Error; }
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class ReceiveFailureVertex : MultipleInputVertex<Payload>
    {
        public readonly InvalidOperationException Error = new("receive enumeration fault");
        public ReceiveFailureVertex(int maxDop) : base(2, new ExecutionDataflowBlockOptions
        { BoundedCapacity = 2, MaxDegreeOfParallelism = maxDop }) { }
        public override string DisplayName => "review-a-receive";
        public override async IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
        { await Task.FromException(Error); yield break; }
        public override Task OnCheckpoint() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private static async Task Initialize(IStreamVertex vertex)
    {
        vertex.Setup("review-a", "op");
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
    }

    private sealed class Handler : IVertexHandler
    {
        public string OperatorId => "op";
        public string StreamName => "review-a";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("review-a"), new TagList(), () => "test");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception = null, long? restoreVersion = default) => Task.CompletedTask;
    }
}
