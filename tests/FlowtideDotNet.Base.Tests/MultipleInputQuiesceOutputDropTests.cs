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
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

public class MultipleInputQuiesceOutputDropTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    private sealed class Handler : IVertexHandler
    {
        public string OperatorId => "op";
        public string StreamName => "stream";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("multi-input-round6"), new TagList(), () => "test");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception = null, long? restoreVersion = null) => Task.CompletedTask;
    }

    private sealed class BlockingReturnPayload : IRentable
    {
        private int _refCount;
        private int _underflows;
        public readonly TaskCompletionSource ReturnEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource AllowReturnExit = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int RefCount => Volatile.Read(ref _refCount);
        public bool HadUnderflow => Volatile.Read(ref _underflows) != 0;
        public void Rent(int count) => Interlocked.Add(ref _refCount, count);
        public void Return()
        {
            ReturnEntered.TrySetResult();
            AllowReturnExit.Task.GetAwaiter().GetResult();
            if (Interlocked.Decrement(ref _refCount) < 0)
            {
                Interlocked.Increment(ref _underflows);
            }
        }
    }

    private sealed class PostponingTarget : ITargetBlock<IStreamEvent>
    {
        public readonly TaskCompletionSource Offered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task Completion => Task.CompletedTask;
        public void Complete() { }
        public void Fault(Exception exception) { }
        public DataflowMessageStatus OfferMessage(DataflowMessageHeader messageHeader, IStreamEvent messageValue,
            ISourceBlock<IStreamEvent>? source, bool consumeToAccept)
        {
            Offered.TrySetResult();
            return DataflowMessageStatus.Postponed;
        }
    }

    private sealed class Vertex : MultipleInputVertex<BlockingReturnPayload>
    {
        private readonly BlockingReturnPayload _output;
        public Vertex(BlockingReturnPayload output)
            : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 }) => _output = output;
        public override string DisplayName => "round6-multi-output-drop";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<BlockingReturnPayload> OnRecieve(int targetId, BlockingReturnPayload msg, long time)
            => EmptyAsyncEnumerable<BlockingReturnPayload>.Instance;
        public override IAsyncEnumerable<BlockingReturnPayload> OnTrigger(string name, object? state)
            => new SingleAsyncEnumerable<BlockingReturnPayload>(_output);
    }

    private sealed class RoundVertex : MultipleInputRoundVertex<BlockingReturnPayload>
    {
        private readonly BlockingReturnPayload _output;
        public RoundVertex(BlockingReturnPayload output)
            : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 }) => _output = output;
        public override string DisplayName => "round6-round-output-drop";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<BlockingReturnPayload> OnRecieve(int targetId, BlockingReturnPayload msg, long time)
            => EmptyAsyncEnumerable<BlockingReturnPayload>.Instance;
        public override IAsyncEnumerable<BlockingReturnPayload> OnTrigger(string name, object? state)
            => new SingleAsyncEnumerable<BlockingReturnPayload>(_output);
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task QuiesceMustJoinOwnedOutputDropCleanup(bool useRound, bool fault)
    {
        var payload = new BlockingReturnPayload();
        IStreamVertex vertex = useRound ? new RoundVertex(payload) : new Vertex(payload);
        var source = (ISourceBlock<IStreamEvent>)vertex;
        var target = new PostponingTarget();
        var type = useRound ? typeof(MultipleInputRoundVertex<BlockingReturnPayload>) : typeof(MultipleInputVertex<BlockingReturnPayload>);
        Func<Exception?, ValueTask> quiesce = useRound
            ? ((RoundVertex)vertex).QuiesceCurrentForegroundAsync
            : ((Vertex)vertex).QuiesceCurrentForegroundAsync;
        vertex.Setup("stream", "op");
        source.LinkTo(target, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
        var output = (BoundedOutputSource)type.GetField("_outputBlock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
        Task? quiesceTask = null;
        bool finishedEarly = false;
        try
        {
            var input = useRound ? ((RoundVertex)vertex).Targets[0] : ((Vertex)vertex).Targets[0];
            Assert.True(await input.SendAsync(new TriggerEvent("produce", null)));
            // The outgoing payload is now buffered by the owned BoundedOutputSource;
            // the target postpones without reserving it, so cancellation may drop it.
            await target.Offered.Task.WaitAsync(Timeout);
            Assert.Equal(1, payload.RefCount);
            quiesceTask = quiesce(fault ? new InvalidOperationException("quiesce-output") : null).AsTask();
            await payload.ReturnEntered.Task.WaitAsync(Timeout);
            // Negative wait is bounded; the blocked Return is the actual precondition.
            finishedEarly = await Task.WhenAny(quiesceTask, Task.Delay(200)) == quiesceTask;
        }
        finally
        {
            payload.AllowReturnExit.TrySetResult();
            quiesceTask ??= quiesce(null).AsTask();
            await quiesceTask.WaitAsync(Timeout);
            try { await output.Completion.WaitAsync(Timeout); }
            catch (Exception ex) when (ex is not TimeoutException) { }
            await vertex.DisposeAsync().AsTask().WaitAsync(Timeout);
        }
        Assert.False(finishedEarly, "Quiesce returned while its owned output drop still held an outgoing rentable.");
        Assert.Equal(0, payload.RefCount);
        Assert.False(payload.HadUnderflow);
    }
}
