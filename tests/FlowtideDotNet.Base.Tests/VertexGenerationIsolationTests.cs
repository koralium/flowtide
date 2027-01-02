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

public class VertexGenerationIsolationTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    private sealed class Handler : IVertexHandler
    {
        public string OperatorId => "op";
        public string StreamName => "stream";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("generation-round4"), new TagList(), () => "test");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception = null, long? restoreVersion = null) => Task.CompletedTask;
    }

    private sealed class Vertex : MultipleInputVertex<string>
    {
        public Vertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 8, MaxDegreeOfParallelism = 1 }) { }
        public override string DisplayName => "generation-round4";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => EmptyAsyncEnumerable<string>.Instance;
        public override IAsyncEnumerable<string> OnTrigger(string name, object? state) => new SingleAsyncEnumerable<string>(name);
    }

    private sealed class RoundVertex : MultipleInputRoundVertex<string>
    {
        public RoundVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 8, MaxDegreeOfParallelism = 1 }) { }
        public override string DisplayName => "generation-round4-round";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => EmptyAsyncEnumerable<string>.Instance;
        public override IAsyncEnumerable<string> OnTrigger(string name, object? state) => new SingleAsyncEnumerable<string>(name);
    }

    private sealed class GatedRoundCostVertex : MultipleInputRoundVertex<string>
    {
        public readonly TaskCompletionSource OldCostEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly ManualResetEventSlim ReleaseOldCost = new();
        public readonly TaskCompletionSource SuccessorHeld = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource ReleaseSuccessor = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly System.Collections.Concurrent.ConcurrentQueue<string> Received = new();
        public GatedRoundCostVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 8, MaxDegreeOfParallelism = 1 }) { }
        protected override int MaxRoundMessages => 8;
        protected override long RoundCost(string message)
        {
            if (message == "old")
            {
                OldCostEntered.TrySetResult();
                ReleaseOldCost.Wait();
            }
            return 1;
        }
        public override string DisplayName => "generation-round4-cost";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time)
        {
            Received.Enqueue(msg);
            return new SingleAsyncEnumerable<string>(msg);
        }
        public override async IAsyncEnumerable<string> OnTrigger(string name, object? state)
        {
            if (name == "hold")
            {
                SuccessorHeld.TrySetResult();
                await ReleaseSuccessor.Task;
                yield break;
            }
            yield return name;
        }
    }

    [Fact]
    public async Task SupersededRoundCostMustNotConsumeSuccessorFunnelData()
    {
        var vertex = new GatedRoundCostVertex();
        var collector = new BufferBlock<IStreamEvent>();
        vertex.Setup("stream", "op");
        vertex.LinkTo(collector, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
        var oldActor = vertex.CurrentForegroundLifetime.ActorCompletion;
        try
        {
            Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<string>("old", 1)));
            await vertex.OldCostEntered.Task.WaitAsync(Timeout);
            vertex.CreateBlock();
            vertex.Link();
            Assert.True(await vertex.Targets[0].SendAsync(new TriggerEvent("hold", null)));
            await vertex.SuccessorHeld.Task.WaitAsync(Timeout);

            var successorFunnel = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<string>)
                .GetField("_funnel", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
            // The new actor is held in its trigger, so this accepted data belongs to its funnel.
            Assert.True(successorFunnel.Post(new(0, new StreamMessage<string>("successor", 1))));
            Assert.Equal(1, successorFunnel.Count);
            vertex.ReleaseOldCost.Set();
            try { await oldActor.WaitAsync(Timeout); } catch (OperationCanceledException) { }
            vertex.ReleaseSuccessor.TrySetResult();
            Assert.True(successorFunnel.Post(new(0, new TriggerEvent("barrier", null))));
            var first = Assert.IsType<StreamMessage<string>>(await collector.ReceiveAsync(Timeout));
            if (first.Data == "successor")
            {
                Assert.Equal("barrier", Assert.IsType<StreamMessage<string>>(await collector.ReceiveAsync(Timeout)).Data);
            }
            else
            {
                Assert.Equal("barrier", first.Data);
            }
            Assert.Contains("successor", vertex.Received);
        }
        finally
        {
            vertex.ReleaseOldCost.Set();
            vertex.ReleaseSuccessor.TrySetResult();
            vertex.Fault(new InvalidOperationException("cleanup"));
            try { await vertex.Completion.WaitAsync(Timeout); } catch { }
            try { await oldActor.WaitAsync(Timeout); } catch { }
            await vertex.DisposeAsync();
            vertex.ReleaseOldCost.Dispose();
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SupersededWatermarkWaitingForStateLockMustNotSuppressSuccessorInitialDataDone(bool useRound)
    {
        IStreamVertex vertex = useRound ? new RoundVertex() : new Vertex();
        var source = (ISourceBlock<IStreamEvent>)vertex;
        var type = useRound ? typeof(MultipleInputRoundVertex<string>) : typeof(MultipleInputVertex<string>);
        MultipleInputTargetHolder[] GetTargets() => useRound ? ((RoundVertex)vertex).Targets : ((Vertex)vertex).Targets;
        object GetField(string name) => type.GetField(name, BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(vertex)!;
        var collector = new BufferBlock<IStreamEvent>();
        vertex.Setup("stream", "op");
        source.LinkTo(collector, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
        var oldFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var oldStarted = new ManualResetEventSlim();
        Thread? oldThread = null;
        try
        {
            foreach (var target in GetTargets())
            {
                Assert.True(await target.SendAsync(new InitWatermarksEvent(new HashSet<string> { "old" })));
            }
            Assert.IsType<InitWatermarksEvent>(await collector.ReceiveAsync(Timeout));

            var oldOutput = (BoundedOutputSource)GetField("_outputBlock");
            var oldGenerationId = (int)GetField("_generationId");
            var checkpointLock = GetField("_targetCheckpointLock");
            var method = type.GetMethod("ProcessWatermarkSingleAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
            // Invoke the exact old delegate method with its captured generation/output. Holding
            // its state lock parks it after the generation check, before any watermark writes.
            // A dedicated thread makes the parked Monitor.Enter observable without a race loop.
            Monitor.Enter(checkpointLock);
            try
            {
                oldThread = new Thread(() =>
                {
                    oldStarted.Set();
                    try
                    {
                        ((Task)method.Invoke(vertex, new object[]
                        {
                            0, new Watermark("old", LongWatermarkValue.Create(1)), oldOutput, oldGenerationId
                        })!).GetAwaiter().GetResult();
                        oldFinished.TrySetResult();
                    }
                    catch (Exception error) { oldFinished.TrySetException(error); }
                }) { IsBackground = true };
                oldThread.Start();
                Assert.True(oldStarted.Wait(Timeout));
                Assert.True(SpinWait.SpinUntil(() =>
                    (oldThread.ThreadState & System.Threading.ThreadState.WaitSleepJoin) != 0, Timeout),
                    "Expected the old watermark callback to block acquiring the checkpoint state lock.");

                vertex.CreateBlock();
                vertex.Link();
            }
            finally { Monitor.Exit(checkpointLock); }

            await oldFinished.Task.WaitAsync(Timeout);
            foreach (var target in GetTargets())
            {
                Assert.True(await target.SendAsync(new InitWatermarksEvent(new HashSet<string>())));
            }
            Assert.IsType<InitWatermarksEvent>(await collector.ReceiveAsync(Timeout));
            foreach (var target in GetTargets())
            {
                Assert.True(await target.SendAsync(new InitialDataDoneEvent()));
            }

            Assert.IsType<InitialDataDoneEvent>(await collector.ReceiveAsync(Timeout));
        }
        finally
        {
            vertex.Fault(new InvalidOperationException("cleanup"));
            try { await vertex.Completion.WaitAsync(Timeout); } catch { }
            if (oldThread != null) oldThread.Join(Timeout);
            await vertex.DisposeAsync();
            oldStarted.Dispose();
        }
    }
}
