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

public class VertexPauseCancellationAndSupersededCheckpointTests
{
    private sealed class Handler : IVertexHandler
    {
        public string OperatorId => "op";
        public string StreamName => "stream";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("lifecycle-round2"), new TagList(), () => "test");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception = null, long? restoreVersion = null) => Task.CompletedTask;
    }

    private sealed class Vertex : MultipleInputVertex<string>
    {
        public Vertex(int maxDop = 1) : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 8, MaxDegreeOfParallelism = maxDop }) { }
        public Func<Task> CheckpointCallback { get; set; } = () => Task.CompletedTask;
        public Func<IAsyncEnumerable<string>>? ReceiveCallback { get; set; }
        public override string DisplayName => "lifecycle-round2";
        public override Task OnCheckpoint() => CheckpointCallback();
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => ReceiveCallback?.Invoke() ?? EmptyAsyncEnumerable<string>.Instance;
    }

    private sealed class Unary : UnaryVertex<string>
    {
        public Unary(ExecutionDataflowBlockOptions options) : base(options) { }
        public override string DisplayName => "lifecycle-round2-unary";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<string> OnRecieve(string msg, long time) => EmptyAsyncEnumerable<string>.Instance;
    }

    private sealed class ExecutionNotifyingScheduler : TaskScheduler
    {
        public TaskCompletionSource Executed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        protected override void QueueTask(Task task) => ThreadPool.QueueUserWorkItem(_ =>
        {
            TryExecuteTask(task);
            Executed.TrySetResult();
        });
        protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
    }

    private sealed class FixedPoint : FixedPointVertex<string>
    {
        public FixedPoint(ExecutionDataflowBlockOptions options) : base(options) { }
        public TaskCompletionSource Received { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public override string DisplayName => "lifecycle-round2-fixed-point";
        public override bool NoReadSourceInLoop() => true;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnIngressRecieve(string data, long time)
        {
            Received.TrySetResult();
            return EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
        }
        protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnFeedbackRecieve(string data, long time)
            => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
    }

    private static bool IsInCheckpoint(MultipleInputTargetHolder holder)
    {
        var target = holder.CurrentTarget!;
        return (bool)target.GetType().GetField("_inCheckpoint", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(target)!;
    }

    [Fact]
    public async Task CallerCancellationMustReleasePausedUnaryActor()
    {
        using var callerCancellation = new CancellationTokenSource();
        var scheduler = new ExecutionNotifyingScheduler();
        var vertex = new Unary(new ExecutionDataflowBlockOptions
        {
            BoundedCapacity = 8,
            MaxDegreeOfParallelism = 1,
            CancellationToken = callerCancellation.Token,
            TaskScheduler = scheduler
        });
        vertex.Setup("stream", "op");
        vertex.CreateBlock();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
        vertex.Pause();
        try
        {
            Assert.True(await vertex.SendAsync(new StreamMessage<string>("paused", 1)));
            // The actor's scheduled task returned only after starting its async pause wait.
            await scheduler.Executed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            callerCancellation.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(2)));
        }
        finally
        {
            vertex.Resume();
            vertex.Fault(new InvalidOperationException("cleanup"));
            try { await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            await vertex.DisposeAsync();
        }
    }

    [Fact]
    public async Task CallerCancellationMustReleasePausedFixedPointActor()
    {
        using var callerCancellation = new CancellationTokenSource();
        var vertex = new FixedPoint(new ExecutionDataflowBlockOptions
        {
            BoundedCapacity = 8,
            CancellationToken = callerCancellation.Token
        });
        vertex.Setup("stream", "op");
        vertex.CreateBlock();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
        vertex.Pause();
        try
        {
            Assert.True(await vertex.IngressTarget.SendAsync(new StreamMessage<string>("paused", 1)));
            await vertex.Received.Task.WaitAsync(TimeSpan.FromSeconds(5));
            callerCancellation.Cancel();
            try { await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(2)); }
            catch (OperationCanceledException) { }
        }
        finally
        {
            vertex.Resume();
            vertex.Fault(new InvalidOperationException("cleanup"));
            try { await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            await vertex.DisposeAsync();
        }
    }

    [Fact]
    public async Task SupersededCheckpointCallbackMustNotReleaseSuccessorTargets()
    {
        var oldEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var oldRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var newEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var newRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var vertex = new Vertex();
        vertex.Setup("stream", "op");
        vertex.CreateBlock();
        await vertex.Initialize("op", 0, 0, new Handler(), null);
        vertex.CheckpointCallback = () => { oldEntered.TrySetResult(); return oldRelease.Task; };
        var oldActor = vertex.CurrentForegroundLifetime.ActorCompletion;
        try
        {
            Assert.True(await vertex.Targets[0].SendAsync(new Checkpoint(1, 2, 1)));
            Assert.True(await vertex.Targets[1].SendAsync(new Checkpoint(1, 2, 1)));
            await oldEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            // CreateBlock cancels the old generation but its OnCheckpoint task is still running.
            vertex.CreateBlock();
            vertex.CheckpointCallback = () => { newEntered.TrySetResult(); return newRelease.Task; };
            Assert.True(await vertex.Targets[0].SendAsync(new Checkpoint(2, 3, 2)));
            Assert.True(await vertex.Targets[1].SendAsync(new Checkpoint(2, 3, 2)));
            await newEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.All(vertex.Targets, target => Assert.True(IsInCheckpoint(target)));

            // Ending the obsolete callback must not change the successor's checkpoint gate.
            oldRelease.TrySetResult();
            try { await oldActor.WaitAsync(TimeSpan.FromSeconds(5)); }
            catch (OperationCanceledException) { }
            Assert.All(vertex.Targets, target => Assert.True(IsInCheckpoint(target)));
        }
        finally
        {
            oldRelease.TrySetResult();
            newRelease.TrySetResult();
            vertex.Fault(new InvalidOperationException("cleanup"));
            try { await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
            await vertex.DisposeAsync();
        }
    }}
