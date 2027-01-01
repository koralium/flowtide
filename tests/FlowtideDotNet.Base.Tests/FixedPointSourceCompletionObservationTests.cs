using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.StateManager;
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

public class FixedPointSourceCompletionObservationTests
{
    private const string FaultMessage = "multilink-fixedpoint-unobserved";

    [Fact]
    public async Task MultiLinkFixedPointFaultMustObserveInternalSourceCompletion()
    {
        var unobserved = new ConcurrentQueue<AggregateException>();
        void Handler(object? sender, UnobservedTaskExceptionEventArgs args)
        {
            unobserved.Enqueue(args.Exception);
            args.SetObserved();
        }

        TaskScheduler.UnobservedTaskException += Handler;
        try
        {
            await FaultAndDisposeAsync();
            for (int i = 0; i < 10; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
            }
            Assert.DoesNotContain(unobserved, ex => ex.Flatten().InnerExceptions.Any(e => e.Message == FaultMessage));
        }
        finally
        {
            TaskScheduler.UnobservedTaskException -= Handler;
        }
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task FaultAndDisposeAsync()
    {
        var vertex = new TestFixedPointVertex();
        vertex.EgressSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
        vertex.EgressSource.LinkTo(DataflowBlock.NullTarget<IStreamEvent>(), new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        vertex.Fault(new InvalidOperationException(FaultMessage));
        await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(5)));
        // Wait for the internal join to settle without observing its exception. Production callers
        // await vertex.Completion and DisposeAsync; they do not separately await each output source.
        Assert.Same(vertex.EgressSource.Completion,
            await Task.WhenAny(vertex.EgressSource.Completion, Task.Delay(TimeSpan.FromSeconds(5))));
        await vertex.DisposeAsync();
    }

    private sealed class TestFixedPointVertex : FixedPointVertex<string>
    {
        public TestFixedPointVertex() : base(new ExecutionDataflowBlockOptions()) { }
        public override string DisplayName => "round6-fixedpoint";
        public override bool NoReadSourceInLoop() => true;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnIngressRecieve(string data, long time)
            => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
        protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>> OnFeedbackRecieve(string data, long time)
            => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<string>>>.Instance;
    }
}
