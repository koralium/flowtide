using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Storage.StateManager;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests;

public class BroadcastDuplicateLinkTests
{
    private sealed class Payload : IRentable
    {
        private int _outstanding;
        public int Outstanding => Volatile.Read(ref _outstanding);
        public void Rent(int count) => Interlocked.Add(ref _outstanding, count);
        public void Return() => Interlocked.Decrement(ref _outstanding);
    }

    private sealed class Vertex : UnaryVertex<Payload>
    {
        public Vertex() : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 4 }) { }
        public override string DisplayName => "round4-duplicate-link";
        public override Task OnCheckpoint() => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override IAsyncEnumerable<Payload> OnRecieve(Payload msg, long time)
            => new SingleAsyncEnumerable<Payload>(msg);
    }

    [Fact]
    public async Task DuplicateTargetLinksMustNotLeaveAnUndeliveredRent()
    {
        var timeout = TimeSpan.FromSeconds(5);
        var vertex = new Vertex();
        var target = new BufferBlock<IStreamEvent>();
        vertex.Setup("stream", "duplicate-link");
        vertex.LinkTo(target, new DataflowLinkOptions());
        vertex.LinkTo(target, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        var payload = new Payload();
        payload.Rent(1);
        try
        {
            Assert.True(await vertex.SendAsync(new StreamMessage<Payload>(payload, 1)));
            vertex.Complete();
            var message = Assert.IsType<StreamMessage<Payload>>(await target.ReceiveAsync(timeout));
            Assert.Same(payload, message.Data);
            message.Data.Return();
            await vertex.Completion.WaitAsync(timeout);
            Assert.Equal(0, payload.Outstanding);
        }
        finally
        {
            vertex.Fault(new InvalidOperationException("cleanup"));
            await vertex.DisposeAsync();
        }
    }
}
