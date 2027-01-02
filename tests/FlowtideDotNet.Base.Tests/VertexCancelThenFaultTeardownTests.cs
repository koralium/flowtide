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

using DataflowStream.dataflow.Internal;
using FlowtideDotNet.Base.Exceptions;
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

// Engine teardown order (cancel first, fault later) against consumers that
// decline permanently, as the inputs of cancelled downstream vertices do.
public class VertexCancelThenFaultTeardownTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(5);

    // F61, fan-out: Completion and DisposeAsync must settle. Fan-out rents are KNOWN-ISSUE (F50/F56), not asserted.
    [Fact]
    public async Task CancelThenFault_WithDeclinedFanOutConsumers_CompletionAndDisposeSettle()
    {
        var vertex = new FanOutVertex();
        var consumer1 = new StallingConsumer();
        var consumer2 = new StallingConsumer();
        vertex.Setup("review-b", "op");
        vertex.LinkTo(consumer1, new DataflowLinkOptions());
        vertex.LinkTo(consumer2, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);

        var input = new Payload();
        input.Rent(1);
        Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<Payload>(input, 0)).WaitAsync(Timeout));
        await consumer1.LaterOfferPostponed.Task.WaitAsync(Timeout);
        await consumer2.LaterOfferPostponed.Task.WaitAsync(Timeout);

        consumer1.Decline();
        consumer2.Decline();
        await ((IStreamVertexCancellation)vertex).CancelPendingOperations().WaitAsync(Timeout);
        vertex.Fault(new BlockStopException("teardown"));

        var completion = vertex.Completion;
        Assert.Same(completion, await Task.WhenAny(completion, Task.Delay(Timeout)));
        var dispose = vertex.DisposeAsync().AsTask();
        Assert.Same(dispose, await Task.WhenAny(dispose, Task.Delay(Timeout)));
        consumer1.ReturnAccepted();
        consumer2.ReturnAccepted();
        Assert.Equal(0, input.Outstanding);
    }

    // F61, iteration: Completion and DisposeAsync must settle. Egress rents are KNOWN-ISSUE (F36/F56), not asserted.
    [Fact]
    public async Task FixedPointCancelThenFault_WithDeclinedEgressConsumer_CompletionAndDisposeSettle()
    {
        var vertex = new EmittingFixedPointVertex();
        var consumer = new StallingConsumer();
        vertex.Setup("review-b", "op");
        vertex.EgressSource.LinkTo(consumer, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);

        var input = new Payload();
        input.Rent(1);
        Assert.True(await vertex.IngressTarget.SendAsync(new StreamMessage<Payload>(input, 0)).WaitAsync(Timeout));
        await consumer.LaterOfferPostponed.Task.WaitAsync(Timeout);

        consumer.Decline();
        await ((IStreamVertexCancellation)vertex).CancelPendingOperations().WaitAsync(Timeout);
        vertex.Fault(new BlockStopException("teardown"));

        var completion = vertex.Completion;
        Assert.Same(completion, await Task.WhenAny(completion, Task.Delay(Timeout)));
        var dispose = vertex.DisposeAsync().AsTask();
        Assert.Same(dispose, await Task.WhenAny(dispose, Task.Delay(Timeout)));
        consumer.ReturnAccepted();
    }

    // Serial UnaryVertex, single link (no broadcast block, so BoundedOutputSource owns every buffered rent):
    // input completed, output held for a consumer that then declines, engine cancel then BlockStop fault.
    [Fact]
    public async Task SerialUnary_CompletedInput_DeclinedConsumer_CancelThenFault_SettlesAndReturnsRents()
    {
        // One accepted by the consumer, two held in the output (BoundedCapacity 2), so the operator finishes.
        var vertex = new EmittingUnaryVertex(emit: 3);
        var consumer = new StallingConsumer();
        vertex.Setup("review-b", "op");
        vertex.LinkTo(consumer, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);

        var input = new Payload();
        input.Rent(1);
        Assert.True(await vertex.SendAsync(new StreamMessage<Payload>(input, 0)).WaitAsync(Timeout));
        await consumer.LaterOfferPostponed.Task.WaitAsync(Timeout);
        vertex.Complete();
        var output = OutputOf(vertex);
        await WaitForInputCompletedAsync(output);

        consumer.Decline();
        await ((IStreamVertexCancellation)vertex).CancelPendingOperations().WaitAsync(Timeout);
        vertex.Fault(new BlockStopException("teardown"));

        var completion = vertex.Completion;
        Assert.Same(completion, await Task.WhenAny(completion, Task.Delay(Timeout)));
        Assert.False(completion.IsFaulted && completion.Exception!.InnerExceptions.Any(e => e is not BlockStopException),
            "Teardown must not surface a non-stop fault");
        await vertex.DisposeAsync().AsTask().WaitAsync(Timeout);
        consumer.ReturnAccepted();
        Assert.Equal(0, input.Outstanding);
        AssertAllReturned(vertex.Emitted);
    }

    // A real fault recorded after the input completed (output still buffered) outranks a later cancel.
    [Fact]
    public async Task SerialUnary_CompletedInput_FaultThenCancel_EndsWithTheRealFaultAndReturnsRents()
    {
        var vertex = new EmittingUnaryVertex(emit: 3);
        var consumer = new StallingConsumer();
        vertex.Setup("review-b", "op");
        vertex.LinkTo(consumer, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);

        var input = new Payload();
        input.Rent(1);
        Assert.True(await vertex.SendAsync(new StreamMessage<Payload>(input, 0)).WaitAsync(Timeout));
        await consumer.LaterOfferPostponed.Task.WaitAsync(Timeout);
        vertex.Complete();
        var output = OutputOf(vertex);
        await WaitForInputCompletedAsync(output);

        var real = new InvalidOperationException("real");
        vertex.Fault(real);
        await ((IStreamVertexCancellation)vertex).CancelPendingOperations().WaitAsync(Timeout);

        var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
        Assert.Same(real, observed);
        await vertex.DisposeAsync().AsTask().WaitAsync(Timeout);
        consumer.ReturnAccepted();
        Assert.Equal(0, input.Outstanding);
        AssertAllReturned(vertex.Emitted);
    }

    // Engine order with the input still open: cancel first, a real fault afterwards must still win.
    [Fact]
    public async Task SerialUnary_OpenInput_CancelThenRealFault_EndsWithTheRealFaultAndReturnsRents()
    {
        var vertex = new EmittingUnaryVertex(emit: 6);
        var consumer = new StallingConsumer();
        vertex.Setup("review-b", "op");
        vertex.LinkTo(consumer, new DataflowLinkOptions());
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);

        var input = new Payload();
        input.Rent(1);
        Assert.True(await vertex.SendAsync(new StreamMessage<Payload>(input, 0)).WaitAsync(Timeout));
        await consumer.LaterOfferPostponed.Task.WaitAsync(Timeout);

        await ((IStreamVertexCancellation)vertex).CancelPendingOperations().WaitAsync(Timeout);
        var real = new InvalidOperationException("real");
        vertex.Fault(real);

        var observed = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));
        Assert.Same(real, observed);
        await vertex.DisposeAsync().AsTask().WaitAsync(Timeout);
        consumer.ReturnAccepted();
        Assert.Equal(0, input.Outstanding);
        AssertAllReturned(vertex.Emitted);
    }

    // N1: input 1 completes (its upstream finished) while it still holds a message the busy actor postponed.
    // The operator then throws, so the actor declines and releases the postponed header while the generation
    // token is still live. Input 1 re-offers, is declined, and keeps its message. The engine then cancels:
    // the target's cancel callback calls Complete(), which is a no-op once target completion is reserved, and
    // SourceCore never re-checks. DisposeAsync now awaits that target's Completion without a bound.
    [Fact]
    public async Task CompletedInputHoldingMessage_ThenOperatorFault_EngineTeardown_DisposeAsyncMustNotHang()
    {
        var vertex = new ThrowOnFirstVertex();
        vertex.Setup("review-b", "op");
        vertex.CreateBlock();
        vertex.Link();
        await vertex.Initialize("op", 0, 0, new Handler(), null);

        var active = new Payload();
        active.Rent(1);
        var buffered = new Payload();
        buffered.Rent(1);
        Assert.True(await vertex.Targets[0].SendAsync(new StreamMessage<Payload>(active, 0)).WaitAsync(Timeout));
        await vertex.Entered.Task.WaitAsync(Timeout);

        // The actor (BoundedCapacity 1) is busy, so this message stays in input 1 and its header is postponed.
        var target1 = vertex.Targets[1].CurrentTargetInstance!;
        Assert.True(await vertex.Targets[1].SendAsync(new StreamMessage<Payload>(buffered, 0)).WaitAsync(Timeout));
        var deadline = DateTime.UtcNow + Timeout;
        while (target1.Count != 1)
        {
            Assert.True(DateTime.UtcNow < deadline, "message never buffered in input 1");
            await Task.Delay(5);
        }

        // Input 1's upstream finished (as PropagateCompletion from an upstream vertex does).
        vertex.Targets[1].Complete();

        // The operator fails on the active message.
        vertex.Release.TrySetResult();
        await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(Timeout));

        // In the engine the failure watcher, RequestFailure and the state transition run before the cancel, so
        // input 1 has long finished re-offering to the declined actor. Wait for exactly that state: the actor is
        // unlinked and no offer task is running (bounded precondition wait).
        var source1 = (SourceCore<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputTarget<IStreamEvent>)
            .GetField("_source", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(target1)!;
        var registry1 = (TargetRegistry<KeyValuePair<int, IStreamEvent>>)typeof(SourceCore<KeyValuePair<int, IStreamEvent>>)
            .GetField("_targetRegistry", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(source1)!;
        var offerTask = typeof(SourceCore<KeyValuePair<int, IStreamEvent>>)
            .GetField("_taskForOutputProcessing", BindingFlags.Instance | BindingFlags.NonPublic)!;
        deadline = DateTime.UtcNow + Timeout;
        while (registry1.FirstTargetNode != null || offerTask.GetValue(source1) != null)
        {
            Assert.True(DateTime.UtcNow < deadline, "input 1 never unlinked the declined actor");
            await Task.Delay(5);
        }
        Assert.Equal(1, target1.Count);
        Assert.False(target1.Completion.IsCompleted);

        // Engine failure teardown: cancel, BlockStop fault, wait for Completion, dispose.
        await ((IStreamVertexCancellation)vertex).CancelPendingOperations().WaitAsync(Timeout);
        vertex.Fault(new BlockStopException("teardown"));
        await Record.ExceptionAsync(() => vertex.Completion.WaitAsync(Timeout));

        var dispose = vertex.DisposeAsync().AsTask();
        var winner = await Task.WhenAny(dispose, Task.Delay(Timeout));
        Assert.True(ReferenceEquals(winner, dispose),
            $"DisposeAsync never returned: input 1 completion is {target1.Completion.Status} with {target1.Count} message(s) it can never deliver");
        Assert.Equal(0, buffered.Outstanding);
    }

    private sealed class ThrowOnFirstVertex : MultipleInputVertex<Payload>
    {
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ThrowOnFirstVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 })
        {
        }

        public override string DisplayName => "review-b-r4-throw";

        public override async IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
        {
            Entered.TrySetResult();
            await Release.Task.ConfigureAwait(false);
            throw new InvalidOperationException("operator boom");
#pragma warning disable CS0162
            yield break;
#pragma warning restore CS0162
        }

        public override Task OnCheckpoint() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private static BoundedOutputSource OutputOf(EmittingUnaryVertex vertex) =>
        (BoundedOutputSource)typeof(UnaryVertex<Payload>)
            .GetField("_outputBlock", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(vertex)!;

    private static async Task WaitForInputCompletedAsync(BoundedOutputSource output)
    {
        // Bounded precondition wait only: the LinkCompletion continuation runs on the pool.
        var deadline = DateTime.UtcNow + Timeout;
        while (!output.IsInputCompleted)
        {
            Assert.True(DateTime.UtcNow < deadline, "input never completed");
            await Task.Delay(5);
        }
    }

    private static void AssertAllReturned(List<Payload> emitted)
    {
        lock (emitted)
        {
            Assert.NotEmpty(emitted);
            foreach (var payload in emitted)
            {
                Assert.Equal(0, payload.Outstanding);
            }
        }
    }

    private sealed class Payload : IRentable
    {
        public int Outstanding;
        public void Rent(int count) => Interlocked.Add(ref Outstanding, count);
        public void Return() => Interlocked.Decrement(ref Outstanding);
    }

    private sealed class FanOutVertex : MultipleInputVertex<Payload>
    {
        public FanOutVertex() : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 1, MaxDegreeOfParallelism = 1 })
        {
        }

        public override string DisplayName => "review-b-r4-fan-out";

        public override async IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
        {
            for (int i = 0; i < 6; i++)
            {
                yield return new Payload();
            }
            await Task.CompletedTask;
        }

        public override Task OnCheckpoint() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class EmittingUnaryVertex : UnaryVertex<Payload>
    {
        private readonly int _emit;
        public readonly List<Payload> Emitted = new();

        public EmittingUnaryVertex(int emit) : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 2, MaxDegreeOfParallelism = 1 })
        {
            _emit = emit;
        }

        public override string DisplayName => "review-b-r4-unary";

        public override async IAsyncEnumerable<Payload> OnRecieve(Payload msg, long time)
        {
            for (int i = 0; i < _emit; i++)
            {
                var payload = new Payload();
                lock (Emitted)
                {
                    Emitted.Add(payload);
                }
                yield return payload;
            }
            await Task.CompletedTask;
        }

        public override Task OnCheckpoint() => Task.CompletedTask;
        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
        public override Task Compact() => Task.CompletedTask;
        public override Task DeleteAsync() => Task.CompletedTask;
    }

    private sealed class EmittingFixedPointVertex : FixedPointVertex<Payload>
    {
        public EmittingFixedPointVertex() : base(new ExecutionDataflowBlockOptions { BoundedCapacity = 10, MaxDegreeOfParallelism = 1 })
        {
        }

        public override string DisplayName => "review-b-r4-fixed-point";

        public override bool NoReadSourceInLoop() => true;

        protected override async IAsyncEnumerable<KeyValuePair<int, StreamMessage<Payload>>> OnIngressRecieve(Payload data, long time)
        {
            for (int i = 0; i < 6; i++)
            {
                yield return new KeyValuePair<int, StreamMessage<Payload>>(0, new StreamMessage<Payload>(new Payload(), time));
            }
            await Task.CompletedTask;
        }

        protected override IAsyncEnumerable<KeyValuePair<int, StreamMessage<Payload>>> OnFeedbackRecieve(Payload data, long time)
            => EmptyAsyncEnumerable<KeyValuePair<int, StreamMessage<Payload>>>.Instance;

        protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
    }

    // Takes the first data message, postpones later ones; after Decline() declines permanently.
    private sealed class StallingConsumer : ITargetBlock<IStreamEvent>
    {
        private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly List<StreamMessage<Payload>> _accepted = new();
        private volatile bool _declining;

        public readonly TaskCompletionSource LaterOfferPostponed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Completion => _completion.Task;
        public void Complete() => Decline();
        public void Fault(Exception exception) => Decline();

        public void Decline()
        {
            _declining = true;
            _completion.TrySetResult();
        }

        public void ReturnAccepted()
        {
            lock (_accepted)
            {
                foreach (var message in _accepted)
                {
                    message.Data.Return();
                }
                _accepted.Clear();
            }
        }

        public DataflowMessageStatus OfferMessage(
            DataflowMessageHeader messageHeader,
            IStreamEvent messageValue,
            ISourceBlock<IStreamEvent>? source,
            bool consumeToAccept)
        {
            if (_declining)
            {
                return DataflowMessageStatus.DecliningPermanently;
            }
            lock (_accepted)
            {
                if (messageValue is not StreamMessage<Payload> || _accepted.Count == 0)
                {
                    if (consumeToAccept)
                    {
                        messageValue = source!.ConsumeMessage(messageHeader, this, out var consumed)!;
                        if (!consumed)
                        {
                            return DataflowMessageStatus.NotAvailable;
                        }
                    }
                    if (messageValue is StreamMessage<Payload> data)
                    {
                        _accepted.Add(data);
                    }
                    return DataflowMessageStatus.Accepted;
                }
            }
            LaterOfferPostponed.TrySetResult();
            return source != null ? DataflowMessageStatus.Postponed : DataflowMessageStatus.Declined;
        }
    }

    private sealed class Handler : IVertexHandler
    {
        public string OperatorId => "op";
        public string StreamName => "review-b";
        public IMeter Metrics { get; } = new FlowtideMeter(new Meter("review-b-r4"), new TagList(), () => "test");
        public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
        public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
        public IOperatorMemoryManager MemoryManager => null!;
        public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
        public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
        public Task FailAndRollback(Exception? exception = null, long? restoreVersion = default) => Task.CompletedTask;
    }
}
