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

namespace FlowtideDotNet.Base.Tests
{
    public class MultipleInputRoundVertexTests : IAsyncLifetime
    {
        private readonly List<IStreamVertex> _vertices = new List<IStreamVertex>();

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            foreach (var vertex in _vertices)
            {
                await vertex.DisposeAsync();
            }
        }

        private sealed class StubVertexHandler : IVertexHandler
        {
            public string OperatorId => "op";
            // A name of its own: a build that writes the events of a vertex to a file names the file by it
            public string StreamName { get; } = $"stream-{Guid.NewGuid():N}";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("test"), new TagList(), () => "test");
            public IStateManagerClient StateClient { get; } = new ObjectStateClientStub();
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => null!;
            public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
            public Task FailAndRollback(Exception? exception, long? restoreVersion = default) => Task.CompletedTask;
        }

        private sealed class Payload : IRentable
        {
            public Payload(string name)
            {
                Name = name;
            }

            public string Name { get; }

            public int Rented;
            public int Returned;
            public Action? Returning;

            public void Rent(int count) => Interlocked.Add(ref Rented, count);

            public void Return()
            {
                Returning?.Invoke();
                Interlocked.Increment(ref Returned);
            }
        }

        // Records every call as one line: a message as "0:a", a round as its messages joined by a comma, a trigger as "trigger"
        private class RecordingVertex : MultipleInputRoundVertex<Payload>
        {
            private readonly int _maxMessages;
            private readonly long _maxCost;
            public readonly List<string> Calls = new List<string>();
            public readonly TaskCompletionSource Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            public string? FailOn;

            public RecordingVertex(int maxMessages, long maxCost = long.MaxValue, int boundedCapacity = 100) : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = boundedCapacity })
            {
                _maxMessages = maxMessages;
                _maxCost = maxCost;
            }

            public override string DisplayName => "test";

            public int Queued => QueuedEvents;

            protected override int MaxRoundMessages => _maxMessages;

            protected override long MaxRoundCostPerInput => _maxCost;

            protected override long RoundCost(Payload message) => message.Name.Length;

            // The first call waits, so what the test sends after it is queued together
            private async Task Enter(string call)
            {
                lock (Calls)
                {
                    Calls.Add(call);
                }
                if (!Entered.Task.IsCompleted)
                {
                    Entered.TrySetResult();
                    await Gate.Task;
                }
                if (FailOn != null && call.Contains(FailOn))
                {
                    throw new InvalidOperationException("Injected failure in " + call);
                }
            }

            public override async IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
            {
                await Enter($"{targetId}:{msg.Name}");
                yield return new Payload("out-" + msg.Name);
            }

            public override async IAsyncEnumerable<Payload> OnTrigger(string name, object? state)
            {
                await Enter("trigger");
                yield break;
            }

            public override Task OnCheckpoint() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class RoundVertex : RecordingVertex
        {
            public RoundVertex(int maxMessages, long maxCost = long.MaxValue, int boundedCapacity = 100) : base(maxMessages, maxCost, boundedCapacity)
            {
            }

            public override async IAsyncEnumerable<Payload> OnRecieveRound(IReadOnlyList<RoundMessage<Payload>> messages, long time)
            {
                lock (Calls)
                {
                    Calls.Add(string.Join(",", messages.Select(x => $"{x.TargetId}:{x.Message.Name}")));
                }
                if (FailOn != null && messages.Any(x => x.Message.Name == FailOn))
                {
                    throw new InvalidOperationException("Injected failure in a round");
                }
                foreach (var message in messages)
                {
                    yield return new Payload("out-" + message.Message.Name);
                }
                await Task.CompletedTask;
            }
        }

        private async Task<BufferBlock<IStreamEvent>> SetupVertex(RecordingVertex vertex)
        {
            var collector = new BufferBlock<IStreamEvent>();
            var handler = new StubVertexHandler();
            _vertices.Add(vertex);
            vertex.Setup(handler.StreamName, "op");
            vertex.LinkTo(collector, new DataflowLinkOptions());
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 0, 0, handler, null);
            return collector;
        }

        private static async Task<IStreamEvent> ReceiveWithTimeout(BufferBlock<IStreamEvent> collector, IStreamVertex vertex)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            var receive = collector.ReceiveAsync(cts.Token);
            var finished = await Task.WhenAny(receive, vertex.Completion);
            if (finished == vertex.Completion)
            {
                await vertex.Completion;
                throw new InvalidOperationException("Vertex completed without emitting");
            }
            return await receive;
        }

        private static StreamMessage<Payload> Message(string name) => new StreamMessage<Payload>(new Payload(name), 1);

        // Sends the first message, waits until the vertex is busy with it, queues the rest and lets the vertex go on
        private static async Task SendQueued(RecordingVertex vertex, params (int Target, IStreamEvent Event)[] events)
        {
            await vertex.Targets[events[0].Target].SendAsync(events[0].Event);
            await vertex.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            for (int i = 1; i < events.Length; i++)
            {
                await vertex.Targets[events[i].Target].SendAsync(events[i].Event);
            }
            // An input hands its events over on a task of its own, the vertex goes on when all of them wait
            var watch = Stopwatch.StartNew();
            while (vertex.Queued < events.Length - 1)
            {
                Assert.True(watch.Elapsed < TimeSpan.FromSeconds(10), $"Only {vertex.Queued} of {events.Length - 1} events were queued");
                await Task.Delay(1);
            }
            vertex.Gate.SetResult();
        }

        private static async Task<List<string>> ReceiveNames(BufferBlock<IStreamEvent> collector, RecordingVertex vertex, int count)
        {
            var names = new List<string>();
            for (int i = 0; i < count; i++)
            {
                var received = await ReceiveWithTimeout(collector, vertex);
                names.Add(received is StreamMessage<Payload> message ? message.Data.Name : received.GetType().Name);
            }
            return names;
        }

        [Fact]
        public async Task MessagesQueuedTogetherComeAsOneRoundInTheOrderTheyArrived()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            await SendQueued(vertex, (0, Message("a")), (1, Message("b")), (0, Message("c")), (1, Message("d")));

            var outputs = await ReceiveNames(collector, vertex, 4);
            Assert.Equal("out-a", outputs[0]);
            Assert.Equal(2, vertex.Calls.Count);
            Assert.Equal("0:a", vertex.Calls[0]);
            // The inputs hand over on tasks of their own, so only the order within an input is given
            var round = vertex.Calls[1].Split(',');
            Assert.Equal(new[] { "0:c", "1:b", "1:d" }, round.OrderBy(x => x, StringComparer.Ordinal));
            Assert.True(Array.IndexOf(round, "1:b") < Array.IndexOf(round, "1:d"));
            Assert.Equal(round.Select(x => "out-" + x.Substring(2)), outputs.Skip(1));
        }

        [Fact]
        public async Task AMessageWithNothingBehindItIsHandledOnItsOwn()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            await SendQueued(vertex, (0, Message("a")), (1, Message("b")));

            Assert.Equal(new[] { "out-a", "out-b" }, await ReceiveNames(collector, vertex, 2));
            Assert.Equal(new[] { "0:a", "1:b" }, vertex.Calls);
        }

        [Fact]
        public async Task TheMessagesOfTwoInputsCanBeInOneRoundEachInItsOwnOrder()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            await SendQueued(vertex, (0, Message("a")), (0, Message("b0")), (1, Message("b1")), (0, Message("c0")), (1, Message("c1")), (0, Message("d0")), (1, Message("d1")));

            await ReceiveNames(collector, vertex, 7);
            var round = vertex.Calls[1].Split(',');
            Assert.Equal(2, vertex.Calls.Count);
            Assert.Equal(new[] { "0:b0", "0:c0", "0:d0" }, round.Where(x => x.StartsWith("0:")));
            Assert.Equal(new[] { "1:b1", "1:c1", "1:d1" }, round.Where(x => x.StartsWith("1:")));
        }

        [Fact]
        public async Task ARoundEndsAtAnEventThatIsNotData()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            // The trigger arrives between c and d, no message of its input is taken past it
            await SendQueued(vertex, (0, Message("a")), (0, Message("b")), (0, Message("c")), (0, new TriggerEvent("t", null)), (0, Message("d")), (0, Message("e")));

            Assert.Equal(new[] { "out-a", "out-b", "out-c", "out-d", "out-e" }, await ReceiveNames(collector, vertex, 5));
            Assert.Equal(new[] { "0:a", "0:b,0:c", "trigger", "0:d,0:e" }, vertex.Calls);
        }

        [Fact]
        public async Task NoMessageIsTakenPastACheckpoint()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            await SendQueued(vertex, (0, Message("a")), (0, Message("b")), (1, Message("c")), (0, new Checkpoint(0, 1, 1)), (1, Message("d")), (1, new Checkpoint(0, 1, 1)));

            // Every message was sent ahead of the checkpoint of its own input, so all of them are handled before the checkpoint goes on
            var outputs = await ReceiveNames(collector, vertex, 5);
            Assert.Equal("out-a", outputs[0]);
            Assert.Equal(new[] { "out-b", "out-c", "out-d" }, outputs.Skip(1).Take(3).OrderBy(x => x, StringComparer.Ordinal));
            Assert.Equal("Checkpoint", outputs[4]);
            var later = string.Join(",", vertex.Calls.Skip(1)).Split(',');
            Assert.True(Array.IndexOf(later, "1:c") < Array.IndexOf(later, "1:d"));
        }

        [Fact]
        public async Task ARoundHoldsNoMoreMessagesThanItsLimit()
        {
            var vertex = new RoundVertex(maxMessages: 3);
            var collector = await SetupVertex(vertex);

            await SendQueued(vertex, (0, Message("a")), (0, Message("b")), (0, Message("c")), (0, Message("d")), (0, Message("e")), (0, Message("f")));

            await ReceiveNames(collector, vertex, 6);
            Assert.Equal(new[] { "0:a", "0:b,0:c,0:d", "0:e,0:f" }, vertex.Calls);
        }

        [Fact]
        public async Task ARoundTakesNoMoreFromAnInputThanItsCostLimit()
        {
            var vertex = new RoundVertex(maxMessages: 100, maxCost: 3);
            var collector = await SetupVertex(vertex);

            // bb and c make three, dd would make five. The message of five is over the limit on its own and is still taken, nothing more with it
            await SendQueued(vertex, (0, Message("a")), (0, Message("bb")), (0, Message("c")), (0, Message("dd")), (0, Message("eeeee")), (0, Message("f")));

            await ReceiveNames(collector, vertex, 6);
            Assert.Equal(new[] { "0:a", "0:bb,0:c", "0:dd", "0:eeeee", "0:f" }, vertex.Calls);
        }

        [Fact]
        public async Task WithoutARoundSizeEveryMessageIsHandledOnItsOwn()
        {
            var vertex = new RoundVertex(maxMessages: 1);
            var collector = await SetupVertex(vertex);

            // One input, the order across inputs is not given
            await SendQueued(vertex, (0, Message("a")), (0, Message("b")), (0, Message("c")));

            Assert.Equal(new[] { "out-a", "out-b", "out-c" }, await ReceiveNames(collector, vertex, 3));
            Assert.Equal(new[] { "0:a", "0:b", "0:c" }, vertex.Calls);
        }

        [Fact]
        public async Task AVertexThatDoesNotHandleRoundsGetsTheirMessagesOneByOne()
        {
            var vertex = new RecordingVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            // One input, the order across inputs is not given
            await SendQueued(vertex, (0, Message("a")), (0, Message("b")), (0, Message("c")));

            Assert.Equal(new[] { "out-a", "out-b", "out-c" }, await ReceiveNames(collector, vertex, 3));
            Assert.Equal(new[] { "0:a", "0:b", "0:c" }, vertex.Calls);
        }

        [Fact]
        public async Task TheMessagesOfARoundAreReturnedWhenItsOutputIsRead()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);
            var b = Message("b");
            var c = Message("c");

            await SendQueued(vertex, (0, Message("a")), (0, b), (1, c));
            var outputs = new List<StreamMessage<Payload>>();
            for (int i = 0; i < 3; i++)
            {
                outputs.Add(Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex)));
            }
            // The returns come when the vertex asks the round for more and gets none, a checkpoint through both inputs is behind that
            await vertex.Targets[0].SendAsync(new Checkpoint(0, 1, 1));
            await vertex.Targets[1].SendAsync(new Checkpoint(0, 1, 1));
            Assert.IsAssignableFrom<ICheckpointEvent>(await ReceiveWithTimeout(collector, vertex));

            Assert.Equal(1, b.Data.Returned);
            Assert.Equal(1, c.Data.Returned);
            // One link, so each output is rented once
            Assert.All(outputs, x => Assert.Equal(1, x.Data.Rented));
        }

        [Fact]
        public async Task AFailureInARoundFaultsTheVertex()
        {
            var vertex = new RoundVertex(maxMessages: 100) { FailOn = "c" };
            await SetupVertex(vertex);

            await SendQueued(vertex, (0, Message("a")), (0, Message("b")), (1, Message("c")));

            var failure = await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Contains("Injected failure in a round", failure.ToString());
        }

        [Fact]
        public async Task AFailedRoundReturnsItsInputRents()
        {
            var vertex = new RoundVertex(maxMessages: 100) { FailOn = "c" };
            await SetupVertex(vertex);
            var b = Message("b");
            var c = Message("c");
            b.Data.Rent(1);
            c.Data.Rent(1);

            await SendQueued(vertex, (0, Message("a")), (0, b), (1, c));
            var failure = await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Contains("Injected failure in a round", failure.ToString());
            await vertex.DisposeAsync();

            Assert.Equal(1, b.Data.Returned);
            Assert.Equal(1, c.Data.Returned);
        }

        [Fact]
        public async Task AStoppedVertexReleasesMessagesWaitingInItsFunnel()
        {
            var vertex = new RoundVertex(maxMessages: 1);
            await SetupVertex(vertex);
            await vertex.Targets[0].SendAsync(Message("a"));
            await vertex.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var b = Message("b");
            var c = Message("c");
            b.Data.Rent(1);
            c.Data.Rent(1);
            await vertex.Targets[0].SendAsync(b);
            await vertex.Targets[0].SendAsync(c);
            var deadline = Stopwatch.StartNew();
            while (vertex.Queued != 2)
            {
                Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(10));
                await Task.Yield();
            }

            vertex.Complete();
            vertex.Gate.SetResult();
            try
            {
                await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch (OperationCanceledException)
            {
            }
            // Before the vertex is disposed: completing it is what lets go of them
            Assert.Equal(0, vertex.Queued);
            Assert.Equal(1, b.Data.Returned);
            Assert.Equal(1, c.Data.Returned);
            await vertex.DisposeAsync();

            Assert.Equal(1, b.Data.Returned);
            Assert.Equal(1, c.Data.Returned);
        }

        [Fact]
        public async Task AFaultedVertexReleasesMessagesWaitingInItsFunnel()
        {
            var vertex = new RoundVertex(maxMessages: 1);
            await SetupVertex(vertex);
            await vertex.Targets[0].SendAsync(Message("a"));
            await vertex.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var b = Message("b");
            var c = Message("c");
            await vertex.Targets[0].SendAsync(b);
            await vertex.Targets[0].SendAsync(c);
            var deadline = Stopwatch.StartNew();
            while (vertex.Queued != 2)
            {
                Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(10));
                await Task.Delay(1);
            }

            vertex.Fault(new InvalidOperationException("Faulted from outside"));
            vertex.Gate.SetResult();
            await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));

            Assert.Equal(0, vertex.Queued);
            Assert.Equal(1, b.Data.Returned);
            Assert.Equal(1, c.Data.Returned);
        }

        [Fact]
        public async Task ACheckpointIsSentOnceEveryInputHasGivenItsOwn()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            await SendQueued(vertex, (0, Message("a")), (1, Message("b")), (0, new Checkpoint(0, 1, 1)));
            Assert.Equal(new[] { "out-a", "out-b" }, await ReceiveNames(collector, vertex, 2));

            // The checkpoint gates its input until the other one has given its own
            var gated = vertex.Targets[0].SendAsync(Message("gated"));
            Assert.False(gated.IsCompleted, "The checkpoint did not gate its input");
            await vertex.Targets[1].SendAsync(new Checkpoint(0, 1, 1));

            Assert.Equal(new[] { "Checkpoint", "out-gated" }, await ReceiveNames(collector, vertex, 2));
            Assert.True(await gated);
        }

        [Fact]
        public async Task TheVertexCompletesWhenItsInputsDo()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            await SendQueued(vertex, (0, Message("a")), (1, Message("b")));
            await ReceiveNames(collector, vertex, 2);
            vertex.Complete();

            // Completing cancels what is pending, as in the vertex that takes one message at a time
            await Task.WhenAny(vertex.Completion, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(vertex.Completion.IsCompleted);
        }

        [Fact]
        public async Task AVertexThatFaultsOnItsOwnLetsGoOfWhatWaitsAndTakesNoMore()
        {
            var vertex = new RoundVertex(maxMessages: 1, boundedCapacity: 2) { FailOn = "a" };
            await SetupVertex(vertex);
            var b = Message("b");
            var c = Message("c");
            var d = Message("d");
            var e = Message("e");

            await vertex.Targets[0].SendAsync(Message("a"));
            await vertex.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await vertex.Targets[0].SendAsync(b);
            await vertex.Targets[0].SendAsync(c);
            var deadline = Stopwatch.StartNew();
            while (vertex.Queued != 2)
            {
                Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(10));
                await Task.Delay(1);
            }
            // With two events waiting the queue is full, these stay with the inputs
            await vertex.Targets[0].SendAsync(d);
            await vertex.Targets[1].SendAsync(e);

            vertex.Gate.SetResult();
            await Assert.ThrowsAnyAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            // Before the vertex is disposed, which lets go of them too
            deadline.Restart();
            while (b.Data.Returned != 1 || c.Data.Returned != 1)
            {
                Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(10));
                await Task.Delay(1);
            }
            Assert.Equal(0, vertex.Queued);
            await vertex.DisposeAsync();

            Assert.Equal(0, vertex.Queued);
            Assert.Equal(1, b.Data.Returned);
            Assert.Equal(1, c.Data.Returned);
        }

        [Fact]
        public async Task AFaultedInputTargetReleasesMessagesWaitingInTheFunnel()
        {
            var vertex = new RoundVertex(maxMessages: 1);
            await SetupVertex(vertex);
            await vertex.Targets[0].SendAsync(Message("a"));
            await vertex.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var b = Message("b");
            var c = Message("c");
            b.Data.Rent(1);
            c.Data.Rent(1);
            await vertex.Targets[0].SendAsync(b);
            await vertex.Targets[0].SendAsync(c);
            var deadline = Stopwatch.StartNew();
            while (vertex.Queued != 2)
            {
                Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(10));
                await Task.Yield();
            }

            vertex.Targets[0].Fault(new InvalidOperationException("Upstream target faulted"));
            await Assert.ThrowsAnyAsync<Exception>(() => vertex.Targets[0].Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            // The gate stays closed until the fault has reached the block, which then takes nothing more
            var block = (ITargetBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<Payload>)
                .GetField("_transformBlock", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(vertex)!;
            var faulted = Stopwatch.StartNew();
            while (block.OfferMessage(new DataflowMessageHeader(1), default, null, false) != DataflowMessageStatus.DecliningPermanently)
            {
                Assert.True(faulted.Elapsed < TimeSpan.FromSeconds(10));
                await Task.Delay(1);
            }
            vertex.Gate.SetResult();
            var thrown = await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Contains("Upstream target faulted", thrown.ToString());
            await vertex.DisposeAsync();

            // Only the message that was running was handled, the two that waited were let go of
            Assert.Equal(new[] { "0:a" }, vertex.Calls);
            Assert.Equal(0, vertex.Queued);
            Assert.Equal(1, b.Data.Returned);
            Assert.Equal(1, c.Data.Returned);
        }

        [Fact]
        public async Task DisposingWaitsForTheReleaseTheEndOfTheBlockStarted()
        {
            var vertex = new RoundVertex(maxMessages: 1, boundedCapacity: 2) { FailOn = "a" };
            await SetupVertex(vertex);
            var b = Message("b");
            b.Data.Rent(1);
            var returning = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var letReturn = new ManualResetEventSlim(false);
            b.Data.Returning = () =>
            {
                returning.TrySetResult();
                letReturn.Wait(TimeSpan.FromSeconds(10));
            };

            var funnel = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<Payload>)
                .GetField("_funnel", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(vertex)!;
            await vertex.Targets[0].SendAsync(Message("a"));
            await vertex.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await vertex.Targets[0].SendAsync(b);
            Assert.True(await funnel.OutputAvailableAsync().WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(1, vertex.Queued);

            vertex.Gate.SetResult();
            // The end of the block has taken b and is returning it
            await returning.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await funnel.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            try
            {
                var disposing = vertex.DisposeAsync().AsTask();
                Assert.False(disposing.IsCompleted);
                letReturn.Set();
                await disposing.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, b.Data.Returned);
            }
            finally
            {
                letReturn.Set();
            }
        }

        [Fact]
        public async Task TheVertexCompletesWhenAllItsInputsHave()
        {
            var vertex = new RoundVertex(maxMessages: 100);
            var collector = await SetupVertex(vertex);

            vertex.Targets[0].Complete();
            // One input that has completed does not close the others
            await SendQueued(vertex, (1, Message("b")));
            await ReceiveNames(collector, vertex, 1);
            Assert.False(vertex.Completion.IsCompleted);

            vertex.Targets[1].Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        }

        [Fact]
        public async Task DisposingAVertexCompletesItsInputsAndFunnelBeforeDraining()
        {
            var vertex = new RoundVertex(maxMessages: 1, boundedCapacity: 2);
            await SetupVertex(vertex);
            var b = Message("b");
            var c = Message("c");
            var d = Message("d");
            var e = Message("e");
            b.Data.Rent(1);
            c.Data.Rent(1);
            d.Data.Rent(1);
            e.Data.Rent(1);

            await vertex.Targets[0].SendAsync(Message("a"));
            await vertex.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await vertex.Targets[0].SendAsync(b);
            await vertex.Targets[0].SendAsync(c);
            var deadline = Stopwatch.StartNew();
            while (vertex.Queued != 2)
            {
                Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(10));
                await Task.Yield();
            }
            // Fill Targets[0] (boundedCapacity: 2) behind the full funnel so a third offer waits on Targets[0]
            await vertex.Targets[0].SendAsync(d);
            await vertex.Targets[0].SendAsync(e);
            Task<bool> waitingOnInput = vertex.Targets[0].SendAsync(Message("f"));
            Assert.False(waitingOnInput.IsCompleted);

            try
            {
                await vertex.DisposeAsync();
                bool acceptedAfterDispose = await waitingOnInput.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.False(acceptedAfterDispose);
                Assert.Equal(0, vertex.Queued);
                Assert.Equal(1, b.Data.Returned);
                Assert.Equal(1, c.Data.Returned);
            }
            finally
            {
                vertex.Gate.TrySetResult();
            }
        }

        private sealed class DisposeDuringConsumeSource : ISourceBlock<KeyValuePair<int, IStreamEvent>>
        {
            private readonly RecordingVertex _vertex;
            private readonly KeyValuePair<int, IStreamEvent> _message;
            private bool _consumed;
            public readonly TaskCompletionSource Consumed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public Task? Disposing;

            public DisposeDuringConsumeSource(RecordingVertex vertex, IStreamEvent message)
            {
                _vertex = vertex;
                _message = new KeyValuePair<int, IStreamEvent>(0, message);
            }

            public Task Completion => Consumed.Task;
            public void Complete() { }
            public void Fault(Exception exception) => Consumed.TrySetException(exception);
            public IDisposable LinkTo(ITargetBlock<KeyValuePair<int, IStreamEvent>> target, DataflowLinkOptions linkOptions) => throw new NotSupportedException();
            public bool ReserveMessage(DataflowMessageHeader header, ITargetBlock<KeyValuePair<int, IStreamEvent>> target) => !_consumed;
            public void ReleaseReservation(DataflowMessageHeader header, ITargetBlock<KeyValuePair<int, IStreamEvent>> target) { }

            public KeyValuePair<int, IStreamEvent> ConsumeMessage(DataflowMessageHeader header, ITargetBlock<KeyValuePair<int, IStreamEvent>> target, out bool messageConsumed)
            {
                messageConsumed = !_consumed;
                if (!messageConsumed)
                {
                    return default;
                }
                _consumed = true;
                // Disposal starts while the consume holds the message
                Disposing = _vertex.DisposeAsync().AsTask();
                Consumed.TrySetResult();
                return _message;
            }
        }

        [Fact]
        public async Task DisposingDuringPostponedConsumptionDoesNotPublishAfterTheDrain()
        {
            var vertex = new RoundVertex(maxMessages: 1, boundedCapacity: 2);
            await SetupVertex(vertex);
            await vertex.Targets[0].SendAsync(Message("a"));
            await vertex.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            var b = Message("b");
            var c = Message("c");
            var late = Message("late");
            b.Data.Rent(1);
            c.Data.Rent(1);
            late.Data.Rent(1);
            await vertex.Targets[0].SendAsync(b);
            await vertex.Targets[0].SendAsync(c);
            var deadline = Stopwatch.StartNew();
            while (vertex.Queued != 2)
            {
                Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(10));
                await Task.Yield();
            }
            var funnel = (BufferBlock<KeyValuePair<int, IStreamEvent>>)typeof(MultipleInputRoundVertex<Payload>)
                .GetField("_funnel", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(vertex)!;
            var source = new DisposeDuringConsumeSource(vertex, late);
            try
            {
                Assert.Equal(DataflowMessageStatus.Postponed, ((ITargetBlock<KeyValuePair<int, IStreamEvent>>)funnel)
                    .OfferMessage(new DataflowMessageHeader(1), default, source, consumeToAccept: true));
                Assert.True(funnel.TryReceive(out var removed));
                ((StreamMessage<Payload>)removed.Value).Data.Return();
                await source.Consumed.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await source.Disposing!.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(await funnel.OutputAvailableAsync().WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Equal(1, late.Data.Returned);
                Assert.Equal(0, vertex.Queued);
            }
            finally
            {
                while (funnel.TryReceive(out var remaining))
                {
                    ((StreamMessage<Payload>)remaining.Value).Data.Return();
                }
                vertex.Gate.TrySetResult();
                vertex.Complete();
                try
                {
                    await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
                }
                catch (OperationCanceledException)
                {
                }
            }
        }

        private sealed class WatermarkTrackingRoundVertex : MultipleInputRoundVertex<Payload>
        {
            private readonly List<Payload>[] _pending;
            private readonly List<(string Expected, TaskCompletionSource Tcs)> _waiters = new();
            public readonly List<string> Events = new List<string>();

            public WatermarkTrackingRoundVertex(int maxDegreeOfParallelism, int inputs = 2)
                : base(inputs, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = maxDegreeOfParallelism })
            {
                _pending = Enumerable.Range(0, inputs).Select(_ => new List<Payload>()).ToArray();
            }

            public override string DisplayName => "wm-round";
            protected override int MaxRoundMessages => 1;

            internal ControlTargetLease LeaseForTests => CurrentControlTargetLease!;

            private void RecordEventLocked(string ev)
            {
                Events.Add(ev);
                for (int i = _waiters.Count - 1; i >= 0; i--)
                {
                    if (_waiters[i].Expected == ev)
                    {
                        _waiters[i].Tcs.TrySetResult();
                        _waiters.RemoveAt(i);
                    }
                }
            }

            public Task WaitForEventAsync(string expected)
            {
                lock (Events)
                {
                    if (Events.Contains(expected))
                    {
                        return Task.CompletedTask;
                    }
                    var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _waiters.Add((expected, tcs));
                    return tcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
                }
            }

            public override IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
            {
                lock (Events)
                {
                    _pending[targetId].Add(msg);
                    RecordEventLocked($"recv:{targetId}:{msg.Name}");
                }
                return EmptyAsyncEnumerable<Payload>.Instance;
            }

            protected override async IAsyncEnumerable<Payload> OnInputWatermark(int targetId)
            {
                List<Payload> toEmit;
                lock (Events)
                {
                    RecordEventLocked($"input_wm:{targetId}");
                    toEmit = new List<Payload>(_pending[targetId]);
                    _pending[targetId].Clear();
                }
                foreach (var p in toEmit)
                {
                    yield return new Payload($"flush-{targetId}-{p.Name}");
                }
                await Task.CompletedTask;
            }

            protected override async IAsyncEnumerable<Payload> OnWatermark(Watermark watermark)
            {
                List<(int Id, Payload Payload)> toEmit = new();
                lock (Events)
                {
                    RecordEventLocked("combined_wm");
                    for (int i = 0; i < _pending.Length; i++)
                    {
                        foreach (var p in _pending[i])
                        {
                            toEmit.Add((i, p));
                        }
                        _pending[i].Clear();
                    }
                }
                foreach (var (id, p) in toEmit)
                {
                    yield return new Payload($"wm-{id}-{p.Name}");
                }
                await Task.CompletedTask;
            }

            public override IAsyncEnumerable<Payload> OnTrigger(string name, object? state) => EmptyAsyncEnumerable<Payload>.Instance;
            public override Task OnCheckpoint() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private sealed class WatermarkTrackingPlainVertex : MultipleInputVertex<Payload>
        {
            private readonly List<Payload>[] _pending;
            private readonly List<(string Expected, TaskCompletionSource Tcs)> _waiters = new();
            public readonly List<string> Events = new List<string>();

            public WatermarkTrackingPlainVertex(int maxDegreeOfParallelism, int inputs = 2)
                : base(inputs, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = maxDegreeOfParallelism })
            {
                _pending = Enumerable.Range(0, inputs).Select(_ => new List<Payload>()).ToArray();
            }

            public override string DisplayName => "wm-plain";

            internal ControlTargetLease LeaseForTests => CurrentControlTargetLease!;

            private void RecordEventLocked(string ev)
            {
                Events.Add(ev);
                for (int i = _waiters.Count - 1; i >= 0; i--)
                {
                    if (_waiters[i].Expected == ev)
                    {
                        _waiters[i].Tcs.TrySetResult();
                        _waiters.RemoveAt(i);
                    }
                }
            }

            public Task WaitForEventAsync(string expected)
            {
                lock (Events)
                {
                    if (Events.Contains(expected))
                    {
                        return Task.CompletedTask;
                    }
                    var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _waiters.Add((expected, tcs));
                    return tcs.Task.WaitAsync(TimeSpan.FromSeconds(10));
                }
            }

            public override IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
            {
                lock (Events)
                {
                    _pending[targetId].Add(msg);
                    RecordEventLocked($"recv:{targetId}:{msg.Name}");
                }
                return EmptyAsyncEnumerable<Payload>.Instance;
            }

            protected override async IAsyncEnumerable<Payload> OnInputWatermark(int targetId)
            {
                List<Payload> toEmit;
                lock (Events)
                {
                    RecordEventLocked($"input_wm:{targetId}");
                    toEmit = new List<Payload>(_pending[targetId]);
                    _pending[targetId].Clear();
                }
                foreach (var p in toEmit)
                {
                    yield return new Payload($"flush-{targetId}-{p.Name}");
                }
                await Task.CompletedTask;
            }

            protected override async IAsyncEnumerable<Payload> OnWatermark(Watermark watermark)
            {
                List<(int Id, Payload Payload)> toEmit = new();
                lock (Events)
                {
                    RecordEventLocked("combined_wm");
                    for (int i = 0; i < _pending.Length; i++)
                    {
                        foreach (var p in _pending[i])
                        {
                            toEmit.Add((i, p));
                        }
                        _pending[i].Clear();
                    }
                }
                foreach (var (id, p) in toEmit)
                {
                    yield return new Payload($"wm-{id}-{p.Name}");
                }
                await Task.CompletedTask;
            }

            public override IAsyncEnumerable<Payload> OnTrigger(string name, object? state) => EmptyAsyncEnumerable<Payload>.Instance;
            public override Task OnCheckpoint() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        private async Task<(IStreamVertex Vertex, ITargetBlock<IStreamEvent>[] Targets, List<string> Events, Func<string, Task> WaitForEventAsync, BufferBlock<IStreamEvent> Collector)> SetupWatermarkVertex(bool useRoundVertex, int maxDop, StubVertexHandler? handler = null, int inputs = 2)
        {
            var collector = new BufferBlock<IStreamEvent>();
            handler ??= new StubVertexHandler();
            if (useRoundVertex)
            {
                var v = new WatermarkTrackingRoundVertex(maxDop, inputs);
                _vertices.Add(v);
                v.Setup(handler.StreamName, "op");
                v.LinkTo(collector, new DataflowLinkOptions());
                v.CreateBlock();
                v.Link();
                await v.Initialize("op", 0, 0, handler, null);
                return (v, v.Targets, v.Events, v.WaitForEventAsync, collector);
            }
            else
            {
                var v = new WatermarkTrackingPlainVertex(maxDop, inputs);
                _vertices.Add(v);
                v.Setup(handler.StreamName, "op");
                v.LinkTo(collector, new DataflowLinkOptions());
                v.CreateBlock();
                v.Link();
                await v.Initialize("op", 0, 0, handler, null);
                return (v, v.Targets, v.Events, v.WaitForEventAsync, collector);
            }
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task OnInputWatermark_EarlyInputWatermarkFlushesInputWithoutForwardingWatermark(bool useRoundVertex, int maxDop)
        {
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop);

            await targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s0" }));
            await targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s1" }));
            var initOut = await ReceiveWithTimeout(collector, vertex);
            Assert.IsType<InitWatermarksEvent>(initOut);

            // Wait for recv before watermark so multi-DOP workers cannot reorder data behind watermark.
            await targets[1].SendAsync(Message("r1"));
            await waitForEventAsync("recv:1:r1");
            await targets[1].SendAsync(new Watermark("s1", LongWatermarkValue.Create(10)));

            var flushedRight = await ReceiveWithTimeout(collector, vertex);
            var rightMsg = Assert.IsType<StreamMessage<Payload>>(flushedRight);
            Assert.Equal("flush-1-r1", rightMsg.Data.Name);
            lock (events)
            {
                Assert.Contains("input_wm:1", events);
                Assert.DoesNotContain("combined_wm", events);
            }

            // Send Input 0 data + Watermark; verify next downstream event is wm-0-l1 (no premature watermark before it).
            await targets[0].SendAsync(Message("l1"));
            await waitForEventAsync("recv:0:l1");
            await targets[0].SendAsync(new Watermark("s0", LongWatermarkValue.Create(20)));

            var flushedLeft = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal("wm-0-l1", flushedLeft.Data.Name);
            var combinedWm = Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal(20L, ((LongWatermarkValue)combinedWm.Watermarks["s0"]).Value);
            Assert.Equal(10L, ((LongWatermarkValue)combinedWm.Watermarks["s1"]).Value);

            lock (events)
            {
                Assert.Equal(1, events.Count(e => e == "input_wm:1"));
                Assert.Equal(0, events.Count(e => e == "input_wm:0"));
                Assert.Equal(1, events.Count(e => e == "combined_wm"));
            }
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task OnInputWatermark_AllInitialDataDoneWithoutWatermark_FlushesEveryInputBeforeForwardingMarker(bool useRoundVertex, int maxDop)
        {
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop);

            await targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string>()));
            await targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string>()));
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            await targets[1].SendAsync(Message("r_init"));
            await waitForEventAsync("recv:1:r_init");
            await targets[1].SendAsync(new InitialDataDoneEvent());

            var rightOut = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal("flush-1-r_init", rightOut.Data.Name);

            // Next output after Input 0 must be flush-0-l_init followed by a single InitialDataDoneEvent.
            await targets[0].SendAsync(Message("l_init"));
            await waitForEventAsync("recv:0:l_init");
            await targets[0].SendAsync(new InitialDataDoneEvent());

            var leftOut = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal("flush-0-l_init", leftOut.Data.Name);
            Assert.IsType<InitialDataDoneEvent>(await ReceiveWithTimeout(collector, vertex));

            lock (events)
            {
                Assert.Contains("input_wm:1", events);
                Assert.Contains("input_wm:0", events);
                Assert.DoesNotContain("combined_wm", events);
            }
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task OnInputWatermark_UnchangedCombinedWatermark_FlushesWithoutDuplicateDownstreamWatermark(bool useRoundVertex, int maxDop)
        {
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop);

            await targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s0" }));
            await targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s1" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            // First watermark pair establishes _previousWatermark = { s0: 10, s1: 10 }.
            await targets[0].SendAsync(new Watermark("s0", LongWatermarkValue.Create(10)));
            await waitForEventAsync("input_wm:0");
            await targets[1].SendAsync(new Watermark("s1", LongWatermarkValue.Create(10)));
            Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));

            // Second pair sends data with the SAME watermark values -> combined OnWatermark is skipped,
            // so BOTH inputs still flush via OnInputWatermark without forwarding a duplicate Watermark.
            await targets[1].SendAsync(Message("r_same"));
            await waitForEventAsync("recv:1:r_same");
            await targets[1].SendAsync(new Watermark("s1", LongWatermarkValue.Create(10)));
            var rOut = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal("flush-1-r_same", rOut.Data.Name);

            await targets[0].SendAsync(Message("l_same"));
            await waitForEventAsync("recv:0:l_same");
            await targets[0].SendAsync(new Watermark("s0", LongWatermarkValue.Create(10)));
            var lOut = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal("flush-0-l_same", lOut.Data.Name);

            // Sentinel checkpoint proves no duplicate Watermark arrived after l_same.
            var cp = new Checkpoint(0, 1, 1);
            await targets[0].SendAsync(cp);
            await targets[1].SendAsync(cp);
            Assert.IsType<Checkpoint>(await ReceiveWithTimeout(collector, vertex));

            lock (events)
            {
                Assert.Equal(1, events.Count(e => e == "combined_wm"));
                Assert.Contains("input_wm:1", events);
                Assert.Contains("input_wm:0", events);
            }
        }

        private static IngressOutput<Payload> CreateSourceOutput(ITargetBlock<IStreamEvent> target)
        {
            // A new output starts inside the checkpoint lock
            return new IngressOutput<Payload>(new IngressState<Payload>
            {
                _checkpointLock = new SemaphoreSlim(0, 1),
                _tokenSource = new CancellationTokenSource(),
                _vertexHandler = new StubVertexHandler(),
                _linkCount = 1
            }, target);
        }

        /// <summary>
        /// Restarts a source in its own substream, the operators after it keep running.
        /// </summary>
        private static IngressOutput<Payload> RestartSourceOutput(IngressOutput<Payload> source, ITargetBlock<IStreamEvent> target)
        {
            source.Dispose();
            var restarted = CreateSourceOutput(target);
            restarted.RestoreSentWatermarks(source.GetSentWatermarks());
            return restarted;
        }

        /// <summary>
        /// Operators after the vertex hold their results until a watermark reaches them.
        /// </summary>
        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task SourceRepeatsWatermarkValueAfterNewData_WatermarkIsForwarded(bool useRoundVertex, int maxDop)
        {
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop);
            using var source = CreateSourceOutput(targets[0]);

            await targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s0" }));
            await targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s1" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            await targets[1].SendAsync(new Watermark("s1", LongWatermarkValue.Create(10)));
            await waitForEventAsync("input_wm:1");
            await source.SendAsync(new Payload("first"));
            await waitForEventAsync("recv:0:first");
            await source.SendWatermark(new Watermark("s0", LongWatermarkValue.Create(10)));
            Assert.Equal("wm-0-first", Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex)).Data.Name);
            Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));

            await source.SendAsync(new Payload("second"));
            await waitForEventAsync("recv:0:second");
            await source.SendWatermark(new Watermark("s0", LongWatermarkValue.Create(10)));

            // Everything before the checkpoint belongs to the second batch
            var cp = new Checkpoint(0, 1, 1);
            await targets[0].SendAsync(cp);
            await targets[1].SendAsync(cp);
            var afterSecond = new List<IStreamEvent>();
            while (afterSecond.Count == 0 || afterSecond[^1] is not Checkpoint)
            {
                afterSecond.Add(await ReceiveWithTimeout(collector, vertex));
            }

            Assert.Equal("wm-0-second", Assert.IsType<StreamMessage<Payload>>(afterSecond[0]).Data.Name);
            var forwarded = Assert.IsType<Watermark>(afterSecond[1]);
            Assert.Equal(10L, ((LongWatermarkValue)forwarded.Watermarks["s0"]).Value);
            Assert.Equal(3, afterSecond.Count);
        }

        /// <summary>
        /// Forwarding on the first path would release results from half the data.
        /// </summary>
        [Theory]
        [InlineData(true, 1, false)]
        [InlineData(true, 2, false)]
        [InlineData(false, 1, false)]
        [InlineData(false, 2, false)]
        [InlineData(true, 1, true)]
        [InlineData(true, 2, true)]
        [InlineData(false, 1, true)]
        [InlineData(false, 2, true)]
        public async Task SourceRepeatsWatermarkValueAfterNewData_WaitsForBothPathsFromTheSource(bool useRoundVertex, int maxDop, bool restartSource)
        {
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop);
            var sent = new BufferBlock<IStreamEvent>();
            var source = CreateSourceOutput(sent);

            await targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "shared" }));
            await targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "shared" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            for (int batch = 0; batch < 4; batch++)
            {
                if (restartSource && batch == 2)
                {
                    source = RestartSourceOutput(source, sent);
                }
                await source.SendAsync(new Payload("b" + batch));
                await source.SendWatermark(new Watermark("shared", LongWatermarkValue.Create(10)));
                Assert.IsType<StreamMessage<Payload>>(await sent.ReceiveAsync());
                var watermark = Assert.IsType<Watermark>(await sent.ReceiveAsync());

                for (int input = 0; input < 2; input++)
                {
                    await targets[input].SendAsync(Message($"b{batch}"));
                    await waitForEventAsync($"recv:{input}:b{batch}");
                    await targets[input].SendAsync(watermark);
                    var output = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex));
                    // Only the second path completes the watermark
                    Assert.Equal(input == 0 ? $"flush-0-b{batch}" : $"wm-1-b{batch}", output.Data.Name);
                }
                Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));
            }
            source.Dispose();
        }

        /// <summary>
        /// Two reads of one table count the same batches, also when only one of them sent initial rows or restarted.
        /// </summary>
        [Theory]
        [InlineData(true, 1, false)]
        [InlineData(true, 2, false)]
        [InlineData(false, 1, false)]
        [InlineData(false, 2, false)]
        [InlineData(true, 1, true)]
        [InlineData(true, 2, true)]
        [InlineData(false, 1, true)]
        [InlineData(false, 2, true)]
        public async Task SeparateReadsOfOneTable_WaitForTheSameBatchOfBothReads(bool useRoundVertex, int maxDop, bool restartOneRead)
        {
            var (vertex, targets, _, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop);
            var sentFirst = new BufferBlock<IStreamEvent>();
            var sentSecond = new BufferBlock<IStreamEvent>();
            using var first = CreateSourceOutput(sentFirst);
            var second = CreateSourceOutput(sentSecond);

            await targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "users" }));
            await targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "users" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            async Task<string> Deliver(int input, BufferBlock<IStreamEvent> sent, string name)
            {
                Assert.IsType<StreamMessage<Payload>>(await sent.ReceiveAsync());
                var watermark = Assert.IsType<Watermark>(await sent.ReceiveAsync());
                await targets[input].SendAsync(Message(name));
                await waitForEventAsync($"recv:{input}:{name}");
                await targets[input].SendAsync(watermark);
                return Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex)).Data.Name;
            }

            // Only the first read sent rows in the initial load, so only it sent the first value
            await first.SendAsync(new Payload("f0"));
            await first.SendWatermark(new Watermark("users", LongWatermarkValue.Create(1)));
            Assert.Equal("flush-0-f0", await Deliver(0, sentFirst, "f0"));

            int batch = 1;
            foreach (var (value, batchId) in new[] { (2, 0), (2, 1), (2, 2), (3, 0), (3, 1) })
            {
                if (restartOneRead && batch == 3)
                {
                    second = RestartSourceOutput(second, sentSecond);
                }
                await first.SendAsync(new Payload("f" + batch));
                await first.SendWatermark(new Watermark("users", LongWatermarkValue.Create(value)));
                await second.SendAsync(new Payload("s" + batch));
                await second.SendWatermark(new Watermark("users", LongWatermarkValue.Create(value)));

                Assert.Equal($"flush-0-f{batch}", await Deliver(0, sentFirst, "f" + batch));
                Assert.Equal($"wm-1-s{batch}", await Deliver(1, sentSecond, "s" + batch));
                var forwarded = Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex)).Watermarks["users"];
                Assert.Equal(new LongWatermarkValue(value) { BatchID = batchId }, forwarded);
                batch++;
            }
            second.Dispose();
        }

        private static async Task SendInitWatermarks(ITargetBlock<IStreamEvent>[] targets, params string[] names)
        {
            for (int i = 0; i < targets.Length; i++)
            {
                await targets[i].SendAsync(new InitWatermarksEvent(new HashSet<string> { names[i] }));
            }
        }

        /// <summary>
        /// Starts the vertex again from the state of its last checkpoint.
        /// </summary>
        private static async Task RestartVertex(IStreamVertex vertex, StubVertexHandler handler, List<string> events)
        {
            vertex.CreateBlock();
            vertex.Link();
            await vertex.Initialize("op", 1, 1, handler, null);
            lock (events)
            {
                events.Clear();
            }
        }

        private static LongWatermarkValue Value(long value, long batchId) => new LongWatermarkValue(value) { BatchID = batchId };

        /// <summary>
        /// A read that loaded before the checkpoint has nothing to send after the restart, the rows of the other one must still be released.
        /// </summary>
        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task RestartBetweenTheLoadsOfTwoReads_WaitsForTheReadThatIsBehindOnly(bool useRoundVertex, int maxDop)
        {
            var handler = new StubVertexHandler();
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop, handler);
            await SendInitWatermarks(targets, "users", "users");
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            await targets[0].SendAsync(new Watermark("users", Value(1, 0)));
            await waitForEventAsync("input_wm:0");
            await targets[1].SendAsync(new Watermark("users", Value(1, 0)));
            Assert.Equal(Value(1, 0), Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex)).Watermarks["users"]);
            await targets[1].SendAsync(new Watermark("users", Value(2, 0)));
            await waitForEventAsync("input_wm:1");
            foreach (var target in targets)
            {
                await target.SendAsync(new Checkpoint(0, 1, 1));
            }
            // The first read has not reached the value, so nothing is sent on ahead of the checkpoint
            Assert.IsType<Checkpoint>(await ReceiveWithTimeout(collector, vertex));

            await RestartVertex(vertex, handler, events);
            await SendInitWatermarks(targets, "users", "users");
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));
            await targets[1].SendAsync(new Watermark("users", Value(3, 0)));
            await waitForEventAsync("input_wm:1");
            foreach (var target in targets)
            {
                await target.SendAsync(new InitialDataDoneEvent());
            }
            // Not a watermark, it would release the rows of one read without those of the other
            Assert.IsType<InitialDataDoneEvent>(await ReceiveWithTimeout(collector, vertex));

            foreach (var value in new[] { 2, 3 })
            {
                await targets[0].SendAsync(new Watermark("users", Value(value, 0)));
                Assert.Equal(Value(value, 0), Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex)).Watermarks["users"]);
            }
        }

        /// <summary>
        /// The input that sent its watermark before the restart is known, so the first one after it has all values.
        /// </summary>
        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task FirstWatermarkAfterARestart_IsForwardedWithTheValuesOfAllInputs(bool useRoundVertex, int maxDop)
        {
            var handler = new StubVertexHandler();
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop, handler);
            await SendInitWatermarks(targets, "s0", "s1");
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));
            await targets[0].SendAsync(new Watermark("s0", Value(10, 2)));
            await waitForEventAsync("input_wm:0");
            await targets[1].SendAsync(new Watermark("s1", Value(20, 0)));
            Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));
            foreach (var target in targets)
            {
                await target.SendAsync(new Checkpoint(0, 1, 1));
            }
            Assert.IsType<Checkpoint>(await ReceiveWithTimeout(collector, vertex));

            await RestartVertex(vertex, handler, events);
            await SendInitWatermarks(targets, "s0", "s1");
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));
            await targets[1].SendAsync(new InitialDataDoneEvent());
            await waitForEventAsync("input_wm:1");
            await targets[0].SendAsync(new Watermark("s0", Value(10, 2)));

            var forwarded = Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal(Value(10, 2), forwarded.Watermarks["s0"]);
            Assert.Equal(Value(20, 0), forwarded.Watermarks["s1"]);
        }

        /// <summary>
        /// Two reads that loaded the same rows at different times have split them in a different number of batches.
        /// </summary>
        [Theory]
        [InlineData(true, false)]
        [InlineData(true, true)]
        [InlineData(false, false)]
        [InlineData(false, true)]
        public async Task ReadsThatCountedTheirBatchesDifferently_AreForwardedAtTheCheckpoint(bool useRoundVertex, bool restart)
        {
            var handler = new StubVertexHandler();
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, 1, handler);
            await SendInitWatermarks(targets, "users", "users");
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            async Task<List<AbstractWatermarkValue>> ForwardedAheadOfCheckpoint()
            {
                foreach (var target in targets)
                {
                    await target.SendAsync(new Checkpoint(0, 1, 1));
                }
                var forwarded = new List<AbstractWatermarkValue>();
                while (await ReceiveWithTimeout(collector, vertex) is Watermark watermark)
                {
                    forwarded.Add(watermark.Watermarks["users"]);
                }
                return forwarded;
            }

            await targets[0].SendAsync(new Watermark("users", Value(1, 0)));
            await waitForEventAsync("input_wm:0");
            await targets[1].SendAsync(new Watermark("users", Value(1, 0)));
            Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));

            // The first read is done with the same rows at its first batch
            await targets[1].SendAsync(new Watermark("users", Value(1, 1)));
            await targets[1].SendAsync(new Watermark("users", Value(1, 2)));
            Assert.Equal(new[] { Value(1, 2) }, await ForwardedAheadOfCheckpoint());
            Assert.Empty(await ForwardedAheadOfCheckpoint());

            if (restart)
            {
                await RestartVertex(vertex, handler, events);
                await SendInitWatermarks(targets, "users", "users");
                Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));
                foreach (var target in targets)
                {
                    await target.SendAsync(new InitialDataDoneEvent());
                }
                Assert.IsType<InitialDataDoneEvent>(await ReceiveWithTimeout(collector, vertex));
                Assert.Empty(await ForwardedAheadOfCheckpoint());
            }

            // Both count on from the same number, the next batch waits for the other read again
            await targets[0].SendAsync(new Watermark("users", Value(1, 1)));
            await targets[1].SendAsync(new Watermark("users", Value(1, 3)));
            Assert.Equal(Value(1, 3), Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex)).Watermarks["users"]);
            Assert.Empty(await ForwardedAheadOfCheckpoint());

            // A new value that only one read has reached waits, in both directions and also at a checkpoint
            foreach (var (first, value) in new[] { (0, 2), (1, 3) })
            {
                await targets[first].SendAsync(new Watermark("users", Value(value, 0)));
                Assert.Empty(await ForwardedAheadOfCheckpoint());
                await targets[1 - first].SendAsync(new Watermark("users", Value(value, 0)));
                Assert.Equal(Value(value, 0), Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex)).Watermarks["users"]);
            }
        }

        /// <summary>
        /// A load without rows sends no watermark, so a table that is empty has no value on either input and none of them is ahead in it.
        /// </summary>
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ASharedNameThatNoInputHasSent_DoesNotBlockTheAlignmentOfAnother(bool useRoundVertex)
        {
            var (vertex, targets, _, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, 1);
            foreach (var target in targets)
            {
                await target.SendAsync(new InitWatermarksEvent(new HashSet<string> { "users", "flags" }));
            }
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            await targets[0].SendAsync(new Watermark("users", Value(1, 0)));
            await waitForEventAsync("input_wm:0");
            await targets[1].SendAsync(new Watermark("users", Value(1, 0)));
            Assert.Equal(Value(1, 0), Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex)).Watermarks["users"]);

            // The second read split the same rows in more batches, the first one never sends again
            await targets[1].SendAsync(new Watermark("users", Value(1, 1)));
            await targets[1].SendAsync(new Watermark("users", Value(1, 2)));
            foreach (var target in targets)
            {
                await target.SendAsync(new Checkpoint(0, 1, 1));
            }

            var forwarded = Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal(Value(1, 2), forwarded.Watermarks["users"]);
            Assert.IsType<Checkpoint>(await ReceiveWithTimeout(collector, vertex));
        }

        /// <summary>
        /// A full load whose filter passes no rows sends no watermark, so the other read of the same table is the only one with a value.
        /// Without the restart its watermark is sent on at the initial data and releases its rows, the restart must not change that.
        /// </summary>
        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task WatermarkOfTheOnlyReadWithRowsIsSentOnAtTheInitialDataAfterARestart(bool useRoundVertex, int maxDop)
        {
            var handler = new StubVertexHandler();
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop, handler);
            await SendInitWatermarks(targets, "users", "users");
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));
            await targets[0].SendAsync(new Watermark("users", Value(10, 0)));
            await waitForEventAsync("input_wm:0");
            // Before the InitialDataDone of the empty read, which is sent outside the checkpoint lock
            foreach (var target in targets)
            {
                await target.SendAsync(new Checkpoint(0, 1, 1));
            }
            Assert.IsType<Checkpoint>(await ReceiveWithTimeout(collector, vertex));

            await RestartVertex(vertex, handler, events);
            await SendInitWatermarks(targets, "users", "users");
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));
            foreach (var target in targets)
            {
                await target.SendAsync(new InitialDataDoneEvent());
            }

            Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task OnInputWatermark_InitialDataDoneAndUnchangedWatermarkSuppressedDuringIteration(bool useRoundVertex, int maxDop)
        {
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop);

            await targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s0" }));
            await targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s1" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            // Establish baseline watermark before entering iteration.
            await targets[0].SendAsync(new Watermark("s0", LongWatermarkValue.Create(10)));
            await waitForEventAsync("input_wm:0");
            await targets[1].SendAsync(new Watermark("s1", LongWatermarkValue.Create(10)));
            Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));

            // LockingEventPrepare marks _isInIteration = true.
            var cp = new Checkpoint(0, 1, 1);
            await targets[0].SendAsync(new LockingEventPrepare(cp, isInitEvent: true));
            Assert.IsType<LockingEventPrepare>(await ReceiveWithTimeout(collector, vertex));

            await targets[1].SendAsync(Message("iter_r"));
            await waitForEventAsync("recv:1:iter_r");
            await targets[1].SendAsync(new InitialDataDoneEvent());
            await targets[1].SendAsync(new Watermark("s1", LongWatermarkValue.Create(10)));

            // Checkpoint barrier guarantees both markers were processed without emitting input_wm:1.
            await targets[0].SendAsync(cp);
            await targets[1].SendAsync(cp);
            Assert.IsType<Checkpoint>(await ReceiveWithTimeout(collector, vertex));

            lock (events)
            {
                Assert.DoesNotContain("input_wm:1", events);
            }
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task OnInputWatermark_MixedInitialDataDoneAndWatermark_DuplicateIdd_AndSharedWatermarkName(bool useRoundVertex, int maxDop)
        {
            // Case 1 (I4/I5): Mixed InitialDataDoneEvent + Watermark and duplicate InitialDataDoneEvent.
            var (vertex, targets, events, waitForEventAsync, collector) = await SetupWatermarkVertex(useRoundVertex, maxDop);
            await targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s0" }));
            await targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string>()));
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(collector, vertex));

            await targets[1].SendAsync(Message("r_idd"));
            await waitForEventAsync("recv:1:r_idd");
            await targets[1].SendAsync(new InitialDataDoneEvent());
            Assert.Equal("flush-1-r_idd", Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex)).Data.Name);

            // Duplicate InitialDataDoneEvent on already-done input 1 flushes without emitting a premature marker.
            await targets[1].SendAsync(Message("r_dup"));
            await waitForEventAsync("recv:1:r_dup");
            await targets[1].SendAsync(new InitialDataDoneEvent());
            Assert.Equal("flush-1-r_dup", Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex)).Data.Name);

            await targets[0].SendAsync(Message("l_wm"));
            await waitForEventAsync("recv:0:l_wm");
            await targets[0].SendAsync(new Watermark("s0", LongWatermarkValue.Create(5)));
            Assert.Equal("wm-0-l_wm", Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, vertex)).Data.Name);
            var wm = Assert.IsType<Watermark>(await ReceiveWithTimeout(collector, vertex));
            Assert.Equal(5L, ((LongWatermarkValue)wm.Watermarks["s0"]).Value);

            // Case 2 (W5): Shared watermark name across both inputs advances combined min only once both report.
            var (sharedV, sharedT, sharedEv, sharedWait, sharedCol) = await SetupWatermarkVertex(useRoundVertex, maxDop);
            await sharedT[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "shared" }));
            await sharedT[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "shared" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveWithTimeout(sharedCol, sharedV));

            await sharedT[1].SendAsync(Message("r_sh"));
            await sharedWait("recv:1:r_sh");
            await sharedT[1].SendAsync(new Watermark("shared", LongWatermarkValue.Create(10)));
            Assert.Equal("flush-1-r_sh", Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(sharedCol, sharedV)).Data.Name);
            lock (sharedEv)
            {
                Assert.DoesNotContain("combined_wm", sharedEv);
            }

            await sharedT[0].SendAsync(Message("l_sh"));
            await sharedWait("recv:0:l_sh");
            await sharedT[0].SendAsync(new Watermark("shared", LongWatermarkValue.Create(5)));
            Assert.Equal("wm-0-l_sh", Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(sharedCol, sharedV)).Data.Name);
            var minWm = Assert.IsType<Watermark>(await ReceiveWithTimeout(sharedCol, sharedV));
            Assert.Equal(5L, ((LongWatermarkValue)minWm.Watermarks["shared"]).Value);
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task CompletedInput_LeavesTheOtherInputsOpen(bool useRoundVertex, int maxDop)
        {
            var (vertex, targets, _, waitForEventAsync, _) = await SetupWatermarkVertex(useRoundVertex, maxDop);

            targets[0].Complete();
            await targets[0].Completion.WaitAsync(TimeSpan.FromSeconds(10));

            for (int i = 0; i < 3; i++)
            {
                await targets[1].SendAsync(Message($"late{i}"));
                await waitForEventAsync($"recv:1:late{i}");
            }
            Assert.False(vertex.Completion.IsCompleted);

            targets[1].Complete();
            await vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10));
        }

        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task InputFaultAfterAnotherCompleted_FaultsTheVertex(bool useRoundVertex, int maxDop)
        {
            // The third input stays open, only the fault can end the vertex.
            var (vertex, targets, _, waitForEventAsync, _) = await SetupWatermarkVertex(useRoundVertex, maxDop, inputs: 3);

            targets[0].Complete();
            await targets[0].Completion.WaitAsync(TimeSpan.FromSeconds(10));
            await targets[1].SendAsync(Message("before"));
            await waitForEventAsync("recv:1:before");

            var expected = new InvalidOperationException("input fault");
            targets[1].Fault(expected);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Same(expected, ex);
            Assert.Single(vertex.Completion.Exception!.InnerExceptions);
        }

        // Fault cancels the vertex token before it faults the block, the cancel makes
        // the block decline so the fault is dropped and the vertex ends Canceled, which the engine's
        // failure watch (IsFaulted only) does not treat as a failure.
        [Theory]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        public async Task VertexFault_EndsFaultedNotCanceled(bool useRoundVertex, int maxDop)
        {
            var (vertex, _, _, _, _) = await SetupWatermarkVertex(useRoundVertex, maxDop);

            vertex.Fault(new InvalidOperationException("vertex fault"));

            var ex = await Record.ExceptionAsync(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.True(vertex.Completion.IsFaulted, $"Completion was {vertex.Completion.Status}");
            Assert.Contains("vertex fault", ex!.ToString());
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ControlTargetLease_FaultCapturedLifetime_FaultsRealBaseActor(bool useRoundVertex)
        {
            var (vertex, _, _, _, _) = await SetupWatermarkVertex(useRoundVertex, maxDop: 1);
            var lease = useRoundVertex
                ? ((WatermarkTrackingRoundVertex)vertex).LeaseForTests
                : ((WatermarkTrackingPlainVertex)vertex).LeaseForTests;

            Assert.False(lease.IsStoppingOrTerminal);
            lease.FaultCapturedLifetime(new InvalidOperationException("real lease fault"));

            var ex = await Assert.ThrowsAnyAsync<Exception>(() => vertex.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Contains("real lease fault", ex.ToString());
            Assert.True(lease.BlockLifetimeToken.IsCancellationRequested);
            Assert.True(lease.IsStoppingOrTerminal);
        }

        [Fact]
        public void CloneForSerialOuter_SetsEffectiveDopOneAndPreservesCallerOptions()
        {
            foreach (int dop in new[] { 1, 2, DataflowBlockOptions.Unbounded })
            {
                var original = new ExecutionDataflowBlockOptions
                {
                    BoundedCapacity = 42,
                    MaxDegreeOfParallelism = dop,
                    EnsureOrdered = true,
                    MaxMessagesPerTask = 7,
                    SingleProducerConstrained = true,
                    NameFormat = "custom_{0}"
                };
                var cloned = MultipleInputBlockOptionsHelper.CloneForSerialOuter(original);
                Assert.NotSame(original, cloned);
                Assert.Equal(dop, original.MaxDegreeOfParallelism);
                Assert.Equal(1, cloned.MaxDegreeOfParallelism);
                Assert.Equal(42, cloned.BoundedCapacity);
                Assert.Equal(7, cloned.MaxMessagesPerTask);
                Assert.True(cloned.EnsureOrdered);
                Assert.True(cloned.SingleProducerConstrained);
                Assert.Equal("custom_{0}", cloned.NameFormat);
                Assert.Same(original.TaskScheduler, cloned.TaskScheduler);
            }
        }

        private sealed class ParallelSuspensionVertex : MultipleInputVertex<Payload>
        {
            public readonly TaskCompletionSource Target0Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource ReleaseTarget0 = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Target1EnteredWhileTarget0Suspended = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private int _target0Active;

            public ParallelSuspensionVertex()
                : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 2 })
            {
            }

            public override string DisplayName => "parallel-suspend";

            public override async IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
            {
                if (targetId == 0)
                {
                    Volatile.Write(ref _target0Active, 1);
                    Target0Entered.TrySetResult();
                    await ReleaseTarget0.Task;
                    Volatile.Write(ref _target0Active, 0);
                }
                else if (Volatile.Read(ref _target0Active) == 1)
                {
                    Target1EnteredWhileTarget0Suspended.TrySetResult();
                }
                yield return new Payload($"out-{targetId}-{msg.Name}");
            }

            public override Task OnCheckpoint() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        [Fact]
        public async Task ParallelBaseVertex_ExecutesConcurrentReceiveCallbacksAtDop2()
        {
            var collector = new BufferBlock<IStreamEvent>();
            var handler = new StubVertexHandler();
            var v = new ParallelSuspensionVertex();
            _vertices.Add(v);
            v.Setup(handler.StreamName, "op");
            v.LinkTo(collector, new DataflowLinkOptions());
            v.CreateBlock();
            v.Link();
            await v.Initialize("op", 0, 0, handler, null);

            await v.Targets[0].SendAsync(Message("a"));
            await v.Target0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await v.Targets[1].SendAsync(Message("b"));
            await v.Target1EnteredWhileTarget0Suspended.Task.WaitAsync(TimeSpan.FromSeconds(10));
            v.ReleaseTarget0.TrySetResult();

            var first = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, v));
            var second = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, v));
            var names = new[] { first.Data.Name, second.Data.Name }.OrderBy(x => x).ToArray();
            Assert.Equal(new[] { "out-0-a", "out-1-b" }, names);
        }

        private sealed class ParallelModeRoundVertex : MultipleInputRoundVertex<Payload>
        {
            public readonly List<string> Calls = new();

            public ParallelModeRoundVertex()
                : base(2, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 2 })
            {
            }

            public override string DisplayName => "parallel-round-mode";
            protected override int MaxRoundMessages => 10;

            public override async IAsyncEnumerable<Payload> OnRecieve(int targetId, Payload msg, long time)
            {
                lock (Calls) { Calls.Add($"single:{targetId}:{msg.Name}"); }
                yield return new Payload($"out-{targetId}-{msg.Name}");
                await Task.CompletedTask;
            }

            public override async IAsyncEnumerable<Payload> OnRecieveRound(IReadOnlyList<RoundMessage<Payload>> messages, long time)
            {
                lock (Calls) { Calls.Add("round"); }
                foreach (var m in messages)
                {
                    yield return new Payload($"out-{m.TargetId}-{m.Message.Name}");
                }
                await Task.CompletedTask;
            }

            public override Task OnCheckpoint() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
        }

        [Fact]
        public async Task ParallelBaseRoundVertex_UsesParallelTransformPipelineAtDop2()
        {
            var collector = new BufferBlock<IStreamEvent>();
            var handler = new StubVertexHandler();
            var v = new ParallelModeRoundVertex();
            _vertices.Add(v);
            v.Setup(handler.StreamName, "op");
            v.LinkTo(collector, new DataflowLinkOptions());
            v.CreateBlock();
            v.Link();
            await v.Initialize("op", 0, 0, handler, null);

            var parallelField = typeof(MultipleInputRoundVertex<Payload>)
                .GetField("_parallelTransformBlock", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            Assert.NotNull(parallelField.GetValue(v));

            await v.Targets[0].SendAsync(Message("a"));
            await v.Targets[1].SendAsync(Message("b"));

            var first = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, v));
            var second = Assert.IsType<StreamMessage<Payload>>(await ReceiveWithTimeout(collector, v));
            var names = new[] { first.Data.Name, second.Data.Name }.OrderBy(x => x).ToArray();
            Assert.Equal(new[] { "out-0-a", "out-1-b" }, names);
            lock (v.Calls)
            {
                Assert.DoesNotContain("round", v.Calls);
            }
        }
    }
}
