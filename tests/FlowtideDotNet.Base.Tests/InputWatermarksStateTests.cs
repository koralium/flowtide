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
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Queue;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Base.Tests
{
    /// <summary>
    /// How the two vertices with several inputs save and restore their watermarks, also when a run is replaced in the middle of it.
    /// </summary>
    public class InputWatermarksStateTests
    {
        private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

        private sealed class Handler(IStateManagerClient stateClient) : IVertexHandler
        {
            public string OperatorId => "op";
            public string StreamName { get; } = $"stream-{Guid.NewGuid():N}";
            public IMeter Metrics { get; } = new FlowtideMeter(new Meter("test"), new TagList(), () => "test");
            public IStateManagerClient StateClient => stateClient;
            public ILoggerFactory LoggerFactory => NullLoggerFactory.Instance;
            public IOperatorMemoryManager MemoryManager => null!;
            public void ScheduleCheckpoint(TimeSpan time, long? checkpointVersion) { }
            public Task RegisterTrigger(string name, TimeSpan? scheduledInterval = null) => Task.CompletedTask;
            public Task FailAndRollback(Exception? exception = null, long? restoreVersion = null) => Task.CompletedTask;
        }

        /// <summary>
        /// Holds a caller until it is released.
        /// </summary>
        private sealed class Gate
        {
            private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public Task Entered => _entered.Task.WaitAsync(Timeout);

            public Task Pass()
            {
                _entered.TrySetResult();
                return _release.Task;
            }

            public void Release() => _release.TrySetResult();

            public void Fail(Exception exception) => _release.TrySetException(exception);
        }

        private sealed class GatedStateClient : IStateManagerClient
        {
            private sealed class GatedState<T>(GatedStateClient client, IObjectState<T> state) : IObjectState<T>
            {
                public T? Value { get => state.Value; set => state.Value = value; }

                public async ValueTask Commit()
                {
                    if (Interlocked.Exchange(ref client.CommitGate, null) is { } gate)
                    {
                        await gate.Pass();
                    }
                    await state.Commit();
                }
            }

            private readonly ObjectStateClientStub _states = new();
            public Gate? OpenGate;
            public Gate? CommitGate;

            public async ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name)
            {
                if (Interlocked.Exchange(ref OpenGate, null) is { } gate)
                {
                    await gate.Pass();
                }
                return new GatedState<T>(this, await _states.GetOrCreateObjectStateAsync<T>(name));
            }

            public bool StateExists(string name) => _states.StateExists(name);
            public IStateManagerClient GetChildManager(string name) => throw new NotSupportedException();
            public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V> => throw new NotSupportedException();
            public ValueTask<IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V> => throw new NotSupportedException();
            public ValueTask<IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(string name, FlowtideQueueOptions<V, TValueContainer> options)
                where TValueContainer : IValueContainer<V> => throw new NotSupportedException();
        }

        private interface ITestVertex : IStreamVertex
        {
            MultipleInputTargetHolder[] Inputs { get; }
            Func<Task> CheckpointCallback { get; set; }
            Func<Watermark, Task> WatermarkCallback { get; set; }
            Task Actor { get; }
        }

        private sealed class PlainVertex(ExecutionDataflowBlockOptions options) : MultipleInputVertex<string>(2, options), ITestVertex
        {
            public MultipleInputTargetHolder[] Inputs => Targets;
            public Func<Task> CheckpointCallback { get; set; } = () => Task.CompletedTask;
            public Func<Watermark, Task> WatermarkCallback { get; set; } = _ => Task.CompletedTask;
            public Task Actor => CurrentForegroundLifetime.ActorCompletion;
            public override string DisplayName => "plain";
            public override Task OnCheckpoint() => CheckpointCallback();
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => new SingleAsyncEnumerable<string>(msg);

            protected override async IAsyncEnumerable<string> OnWatermark(Watermark watermark)
            {
                await WatermarkCallback(watermark);
                yield break;
            }
        }

        private sealed class RoundVertex(ExecutionDataflowBlockOptions options) : MultipleInputRoundVertex<string>(2, options), ITestVertex
        {
            public MultipleInputTargetHolder[] Inputs => Targets;
            public Func<Task> CheckpointCallback { get; set; } = () => Task.CompletedTask;
            public Func<Watermark, Task> WatermarkCallback { get; set; } = _ => Task.CompletedTask;
            public Task Actor => CurrentForegroundLifetime.ActorCompletion;
            public override string DisplayName => "round";
            public override Task OnCheckpoint() => CheckpointCallback();
            public override Task Compact() => Task.CompletedTask;
            public override Task DeleteAsync() => Task.CompletedTask;
            protected override Task InitializeOrRestore(IStateManagerClient stateManagerClient) => Task.CompletedTask;
            public override IAsyncEnumerable<string> OnRecieve(int targetId, string msg, long time) => new SingleAsyncEnumerable<string>(msg);

            protected override async IAsyncEnumerable<string> OnWatermark(Watermark watermark)
            {
                await WatermarkCallback(watermark);
                yield break;
            }
        }

        private sealed class TestRun : IAsyncDisposable
        {
            private readonly BufferBlock<IStreamEvent> _output = new();

            public ITestVertex Vertex { get; }

            public TestRun(bool useRound, int maxDop = 1)
            {
                var options = new ExecutionDataflowBlockOptions { BoundedCapacity = 16, MaxDegreeOfParallelism = maxDop };
                Vertex = useRound ? new RoundVertex(options) : new PlainVertex(options);
                Vertex.Setup("stream", "op");
                ((ISourceBlock<IStreamEvent>)Vertex).LinkTo(_output, new DataflowLinkOptions());
            }

            /// <summary>
            /// Starts a new run, it replaces the one before.
            /// </summary>
            public Task Initialize(IStateManagerClient client)
            {
                Vertex.CreateBlock();
                Vertex.Link();
                return Vertex.Initialize("op", 0, 0, new Handler(client), null);
            }

            public async Task Start(IStateManagerClient client)
            {
                await Initialize(client);
                await SendToAll(new InitWatermarksEvent(new HashSet<string> { "users" }));
                Assert.IsType<InitWatermarksEvent>(await Receive());
            }

            /// <summary>
            /// With a name for each input, as when they read different tables.
            /// </summary>
            public async Task StartWithTwoTables(IStateManagerClient client)
            {
                await Initialize(client);
                await Send(0, new InitWatermarksEvent(new HashSet<string> { "a" }));
                await Send(1, new InitWatermarksEvent(new HashSet<string> { "b" }));
                Assert.IsType<InitWatermarksEvent>(await Receive());
            }

            public async Task SendRows(int input)
            {
                await Send(input, new StreamMessage<string>("row", 1));
                Assert.IsType<StreamMessage<string>>(await Receive());
            }

            public Task SendWatermark(int input, long value) => Send(input, new Watermark(input == 0 ? "a" : "b", new LongWatermarkValue(value)));

            public async Task ReceiveWatermark(long a, long? b)
            {
                var watermark = Assert.IsType<Watermark>(await Receive()).Watermarks;
                Assert.Equal(new LongWatermarkValue(a), watermark["a"]);
                Assert.Equal(b is { } value ? new LongWatermarkValue(value) : null, watermark["b"]);
            }

            public Task SendUsers(int input, long value, long batchId = 0)
            {
                return Send(input, new Watermark("users", new LongWatermarkValue(value) { BatchID = batchId }));
            }

            public async Task Send(int input, IStreamEvent streamEvent)
            {
                Assert.True(await Vertex.Inputs[input].SendAsync(streamEvent).WaitAsync(Timeout));
            }

            public async Task SendToAll(IStreamEvent streamEvent)
            {
                await Send(0, streamEvent);
                await Send(1, streamEvent);
            }

            public Task<IStreamEvent> Receive() => _output.ReceiveAsync(Timeout);

            public async Task ReceiveInitialDataDone(bool holdsWatermark)
            {
                Assert.Equal(holdsWatermark, Assert.IsType<InitialDataDoneEvent>(await Receive()).HoldsWatermark);
            }

            public async Task ReceiveUsers(long value, long batchId = 0)
            {
                Assert.Equal(new LongWatermarkValue(value) { BatchID = batchId }, Assert.IsType<Watermark>(await Receive()).Watermarks["users"]);
            }

            public async Task Checkpoint()
            {
                await SendToAll(new Checkpoint(0, 1, 1));
                Assert.IsType<Checkpoint>(await Receive());
            }

            public async ValueTask DisposeAsync()
            {
                Vertex.Fault(new InvalidOperationException("The test is done"));
                try { await Vertex.Completion.WaitAsync(Timeout); } catch (Exception e) when (e is not TimeoutException) { }
                await Vertex.DisposeAsync();
            }
        }

        private static async Task IgnoreCancel(Task task)
        {
            try { await task.WaitAsync(Timeout); } catch (OperationCanceledException) { }
        }

        /// <summary>
        /// With real storage: a checkpoint from a version that did not save the watermarks, one that did, and one that was never finished.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task WatermarksAreThoseOfTheLastFinishedCheckpoint(bool useRound)
        {
            var files = new MemoryFileProvider();
            StateManagerSync<object> Open() => new(new StateManagerOptions
            {
                PersistentStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = files })
            }, NullLoggerFactory.Instance, new Meter("test"), "stream", GlobalMemoryManager.Instance);

            using (var older = Open())
            {
                await older.InitializeAsync();
                var other = await older.GetOrCreateClient("op").GetOrCreateObjectStateAsync<int>("other");
                other.Value = 7;
                await other.Commit();
                await older.CheckpointAsync();
            }

            using var manager = Open();
            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("op");
            Assert.Equal(7, (await client.GetOrCreateObjectStateAsync<int>("other")).Value);
            Assert.False(client.StateExists(InputWatermarks.StateName));

            await using var run = new TestRun(useRound);
            await run.Start(client);
            await run.SendUsers(0, 1);
            await run.SendUsers(1, 1);
            await run.ReceiveUsers(1);
            await run.Checkpoint();
            await manager.CheckpointAsync();

            // The vertex has committed this one, but the stream fails before all others have
            await run.SendUsers(0, 2);
            await run.SendUsers(1, 2);
            await run.ReceiveUsers(2);
            await run.Checkpoint();

            await manager.InitializeAsync();
            await run.Start(manager.GetOrCreateClient("op"));
            await run.SendUsers(0, 2);
            await run.SendToAll(new InitialDataDoneEvent());
            // The second input is known to be at 1. Without it, a watermark with no value would have come
            Assert.IsType<InitialDataDoneEvent>(await run.Receive());
            await run.SendUsers(1, 2);
            await run.ReceiveUsers(2);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task OpeningTheStateOfAReplacedRunDoesNotChangeTheNewOne(bool useRound)
        {
            var oldClient = new GatedStateClient();
            var saved = await oldClient.GetOrCreateObjectStateAsync<InputWatermarks.SavedState>(InputWatermarks.StateName);
            saved.Value = new InputWatermarks.SavedState { Inputs = [[], []], AddedBatchIds = [new() { ["users"] = 99 }, []] };
            var gate = oldClient.OpenGate = new Gate();

            await using var run = new TestRun(useRound);
            var oldInitialize = run.Initialize(oldClient);
            await gate.Entered;
            await run.Start(new ObjectStateClientStub());
            gate.Release();
            await oldInitialize.WaitAsync(Timeout);

            var state = (InputWatermarks)run.Vertex.GetType().BaseType!.GetField("_inputWatermarks", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(run.Vertex)!;
            Assert.Empty(Assert.IsType<InputWatermarks.SavedState>(state.PrepareSave([false, false], [false, false])!.Value).AddedBatchIds[0]);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task CheckpointOfAReplacedRunDoesNotSaveTheWatermarksOfTheNewOne(bool useRound)
        {
            var client = new ObjectStateClientStub();
            var gate = new Gate();
            await using var run = new TestRun(useRound);
            await run.Initialize(client);
            run.Vertex.CheckpointCallback = gate.Pass;
            var oldActor = run.Vertex.Actor;
            await run.SendToAll(new Checkpoint(1, 2, 1));
            await gate.Entered;

            await run.Initialize(client);
            gate.Release();
            await IgnoreCancel(oldActor);

            Assert.Null((await client.GetOrCreateObjectStateAsync<InputWatermarks.SavedState>(InputWatermarks.StateName)).Value);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task SavingTheWatermarksOfAReplacedRunDoesNotForgetTheCheckpointOfTheNewOne(bool useRound)
        {
            var client = new GatedStateClient();
            var gate = client.CommitGate = new Gate();
            await using var run = new TestRun(useRound);
            await run.Start(client);
            var oldActor = run.Vertex.Actor;
            await run.SendToAll(new Checkpoint(0, 1, 1));
            await gate.Entered;

            await run.Initialize(client);
            var field = run.Vertex.GetType().BaseType!.GetField("_lastSeenCheckpointEvents", BindingFlags.NonPublic | BindingFlags.Instance)!;
            var events = new ILockingEvent[] { new Checkpoint(1, 2, 2), new Checkpoint(1, 2, 2) };
            field.SetValue(run.Vertex, events);
            gate.Release();
            await IgnoreCancel(oldActor);

            Assert.Same(events, field.GetValue(run.Vertex));
        }

        /// <summary>
        /// The batch numbers are aligned at the checkpoint, the watermark that is sent on there is the first one of the run.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task InitialDataDoneIsNotSentAfterTheWatermarkOfACheckpoint(bool useRound)
        {
            var client = new ObjectStateClientStub();
            await using var run = new TestRun(useRound);
            await run.Start(client);
            await run.SendUsers(0, 1);
            await run.SendUsers(1, 1);
            await run.ReceiveUsers(1);
            await run.Checkpoint();

            await run.Start(client);
            await run.SendUsers(0, 1);
            await run.SendUsers(1, 1, batchId: 2);
            // No watermark to send, and an input that is a join sends nothing more
            Assert.IsType<InitialDataDoneEvent>(await run.Receive());
            await run.SendToAll(new Checkpoint(0, 1, 1));
            await run.ReceiveUsers(1, batchId: 2);
            Assert.IsType<Checkpoint>(await run.Receive());

            await run.SendToAll(new InitialDataDoneEvent());
            await run.Checkpoint();
        }

        /// <summary>
        /// Both vertices, one event at a time and in parallel.
        /// </summary>
        public static TheoryData<bool, int> Vertices => new() { { false, 1 }, { false, 2 }, { true, 1 }, { true, 2 } };

        private static readonly InitialDataDoneEvent HoldsWatermark = new() { HoldsWatermark = true };

        // Both inputs have sent their first rows, then the first one sends rows that wait for a watermark
        private static async Task StartWithRowsThatWait(TestRun run, IStateManagerClient client)
        {
            await run.StartWithTwoTables(client);
            await run.SendRows(0);
            await run.SendWatermark(0, 1);
            await run.SendRows(1);
            await run.SendWatermark(1, 1);
            await run.ReceiveWatermark(1, 1);
            await run.SendRows(0);
            await run.SendWatermark(1, 2);
            await run.Checkpoint();
        }

        /// <summary>
        /// The first input is a join that holds its watermark back. Its rows must wait after a restart too, also when the other input sends its watermark again.
        /// </summary>
        [Theory]
        [MemberData(nameof(Vertices))]
        public async Task RowsThatWaitForAWatermarkStillWaitAfterARestart(bool useRound, int maxDop)
        {
            var client = new ObjectStateClientStub();
            await using var run = new TestRun(useRound, maxDop);
            await StartWithRowsThatWait(run, client);

            // The initial data ends with the input that waits. Rows after an event show that it has been handled
            await run.StartWithTwoTables(client);
            await run.Send(1, new InitialDataDoneEvent());
            await run.SendRows(1);
            await run.Send(0, HoldsWatermark);
            // The operators after this one must not wait for it, but are told that a watermark comes
            await run.ReceiveInitialDataDone(holdsWatermark: true);
            await run.Checkpoint();

            // It ends with a watermark that is sent again, what waits has been saved once more
            await run.StartWithTwoTables(client);
            await run.Send(0, HoldsWatermark);
            await run.SendRows(0);
            await run.SendWatermark(1, 2);
            await run.ReceiveInitialDataDone(holdsWatermark: true);
            await run.Checkpoint();

            await run.SendWatermark(0, 2);
            await run.ReceiveWatermark(2, 2);
            await run.Checkpoint();

            // No rows wait any more, even if the input holds a watermark
            await run.StartWithTwoTables(client);
            await run.Send(0, HoldsWatermark);
            await run.Send(1, new InitialDataDoneEvent());
            await run.ReceiveInitialDataDone(holdsWatermark: false);
            await run.SendWatermark(1, 3);
            await run.ReceiveWatermark(2, 3);
        }

        /// <summary>
        /// An input that holds no watermark may never send one. That can be a source, or a join after it.
        /// </summary>
        [Theory]
        [MemberData(nameof(Vertices))]
        public async Task RowsDoNotWaitWhenNoWatermarkComes(bool useRound, int maxDop)
        {
            var client = new ObjectStateClientStub();
            await using var run = new TestRun(useRound, maxDop);
            await StartWithRowsThatWait(run, client);

            await run.StartWithTwoTables(client);
            await run.SendToAll(new InitialDataDoneEvent());
            await run.ReceiveWatermark(1, 2);
        }

        /// <summary>
        /// A join can send rows that wait for a watermark before the end of its first load after a restart, nothing about them was saved.
        /// </summary>
        [Theory]
        [MemberData(nameof(Vertices))]
        public async Task RowsOfTheFirstLoadAfterARestartWaitForTheirWatermark(bool useRound, int maxDop)
        {
            var client = new ObjectStateClientStub();
            await using var run = new TestRun(useRound, maxDop);
            await run.StartWithTwoTables(client);
            await run.SendWatermark(0, 1);
            await run.SendWatermark(1, 1);
            await run.ReceiveWatermark(1, 1);
            await run.Checkpoint();

            await run.StartWithTwoTables(client);
            await run.SendRows(0);
            await run.Send(0, HoldsWatermark);
            await run.SendWatermark(1, 2);
            await run.ReceiveInitialDataDone(holdsWatermark: true);
            await run.Send(1, new InitialDataDoneEvent());
            await run.Checkpoint();
            await run.SendWatermark(0, 2);
            await run.ReceiveWatermark(2, 2);
        }

        /// <summary>
        /// Two reads of a table: one has sent more than the other, the rows of it wait for the watermark that is held here.
        /// </summary>
        [Theory]
        [MemberData(nameof(Vertices))]
        public async Task AVertexTellsThatItHoldsAWatermark(bool useRound, int maxDop)
        {
            var client = new ObjectStateClientStub();
            await using var run = new TestRun(useRound, maxDop);
            await run.Start(client);
            await run.SendUsers(0, 1);
            await run.SendUsers(1, 1);
            await run.ReceiveUsers(1);
            await run.SendRows(0);
            await run.SendUsers(0, 2);
            await run.Checkpoint();

            await run.Start(client);
            await run.SendToAll(new InitialDataDoneEvent());
            await run.ReceiveInitialDataDone(holdsWatermark: true);
            await run.SendUsers(1, 2);
            await run.ReceiveUsers(2);
            await run.Checkpoint();

            await run.Start(client);
            await run.SendToAll(new InitialDataDoneEvent());
            await run.ReceiveInitialDataDone(holdsWatermark: false);
        }

        /// <summary>
        /// A source that never sends a watermark must not hold back the other input, also after a restart, and also not in the joins after this one.
        /// </summary>
        [Theory]
        [MemberData(nameof(Vertices))]
        public async Task AnInputThatNeverSendsAWatermarkIsNotWaitedFor(bool useRound, int maxDop)
        {
            var client = new ObjectStateClientStub();
            await using var run = new TestRun(useRound, maxDop);
            await run.StartWithTwoTables(client);
            await run.SendRows(1);
            await run.Checkpoint();

            await run.StartWithTwoTables(client);
            await run.SendRows(1);
            await run.Send(1, new InitialDataDoneEvent());
            await run.SendWatermark(0, 1);
            await run.ReceiveWatermark(1, null);
            await run.SendRows(1);
            await run.Checkpoint();

            await run.StartWithTwoTables(client);
            await run.SendToAll(new InitialDataDoneEvent());
            await run.ReceiveInitialDataDone(holdsWatermark: false);
            await run.SendWatermark(0, 2);
            await run.ReceiveWatermark(2, null);
        }

        private sealed class OlderSavedState
        {
            public List<Dictionary<string, SentWatermarks.SentValue>> Inputs { get; set; } = [];
            public bool HasReceived { get; set; }
            public Dictionary<string, SentWatermarks.SentValue>? Forwarded { get; set; }
            public List<Dictionary<string, long>> AddedBatchIds { get; set; } = [];
        }

        /// <summary>
        /// With real storage: an older version opens the checkpoint and saves its own, which does not say what waits. Nothing may be held back by that.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task OlderAndNewerVersionsOpenTheCheckpointsOfEachOther(bool useRound)
        {
            var files = new MemoryFileProvider();
            async Task WithStorage(Func<IStateManagerClient, Task> run)
            {
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    PersistentStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = files })
                }, NullLoggerFactory.Instance, new Meter("test"), "stream", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await run(manager.GetOrCreateClient("op"));
                await manager.CheckpointAsync();
            }

            await using var run = new TestRun(useRound);
            await WithStorage(client => StartWithRowsThatWait(run, client));
            await WithStorage(async client =>
            {
                await run.StartWithTwoTables(client);
                await run.Send(0, HoldsWatermark);
                await run.Send(1, new InitialDataDoneEvent());
                await run.ReceiveInitialDataDone(holdsWatermark: true);
                await run.Checkpoint();
            });
            await WithStorage(async client =>
            {
                var state = await client.GetOrCreateObjectStateAsync<OlderSavedState>(InputWatermarks.StateName);
                Assert.Equal(2, state.Value!.Inputs.Count);
                Assert.True(state.Value.HasReceived);
                // It sent the watermark on that was held back
                state.Value.Forwarded = state.Value.Inputs.SelectMany(x => x).ToDictionary();
                await state.Commit();
            });
            await WithStorage(async client =>
            {
                await run.StartWithTwoTables(client);
                await run.Send(0, HoldsWatermark);
                await run.Send(1, new InitialDataDoneEvent());
                await run.ReceiveInitialDataDone(holdsWatermark: false);
                await run.SendWatermark(1, 3);
                await run.ReceiveWatermark(1, 3);
                await run.Checkpoint();
            });
        }

        /// <summary>
        /// A loop is checked to be quiet before its checkpoint, a watermark must not start it again.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task NoWatermarkIsSentAheadOfACheckpointInALoop(bool useRound)
        {
            await using var run = new TestRun(useRound);
            await run.Start(new ObjectStateClientStub());
            await run.Send(0, new LockingEventPrepare(new Checkpoint(0, 1, 1), isInitEvent: true));
            Assert.IsType<LockingEventPrepare>(await run.Receive());
            await run.SendUsers(0, 1);
            Assert.IsType<Watermark>(await run.Receive());
            await run.SendUsers(1, 1);
            await run.ReceiveUsers(1);
            await run.SendUsers(1, 1, batchId: 1);

            await run.Checkpoint();
        }

        /// <summary>
        /// In parallel mode the checkpoint is a task of its own.
        /// </summary>
        [Theory]
        [InlineData(false, 1)]
        [InlineData(false, 2)]
        [InlineData(true, 1)]
        [InlineData(true, 2)]
        public async Task VertexFailsWhenTheWatermarksCanNotBeSaved(bool useRound, int maxDop)
        {
            var client = new GatedStateClient();
            var gate = client.CommitGate = new Gate();
            await using var run = new TestRun(useRound, maxDop);
            await run.Start(client);
            await run.SendToAll(new Checkpoint(0, 1, 1));
            await gate.Entered;
            var failure = new IOException("The state could not be saved");
            gate.Fail(failure);

            Assert.Same(failure, (await Assert.ThrowsAnyAsync<Exception>(() => run.Vertex.Completion.WaitAsync(Timeout))).GetBaseException());
        }

        /// <summary>
        /// The state manager gives up a commit when the stream stops, that is no failure.
        /// </summary>
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ParallelVertexDoesNotFailWhenTheStreamStops(bool useRound)
        {
            var client = new GatedStateClient();
            var gate = client.CommitGate = new Gate();
            await using var run = new TestRun(useRound, maxDop: 2);
            await run.Start(client);
            await run.SendToAll(new Checkpoint(0, 1, 1));
            await gate.Entered;
            gate.Fail(new FlowtideCommitStoppedException("The stream stops"));

            await Assert.ThrowsAsync<TimeoutException>(() => run.Vertex.Completion.WaitAsync(TimeSpan.FromMilliseconds(200)));
        }

        [Fact]
        public async Task ParallelSourceFailsWhenTheCheckpointFails()
        {
            var failure = new IOException("The state could not be saved");
            bool sent = false;
            var source = new ParallelSource<IStreamEvent>(_ => Task.FromException<ILockingEvent>(failure), () => sent = true);
            Assert.True(source.Post(new Checkpoint(0, 1, 1)));

            Assert.Same(failure, await Assert.ThrowsAsync<IOException>(() => source.Completion.WaitAsync(Timeout)));
            Assert.False(sent);
        }

        /// <summary>
        /// The first watermark is still being handled when the next one is sent on.
        /// </summary>
        [Fact]
        public async Task ParallelWatermarksAreSentOnOnce()
        {
            var gate = new Gate();
            await using var run = new TestRun(useRound: false, maxDop: 2);
            await run.Start(new ObjectStateClientStub());
            await run.SendUsers(0, 1);
            await run.SendUsers(1, 1);
            await run.ReceiveUsers(1);

            var second = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            run.Vertex.WatermarkCallback = watermark =>
            {
                if (watermark.Watermarks.ContainsKey("other"))
                {
                    second.TrySetResult();
                    return Task.CompletedTask;
                }
                return gate.Pass();
            };
            await run.SendUsers(0, 2);
            await run.SendUsers(1, 2);
            await gate.Entered;
            await run.Send(1, new Watermark("other", LongWatermarkValue.Create(5)));
            await second.Task.WaitAsync(Timeout);
            gate.Release();
            await run.ReceiveUsers(2);
            await run.ReceiveUsers(2);

            await run.Send(1, new Watermark("other", LongWatermarkValue.Create(5)));
            await run.Checkpoint();
        }
    }
}
