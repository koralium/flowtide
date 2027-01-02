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

using FlowtideDotNet.Base;
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Core.Sinks;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators.Write
{
    // Rows that wait for their watermark at a checkpoint, and a restart from it
    public sealed class HeldRowsRestartTests
    {
        public enum SinkKind
        {
            Column,
            ColumnStaged,
            Simple,
            Console
        }

        public enum RestartKind
        {
            NewProcess,
            SameProcess
        }

        // What the sink has sent, kept over restarts
        private sealed class Destination
        {
            public SortedDictionary<long, string> Rows { get; } = new SortedDictionary<long, string>();

            public List<string> Sent { get; } = new List<string>();

            // The send fails at this row
            public long? FailAt { get; set; }

            public Watermark? LastWatermark { get; set; }

            private void ThrowIfFailing(long key)
            {
                if (FailAt == key)
                {
                    throw new InvalidOperationException("The destination failed for the test.");
                }
            }

            public void Upsert(long key, string text)
            {
                ThrowIfFailing(key);
                Rows[key] = text;
                Sent.Add($"upsert {key} {text}");
            }

            public void Delete(long key)
            {
                ThrowIfFailing(key);
                Rows.Remove(key);
                Sent.Add($"delete {key}");
            }

            public List<string> TakeSent()
            {
                var sent = Sent.ToList();
                Sent.Clear();
                return sent;
            }
        }

        private interface ITestSink : IStreamVertex
        {
            Task Receive(StreamEventBatch batch);

            Task SendWatermark(Watermark watermark);

            // Leaves the state as a version that saved no changed keys
            Task ForgetChangedKeys();
        }

        private static ExecutionDataflowBlockOptions BlockOptions() => new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 };

        private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

        // An older version clears the keys in memory, and does not save the tree
        private static async Task Forget<K, V, TKeys, TValues>(Type type, object sink, string tree = "m_modified", string hasKeys = "m_hasModified", string keyCheckpoint = "m_modifiedCheckpoint")
            where TKeys : IKeyContainer<K>
            where TValues : IValueContainer<V>
        {
            await ((IBPlusTree<K, V, TKeys, TValues>)type.GetField(tree, Private)!.GetValue(sink)!).Clear();
            type.GetField(hasKeys, Private)!.SetValue(sink, false);
            var checkpoint = type.GetField(keyCheckpoint, Private)!.GetValue(sink)!;
            checkpoint.GetType().GetField("_saved", Private)!.SetValue(checkpoint, false);
        }

        private sealed class ColumnSink(ExecutionMode mode, Destination destination, long[]? existing, bool background) : ColumnGroupedWriteOperator(mode, Relation(), BlockOptions()), ITestSink
        {
            public override string DisplayName => "column sink";

            public Task Receive(StreamEventBatch batch) => OnRecieve(batch, 1);

            public Task SendWatermark(Watermark watermark) => OnWatermark(watermark);

            public Task ForgetChangedKeys() => Forget<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>(typeof(ColumnGroupedWriteOperator), this);

            protected override bool FetchExistingData => existing != null;

            protected override bool UsesBackgroundSend => background;

            protected override async IAsyncEnumerable<EventBatchData> GetExistingData()
            {
                await Task.CompletedTask;
                var keys = Column.Create(MemoryAllocator);
                var texts = Column.Create(MemoryAllocator);
                foreach (var key in existing!)
                {
                    keys.Add(new Int64Value(key));
                    texts.Add(new StringValue("existing"));
                }
                yield return new EventBatchData([keys, texts]);
            }

            protected override void Checkpoint(long checkpointTime)
            {
            }

            protected override ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns() => ValueTask.FromResult<IReadOnlyList<int>>([0]);

            protected override async Task UploadChanges(IAsyncEnumerable<ColumnWriteOperation> rows, Watermark watermark, bool isInitialData, CancellationToken cancellationToken)
            {
                destination.LastWatermark = watermark;
                var changes = new List<(long key, string? text)>();
                await foreach (var row in rows)
                {
                    long key = row.EventBatchData.Columns[0].GetValueAt(row.Index, default).AsLong;
                    changes.Add((key, row.IsDeleted ? null : row.EventBatchData.Columns[1].GetValueAt(row.Index, default).AsString.ToString()));
                }
                if (background)
                {
                    SendInBackground(Task.Run(() => Send(changes), CancellationToken.None));
                    return;
                }
                Send(changes);
            }

            private void Send(List<(long key, string? text)> changes)
            {
                foreach (var (key, text) in changes)
                {
                    if (text == null)
                    {
                        destination.Delete(key);
                    }
                    else
                    {
                        destination.Upsert(key, text);
                    }
                }
            }
        }

        private sealed class SimpleSink(ExecutionMode mode, Destination destination, long[]? existing) : SimpleGroupedWriteOperator(mode, BlockOptions()), ITestSink
        {
            public override string DisplayName => "simple sink";

            public Task Receive(StreamEventBatch batch) => OnRecieve(batch, 1);

            public Task SendWatermark(Watermark watermark) => OnWatermark(watermark);

            public Task ForgetChangedKeys() => Forget<RowEvent, int, ListKeyContainer<RowEvent>, ListValueContainer<int>>(typeof(SimpleGroupedWriteOperator), this);

            protected override bool FetchExistingData => existing != null;

            protected override async IAsyncEnumerable<RowEvent> GetExistingData()
            {
                await Task.CompletedTask;
                foreach (var key in existing!)
                {
                    yield return RowEvent.Create(1, 0, b =>
                    {
                        b.Add(key);
                        b.Add("existing");
                    });
                }
            }

            protected override Task<MetadataResult> SetupAndLoadMetadataAsync() => Task.FromResult(new MetadataResult([0]));

            protected override async Task UploadChanges(IAsyncEnumerable<SimpleChangeEvent> rows, Watermark watermark, CancellationToken cancellationToken)
            {
                destination.LastWatermark = watermark;
                await foreach (var row in rows)
                {
                    long key = row.Row.GetColumn(0).AsLong;
                    if (row.IsDeleted)
                    {
                        destination.Delete(key);
                    }
                    else
                    {
                        destination.Upsert(key, row.Row.GetColumn(1).AsString);
                    }
                }
            }
        }

        // The printed rows with their weights, a change is printed as its two rows
        private sealed class PrintingSink(Destination destination) : ConsoleSink(Relation(), BlockOptions()), ITestSink
        {
            private readonly StringWriter _output = new StringWriter();

            protected override TextWriter Output => _output;

            public Task Receive(StreamEventBatch batch) => OnRecieve(batch, 1);

            public async Task SendWatermark(Watermark watermark)
            {
                await OnWatermark(watermark);
                TakeRows();
            }

            protected override async Task<object> OnCheckpoint(long checkpointTime)
            {
                var result = await base.OnCheckpoint(checkpointTime);
                TakeRows();
                return result;
            }

            public Task ForgetChangedKeys() => Forget<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>(typeof(ConsoleSink), this, "_tree", "_hasRows", "_rowsCheckpoint");

            private void TakeRows()
            {
                foreach (var line in _output.ToString().Split('\n'))
                {
                    var cells = line.Split('|', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
                    // Not the header, a divider or the row count
                    if (cells.Length == 3 && int.TryParse(cells[0], out var weight))
                    {
                        // The table writes a minus sign by culture
                        destination.Sent.Add($"{weight.ToString(CultureInfo.InvariantCulture)} {cells[1]} {cells[2].Trim('"')}");
                    }
                }
                _output.GetStringBuilder().Clear();
            }
        }

        private static WriteRelation Relation()
        {
            return new WriteRelation()
            {
                Input = new ReadRelation()
                {
                    NamedTable = new NamedTable() { Names = ["a"] },
                    BaseSchema = new NamedStruct() { Names = ["k", "v"], Struct = new Struct() { Types = [new AnyType(), new AnyType()] } }
                },
                NamedObject = new NamedTable() { Names = ["out"] },
                TableSchema = new NamedStruct() { Names = ["k", "v"] }
            };
        }

        // Keeps the files when a run closes its storage
        private sealed class KeptFiles : MemoryFileProvider, IReservoirStorageProvider
        {
            public new void Dispose()
            {
            }

            public void Delete() => base.Dispose();
        }

        // One sink over its own storage, restarted as a stream is
        private sealed class Runner(SinkKind kind, ExecutionMode mode, long[]? existing = null, int cachePages = 1000, bool backgroundCommit = false, bool backgroundSend = false) : IAsyncDisposable
        {
            private const string Operator = "sink";
            private readonly KeptFiles _files = new KeptFiles();
            private StreamMemoryManager? _memory;
            private Meter? _meter;
            private ReservoirPersistentStorage? _storage;
            private StateManagerSync<object>? _stateManager;
            private ITestSink? _sink;
            private long _time;

            public Destination Destination { get; } = new Destination();

            // Used from the next new process on
            public ExecutionMode Mode { get; set; } = mode;

            // Called before a page of a state is written
            public Func<string, long, Task>? PageWriteHook
            {
                set => _stateManager!.PageWriteHookForTests = value;
            }

            public ulong PageCommits => _stateManager!.PageCommits;

            public async Task Start(long? version = null)
            {
                _memory = new StreamMemoryManager("held_rows");
                _meter = new Meter($"held_rows_{Guid.NewGuid():N}");
                _storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = _files });
                _stateManager = new StateManagerSync<object>(new StateManagerOptions()
                {
                    PersistentStorage = _storage,
                    CachePageCount = cachePages,
                    MinCachePageCount = 0,
                    BackgroundCommit = backgroundCommit,
                    DefaultBPlusTreePageSize = 32,
                    DefaultBPlusTreePageSizeBytes = 1024
                }, NullLoggerFactory.Instance, _meter, "held_rows", _memory);
                await _stateManager.InitializeAsync(checkpointVersion: version);
                if (kind == SinkKind.Simple)
                {
                    _sink = new SimpleSink(Mode, Destination, existing);
                }
                else if (kind == SinkKind.Console)
                {
                    _sink = new PrintingSink(Destination);
                }
                else
                {
                    _sink = new ColumnSink(Mode, Destination, existing, backgroundSend) { StageEveryBatchForTests = kind == SinkKind.ColumnStaged };
                }
                await InitializeSink();
            }

            private Task InitializeSink()
            {
                _sink!.Setup("held_rows", Operator);
                _sink.CreateBlock();
                _sink.Link();
                return _sink.Initialize(Operator, _stateManager!.LastCompletedCheckpointVersion, _stateManager.CurrentVersion, new VertexHandler(
                    "held_rows",
                    Operator,
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    new StreamMetrics("held_rows").GetOrCreateVertexMeter(Operator, () => ""),
                    _stateManager!.GetOrCreateClient(Operator),
                    NullLoggerFactory.Instance,
                    _memory!.CreateOperatorMemoryManager(Operator),
                    (_, _) => Task.CompletedTask), null);
            }

            private async Task Stop()
            {
                if (_sink != null)
                {
                    await _sink.DisposeAsync();
                    _sink = null;
                }
                _stateManager?.Dispose();
                _storage?.Dispose();
                _meter?.Dispose();
                _memory?.Dispose();
            }

            // From the last checkpoint, or from an older one
            public async Task Restart(RestartKind restart, long? version = null)
            {
                if (restart == RestartKind.NewProcess)
                {
                    await Stop();
                    await Start(version);
                    return;
                }
                // The engine keeps the vertex when it recovers
                _sink!.Fault(new InvalidOperationException("A failure for the test."));
                await Assert.ThrowsAnyAsync<Exception>(() => _sink.Completion);
                await _sink.DisposeAsync();
                await _stateManager!.InitializeAsync(checkpointVersion: version);
                await InitializeSink();
            }

            public async Task Receive(params (int weight, long key, string text)[] rows)
            {
                var keys = Column.Create(GlobalMemoryManager.Instance);
                var texts = Column.Create(GlobalMemoryManager.Instance);
                var weights = new PrimitiveList<int>(GlobalMemoryManager.Instance);
                var iterations = new PrimitiveList<uint>(GlobalMemoryManager.Instance);
                foreach (var (weight, key, text) in rows)
                {
                    keys.Add(new Int64Value(key));
                    texts.Add(new StringValue(text));
                    weights.Add(weight);
                    iterations.Add(0);
                }
                var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData([keys, texts])));
                batch.Rent(1);
                try
                {
                    await _sink!.Receive(batch);
                }
                finally
                {
                    batch.Return();
                }
            }

            public Task Watermark(long value) => _sink!.SendWatermark(new Watermark("t", LongWatermarkValue.Create(value)));

            // Returns the version, to roll back to
            public async Task<long> Checkpoint()
            {
                var checkpoint = new FlowtideDotNet.Base.Checkpoint(_time, ++_time, _stateManager!.CurrentVersion);
                await (Task)typeof(EgressVertex<StreamEventBatch>).GetMethod("HandleCheckpoint", Private)!.Invoke(_sink, [checkpoint])!;
                await _stateManager.CheckpointAsync();
                return _stateManager.LastCompletedCheckpointVersion;
            }

            public Task ForgetChangedKeys() => _sink!.ForgetChangedKeys();

            public bool HasState(string name) => _stateManager!.GetOrCreateClient(Operator).StateExists(name);

            public long SavedChangedKeyVersion
            {
                get
                {
                    var checkpointField = kind switch
                    {
                        SinkKind.Console => typeof(ConsoleSink).GetField("_rowsCheckpoint", Private),
                        SinkKind.Simple => typeof(SimpleGroupedWriteOperator).GetField("m_modifiedCheckpoint", Private),
                        _ => typeof(ColumnGroupedWriteOperator).GetField("m_modifiedCheckpoint", Private)
                    };
                    var checkpoint = checkpointField!.GetValue(_sink)!;
                    return ((IObjectState<long>)checkpoint.GetType().GetField("_savedVersion", Private)!.GetValue(checkpoint)!).Value;
                }
            }

            public async ValueTask DisposeAsync()
            {
                await Stop();
                _files.Delete();
            }
        }

        public static TheoryData<SinkKind, ExecutionMode, RestartKind> Cases()
        {
            var cases = new TheoryData<SinkKind, ExecutionMode, RestartKind>();
            foreach (var kind in new[] { SinkKind.Column, SinkKind.ColumnStaged, SinkKind.Simple })
            {
                foreach (var mode in new[] { ExecutionMode.OnWatermark, ExecutionMode.Hybrid })
                {
                    foreach (var restart in Enum.GetValues<RestartKind>())
                    {
                        cases.Add(kind, mode, restart);
                    }
                }
            }
            return cases;
        }

        // The first rows are sent and saved, nothing waits
        private static async Task<long> StartWithSentRows(Runner runner)
        {
            await runner.Start();
            await runner.Receive((1, 1, "a"), (1, 2, "b"), (1, 3, "c"));
            await runner.Watermark(1);
            var version = await runner.Checkpoint();
            Assert.Equal(["upsert 1 a", "upsert 2 b", "upsert 3 c"], runner.Destination.TakeSent());
            return version;
        }

        private static readonly string[] s_heldRows = ["upsert 1 a2", "delete 2", "upsert 4 d"];

        // A change, a delete and a new row, without a watermark
        private static async Task<long> SaveHeldRows(Runner runner)
        {
            await runner.Receive((-1, 1, "a"), (1, 1, "a2"), (-1, 2, "b"), (1, 4, "d"));
            var version = await runner.Checkpoint();
            Assert.Empty(runner.Destination.TakeSent());
            return version;
        }

        [Theory]
        [MemberData(nameof(Cases))]
        public async Task HeldRowsAreSentOnTheFirstWatermarkAfterARestart(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            await StartWithSentRows(runner);
            await SaveHeldRows(runner);
            // After the checkpoint: the restart takes it back
            await runner.Receive((1, 9, "not saved"));

            await runner.Restart(restart);
            Assert.Empty(runner.Destination.TakeSent());
            await runner.Watermark(2);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());

            // Sent once only, also after the next restart
            await runner.Checkpoint();
            await runner.Watermark(3);
            await runner.Restart(restart);
            await runner.Watermark(4);
            Assert.Empty(runner.Destination.TakeSent());
        }

        [Theory]
        [MemberData(nameof(Cases))]
        public async Task HeldRowsAreSentAfterARollbackToTheCheckpointThatHeldThem(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            await StartWithSentRows(runner);
            var held = await SaveHeldRows(runner);
            await runner.Watermark(2);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());
            await runner.Receive((-1, 3, "c"), (1, 3, "c2"));
            await runner.Watermark(3);
            await runner.Checkpoint();
            await runner.Checkpoint();
            Assert.Equal(["upsert 3 c2"], runner.Destination.TakeSent());

            await runner.Restart(restart, held);
            Assert.Empty(runner.Destination.TakeSent());
            await runner.Watermark(2);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());

            // The new timeline is saved as any other
            await runner.Checkpoint();
            await runner.Restart(restart);
            await runner.Watermark(4);
            Assert.Empty(runner.Destination.TakeSent());
        }

        [Theory]
        [MemberData(nameof(Cases))]
        public async Task ARollbackToACheckpointWithoutHeldRowsSendsNone(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            var sent = await StartWithSentRows(runner);
            await SaveHeldRows(runner);

            await runner.Restart(restart, sent);
            await runner.Watermark(2);
            Assert.Empty(runner.Destination.TakeSent());

            // The source sends the rows again
            await SaveHeldRows(runner);
            await runner.Restart(restart);
            await runner.Watermark(3);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());
        }

        [Theory]
        [MemberData(nameof(Cases))]
        public async Task HeldRowsStayHeldOverManyCheckpointsAndRestarts(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            await StartWithSentRows(runner);
            await SaveHeldRows(runner);
            await runner.Restart(restart);
            // Nothing new arrives before this checkpoint
            await runner.Checkpoint();
            await runner.Restart(restart);
            await runner.Receive((-1, 3, "c"), (-1, 4, "d"), (1, 4, "d2"));
            await runner.Checkpoint();
            await runner.Restart(restart);
            Assert.Empty(runner.Destination.TakeSent());

            await runner.Watermark(2);
            Assert.Equal(["upsert 1 a2", "delete 2", "delete 3", "upsert 4 d2"], runner.Destination.TakeSent());
            Assert.Equal(["1 a2", "4 d2"], runner.Destination.Rows.Select(x => $"{x.Key} {x.Value}"));
        }

        private static async Task<ulong> PagesOf(Runner runner, Func<Task> change)
        {
            var before = runner.PageCommits;
            await change();
            await runner.Checkpoint();
            return runner.PageCommits - before;
        }

        // Nothing waits at these checkpoints
        private static async Task AssertOnlyTheRowsAreWritten(Runner runner, string from, string to)
        {
            // The rows fit in one page
            Assert.Equal(1ul, await PagesOf(runner, async () =>
            {
                await runner.Receive((-1, 3, from), (1, 3, to));
                await runner.Watermark(2);
            }));
            Assert.Equal(0ul, await PagesOf(runner, () => Task.CompletedTask));
            Assert.Equal(0ul, await PagesOf(runner, () => runner.Watermark(3)));
        }

        [Theory]
        [MemberData(nameof(Cases))]
        public async Task ACheckpointWithNothingWaitingWritesNoChangedKeys(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            await StartWithSentRows(runner);
            await AssertOnlyTheRowsAreWritten(runner, "c", "c2");
            long clean = await runner.Checkpoint();

            // Held rows are saved, and removed from the state when they are sent
            Assert.Equal(2ul, await PagesOf(runner, () => runner.Receive((1, 5, "e"))));
            Assert.NotEqual(0ul, await PagesOf(runner, () => runner.Watermark(4)));

            await AssertOnlyTheRowsAreWritten(runner, "c2", "c3");
            await runner.Restart(restart);
            await AssertOnlyTheRowsAreWritten(runner, "c3", "c4");

            await runner.Receive((1, 6, "f"));
            await runner.Checkpoint();
            await runner.Restart(restart, clean);
            await AssertOnlyTheRowsAreWritten(runner, "c2", "c5");
        }

        // Page counts do not see the version that is saved with the keys
        [Theory]
        [MemberData(nameof(Cases))]
        public async Task ACheckpointWithNothingWaitingWritesNoVersionOfTheKeys(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            await StartWithSentRows(runner);
            Assert.Equal(0L, runner.SavedChangedKeyVersion);
            long held = await SaveHeldRows(runner);
            Assert.Equal(held, runner.SavedChangedKeyVersion);
            await runner.Watermark(2);
            long removed = await runner.Checkpoint();
            Assert.Equal(removed, runner.SavedChangedKeyVersion);

            await runner.Restart(restart);
            await runner.Receive((-1, 3, "c"), (1, 3, "c2"));
            await runner.Watermark(3);
            await runner.Checkpoint();
            await runner.Checkpoint();
            Assert.Equal(removed, runner.SavedChangedKeyVersion);
        }

        [Theory]
        [InlineData(SinkKind.Column)]
        [InlineData(SinkKind.ColumnStaged)]
        [InlineData(SinkKind.Simple)]
        public async Task ASinkThatSendsAtCheckpointsWritesNoChangedKeys(SinkKind kind)
        {
            await using var runner = new Runner(kind, ExecutionMode.OnCheckpoint);
            await StartWithSentRows(runner);
            await AssertOnlyTheRowsAreWritten(runner, "c", "c2");
            Assert.Equal(1ul, await PagesOf(runner, () => runner.Receive((1, 5, "e"))));
            await runner.Restart(RestartKind.NewProcess);
            runner.Destination.TakeSent();
            await AssertOnlyTheRowsAreWritten(runner, "c2", "c3");
            Assert.Equal(["upsert 3 c3"], runner.Destination.TakeSent());
        }

        // A staged row is not in the tree yet when the test clears it
        [Theory]
        [InlineData(SinkKind.Column, ExecutionMode.OnWatermark, RestartKind.NewProcess)]
        [InlineData(SinkKind.Column, ExecutionMode.Hybrid, RestartKind.SameProcess)]
        [InlineData(SinkKind.Simple, ExecutionMode.OnWatermark, RestartKind.SameProcess)]
        [InlineData(SinkKind.Simple, ExecutionMode.Hybrid, RestartKind.NewProcess)]
        public async Task ACheckpointWithoutSavedKeysStillOpens(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            await StartWithSentRows(runner);
            await runner.Receive((1, 4, "d"));
            await runner.Watermark(2);
            runner.Destination.TakeSent();
            await runner.Receive((-1, 4, "d"), (1, 4, "d2"));
            // An older version saved the rows, not which of them waited
            await runner.ForgetChangedKeys();
            await runner.Checkpoint();

            await runner.Restart(restart);
            await runner.Receive((-1, 1, "a"), (1, 1, "a2"));
            await runner.Watermark(3);
            Assert.Equal(["upsert 1 a2"], runner.Destination.TakeSent());
            // The row that waited is sent when it changes
            await runner.Receive((-1, 4, "d2"), (1, 4, "d3"));
            await runner.Watermark(4);
            Assert.Equal(["upsert 4 d3"], runner.Destination.TakeSent());
        }

        [Theory]
        [MemberData(nameof(Cases))]
        public async Task KeysFromBeforeAnOlderVersionRanAreNotSent(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            await StartWithSentRows(runner);
            // More keys than a page holds
            await runner.Receive(Enumerable.Range(100, 400).Select(x => (1, (long)x, "new")).ToArray());
            await SaveHeldRows(runner);

            // The older version sends what it receives, its checkpoint keeps the saved keys
            await runner.Restart(restart);
            await runner.ForgetChangedKeys();
            await runner.Receive((-1, 1, "a2"), (1, 1, "a3"));
            await runner.Watermark(2);
            Assert.Equal(["upsert 1 a3"], runner.Destination.TakeSent());
            await runner.Checkpoint();

            await runner.Restart(restart);
            await runner.Watermark(3);
            Assert.Empty(runner.Destination.TakeSent());
            // Removed from the state, also when nothing was received since
            Assert.NotEqual(0ul, await PagesOf(runner, () => Task.CompletedTask));
            await AssertOnlyTheRowsAreWritten(runner, "c", "c2");
            runner.Destination.TakeSent();

            // From here on as before
            await runner.Receive((-1, 1, "a3"), (1, 1, "a4"));
            await runner.Checkpoint();
            await runner.Restart(restart);
            await runner.Watermark(4);
            Assert.Equal(["upsert 1 a4"], runner.Destination.TakeSent());
        }

        public static TheoryData<SinkKind, RestartKind, bool> FailureCases()
        {
            var cases = new TheoryData<SinkKind, RestartKind, bool>();
            foreach (var kind in new[] { SinkKind.Column, SinkKind.ColumnStaged, SinkKind.Simple })
            {
                foreach (var restart in Enum.GetValues<RestartKind>())
                {
                    cases.Add(kind, restart, false);
                    cases.Add(kind, restart, true);
                }
            }
            return cases;
        }

        private static async Task AssertCheckpointFailsAtTheChangedKeys(Runner runner)
        {
            runner.PageWriteHook = (name, _) => name.Contains("temporary") ? throw new IOException("The storage failed for the test.") : Task.CompletedTask;
            await Assert.ThrowsAnyAsync<Exception>(runner.Checkpoint);
            runner.PageWriteHook = null;
        }

        [Theory]
        [MemberData(nameof(FailureCases))]
        public async Task AFailedSaveOfTheKeysGoesBackToTheLastCheckpoint(SinkKind kind, RestartKind restart, bool backgroundCommit)
        {
            await using var runner = new Runner(kind, ExecutionMode.OnWatermark, backgroundCommit: backgroundCommit);
            await StartWithSentRows(runner);
            await runner.Receive((-1, 1, "a"), (1, 1, "a2"), (-1, 2, "b"), (1, 4, "d"));
            await AssertCheckpointFailsAtTheChangedKeys(runner);

            // Nothing waited there, the source sends the rows again
            await runner.Restart(restart);
            await runner.Watermark(2);
            Assert.Empty(runner.Destination.TakeSent());
            await SaveHeldRows(runner);
            await runner.Restart(restart);
            await runner.Watermark(3);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());
        }

        [Theory]
        [MemberData(nameof(FailureCases))]
        public async Task AFailedRemovalOfTheKeysSendsThemAgain(SinkKind kind, RestartKind restart, bool backgroundCommit)
        {
            await using var runner = new Runner(kind, ExecutionMode.OnWatermark, backgroundCommit: backgroundCommit);
            await StartWithSentRows(runner);
            await SaveHeldRows(runner);
            await runner.Watermark(2);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());
            await AssertCheckpointFailsAtTheChangedKeys(runner);

            await runner.Restart(restart);
            await runner.Watermark(2);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());
            await runner.Checkpoint();
            await runner.Restart(restart);
            await runner.Watermark(3);
            Assert.Empty(runner.Destination.TakeSent());
        }

        [Theory]
        [MemberData(nameof(Cases))]
        public async Task ASendThatFailsAfterARestartIsDoneAgain(SinkKind kind, ExecutionMode mode, RestartKind restart)
        {
            await using var runner = new Runner(kind, mode);
            await StartWithSentRows(runner);
            await SaveHeldRows(runner);
            await runner.Restart(restart);

            // After the first row
            runner.Destination.FailAt = 2;
            await Assert.ThrowsAsync<InvalidOperationException>(() => runner.Watermark(2));
            Assert.Equal(["upsert 1 a2"], runner.Destination.TakeSent());
            runner.Destination.FailAt = null;

            await runner.Restart(restart);
            await runner.Watermark(2);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());
            await runner.Checkpoint();
            await runner.Restart(restart);
            await runner.Watermark(3);
            Assert.Empty(runner.Destination.TakeSent());
        }

        [Theory]
        [InlineData(SinkKind.Column)]
        [InlineData(SinkKind.ColumnStaged)]
        [InlineData(SinkKind.Simple)]
        public async Task ACheckpointThatSendsBeforeTheFirstWatermarkHasOne(SinkKind kind)
        {
            await using var runner = new Runner(kind, ExecutionMode.OnWatermark);
            await StartWithSentRows(runner);
            await SaveHeldRows(runner);

            // The keys were saved by the old mode, the new one sends at checkpoints
            runner.Mode = ExecutionMode.OnCheckpoint;
            runner.Destination.LastWatermark = null;
            await runner.Restart(RestartKind.NewProcess);
            await runner.Checkpoint();
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());
            Assert.NotNull(runner.Destination.LastWatermark);
        }

        [Theory]
        [InlineData(SinkKind.Column, RestartKind.NewProcess)]
        [InlineData(SinkKind.Column, RestartKind.SameProcess)]
        [InlineData(SinkKind.ColumnStaged, RestartKind.NewProcess)]
        [InlineData(SinkKind.ColumnStaged, RestartKind.SameProcess)]
        public async Task ASinkThatSendsInTheBackgroundHoldsNothingAtACheckpoint(SinkKind kind, RestartKind restart)
        {
            await using var runner = new Runner(kind, ExecutionMode.OnWatermark, backgroundSend: true);
            await StartWithSentRows(runner);
            // Sent by the checkpoint, so only the rows are written
            Assert.Equal(1ul, await PagesOf(runner, () => runner.Receive((-1, 1, "a"), (1, 1, "a2"), (-1, 2, "b"), (1, 4, "d"))));
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());

            await runner.Restart(restart);
            await runner.Watermark(2);
            await runner.Checkpoint();
            Assert.Empty(runner.Destination.TakeSent());
        }

        [Theory]
        [InlineData(SinkKind.Column, RestartKind.NewProcess)]
        [InlineData(SinkKind.Column, RestartKind.SameProcess)]
        [InlineData(SinkKind.ColumnStaged, RestartKind.NewProcess)]
        [InlineData(SinkKind.Simple, RestartKind.NewProcess)]
        [InlineData(SinkKind.Simple, RestartKind.SameProcess)]
        public async Task HeldRowsAreSentAloneWhenTheDestinationHadData(SinkKind kind, RestartKind restart)
        {
            await using var runner = new Runner(kind, ExecutionMode.Hybrid, existing: [1, 2, 7]);
            await runner.Start();
            await runner.Receive((1, 1, "a"), (1, 2, "b"), (1, 3, "c"));
            await runner.Watermark(1);
            await runner.Checkpoint();
            Assert.Equal(["delete 7", "upsert 1 a", "upsert 2 b", "upsert 3 c"], runner.Destination.TakeSent().Order(StringComparer.Ordinal));
            await SaveHeldRows(runner);

            await runner.Restart(restart);
            await runner.Watermark(2);
            Assert.Equal(s_heldRows, runner.Destination.TakeSent());
        }

        [Theory]
        [InlineData(RestartKind.NewProcess)]
        [InlineData(RestartKind.SameProcess)]
        public async Task RowsHeldBeforeTheFirstSendAreNotDeletedFromTheDestination(RestartKind restart)
        {
            await using var runner = new Runner(SinkKind.Simple, ExecutionMode.OnWatermark, existing: [1, 2, 7]);
            await runner.Start();
            await runner.Receive((1, 1, "a"), (1, 2, "b"), (1, 3, "c"));
            await runner.Checkpoint();
            await runner.Restart(restart);
            Assert.Empty(runner.Destination.TakeSent());

            await runner.Watermark(1);
            Assert.Equal(["upsert 1 a", "upsert 2 b", "upsert 3 c", "delete 7"], runner.Destination.TakeSent());
        }

        private static readonly string[] s_heldPrintedRows = ["-1 1 a", "1 1 a2", "-1 2 b", "1 4 d"];

        private static async Task<long> StartWithPrintedRows(Runner runner)
        {
            await runner.Start();
            await runner.Receive((1, 1, "a"), (1, 2, "b"), (1, 3, "c"));
            await runner.Watermark(1);
            var version = await runner.Checkpoint();
            Assert.Equal(["1 1 a", "1 2 b", "1 3 c"], runner.Destination.TakeSent());
            return version;
        }

        [Theory]
        [InlineData(RestartKind.NewProcess)]
        [InlineData(RestartKind.SameProcess)]
        public async Task TheConsoleSinkPrintsHeldRowsOnTheFirstWatermarkAfterARestart(RestartKind restart)
        {
            await using var runner = new Runner(SinkKind.Console, ExecutionMode.OnWatermark);
            await StartWithPrintedRows(runner);
            await SaveHeldRows(runner);
            // After the checkpoint: the restart takes it back
            await runner.Receive((1, 9, "not saved"));

            await runner.Restart(restart);
            // Not at a checkpoint, the rows still wait for their watermark
            await runner.Checkpoint();
            await runner.Restart(restart);
            Assert.Empty(runner.Destination.TakeSent());
            await runner.Watermark(2);
            Assert.Equal(s_heldPrintedRows, runner.Destination.TakeSent());

            // Printed once only, also after the next restart
            await runner.Checkpoint();
            await runner.Restart(restart);
            await runner.Watermark(3);
            Assert.Empty(runner.Destination.TakeSent());
        }

        [Theory]
        [InlineData(RestartKind.NewProcess)]
        [InlineData(RestartKind.SameProcess)]
        public async Task TheConsoleSinkPrintsHeldRowsAfterARollback(RestartKind restart)
        {
            await using var runner = new Runner(SinkKind.Console, ExecutionMode.OnWatermark);
            var printed = await StartWithPrintedRows(runner);
            var held = await SaveHeldRows(runner);
            await runner.Watermark(2);
            await runner.Checkpoint();
            Assert.Equal(s_heldPrintedRows, runner.Destination.TakeSent());

            await runner.Restart(restart, held);
            await runner.Watermark(2);
            Assert.Equal(s_heldPrintedRows, runner.Destination.TakeSent());

            await runner.Restart(restart, printed);
            await runner.Watermark(2);
            Assert.Empty(runner.Destination.TakeSent());
        }

        [Fact]
        public async Task TheConsoleSinkWritesNoPageWhenNoRowWaits()
        {
            await using var runner = new Runner(SinkKind.Console, ExecutionMode.OnWatermark);

            async Task PrintedRow(long key)
            {
                await runner.Receive((1, key, "x"));
                await runner.Watermark(key);
            }

            await runner.Start();
            Assert.Equal(0ul, await PagesOf(runner, () => PrintedRow(1)));
            Assert.Equal(0ul, await PagesOf(runner, () => PrintedRow(2)));
            Assert.Equal(1ul, await PagesOf(runner, () => runner.Receive((1, 3, "x"))));
            Assert.NotEqual(0ul, await PagesOf(runner, () => PrintedRow(4)));
            Assert.Equal(0ul, await PagesOf(runner, () => PrintedRow(5)));
            Assert.Equal(0ul, await PagesOf(runner, () => Task.CompletedTask));
        }

        [Fact]
        public async Task TheConsoleSinkDoesNotKeepSavingRowsThatCancelledOut()
        {
            await using var runner = new Runner(SinkKind.Console, ExecutionMode.OnWatermark);
            await StartWithPrintedRows(runner);
            await runner.Receive((1, 4, "d"), (-1, 4, "d"));
            await runner.Checkpoint();
            Assert.Equal(0L, runner.SavedChangedKeyVersion);

            // Saved rows that are cancelled out are removed once
            await runner.Receive((1, 5, "e"));
            await runner.Checkpoint();
            await runner.Receive((-1, 5, "e"));
            long removed = await runner.Checkpoint();
            await runner.Checkpoint();
            Assert.Equal(removed, runner.SavedChangedKeyVersion);
            await runner.Restart(RestartKind.NewProcess);
            await runner.Watermark(2);
            Assert.Empty(runner.Destination.TakeSent());
        }

        [Theory]
        [MemberData(nameof(ConsoleCases))]
        public async Task TheConsoleSinkKeepsManyHeldRowsWithASmallCache(RestartKind restart, bool backgroundCommit)
        {
            await using var runner = new Runner(SinkKind.Console, ExecutionMode.OnWatermark, cachePages: 4, backgroundCommit: backgroundCommit);
            await StartWithPrintedRows(runner);
            await runner.Receive(Enumerable.Range(100, 400).Select(x => (1, (long)x, "new")).ToArray());
            await runner.Checkpoint();

            await runner.Restart(restart);
            await runner.Checkpoint();
            Assert.Empty(runner.Destination.TakeSent());
            await runner.Watermark(2);
            Assert.Equal(Enumerable.Range(100, 400).Select(x => $"1 {x} new"), runner.Destination.TakeSent());
        }

        [Theory]
        [MemberData(nameof(ConsoleCases))]
        public async Task AFailedSaveOfTheConsoleRowsGoesBackToTheLastCheckpoint(RestartKind restart, bool backgroundCommit)
        {
            await using var runner = new Runner(SinkKind.Console, ExecutionMode.OnWatermark, backgroundCommit: backgroundCommit);
            await StartWithPrintedRows(runner);
            await runner.Receive((-1, 1, "a"), (1, 1, "a2"), (-1, 2, "b"), (1, 4, "d"));
            // Only the waiting rows have pages to write
            runner.PageWriteHook = (_, _) => throw new IOException("The storage failed for the test.");
            await Assert.ThrowsAnyAsync<Exception>(runner.Checkpoint);
            runner.PageWriteHook = null;

            // Nothing waited there, the source sends the rows again
            await runner.Restart(restart);
            await runner.Watermark(2);
            Assert.Empty(runner.Destination.TakeSent());
            await SaveHeldRows(runner);
            await runner.Restart(restart);
            await runner.Watermark(3);
            Assert.Equal(s_heldPrintedRows, runner.Destination.TakeSent());
        }

        public static TheoryData<RestartKind, bool> ConsoleCases() => new TheoryData<RestartKind, bool>()
        {
            { RestartKind.NewProcess, false },
            { RestartKind.NewProcess, true },
            { RestartKind.SameProcess, false },
            { RestartKind.SameProcess, true }
        };

        // An older console sink opens "tree" and never clears or saves it, what is there comes back at every start
        [Fact]
        public async Task AnOlderConsoleSinkFindsNoSavedRows()
        {
            await using var runner = new Runner(SinkKind.Console, ExecutionMode.OnWatermark);
            await StartWithPrintedRows(runner);
            await SaveHeldRows(runner);
            Assert.True(runner.HasState("waiting_rows"));
            Assert.False(runner.HasState("tree"));
        }

        [Theory]
        [InlineData(RestartKind.NewProcess)]
        [InlineData(RestartKind.SameProcess)]
        public async Task TheConsoleSinkDoesNotPrintRowsFromBeforeAnOlderVersionRan(RestartKind restart)
        {
            await using var runner = new Runner(SinkKind.Console, ExecutionMode.OnWatermark);
            await StartWithPrintedRows(runner);
            await SaveHeldRows(runner);

            // The older version prints, its checkpoint keeps the saved rows
            await runner.Restart(restart);
            await runner.ForgetChangedKeys();
            await runner.Receive((1, 5, "e"));
            await runner.Watermark(2);
            Assert.Equal(["1 5 e"], runner.Destination.TakeSent());
            await runner.Checkpoint();

            await runner.Restart(restart);
            await runner.Watermark(3);
            await runner.Checkpoint();
            Assert.Empty(runner.Destination.TakeSent());
        }

        // Random changes, watermarks, checkpoints and restarts against a model
        [Theory]
        [InlineData(SinkKind.Column, ExecutionMode.OnWatermark, 1, 1000, false)]
        [InlineData(SinkKind.Column, ExecutionMode.Hybrid, 2, 4, false)]
        [InlineData(SinkKind.Column, ExecutionMode.OnWatermark, 3, 4, true)]
        [InlineData(SinkKind.ColumnStaged, ExecutionMode.OnWatermark, 4, 1000, false)]
        [InlineData(SinkKind.ColumnStaged, ExecutionMode.Hybrid, 5, 4, true)]
        [InlineData(SinkKind.Simple, ExecutionMode.OnWatermark, 6, 1000, false)]
        [InlineData(SinkKind.Simple, ExecutionMode.Hybrid, 7, 24, true)]
        public async Task RandomRestartsSendEveryHeldRowOnce(SinkKind kind, ExecutionMode mode, int seed, int cachePages, bool backgroundCommit)
        {
            const int Keys = 600;
            var random = new Random(seed);
            await using var runner = new Runner(kind, mode, cachePages: cachePages, backgroundCommit: backgroundCommit);
            await runner.Start();

            var rows = new SortedDictionary<long, string>();
            var held = new SortedSet<long>();
            var saved = new List<(long version, SortedDictionary<long, string> rows, SortedSet<long> held)>();
            int textNumber = 0;
            long watermark = 0;

            async Task Change(int count)
            {
                var batch = new List<(int, long, string)>();
                for (int i = 0; i < count; i++)
                {
                    long key = random.Next(Keys);
                    bool exists = rows.Remove(key, out var old);
                    if (exists)
                    {
                        batch.Add((-1, key, old!));
                    }
                    if (!exists || random.Next(3) != 0)
                    {
                        var text = $"text {++textNumber}";
                        batch.Add((1, key, text));
                        rows[key] = text;
                    }
                    held.Add(key);
                }
                await runner.Receive(batch.ToArray());
            }

            async Task SendAll()
            {
                await runner.Watermark(++watermark);
                Assert.Equal(held.Select(x => rows.TryGetValue(x, out var text) ? $"upsert {x} {text}" : $"delete {x}"), runner.Destination.TakeSent());
                held.Clear();
            }

            async Task Save()
            {
                var version = await runner.Checkpoint();
                Assert.Empty(runner.Destination.TakeSent());
                saved.Add((version, new SortedDictionary<long, string>(rows), new SortedSet<long>(held)));
            }

            // The first rows are sent at the watermark or at the checkpoint, by mode
            await Change(300);
            await runner.Watermark(++watermark);
            var first = await runner.Checkpoint();
            Assert.Equal(held.Where(rows.ContainsKey).Select(x => $"upsert {x} {rows[x]}"), runner.Destination.TakeSent().Where(x => x.StartsWith("upsert")));
            held.Clear();
            saved.Add((first, new SortedDictionary<long, string>(rows), new SortedSet<long>()));
            int restartsWithHeldRows = 0;
            for (int step = 0; step < 200; step++)
            {
                switch (random.Next(8))
                {
                    case 0:
                    case 1:
                        await SendAll();
                        break;
                    case 2:
                    case 3:
                        await Save();
                        break;
                    case 4:
                        // Now and then to an older checkpoint, the later ones are gone
                        int target = random.Next(3) == 0 ? random.Next(Math.Max(0, saved.Count - 4), saved.Count) : saved.Count - 1;
                        saved.RemoveRange(target + 1, saved.Count - target - 1);
                        var point = saved[target];
                        await runner.Restart(random.Next(2) == 0 ? RestartKind.NewProcess : RestartKind.SameProcess, point.version);
                        rows = new SortedDictionary<long, string>(point.rows);
                        held = new SortedSet<long>(point.held);
                        restartsWithHeldRows += held.Count > 0 ? 1 : 0;
                        Assert.Empty(runner.Destination.TakeSent());
                        break;
                    default:
                        await Change(1 + random.Next(random.Next(4) == 0 ? 200 : 10));
                        break;
                }
            }
            await SendAll();
            Assert.True(restartsWithHeldRows > 3, $"Only {restartsWithHeldRows} restarts had rows that waited.");
        }
    }
}
