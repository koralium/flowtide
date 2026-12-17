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
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Core.Tests.Operators;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.MultiJoin
{
    [Collection(nameof(MultiJoinAllocationCollection))]
    public class MultiJoinStagedTreeTests : OperatorTestBase, IDisposable, IAsyncLifetime
    {
        private readonly BufferBlock<IStreamEvent> _outputBlock = new BufferBlock<IStreamEvent>();
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-mj-staged-tests", Guid.NewGuid().ToString("N"));
        private readonly List<MultiJoinOperator> _operators = new List<MultiJoinOperator>();
        private FileCachePersistentStorage? _storage;
        private int? _cachePageCount;
        private int? _pageSizeBytes;

        protected override StateManagerOptions CreateStateManagerOptions()
        {
            _storage?.Dispose();
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/persistent_{Guid.NewGuid():N}" });
            var opts = new StateManagerOptions()
            {
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/tmp_{Guid.NewGuid():N}" }
            };
            if (_cachePageCount.HasValue)
            {
                opts.CachePageCount = _cachePageCount.Value;
                opts.MinCachePageCount = Math.Min(16, _cachePageCount.Value);
            }
            if (_pageSizeBytes.HasValue)
            {
                opts.DefaultBPlusTreePageSizeBytes = _pageSizeBytes.Value;
            }
            return opts;
        }

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            foreach (var op in _operators)
            {
                await op.DisposeAsync();
            }
        }

        void IDisposable.Dispose()
        {
            Dispose();
            _storage?.Dispose();
            try
            {
                if (Directory.Exists(_directory))
                {
                    Directory.Delete(_directory, true);
                }
            }
            catch (IOException)
            {
            }
        }

        private static ReadRelation Read(string name, int columns)
        {
            return new ReadRelation()
            {
                NamedTable = new NamedTable() { Names = new List<string>() { name } },
                BaseSchema = new NamedStruct()
                {
                    Names = Enumerable.Range(0, columns).Select(x => "c" + x).ToList(),
                    Struct = new Struct() { Types = Enumerable.Range(0, columns).Select(_ => (SubstraitBaseType)new AnyType()).ToList() }
                }
            };
        }

        private static FieldReference Field(int index)
        {
            return new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = index } };
        }

        private static MergeJoinRelation Join(JoinType type, Relation left, Relation right, params (int left, int right)[] keys)
        {
            return new MergeJoinRelation()
            {
                Type = type,
                Left = left,
                Right = right,
                LeftKeys = keys.Select(x => Field(x.left)).ToList(),
                RightKeys = keys.Select(x => Field(x.right)).ToList()
            };
        }

        // a(k1, v) join b(k1, k2, v) join c(k2, v)
        private static MergeJoinRelation Chain(JoinType first = JoinType.Inner, JoinType second = JoinType.Inner)
        {
            return Join(second, Join(first, Read("a", 2), Read("b", 3), (0, 2)), Read("c", 2), (3, 5));
        }

        // a(k1, k2, v) join b(k1, v) and c(k2, v) — a has primary + secondary index
        private static MergeJoinRelation Star()
        {
            return Join(JoinType.Inner, Join(JoinType.Inner, Read("a", 3), Read("b", 2), (0, 3)), Read("c", 2), (1, 5));
        }

        private Task<MultiJoinOperator> Start(MergeJoinRelation root, TaskScheduler? scheduler = null)
            => Start(root, scheduler, timeProvider: null, maxDegreeOfParallelism: 1, idleSendFunc: null);

        private async Task<MultiJoinOperator> Start(
            MergeJoinRelation root,
            TaskScheduler? scheduler,
            TimeProvider? timeProvider,
            int maxDegreeOfParallelism = 1,
            Func<ControlTargetLease, TriggerEvent, CancellationToken, Task<bool>>? idleSendFunc = null)
        {
            var plan = MultiJoinPlanBuilder.Discover(root, 9)!;
            var options = new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = maxDegreeOfParallelism
            };
            if (scheduler != null)
            {
                options.TaskScheduler = scheduler;
            }
            var op = MultiJoinOperator.Create(plan, FunctionsRegister, options, timeProvider, idleSendFunc);
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);
            return op;
        }

        // Stages a batch directly on the operator without going through the async dataflow queue
        private static async Task StageDirect(MultiJoinOperator op, int targetId, IReadOnlyList<(object?[] row, int weight)> rows, int columnCount, uint iteration = 0)
        {
            var message = CreateMessage(rows, columnCount, iteration);
            try
            {
                await foreach (var _ in op.OnRecieve(targetId, message.Data, 0))
                {
                }
            }
            finally
            {
                message.Data.Data.Return();
            }
        }

        private static StreamMessage<StreamEventBatch> CreateMessage(IReadOnlyList<(object?[] row, int weight)> rows, int columnCount, uint iteration = 0)
        {
            var allocator = GlobalMemoryManager.Instance;
            var cols = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                cols[c] = Column.Create(allocator);
            }
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                weights.Add(rows[i].weight);
                iterations.Add(iteration);
                for (int c = 0; c < columnCount; c++)
                {
                    object? val = rows[i].row[c];
                    if (val == null)
                    {
                        cols[c].Add(NullValue.Instance);
                    }
                    else if (val is long l)
                    {
                        cols[c].Add(new Int64Value(l));
                    }
                    else if (val is int iv)
                    {
                        cols[c].Add(new Int64Value(iv));
                    }
                    else if (val is string s)
                    {
                        cols[c].Add(new StringValue(s));
                    }
                    else
                    {
                        throw new NotSupportedException($"Unsupported test value type {val.GetType()}");
                    }
                }
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols)));
            batch.Data.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
        }

        private static void Accumulate(StreamEventBatch batch, Dictionary<string, long> actual)
        {
            var data = batch.Data.EventBatchData;
            var weights = batch.Data.Weights;
            var container = new DataValueContainer();
            for (int r = 0; r < batch.Data.Count; r++)
            {
                var parts = new string[data.Columns.Count];
                for (int c = 0; c < data.Columns.Count; c++)
                {
                    data.Columns[c].GetValueAt(r, container, default);
                    parts[c] = container.IsNull ? "null" : container.Type == ArrowTypeId.Int64 ? container.AsLong.ToString() : container.AsString.ToString();
                }
                string key = string.Join("|", parts);
                long next = (actual.TryGetValue(key, out long cur) ? cur : 0) + weights[r];
                if (next == 0)
                {
                    actual.Remove(key);
                }
                else
                {
                    actual[key] = next;
                }
            }
        }

        private async Task<IStreamEvent> ReceiveOrFail(MultiJoinOperator op, int timeoutSeconds = 180)
        {
            var receive = _outputBlock.ReceiveAsync(TimeSpan.FromSeconds(timeoutSeconds));
            if (await Task.WhenAny(receive, op.Completion) != receive)
            {
                await op.Completion;
                throw new InvalidOperationException("Operator completed before producing expected output.");
            }
            return await receive;
        }

        private async Task DrainUntilCheckpoint(MultiJoinOperator op, Dictionary<string, long> actual, long checkpointTime)
        {
            var cp = new Checkpoint(checkpointTime - 1, checkpointTime, checkpointTime);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
                else if (ev is Checkpoint)
                {
                    break;
                }
            }
        }

        private static async Task SendWatermark(ITargetBlock<IStreamEvent> target, string name, long value)
        {
            await target.SendAsync(new Watermark(name, LongWatermarkValue.Create(value)));
        }

        private async Task ReceiveUntilWatermark(MultiJoinOperator op, Dictionary<string, long> actual)
        {
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
                else if (ev is Watermark)
                {
                    break;
                }
            }
        }

        private async Task<long> ReceiveUntilOutputRows(MultiJoinOperator op, int expectedMinRows, Dictionary<string, long> actual)
        {
            long received = 0;
            while (received < expectedMinRows)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    received += msg.Data.Data.Count;
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
            }
            return received;
        }

        private static IDisposable WithStagedSettings(bool stageEveryBatch, long minSwapBytes = 2048, long maxBytes = 0, int drainPages = 2)
        {
            bool prevBuffering = MultiJoinOperator.StagedTreeBuffering;
            bool prevStageEvery = MultiJoinOperator.StageEveryBatch;
            long prevMinSwap = MultiJoinOperator.StagedTreeMinSwapBytes;
            long prevMaxBytes = MultiJoinOperator.StagedTreeMaxBytes;
            int prevDrainPages = MultiJoinOperator.StagedTreeDrainPages;

            MultiJoinOperator.StagedTreeBuffering = true;
            MultiJoinOperator.StageEveryBatch = stageEveryBatch;
            MultiJoinOperator.StagedTreeMinSwapBytes = minSwapBytes;
            MultiJoinOperator.StagedTreeMaxBytes = maxBytes;
            MultiJoinOperator.StagedTreeDrainPages = drainPages;

            return new Scope(() =>
            {
                MultiJoinOperator.StagedTreeBuffering = prevBuffering;
                MultiJoinOperator.StageEveryBatch = prevStageEvery;
                MultiJoinOperator.StagedTreeMinSwapBytes = prevMinSwap;
                MultiJoinOperator.StagedTreeMaxBytes = prevMaxBytes;
                MultiJoinOperator.StagedTreeDrainPages = prevDrainPages;
            });
        }

        private sealed class Scope : IDisposable
        {
            private readonly Action _onDispose;
            public Scope(Action onDispose) => _onDispose = onDispose;
            public void Dispose() => _onDispose();
        }

        [Fact]
        public async Task StagedChainSwapsAcrossMultipleInputsAndMatchesExactReference()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024, drainPages: 2);
            var op = await Start(Chain());

            var rng = new Random(12345);
            var stateA = new Dictionary<(long k1, string v), long>();
            var stateB = new Dictionary<(long k1, long k2, string v), long>();
            var stateC = new Dictionary<(long k2, string v), long>();

            // Send 20 interleaved batches across all 3 inputs, including updates & cancellations inside Tmp
            for (int round = 0; round < 20; round++)
            {
                var batchA = new List<(object?[] row, int weight)>();
                var batchB = new List<(object?[] row, int weight)>();
                var batchC = new List<(object?[] row, int weight)>();

                for (int i = 0; i < 25; i++)
                {
                    long k1 = rng.Next(0, 150);
                    long k2 = rng.Next(0, 150);
                    string va = "a_" + (round * 25 + i) + "_" + new string('x', 48);
                    string vb = "b_" + (round * 25 + i) + "_" + new string('y', 48);
                    string vc = "c_" + (round * 25 + i) + "_" + new string('z', 48);

                    batchA.Add((new object?[] { k1, va }, 1));
                    AddWeight(stateA, (k1, va), 1);

                    // Add a row that cancels out inside the same staged batch
                    if (i % 5 == 0)
                    {
                        string cancelVal = "cancel_" + round + "_" + i;
                        batchA.Add((new object?[] { k1, cancelVal }, 1));
                        batchA.Add((new object?[] { k1, cancelVal }, -1));
                    }

                    batchB.Add((new object?[] { k1, k2, vb }, 1));
                    AddWeight(stateB, (k1, k2, vb), 1);

                    batchC.Add((new object?[] { k2, vc }, 1));
                    AddWeight(stateC, (k2, vc), 1);
                }

                // Retract some earlier rows from A and B
                if (round > 2 && stateA.Count > 10)
                {
                    var keyA = stateA.Keys.First();
                    batchA.Add((new object?[] { keyA.k1, keyA.v }, -1));
                    AddWeight(stateA, keyA, -1);
                }
                if (round > 2 && stateB.Count > 10)
                {
                    var keyB = stateB.Keys.First();
                    batchB.Add((new object?[] { keyB.k1, keyB.k2, keyB.v }, -1));
                    AddWeight(stateB, keyB, -1);
                }

                await op.Targets[0].SendAsync(CreateMessage(batchA, 2));
                await op.Targets[1].SendAsync(CreateMessage(batchB, 3));
                await op.Targets[2].SendAsync(CreateMessage(batchC, 2));
            }

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);

            Assert.True(op.StagedSwapsCount >= 6, $"Expected multiple staged swaps across inputs, got {op.StagedSwapsCount}");
            Assert.False(op.HasDeferredRows);

            var expected = new Dictionary<string, long>();
            foreach (var (a, wa) in stateA)
            {
                foreach (var (b, wb) in stateB)
                {
                    if (a.k1 != b.k1) continue;
                    foreach (var (c, wc) in stateC)
                    {
                        if (b.k2 != c.k2) continue;
                        string key = $"{a.k1}|{a.v}|{b.k1}|{b.k2}|{b.v}|{c.k2}|{c.v}";
                        long w = wa * wb * wc;
                        long next = (expected.TryGetValue(key, out long cur) ? cur : 0) + w;
                        if (next == 0) expected.Remove(key); else expected[key] = next;
                    }
                }
            }

            Assert.Equal(expected.Count, actual.Count);
            foreach (var kv in expected)
            {
                Assert.True(actual.TryGetValue(kv.Key, out long got), $"Missing row {kv.Key}");
                Assert.Equal(kv.Value, got);
            }
        }

        [Fact]
        public async Task StagedStarWithSecondaryIndexMatchesExactReference()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024, drainPages: 2);
            var op = await Start(Star());

            var rng = new Random(54321);
            var stateA = new Dictionary<(long k1, long k2, string v), long>();
            var stateB = new Dictionary<(long k1, string v), long>();
            var stateC = new Dictionary<(long k2, string v), long>();

            for (int round = 0; round < 20; round++)
            {
                var batchA = new List<(object?[] row, int weight)>();
                var batchB = new List<(object?[] row, int weight)>();
                var batchC = new List<(object?[] row, int weight)>();

                for (int i = 0; i < 40; i++)
                {
                    long k1 = rng.Next(0, 20);
                    long k2 = rng.Next(0, 20);
                    string va = "a_" + round + "_" + i + "_" + new string('p', 20);
                    string vb = "b_" + round + "_" + i;
                    string vc = "c_" + round + "_" + i;

                    batchA.Add((new object?[] { k1, k2, va }, 1));
                    AddWeight(stateA, (k1, k2, va), 1);

                    if (i < 10)
                    {
                        batchB.Add((new object?[] { k1, vb }, 1));
                        AddWeight(stateB, (k1, vb), 1);
                        batchC.Add((new object?[] { k2, vc }, 1));
                        AddWeight(stateC, (k2, vc), 1);
                    }
                }

                if (round > 1 && stateA.Count > 5)
                {
                    var delA = stateA.Keys.First();
                    batchA.Add((new object?[] { delA.k1, delA.k2, delA.v }, -1));
                    AddWeight(stateA, delA, -1);
                }

                await op.Targets[0].SendAsync(CreateMessage(batchA, 3));
                await op.Targets[1].SendAsync(CreateMessage(batchB, 2));
                await op.Targets[2].SendAsync(CreateMessage(batchC, 2));
            }

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);

            Assert.True(op.StagedSwapsCount >= 3, $"Expected multiple swaps, got {op.StagedSwapsCount}");
            Assert.False(op.HasDeferredRows);

            var expected = new Dictionary<string, long>();
            foreach (var (a, wa) in stateA)
            {
                foreach (var (b, wb) in stateB)
                {
                    if (a.k1 != b.k1) continue;
                    foreach (var (c, wc) in stateC)
                    {
                        if (a.k2 != c.k2) continue;
                        string key = $"{a.k1}|{a.k2}|{a.v}|{b.k1}|{b.v}|{c.k2}|{c.v}";
                        long w = wa * wb * wc;
                        long next = (expected.TryGetValue(key, out long cur) ? cur : 0) + w;
                        if (next == 0) expected.Remove(key); else expected[key] = next;
                    }
                }
            }

            Assert.Equal(expected.Count, actual.Count);
            foreach (var kv in expected)
            {
                Assert.True(actual.TryGetValue(kv.Key, out long got), $"Missing row {kv.Key}");
                Assert.Equal(kv.Value, got);
            }
        }

        [Fact]
        public async Task StagedLeftJoinWithPadTablesMatchesExactReference()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024, drainPages: 2);
            var op = await Start(Chain(JoinType.Left, JoinType.Left));

            var stateA = new Dictionary<(long k1, string v), long>();
            var stateB = new Dictionary<(long k1, long k2, string v), long>();
            var stateC = new Dictionary<(long k2, string v), long>();

            // Load A first (unmatched -> padded), then B (un-pads some A), then C (un-pads some B), then retract B (re-pads A!)
            var rowsA = Enumerable.Range(0, 80).Select(i => (new object?[] { (long)(i % 30), "a_" + i + "_" + new string('a', 32) }, 1)).ToList();
            foreach (var (r, w) in rowsA) AddWeight(stateA, ((long)r[0]!, (string)r[1]!), w);
            await op.Targets[0].SendAsync(CreateMessage(rowsA, 2));

            var rowsB = Enumerable.Range(0, 40).Select(i => (new object?[] { (long)(i % 20), (long)(i % 15), "b_" + i + "_" + new string('b', 32) }, 1)).ToList();
            foreach (var (r, w) in rowsB) AddWeight(stateB, ((long)r[0]!, (long)r[1]!, (string)r[2]!), w);
            await op.Targets[1].SendAsync(CreateMessage(rowsB, 3));

            var rowsC = Enumerable.Range(0, 20).Select(i => (new object?[] { (long)(i % 10), "c_" + i + "_" + new string('c', 32) }, 1)).ToList();
            foreach (var (r, w) in rowsC) AddWeight(stateC, ((long)r[0]!, (string)r[1]!), w);
            await op.Targets[2].SendAsync(CreateMessage(rowsC, 2));

            // Delete half of B so some previously-matched A rows flip back to null-padded
            var delB = rowsB.Take(20).Select(x => (x.Item1, -1)).ToList();
            foreach (var (r, w) in delB) AddWeight(stateB, ((long)r[0]!, (long)r[1]!, (string)r[2]!), w);
            await op.Targets[1].SendAsync(CreateMessage(delB, 3));

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);

            Assert.True(op.StagedSwapsCount >= 2);
            Assert.False(op.HasDeferredRows);

            var expected = new Dictionary<string, long>();
            foreach (var (a, wa) in stateA)
            {
                var bMatches = stateB.Where(kv => kv.Key.k1 == a.k1).ToList();
                if (bMatches.Count == 0)
                {
                    AddExpected(expected, $"{a.k1}|{a.v}|null|null|null|null|null", wa);
                }
                else
                {
                    foreach (var (b, wb) in bMatches)
                    {
                        var cMatches = stateC.Where(kv => kv.Key.k2 == b.k2).ToList();
                        if (cMatches.Count == 0)
                        {
                            AddExpected(expected, $"{a.k1}|{a.v}|{b.k1}|{b.k2}|{b.v}|null|null", wa * wb);
                        }
                        else
                        {
                            foreach (var (c, wc) in cMatches)
                            {
                                AddExpected(expected, $"{a.k1}|{a.v}|{b.k1}|{b.k2}|{b.v}|{c.k2}|{c.v}", wa * wb * wc);
                            }
                        }
                    }
                }
            }

            Assert.Equal(expected.Count, actual.Count);
            foreach (var kv in expected)
            {
                Assert.True(actual.TryGetValue(kv.Key, out long got), $"Missing row {kv.Key}");
                Assert.Equal(kv.Value, got);
            }
        }

        [Fact]
        public async Task StagedRowsFlushOnWatermarkAndLoopPrepare()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            var op = await Start(Chain());

            for (int i = 0; i < op.Targets.Length; i++)
            {
                await SendWatermarkInitialize(op.Targets[i], new HashSet<string>() { "t" + i });
            }

            await StageDirect(op, 0, new[] { (new object?[] { 1L, "a1" }, 1) }, 2);
            await StageDirect(op, 1, new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3);
            await StageDirect(op, 2, new[] { (new object?[] { 2L, "c1" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);

            // Watermark must flush staged rows without a checkpoint
            await SendWatermark(op.Targets[0], "t0", 1);
            await SendWatermark(op.Targets[1], "t1", 1);
            await SendWatermark(op.Targets[2], "t2", 1);

            var actual = new Dictionary<string, long>();
            // Wait for the echoed Watermark so OnWatermark completes post-FlushAll cleanup before staging again
            await ReceiveUntilWatermark(op, actual);
            Assert.Single(actual);
            Assert.True(actual.ContainsKey("1|a1|1|2|b1|2|c1"));

            // Now stage another set and verify LockingEventPrepare flushes it too
            await StageDirect(op, 0, new[] { (new object?[] { 10L, "a10" }, 1) }, 2);
            await StageDirect(op, 1, new[] { (new object?[] { 10L, 20L, "b10" }, 1) }, 3);
            await StageDirect(op, 2, new[] { (new object?[] { 20L, "c20" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);

            var prepare = new LockingEventPrepare(new Checkpoint(1, 2, 1), false);
            foreach (var target in op.Targets)
            {
                await target.SendAsync(prepare);
            }

            await ReceiveUntilOutputRows(op, 1, actual);
            Assert.Equal(2, actual.Count);
            Assert.True(actual.ContainsKey("10|a10|10|20|b10|20|c20"));
        }

        [Fact]
        public async Task StagedRowsAreDroppedByRestoreAndNotReplayed()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            var op = await Start(Chain());

            // Stage rows into input 0 without flushing or checkpointing
            await StageDirect(op, 0, new[] { (new object?[] { 7L, "stale_a" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);

            // Simulate crash + restore
            await ReinitializeOperator(op);
            Assert.False(op.HasDeferredRows);

            // Send matching rows on inputs 1 and 2; if stale ephemeral staged rows survived restore, they would join
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 7L, 8L, "b7" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 8L, "c8" }, 1) }, 2));

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);
            Assert.Empty(actual);
        }

        [Fact]
        public async Task NonZeroIterationBatchFlushesStagedTreeAndPreservesOutput()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            var op = await Start(Chain());

            await StageDirect(op, 1, new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3);
            await StageDirect(op, 2, new[] { (new object?[] { 2L, "c1" }, 1) }, 2);
            await StageDirect(op, 0, new[] { (new object?[] { 1L, "a_iter0" }, 1) }, 2, iteration: 0);
            Assert.True(op.HasDeferredRows);

            // Non-zero iteration batch on input 0 must flush all staged inputs first, preserving iteration 5
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "a_iter5" }, 1) }, 2, iteration: 5));

            var cp = new Checkpoint(0, 1, 1);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }
            var actualWithIter = new Dictionary<(string row, uint iteration), long>();
            var container = new DataValueContainer();
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        var data = msg.Data.Data.EventBatchData;
                        var weights = msg.Data.Data.Weights;
                        var iters = msg.Data.Data.Iterations;
                        for (int r = 0; r < msg.Data.Data.Count; r++)
                        {
                            var parts = new string[data.Columns.Count];
                            for (int c = 0; c < data.Columns.Count; c++)
                            {
                                data.Columns[c].GetValueAt(r, container, default);
                                parts[c] = container.IsNull ? "null" : container.Type == ArrowTypeId.Int64 ? container.AsLong.ToString() : container.AsString.ToString();
                            }
                            AddWeight(actualWithIter, (string.Join("|", parts), iters[r]), weights[r]);
                        }
                    }
                    finally
                    {
                        msg.Data.Return();
                    }
                }
                else if (ev is Checkpoint)
                {
                    break;
                }
            }

            Assert.Equal(2, actualWithIter.Count);
            Assert.True(actualWithIter.ContainsKey(("1|a_iter0|1|2|b1|2|c1", 0u)));
            Assert.True(actualWithIter.ContainsKey(("1|a_iter5|1|2|b1|2|c1", 5u)));
        }

        [Fact]
        public void EscalationTriggerActivatesOnHeavyCacheMissesAndLowDensityByteCeiling()
        {
            var plan = MultiJoinPlanBuilder.Discover(Chain(), 9)!;
            var staged = new StagedTree(plan.Inputs[0].PrimaryOrder, plan.Inputs[0].ColumnCount, "stg0");

            // 1. High-density in-RAM flush (0 misses, density 10, Tier 1) never escalates
            staged.RecordPrimaryFlush(rowCount: 10_000, primaryLeafHits: 1_000, primaryCacheMisses: 0, wasBuffering: false, hitByteCeiling: false);
            Assert.False(staged.ShouldEscalate);

            // 2. Buffered flush with >= 50% primary cache misses (>= 1000 misses) escalates without byte ceiling
            staged.RecordPrimaryFlush(rowCount: 20_000, primaryLeafHits: 4_000, primaryCacheMisses: 2_500, wasBuffering: true, hitByteCeiling: false);
            Assert.True(staged.ShouldEscalate);

            staged.ClearEscalation();
            Assert.False(staged.ShouldEscalate);

            // 3. Heavy cache misses do not escalate when not yet buffering (Tier 1)
            staged.RecordPrimaryFlush(rowCount: 20_000, primaryLeafHits: 4_000, primaryCacheMisses: 2_500, wasBuffering: false, hitByteCeiling: false);
            Assert.False(staged.ShouldEscalate);

            // 4. Full 16 MB byte-ceiling flush with low primary density (< 16 rows/leaf, > 6.25% fanout), even at 0 misses, escalates
            staged.RecordPrimaryFlush(rowCount: 100_000, primaryLeafHits: 10_000, primaryCacheMisses: 0, wasBuffering: true, hitByteCeiling: true);
            Assert.True(staged.ShouldEscalate);

            // 5. Full 16 MB byte-ceiling flush with dense primary (>= 16 rows/leaf, <= 6.25% fanout) and 0 misses does not escalate
            staged.ClearEscalation();
            staged.RecordPrimaryFlush(rowCount: 100_000, primaryLeafHits: 5_000, primaryCacheMisses: 0, wasBuffering: true, hitByteCeiling: true);
            Assert.False(staged.ShouldEscalate);
        }

        [Fact]
        public async Task DirectInputPreemptsActivelyDrainingStagedInputWithoutDeadlock()
        {
            var prevBudget = MultiJoinOperator.RowBudget;
            MultiJoinOperator.RowBudget = 1; // Set before Start so cursors capture RowBudget=1 and saturate the 64-slot channel
            using var _ = WithStagedSettings(stageEveryBatch: false, minSwapBytes: 1024, drainPages: 1);
            var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            MultiJoinOperator.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();
            try
            {
                var op = await Start(Chain());

                // Preload B and C on direct path so A's drain produces 4000 1-row parts (well above the 64-slot channel)
                var rowsB = Enumerable.Range(0, 10).SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, (long)k, $"b_{k}_{j}" }, 1))).ToList();
                var rowsC = Enumerable.Range(0, 10).Select(k => (new object?[] { (long)k, $"c_{k}" }, 1)).ToList();
                await op.Targets[1].SendAsync(CreateMessage(rowsB, 3));
                await op.Targets[2].SendAsync(CreateMessage(rowsC, 2));

                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                // Stage enough data on input 0 to start a background drain and saturate DrainChannel while holding _l1Lock
                MultiJoinOperator.StageEveryBatch = true;
                var rowsA = Enumerable.Range(0, 200).Select(i => (new object?[] { (long)(i % 10), $"a_{i}_" + new string('x', 40) }, 1)).ToList();
                await op.Targets[0].SendAsync(CreateMessage(rowsA, 2));

                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Switch off StageEveryBatch so input 2 takes the direct Tier-1 path and must pump DrainChannel to avoid deadlock
                MultiJoinOperator.StageEveryBatch = false;
                await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 0L, "c_extra" }, 1) }, 2));

                await DrainUntilCheckpoint(op, actual, 2);

                Assert.True(op.MaxPartRows <= MultiJoinOperator.RoundPartBudgets, $"Expected low RowBudget to cap part size, got {op.MaxPartRows}");
                Assert.True(op.ChannelWritesBlockedForTests >= 1, "Expected DrainChannel to saturate under RowBudget=1");
                Assert.True(op.L1LockContentionsForTests >= 1, "Expected direct Tier-1 input to contend on _l1Lock while drainer held it");
                // Expected: 200 A * 20 B * 1 C = 4000, plus 20 A (k=0) * 20 B * 1 c_extra = 400 -> 4400 distinct joined rows
                Assert.Equal(4400, actual.Count);
                Assert.All(actual.Values, w => Assert.Equal(1L, w));
            }
            finally
            {
                MultiJoinOperator.ChannelWriteBlockedHookForTests = null;
                MultiJoinOperator.RowBudget = prevBudget;
            }
        }

        [Fact]
        public async Task StartStagedDrainSchedulerFailureLeavesCleanStateAndRecovers()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024, drainPages: 2);
            var scheduler = new FailingTaskScheduler();
            var op = await Start(Chain(), scheduler);

            await StageDirect(op, 1, new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3);
            await StageDirect(op, 2, new[] { (new object?[] { 2L, "c1" }, 1) }, 2);

            var rowsA = Enumerable.Range(0, 30).Select(i => (new object?[] { 1L, $"a_{i}_" + new string('k', 32) }, 1)).ToList();
            scheduler.FailNext = true;
            var msgA = CreateMessage(rowsA, 2);
            try
            {
                var ex = await Assert.ThrowsAsync<TaskSchedulerException>(async () =>
                {
                    await foreach (var __ in op.OnRecieve(0, msgA.Data, 0))
                    {
                    }
                });
                Assert.IsType<InvalidOperationException>(ex.InnerException);
                Assert.Contains("Scheduler rejected task", ex.InnerException.Message);
            }
            finally
            {
                msgA.Data.Data.Return();
                scheduler.FailNext = false;
            }

            // Failed swap must revert cleanly so staged rows stay intact and flush normally once scheduler recovers
            Assert.True(op.HasDeferredRows);
            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);
            Assert.False(op.HasDeferredRows);
            Assert.Equal(30, actual.Count);
            Assert.All(actual.Values, w => Assert.Equal(1L, w));
        }

        [Fact]
        public async Task EarlyConsumerStopDuringFullDrainChannelDoesNotHangOrLeakLock()
        {
            var prevBudget = MultiJoinOperator.RowBudget;
            MultiJoinOperator.RowBudget = 1; // Set before Start so DrainChannel genuinely saturates
            using var _ = WithStagedSettings(stageEveryBatch: false, minSwapBytes: 1024, maxBytes: 0, drainPages: 1);
            var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            MultiJoinOperator.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();
            try
            {
                var op = await Start(Chain());

                var rowsB = Enumerable.Range(0, 10).SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, (long)k, $"b_{k}_{j}" }, 1))).ToList();
                var rowsC = Enumerable.Range(0, 10).Select(k => (new object?[] { (long)k, $"c_{k}" }, 1)).ToList();
                await op.Targets[1].SendAsync(CreateMessage(rowsB, 3));
                await op.Targets[2].SendAsync(CreateMessage(rowsC, 2));
                var init = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, init, 1);

                // First batch starts a background drainer that fills the 64-slot channel and blocks in WriteAsync
                MultiJoinOperator.StageEveryBatch = true;
                var rowsA1 = Enumerable.Range(0, 200).Select(i => (new object?[] { (long)(i % 10), $"a1_{i}_" + new string('x', 40) }, 1)).ToList();
                await StageDirect(op, 0, rowsA1, 2);
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Non-zero iteration enters FlushAllAndProcess -> FinishStagedDrain(0) directly; break after first yielded part
                var trigger = CreateMessage(new[] { (new object?[] { 0L, "trigger" }, 1) }, 2, iteration: 1);
                int receivedParts = 0;
                try
                {
                    await foreach (var __ in op.OnRecieve(0, trigger.Data, 0))
                    {
                        receivedParts++;
                        break;
                    }
                }
                finally
                {
                    trigger.Data.Data.Return();
                }

                Assert.Equal(1, receivedParts);
                Assert.True(op.ChannelWritesBlockedForTests >= 1, "Expected channel backpressure before early break");
                Assert.True(op.FinishStagedDrainEntriesForTests >= 1, "Expected early break to occur inside FinishStagedDrain");
                Assert.True(op.L1LockAvailableForTests, "Expected _l1Lock to be released before DisposeAsync");
                await op.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                MultiJoinOperator.ChannelWriteBlockedHookForTests = null;
                MultiJoinOperator.RowBudget = prevBudget;
            }
        }

        [Fact]
        public async Task ConcurrentMultiInputDrainsPumpBothChannelsWithoutDuplicateWaiters()
        {
            var prevBudget = MultiJoinOperator.RowBudget;
            MultiJoinOperator.RowBudget = 4; // Set before Start so cursors use budget 4
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024, drainPages: 1);
            var firstChunkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondChunkEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseFirstChunk = new ManualResetEventSlim(false);
            using var releaseSecondChunk = new ManualResetEventSlim(false);
            int hookCalls = 0;
            try
            {
                var op = await Start(Chain());

                // Preload C and initial B so A's drain produces output across multiple chunks
                var rowsC = Enumerable.Range(0, 10).Select(k => (new object?[] { (long)k, $"c_{k}" }, 1)).ToList();
                var rowsBInit = Enumerable.Range(0, 10).Select(k => (new object?[] { (long)k, (long)k, $"b_init_{k}" }, 1)).ToList();
                await op.Targets[2].SendAsync(CreateMessage(rowsC, 2));
                await op.Targets[1].SendAsync(CreateMessage(rowsBInit, 3));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                MultiJoinOperator.JoinHookForTests = () =>
                {
                    int call = Interlocked.Increment(ref hookCalls);
                    if (call == 1)
                    {
                        firstChunkEntered.TrySetResult();
                        releaseFirstChunk.Wait(TimeSpan.FromSeconds(10));
                    }
                    else if (call == 2)
                    {
                        secondChunkEntered.TrySetResult();
                        releaseSecondChunk.Wait(TimeSpan.FromSeconds(10));
                    }
                };
                int waitHookCalls = 0;
                MultiJoinOperator.WaitDrainChannelHookForTests = () =>
                {
                    int w = Interlocked.Increment(ref waitHookCalls);
                    if (w == 1)
                    {
                        // Both channels now have PendingWaitToRead registered while empty; release chunk 1
                        releaseFirstChunk.Set();
                    }
                    else if (w >= 2 && op.StagedChannelWaitReusesForTests >= 1)
                    {
                        releaseSecondChunk.Set();
                    }
                };

                // Start drainer on input 0 with enough rows to span multiple leaf pages
                var rowsA = Enumerable.Range(0, 1500).Select(i => (new object?[] { (long)(i % 10), $"a_{i}_" + new string('a', 64) }, 1)).ToList();
                await StageDirect(op, 0, rowsA, 2);
                await firstChunkEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Start a second concurrent drainer on input 1 while input 0 holds _l1Lock (input 1's channel stays empty)
                var rowsB = Enumerable.Range(0, 40).Select(i => (new object?[] { (long)(i % 10), (long)(i % 10), $"b2_{i}_" + new string('b', 64) }, 1)).ToList();
                await StageDirect(op, 1, rowsB, 3);

                // Checkpoint enters FinishStagedDrain(0) -> WaitDrainChannelHookForTests drives both gates deterministically
                var cpTask = DrainUntilCheckpoint(op, actual, 2);
                await secondChunkEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                if (op.StagedChannelWaitReusesForTests >= 1)
                {
                    releaseSecondChunk.Set();
                }
                await cpTask.WaitAsync(TimeSpan.FromSeconds(15));

                Assert.False(op.HasDeferredRows);
                Assert.True(op.StagedChannelWaitReusesForTests >= 1, "Expected pending WaitToReadAsync on concurrent drain channel to be reused");
                // 1500 A rows join with 1 b_init + 4 b2 rows per key = 7500 distinct joined rows
                Assert.Equal(7500, actual.Count);
                Assert.All(actual.Values, w => Assert.Equal(1L, w));
            }
            finally
            {
                releaseFirstChunk.Set();
                releaseSecondChunk.Set();
                MultiJoinOperator.WaitDrainChannelHookForTests = null;
                MultiJoinOperator.JoinHookForTests = null;
                MultiJoinOperator.RowBudget = prevBudget;
            }
        }

        [Fact]
        public async Task ConcurrentDrainerFaultOnSecondInputSurfacesWithoutUnobservedTaskException()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024, drainPages: 1);
            var op = await Start(Chain());

            var rowsC = Enumerable.Range(0, 5).Select(k => (new object?[] { (long)k, $"c_{k}" }, 1)).ToList();
            await op.Targets[2].SendAsync(CreateMessage(rowsC, 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            var unobserved = new List<Exception>();
            EventHandler<UnobservedTaskExceptionEventArgs> onUnobserved = (_, e) =>
            {
                if (e.Exception.ToString().Contains("Second concurrent drainer failed", StringComparison.Ordinal))
                {
                    lock (unobserved)
                    {
                        unobserved.Add(e.Exception);
                    }
                    e.SetObserved();
                }
            };
            TaskScheduler.UnobservedTaskException += onUnobserved;

            var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseFirst = new ManualResetEventSlim(false);
            int hookCalls = 0;
            MultiJoinOperator.JoinHookForTests = () =>
            {
                int call = Interlocked.Increment(ref hookCalls);
                if (call == 1)
                {
                    firstEntered.TrySetResult();
                    releaseFirst.Wait(TimeSpan.FromSeconds(10));
                }
                else if (call == 2)
                {
                    throw new InvalidOperationException("Second concurrent drainer failed");
                }
            };
            int faultWaitCalls = 0;
            MultiJoinOperator.WaitDrainChannelHookForTests = () =>
            {
                if (Interlocked.Increment(ref faultWaitCalls) == 1)
                {
                    // Release input 0 only after PendingWaitToRead is registered on both channels
                    releaseFirst.Set();
                }
            };
            try
            {
                var rowsA = Enumerable.Range(0, 40).Select(i => (new object?[] { (long)(i % 5), $"a_{i}_" + new string('a', 48) }, 1)).ToList();
                await StageDirect(op, 0, rowsA, 2);
                await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var rowsB = Enumerable.Range(0, 40).Select(i => (new object?[] { (long)(i % 5), (long)(i % 5), $"b_{i}_" + new string('b', 48) }, 1)).ToList();
                await StageDirect(op, 1, rowsB, 3);

                var cp = new Checkpoint(1, 2, 2);
                for (int i = 0; i < op.Targets.Length; i++)
                {
                    await op.Targets[i].SendAsync(cp);
                }

                var error = await Assert.ThrowsAnyAsync<Exception>(() => op.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Contains("Second concurrent drainer failed", error.ToString());
                Assert.True(Volatile.Read(ref faultWaitCalls) >= 1);
            }
            finally
            {
                releaseFirst.Set();
                MultiJoinOperator.WaitDrainChannelHookForTests = null;
                MultiJoinOperator.JoinHookForTests = null;
                await op.DisposeAsync();
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                TaskScheduler.UnobservedTaskException -= onUnobserved;
            }

            Assert.Empty(unobserved);
        }

        [Fact]
        public async Task StagedDrainerFailurePropagatesCleanlyAndRecoversOnRestore()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 512, drainPages: 1);
            var op = await Start(Chain());

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "c1" }, 1) }, 2));
            var initActual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, initActual, 1);

            int failOnce = 1;
            MultiJoinOperator.JoinHookForTests = () =>
            {
                if (Interlocked.Exchange(ref failOnce, 0) == 1)
                {
                    throw new InvalidOperationException("Injected staged drainer failure");
                }
            };
            try
            {
                var rowsA = Enumerable.Range(0, 60).Select(i => (new object?[] { 1L, $"a_{i}_" + new string('z', 32) }, 1)).ToList();
                await op.Targets[0].SendAsync(CreateMessage(rowsA, 2));

                // Trigger flush/checkpoint so the background drainer's exception is observed by the operator
                var cp = new Checkpoint(1, 2, 2);
                for (int i = 0; i < op.Targets.Length; i++)
                {
                    await op.Targets[i].SendAsync(cp);
                }

                // Operator must fault with the background drainer's exact exception
                var error = await Assert.ThrowsAnyAsync<Exception>(() => op.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Contains("Injected staged drainer failure", error.ToString());
            }
            finally
            {
                MultiJoinOperator.JoinHookForTests = null;
            }

            // Engine recovery disposes the faulted vertex, recreates its block, and reinitializes the same instance
            await DisposeAndRestart(op);
            Assert.False(op.HasDeferredRows);

            // Post-recovery staged drain must succeed on the same instance and produce exact output
            var postRowsA = Enumerable.Range(0, 30).Select(i => (new object?[] { 1L, $"post_{i}_" + new string('z', 32) }, 1)).ToList();
            await op.Targets[0].SendAsync(CreateMessage(postRowsA, 2));
            var postActual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, postActual, 3);
            Assert.Equal(30, postActual.Count);
            Assert.False(op.HasDeferredRows);

            await op.DisposeAsync();
            await op.DisposeAsync();
            Assert.False(op.HasDeferredRows);
        }

        [Fact]
        public async Task AutoEscalatesFromTier1ToTier2ToTier3AndDeactivatesOnWatermark()
        {
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            using var _ = WithStagedSettings(stageEveryBatch: false, minSwapBytes: 1024, drainPages: 2);
            try
            {
                var op = await Start(Chain());

                for (int i = 0; i < op.Targets.Length; i++)
                {
                    await SendWatermarkInitialize(op.Targets[i], new HashSet<string>() { "t" + i });
                }

                // Preload B and C on Tier 1
                await op.Targets[1].SendAsync(CreateMessage(Enumerable.Range(0, 50).Select(k => (new object?[] { (long)k, (long)k, $"b_{k}" }, 1)).ToList(), 3));
                await op.Targets[2].SendAsync(CreateMessage(Enumerable.Range(0, 50).Select(k => (new object?[] { (long)k, $"c_{k}" }, 1)).ToList(), 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                // Seed ~2000 1 KB leaves on input 0 (> 32 cache pages) so scattered buffered flushes hit >= 1000 misses
                var payload = new string('p', 160);
                int totalA = 0;
                for (int b = 0; b < 50; b++)
                {
                    var seedRows = Enumerable.Range(0, 200)
                        .Select(i => (new object?[] { (long)((b * 200 + i) % 50), $"seed_{(b * 200 + i):D6}_{payload}" }, 1))
                        .ToList();
                    totalA += seedRows.Count;
                    await op.Targets[0].SendAsync(CreateMessage(seedRows, 2));
                }
                await DrainUntilCheckpoint(op, actual, 2);

                // Stream scattered batches without mid-loop checkpoints so Tier 2 buffers and hits heavy cache misses -> Tier 3
                var rng = new Random(99);
                for (int round = 0; round < 30 && !op.IsStagedActiveForTests(0); round++)
                {
                    var batch = new List<(object?[] row, int weight)>(250);
                    for (int i = 0; i < 250; i++)
                    {
                        long k = rng.Next(0, 50);
                        batch.Add((new object?[] { k, $"seed_{rng.Next(0, 10000):D6}_esc_{round}_{i}_{payload}" }, 1));
                    }
                    totalA += batch.Count;
                    await op.Targets[0].SendAsync(CreateMessage(batch, 2));
                }
                await DrainUntilCheckpoint(op, actual, 3);

                Assert.True(op.IsStagedActiveForTests(0), "Expected input 0 to auto-escalate to Tier-3 staging");

                // Send one more batch after escalation so it flows through Tier 3 and triggers a staged swap
                var stagedBatch = Enumerable.Range(0, 100)
                    .Select(i => (new object?[] { (long)(i % 50), $"post_esc_{i}_{payload}" }, 1))
                    .ToList();
                totalA += stagedBatch.Count;
                await op.Targets[0].SendAsync(CreateMessage(stagedBatch, 2));

                // Watermark must flush staged rows and deactivate Tier 3 back to Tier 1
                await SendWatermark(op.Targets[0], "t0", 1);
                await SendWatermark(op.Targets[1], "t1", 1);
                await SendWatermark(op.Targets[2], "t2", 1);
                await ReceiveUntilWatermark(op, actual);

                Assert.True(op.StagedSwapsCount >= 1, "Expected at least one Tier-3 staged swap after auto-escalation");
                Assert.False(op.IsStagedActiveForTests(0), "Expected watermark to deactivate Tier-3 staging");
                Assert.False(op.ShouldEscalateForTests(0));
                Assert.False(op.HasDeferredRows);
                Assert.Equal(totalA, actual.Count);
            }
            finally
            {
                _cachePageCount = null;
                _pageSizeBytes = null;
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task PrimaryScatterAloneDecidesStagedEscalation(bool scatterPrimary)
        {
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            using var _ = WithStagedSettings(stageEveryBatch: false, minSwapBytes: 1024, drainPages: 2);
            try
            {
                // Star input 0 is a(k1, k2, v): primary ordered (k1, k2, v), secondary ordered by k2
                var op = await Start(Star());
                var payload = new string('s', 160);
                var rng = new Random(7);
                long nextK1 = 0;

                // Seed ~2,000+ leaves in both primary and secondary (minPageSizeBeforeSplit=16 keeps ~8-16 rows/leaf)
                for (int round = 0; round < 60; round++)
                {
                    var batch = new List<(object?[] row, int weight)>(400);
                    for (int i = 0; i < 400; i++)
                    {
                        long k1 = scatterPrimary ? rng.Next(0, 1_000_000) : nextK1++;
                        string k2 = $"{rng.Next(0, 1_000_000):D8}_{payload}";
                        batch.Add((new object?[] { k1, k2, $"v_{round}_{i}" }, 1));
                    }
                    await op.Targets[0].SendAsync(CreateMessage(batch, 3));
                }
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                // Send one 400-row batch across the seeded leaves so low secondary density enters Tier-2 buffering
                var triggerBatch = new List<(object?[] row, int weight)>(400);
                for (int i = 0; i < 400; i++)
                {
                    long k1 = scatterPrimary ? rng.Next(0, 1_000_000) : nextK1++;
                    string k2 = $"{rng.Next(0, 1_000_000):D8}_{payload}";
                    triggerBatch.Add((new object?[] { k1, k2, $"t_{i}" }, 1));
                }
                await op.Targets[0].SendAsync(CreateMessage(triggerBatch, 3));
                await DrainUntilCheckpoint(op, actual, 2);

                // Measure a single buffered flush across the ~2,000+ seeded leaves while Defer.Buffering is active
                // 12 x 400 = 4,800 rows (~1 MB) stays well under the 16 MB Defer cap so all 4,800 rows flush in one Insert
                long secMissesBefore = op.SecondaryCacheMissesForTests(0);
                long priMissesBefore = op.PrimaryCacheMissesForTests(0);
                bool wasBufferingBeforeProbe = op.IsBufferingForTests(0);
                for (int round = 0; round < 12; round++)
                {
                    var batch = new List<(object?[] row, int weight)>(400);
                    for (int i = 0; i < 400; i++)
                    {
                        long k1 = scatterPrimary ? rng.Next(0, 1_000_000) : nextK1++;
                        string k2 = $"{rng.Next(0, 1_000_000):D8}_{payload}";
                        batch.Add((new object?[] { k1, k2, $"p_{round}_{i}" }, 1));
                    }
                    await StageDirect(op, 0, batch, 3);
                }
                if (!scatterPrimary)
                {
                    // Confirm the entire probe stayed buffered without hitting an intermediate flush before the checkpoint
                    Assert.True(op.HasDeferredRows, "Expected probe rows to remain buffered for a single checkpoint flush");
                    Assert.Equal(secMissesBefore, op.SecondaryCacheMissesForTests(0));
                }
                await DrainUntilCheckpoint(op, actual, 3);

                long secMissesDelta = op.SecondaryCacheMissesForTests(0) - secMissesBefore;
                long priMissesDelta = op.PrimaryCacheMissesForTests(0) - priMissesBefore;

                Assert.True(op.SecondaryCacheMissesForTests(0) >= 1000, $"Expected >= 1000 secondary cache misses, got {op.SecondaryCacheMissesForTests(0)}");
                Assert.True(op.ShouldEscalateForTests(0) == scatterPrimary,
                    $"Expected ShouldEscalate={scatterPrimary} (secMissesDelta={secMissesDelta}, priMissesDelta={priMissesDelta})");
                Assert.True(op.IsStagedActiveForTests(0) == scatterPrimary,
                    $"Expected IsStagedActive={scatterPrimary} (secMissesDelta={secMissesDelta}, priMissesDelta={priMissesDelta})");
                if (!scatterPrimary)
                {
                    Assert.True(wasBufferingBeforeProbe, "Expected secondary scatter to enter Tier-2 buffering before the probe flush");
                    Assert.True(secMissesDelta >= 1500, $"Expected >= 1500 secondary cache misses in a single flush (healthy margin above 1000 floor), got {secMissesDelta}");
                    Assert.True(priMissesDelta < 1000, $"Expected aligned primary to stay below 1000 misses, got {priMissesDelta}");
                }
            }
            finally
            {
                _cachePageCount = null;
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task ReinitializeAfterDisposingOldStateManagerDoesNotThrow()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 512, drainPages: 1);
            var op = await Start(Chain());

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "c1" }, 1) }, 2));
            await op.Targets[0].SendAsync(CreateMessage(Enumerable.Range(0, 30).Select(i => (new object?[] { 1L, $"a1_{i}_" + new string('q', 32) }, 1)).ToList(), 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            // Dispose operator AND old StateManager (mirrors stop -> start with a fresh StateManagerSync)
            await op.DisposeAsync();
            Dispose();

            await InitializeOperator(op);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 2L, 3L, "b2" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 3L, "c2" }, 1) }, 2));
            await op.Targets[0].SendAsync(CreateMessage(Enumerable.Range(0, 30).Select(i => (new object?[] { 2L, $"a2_{i}_" + new string('q', 32) }, 1)).ToList(), 2));
            var after = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, after, 2);

            Assert.Equal(30, after.Count);
            Assert.False(op.HasDeferredRows);
        }

        [Fact]
        public async Task EarlyConsumerStopOnOneInputDoesNotCancelSiblingDrainer()
        {
            var prevBudget = MultiJoinOperator.RowBudget;
            MultiJoinOperator.RowBudget = 1;
            using var _ = WithStagedSettings(stageEveryBatch: false, minSwapBytes: 512, drainPages: 1);
            var input0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseInput0 = new ManualResetEventSlim(false);
            var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int joinCalls = 0;
            try
            {
                var op = await Start(Chain());

                // Preload rows: k1=0 saturates input 0's channel (20 B rows x 1 C row); k1=1,k2=2 matches input 2's staged rows
                var rowsB = Enumerable.Range(0, 20).Select(j => (new object?[] { 0L, 0L, $"b0_{j}" }, 1))
                    .Append((new object?[] { 1L, 2L, "b1" }, 1))
                    .ToList();
                await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "a_pre" }, 1) }, 2));
                await op.Targets[1].SendAsync(CreateMessage(rowsB, 3));
                await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 0L, "c0" }, 1) }, 2));
                var init = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, init, 1);

                // Gate input 0's drainer while holding _l1Lock so input 2 can start without pumping input 0 to completion
                MultiJoinOperator.JoinHookForTests = () =>
                {
                    if (Interlocked.Increment(ref joinCalls) == 1)
                    {
                        input0Entered.TrySetResult();
                        releaseInput0.Wait(TimeSpan.FromSeconds(10));
                    }
                };
                MultiJoinOperator.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();

                MultiJoinOperator.StageEveryBatch = true;
                var rowsA = Enumerable.Range(0, 40).Select(i => (new object?[] { 0L, $"a_{i}_" + new string('x', 40) }, 1)).ToList();
                await StageDirect(op, 0, rowsA, 2);
                await input0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var rowsC2 = Enumerable.Range(0, 20).Select(i => (new object?[] { 2L, $"c2_{i}_" + new string('y', 40) }, 1)).ToList();
                await StageDirect(op, 2, rowsC2, 2);
                Assert.True(op.IsStagedDrainingForTests(0));
                Assert.True(op.IsStagedDrainingForTests(2));

                // Release input 0 to fill its 64-slot channel while still holding _l1Lock; input 2 remains blocked on _l1Lock
                releaseInput0.Set();
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(op.IsStagedDrainingForTests(0));
                Assert.True(op.IsStagedDrainingForTests(2));

                // Break early during FinishStagedDrain(0); per-drain CTS must cancel ONLY input 0, not sibling input 2
                var trigger = CreateMessage(new[] { (new object?[] { 0L, "t" }, 1) }, 2, iteration: 1);
                var firstPart = new Dictionary<string, long>();
                try
                {
                    await foreach (var part in op.OnRecieve(0, trigger.Data, 0))
                    {
                        Accumulate(part, firstPart);
                        break;
                    }
                }
                finally
                {
                    trigger.Data.Data.Return();
                }

                Assert.Equal(1, op.FinishStagedDrainEntriesForTests);
                Assert.NotEmpty(firstPart);
                Assert.All(firstPart.Keys, k =>
                {
                    Assert.Contains("|a_", k);
                    Assert.DoesNotContain("|c2_", k);
                });
                Assert.False(op.IsStagedDrainingForTests(0));

                // Sibling input 2's drainer must remain uncancelled and emit all 20 staged rows plus the direct batch
                var c2Final = await ReceiveDirect(op, 2, new[] { (new object?[] { 2L, "c2_done" }, 1) }, 2, iteration: 1);
                Assert.Equal(21, c2Final.Count);
                for (int i = 0; i < 20; i++)
                {
                    Assert.Equal(1L, c2Final[$"1|a_pre|1|2|b1|2|c2_{i}_" + new string('y', 40)]);
                }
                Assert.Equal(1L, c2Final["1|a_pre|1|2|b1|2|c2_done"]);
            }
            finally
            {
                releaseInput0.Set();
                MultiJoinOperator.JoinHookForTests = null;
                MultiJoinOperator.ChannelWriteBlockedHookForTests = null;
                MultiJoinOperator.RowBudget = prevBudget;
            }
        }

        [Fact]
        public async Task EarlyConsumerStopDoesNotSuppressParallelInsertFailure()
        {
            var prevBudget = MultiJoinOperator.RowBudget;
            var prevMinParallel = MultiJoinOperator.ParallelInsertMinRows;
            MultiJoinOperator.RowBudget = 1;
            MultiJoinOperator.ParallelInsertMinRows = 16;
            using var _ = WithStagedSettings(stageEveryBatch: false, minSwapBytes: 512, drainPages: 32);
            var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseInsertFault = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            MultiJoinOperator.ChannelWriteBlockedHookForTests = () =>
            {
                channelSaturated.TrySetResult();
                releaseInsertFault.TrySetResult();
            };
            MultiJoinOperator.StagedInsertHookForTests = _ =>
            {
                releaseInsertFault.Task.GetAwaiter().GetResult();
                throw new IOException("Injected parallel insert failure");
            };
            try
            {
                var op = await Start(Chain());

                var rowsB = Enumerable.Range(0, 10).SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, (long)k, $"b_{k}_{j}" }, 1))).ToList();
                var rowsC = Enumerable.Range(0, 10).Select(k => (new object?[] { (long)k, $"c_{k}" }, 1)).ToList();
                await op.Targets[1].SendAsync(CreateMessage(rowsB, 3));
                await op.Targets[2].SendAsync(CreateMessage(rowsC, 2));
                var init = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, init, 1);

                MultiJoinOperator.StageEveryBatch = true;
                var rowsA = Enumerable.Range(0, 200).Select(i => (new object?[] { (long)(i % 10), $"a_{i}_" + new string('x', 40) }, 1)).ToList();
                await StageDirect(op, 0, rowsA, 2);
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var trigger = CreateMessage(new[] { (new object?[] { 0L, "t" }, 1) }, 2, iteration: 1);
                try
                {
                    var ex = await Assert.ThrowsAsync<IOException>(async () =>
                    {
                        await foreach (var __ in op.OnRecieve(0, trigger.Data, 0))
                        {
                            break;
                        }
                    });
                    Assert.Contains("Injected parallel insert failure", ex.Message);
                }
                finally
                {
                    trigger.Data.Data.Return();
                }
            }
            finally
            {
                releaseInsertFault.TrySetResult();
                MultiJoinOperator.ChannelWriteBlockedHookForTests = null;
                MultiJoinOperator.StagedInsertHookForTests = null;
                MultiJoinOperator.ParallelInsertMinRows = prevMinParallel;
                MultiJoinOperator.RowBudget = prevBudget;
            }
        }

        // Mirrors FailureStreamState.StopAndDispose() -> StartStreamState on the same vertex instance
        private async Task DisposeAndRestart(MultiJoinOperator op)
        {
            await op.DisposeAsync();
            op.Setup("stream", "1");
            op.CreateBlock();
            op.Link();
            await ReinitializeOperator(op);
        }

        private static async Task<Dictionary<string, long>> ReceiveDirect(MultiJoinOperator op, int targetId, IReadOnlyList<(object?[] row, int weight)> rows, int columnCount, uint iteration)
        {
            var actual = new Dictionary<string, long>();
            var message = CreateMessage(rows, columnCount, iteration);
            try
            {
                await foreach (var part in op.OnRecieve(targetId, message.Data, 0))
                {
                    Accumulate(part, actual);
                }
            }
            finally
            {
                message.Data.Data.Return();
            }
            return actual;
        }

        [Fact]
        public async Task DisposeAsyncThenReinitializeSupportsStagedDrainAndSecondDispose()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 512, drainPages: 1);
            var op = await Start(Chain());

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "c1" }, 1) }, 2));
            var initActual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, initActual, 1);

            await DisposeAndRestart(op);

            var rowsA = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"a_{i}_" + new string('z', 32) }, 1)).ToList();
            await op.Targets[0].SendAsync(CreateMessage(rowsA, 2));

            var actual = new Dictionary<string, long>();
            var drainTask = DrainUntilCheckpoint(op, actual, 2);
            var completed = await Task.WhenAny(drainTask, op.Completion).WaitAsync(TimeSpan.FromSeconds(10));
            if (completed == op.Completion && op.Completion.IsFaulted)
            {
                await op.Completion;
            }
            await drainTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(40, actual.Count);

            await op.DisposeAsync();
            Assert.False(op.HasDeferredRows);
            Assert.False(op.L1LockAvailableForTests);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task StagedDrainWorksAfterDisposeAndRestart(bool restartFirst)
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            var op = await Start(Chain());
            if (restartFirst)
            {
                await DisposeAndRestart(op);
            }

            await ReceiveDirect(op, 1, new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3, iteration: 1);
            await ReceiveDirect(op, 2, new[] { (new object?[] { 2L, "c1" }, 1) }, 2, iteration: 1);
            await StageDirect(op, 0, new[] { (new object?[] { 1L, "a1" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);

            var actual = await ReceiveDirect(op, 0, new[] { (new object?[] { 1L, "a2" }, 1) }, 2, iteration: 1);

            Assert.False(op.HasDeferredRows);
            Assert.Equal(2, actual.Count);
            Assert.True(actual.ContainsKey("1|a1|1|2|b1|2|c1"));
            Assert.True(actual.ContainsKey("1|a2|1|2|b1|2|c1"));
        }

        [Fact]
        public async Task DisposeAfterRestartReturnsPendingDeferredBatches()
        {
            using var _ = WithStagedSettings(stageEveryBatch: false);
            var op = await Start(Chain());
            await DisposeAndRestart(op);

            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            bool prevDefer = MultiJoinOperator.DeferEveryBatch;
            MultiJoinOperator.DeferEveryBatch = true;
            try
            {
                var msg = CreateMessageWithAllocator(new[] { (new object?[] { 1L, "a1_" + new string('m', 64) }, 1) }, 2, tracker);
                try
                {
                    await foreach (var part in op.OnRecieve(0, msg.Data, 0))
                    {
                        part.Rent(1);
                        part.Return();
                    }
                }
                finally
                {
                    msg.Data.Data.Return();
                }
                Assert.True(op.HasDeferredRows);
                Assert.True(tracker.ActiveBytes > 0, "Expected buffered batch memory to remain allocated while pending");
            }
            finally
            {
                MultiJoinOperator.DeferEveryBatch = prevDefer;
            }

            await op.DisposeAsync();
            Assert.False(op.HasDeferredRows);
            Assert.Equal(0L, tracker.ActiveBytes);
        }

        private static StreamMessage<StreamEventBatch> CreateMessageWithAllocator(IReadOnlyList<(object?[] row, int weight)> rows, int columnCount, IMemoryAllocator allocator)
        {
            var cols = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                cols[c] = Column.Create(allocator);
            }
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                weights.Add(rows[i].weight);
                iterations.Add(0);
                for (int c = 0; c < columnCount; c++)
                {
                    object? val = rows[i].row[c];
                    if (val is long l) cols[c].Add(new Int64Value(l));
                    else if (val is string s) cols[c].Add(new StringValue(s));
                    else cols[c].Add(NullValue.Instance);
                }
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols)));
            batch.Data.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
        }

        private sealed class TrackingMemoryAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private long _activeBytes;

            public long ActiveBytes => Volatile.Read(ref _activeBytes);

            public TrackingMemoryAllocator(IMemoryAllocator inner) => _inner = inner;

            public System.Buffers.IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public System.Buffers.IMemoryOwner<byte> Realloc(System.Buffers.IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref _activeBytes, size);
            public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref _activeBytes, -size);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task NonZeroIterationIsPreservedWhenOtherInputsHavePendingRows(bool stageTargetInput)
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            var op = await Start(Chain());

            await StageDirect(op, 1, new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3);
            await StageDirect(op, 2, new[] { (new object?[] { 2L, "c1" }, 1) }, 2);
            await StageDirect(op, 0, new[] { (new object?[] { 1L, "a_iter0" }, 1) }, 2, iteration: 0);
            Assert.True(op.HasDeferredRows);

            // When stageTargetInput is false, input 0 arrives on the Tier-1 direct path while inputs 1/2 have staged rows
            MultiJoinOperator.StageEveryBatch = stageTargetInput;
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "a_iter5" }, 1) }, 2, iteration: 5));

            var cp = new Checkpoint(0, 1, 1);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }

            var actualWithIter = new Dictionary<(string row, uint iteration), long>();
            var container = new DataValueContainer();
            while (true)
            {
                var ev = await _outputBlock.ReceiveAsync().WaitAsync(TimeSpan.FromSeconds(10));
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        var data = msg.Data.Data.EventBatchData;
                        var weights = msg.Data.Data.Weights;
                        var iters = msg.Data.Data.Iterations;
                        for (int r = 0; r < msg.Data.Data.Count; r++)
                        {
                            var parts = new string[data.Columns.Count];
                            for (int c = 0; c < data.Columns.Count; c++)
                            {
                                data.Columns[c].GetValueAt(r, container, default);
                                parts[c] = container.IsNull ? "null" : container.Type == ArrowTypeId.Int64 ? container.AsLong.ToString() : container.AsString.ToString();
                            }
                            AddWeight(actualWithIter, (string.Join("|", parts), iters[r]), weights[r]);
                        }
                    }
                    finally
                    {
                        msg.Data.Return();
                    }
                }
                else if (ev is Checkpoint)
                {
                    break;
                }
            }

            Assert.Equal(2, actualWithIter.Count);
            Assert.True(actualWithIter.ContainsKey(("1|a_iter0|1|2|b1|2|c1", 0u)), "Expected a_iter0 with iteration 0");
            Assert.True(actualWithIter.ContainsKey(("1|a_iter5|1|2|b1|2|c1", 5u)), "Expected a_iter5 to preserve iteration 5");
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task NonZeroIterationOnUnstagedInputFlushesOtherInputsBeforeProcessing(bool bufferTargetInput)
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            var op = await Start(Chain());

            await StageDirect(op, 1, new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3);
            await StageDirect(op, 2, new[] { (new object?[] { 2L, "c1" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);
            Assert.False(op.IsStagedActiveForTests(0));

            MultiJoinOperator.StageEveryBatch = false;
            bool prevDefer = MultiJoinOperator.DeferEveryBatch;
            MultiJoinOperator.DeferEveryBatch = bufferTargetInput;
            var trigger = CreateMessage(new[] { (new object?[] { 1L, "a_iter5" }, 1) }, 2, iteration: 5);
            var actual = new Dictionary<(string row, uint iteration), long>();
            var container = new DataValueContainer();
            try
            {
                await foreach (var part in op.OnRecieve(0, trigger.Data, 0))
                {
                    var data = part.Data.EventBatchData;
                    for (int r = 0; r < part.Data.Count; r++)
                    {
                        var parts = new string[data.Columns.Count];
                        for (int c = 0; c < data.Columns.Count; c++)
                        {
                            data.Columns[c].GetValueAt(r, container, default);
                            parts[c] = container.IsNull ? "null" : container.Type == ArrowTypeId.Int64 ? container.AsLong.ToString() : container.AsString.ToString();
                        }
                        AddWeight(actual, (string.Join("|", parts), part.Data.Iterations[r]), part.Data.Weights[r]);
                    }
                }
            }
            finally
            {
                trigger.Data.Data.Return();
                MultiJoinOperator.DeferEveryBatch = prevDefer;
            }

            Assert.Single(actual);
            Assert.Equal(1L, actual[("1|a_iter5|1|2|b1|2|c1", 5u)]);
            Assert.False(op.HasDeferredRows);
            Assert.False(op.IsStagedActiveForTests(0));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task LeftJoin_EarlyRightInitialDataDoneAndWatermark_DrainsRightWithoutNullRetractions(bool withSecondaryIndex)
        {
            using var scope = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 64 * 1024, drainPages: 2);
            // withSecondaryIndex=false: a(k1,v) LEFT JOIN b(k1,v) LEFT JOIN c(k1,v) (0 secondary indexes -> verifies auto wave scheduling too).
            // withSecondaryIndex=true:  a(k1,v) LEFT JOIN b(k1,k2,v) LEFT JOIN c(k2,v) (b has secondary index on k2).
            MergeJoinRelation root = withSecondaryIndex
                ? Chain(JoinType.Left, JoinType.Left)
                : Join(JoinType.Left, Join(JoinType.Left, Read("a", 2), Read("b", 2), (0, 2)), Read("c", 2), (0, 4));

            var op = await Start(root);
            Assert.True(op.CoordinatorForTests.WaveSchedulingEnabledForTests);
            // Push idle expiry out of reach so only per-input completion markers can drain right inputs
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 600_000;

            await op.Targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sa" }));
            await op.Targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sb" }));
            await op.Targets[2].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sc" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveOrFail(op));

            // Load right-side inputs (b and c) first: smaller than MinSwapBytes (64 KiB) so they sit in Tier-3 _liveRawBatches!
            const int rowCount = 40;
            var bRows = withSecondaryIndex
                ? Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, (long)i, $"b{i}" }, 1)).ToList()
                : Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, $"b{i}" }, 1)).ToList();
            var cRows = Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, $"c{i}" }, 1)).ToList();

            await op.Targets[1].SendAsync(CreateMessage(bRows, withSecondaryIndex ? 3 : 2));
            await op.Targets[2].SendAsync(CreateMessage(cRows, 2));
            await WaitUntilAsync(() => op.HasDeferredRows);

            // Right-side sources finish initial load via InitialDataDoneEvent (input 1) and Watermark (input 2)
            // BEFORE left input 0 sends any rows. Both must flush immediately with ZERO downstream watermark emitted!
            await op.Targets[1].SendAsync(new InitialDataDoneEvent());
            await SendWatermark(op.Targets[2], "sc", 10);

            await WaitUntilAsync(() => !op.HasDeferredRows);
            Assert.False(_outputBlock.TryReceive(out _),
                "No Watermark or InitialDataDoneEvent may be forwarded downstream while left input 0 has not reported.");

            // Now stream preserved left input 0, then checkpoint -> count ALL emitted rows and assert ZERO negative weights (-1 NULL retractions)!
            var aRows = Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, $"a{i}" }, 1)).ToList();
            await op.Targets[0].SendAsync(CreateMessage(aRows, 2));

            var actual = new Dictionary<string, long>();
            long totalEmittedRows = 0;
            long negativeWeightRows = 0;
            var cp = new Checkpoint(0, 1, 1);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    totalEmittedRows += msg.Data.Data.Count;
                    for (int r = 0; r < msg.Data.Data.Count; r++)
                    {
                        if (msg.Data.Data.Weights[r] < 0)
                        {
                            negativeWeightRows++;
                        }
                    }
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
                else if (ev is Checkpoint)
                {
                    break;
                }
                else
                {
                    Assert.Fail($"Unexpected control event before checkpoint: {ev.GetType().Name}");
                }
            }

            Assert.Equal(0L, negativeWeightRows);
            Assert.Equal(rowCount, totalEmittedRows);
            Assert.Equal(rowCount, actual.Count);
            for (int i = 0; i < rowCount; i++)
            {
                string expectedKey = withSecondaryIndex
                    ? $"{i}|a{i}|{i}|{i}|b{i}|{i}|c{i}"
                    : $"{i}|a{i}|{i}|b{i}|{i}|c{i}";
                Assert.True(actual.TryGetValue(expectedKey, out long w) && w == 1, $"Missing expected row: {expectedKey}");
            }
        }

        [Fact]
        public async Task LeftJoin_ProcessRound_ProcessesNullableRightBeforePreservedLeft_ZeroNullRetractions()
        {
            using var _ = WithStagedSettings(stageEveryBatch: false);
            var root = Join(JoinType.Left, Join(JoinType.Left, Read("a", 2), Read("b", 2), (0, 2)), Read("c", 2), (0, 4));
            var op = await Start(root);

            var aMsg = CreateMessage(Enumerable.Range(0, 10).Select(i => (new object?[] { (long)i, $"a{i}" }, 1)).ToList(), 2);
            var bMsg = CreateMessage(Enumerable.Range(0, 10).Select(i => (new object?[] { (long)i, $"b{i}" }, 1)).ToList(), 2);
            var cMsg = CreateMessage(Enumerable.Range(0, 10).Select(i => (new object?[] { (long)i, $"c{i}" }, 1)).ToList(), 2);
            var round = new List<RoundMessage<StreamEventBatch>>
            {
                // Deliberately put preserved input 0 FIRST in the round ahead of nullable inputs 1 & 2.
                new RoundMessage<StreamEventBatch>(0, aMsg.Data),
                new RoundMessage<StreamEventBatch>(1, bMsg.Data),
                new RoundMessage<StreamEventBatch>(2, cMsg.Data)
            };

            var actual = new Dictionary<string, long>();
            long totalEmitted = 0;
            long negativeWeights = 0;
            try
            {
                await foreach (var part in op.OnRecieveRound(round, 1))
                {
                    part.Rent(1);
                    try
                    {
                        totalEmitted += part.Data.Count;
                        for (int r = 0; r < part.Data.Count; r++)
                        {
                            if (part.Data.Weights[r] < 0)
                            {
                                negativeWeights++;
                            }
                        }
                        Accumulate(part, actual);
                    }
                    finally
                    {
                        part.Return();
                    }
                }
            }
            finally
            {
                aMsg.Data.Data.Return();
                bMsg.Data.Data.Return();
                cMsg.Data.Data.Return();
            }

            Assert.Equal(0L, negativeWeights);
            Assert.Equal(10L, totalEmitted);
            Assert.Equal(10, actual.Count);
            for (int i = 0; i < 10; i++)
            {
                Assert.Equal(1L, actual[$"{i}|a{i}|{i}|b{i}|{i}|c{i}"]);
            }
        }

        [Fact]
        public async Task OuterInputPlan_TopologyOrder_AndSignedMultiJoinOrder()
        {
            // Verify OuterInputPlan preferred order and nullable masks across all required nested and 2-way shapes.
            var rightNested = Join(JoinType.Left, Read("a", 2), Join(JoinType.Left, Read("b", 2), Read("c", 2), (0, 2)), (0, 2));
            var rightNestedPlan = OuterInputPlan.ForMultiJoin(MultiJoinPlanBuilder.Discover(rightNested, 9)!);
            Assert.Equal(new[] { false, true, true }, rightNestedPlan.NullableMask);
            Assert.Equal(new[] { 2, 1, 0 }, rightNestedPlan.PreferredOrder);

            var fourWay = Join(
                JoinType.Left,
                Join(JoinType.Left, Read("a", 2), Read("b", 2), (0, 2)),
                Join(JoinType.Left, Read("c", 2), Read("d", 2), (0, 2)),
                (0, 4));
            var fourWayPlan = OuterInputPlan.ForMultiJoin(MultiJoinPlanBuilder.Discover(fourWay, 9)!);
            Assert.Equal(new[] { false, true, true, true }, fourWayPlan.NullableMask);
            Assert.Equal(new[] { 3, 2, 1, 0 }, fourWayPlan.PreferredOrder);

            var fullLeft = Join(JoinType.Left, Join(JoinType.Outer, Read("a", 2), Read("b", 2), (0, 2)), Read("c", 2), (0, 4));
            var fullLeftPlan = OuterInputPlan.ForMultiJoin(MultiJoinPlanBuilder.Discover(fullLeft, 9)!);
            Assert.Equal(new[] { true, true, true }, fullLeftPlan.NullableMask);
            Assert.Equal(new[] { 2, 0, 1 }, fullLeftPlan.PreferredOrder);

            var rightChain = Join(JoinType.Right, Join(JoinType.Right, Read("a", 2), Read("b", 2), (0, 2)), Read("c", 2), (2, 4));
            var rightChainPlan = OuterInputPlan.ForMultiJoin(MultiJoinPlanBuilder.Discover(rightChain, 9)!);
            Assert.Equal(new[] { true, true, false }, rightChainPlan.NullableMask);
            Assert.Equal(new[] { 0, 1, 2 }, rightChainPlan.PreferredOrder);

            var mergeLeft = OuterInputPlan.ForMergeJoin(JoinType.Left);
            Assert.Equal(new[] { false, true }, mergeLeft.NullableMask);
            Assert.Equal(new[] { 1, 0 }, mergeLeft.PreferredOrder);
            var mergeRight = OuterInputPlan.ForMergeJoin(JoinType.Right);
            Assert.Equal(new[] { true, false }, mergeRight.NullableMask);
            Assert.Equal(new[] { 0, 1 }, mergeRight.PreferredOrder);
            var mergeFull = OuterInputPlan.ForMergeJoin(JoinType.Outer);
            Assert.Equal(new[] { true, true }, mergeFull.NullableMask);
            Assert.Equal(new[] { 0, 1 }, mergeFull.PreferredOrder);
            var mergeMark = OuterInputPlan.ForMergeJoin(JoinType.LeftMark);
            Assert.Equal(new[] { false, true }, mergeMark.NullableMask);
            Assert.Equal(new[] { 1, 0 }, mergeMark.PreferredOrder);

            using var _ = WithStagedSettings(stageEveryBatch: false);

            // End-to-end (A FULL B) LEFT C: C, A, B must produce +(A,NULL,C), -(A,NULL,C), +(A,B,C) and final multiset.
            var fullOp = await Start(fullLeft);
            var fullProcessed = new List<int>();
            fullOp.OuterParticipantProcessedHookForTests = id => fullProcessed.Add(id);

            var aMsg = CreateMessage(new[] { (new object?[] { 1L, "a1" }, 1) }, 2);
            var bMsg = CreateMessage(new[] { (new object?[] { 1L, "b1" }, 1) }, 2);
            var cMsg = CreateMessage(new[] { (new object?[] { 1L, "c1" }, 1) }, 2);
            var signedSequence = new List<(int Weight, string Row)>();
            var fullActual = new Dictionary<string, long>();
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(1, bMsg.Data),
                    new RoundMessage<StreamEventBatch>(0, aMsg.Data),
                    new RoundMessage<StreamEventBatch>(2, cMsg.Data)
                };
                var container = new DataValueContainer();
                await foreach (var part in fullOp.OnRecieveRound(round, 1))
                {
                    part.Rent(1);
                    try
                    {
                        var data = part.Data.EventBatchData;
                        for (int r = 0; r < part.Data.Count; r++)
                        {
                            var cols = new string[data.Columns.Count];
                            for (int c = 0; c < data.Columns.Count; c++)
                            {
                                data.Columns[c].GetValueAt(r, container, default);
                                cols[c] = container.IsNull ? "null" : container.Type == ArrowTypeId.Int64 ? container.AsLong.ToString() : container.AsString.ToString();
                            }
                            signedSequence.Add((part.Data.Weights[r], string.Join("|", cols)));
                        }
                        Accumulate(part, fullActual);
                    }
                    finally
                    {
                        part.Return();
                    }
                }
            }
            finally
            {
                aMsg.Data.Data.Return();
                bMsg.Data.Data.Return();
                cMsg.Data.Data.Return();
            }

            Assert.Equal(new[] { 2, 0, 1 }, fullProcessed);
            Assert.Equal(new (int, string)[]
            {
                (1, "1|a1|null|null|1|c1"),
                (1, "1|a1|1|b1|1|c1"),
                (-1, "1|a1|null|null|1|c1")
            }, signedSequence);
            Assert.Single(fullActual);
            Assert.Equal(1L, fullActual["1|a1|1|b1|1|c1"]);

            // End-to-end A LEFT (B LEFT C): assert exact participant order [2, 1, 0], zero retractions, and final multiset.
            var nestedOp = await Start(rightNested);
            var nestedProcessed = new List<int>();
            nestedOp.OuterParticipantProcessedHookForTests = id => nestedProcessed.Add(id);

            var na = CreateMessage(new[] { (new object?[] { 1L, "a1" }, 1) }, 2);
            var nb = CreateMessage(new[] { (new object?[] { 1L, "b1" }, 1) }, 2);
            var nc = CreateMessage(new[] { (new object?[] { 1L, "c1" }, 1) }, 2);
            var nestedActual = new Dictionary<string, long>();
            long nestedNeg = 0;
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, na.Data),
                    new RoundMessage<StreamEventBatch>(1, nb.Data),
                    new RoundMessage<StreamEventBatch>(2, nc.Data)
                };
                await foreach (var part in nestedOp.OnRecieveRound(round, 1))
                {
                    part.Rent(1);
                    try
                    {
                        for (int r = 0; r < part.Data.Count; r++)
                        {
                            if (part.Data.Weights[r] < 0) nestedNeg++;
                        }
                        Accumulate(part, nestedActual);
                    }
                    finally
                    {
                        part.Return();
                    }
                }
            }
            finally
            {
                na.Data.Data.Return();
                nb.Data.Data.Return();
                nc.Data.Data.Return();
            }

            Assert.Equal(new[] { 2, 1, 0 }, nestedProcessed);
            Assert.Equal(0L, nestedNeg);
            Assert.Single(nestedActual);
            Assert.Equal(1L, nestedActual["1|a1|1|b1|1|c1"]);
        }

        [Fact]
        public async Task OuterMultiJoin_CompleteSilence_IdleNotifierDrainsWithoutArrivals()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 64 * 1024, drainPages: 2);
            var clock = new ManualTimeProvider(initialTicks: 0);
            var op = await Start(Chain(JoinType.Left, JoinType.Left), scheduler: null, timeProvider: clock);
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 500;

            const int rowCount = 20;
            var bRows = Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, (long)i, $"b{i}" }, 1)).ToList();
            var cRows = Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, $"c{i}" }, 1)).ToList();

            await op.Targets[1].SendAsync(CreateMessage(bRows, 3));
            await op.Targets[2].SendAsync(CreateMessage(cRows, 2));
            await WaitUntilAsync(() =>
                op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(1) &&
                op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(2) &&
                op.IdleNotifierForTests!.NextDueTimestampForTests.HasValue);

            // At 499 ms, nothing may fire or expire yet.
            clock.Advance(TimeSpan.FromMilliseconds(499));
            Assert.False(op.IdleNotifierForTests!.HasOutstandingNotificationForTests);
            Assert.True(op.HasDeferredRows);

            // At 500 ms with complete silence (zero further arrivals), the autonomous notifier drains both right inputs.
            clock.Advance(TimeSpan.FromMilliseconds(1));
            await WaitUntilAsync(() => !op.HasDeferredRows);

            // Preserved left rows arrive afterward and match cleanly with zero NULL retractions.
            var aRows = Enumerable.Range(0, rowCount).Select(i => (new object?[] { (long)i, $"a{i}" }, 1)).ToList();
            await op.Targets[0].SendAsync(CreateMessage(aRows, 2));
            var cp = new Checkpoint(0, 1, 1);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }

            var actual = new Dictionary<string, long>();
            long negativeWeights = 0;
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    for (int r = 0; r < msg.Data.Data.Count; r++)
                    {
                        if (msg.Data.Data.Weights[r] < 0) negativeWeights++;
                    }
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
                else if (ev is Checkpoint)
                {
                    break;
                }
                else
                {
                    Assert.Fail($"Unexpected control event before checkpoint: {ev.GetType().Name}");
                }
            }

            Assert.Equal(0L, negativeWeights);
            Assert.Equal(rowCount, actual.Count);
            for (int i = 0; i < rowCount; i++)
            {
                string expectedKey = $"{i}|a{i}|{i}|{i}|b{i}|{i}|c{i}";
                Assert.True(actual.TryGetValue(expectedKey, out long w) && w == 1,
                    $"Missing expected matched row after complete-silence drain: {expectedKey}");
            }
        }

        [Fact]
        public async Task OuterMultiJoin_NonExpiredRoundPreservesPrimaryCoalescingAndAppliesSecondaryOnlyBarrier()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 64 * 1024, drainPages: 2);
            var clock = new ManualTimeProvider(initialTicks: 0);
            var op = await Start(Chain(JoinType.Left, JoinType.Left), scheduler: null, timeProvider: clock);
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 500;

            // Part A: Non-expired round retains primary Tier-3 staging even if fake time advances past 500 ms during an earlier participant,
            // and RearmIdleNotifier in finally rearms from the original arrival timestamp so the expired nullable input drains asynchronously afterward.
            var aStage = CreateMessage(new[] { (new object?[] { 1L, "a1" }, 1) }, 2);
            var bStage = CreateMessage(new[] { (new object?[] { 1L, 10L, "b1" }, 1) }, 3);
            bool bStagedDuringParticipant0 = false;
            op.OuterParticipantProcessedHookForTests = id =>
            {
                if (id == 1)
                {
                    clock.Advance(TimeSpan.FromMilliseconds(600));
                }
                else if (id == 0)
                {
                    bStagedDuringParticipant0 = op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(1);
                }
            };
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, aStage.Data),
                    new RoundMessage<StreamEventBatch>(1, bStage.Data)
                };
                await foreach (var part in op.OnRecieveRound(round, 1))
                {
                    part.Rent(1);
                    part.Return();
                }
            }
            finally
            {
                op.OuterParticipantProcessedHookForTests = null;
                aStage.Data.Data.Return();
                bStage.Data.Data.Return();
            }

            // Advancing clock during participant 1 must NOT expire participant 1 while participant 0 runs in the same round.
            Assert.True(bStagedDuringParticipant0, "Expected participant 1 to remain staged throughout participant 0 in the same round.");
            // Once OnRecieveRound exits finally, RearmIdleNotifier rearms from original timestamp 0 (<= 600 ms) and drains input 1 while input 0 remains staged.
            await WaitUntilAsync(() => !op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(1));
            Assert.True(op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(0));
            await DrainUntilCheckpoint(op, new Dictionary<string, long>(), 1);
            Assert.False(op.HasDeferredRows);

            // Part B: Direct-applied nullable participant with forced secondary staging completes its secondary-only barrier
            // before the dependent peer probes it, while a non-expired staged primary peer (input 2) remains coalesced.
            clock.Advance(TimeSpan.FromMilliseconds(10));
            await StageDirect(op, 2, new[] { (new object?[] { 99L, "c99" }, 1) }, 2);
            Assert.True(op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(2));

            MultiJoinOperator.StageEveryBatch = false;
            var bSecStage = op.GetSecondaryStageForTests(1, 0);
            bSecStage.ForceEscalatedForTests();
            bSecStage.RootFlushBytesOverrideForTests = 64 * 1024;
            bool bSecondaryWasStagedBeforeBarrier = false;
            bool bSecondaryWasClearBeforeCProbed = false;
            var bDirect = CreateMessage(new[] { (new object?[] { 2L, 20L, "b2" }, 1) }, 3);
            var aDirect = CreateMessage(new[] { (new object?[] { 2L, "a2" }, 1) }, 2);
            var outerOp = Assert.IsType<OuterMultiJoinOperator>(op);
            outerOp.BeforeSecondaryBarrierHookForTests = id =>
            {
                if (id == 1)
                {
                    bSecondaryWasStagedBeforeBarrier = bSecStage.HasStagedData;
                }
            };
            op.OuterParticipantProcessedHookForTests = id =>
            {
                if (id == 1)
                {
                    bSecondaryWasClearBeforeCProbed = !bSecStage.HasStagedData;
                }
            };
            var actual = new Dictionary<string, long>();
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, aDirect.Data),
                    new RoundMessage<StreamEventBatch>(1, bDirect.Data)
                };
                await foreach (var part in op.OnRecieveRound(round, 2))
                {
                    part.Rent(1);
                    try
                    {
                        Accumulate(part, actual);
                    }
                    finally
                    {
                        part.Return();
                    }
                }
            }
            finally
            {
                outerOp.BeforeSecondaryBarrierHookForTests = null;
                op.OuterParticipantProcessedHookForTests = null;
                bDirect.Data.Data.Return();
                aDirect.Data.Data.Return();
            }

            Assert.True(bSecondaryWasStagedBeforeBarrier, "Expected participant 1 secondary stage to hold staged rows BEFORE secondary-only barrier ran.");
            Assert.True(bSecondaryWasClearBeforeCProbed, "Expected applied participant 1 secondary stage to flush before dependent participant 0.");
            Assert.False(bSecStage.HasStagedData);
            Assert.True(op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(2), "Expected non-expired primary staging on input 2 to remain intact.");
            Assert.Single(actual);
            Assert.Equal(1L, actual["2|a2|2|20|b2|null|null"]);

            // Part C: Buffered-flush (Tier-2 flush inside round) and non-zero-iteration receipt also flush participant 1's secondary stage before dependent probes.
            clock.Advance(TimeSpan.FromMilliseconds(10));
            op.CoordinatorForTests.DeferEveryBatchOverride = true;
            await StageDirect(op, 1, new[] { (new object?[] { 3L, 30L, "b3" }, 1) }, 3);
            Assert.True(op.CoordinatorForTests.GetDefer(1).HasPending);
            op.CoordinatorForTests.DeferEveryBatchOverride = false;

            bool bufferedFlushSawSecondaryStaged = false;
            outerOp.BeforeSecondaryBarrierHookForTests = id =>
            {
                if (id == 1)
                {
                    bufferedFlushSawSecondaryStaged = bSecStage.HasStagedData;
                }
            };
            var bFlush = CreateMessage(new[] { (new object?[] { 4L, 40L, "b4" }, 1) }, 3);
            var aFlush = CreateMessage(new[] { (new object?[] { 3L, "a3" }, 1), (new object?[] { 4L, "a4" }, 1) }, 2);
            var actualBuffered = new Dictionary<string, long>();
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, aFlush.Data),
                    new RoundMessage<StreamEventBatch>(1, bFlush.Data)
                };
                await foreach (var part in op.OnRecieveRound(round, 3))
                {
                    part.Rent(1);
                    try
                    {
                        Accumulate(part, actualBuffered);
                    }
                    finally
                    {
                        part.Return();
                    }
                }
            }
            finally
            {
                outerOp.BeforeSecondaryBarrierHookForTests = null;
                bFlush.Data.Data.Return();
                aFlush.Data.Data.Return();
            }
            Assert.True(bufferedFlushSawSecondaryStaged, "Expected Tier-2 buffered-flush round receipt to stage into secondary before secondary-only barrier.");
            Assert.False(bSecStage.HasStagedData);
            Assert.Equal(1L, actualBuffered["3|a3|3|30|b3|null|null"]);
            Assert.Equal(1L, actualBuffered["4|a4|4|40|b4|null|null"]);

            // Part D: Zero-output insertion, non-zero-iteration, and old-iteration Tier-2 flush all trigger participant 1's secondary-only barrier.
            // D1. Zero-output insertion (unmatched b row yields 0 outputs yet still triggers secondary-only barrier before participant 0 probes).
            clock.Advance(TimeSpan.FromMilliseconds(10));
            bool zeroOutputSawSecondaryStaged = false;
            bool zeroOutputClearedBeforeNext = false;
            bool bProducedZeroOutputsBeforeBarrier = false;
            var zeroOutActual = new Dictionary<string, long>();
            outerOp.BeforeSecondaryBarrierHookForTests = id =>
            {
                if (id == 1)
                {
                    zeroOutputSawSecondaryStaged = bSecStage.HasStagedData;
                    bProducedZeroOutputsBeforeBarrier = zeroOutActual.Count == 0;
                }
            };
            op.OuterParticipantProcessedHookForTests = id =>
            {
                if (id == 1) zeroOutputClearedBeforeNext = !bSecStage.HasStagedData;
            };
            var bZeroOut = CreateMessage(new[] { (new object?[] { 50L, 500L, "b50" }, 1) }, 3);
            var aUnmatched = CreateMessage(new[] { (new object?[] { 51L, "a51" }, 1) }, 2);
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, aUnmatched.Data),
                    new RoundMessage<StreamEventBatch>(1, bZeroOut.Data)
                };
                await foreach (var part in op.OnRecieveRound(round, 4))
                {
                    part.Rent(1);
                    try { Accumulate(part, zeroOutActual); } finally { part.Return(); }
                }
            }
            finally
            {
                outerOp.BeforeSecondaryBarrierHookForTests = null;
                op.OuterParticipantProcessedHookForTests = null;
                bZeroOut.Data.Data.Return();
                aUnmatched.Data.Data.Return();
            }
            Assert.True(bProducedZeroOutputsBeforeBarrier, "Expected unmatched b insertion to yield 0 outputs before secondary-only barrier.");
            Assert.True(zeroOutputSawSecondaryStaged, "Expected zero-output b insertion to stage into secondary before secondary-only barrier.");
            Assert.True(zeroOutputClearedBeforeNext, "Expected zero-output b insertion to flush secondary before participant 0.");
            Assert.False(bSecStage.HasStagedData);
            Assert.Equal(1L, zeroOutActual["51|a51|null|null|null|null|null"]);

            // D2. Non-zero-iteration direct receipt (with no pending primary staging) still triggers participant 1's secondary-only barrier before participant 0 probes.
            await DrainUntilCheckpoint(op, new Dictionary<string, long>(), 2);
            bSecStage.ForceEscalatedForTests();
            bSecStage.RootFlushBytesOverrideForTests = 64 * 1024;
            clock.Advance(TimeSpan.FromMilliseconds(10));
            bool iterSawSecondaryStaged = false;
            bool iterClearedBeforeNext = false;
            outerOp.BeforeSecondaryBarrierHookForTests = id =>
            {
                if (id == 1) iterSawSecondaryStaged = bSecStage.HasStagedData;
            };
            op.OuterParticipantProcessedHookForTests = id =>
            {
                if (id == 1) iterClearedBeforeNext = !bSecStage.HasStagedData;
            };
            var bIter = CreateMessage(new[] { (new object?[] { 6L, 60L, "b6" }, 1) }, 3, iteration: 1);
            var aIter = CreateMessage(new[] { (new object?[] { 6L, "a6" }, 1) }, 2, iteration: 1);
            var iterActual = new Dictionary<string, long>();
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, aIter.Data),
                    new RoundMessage<StreamEventBatch>(1, bIter.Data)
                };
                await foreach (var part in op.OnRecieveRound(round, 5))
                {
                    part.Rent(1);
                    try { Accumulate(part, iterActual); } finally { part.Return(); }
                }
            }
            finally
            {
                outerOp.BeforeSecondaryBarrierHookForTests = null;
                op.OuterParticipantProcessedHookForTests = null;
                bIter.Data.Data.Return();
                aIter.Data.Data.Return();
            }
            Assert.True(iterSawSecondaryStaged, "Expected non-zero-iteration participant 1 receipt to stage into secondary before secondary-only barrier.");
            Assert.True(iterClearedBeforeNext, "Expected non-zero-iteration participant 1 receipt to flush secondary before participant 0 probes.");
            Assert.False(bSecStage.HasStagedData);
            Assert.Equal(1L, iterActual["6|a6|6|60|b6|null|null"]);

            // D3. L1-wrapped processing (ProcessWithL1Lock while sibling input 0 is actively draining) still sets applied receipt and flushes participant 1's secondary stage before participant 0 probes.
            // Use input 0 (a) as the draining sibling because a probes b's primary index (never b's secondary index), so a's drainer cannot flush bSecStage before BeforeSecondaryBarrierHookForTests.
            await DrainUntilCheckpoint(op, new Dictionary<string, long>(), 3);
            op.CoordinatorForTests.StagedTreeDrainPagesOverride = 1;
            op.CoordinatorForTests.StageEveryBatchOverride = true;
            var chunk0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var l1ContendedDuringParticipant1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseChunk0 = new ManualResetEventSlim(false);
            int chunk0Count = 0;
            int inParticipant1 = 1;
            op.CoordinatorForTests.StagedDrainChunkHookForTests = id =>
            {
                if (id == 0 && Interlocked.Increment(ref chunk0Count) == 1)
                {
                    chunk0Entered.TrySetResult();
                    releaseChunk0.Wait(TimeSpan.FromSeconds(10));
                }
            };
            op.CoordinatorForTests.L1LockContendedHookForTests = () =>
            {
                if (Volatile.Read(ref inParticipant1) == 1)
                {
                    l1ContendedDuringParticipant1.TrySetResult();
                }
                releaseChunk0.Set();
            };

            bool l1SawSecondaryStaged = false;
            bool l1ClearedBeforeNext = false;
            var aPad = new string('z', 320);
            var aDrainRows = Enumerable.Range(100, 260).Select(i => (new object?[] { (long)i, $"a{i}_{aPad}" }, 1)).ToList();
            var bL1 = CreateMessage(new[] { (new object?[] { 7L, 70L, "b7_l1" }, 1) }, 3);
            var aL1 = CreateMessage(new[] { (new object?[] { 7L, "a7" }, 1) }, 2);
            var l1Actual = new Dictionary<string, long>();
            try
            {
                await StageDirect(op, 0, aDrainRows, 2);
                await chunk0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(op.CoordinatorForTests.IsStagedDraining(0));

                op.CoordinatorForTests.StageEveryBatchOverride = false;
                bSecStage.ForceEscalatedForTests();
                bSecStage.RootFlushBytesOverrideForTests = 64 * 1024;
                outerOp.BeforeSecondaryBarrierHookForTests = id =>
                {
                    if (id == 1)
                    {
                        Volatile.Write(ref inParticipant1, 0);
                        l1SawSecondaryStaged = bSecStage.HasStagedData;
                    }
                };
                op.OuterParticipantProcessedHookForTests = id =>
                {
                    if (id == 1) l1ClearedBeforeNext = !bSecStage.HasStagedData;
                };

                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, aL1.Data),
                    new RoundMessage<StreamEventBatch>(1, bL1.Data)
                };
                await foreach (var part in op.OnRecieveRound(round, 6))
                {
                    part.Rent(1);
                    try { Accumulate(part, l1Actual); } finally { part.Return(); }
                }
            }
            finally
            {
                releaseChunk0.Set();
                op.CoordinatorForTests.StagedDrainChunkHookForTests = null;
                op.CoordinatorForTests.L1LockContendedHookForTests = null;
                op.CoordinatorForTests.StageEveryBatchOverride = false;
                outerOp.BeforeSecondaryBarrierHookForTests = null;
                op.OuterParticipantProcessedHookForTests = null;
                bL1.Data.Data.Return();
                aL1.Data.Data.Return();
            }
            Assert.True(l1ContendedDuringParticipant1.Task.IsCompletedSuccessfully, "Expected participant 1 round receipt itself to route through L1-wrapped ProcessWithL1Lock while sibling 0 drained.");
            Assert.True(l1SawSecondaryStaged, "Expected L1-wrapped participant 1 receipt to stage into secondary before secondary-only barrier.");
            Assert.True(l1ClearedBeforeNext, "Expected L1-wrapped secondary rows to flush before participant 0 probed.");
            Assert.False(bSecStage.HasStagedData);
            Assert.Equal(1L, l1Actual["7|a7|7|70|b7_l1|null|null"]);
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(DataflowBlockOptions.Unbounded)]
        public async Task OuterMultiJoin_ConfiguredMultiDopSerializesForegroundExecution(int configuredDop)
        {
            using var _ = WithStagedSettings(stageEveryBatch: false);
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = MultiJoinPlanBuilder.Discover(Chain(JoinType.Left, JoinType.Left), 9)!;
            var callerOptions = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = configuredDop
            };
            var op = MultiJoinOperator.Create(plan, FunctionsRegister, callerOptions, clock);
            Assert.Equal(configuredDop, callerOptions.MaxDegreeOfParallelism);
            var outerOp = Assert.IsType<OuterMultiJoinOperator>(op);
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);

            // Serial ActionBlock mode must be active regardless of caller DOP
            var parallelField = typeof(FlowtideDotNet.Base.Vertices.MultipleInputRoundVertex<StreamEventBatch>)
                .GetField("_parallelTransformBlock", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            Assert.Null(parallelField.GetValue(op));

            await op.Targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sa" }));
            await op.Targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sb" }));
            await op.Targets[2].SendAsync(new InitWatermarksEvent(new HashSet<string> { "sc" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveOrFail(op));

            int inFlight = 0;
            int maxObservedInFlight = 0;
            int gatedFirst = 0;
            int sawYield = 0;
            int sawDispose = 0;
            int sawInputWm = 0;
            int sawTrigger = 0;
            int sawPrepare = 0;
            int sawCheckpoint = 0;

            var enteredAwait = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseAwait = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var enteredYield = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseYield = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var enteredDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseDispose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            static void RecordMax(ref int maxField, int val)
            {
                int prev;
                do
                {
                    prev = Volatile.Read(ref maxField);
                }
                while (val > prev && Interlocked.CompareExchange(ref maxField, val, prev) != prev);
            }

            outerOp.LifecycleForTests.ForegroundBoundaryHookForTests = async phase =>
            {
                if (phase.EndsWith(":enter", StringComparison.Ordinal))
                {
                    int cur = Interlocked.Increment(ref inFlight);
                    RecordMax(ref maxObservedInFlight, cur);
                    if (phase.StartsWith("input_wm", StringComparison.Ordinal)) Interlocked.Increment(ref sawInputWm);
                    else if (phase.StartsWith("trigger", StringComparison.Ordinal)) Interlocked.Increment(ref sawTrigger);
                    else if (phase.StartsWith("prepare", StringComparison.Ordinal)) Interlocked.Increment(ref sawPrepare);
                    else if (phase.StartsWith("cp:", StringComparison.Ordinal)) Interlocked.Increment(ref sawCheckpoint);

                    if ((phase == "recv:enter" || phase == "round:enter") && Interlocked.CompareExchange(ref gatedFirst, 1, 0) == 0)
                    {
                        enteredAwait.TrySetResult();
                        await releaseAwait.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                }
                else if (phase == "recv:yield" || phase == "round:yield")
                {
                    RecordMax(ref maxObservedInFlight, Volatile.Read(ref inFlight));
                    if (Interlocked.CompareExchange(ref sawYield, 1, 0) == 0)
                    {
                        enteredYield.TrySetResult();
                        await releaseYield.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                }
                else if (phase.EndsWith(":dispose", StringComparison.Ordinal))
                {
                    RecordMax(ref maxObservedInFlight, Volatile.Read(ref inFlight));
                    if ((phase == "recv:dispose" || phase == "round:dispose") && Interlocked.CompareExchange(ref sawDispose, 1, 0) == 0)
                    {
                        enteredDispose.TrySetResult();
                        await releaseDispose.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    Interlocked.Decrement(ref inFlight);
                }
            };

            try
            {
                // First receive on preserved input 0 produces a NULL-padded output batch so enter, yield, and dispose gates all fire
                await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 0L, "a0" }, 1) }, 2));
                await enteredAwait.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // While callback 1 is suspended at await, enqueue competing receives, watermark (on target 0 ahead of prepare so FIFO holds), idle trigger, prepare, and checkpoint
                await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 0L, 0L, "b0" }, 1) }, 3));
                await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 0L, "c0" }, 1) }, 2));
                await op.Targets[0].SendAsync(new Watermark("sa", LongWatermarkValue.Create(1)));
                await op.Targets[0].SendAsync(new TriggerEvent(OuterIdleNotifier.IdleTriggerName, null));
                var cp = new Checkpoint(0, 1, 1);
                await op.Targets[0].SendAsync(new LockingEventPrepare(cp, isInitEvent: true));
                await op.Targets[0].SendAsync(cp);
                await op.Targets[1].SendAsync(cp);
                await op.Targets[2].SendAsync(cp);

                Assert.Equal(1, Volatile.Read(ref maxObservedInFlight));
                releaseAwait.TrySetResult();

                // Hold at first yielded output boundary while peer receives and controls remain queued
                await enteredYield.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, Volatile.Read(ref maxObservedInFlight));
                releaseYield.TrySetResult();

                // Hold inside async iterator DisposeAsync boundary while peer receives and controls remain queued
                await enteredDispose.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, Volatile.Read(ref maxObservedInFlight));
                releaseDispose.TrySetResult();

                var actual = new Dictionary<string, long>();
                while (true)
                {
                    var ev = await ReceiveOrFail(op);
                    if (ev is StreamMessage<StreamEventBatch> msg)
                    {
                        Accumulate(msg.Data, actual);
                        msg.Data.Return();
                    }
                    else if (ev is Checkpoint)
                    {
                        break;
                    }
                }

                Assert.Equal(1, Volatile.Read(ref maxObservedInFlight));
                Assert.Equal(1, Volatile.Read(ref sawYield));
                Assert.Equal(1, Volatile.Read(ref sawDispose));
                Assert.True(Volatile.Read(ref sawInputWm) >= 1);
                Assert.True(Volatile.Read(ref sawTrigger) >= 1);
                Assert.True(Volatile.Read(ref sawPrepare) >= 1);
                Assert.True(Volatile.Read(ref sawCheckpoint) >= 1);
                Assert.Single(actual);
                Assert.Equal(1L, actual["0|a0|0|0|b0|0|c0"]);
            }
            finally
            {
                releaseAwait.TrySetResult();
                releaseYield.TrySetResult();
                releaseDispose.TrySetResult();
                outerOp.LifecycleForTests.ForegroundBoundaryHookForTests = null;
            }
        }

        [Fact]
        public async Task OuterMultiJoin_DisposeAfterBlockReplacement_JoinsPredecessorCleanup()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 64 * 1024, drainPages: 2);
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = MultiJoinPlanBuilder.Discover(Chain(JoinType.Left, JoinType.Left), 9)!;
            var op = MultiJoinOperator.Create(plan, FunctionsRegister, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, clock);
            var predecessorGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            op.WrapFunnelCleanupForTests = async inner =>
            {
                await inner;
                await predecessorGate.Task;
            };
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);
            foreach (var target in op.Targets)
            {
                target.Complete();
            }
            await op.CurrentForegroundLifetimeForTests.ActorCompletion.WaitAsync(TimeSpan.FromSeconds(10));
            var predecessorCleanup = op.CurrentForegroundLifetimeForTests.CleanupCompletion;
            Assert.False(predecessorCleanup.IsCompleted);

            op.WrapFunnelCleanupForTests = null;
            op.CreateBlock();
            var disposeEnteredWait = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var outerOp = Assert.IsType<OuterMultiJoinOperator>(op);
            outerOp.LifecycleForTests.OnDisposeWaitingPredecessorForTests = () => disposeEnteredWait.TrySetResult();
            Task? disposal = null;
            try
            {
                disposal = op.DisposeAsync().AsTask();
                await disposeEnteredWait.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(disposal.IsCompleted, "DisposeAsync must await the captured predecessor funnel cleanup before returning.");
                Assert.False(predecessorCleanup.IsCompleted);
            }
            finally
            {
                outerOp.LifecycleForTests.OnDisposeWaitingPredecessorForTests = null;
                predecessorGate.TrySetResult();
                await predecessorCleanup.WaitAsync(TimeSpan.FromSeconds(10));
                if (disposal != null)
                {
                    await disposal.WaitAsync(TimeSpan.FromSeconds(10));
                }
            }
        }

        [Fact]
        public async Task OuterMultiJoin_Lifecycle_PendingFunnelCleanupRejectionOfLiveActorAndPartialInitFailure()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 64 * 1024, drainPages: 2);
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = MultiJoinPlanBuilder.Discover(Chain(JoinType.Left, JoinType.Left), 9)!;
            var funnelGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var op = MultiJoinOperator.Create(plan, FunctionsRegister, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, clock);
            try
            {
                op.WrapFunnelCleanupForTests = async inner =>
                {
                    await inner;
                    await funnelGate.Task;
                };
                op.LinkTo(_outputBlock, new DataflowLinkOptions());
                await InitializeOperator(op);

                // 1. Live actor must reject synchronous CreateBlock replacement.
                Assert.Throws<InvalidOperationException>(() => op.CreateBlock());

                // 2. Complete all inputs so actor finishes while _funnelEnded stays gated pending -> CreateBlock MUST succeed
                // and DisposeAsync MUST await the pending funnel cleanup before returning.
                for (int i = 0; i < op.Targets.Length; i++)
                {
                    op.Targets[i].Complete();
                }
                await op.CurrentForegroundLifetimeForTests.ActorCompletion.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(op.CurrentForegroundLifetimeForTests.CleanupCompletion.IsCompleted);

                op.CreateBlock();
                var disposeWaiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var afterJoin = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                bool afterJoinBeforeGateReleased = false;
                var outerLifecycle = Assert.IsType<OuterMultiJoinOperator>(op).LifecycleForTests;
                outerLifecycle.OnDisposeWaitingPredecessorForTests = () => disposeWaiting.TrySetResult();
                outerLifecycle.OnDisposeAfterPredecessorJoinForTests = () =>
                {
                    if (!funnelGate.Task.IsCompleted)
                    {
                        afterJoinBeforeGateReleased = true;
                    }
                    afterJoin.TrySetResult();
                };
                var disposeTask = op.DisposeAsync().AsTask();
                await disposeWaiting.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(afterJoin.Task.IsCompleted, "DisposeAsync must block on predecessor funnel cleanup before advancing.");
                Assert.False(disposeTask.IsCompleted, "DisposeAsync must await pending predecessor funnel cleanup before completing.");

                funnelGate.TrySetResult();
                await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));
                await afterJoin.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(afterJoinBeforeGateReleased, "DisposeAsync proceeded past predecessor cleanup before funnelGate completed.");
            }
            finally
            {
                funnelGate.TrySetResult();
            }

            // 3a. Failed restore with staged native memory (before base.InitializeOrRestore runs) returns streamMem to 0 BEFORE DisposeAsync.
            var metrics = new FlowtideDotNet.Base.Metrics.StreamMetrics("test");
            using var stagedMem = new StreamMemoryManager("test-staged-fail");
            using var stagedMeter = new System.Diagnostics.Metrics.Meter("test");
            var stagedOpMem = new OperatorMemoryManager("test", "fail-staged", stagedMeter, stagedMem);
            var stagedClient = GetStateClient($"fail_staged_{Guid.NewGuid():N}");
            var stagedCleanupGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var stagedFailOp = MultiJoinOperator.Create(plan, FunctionsRegister, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, clock);
            try
            {
                var stagedOut = new BufferBlock<IStreamEvent>();
                stagedFailOp.Setup("test", "fail-staged");
                stagedFailOp.LinkTo(stagedOut, new DataflowLinkOptions());
                stagedFailOp.WrapFunnelCleanupForTests = async inner =>
                {
                    await inner;
                    await stagedCleanupGate.Task;
                };
                stagedFailOp.CreateBlock();
                stagedFailOp.Link();
                var stagedHandler = new FlowtideDotNet.Base.Engine.Internal.VertexHandler(
                    "test",
                    "fail-staged",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    metrics.GetOrCreateVertexMeter("fail-staged", () => ""),
                    stagedClient,
                    Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance,
                    stagedOpMem,
                    (_, _) => Task.CompletedTask);
                await stagedFailOp.Initialize("fail-staged", 0, 0, stagedHandler, null);
                stagedFailOp.CoordinatorForTests.StagedTreeBufferingOverride = true;
                stagedFailOp.CoordinatorForTests.StageEveryBatchOverride = true;
                stagedFailOp.CoordinatorForTests.StagedTreeMinSwapBytesOverride = 64 * 1024;
                stagedFailOp.CoordinatorForTests.NullableIdleFlushMsOverride = 600_000;
                await stagedFailOp.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, 10L, "b1" }, 1) }, 3));
                await WaitUntilAsync(() => stagedFailOp.HasDeferredRows && stagedMem.GetAllocatedMemory() > 0,
                    "Expected staged MultiJoin rows to allocate native memory before failed restore.");
                for (int i = 0; i < stagedFailOp.Targets.Length; i++) stagedFailOp.Targets[i].Complete();
                await stagedFailOp.CurrentForegroundLifetimeForTests.ActorCompletion.WaitAsync(TimeSpan.FromSeconds(10));
                stagedFailOp.WrapFunnelCleanupForTests = null;
                stagedFailOp.CreateBlock();
                stagedFailOp.Link();
                stagedCleanupGate.TrySetException(new InvalidOperationException("Simulated staged predecessor failure"));
                Assert.True(stagedMem.GetAllocatedMemory() > 0,
                    "Expected staged native memory to remain allocated immediately before failing restore.");
                var stagedPredEx = await Assert.ThrowsAsync<InvalidOperationException>(() => stagedFailOp.Initialize("fail-staged", 0, 0, stagedHandler, null));
                Assert.Contains("Simulated staged predecessor failure", stagedPredEx.Message);
                Assert.True(stagedFailOp.CurrentForegroundLifetimeForTests.ActorCompletion.IsCompleted);
                await Task.WhenAny(stagedFailOp.Completion, Task.Delay(TimeSpan.FromSeconds(10)));
                Assert.True(stagedFailOp.Completion.IsCompleted);
                Assert.Equal(0L, stagedMem.GetAllocatedMemory());
                await stagedFailOp.DisposeAsync();
                Assert.Equal(0L, stagedMem.GetAllocatedMemory());
            }
            finally
            {
                stagedCleanupGate.TrySetException(new InvalidOperationException("Simulated staged predecessor failure"));
            }

            // 3b. Mid-tree partial initialization failure actively frees operator-owned cursor/scratch memory BEFORE DisposeAsync.
            using var streamMem = new StreamMemoryManager("test");
            using var opMeter = new System.Diagnostics.Metrics.Meter("test");
            await using var failOp = MultiJoinOperator.Create(plan, FunctionsRegister, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, clock);
            var failOut = new BufferBlock<IStreamEvent>();
            failOp.Setup("test", "fail-init");
            failOp.LinkTo(failOut, new DataflowLinkOptions());
            failOp.CreateBlock();
            failOp.Link();
            var realClient = GetStateClient($"fail_partial_{Guid.NewGuid():N}");
            var opMem = new OperatorMemoryManager("test", "fail-init", opMeter, streamMem);
            var warmHandler = new FlowtideDotNet.Base.Engine.Internal.VertexHandler(
                "test",
                "fail-init",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter("fail-init", () => ""),
                realClient,
                Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);
            await failOp.Initialize("fail-init", 0, 0, warmHandler, null);
            // Store a and c first so a subsequent b probes a (level 0) then c from frame 0 (level 1, f=0 != level), allocating cursor _keyOffsets native scratch.
            await failOp.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "a1" }, 1) }, 2));
            await failOp.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 10L, "c10" }, 1) }, 2));
            await failOp.Targets[0].SendAsync(new Checkpoint(0, 1, 1));
            await failOp.Targets[1].SendAsync(new Checkpoint(0, 1, 1));
            await failOp.Targets[2].SendAsync(new Checkpoint(0, 1, 1));
            while (true)
            {
                var ev = await failOut.ReceiveAsync(TimeSpan.FromSeconds(10));
                if (ev is StreamMessage<StreamEventBatch> m) m.Data.Return();
                else if (ev is Checkpoint) break;
            }
            await failOp.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, 10L, "b1" }, 1) }, 3));
            await failOp.Targets[0].SendAsync(new Checkpoint(1, 2, 2));
            await failOp.Targets[1].SendAsync(new Checkpoint(1, 2, 2));
            await failOp.Targets[2].SendAsync(new Checkpoint(1, 2, 2));
            while (true)
            {
                var ev = await failOut.ReceiveAsync(TimeSpan.FromSeconds(10));
                if (ev is StreamMessage<StreamEventBatch> m) m.Data.Return();
                else if (ev is Checkpoint) break;
            }
            for (int i = 0; i < failOp.Targets.Length; i++) failOp.Targets[i].Complete();
            await failOp.CurrentForegroundLifetimeForTests.ActorCompletion.WaitAsync(TimeSpan.FromSeconds(10));
            failOp.CreateBlock();
            failOp.Link();
            Assert.True(streamMem.GetAllocatedMemory() > 0, "Expected MultiJoin cursors/state to remain allocated immediately before failing restore.");

            var nthFailClient = new FailOnNthTreeStateManagerClient(realClient, failOnCall: 2, () => streamMem.GetAllocatedMemory());
            var handler = new FlowtideDotNet.Base.Engine.Internal.VertexHandler(
                "test",
                "fail-init",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter("fail-init", () => ""),
                nthFailClient,
                Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);

            var initEx = await Assert.ThrowsAsync<InvalidOperationException>(() => failOp.Initialize("fail-init", 0, 0, handler, null));
            Assert.Contains("Simulated partial state failure", initEx.Message);
            Assert.True(nthFailClient.TreesCreated >= 1, "Expected at least one state tree to be created before injected failure.");
            Assert.True(nthFailClient.AllocatedBytesAtFailure > 0, "Expected non-zero native memory to be allocated at the moment of partial init failure.");
            Assert.True(failOp.CurrentForegroundLifetimeForTests.ActorCompletion.IsCompleted, "Partial initialization failure must terminate/fault the newly created actor.");
            await Task.WhenAny(failOp.Completion, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(failOp.Completion.IsCompleted);
            long allocAfterFailedInit = streamMem.GetAllocatedMemory();
            Assert.True(allocAfterFailedInit < nthFailClient.AllocatedBytesAtFailure,
                $"Expected partial-init catch to free operator-owned cursor/scratch memory before DisposeAsync (atFailure={nthFailClient.AllocatedBytesAtFailure}, after={allocAfterFailedInit}).");
            await failOp.DisposeAsync();
            Assert.Equal(allocAfterFailedInit, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task InnerMultiJoin_UsesInnerLeafWithZeroOuterMachinery()
        {
            var innerOp = await Start(Chain(JoinType.Inner, JoinType.Inner));
            Assert.Equal("InnerMultiJoinOperator", innerOp.GetType().Name);
            Assert.Null(innerOp.OuterPlanForTests);
            Assert.Null(innerOp.IdleNotifierForTests);
            Assert.False(innerOp.CoordinatorForTests.IsOuterMode);

            var outerOp = await Start(Chain(JoinType.Left, JoinType.Inner));
            Assert.Equal("OuterMultiJoinOperator", outerOp.GetType().Name);
            Assert.NotNull(outerOp.OuterPlanForTests);
            Assert.NotNull(outerOp.IdleNotifierForTests);
            Assert.True(outerOp.CoordinatorForTests.IsOuterMode);
        }

        [Fact]
        public async Task OuterMultiJoin_FaultedCallbackDoesNotRearmIdlePost_AndFaultedPredecessorQuiescesCurrentActor()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 64 * 1024, drainPages: 2);
            var clock = new ManualTimeProvider(initialTicks: 0);
            int idleSendCalls = 0;
            var op = await Start(
                Chain(JoinType.Left, JoinType.Left),
                scheduler: null,
                timeProvider: clock,
                maxDegreeOfParallelism: 1,
                idleSendFunc: (lease, ev, ct) =>
                {
                    Interlocked.Increment(ref idleSendCalls);
                    return lease.SendAsync(ev, ct);
                });
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 500;

            // Arm timer far in the future (10_000 ms) during initial staging so advancing clock to 600 ms does not fire the old timer,
            // then tighten idle threshold to 500 ms so due (500 ms) <= now (600 ms) when the faulting callback enters finally!
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 10_000;
            await StageDirect(op, 1, new[] { (new object?[] { 1L, 1L, "b1" }, 1) }, 3);
            Assert.True(op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(1));

            op.CoordinatorForTests.NullableIdleFlushMsOverride = 500;
            int sendsBeforeFault = Volatile.Read(ref idleSendCalls);
            op.OuterParticipantProcessedHookForTests = _ =>
            {
                clock.Advance(TimeSpan.FromMilliseconds(600));
                throw new InvalidOperationException("Simulated outer callback failure");
            };
            var triggerMsg = CreateMessage(new[] { (new object?[] { 2L, "c2" }, 1) }, 2);
            try
            {
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                {
                    await foreach (var part in op.OnRecieve(2, triggerMsg.Data, 0))
                    {
                        part.Rent(1);
                        part.Return();
                    }
                });
            }
            finally
            {
                op.OuterParticipantProcessedHookForTests = null;
                triggerMsg.Data.Data.Return();
            }
            Assert.Equal(sendsBeforeFault, Volatile.Read(ref idleSendCalls));
            Assert.False(op.IdleNotifierForTests!.HasOutstandingNotificationForTests);

            // Faulting predecessor cleanup during InitializeOrRestore must quiesce/fault the newly created actor cleanly.
            var plan = MultiJoinPlanBuilder.Discover(Chain(JoinType.Left, JoinType.Left), 9)!;
            var failOp = MultiJoinOperator.Create(plan, FunctionsRegister, new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, new ManualTimeProvider(initialTicks: 0));
            var cleanupGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            failOp.WrapFunnelCleanupForTests = async inner =>
            {
                await inner;
                await cleanupGate.Task;
            };
            failOp.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(failOp);
            foreach (var target in failOp.Targets)
            {
                target.Complete();
            }
            await failOp.CurrentForegroundLifetimeForTests.ActorCompletion.WaitAsync(TimeSpan.FromSeconds(10));
            failOp.WrapFunnelCleanupForTests = null;
            failOp.CreateBlock();
            failOp.Link();
            cleanupGate.TrySetException(new InvalidOperationException("Predecessor cleanup boom"));

            var metrics = new FlowtideDotNet.Base.Metrics.StreamMetrics("test-pred-fail");
            using var predFailMem = new StreamMemoryManager("test-pred-fail");
            using var predFailMeter = new System.Diagnostics.Metrics.Meter("test-pred-fail");
            var handler = new FlowtideDotNet.Base.Engine.Internal.VertexHandler(
                "test-pred-fail",
                "pred-fail",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter("pred-fail", () => ""),
                GetStateClient($"pred_fail_{Guid.NewGuid():N}"),
                Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance,
                new OperatorMemoryManager("test-pred-fail", "pred-fail", predFailMeter, predFailMem),
                (_, _) => Task.CompletedTask);

            var predEx = await Assert.ThrowsAsync<InvalidOperationException>(() => failOp.Initialize("pred-fail", 0, 0, handler, null));
            Assert.Contains("Predecessor cleanup boom", predEx.Message);
            Assert.True(failOp.CurrentForegroundLifetimeForTests.ActorCompletion.IsCompleted);
            await Task.WhenAny(failOp.Completion, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(failOp.Completion.IsCompleted, "Faulted predecessor cleanup must quiesce/fault the replacement actor.");
            await failOp.DisposeAsync();
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        public async Task OuterRound_NonZeroIterationMergedParticipantFlushesPendingPeer(int batches)
        {
            using var scope = WithStagedSettings(stageEveryBatch: false, minSwapBytes: 1024 * 1024);
            var root = Join(JoinType.Left,
                Join(JoinType.Left, Read("a", 2), Read("b", 2), (0, 2)),
                Read("c", 2), (0, 4));
            var op = await Start(root, scheduler: null, timeProvider: new ManualTimeProvider(initialTicks: 0));
            op.CoordinatorForTests.DeferEveryBatchOverride = true;
            await StageDirect(op, 0, new[] { (new object?[] { 1L, "a1" }, 1) }, 2);
            Assert.True(op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(0));
            op.CoordinatorForTests.DeferEveryBatchOverride = false;

            var messages = new List<RoundMessage<StreamEventBatch>>();
            for (int i = 0; i < batches; i++)
            {
                messages.Add(new RoundMessage<StreamEventBatch>(1,
                    CreateMessage(new[] { (new object?[] { 1L, "b" + i }, 1) }, 2, iteration: 5).Data));
            }
            try
            {
                await foreach (var part in op.OnRecieveRound(messages, 1))
                {
                    part.Rent(1);
                    part.Return();
                }
            }
            finally
            {
                foreach (var message in messages)
                {
                    message.Message.Data.Return();
                }
            }

            Assert.False(op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(0),
                "A nonzero-iteration participant must flush the pending iteration-zero peer before it probes, including when its batches merge.");
        }

        [Fact]
        public async Task OuterMultiJoin_RoundMergeWithPeerTier2Pending_FlushesBeforeIterationBatch()
        {
            using var _ = WithStagedSettings(stageEveryBatch: false);
            var clock = new ManualTimeProvider(initialTicks: 0);
            var op = await Start(Chain(JoinType.Left, JoinType.Left), scheduler: null, timeProvider: clock);
            op.IdleNotifierForTests!.AutonomousTimerEnabled = false;

            // Buffer input 1 (nullable) into Tier-2 only, then turn off DeferEveryBatch so input 0 is not buffering
            op.CoordinatorForTests.DeferEveryBatchOverride = true;
            await StageDirect(op, 1, new[] { (new object?[] { 1L, 10L, "b1" }, 1) }, 3);
            op.CoordinatorForTests.DeferEveryBatchOverride = false;
            Assert.True(op.CoordinatorForTests.GetDefer(1).HasPending);
            Assert.False(op.CoordinatorForTests.GetDefer(0).HasPending);

            // Within 500ms (input 1 not quiet-expired), deliver a round with 2 batches for input 0 where one has iteration=1
            clock.Advance(TimeSpan.FromMilliseconds(10));
            var a0 = CreateMessage(new[] { (new object?[] { 1L, "a1" }, 1) }, 2, iteration: 1);
            var a1 = CreateMessage(new[] { (new object?[] { 2L, "a2" }, 1) }, 2, iteration: 0);
            var actual = new Dictionary<string, long>();
            try
            {
                var round = new List<RoundMessage<StreamEventBatch>>
                {
                    new RoundMessage<StreamEventBatch>(0, a0.Data),
                    new RoundMessage<StreamEventBatch>(0, a1.Data)
                };
                await foreach (var part in op.OnRecieveRound(round, 1))
                {
                    part.Rent(1);
                    try
                    {
                        Accumulate(part, actual);
                    }
                    finally
                    {
                        part.Return();
                    }
                }
            }
            finally
            {
                a0.Data.Data.Return();
                a1.Data.Data.Return();
            }

            Assert.False(op.CoordinatorForTests.GetDefer(1).HasPending, "Peer Tier-2 pending data must be flushed before non-zero iteration round merge.");
            Assert.True(actual.ContainsKey("1|a1|1|10|b1|null|null"), "Expected matched row for key 1 rather than NULL-padded row from un-flushed Tier-2 peer.");
            Assert.False(actual.ContainsKey("1|a1|null|null|null|null|null"), "Must not emit false NULL-padded row when peer had pending Tier-2 match.");
        }

        [Theory]
        [InlineData(2)]
        [InlineData(DataflowBlockOptions.Unbounded)]
        public async Task OuterMultiJoin_CreateBlockAfterFailedSiblingStart_RestoreAndIdleTriggerDuringCheckpointAlignment(int boundedCapacity)
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 64 * 1024, drainPages: 2);
            var clock = new ManualTimeProvider(initialTicks: 0);
            var plan = MultiJoinPlanBuilder.Discover(Chain(JoinType.Left, JoinType.Left), 9)!;
            var op = MultiJoinOperator.Create(
                plan,
                FunctionsRegister,
                new ExecutionDataflowBlockOptions { BoundedCapacity = boundedCapacity, MaxDegreeOfParallelism = 1 },
                clock);
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());

            // 1. Simulate StartStreamState failure in a sibling CreateBlock BEFORE Initialize runs:
            // uninitialized live predecessor must NOT wedge a subsequent CreateBlock + Initialize restart.
            op.Setup("test", "sibling-fail-restart");
            op.CreateBlock();
            op.Link();
            op.CreateBlock();
            op.Link();
            await InitializeOperator(op);

            // Once initialized, a genuinely live foreground actor must still reject CreateBlock.
            Assert.Throws<InvalidOperationException>(() => op.CreateBlock());

            // 2. Idle trigger arriving during checkpoint alignment (after target 0 sent Checkpoint, before targets 1 & 2)
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 500;
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, 10L, "b1" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 10L, "c10" }, 1) }, 2));
            await WaitUntilAsync(() => op.HasDeferredRows && op.IdleNotifierForTests!.NextDueTimestampForTests.HasValue);

            var cp = new Checkpoint(0, 1, 1);
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "a1" }, 1) }, 2));
            await WaitUntilAsync(() => op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(0),
                "Expected target 0 batch to finish staging before checkpoint alignment and clock advance.");
            await op.Targets[0].SendAsync(cp);
            // Record boundary order and gate trigger:enter through full checkpoint + trigger completion so the hook stays valid and ordering is structural.
            var triggerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseTrigger = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var boundariesLock = new object();
            var boundaries = new List<string>();
            var outerLifecycle = Assert.IsType<OuterMultiJoinOperator>(op).LifecycleForTests;
            outerLifecycle.ForegroundBoundaryHookForTests = boundary =>
            {
                if (boundary == "cp:enter" || boundary == "trigger:enter")
                {
                    lock (boundariesLock)
                    {
                        boundaries.Add(boundary);
                    }
                }
                if (boundary == "trigger:enter")
                {
                    triggerEntered.TrySetResult();
                    return releaseTrigger.Task.WaitAsync(TimeSpan.FromSeconds(10));
                }
                return Task.CompletedTask;
            };
            var actual = new Dictionary<string, long>();
            try
            {
                // Fire idle trigger while target 0 is checkpoint-aligned waiting for targets 1 & 2
                clock.Advance(TimeSpan.FromMilliseconds(500));
                if (boundedCapacity == DataflowBlockOptions.Unbounded)
                {
                    await triggerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.True(op.IdleNotifierForTests!.HasOutstandingNotificationForTests,
                        "Expected idle notification slot to remain occupied while unbounded trigger handler is gated before AcknowledgeTrigger.");
                    releaseTrigger.TrySetResult();
                }
                else
                {
                    Assert.True(op.IdleNotifierForTests!.HasOutstandingNotificationForTests,
                        "Expected idle timer to fire and hold an outstanding notification while bounded target 0 is checkpoint-aligned.");
                    releaseTrigger.TrySetResult();
                }
                await op.Targets[1].SendAsync(cp);
                await op.Targets[2].SendAsync(cp);
                while (true)
                {
                    var ev = await ReceiveOrFail(op);
                    if (ev is StreamMessage<StreamEventBatch> msg)
                    {
                        Accumulate(msg.Data, actual);
                        msg.Data.Return();
                    }
                    else if (ev is Checkpoint)
                    {
                        break;
                    }
                }
                await triggerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await WaitUntilAsync(() => !op.IdleNotifierForTests!.HasOutstandingNotificationForTests,
                    "Expected idle trigger notification slot to clear after handling.");
            }
            finally
            {
                releaseTrigger.TrySetResult();
                outerLifecycle.ForegroundBoundaryHookForTests = null;
            }
            Assert.Single(actual);
            Assert.Equal(1L, actual["1|a1|1|10|b1|10|c10"]);
            int cpIdx;
            int triggerIdx;
            lock (boundariesLock)
            {
                cpIdx = boundaries.IndexOf("cp:enter");
                triggerIdx = boundaries.IndexOf("trigger:enter");
            }
            Assert.True(cpIdx >= 0 && triggerIdx >= 0, $"Expected both cp:enter and trigger:enter boundaries (cp={cpIdx}, trigger={triggerIdx}).");
            if (boundedCapacity == DataflowBlockOptions.Unbounded)
            {
                Assert.True(triggerIdx < cpIdx, $"Expected unbounded target to handle idle trigger before checkpoint (trigger={triggerIdx}, cp={cpIdx}).");
            }
            else
            {
                Assert.True(cpIdx < triggerIdx, $"Expected bounded target to postpone idle trigger until after checkpoint alignment (cp={cpIdx}, trigger={triggerIdx}).");
            }

            // 3. Complete + recreate + restore outer MultiJoin cleanly
            foreach (var target in op.Targets)
            {
                target.Complete();
            }
            await op.CurrentForegroundLifetimeForTests.ActorCompletion.WaitAsync(TimeSpan.FromSeconds(10));
            op.CreateBlock();
            op.Link();
            await ReinitializeOperator(op);
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "a2" }, 1) }, 2));
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 2L, 20L, "b2" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 20L, "c20" }, 1) }, 2));
            var afterRestore = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, afterRestore, 2);
            Assert.Equal(1L, afterRestore["2|a2|2|20|b2|20|c20"]);
        }

        private static async Task WaitUntilAsync(Func<bool> predicate, string? failureMessage = null, int timeoutMs = 10_000)
        {
            var deadline = System.Diagnostics.Stopwatch.GetTimestamp() + (long)(timeoutMs * (System.Diagnostics.Stopwatch.Frequency / 1000.0));
            while (!predicate())
            {
                if (System.Diagnostics.Stopwatch.GetTimestamp() >= deadline)
                {
                    Assert.Fail(failureMessage ?? $"Condition was not satisfied within {timeoutMs} ms.");
                }
                await Task.Delay(1);
            }
        }

        private sealed class FailOnNthTreeStateManagerClient : IStateManagerClient
        {
            private readonly IStateManagerClient _inner;
            private readonly int _failOnCall;
            private readonly Func<long>? _readAllocatedBytes;
            private int _calls;

            public int TreesCreated { get; private set; }
            public long AllocatedBytesAtFailure { get; private set; }

            public FailOnNthTreeStateManagerClient(IStateManagerClient inner, int failOnCall, Func<long>? readAllocatedBytes = null)
            {
                _inner = inner;
                _failOnCall = failOnCall;
                _readAllocatedBytes = readAllocatedBytes;
            }

            public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name)
                => _inner.GetOrCreateObjectStateAsync<T>(name);

            public async ValueTask<FlowtideDotNet.Storage.Tree.IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(
                string name,
                FlowtideDotNet.Storage.Tree.BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : FlowtideDotNet.Storage.Tree.IKeyContainer<K>
                where TValueContainer : FlowtideDotNet.Storage.Tree.IValueContainer<V>
            {
                int n = Interlocked.Increment(ref _calls);
                if (n >= _failOnCall)
                {
                    AllocatedBytesAtFailure = _readAllocatedBytes?.Invoke() ?? 0;
                    throw new InvalidOperationException("Simulated partial state failure");
                }
                var tree = await _inner.GetOrCreateTree(name, options);
                TreesCreated++;
                return tree;
            }

            public ValueTask<FlowtideDotNet.Storage.Tree.IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateEphemeralTree<K, V, TKeyContainer, TValueContainer>(
                string name,
                FlowtideDotNet.Storage.Tree.BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : FlowtideDotNet.Storage.Tree.IKeyContainer<K>
                where TValueContainer : FlowtideDotNet.Storage.Tree.IValueContainer<V>
                => _inner.GetOrCreateEphemeralTree(name, options);

            public ValueTask<FlowtideDotNet.Storage.IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(
                string name,
                FlowtideDotNet.Storage.Tree.BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : FlowtideDotNet.Storage.Tree.IKeyContainer<K>
                where TValueContainer : FlowtideDotNet.Storage.Tree.IValueContainer<V>
                => _inner.GetOrCreateAppendTree(name, options);

            public ValueTask<FlowtideDotNet.Storage.Queue.IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(
                string name,
                FlowtideDotNet.Storage.Queue.FlowtideQueueOptions<V, TValueContainer> options)
                where TValueContainer : FlowtideDotNet.Storage.Tree.IValueContainer<V>
                => _inner.GetOrCreateQueue(name, options);

            public bool StateExists(string name) => _inner.StateExists(name);

            public IStateManagerClient GetChildManager(string name) => _inner.GetChildManager(name);
        }

        private sealed class ThrowingStateManagerClient : IStateManagerClient
        {
            public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name)
                => throw new InvalidOperationException("Simulated state initialization failure");

            public ValueTask<FlowtideDotNet.Storage.Tree.IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(
                string name,
                FlowtideDotNet.Storage.Tree.BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : FlowtideDotNet.Storage.Tree.IKeyContainer<K>
                where TValueContainer : FlowtideDotNet.Storage.Tree.IValueContainer<V>
                => throw new InvalidOperationException("Simulated state initialization failure");

            public ValueTask<FlowtideDotNet.Storage.IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(
                string name,
                FlowtideDotNet.Storage.Tree.BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : FlowtideDotNet.Storage.Tree.IKeyContainer<K>
                where TValueContainer : FlowtideDotNet.Storage.Tree.IValueContainer<V>
                => throw new InvalidOperationException("Simulated state initialization failure");

            public ValueTask<FlowtideDotNet.Storage.Queue.IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(
                string name,
                FlowtideDotNet.Storage.Queue.FlowtideQueueOptions<V, TValueContainer> options)
                where TValueContainer : FlowtideDotNet.Storage.Tree.IValueContainer<V>
                => throw new InvalidOperationException("Simulated state initialization failure");

            public bool StateExists(string name) => false;

            public IStateManagerClient GetChildManager(string name) => this;
        }

        private static void AddWeight<TKey>(Dictionary<TKey, long> dict, TKey key, long delta) where TKey : notnull
        {
            long next = (dict.TryGetValue(key, out long cur) ? cur : 0) + delta;
            if (next == 0) dict.Remove(key); else dict[key] = next;
        }

        private static void AddExpected(Dictionary<string, long> dict, string key, long delta)
        {
            long next = (dict.TryGetValue(key, out long cur) ? cur : 0) + delta;
            if (next == 0) dict.Remove(key); else dict[key] = next;
        }

        private sealed class FailingTaskScheduler : TaskScheduler
        {
            public volatile bool FailNext;

            protected override IEnumerable<Task>? GetScheduledTasks() => null;

            protected override void QueueTask(Task task)
            {
                if (FailNext)
                {
                    throw new InvalidOperationException("Scheduler rejected task");
                }
                ThreadPool.UnsafeQueueUserWorkItem(static state =>
                {
                    var (scheduler, t) = ((FailingTaskScheduler, Task))state!;
                    scheduler.TryExecuteTask(t);
                }, (this, task));
            }

            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }
    }
}
