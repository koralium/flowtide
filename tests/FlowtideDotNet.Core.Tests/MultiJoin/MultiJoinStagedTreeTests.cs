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
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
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
        private readonly string _directory = $"./data/multiJoinStagedTests/{Guid.NewGuid():N}";
        private readonly List<MultiJoinOperator> _operators = new List<MultiJoinOperator>();
        private FileCachePersistentStorage? _storage;

        protected override StateManagerOptions CreateStateManagerOptions()
        {
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/persistent" });
            return new StateManagerOptions()
            {
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/tmp" }
            };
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

        private async Task<MultiJoinOperator> Start(MergeJoinRelation root)
        {
            var plan = MultiJoinPlanBuilder.Discover(root, 9)!;
            var op = new MultiJoinOperator(plan, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            });
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);
            return op;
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

        private async Task DrainUntilCheckpoint(MultiJoinOperator op, Dictionary<string, long> actual, long checkpointTime)
        {
            var cp = new Checkpoint(checkpointTime - 1, checkpointTime, checkpointTime);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }
            while (true)
            {
                var ev = await _outputBlock.ReceiveAsync();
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

        private async Task<long> ReceiveUntilOutputRows(int expectedMinRows, Dictionary<string, long> actual)
        {
            long received = 0;
            while (received < expectedMinRows)
            {
                var ev = await _outputBlock.ReceiveAsync();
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

            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "a1" }, 1) }, 2));
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "c1" }, 1) }, 2));

            // Wait briefly for batches to land in staged trees (below minSwapBytes, so still buffered)
            await SpinUntil(() => op.HasDeferredRows);

            // Watermark must flush staged rows without a checkpoint
            await SendWatermark(op.Targets[0], "t0", 1);
            await SendWatermark(op.Targets[1], "t1", 1);
            await SendWatermark(op.Targets[2], "t2", 1);

            var actual = new Dictionary<string, long>();
            await ReceiveUntilOutputRows(1, actual);
            Assert.Single(actual);
            Assert.True(actual.ContainsKey("1|a1|1|2|b1|2|c1"));

            // Now stage another set and verify LockingEventPrepare flushes it too
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 10L, "a10" }, 1) }, 2));
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 10L, 20L, "b10" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 20L, "c20" }, 1) }, 2));
            await SpinUntil(() => op.HasDeferredRows);

            var prepare = new LockingEventPrepare(new Checkpoint(1, 2, 1), false);
            foreach (var target in op.Targets)
            {
                await target.SendAsync(prepare);
            }

            await ReceiveUntilOutputRows(1, actual);
            Assert.Equal(2, actual.Count);
            Assert.True(actual.ContainsKey("10|a10|10|20|b10|20|c20"));
        }

        [Fact]
        public async Task StagedRowsAreDroppedByRestoreAndNotReplayed()
        {
            using var _ = WithStagedSettings(stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            var op = await Start(Chain());

            // Stage rows into input 0 without flushing/checkpointing
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 7L, "stale_a" }, 1) }, 2));
            await SpinUntil(() => op.HasDeferredRows);

            // Simulate crash + restore
            await ReinitializeOperator(op);
            Assert.False(op.HasDeferredRows);

            // Send matching rows on inputs 1 and 2; if stale ephemeral staged rows survived restore, they would join!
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

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, 2L, "b1" }, 1) }, 3));
            await op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "c1" }, 1) }, 2));
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "a_iter0" }, 1) }, 2, iteration: 0));
            await SpinUntil(() => op.HasDeferredRows);

            // Non-zero iteration batch on input 0 must flush input 0's staged tree first, then process with iteration preserved
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "a_iter5" }, 1) }, 2, iteration: 5));

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);
            Assert.Equal(2, actual.Count);
            Assert.True(actual.ContainsKey("1|a_iter0|1|2|b1|2|c1"));
            Assert.True(actual.ContainsKey("1|a_iter5|1|2|b1|2|c1"));
        }

        [Fact]
        public void EscalationTriggerActivatesOnHeavyCacheMissesAndLowDensityByteCeiling()
        {
            var allocator = GlobalMemoryManager.Instance;

            // 1. Small in-RAM flush (0 misses, density 10 >= 4) -> never escalates
            var buf = new DeferredInsertBuffer();
            buf.OnBatchApplied(rowCount: 10_000, leafHits: 1_000, cacheMisses: 0);
            Assert.False(buf.ShouldEscalate);

            // 2. Enter buffering (density 2 < 4), then buffered flush with >= 50% cache misses (>= 1000 misses) -> escalates even without 16 MB ceiling
            buf.OnBatchApplied(rowCount: 2_000, leafHits: 1_000, cacheMisses: 0);
            Assert.True(buf.Buffering);
            Assert.False(buf.ShouldEscalate);

            buf.OnBatchApplied(rowCount: 20_000, leafHits: 4_000, cacheMisses: 2_500);
            Assert.True(buf.ShouldEscalate);

            buf.ExitBuffering();
            Assert.False(buf.ShouldEscalate);
            Assert.False(buf.Buffering);

            // 3. Full 16 MB byte-ceiling flush with low density (< 4 rows/leaf), even at 0 cache misses -> escalates
            var cols = new IColumn[] { Column.Create(allocator) };
            var weights = new PrimitiveList<int>(allocator, 100_000);
            var iters = new PrimitiveList<uint>(allocator, 100_000);
            var bigStr = new StringValue(new string('x', 200));
            for (int i = 0; i < 100_000; i++)
            {
                cols[0].Add(bigStr);
                weights.Add(1);
                iters.Add(0);
            }
            var batch = new EventBatchWeighted(weights, iters, new EventBatchData(cols));
            batch.Rent(1);
            try
            {
                Assert.True(buf.Add(batch)); // > 16 MB
                var taken = buf.TakePending(allocator);
                try
                {
                    Assert.True(buf.LastFlushHitByteCeiling);
                    buf.OnBatchApplied(rowCount: 100_000, leafHits: 30_000, cacheMisses: 0);
                    Assert.True(buf.ShouldEscalate);
                }
                finally
                {
                    taken.Return();
                }
            }
            finally
            {
                batch.Return();
            }
        }

        [Fact]
        public async Task DirectInputPreemptsActivelyDrainingStagedInputWithoutDeadlock()
        {
            using var _ = WithStagedSettings(stageEveryBatch: false, minSwapBytes: 1024, drainPages: 1);
            var op = await Start(Chain());

            // Preload B and C on direct path so A's drain produces lots of joined output batches (filling DrainChannel)
            var rowsB = Enumerable.Range(0, 10).SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, (long)k, $"b_{k}_{j}" }, 1))).ToList();
            var rowsC = Enumerable.Range(0, 10).Select(k => (new object?[] { (long)k, $"c_{k}" }, 1)).ToList();
            await op.Targets[1].SendAsync(CreateMessage(rowsB, 3));
            await op.Targets[2].SendAsync(CreateMessage(rowsC, 2));

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);

            // Force ONLY input 0 into Tier 3, keeping inputs 1 and 2 on direct path (Tier 1)
            MultiJoinOperator.StageEveryBatch = false;
            var prevBudget = MultiJoinOperator.RowBudget;
            MultiJoinOperator.RowBudget = 8; // Small output parts to exercise DrainChannel backpressure
            var drainerEntered = new ManualResetEventSlim(false);
            var releaseDrainer = new ManualResetEventSlim(false);
            int hookCalls = 0;
            MultiJoinOperator.JoinHookForTests = () =>
            {
                if (Interlocked.Increment(ref hookCalls) == 1)
                {
                    drainerEntered.Set();
                    releaseDrainer.Wait(TimeSpan.FromSeconds(5));
                }
            };
            try
            {
                // Stage enough data on input 0 to trigger a background drain
                MultiJoinOperator.StageEveryBatch = true;
                var rowsA = Enumerable.Range(0, 200).Select(i => (new object?[] { (long)(i % 10), $"a_{i}_" + new string('x', 40) }, 1)).ToList();
                await op.Targets[0].SendAsync(CreateMessage(rowsA, 2));

                Assert.True(drainerEntered.Wait(TimeSpan.FromSeconds(5)), "Background drainer did not start");

                // Switch off StageEveryBatch so input 2 takes the direct Tier-1 path and must preempt on _l1Lock!
                MultiJoinOperator.StageEveryBatch = false;
                var sendDirect = op.Targets[2].SendAsync(CreateMessage(new[] { (new object?[] { 0L, "c_extra" }, 1) }, 2));
                releaseDrainer.Set();
                await sendDirect;

                await DrainUntilCheckpoint(op, actual, 2);
            }
            finally
            {
                releaseDrainer.Set();
                MultiJoinOperator.JoinHookForTests = null;
                MultiJoinOperator.RowBudget = prevBudget;
            }

            // Expected: 200 A rows * 20 B rows * 1 original C row = 4000, plus 20 A rows (k=0) * 20 B rows * 1 c_extra = 400 -> 4400 distinct joined rows
            Assert.Equal(4400, actual.Count);
            Assert.All(actual.Values, w => Assert.Equal(1L, w));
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

            // Recovery via ReinitializeOperator must abandon cleanly and leave no stale staged rows
            await ReinitializeOperator(op);
            Assert.False(op.HasDeferredRows);
            await op.DisposeAsync();
            await op.DisposeAsync();
            Assert.False(op.HasDeferredRows);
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

        private static async Task SpinUntil(Func<bool> predicate, int timeoutMs = 5000)
        {
            var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
            while (!predicate())
            {
                if (DateTime.UtcNow > deadline)
                {
                    throw new TimeoutException("Timed out waiting for condition.");
                }
                await Task.Delay(5);
            }
        }
    }
}
