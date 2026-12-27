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
using FlowtideDotNet.Base.Engine;
using FlowtideDotNet.Base.Engine.Internal;
using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Core.Tests.Operators;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Linq.Expressions;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.MergeJoin
{
    [Collection("MultiJoinAllocationCollection")]
    public class ColumnBulkMergeJoinStagedTreeTests : OperatorTestBase, IDisposable, IAsyncLifetime
    {
        private readonly BufferBlock<IStreamEvent> _outputBlock = new BufferBlock<IStreamEvent>();
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-mergejoin-staged-tests", Guid.NewGuid().ToString("N"));
        private readonly List<ColumnBulkMergeJoin> _operators = new List<ColumnBulkMergeJoin>();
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

        private static MergeJoinRelation Join(
            JoinType type = JoinType.Inner,
            int leftCols = 2,
            int rightCols = 2,
            List<JoinComparisonType>? comparisonTypes = null,
            int leftKeyIndex = 0,
            int rightKeyOffset = 0,
            FlowtideDotNet.Substrait.Expressions.Expression? postJoinFilter = null)
        {
            return new MergeJoinRelation()
            {
                Type = type,
                Left = Read("left", leftCols),
                Right = Read("right", rightCols),
                LeftKeys = new List<FieldReference>() { Field(leftKeyIndex) },
                RightKeys = new List<FieldReference>() { Field(leftCols + rightKeyOffset) },
                ComparisonTypes = comparisonTypes,
                PostJoinFilter = postJoinFilter
            };
        }

        private async Task<ColumnBulkMergeJoin> Start(
            MergeJoinRelation relation,
            bool buffering = true,
            bool stageEveryBatch = true,
            bool deferEveryBatch = false,
            long maxBytes = 0,
            long minSwapBytes = 2048,
            int drainPages = 2,
            TaskScheduler? scheduler = null,
            TimeProvider? timeProvider = null,
            int maxDegreeOfParallelism = 1,
            Func<ControlTargetLease, TriggerEvent, CancellationToken, Task<bool>>? idleSendFunc = null)
        {
            var options = new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = maxDegreeOfParallelism
            };
            if (scheduler != null)
            {
                options.TaskScheduler = scheduler;
            }
            var op = ColumnBulkMergeJoin.Create(relation, FunctionsRegister, options, timeProvider, idleSendFunc);
            op.StagedTreeBufferingOverride = buffering;
            op.StageEveryBatchForTests = stageEveryBatch;
            op.DeferEveryBatchForTests = deferEveryBatch;
            op.StagedTreeMaxBytesOverride = maxBytes;
            op.StagedTreeMinSwapBytesOverride = minSwapBytes;
            op.StagedTreeDrainPagesOverride = drainPages;
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);
            return op;
        }

        private static async Task StageDirect(ColumnBulkMergeJoin op, int targetId, IReadOnlyList<(object?[] row, int weight)> rows, int columnCount, uint iteration = 0, IMemoryAllocator? allocator = null)
        {
            var message = CreateMessage(rows, columnCount, iteration, allocator);
            try
            {
                await Task.Run(async () =>
                {
                    await foreach (var part in op.OnRecieve(targetId, message.Data, 0))
                    {
                        part.Rent(1);
                        part.Return();
                    }
                }).WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                message.Data.Data.Return();
            }
        }

        private static async Task<Dictionary<string, long>> ReceiveDirect(ColumnBulkMergeJoin op, int targetId, IReadOnlyList<(object?[] row, int weight)> rows, int columnCount, uint iteration = 0)
        {
            var actual = new Dictionary<string, long>();
            var message = CreateMessage(rows, columnCount, iteration);
            try
            {
                await Task.Run(async () =>
                {
                    await foreach (var part in op.OnRecieve(targetId, message.Data, 0))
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
                }).WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                message.Data.Data.Return();
            }
            return actual;
        }

        private static StreamMessage<StreamEventBatch> CreateMessage(IReadOnlyList<(object?[] row, int weight)> rows, int columnCount, uint iteration = 0, IMemoryAllocator? allocator = null)
        {
            allocator ??= GlobalMemoryManager.Instance;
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

        private static string FormatCell(IColumn col, int row, DataValueContainer container)
        {
            col.GetValueAt(row, container, default);
            if (container.IsNull) return "null";
            return container.Type switch
            {
                ArrowTypeId.Int64 => container.AsLong.ToString(),
                ArrowTypeId.Boolean => container.AsBool ? "true" : "false",
                _ => container.AsString.ToString()
            };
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
                    parts[c] = FormatCell(data.Columns[c], r, container);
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

        private static void AccumulateWithIteration(StreamEventBatch batch, Dictionary<(string row, uint iteration), long> actual)
        {
            var data = batch.Data.EventBatchData;
            var weights = batch.Data.Weights;
            var iterations = batch.Data.Iterations;
            var container = new DataValueContainer();
            for (int r = 0; r < batch.Data.Count; r++)
            {
                var parts = new string[data.Columns.Count];
                for (int c = 0; c < data.Columns.Count; c++)
                {
                    parts[c] = FormatCell(data.Columns[c], r, container);
                }
                AddWeight(actual, (string.Join("|", parts), iterations[r]), weights[r]);
            }
        }

        private static void AssertSameWeights<TKey>(Dictionary<TKey, long> expected, Dictionary<TKey, long> actual) where TKey : notnull
        {
            Assert.Equal(expected.Count, actual.Count);
            foreach (var (k, v) in expected)
            {
                Assert.True(actual.TryGetValue(k, out long av), $"Missing expected key: {k}");
                Assert.Equal(v, av);
            }
        }

        private async Task<IStreamEvent> ReceiveOrFail(ColumnBulkMergeJoin op, BufferBlock<IStreamEvent>? output = null, int timeoutSeconds = 30)
        {
            output ??= _outputBlock;
            var receive = output.ReceiveAsync(TimeSpan.FromSeconds(timeoutSeconds));
            if (await Task.WhenAny(receive, op.Completion) != receive)
            {
                await op.Completion;
                throw new InvalidOperationException("Operator completed before producing expected output.");
            }
            return await receive;
        }

        private async Task DrainUntilCheckpoint(ColumnBulkMergeJoin op, Dictionary<string, long> actual, long checkpointId, BufferBlock<IStreamEvent>? output = null)
        {
            var cp = new Checkpoint(checkpointId - 1, checkpointId, checkpointId);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }
            while (true)
            {
                var ev = await ReceiveOrFail(op, output);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        Accumulate(msg.Data, actual);
                    }
                    finally
                    {
                        msg.Data.Data.Return();
                    }
                }
                else if (ev is Checkpoint)
                {
                    break;
                }
            }
        }

        private async Task DrainUntilCheckpointWithIteration(ColumnBulkMergeJoin op, Dictionary<(string row, uint iteration), long> actual, long checkpointId)
        {
            var cp = new Checkpoint(checkpointId - 1, checkpointId, checkpointId);
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(cp);
            }
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        AccumulateWithIteration(msg.Data, actual);
                    }
                    finally
                    {
                        msg.Data.Data.Return();
                    }
                }
                else if (ev is Checkpoint)
                {
                    break;
                }
            }
        }

        private async Task DrainUntilWatermark(ColumnBulkMergeJoin op, Dictionary<string, long> actual, long watermarkValue)
        {
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await op.Targets[i].SendAsync(new Watermark("t" + i, LongWatermarkValue.Create(watermarkValue)));
            }
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        Accumulate(msg.Data, actual);
                    }
                    finally
                    {
                        msg.Data.Data.Return();
                    }
                }
                else if (ev is Watermark)
                {
                    break;
                }
            }
        }

        private async Task InitializeWatermarks(ColumnBulkMergeJoin op)
        {
            for (int i = 0; i < op.Targets.Length; i++)
            {
                await SendWatermarkInitialize(op.Targets[i], new HashSet<string>() { "t" + i });
            }
        }

        private async Task DisposeAndRestart(ColumnBulkMergeJoin op)
        {
            await op.DisposeAsync();
            op.Setup("stream", "1");
            op.CreateBlock();
            op.Link();
            await ReinitializeOperator(op);
        }

        [Theory]
        [InlineData(JoinType.Inner)]
        [InlineData(JoinType.Left)]
        [InlineData(JoinType.Right)]
        [InlineData(JoinType.Outer)]
        [InlineData(JoinType.LeftMark)]
        public async Task StagedBothSidesMatchesExactReferenceForAllJoinTypes(JoinType joinType)
        {
            var op = await Start(Join(joinType), stageEveryBatch: true, minSwapBytes: 512, drainPages: 1);

            var rng = new Random(1337 + (int)joinType);
            var leftRef = new Dictionary<(long k, string v), long>();
            var rightRef = new Dictionary<(long k, string v), long>();
            var actual = new Dictionary<string, long>();

            for (int round = 0; round < 12; round++)
            {
                var leftBatch = new List<(object?[] row, int weight)>();
                var rightBatch = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 40; i++)
                {
                    long k = rng.Next(0, 35);
                    string lv = $"l_{k}_{rng.Next(0, 4)}_" + new string('a', 16);
                    int lw = (round >= 4 && i % 5 == 0 && leftRef.GetValueOrDefault((k, lv)) > 0) ? -1 : 1;
                    leftBatch.Add((new object?[] { k, lv }, lw));
                    AddWeight(leftRef, (k, lv), lw);

                    long rk = rng.Next(0, 35);
                    string rv = $"r_{rk}_{rng.Next(0, 4)}_" + new string('b', 16);
                    int rw = (round >= 4 && i % 6 == 0 && rightRef.GetValueOrDefault((rk, rv)) > 0) ? -1 : 1;
                    rightBatch.Add((new object?[] { rk, rv }, rw));
                    AddWeight(rightRef, (rk, rv), rw);
                }

                await op.Targets[0].SendAsync(CreateMessage(leftBatch, 2));
                await op.Targets[1].SendAsync(CreateMessage(rightBatch, 2));

                if (round % 4 == 3)
                {
                    await DrainUntilCheckpoint(op, actual, (round / 4) + 1);
                }
            }

            await DrainUntilCheckpoint(op, actual, 4);
            Assert.True(op.StagedSwapsCount >= 2, $"Expected staged swaps on both sides, got {op.StagedSwapsCount}");
            Assert.False(op.HasDeferredRows);

            AssertSameWeights(ComputeExpectedJoin(joinType, leftRef, rightRef), actual);
        }

        [Fact]
        public async Task PostJoinFilterAndNonZeroOffsetKeyMatchesExactReference()
        {
            // Left: (payload, join_key, tag); Right: (tag, join_key, payload); join on index 1 vs right offset 1; filter left.tag != right.tag
            var filter = new ScalarFunction()
            {
                ExtensionUrn = FunctionsComparison.Urn,
                ExtensionName = FunctionsComparison.NotEqual,
                Arguments = new List<FlowtideDotNet.Substrait.Expressions.Expression>() { Field(2), Field(3) }
            };
            var op = await Start(
                Join(JoinType.Inner, leftCols: 3, rightCols: 3, leftKeyIndex: 1, rightKeyOffset: 1, postJoinFilter: filter),
                stageEveryBatch: true,
                minSwapBytes: 512,
                drainPages: 1);

            var leftRef = new Dictionary<(string p, long k, long tag), long>();
            var rightRef = new Dictionary<(long tag, long k, string p), long>();
            var rng = new Random(77);

            for (int round = 0; round < 6; round++)
            {
                var lb = new List<(object?[] row, int weight)>();
                var rb = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 30; i++)
                {
                    long k = rng.Next(0, 12);
                    long lt = rng.Next(0, 3);
                    string lp = $"lp_{round}_{i}_" + new string('a', 20);
                    lb.Add((new object?[] { lp, k, lt }, 1));
                    AddWeight(leftRef, (lp, k, lt), 1);

                    long rk = rng.Next(0, 12);
                    long rt = rng.Next(0, 3);
                    string rp = $"rp_{round}_{i}_" + new string('b', 20);
                    rb.Add((new object?[] { rt, rk, rp }, 1));
                    AddWeight(rightRef, (rt, rk, rp), 1);
                }
                await op.Targets[0].SendAsync(CreateMessage(lb, 3));
                await op.Targets[1].SendAsync(CreateMessage(rb, 3));
            }

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);

            var expected = new Dictionary<string, long>();
            foreach (var (lk, lw) in leftRef)
            {
                foreach (var (rk, rw) in rightRef)
                {
                    if (lk.k == rk.k && lk.tag != rk.tag)
                    {
                        AddWeight(expected, $"{lk.p}|{lk.k}|{lk.tag}|{rk.tag}|{rk.k}|{rk.p}", lw * rw);
                    }
                }
            }

            Assert.True(op.StagedSwapsCount >= 2);
            AssertSameWeights(expected, actual);
        }

        [Fact]
        public async Task StagedRangeJoinMatchesExactReference()
        {
            var op = await Start(
                Join(JoinType.Inner, comparisonTypes: new List<JoinComparisonType>() { JoinComparisonType.LessThanOrEqual }),
                stageEveryBatch: true,
                minSwapBytes: 512,
                drainPages: 1);

            var leftRef = new Dictionary<(long k, string v), long>();
            var rightRef = new Dictionary<(long k, string v), long>();
            var actual = new Dictionary<string, long>();
            var rng = new Random(99);

            for (int round = 0; round < 6; round++)
            {
                var leftBatch = new List<(object?[] row, int weight)>();
                var rightBatch = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 30; i++)
                {
                    long lk = rng.Next(0, 20);
                    string lv = $"l_{round}_{i}_" + new string('x', 16);
                    leftBatch.Add((new object?[] { lk, lv }, 1));
                    AddWeight(leftRef, (lk, lv), 1);

                    long rk = rng.Next(0, 20);
                    string rv = $"r_{round}_{i}_" + new string('y', 16);
                    rightBatch.Add((new object?[] { rk, rv }, 1));
                    AddWeight(rightRef, (rk, rv), 1);
                }
                await op.Targets[0].SendAsync(CreateMessage(leftBatch, 2));
                await op.Targets[1].SendAsync(CreateMessage(rightBatch, 2));
            }
            await DrainUntilCheckpoint(op, actual, 1);

            var expected = new Dictionary<string, long>();
            foreach (var (lk, lw) in leftRef)
            {
                foreach (var (rk, rw) in rightRef)
                {
                    if (lk.k <= rk.k)
                    {
                        AddWeight(expected, $"{lk.k}|{lk.v}|{rk.k}|{rk.v}", lw * rw);
                    }
                }
            }

            Assert.True(op.StagedSwapsCount >= 2);
            AssertSameWeights(expected, actual);
        }

        [Fact]
        public async Task StagedDrainDoesNotDoubleCountEventsMetric()
        {
            string uniqueStream = $"mj_metric_{Guid.NewGuid():N}";
            long eventsMetric = 0;
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Name == "flowtide_events" &&
                    instrument.Meter.Name.StartsWith($"flowtide.{uniqueStream}", StringComparison.Ordinal))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
            {
                if (instrument.Name == "flowtide_events" &&
                    instrument.Meter.Name.StartsWith($"flowtide.{uniqueStream}", StringComparison.Ordinal))
                {
                    Volatile.Write(ref eventsMetric, measurement);
                }
            });
            listener.Start();

            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"{_directory}/metric_p" });
            var smOpts = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"{_directory}/metric_t" }
            };
            using var smMeter = new Meter($"sm_{uniqueStream}");
            using var opMeter = new Meter(uniqueStream);
            using var sm = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, smMeter, uniqueStream, GlobalMemoryManager.Instance);
            await sm.InitializeAsync();

            var op = ColumnBulkMergeJoin.Create(Join(JoinType.Inner), FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            });
            op.StagedTreeBufferingOverride = true;
            op.StageEveryBatchForTests = true;
            op.StagedTreeMinSwapBytesOverride = 256;
            op.StagedTreeDrainPagesOverride = 1;
            _operators.Add(op);
            var output = new BufferBlock<IStreamEvent>();
            op.LinkTo(output, new DataflowLinkOptions());
            op.Setup(uniqueStream, "1");
            op.CreateBlock();
            op.Link();
            var metrics = new StreamMetrics(uniqueStream);
            var handler = new VertexHandler(
                uniqueStream,
                "1",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter("1", () => ""),
                sm.GetOrCreateClient("1"),
                NullLoggerFactory.Instance,
                new OperatorMemoryManager(uniqueStream, "op", opMeter, new StreamMemoryManager(uniqueStream)),
                (_, _) => Task.CompletedTask);
            await op.Initialize("1", 0, 0, handler, null);

            var rightRows = Enumerable.Range(0, 10).Select(i => (new object?[] { (long)i, $"r_{i}_" + new string('r', 32) }, 1)).ToList();
            var leftRows = Enumerable.Range(0, 50).Select(i => (new object?[] { (long)(i % 10), $"l_{i}_" + new string('l', 32) }, 1)).ToList();

            await op.Targets[1].SendAsync(CreateMessage(rightRows, 2));
            await op.Targets[0].SendAsync(CreateMessage(leftRows, 2));

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1, output);
            listener.RecordObservableInstruments();

            var expected = new Dictionary<string, long>();
            foreach (var (lk, _) in leftRows)
            {
                long k = (long)lk[0]!;
                AddWeight(expected, $"{k}|{lk[1]}|{k}|r_{k}_" + new string('r', 32), 1);
            }
            AssertSameWeights(expected, actual);
            Assert.True(op.StagedSwapsCount >= 1);
            Assert.Equal(50L, Volatile.Read(ref eventsMetric));
        }

        [Fact]
        public async Task AutoEscalatesFromTier1ToTier2ToTier3AndDeactivatesOnWatermark()
        {
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 1024, drainPages: 2);
                await InitializeWatermarks(op);

                var rightRows = Enumerable.Range(0, 100).Select(k => (new object?[] { (long)k, $"r_{k}" }, 1)).ToList();
                await op.Targets[1].SendAsync(CreateMessage(rightRows, 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                var rng = new Random(42);
                var payload = new string('p', 160);
                var expected = new Dictionary<string, long>();
                bool sawBuffering = false;
                bool sawStagedActive = false;

                for (int round = 0; round < 75; round++)
                {
                    var batch = new List<(object?[] row, int weight)>(400);
                    for (int i = 0; i < 400; i++)
                    {
                        long k = rng.Next(0, 100_000);
                        string v = $"v_{round}_{i}_{payload}";
                        batch.Add((new object?[] { k, v }, 1));
                        if (k < 100)
                        {
                            AddWeight(expected, $"{k}|{v}|{k}|r_{k}", 1);
                        }
                    }
                    await op.Targets[0].SendAsync(CreateMessage(batch, 2));
                    if (op.IsBufferingForTests(0)) sawBuffering = true;
                    if (op.IsStagedActiveForTests(0)) sawStagedActive = true;
                }
                await DrainUntilCheckpoint(op, actual, 2);

                var extra = new List<(object?[] row, int weight)>(200);
                for (int i = 0; i < 200; i++)
                {
                    long k = i % 100;
                    string v = $"extra_{i}_{payload}";
                    extra.Add((new object?[] { k, v }, 1));
                    AddWeight(expected, $"{k}|{v}|{k}|r_{k}", 1);
                }
                await op.Targets[0].SendAsync(CreateMessage(extra, 2));
                await DrainUntilCheckpoint(op, actual, 3);

                Assert.True(sawBuffering || op.IsBufferingForTests(0), "Expected Tier-2 buffering before escalation");
                Assert.True(sawStagedActive || op.IsStagedActiveForTests(0), "Expected Tier-3 staging to activate");
                Assert.True(op.ShouldEscalateForTests(0));
                Assert.True(op.StagedSwapsCount >= 1, $"Expected >= 1 staged swap, got {op.StagedSwapsCount}");

                await DrainUntilWatermark(op, actual, 100);
                Assert.False(op.IsStagedActiveForTests(0));
                Assert.False(op.ShouldEscalateForTests(0));
                Assert.False(op.IsBufferingForTests(0));
                Assert.False(op.HasDeferredRows);

                AssertSameWeights(expected, actual);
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
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 1024, drainPages: 2);
                var payload = new string('s', 160);
                var rng = new Random(7);

                // Seed ~2,000+ leaves on side 0 (keys in [0..240_000]) and ~2,000+ leaves on side 1 (keys in [240_001..480_000])
                // For scatterPrimary=false, aligned side-0 keys in [240_001..480_000] append at side 0's right edge while probing all ~2,000 leaves of side 1
                long nextLeftSeed = 0;
                long nextRightSeed = 240_001;
                for (int round = 0; round < 60; round++)
                {
                    var leftSeed = new List<(object?[] row, int weight)>(400);
                    var rightSeed = new List<(object?[] row, int weight)>(400);
                    for (int i = 0; i < 400; i++)
                    {
                        leftSeed.Add((new object?[] { nextLeftSeed, $"ls_{round}_{i}_{payload}" }, 1));
                        nextLeftSeed += 10;
                        rightSeed.Add((new object?[] { nextRightSeed, $"rs_{round}_{i}_{payload}" }, 1));
                        nextRightSeed += 10;
                    }
                    await op.Targets[0].SendAsync(CreateMessage(leftSeed, 2));
                    await op.Targets[1].SendAsync(CreateMessage(rightSeed, 2));
                }
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                // Send one 400-row scattered trigger on side 0 so BOTH cases enter Tier-2 buffering (wasBuffering=true -> RecordPrimaryFlush executes)
                // without reaching the 1,000-miss floor yet
                var triggerBatch = new List<(object?[] row, int weight)>(400);
                for (int i = 0; i < 400; i++)
                {
                    long k = rng.Next(0, 240_000);
                    triggerBatch.Add((new object?[] { k, $"t_{i}_{payload}" }, 1));
                }
                await op.Targets[0].SendAsync(CreateMessage(triggerBatch, 2));
                await DrainUntilCheckpoint(op, actual, 2);

                Assert.True(op.IsBufferingForTests(0), "Expected side 0 to be in Tier-2 buffering before probe so RecordPrimaryFlush executes");
                Assert.False(op.IsStagedActiveForTests(0), "Escalation must happen during the probe, not during seeding");
                Assert.False(op.ShouldEscalateForTests(0));

                // Send one 4,000-row batch while Tier-2 buffering is active so all 4,000 rows flush in a single ApplyBatch + RecordPrimaryFlush
                long leftMissesBefore = op.PrimaryCacheMissesForTests(0);
                long rightMissesBefore = op.PrimaryCacheMissesForTests(1);
                var probeBatch = new List<(object?[] row, int weight)>(4000);
                long alignedKey = 240_001;
                for (int i = 0; i < 4000; i++)
                {
                    long k;
                    if (scatterPrimary)
                    {
                        k = rng.Next(0, 240_000);
                    }
                    else
                    {
                        k = alignedKey;
                        alignedKey += 60;
                    }
                    probeBatch.Add((new object?[] { k, $"p_{i}_{payload}" }, 1));
                }
                await StageDirect(op, 0, probeBatch, 2);
                await DrainUntilCheckpoint(op, actual, 3);

                long leftMissesDelta = op.PrimaryCacheMissesForTests(0) - leftMissesBefore;
                long rightMissesDelta = op.PrimaryCacheMissesForTests(1) - rightMissesBefore;

                Assert.True(op.ShouldEscalateForTests(0) == scatterPrimary,
                    $"Expected ShouldEscalate={scatterPrimary} (leftMissesDelta={leftMissesDelta}, rightMissesDelta={rightMissesDelta})");
                Assert.True(op.IsStagedActiveForTests(0) == scatterPrimary,
                    $"Expected IsStagedActive={scatterPrimary} (leftMissesDelta={leftMissesDelta}, rightMissesDelta={rightMissesDelta})");
                if (scatterPrimary)
                {
                    Assert.True(leftMissesDelta >= 1500, $"Expected >= 1500 primary misses on scattered probe, got {leftMissesDelta}");
                }
                else
                {
                    Assert.True(rightMissesDelta >= 1500, $"Expected >= 1500 opposite-tree probe misses, got {rightMissesDelta}");
                    Assert.True(leftMissesDelta < 500, $"Expected aligned primary to stay below 500 misses, got {leftMissesDelta}");
                }
            }
            finally
            {
                _cachePageCount = null;
                _pageSizeBytes = null;
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task DisabledStagingDoesNotSampleCacheMissesOnTier2Flush(bool stagedEnabled)
        {
            _pageSizeBytes = 1024;
            try
            {
                var relation = Join(JoinType.Inner);
                var op = new CountingTreeMergeJoin(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
                {
                    BoundedCapacity = 100,
                    MaxDegreeOfParallelism = 1
                })
                {
                    StagedTreeBufferingOverride = stagedEnabled
                };
                _operators.Add(op);
                op.LinkTo(_outputBlock, new DataflowLinkOptions());
                await InitializeOperator(op);

                var pad = new string('p', 120);
                await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                // Seed ~200 leaves on left tree so subsequent scattered inserts enter natural Tier-2 buffering (_leftDefer.Buffering == true)
                var seed = Enumerable.Range(0, 2000).Select(i => (new object?[] { (long)(i * 10), $"seed_{i}_{pad}" }, 1)).ToList();
                await op.Targets[0].SendAsync(CreateMessage(seed, 2));
                await DrainUntilCheckpoint(op, actual, 2);

                var rng = new Random(17);
                for (int r = 0; r < 6 && !op.IsBufferingForTests(0); r++)
                {
                    var trigger = Enumerable.Range(0, 128).Select(i => (new object?[] { (long)rng.Next(0, 20_000), $"trig_{r}_{i}" }, 1)).ToList();
                    await op.Targets[0].SendAsync(CreateMessage(trigger, 2));
                    await DrainUntilCheckpoint(op, actual, 3 + r);
                }
                Assert.True(op.IsBufferingForTests(0), "Expected natural Tier-2 buffering (_leftDefer.Buffering == true)");

                // Flush a buffered Tier-2 batch while _leftDefer.Buffering == true
                var buffered = Enumerable.Range(0, 1000).Select(i => (new object?[] { (long)(i == 0 ? 1 : rng.Next(2, 20_000)), $"buf_{i}" }, 1)).ToList();
                await op.Targets[0].SendAsync(CreateMessage(buffered, 2));
                await DrainUntilCheckpoint(op, actual, 20);

                if (stagedEnabled)
                {
                    Assert.True(op.LeftCacheMissReads >= 2, $"Expected enabled staging to sample CacheMisses on Tier-2 flush, got {op.LeftCacheMissReads}");
                }
                else
                {
                    Assert.Equal(0, op.LeftCacheMissReads);
                    Assert.False(op.ShouldEscalateForTests(0));
                    Assert.False(op.IsStagedActiveForTests(0));
                }
                Assert.True(actual.GetValueOrDefault("1|buf_0|1|r1") == 1L);
            }
            finally
            {
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task Tier2FlushDuringActiveDrainWaitsForMainTreeLock()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 512, drainPages: 64);
            var drainerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseDrainer = new ManualResetEventSlim(false);
            bool drainerReleased = false;
            int drainerCalls = 0;

            try
            {
                var leftPre = Enumerable.Range(0, 10).Select(k => (new object?[] { (long)k, $"lpre_{k}" }, 1)).ToList();
                await op.Targets[0].SendAsync(CreateMessage(leftPre, 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                op.StagedDrainChunkHookForTests = side =>
                {
                    if (side == 1 && Interlocked.Increment(ref drainerCalls) == 1)
                    {
                        drainerEntered.TrySetResult();
                        drainerReleased = releaseDrainer.Wait(TimeSpan.FromSeconds(30));
                    }
                };
                op.L1LockContendedHookForTests = () => releaseDrainer.Set();

                // Side 1 drains and parks inside _l1Lock
                op.StageEveryBatchForTests = true;
                var rightStaged = Enumerable.Range(0, 40).Select(i => (new object?[] { (long)(i % 10), $"r_{i}_" + new string('r', 32) }, 1)).ToList();
                await StageDirect(op, 1, rightStaged, 2);
                await drainerEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(op.IsStagedDrainingForTests(1));

                // Side 0 hits Tier-2 flush cap while side 1 holds _l1Lock
                op.StageEveryBatchForTests = false;
                op.DeferEveryBatchForTests = true;
                var leftDeferred = Enumerable.Range(0, 1000).Select(i => (new object?[] { (long)(i % 10), $"ld_{i}" }, 1)).ToList();
                var flushed = await ReceiveDirect(op, 0, leftDeferred, 2);
                foreach (var (k, v) in flushed) AddWeight(actual, k, v);
                op.DeferEveryBatchForTests = false;

                await DrainUntilCheckpoint(op, actual, 2);

                Assert.True(drainerReleased, "Drainer gate timed out instead of being released by lock contention");
                Assert.True(op.L1LockContentionsForTests >= 1, "The Tier-2 flush never contended on the main-tree lock held by the drainer");

                var expected = new Dictionary<string, long>();
                foreach (var (rk, _) in rightStaged)
                {
                    foreach (var (lk, _) in leftPre.Concat(leftDeferred))
                    {
                        if ((long)lk[0]! == (long)rk[0]!)
                        {
                            AddWeight(expected, $"{lk[0]}|{lk[1]}|{rk[0]}|{rk[1]}", 1);
                        }
                    }
                }
                AssertSameWeights(expected, actual);
                Assert.False(op.HasDeferredRows);
            }
            finally
            {
                releaseDrainer.Set();
            }
        }

        [Fact]
        public async Task NonZeroIterationWithNoStagedDataFlushesOtherSidesPendingTierTwoRows()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, deferEveryBatch: true, minSwapBytes: 1024 * 1024);

            await StageDirect(op, 1, new[] { (new object?[] { 1L, "r_pending" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);
            Assert.False(op.IsStagedDrainingForTests(1));

            op.DeferEveryBatchForTests = false;
            op.StageEveryBatchForTests = true;
            var trigger = CreateMessage(new[] { (new object?[] { 1L, "l_iter5" }, 1) }, 2, iteration: 5);
            var actual = new Dictionary<(string row, uint iteration), long>();
            try
            {
                await Task.Run(async () =>
                {
                    await foreach (var part in op.OnRecieve(0, trigger.Data, 0))
                    {
                        part.Rent(1);
                        try
                        {
                            AccumulateWithIteration(part, actual);
                        }
                        finally
                        {
                            part.Return();
                        }
                    }
                }).WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                trigger.Data.Data.Return();
            }

            Assert.Single(actual);
            Assert.Equal(1L, actual.GetValueOrDefault(("1|l_iter5|1|r_pending", 5u)));
            Assert.False(op.HasDeferredRows);
        }

        [Theory]
        [InlineData("OnRecieveLeft")]
        [InlineData("OnRecieveRight")]
        public void DirectReceiveIteratorMaintainsBaselineAllocationSize(string methodName)
        {
            var owner = RuntimeHelpers.GetUninitializedObject(typeof(ColumnBulkMergeJoin));
            var method = typeof(ColumnBulkMergeJoin).GetMethod(methodName, BindingFlags.Instance | BindingFlags.NonPublic);
            Assert.NotNull(method);
            var call = method!.CreateDelegate<Func<StreamEventBatch, long, IAsyncEnumerable<StreamEventBatch>>>(owner);
            for (int i = 0; i < 1000; i++)
            {
                GC.KeepAlive(call(null!, 0));
            }
            long start = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < 10_000; i++)
            {
                GC.KeepAlive(call(null!, 0));
            }
            long bytesPerCall = (GC.GetAllocatedBytesForCurrentThread() - start) / 10_000;
#if DEBUG
            const long baselineMaxBytes = 400;
#else
            const long baselineMaxBytes = 232;
#endif
            Assert.True(bytesPerCall <= baselineMaxBytes, $"{methodName} allocated {bytesPerCall} B/call (baseline <= {baselineMaxBytes} B/call)");
        }

        [Fact]
        public void DisableSwitchConstantIsWiredToStagedDefaults()
        {
            Assert.Equal("FlowtideDotNet.DisableMergeJoinStagedTree", ColumnBulkMergeJoin.DisableStagedTreeSwitchName);
            Assert.Equal(ColumnBulkMergeJoin.DisableStagedTreeSwitchName, ColumnBulkMergeJoin.StagedDefaults.DisableSwitchName);
        }

        [Fact]
        public async Task NonZeroIterationOnStagedSideWithNothingStagedKeepsIteration()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 1024 * 1024);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            var actual = new Dictionary<(string row, uint iteration), long>();
            await DrainUntilCheckpointWithIteration(op, actual, 1);
            Assert.False(op.HasDeferredRows);

            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "l_iter5" }, 1) }, 2, iteration: 5));
            await DrainUntilCheckpointWithIteration(op, actual, 2);

            Assert.Single(actual);
            Assert.Equal(1L, actual.GetValueOrDefault(("1|l_iter5|1|r1", 5u)));
        }

        [Fact]
        public async Task DirectInputPreemptsActivelyDrainingStagedInputWithoutDeadlock()
        {
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 512, drainPages: 64);
                var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();

                var rPad = new string('r', 90);
                var rightRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, $"r_{k}_{j}_{rPad}" }, 1)))
                    .ToList();
                await op.Targets[1].SendAsync(CreateMessage(rightRows, 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                op.StageEveryBatchForTests = true;
                var leftRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 10).Select(i => (new object?[] { (long)k, $"l_{k}_{i}" }, 1)))
                    .ToList();
                await StageDirect(op, 0, leftRows, 2);
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));

                op.StageEveryBatchForTests = false;
                var directRight = await ReceiveDirect(op, 1, new[] { (new object?[] { 0L, "r_direct" }, 1) }, 2);
                foreach (var (k, v) in directRight) AddWeight(actual, k, v);

                await DrainUntilCheckpoint(op, actual, 2);

                Assert.True(op.ChannelWritesBlockedForTests >= 1, "Expected channel saturation backpressure");
                Assert.True(op.L1LockContentionsForTests >= 1, "Expected direct input to contend on _l1Lock");
                Assert.True(op.L1LockAvailableForTests);
                var expected = new Dictionary<string, long>(100 * 10 * 20 + 10);
                for (int k = 0; k < 100; k++)
                {
                    for (int i = 0; i < 10; i++)
                    {
                        for (int j = 0; j < 20; j++)
                        {
                            expected[$"{k}|l_{k}_{i}|{k}|r_{k}_{j}_{rPad}"] = 1L;
                        }
                    }
                }
                for (int i = 0; i < 10; i++)
                {
                    expected[$"0|l_0_{i}|0|r_direct"] = 1L;
                }
                AssertSameWeights(expected, actual);
            }
            finally
            {
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task EarlyConsumerStopDuringAcquireL1LockAndDrainReleasesLockPermit()
        {
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 512, drainPages: 64);
                var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();

                var rPad = new string('r', 90);
                var rightRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, $"r_{k}_{j}_{rPad}" }, 1)))
                    .ToList();
                await op.Targets[1].SendAsync(CreateMessage(rightRows, 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                op.StageEveryBatchForTests = true;
                var leftRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 10).Select(i => (new object?[] { (long)k, $"l_{k}_{i}" }, 1)))
                    .ToList();
                await StageDirect(op, 0, leftRows, 2);
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Submit zero-iteration direct input on side 1 to enter ProcessWithL1Lock -> AcquireL1LockAndDrain, then break on first pumped batch
                op.StageEveryBatchForTests = false;
                var msg = CreateMessage(new[] { (new object?[] { 0L, "r_direct" }, 1) }, 2, iteration: 0);
                bool sawPumped = false;
                try
                {
                    await Task.Run(async () =>
                    {
                        await foreach (var part in op.OnRecieve(1, msg.Data, 0))
                        {
                            part.Rent(1);
                            part.Return();
                            sawPumped = true;
                            break;
                        }
                    }).WaitAsync(TimeSpan.FromSeconds(30));
                }
                finally
                {
                    msg.Data.Data.Return();
                }

                Assert.True(sawPumped, "Expected AcquireL1LockAndDrain to yield pumped drainer output before break");
                Assert.True(op.L1LockContentionsForTests >= 1);

                // Drain remaining outputs via flush; _l1Lock must have exactly one permit available afterward,
                // and checkpointing must fail closed because the early-stopped direct message was not applied.
                var flushMethod = typeof(ColumnBulkMergeJoin).GetMethod("OnCheckpointFlush", BindingFlags.Instance | BindingFlags.NonPublic)!;
                await foreach (var part in (IAsyncEnumerable<StreamEventBatch>)flushMethod.Invoke(op, null)!)
                {
                    part.Rent(1);
                    part.Return();
                }
                Assert.True(op.L1LockAvailableForTests);
                Assert.False(op.HasDeferredRows);
                var abortEx = await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
                Assert.Contains("aborted", abortEx.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task PositiveStagedTreeMaxBytesAppliesBackpressureAndPumpsOutput()
        {
            _pageSizeBytes = 1024;
            using var releaseDrain1 = new ManualResetEventSlim(false);
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, maxBytes: 1024, minSwapBytes: 512, drainPages: 64);
                var drain1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                bool drain1Released = false;
                int drainCalls = 0;

                await op.Targets[1].SendAsync(CreateMessage(Enumerable.Range(0, 10).Select(k => (new object?[] { (long)k, $"r_{k}" }, 1)).ToList(), 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                op.StagedDrainChunkHookForTests = side =>
                {
                    if (side == 0 && Interlocked.Increment(ref drainCalls) == 1)
                    {
                        drain1Entered.TrySetResult();
                        drain1Released = releaseDrain1.Wait(TimeSpan.FromSeconds(30));
                    }
                };
                var backpressureWaiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.WaitDrainChannelHookForTests = () => backpressureWaiting.TrySetResult();

                op.StageEveryBatchForTests = true;
                var firstBatch = Enumerable.Range(0, 30).Select(i => (new object?[] { (long)(i % 10), $"l1_{i}_" + new string('a', 40) }, 1)).ToList();
                await StageDirect(op, 0, firstBatch, 2);
                await drain1Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(op.IsStagedDrainingForTests(0));

                // Second batch exceeds maxBytes=1024 while drain 1 is still active -> StageBatch must wait in FinishStagedDrain(0)
                var secondBatch = Enumerable.Range(0, 40).Select(i => (new object?[] { (long)(i % 10), $"l2_{i}_" + new string('b', 40) }, 1)).ToList();
                var stage2Task = ReceiveDirect(op, 0, secondBatch, 2);

                await backpressureWaiting.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(stage2Task.IsCompleted, "StageBatch should block waiting on drain 1 while activeBytes >= StagedTreeMaxBytes");
                Assert.True(op.FinishStagedDrainEntriesForTests >= 1);

                releaseDrain1.Set();
                var pumped = await stage2Task.WaitAsync(TimeSpan.FromSeconds(15));
                foreach (var (k, v) in pumped) AddWeight(actual, k, v);

                await DrainUntilCheckpoint(op, actual, 2);

                Assert.True(drain1Released, "Drain 1 gate timed out instead of being explicitly released");

                Assert.True(op.StagedSwapsCount >= 2, $"Expected >= 2 swaps under maxBytes backpressure, got {op.StagedSwapsCount}");
                var expected = new Dictionary<string, long>();
                foreach (var (lk, _) in firstBatch.Concat(secondBatch))
                {
                    long k = (long)lk[0]!;
                    AddWeight(expected, $"{k}|{lk[1]}|{k}|r_{k}", 1);
                }
                AssertSameWeights(expected, actual);
                Assert.False(op.HasDeferredRows);
            }
            finally
            {
                releaseDrain1.Set();
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task ConcurrentBothSideDrainsPumpBothChannelsWithoutDuplicateWaiters()
        {
            _pageSizeBytes = 1024;
            using var releaseChunk1 = new ManualResetEventSlim(false);
            using var releaseChunk2 = new ManualResetEventSlim(false);
            using var releaseSide1 = new ManualResetEventSlim(false);
            bool chunk1Released = false;
            bool chunk2Released = false;
            bool side1Released = false;
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 512, drainPages: 1);
                var side0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int hookCalls = 0;
                int side1HookCalls = 0;

                await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "l_pre" }, 1) }, 2));
                await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r_pre" }, 1) }, 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                op.StagedDrainChunkHookForTests = side =>
                {
                    if (side == 0)
                    {
                        int call = Interlocked.Increment(ref hookCalls);
                        if (call == 1)
                        {
                            side0Entered.TrySetResult();
                            chunk1Released = releaseChunk1.Wait(TimeSpan.FromSeconds(30));
                        }
                        else if (call == 2)
                        {
                            chunk2Released = releaseChunk2.Wait(TimeSpan.FromSeconds(30));
                        }
                    }
                    else if (Interlocked.Increment(ref side1HookCalls) == 1)
                    {
                        // Side 1 writes nothing until the second wait, so its first PendingWaitToRead is still pending and gets reused
                        side1Released = releaseSide1.Wait(TimeSpan.FromSeconds(30));
                    }
                };
                int waitCalls = 0;
                op.WaitDrainChannelHookForTests = () =>
                {
                    int w = Interlocked.Increment(ref waitCalls);
                    if (w == 1)
                    {
                        releaseChunk1.Set();
                    }
                    if (w >= 2)
                    {
                        releaseSide1.Set();
                        if (op.StagedChannelWaitReusesForTests >= 1)
                        {
                            releaseChunk2.Set();
                        }
                    }
                };

                op.StageEveryBatchForTests = true;
                var leftRows = Enumerable.Range(0, 60).Select(i => (new object?[] { 1L, $"l_{i}_" + new string('a', 90) }, 1)).ToList();
                await StageDirect(op, 0, leftRows, 2);
                await side0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var rightRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 2L, $"r_{i}_" + new string('b', 90) }, 1)).ToList();
                await StageDirect(op, 1, rightRows, 2);
                Assert.True(op.IsStagedDrainingForTests(0));
                Assert.True(op.IsStagedDrainingForTests(1));

                await DrainUntilCheckpoint(op, actual, 2);

                Assert.True(chunk1Released, "Chunk 1 gate timed out instead of being explicitly released");
                Assert.True(side1Released, "Side 1 gate timed out instead of being explicitly released at the second wait");
                Assert.True(chunk2Released, "Chunk 2 gate timed out instead of being explicitly released after PendingWaitToRead reuse");
                var expected = new Dictionary<string, long>();
                foreach (var (lk, _) in leftRows) AddWeight(expected, $"1|{lk[1]}|1|r_pre", 1);
                foreach (var (rk, _) in rightRows) AddWeight(expected, $"2|l_pre|2|{rk[1]}", 1);
                AssertSameWeights(expected, actual);
                Assert.True(op.StagedChannelWaitReusesForTests >= 1, "Expected PendingWaitToRead reuse across wait cycles");
                Assert.False(op.HasDeferredRows);
            }
            finally
            {
                releaseChunk1.Set();
                releaseChunk2.Set();
                releaseSide1.Set();
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task EarlyConsumerStopDuringFullDrainChannelDoesNotHangOrLeakLock()
        {
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 512, drainPages: 64);
                var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();

                var rPad = new string('r', 90);
                var rightRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, $"r_{k}_{j}_{rPad}" }, 1)))
                    .ToList();
                await op.Targets[1].SendAsync(CreateMessage(rightRows, 2));
                var init = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, init, 1);

                op.StageEveryBatchForTests = true;
                var leftRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 10).Select(i => (new object?[] { (long)k, $"l_{k}_{i}" }, 1)))
                    .ToList();
                await StageDirect(op, 0, leftRows, 2);
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var trigger = CreateMessage(new[] { (new object?[] { 0L, "t" }, 1) }, 2, iteration: 1);
                bool brokeEarly = false;
                try
                {
                    await Task.Run(async () =>
                    {
                        await foreach (var part in op.OnRecieve(0, trigger.Data, 0))
                        {
                            part.Rent(1);
                            part.Return();
                            brokeEarly = true;
                            break;
                        }
                    }).WaitAsync(TimeSpan.FromSeconds(30));
                }
                finally
                {
                    trigger.Data.Data.Return();
                }

                Assert.True(brokeEarly);
                Assert.True(op.ChannelWritesBlockedForTests >= 1);
                Assert.True(op.FinishStagedDrainEntriesForTests >= 1);
                Assert.True(op.L1LockAvailableForTests, "Expected _l1Lock to be released after early consumer stop");
                Assert.False(op.IsStagedDrainingForTests(0));
            }
            finally
            {
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task EarlyConsumerStopOnOneSideDoesNotCancelSiblingDrainer()
        {
            _pageSizeBytes = 1024;
            using var releaseSide0 = new ManualResetEventSlim(false);
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 512, drainPages: 64);
                var side0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                bool side0Released = false;
                int hookCalls = 0;

                var rPad = new string('r', 90);
                var rightPre = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, $"r0_{k}_{j}_{rPad}" }, 1)))
                    .ToList();
                await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 200L, "l_pre" }, 1) }, 2));
                await op.Targets[1].SendAsync(CreateMessage(rightPre, 2));
                var init = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, init, 1);

                op.StagedDrainChunkHookForTests = side =>
                {
                    if (side == 0 && Interlocked.Increment(ref hookCalls) == 1)
                    {
                        side0Entered.TrySetResult();
                        side0Released = releaseSide0.Wait(TimeSpan.FromSeconds(30));
                    }
                };
                op.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();

                op.StageEveryBatchForTests = true;
                var leftRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 10).Select(i => (new object?[] { (long)k, $"l_{k}_{i}" }, 1)))
                    .ToList();
                await StageDirect(op, 0, leftRows, 2);
                await side0Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var rightStaged = Enumerable.Range(0, 20).Select(i => (new object?[] { 200L, $"r2_{i}_" + new string('y', 40) }, 1)).ToList();
                await StageDirect(op, 1, rightStaged, 2);
                Assert.True(op.IsStagedDrainingForTests(0));
                Assert.True(op.IsStagedDrainingForTests(1));

                releaseSide0.Set();
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(op.IsStagedDrainingForTests(0));
                Assert.True(op.IsStagedDrainingForTests(1));

                var trigger = CreateMessage(new[] { (new object?[] { 0L, "t" }, 1) }, 2, iteration: 1);
                var firstPart = new Dictionary<string, long>();
                try
                {
                    await Task.Run(async () =>
                    {
                        await foreach (var part in op.OnRecieve(0, trigger.Data, 0))
                        {
                            part.Rent(1);
                            try
                            {
                                Accumulate(part, firstPart);
                            }
                            finally
                            {
                                part.Return();
                            }
                            break;
                        }
                    }).WaitAsync(TimeSpan.FromSeconds(30));
                }
                finally
                {
                    trigger.Data.Data.Return();
                }

                Assert.True(side0Released, "Side 0 gate timed out instead of being explicitly released");
                Assert.Equal(1, op.FinishStagedDrainEntriesForTests);
                Assert.NotEmpty(firstPart);
                Assert.All(firstPart.Keys, k =>
                {
                    Assert.Contains("|l_", k);
                    Assert.DoesNotContain("|r2_", k);
                });
                Assert.False(op.IsStagedDrainingForTests(0));

                var side1Final = await ReceiveDirect(op, 1, new[] { (new object?[] { 200L, "r2_done" }, 1) }, 2, iteration: 1);
                Assert.Equal(21, side1Final.Count);
                for (int i = 0; i < 20; i++)
                {
                    Assert.Equal(1L, side1Final[$"200|l_pre|200|r2_{i}_" + new string('y', 40)]);
                }
                Assert.Equal(1L, side1Final["200|l_pre|200|r2_done"]);
            }
            finally
            {
                releaseSide0.Set();
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task EarlyConsumerStopClearsDrainingIndexAndBlocksCheckpointUntilRestore()
        {
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 512, drainPages: 64);
                var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();

                var rPad = new string('r', 90);
                var rightRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, $"r_{k}_{j}_{rPad}" }, 1)))
                    .ToList();
                await op.Targets[1].SendAsync(CreateMessage(rightRows, 2));
                var actual = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, actual, 1);

                op.StageEveryBatchForTests = true;
                var leftRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 10).Select(i => (new object?[] { (long)k, $"l_{k}_{i}" }, 1)))
                    .ToList();
                await StageDirect(op, 0, leftRows, 2);
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var trigger = CreateMessage(new[] { (new object?[] { 0L, "t" }, 1) }, 2, iteration: 1);
                try
                {
                    await Task.Run(async () =>
                    {
                        await foreach (var part in op.OnRecieve(0, trigger.Data, 0))
                        {
                            part.Rent(1);
                            part.Return();
                            break;
                        }
                    }).WaitAsync(TimeSpan.FromSeconds(30));
                }
                finally
                {
                    trigger.Data.Data.Return();
                }

                // After FinishStagedDrain(0) exits on early stop, DrainingIndex is cleared AND checkpointing is blocked until restore
                Assert.False(op.IsStagedDrainingForTests(0));
                Assert.False(op.HasDeferredRows);
                await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());

                // Restore clears the aborted latch so subsequent batches checkpoint cleanly
                await DisposeAndRestart(op);
                await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 0L, "l_after_restore" }, 1) }, 2));
                var afterRestore = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, afterRestore, 2);
                Assert.Equal(20, afterRestore.Count);
                Assert.All(afterRestore.Values, w => Assert.Equal(1L, w));
            }
            finally
            {
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task DisposeAsyncDuringFullChannelDrainCompletesCleanlyWithoutDeadlock()
        {
            _pageSizeBytes = 1024;
            try
            {
                var op = await Start(Join(JoinType.Inner), stageEveryBatch: false, minSwapBytes: 512, drainPages: 1);
                var channelSaturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int chunkCalls = 0;
                op.StagedDrainChunkHookForTests = _ => Interlocked.Increment(ref chunkCalls);
                op.ChannelWriteBlockedHookForTests = () => channelSaturated.TrySetResult();

                var rPad = new string('r', 90);
                var rightRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 20).Select(j => (new object?[] { (long)k, $"r_{k}_{j}_{rPad}" }, 1)))
                    .ToList();
                await op.Targets[1].SendAsync(CreateMessage(rightRows, 2));
                var init = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op, init, 1);

                op.StageEveryBatchForTests = true;
                var lPad = new string('l', 50);
                var leftRows = Enumerable.Range(0, 100)
                    .SelectMany(k => Enumerable.Range(0, 10).Select(i => (new object?[] { (long)k, $"l_{k}_{i}_{lPad}" }, 1)))
                    .ToList();
                await StageDirect(op, 0, leftRows, 2);
                await channelSaturated.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(op.IsStagedDrainingForTests(0));
                int callsBeforeDispose = Volatile.Read(ref chunkCalls);

                await op.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
                int callsAtDispose = Volatile.Read(ref chunkCalls);
                Assert.True(callsAtDispose >= 1);
                // 1,000 ~60 B rows split across 1 KB pages produce ~65+ chunks; cancellation must abort near the saturated chunk rather than draining to completion
                Assert.True(callsAtDispose <= callsBeforeDispose + 2,
                    $"DisposeAsync drained from {callsBeforeDispose} to {callsAtDispose} chunks instead of cancelling the blocked drainer promptly");
                Assert.False(op.IsStagedDrainingForTests(0));
                Assert.False(op.HasDeferredRows);
                Assert.False(op.L1LockAvailableForTests);
                Assert.Equal(callsAtDispose, Volatile.Read(ref chunkCalls));
            }
            finally
            {
                _pageSizeBytes = null;
            }
        }

        [Fact]
        public async Task PostConditionExceptionInsideLeafWriteLockDoesNotDeadlockSiblingOrTeardown()
        {
            const string throwUri = "extension:test:throw_post_filter";
            const string throwName = "always_throw";
            FunctionsRegister.RegisterColumnScalarFunction(throwUri, throwName, (_, _, _, _) =>
            {
                var ctor = typeof(InvalidOperationException).GetConstructor(new[] { typeof(string) })!;
                return System.Linq.Expressions.Expression.Block(
                    System.Linq.Expressions.Expression.Throw(System.Linq.Expressions.Expression.New(ctor, System.Linq.Expressions.Expression.Constant("Post-condition threw inside leaf lock"))),
                    System.Linq.Expressions.Expression.Constant(false));
            });

            var throwingFilter = new ScalarFunction()
            {
                ExtensionUrn = throwUri,
                ExtensionName = throwName,
                Arguments = new List<FlowtideDotNet.Substrait.Expressions.Expression>()
            };

            var op = await Start(Join(JoinType.Inner, postJoinFilter: throwingFilter), stageEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            // Stage both sides on the same key 1; side 0 throws inside leafNode.EnterWriteLock() via _postCondition
            op.StageEveryBatchForTests = true;
            var leftRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"l_{i}_" + new string('a', 32) }, 1)).ToList();
            var rightRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"r_{i}_" + new string('b', 32) }, 1)).ToList();
            await op.Targets[0].SendAsync(CreateMessage(leftRows, 2));
            await op.Targets[1].SendAsync(CreateMessage(rightRows, 2));

            var cp = new Checkpoint(1, 2, 2);
            await op.Targets[0].SendAsync(cp);
            await op.Targets[1].SendAsync(cp);

            var error = await Assert.ThrowsAnyAsync<Exception>(() => op.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Contains("Post-condition threw inside leaf lock", error.ToString());

            // Deterministic non-reentrant Monitor check on a brand-new Thread: leaf write lock MUST have been released by try/finally
            var rightTree = (IBPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>)
                typeof(ColumnBulkMergeJoin).GetField("_rightTree", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(op)!;
            var leafLockAcquiredOnFreshThread = new ManualResetEventSlim(false);
            var probeFinished = new ManualResetEventSlim(false);
            Exception? threadError = null;
            var probeThread = new Thread(() =>
            {
                try
                {
                    using var iter = rightTree.CreateIterator();
                    iter.SeekFirst().AsTask().GetAwaiter().GetResult();
                    var enumerator = iter.GetAsyncEnumerator();
                    try
                    {
                        if (enumerator.MoveNextAsync().AsTask().GetAwaiter().GetResult())
                        {
                            var page = enumerator.Current;
                            page.EnterWriteLock();
                            try
                            {
                                leafLockAcquiredOnFreshThread.Set();
                            }
                            finally
                            {
                                page.ExitWriteLock();
                            }
                        }
                    }
                    finally
                    {
                        enumerator.DisposeAsync().AsTask().GetAwaiter().GetResult();
                    }
                }
                catch (Exception ex)
                {
                    threadError = ex;
                }
                finally
                {
                    probeFinished.Set();
                }
            })
            {
                IsBackground = true
            };
            probeThread.Start();
            Assert.True(probeFinished.Wait(TimeSpan.FromSeconds(5)), "Right leaf write lock remained orphaned after post-condition exception");
            Assert.Null(threadError);
            Assert.True(leafLockAcquiredOnFreshThread.IsSet, "Expected fresh thread to acquire and release right leaf write lock");

            // Teardown must complete promptly and clear column scratch lists without rooting undisposed columns
            await op.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
            var rightScratch = (List<Column>)typeof(ColumnBulkMergeJoin).GetField("_rightColumnScratch", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(op)!;
            var leftScratch = (List<Column>)typeof(ColumnBulkMergeJoin).GetField("_leftColumnScratch", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(op)!;
            Assert.Empty(rightScratch);
            Assert.Empty(leftScratch);
        }

        [Fact]
        public async Task ConcurrentDrainerFaultOnSecondSideSurfacesWithoutUnobservedTaskException()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 512, drainPages: 1);

            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "l_init" }, 1) }, 2));
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r_init" }, 1) }, 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            var unobserved = new List<Exception>();
            EventHandler<UnobservedTaskExceptionEventArgs> onUnobserved = (_, e) =>
            {
                if (e.Exception.ToString().Contains("Second side drainer failed", StringComparison.Ordinal))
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
            bool firstReleased = false;
            int hookCalls = 0;
            op.StagedDrainChunkHookForTests = side =>
            {
                int call = Interlocked.Increment(ref hookCalls);
                if (side == 0 && call == 1)
                {
                    firstEntered.TrySetResult();
                    firstReleased = releaseFirst.Wait(TimeSpan.FromSeconds(30));
                }
                else if (side == 1)
                {
                    throw new InvalidOperationException("Second side drainer failed");
                }
            };
            int faultWaitCalls = 0;
            op.WaitDrainChannelHookForTests = () =>
            {
                if (Interlocked.Increment(ref faultWaitCalls) == 1)
                {
                    releaseFirst.Set();
                }
            };

            try
            {
                var leftRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"l_{i}_" + new string('a', 48) }, 1)).ToList();
                await StageDirect(op, 0, leftRows, 2);
                await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var rightRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"r_{i}_" + new string('b', 48) }, 1)).ToList();
                await StageDirect(op, 1, rightRows, 2);

                var cp = new Checkpoint(1, 2, 2);
                for (int i = 0; i < op.Targets.Length; i++)
                {
                    await op.Targets[i].SendAsync(cp);
                }

                var error = await Assert.ThrowsAnyAsync<Exception>(() => op.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Contains("Second side drainer failed", error.ToString());
                Assert.True(firstReleased, "First drainer gate timed out instead of being explicitly released");
            }
            finally
            {
                releaseFirst.Set();
                await op.DisposeAsync();
                GC.Collect();
                GC.WaitForPendingFinalizers();
                GC.Collect();
                TaskScheduler.UnobservedTaskException -= onUnobserved;
            }

            Assert.Empty(unobserved);
        }

        [Fact]
        public async Task RealStateManagerRestoreRollsBackMidDrainOuterJoinMutations()
        {
            string stateDir = Path.Combine(_directory, "reservoir_restore_state");
            string tmpDir = Path.Combine(_directory, "reservoir_restore_tmp");
            string streamName = $"mj_restore_{Guid.NewGuid():N}";
            Directory.CreateDirectory(stateDir);
            Directory.CreateDirectory(tmpDir);

            using var reservoir = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(stateDir)
            });

            var smOpts = new StateManagerOptions()
            {
                PersistentStorage = reservoir,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = tmpDir },
                DefaultBPlusTreePageSizeBytes = 1024
            };

            // Generation 1: commit right row (k=1, "r1") via Right join, then inject chunk-2 fault AFTER chunk 1 mutates _rightTree joinWeight
            var op1 = ColumnBulkMergeJoin.Create(Join(JoinType.Right), FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            });
            op1.StagedTreeBufferingOverride = true;
            op1.StageEveryBatchForTests = true;
            op1.StagedTreeMinSwapBytesOverride = 512;
            op1.StagedTreeDrainPagesOverride = 1;
            var out1 = new BufferBlock<IStreamEvent>();
            op1.LinkTo(out1, new DataflowLinkOptions());

            using (var smMeter1 = new Meter($"sm1_{streamName}"))
            using (var opMeter1 = new Meter($"op1_{streamName}"))
            using (var sm1 = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, smMeter1, streamName, GlobalMemoryManager.Instance))
            {
                await sm1.InitializeAsync();
                op1.Setup(streamName, "1");
                op1.CreateBlock();
                op1.Link();
                var metrics1 = new StreamMetrics(streamName);
                var handler1 = new VertexHandler(
                    streamName,
                    "1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    metrics1.GetOrCreateVertexMeter("1", () => ""),
                    sm1.GetOrCreateClient("1"),
                    NullLoggerFactory.Instance,
                    new OperatorMemoryManager(streamName, "op", opMeter1, new StreamMemoryManager(streamName)),
                    (_, _) => Task.CompletedTask);
                await op1.Initialize("1", 0, 0, handler1, null);

                // Preload right row k=1 and save a real durable checkpoint to ReservoirPersistentStorage
                await op1.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
                var gen1Out = new Dictionary<string, long>();
                await DrainUntilCheckpoint(op1, gen1Out, 1, out1);
                await sm1.CheckpointAsync();
                Assert.Single(gen1Out);
                Assert.Equal(1L, gen1Out["null|null|1|r1"]);

                // Stage >= 2 pages of left rows (k=1 matches r1 on chunk 1, mutating r1's joinWeight in memory, then chunk 2 faults!)
                int chunkNum = 0;
                op1.StagedDrainChunkHookForTests = side =>
                {
                    if (side == 0 && Interlocked.Increment(ref chunkNum) == 2)
                    {
                        throw new InvalidOperationException("Mid-drain chunk 2 fault");
                    }
                };
                var leftRows = Enumerable.Range(0, 50).Select(i => (new object?[] { 1L, $"l_abort_{i}_" + new string('x', 80) }, 1)).ToList();
                await op1.Targets[0].SendAsync(CreateMessage(leftRows, 2));
                var cp2 = new Checkpoint(1, 2, 2);
                await op1.Targets[0].SendAsync(cp2);
                await op1.Targets[1].SendAsync(cp2);

                var err = await Assert.ThrowsAnyAsync<Exception>(() => op1.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Contains("Mid-drain chunk 2 fault", err.ToString());
                Assert.True(Volatile.Read(ref chunkNum) >= 2, "Expected chunk 1 to apply before chunk 2 faulted");
                await op1.DisposeAsync();
            }

            // Generation 2: brand-new StateManagerSync recovering from ReservoirPersistentStorage checkpoint 1
            var op2 = ColumnBulkMergeJoin.Create(Join(JoinType.Right), FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            });
            op2.StagedTreeBufferingOverride = true;
            op2.StageEveryBatchForTests = true;
            op2.StagedTreeMinSwapBytesOverride = 512;
            op2.StagedTreeDrainPagesOverride = 1;
            _operators.Add(op2);
            var out2 = new BufferBlock<IStreamEvent>();
            op2.LinkTo(out2, new DataflowLinkOptions());

            using var smMeter2 = new Meter($"sm2_{streamName}");
            using var opMeter2 = new Meter($"op2_{streamName}");
            using var sm2 = new StateManagerSync<StreamState>(smOpts, NullLoggerFactory.Instance, smMeter2, streamName, GlobalMemoryManager.Instance);
            await sm2.InitializeAsync();
            op2.Setup(streamName, "1");
            op2.CreateBlock();
            op2.Link();
            var metrics2 = new StreamMetrics(streamName);
            var handler2 = new VertexHandler(
                streamName,
                "1",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics2.GetOrCreateVertexMeter("1", () => ""),
                sm2.GetOrCreateClient("1"),
                NullLoggerFactory.Instance,
                new OperatorMemoryManager(streamName, "op", opMeter2, new StreamMemoryManager(streamName)),
                (_, _) => Task.CompletedTask);
            await op2.Initialize("1", 0, 0, handler2, null);

            // Replay the exact same 50 left rows after restore: chunk 1's joinWeight mutation was rolled back,
            // so replay must emit the retraction (-1 for null|null|1|r1) plus all 50 matches exactly once (no duplicates)
            var replayLeftRows = Enumerable.Range(0, 50).Select(i => (new object?[] { 1L, $"l_abort_{i}_" + new string('x', 80) }, 1)).ToList();
            await op2.Targets[0].SendAsync(CreateMessage(replayLeftRows, 2));
            var recoveredOut = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op2, recoveredOut, 2, out2);

            var expectedReplay = new Dictionary<string, long>
            {
                ["null|null|1|r1"] = -1L
            };
            foreach (var (row, _) in replayLeftRows)
            {
                expectedReplay[$"1|{row[1]}|1|r1"] = 1L;
            }
            AssertSameWeights(expectedReplay, recoveredOut);
            Assert.False(op2.HasDeferredRows);
        }

        [Fact]
        public async Task StagedDrainerFailurePropagatesCleanlyAndRecoversOnRestore()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 512, drainPages: 1);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            var initActual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, initActual, 1);

            int failOnce = 1;
            op.StagedDrainChunkHookForTests = _ =>
            {
                if (Interlocked.Exchange(ref failOnce, 0) == 1)
                {
                    throw new InvalidOperationException("Injected merge join drainer failure");
                }
            };
            try
            {
                var leftRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"l_fail_{i}_" + new string('x', 32) }, 1)).ToList();
                await op.Targets[0].SendAsync(CreateMessage(leftRows, 2));
                var cp = new Checkpoint(1, 2, 2);
                await op.Targets[0].SendAsync(cp);
                await op.Targets[1].SendAsync(cp);

                var error = await Assert.ThrowsAnyAsync<Exception>(() => op.Completion.WaitAsync(TimeSpan.FromSeconds(10)));
                Assert.Contains("Injected merge join drainer failure", error.ToString());
            }
            finally
            {
                op.StagedDrainChunkHookForTests = null;
            }

            await DisposeAndRestart(op);

            while (_outputBlock.TryReceive(out var stale))
            {
                if (stale is StreamMessage<StreamEventBatch> sm)
                {
                    sm.Data.Data.Return();
                }
            }

            var postRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"l_ok_{i}_" + new string('z', 32) }, 1)).ToList();
            await op.Targets[0].SendAsync(CreateMessage(postRows, 2));
            var recovered = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, recovered, 2);

            var expectedRecovered = postRows.ToDictionary(r => $"1|{r.Item1[1]}|1|r1", _ => 1L);
            AssertSameWeights(expectedRecovered, recovered);
            Assert.False(op.HasDeferredRows);
        }

        [Fact]
        public async Task DisposeAsyncThenReinitializeSupportsStagedDrainAndSecondDispose()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 512, drainPages: 1);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            await DisposeAndRestart(op);

            var leftRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"l_{i}_" + new string('z', 32) }, 1)).ToList();
            await op.Targets[0].SendAsync(CreateMessage(leftRows, 2));

            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 2);
            var expected = leftRows.ToDictionary(r => $"1|{r.Item1[1]}|1|r1", _ => 1L);
            AssertSameWeights(expected, actual);

            await op.DisposeAsync();
            Assert.False(op.HasDeferredRows);
            Assert.False(op.L1LockAvailableForTests);
        }

        [Fact]
        public async Task DisposeAfterRestartReturnsPendingDeferredBatches()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: false);
            await DisposeAndRestart(op);

            var tracker = new TrackingMemoryAllocator(GlobalMemoryManager.Instance);
            op.DeferEveryBatchForTests = true;
            try
            {
                await StageDirect(op, 0, new[] { (new object?[] { 1L, "l1_" + new string('m', 64) }, 1) }, 2, allocator: tracker);
                Assert.True(op.HasDeferredRows);
                Assert.True(tracker.ActiveBytes > 0, "Expected buffered batch memory to remain allocated while pending");
            }
            finally
            {
                op.DeferEveryBatchForTests = false;
            }

            await op.DisposeAsync();
            Assert.False(op.HasDeferredRows);
            Assert.Equal(0L, tracker.ActiveBytes);
        }

        [Fact]
        public async Task ReinitializeAfterDisposingOldStateManagerDoesNotThrow()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 512, drainPages: 1);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            await op.Targets[0].SendAsync(CreateMessage(Enumerable.Range(0, 30).Select(i => (new object?[] { 1L, $"l1_{i}_" + new string('q', 32) }, 1)).ToList(), 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            await op.DisposeAsync();
            Dispose();

            await InitializeOperator(op);

            var leftRows2 = Enumerable.Range(0, 30).Select(i => (new object?[] { 2L, $"l2_{i}_" + new string('q', 32) }, 1)).ToList();
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "r2" }, 1) }, 2));
            await op.Targets[0].SendAsync(CreateMessage(leftRows2, 2));
            var after = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, after, 2);

            var expectedAfter = leftRows2.ToDictionary(r => $"2|{r.Item1[1]}|2|r2", _ => 1L);
            AssertSameWeights(expectedAfter, after);
            Assert.False(op.HasDeferredRows);
        }

        [Fact]
        public async Task OnCheckpointThrowsWhenStagedDataWasNotFlushed()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            await StageDirect(op, 0, new[] { (new object?[] { 1L, "l_pending" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);

            await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
        }

        [Fact]
        public async Task StagedRowsAreDroppedByRestoreAndNotReplayed()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 1024 * 1024);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            await StageDirect(op, 0, new[] { (new object?[] { 1L, "l_uncommitted" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);

            await DisposeAndRestart(op);
            Assert.False(op.HasDeferredRows);

            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "l_committed" }, 1) }, 2));
            var after = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, after, 2);

            Assert.Single(after);
            Assert.Equal(1L, after["1|l_committed|1|r1"]);
        }

        [Fact]
        public async Task StartStagedDrainSchedulerFailureLeavesCleanStateAndRecovers()
        {
            var scheduler = new FailingTaskScheduler();
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 512, drainPages: 1, scheduler: scheduler);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            scheduler.FailNext = true;
            var leftRows = Enumerable.Range(0, 40).Select(i => (new object?[] { 1L, $"l_{i}_" + new string('a', 32) }, 1)).ToList();
            await Assert.ThrowsAsync<TaskSchedulerException>(() => StageDirect(op, 0, leftRows, 2));

            Assert.True(op.HasDeferredRows);
            Assert.False(op.IsStagedDrainingForTests(0));

            scheduler.FailNext = false;
            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 2);

            var expected = leftRows.ToDictionary(r => $"1|{r.Item1[1]}|1|r1", _ => 1L);
            AssertSameWeights(expected, actual);
            Assert.False(op.HasDeferredRows);
        }

        [Fact]
        public async Task StagedRowsFlushOnWatermarkAndLockingEventPrepare()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 1024 * 1024);
            await InitializeWatermarks(op);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            var actual = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, actual, 1);

            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "l_wm" }, 1) }, 2));
            await DrainUntilWatermark(op, actual, 10);
            Assert.Single(actual);
            Assert.Equal(1L, actual["1|l_wm|1|r1"]);
            Assert.False(op.HasDeferredRows);

            await StageDirect(op, 0, new[] { (new object?[] { 1L, "l_loop" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);
            var lp = new LockingEventPrepare(new Checkpoint(1, 2, 1), false);
            await op.Targets[0].SendAsync(lp);
            await op.Targets[1].SendAsync(lp);
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        Accumulate(msg.Data, actual);
                    }
                    finally
                    {
                        msg.Data.Data.Return();
                    }
                }
                else if (ev is LockingEventPrepare)
                {
                    break;
                }
            }

            var expected = new Dictionary<string, long>
            {
                ["1|l_wm|1|r1"] = 1L,
                ["1|l_loop|1|r1"] = 1L
            };
            AssertSameWeights(expected, actual);
            Assert.False(op.HasDeferredRows);
        }

        [Fact]
        public async Task NonZeroIterationBatchFlushesStagedTreeAndPreservesOutput()
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 1024 * 1024);

            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            var init = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, init, 1);

            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "l_iter0" }, 1) }, 2, iteration: 0));
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "l_iter5" }, 1) }, 2, iteration: 5));

            var actualWithIter = new Dictionary<(string row, uint iteration), long>();
            await DrainUntilCheckpointWithIteration(op, actualWithIter, 2);

            Assert.Equal(2, actualWithIter.Count);
            Assert.Equal(1L, actualWithIter[("1|l_iter0|1|r1", 0u)]);
            Assert.Equal(1L, actualWithIter[("1|l_iter5|1|r1", 5u)]);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task NonZeroIterationOnUnstagedSideFlushesOtherSideBeforeProcessing(bool bufferTargetSide)
        {
            var op = await Start(Join(JoinType.Inner), stageEveryBatch: true, minSwapBytes: 1024 * 1024);

            await StageDirect(op, 1, new[] { (new object?[] { 1L, "r1" }, 1) }, 2);
            Assert.True(op.HasDeferredRows);
            Assert.False(op.IsStagedActiveForTests(0));

            op.StageEveryBatchForTests = false;
            op.DeferEveryBatchForTests = bufferTargetSide;
            var trigger = CreateMessage(new[] { (new object?[] { 1L, "l_iter5" }, 1) }, 2, iteration: 5);
            var actual = new Dictionary<(string row, uint iteration), long>();
            try
            {
                await Task.Run(async () =>
                {
                    await foreach (var part in op.OnRecieve(0, trigger.Data, 0))
                    {
                        part.Rent(1);
                        try
                        {
                            AccumulateWithIteration(part, actual);
                        }
                        finally
                        {
                            part.Return();
                        }
                    }
                }).WaitAsync(TimeSpan.FromSeconds(30));
            }
            finally
            {
                trigger.Data.Data.Return();
                op.DeferEveryBatchForTests = false;
            }

            Assert.Single(actual);
            Assert.Equal(1L, actual[("1|l_iter5|1|r1", 5u)]);
            Assert.False(op.HasDeferredRows);
            Assert.False(op.IsStagedActiveForTests(0));
        }

        private static Dictionary<string, long> ComputeExpectedJoin(
            JoinType joinType,
            Dictionary<(long k, string v), long> leftRef,
            Dictionary<(long k, string v), long> rightRef)
        {
            var expected = new Dictionary<string, long>();
            var leftByKey = leftRef.GroupBy(x => x.Key.k).ToDictionary(g => g.Key, g => g.ToList());
            var rightByKey = rightRef.GroupBy(x => x.Key.k).ToDictionary(g => g.Key, g => g.ToList());

            if (joinType == JoinType.LeftMark)
            {
                foreach (var (lk, lw) in leftRef)
                {
                    bool matched = rightByKey.ContainsKey(lk.k);
                    AddWeight(expected, $"{lk.k}|{lk.v}|{(matched ? "true" : "false")}", lw);
                }
                return expected;
            }

            foreach (var (lk, lw) in leftRef)
            {
                if (rightByKey.TryGetValue(lk.k, out var rMatches))
                {
                    foreach (var (rk, rw) in rMatches)
                    {
                        AddWeight(expected, $"{lk.k}|{lk.v}|{rk.k}|{rk.v}", lw * rw);
                    }
                }
                else if (joinType == JoinType.Left || joinType == JoinType.Outer)
                {
                    AddWeight(expected, $"{lk.k}|{lk.v}|null|null", lw);
                }
            }

            if (joinType == JoinType.Right || joinType == JoinType.Outer)
            {
                foreach (var (rk, rw) in rightRef)
                {
                    if (!leftByKey.ContainsKey(rk.k))
                    {
                        AddWeight(expected, $"null|null|{rk.k}|{rk.v}", rw);
                    }
                }
            }

            return expected;
        }

        private static void AddWeight<TKey>(Dictionary<TKey, long> dict, TKey key, long delta) where TKey : notnull
        {
            long next = (dict.TryGetValue(key, out long cur) ? cur : 0) + delta;
            if (next == 0) dict.Remove(key); else dict[key] = next;
        }

        private sealed class CountingTreeMergeJoin : ColumnBulkMergeJoin
        {
            private CountingCacheMissesTree? _wrappedLeft;

            public long LeftCacheMissReads => _wrappedLeft?.CacheMissReads ?? 0;

            public CountingTreeMergeJoin(MergeJoinRelation relation, FlowtideDotNet.Core.Compute.FunctionsRegister functionsRegister, ExecutionDataflowBlockOptions options)
                : base(relation, functionsRegister, options)
            {
            }

            protected override async Task InitializeOrRestore(IStateManagerClient stateManagerClient)
            {
                await base.InitializeOrRestore(stateManagerClient);
                _wrappedLeft = new CountingCacheMissesTree(_leftTree!);
                _leftTree = _wrappedLeft;
            }
        }

        [Theory]
        [InlineData(JoinType.Left)]
        [InlineData(JoinType.Right)]
        [InlineData(JoinType.Outer)]
        [InlineData(JoinType.LeftMark)]
        public async Task OuterJoins_WireNullableSideWaveSchedulingAndPerInputWatermark_ZeroRetractions(JoinType joinType)
        {
            var op = await Start(
                Join(type: joinType),
                buffering: true,
                stageEveryBatch: true,
                minSwapBytes: 64 * 1024,
                drainPages: 2);

            var coord = (StagedTreeCoordinator)typeof(ColumnBulkMergeJoin)
                .GetField("_stagedCoordinator", BindingFlags.NonPublic | BindingFlags.Instance)!
                .GetValue(op)!;
            Assert.True(coord.WaveSchedulingEnabledForTests);
            // Push idle expiry out of reach so only per-input watermarks can drain early input
            coord.NullableIdleFlushMsOverride = 600_000;

            await op.Targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s0" }));
            await op.Targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s1" }));
            Assert.IsType<InitWatermarksEvent>(await ReceiveOrFail(op));

            // Determine which side loads early (nullable side for Left/LeftMark/Outer = 1; for Right = 0).
            int earlyTarget = joinType == JoinType.Right ? 0 : 1;
            int lateTarget = 1 - earlyTarget;

            const int rowCount = 30;
            var earlyRows = Enumerable.Range(0, rowCount)
                .Select(i => (new object?[] { (long)i, earlyTarget == 0 ? $"l{i}" : $"r{i}" }, 1))
                .ToList();
            var lateRows = Enumerable.Range(0, rowCount)
                .Select(i => (new object?[] { (long)i, lateTarget == 0 ? $"l{i}" : $"r{i}" }, 1))
                .ToList();

            // Send early side data (< MinSwapBytes so it stays in Tier-3 _liveRawBatches), assert staged, then send early Watermark.
            await op.Targets[earlyTarget].SendAsync(CreateMessage(earlyRows, 2));
            await WaitUntilAsync(() => coord.HasDeferredRows);
            await op.Targets[earlyTarget].SendAsync(new Watermark(earlyTarget == 0 ? "s0" : "s1", LongWatermarkValue.Create(10)));

            var actual = new Dictionary<string, long>();
            long earlyNullPaddedEmitted = 0;
            if (joinType == JoinType.Outer)
            {
                // FULL OUTER join emits NULL-padded rows for early right rows when early side flushes.
                int got = 0;
                while (got < rowCount)
                {
                    var ev = await ReceiveOrFail(op);
                    var msg = Assert.IsType<StreamMessage<StreamEventBatch>>(ev);
                    got += msg.Data.Data.Count;
                    for (int r = 0; r < msg.Data.Data.Count; r++)
                    {
                        Assert.Equal(1, msg.Data.Data.Weights[r]);
                        earlyNullPaddedEmitted++;
                    }
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
                Assert.Equal(rowCount, earlyNullPaddedEmitted);
            }
            await WaitUntilAsync(() => !coord.HasDeferredRows);
            Assert.False(_outputBlock.TryReceive(out _), "Watermark must not be forwarded before both inputs report.");

            // Now stream the preserved side and checkpoint.
            await op.Targets[lateTarget].SendAsync(CreateMessage(lateRows, 2));
            var cp = new Checkpoint(0, 1, 1);
            await op.Targets[0].SendAsync(cp);
            await op.Targets[1].SendAsync(cp);

            long lateEmitted = 0;
            long latePositiveWeights = 0;
            long lateNegativeWeights = 0;
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    lateEmitted += msg.Data.Data.Count;
                    for (int r = 0; r < msg.Data.Data.Count; r++)
                    {
                        if (msg.Data.Data.Weights[r] < 0)
                        {
                            lateNegativeWeights++;
                        }
                        else if (msg.Data.Data.Weights[r] > 0)
                        {
                            latePositiveWeights++;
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

            if (joinType == JoinType.Outer)
            {
                Assert.Equal(rowCount, lateNegativeWeights);
                Assert.Equal(rowCount, latePositiveWeights);
                Assert.Equal(rowCount * 2, lateEmitted);
            }
            else
            {
                Assert.Equal(0L, lateNegativeWeights);
                Assert.Equal(rowCount, lateEmitted);
            }
            Assert.Equal(rowCount, actual.Count);
            for (int i = 0; i < rowCount; i++)
            {
                string expectedKey = joinType == JoinType.LeftMark
                    ? $"{i}|l{i}|true"
                    : $"{i}|l{i}|{i}|r{i}";
                Assert.True(actual.TryGetValue(expectedKey, out long w) && w == 1,
                    $"Missing expected row for {joinType}: {expectedKey}");
            }
        }

        [Theory]
        [InlineData(JoinType.Left)]
        [InlineData(JoinType.Right)]
        [InlineData(JoinType.Outer)]
        [InlineData(JoinType.LeftMark)]
        public async Task OuterColumnBulkMergeJoin_CompleteSilence_IdleNotifierDrainsWithoutArrivals(JoinType joinType)
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var op = await Start(
                Join(type: joinType),
                buffering: true,
                stageEveryBatch: true,
                minSwapBytes: 64 * 1024,
                drainPages: 2,
                timeProvider: clock);
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 500;

            int earlyTarget = joinType == JoinType.Right ? 0 : 1;
            int lateTarget = 1 - earlyTarget;
            const int rowCount = 20;
            var earlyRows = Enumerable.Range(0, rowCount)
                .Select(i => (new object?[] { (long)i, earlyTarget == 0 ? $"l{i}" : $"r{i}" }, 1))
                .ToList();
            var lateRows = Enumerable.Range(0, rowCount)
                .Select(i => (new object?[] { (long)i, lateTarget == 0 ? $"l{i}" : $"r{i}" }, 1))
                .ToList();

            await op.Targets[earlyTarget].SendAsync(CreateMessage(earlyRows, 2));
            await WaitUntilAsync(() => op.HasDeferredRows && op.IdleNotifierForTests!.NextDueTimestampForTests.HasValue);

            clock.Advance(TimeSpan.FromMilliseconds(499));
            Assert.False(op.IdleNotifierForTests!.HasOutstandingNotificationForTests);
            Assert.True(op.HasDeferredRows);

            clock.Advance(TimeSpan.FromMilliseconds(1));
            var actual = new Dictionary<string, long>();
            if (joinType == JoinType.Outer)
            {
                int got = 0;
                while (got < rowCount)
                {
                    var ev = await ReceiveOrFail(op);
                    var msg = Assert.IsType<StreamMessage<StreamEventBatch>>(ev);
                    got += msg.Data.Data.Count;
                    Accumulate(msg.Data, actual);
                    msg.Data.Return();
                }
            }
            await WaitUntilAsync(() => !op.HasDeferredRows);

            await op.Targets[lateTarget].SendAsync(CreateMessage(lateRows, 2));
            var cp = new Checkpoint(0, 1, 1);
            await op.Targets[0].SendAsync(cp);
            await op.Targets[1].SendAsync(cp);
            long lateNeg = 0;
            while (true)
            {
                var ev = await ReceiveOrFail(op);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    for (int r = 0; r < msg.Data.Data.Count; r++)
                    {
                        if (msg.Data.Data.Weights[r] < 0) lateNeg++;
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

            if (joinType != JoinType.Outer)
            {
                Assert.Equal(0L, lateNeg);
            }
            Assert.Equal(rowCount, actual.Count);
            for (int i = 0; i < rowCount; i++)
            {
                string expectedKey = joinType == JoinType.LeftMark
                    ? $"{i}|l{i}|true"
                    : $"{i}|l{i}|{i}|r{i}";
                Assert.True(actual.TryGetValue(expectedKey, out long w) && w == 1,
                    $"Missing expected silence-drain row for {joinType}: {expectedKey}");
            }
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(DataflowBlockOptions.Unbounded)]
        public async Task OuterColumnBulkMergeJoin_ConfiguredMultiDopSerializesForeground(int configuredDop)
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var callerOptions = new ExecutionDataflowBlockOptions
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = configuredDop
            };
            var op = ColumnBulkMergeJoin.Create(Join(JoinType.Left), FunctionsRegister, callerOptions, clock);
            Assert.Equal(configuredDop, callerOptions.MaxDegreeOfParallelism);
            op.StagedTreeBufferingOverride = true;
            op.StageEveryBatchForTests = false;
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);

            await op.Targets[0].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s0" }));
            await op.Targets[1].SendAsync(new InitWatermarksEvent(new HashSet<string> { "s1" }));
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

            var outerOp = Assert.IsType<OuterColumnBulkMergeJoin>(op);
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

                    if (phase == "recv:enter" && Interlocked.CompareExchange(ref gatedFirst, 1, 0) == 0)
                    {
                        enteredAwait.TrySetResult();
                        await releaseAwait.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                }
                else if (phase == "recv:yield")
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
                    if (phase == "recv:dispose" && Interlocked.CompareExchange(ref sawDispose, 1, 0) == 0)
                    {
                        enteredDispose.TrySetResult();
                        await releaseDispose.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    Interlocked.Decrement(ref inFlight);
                }
            };

            try
            {
                // First receive on preserved left input produces a NULL-padded output batch so enter, yield, and dispose gates all fire
                await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 0L, "l0" }, 1) }, 2));
                await enteredAwait.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // While callback 1 is suspended at await, enqueue peer receives, watermark (on target 0 ahead of prepare so FIFO holds), idle trigger, prepare, and checkpoint
                await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 0L, "r0" }, 1) }, 2));
                await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "l1" }, 1) }, 2));
                await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
                await op.Targets[0].SendAsync(new Watermark("s0", LongWatermarkValue.Create(1)));
                await op.Targets[0].SendAsync(new TriggerEvent(OuterIdleNotifier.IdleTriggerName, null));
                var cp = new Checkpoint(0, 1, 1);
                await op.Targets[0].SendAsync(new LockingEventPrepare(cp, isInitEvent: true));
                await op.Targets[0].SendAsync(cp);
                await op.Targets[1].SendAsync(cp);

                Assert.Equal(1, Volatile.Read(ref maxObservedInFlight));
                releaseAwait.TrySetResult();

                await enteredYield.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, Volatile.Read(ref maxObservedInFlight));
                releaseYield.TrySetResult();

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
                Assert.Equal(2, actual.Count);
                Assert.Equal(1L, actual["0|l0|0|r0"]);
                Assert.Equal(1L, actual["1|l1|1|r1"]);
            }
            finally
            {
                releaseAwait.TrySetResult();
                releaseYield.TrySetResult();
                releaseDispose.TrySetResult();
                outerOp.LifecycleForTests.ForegroundBoundaryHookForTests = null;
            }
        }

        [Theory]
        [InlineData(2)]
        [InlineData(DataflowBlockOptions.Unbounded)]
        public async Task OuterColumnBulkMergeJoin_Lifecycle_FailedSiblingRestartPartialInitRestoreAndCheckpointAlignment(int boundedCapacity)
        {
            var clock = new ManualTimeProvider(initialTicks: 0);
            var op = ColumnBulkMergeJoin.Create(
                Join(JoinType.Left),
                FunctionsRegister,
                new ExecutionDataflowBlockOptions { BoundedCapacity = boundedCapacity, MaxDegreeOfParallelism = 1 },
                clock);
            op.StagedTreeBufferingOverride = true;
            op.StageEveryBatchForTests = true;
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());

            // 1. Uninitialized CreateBlock replacement (failed sibling start) recovers cleanly without wedging
            op.Setup("test", "merge-sibling-fail");
            op.CreateBlock();
            op.Link();
            op.CreateBlock();
            op.Link();
            await InitializeOperator(op);

            // Once initialized, a genuinely live actor must still reject CreateBlock
            Assert.Throws<InvalidOperationException>(() => op.CreateBlock());

            // 2. Idle trigger arriving during checkpoint alignment
            op.CoordinatorForTests.StagedTreeMinSwapBytesOverride = 64 * 1024;
            op.CoordinatorForTests.NullableIdleFlushMsOverride = 500;
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            await WaitUntilAsync(() => op.HasDeferredRows && op.IdleNotifierForTests!.NextDueTimestampForTests.HasValue);

            var cp = new Checkpoint(0, 1, 1);
            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "l1" }, 1) }, 2));
            await WaitUntilAsync(() => op.CoordinatorForTests.HasPrimaryStagedOrBufferedDataForTests(0),
                "Expected target 0 batch to finish staging before checkpoint alignment and clock advance.");
            await op.Targets[0].SendAsync(cp);
            // Record boundary order and gate trigger:enter through full checkpoint + trigger completion so the hook stays valid and ordering is structural.
            var triggerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseTrigger = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var boundariesLock = new object();
            var boundaries = new List<string>();
            var outerLifecycle = Assert.IsType<OuterColumnBulkMergeJoin>(op).LifecycleForTests;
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
            Assert.Equal(1L, actual["1|l1|1|r1"]);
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

            // 3. Complete + recreate + restore outer ColumnBulkMergeJoin cleanly
            op.Targets[0].Complete();
            op.Targets[1].Complete();
            await op.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            op.CreateBlock();
            op.Link();
            await ReinitializeOperator(op);

            await op.Targets[0].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "l2" }, 1) }, 2));
            await op.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 2L, "r2" }, 1) }, 2));
            var afterRestore = new Dictionary<string, long>();
            await DrainUntilCheckpoint(op, afterRestore, 2);
            Assert.Equal(1L, afterRestore["2|l2|2|r2"]);

            // 4. Partial initialization & failed-predecessor restore clean up newly created actor and return non-zero native allocator memory before DisposeAsync
            var realClient = GetStateClient($"merge_fail_partial_{Guid.NewGuid():N}");
            var metrics = new FlowtideDotNet.Base.Metrics.StreamMetrics("test-merge-fail");
            using var streamMem = new StreamMemoryManager("test-merge-fail");
            using var opMeter = new System.Diagnostics.Metrics.Meter("test-merge-fail");
            var opMem = new OperatorMemoryManager("test-merge-fail", "merge-fail-init", opMeter, streamMem);
            await using var failOp = ColumnBulkMergeJoin.Create(
                Join(JoinType.Left),
                FunctionsRegister,
                new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 },
                clock);
            var failOut = new BufferBlock<IStreamEvent>();
            failOp.Setup("test", "merge-fail-init");
            failOp.LinkTo(failOut, new DataflowLinkOptions());
            failOp.CreateBlock();
            failOp.Link();
            var warmHandler = new FlowtideDotNet.Base.Engine.Internal.VertexHandler(
                "test-merge-fail",
                "merge-fail-init",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter("merge-fail-init", () => ""),
                realClient,
                Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);
            await failOp.Initialize("merge-fail-init", 0, 0, warmHandler, null);
            failOp.StagedTreeBufferingOverride = true;
            failOp.StageEveryBatchForTests = true;
            failOp.CoordinatorForTests.StagedTreeMinSwapBytesOverride = 64 * 1024;
            failOp.CoordinatorForTests.NullableIdleFlushMsOverride = 600_000;
            // Stage rows so coordinator / native buffers hold non-zero streamMem memory, then fail restore before base.InitializeOrRestore runs.
            await failOp.Targets[1].SendAsync(CreateMessage(new[] { (new object?[] { 1L, "r1" }, 1) }, 2));
            await WaitUntilAsync(() => failOp.HasDeferredRows && streamMem.GetAllocatedMemory() > 0,
                "Expected staged merge-join rows to allocate native memory in streamMem.");
            failOp.Targets[0].Complete();
            failOp.Targets[1].Complete();
            await failOp.Completion.WaitAsync(TimeSpan.FromSeconds(10));
            failOp.CreateBlock();
            failOp.Link();
            Assert.IsType<OuterColumnBulkMergeJoin>(failOp).LifecycleForTests.OnBlockReplacing(
                new FlowtideDotNet.Base.Vertices.ForegroundLifetime(
                    Task.CompletedTask,
                    Task.FromException(new InvalidOperationException("Simulated merge predecessor failure"))));
            Assert.True(streamMem.GetAllocatedMemory() > 0,
                "Expected staged merge-join native memory to remain allocated immediately before failing restore.");
            var predEx = await Assert.ThrowsAsync<InvalidOperationException>(() => failOp.Initialize("merge-fail-init", 0, 0, warmHandler, null));
            Assert.Contains("Simulated merge predecessor failure", predEx.Message);
            await Task.WhenAny(failOp.Completion, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(failOp.Completion.IsCompleted);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
            await failOp.DisposeAsync();
            Assert.Equal(0L, streamMem.GetAllocatedMemory());

            // Also verify Nth-tree partial state initialization failure tears down the newly created actor cleanly.
            await using var failOp2 = ColumnBulkMergeJoin.Create(
                Join(JoinType.Left),
                FunctionsRegister,
                new ExecutionDataflowBlockOptions { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 },
                clock);
            failOp2.Setup("test", "merge-fail-init-2");
            failOp2.CreateBlock();
            failOp2.Link();
            var nthClient = new FailOnNthTreeMergeStateClient(GetStateClient($"merge_fail_tree_{Guid.NewGuid():N}"), failOnCall: 2);
            var handler = new FlowtideDotNet.Base.Engine.Internal.VertexHandler(
                "test-merge-fail",
                "merge-fail-init-2",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                metrics.GetOrCreateVertexMeter("merge-fail-init-2", () => ""),
                nthClient,
                Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);

            var initEx = await Assert.ThrowsAsync<InvalidOperationException>(() => failOp2.Initialize("merge-fail-init-2", 0, 0, handler, null));
            Assert.Contains("Simulated merge partial init failure", initEx.Message);
            Assert.True(nthClient.TreesCreated >= 1);
            await Task.WhenAny(failOp2.Completion, Task.Delay(TimeSpan.FromSeconds(10)));
            Assert.True(failOp2.Completion.IsCompleted);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
            await failOp2.DisposeAsync();
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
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

        private sealed class FailOnNthTreeMergeStateClient : IStateManagerClient
        {
            private readonly IStateManagerClient _inner;
            private readonly int _failOnCall;
            private int _calls;

            public int TreesCreated { get; private set; }

            public FailOnNthTreeMergeStateClient(IStateManagerClient inner, int failOnCall)
            {
                _inner = inner;
                _failOnCall = failOnCall;
            }

            public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name)
                => _inner.GetOrCreateObjectStateAsync<T>(name);

            public async ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(
                string name,
                BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
            {
                int n = Interlocked.Increment(ref _calls);
                if (n >= _failOnCall)
                {
                    throw new InvalidOperationException("Simulated merge partial init failure");
                }
                var tree = await _inner.GetOrCreateTree(name, options);
                TreesCreated++;
                return tree;
            }

            public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateEphemeralTree<K, V, TKeyContainer, TValueContainer>(
                string name,
                BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateEphemeralTree(name, options);

            public ValueTask<FlowtideDotNet.Storage.IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(
                string name,
                BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateAppendTree(name, options);

            public ValueTask<FlowtideDotNet.Storage.Queue.IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(
                string name,
                FlowtideDotNet.Storage.Queue.FlowtideQueueOptions<V, TValueContainer> options)
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateQueue(name, options);

            public bool StateExists(string name) => _inner.StateExists(name);

            public IStateManagerClient GetChildManager(string name) => _inner.GetChildManager(name);
        }

        [Fact]
        public async Task InnerColumnBulkMergeJoin_UsesInnerLeafWithZeroOuterMachinery()
        {
            var innerOp = await Start(Join(JoinType.Inner), stageEveryBatch: false);
            Assert.Equal("InnerColumnBulkMergeJoin", innerOp.GetType().Name);
            Assert.Null(innerOp.OuterPlanForTests);
            Assert.Null(innerOp.IdleNotifierForTests);
            Assert.False(innerOp.CoordinatorForTests.IsOuterMode);

            var outerOp = await Start(Join(JoinType.Left), stageEveryBatch: false);
            Assert.Equal("OuterColumnBulkMergeJoin", outerOp.GetType().Name);
            Assert.NotNull(outerOp.OuterPlanForTests);
            Assert.NotNull(outerOp.IdleNotifierForTests);
            Assert.True(outerOp.CoordinatorForTests.IsOuterMode);
        }

        private sealed class CountingCacheMissesTree : IBPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>
        {
            private readonly IBPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer> _inner;
            private long _cacheMissReads;

            public long CacheMissReads => Volatile.Read(ref _cacheMissReads);

            public CountingCacheMissesTree(IBPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer> inner)
            {
                _inner = inner;
            }

            public long CacheMisses
            {
                get
                {
                    Interlocked.Increment(ref _cacheMissReads);
                    return _inner.CacheMisses;
                }
            }

            public ValueTask Upsert(in ColumnRowReference key, in JoinWeights value) => _inner.Upsert(in key, in value);
            public ValueTask Delete(in ColumnRowReference key) => _inner.Delete(in key);
            public ValueTask<GenericWriteOperation> RMWNoResult(in ColumnRowReference key, in JoinWeights value, in GenericWriteFunction<JoinWeights> function) => _inner.RMWNoResult(in key, in value, in function);
            public ValueTask<(GenericWriteOperation operation, JoinWeights result)> RMW(in ColumnRowReference key, in JoinWeights value, in GenericWriteFunction<JoinWeights> function) => _inner.RMW(in key, in value, in function);
            public ValueTask<TResult> ReadValue<TState, TResult>(in ColumnRowReference key, TState state, Func<TState, bool, JoinWeights, TResult> reader) => _inner.ReadValue(in key, state, reader);
            public ValueTask<TResult> ReadValue<TResult>(in ColumnRowReference key, Func<bool, JoinWeights, TResult> reader) => _inner.ReadValue(in key, reader);
            public ValueTask<TResult> ReadKey<TState, TResult>(in ColumnRowReference key, TState state, Func<TState, bool, ColumnRowReference, TResult> reader) => _inner.ReadKey(in key, state, reader);
            public ValueTask<TResult> ReadKey<TResult>(in ColumnRowReference key, Func<bool, ColumnRowReference, TResult> reader) => _inner.ReadKey(in key, reader);
            public ValueTask<ColumnKeyStorageContainer> GetLastKeyAsync() => _inner.GetLastKeyAsync();
            public IBPlusTreeIterator<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer> CreateIterator() => _inner.CreateIterator();
            public IBPlusTreeIterator<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer> CreateBackwardIterator() => _inner.CreateBackwardIterator();
            Task<string> IBPlusTree<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer>.Print() => _inner.Print();
            public ValueTask Commit() => _inner.Commit();
            public ValueTask Clear() => _inner.Clear();
            public IBplusTreeBulkSearch<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer, TComparer> CreateBulkSearcher<TComparer>(TComparer comparer) where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> => _inner.CreateBulkSearcher(comparer);
            public IBplusTreeBulkSearch<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer, TComparer> CreateFirstMatchBulkSearcher<TComparer>(TComparer comparer) where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer> => _inner.CreateFirstMatchBulkSearcher(comparer);
            public IBPlusTreeBulkInserter<ColumnRowReference, JoinWeights, ColumnKeyStorageContainer, JoinWeightsValueContainer> CreateBulkInserter() => _inner.CreateBulkInserter();
        }

        private sealed class TrackingMemoryAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private long _activeBytes;

            public long ActiveBytes => Volatile.Read(ref _activeBytes);

            public TrackingMemoryAllocator(IMemoryAllocator inner) => _inner = inner;

            public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => Interlocked.Add(ref _activeBytes, size);
            public void RegisterFreeToMetrics(int size) => Interlocked.Add(ref _activeBytes, -size);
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
