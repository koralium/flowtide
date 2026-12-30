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
using FlowtideDotNet.Base.Utils;
using FlowtideDotNet.Base.Vertices;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar.Functions.BulkAggregations;
using FlowtideDotNet.Core.Compute.Columnar.Functions.BulkAggregations.Stateful;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Aggregate.Bulk;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Immutable;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Aggregate
{
    [Collection("MultiJoinAllocationCollection")]
    public class BulkAggregateStagedTreeTests : OperatorTestBase, IDisposable, IAsyncLifetime
    {
        private readonly BufferBlock<IStreamEvent> _outputBlock = new BufferBlock<IStreamEvent>();
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-agg-staged-tests", Guid.NewGuid().ToString("N"));
        private readonly List<BulkAggregateOperator> _operators = new List<BulkAggregateOperator>();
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

        private static DirectFieldReference Field(int index)
        {
            return new DirectFieldReference() { ReferenceSegment = new StructReferenceSegment() { Field = index } };
        }

        private static AggregateMeasure CountMeasure(Expression? filter = null)
        {
            return new AggregateMeasure()
            {
                Measure = new AggregateFunction()
                {
                    ExtensionUrn = FunctionsAggregateGeneric.Urn,
                    ExtensionName = FunctionsAggregateGeneric.Count,
                    Arguments = new List<Expression>()
                },
                Filter = filter
            };
        }

        private static AggregateMeasure SumMeasure(int colIndex, Expression? filter = null)
        {
            return new AggregateMeasure()
            {
                Measure = new AggregateFunction()
                {
                    ExtensionUrn = FunctionsArithmetic.Urn,
                    ExtensionName = FunctionsArithmetic.Sum,
                    Arguments = new List<Expression>() { Field(colIndex) }
                },
                Filter = filter
            };
        }

        private static AggregateMeasure MinMeasure(int colIndex, Expression? filter = null)
        {
            return new AggregateMeasure()
            {
                Measure = new AggregateFunction()
                {
                    ExtensionUrn = FunctionsArithmetic.FlowtideUrn,
                    ExtensionName = FunctionsArithmetic.Min,
                    Arguments = new List<Expression>() { Field(colIndex) }
                },
                Filter = filter
            };
        }

        private static AggregateMeasure MaxMeasure(int colIndex, Expression? filter = null)
        {
            return new AggregateMeasure()
            {
                Measure = new AggregateFunction()
                {
                    ExtensionUrn = FunctionsArithmetic.FlowtideUrn,
                    ExtensionName = FunctionsArithmetic.Max,
                    Arguments = new List<Expression>() { Field(colIndex) }
                },
                Filter = filter
            };
        }

        private static AggregateMeasure CountDistinctMeasure(int colIndex, Expression? filter = null)
        {
            return new AggregateMeasure()
            {
                Measure = new AggregateFunction()
                {
                    ExtensionUrn = FunctionsAggregateGeneric.FlowtideUrn,
                    ExtensionName = FunctionsAggregateGeneric.CountDistinct,
                    Arguments = new List<Expression>() { Field(colIndex) }
                },
                Filter = filter
            };
        }

        private static AggregateRelation MakeAggregate(
            int inputColumns = 2,
            List<Expression>? groupExpressions = null,
            List<AggregateMeasure>? measures = null,
            List<int>? emit = null)
        {
            var groupings = new List<AggregateGrouping>();
            if (groupExpressions != null && groupExpressions.Count > 0)
            {
                groupings.Add(new AggregateGrouping() { GroupingExpressions = groupExpressions });
            }
            return new AggregateRelation()
            {
                Input = Read("src", inputColumns),
                Groupings = groupings,
                Measures = measures ?? new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) },
                Emit = emit
            };
        }

        private async Task<BulkAggregateOperator> Start(
            AggregateRelation relation,
            bool buffering = true,
            bool stageEveryBatch = true,
            bool deferEveryBatch = false,
            long maxBytes = 0,
            long minSwapBytes = 2048,
            int drainPages = 2,
            TaskScheduler? scheduler = null)
        {
            var options = new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            };
            if (scheduler != null)
            {
                options.TaskScheduler = scheduler;
            }
            var op = new BulkAggregateOperator(relation, FunctionsRegister, options)
            {
                StagedTreeBufferingOverride = buffering,
                StageEveryBatchForTests = stageEveryBatch,
                DeferEveryBatchForTests = deferEveryBatch,
                StagedTreeMaxBytesOverride = maxBytes,
                StagedTreeMinSwapBytesOverride = minSwapBytes,
                StagedTreeDrainPagesOverride = drainPages
            };
            _operators.Add(op);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);
            return op;
        }

        private static StreamMessage<StreamEventBatch> CreateMessage(
            IReadOnlyList<(object?[] row, int weight)> rows,
            int columnCount,
            uint iteration = 0,
            IMemoryAllocator? allocator = null)
        {
            var mem = allocator ?? GlobalMemoryManager.Instance;
            var cols = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                cols[c] = Column.Create(mem);
            }
            var weights = new PrimitiveList<int>(mem, rows.Count);
            var iterations = new PrimitiveList<uint>(mem, rows.Count);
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
                    else if (val is double d)
                    {
                        cols[c].Add(new DoubleValue(d));
                    }
                    else if (val is string s)
                    {
                        cols[c].Add(new StringValue(s));
                    }
                    else if (val is RowRefValue reference)
                    {
                        cols[c].Add(reference);
                    }
                    else
                    {
                        throw new NotSupportedException($"Unsupported test value type: {val.GetType()}");
                    }
                }
            }
            var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(cols)));
            batch.Data.Rent(1);
            return new StreamMessage<StreamEventBatch>(batch, 1);
        }

        private static string FormatRow(EventBatchData data, int rowIndex, DataValueContainer container)
        {
            var parts = new string[data.Columns.Count];
            for (int c = 0; c < data.Columns.Count; c++)
            {
                data.Columns[c].GetValueAt(rowIndex, container, default);
                parts[c] = container.IsNull ? "null" : container.Type switch
                {
                    ArrowTypeId.Int64 => container.AsLong.ToString(),
                    ArrowTypeId.Double => container.AsDouble.ToString("R"),
                    ArrowTypeId.String => container.AsString.ToString(),
                    _ => container.ToString() ?? string.Empty
                };
            }
            return string.Join("|", parts);
        }

        private static void Accumulate(StreamEventBatch batch, Dictionary<string, long> multiset, List<uint>? observedIterations = null)
        {
            var data = batch.Data.EventBatchData;
            var container = new DataValueContainer();
            for (int r = 0; r < batch.Data.Count; r++)
            {
                string key = FormatRow(data, r, container);
                int w = batch.Data.Weights[r];
                multiset.TryGetValue(key, out long prev);
                long next = prev + w;
                if (next == 0)
                {
                    multiset.Remove(key);
                }
                else
                {
                    multiset[key] = next;
                }
                observedIterations?.Add(batch.Data.Iterations[r]);
            }
        }

        private async Task DrainUntil<TStop>(Dictionary<string, long> multiset, List<uint>? observedIterations = null)
            where TStop : IStreamEvent
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
            while (true)
            {
                var ev = await _outputBlock.ReceiveAsync(cts.Token);
                if (ev is StreamMessage<StreamEventBatch> msg)
                {
                    try
                    {
                        Accumulate(msg.Data, multiset, observedIterations);
                    }
                    finally
                    {
                        msg.Data.Data.Return();
                    }
                }
                else if (ev is TStop)
                {
                    return;
                }
            }
        }

        private static async Task DrainDirect(IAsyncEnumerable<StreamEventBatch> stream)
        {
            await foreach (var part in stream)
            {
                part.Rent(1);
                part.Return();
            }
        }

        private static async Task<List<Dictionary<string, long>>> CollectDirect(
            IAsyncEnumerable<StreamEventBatch> stream,
            Dictionary<string, long> multiset,
            List<uint>? observedIterations = null)
        {
            var perBatch = new List<Dictionary<string, long>>();
            await foreach (var batch in stream)
            {
                batch.Rent(1);
                try
                {
                    var batchMap = new Dictionary<string, long>();
                    Accumulate(batch, batchMap, observedIterations);
                    Accumulate(batch, multiset);
                    perBatch.Add(batchMap);
                }
                finally
                {
                    batch.Return();
                }
            }
            return perBatch;
        }

        private static IAsyncEnumerable<StreamEventBatch> InvokeOnCheckpointFlush(BulkAggregateOperator op)
        {
            var method = typeof(BulkAggregateOperator).GetMethod("OnCheckpointFlush", BindingFlags.Instance | BindingFlags.NonPublic)!;
            return (IAsyncEnumerable<StreamEventBatch>)method.Invoke(op, null)!;
        }

        private static IAsyncEnumerable<StreamEventBatch> InvokeOnLockingEventPrepare(BulkAggregateOperator op)
        {
            var method = typeof(BulkAggregateOperator).GetMethod("OnLockingEventPrepare", BindingFlags.Instance | BindingFlags.NonPublic)!;
            return (IAsyncEnumerable<StreamEventBatch>)method.Invoke(op, null)!;
        }

        private static IAsyncEnumerable<StreamEventBatch> InvokeOnWatermark(BulkAggregateOperator op, Watermark wm)
        {
            var method = typeof(BulkAggregateOperator).GetMethod("OnWatermark", BindingFlags.Instance | BindingFlags.NonPublic)!;
            return (IAsyncEnumerable<StreamEventBatch>)method.Invoke(op, new object[] { wm })!;
        }

        private static Watermark MakeWatermark(long value)
        {
            return new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty.Add("src", LongWatermarkValue.Create(value)));
        }

        [Fact]
        public async Task StagedBasicGroupingAndMeasuresProduceExactResults()
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1), MinMeasure(1), MaxMeasure(1), CountDistinctMeasure(1) });
            var op = await Start(relation, minSwapBytes: 1024, drainPages: 1);

            var rng = new Random(123);
            var expected = new Dictionary<long, (long count, long sum, long min, long max, HashSet<long> distinct)>();
            var rows = new List<(object?[] row, int weight)>();
            for (int i = 0; i < 600; i++)
            {
                long k = rng.Next(0, 120);
                long v = rng.Next(1, 50);
                rows.Add((new object?[] { k, v }, 1));
                if (!expected.TryGetValue(k, out var agg))
                {
                    expected[k] = (1, v, v, v, new HashSet<long>() { v });
                }
                else
                {
                    agg.distinct.Add(v);
                    expected[k] = (agg.count + 1, agg.sum + v, Math.Min(agg.min, v), Math.Max(agg.max, v), agg.distinct);
                }
                if (rows.Count == 50)
                {
                    await op.SendAsync(CreateMessage(rows, 2));
                    rows.Clear();
                }
            }

            await SendWatermark(op, new Dictionary<string, AbstractWatermarkValue>() { { "src", LongWatermarkValue.Create(1) } });
            var actual = new Dictionary<string, long>();
            await DrainUntil<Watermark>(actual);

            Assert.True(op.StagedSwapsCount > 0);
            Assert.False(op.HasDeferredRows);
            Assert.False(op.IsStagedActiveForTests);
            Assert.Equal(expected.Count, actual.Count);
            foreach (var kvp in expected)
            {
                string key = $"{kvp.Key}|{kvp.Value.count}|{kvp.Value.sum}|{kvp.Value.min}|{kvp.Value.max}|{kvp.Value.distinct.Count}";
                Assert.True(actual.TryGetValue(key, out long w) && w == 1, $"Missing or wrong row for key {key}");
            }
        }

        [Fact]
        public async Task StagedDeleteRetractionsEmitDuringBackgroundDrainAndReinsertCleanly()
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, minSwapBytes: 1024, drainPages: 1);

            // Wave 1: insert 200 distinct groups and emit at watermark 1 (sets valueSent = true)
            var initialRows = new List<(object?[] row, int weight)>();
            for (long k = 0; k < 200; k++)
            {
                initialRows.Add((new object?[] { k, k * 10 }, 1));
            }
            var initMsg = CreateMessage(initialRows, 2);
            var actual = new Dictionary<string, long>();
            try
            {
                await CollectDirect(op.OnRecieve(initMsg.Data, 1), actual);
            }
            finally { initMsg.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
            Assert.Equal(200, actual.Count);

            // Wave 2: delete 150 emitted groups in scattered staged batches via OnRecieve so retractions emit BEFORE Watermark(2)
            var firstDeleteChunkDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int deleteChunks = 0;
            op.StagedDrainChunkHookForTests = _ =>
            {
                if (Interlocked.Increment(ref deleteChunks) == 2)
                {
                    // Chunk 1 has already completed and written its delete retraction batch to the drain channel
                    firstDeleteChunkDone.TrySetResult();
                }
            };

            int preWatermarkRetractionCount = 0;
            for (int batchIdx = 0; batchIdx < 6; batchIdx++)
            {
                var delRows = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 25; i++)
                {
                    long k = batchIdx * 25 + i;
                    delRows.Add((new object?[] { k, k * 10 }, -1));
                }
                var delMsg = CreateMessage(delRows, 2);
                try
                {
                    var batches = await CollectDirect(op.OnRecieve(delMsg.Data, 1), actual);
                    foreach (var b in batches)
                    {
                        preWatermarkRetractionCount += b.Values.Count(w => w < 0);
                    }
                }
                finally { delMsg.Data.Data.Return(); }
            }

            // Wait deterministically for chunk 1 of the active delete drain to publish retractions before sending reinserts
            await firstDeleteChunkDone.Task.WaitAsync(TimeSpan.FromSeconds(15));
            op.StagedDrainChunkHookForTests = null;

            // Re-insert 50 of the deleted groups with new values in later staged batches (also pumps pending delete retractions)
            for (int batchIdx = 0; batchIdx < 2; batchIdx++)
            {
                var reinsertRows = new List<(object?[] row, int weight)>();
                for (int i = 0; i < 25; i++)
                {
                    long k = batchIdx * 25 + i;
                    reinsertRows.Add((new object?[] { k, k * 100 }, 1));
                }
                var reinMsg = CreateMessage(reinsertRows, 2);
                try
                {
                    var batches = await CollectDirect(op.OnRecieve(reinMsg.Data, 1), actual);
                    foreach (var b in batches)
                    {
                        preWatermarkRetractionCount += b.Values.Count(w => w < 0);
                    }
                }
                finally { reinMsg.Data.Data.Return(); }
            }

            // Assert receive-triggered swaps and delete retractions arrived BEFORE watermark
            Assert.True(op.StagedSwapsCount >= 2, $"Expected receive-time swaps before watermark, got {op.StagedSwapsCount}");
            Assert.True(preWatermarkRetractionCount > 0, "Expected delete retractions to emit during background drain before Watermark(2).");

            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), actual);

            Assert.Equal(100, actual.Count); // 50 reinserted (0..49) + 50 untouched (150..199)
            for (long k = 0; k < 50; k++)
            {
                Assert.True(actual.TryGetValue($"{k}|1|{k * 100}", out long w) && w == 1);
            }
            for (long k = 50; k < 150; k++)
            {
                Assert.DoesNotContain(actual.Keys, s => s.StartsWith($"{k}|", StringComparison.Ordinal));
            }
            for (long k = 150; k < 200; k++)
            {
                Assert.True(actual.TryGetValue($"{k}|1|{k * 10}", out long w) && w == 1);
            }
        }

        [Fact]
        public async Task StagedExactRowCancellationAndWeightMergingMatchDirect()
        {
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1), MinMeasure(1), MaxMeasure(1), CountDistinctMeasure(1) });
            var op = await Start(relation, minSwapBytes: 1024 * 1024, drainPages: 2);

            // Exact same rows arrive across batches: +1 then +1 (merged to +2), and +1 then -1 (cancelled to 0)
            await op.SendAsync(CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, 10L }, 1),
                (new object?[] { 2L, 20L }, 1),
                (new object?[] { 3L, 30L }, 1),
            }, 2));
            await op.SendAsync(CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, 10L }, 1),   // weight becomes +2
                (new object?[] { 2L, 20L }, -1),  // cancels to 0 in StagedTree
                (new object?[] { 3L, 40L }, 1),   // second distinct value in group 3
            }, 2));

            await SendWatermark(op, new Dictionary<string, AbstractWatermarkValue>() { { "src", LongWatermarkValue.Create(1) } });
            var actual = new Dictionary<string, long>();
            await DrainUntil<Watermark>(actual);

            Assert.Equal(2, actual.Count);
            Assert.Equal(1L, actual["1|2|20|10|10|1"]);
            Assert.Equal(1L, actual["3|2|70|30|40|2"]);
        }

        [Fact]
        public async Task NaturalEscalationViaCacheMissesActivatesStagedAndClearsOnWatermark()
        {
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 64 * 1024, drainPages: 4);

            // Seed enough distinct string groups so _tree spans > 1,200 leaf pages (far exceeding 32-page cache)
            var rng = new Random(77);
            const int distinctKeys = 16_000;
            const int batchSize = 500;
            var batch = new List<(object?[] row, int weight)>(batchSize);
            string keyPad = new string('k', 48);
            bool sawTier2 = false;
            bool sawTier3 = false;

            for (int round = 0; round < 160; round++)
            {
                batch.Clear();
                for (int i = 0; i < batchSize; i++)
                {
                    int k = rng.Next(0, distinctKeys);
                    batch.Add((new object?[] { $"{keyPad}_{k:D6}", 1L }, 1));
                }
                var msg = CreateMessage(batch, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(msg.Data, 1));
                }
                finally
                {
                    msg.Data.Data.Return();
                }
                if (op.IsBufferingForTests)
                {
                    sawTier2 = true;
                }
                if (op.IsStagedActiveForTests)
                {
                    sawTier3 = true;
                    if (op.StagedSwapsCount > 0)
                    {
                        break;
                    }
                }
            }

            Assert.True(sawTier2, "Expected Tier-2 buffering to engage on scattered keys.");
            Assert.True(sawTier3, $"Expected Tier-3 staging to escalate naturally (cache misses={op.PrimaryCacheMissesForTests}).");
            Assert.True(op.StagedSwapsCount > 0, "Expected at least one staged swap after escalation.");

            var actual = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
            Assert.False(op.IsBufferingForTests);
            Assert.False(op.IsStagedActiveForTests);
            Assert.False(op.HasDeferredRows);
            Assert.NotEmpty(actual);
        }

        [Fact]
        public async Task NaturalEscalationViaLowDensityByteCeiling()
        {
            _cachePageCount = 4096;
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure() });
            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 128 * 1024, drainPages: 4);

            // Populate > 500 leaves with 64-byte string keys so a 400-row byte-ceiling flush hits < 4 rows/leaf
            string keyPad = new string('g', 56);
            var seedRows = new List<(object?[] row, int weight)>(500);
            for (int k = 0; k < 6_000; k++)
            {
                seedRows.Add((new object?[] { $"{keyPad}_{k:D6}", "s" }, 1));
                if (seedRows.Count == 500)
                {
                    var m = CreateMessage(seedRows, 2);
                    try
                    {
                        await DrainDirect(op.OnRecieve(m.Data, 1));
                    }
                    finally { m.Data.Data.Return(); }
                    seedRows.Clear();
                }
            }

            // Send scattered wide rows (~40 KB payload, >= 64 rows per batch so Tier-2 latches) to hit MaxPendingBytes (16 MB) at ~400 rows (< 4 rows/leaf)
            string widePayload = new string('x', 40_000);
            var rng = new Random(99);
            bool escalated = false;
            for (int r = 0; r < 60 && !escalated; r++)
            {
                var wideRows = new List<(object?[] row, int weight)>(100);
                for (int i = 0; i < 100; i++)
                {
                    int k = rng.Next(0, 6_000);
                    wideRows.Add((new object?[] { $"{keyPad}_{k:D6}", widePayload }, 1));
                }
                var m = CreateMessage(wideRows, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(m.Data, 1));
                }
                finally { m.Data.Data.Return(); }
                if (op.IsStagedActiveForTests)
                {
                    escalated = true;
                }
            }

            Assert.True(escalated, "Expected low-density Tier-2 byte-ceiling flush to escalate to Tier-3.");
            var actual = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
            Assert.False(op.IsStagedActiveForTests);
        }

        [Fact]
        public async Task CacheResidentScatterLatchesTier2ButNeverEscalates()
        {
            _cachePageCount = 4096;
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1), MinMeasure(1) });
            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 64 * 1024, drainPages: 4);

            // 6,000 groups across a few hundred leaves, far below the 4,096-page cache
            for (int start = 0; start < 6_000; start += 500)
            {
                var seed = CreateMessage(Enumerable.Range(start, 500).Select(k => ((object?[])new object?[] { (long)k, 1L }, 1)).ToList(), 2);
                try
                {
                    await DrainDirect(op.OnRecieve(seed.Data, 1));
                }
                finally { seed.Data.Data.Return(); }
            }

            var rng = new Random(4242);
            bool sawTier2 = false;
            for (int round = 0; round < 80; round++)
            {
                var rows = new List<(object?[] row, int weight)>(200);
                for (int i = 0; i < 200; i++)
                {
                    rows.Add((new object?[] { (long)rng.Next(0, 6_000), (long)rng.Next(0, 100) }, 1));
                }
                var msg = CreateMessage(rows, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(msg.Data, 1));
                }
                finally { msg.Data.Data.Return(); }
                sawTier2 |= op.IsBufferingForTests;
                Assert.False(op.IsStagedActiveForTests, $"Cache-resident scatter escalated to Tier-3 at round {round} (misses={op.PrimaryCacheMissesForTests}).");
            }

            Assert.True(sawTier2, "Scattered keys must latch Tier-2 so this test actually exercises the escalation gate.");
            Assert.Equal(0, op.StagedSwapsCount);
        }

        [Fact]
        public async Task GlobalAndComputedGroupAggregatesDisableStagedCleanly()
        {
            // Case 1: Global aggregate (0 group columns) — Tier-2 works, Tier-3 refused, empty-input default row emitted
            var globalRel = MakeAggregate(
                inputColumns: 1,
                groupExpressions: new List<Expression>(),
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(0) });
            var globalOp = await Start(globalRel, buffering: true, stageEveryBatch: true, deferEveryBatch: true);
            Assert.False(globalOp.IsStagedSupportedForTests);
            Assert.False(globalOp.IsStagedActiveForTests);

            var emptyGlobal = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(globalOp, MakeWatermark(1)), emptyGlobal);
            Assert.Single(emptyGlobal);
            Assert.Equal(1L, emptyGlobal["0|null"]);

            var globalMsg = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 10L }, 1),
                (new object?[] { 20L }, 1),
            }, 1);
            try
            {
                await DrainDirect(globalOp.OnRecieve(globalMsg.Data, 1));
            }
            finally { globalMsg.Data.Data.Return(); }
            Assert.True(globalOp.HasDeferredRows, "Expected Tier-2 buffering to engage for global aggregate.");
            Assert.False(globalOp.IsStagedActiveForTests);

            await CollectDirect(InvokeOnWatermark(globalOp, MakeWatermark(2)), emptyGlobal);
            Assert.Single(emptyGlobal);
            Assert.Equal(1L, emptyGlobal["2|30"]);
            Assert.Equal(0, globalOp.StagedSwapsCount);

            // Case 2: Computed group expression (c0 + 1) — Tier-2 buffers, Tier-3 refused
            var computedExpr = new ScalarFunction()
            {
                ExtensionUrn = FunctionsArithmetic.Urn,
                ExtensionName = FunctionsArithmetic.Add,
                Arguments = new List<Expression>() { Field(0), new NumericLiteral() { Value = 1 } }
            };
            var computedRel = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { computedExpr },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var computedOp = await Start(computedRel, buffering: true, stageEveryBatch: true, deferEveryBatch: true);
            Assert.False(computedOp.IsStagedSupportedForTests);

            var computedMsg = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, 5L }, 1),
                (new object?[] { 1L, 7L }, 1),
                (new object?[] { 2L, 3L }, 1),
            }, 2);
            try
            {
                await DrainDirect(computedOp.OnRecieve(computedMsg.Data, 1));
            }
            finally { computedMsg.Data.Data.Return(); }
            Assert.True(computedOp.HasDeferredRows, "Expected Tier-2 buffering to engage for computed group aggregate.");
            Assert.False(computedOp.IsStagedActiveForTests);

            var computedOut = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(computedOp, MakeWatermark(1)), computedOut);
            Assert.Equal(2, computedOut.Count);
            Assert.Equal(1L, computedOut["2|2|12"]);
            Assert.Equal(1L, computedOut["3|1|3"]);
            Assert.Equal(0, computedOp.StagedSwapsCount);

            // Case 3: Mixed direct + computed group keys and nested StructReferenceSegment (Child != null) both refuse Tier-3
            var mixedRel = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0), computedExpr },
                measures: new List<AggregateMeasure>() { CountMeasure() });
            await using var mixedOp = new BulkAggregateOperator(mixedRel, FunctionsRegister, new ExecutionDataflowBlockOptions());
            Assert.False(mixedOp.IsStagedSupportedForTests);

            var nestedField = new DirectFieldReference()
            {
                ReferenceSegment = new StructReferenceSegment()
                {
                    Field = 0,
                    Child = new StructReferenceSegment() { Field = 0 }
                }
            };
            var nestedRel = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { nestedField },
                measures: new List<AggregateMeasure>() { CountMeasure() });
            await using var nestedOp = new BulkAggregateOperator(nestedRel, FunctionsRegister, new ExecutionDataflowBlockOptions());
            Assert.False(nestedOp.IsStagedSupportedForTests);
        }

        [Fact]
        public async Task DuplicateDirectGroupKeysDeduplicateKeyOrderAndStageCleanly()
        {
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0), Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, minSwapBytes: 256, drainPages: 1);

            Assert.True(op.IsStagedSupportedForTests);
            await op.SendAsync(CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 10L, 5L }, 1),
                (new object?[] { 20L, 7L }, 1),
                (new object?[] { 10L, 3L }, 1),
            }, 2));
            await SendWatermark(op, new Dictionary<string, AbstractWatermarkValue>() { { "src", LongWatermarkValue.Create(1) } });
            var actual = new Dictionary<string, long>();
            await DrainUntil<Watermark>(actual);

            Assert.Equal(2, actual.Count);
            Assert.Equal(1L, actual["10|10|2|8"]);
            Assert.Equal(1L, actual["20|20|1|7"]);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task GroupsOnAReferenceAreEmittedAtACheckpointWithoutAWatermark(bool reference)
        {
            var relation = MakeAggregate(
                inputColumns: 3,
                groupExpressions: new List<Expression>() { Field(0), Field(1) },
                measures: new List<AggregateMeasure>() { SumMeasure(2) });
            if (reference)
            {
                // As the rewrite marks an aggregate that groups on a reference
                relation.Hint.Optimizations.Properties["GROUPS_ON_REFERENCE"] = "true";
            }
            var op = await Start(relation, buffering: false, stageEveryBatch: false);
            object Group(ulong row) => reference ? new RowRefValue(row) : (long)row;
            var msg = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, Group(100), 10L }, 1),
                (new object?[] { 1L, Group(100), 5L }, 1),
                (new object?[] { 2L, Group(200), 20L }, 1),
            }, 3);
            try
            {
                await DrainDirect(op.OnRecieve(msg.Data, 1));
            }
            finally { msg.Data.Data.Return(); }

            // No watermark came before the checkpoint
            int rows = 0;
            await foreach (var batch in InvokeOnCheckpointFlush(op))
            {
                batch.Rent(1);
                rows += batch.Data.Count;
                batch.Return();
            }
            await op.OnCheckpoint();

            // A row behind a retired reference is freed after the checkpoint
            Assert.Equal(reference ? 2 : 0, rows);

            // The watermark emits what is left, nothing twice
            int late = 0;
            await foreach (var batch in InvokeOnWatermark(op, MakeWatermark(1)))
            {
                batch.Rent(1);
                late += batch.Data.Count;
                batch.Return();
            }
            Assert.Equal(reference ? 0 : 2, late);
        }

        [Theory]
        [InlineData(true, true, false)]
        [InlineData(false, false, true)]
        public async Task GroupsOnAReferenceAreEmittedAtACheckpointWhenDeferredOrStaged(bool buffering, bool stageEveryBatch, bool deferEveryBatch)
        {
            var relation = MakeAggregate(
                inputColumns: 3,
                groupExpressions: new List<Expression>() { Field(0), Field(1) },
                measures: new List<AggregateMeasure>() { SumMeasure(2) });
            // As the rewrite marks an aggregate that groups on a reference
            relation.Hint.Optimizations.Properties["GROUPS_ON_REFERENCE"] = "true";
            var op = await Start(relation, buffering: buffering, stageEveryBatch: stageEveryBatch, deferEveryBatch: deferEveryBatch);
            var msg = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, new RowRefValue(100), 10L }, 1),
                (new object?[] { 2L, new RowRefValue(200), 20L }, 1),
            }, 3);
            try
            {
                await DrainDirect(op.OnRecieve(msg.Data, 1));
            }
            finally { msg.Data.Data.Return(); }

            int rows = 0;
            await foreach (var batch in InvokeOnCheckpointFlush(op))
            {
                batch.Rent(1);
                rows += batch.Data.Count;
                batch.Return();
            }
            await op.OnCheckpoint();

            // Deferred or staged groups go out at the checkpoint too
            Assert.Equal(2, rows);
        }

        [Fact]
        public async Task CheckpointFlushAndLockingPrepareFlushStagedAndGuardOnCheckpoint()
        {
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, minSwapBytes: 1024 * 1024, drainPages: 2);

            var msg = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, 10L }, 1),
                (new object?[] { 2L, 20L }, 1),
            }, 2);
            try
            {
                await DrainDirect(op.OnRecieve(msg.Data, 1));
            }
            finally { msg.Data.Data.Return(); }

            Assert.True(op.HasDeferredRows);
            // Guard: calling OnCheckpoint directly while staged data is pending must throw
            await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());

            // OnCheckpointFlush flushes staged data and allows OnCheckpoint to succeed
            var flushed = new Dictionary<string, long>();
            await CollectDirect(InvokeOnCheckpointFlush(op), flushed);
            Assert.False(op.HasDeferredRows);
            await op.OnCheckpoint();

            // Stage another batch and verify OnLockingEventPrepare flushes it
            var msg2 = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 3L, 30L }, 1),
            }, 2);
            try
            {
                await DrainDirect(op.OnRecieve(msg2.Data, 1));
            }
            finally { msg2.Data.Data.Return(); }

            Assert.True(op.HasDeferredRows);
            await CollectDirect(InvokeOnLockingEventPrepare(op), flushed);
            Assert.False(op.HasDeferredRows);

            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), flushed);
            Assert.Equal(3, flushed.Count);
            Assert.Equal(1L, flushed["1|1|10"]);
            Assert.Equal(1L, flushed["2|1|20"]);
            Assert.Equal(1L, flushed["3|1|30"]);
        }

        [Fact]
        public async Task NonZeroIterationFlushesStagedFirstAndTier2SeparatesIterations()
        {
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, buffering: true, stageEveryBatch: true, minSwapBytes: 1024 * 1024, drainPages: 2);

            // Emit initial group 1 and group 2 at watermark 1 (iteration 0)
            var initMsg = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, 10L }, 1),
                (new object?[] { 2L, 20L }, 1),
            }, 2, iteration: 0);
            try
            {
                await DrainDirect(op.OnRecieve(initMsg.Data, 1));
            }
            finally { initMsg.Data.Data.Return(); }

            var state = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), state);
            Assert.Equal(2, state.Count);

            // Stage delete of group 1 at iteration 0
            var delIter0 = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, 10L }, -1),
            }, 2, iteration: 0);
            try
            {
                await DrainDirect(op.OnRecieve(delIter0.Data, 1));
            }
            finally { delIter0.Data.Data.Return(); }
            Assert.True(op.HasDeferredRows);

            // Now send delete of group 2 at iteration 1 -> must flush staged iter-0 FIRST with iteration=0, then emit iter-1 with iteration=1
            var delIter1 = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 2L, 20L }, -1),
            }, 2, iteration: 1);
            var observedIterations = new List<uint>();
            try
            {
                await CollectDirect(op.OnRecieve(delIter1.Data, 1), state, observedIterations);
            }
            finally { delIter1.Data.Data.Return(); }

            Assert.Equal(new uint[] { 0u, 1u }, observedIterations);
            Assert.Empty(state);

            // Now test Tier-2 iteration separation (DeferEveryBatch = true, StageEveryBatch = false)
            op.StageEveryBatchForTests = false;
            op.DeferEveryBatchForTests = true;

            var t2Init = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 10L, 100L }, 1),
                (new object?[] { 20L, 200L }, 1),
            }, 2, iteration: 0);
            try
            {
                await CollectDirect(op.OnRecieve(t2Init.Data, 1), state);
            }
            finally { t2Init.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), state);
            Assert.Equal(2, state.Count);

            // Buffer iter=0 delete in Tier-2, then send iter=1 delete -> iter=0 must flush separately with iteration 0
            var t2Del0 = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 10L, 100L }, -1),
            }, 2, iteration: 0);
            var t2Iters = new List<uint>();
            try
            {
                await CollectDirect(op.OnRecieve(t2Del0.Data, 1), state, t2Iters);
            }
            finally { t2Del0.Data.Data.Return(); }
            Assert.Empty(t2Iters); // Still buffered in Tier-2

            var t2Del1 = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { 20L, 200L }, -1),
            }, 2, iteration: 1);
            try
            {
                await CollectDirect(op.OnRecieve(t2Del1.Data, 1), state, t2Iters);
            }
            finally { t2Del1.Data.Data.Return(); }
            // Receiving iter=1 must have flushed iter=0 with iteration=0!
            Assert.Single(t2Iters);
            Assert.Equal(0u, t2Iters[0]);

            // Flushing Tier-2 now emits iter=1 with iteration=1
            await CollectDirect(InvokeOnCheckpointFlush(op), state, t2Iters);
            Assert.Equal(new uint[] { 0u, 1u }, t2Iters);
            Assert.Empty(state);
        }

        [Fact]
        public async Task EarlyConsumerStopFailsClosedUntilRestore()
        {
            string testDir = Path.Combine(_directory, "early_stop_" + Guid.NewGuid().ToString("N"));
            string stateDir = Path.Combine(testDir, "state");
            string tmpDir = Path.Combine(testDir, "tmp");
            Directory.CreateDirectory(stateDir);
            Directory.CreateDirectory(tmpDir);
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(stateDir)
            });
            var stateOptions = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = tmpDir },
                DefaultBPlusTreePageSizeBytes = 1024
            };
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            })
            {
                StagedTreeBufferingOverride = true,
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1024 * 1024,
                StagedTreeDrainPagesOverride = 1
            };
            op.Setup("early_stop_stream", "agg1");
            op.CreateBlock();

            using var streamMemory = new StreamMemoryManager("early_stop_stream");
            using var smMeter = new Meter("early-stop-sm");
            var streamMetrics = new StreamMetrics("early_stop_stream");
            using (var sm = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, smMeter, "early_stop_stream", GlobalMemoryManager.Instance))
            {
                await sm.InitializeAsync();
                VertexHandler MakeVh() => new VertexHandler(
                    "early_stop_stream",
                    "agg1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    streamMetrics.GetOrCreateVertexMeter("agg1", () => ""),
                    sm.GetOrCreateClient("agg1"),
                    NullLoggerFactory.Instance,
                    streamMemory.CreateOperatorMemoryManager("agg1"),
                    (_, _) => Task.CompletedTask);

                await op.Initialize("agg1", 0, 0, MakeVh(), null);

                // Emit 150 groups at watermark 1 so deleting them produces multiple drained chunks & delete batches
                var initRows = Enumerable.Range(0, 150).Select(i => ((object?[])new object?[] { (long)i, (long)i }, 1)).ToList();
                var initMsg = CreateMessage(initRows, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(initMsg.Data, 1));
                }
                finally { initMsg.Data.Data.Return(); }

                var state = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), state);
                Assert.Equal(150, state.Count);
                await op.OnCheckpoint();
                await sm.CheckpointAsync();

                // Stage deletions for all 150 groups
                var delRows = Enumerable.Range(0, 150).Select(i => ((object?[])new object?[] { (long)i, (long)i }, -1)).ToList();
                var delMsg = CreateMessage(delRows, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(delMsg.Data, 1));
                }
                finally { delMsg.Data.Data.Return(); }

                // Start flushing and stop consuming after the very first delete batch
                int taken = 0;
                await foreach (var batch in InvokeOnCheckpointFlush(op))
                {
                    taken++;
                    break;
                }
                Assert.Equal(1, taken);

                // Operator must fail-closed on checkpoint until restored
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
                Assert.Contains("aborted", ex.Message, StringComparison.OrdinalIgnoreCase);

                // Restore clears aborted state, recovers committed Checkpoint-1 groups intact, and leaks zero native bytes
                await op.DisposeAsync();
                await sm.InitializeAsync();
                await op.Initialize("agg1", 0, 0, MakeVh(), null);
                await op.OnCheckpoint();

                var probe = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { 10L, 5L }, 1) }, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(probe.Data, 1));
                }
                finally { probe.Data.Data.Return(); }
                var afterRestore = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), afterRestore);
                Assert.Equal(-1L, afterRestore["10|1|10"]);
                Assert.Equal(1L, afterRestore["10|2|15"]);

                await op.DisposeAsync();
            }

            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task DrainerFaultPropagatesReleasesLockAndRecoversOnRestore()
        {
            string testDir = Path.Combine(_directory, "drain_fault_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(testDir);
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(testDir, "p") });
            var stateOptions = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(testDir, "t") },
                DefaultBPlusTreePageSizeBytes = 1024
            };
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            })
            {
                StagedTreeBufferingOverride = true,
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 512,
                StagedTreeDrainPagesOverride = 1
            };
            op.Setup("drain_fault_stream", "agg1");
            op.CreateBlock();

            using var streamMemory = new StreamMemoryManager("drain_fault_stream");
            using var smMeter = new Meter("drain-fault-sm");
            var streamMetrics = new StreamMetrics("drain_fault_stream");
            using (var sm = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, smMeter, "drain_fault_stream", GlobalMemoryManager.Instance))
            {
                await sm.InitializeAsync();
                VertexHandler MakeVh() => new VertexHandler(
                    "drain_fault_stream",
                    "agg1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    streamMetrics.GetOrCreateVertexMeter("agg1", () => ""),
                    sm.GetOrCreateClient("agg1"),
                    NullLoggerFactory.Instance,
                    streamMemory.CreateOperatorMemoryManager("agg1"),
                    (_, _) => Task.CompletedTask);

                await op.Initialize("agg1", 0, 0, MakeVh(), null);

                var faultFired = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int calls = 0;
                op.StagedDrainChunkHookForTests = _ =>
                {
                    if (Interlocked.Increment(ref calls) == 1)
                    {
                        faultFired.TrySetResult();
                        throw new InvalidOperationException("injected aggregate drain failure");
                    }
                };

                var rows = Enumerable.Range(0, 200).Select(i => ((object?[])new object?[] { (long)i, (long)i * 2 }, 1)).ToList();
                var msg = CreateMessage(rows, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(msg.Data, 1));
                }
                finally { msg.Data.Data.Return(); }

                Assert.True(op.StagedSwapsCount >= 1);
                await faultFired.Task.WaitAsync(TimeSpan.FromSeconds(15));
                var drainTask = op.DrainTaskForTests;
                if (drainTask != null)
                {
                    await drainTask.ContinueWith(static _ => { }, TaskScheduler.Default).WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.True(drainTask.IsFaulted);
                }

                // Fault must surface on foreground OnRecieve as well as OnCheckpointFlush
                var nextMsg = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { 999L, 1L }, 1) }, 2);
                try
                {
                    var fgEx = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    {
                        await DrainDirect(op.OnRecieve(nextMsg.Data, 1));
                    });
                    Assert.Equal("injected aggregate drain failure", fgEx.Message);
                }
                finally { nextMsg.Data.Data.Return(); }

                // OnCheckpoint without restore must fail closed
                await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
                Assert.True(op.L1LockAvailableForTests);

                // Clear fault hook, restore, verify operator works cleanly and leaks zero native bytes
                op.StagedDrainChunkHookForTests = null;
                await op.DisposeAsync();
                await sm.InitializeAsync();
                await op.Initialize("agg1", 0, 0, MakeVh(), null);

                var msg2 = CreateMessage(new (object?[] row, int weight)[]
                {
                    (new object?[] { 7L, 42L }, 1),
                }, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(msg2.Data, 1));
                }
                finally { msg2.Data.Data.Return(); }

                var actual = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
                Assert.Single(actual);
                Assert.Equal(1L, actual["7|1|42"]);

                await op.DisposeAsync();
            }

            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReservoirMidDrainRollbackRestoresExactStateWithoutEphemeralGhosts()
        {
            string resDir = Path.Combine(_directory, "reservoir_" + Guid.NewGuid().ToString("N"));
            string stateDir = Path.Combine(resDir, "state");
            string tmpDir = Path.Combine(resDir, "tmp");
            Directory.CreateDirectory(stateDir);
            Directory.CreateDirectory(tmpDir);

            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(stateDir)
            });
            var stateOptions = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = tmpDir },
                DefaultBPlusTreePageSizeBytes = 1024
            };
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1), MinMeasure(1), MaxMeasure(1) });
            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            })
            {
                StagedTreeBufferingOverride = true,
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 512,
                StagedTreeDrainPagesOverride = 1
            };
            op.Setup("agg_stream", "agg1");
            op.CreateBlock();

            try
            {
                using var meter1 = new Meter("reservoir-agg-test-1");
                using var opMeter1 = new Meter("op-agg-test-1");
                using var streamMemory1 = new StreamMemoryManager("agg_stream");
                var streamMetrics1 = new StreamMetrics("agg_stream");
                using (var sm1 = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, meter1, "agg_stream", GlobalMemoryManager.Instance))
                {
                    await sm1.InitializeAsync();
                    var vh1 = new VertexHandler(
                        "agg_stream",
                        "agg1",
                        (_, _) => { },
                        (_, _, _) => Task.CompletedTask,
                        streamMetrics1.GetOrCreateVertexMeter("agg1", () => ""),
                        sm1.GetOrCreateClient("agg1"),
                        NullLoggerFactory.Instance,
                        new OperatorMemoryManager("agg_stream", "agg1", opMeter1, streamMemory1),
                        (_, _) => Task.CompletedTask);
                    await op.Initialize("agg1", 0, 0, vh1, null);

                    // Checkpoint 1: commit groups 0..9 with values 10..19
                    var cp1Rows = Enumerable.Range(0, 10).Select(i => ((object?[])new object?[] { (long)i, (long)(10 + i) }, 1)).ToList();
                    var m1 = CreateMessage(cp1Rows, 2);
                    try
                    {
                        await DrainDirect(op.OnRecieve(m1.Data, 1));
                    }
                    finally { m1.Data.Data.Return(); }

                    var emitted = new Dictionary<string, long>();
                    await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), emitted);
                    await op.OnCheckpoint();
                    await sm1.CheckpointAsync();
                    Assert.Equal(10, emitted.Count);

                    // Hold chunk 1 of agg_stg_0 so a second batch populates agg_stg_1 too, then chunk 2 faults
                    var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    using var releaseChunk1 = new ManualResetEventSlim(false);
                    int chunkCalls = 0;
                    op.StagedDrainChunkHookForTests = _ =>
                    {
                        int call = Interlocked.Increment(ref chunkCalls);
                        if (call == 1)
                        {
                            chunk1Entered.TrySetResult();
                            Assert.True(releaseChunk1.Wait(TimeSpan.FromSeconds(15)), "Chunk 1 gate timed out.");
                        }
                        else if (call == 2)
                        {
                            throw new InvalidOperationException("mid-drain crash");
                        }
                    };

                    var crashRows1 = Enumerable.Range(100, 300).Select(i => ((object?[])new object?[] { (long)i, (long)(i * 1000) }, 1)).ToList();
                    var mCrash1 = CreateMessage(crashRows1, 2);
                    try
                    {
                        await DrainDirect(op.OnRecieve(mCrash1.Data, 1));
                    }
                    finally { mCrash1.Data.Data.Return(); }
                    await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));

                    // Stage into the second ephemeral tree (agg_stg_1) while agg_stg_0 is draining
                    var crashRows2 = Enumerable.Range(400, 200).Select(i => ((object?[])new object?[] { (long)i, (long)(i * 1000) }, 1)).ToList();
                    var mCrash2 = CreateMessage(crashRows2, 2);
                    try
                    {
                        await DrainDirect(op.OnRecieve(mCrash2.Data, 1));
                    }
                    finally { mCrash2.Data.Data.Return(); }

                    releaseChunk1.Set();
                    var crashEx = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    {
                        await DrainDirect(InvokeOnCheckpointFlush(op));
                    });
                    Assert.Equal("mid-drain crash", crashEx.Message);
                    Assert.Equal(2, chunkCalls);
                    await op.DisposeAsync();
                }

                // Generation 2: recover from ReservoirPersistentStorage checkpoint 1 on the reused operator instance
                op.StagedDrainChunkHookForTests = null;
                using var meter2 = new Meter("reservoir-agg-test-2");
                using var opMeter2 = new Meter("op-agg-test-2");
                using var streamMemory2 = new StreamMemoryManager("agg_stream");
                var streamMetrics2 = new StreamMetrics("agg_stream");
                using var sm2 = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, meter2, "agg_stream", GlobalMemoryManager.Instance);
                await sm2.InitializeAsync();
                var vh2 = new VertexHandler(
                    "agg_stream",
                    "agg1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    streamMetrics2.GetOrCreateVertexMeter("agg1", () => ""),
                    sm2.GetOrCreateClient("agg1"),
                    NullLoggerFactory.Instance,
                    new OperatorMemoryManager("agg_stream", "agg1", opMeter2, streamMemory2),
                    (_, _) => Task.CompletedTask);
                await op.Initialize("agg1", 0, 0, vh2, null);

                // Probe ALL dirty crash keys 100..599 with fresh value 7 to prove neither _tree nor _sharedTrees kept any pre-rollback rows
                var probeDirty = Enumerable.Range(100, 500).Select(i => ((object?[])new object?[] { (long)i, 7L }, 1)).ToList();
                var mProbe = CreateMessage(probeDirty, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(mProbe.Data, 1));
                }
                finally { mProbe.Data.Data.Return(); }

                var afterRestore = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), afterRestore);
                Assert.Equal(500, afterRestore.Count);
                for (long k = 100; k < 600; k++)
                {
                    Assert.True(afterRestore.TryGetValue($"{k}|1|7|7|7", out long w) && w == 1,
                        $"Dirty key {k} retained pre-rollback primary or shared-tree state.");
                }

                // And verify group 0 from Checkpoint 1 is still intact by updating it
                var mUpdate0 = CreateMessage(new (object?[] row, int weight)[]
                {
                    (new object?[] { 0L, 5L }, 1),
                }, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(mUpdate0.Data, 1));
                }
                finally { mUpdate0.Data.Data.Return(); }

                var updateOut = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(3)), updateOut);
                Assert.Equal(-1L, updateOut["0|1|10|10|10"]);
                Assert.Equal(1L, updateOut["0|2|15|5|10"]);

                await op.DisposeAsync();
            }
            finally
            {
                await op.DisposeAsync();
            }
        }

        [Fact]
        public async Task DisposeAsyncWhileDrainerBlockedOnFullChannelCompletesCleanly()
        {
            string testDir = Path.Combine(_directory, "full_chan_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(testDir);
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(testDir, "p") });
            var stateOptions = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(testDir, "t") },
                DefaultBPlusTreePageSizeBytes = 512
            };
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            })
            {
                StagedTreeBufferingOverride = true,
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 512,
                StagedTreeDrainPagesOverride = 1
            };
            op.Setup("full_chan_stream", "agg1");
            op.CreateBlock();

            using var streamMemory = new StreamMemoryManager("full_chan_stream");
            using var smMeter = new Meter("full-chan-sm");
            var streamMetrics = new StreamMetrics("full_chan_stream");
            using (var sm = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, smMeter, "full_chan_stream", GlobalMemoryManager.Instance))
            {
                await sm.InitializeAsync();
                var vh = new VertexHandler(
                    "full_chan_stream",
                    "agg1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    streamMetrics.GetOrCreateVertexMeter("agg1", () => ""),
                    sm.GetOrCreateClient("agg1"),
                    NullLoggerFactory.Instance,
                    streamMemory.CreateOperatorMemoryManager("agg1"),
                    (_, _) => Task.CompletedTask);
                await op.Initialize("agg1", 0, 0, vh, null);

                // Emit 800 wide-key groups (~100 bytes/key -> >150 leaf pages at 512B/page, far above DrainChannelCapacity=64)
                string pad = new string('p', 96);
                var initRows = Enumerable.Range(0, 800).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", (long)i }, 1)).ToList();
                var initMsg = CreateMessage(initRows, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(initMsg.Data, 1));
                }
                finally { initMsg.Data.Data.Return(); }

                var emitted = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), emitted);
                Assert.Equal(800, emitted.Count);

                var blockedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.ChannelWriteBlockedHookForTests = () => blockedTcs.TrySetResult();

                // Stage deletions for all 800 groups in one batch so StartStagedDrain launches background drainer
                var delRows = Enumerable.Range(0, 800).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", (long)i }, -1)).ToList();
                var delMsg = CreateMessage(delRows, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(delMsg.Data, 1));
                }
                finally { delMsg.Data.Data.Return(); }

                // Wait bounded for drainer to hit full-channel backpressure
                var completed = await Task.WhenAny(blockedTcs.Task, Task.Delay(TimeSpan.FromSeconds(15)));
                Assert.Same(blockedTcs.Task, completed);
                Assert.True(op.ChannelWritesBlockedForTests >= 1);

                // DisposeAsync must cancel, drain unread channel batches, release all native buffers, and finish promptly
                var disposeTask = op.DisposeAsync().AsTask();
                var done = await Task.WhenAny(disposeTask, Task.Delay(TimeSpan.FromSeconds(15)));
                Assert.Same(disposeTask, done);
                await disposeTask;
            }

            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task DisableStagedTreeSwitchWiringControlsOperatorDefaults()
        {
            Assert.Equal(BulkAggregateOperator.DisableStagedTreeSwitchName, BulkAggregateOperator.StagedDefaults.DisableSwitchName);

            // Toggle an isolated switch name to test StagedTreeDefaults without mutating the process-wide switch
            string isolatedSwitch = $"FlowtideDotNet.TestBulkAggSwitch.{Guid.NewGuid():N}";
            AppContext.SetSwitch(isolatedSwitch, false);
            Assert.True(new StagedTreeDefaults(isolatedSwitch).Buffering);
            AppContext.SetSwitch(isolatedSwitch, true);
            Assert.False(new StagedTreeDefaults(isolatedSwitch).Buffering);

            // Verify real operator wires directly to BulkAggregateOperator.StagedDefaults without per-instance override
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            });
            _operators.Add(op);
            Assert.Same(BulkAggregateOperator.StagedDefaults, op.CoordinatorDefaultsForTests);
            op.LinkTo(_outputBlock, new DataflowLinkOptions());
            await InitializeOperator(op);

            bool prevBuffering = BulkAggregateOperator.StagedTreeBuffering;
            try
            {
                BulkAggregateOperator.StagedTreeBuffering = false;
                string keyPad = new string('s', 48);
                var rng = new Random(555);
                var batch = new List<(object?[] row, int weight)>(500);
                bool sawTier2 = false;
                for (int round = 0; round < 60; round++)
                {
                    batch.Clear();
                    for (int i = 0; i < 500; i++)
                    {
                        batch.Add((new object?[] { $"{keyPad}_{rng.Next(0, 12_000):D6}", 1L }, 1));
                    }
                    var msg = CreateMessage(batch, 2);
                    try
                    {
                        await DrainDirect(op.OnRecieve(msg.Data, 1));
                    }
                    finally { msg.Data.Data.Return(); }
                    sawTier2 |= op.IsBufferingForTests;
                    Assert.False(op.IsStagedActiveForTests, "Disabled StagedTreeBuffering must refuse Tier-3 escalation.");
                }
                Assert.True(sawTier2, "Disabled Tier-3 must still allow Tier-2 buffering.");
                Assert.Equal(0, op.StagedSwapsCount);
            }
            finally
            {
                BulkAggregateOperator.StagedTreeBuffering = prevBuffering;
            }
        }

        [Fact]
        public async Task DormantHotPathHasZeroCoordinatorAllocationOverhead()
        {
            _cachePageCount = 4096;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });

            // Default buffering: true on a dense cache-resident workload (dormant Tier-2 and Tier-3)
            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false);
            var warmRows = Enumerable.Range(0, 100).Select(i => ((object?[])new object?[] { (long)(i % 10), 1L }, 1)).ToList();
            for (int i = 0; i < 5; i++)
            {
                var wm = CreateMessage(warmRows, 2);
                try { await DrainDirect(op.OnRecieve(wm.Data, 1)); } finally { wm.Data.Data.Return(); }
            }
            Assert.False(op.IsBufferingForTests);
            Assert.False(op.IsStagedActiveForTests);

            // Pre-bind reflection delegates and warm once
            var flushDelegate = (Func<IAsyncEnumerable<StreamEventBatch>>)Delegate.CreateDelegate(
                typeof(Func<IAsyncEnumerable<StreamEventBatch>>),
                op,
                typeof(BulkAggregateOperator).GetMethod("OnCheckpointFlush", BindingFlags.Instance | BindingFlags.NonPublic)!);
            var prepareDelegate = (Func<IAsyncEnumerable<StreamEventBatch>>)Delegate.CreateDelegate(
                typeof(Func<IAsyncEnumerable<StreamEventBatch>>),
                op,
                typeof(BulkAggregateOperator).GetMethod("OnLockingEventPrepare", BindingFlags.Instance | BindingFlags.NonPublic)!);
            _ = flushDelegate();
            _ = prepareDelegate();

            long beforeFlush = GC.GetAllocatedBytesForCurrentThread();
            var flushStream = flushDelegate();
            var prepareStream = prepareDelegate();
            long flushAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeFlush;
            Assert.Same(EmptyAsyncEnumerable<StreamEventBatch>.Instance, flushStream);
            Assert.Same(EmptyAsyncEnumerable<StreamEventBatch>.Instance, prepareStream);
            Assert.Equal(0L, flushAlloc);

            // Verify dormant coordinator.OnWatermark() returns the empty singleton with zero allocation
            var coordField = typeof(BulkAggregateOperator).GetField("_stagedCoordinator", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var coordinator = (StagedTreeCoordinator)coordField.GetValue(op)!;
            _ = coordinator.OnWatermark();
            long beforeWm = GC.GetAllocatedBytesForCurrentThread();
            var wmStream = coordinator.OnWatermark();
            long wmAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeWm;
            Assert.Same(EmptyAsyncEnumerable<StreamEventBatch>.Instance, wmStream);
            Assert.Equal(0L, wmAlloc);

            // Verify dormant OnRecieve returns the direct ProcessBatch iterator without any coordinator wrapper allocation
            var probeMsg = CreateMessage(warmRows, 2);
            try
            {
                _ = op.OnRecieve(probeMsg.Data, 1);
                long beforeReceiveOn = GC.GetAllocatedBytesForCurrentThread();
                var enumOn = op.OnRecieve(probeMsg.Data, 1);
                long allocOn = GC.GetAllocatedBytesForCurrentThread() - beforeReceiveOn;

                op.StagedTreeBufferingOverride = false;
                _ = op.OnRecieve(probeMsg.Data, 1);
                long beforeReceiveOff = GC.GetAllocatedBytesForCurrentThread();
                var enumOff = op.OnRecieve(probeMsg.Data, 1);
                long allocOff = GC.GetAllocatedBytesForCurrentThread() - beforeReceiveOff;

                Assert.Equal(enumOff.GetType(), enumOn.GetType());
                Assert.Equal(allocOff, allocOn);
            }
            finally
            {
                probeMsg.Data.Data.Return();
            }
        }

        [Fact]
        public async Task EmitProjectionWithDroppedColumnsWorksAcrossStagedDeleteAndWatermark()
        {
            // Output columns before emit: [0: groupKey, 1: count, 2: sum]. Emit only [0, 2] (drops count at index 1).
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) },
                emit: new List<int>() { 0, 2 });
            var op = await Start(relation, minSwapBytes: 512, drainPages: 1);

            var initRows = Enumerable.Range(0, 60).Select(i => ((object?[])new object?[] { (long)i, (long)(i * 5) }, 1)).ToList();
            await op.SendAsync(CreateMessage(initRows, 2));
            await SendWatermark(op, new Dictionary<string, AbstractWatermarkValue>() { { "src", LongWatermarkValue.Create(1) } });
            var actual = new Dictionary<string, long>();
            await DrainUntil<Watermark>(actual);
            Assert.Equal(60, actual.Count);
            Assert.Equal(1L, actual["10|50"]);

            // Update half and delete half via staged drain
            var updateRows = new List<(object?[] row, int weight)>();
            for (long i = 0; i < 30; i++)
            {
                updateRows.Add((new object?[] { i, i * 5 }, -1)); // delete group
            }
            for (long i = 30; i < 60; i++)
            {
                updateRows.Add((new object?[] { i, 100L }, 1)); // update group
            }
            await op.SendAsync(CreateMessage(updateRows, 2));
            await SendWatermark(op, new Dictionary<string, AbstractWatermarkValue>() { { "src", LongWatermarkValue.Create(2) } });
            await DrainUntil<Watermark>(actual);

            Assert.Equal(30, actual.Count);
            for (long i = 30; i < 60; i++)
            {
                Assert.True(actual.TryGetValue($"{i}|{i * 5 + 100}", out long w) && w == 1);
            }
        }

        [Fact]
        public async Task SharedTreeMissesDriveNaturalEscalationForStatefulMeasures()
        {
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), MinMeasure(1), MaxMeasure(1) });
            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 64 * 1024, drainPages: 4);

            // Moderate group count (~200 groups -> _tree fits in ~5 pages), but many distinct wide string values per group
            // so SharedGroupValueTree spans > 1,200 leaf pages (far exceeding 32-page cache)
            var rng = new Random(314);
            string valPad = new string('v', 48);
            bool sawTier3 = false;
            var batch = new List<(object?[] row, int weight)>(500);
            for (int round = 0; round < 160 && !sawTier3; round++)
            {
                batch.Clear();
                for (int i = 0; i < 500; i++)
                {
                    long g = rng.Next(0, 200);
                    int v = rng.Next(0, 20_000);
                    batch.Add((new object?[] { g, $"{valPad}_{v:D6}" }, 1));
                }
                var msg = CreateMessage(batch, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(msg.Data, 1));
                }
                finally
                {
                    msg.Data.Data.Return();
                }
                if (op.IsStagedActiveForTests)
                {
                    sawTier3 = true;
                }
            }

            Assert.True(sawTier3, "Expected SharedGroupValueTree cache misses to escalate BulkAggregateOperator to Tier-3.");
            var actual = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
            Assert.False(op.IsStagedActiveForTests);
            Assert.NotEmpty(actual);
        }

        [Fact]
        public async Task EndPrimaryBatch_SharedTreeDenseRowsMustNotMaskScatteredPrimaryTree()
        {
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), MinMeasure(1) });
            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 64 * 1024, drainPages: 4);

            string keyPad = new string('k', 48);
            var seedRows = new List<(object?[] row, int weight)>(500);
            for (int k = 0; k < 6_000; k++)
            {
                seedRows.Add((new object?[] { $"{keyPad}_{k:D6}", 0L }, 1));
                if (seedRows.Count == 500)
                {
                    var m = CreateMessage(seedRows, 2);
                    try
                    {
                        await DrainDirect(op.OnRecieve(m.Data, 1));
                    }
                    finally { m.Data.Data.Return(); }
                    seedRows.Clear();
                }
            }

            var initOut = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), initOut);
            Assert.False(op.IsBufferingForTests);
            Assert.False(op.IsStagedActiveForTests);

            var rng = new Random(2026);
            var batch = new List<(object?[] row, int weight)>(1000);
            bool sawBuffering = false;
            for (int round = 0; round < 10 && !sawBuffering; round++)
            {
                batch.Clear();
                for (int g = 0; g < 100; g++)
                {
                    int k = rng.Next(0, 6_000);
                    string key = $"{keyPad}_{k:D6}";
                    for (int r = 0; r < 10; r++)
                    {
                        batch.Add((new object?[] { key, (long)(round * 10 + r) }, 1));
                    }
                }
                var m = CreateMessage(batch, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(m.Data, 1));
                }
                finally { m.Data.Data.Return(); }

                if (op.IsBufferingForTests)
                {
                    sawBuffering = true;
                }
            }

            Assert.True(sawBuffering, "Expected scattered _tree updates (density ~1.0) to engage Tier-2 buffering even when _sharedTree has 10 rows per group.");
        }

        [Fact]
        public async Task OnWatermark_CancellationDuringTier2FlushDoesNotLeakEmittedBatch()
        {
            string testDir = Path.Combine(_directory, "cancel_leak_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(testDir);
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(testDir, "p") });
            var stateOptions = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(testDir, "t") },
                DefaultBPlusTreePageSizeBytes = 1024
            };
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            })
            {
                StagedTreeBufferingOverride = false,
                StageEveryBatchForTests = false,
                DeferEveryBatchForTests = true
            };
            op.Setup("agg_cancel_stream", "agg1");
            op.CreateBlock();

            using var streamMemory = new StreamMemoryManager("agg_cancel_stream");
            using var smMeter = new Meter("agg-cancel-sm");
            var streamMetrics = new StreamMetrics("agg_cancel_stream");
            using (var sm = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, smMeter, "agg_cancel_stream", GlobalMemoryManager.Instance))
            {
                await sm.InitializeAsync();
                var vh = new VertexHandler(
                    "agg_cancel_stream",
                    "agg1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    streamMetrics.GetOrCreateVertexMeter("agg1", () => ""),
                    sm.GetOrCreateClient("agg1"),
                    NullLoggerFactory.Instance,
                    streamMemory.CreateOperatorMemoryManager("agg1"),
                    (_, _) => Task.CompletedTask);
                await op.Initialize("agg1", 0, 0, vh, null);

                var initMsg = CreateMessage(new (object?[] row, int weight)[]
                {
                    (new object?[] { 1L, 10L }, 1),
                }, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(initMsg.Data, 1));
                }
                finally { initMsg.Data.Data.Return(); }

                var emitted = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), emitted);
                Assert.Single(emitted);

                var delMsg = CreateMessage(new (object?[] row, int weight)[]
                {
                    (new object?[] { 1L, 10L }, -1),
                }, 2);
                try
                {
                    await DrainDirect(op.OnRecieve(delMsg.Data, 1));
                }
                finally { delMsg.Data.Data.Return(); }
                Assert.True(op.HasDeferredRows);

                await ((FlowtideDotNet.Base.Vertices.IStreamVertexCancellation)op).CancelPendingOperations();
                await Assert.ThrowsAsync<OperationCanceledException>(async () =>
                {
                    await DrainDirect(InvokeOnWatermark(op, MakeWatermark(2)));
                });

                await op.DisposeAsync();
            }

            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StagedOffKeepsPreChangeTier2SignalForGlobalMin()
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 1,
                groupExpressions: new List<Expression>(),
                measures: new List<AggregateMeasure>() { MinMeasure(0) });
            var op = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            Assert.False(op.IsStagedSupportedForTests);

            var rng = new Random(2024);
            string pad = new string('m', 48);
            bool latched = false;
            for (int round = 0; round < 40 && !latched; round++)
            {
                var rows = new List<(object?[] row, int weight)>(500);
                for (int i = 0; i < 500; i++)
                {
                    rows.Add((new object?[] { $"{pad}_{rng.Next(0, 20_000):D6}" }, 1));
                }
                var msg = CreateMessage(rows, 1);
                try
                {
                    await DrainDirect(op.OnRecieve(msg.Data, 1));
                }
                finally { msg.Data.Data.Return(); }
                latched = op.IsBufferingForTests;
            }

            Assert.False(latched, "Staging off must leave the Tier-2 latch on the pre-change primary-tree signal; a global aggregate never latched before.");
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task SingleBatchUpdateKeepsSurrogateKeyOfLiveGroup(bool staged)
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>()
                {
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction()
                        {
                            ExtensionUrn = FunctionsAggregateGeneric.FlowtideUrn,
                            ExtensionName = FunctionsAggregateGeneric.SurrogateKeyInt64,
                            Arguments = new List<Expression>()
                        }
                    }
                });
            var op = await Start(relation, buffering: staged, stageEveryBatch: staged, minSwapBytes: 1024 * 1024, drainPages: 1);

            string oldValue = "a" + new string('p', 100);
            string newValue = "b" + new string('p', 100);
            const int groups = 200;
            var state = new Dictionary<string, long>();

            var insert = CreateMessage(Enumerable.Range(0, groups).Select(g => ((object?[])new object?[] { (long)g, oldValue }, 1)).ToList(), 2);
            try
            {
                await CollectDirect(op.OnRecieve(insert.Data, 1), state);
            }
            finally { insert.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), state);
            Assert.Equal(groups, state.Count);
            var afterFirst = new Dictionary<string, long>(state);

            var updateRows = new List<(object?[] row, int weight)>();
            for (int g = 0; g < groups; g++)
            {
                updateRows.Add((new object?[] { (long)g, oldValue }, -1));
                updateRows.Add((new object?[] { (long)g, newValue }, 1));
            }
            var update = CreateMessage(updateRows, 2);
            try
            {
                await CollectDirect(op.OnRecieve(update.Data, 1), state);
            }
            finally { update.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), state);

            var rekeyed = afterFirst.Keys.Where(k => !state.ContainsKey(k)).ToList();
            Assert.True(rekeyed.Count == 0 && state.Count == groups,
                $"staged={staged}: {rekeyed.Count} live groups got a new surrogate key, e.g. [{string.Join(", ", rekeyed.Take(5))}] now [{string.Join(", ", state.Keys.Except(afterFirst.Keys).Take(5))}]");
        }

        [Fact]
        public async Task StagedChunkBoundaryPreservesPendingNegativeSumContributors()
        {
            _pageSizeBytes = 512;
            var relation = MakeAggregate(
                inputColumns: 3,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            using var directFixture = new BulkAggregateStagedTreeTests() { _pageSizeBytes = 512 };
            await using var directLifetime = directFixture;
            var direct = await directFixture.Start(relation, buffering: false, stageEveryBatch: false);
            var staged = await Start(relation, minSwapBytes: 1024 * 1024, drainPages: 1);
            string payload = new string('v', 1024);
            var expected = new Dictionary<string, long>();
            var actual = new Dictionary<string, long>();

            async Task Receive(BulkAggregateOperator op, IReadOnlyList<(object?[] row, int weight)> rows)
            {
                var message = CreateMessage(rows, 3);
                try
                {
                    await DrainDirect(op.OnRecieve(message.Data, 1));
                }
                finally { message.Data.Data.Return(); }
            }

            var initial = new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, 10L, payload }, 1)
            };
            await Receive(direct, initial);
            await Receive(staged, initial);
            await CollectDirect(InvokeOnWatermark(direct, MakeWatermark(1)), expected);
            await CollectDirect(InvokeOnWatermark(staged, MakeWatermark(1)), actual);
            Assert.Equal(1L, expected["1|1|10"]);
            Assert.Equal(1L, actual["1|1|10"]);

            int updateChunks = 0;
            staged.StagedDrainChunkHookForTests = _ => Interlocked.Increment(ref updateChunks);
            var pendingNegative = new List<(object?[] row, int weight)>();
            for (long key = -7; key < 0; key++)
            {
                pendingNegative.Add((new object?[] { key, 10L, payload }, 1));
            }
            pendingNegative.Add((new object?[] { 1L, 20L, payload }, -1));
            pendingNegative.Add((new object?[] { 1L, 30L, payload }, 1));
            for (long key = 2; key < 10; key++)
            {
                pendingNegative.Add((new object?[] { key, 10L, payload }, 1));
            }
            await Receive(direct, pendingNegative);
            await Receive(staged, pendingNegative);
            await CollectDirect(InvokeOnCheckpointFlush(direct), expected);
            await CollectDirect(InvokeOnCheckpointFlush(staged), actual);
            Assert.Equal(2, updateChunks);
            staged.StagedDrainChunkHookForTests = null;

            var compensation = new (object?[] row, int weight)[]
            {
                (new object?[] { 1L, 20L, payload }, 1)
            };
            await Receive(direct, compensation);
            await Receive(staged, compensation);
            await CollectDirect(InvokeOnWatermark(direct, MakeWatermark(2)), expected);
            await CollectDirect(InvokeOnWatermark(staged, MakeWatermark(2)), actual);
            Assert.Equal(16, expected.Count);
            Assert.Equal(1L, expected["1|2|40"]);
            Assert.Equal(16, actual.Count);
            Assert.True(actual.TryGetValue("1|2|40", out long weight) && weight == 1,
                "Staged and direct SUM must agree after compensating the pending negative row.");
        }

        [Fact]
        public async Task EarlyConsumerStopWhileReceivingDrainOutputMustBlockCheckpoint()
        {
            _pageSizeBytes = 512;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, minSwapBytes: 512, drainPages: 1);
            string pad = new string('p', 96);
            var initialRows = Enumerable.Range(0, 800)
                .Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", (long)i }, 1)).ToList();
            var initial = CreateMessage(initialRows, 2);
            try
            {
                await DrainDirect(op.OnRecieve(initial.Data, 1));
            }
            finally { initial.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            op.ChannelWriteBlockedHookForTests = () => blocked.TrySetResult();
            var deletes = CreateMessage(initialRows.Select(x => (x.Item1, -1)).ToList(), 2);
            try
            {
                await DrainDirect(op.OnRecieve(deletes.Data, 1));
            }
            finally { deletes.Data.Data.Return(); }
            await blocked.Task.WaitAsync(TimeSpan.FromSeconds(15));

            var incoming = CreateMessage(new (object?[] row, int weight)[]
            {
                (new object?[] { "new-group", 42L }, 1)
            }, 2);
            int taken = 0;
            try
            {
                await foreach (var output in op.OnRecieve(incoming.Data, 1))
                {
                    taken++;
                    break;
                }
            }
            finally { incoming.Data.Data.Return(); }
            Assert.Equal(1, taken);

            await DrainDirect(InvokeOnCheckpointFlush(op));
            var error = await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
            Assert.Contains("aborted", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task InProcessRollbackAfterMidDrainFaultLeavesNoGhostGroupsInMainTree()
        {
            string resDir = Path.Combine(_directory, "reservoir_inproc_" + Guid.NewGuid().ToString("N"));
            string stateDir = Path.Combine(resDir, "state");
            string tmpDir = Path.Combine(resDir, "tmp");
            Directory.CreateDirectory(stateDir);
            Directory.CreateDirectory(tmpDir);

            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(stateDir)
            });
            var stateOptions = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = tmpDir },
                DefaultBPlusTreePageSizeBytes = 1024
            };
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1), MinMeasure(1) });
            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            })
            {
                StagedTreeBufferingOverride = true,
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 512,
                StagedTreeDrainPagesOverride = 1
            };
            op.Setup("agg_stream", "agg1");
            op.CreateBlock();

            using var meter = new Meter("reservoir-agg-inproc");
            using var opMeter1 = new Meter("op-agg-inproc-1");
            using var opMeter2 = new Meter("op-agg-inproc-2");
            using var streamMemory1 = new StreamMemoryManager("agg_stream");
            using var streamMemory2 = new StreamMemoryManager("agg_stream");
            using var sm = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, meter, "agg_stream", GlobalMemoryManager.Instance);
            await sm.InitializeAsync();

            VertexHandler MakeHandler(Meter opMeter, StreamMemoryManager smm)
            {
                var streamMetrics = new StreamMetrics("agg_stream");
                return new VertexHandler(
                    "agg_stream",
                    "agg1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    streamMetrics.GetOrCreateVertexMeter("agg1", () => ""),
                    sm.GetOrCreateClient("agg1"),
                    NullLoggerFactory.Instance,
                    new OperatorMemoryManager("agg_stream", "agg1", opMeter, smm),
                    (_, _) => Task.CompletedTask);
            }

            try
            {
                await op.Initialize("agg1", 0, 0, MakeHandler(opMeter1, streamMemory1), null);

                var cp1 = CreateMessage(Enumerable.Range(0, 10).Select(i => ((object?[])new object?[] { (long)i, (long)(10 + i) }, 1)).ToList(), 2);
                try { await DrainDirect(op.OnRecieve(cp1.Data, 1)); } finally { cp1.Data.Data.Return(); }
                var emitted = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), emitted);
                await DrainDirect(InvokeOnCheckpointFlush(op));
                await op.OnCheckpoint();
                await sm.CheckpointAsync();
                Assert.Equal(10, emitted.Count);

                int chunkCalls = 0;
                op.StagedDrainChunkHookForTests = _ =>
                {
                    if (Interlocked.Increment(ref chunkCalls) == 2)
                    {
                        throw new InvalidOperationException("mid-drain crash");
                    }
                };
                var crash = CreateMessage(Enumerable.Range(100, 500).Select(i => ((object?[])new object?[] { (long)i, (long)(i * 1000) }, 1)).ToList(), 2);
                try { await DrainDirect(op.OnRecieve(crash.Data, 1)); } finally { crash.Data.Data.Return(); }
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await DrainDirect(InvokeOnCheckpointFlush(op)));
                Assert.True(chunkCalls >= 2);

                // Engine failure path: dispose the vertex, recover the same state manager in process, initialize the same instance
                op.StagedDrainChunkHookForTests = null;
                await op.DisposeAsync();
                await sm.InitializeAsync();
                await op.Initialize("agg1", 0, 0, MakeHandler(opMeter2, streamMemory2), null);

                var replay = CreateMessage(Enumerable.Range(100, 50).Select(i => ((object?[])new object?[] { (long)i, 3L }, 1)).ToList(), 2);
                try { await DrainDirect(op.OnRecieve(replay.Data, 1)); } finally { replay.Data.Data.Return(); }
                var after = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), after);

                Assert.Equal(50, after.Count);
                for (long k = 100; k < 150; k++)
                {
                    Assert.True(after.TryGetValue($"{k}|1|3|3", out long w) && w == 1, $"Group {k} carries pre-rollback state.");
                }
            }
            finally
            {
                await op.DisposeAsync();
            }
        }

        private sealed class FaultingNativeMeasureDefinition : IBulkAggregationDefinition
        {
            private readonly Func<bool> _shouldThrow;
            public FaultingNativeMeasureDefinition(Func<bool> shouldThrow) => _shouldThrow = shouldThrow;
            public IColumnBulkAggregation Create(AggregateFunction aggregateFunction, IFunctionsRegister functionsRegister) => new FaultingNativeMeasure(_shouldThrow);
        }

        private sealed class FaultingNativeMeasure : IColumnBulkAggregation
        {
            private readonly Func<bool> _shouldThrow;
            private IMemoryAllocator? _allocator;
            private Column? _batchScratch;

            public FaultingNativeMeasure(Func<bool> shouldThrow) => _shouldThrow = shouldThrow;

            public Task InitializeAsync(int groupingLength, IStateManagerClient stateManagerClient, IMemoryAllocator memoryAllocator)
            {
                _allocator = memoryAllocator;
                return Task.CompletedTask;
            }

            public void NewBatch(PrimitiveList<int> weights, EventBatchData batchData)
            {
                _batchScratch?.Dispose();
                _batchScratch = new Column(_allocator!);
                for (int i = 0; i < weights.Count; i++)
                {
                    _batchScratch.Add(new Int64Value(i));
                }
            }

            public ValueTask StoreAsync(PrimitiveList<int> weights, IColumn[] groupValueColumns, EventBatchData incoming, ReadOnlySpan<int> sortedByGroupIndices)
                => ValueTask.CompletedTask;

            public bool Compute(ReadOnlySpan<int> indices, PrimitiveList<int> weights, EventBatchData data, ColumnReference groupState, int sortedIndex)
            {
                if (_shouldThrow())
                {
                    throw new InvalidOperationException("injected measure compute failure");
                }
                groupState.Update(new Int64Value(indices.Length));
                return true;
            }

            public ValueTask FetchValuesAsync(IColumn[] groupingValuesSorted, int length, Column outputColumn) => ValueTask.CompletedTask;

            public ValueTask GetValuesAsync(IColumn[] groupingValuesSorted, ColumnReference[] groupStates, int startIndex, int length, Column outputColumn)
            {
                var container = new DataValueContainer();
                for (int i = startIndex; i < startIndex + length; i++)
                {
                    groupStates[i].GetValue(container);
                    outputColumn.Add(container);
                }
                return ValueTask.CompletedTask;
            }

            public Task CommitAsync() => Task.CompletedTask;

            public void BatchDone()
            {
                _batchScratch?.Dispose();
                _batchScratch = null;
            }
        }

        [Fact]
        public async Task CallbackInternalMeasureFailureCleansUpNativeMemoryAndBlocksCheckpoint()
        {
            string testDir = Path.Combine(_directory, "measure_fault_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(testDir);
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(testDir, "p") });
            var stateOptions = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(testDir, "t") },
                DefaultBPlusTreePageSizeBytes = 1024
            };

            bool shouldThrow = true;
            string customUrn = "extension:test:bulk_agg_fault";
            FunctionsRegister.RegisterBulkAggregationFunction(customUrn, "fault_measure", new FaultingNativeMeasureDefinition(() => shouldThrow));
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>()
                {
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction()
                        {
                            ExtensionUrn = customUrn,
                            ExtensionName = "fault_measure",
                            Arguments = new List<Expression>()
                        }
                    }
                });

            var op = new BulkAggregateOperator(relation, FunctionsRegister, new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            })
            {
                StagedTreeBufferingOverride = true,
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 512,
                StagedTreeDrainPagesOverride = 1
            };
            op.Setup("measure_fault_stream", "agg1");
            op.CreateBlock();

            using var streamMemory = new StreamMemoryManager("measure_fault_stream");
            using var smMeter = new Meter("measure-fault-sm");
            var streamMetrics = new StreamMetrics("measure_fault_stream");
            using (var sm = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, smMeter, "measure_fault_stream", GlobalMemoryManager.Instance))
            {
                await sm.InitializeAsync();
                VertexHandler MakeVh() => new VertexHandler(
                    "measure_fault_stream",
                    "agg1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    streamMetrics.GetOrCreateVertexMeter("agg1", () => ""),
                    sm.GetOrCreateClient("agg1"),
                    NullLoggerFactory.Instance,
                    streamMemory.CreateOperatorMemoryManager("agg1"),
                    (_, _) => Task.CompletedTask);
                await op.Initialize("agg1", 0, 0, MakeVh(), null);

                var rows = Enumerable.Range(0, 200).Select(i => ((object?[])new object?[] { (long)i, (long)i }, 1)).ToList();
                var msg = CreateMessage(rows, 2);
                try { await DrainDirect(op.OnRecieve(msg.Data, 1)); } finally { msg.Data.Data.Return(); }

                var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                {
                    await DrainDirect(InvokeOnCheckpointFlush(op));
                });
                Assert.Equal("injected measure compute failure", ex.Message);
                Assert.True(op.L1LockAvailableForTests);
                await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());

                // Recover with throwing disabled, verify clean execution and zero native leaks
                shouldThrow = false;
                await op.DisposeAsync();
                await sm.InitializeAsync();
                await op.Initialize("agg1", 0, 0, MakeVh(), null);

                var okMsg = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { 1L, 10L }, 1) }, 2);
                try { await DrainDirect(op.OnRecieve(okMsg.Data, 1)); } finally { okMsg.Data.Data.Return(); }
                var actual = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
                Assert.Single(actual);
                Assert.Equal(1L, actual["1|1"]);

                await op.DisposeAsync();
            }

            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StagedMaxBytesBackpressureWaitsForActiveDrainerAndCompletesCleanly()
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, minSwapBytes: 512, maxBytes: 512, drainPages: 1);

            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseChunk1 = new ManualResetEventSlim(false);
            int calls = 0;
            op.StagedDrainChunkHookForTests = _ =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    chunk1Entered.TrySetResult();
                    Assert.True(releaseChunk1.Wait(TimeSpan.FromSeconds(15)), "Chunk 1 gate timed out.");
                }
            };

            try
            {
                string pad = new string('b', 32);
                var batch1 = CreateMessage(Enumerable.Range(0, 120).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", 1L }, 1)).ToList(), 2);
                try { await DrainDirect(op.OnRecieve(batch1.Data, 1)); } finally { batch1.Data.Data.Return(); }
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.True(op.IsStagedDrainingForTests);

                // Second batch exceeds maxBytes (512) while drain 1 is held -> OnRecieve must block in FinishStagedDrain
                var waitEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.WaitDrainChannelHookForTests = () => waitEntered.TrySetResult();
                var batch2 = CreateMessage(Enumerable.Range(120, 120).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", 2L }, 1)).ToList(), 2);
                var receive2Task = Task.Run(async () =>
                {
                    try { await DrainDirect(op.OnRecieve(batch2.Data, 1)); } finally { batch2.Data.Data.Return(); }
                });

                await waitEntered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.True(op.FinishStagedDrainEntriesForTests >= 1);
                Assert.False(receive2Task.IsCompleted);

                releaseChunk1.Set();
                await receive2Task.WaitAsync(TimeSpan.FromSeconds(15));

                var actual = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
                Assert.Equal(240, actual.Count);
                Assert.True(op.StagedSwapsCount >= 2);
            }
            finally
            {
                releaseChunk1.Set();
            }
        }

        [Fact]
        public async Task NonZeroIterationDuringActiveDrainFlushesIter0FirstAndPausesEscalation()
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            // Seed 100 groups and emit at watermark 1 so deleting them emits retractions during drain
            var initMsg = CreateMessage(Enumerable.Range(0, 100).Select(i => ((object?[])new object?[] { (long)i, (long)i }, 1)).ToList(), 2);
            try { await DrainDirect(op.OnRecieve(initMsg.Data, 1)); } finally { initMsg.Data.Data.Return(); }
            var state = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), state);
            Assert.Equal(100, state.Count);

            // Force staging active for iter=0 deletes and hold drainer at chunk 1
            op.StageEveryBatchForTests = true;
            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseChunk1 = new ManualResetEventSlim(false);
            int calls = 0;
            op.StagedDrainChunkHookForTests = _ =>
            {
                if (Interlocked.Increment(ref calls) == 1)
                {
                    chunk1Entered.TrySetResult();
                    Assert.True(releaseChunk1.Wait(TimeSpan.FromSeconds(15)), "Chunk 1 gate timed out.");
                }
            };

            try
            {
                var delIter0 = CreateMessage(Enumerable.Range(0, 90).Select(i => ((object?[])new object?[] { (long)i, (long)i }, -1)).ToList(), 2, iteration: 0);
                try { await DrainDirect(op.OnRecieve(delIter0.Data, 1)); } finally { delIter0.Data.Data.Return(); }
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.True(op.IsStagedDrainingForTests);

                op.StageEveryBatchForTests = false;
                var iter1WaitingOnDrain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.WaitDrainChannelHookForTests = () => iter1WaitingOnDrain.TrySetResult();
                var delIter1 = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { 95L, 95L }, -1) }, 2, iteration: 1);
                var observedIterations = new List<uint>();
                var iter1Task = Task.Run(async () =>
                {
                    try { await CollectDirect(op.OnRecieve(delIter1.Data, 1), state, observedIterations); }
                    finally { delIter1.Data.Data.Return(); }
                });

                await iter1WaitingOnDrain.Task.WaitAsync(TimeSpan.FromSeconds(15));
                releaseChunk1.Set();
                await iter1Task.WaitAsync(TimeSpan.FromSeconds(15));

                Assert.Equal(91, observedIterations.Count);
                Assert.All(observedIterations.Take(90), it => Assert.Equal(0u, it));
                Assert.Equal(1u, observedIterations[^1]);
                Assert.False(op.IsStagedActiveForTests);
                Assert.False(op.ShouldEscalateForTests);
            }
            finally
            {
                releaseChunk1.Set();
            }
        }

        [Fact]
        public async Task VertexCancellationCancelsActiveDrainer()
        {
            _pageSizeBytes = 512;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, minSwapBytes: 512, drainPages: 1);

            string pad = new string('c', 96);
            var initRows = Enumerable.Range(0, 800).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", (long)i }, 1)).ToList();
            var initMsg = CreateMessage(initRows, 2);
            try { await DrainDirect(op.OnRecieve(initMsg.Data, 1)); } finally { initMsg.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            var blockedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            op.ChannelWriteBlockedHookForTests = () => blockedTcs.TrySetResult();

            var delMsg = CreateMessage(initRows.Select(r => (r.Item1, -1)).ToList(), 2);
            try { await DrainDirect(op.OnRecieve(delMsg.Data, 1)); } finally { delMsg.Data.Data.Return(); }
            await blockedTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));

            // Cancelling the vertex token must immediately cancel the linked drainer even before DisposeAsync runs
            await ((IStreamVertexCancellation)op).CancelPendingOperations();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                await DrainDirect(InvokeOnCheckpointFlush(op));
            });
            Assert.True(op.L1LockAvailableForTests);
        }

        [Fact]
        public async Task HotGroupKeyDrainChunkStaysNearDrainPages()
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            // One generation holds every row, as with the 32 MB default swap size
            var op = await Start(relation, minSwapBytes: 64L * 1024 * 1024, drainPages: 1);

            const int batches = 50;
            const int rowsPerBatch = 100;
            for (int b = 0; b < batches; b++)
            {
                var rows = Enumerable.Range(0, rowsPerBatch)
                    .Select(i => ((object?[])new object?[] { "hot", (long)(b * rowsPerBatch + i) }, 1))
                    .ToList();
                var msg = CreateMessage(rows, 2);
                try { await DrainDirect(op.OnRecieve(msg.Data, 1)); } finally { msg.Data.Data.Return(); }
            }

            await DrainDirect(InvokeOnCheckpointFlush(op));

            // _groupedSortIndices is grown to exactly the largest batch ProcessBatchCore has seen and never shrinks
            var field = typeof(BulkAggregateOperator).GetField("_groupedSortIndices", BindingFlags.Instance | BindingFlags.NonPublic)!;
            int largestProcessedBatch = ((int[])field.GetValue(op)!).Length;

            var state = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), state);
            long expectedSum = Enumerable.Range(0, batches * rowsPerBatch).Sum(x => (long)x);
            Assert.Equal(1L, state[$"hot|{batches * rowsPerBatch}|{expectedSum}"]);

            // Input batches are 100 rows and a drain chunk is one 1 KB page; a 5,000-row chunk means the hot group was materialized whole
            Assert.True(largestProcessedBatch < 1000,
                $"A single drain chunk held {largestProcessedBatch} rows: key alignment extends a chunk over the whole hot group, unbounded by DrainPages.");
        }

        [Fact]
        public async Task BoundedSplitHotGroupPreservesSurrogateKeyAndPendingNegativeSumAcrossChunks()
        {
            // Force a SINGLE hot group to span many 512-byte leaf pages with drainPages=1 so LastGroupContinues=true
            // splits that group across multiple bounded chunks while its weight crosses 0 mid-group.
            _pageSizeBytes = 512;
            var relation = MakeAggregate(
                inputColumns: 3,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>()
                {
                    CountMeasure(),
                    SumMeasure(1),
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction()
                        {
                            ExtensionUrn = FunctionsAggregateGeneric.FlowtideUrn,
                            ExtensionName = FunctionsAggregateGeneric.SurrogateKeyInt64,
                            Arguments = new List<Expression>()
                        }
                    }
                });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 64L * 1024 * 1024, drainPages: 1);

            string pad = new string('z', 160);
            // Seed hot group "h" with +10 (weight 1) and emit W1 so surrogate key is assigned
            var seedRows = new (object?[] row, int weight)[] { (new object?[] { "h", 10L, pad + "_seed" }, 1) };
            async Task SendBoth(IReadOnlyList<(object?[] row, int weight)> rows)
            {
                var m1 = CreateMessage(rows, 3);
                var m2 = CreateMessage(rows, 3);
                try { await DrainDirect(directOp.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }
                try { await DrainDirect(stagedOp.OnRecieve(m2.Data, 1)); } finally { m2.Data.Data.Return(); }
            }

            await SendBoth(seedRows);
            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(1)), stagedState);
            Assert.Equal(directState, stagedState);

            // StagedTree sorts by [col0, col1, col2]. Place col1=20L (-1) FIRST so Chunk 1 reaches weight=0
            // and SUM=-10, place 40 cancelling pairs at col1=101..140 across the middle chunks, and place
            // the reviving +1 row at col1=200L (> 140) so it lands in the final chunk.
            var wave2 = new List<(object?[] row, int weight)>
            {
                (new object?[] { "h", 20L, pad + "_000_neg" }, -1),
            };
            for (int i = 1; i <= 40; i++)
            {
                // Distinct payloads ensure every row lands on separate entries spanning many 512-byte leaf pages
                wave2.Add((new object?[] { "h", (long)(100 + i), $"{pad}_{i:D4}_a" }, 1));
                wave2.Add((new object?[] { "h", (long)(100 + i), $"{pad}_{i:D4}_b" }, -1));
            }
            wave2.Add((new object?[] { "h", 200L, pad + "_999_pos" }, 1));

            await SendBoth(wave2);
            var flushEmitted = new Dictionary<string, long>();
            await CollectDirect(InvokeOnCheckpointFlush(stagedOp), flushEmitted);
            Assert.Empty(flushEmitted);

            // Verify chunking stayed bounded well below the full wave size while preserving exact state
            var field = typeof(BulkAggregateOperator).GetField("_groupedSortIndices", BindingFlags.Instance | BindingFlags.NonPublic)!;
            int maxChunkRows = ((int[])field.GetValue(stagedOp)!).Length;
            Assert.True(maxChunkRows < wave2.Count, $"Expected hot group to split across bounded chunks, got single chunk of {maxChunkRows} rows.");

            // Add compensating +20 and emit W2: both direct and staged must keep the EXACT same surrogate key and SUM=210
            await SendBoth(new (object?[] row, int weight)[] { (new object?[] { "h", 20L, pad + "_comp" }, 1) });
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(2)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(2)), stagedState);
            Assert.Equal(directState, stagedState);
            Assert.Contains(stagedState.Keys, k => k.StartsWith("h|2|210|", StringComparison.Ordinal));
        }

        [Theory]
        [InlineData(16)]
        [InlineData(24)]
        [InlineData(32)]
        public async Task HotGroupAtZeroOnContinuingChunkBoundaryKeepsSurrogateKey(int liveRows)
        {
            // Staged leaves hold 8 of these rows, so with drainPages 1 a chunk ends after 16 rows of the group
            _pageSizeBytes = 512;
            var relation = MakeAggregate(
                inputColumns: 3,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>()
                {
                    CountMeasure(),
                    SumMeasure(1),
                    new AggregateMeasure()
                    {
                        Measure = new AggregateFunction()
                        {
                            ExtensionUrn = FunctionsAggregateGeneric.FlowtideUrn,
                            ExtensionName = FunctionsAggregateGeneric.SurrogateKeyInt64,
                            Arguments = new List<Expression>()
                        }
                    }
                });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 64L * 1024 * 1024, drainPages: 1);

            string pad = new string('z', 160);
            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            async Task SendBoth(IReadOnlyList<(object?[] row, int weight)> rows)
            {
                var m1 = CreateMessage(rows, 3);
                var m2 = CreateMessage(rows, 3);
                try { await CollectDirect(directOp.OnRecieve(m1.Data, 1), directState); } finally { m1.Data.Data.Return(); }
                try { await CollectDirect(stagedOp.OnRecieve(m2.Data, 1), stagedState); } finally { m2.Data.Data.Return(); }
            }

            // W1: group h is live with liveRows rows and a surrogate key
            var seed = Enumerable.Range(0, liveRows)
                .Select(i => ((object?[])new object?[] { "h", (long)(10 + i), $"{pad}_{i:D2}" }, 1))
                .ToList();
            await SendBoth(seed);
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(1)), stagedState);
            Assert.Equal(directState, stagedState);

            // One consistent update batch: retract every live row, insert liveRows new rows sorting after them
            var update = new List<(object?[] row, int weight)>();
            for (int i = 0; i < liveRows; i++)
            {
                update.Add((new object?[] { "h", (long)(10 + i), $"{pad}_{i:D2}" }, -1));
            }
            for (int i = 0; i < liveRows; i++)
            {
                update.Add((new object?[] { "h", (long)(90 + i), $"{pad}_{i:D2}" }, 1));
            }
            await SendBoth(update);
            await CollectDirect(InvokeOnCheckpointFlush(directOp), directState);
            await CollectDirect(InvokeOnCheckpointFlush(stagedOp), stagedState);

            var field = typeof(BulkAggregateOperator).GetField("_groupedSortIndices", BindingFlags.Instance | BindingFlags.NonPublic)!;
            Assert.True(((int[])field.GetValue(stagedOp)!).Length < update.Count, "The hot group was not split across bounded chunks.");

            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(2)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(2)), stagedState);

            // Direct keeps the live group's surrogate key; a delete at a chunk boundary would re-key it
            Assert.Single(directState);
            Assert.Equal(directState, stagedState);
        }

        [Fact]
        public async Task BoundedSplitHotGroupPreservesCountDistinctAcrossOutOfOrderChunks()
        {
            _pageSizeBytes = 512;
            var relation = MakeAggregate(
                inputColumns: 3,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), CountDistinctMeasure(1) });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 64L * 1024 * 1024, drainPages: 1);

            string pad = new string('d', 160);
            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            async Task SendBoth(IReadOnlyList<(object?[] row, int weight)> rows)
            {
                var m1 = CreateMessage(rows, 3);
                var m2 = CreateMessage(rows, 3);
                try { await DrainDirect(directOp.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }
                try { await DrainDirect(stagedOp.OnRecieve(m2.Data, 1)); } finally { m2.Data.Data.Return(); }
            }

            await SendBoth(new (object?[] row, int weight)[] { (new object?[] { "h", 0L, pad + "_seed" }, 1) });
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(1)), stagedState);
            Assert.Equal(directState, stagedState);

            // Split the same distinct value (col1=5L) across bounded chunks with -1 sorting before +2
            // using distinct col2 payloads across >20 rows so Chunk 1 sees 0 -> -1 and a later chunk sees -1 -> +1.
            var wave2 = new List<(object?[] row, int weight)>
            {
                (new object?[] { "h", 5L, pad + "_000_neg" }, -1),
            };
            for (int i = 1; i <= 20; i++)
            {
                wave2.Add((new object?[] { "h", 5L, $"{pad}_{i:D3}_pad_a" }, 1));
                wave2.Add((new object?[] { "h", 5L, $"{pad}_{i:D3}_pad_b" }, -1));
            }
            wave2.Add((new object?[] { "h", 5L, pad + "_999_pos" }, 2));

            await SendBoth(wave2);
            await DrainDirect(InvokeOnCheckpointFlush(stagedOp));

            var field = typeof(BulkAggregateOperator).GetField("_groupedSortIndices", BindingFlags.Instance | BindingFlags.NonPublic)!;
            Assert.True(((int[])field.GetValue(stagedOp)!).Length < wave2.Count, "Expected hot group to split across bounded chunks.");

            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(2)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(2)), stagedState);
            Assert.Equal(directState, stagedState);
            Assert.Equal(1L, stagedState["h|2|2"]);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task DrainFaultFailsTheWaitingBatchOrTheNextWatermark(bool batchWaits)
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            // Small maxBytes makes the second batch wait for the drain
            var op = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, maxBytes: 512, minSwapBytes: 512, drainPages: 1);

            var limit = TimeSpan.FromSeconds(15);
            var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var failDrain = new ManualResetEventSlim(false);
            op.StagedDrainChunkHookForTests = _ =>
            {
                drainEntered.TrySetResult();
                Assert.True(failDrain.Wait(limit), "The drain was not released.");
                throw new InvalidOperationException("injected drain fault");
            };

            try
            {
                string pad = new string('f', 64);
                async Task SendBatch(int start)
                {
                    var message = CreateMessage(Enumerable.Range(start, 64).Select(i => ((object?[])new object?[] { $"{pad}_{i:D4}", (long)i }, 1)).ToList(), 2);
                    try { await DrainDirect(op.OnRecieve(message.Data, 1)); } finally { message.Data.Data.Return(); }
                }

                await SendBatch(0);
                await drainEntered.Task.WaitAsync(limit);
                var drainTask = op.DrainTaskForTests;
                Assert.NotNull(drainTask);

                // The error frees buffer space just before the drain task has failed, so the order is fixed here
                void FailDrain()
                {
                    failDrain.Set();
                    Assert.True(((IAsyncResult)drainTask).AsyncWaitHandle.WaitOne(limit), "The drain did not end.");
                    Assert.True(drainTask.IsFaulted);
                }

                InvalidOperationException ex;
                if (batchWaits)
                {
                    bool waited = false;
                    op.WaitDrainChannelHookForTests = () =>
                    {
                        waited = true;
                        FailDrain();
                    };
                    ex = await Assert.ThrowsAsync<InvalidOperationException>(() => Task.Run(() => SendBatch(100)).WaitAsync(limit));
                    Assert.True(waited, "The batch did not wait for the drain.");
                }
                else
                {
                    FailDrain();
                    ex = await Assert.ThrowsAsync<InvalidOperationException>(() => Task.Run(async () => await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)))).WaitAsync(limit));
                }
                Assert.Equal("injected drain fault", ex.Message);

                Assert.True(op.IsAbortedForTests, "The drain error did not abort the operator.");
                var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
                Assert.StartsWith("Staged drain was aborted", refused.Message);
            }
            finally
            {
                op.WaitDrainChannelHookForTests = null;
                op.StagedDrainChunkHookForTests = null;
                failDrain.Set();
            }
        }

        [Fact]
        public async Task FinishStagedDrainLatchesAbortedWhenDrainerFaultsWhileStageBatchWaits()
        {
            _pageSizeBytes = 1024;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var op = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, maxBytes: 512, minSwapBytes: 512, drainPages: 1);

            string pad = new string('f', 64);
            var seed = Enumerable.Range(0, 64).Select(i => ((object?[])new object?[] { $"{pad}_{i:D4}", (long)i }, 1)).ToList();
            var ms = CreateMessage(seed, 2);
            try { await DrainDirect(op.OnRecieve(ms.Data, 1)); } finally { ms.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            using var releaseChunk1 = new ManualResetEventSlim(false);
            using var releaseChunk2 = new ManualResetEventSlim(false);
            var chunk1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int calls = 0;
            op.StagedDrainChunkHookForTests = _ =>
            {
                int call = Interlocked.Increment(ref calls);
                if (call == 1)
                {
                    chunk1Entered.TrySetResult();
                    Assert.True(releaseChunk1.Wait(TimeSpan.FromSeconds(15)), "Chunk 1 gate timed out.");
                }
                else if (call == 2)
                {
                    Assert.True(releaseChunk2.Wait(TimeSpan.FromSeconds(15)), "Chunk 2 gate timed out.");
                    throw new InvalidOperationException("drainer fault while StageBatch waits");
                }
            };
            op.WaitDrainChannelHookForTests = () => releaseChunk1.Set();

            try
            {
                var deletes = Enumerable.Range(0, 64).Select(i => ((object?[])new object?[] { $"{pad}_{i:D4}", (long)i }, -1)).ToList();
                var md = CreateMessage(deletes, 2);
                try { await DrainDirect(op.OnRecieve(md.Data, 1)); } finally { md.Data.Data.Return(); }
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                var drainTask = op.DrainTaskForTests;
                Assert.NotNull(drainTask);
                Assert.False(drainTask.IsCompleted);

                var inserts = Enumerable.Range(100, 64).Select(i => ((object?[])new object?[] { $"{pad}_{i:D4}", (long)i }, 1)).ToList();
                var m2 = CreateMessage(inserts, 2);
                var e = op.OnRecieve(m2.Data, 1).GetAsyncEnumerator();
                try
                {
                    Assert.True(await e.MoveNextAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(15)));
                    Assert.True(e.Current.Data.Weights[0] < 0);

                    releaseChunk2.Set();
                    await drainTask.ContinueWith(static _ => { }, TaskScheduler.Default).WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.True(drainTask.IsFaulted);

                    var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await e.MoveNextAsync());
                    Assert.Equal("drainer fault while StageBatch waits", ex.Message);
                }
                finally
                {
                    await e.DisposeAsync();
                    m2.Data.Data.Return();
                }

                Assert.True(op.IsAbortedForTests, "FinishStagedDrain saw a faulted drain on its finished path but did not latch _aborted.");
                Assert.True(op.L1LockAvailableForTests);
            }
            finally
            {
                releaseChunk1.Set();
                releaseChunk2.Set();
            }
        }

        [Fact]
        public async Task TagPreSortedDataHandlesSingleColumnNullKeysAndRepeatedMultiColumnGroupKeys()
        {
            // Case 1: groupLen == 1 with NULL and non-NULL keys
            var singleNullRel = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(1) });
            var directSingle = await Start(singleNullRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedSingle = await Start(singleNullRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 128, drainPages: 1);

            var singleRows = new (object?[] row, int weight)[]
            {
                (new object?[] { null, 10L }, 1),
                (new object?[] { null, 20L }, 1),
                (new object?[] { "a", 5L }, 1),
                (new object?[] { "a", 7L }, 1),
                (new object?[] { null, 10L }, -1),
                (new object?[] { "b", 3L }, 1),
            };
            var sm1 = CreateMessage(singleRows, 2);
            var sm2 = CreateMessage(singleRows, 2);
            try { await DrainDirect(directSingle.OnRecieve(sm1.Data, 1)); } finally { sm1.Data.Data.Return(); }
            try { await DrainDirect(stagedSingle.OnRecieve(sm2.Data, 1)); } finally { sm2.Data.Data.Return(); }

            var singleDirectOut = new Dictionary<string, long>();
            var singleStagedOut = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(directSingle, MakeWatermark(1)), singleDirectOut);
            await CollectDirect(InvokeOnWatermark(stagedSingle, MakeWatermark(1)), singleStagedOut);
            Assert.Equal(singleDirectOut, singleStagedOut);
            Assert.Equal(1L, singleStagedOut["null|1|20"]);

            // Case 2: Repeated multi-column group keys GROUP BY col0, col1, col0 (deduplicated staged keyOrder=[0,1], m_groupValues.Length=3)
            var multiDupRel = MakeAggregate(
                inputColumns: 3,
                groupExpressions: new List<Expression>() { Field(0), Field(1), Field(0) },
                measures: new List<AggregateMeasure>() { CountMeasure(), SumMeasure(2) });
            var directMulti = await Start(multiDupRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedMulti = await Start(multiDupRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 128, drainPages: 1);

            var multiRows = new (object?[] row, int weight)[]
            {
                (new object?[] { null, null, 1L }, 1),
                (new object?[] { null, null, 2L }, 1),
                (new object?[] { null, "x", 3L }, 1),
                (new object?[] { 1L, null, 4L }, 1),
                (new object?[] { 1L, null, 6L }, 1),
                (new object?[] { 1L, "y", 10L }, 1),
                (new object?[] { 1L, "y", 5L }, -1),
            };
            var mm1 = CreateMessage(multiRows, 3);
            var mm2 = CreateMessage(multiRows, 3);
            try { await DrainDirect(directMulti.OnRecieve(mm1.Data, 1)); } finally { mm1.Data.Data.Return(); }
            try { await DrainDirect(stagedMulti.OnRecieve(mm2.Data, 1)); } finally { mm2.Data.Data.Return(); }

            var multiDirectOut = new Dictionary<string, long>();
            var multiStagedOut = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(directMulti, MakeWatermark(1)), multiDirectOut);
            await CollectDirect(InvokeOnWatermark(stagedMulti, MakeWatermark(1)), multiStagedOut);
            Assert.Equal(multiDirectOut, multiStagedOut);
            Assert.True(stagedMulti.StagedSwapsCount >= 1);
        }

        [Fact]
        public async Task StagedDirectFallbackNegativeBeforePositiveOrderProducesExactMinMax()
        {
            // F26: prove a real BulkAggregateOperator (GROUP BY c0, MIN(c1), MAX(c1)) handles genuine -1-before-+1
            // delivery order when DirectLeafFallback (_directQueue) drains strictly ahead of a buffered L1 bucket (_buckets).
            _pageSizeBytes = 256;
            var relation = MakeAggregate(
                inputColumns: 2,
                groupExpressions: new List<Expression>() { Field(0) },
                measures: new List<AggregateMeasure>() { MinMeasure(1), MaxMeasure(1) });
            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 1024, drainPages: 1);

            var directOut = new Dictionary<string, long>();
            var stagedOut = new Dictionary<string, long>();
            string keyPad = new string('k', 40);
            string targetGroup = $"g_0010_{keyPad}";

            // Watermark 1: seed 1,000 string-keyed groups (~50 KB) so main tree reaches depth >= 2 (L1 internal routing nodes exist).
            var seedRows = Enumerable.Range(0, 1000).Select(g => ((object?[])new object?[] { $"g_{g:D4}_{keyPad}", 500L }, 1)).ToList();
            var seedD = CreateMessage(seedRows, 2);
            var seedS = CreateMessage(seedRows, 2);
            try { await DrainDirect(directOp.OnRecieve(seedD.Data, 1)); } finally { seedD.Data.Data.Return(); }
            try { await DrainDirect(stagedOp.OnRecieve(seedS.Data, 1)); } finally { seedS.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directOut);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(1)), stagedOut);
            Assert.Equal(directOut, stagedOut);

            // Watermark 2:
            // Batch A (routed to L1 bucket below MinIdleL1Bytes = 256B):
            //   - 3 surviving rows (~179B < 256B): inserts (targetGroup, val=1, +1), (targetGroup, 100, +1), (targetGroup, 200, +1).
            //   - 10 self-canceling (+1/-1) pairs push incoming raw bytes >= minSwapBytes (1024B) to trigger root flush
            //     while folding away before spill so the L1 bucket lands at ~179B (< 256B) and stays buffered until watermark 2.
            // Batch B (forced via DirectLeafFallback into _directQueue): retracts (targetGroup, val=1, -1).
            // On FlushAll, _directQueue drains BEFORE _buckets so the real BulkAggregateOperator receives
            // (targetGroup, 1, -1) in chunk 1 strictly BEFORE (targetGroup, 1, +1) in chunk 2.
            var batchARowsList = new List<(object?[] row, int weight)>
            {
                (new object?[] { targetGroup, 1L }, 1),
                (new object?[] { targetGroup, 100L }, 1),
                (new object?[] { targetGroup, 200L }, 1),
            };
            for (int k = 0; k < 10; k++)
            {
                batchARowsList.Add((new object?[] { targetGroup, 900L + k }, 1));
                batchARowsList.Add((new object?[] { targetGroup, 900L + k }, -1));
            }
            var batchARows = batchARowsList.ToArray();
            var batchBRows = new (object?[] row, int weight)[]
            {
                (new object?[] { targetGroup, 1L }, -1),
            };

            // Inspect the real shared MIN/MAX B+ tree right before each drained chunk to assert -1 arrived strictly BEFORE +1.
            var sharedTreesField = typeof(BulkAggregateOperator).GetField("_sharedTrees", BindingFlags.NonPublic | BindingFlags.Instance)!;
            var sharedTreesDict = (System.Collections.IDictionary)sharedTreesField.GetValue(stagedOp)!;
            SharedGroupValueTree? sharedTree = null;
            foreach (var v in sharedTreesDict.Values)
            {
                sharedTree = (SharedGroupValueTree)v!;
                break;
            }
            Assert.NotNull(sharedTree);

            var observedVal1Weights = new List<(bool Found, int Weight)>();
            stagedOp.StagedDrainChunkHookForTests = _ =>
            {
                var c0 = Column.Create(GlobalMemoryManager.Instance);
                var c1 = Column.Create(GlobalMemoryManager.Instance);
                c0.Add(new StringValue(targetGroup));
                c1.Add(new Int64Value(1L));
                using var probeBatch = new EventBatchData(new IColumn[] { c0, c1 });
                var probeKey = new BulkGroupValueRowReference
                {
                    batch = probeBatch,
                    index = 0
                };
                var (found, weight) = sharedTree!.Tree.ReadValue(probeKey, static (f, w) => (f, w)).AsTask().GetAwaiter().GetResult();
                observedVal1Weights.Add((found, weight));
            };

            var aD = CreateMessage(batchARows, 2);
            var aS = CreateMessage(batchARows, 2);
            try { await DrainDirect(directOp.OnRecieve(aD.Data, 1)); } finally { aD.Data.Data.Return(); }
            try { await DrainDirect(stagedOp.OnRecieve(aS.Data, 1)); } finally { aS.Data.Data.Return(); }

            // Batch A must sit buffered in its L1 bucket (below L1FlushBytes), not drained yet.
            Assert.Empty(observedVal1Weights);

            // Force Batch B onto DirectLeafFallback (_directQueue) while Batch A sits buffered in its L1 bucket.
            var coordField = typeof(BulkAggregateOperator).GetField("_stagedCoordinator", BindingFlags.NonPublic | BindingFlags.Instance)!;
            var coordinator = (StagedTreeCoordinator)coordField.GetValue(stagedOp)!;
            coordinator.SetKeyRouter(0, null);

            var bD = CreateMessage(batchBRows, 2);
            var bS = CreateMessage(batchBRows, 2);
            try { await DrainDirect(directOp.OnRecieve(bD.Data, 1)); } finally { bD.Data.Data.Return(); }
            try { await DrainDirect(stagedOp.OnRecieve(bS.Data, 1)); } finally { bS.Data.Data.Return(); }

            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(2)), directOut);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(2)), stagedOut);

            // StagedDrainChunkHookForTests fires right BEFORE each chunk is applied:
            // - observedVal1Weights[0] (before chunk 1): (targetGroup, 1) does not exist yet (Found=False).
            // - observedVal1Weights[1] (after chunk 1, before chunk 2): (targetGroup, 1) has weight -1, proving -1 arrived strictly BEFORE +1.
            // - After watermark 2: (targetGroup, 1) is canceled to weight 0 (deleted) and MIN=100, MAX=500.
            Assert.True(observedVal1Weights.Count >= 2, $"Expected at least 2 drained chunks, got {observedVal1Weights.Count}");
            Assert.False(observedVal1Weights[0].Found);
            Assert.True(observedVal1Weights[1].Found && observedVal1Weights[1].Weight == -1,
                $"Expected chunk 1 to apply ({targetGroup}, 1) with weight -1 before chunk 2 ran, got Found={observedVal1Weights[1].Found}, Weight={observedVal1Weights[1].Weight}");

            var c0Final = Column.Create(GlobalMemoryManager.Instance);
            var c1Final = Column.Create(GlobalMemoryManager.Instance);
            c0Final.Add(new StringValue(targetGroup));
            c1Final.Add(new Int64Value(1L));
            using (var finalProbe = new EventBatchData(new IColumn[] { c0Final, c1Final }))
            {
                var (stillFound, finalW) = await sharedTree!.Tree.ReadValue(new BulkGroupValueRowReference { batch = finalProbe, index = 0 }, static (f, w) => (f, w));
                Assert.False(stillFound, $"Expected ({targetGroup}, 1) to cancel to weight 0 and be deleted after chunk 2, got Weight={finalW}");
            }

            // Prove exact MIN=100, MAX=500 output matching unstaged direct execution.
            Assert.Equal(directOut, stagedOut);
            Assert.True(stagedOut.TryGetValue($"{targetGroup}|100|500", out long w) && w == 1L,
                "Expected targetGroup to emit exact MIN=100, MAX=500 after -1-before-+1 cancellation of val=1.");
        }
    }
}
