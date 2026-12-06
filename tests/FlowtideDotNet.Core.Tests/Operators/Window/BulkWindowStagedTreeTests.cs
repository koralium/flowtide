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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Compute;
using FlowtideDotNet.Core.Compute.Columnar.Functions.WindowFunctions.Bulk;
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Window.Bulk;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Expressions;
using FlowtideDotNet.Substrait.Expressions.Literals;
using FlowtideDotNet.Substrait.FunctionExtensions;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Reflection;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators.Window
{
    [Collection("MultiJoinAllocationCollection")]
    public class BulkWindowStagedTreeTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-win-staged-tests", Guid.NewGuid().ToString("N"));
        private readonly FunctionsRegister _functionsRegister;
        private readonly List<BulkWindowOperator> _operators = new();
        private readonly List<StateManagerSync<StreamState>> _stateManagers = new();
        private readonly List<Meter> _meters = new();
        private readonly List<StreamMemoryManager> _memoryManagers = new();
        private readonly List<ReservoirPersistentStorage> _storages = new();
        private int? _cachePageCount;
        private int? _pageSizeBytes;

        public BulkWindowStagedTreeTests()
        {
            _functionsRegister = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(_functionsRegister);
        }

        public Task InitializeAsync() => Task.CompletedTask;

        public async Task DisposeAsync()
        {
            foreach (var op in _operators)
            {
                await op.DisposeAsync();
            }
            _operators.Clear();

            foreach (var sm in _stateManagers)
            {
                sm.Dispose();
            }
            _stateManagers.Clear();

            foreach (var storage in _storages)
            {
                storage.Dispose();
            }
            _storages.Clear();

            foreach (var mem in _memoryManagers)
            {
                mem.Dispose();
            }
            _memoryManagers.Clear();

            foreach (var meter in _meters)
            {
                meter.Dispose();
            }
            _meters.Clear();

            try
            {
                if (Directory.Exists(_directory))
                {
                    Directory.Delete(_directory, true);
                }
            }
            catch
            {
            }
        }

        private static DirectFieldReference Field(int field) => new DirectFieldReference()
        {
            ReferenceSegment = new StructReferenceSegment() { Field = field }
        };

        private static SortField SortBy(int col, SortDirection direction = SortDirection.SortDirectionAscNullsFirst) => new SortField()
        {
            Expression = Field(col),
            SortDirection = direction
        };

        private static WindowFunction RowNumberFunc(int? maxRowNumber = null, bool emitOnlyWithinMax = false)
        {
            SortedList<string, string>? options = null;
            if (maxRowNumber.HasValue)
            {
                options = new SortedList<string, string>
                {
                    [BulkWindowFunctionOptions.MaxRowNumber] = maxRowNumber.Value.ToString()
                };
                if (emitOnlyWithinMax)
                {
                    options[BulkWindowFunctionOptions.EmitOnlyWithinMaxRowNumber] = "true";
                }
            }
            return new WindowFunction()
            {
                ExtensionUrn = FunctionsArithmetic.Urn,
                ExtensionName = FunctionsArithmetic.RowNumber,
                Arguments = new List<Expression>(),
                Options = options
            };
        }

        private static WindowFunction SumFunc(int col, WindowBound? lower = null, WindowBound? upper = null) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.Urn,
            ExtensionName = FunctionsArithmetic.Sum,
            Arguments = new List<Expression>() { Field(col) },
            LowerBound = lower ?? new UnboundedWindowBound(),
            UpperBound = upper ?? new CurrentRowWindowBound()
        };

        private static WindowFunction AvgFunc(int col, WindowBound? lower = null, WindowBound? upper = null) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.FlowtideUrn,
            ExtensionName = FunctionsArithmetic.Average,
            Arguments = new List<Expression>() { Field(col) },
            LowerBound = lower ?? new UnboundedWindowBound(),
            UpperBound = upper ?? new CurrentRowWindowBound()
        };

        private static WindowFunction MinByFunc(int valCol, int cmpCol, WindowBound? lower = null, WindowBound? upper = null) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.FlowtideUrn,
            ExtensionName = FunctionsArithmetic.MinBy,
            Arguments = new List<Expression>() { Field(valCol), Field(cmpCol) },
            LowerBound = lower ?? new UnboundedWindowBound(),
            UpperBound = upper ?? new CurrentRowWindowBound()
        };

        private static WindowFunction MaxByFunc(int valCol, int cmpCol, WindowBound? lower = null, WindowBound? upper = null) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.FlowtideUrn,
            ExtensionName = FunctionsArithmetic.MaxBy,
            Arguments = new List<Expression>() { Field(valCol), Field(cmpCol) },
            LowerBound = lower ?? new UnboundedWindowBound(),
            UpperBound = upper ?? new CurrentRowWindowBound()
        };

        private static WindowFunction LagFunc(int col, int offset = 1) => new WindowFunction()
        {
            ExtensionUrn = FunctionsArithmetic.Urn,
            ExtensionName = FunctionsArithmetic.Lag,
            Arguments = new List<Expression>()
            {
                Field(col),
                new NumericLiteral() { Value = offset }
            }
        };

        private static ConsistentPartitionWindowRelation MakeWindow(
            int inputColumns,
            List<Expression> partitionBy,
            List<SortField> orderBy,
            List<WindowFunction> functions,
            List<int>? emit = null)
        {
            var names = Enumerable.Range(0, inputColumns).Select(i => $"c{i}").ToList();
            return new ConsistentPartitionWindowRelation()
            {
                Input = new ReadRelation()
                {
                    NamedTable = new NamedTable() { Names = new List<string>() { "src" } },
                    BaseSchema = new NamedStruct() { Names = names }
                },
                PartitionBy = partitionBy,
                OrderBy = orderBy,
                WindowFunctions = functions,
                Emit = emit
            };
        }

        private sealed class ThrowingTemporaryInserterForCleanup : IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
        {
            private readonly IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> _inner;
            private readonly Action _beforeThrow;

            public ThrowingTemporaryInserterForCleanup(
                IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> inner,
                Action beforeThrow)
            {
                _inner = inner;
                _beforeThrow = beforeThrow;
            }

            public int LeafHitCount => _inner.LeafHitCount;

            public int[] SortAndGetIndices(ColumnRowReference[] keys, int keyLength) => _inner.SortAndGetIndices(keys, keyLength);

            public ValueTask ApplyBatch<TMutator>(ColumnRowReference[] keys, int[] values, int keyLength, TMutator mutator, int totalBatchByteSize)
                where TMutator : IRowMutator<ColumnRowReference, int>
            {
                _beforeThrow();
                throw new InvalidOperationException("injected temporary insert failure");
            }

            public ValueTask ApplyBatch<TMutator>(ColumnRowReference[] keys, int[] values, int keyLength, int[] sortedIndices, int[] duplicateTags, TMutator mutator, int totalBatchByteSize)
                where TMutator : IRowMutator<ColumnRowReference, int>
            {
                _beforeThrow();
                throw new InvalidOperationException("injected temporary insert failure");
            }
        }

        private sealed class InterceptingCounter<T> : ICounter<T> where T : struct
        {
            private readonly ICounter<T> _inner;
            private readonly string _name;
            private readonly Action<string> _onAdd;

            public InterceptingCounter(ICounter<T> inner, string name, Action<string> onAdd)
            {
                _inner = inner;
                _name = name;
                _onAdd = onAdd;
            }

            public void Add(T delta)
            {
                _inner.Add(delta);
                _onAdd(_name);
            }
        }

        private sealed class InterceptingHistogram<T> : IHistogram<T> where T : struct
        {
            private readonly IHistogram<T> _inner;
            private readonly string _name;
            private readonly Action<string> _onRecord;

            public InterceptingHistogram(IHistogram<T> inner, string name, Action<string> onRecord)
            {
                _inner = inner;
                _name = name;
                _onRecord = onRecord;
            }

            public void Record(T value)
            {
                _inner.Record(value);
                _onRecord(_name);
            }

            public void Record(T value, KeyValuePair<string, object?> tag)
            {
                _inner.Record(value, tag);
                _onRecord(_name);
            }

            public void Record(T value, KeyValuePair<string, object?> tag1, KeyValuePair<string, object?> tag2)
            {
                _inner.Record(value, tag1, tag2);
                _onRecord(_name);
            }

            public void Record(T value, KeyValuePair<string, object?> tag1, KeyValuePair<string, object?> tag2, KeyValuePair<string, object?> tag3)
            {
                _inner.Record(value, tag1, tag2, tag3);
                _onRecord(_name);
            }

            public void Record(T value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
            {
                _inner.Record(value, tags);
                _onRecord(_name);
            }

            public void Record(T value, params KeyValuePair<string, object?>[] tags)
            {
                _inner.Record(value, tags);
                _onRecord(_name);
            }

            public void Record(T value, in TagList tagList)
            {
                _inner.Record(value, in tagList);
                _onRecord(_name);
            }
        }

        private sealed class InterceptingMeter : IMeter
        {
            private readonly IMeter _inner;
            private readonly Action<string>? _onCounterAdd;
            private readonly Action<string>? _onHistogramRecord;

            public InterceptingMeter(IMeter inner, Action<string>? onCounterAdd, Action<string>? onHistogramRecord = null)
            {
                _inner = inner;
                _onCounterAdd = onCounterAdd;
                _onHistogramRecord = onHistogramRecord;
            }

            public string Name => _inner.Name;
            public string? Version => _inner.Version;
            public void Dispose() => _inner.Dispose();
            public ICounter<T> CreateCounter<T>(string name, string? unit = null, string? description = null) where T : struct
                => _onCounterAdd != null
                    ? new InterceptingCounter<T>(_inner.CreateCounter<T>(name, unit, description), name, _onCounterAdd)
                    : _inner.CreateCounter<T>(name, unit, description);
            public IHistogram<T> CreateHistogram<T>(string name, string? unit = null, string? description = null) where T : struct
                => _onHistogramRecord != null
                    ? new InterceptingHistogram<T>(_inner.CreateHistogram<T>(name, unit, description), name, _onHistogramRecord)
                    : _inner.CreateHistogram<T>(name, unit, description);
            public IUpDownCounter<T> CreateUpDownCounter<T>(string name, string? unit = null, string? description = null) where T : struct
                => _inner.CreateUpDownCounter<T>(name, unit, description);
            public IObservableUpDownCounter<T> CreateObservableUpDownCounter<T>(string name, Func<T> observeValue, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableUpDownCounter(name, observeValue, unit, description);
            public IObservableUpDownCounter<T> CreateObservableUpDownCounter<T>(string name, Func<Measurement<T>> observeValue, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableUpDownCounter(name, observeValue, unit, description);
            public IObservableUpDownCounter<T> CreateObservableUpDownCounter<T>(string name, Func<IEnumerable<Measurement<T>>> observeValues, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableUpDownCounter(name, observeValues, unit, description);
            public IObservableCounter<T> CreateObservableCounter<T>(string name, Func<T> observeValue, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableCounter(name, observeValue, unit, description);
            public IObservableCounter<T> CreateObservableCounter<T>(string name, Func<Measurement<T>> observeValue, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableCounter(name, observeValue, unit, description);
            public IObservableCounter<T> CreateObservableCounter<T>(string name, Func<IEnumerable<Measurement<T>>> observeValues, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableCounter(name, observeValues, unit, description);
            public IObservableGauge<T> CreateObservableGauge<T>(string name, Func<T> observeValue, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableGauge(name, observeValue, unit, description);
            public IObservableGauge<T> CreateObservableGauge<T>(string name, Func<Measurement<T>> observeValue, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableGauge(name, observeValue, unit, description);
            public IObservableGauge<T> CreateObservableGauge<T>(string name, Func<IEnumerable<Measurement<T>>> observeValues, string? unit = null, string? description = null) where T : struct
                => _inner.CreateObservableGauge(name, observeValues, unit, description);
        }

        private async Task<(BulkWindowOperator op, StreamMemoryManager mem, StateManagerSync<StreamState> sm)> StartTracked(
            ConsistentPartitionWindowRelation relation,
            bool buffering = true,
            bool stageEveryBatch = true,
            bool deferEveryBatch = false,
            long maxBytes = 0,
            long minSwapBytes = 1024,
            int drainPages = 1,
            TaskScheduler? scheduler = null,
            Action<string>? onCounterAdd = null,
            Action<string>? onHistogramRecord = null)
        {
            var blockOptions = new ExecutionDataflowBlockOptions()
            {
                BoundedCapacity = 100,
                MaxDegreeOfParallelism = 1
            };
            if (scheduler != null)
            {
                blockOptions.TaskScheduler = scheduler;
            }
            Assert.True(BulkWindowOperator.TryCreate(relation, _functionsRegister, blockOptions, out var op));
            op!.StagedTreeBufferingOverride = buffering;
            op.StageEveryBatchForTests = stageEveryBatch;
            op.DeferEveryBatchForTests = deferEveryBatch;
            op.StagedTreeMaxBytesOverride = maxBytes;
            op.StagedTreeMinSwapBytesOverride = minSwapBytes;
            op.StagedTreeDrainPagesOverride = drainPages;
            _operators.Add(op);

            string stateDir = Path.Combine(_directory, "persistent_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(stateDir);
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(stateDir)
            });
            _storages.Add(storage);

            var opts = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions()
                {
                    DirectoryPath = Path.Combine(_directory, "tmp_" + Guid.NewGuid().ToString("N"))
                }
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

            var smMeter = new Meter("win-sm-" + Guid.NewGuid().ToString("N"));
            var opMeter = new Meter("win-op-" + Guid.NewGuid().ToString("N"));
            var streamMemory = new StreamMemoryManager("win_stream");
            _meters.Add(smMeter);
            _meters.Add(opMeter);
            _memoryManagers.Add(streamMemory);

            var sm = new StateManagerSync<StreamState>(opts, NullLoggerFactory.Instance, smMeter, "win_stream", GlobalMemoryManager.Instance);
            _stateManagers.Add(sm);
            await sm.InitializeAsync();

            op.Setup("win_stream", "win1");
            op.CreateBlock();
            op.Link();

            var metrics = new StreamMetrics("win_stream");
            IMeter vertexMeter = metrics.GetOrCreateVertexMeter("win1", () => "");
            if (onCounterAdd != null || onHistogramRecord != null)
            {
                vertexMeter = new InterceptingMeter(vertexMeter, onCounterAdd, onHistogramRecord);
            }
            var vh = new VertexHandler(
                "win_stream",
                "win1",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                vertexMeter,
                sm.GetOrCreateClient("win1"),
                NullLoggerFactory.Instance,
                new OperatorMemoryManager("win_stream", "win1", opMeter, streamMemory),
                (_, _) => Task.CompletedTask);
            await op.Initialize("win1", 0, 0, vh, null);
            return (op, streamMemory, sm);
        }

        private async Task<BulkWindowOperator> Start(
            ConsistentPartitionWindowRelation relation,
            bool buffering = true,
            bool stageEveryBatch = true,
            bool deferEveryBatch = false,
            long maxBytes = 0,
            long minSwapBytes = 1024,
            int drainPages = 1,
            TaskScheduler? scheduler = null)
        {
            var (op, _, _) = await StartTracked(relation, buffering, stageEveryBatch, deferEveryBatch, maxBytes, minSwapBytes, drainPages, scheduler);
            return op;
        }

        private static StreamMessage<StreamEventBatch> CreateMessage(
            IReadOnlyList<(object?[] row, int weight)> rows,
            int columnCount,
            uint iteration = 0,
            IMemoryAllocator? allocator = null)
        {
            var alloc = allocator ?? GlobalMemoryManager.Instance;
            var weights = new PrimitiveList<int>(alloc);
            var iterations = new PrimitiveList<uint>(alloc);
            var cols = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                cols[c] = Column.Create(alloc);
            }
            for (int r = 0; r < rows.Count; r++)
            {
                weights.Add(rows[r].weight);
                iterations.Add(iteration);
                for (int c = 0; c < columnCount; c++)
                {
                    var val = rows[r].row[c];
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
                    else
                    {
                        throw new NotSupportedException($"Unsupported test value type {val.GetType()}");
                    }
                }
            }
            var weighted = new EventBatchWeighted(weights, iterations, new EventBatchData(cols));
            weighted.Rent(1);
            return new StreamMessage<StreamEventBatch>(new StreamEventBatch(weighted), 0);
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

        private static void Accumulate(StreamEventBatch batch, Dictionary<string, long> multiset)
        {
            var data = batch.Data.EventBatchData;
            var container = new DataValueContainer();
            for (int r = 0; r < batch.Data.Count; r++)
            {
                string key = FormatRow(data, r, container);
                int w = batch.Data.Weights[r];
                multiset.TryGetValue(key, out long cur);
                long next = cur + w;
                if (next == 0)
                {
                    multiset.Remove(key);
                }
                else
                {
                    multiset[key] = next;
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

        private static async Task<int> CollectDirect(IAsyncEnumerable<StreamEventBatch> stream, Dictionary<string, long> multiset)
        {
            int rows = 0;
            await foreach (var part in stream)
            {
                part.Rent(1);
                try
                {
                    rows += part.Data.Count;
                    Accumulate(part, multiset);
                }
                finally
                {
                    part.Return();
                }
            }
            return rows;
        }

        private static Watermark MakeWatermark(long version) =>
            new Watermark(ImmutableDictionary<string, AbstractWatermarkValue>.Empty.Add("src", LongWatermarkValue.Create(version)));

        private static IAsyncEnumerable<StreamEventBatch> InvokeOnWatermark(BulkWindowOperator op, Watermark wm)
        {
            var method = typeof(BulkWindowOperator).GetMethod("OnWatermark", BindingFlags.Instance | BindingFlags.NonPublic)!;
            return (IAsyncEnumerable<StreamEventBatch>)method.Invoke(op, new object[] { wm })!;
        }

        private static IAsyncEnumerable<StreamEventBatch> InvokeOnCheckpointFlush(BulkWindowOperator op)
        {
            var method = typeof(BulkWindowOperator).GetMethod("OnCheckpointFlush", BindingFlags.Instance | BindingFlags.NonPublic)!;
            return (IAsyncEnumerable<StreamEventBatch>)method.Invoke(op, null)!;
        }

        private static IAsyncEnumerable<StreamEventBatch> InvokeOnLockingEventPrepare(BulkWindowOperator op)
        {
            var method = typeof(BulkWindowOperator).GetMethod("OnLockingEventPrepare", BindingFlags.Instance | BindingFlags.NonPublic)!;
            return (IAsyncEnumerable<StreamEventBatch>)method.Invoke(op, null)!;
        }

        [Fact]
        public async Task StagedPartitionOrderAscSkipsSortAndProducesExactResults()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1, SortDirection.SortDirectionAscNullsFirst) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2), AvgFunc(2) });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            Assert.True(stagedOp.IsStagedSupportedForTests);
            Assert.True(stagedOp.StagedMatchesTreeOrderForTests);

            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            // Send scattered rows across 40 partitions in unsorted order to trigger receive-time swaps
            var rng = new Random(17);
            var allRows = new List<(object?[] row, int weight)>();
            for (int p = 0; p < 40; p++)
            {
                for (int o = 0; o < 10; o++)
                {
                    allRows.Add((new object?[] { $"p_{p:D3}", (long)(o * 10), (long)(p + o) }, 1));
                }
            }
            for (int i = allRows.Count - 1; i > 0; i--)
            {
                int j = rng.Next(i + 1);
                (allRows[i], allRows[j]) = (allRows[j], allRows[i]);
            }

            foreach (var chunk in allRows.Chunk(80))
            {
                var m1 = CreateMessage(chunk, 3);
                var m2 = CreateMessage(chunk, 3);
                try { await CollectDirect(directOp.OnRecieve(m1.Data, 1), directState); } finally { m1.Data.Data.Return(); }
                try { await CollectDirect(stagedOp.OnRecieve(m2.Data, 1), stagedState); } finally { m2.Data.Data.Return(); }
            }

            Assert.True(stagedOp.StagedSwapsCount > 0, "Expected receive-time staged swaps before watermark.");
            Assert.True(stagedOp.PreSortedSkipCountForTests > 0, "Expected ASC staged drains to execute the pre-sorted identity-skip branch.");

            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(1)), stagedState);
            Assert.Equal(400, directState.Count);
            Assert.Equal(directState, stagedState);
        }

        [Fact]
        public async Task StagedOrderByDescAndNullsLastMatchDirect()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1, SortDirection.SortDirectionDescNullsLast) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2), LagFunc(2, 1) });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            Assert.True(stagedOp.IsStagedSupportedForTests);
            Assert.False(stagedOp.StagedMatchesTreeOrderForTests);

            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            var rows = new List<(object?[] row, int weight)>();
            for (int p = 0; p < 30; p++)
            {
                object? pk = p == 0 ? null : $"part_{p:D3}";
                rows.Add((new object?[] { pk, null, 100L }, 1));
                for (int o = 0; o < 8; o++)
                {
                    rows.Add((new object?[] { pk, (long)(o * 5), (long)(o + 1) }, 1));
                }
            }

            foreach (var chunk in rows.Chunk(60))
            {
                var m1 = CreateMessage(chunk, 3);
                var m2 = CreateMessage(chunk, 3);
                try { await CollectDirect(directOp.OnRecieve(m1.Data, 1), directState); } finally { m1.Data.Data.Return(); }
                try { await CollectDirect(stagedOp.OnRecieve(m2.Data, 1), stagedState); } finally { m2.Data.Data.Return(); }
            }

            Assert.True(stagedOp.StagedSwapsCount > 0);
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(1)), stagedState);
            Assert.Equal(directState, stagedState);

            // Post-watermark incremental updates & retractions
            var wave2 = new List<(object?[] row, int weight)>();
            for (int p = 0; p < 15; p++)
            {
                object? pk = p == 0 ? null : $"part_{p:D3}";
                wave2.Add((new object?[] { pk, 15L, 4L }, -1));
                wave2.Add((new object?[] { pk, 22L, 50L }, 1));
            }
            var u1 = CreateMessage(wave2, 3);
            var u2 = CreateMessage(wave2, 3);
            try { await CollectDirect(directOp.OnRecieve(u1.Data, 2), directState); } finally { u1.Data.Data.Return(); }
            try { await CollectDirect(stagedOp.OnRecieve(u2.Data, 2), stagedState); } finally { u2.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(2)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(2)), stagedState);
            Assert.Equal(directState, stagedState);
        }

        [Fact]
        public async Task StagedComputedOrderByUnpartitionedAndDuplicateKeysMatchDirect()
        {
            // Case 1: direct PARTITION BY + computed ORDER BY (col1 * -1)
            var computedOrderRel = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>()
                {
                    new SortField()
                    {
                        Expression = new ScalarFunction()
                        {
                            ExtensionUrn = FunctionsArithmetic.Urn,
                            ExtensionName = FunctionsArithmetic.Multiply,
                            Arguments = new List<Expression>() { Field(1), new NumericLiteral() { Value = -1 } }
                        },
                        SortDirection = SortDirection.SortDirectionAscNullsFirst
                    }
                },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var direct1 = await Start(computedOrderRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var staged1 = await Start(computedOrderRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);
            Assert.True(staged1.IsStagedSupportedForTests);
            Assert.False(staged1.StagedMatchesTreeOrderForTests);

            var rows = Enumerable.Range(0, 120).Select(i => ((object?[])new object?[] { (long)(i % 10), (long)i, (long)(i * 2) }, 1)).ToList();
            var d1 = new Dictionary<string, long>();
            var s1 = new Dictionary<string, long>();
            var m1a = CreateMessage(rows, 3);
            var m1b = CreateMessage(rows, 3);
            try { await CollectDirect(direct1.OnRecieve(m1a.Data, 1), d1); } finally { m1a.Data.Data.Return(); }
            try { await CollectDirect(staged1.OnRecieve(m1b.Data, 1), s1); } finally { m1b.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(direct1, MakeWatermark(1)), d1);
            await CollectDirect(InvokeOnWatermark(staged1, MakeWatermark(1)), s1);
            Assert.Equal(d1, s1);

            // Case 2: unpartitioned ORDER BY DESC
            var unpartDescRel = MakeWindow(
                inputColumns: 2,
                partitionBy: new List<Expression>(),
                orderBy: new List<SortField>() { SortBy(0, SortDirection.SortDirectionDescNullsFirst) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(1) });
            var direct2 = await Start(unpartDescRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var staged2 = await Start(unpartDescRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);
            Assert.True(staged2.IsStagedSupportedForTests);
            Assert.False(staged2.StagedMatchesTreeOrderForTests);

            var rows2 = Enumerable.Range(0, 100).Select(i => ((object?[])new object?[] { (long)i, (long)(i + 1) }, 1)).ToList();
            var d2 = new Dictionary<string, long>();
            var s2 = new Dictionary<string, long>();
            var m2a = CreateMessage(rows2, 2);
            var m2b = CreateMessage(rows2, 2);
            try { await CollectDirect(direct2.OnRecieve(m2a.Data, 1), d2); } finally { m2a.Data.Data.Return(); }
            try { await CollectDirect(staged2.OnRecieve(m2b.Data, 1), s2); } finally { m2b.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(direct2, MakeWatermark(1)), d2);
            await CollectDirect(InvokeOnWatermark(staged2, MakeWatermark(1)), s2);
            Assert.Equal(d2, s2);

            // Case 3: unpartitioned unordered OVER () + duplicate direct keys PARTITION BY c0, c0 ORDER BY c1, c0
            var dupKeysRel = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0), Field(0) },
                orderBy: new List<SortField>() { SortBy(1), SortBy(0) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });
            var direct3 = await Start(dupKeysRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var staged3 = await Start(dupKeysRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);
            Assert.True(staged3.IsStagedSupportedForTests);
            Assert.True(staged3.StagedMatchesTreeOrderForTests);

            var d3 = new Dictionary<string, long>();
            var s3 = new Dictionary<string, long>();
            var m3a = CreateMessage(rows, 3);
            var m3b = CreateMessage(rows, 3);
            try { await CollectDirect(direct3.OnRecieve(m3a.Data, 1), d3); } finally { m3a.Data.Data.Return(); }
            try { await CollectDirect(staged3.OnRecieve(m3b.Data, 1), s3); } finally { m3b.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(direct3, MakeWatermark(1)), d3);
            await CollectDirect(InvokeOnWatermark(staged3, MakeWatermark(1)), s3);
            Assert.Equal(d3, s3);

            var unorderedRel = MakeWindow(
                inputColumns: 2,
                partitionBy: new List<Expression>(),
                orderBy: new List<SortField>(),
                functions: new List<WindowFunction>() { SumFunc(1, new UnboundedWindowBound(), new UnboundedWindowBound()) });
            var direct4 = await Start(unorderedRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var staged4 = await Start(unorderedRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);
            Assert.True(staged4.IsStagedSupportedForTests);
            Assert.True(staged4.StagedMatchesTreeOrderForTests);

            var d4 = new Dictionary<string, long>();
            var s4 = new Dictionary<string, long>();
            var m4a = CreateMessage(rows2, 2);
            var m4b = CreateMessage(rows2, 2);
            try { await CollectDirect(direct4.OnRecieve(m4a.Data, 1), d4); } finally { m4a.Data.Data.Return(); }
            try { await CollectDirect(staged4.OnRecieve(m4b.Data, 1), s4); } finally { m4b.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(direct4, MakeWatermark(1)), d4);
            await CollectDirect(InvokeOnWatermark(staged4, MakeWatermark(1)), s4);
            Assert.Equal(d4, s4);
        }

        [Fact]
        public async Task ComputedPartitionByDisablesStagedAndKeepsTier2Working()
        {
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>()
                {
                    new ScalarFunction()
                    {
                        ExtensionUrn = FunctionsString.Urn,
                        ExtensionName = FunctionsString.Lower,
                        Arguments = new List<Expression>() { Field(0) }
                    }
                },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var op = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: true, minSwapBytes: 256, drainPages: 1);

            Assert.False(op.IsStagedSupportedForTests);
            Assert.False(op.StagedMatchesTreeOrderForTests);

            var rows = Enumerable.Range(0, 100)
                .Select(i => ((object?[])new object?[] { (i % 2 == 0 ? "Part_" : "part_") + (i % 5), (long)i, (long)(i + 1) }, 1))
                .ToList();
            var directState = new Dictionary<string, long>();
            var tier2State = new Dictionary<string, long>();
            var m1 = CreateMessage(rows, 3);
            var m2 = CreateMessage(rows, 3);
            try { await CollectDirect(directOp.OnRecieve(m1.Data, 1), directState); } finally { m1.Data.Data.Return(); }
            try { await CollectDirect(op.OnRecieve(m2.Data, 1), tier2State); } finally { m2.Data.Data.Return(); }

            // Must buffer in Tier-2 and never escalate to Tier-3
            Assert.True(op.HasDeferredRows, "Expected Tier-2 buffering to hold deferred rows for computed PARTITION BY.");
            Assert.False(op.IsStagedActiveForTests);
            Assert.Equal(0L, op.StagedSwapsCount);

            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), tier2State);
            Assert.False(op.HasDeferredRows);
            Assert.Equal(directState, tier2State);
        }

        [Fact]
        public async Task StagedDeleteRetractionsEmitDuringBackgroundDrainAndReinsertCleanly()
        {
            _pageSizeBytes = 512;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            string pad = new string('w', 64);
            var initRows = Enumerable.Range(0, 300)
                .Select(i => ((object?[])new object?[] { $"{pad}_{i:D4}", (long)i, (long)(i * 3) }, 1))
                .ToList();

            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();
            var m1 = CreateMessage(initRows, 3);
            var m2 = CreateMessage(initRows, 3);
            try { await CollectDirect(directOp.OnRecieve(m1.Data, 1), directState); } finally { m1.Data.Data.Return(); }
            try { await CollectDirect(stagedOp.OnRecieve(m2.Data, 1), stagedState); } finally { m2.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(1)), stagedState);
            Assert.Equal(300, stagedState.Count);

            // Gate chunk 2 so chunk 1 publishes delete retractions into DrainChannel deterministically before the next OnRecieve pumps them
            var chunk2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseChunk2 = new ManualResetEventSlim(false);
            int chunkCalls = 0;
            stagedOp.StagedDrainChunkHookForTests = _ =>
            {
                if (Interlocked.Increment(ref chunkCalls) == 2)
                {
                    chunk2Entered.TrySetResult();
                    Assert.True(releaseChunk2.Wait(TimeSpan.FromSeconds(15)), "Chunk 2 gate timed out.");
                }
            };

            try
            {
                var delRows = initRows.Select(r => (r.Item1, -1)).ToList();
                var d1 = CreateMessage(delRows, 3);
                var d2 = CreateMessage(delRows, 3);
                try { await CollectDirect(directOp.OnRecieve(d1.Data, 2), directState); } finally { d1.Data.Data.Return(); }
                try { await CollectDirect(stagedOp.OnRecieve(d2.Data, 2), stagedState); } finally { d2.Data.Data.Return(); }

                await chunk2Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));

                // Pump ready retractions during OnRecieve BEFORE watermark
                var probeRows = new (object?[] row, int weight)[] { (new object?[] { $"{pad}_9999", 9999L, 7L }, 1) };
                var p1 = CreateMessage(probeRows, 3);
                var p2 = CreateMessage(probeRows, 3);
                int preWatermarkEmitted;
                try { await CollectDirect(directOp.OnRecieve(p1.Data, 2), directState); } finally { p1.Data.Data.Return(); }
                try { preWatermarkEmitted = await CollectDirect(stagedOp.OnRecieve(p2.Data, 2), stagedState); } finally { p2.Data.Data.Return(); }
                Assert.True(preWatermarkEmitted > 0, "Expected background drain delete retractions to be emitted during OnRecieve before watermark.");

                releaseChunk2.Set();
                await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(2)), directState);
                await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(2)), stagedState);
                Assert.Single(stagedState);
                Assert.Equal(directState, stagedState);

                // Reinsert deleted rows cleanly
                stagedOp.StagedDrainChunkHookForTests = null;
                var r1 = CreateMessage(initRows.Take(50).ToList(), 3);
                var r2 = CreateMessage(initRows.Take(50).ToList(), 3);
                try { await CollectDirect(directOp.OnRecieve(r1.Data, 3), directState); } finally { r1.Data.Data.Return(); }
                try { await CollectDirect(stagedOp.OnRecieve(r2.Data, 3), stagedState); } finally { r2.Data.Data.Return(); }
                await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(3)), directState);
                await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(3)), stagedState);
                Assert.Equal(51, stagedState.Count);
                Assert.Equal(directState, stagedState);
            }
            finally
            {
                releaseChunk2.Set();
            }
        }

        [Fact]
        public async Task StagedExactRowCancellationDuplicateWeightsAndRetractionFirstMatchDirect()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var tier2Op = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: true);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);

            var directState = new Dictionary<string, long>();
            var tier2State = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            async Task ApplyBatches(IReadOnlyList<IReadOnlyList<(object?[] row, int weight)>> batches, long ver)
            {
                foreach (var rows in batches)
                {
                    var m1 = CreateMessage(rows, 3);
                    var m2 = CreateMessage(rows, 3);
                    var m3 = CreateMessage(rows, 3);
                    try { await CollectDirect(directOp.OnRecieve(m1.Data, ver), directState); } finally { m1.Data.Data.Return(); }
                    try { await CollectDirect(tier2Op.OnRecieve(m2.Data, ver), tier2State); } finally { m2.Data.Data.Return(); }
                    try { await CollectDirect(stagedOp.OnRecieve(m3.Data, ver), stagedState); } finally { m3.Data.Data.Return(); }
                }
                await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(ver)), directState);
                await CollectDirect(InvokeOnWatermark(tier2Op, MakeWatermark(ver)), tier2State);
                await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(ver)), stagedState);
                Assert.Equal(directState, tier2State);
                Assert.Equal(directState, stagedState);
            }

            string pad = new string('w', 48);
            // Wave 1: duplicate rows (weight 2), exact +1/-1 cancellation, and retraction-first (-1) spanning multiple swaps
            var w1Batch1 = new List<(object?[] row, int weight)>
            {
                (new object?[] { $"{pad}_a", 1L, 10L }, 2),
                (new object?[] { $"{pad}_a", 2L, 20L }, 1),
                (new object?[] { $"{pad}_a", 3L, 30L }, -1),
                (new object?[] { $"{pad}_b", 1L, 5L }, 1),
            };
            for (int i = 0; i < 40; i++)
            {
                w1Batch1.Add((new object?[] { $"{pad}_pad_{i:D3}", (long)i, (long)i }, 1));
            }
            var w1Batch2 = new List<(object?[] row, int weight)>
            {
                (new object?[] { $"{pad}_a", 2L, 20L }, -1),
                (new object?[] { $"{pad}_c", 1L, 7L }, 3),
            };
            for (int i = 0; i < 40; i++)
            {
                w1Batch2.Add((new object?[] { $"{pad}_pad_{i:D3}", (long)i, (long)i }, -1));
            }
            await ApplyBatches(new[] { w1Batch1, w1Batch2 }, 1);

            // Wave 2: retract 1 copy of duplicate, cancel retraction-first with +1, plus cancelling update on live row across swaps
            var w2Batch1 = new List<(object?[] row, int weight)>
            {
                (new object?[] { $"{pad}_a", 1L, 10L }, -1),
                (new object?[] { $"{pad}_a", 3L, 30L }, 1),
                (new object?[] { $"{pad}_b", 1L, 5L }, -1),
            };
            for (int i = 0; i < 40; i++)
            {
                w2Batch1.Add((new object?[] { $"{pad}_w2_{i:D3}", (long)i, (long)i }, 1));
            }
            var w2Batch2 = new List<(object?[] row, int weight)>
            {
                (new object?[] { $"{pad}_b", 1L, 5L }, 1),
                (new object?[] { $"{pad}_c", 1L, 7L }, -2),
            };
            await ApplyBatches(new[] { w2Batch1, w2Batch2 }, 2);
            Assert.True(stagedOp.StagedSwapsCount >= 2, $"Expected receive-time swaps across cancellation waves, got {stagedOp.StagedSwapsCount}.");
            Assert.Equal(0L, tier2Op.StagedSwapsCount);
        }

        [Fact]
        public async Task StagedEmitOnlyWithinMaxRowNumberTopOneMatchesDirect()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1, SortDirection.SortDirectionDescNullsLast) },
                functions: new List<WindowFunction>() { RowNumberFunc(maxRowNumber: 1, emitOnlyWithinMax: true) },
                emit: new List<int>() { 0, 1, 2 });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var stagedOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            var directState = new Dictionary<string, long>();
            var stagedState = new Dictionary<string, long>();

            var wave1 = new List<(object?[] row, int weight)>();
            for (int p = 0; p < 40; p++)
            {
                for (int t = 0; t < 6; t++)
                {
                    wave1.Add((new object?[] { $"u_{p:D3}", (long)(t * 10), $"v_{p}_{t}" }, 1));
                }
            }
            var m1 = CreateMessage(wave1, 3);
            var m2 = CreateMessage(wave1, 3);
            try { await CollectDirect(directOp.OnRecieve(m1.Data, 1), directState); } finally { m1.Data.Data.Return(); }
            try { await CollectDirect(stagedOp.OnRecieve(m2.Data, 1), stagedState); } finally { m2.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(1)), stagedState);
            Assert.Equal(40, directState.Count);
            Assert.Equal(directState, stagedState);

            // Wave 2: delete current top-1 (t=5 -> ts=50) for even partitions, insert new top-1 (ts=99) for odd partitions
            var wave2 = new List<(object?[] row, int weight)>();
            for (int p = 0; p < 40; p++)
            {
                if (p % 2 == 0)
                {
                    wave2.Add((new object?[] { $"u_{p:D3}", 50L, $"v_{p}_5" }, -1));
                }
                else
                {
                    wave2.Add((new object?[] { $"u_{p:D3}", 99L, $"v_{p}_new" }, 1));
                }
            }
            var u1 = CreateMessage(wave2, 3);
            var u2 = CreateMessage(wave2, 3);
            try { await CollectDirect(directOp.OnRecieve(u1.Data, 2), directState); } finally { u1.Data.Data.Return(); }
            try { await CollectDirect(stagedOp.OnRecieve(u2.Data, 2), stagedState); } finally { u2.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(2)), directState);
            await CollectDirect(InvokeOnWatermark(stagedOp, MakeWatermark(2)), stagedState);
            Assert.Equal(40, directState.Count);
            Assert.Equal(directState, stagedState);
        }

        [Fact]
        public async Task NaturalEscalationViaCacheMissesActivatesStagedAndClearsOnWatermark()
        {
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 64 * 1024, drainPages: 4);
            var refOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);

            var rng = new Random(77);
            const int distinctKeys = 16_000;
            const int batchSize = 500;
            var batch = new List<(object?[] row, int weight)>(batchSize);
            string keyPad = new string('k', 48);
            bool sawTier2 = false;
            bool sawTier3 = false;
            var expected = new Dictionary<string, long>();
            var actual = new Dictionary<string, long>();

            for (int round = 0; round < 160; round++)
            {
                batch.Clear();
                for (int i = 0; i < batchSize; i++)
                {
                    int k = rng.Next(0, distinctKeys);
                    batch.Add((new object?[] { $"{keyPad}_{k:D6}", (long)i, 1L }, 1));
                }
                var msg = CreateMessage(batch, 3);
                try { await CollectDirect(op.OnRecieve(msg.Data, 1), actual); } finally { msg.Data.Data.Return(); }
                // Feed reference operator in sub-64-row chunks so it stays strictly direct (never latches Tier-2)
                foreach (var refChunk in batch.Chunk(32))
                {
                    var refMsg = CreateMessage(refChunk, 3);
                    try { await CollectDirect(refOp.OnRecieve(refMsg.Data, 1), expected); } finally { refMsg.Data.Data.Return(); }
                }

                if (op.IsBufferingForTests) sawTier2 = true;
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
            Assert.True(op.StagedSwapsCount > 0, "Expected receive-time staged swaps after escalation.");
            Assert.False(refOp.IsBufferingForTests, "Expected direct reference operator to remain out of Tier-2 before watermark.");
            Assert.Equal(0L, refOp.StagedSwapsCount);

            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
            await CollectDirect(InvokeOnWatermark(refOp, MakeWatermark(1)), expected);
            Assert.False(op.IsBufferingForTests);
            Assert.False(op.IsStagedActiveForTests);
            Assert.False(op.HasDeferredRows);
            Assert.NotEmpty(actual);
            Assert.Equal(expected, actual);
        }

        [Fact]
        public async Task NaturalEscalationViaLowDensityByteCeiling()
        {
            _cachePageCount = 4096;
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc() });

            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 128 * 1024, drainPages: 4);

            // Populate > 500 leaves with 64-byte string keys so a 400-row byte-ceiling flush hits < 4 rows/leaf
            string keyPad = new string('g', 56);
            var seedRows = new List<(object?[] row, int weight)>(500);
            for (int k = 0; k < 6_000; k++)
            {
                seedRows.Add((new object?[] { $"{keyPad}_{k:D6}", 0L, "s" }, 1));
                if (seedRows.Count == 500)
                {
                    var m = CreateMessage(seedRows, 3);
                    try { await DrainDirect(op.OnRecieve(m.Data, 1)); } finally { m.Data.Data.Return(); }
                    seedRows.Clear();
                }
            }

            // Send scattered wide rows (~40 KB payload) to hit MaxPendingBytes (16 MB) at ~400 rows (< 4 rows/leaf)
            string widePayload = new string('x', 40_000);
            var rng = new Random(99);
            bool sawTier3 = false;
            for (int round = 0; round < 60; round++)
            {
                var wideRows = new List<(object?[] row, int weight)>(100);
                for (int i = 0; i < 100; i++)
                {
                    int k = rng.Next(0, 6_000);
                    wideRows.Add((new object?[] { $"{keyPad}_{k:D6}", (long)(round * 100 + i + 1), widePayload }, 1));
                }
                var msg = CreateMessage(wideRows, 3);
                try { await DrainDirect(op.OnRecieve(msg.Data, 1)); } finally { msg.Data.Data.Return(); }
                if (op.IsStagedActiveForTests)
                {
                    sawTier3 = true;
                    if (op.StagedSwapsCount > 0)
                    {
                        break;
                    }
                }
            }

            Assert.True(sawTier3, "Expected low-density byte-ceiling flushes to trigger Tier-3 escalation.");
            Assert.True(op.StagedSwapsCount > 0, "Expected receive-time staged swap after low-density escalation.");
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));
            Assert.False(op.IsStagedActiveForTests);
        }

        [Fact]
        public async Task CacheResidentScatterLatchesTier2ButNeverEscalates()
        {
            _cachePageCount = 4096;
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 64 * 1024, drainPages: 4);

            // Seed 6,000 rows that fit comfortably inside the 4,096-page cache
            var seed = Enumerable.Range(0, 6_000)
                .Select(i => ((object?[])new object?[] { $"g_{i:D5}", 0L, 1L }, 1))
                .ToList();
            var mSeed = CreateMessage(seed, 3);
            try { await DrainDirect(op.OnRecieve(mSeed.Data, 1)); } finally { mSeed.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            // Send scattered 200-row batches: enough to latch Tier-2 (>= 64 rows, low density), zero cache misses -> never escalate
            var rng = new Random(99);
            bool sawTier2 = false;
            for (int round = 0; round < 40; round++)
            {
                var batch = Enumerable.Range(0, 200)
                    .Select(i => ((object?[])new object?[] { $"g_{rng.Next(0, 6_000):D5}", (long)(round + 1), 1L }, 1))
                    .ToList();
                var m = CreateMessage(batch, 3);
                try { await DrainDirect(op.OnRecieve(m.Data, 2)); } finally { m.Data.Data.Return(); }
                if (op.IsBufferingForTests) sawTier2 = true;
                Assert.False(op.IsStagedActiveForTests, $"Cache-resident scatter escalated to Tier-3 at round {round} (misses={op.PrimaryCacheMissesForTests}).");
            }

            Assert.True(sawTier2, "Expected scattered cache-resident workload to latch Tier-2 so the escalation gate is exercised.");
            Assert.Equal(0L, op.StagedSwapsCount);
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(2)));
        }

        [Fact]
        public async Task DisableStagedTreeSwitchWiringControlsOperatorDefaults()
        {
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc() });

            var op = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            Assert.Same(BulkWindowOperator.StagedDefaults, op.CoordinatorDefaultsForTests);
            Assert.Equal("FlowtideDotNet.DisableBulkWindowStagedTree", BulkWindowOperator.DisableStagedTreeSwitchName);
            Assert.Equal(BulkWindowOperator.DisableStagedTreeSwitchName, BulkWindowOperator.StagedDefaults.DisableSwitchName);

            // Verify isolated switch parsing without mutating process-wide defaults
            string uniqueSwitch = "FlowtideDotNet.TestWinSwitch_" + Guid.NewGuid().ToString("N");
            var enabledDefaults = new StagedTreeDefaults(uniqueSwitch);
            Assert.True(enabledDefaults.Buffering);

            AppContext.SetSwitch(uniqueSwitch, true);
            try
            {
                var disabledDefaults = new StagedTreeDefaults(uniqueSwitch);
                Assert.False(disabledDefaults.Buffering);
            }
            finally
            {
                AppContext.SetSwitch(uniqueSwitch, false);
            }

            // Verify disabled staging on a real spilling operator still runs Tier-2 but never escalates to Tier-3
            _cachePageCount = 32;
            _pageSizeBytes = 1024;
            var spillOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 16 * 1024, drainPages: 2);
            var rng = new Random(33);
            string pad = new string('s', 48);
            bool sawTier2 = false;
            for (int round = 0; round < 35; round++)
            {
                var batch = Enumerable.Range(0, 300)
                    .Select(i => ((object?[])new object?[] { $"{pad}_{rng.Next(0, 8000):D5}", (long)i, 1L }, 1))
                    .ToList();
                var m = CreateMessage(batch, 3);
                try { await DrainDirect(spillOp.OnRecieve(m.Data, 1)); } finally { m.Data.Data.Return(); }
                if (spillOp.IsBufferingForTests) sawTier2 = true;
                Assert.False(spillOp.IsStagedActiveForTests);
            }
            Assert.True(sawTier2, "Expected Tier-2 buffering to remain active when Tier-3 staging is disabled.");
            Assert.Equal(0L, spillOp.StagedSwapsCount);
        }

        [Fact]
        public async Task DormantHotPathHasZeroCoordinatorAllocationOverhead()
        {
            _cachePageCount = 4096;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var op = await Start(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false);
            var warmRows = Enumerable.Range(0, 100).Select(i => ((object?[])new object?[] { "dense_part", (long)i, 1L }, 1)).ToList();
            for (int i = 0; i < 5; i++)
            {
                var wm = CreateMessage(warmRows, 3);
                try { await DrainDirect(op.OnRecieve(wm.Data, 1)); } finally { wm.Data.Data.Return(); }
            }
            Assert.False(op.IsBufferingForTests);
            Assert.False(op.IsStagedActiveForTests);

            var flushDelegate = (Func<IAsyncEnumerable<StreamEventBatch>>)Delegate.CreateDelegate(
                typeof(Func<IAsyncEnumerable<StreamEventBatch>>),
                op,
                typeof(BulkWindowOperator).GetMethod("OnCheckpointFlush", BindingFlags.Instance | BindingFlags.NonPublic)!);
            _ = flushDelegate();

            long beforeFlush = GC.GetAllocatedBytesForCurrentThread();
            var flushStream = flushDelegate();
            long flushAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeFlush;
            Assert.Same(EmptyAsyncEnumerable<StreamEventBatch>.Instance, flushStream);
            Assert.Equal(0L, flushAlloc);

            var coordField = typeof(BulkWindowOperator).GetField("_stagedCoordinator", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var coordinator = (StagedTreeCoordinator)coordField.GetValue(op)!;
            _ = coordinator.OnWatermark();
            long beforeWm = GC.GetAllocatedBytesForCurrentThread();
            var wmStream = coordinator.OnWatermark();
            long wmAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeWm;
            Assert.Same(EmptyAsyncEnumerable<StreamEventBatch>.Instance, wmStream);
            Assert.Equal(0L, wmAlloc);
        }

        [Fact]
        public async Task DisabledStagingReusesScratchAcrossRepeatedLargeDirectBatches()
        {
            const int batchSize = 20_000;
            _cachePageCount = 100_000;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc() });
            var op = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var rows = Enumerable.Range(0, batchSize)
                .Select(i => ((object?[])new object?[] { (long)(i / 100), (long)(i % 100), 1L }, 1))
                .ToList();
            var bump = rows.Select(r => (r.Item1, 1)).ToList();
            var unbump = rows.Select(r => (r.Item1, -1)).ToList();
            var scratchFields = new[] { "_keyScratch", "_valueScratch", "_tempValueScratch", "_duplicateTagScratch", "_sortIndicesScratch" }
                .Select(name => typeof(BulkWindowOperator).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!)
                .ToArray();

            var seed = CreateMessage(rows, 3);
            try { await DrainDirect(op.OnRecieve(seed.Data, 1)); } finally { seed.Data.Data.Return(); }
            for (int warm = 0; warm < 2; warm++)
            {
                var w1 = CreateMessage(bump, 3);
                try { await DrainDirect(op.OnRecieve(w1.Data, 1)); } finally { w1.Data.Data.Return(); }
                var w2 = CreateMessage(unbump, 3);
                try { await DrainDirect(op.OnRecieve(w2.Data, 1)); } finally { w2.Data.Data.Return(); }
            }
            Assert.False(op.IsBufferingForTests);

            var warmedScratch = scratchFields.Select(field => (Array)field.GetValue(op)!).ToArray();
            for (int i = 0; i < warmedScratch.Length; i++)
            {
                Assert.True(warmedScratch[i].Length >= batchSize,
                    $"{scratchFields[i].Name} was discarded after a large direct batch (len={warmedScratch[i].Length}).");
            }

            var measured = CreateMessage(bump, 3);
            try
            {
                long before = GC.GetTotalAllocatedBytes(precise: true);
                await DrainDirect(op.OnRecieve(measured.Data, 1));
                long allocated = GC.GetTotalAllocatedBytes(precise: true) - before;
                Assert.False(op.IsBufferingForTests);
                for (int i = 0; i < warmedScratch.Length; i++)
                {
                    Assert.Same(warmedScratch[i], scratchFields[i].GetValue(op));
                }
                Assert.True(allocated < batchSize * 44L / 2, $"Steady-state {batchSize}-row direct batch allocated {allocated} B");
            }
            finally { measured.Data.Data.Return(); }
        }

        [Fact]
        public async Task DormantOnRecieveEnumerationAllocatesNoInnerWrapperStateMachine()
        {
            _cachePageCount = 4096;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var processBatchMethod = typeof(BulkWindowOperator).GetMethod("ProcessBatch", BindingFlags.Instance | BindingFlags.NonPublic)!;

            foreach (bool buffering in new[] { false, true })
            {
                var op = await Start(relation, buffering: buffering, stageEveryBatch: false, deferEveryBatch: false);
                var processBatchDelegate = (Func<StreamEventBatch, long, IAsyncEnumerable<StreamEventBatch>>)
                    processBatchMethod.CreateDelegate(typeof(Func<StreamEventBatch, long, IAsyncEnumerable<StreamEventBatch>>), op);

                var emptyMsg = CreateMessage(Array.Empty<(object?[] row, int weight)>(), 3);
                try
                {
                    await DrainDirect(op.OnRecieve(emptyMsg.Data, 1));
                    await DrainDirect(processBatchDelegate(emptyMsg.Data, 1));
                    await DrainDirect(op.OnRecieve(emptyMsg.Data, 1));
                    await DrainDirect(processBatchDelegate(emptyMsg.Data, 1));

                    // Verify 0 bytes allocated during MoveNextAsync (no inner wrapper state machine)
                    var enumerable = op.OnRecieve(emptyMsg.Data, 1);
                    long beforeMoveNext = GC.GetAllocatedBytesForCurrentThread();
                    await using (var enumerator = enumerable.GetAsyncEnumerator())
                    {
                        Assert.False(await enumerator.MoveNextAsync());
                    }
                    long moveNextAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeMoveNext;
                    Assert.Equal(0L, moveNextAlloc);

                    // Verify total OnRecieve allocation (construct + enumerate) matches a single direct ProcessBatch iterator
                    long beforeOnRecieve = GC.GetAllocatedBytesForCurrentThread();
                    await using (var enumerator = op.OnRecieve(emptyMsg.Data, 1).GetAsyncEnumerator())
                    {
                        Assert.False(await enumerator.MoveNextAsync());
                    }
                    long onRecieveAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeOnRecieve;

                    long beforeCore = GC.GetAllocatedBytesForCurrentThread();
                    await using (var enumerator = processBatchDelegate(emptyMsg.Data, 1).GetAsyncEnumerator())
                    {
                        Assert.False(await enumerator.MoveNextAsync());
                    }
                    long coreAlloc = GC.GetAllocatedBytesForCurrentThread() - beforeCore;

                    Assert.Equal(coreAlloc, onRecieveAlloc);
                }
                finally { emptyMsg.Data.Data.Return(); }
            }
        }

        [Fact]
        public async Task UnpartitionedComputedOrderByDisablesTier3AndFallsBackToTier2()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 2,
                partitionBy: new List<Expression>(),
                orderBy: new List<SortField>()
                {
                    new SortField()
                    {
                        Expression = new ScalarFunction()
                        {
                            ExtensionUrn = FunctionsArithmetic.Urn,
                            ExtensionName = FunctionsArithmetic.Multiply,
                            Arguments = new List<Expression>() { Field(1), new NumericLiteral() { Value = -1 } }
                        },
                        SortDirection = SortDirection.SortDirectionAscNullsFirst
                    }
                },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(1) });

            var directOp = await Start(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var fallbackOp = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: true, minSwapBytes: 256, drainPages: 1);
            Assert.False(fallbackOp.IsStagedSupportedForTests);
            Assert.False(fallbackOp.StagedMatchesTreeOrderForTests);

            var directState = new Dictionary<string, long>();
            var fallbackState = new Dictionary<string, long>();

            // Wave 1 (initial load)
            var wave1 = Enumerable.Range(0, 120).Select(i => ((object?[])new object?[] { (long)i, (long)(i * 3) }, 1)).ToList();
            foreach (var chunk in wave1.Chunk(40))
            {
                var m1 = CreateMessage(chunk, 2);
                var m2 = CreateMessage(chunk, 2);
                try { await CollectDirect(directOp.OnRecieve(m1.Data, 1), directState); } finally { m1.Data.Data.Return(); }
                try { await CollectDirect(fallbackOp.OnRecieve(m2.Data, 1), fallbackState); } finally { m2.Data.Data.Return(); }
            }
            Assert.True(fallbackOp.HasDeferredRows);
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(1)), directState);
            await CollectDirect(InvokeOnWatermark(fallbackOp, MakeWatermark(1)), fallbackState);
            Assert.Equal(directState, fallbackState);
            Assert.Equal(0L, fallbackOp.StagedSwapsCount);
            Assert.Equal(0L, fallbackOp.PreSortedSkipCountForTests);

            // Wave 2 (incremental deletes + inserts)
            var wave2 = new List<(object?[] row, int weight)>();
            for (int i = 0; i < 40; i++)
            {
                wave2.Add((wave1[i].Item1, -1));
                wave2.Add((new object?[] { (long)(200 + i), (long)(i * 5) }, 1));
            }
            var u1 = CreateMessage(wave2, 2);
            var u2 = CreateMessage(wave2, 2);
            try { await CollectDirect(directOp.OnRecieve(u1.Data, 2), directState); } finally { u1.Data.Data.Return(); }
            try { await CollectDirect(fallbackOp.OnRecieve(u2.Data, 2), fallbackState); } finally { u2.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(directOp, MakeWatermark(2)), directState);
            await CollectDirect(InvokeOnWatermark(fallbackOp, MakeWatermark(2)), fallbackState);
            Assert.Equal(directState, fallbackState);
            Assert.Equal(0L, fallbackOp.StagedSwapsCount);
        }

        [Fact]
        public async Task CheckpointFlushLockingPrepareAndCheckpointGuardWorkCorrectly()
        {
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var op = await Start(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 64L * 1024 * 1024, drainPages: 1);

            var rows = Enumerable.Range(0, 20).Select(i => ((object?[])new object?[] { $"p_{i % 4}", (long)i, 10L }, 1)).ToList();
            var m = CreateMessage(rows, 3);
            try { await DrainDirect(op.OnRecieve(m.Data, 1)); } finally { m.Data.Data.Return(); }

            Assert.True(op.HasDeferredRows);
            // OnCheckpoint without flushing must fail closed
            await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());

            // OnCheckpointFlush flushes staged rows into persistent tree WITHOUT prematurely running SendData()
            var flushEmitted = new Dictionary<string, long>();
            await CollectDirect(InvokeOnCheckpointFlush(op), flushEmitted);
            Assert.Empty(flushEmitted);
            Assert.False(op.HasDeferredRows);
            await op.OnCheckpoint();

            // OnLockingEventPrepare flushes new staged rows AND runs SendData()
            var moreRows = Enumerable.Range(20, 10).Select(i => ((object?[])new object?[] { $"p_{i % 4}", (long)i, 10L }, 1)).ToList();
            var m2 = CreateMessage(moreRows, 3);
            try { await DrainDirect(op.OnRecieve(m2.Data, 2)); } finally { m2.Data.Data.Return(); }
            Assert.True(op.HasDeferredRows);

            var prepareEmitted = new Dictionary<string, long>();
            await CollectDirect(InvokeOnLockingEventPrepare(op), prepareEmitted);
            Assert.False(op.HasDeferredRows);
            Assert.Equal(30, prepareEmitted.Count);
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(false, true)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public async Task FlushThenSendData_CancellationDuringTier2FlushDeliversDetachedBatchAndNeverLeaks(bool useLockingPrepare, bool cancelDuringProduction)
        {
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            int cancelArmed = 0;
            int cancelTriggered = 0;
            BulkWindowOperator? opRef = null;
            Action<string>? counterHook = cancelDuringProduction
                ? name =>
                {
                    // Cancel at the exact moment _emitter.GetCurrentBatch() has detached batch 1 (via _eventsOutCounter.Add)
                    // BEFORE FlushThenSendData hits yield return batch. Because the cancellation check is AFTER yield return,
                    // the consumer MUST still receive and return that detached batch before OperationCanceledException is thrown.
                    if (name == "events" && Volatile.Read(ref cancelArmed) == 1 && Interlocked.Exchange(ref cancelTriggered, 1) == 0)
                    {
                        ((IStreamVertexCancellation)opRef!).CancelPendingOperations().GetAwaiter().GetResult();
                    }
                }
                : null;

            var (op, mem, sm) = await StartTracked(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: true, onCounterAdd: counterHook);
            opRef = op;

            // Seed and emit 250 rows at W1 so deleting them produces >= 2 OutputBatchSize (100) retraction batches during Tier-2 flush
            var seed = Enumerable.Range(0, 250).Select(i => ((object?[])new object?[] { $"p_{i:D3}", (long)i, 5L }, 1)).ToList();
            var m1 = CreateMessage(seed, 3);
            try { await DrainDirect(op.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            // Buffer 250 deletes in Tier-2
            var del = seed.Select(r => (r.Item1, -1)).ToList();
            var m2 = CreateMessage(del, 3);
            try { await DrainDirect(op.OnRecieve(m2.Data, 2)); } finally { m2.Data.Data.Return(); }
            Assert.True(op.HasDeferredRows);

            Volatile.Write(ref cancelArmed, 1);

            int yieldedBatches = 0;
            var stream = useLockingPrepare
                ? InvokeOnLockingEventPrepare(op)
                : InvokeOnWatermark(op, MakeWatermark(2));

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                await foreach (var batch in stream)
                {
                    batch.Data.Rent(1);
                    batch.Data.Return();
                    yieldedBatches++;
                    if (!cancelDuringProduction && yieldedBatches == 1)
                    {
                        await ((IStreamVertexCancellation)op).CancelPendingOperations();
                    }
                }
            });

            Assert.Equal(1, yieldedBatches);
            if (cancelDuringProduction)
            {
                Assert.Equal(1, cancelTriggered);
            }
            await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);

            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OnWatermark_CancellationDuringZeroYieldInitialFlushStopsBeforeSendData()
        {
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            int cancelArmed = 0;
            int cancelTriggered = 0;
            BulkWindowOperator? opRef = null;
            var (op, mem, sm) = await StartTracked(
                relation,
                buffering: true,
                stageEveryBatch: false,
                deferEveryBatch: true,
                onCounterAdd: name =>
                {
                    if (name == "events_processed" && Volatile.Read(ref cancelArmed) == 1 && Interlocked.Exchange(ref cancelTriggered, 1) == 0)
                    {
                        ((IStreamVertexCancellation)opRef!).CancelPendingOperations().GetAwaiter().GetResult();
                    }
                });
            opRef = op;

            // Buffer 150 inserts before initial watermark: Tier-2 flush yields 0 batches because _hasSentInitialData is false
            var rows = Enumerable.Range(0, 150).Select(i => ((object?[])new object?[] { $"p_{i:D3}", (long)i, 5L }, 1)).ToList();
            var m1 = CreateMessage(rows, 3);
            try { await DrainDirect(op.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }
            Assert.True(op.HasDeferredRows);

            Volatile.Write(ref cancelArmed, 1);

            int yieldedBatches = 0;
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                await foreach (var batch in InvokeOnWatermark(op, MakeWatermark(1)))
                {
                    batch.Data.Rent(1);
                    batch.Data.Return();
                    yieldedBatches++;
                }
            });

            Assert.Equal(1, cancelTriggered);
            Assert.Equal(0, yieldedBatches);

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);

            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EarlyConsumerStopWhileReceivingDrainOutputMustBlockCheckpoint()
        {
            _pageSizeBytes = 512;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var (op, mem, sm) = await StartTracked(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            string pad = new string('e', 96);
            var initRows = Enumerable.Range(0, 800).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", (long)i, 1L }, 1)).ToList();
            var mInit = CreateMessage(initRows, 3);
            try { await DrainDirect(op.OnRecieve(mInit.Data, 1)); } finally { mInit.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            var blockedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            op.ChannelWriteBlockedHookForTests = () => blockedTcs.TrySetResult();

            var delMsg = CreateMessage(initRows.Select(r => (r.Item1, -1)).ToList(), 3);
            try { await DrainDirect(op.OnRecieve(delMsg.Data, 2)); } finally { delMsg.Data.Data.Return(); }
            await blockedTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));

            // Receive new row while channel is full, stop after first pumped retraction
            var extraMsg = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { $"{pad}_99999", 99999L, 42L }, 1) }, 3);
            bool sawOutput = false;
            try
            {
                await foreach (var part in op.OnRecieve(extraMsg.Data, 2))
                {
                    part.Rent(1);
                    part.Return();
                    sawOutput = true;
                    break;
                }
            }
            finally { extraMsg.Data.Data.Return(); }

            Assert.True(sawOutput, "Expected StageBatch to yield queued deletion output before break.");
            await DrainDirect(InvokeOnCheckpointFlush(op));
            Assert.True(op.IsAbortedForTests);
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
            Assert.Contains("aborted", ex.Message, StringComparison.OrdinalIgnoreCase);

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);
            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task DrainerFaultPropagatesReleasesLockAndRecoversOnRestore()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            using var streamMemory = new StreamMemoryManager("win_fault_stream");
            using var smMeter = new Meter("win-fault-sm");
            using var opMeter = new Meter("win-fault-op");
            string faultStateDir = Path.Combine(_directory, "fault_p_" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(faultStateDir);
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(faultStateDir)
            });
            var opts = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "fault_t_" + Guid.NewGuid().ToString("N")) },
                DefaultBPlusTreePageSizeBytes = 1024
            };
            using (var sm = new StateManagerSync<StreamState>(opts, NullLoggerFactory.Instance, smMeter, "win_fault_stream", GlobalMemoryManager.Instance))
            {
                await sm.InitializeAsync();
                Assert.True(BulkWindowOperator.TryCreate(relation, _functionsRegister, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, out var op));
                op!.StagedTreeBufferingOverride = true;
                op.StageEveryBatchForTests = true;
                op.StagedTreeMinSwapBytesOverride = 512;
                op.StagedTreeDrainPagesOverride = 1;
                op.Setup("win_fault_stream", "win1");
                op.CreateBlock();

                var metrics = new StreamMetrics("win_fault_stream");
                VertexHandler MakeVh() => new VertexHandler(
                    "win_fault_stream",
                    "win1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    metrics.GetOrCreateVertexMeter("win1", () => ""),
                    sm.GetOrCreateClient("win1"),
                    NullLoggerFactory.Instance,
                    new OperatorMemoryManager("win_fault_stream", "win1", opMeter, streamMemory),
                    (_, _) => Task.CompletedTask);

                try
                {
                    await op.Initialize("win1", 0, 0, MakeVh(), null);

                    int calls = 0;
                    op.StagedDrainChunkHookForTests = _ =>
                    {
                        if (Interlocked.Increment(ref calls) == 1)
                        {
                            throw new InvalidOperationException("injected window drain failure");
                        }
                    };

                    var rows = Enumerable.Range(0, 200).Select(i => ((object?[])new object?[] { $"k_{i:D4}", (long)i, 2L }, 1)).ToList();
                    var m1 = CreateMessage(rows, 3);
                    try { await DrainDirect(op.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }

                    var drainTask = op.DrainTaskForTests;
                    Assert.NotNull(drainTask);
                    await drainTask.ContinueWith(static _ => { }, TaskScheduler.Default).WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.True(drainTask.IsFaulted);

                    var nextMsg = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { "k_9999", 1L, 1L }, 1) }, 3);
                    try
                    {
                        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                        {
                            await DrainDirect(op.OnRecieve(nextMsg.Data, 1));
                        });
                        Assert.Equal("injected window drain failure", ex.Message);
                    }
                    finally { nextMsg.Data.Data.Return(); }

                    await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
                    Assert.True(op.L1LockAvailableForTests);

                    // Clear hook, dispose & restore cleanly
                    op.StagedDrainChunkHookForTests = null;
                    await op.DisposeAsync();
                    await sm.InitializeAsync();
                    await op.Initialize("win1", 0, 0, MakeVh(), null);

                    var m2 = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { "ok", 1L, 42L }, 1) }, 3);
                    try { await DrainDirect(op.OnRecieve(m2.Data, 1)); } finally { m2.Data.Data.Return(); }
                    var actual = new Dictionary<string, long>();
                    await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), actual);
                    Assert.Single(actual);
                    Assert.Equal(1L, actual["ok|1|42|1|42"]);
                }
                finally
                {
                    await op.DisposeAsync();
                }
            }

            Assert.Equal(0L, streamMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task DisposeAsyncWhileDrainerBlockedOnFullChannelCompletesCleanly()
        {
            _pageSizeBytes = 512;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var (op, mem, sm) = await StartTracked(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            string pad = new string('d', 96);
            var initRows = Enumerable.Range(0, 800).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", (long)i, 1L }, 1)).ToList();
            var m1 = CreateMessage(initRows, 3);
            try { await DrainDirect(op.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            var blockedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            op.ChannelWriteBlockedHookForTests = () => blockedTcs.TrySetResult();

            var delMsg = CreateMessage(initRows.Select(r => (r.Item1, -1)).ToList(), 3);
            try { await DrainDirect(op.OnRecieve(delMsg.Data, 2)); } finally { delMsg.Data.Data.Return(); }
            await blockedTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));

            await op.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(15));
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);

            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StagedMaxBytesBackpressureWaitsForActiveDrainerAndCompletesCleanly()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var (op, mem, sm) = await StartTracked(relation, buffering: true, stageEveryBatch: true, deferEveryBatch: false, maxBytes: 512, minSwapBytes: 512, drainPages: 1);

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
                string pad = new string('b', 64);
                var batch1 = Enumerable.Range(0, 64).Select(i => ((object?[])new object?[] { $"{pad}_{i:D4}", (long)i, 1L }, 1)).ToList();
                var m1 = CreateMessage(batch1, 3);
                try { await DrainDirect(op.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));

                var waitingOnBackpressure = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.WaitDrainChannelHookForTests = () => waitingOnBackpressure.TrySetResult();

                var batch2 = Enumerable.Range(100, 64).Select(i => ((object?[])new object?[] { $"{pad}_{i:D4}", (long)i, 2L }, 1)).ToList();
                var m2 = CreateMessage(batch2, 3);
                var receive2Task = Task.Run(async () =>
                {
                    try { await DrainDirect(op.OnRecieve(m2.Data, 1)); }
                    finally { m2.Data.Data.Return(); }
                });

                await waitingOnBackpressure.Task.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.True(op.FinishStagedDrainEntriesForTests >= 1);
                Assert.False(receive2Task.IsCompleted);

                releaseChunk1.Set();
                await receive2Task.WaitAsync(TimeSpan.FromSeconds(15));

                var state = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), state);
                Assert.Equal(128, state.Count);
            }
            finally
            {
                releaseChunk1.Set();
            }

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);
            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task NonZeroIterationDuringActiveDrainFlushesIter0FirstAndPausesEscalation()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var (op, mem, sm) = await StartTracked(relation, buffering: true, stageEveryBatch: false, deferEveryBatch: false, minSwapBytes: 512, drainPages: 1);

            var initRows = Enumerable.Range(0, 120).Select(i => ((object?[])new object?[] { $"p_{i:D3}", (long)i, 1L }, 1)).ToList();
            var mInit = CreateMessage(initRows, 3);
            try { await DrainDirect(op.OnRecieve(mInit.Data, 1)); } finally { mInit.Data.Data.Return(); }
            var state = new Dictionary<string, long>();
            await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), state);
            Assert.Equal(120, state.Count);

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
                var delIter0 = CreateMessage(initRows.Take(100).Select(r => (r.Item1, -1)).ToList(), 3, iteration: 0);
                try { await DrainDirect(op.OnRecieve(delIter0.Data, 2)); } finally { delIter0.Data.Data.Return(); }
                await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.True(op.IsStagedDrainingForTests);

                op.StageEveryBatchForTests = false;
                var iter1WaitingOnDrain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.WaitDrainChannelHookForTests = () => iter1WaitingOnDrain.TrySetResult();

                var delIter1 = CreateMessage(new (object?[] row, int weight)[] { (initRows[105].Item1, -1) }, 3, iteration: 1);
                var iter1Task = Task.Run(async () =>
                {
                    try { await CollectDirect(op.OnRecieve(delIter1.Data, 2), state); }
                    finally { delIter1.Data.Data.Return(); }
                });

                await iter1WaitingOnDrain.Task.WaitAsync(TimeSpan.FromSeconds(15));
                releaseChunk1.Set();
                await iter1Task.WaitAsync(TimeSpan.FromSeconds(15));

                Assert.False(op.IsStagedActiveForTests);
                Assert.False(op.ShouldEscalateForTests);
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), state);
                Assert.Equal(19, state.Count);
            }
            finally
            {
                releaseChunk1.Set();
            }

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);
            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task VertexCancellationCancelsActiveDrainer()
        {
            _pageSizeBytes = 512;
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var (op, mem, sm) = await StartTracked(relation, minSwapBytes: 512, drainPages: 1);

            string pad = new string('c', 96);
            var initRows = Enumerable.Range(0, 800).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", (long)i, 1L }, 1)).ToList();
            var mInit = CreateMessage(initRows, 3);
            try { await DrainDirect(op.OnRecieve(mInit.Data, 1)); } finally { mInit.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            var blockedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            op.ChannelWriteBlockedHookForTests = () => blockedTcs.TrySetResult();

            var delMsg = CreateMessage(initRows.Select(r => (r.Item1, -1)).ToList(), 3);
            try { await DrainDirect(op.OnRecieve(delMsg.Data, 2)); } finally { delMsg.Data.Data.Return(); }
            await blockedTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));

            await ((IStreamVertexCancellation)op).CancelPendingOperations();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                await DrainDirect(InvokeOnCheckpointFlush(op));
            });
            Assert.True(op.L1LockAvailableForTests);
            await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);
            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReservoirMidDrainRollbackRestoresExactStateWithoutEphemeralGhosts()
        {
            string resDir = Path.Combine(_directory, "reservoir_win_" + Guid.NewGuid().ToString("N"));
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
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            Assert.True(BulkWindowOperator.TryCreate(relation, _functionsRegister, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, out var op));
            op!.StagedTreeBufferingOverride = true;
            op.StageEveryBatchForTests = true;
            op.StagedTreeMinSwapBytesOverride = 512;
            op.StagedTreeDrainPagesOverride = 1;
            op.Setup("win_stream", "win1");
            op.CreateBlock();

            try
            {
                using var meter1 = new Meter("reservoir-win-1");
                using var opMeter1 = new Meter("op-win-1");
                using var streamMemory1 = new StreamMemoryManager("win_stream");
                var streamMetrics1 = new StreamMetrics("win_stream");
                using (var sm1 = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, meter1, "win_stream", GlobalMemoryManager.Instance))
                {
                    await sm1.InitializeAsync();
                    var vh1 = new VertexHandler(
                        "win_stream",
                        "win1",
                        (_, _) => { },
                        (_, _, _) => Task.CompletedTask,
                        streamMetrics1.GetOrCreateVertexMeter("win1", () => ""),
                        sm1.GetOrCreateClient("win1"),
                        NullLoggerFactory.Instance,
                        new OperatorMemoryManager("win_stream", "win1", opMeter1, streamMemory1),
                        (_, _) => Task.CompletedTask);
                    await op.Initialize("win1", 0, 0, vh1, null);

                    // Checkpoint 1: commit partitions 0..9
                    var cp1Rows = Enumerable.Range(0, 10).Select(i => ((object?[])new object?[] { (long)i, 1L, (long)(10 + i) }, 1)).ToList();
                    var m1 = CreateMessage(cp1Rows, 3);
                    try { await DrainDirect(op.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }
                    var emitted = new Dictionary<string, long>();
                    await CollectDirect(InvokeOnWatermark(op, MakeWatermark(1)), emitted);
                    await op.OnCheckpoint();
                    await sm1.CheckpointAsync();
                    Assert.Equal(10, emitted.Count);

                    // Hold chunk 1 of win_stg_0 so a second batch populates win_stg_1 too, then chunk 2 faults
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

                    var crash1 = Enumerable.Range(100, 300).Select(i => ((object?[])new object?[] { (long)i, 1L, 1000L }, 1)).ToList();
                    var mC1 = CreateMessage(crash1, 3);
                    try { await DrainDirect(op.OnRecieve(mC1.Data, 2)); } finally { mC1.Data.Data.Return(); }
                    await chunk1Entered.Task.WaitAsync(TimeSpan.FromSeconds(15));

                    var crash2 = Enumerable.Range(400, 200).Select(i => ((object?[])new object?[] { (long)i, 1L, 1000L }, 1)).ToList();
                    var mC2 = CreateMessage(crash2, 3);
                    try { await DrainDirect(op.OnRecieve(mC2.Data, 2)); } finally { mC2.Data.Data.Return(); }

                    releaseChunk1.Set();
                    var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await DrainDirect(InvokeOnCheckpointFlush(op)));
                    Assert.Equal("mid-drain crash", ex.Message);
                    await op.DisposeAsync();
                }
                Assert.Equal(0L, streamMemory1.GetAllocatedMemory());

                // Generation 2: cold restart from checkpoint 1 and probe ALL dirty partitions 100..599
                op.StagedDrainChunkHookForTests = null;
                using var meter2 = new Meter("reservoir-win-2");
                using var opMeter2 = new Meter("op-win-2");
                using var streamMemory2 = new StreamMemoryManager("win_stream");
                var streamMetrics2 = new StreamMetrics("win_stream");
                using (var sm2 = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, meter2, "win_stream", GlobalMemoryManager.Instance))
                {
                    await sm2.InitializeAsync();
                    var vh2 = new VertexHandler(
                        "win_stream",
                        "win1",
                        (_, _) => { },
                        (_, _, _) => Task.CompletedTask,
                        streamMetrics2.GetOrCreateVertexMeter("win1", () => ""),
                        sm2.GetOrCreateClient("win1"),
                        NullLoggerFactory.Instance,
                        new OperatorMemoryManager("win_stream", "win1", opMeter2, streamMemory2),
                        (_, _) => Task.CompletedTask);
                    await op.Initialize("win1", 0, 0, vh2, null);

                    // Insert row with order=2 into partitions 100..599; if any ghost row (order=1) survived rollback, ROW_NUMBER would be 2 and SUM would be 1007 instead of 1 and 7
                    var probeDirty = Enumerable.Range(100, 500).Select(i => ((object?[])new object?[] { (long)i, 2L, 7L }, 1)).ToList();
                    var mProbe = CreateMessage(probeDirty, 3);
                    try { await DrainDirect(op.OnRecieve(mProbe.Data, 3)); } finally { mProbe.Data.Data.Return(); }

                    var afterRestore = new Dictionary<string, long>();
                    await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), afterRestore);
                    Assert.Equal(500, afterRestore.Count);
                    for (long k = 100; k < 600; k++)
                    {
                        Assert.True(afterRestore.TryGetValue($"{k}|2|7|1|7", out long w) && w == 1,
                            $"Dirty partition {k} retained pre-rollback ghost rows in _persistentTree.");
                    }

                    // Verify checkpoint 1 partition 0 is intact by appending order=2 -> ROW_NUMBER=2, SUM=15
                    var m0 = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { 0L, 2L, 5L }, 1) }, 3);
                    try { await DrainDirect(op.OnRecieve(m0.Data, 4)); } finally { m0.Data.Data.Return(); }
                    var update0 = new Dictionary<string, long>();
                    await CollectDirect(InvokeOnWatermark(op, MakeWatermark(3)), update0);
                    Assert.Single(update0);
                    Assert.Equal(1L, update0["0|2|5|2|15"]);

                    await op.DisposeAsync();
                }
                Assert.Equal(0L, streamMemory2.GetAllocatedMemory());
            }
            finally
            {
                await op.DisposeAsync();
            }
        }

        [Fact]
        public async Task InProcessRollbackAfterMidDrainFaultLeavesNoGhostRowsInPersistentTree()
        {
            string resDir = Path.Combine(_directory, "reservoir_inproc_win_" + Guid.NewGuid().ToString("N"));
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
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            Assert.True(BulkWindowOperator.TryCreate(relation, _functionsRegister, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, out var op));
            op!.StagedTreeBufferingOverride = true;
            op.StageEveryBatchForTests = true;
            op.StagedTreeMinSwapBytesOverride = 512;
            op.StagedTreeDrainPagesOverride = 1;
            op.Setup("win_stream", "win1");
            op.CreateBlock();

            using var meter = new Meter("reservoir-win-inproc");
            using var opMeter1 = new Meter("op-win-inproc-1");
            using var opMeter2 = new Meter("op-win-inproc-2");
            using var streamMemory1 = new StreamMemoryManager("win_stream");
            using var streamMemory2 = new StreamMemoryManager("win_stream");
            using (var sm = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, meter, "win_stream", GlobalMemoryManager.Instance))
            {
                await sm.InitializeAsync();

                VertexHandler MakeHandler(Meter opMeter, StreamMemoryManager smm)
                {
                    var streamMetrics = new StreamMetrics("win_stream");
                    return new VertexHandler(
                        "win_stream",
                        "win1",
                        (_, _) => { },
                        (_, _, _) => Task.CompletedTask,
                        streamMetrics.GetOrCreateVertexMeter("win1", () => ""),
                        sm.GetOrCreateClient("win1"),
                        NullLoggerFactory.Instance,
                        new OperatorMemoryManager("win_stream", "win1", opMeter, smm),
                        (_, _) => Task.CompletedTask);
                }

                try
                {
                    await op.Initialize("win1", 0, 0, MakeHandler(opMeter1, streamMemory1), null);

                    var cp1 = CreateMessage(Enumerable.Range(0, 10).Select(i => ((object?[])new object?[] { (long)i, 1L, (long)(10 + i) }, 1)).ToList(), 3);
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
                    var crash = CreateMessage(Enumerable.Range(100, 500).Select(i => ((object?[])new object?[] { (long)i, 1L, 1000L }, 1)).ToList(), 3);
                    try { await DrainDirect(op.OnRecieve(crash.Data, 2)); } finally { crash.Data.Data.Return(); }
                    await Assert.ThrowsAsync<InvalidOperationException>(async () => await DrainDirect(InvokeOnCheckpointFlush(op)));
                    Assert.True(chunkCalls >= 2);

                    // In-process rollback on the SAME StateManagerSync
                    op.StagedDrainChunkHookForTests = null;
                    await op.DisposeAsync();
                    await sm.InitializeAsync();
                    await op.Initialize("win1", 0, 0, MakeHandler(opMeter2, streamMemory2), null);

                    var replay = CreateMessage(Enumerable.Range(100, 100).Select(i => ((object?[])new object?[] { (long)i, 2L, 3L }, 1)).ToList(), 3);
                    try { await DrainDirect(op.OnRecieve(replay.Data, 3)); } finally { replay.Data.Data.Return(); }
                    var after = new Dictionary<string, long>();
                    await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), after);

                    Assert.Equal(100, after.Count);
                    for (long k = 100; k < 200; k++)
                    {
                        Assert.True(after.TryGetValue($"{k}|2|3|1|3", out long w) && w == 1,
                            $"Partition {k} carries pre-rollback ghost rows after in-process restore.");
                    }
                }
                finally
                {
                    await op.DisposeAsync();
                }
            }

            Assert.Equal(0L, streamMemory1.GetAllocatedMemory());
            Assert.Equal(0L, streamMemory2.GetAllocatedMemory());
        }

        [Fact]
        public async Task DirectInProcessInitializeOrRestoreWithoutDisposeAbandonsLiveDrainerAndReleasesResources()
        {
            string resDir = Path.Combine(_directory, "reservoir_live_reinit_" + Guid.NewGuid().ToString("N"));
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
                DefaultBPlusTreePageSizeBytes = 512
            };
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            Assert.True(BulkWindowOperator.TryCreate(relation, _functionsRegister, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 }, out var op));
            op!.StagedTreeBufferingOverride = true;
            op.StageEveryBatchForTests = true;
            op.StagedTreeMinSwapBytesOverride = 512;
            op.StagedTreeDrainPagesOverride = 1;
            op.Setup("win_stream", "win1");
            op.CreateBlock();

            using var smMeter1 = new Meter("live-reinit-sm-1");
            using var opMeter1 = new Meter("live-reinit-op-1");
            using var streamMemory1 = new StreamMemoryManager("win_stream");
            using var smMeter2 = new Meter("live-reinit-sm-2");
            using var opMeter2 = new Meter("live-reinit-op-2");
            using var streamMemory2 = new StreamMemoryManager("win_stream");

            var sm1 = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, smMeter1, "win_stream", GlobalMemoryManager.Instance);
            StateManagerSync<StreamState>? sm2 = null;
            try
            {
                await sm1.InitializeAsync();
                var metrics1 = new StreamMetrics("win_stream");
                var vh1 = new VertexHandler(
                    "win_stream",
                    "win1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    metrics1.GetOrCreateVertexMeter("win1", () => ""),
                    sm1.GetOrCreateClient("win1"),
                    NullLoggerFactory.Instance,
                    new OperatorMemoryManager("win_stream", "win1", opMeter1, streamMemory1),
                    (_, _) => Task.CompletedTask);
                await op.Initialize("win1", 0, 0, vh1, null);

                // Checkpoint 1: commit 800 rows so deleting them fills DrainChannel (capacity 64) and blocks drainer
                string pad = new string('r', 96);
                var initRows = Enumerable.Range(0, 800).Select(i => ((object?[])new object?[] { $"{pad}_{i:D5}", (long)i, 10L }, 1)).ToList();
                var mInit = CreateMessage(initRows, 3);
                try { await DrainDirect(op.OnRecieve(mInit.Data, 1)); } finally { mInit.Data.Data.Return(); }
                await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));
                await op.OnCheckpoint();
                await sm1.CheckpointAsync();

                var blockedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                op.ChannelWriteBlockedHookForTests = () => blockedTcs.TrySetResult();

                var delMsg = CreateMessage(initRows.Select(r => (r.Item1, -1)).ToList(), 3);
                try { await DrainDirect(op.OnRecieve(delMsg.Data, 2)); } finally { delMsg.Data.Data.Return(); }
                await blockedTcs.Task.WaitAsync(TimeSpan.FromSeconds(15));

                var liveDrainTask = op.DrainTaskForTests;
                Assert.NotNull(liveDrainTask);
                Assert.False(liveDrainTask.IsCompleted);

                // Invoke Initialize DIRECTLY on the live operator WITHOUT prior DisposeAsync()
                op.ChannelWriteBlockedHookForTests = null;
                sm2 = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, smMeter2, "win_stream", GlobalMemoryManager.Instance);
                await sm2.InitializeAsync();
                var metrics2 = new StreamMetrics("win_stream");
                var vh2 = new VertexHandler(
                    "win_stream",
                    "win1",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    metrics2.GetOrCreateVertexMeter("win1", () => ""),
                    sm2.GetOrCreateClient("win1"),
                    NullLoggerFactory.Instance,
                    new OperatorMemoryManager("win_stream", "win1", opMeter2, streamMemory2),
                    (_, _) => Task.CompletedTask);

                await op.Initialize("win1", 0, 0, vh2, null).WaitAsync(TimeSpan.FromSeconds(15));

                // Live drainer must already be terminated before Initialize returns, and Gen 1 native memory released
                Assert.True(liveDrainTask.IsCompleted);
                sm1.Dispose();
                Assert.Equal(0L, streamMemory1.GetAllocatedMemory());

                // Verify Gen 2 has intact checkpoint 1 state and zero ghost deletions
                var probe = CreateMessage(new (object?[] row, int weight)[] { (new object?[] { $"{pad}_00000", 999L, 5L }, 1) }, 3);
                try { await DrainDirect(op.OnRecieve(probe.Data, 3)); } finally { probe.Data.Data.Return(); }
                var outGen2 = new Dictionary<string, long>();
                await CollectDirect(InvokeOnWatermark(op, MakeWatermark(2)), outGen2);
                Assert.Single(outGen2);
                Assert.Equal(1L, outGen2[$"{pad}_00000|999|5|2|15"]);

                // Double DisposeAsync must be safe
                await op.DisposeAsync();
                await op.DisposeAsync();
                sm2.Dispose();
                sm2 = null;
                Assert.Equal(0L, streamMemory2.GetAllocatedMemory());
            }
            finally
            {
                await op.DisposeAsync();
                sm1.Dispose();
                sm2?.Dispose();
            }
        }

        [Fact]
        public void BulkWindowEmitter_DiscardPending_ReleasesBufferedAndPendingColumnsCleanly()
        {
            using var mem = new StreamMemoryManager("emitter_test");
            using var meter = new Meter("emitter-test");
            var allocator = new OperatorMemoryManager("emitter_test", "win1", meter, mem);
            var emitList = new List<int>() { 0, 1, 2 };

            using (var emitter = new BulkWindowEmitter(2, emitList, allocator))
            {
                // 1. Empty DiscardPending must be a no-op
                emitter.DiscardPending();
                Assert.Equal(0, emitter.Count);

                // 2. Non-empty DiscardPending with buffered weights AND unflushed pending offsets
                var src = CreateMessage(new (object?[] row, int weight)[]
                {
                    (new object?[] { "k1", 10L }, 1),
                    (new object?[] { "k2", 20L }, 1),
                }, 2, allocator: allocator);
                try
                {
                    emitter.AddOutputRow(src.Data.Data.EventBatchData, 0, new IDataValue[] { new Int64Value(1) }, -1);
                    emitter.AddOutputRow(src.Data.Data.EventBatchData, 1, new IDataValue[] { new Int64Value(2) }, -1);
                    Assert.Equal(2, emitter.Count);

                    emitter.DiscardPending();
                    Assert.Equal(0, emitter.Count);

                    // 3. Partial-column state where a column has Count > 0 while _weights.Count == 0 (mid-AddOutputRow OOM guard)
                    var colsField = typeof(BulkWindowEmitter).GetField("_columns", BindingFlags.Instance | BindingFlags.NonPublic)!;
                    var cols = (IColumn[])colsField.GetValue(emitter)!;
                    cols[2].Add(new Int64Value(999));
                    Assert.Equal(1, cols[2].Count);
                    Assert.Equal(0, emitter.Count);

                    emitter.DiscardPending();
                    var resetCols = (IColumn[])colsField.GetValue(emitter)!;
                    Assert.Equal(0, resetCols[2].Count);

                    // 4. Subsequent emission works cleanly with only new rows
                    emitter.AddOutputRow(src.Data.Data.EventBatchData, 1, new IDataValue[] { new Int64Value(42) }, 1);
                    emitter.FlushPending();
                    var batch = emitter.GetCurrentBatch();
                    try
                    {
                        Assert.Equal(1, batch.Count);
                        Assert.Equal(1, batch.Weights[0]);
                    }
                    finally
                    {
                        batch.Rent(1);
                        batch.Return();
                    }
                }
                finally
                {
                    src.Data.Data.Return();
                }
            }

            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EarlyConsumerStopDuringTier2FlushDisposesExtraPartitionColumnsAndFailsClosed()
        {
            // Computed PARTITION BY (col0 + 1) allocates extraPartitionColumns on every ProcessBatch
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>()
                {
                    new ScalarFunction()
                    {
                        ExtensionUrn = FunctionsArithmetic.Urn,
                        ExtensionName = FunctionsArithmetic.Add,
                        Arguments = new List<Expression>() { Field(0), new NumericLiteral() { Value = 1 } }
                    }
                },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var (op, mem, sm) = await StartTracked(relation, buffering: false, stageEveryBatch: false, deferEveryBatch: true);

            // Seed 250 rows across distinct partitions so deleting them emits a retraction batch inside the inner try where extraPartitionColumns is live
            var seed = Enumerable.Range(0, 250).Select(i => ((object?[])new object?[] { (long)i, (long)i, 7L }, 1)).ToList();
            var m1 = CreateMessage(seed, 3);
            try { await DrainDirect(op.OnRecieve(m1.Data, 1)); } finally { m1.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            // Buffer 250 deletes in Tier-2, then stop consuming after the yielded retraction batch while extraPartitionColumns is still live
            var del = seed.Select(r => (r.Item1, -1)).ToList();
            var m2 = CreateMessage(del, 3);
            try { await DrainDirect(op.OnRecieve(m2.Data, 2)); } finally { m2.Data.Data.Return(); }

            int yielded = 0;
            await foreach (var part in InvokeOnCheckpointFlush(op))
            {
                part.Data.Rent(1);
                part.Data.Return();
                yielded++;
                break;
            }
            Assert.Equal(1, yielded);
            Assert.True(op.IsAbortedForTests);
            await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);

            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task TemporaryInsertFaultDiscardsNonemptyEmitterBeforeDisposal(bool useTier2)
        {
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });
            var (op, mem, sm) = await StartTracked(
                relation, buffering: false, stageEveryBatch: false, deferEveryBatch: useTier2);

            var seed = Enumerable.Range(0, 50)
                .Select(i => ((object?[])new object?[] { $"p_{i:D3}", (long)i, 5L }, 1)).ToList();
            var initial = CreateMessage(seed, 3);
            try { await DrainDirect(op.OnRecieve(initial.Data, 1)); }
            finally { initial.Data.Data.Return(); }
            await DrainDirect(InvokeOnWatermark(op, MakeWatermark(1)));

            var emitterField = typeof(BulkWindowOperator).GetField("_emitter", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var emitter = (BulkWindowEmitter)emitterField.GetValue(op)!;
            var pendingSourceField = typeof(BulkWindowEmitter).GetField("_pendingSourceBatch", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var temporaryInserterField = typeof(BulkWindowOperator).GetField("_temporaryBulkInserter", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var originalInserter = (IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)temporaryInserterField.GetValue(op)!;
            int faultCalls = 0;
            temporaryInserterField.SetValue(op, new ThrowingTemporaryInserterForCleanup(originalInserter, () =>
            {
                faultCalls++;
                Assert.True(emitter.Count > 0, "Persistent mutation must buffer retractions before the injected fault.");
                Assert.NotNull(pendingSourceField.GetValue(emitter));
            }));

            var deletes = CreateMessage(seed.Select(row => (row.Item1, -1)).ToList(), 3);
            try
            {
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                {
                    await DrainDirect(op.OnRecieve(deletes.Data, 2));
                    if (useTier2)
                    {
                        Assert.True(op.HasDeferredRows);
                        await DrainDirect(InvokeOnCheckpointFlush(op));
                    }
                });
                Assert.Equal("injected temporary insert failure", ex.Message);
            }
            finally { deletes.Data.Data.Return(); }

            Assert.Equal(1, faultCalls);
            Assert.Equal(0, emitter.Count);
            Assert.Null(pendingSourceField.GetValue(emitter));
            if (useTier2)
            {
                Assert.True(op.IsAbortedForTests);
                await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());
            }

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);
            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task TelemetryMeasurementFaultPropagatesFailsClosedAndDoesNotLeak()
        {
            var relation = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            // Operator-scoped InterceptingMeter avoids process-global MeterListener cross-talk with parallel tests
            var (op, mem, sm) = await StartTracked(
                relation,
                buffering: true,
                stageEveryBatch: true,
                deferEveryBatch: false,
                minSwapBytes: 64L * 1024 * 1024,
                drainPages: 1,
                onHistogramRecord: name =>
                {
                    if (name == "staged_insert_ms")
                    {
                        throw new InvalidOperationException("injected telemetry fault");
                    }
                });

            var rows = Enumerable.Range(0, 20).Select(i => ((object?[])new object?[] { $"p_{i}", (long)i, 1L }, 1)).ToList();
            var m = CreateMessage(rows, 3);
            try
            {
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                {
                    await DrainDirect(op.OnRecieve(m.Data, 1));
                });
                Assert.Equal("injected telemetry fault", ex.Message);
            }
            finally { m.Data.Data.Return(); }

            Assert.True(op.IsAbortedForTests);
            await Assert.ThrowsAsync<InvalidOperationException>(() => op.OnCheckpoint());

            await op.DisposeAsync();
            _operators.Remove(op);
            sm.Dispose();
            _stateManagers.Remove(sm);

            Assert.Equal(0L, mem.GetAllocatedMemory());
        }

        [Fact]
        public async Task UnsupportedLayouts_NestedStructPartitionAndZeroColumnInput_DisableTier3AndFallbackToTier2()
        {
            // Case 1: Nested-struct PARTITION BY (StructReferenceSegment.Child != null)
            var nestedPartRel = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>()
                {
                    new DirectFieldReference()
                    {
                        ReferenceSegment = new StructReferenceSegment()
                        {
                            Field = 0,
                            Child = new StructReferenceSegment() { Field = 0 }
                        }
                    }
                },
                orderBy: new List<SortField>() { SortBy(1) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });

            var direct1 = await Start(nestedPartRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var fallback1 = await Start(nestedPartRel, buffering: true, stageEveryBatch: true, deferEveryBatch: true, minSwapBytes: 64, drainPages: 1);
            Assert.False(fallback1.IsStagedSupportedForTests);
            Assert.False(fallback1.StagedMatchesTreeOrderForTests);

            var rows1 = Enumerable.Range(0, 60).Select(i => ((object?[])new object?[] { (long)(i % 5), (long)i, (long)(i * 2) }, 1)).ToList();
            var d1 = new Dictionary<string, long>();
            var f1 = new Dictionary<string, long>();
            var m1a = CreateMessage(rows1, 3);
            var m1b = CreateMessage(rows1, 3);
            try { await CollectDirect(direct1.OnRecieve(m1a.Data, 1), d1); } finally { m1a.Data.Data.Return(); }
            try { await CollectDirect(fallback1.OnRecieve(m1b.Data, 1), f1); } finally { m1b.Data.Data.Return(); }
            Assert.True(fallback1.HasDeferredRows);
            await CollectDirect(InvokeOnWatermark(direct1, MakeWatermark(1)), d1);
            await CollectDirect(InvokeOnWatermark(fallback1, MakeWatermark(1)), f1);
            Assert.Equal(d1, f1);
            Assert.Equal(0L, fallback1.StagedSwapsCount);

            // Case 2: 0-column input disables Tier-3 staging in BuildStagedKeyOrder (pre-existing ColumnKeyStorageContainer requires >= 1 column on insert)
            var zeroColRel = MakeWindow(
                inputColumns: 0,
                partitionBy: new List<Expression>(),
                orderBy: new List<SortField>(),
                functions: new List<WindowFunction>() { RowNumberFunc() });

            var fallback2 = await Start(zeroColRel, buffering: true, stageEveryBatch: true, deferEveryBatch: true, minSwapBytes: 64, drainPages: 1);
            Assert.False(fallback2.IsStagedSupportedForTests);
            Assert.False(fallback2.StagedMatchesTreeOrderForTests);
            Assert.Equal(0L, fallback2.StagedSwapsCount);
        }

        [Fact]
        public async Task StagedNullPlacementAndOrderByEdgeCasesMatchDirect()
        {
            _pageSizeBytes = 1024;

            // Case 1: ASC NULLS LAST with NULL order keys
            var ascNullsLastRel = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1, SortDirection.SortDirectionAscNullsLast) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });
            var direct1 = await Start(ascNullsLastRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var staged1 = await Start(ascNullsLastRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);
            Assert.True(staged1.IsStagedSupportedForTests);
            Assert.False(staged1.StagedMatchesTreeOrderForTests);

            var nullOrderRows = new List<(object?[] row, int weight)>();
            for (int p = 0; p < 15; p++)
            {
                nullOrderRows.Add((new object?[] { $"p_{p:D2}", null, 100L }, 1));
                nullOrderRows.Add((new object?[] { $"p_{p:D2}", -5L, 10L }, 1));
                nullOrderRows.Add((new object?[] { $"p_{p:D2}", 5L, 20L }, 1));
            }
            var d1 = new Dictionary<string, long>();
            var s1 = new Dictionary<string, long>();
            var m1a = CreateMessage(nullOrderRows, 3);
            var m1b = CreateMessage(nullOrderRows, 3);
            try { await CollectDirect(direct1.OnRecieve(m1a.Data, 1), d1); } finally { m1a.Data.Data.Return(); }
            try { await CollectDirect(staged1.OnRecieve(m1b.Data, 1), s1); } finally { m1b.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(direct1, MakeWatermark(1)), d1);
            await CollectDirect(InvokeOnWatermark(staged1, MakeWatermark(1)), s1);
            Assert.Equal(d1, s1);
            Assert.Equal(0L, staged1.PreSortedSkipCountForTests);

            // Case 2: DESC NULLS FIRST with NULL order keys
            var descNullsFirstRel = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1, SortDirection.SortDirectionDescNullsFirst) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });
            var direct2 = await Start(descNullsFirstRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var staged2 = await Start(descNullsFirstRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);
            Assert.True(staged2.IsStagedSupportedForTests);
            Assert.False(staged2.StagedMatchesTreeOrderForTests);

            var d2 = new Dictionary<string, long>();
            var s2 = new Dictionary<string, long>();
            var m2a = CreateMessage(nullOrderRows, 3);
            var m2b = CreateMessage(nullOrderRows, 3);
            try { await CollectDirect(direct2.OnRecieve(m2a.Data, 1), d2); } finally { m2a.Data.Data.Return(); }
            try { await CollectDirect(staged2.OnRecieve(m2b.Data, 1), s2); } finally { m2b.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(direct2, MakeWatermark(1)), d2);
            await CollectDirect(InvokeOnWatermark(staged2, MakeWatermark(1)), s2);
            Assert.Equal(d2, s2);
            Assert.Equal(0L, staged2.PreSortedSkipCountForTests);

            // Case 3: SortDirectionUnspecified with mixed-type order keys (Int64, Double, NaN, +0.0, -0.0, null) on pre-sorted identity-skip path
            var unspecMixedRel = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>() { SortBy(1, SortDirection.SortDirectionUnspecified) },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });
            var direct3 = await Start(unspecMixedRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var staged3 = await Start(unspecMixedRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);
            Assert.True(staged3.IsStagedSupportedForTests);
            Assert.True(staged3.StagedMatchesTreeOrderForTests);

            var mixedRows = new List<(object?[] row, int weight)>();
            for (int p = 0; p < 12; p++)
            {
                mixedRows.Add((new object?[] { $"m_{p:D2}", null, 1L }, 1));
                mixedRows.Add((new object?[] { $"m_{p:D2}", -10L, 2L }, 1));
                mixedRows.Add((new object?[] { $"m_{p:D2}", -0.5, 3L }, 1));
                mixedRows.Add((new object?[] { $"m_{p:D2}", 0.0, 4L }, 1));
                mixedRows.Add((new object?[] { $"m_{p:D2}", -0.0, 5L }, 1));
                mixedRows.Add((new object?[] { $"m_{p:D2}", 10L, 6L }, 1));
                mixedRows.Add((new object?[] { $"m_{p:D2}", 10.5, 7L }, 1));
                mixedRows.Add((new object?[] { $"m_{p:D2}", double.NaN, 8L }, 1));
            }
            var d3 = new Dictionary<string, long>();
            var s3 = new Dictionary<string, long>();
            var m3a = CreateMessage(mixedRows, 3);
            var m3b = CreateMessage(mixedRows, 3);
            try { await CollectDirect(direct3.OnRecieve(m3a.Data, 1), d3); } finally { m3a.Data.Data.Return(); }
            try { await CollectDirect(staged3.OnRecieve(m3b.Data, 1), s3); } finally { m3b.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(direct3, MakeWatermark(1)), d3);
            await CollectDirect(InvokeOnWatermark(staged3, MakeWatermark(1)), s3);
            Assert.Equal(d3, s3);
            Assert.True(staged3.PreSortedSkipCountForTests > 0, "Expected SortDirectionUnspecified mixed-type staged drain to hit identity-skip branch.");

            // Case 4: Direct ORDER BY after computed ORDER BY (ORDER BY c1 * -1, c2 ASC)
            var directAfterComputedRel = MakeWindow(
                inputColumns: 3,
                partitionBy: new List<Expression>() { Field(0) },
                orderBy: new List<SortField>()
                {
                    new SortField()
                    {
                        Expression = new ScalarFunction()
                        {
                            ExtensionUrn = FunctionsArithmetic.Urn,
                            ExtensionName = FunctionsArithmetic.Multiply,
                            Arguments = new List<Expression>() { Field(1), new NumericLiteral() { Value = -1 } }
                        },
                        SortDirection = SortDirection.SortDirectionAscNullsFirst
                    },
                    SortBy(2, SortDirection.SortDirectionAscNullsFirst)
                },
                functions: new List<WindowFunction>() { RowNumberFunc(), SumFunc(2) });
            var direct4 = await Start(directAfterComputedRel, buffering: false, stageEveryBatch: false, deferEveryBatch: false);
            var staged4 = await Start(directAfterComputedRel, buffering: true, stageEveryBatch: true, deferEveryBatch: false, minSwapBytes: 256, drainPages: 1);
            Assert.True(staged4.IsStagedSupportedForTests);
            Assert.False(staged4.StagedMatchesTreeOrderForTests);

            var tieRows = Enumerable.Range(0, 80).Select(i => ((object?[])new object?[] { $"t_{i % 8}", (long)(i % 4), (long)i }, 1)).ToList();
            var d4 = new Dictionary<string, long>();
            var s4 = new Dictionary<string, long>();
            var m4a = CreateMessage(tieRows, 3);
            var m4b = CreateMessage(tieRows, 3);
            try { await CollectDirect(direct4.OnRecieve(m4a.Data, 1), d4); } finally { m4a.Data.Data.Return(); }
            try { await CollectDirect(staged4.OnRecieve(m4b.Data, 1), s4); } finally { m4b.Data.Data.Return(); }
            await CollectDirect(InvokeOnWatermark(direct4, MakeWatermark(1)), d4);
            await CollectDirect(InvokeOnWatermark(staged4, MakeWatermark(1)), s4);
            Assert.Equal(d4, s4);
            Assert.Equal(0L, staged4.PreSortedSkipCountForTests);
        }
    }
}
