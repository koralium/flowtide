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
using FlowtideDotNet.Core.Compute.Internal;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Core.Operators.Normalization;
using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Relations;
using FlowtideDotNet.Substrait.Type;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Immutable;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Reflection;
using System.Text;
using System.Threading.Tasks.Dataflow;

namespace FlowtideDotNet.Core.Tests.Operators.Write
{
    [Collection("MultiJoinAllocationCollection")]
    public class ColumnGroupedWriteStagedTreeTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), "flowtide-write-staged-tests", Guid.NewGuid().ToString("N"));
        private readonly List<IStreamVertex> _operators = new();
        private readonly List<StateManagerSync<StreamState>> _stateManagers = new();
        private readonly List<Meter> _meters = new();
        private readonly List<StreamMemoryManager> _memoryManagers = new();
        private readonly List<ReservoirPersistentStorage> _storages = new();
        private int? _cachePageCount;
        private int? _pageSizeBytes;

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

        private static WriteRelation MakeWriteRelation(int columnCount, string name = "out")
        {
            var names = Enumerable.Range(0, columnCount).Select(i => $"c{i}").ToList();
            return new WriteRelation()
            {
                Input = new ReadRelation()
                {
                    NamedTable = new NamedTable() { Names = new List<string>() { "src" } },
                    BaseSchema = new NamedStruct() { Names = names }
                },
                NamedObject = new NamedTable() { Names = new List<string>() { name } },
                TableSchema = new NamedStruct() { Names = names }
            };
        }

        internal static string FormatValue(IDataValue value)
        {
            if (value.IsNull)
            {
                return "N";
            }
            switch (value.Type)
            {
                case ArrowTypeId.Int64:
                    return "I:" + value.AsLong.ToString(CultureInfo.InvariantCulture);
                case ArrowTypeId.Double:
                    return "D:" + BitConverter.DoubleToInt64Bits(value.AsDouble).ToString("X16", CultureInfo.InvariantCulture);
                case ArrowTypeId.Boolean:
                    return value.AsBool ? "B:1" : "B:0";
                case ArrowTypeId.String:
                {
                    string s = value.AsString.ToString();
                    return $"S:{s.Length}:{s}";
                }
                default:
                {
                    string s = value.ToString() ?? string.Empty;
                    return $"T{(int)value.Type}:{s.Length}:{s}";
                }
            }
        }

        internal static string FormatColumns(EventBatchData batch, int rowIndex, IReadOnlyList<int> columnIndices)
        {
            var sb = new StringBuilder();
            var container = new DataValueContainer();
            for (int i = 0; i < columnIndices.Count; i++)
            {
                if (i > 0)
                {
                    sb.Append('|');
                }
                batch.Columns[columnIndices[i]].GetValueAt(rowIndex, container, default);
                sb.Append(FormatValue(container));
            }
            return sb.ToString();
        }

        internal static string FormatAllColumns(EventBatchData batch, int rowIndex)
        {
            var sb = new StringBuilder();
            var container = new DataValueContainer();
            for (int c = 0; c < batch.Columns.Count; c++)
            {
                if (c > 0)
                {
                    sb.Append('|');
                }
                batch.Columns[c].GetValueAt(rowIndex, container, default);
                sb.Append(FormatValue(container));
            }
            return sb.ToString();
        }

        internal class TestGroupedSink : ColumnGroupedWriteOperator
        {
            private readonly IReadOnlyList<int> _primaryKeys;
            private readonly bool _fetchExistingData;
            private readonly bool _usesBackgroundSend;
            private readonly Func<IAsyncEnumerable<EventBatchData>>? _existingProvider;
            private readonly Func<Task>? _backgroundSendFactory;

            public Dictionary<string, string> Destination { get; } = new(StringComparer.Ordinal);
            public List<string> UploadLog { get; } = new();
            public int UploadCalls { get; private set; }
            public int CheckpointCalls { get; private set; }
            public Action<string>? OnTriggerCompleted { get; set; }

            public TestGroupedSink(
                ExecutionMode mode,
                WriteRelation relation,
                IReadOnlyList<int> primaryKeys,
                ExecutionDataflowBlockOptions? options = null,
                bool fetchExistingData = false,
                Func<IAsyncEnumerable<EventBatchData>>? existingProvider = null,
                bool usesBackgroundSend = false,
                Func<Task>? backgroundSendFactory = null)
                : base(mode, relation, options ?? new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 })
            {
                _primaryKeys = primaryKeys;
                _fetchExistingData = fetchExistingData;
                _existingProvider = existingProvider;
                _usesBackgroundSend = usesBackgroundSend;
                _backgroundSendFactory = backgroundSendFactory;
            }

            public override string DisplayName => "TestGroupedSink";

            protected override bool FetchExistingData => _fetchExistingData;

            protected override bool UsesBackgroundSend => _usesBackgroundSend;

            protected override ValueTask<IReadOnlyList<int>> GetPrimaryKeyColumns()
                => ValueTask.FromResult(_primaryKeys);

            protected override IAsyncEnumerable<EventBatchData> GetExistingData()
                => _existingProvider != null ? _existingProvider() : base.GetExistingData();

            protected override void Checkpoint(long checkpointTime)
            {
                CheckpointCalls++;
            }

            protected override async Task UploadChanges(IAsyncEnumerable<ColumnWriteOperation> rows, Watermark watermark, bool isInitialData, CancellationToken cancellationToken)
            {
                UploadCalls++;
                await foreach (var op in rows)
                {
                    string key = FormatColumns(op.EventBatchData, op.Index, _primaryKeys);
                    if (op.IsDeleted)
                    {
                        Destination.Remove(key);
                        UploadLog.Add($"DEL:{key}");
                    }
                    else
                    {
                        string val = FormatAllColumns(op.EventBatchData, op.Index);
                        Destination[key] = val;
                        UploadLog.Add($"UPS:{key}={val}");
                    }
                }
                if (_usesBackgroundSend && _backgroundSendFactory != null)
                {
                    var sendTask = _backgroundSendFactory();
                    if (sendTask != null)
                    {
                        SendInBackground(sendTask);
                    }
                }
            }

            public override async Task OnTrigger(string name, object? state)
            {
                await base.OnTrigger(name, state);
                OnTriggerCompleted?.Invoke(name);
            }

            public Task DirectReceiveAsync(StreamEventBatch msg, long time = 1) => OnRecieve(msg, time);
            public Task DirectWatermarkAsync(Watermark wm) => OnWatermark(wm);
            public Task DirectCheckpointAsync(long checkpointTime) => OnCheckpoint(checkpointTime);
            public Task DirectInitializeAsync(long restoreTime, IStateManagerClient client) => InitializeOrRestore(restoreTime, client);
        }

        internal sealed class ObservableBackgroundSendSink : TestGroupedSink
        {
            public Action<long>? OnReceiveCompleted { get; set; }
            public Action? OnWatermarkCompleted { get; set; }
            public Action<long>? OnCheckpointCompleted { get; set; }

            public ObservableBackgroundSendSink(
                ExecutionMode mode,
                WriteRelation relation,
                IReadOnlyList<int> primaryKeys,
                Func<Task>? backgroundSendFactory)
                : base(mode, relation, primaryKeys, usesBackgroundSend: true, backgroundSendFactory: backgroundSendFactory)
            {
            }

            protected override async Task OnRecieve(StreamEventBatch msg, long time)
            {
                await base.OnRecieve(msg, time);
                OnReceiveCompleted?.Invoke(time);
            }

            protected override async Task OnWatermark(Watermark watermark)
            {
                await base.OnWatermark(watermark);
                OnWatermarkCompleted?.Invoke();
            }

            protected override async Task OnCheckpoint(long checkpointTime)
            {
                await base.OnCheckpoint(checkpointTime);
                OnCheckpointCompleted?.Invoke(checkpointTime);
            }
        }

        private sealed class ThrowingModifiedInserter : IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
        {
            private readonly IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> _inner;
            private readonly Action _beforeThrow;

            public ThrowingModifiedInserter(
                IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> inner,
                Action beforeThrow)
            {
                _inner = inner;
                _beforeThrow = beforeThrow;
            }

            public int LeafHitCount => _inner.LeafHitCount;

            public int[] SortAndGetIndices(ColumnRowReference[] keys, int count) => _inner.SortAndGetIndices(keys, count);

            public ValueTask ApplyBatch<TMutator>(ColumnRowReference[] keys, int[] values, int count, int[] sortedIndices, int[] duplicateTags, TMutator mutator, int estimatedByteSize = 0)
                where TMutator : IRowMutator<ColumnRowReference, int>
            {
                _beforeThrow();
                throw new InvalidOperationException("injected modified insert failure");
            }

            public ValueTask ApplyBatch<TMutator>(ColumnRowReference[] keys, int[] values, int count, TMutator mutator, int estimatedByteSize = 0)
                where TMutator : IRowMutator<ColumnRowReference, int>
            {
                _beforeThrow();
                throw new InvalidOperationException("injected modified insert failure");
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

            public void Record(T value) { _inner.Record(value); _onRecord(_name); }
            public void Record(T value, KeyValuePair<string, object?> tag) { _inner.Record(value, tag); _onRecord(_name); }
            public void Record(T value, KeyValuePair<string, object?> tag1, KeyValuePair<string, object?> tag2) { _inner.Record(value, tag1, tag2); _onRecord(_name); }
            public void Record(T value, KeyValuePair<string, object?> tag1, KeyValuePair<string, object?> tag2, KeyValuePair<string, object?> tag3) { _inner.Record(value, tag1, tag2, tag3); _onRecord(_name); }
            public void Record(T value, ReadOnlySpan<KeyValuePair<string, object?>> tags) { _inner.Record(value, tags); _onRecord(_name); }
            public void Record(T value, params KeyValuePair<string, object?>[] tags) { _inner.Record(value, tags); _onRecord(_name); }
            public void Record(T value, in TagList tagList) { _inner.Record(value, in tagList); _onRecord(_name); }
        }

        private sealed class InterceptingMeter : IMeter
        {
            private readonly IMeter _inner;
            private readonly Action<string> _onHistogramRecord;

            public InterceptingMeter(IMeter inner, Action<string> onHistogramRecord)
            {
                _inner = inner;
                _onHistogramRecord = onHistogramRecord;
            }

            public string Name => _inner.Name;
            public string? Version => _inner.Version;
            public void Dispose() => _inner.Dispose();
            public ICounter<T> CreateCounter<T>(string name, string? unit = null, string? description = null) where T : struct
                => _inner.CreateCounter<T>(name, unit, description);
            public IHistogram<T> CreateHistogram<T>(string name, string? unit = null, string? description = null) where T : struct
                => new InterceptingHistogram<T>(_inner.CreateHistogram<T>(name, unit, description), name, _onHistogramRecord);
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

        private async Task<(StateManagerSync<StreamState> sm, IMemoryAllocator alloc, StreamMemoryManager streamMem, IStateManagerClient client)> CreateOperatorEnvAsync(
            IStreamVertex op,
            string opName,
            string? storageDir = null,
            StreamMemoryManager? customMemory = null,
            Func<IMeter, IMeter>? wrapMeter = null,
            bool registerForCleanup = true)
        {
            string runDir = storageDir ?? Path.Combine(_directory, $"{opName}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);

            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions()
            {
                FileProvider = new LocalDiskProvider(Path.Combine(runDir, "state"))
            });
            var mem = customMemory ?? new StreamMemoryManager($"test_{opName}");
            var smMeter = new Meter($"write-sm-{opName}-{Guid.NewGuid():N}");
            var opMeter = new Meter($"write-op-{opName}-{Guid.NewGuid():N}");

            var stateOptions = new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions()
                {
                    DirectoryPath = Path.Combine(runDir, "tmp")
                }
            };
            if (_cachePageCount.HasValue)
            {
                stateOptions.CachePageCount = _cachePageCount.Value;
                stateOptions.MinCachePageCount = Math.Min(16, _cachePageCount.Value);
            }
            if (_pageSizeBytes.HasValue)
            {
                stateOptions.DefaultBPlusTreePageSizeBytes = _pageSizeBytes.Value;
            }

            var sm = new StateManagerSync<StreamState>(stateOptions, NullLoggerFactory.Instance, smMeter, "write_stream", GlobalMemoryManager.Instance);
            await sm.InitializeAsync();

            if (registerForCleanup)
            {
                _storages.Add(storage);
                _memoryManagers.Add(mem);
                _meters.Add(smMeter);
                _meters.Add(opMeter);
                _stateManagers.Add(sm);
                _operators.Add(op);
            }
            else
            {
                _storages.Add(storage);
                _meters.Add(smMeter);
                _meters.Add(opMeter);
            }

            op.Setup("write_stream", opName);
            if (op is IStreamEgressVertex egress)
            {
                egress.SetCheckpointDoneFunction((_, _) => { }, (_, _) => { });
            }
            op.CreateBlock();
            op.Link();

            var client = sm.GetOrCreateClient(opName);
            var streamMetrics = new StreamMetrics("write_stream");
            IMeter vertexMeter = streamMetrics.GetOrCreateVertexMeter(opName, () => "");
            if (wrapMeter != null)
            {
                vertexMeter = wrapMeter(vertexMeter);
            }
            var opMemory = new OperatorMemoryManager("write_stream", opName, opMeter, mem);
            var handler = new VertexHandler(
                "write_stream",
                opName,
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                vertexMeter,
                client,
                NullLoggerFactory.Instance,
                opMemory,
                (_, _) => Task.CompletedTask);
            await op.Initialize(opName, 0, 0, handler, null);
            return (sm, opMemory, mem, client);
        }

        private static StreamEventBatch CreateBatch(IReadOnlyList<(object?[] Values, int Weight)> rows, int columnCount, IMemoryAllocator allocator, uint iteration = 0)
        {
            var columns = new IColumn[columnCount];
            for (int c = 0; c < columnCount; c++)
            {
                columns[c] = Column.Create(allocator);
            }
            var weights = new PrimitiveList<int>(allocator);
            var iterations = new PrimitiveList<uint>(allocator);
            for (int i = 0; i < rows.Count; i++)
            {
                var (vals, w) = rows[i];
                for (int c = 0; c < columnCount; c++)
                {
                    AddValue(columns[c], vals[c]);
                }
                weights.Add(w);
                iterations.Add(iteration);
            }
            var weighted = new EventBatchWeighted(weights, iterations, new EventBatchData(columns));
            weighted.Rent(1);
            return new StreamEventBatch(weighted);
        }

        private static void AddValue(IColumn col, object? val)
        {
            switch (val)
            {
                case null:
                    col.Add(NullValue.Instance);
                    break;
                case long l:
                    col.Add(new Int64Value(l));
                    break;
                case int i:
                    col.Add(new Int64Value(i));
                    break;
                case string s:
                    col.Add(new StringValue(s));
                    break;
                case double d:
                    col.Add(new DoubleValue(d));
                    break;
                case bool b:
                    col.Add(new BoolValue(b));
                    break;
                case ulong rowRef:
                    col.Add(new RowRefValue(rowRef));
                    break;
                default:
                    throw new NotSupportedException($"Unsupported test value type {val.GetType()}");
            }
        }

        private static async Task SendDirectAndReturn(TestGroupedSink op, StreamEventBatch batch, long time = 1)
        {
            try
            {
                await op.DirectReceiveAsync(batch, time);
            }
            finally
            {
                batch.Data.Return();
            }
        }

        private static Watermark MakeWatermark(long value)
            => new Watermark("src", LongWatermarkValue.Create(value));

        private static void AssertDestinationEqual(Dictionary<string, string> expected, Dictionary<string, string> actual)
        {
            Assert.Equal(expected.Count, actual.Count);
            foreach (var kv in expected)
            {
                Assert.True(actual.TryGetValue(kv.Key, out var actualVal), $"Missing key {kv.Key} in destination.");
                Assert.Equal(kv.Value, actualVal);
            }
        }

        [Theory]
        [InlineData(new int[] { 0 })]
        [InlineData(new int[] { 1 })]
        [InlineData(new int[] { 2, 0 })]
        public async Task StagedModeMatchesDirectAcrossSingleAndCompositePrimaryKeys(int[] primaryKeys)
        {
            var relation = MakeWriteRelation(3);
            var direct = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, primaryKeys)
            {
                StagedTreeBufferingOverride = false
            };
            var tier2 = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, primaryKeys)
            {
                DeferEveryBatchForTests = true
            };
            var tier3 = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, primaryKeys)
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };

            var (smD, memD, _, _) = await CreateOperatorEnvAsync(direct, "direct");
            var (sm2, mem2, _, _) = await CreateOperatorEnvAsync(tier2, "tier2");
            var (sm3, mem3, _, _) = await CreateOperatorEnvAsync(tier3, "tier3");

            Assert.True(tier3.IsStagedSupportedForTests);

            var batches = new List<List<(object?[], int)>>
            {
                // Initial inserts including NULL key and NULL payload and duplicates
                Enumerable.Range(0, 80).Select(i => (new object?[] { (long)(i % 35), $"k{i % 19}", i % 11 == 0 ? null : (long)(i % 13) }, 1)).ToList(),
                // Updates, retractions, retraction-first, exact cancellations
                new List<(object?[], int)>
                {
                    (new object?[] { 0L, "k0", null }, -1),
                    (new object?[] { 0L, "k0", 999L }, 1),
                    (new object?[] { 5L, "k5", 5L }, -1),
                    (new object?[] { 5L, "k5", 5L }, 1),
                    (new object?[] { 999L, "ghost", 77L }, 1),
                    (new object?[] { 999L, "ghost", 77L }, -1),
                    (new object?[] { 1L, "k1", 1L }, -1),
                    (new object?[] { 2L, "k2", 2L }, -1),
                    (new object?[] { 2L, "k2", 2L }, 1),
                    (new object?[] { null, "nullkey", 42L }, 1),
                    (new object?[] { null, "nullkey", 43L }, 1),
                },
                // Retract one of the NULL-key rows and add more scattered keys
                Enumerable.Range(80, 120).Select(i => (new object?[] { (long)((i * 37) % 60), $"v{i % 23}", (long)(i % 17) }, 1))
                    .Append((new object?[] { null, "nullkey", 42L }, -1))
                    .ToList()
            };

            for (int b = 0; b < batches.Count; b++)
            {
                await SendDirectAndReturn(direct, CreateBatch(batches[b], 3, memD), b + 1);
                Assert.False(direct.IsBufferingForTests);
                await SendDirectAndReturn(tier2, CreateBatch(batches[b], 3, mem2), b + 1);
                await SendDirectAndReturn(tier3, CreateBatch(batches[b], 3, mem3), b + 1);
            }
            Assert.True(tier2.HasDeferredRows, "Expected Tier-2 to hold deferred rows before checkpoint.");

            await direct.DirectCheckpointAsync(1);
            await smD.CheckpointAsync();
            await tier2.DirectCheckpointAsync(1);
            await sm2.CheckpointAsync();
            await tier3.DirectCheckpointAsync(1);
            await sm3.CheckpointAsync();

            Assert.True(tier3.PreSortedSkipCountForTests > 0, "Expected Tier-3 to use the pre-sorted skip fast path.");
            Assert.True(tier3.StagedSwapsCount > 0, "Expected Tier-3 to perform at least one swap.");
            Assert.False(tier3.HasDeferredRows);

            AssertDestinationEqual(direct.Destination, tier2.Destination);
            AssertDestinationEqual(direct.Destination, tier3.Destination);
            Assert.True(direct.Destination.Count > 20);
        }

        [Fact]
        public async Task ExecutionModesOnCheckpointOnWatermarkAndHybridFlushAtExpectedBoundaries()
        {
            var relation = MakeWriteRelation(2);

            // 1. OnCheckpoint: watermark does NOT flush; checkpoint flushes and resets latches for re-dormancy
            var onCp = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024
            };
            var (smCp, memCp, _, _) = await CreateOperatorEnvAsync(onCp, "on_cp");
            await SendDirectAndReturn(onCp, CreateBatch(new[] { (new object?[] { 1L, "a" }, 1) }, 2, memCp), 1);
            Assert.True(onCp.HasDeferredRows);
            Assert.Equal(0, onCp.UploadCalls);

            await onCp.DirectWatermarkAsync(MakeWatermark(1));
            Assert.True(onCp.HasDeferredRows, "OnCheckpoint must not flush staged data on watermark.");
            Assert.Equal(0, onCp.UploadCalls);

            await onCp.DirectCheckpointAsync(1);
            await smCp.CheckpointAsync();
            Assert.False(onCp.HasDeferredRows);
            Assert.Equal(1, onCp.UploadCalls);
            Assert.Single(onCp.Destination);
            Assert.Equal("I:1|S:1:a", onCp.Destination["I:1"]);

            // 2. OnWatermark: watermark flushes and uploads
            var onWm = new TestGroupedSink(ExecutionMode.OnWatermark, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024
            };
            var (_, memWm, _, _) = await CreateOperatorEnvAsync(onWm, "on_wm");
            await SendDirectAndReturn(onWm, CreateBatch(new[] { (new object?[] { 10L, "x" }, 1) }, 2, memWm), 1);
            Assert.True(onWm.HasDeferredRows);
            Assert.Equal(0, onWm.UploadCalls);

            await onWm.DirectWatermarkAsync(MakeWatermark(1));
            Assert.False(onWm.HasDeferredRows);
            Assert.Equal(1, onWm.UploadCalls);
            Assert.Single(onWm.Destination);
            Assert.Equal("I:10|S:1:x", onWm.Destination["I:10"]);

            // 3. Hybrid: watermarks before initial checkpoint do NOT flush; first checkpoint uploads; subsequent watermarks flush & upload
            var hybrid = new TestGroupedSink(ExecutionMode.Hybrid, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024
            };
            var (smH, memH, _, _) = await CreateOperatorEnvAsync(hybrid, "hybrid");
            await SendDirectAndReturn(hybrid, CreateBatch(new[] { (new object?[] { 1L, "init" }, 1) }, 2, memH), 1);
            await hybrid.DirectWatermarkAsync(MakeWatermark(1));
            Assert.True(hybrid.HasDeferredRows, "Hybrid initial load must keep staged data across watermarks until first checkpoint.");
            Assert.Equal(0, hybrid.UploadCalls);

            await hybrid.DirectCheckpointAsync(1);
            await smH.CheckpointAsync();
            Assert.False(hybrid.HasDeferredRows);
            Assert.Equal(1, hybrid.UploadCalls);
            Assert.Single(hybrid.Destination);

            await SendDirectAndReturn(hybrid, CreateBatch(new[] { (new object?[] { 2L, "post" }, 1) }, 2, memH), 2);
            Assert.True(hybrid.HasDeferredRows);
            await hybrid.DirectWatermarkAsync(MakeWatermark(2));
            Assert.False(hybrid.HasDeferredRows);
            Assert.Equal(2, hybrid.UploadCalls);
            Assert.Equal(2, hybrid.Destination.Count);
        }

        [Fact]
        public async Task FetchExistingDataInitialDeltaMatchesDirectInTier2AndTier3()
        {
            static async IAsyncEnumerable<EventBatchData> ExistingRows(IMemoryAllocator alloc)
            {
                var c0 = Column.Create(alloc);
                var c1 = Column.Create(alloc);
                c0.Add(new Int64Value(1)); c1.Add(new StringValue("unchanged"));
                c0.Add(new Int64Value(2)); c1.Add(new StringValue("old_val"));
                c0.Add(new Int64Value(3)); c1.Add(new StringValue("to_delete"));
                c0.Add(new Int64Value(4)); c1.Add(new StringValue("cancel_existing"));
                yield return new EventBatchData(new IColumn[] { c0, c1 });
                await Task.CompletedTask;
            }

            var relation = MakeWriteRelation(2);
            IMemoryAllocator allocD = GlobalMemoryManager.Instance;
            IMemoryAllocator alloc2 = GlobalMemoryManager.Instance;
            IMemoryAllocator alloc3 = GlobalMemoryManager.Instance;

            var direct = new TestGroupedSink(ExecutionMode.OnWatermark, relation, new[] { 0 }, fetchExistingData: true, existingProvider: () => ExistingRows(allocD))
            {
                StagedTreeBufferingOverride = false
            };
            var tier2 = new TestGroupedSink(ExecutionMode.OnWatermark, relation, new[] { 0 }, fetchExistingData: true, existingProvider: () => ExistingRows(alloc2))
            {
                DeferEveryBatchForTests = true
            };
            var tier3 = new TestGroupedSink(ExecutionMode.OnWatermark, relation, new[] { 0 }, fetchExistingData: true, existingProvider: () => ExistingRows(alloc3))
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };

            // Pre-populate destinations with existing rows so delta applies cleanly
            foreach (var sink in new[] { direct, tier2, tier3 })
            {
                sink.Destination["I:1"] = "I:1|S:9:unchanged";
                sink.Destination["I:2"] = "I:2|S:7:old_val";
                sink.Destination["I:3"] = "I:3|S:9:to_delete";
                sink.Destination["I:4"] = "I:4|S:15:cancel_existing";
            }

            var (smD, memDRef, _, _) = await CreateOperatorEnvAsync(direct, "ex_direct");
            var (sm2, mem2Ref, _, _) = await CreateOperatorEnvAsync(tier2, "ex_tier2");
            var (sm3, mem3Ref, _, _) = await CreateOperatorEnvAsync(tier3, "ex_tier3");

            var rows = new List<(object?[], int)>
            {
                (new object?[] { 1L, "unchanged" }, 1),
                (new object?[] { 2L, "new_val" }, 1),
                (new object?[] { 5L, "inserted" }, 1)
            };

            await SendDirectAndReturn(direct, CreateBatch(rows, 2, memDRef), 1);
            await SendDirectAndReturn(tier2, CreateBatch(rows, 2, mem2Ref), 1);
            await SendDirectAndReturn(tier3, CreateBatch(rows, 2, mem3Ref), 1);

            // Watermark while m_hasExistingData && !m_hasSentInitialData must NOT upload yet
            await tier3.DirectWatermarkAsync(MakeWatermark(1));
            Assert.Equal(0, tier3.UploadCalls);

            await direct.DirectCheckpointAsync(1);
            await smD.CheckpointAsync();
            await tier2.DirectCheckpointAsync(1);
            await sm2.CheckpointAsync();
            await tier3.DirectCheckpointAsync(1);
            await sm3.CheckpointAsync();

            AssertDestinationEqual(direct.Destination, tier2.Destination);
            AssertDestinationEqual(direct.Destination, tier3.Destination);
            Assert.Equal(3, tier3.Destination.Count);
            Assert.Equal("I:1|S:9:unchanged", tier3.Destination["I:1"]);
            Assert.Equal("I:2|S:7:new_val", tier3.Destination["I:2"]);
            Assert.Equal("I:5|S:8:inserted", tier3.Destination["I:5"]);
            Assert.DoesNotContain("I:3", tier3.Destination.Keys);
            Assert.DoesNotContain("I:4", tier3.Destination.Keys);
            // Unchanged key 1 must not be uploaded
            Assert.DoesNotContain(tier3.UploadLog, x => x.StartsWith("UPS:I:1=", StringComparison.Ordinal));
        }

        [Fact]
        public async Task UsesBackgroundSendDefersWatermarkFlushesOnTriggerAndCheckpoint()
        {
            var relation = MakeWriteRelation(2);
            var gate1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var gate2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var upload1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var upload2Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var receive4Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var trigger1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var trigger2Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var watermark2Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var checkpointDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int uploadNum = 0;
            int triggerNum = 0;
            int watermarkNum = 0;

            var sink = new ObservableBackgroundSendSink(
                ExecutionMode.OnWatermark,
                relation,
                new[] { 0 },
                backgroundSendFactory: () =>
                {
                    int n = Interlocked.Increment(ref uploadNum);
                    if (n == 1)
                    {
                        upload1Started.TrySetResult();
                        return gate1.Task;
                    }
                    if (n == 2)
                    {
                        upload2Started.TrySetResult();
                        return gate2.Task;
                    }
                    return Task.CompletedTask;
                })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024,
                OnReceiveCompleted = time =>
                {
                    if (time == 4)
                    {
                        receive4Done.TrySetResult();
                    }
                },
                OnWatermarkCompleted = () =>
                {
                    if (Interlocked.Increment(ref watermarkNum) == 2)
                    {
                        watermark2Done.TrySetResult();
                    }
                },
                OnTriggerCompleted = name =>
                {
                    if (name == "__column_write_background_send_done")
                    {
                        int t = Interlocked.Increment(ref triggerNum);
                        if (t == 1)
                        {
                            trigger1Done.TrySetResult();
                        }
                        else if (t == 2)
                        {
                            trigger2Done.TrySetResult();
                        }
                    }
                },
                OnCheckpointCompleted = _ => checkpointDone.TrySetResult()
            };

            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, "bg_send");

            try
            {
                // Batch 1 + watermark -> starts background send 1 (blocked on gate1)
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 1L, "first" }, 1) }, 2, alloc), 1));
                await sink.SendAsync(MakeWatermark(1));
                await upload1Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Single(sink.Destination);

                // Batch 2 + watermark 2 arrive while send 1 is in flight -> wait for wm2 deferral before releasing gate1
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 2L, "second" }, 1) }, 2, alloc), 2));
                await sink.SendAsync(MakeWatermark(2));
                await watermark2Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, sink.UploadCalls);
                Assert.True(sink.HasDeferredRows);

                // Complete send 1 -> ContinueWith queues BackgroundSendDoneTrigger -> flushes staged data and starts send 2
                gate1.TrySetResult();
                await upload2Started.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await trigger1Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(2, sink.UploadCalls);
                Assert.Equal(2, sink.Destination.Count);

                // Batch 3 + watermark 3 deferred while send 2 in flight, then batch 4 arrives after watermark 3
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 3L, "third" }, 1) }, 2, alloc), 3));
                await sink.SendAsync(MakeWatermark(3));
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 4L, "fourth" }, 1) }, 2, alloc), 4));

                // Deterministic rendezvous: wait until batch 4 finishes OnRecieve before completing send 2
                await receive4Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(2, sink.DeferredRowsForTests);

                // Complete send 2 and await trigger completion -> sees m_hasRowsSinceWatermark == true so does NOT start upload 3
                gate2.TrySetResult();
                await trigger2Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(2, sink.UploadCalls);
                Assert.True(sink.HasDeferredRows);

                // Checkpoint waits for background send, flushes staged rows, uploads batch 3+4, and commits m_tree before signaling EgressCheckpointDone
                await sink.SendAsync(new Checkpoint(1, 2, 1));
                await checkpointDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await sm.CheckpointAsync();
                Assert.Equal(3, sink.UploadCalls);
                Assert.Equal(4, sink.Destination.Count);
                Assert.False(sink.HasDeferredRows);
            }
            finally
            {
                gate1.TrySetResult();
                gate2.TrySetResult();
            }
        }

        [Fact]
        public async Task UsesBackgroundSendConcurrentWithActiveTier3SwapsAndDrains()
        {
            _pageSizeBytes = 1024;
            var relation = MakeWriteRelation(2);
            var gate1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var upload1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var watermark2Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var trigger1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var checkpointDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int uploadNum = 0;
            int watermarkNum = 0;

            var sink = new ObservableBackgroundSendSink(
                ExecutionMode.OnWatermark,
                relation,
                new[] { 0 },
                backgroundSendFactory: () =>
                {
                    int n = Interlocked.Increment(ref uploadNum);
                    if (n == 1)
                    {
                        upload1Started.TrySetResult();
                        return gate1.Task;
                    }
                    return Task.CompletedTask;
                })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1,
                OnWatermarkCompleted = () =>
                {
                    if (Interlocked.Increment(ref watermarkNum) == 2)
                    {
                        watermark2Done.TrySetResult();
                    }
                },
                OnTriggerCompleted = name =>
                {
                    if (name == "__column_write_background_send_done")
                    {
                        trigger1Done.TrySetResult();
                    }
                },
                OnCheckpointCompleted = _ => checkpointDone.TrySetResult()
            };

            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, "bg_send_tier3_drain");

            try
            {
                // Initial upload starts background send 1 held open on gate1
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 0L, "init" }, 1) }, 2, alloc), 1));
                await sink.SendAsync(MakeWatermark(1));
                await upload1Started.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // While background send 1 is in flight, stream multiple scattered batches that actively swap and drain Tier-3
                for (int b = 0; b < 4; b++)
                {
                    var rows = Enumerable.Range(b * 30 + 1, 30)
                        .Select(i => (new object?[] { (long)((i * 19) % 200), $"val_{i:D3}" }, 1))
                        .ToList();
                    await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(rows, 2, alloc), 2 + b));
                }
                await sink.SendAsync(MakeWatermark(2));
                await watermark2Done.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Deterministic guarantee: swaps occurred and watermark 2 was deferred while gate1 remained held open
                Assert.True(sink.StagedSwapsCount >= 2, $"Expected multiple Tier-3 swaps while background send was active, got {sink.StagedSwapsCount}.");
                Assert.Equal(1, sink.UploadCalls);

                // Complete send 1 -> BackgroundSendDoneTrigger flushes remaining staged data and uploads all rows
                gate1.TrySetResult();
                await trigger1Done.Task.WaitAsync(TimeSpan.FromSeconds(10));

                await sink.SendAsync(new Checkpoint(1, 2, 1));
                await checkpointDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await sm.CheckpointAsync();

                Assert.True(sink.PreSortedSkipCountForTests > 0);
                Assert.Equal(2, sink.UploadCalls);
                Assert.False(sink.HasDeferredRows);
                Assert.True(sink.Destination.Count > 50);
            }
            finally
            {
                gate1.TrySetResult();
            }
        }

        [Fact]
        public async Task HostedFetchLateMaterializationMatchesPlainSinkUnderTier2AndTier3()
        {
            var functionsRegister = new FunctionsRegister();
            BuiltinFunctions.RegisterFunctions(functionsRegister);

            var normRel = new NormalizationRelation()
            {
                KeyIndex = new List<int>() { 0 },
                RowStore = new RowStoreDefinition() { Name = "rows", StoredColumns = new List<int>() { 3 } },
                Input = new ReadRelation()
                {
                    NamedTable = new NamedTable() { Names = new List<string>() { "t" } },
                    BaseSchema = new NamedStruct()
                    {
                        Names = new List<string>() { "id", "key", "number", "text" },
                        Struct = new Struct() { Types = new List<SubstraitBaseType>() { new AnyType(), new AnyType(), new AnyType(), new AnyType() } }
                    }
                }
            };

            var handle = new RowStoreHandle("rows") { HasHost = true };
            var host = new ColumnNormalizationOperator(normRel, functionsRegister, new ExecutionDataflowBlockOptions() { BoundedCapacity = 100, MaxDegreeOfParallelism = 1 });
            host.AttachRowStoreHandle(handle);
            var hostOutput = new BufferBlock<IStreamEvent>();
            var (smHost, memHost, _, _) = await CreateOperatorEnvAsync(host, "lm_host");
            host.LinkTo(hostOutput);
            host.Link();

            var fetchRel = new FetchRequiredColumnsRelation()
            {
                Input = normRel,
                Fetches = new List<RowStoreFetch>() { new RowStoreFetch() { ReferenceColumn = 3, StoreName = "rows", Columns = new List<int>() { 0 } } },
                Emit = [1, 4, 2]
            };

            static WriteRelation MakeSinkWrite(Relation input) => new WriteRelation()
            {
                Input = input,
                NamedObject = new NamedTable() { Names = new List<string>() { "out" } },
                TableSchema = new NamedStruct() { Names = new List<string>() { "key", "text", "number" } }
            };

            var hostedTier2 = new TestGroupedSink(ExecutionMode.OnCheckpoint, MakeSinkWrite(fetchRel), new[] { 0 })
            {
                DeferEveryBatchForTests = true
            };
            Assert.True(((IRowStoreFetchHostVertex)hostedTier2).TryAttachFetch(fetchRel, new[] { handle }));
            var (smH2, memH2, _, _) = await CreateOperatorEnvAsync(hostedTier2, "lm_hosted_t2");

            var hostedTier3 = new TestGroupedSink(ExecutionMode.OnCheckpoint, MakeSinkWrite(fetchRel), new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };
            Assert.True(((IRowStoreFetchHostVertex)hostedTier3).TryAttachFetch(fetchRel, new[] { handle }));
            var (smH3, memH3, _, _) = await CreateOperatorEnvAsync(hostedTier3, "lm_hosted_t3");

            var plainDirect = new TestGroupedSink(ExecutionMode.OnCheckpoint, MakeWriteRelation(3), new[] { 0 })
            {
                StagedTreeBufferingOverride = false
            };
            var (smPlain, memPlain, _, _) = await CreateOperatorEnvAsync(plainDirect, "lm_plain");

            // Populate row store via normalization host
            var sourceRows = new List<(long id, long key, long number, string text)>();
            for (int i = 0; i < 60; i++)
            {
                sourceRows.Add((i + 1, (i * 13) % 25, i, $"text_{i:D3}"));
            }
            var refs = new Dictionary<long, ulong>();
            {
                var hostBatch = CreateBatch(sourceRows.Select(r => (new object?[] { r.id, r.key, r.number, r.text }, 1)).ToList(), 4, memHost);
                await host.SendAsync(new StreamMessage<StreamEventBatch>(hostBatch, 1));
                await host.SendAsync(new Checkpoint(1, 2, 1));
                while (true)
                {
                    var ev = await hostOutput.ReceiveAsync(TimeSpan.FromSeconds(30));
                    if (ev is ICheckpointEvent)
                    {
                        break;
                    }
                    if (ev is StreamMessage<StreamEventBatch> smEv)
                    {
                        var data = smEv.Data.Data;
                        for (int i = 0; i < data.Count; i++)
                        {
                            if (data.Weights.Get(i) > 0)
                            {
                                long id = data.EventBatchData.Columns[0].GetValueAt(i, default).AsLong;
                                refs[id] = (ulong)data.EventBatchData.Columns[3].GetValueAt(i, default).AsLong;
                            }
                        }
                        data.Return();
                    }
                }
                await host.BeforeSaveCheckpoint();
                await smHost.CheckpointAsync();
            }

            // Send two batches of inserts + one batch of retractions
            var insertRows1 = sourceRows.Take(35).ToList();
            var insertRows2 = sourceRows.Skip(35).ToList();
            var retractRows = sourceRows.Where((_, idx) => idx % 3 == 0).ToList();

            async Task SendHostedAndPlain(List<(long id, long key, long number, string text)> rows, int weight, long time)
            {
                var hostedRows = rows.Select(r => (new object?[] { 0L, r.key, r.number, refs[r.id] }, weight)).ToList();
                var plainRows = rows.Select(r => (new object?[] { r.key, r.text, r.number }, weight)).ToList();
                await SendDirectAndReturn(hostedTier2, CreateBatch(hostedRows, 4, memH2), time);
                await SendDirectAndReturn(hostedTier3, CreateBatch(hostedRows, 4, memH3), time);
                await SendDirectAndReturn(plainDirect, CreateBatch(plainRows, 3, memPlain), time);
            }

            await SendHostedAndPlain(insertRows1, 1, 1);
            await SendHostedAndPlain(insertRows2, 1, 2);
            await SendHostedAndPlain(retractRows, -1, 3);

            await hostedTier2.DirectCheckpointAsync(1);
            await smH2.CheckpointAsync();
            await hostedTier3.DirectCheckpointAsync(1);
            await smH3.CheckpointAsync();
            await plainDirect.DirectCheckpointAsync(1);
            await smPlain.CheckpointAsync();

            Assert.True(hostedTier3.PreSortedSkipCountForTests > 0);
            AssertDestinationEqual(plainDirect.Destination, hostedTier2.Destination);
            AssertDestinationEqual(plainDirect.Destination, hostedTier3.Destination);
            Assert.True(plainDirect.Destination.Count > 10);
        }

        [Theory]
        [InlineData("direct", false)]
        [InlineData("direct", true)]
        [InlineData("tier2", false)]
        [InlineData("tier2", true)]
        [InlineData("tier3", false)]
        [InlineData("tier3", true)]
        public async Task AlwaysNullColumnAndColumnWithOffsetMatchDirectWithZeroLeaks(string mode, bool wrapWithOffset)
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 });
            if (mode == "direct")
            {
                sink.StagedTreeBufferingOverride = false;
            }
            else if (mode == "tier2")
            {
                sink.DeferEveryBatchForTests = true;
            }
            else
            {
                sink.StageEveryBatchForTests = true;
                sink.StagedTreeMinSwapBytesOverride = 1;
                sink.StagedTreeDrainPagesOverride = 1;
            }

            var runDir = Path.Combine(_directory, $"nullcol_{mode}_{wrapWithOffset}_{Guid.NewGuid():N}");
            var mem = new StreamMemoryManager($"nullcol_{mode}");
            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, $"nullcol_{mode}", storageDir: runDir, customMemory: mem, registerForCleanup: false);

            try
            {
                for (int b = 0; b < 3; b++)
                {
                    var keyCol = Column.Create(alloc);
                    var weights = new PrimitiveList<int>(alloc);
                    var iterations = new PrimitiveList<uint>(alloc);
                    var offsets = wrapWithOffset ? new PrimitiveList<int>(alloc) : null;
                    for (int i = 0; i < 20; i++)
                    {
                        keyCol.Add(new Int64Value(b * 20 + i));
                        weights.Add(1);
                        iterations.Add(0);
                        offsets?.Add(i);
                    }
                    IColumn nullCol = wrapWithOffset
                        ? new ColumnWithOffset(AlwaysNullColumn.Instance, offsets!)
                        : AlwaysNullColumn.Instance;
                    var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { keyCol, nullCol })));
                    batch.Data.Rent(1);
                    await SendDirectAndReturn(sink, batch, b + 1);
                }

                await sink.DirectCheckpointAsync(1);
                await sm.CheckpointAsync();

                Assert.Equal(60, sink.Destination.Count);
                for (int i = 0; i < 60; i++)
                {
                    Assert.Equal($"I:{i}|N", sink.Destination[$"I:{i}"]);
                }
                if (mode == "tier3")
                {
                    Assert.True(sink.PreSortedSkipCountForTests > 0);
                }
            }
            finally
            {
                await sink.DisposeAsync();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Theory]
        [InlineData("direct")]
        [InlineData("tier2")]
        [InlineData("tier3")]
        public async Task ZeroWeightBatchesAndMixedZeroWeightRowsAcrossAllTiers(string mode)
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 });
            if (mode == "direct")
            {
                sink.StagedTreeBufferingOverride = false;
            }
            else if (mode == "tier2")
            {
                sink.DeferEveryBatchForTests = true;
            }
            else
            {
                sink.StageEveryBatchForTests = true;
                sink.StagedTreeMinSwapBytesOverride = 1;
            }

            var (sm, mem, _, _) = await CreateOperatorEnvAsync(sink, $"zw_{mode}");

            // Pure zero-weight batch must not mark modified or trigger swaps
            var zeroBatch = CreateBatch(new[]
            {
                (new object?[] { 1L, "ignored" }, 0),
                (new object?[] { 2L, "ignored2" }, 0)
            }, 2, mem);
            await SendDirectAndReturn(sink, zeroBatch, 1);
            Assert.False(sink.HasDeferredRows);
            Assert.Equal(0, sink.StagedSwapsCount);

            await sink.DirectCheckpointAsync(1);
            await sm.CheckpointAsync();
            Assert.Empty(sink.Destination);
            Assert.Empty(sink.UploadLog);

            // Mixed batch: only key 10 (weight 1) must be written; key 99 (weight 0) must not be marked or deleted
            var mixedBatch = CreateBatch(new[]
            {
                (new object?[] { 99L, "zero" }, 0),
                (new object?[] { 10L, "real" }, 1)
            }, 2, mem);
            await SendDirectAndReturn(sink, mixedBatch, 2);

            await sink.DirectCheckpointAsync(2);
            await sm.CheckpointAsync();

            Assert.Single(sink.Destination);
            Assert.Equal("I:10|S:4:real", sink.Destination["I:10"]);
            Assert.DoesNotContain(sink.UploadLog, x => x.Contains("I:99", StringComparison.Ordinal));
        }

        [Theory]
        [InlineData("tier2")]
        [InlineData("tier3")]
        public async Task RowRefGuardThrowsSynchronouslyWhenBufferingOrStagingActive(string mode)
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 });
            if (mode == "tier2")
            {
                sink.DeferEveryBatchForTests = true;
            }
            else
            {
                sink.StageEveryBatchForTests = true;
                sink.StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024;
            }

            var mem = new StreamMemoryManager($"rowref_{mode}");
            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, $"rowref_{mode}", customMemory: mem, registerForCleanup: false);

            try
            {
                var batch = CreateBatch(new[] { (new object?[] { 1L, 123UL }, 1) }, 2, alloc);
                try
                {
                    Assert.Throws<InvalidOperationException>(() => { _ = sink.DirectReceiveAsync(batch, 1); });
                }
                finally
                {
                    batch.Data.Return();
                }
                Assert.False(sink.HasDeferredRows);
            }
            finally
            {
                await sink.DisposeAsync();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Fact]
        public async Task NaturalEscalationFromScatteredOutOfCacheMissesMatchesDirect()
        {
            _cachePageCount = 24;
            _pageSizeBytes = 2048;

            var relation = MakeWriteRelation(2);
            var staged = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StagedTreeMinSwapBytesOverride = 64 * 1024,
                StagedTreeDrainPagesOverride = 4
            };
            var direct = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StagedTreeBufferingOverride = false
            };

            var (smS, memS, _, _) = await CreateOperatorEnvAsync(staged, "nat_staged");
            var (smD, memD, _, _) = await CreateOperatorEnvAsync(direct, "nat_direct");

            var rng = new Random(12345);
            string payload = new string('p', 220);
            int keySpace = 40_000;

            // Grow m_tree well beyond 1,000 leaf pages (with 24-page cache) so a flushed Tier-2 batch sees >= 1,000 cache misses
            for (int b = 0; b < 110; b++)
            {
                var rows = new List<(object?[], int)>(256);
                for (int i = 0; i < 256; i++)
                {
                    long k = rng.Next(keySpace);
                    rows.Add((new object?[] { k, $"{payload}_{b}_{i}" }, 1));
                }
                await SendDirectAndReturn(staged, CreateBatch(rows, 2, memS), b + 1);
                // Feed direct in small < 64-row chunks so it stays genuinely direct without Tier-2 buffering
                for (int off = 0; off < rows.Count; off += 32)
                {
                    var slice = rows.GetRange(off, Math.Min(32, rows.Count - off));
                    await SendDirectAndReturn(direct, CreateBatch(slice, 2, memD), b + 1);
                }
            }

            Assert.True(staged.IsBufferingForTests, "Expected natural Tier-2 buffering to activate.");
            Assert.True(staged.IsStagedActiveForTests, "Expected natural Tier-3 escalation from out-of-cache misses.");
            Assert.True(staged.StagedSwapsCount > 0, "Expected Tier-3 to perform swaps naturally.");

            await staged.DirectCheckpointAsync(1);
            await smS.CheckpointAsync();
            await direct.DirectCheckpointAsync(1);
            await smD.CheckpointAsync();

            Assert.True(staged.PreSortedSkipCountForTests > 0);
            Assert.False(staged.HasDeferredRows);
            AssertDestinationEqual(direct.Destination, staged.Destination);
        }

        [Fact]
        public async Task LowDensityByteCeilingEscalatesWithoutHeavyCacheMisses()
        {
            _cachePageCount = 65536;
            _pageSizeBytes = 2048;

            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StagedTreeMinSwapBytesOverride = 64 * 1024
            };

            var (sm, mem, _, _) = await CreateOperatorEnvAsync(sink, "byte_ceil");

            // Build many leaf pages with big payloads while remaining 100% cache-resident
            string bigPayload = new string('x', 900);
            var rng = new Random(77);
            for (int b = 0; b < 25; b++)
            {
                var rows = new List<(object?[], int)>(128);
                for (int i = 0; i < 128; i++)
                {
                    long k = rng.Next(100_000);
                    rows.Add((new object?[] { k, $"{bigPayload}_{b}_{i}" }, 1));
                }
                await SendDirectAndReturn(sink, CreateBatch(rows, 2, mem), b + 1);
            }

            // Now send big scattered batches until DeferredInsertBuffer.MaxPendingBytes triggers low-density byte-ceiling escalation
            string hugePayload = new string('z', 20_000);
            for (int b = 0; b < 30 && !sink.IsStagedActiveForTests; b++)
            {
                var rows = new List<(object?[], int)>(100);
                for (int i = 0; i < 100; i++)
                {
                    long k = rng.Next(100_000);
                    rows.Add((new object?[] { k, $"{hugePayload}_{b}_{i}" }, 1));
                }
                await SendDirectAndReturn(sink, CreateBatch(rows, 2, mem), 100 + b);
            }

            Assert.Equal(0, sink.PrimaryCacheMissesForTests);
            Assert.True(sink.ShouldEscalateForTests);
            Assert.True(sink.IsStagedActiveForTests);

            await sink.DirectCheckpointAsync(1);
            await sm.CheckpointAsync();
            Assert.False(sink.HasDeferredRows);
        }

        [Fact]
        public async Task CacheResidentScatterStaysInTier2WithoutSwaps()
        {
            _cachePageCount = 8192;
            _pageSizeBytes = 2048;

            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StagedTreeMinSwapBytesOverride = 1
            };

            var (sm, mem, _, _) = await CreateOperatorEnvAsync(sink, "cache_res");
            var rng = new Random(99);
            string payload = new string('m', 300);
            for (int b = 0; b < 40; b++)
            {
                var rows = new List<(object?[], int)>(100);
                for (int i = 0; i < 100; i++)
                {
                    long k = rng.Next(100_000);
                    rows.Add((new object?[] { k, $"{payload}_{b}_{i}" }, 1));
                }
                await SendDirectAndReturn(sink, CreateBatch(rows, 2, mem), b + 1);
            }

            Assert.Equal(0, sink.PrimaryCacheMissesForTests);
            Assert.True(sink.IsBufferingForTests, "Expected cache-resident scatter to latch Tier-2.");
            Assert.False(sink.IsStagedActiveForTests, "Cache-resident moderate scatter must not escalate to Tier-3.");
            Assert.Equal(0, sink.StagedSwapsCount);

            await sink.DirectCheckpointAsync(1);
            await sm.CheckpointAsync();
            Assert.False(sink.HasDeferredRows);
        }

        [Fact]
        public async Task DisableStagedTreeSwitchWiringControlsOperatorDefaults()
        {
            Assert.Equal("FlowtideDotNet.DisableColumnGroupedWriteStagedTree", ColumnGroupedWriteOperator.DisableStagedTreeSwitchName);
            Assert.Equal(ColumnGroupedWriteOperator.DisableStagedTreeSwitchName, ColumnGroupedWriteOperator.StagedDefaults.DisableSwitchName);

            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StagedTreeBufferingOverride = false,
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1
            };
            var (sm, mem, _, _) = await CreateOperatorEnvAsync(sink, "switch_test");
            Assert.Same(ColumnGroupedWriteOperator.StagedDefaults, sink.CoordinatorDefaultsForTests);

            // Verify isolated switch parsing without mutating process-wide defaults
            string uniqueSwitch = "FlowtideDotNet.TestWriteSwitch_" + Guid.NewGuid().ToString("N");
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

            // Disabled instance must stay out of Tier-3 even with StageEveryBatchForTests = true
            await SendDirectAndReturn(sink, CreateBatch(new[] { (new object?[] { 1L, "a" }, 1) }, 2, mem), 1);
            await sink.DirectCheckpointAsync(1);
            await sm.CheckpointAsync();
            Assert.Equal(0, sink.StagedSwapsCount);
            Assert.Equal(0, sink.PreSortedSkipCountForTests);
            Assert.Single(sink.Destination);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task DormantReceiveZeroExtraAllocationsOnEmptyZeroWeightAndReusesScratch(bool defaultEnabled)
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StagedTreeBufferingOverride = defaultEnabled ? null : false
            };
            var (_, mem, _, _) = await CreateOperatorEnvAsync(sink, "alloc_test_" + defaultEnabled);

            // Warm up with sequential rows (stays dormant in defaultEnabled mode)
            await SendDirectAndReturn(sink, CreateBatch(Enumerable.Range(0, 1024).Select(i => (new object?[] { (long)i, "v" }, 1)).ToList(), 2, mem), 1);
            Assert.False(sink.IsBufferingForTests);
            Assert.False(sink.IsStagedActiveForTests);

            var emptyBatch = CreateBatch(Array.Empty<(object?[], int)>(), 2, mem);
            var zeroBatch = CreateBatch(Enumerable.Range(0, 64).Select(i => (new object?[] { (long)i, "v" }, 0)).ToList(), 2, mem);
            var nonEmptyBatch = CreateBatch(new[] { (new object?[] { 10L, "v" }, 1) }, 2, mem);
            var keyCol = Column.Create(mem);
            keyCol.Add(new Int64Value(11));
            var nullWeights = new PrimitiveList<int>(mem);
            nullWeights.Add(1);
            var nullIters = new PrimitiveList<uint>(mem);
            nullIters.Add(0);
            var nullBatchData = new EventBatchWeighted(nullWeights, nullIters, new EventBatchData(new IColumn[] { keyCol, AlwaysNullColumn.Instance }));
            nullBatchData.Rent(1);
            var nullBatch = new StreamEventBatch(nullBatchData);
            var coordinatorField = typeof(ColumnGroupedWriteOperator).GetField("_stagedCoordinator", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var coordinator = coordinatorField.GetValue(sink);
            try
            {
                // Empty and all-zero-weight batches must return Task.CompletedTask synchronously with 0 allocated bytes
                long beforeEmpty = GC.GetAllocatedBytesForCurrentThread();
                var tEmpty = sink.DirectReceiveAsync(emptyBatch, 2);
                long afterEmpty = GC.GetAllocatedBytesForCurrentThread();
                Assert.Same(Task.CompletedTask, tEmpty);
                Assert.Equal(0, afterEmpty - beforeEmpty);

                long beforeZero = GC.GetAllocatedBytesForCurrentThread();
                var tZero = sink.DirectReceiveAsync(zeroBatch, 3);
                long afterZero = GC.GetAllocatedBytesForCurrentThread();
                Assert.Same(Task.CompletedTask, tZero);
                Assert.Equal(0, afterZero - beforeZero);

                // Warm up both normal and AlwaysNull batches and assert allocation parity against coordinator == null
                for (int i = 0; i < 10; i++)
                {
                    await sink.DirectReceiveAsync(nonEmptyBatch, 4);
                    await sink.DirectReceiveAsync(nullBatch, 5);
                }
                coordinatorField.SetValue(sink, null);
                long directNormal = MeasureSynchronousNullReceives(sink, nonEmptyBatch, 100);
                long directNull = MeasureSynchronousNullReceives(sink, nullBatch, 100);
                coordinatorField.SetValue(sink, coordinator);
                long dormantNormal = MeasureSynchronousNullReceives(sink, nonEmptyBatch, 100);
                long dormantNull = MeasureSynchronousNullReceives(sink, nullBatch, 100);
                Assert.Equal(directNormal, dormantNormal);
                Assert.Equal(directNull, dormantNull);
            }
            finally
            {
                coordinatorField.SetValue(sink, coordinator);
                emptyBatch.Data.Return();
                zeroBatch.Data.Return();
                nonEmptyBatch.Data.Return();
                nullBatchData.Return();
            }

            // Repeated large direct batches must reuse scratch arrays without reallocating them
            var batchKeysField = typeof(ColumnGroupedWriteOperator).GetField("_batchKeys", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var firstArray = batchKeysField.GetValue(sink);
            Assert.NotNull(firstArray);

            for (int r = 0; r < 5; r++)
            {
                var large = CreateBatch(Enumerable.Range(0, 1024).Select(i => (new object?[] { (long)(i + r * 1024), "v" }, 1)).ToList(), 2, mem);
                await SendDirectAndReturn(sink, large, 10 + r);
            }

            Assert.Same(firstArray, batchKeysField.GetValue(sink));
        }

        [Fact]
        public async Task DrainerFaultPropagatesFailsClosedAtCheckpointAndRecoversOnRestore()
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };

            var mem = new StreamMemoryManager("drainer_fault");
            var (sm, alloc, _, client) = await CreateOperatorEnvAsync(sink, "drainer_fault", customMemory: mem, registerForCleanup: false);

            try
            {
                // Commit an initial checkpoint
                await SendDirectAndReturn(sink, CreateBatch(new[] { (new object?[] { 1L, "committed" }, 1) }, 2, alloc), 1);
                await sink.DirectCheckpointAsync(1);
                await sm.CheckpointAsync();
                Assert.Equal(1, sink.UploadCalls);

                int chunkCalls = 0;
                sink.StagedDrainChunkHookForTests = _ =>
                {
                    if (Interlocked.Increment(ref chunkCalls) == 1)
                    {
                        throw new InvalidOperationException("injected drainer chunk fault");
                    }
                };

                var batch1 = CreateBatch(Enumerable.Range(10, 80).Select(i => (new object?[] { (long)i, $"v{i}" }, 1)).ToList(), 2, alloc);
                await SendDirectAndReturn(sink, batch1, 2);

                // Next checkpoint must surface the drainer fault and MUST NOT call UploadChanges
                int uploadsBefore = sink.UploadCalls;
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => sink.DirectCheckpointAsync(2));
                Assert.Equal("injected drainer chunk fault", ex.Message);
                Assert.True(sink.IsAbortedForTests);
                Assert.Equal(uploadsBefore, sink.UploadCalls);

                // Subsequent checkpoint before restore must fail closed without uploading
                await Assert.ThrowsAsync<InvalidOperationException>(() => sink.DirectCheckpointAsync(2));
                Assert.Equal(uploadsBefore, sink.UploadCalls);

                // Restore clears aborted state and allows normal operation again
                sink.StagedDrainChunkHookForTests = null;
                await sink.DirectInitializeAsync(1, client);
                Assert.False(sink.IsAbortedForTests);

                await SendDirectAndReturn(sink, CreateBatch(new[] { (new object?[] { 2L, "recovered" }, 1) }, 2, alloc), 3);
                await sink.DirectCheckpointAsync(3);
                await sm.CheckpointAsync();
                Assert.Contains("I:2", sink.Destination.Keys);
            }
            finally
            {
                await sink.DisposeAsync();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Theory]
        [InlineData("direct")]
        [InlineData("tier2")]
        [InlineData("tier3")]
        public async Task ModifiedInserterMidBatchFaultCleansScratchAndReturnsMemory(string mode)
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 });
            if (mode == "direct")
            {
                sink.StagedTreeBufferingOverride = false;
            }
            else if (mode == "tier2")
            {
                sink.DeferEveryBatchForTests = true;
            }
            else
            {
                sink.StageEveryBatchForTests = true;
                sink.StagedTreeMinSwapBytesOverride = 1;
            }

            var mem = new StreamMemoryManager($"mod_fault_{mode}");
            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, $"mod_fault_{mode}", customMemory: mem, registerForCleanup: false);

            try
            {
                var modField = typeof(ColumnGroupedWriteOperator).GetField("_modifiedInserter", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var orig = (IBPlusTreeBulkInserter<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)modField.GetValue(sink)!;
                int faultCalls = 0;
                modField.SetValue(sink, new ThrowingModifiedInserter(orig, () => Interlocked.Increment(ref faultCalls)));

                // Include AlwaysNullColumn to verify owned null columns are also released on mid-batch fault
                var keyCol = Column.Create(alloc);
                var weights = new PrimitiveList<int>(alloc);
                var iterations = new PrimitiveList<uint>(alloc);
                for (int i = 0; i < 10; i++)
                {
                    keyCol.Add(new Int64Value(i));
                    weights.Add(1);
                    iterations.Add(0);
                }
                var batch = new StreamEventBatch(new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { keyCol, AlwaysNullColumn.Instance })));
                batch.Data.Rent(1);

                var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                {
                    await SendDirectAndReturn(sink, batch, 1);
                    await sink.DirectCheckpointAsync(1);
                });
                Assert.Equal("injected modified insert failure", ex.Message);
                Assert.Equal(1, faultCalls);

                // Scratch arrays must not hold references to returned batch columns
                var batchKeys = (ColumnRowReference[])typeof(ColumnGroupedWriteOperator).GetField("_batchKeys", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(sink)!;
                foreach (var k in batchKeys)
                {
                    Assert.Null(k.referenceBatch);
                }
            }
            finally
            {
                await sink.DisposeAsync();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Fact]
        public async Task TelemetryMeasurementFaultPropagatesFailsClosedAndDoesNotLeak()
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024
            };

            var mem = new StreamMemoryManager("telemetry_fault");
            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(
                sink,
                "telemetry_fault",
                customMemory: mem,
                wrapMeter: inner => new InterceptingMeter(inner, name =>
                {
                    if (name == "staged_insert_ms")
                    {
                        throw new InvalidOperationException("injected telemetry fault");
                    }
                }),
                registerForCleanup: false);

            try
            {
                var batch = CreateBatch(new[] { (new object?[] { 1L, "a" }, 1) }, 2, alloc);
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => SendDirectAndReturn(sink, batch, 1));
                Assert.Equal("injected telemetry fault", ex.Message);
                Assert.True(sink.IsAbortedForTests);

                int uploadsBefore = sink.UploadCalls;
                await Assert.ThrowsAsync<InvalidOperationException>(() => sink.DirectCheckpointAsync(1));
                Assert.Equal(uploadsBefore, sink.UploadCalls);
            }
            finally
            {
                await sink.DisposeAsync();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Fact]
        public async Task DisposeDuringActiveDrainCancelsCleanlyWithZeroLeaks()
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };

            var mem = new StreamMemoryManager("dispose_drain");
            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, "dispose_drain", customMemory: mem, registerForCleanup: false);

            var enteredChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            sink.StagedDrainChunkHookForTests = _ =>
            {
                enteredChunk.TrySetResult();
                releaseChunk.Task.GetAwaiter().GetResult();
            };

            try
            {
                var batch = CreateBatch(Enumerable.Range(0, 100).Select(i => (new object?[] { (long)i, new string('a', 64) }, 1)).ToList(), 2, alloc);
                await SendDirectAndReturn(sink, batch, 1);

                await enteredChunk.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(sink.IsStagedDrainingForTests);

                var disposeTask = sink.DisposeAsync().AsTask();
                releaseChunk.TrySetResult();
                await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                releaseChunk.TrySetResult();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Fact]
        public async Task InProcessReInitializeWithoutPriorDisposeAbandonsLiveDrainerWithZeroLeaks()
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };

            var mem1 = new StreamMemoryManager("reinit_gen1");
            var (sm1, alloc1, _, _) = await CreateOperatorEnvAsync(sink, "reinit_gen1", customMemory: mem1, registerForCleanup: false);

            var enteredChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            sink.StagedDrainChunkHookForTests = _ =>
            {
                enteredChunk.TrySetResult();
                releaseChunk.Task.GetAwaiter().GetResult();
            };

            StreamMemoryManager? mem2 = null;
            StateManagerSync<StreamState>? sm2 = null;
            try
            {
                var batch1 = CreateBatch(Enumerable.Range(0, 120).Select(i => (new object?[] { (long)i, new string('b', 64) }, 1)).ToList(), 2, alloc1);
                await SendDirectAndReturn(sink, batch1, 1);
                await enteredChunk.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(sink.IsStagedDrainingForTests);

                // Re-initialize directly in-process WITHOUT calling DisposeAsync first, attaching a fresh replacement allocator (mem2)
                sink.StagedDrainChunkHookForTests = null;
                mem2 = new StreamMemoryManager("reinit_gen2");
                var storage2 = new ReservoirPersistentStorage(new ReservoirStorageOptions()
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(_directory, "reinit_gen2_state"))
                });
                _storages.Add(storage2);
                var smMeter2 = new Meter("write-sm-reinit-gen2-" + Guid.NewGuid().ToString("N"));
                var opMeter2 = new Meter("write-op-reinit-gen2-" + Guid.NewGuid().ToString("N"));
                _meters.Add(smMeter2);
                _meters.Add(opMeter2);
                sm2 = new StateManagerSync<StreamState>(new StateManagerOptions()
                {
                    PersistentStorage = storage2,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "reinit_gen2_tmp") }
                }, NullLoggerFactory.Instance, smMeter2, "write_stream", GlobalMemoryManager.Instance);
                await sm2.InitializeAsync();
                var client2 = sm2.GetOrCreateClient("reinit_gen2");
                var alloc2 = new OperatorMemoryManager("write_stream", "reinit_gen2", opMeter2, mem2);
                var vh2 = new VertexHandler(
                    "write_stream",
                    "reinit_gen2",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    new StreamMetrics("write_stream").GetOrCreateVertexMeter("reinit_gen2", () => ""),
                    client2,
                    NullLoggerFactory.Instance,
                    alloc2,
                    (_, _) => Task.CompletedTask);

                var reinitTask = sink.Initialize("reinit_gen2", 0, 0, vh2, null);
                releaseChunk.TrySetResult();
                await reinitTask.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.False(sink.IsStagedDrainingForTests);
                Assert.False(sink.HasDeferredRows);

                // Generation 2 allocates on replacement allocator mem2 and works cleanly
                var batch2 = CreateBatch(new[] { (new object?[] { 777L, "gen2" }, 1) }, 2, alloc2);
                await SendDirectAndReturn(sink, batch2, 2);
                await sink.DirectCheckpointAsync(1);
                Assert.True(mem2.GetAllocatedMemory() > 0, "Expected generation 2 to allocate through replacement allocator mem2.");
                await sm2.CheckpointAsync();
                Assert.Single(sink.Destination);
                Assert.Equal("I:777|S:4:gen2", sink.Destination["I:777"]);
            }
            finally
            {
                releaseChunk.TrySetResult();
                await sink.DisposeAsync();
                sm1.Dispose();
                sm2?.Dispose();
            }

            Assert.Equal(0, mem1.GetAllocatedMemory());
            mem1.Dispose();
            if (mem2 != null)
            {
                Assert.Equal(0, mem2.GetAllocatedMemory());
                mem2.Dispose();
            }
        }

        [Fact]
        public async Task StagedTreeMaxBytesBackpressureForcesDrainBeforeAcceptingMore()
        {
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeMaxBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };

            var (sm, mem, _, _) = await CreateOperatorEnvAsync(sink, "backpressure");

            var enteredFirstDrain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFirstDrain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int drainChunks = 0;
            sink.StagedDrainChunkHookForTests = _ =>
            {
                if (Interlocked.Increment(ref drainChunks) == 1)
                {
                    enteredFirstDrain.TrySetResult();
                    releaseFirstDrain.Task.GetAwaiter().GetResult();
                }
            };

            var enteredBackpressureWait = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            sink.WaitDrainChannelHookForTests = () => enteredBackpressureWait.TrySetResult();

            try
            {
                // Batch 1 starts background drain 1
                var b1 = CreateBatch(Enumerable.Range(0, 40).Select(i => (new object?[] { (long)i, $"p{i}" }, 1)).ToList(), 2, mem);
                await SendDirectAndReturn(sink, b1, 1);
                await enteredFirstDrain.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Batch 2 exceeds StagedTreeMaxBytesOverride=1 while drain 1 is running -> must wait for drain 1 to finish
                var b2 = CreateBatch(Enumerable.Range(40, 40).Select(i => (new object?[] { (long)i, $"p{i}" }, 1)).ToList(), 2, mem);
                var receive2Task = SendDirectAndReturn(sink, b2, 2);

                // Deterministic gate: wait until FinishStagedDrain enters WaitAnyDrainChannelOrTask
                await enteredBackpressureWait.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(receive2Task.IsCompleted, "Expected foreground receive to wait on StagedTreeMaxBytes backpressure.");

                releaseFirstDrain.TrySetResult();
                await receive2Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(sink.FinishStagedDrainEntriesForTests > 0);

                await sink.DirectCheckpointAsync(1);
                await sm.CheckpointAsync();
                Assert.Equal(80, sink.Destination.Count);
            }
            finally
            {
                sink.WaitDrainChannelHookForTests = null;
                releaseFirstDrain.TrySetResult();
            }
        }

        [Fact]
        public async Task VertexCancellationDuringStagedFlushAbortsCleanlyWithZeroLeaks()
        {
            _pageSizeBytes = 512;
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnWatermark, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024,
                StagedTreeDrainPagesOverride = 1
            };

            var mem = new StreamMemoryManager("cancel_flush");
            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, "cancel_flush", customMemory: mem, registerForCleanup: false);

            var enteredChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int chunksSeen = 0;

            try
            {
                string payload = new string('z', 48);
                var batch = CreateBatch(Enumerable.Range(0, 80).Select(i => (new object?[] { (long)i, $"{payload}_{i}" }, 1)).ToList(), 2, alloc);
                await SendDirectAndReturn(sink, batch, 1);
                Assert.True(sink.HasDeferredRows);

                // Cancel the vertex token mid-flush (while chunk 1 is running inside the drain loop)
                sink.StagedDrainChunkHookForTests = _ =>
                {
                    if (Interlocked.Increment(ref chunksSeen) == 1)
                    {
                        enteredChunk1.TrySetResult();
                        releaseChunk1.Task.GetAwaiter().GetResult();
                    }
                };

                var flushTask = sink.DirectWatermarkAsync(MakeWatermark(1));
                await enteredChunk1.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await ((IStreamVertexCancellation)sink).CancelPendingOperations();
                releaseChunk1.TrySetResult();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => flushTask);
                Assert.Equal(1, chunksSeen);
                Assert.True(sink.IsAbortedForTests);
                Assert.Equal(0, sink.UploadCalls);
                Assert.Empty(sink.Destination);
            }
            finally
            {
                releaseChunk1.TrySetResult();
                sink.StagedDrainChunkHookForTests = null;
                await sink.DisposeAsync();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Fact]
        public async Task OnWatermarkSinkReturnsToDormantAtWatermarkBeforeAnyCheckpoint()
        {
            _cachePageCount = 8192;
            _pageSizeBytes = 2048;

            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnWatermark, relation, new[] { 0 });
            var (sm, mem, _, _) = await CreateOperatorEnvAsync(sink, "redormancy_wm_only");

            var rng = new Random(99);
            string payload = new string('m', 300);
            for (int b = 0; b < 40; b++)
            {
                var rows = new List<(object?[], int)>(100);
                for (int i = 0; i < 100; i++)
                {
                    rows.Add((new object?[] { (long)rng.Next(100_000), $"{payload}_{b}_{i}" }, 1));
                }
                await SendDirectAndReturn(sink, CreateBatch(rows, 2, mem), b + 1);
            }
            Assert.True(sink.IsBufferingForTests, "Expected scattered phase to latch Tier-2.");

            // Watermark alone must reset Tier-2 latch in OnWatermark mode before any checkpoint
            await sink.DirectWatermarkAsync(MakeWatermark(1));
            Assert.False(sink.IsBufferingForTests, "OnWatermark: Tier-2 latch still set after watermark.");

            await SendDirectAndReturn(sink, CreateBatch(Enumerable.Range(0, 10).Select(i => (new object?[] { 200_000L + i, "seq" }, 1)).ToList(), 2, mem), 100);
            Assert.False(sink.HasDeferredRows, "OnWatermark: sequential batch after watermark was still deferred.");

            await sink.DirectCheckpointAsync(1);
            await sm.CheckpointAsync();
        }

        [Fact]
        public async Task OnBackgroundSendDoneReturnsToDormantAfterTriggerFlush()
        {
            _cachePageCount = 8192;
            _pageSizeBytes = 2048;

            var relation = MakeWriteRelation(2);
            var gate1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var upload1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var watermark2Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var trigger1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int uploadNum = 0;
            int watermarkNum = 0;

            var sink = new ObservableBackgroundSendSink(
                ExecutionMode.OnWatermark,
                relation,
                new[] { 0 },
                backgroundSendFactory: () =>
                {
                    if (Interlocked.Increment(ref uploadNum) == 1)
                    {
                        upload1Started.TrySetResult();
                        return gate1.Task;
                    }
                    return Task.CompletedTask;
                })
            {
                OnWatermarkCompleted = () =>
                {
                    if (Interlocked.Increment(ref watermarkNum) == 2)
                    {
                        watermark2Done.TrySetResult();
                    }
                },
                OnTriggerCompleted = name =>
                {
                    if (name == "__column_write_background_send_done")
                    {
                        trigger1Done.TrySetResult();
                    }
                }
            };

            var (_, alloc, _, _) = await CreateOperatorEnvAsync(sink, "redormancy_bg_trigger");
            try
            {
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 1L, "init" }, 1) }, 2, alloc), 1));
                await sink.SendAsync(MakeWatermark(1));
                await upload1Started.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Latch Tier-2 naturally while background send 1 is in flight, then defer watermark 2
                var rng = new Random(99);
                string payload = new string('m', 300);
                for (int b = 0; b < 40; b++)
                {
                    var rows = new List<(object?[], int)>(100);
                    for (int i = 0; i < 100; i++)
                    {
                        rows.Add((new object?[] { (long)rng.Next(100_000), $"{payload}_{b}_{i}" }, 1));
                    }
                    await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(rows, 2, alloc), 2 + b));
                }
                await sink.SendAsync(MakeWatermark(2));
                await watermark2Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(sink.IsBufferingForTests, "Expected scattered phase to latch Tier-2 while background send was active.");

                // Releasing gate1 triggers OnBackgroundSendDone which must flush AND reset the Tier-2 latch
                gate1.TrySetResult();
                await trigger1Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.False(sink.IsBufferingForTests, "Expected OnBackgroundSendDone trigger flush to reset Tier-2 latch.");
                Assert.False(sink.HasDeferredRows);
            }
            finally
            {
                gate1.TrySetResult();
            }
        }

        [Fact]
        public async Task ZeroWeightBatchAfterDeferredWatermarkDoesNotHoldBackTriggerSend()
        {
            var relation = MakeWriteRelation(2);
            var gate1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var upload1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var watermark2Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var zeroReceiveDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var trigger1Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int uploadNum = 0;
            int watermarkNum = 0;

            var sink = new ObservableBackgroundSendSink(
                ExecutionMode.OnWatermark,
                relation,
                new[] { 0 },
                backgroundSendFactory: () =>
                {
                    if (Interlocked.Increment(ref uploadNum) == 1)
                    {
                        upload1Started.TrySetResult();
                        return gate1.Task;
                    }
                    return Task.CompletedTask;
                })
            {
                StagedTreeBufferingOverride = false,
                OnWatermarkCompleted = () =>
                {
                    if (Interlocked.Increment(ref watermarkNum) == 2)
                    {
                        watermark2Done.TrySetResult();
                    }
                },
                OnReceiveCompleted = time =>
                {
                    if (time == 3)
                    {
                        zeroReceiveDone.TrySetResult();
                    }
                },
                OnTriggerCompleted = name =>
                {
                    if (name == "__column_write_background_send_done")
                    {
                        trigger1Done.TrySetResult();
                    }
                }
            };

            var (_, alloc, _, _) = await CreateOperatorEnvAsync(sink, "bg_send_zero_weight");
            try
            {
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 1L, "first" }, 1) }, 2, alloc), 1));
                await sink.SendAsync(MakeWatermark(1));
                await upload1Started.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Watermark 2 is deferred behind send 1, then an all-zero-weight batch arrives
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 2L, "second" }, 1) }, 2, alloc), 2));
                await sink.SendAsync(MakeWatermark(2));
                await watermark2Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await sink.SendAsync(new StreamMessage<StreamEventBatch>(CreateBatch(new[] { (new object?[] { 3L, "zero" }, 0) }, 2, alloc), 3));
                await zeroReceiveDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, sink.UploadCalls);

                // The zero-weight batch changed nothing, so the send-done trigger uploads watermark 2's rows
                gate1.TrySetResult();
                await trigger1Done.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(2, sink.UploadCalls);
                Assert.Equal(2, sink.Destination.Count);
            }
            finally
            {
                gate1.TrySetResult();
            }
        }

        private static async Task<List<long>> ReadTreeInt64KeysAsync(ColumnGroupedWriteOperator sink)
        {
            var treeField = typeof(ColumnGroupedWriteOperator).GetField("m_tree", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var tree = (IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)treeField.GetValue(sink)!;
            var result = new List<long>();
            using var iter = tree.CreateIterator();
            await iter.SeekFirst();
            var container = new DataValueContainer();
            await foreach (var page in iter)
            {
                var batch = page.Keys._data;
                for (int i = 0; i < page.Keys.Count; i++)
                {
                    batch.Columns[0].GetValueAt(i, container, default);
                    result.Add(container.AsLong);
                }
            }
            return result;
        }

        [Fact]
        public async Task ReservoirInProcessSameClientRollbackMidDrainLeavesNoGhostRows()
        {
            _pageSizeBytes = 512;
            var relation = MakeWriteRelation(2);
            string sharedDir = Path.Combine(_directory, "reservoir_inproc_rollback");
            string stateDir = Path.Combine(sharedDir, "state");
            string tmpDir = Path.Combine(sharedDir, "tmp");
            Directory.CreateDirectory(stateDir);
            Directory.CreateDirectory(tmpDir);

            var mem1 = new StreamMemoryManager("inproc_rb_gen1");
            var mem2 = new StreamMemoryManager("inproc_rb_gen2");
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new LocalDiskProvider(stateDir) });
            var smMeter = new Meter("write-inproc-rb-sm-" + Guid.NewGuid().ToString("N"));
            var opMeter1 = new Meter("write-inproc-rb-op1-" + Guid.NewGuid().ToString("N"));
            var opMeter2 = new Meter("write-inproc-rb-op2-" + Guid.NewGuid().ToString("N"));
            var sm = new StateManagerSync<StreamState>(new StateManagerOptions()
            {
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = tmpDir },
                DefaultBPlusTreePageSizeBytes = 512
            }, NullLoggerFactory.Instance, smMeter, "inproc_rb_stream", GlobalMemoryManager.Instance);
            await sm.InitializeAsync();

            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };
            sink.Setup("inproc_rb_stream", "write_op");
            sink.CreateBlock();
            sink.Link();

            VertexHandler MakeHandler(OperatorMemoryManager opMem) => new VertexHandler(
                "inproc_rb_stream",
                "write_op",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                new StreamMetrics("inproc_rb_stream").GetOrCreateVertexMeter("write_op", () => ""),
                sm.GetOrCreateClient("write_op"),
                NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);

            var releaseChunk2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            try
            {
                var opMem1 = new OperatorMemoryManager("inproc_rb_stream", "write_op", opMeter1, mem1);
                await sink.Initialize("write_op", 0, 0, MakeHandler(opMem1), null);

                // Checkpoint 1: commit keys 0..19
                var committed = Enumerable.Range(0, 20).Select(i => (new object?[] { (long)i, $"committed_{i}" }, 1)).ToList();
                await SendDirectAndReturn(sink, CreateBatch(committed, 2, opMem1), 1);
                await sink.DirectCheckpointAsync(1);
                await sm.CheckpointAsync();
                Assert.Equal(20, sink.Destination.Count);

                // Let chunk 1 apply uncommitted ghost keys to m_tree + m_modified, then pause chunk 2 mid-drain
                int chunkCalls = 0;
                var enteredChunk2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                sink.StagedDrainChunkHookForTests = _ =>
                {
                    if (Interlocked.Increment(ref chunkCalls) == 2)
                    {
                        enteredChunk2.TrySetResult();
                        releaseChunk2.Task.GetAwaiter().GetResult();
                    }
                };

                var ghosts1 = Enumerable.Range(1000, 80).Select(i => (new object?[] { (long)i, $"ghost_{i}" }, 1)).ToList();
                var ghosts2 = Enumerable.Range(1080, 40).Select(i => (new object?[] { (long)i, $"ghost_{i}" }, 1)).ToList();
                await SendDirectAndReturn(sink, CreateBatch(ghosts1, 2, opMem1), 2);
                await enteredChunk2.Task.WaitAsync(TimeSpan.FromSeconds(10));
                await SendDirectAndReturn(sink, CreateBatch(ghosts2, 2, opMem1), 3);

                // In-process rollback on the SAME StateManagerSync and SAME client names ("write_op", "output", "temporary", "wrt_stg_0/1")
                sink.StagedDrainChunkHookForTests = null;
                var disposeTask = sink.DisposeAsync().AsTask();
                releaseChunk2.TrySetResult();
                await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));

                await sm.InitializeAsync();
                sink.Destination.Clear();
                sink.UploadLog.Clear();
                var opMem2 = new OperatorMemoryManager("inproc_rb_stream", "write_op", opMeter2, mem2);
                await sink.Initialize("write_op", 0, 0, MakeHandler(opMem2), null);

                // Directly verify m_tree contains ONLY committed keys 0..19 and zero uncommitted ghost keys 1000..1079
                var restoredKeys = await ReadTreeInt64KeysAsync(sink);
                Assert.Equal(Enumerable.Range(0, 20).Select(i => (long)i).ToList(), restoredKeys);

                // Zero-net probe pairs (+1/-1) on ghost keys 1000..1009 mark m_modified without adding rows to m_tree:
                // if any ghost row had survived in m_tree, UploadChanges would emit UPS with ghost_ payload instead of DEL
                var probeRows = new List<(object?[], int)>();
                for (int i = 1000; i < 1010; i++)
                {
                    probeRows.Add((new object?[] { (long)i, $"probe_{i}" }, 1));
                    probeRows.Add((new object?[] { (long)i, $"probe_{i}" }, -1));
                }
                probeRows.Add((new object?[] { 5L, "committed_5" }, -1));
                probeRows.Add((new object?[] { 2000L, "fresh" }, 1));
                await SendDirectAndReturn(sink, CreateBatch(probeRows, 2, opMem2), 4);
                await sink.DirectCheckpointAsync(2);
                await sm.CheckpointAsync();

                Assert.Contains("DEL:I:5", sink.UploadLog);
                Assert.Contains("UPS:I:2000=I:2000|S:5:fresh", sink.UploadLog);
                Assert.DoesNotContain(sink.UploadLog, x => x.Contains("ghost_", StringComparison.Ordinal));
                for (int i = 1000; i < 1010; i++)
                {
                    Assert.Contains($"DEL:I:{i}", sink.UploadLog);
                    Assert.DoesNotContain($"I:{i}", sink.Destination.Keys);
                }
            }
            finally
            {
                releaseChunk2.TrySetResult();
                await sink.DisposeAsync();
                sm.Dispose();
                storage.Dispose();
                smMeter.Dispose();
                opMeter1.Dispose();
                opMeter2.Dispose();
            }

            Assert.Equal(0, mem1.GetAllocatedMemory());
            Assert.Equal(0, mem2.GetAllocatedMemory());
            mem1.Dispose();
            mem2.Dispose();
        }

        [Fact]
        public async Task ReservoirColdAndInProcessRollbackMidDrainLeavesNoGhostRows()
        {
            var relation = MakeWriteRelation(2);
            string sharedDir = Path.Combine(_directory, "reservoir_rollback");
            string stateDir = Path.Combine(sharedDir, "state");
            string tmpDir = Path.Combine(sharedDir, "tmp");
            Directory.CreateDirectory(stateDir);
            Directory.CreateDirectory(tmpDir);

            // Generation 1: commit keys 0..29, then stage uncommitted keys 1000..1099 mid-drain and tear down
            var mem1 = new StreamMemoryManager("rb_gen1");
            var storage1 = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new LocalDiskProvider(stateDir) });
            var smMeter1 = new Meter("write-rb-sm1-" + Guid.NewGuid().ToString("N"));
            var opMeter1 = new Meter("write-rb-op1-" + Guid.NewGuid().ToString("N"));
            var sm1 = new StateManagerSync<StreamState>(new StateManagerOptions()
            {
                PersistentStorage = storage1,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = tmpDir }
            }, NullLoggerFactory.Instance, smMeter1, "rb_stream", GlobalMemoryManager.Instance);
            await sm1.InitializeAsync();

            var sink1 = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };
            sink1.Setup("rb_stream", "write_op");
            sink1.CreateBlock();
            sink1.Link();
            var client1 = sm1.GetOrCreateClient("write_op");
            var opMem1 = new OperatorMemoryManager("rb_stream", "write_op", opMeter1, mem1);
            var vh1 = new VertexHandler(
                "rb_stream",
                "write_op",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                new StreamMetrics("rb_stream").GetOrCreateVertexMeter("write_op", () => ""),
                client1,
                NullLoggerFactory.Instance,
                opMem1,
                (_, _) => Task.CompletedTask);
            await sink1.Initialize("write_op", 0, 0, vh1, null);

            var committedRows = Enumerable.Range(0, 30).Select(i => (new object?[] { (long)i, $"committed_{i}" }, 1)).ToList();
            await SendDirectAndReturn(sink1, CreateBatch(committedRows, 2, opMem1), 1);
            await sink1.DirectCheckpointAsync(1);
            await sm1.CheckpointAsync();
            Assert.Equal(30, sink1.Destination.Count);

            // Push uncommitted rows while drainer is paused mid-drain
            var enteredDrain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseDrain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            sink1.StagedDrainChunkHookForTests = _ =>
            {
                enteredDrain.TrySetResult();
                releaseDrain.Task.GetAwaiter().GetResult();
            };

            var uncommitted1 = Enumerable.Range(1000, 50).Select(i => (new object?[] { (long)i, $"ghost_{i}" }, 1)).ToList();
            var uncommitted2 = Enumerable.Range(1050, 50).Select(i => (new object?[] { (long)i, $"ghost_{i}" }, 1)).ToList();
            await SendDirectAndReturn(sink1, CreateBatch(uncommitted1, 2, opMem1), 2);
            await enteredDrain.Task.WaitAsync(TimeSpan.FromSeconds(10));
            // Also populate the second active staged buffer while the first is draining
            await SendDirectAndReturn(sink1, CreateBatch(uncommitted2, 2, opMem1), 3);

            // Simulate crash/teardown mid-drain
            var dispose1 = sink1.DisposeAsync().AsTask();
            releaseDrain.TrySetResult();
            await dispose1.WaitAsync(TimeSpan.FromSeconds(10));
            sm1.Dispose();
            storage1.Dispose();
            smMeter1.Dispose();
            opMeter1.Dispose();
            Assert.Equal(0, mem1.GetAllocatedMemory());
            mem1.Dispose();

            // Cold restart from Reservoir persistent state
            var mem2 = new StreamMemoryManager("rb_gen2");
            var storage2 = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new LocalDiskProvider(stateDir) });
            var smMeter2 = new Meter("write-rb-sm2-" + Guid.NewGuid().ToString("N"));
            var opMeter2 = new Meter("write-rb-op2-" + Guid.NewGuid().ToString("N"));
            var sm2 = new StateManagerSync<StreamState>(new StateManagerOptions()
            {
                PersistentStorage = storage2,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(sharedDir, "tmp2") }
            }, NullLoggerFactory.Instance, smMeter2, "rb_stream", GlobalMemoryManager.Instance);
            await sm2.InitializeAsync();

            var sink2 = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };
            sink2.Setup("rb_stream", "write_op");
            sink2.CreateBlock();
            sink2.Link();
            var client2 = sm2.GetOrCreateClient("write_op");
            var opMem2 = new OperatorMemoryManager("rb_stream", "write_op", opMeter2, mem2);
            var vh2 = new VertexHandler(
                "rb_stream",
                "write_op",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                new StreamMetrics("rb_stream").GetOrCreateVertexMeter("write_op", () => ""),
                client2,
                NullLoggerFactory.Instance,
                opMem2,
                (_, _) => Task.CompletedTask);
            await sink2.Initialize("write_op", 0, 0, vh2, null);

            try
            {
                // Directly verify m_tree contains ONLY committed keys 0..29 and zero ghost keys 1000..1099
                var restoredKeys = await ReadTreeInt64KeysAsync(sink2);
                Assert.Equal(Enumerable.Range(0, 30).Select(i => (long)i).ToList(), restoredKeys);

                // Delete one committed key (5) and insert one new key (2000) and verify NO ghost keys 1000..1099 exist
                await SendDirectAndReturn(sink2, CreateBatch(new[]
                {
                    (new object?[] { 5L, "committed_5" }, -1),
                    (new object?[] { 2000L, "fresh" }, 1)
                }, 2, opMem2), 4);
                await sink2.DirectCheckpointAsync(2);
                await sm2.CheckpointAsync();

                Assert.Contains("DEL:I:5", sink2.UploadLog);
                Assert.Contains("UPS:I:2000=I:2000|S:5:fresh", sink2.UploadLog);
                Assert.DoesNotContain(sink2.UploadLog, x => x.Contains("ghost_", StringComparison.Ordinal));

                // Zero-net probe pairs (+1/-1) on ghost keys 1000..1009 mark m_modified without inserting into m_tree
                var probeRows = new List<(object?[], int)>();
                for (int i = 1000; i < 1010; i++)
                {
                    probeRows.Add((new object?[] { (long)i, $"probe_{i}" }, 1));
                    probeRows.Add((new object?[] { (long)i, $"probe_{i}" }, -1));
                }
                var probeBatch = CreateBatch(probeRows, 2, opMem2);
                await SendDirectAndReturn(sink2, probeBatch, 5);
                await sink2.DirectCheckpointAsync(3);
                await sm2.CheckpointAsync();
                Assert.DoesNotContain(sink2.UploadLog, x => x.Contains("ghost_", StringComparison.Ordinal));
                for (int i = 1000; i < 1010; i++)
                {
                    Assert.Contains($"DEL:I:{i}", sink2.UploadLog);
                    Assert.DoesNotContain($"I:{i}", sink2.Destination.Keys);
                }
            }
            finally
            {
                await sink2.DisposeAsync();
                sm2.Dispose();
                storage2.Dispose();
                smMeter2.Dispose();
                opMeter2.Dispose();
            }

            Assert.Equal(0, mem2.GetAllocatedMemory());
            mem2.Dispose();
        }

        private sealed class ThrowingSwapTelemetryCounter : ICounter<long>
        {
            public void Add(long delta) => throw new InvalidOperationException("injected staged swap telemetry fault");
        }

        [Fact]
        public async Task DisabledAlwaysNullReceiveMustNotAllocateExtraBatchWrappers()
        {
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, MakeWriteRelation(2), new[] { 0 })
            {
                StagedTreeBufferingOverride = false
            };
            var (_, allocator, _, _) = await CreateOperatorEnvAsync(sink, "disabled_null_alloc_review");
            var key = Column.Create(allocator);
            key.Add(new Int64Value(1));
            var weights = new PrimitiveList<int>(allocator);
            weights.Add(1);
            var iterations = new PrimitiveList<uint>(allocator);
            iterations.Add(0);
            var data = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { key, AlwaysNullColumn.Instance }));
            data.Rent(1);
            var batch = new StreamEventBatch(data);
            var coordinatorField = typeof(ColumnGroupedWriteOperator).GetField("_stagedCoordinator", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var coordinator = coordinatorField.GetValue(sink);
            try
            {
                for (int i = 0; i < 10; i++)
                {
                    await sink.DirectReceiveAsync(batch);
                }
                coordinatorField.SetValue(sink, null);
                for (int i = 0; i < 10; i++)
                {
                    await sink.DirectReceiveAsync(batch);
                }
                long directBytes = MeasureSynchronousNullReceives(sink, batch, 100);
                coordinatorField.SetValue(sink, coordinator);
                long disabledBytes = MeasureSynchronousNullReceives(sink, batch, 100);
                Assert.Equal(directBytes, disabledBytes);
            }
            finally
            {
                coordinatorField.SetValue(sink, coordinator);
                data.Return();
            }
        }

        private static long MeasureSynchronousNullReceives(TestGroupedSink sink, StreamEventBatch batch, int count)
        {
            long before = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < count; i++)
            {
                var receive = sink.DirectReceiveAsync(batch);
                if (!receive.IsCompletedSuccessfully)
                {
                    throw new InvalidOperationException("The allocation control must stay synchronous and cache resident.");
                }
                receive.GetAwaiter().GetResult();
            }
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }

        [Fact]
        public async Task SwapCounterTelemetryFaultPreventsCheckpointUpload()
        {
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, MakeWriteRelation(2), new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };
            var mem = new StreamMemoryManager("swap_telemetry_fault_review");
            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, "swap_telemetry_fault_review", customMemory: mem, registerForCleanup: false);

            try
            {
                var coordinatorField = typeof(ColumnGroupedWriteOperator).GetField("_stagedCoordinator", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var coordinator = (StagedTreeCoordinator)coordinatorField.GetValue(sink)!;
                var counterField = typeof(StagedTreeCoordinator).GetField("_stagedSwaps", BindingFlags.Instance | BindingFlags.NonPublic)!;
                counterField.SetValue(coordinator, new ThrowingSwapTelemetryCounter());

                var batch = CreateBatch(new[] { (new object?[] { 1L, "uncommitted" }, 1) }, 2, alloc);
                var receiveException = await Assert.ThrowsAsync<InvalidOperationException>(() => SendDirectAndReturn(sink, batch, 1));
                Assert.Equal("injected staged swap telemetry fault", receiveException.Message);

                var checkpointException = await Record.ExceptionAsync(() => sink.DirectCheckpointAsync(1));
                Assert.Equal(0, sink.UploadCalls);
                Assert.Equal(0, sink.CheckpointCalls);
                Assert.IsType<InvalidOperationException>(checkpointException);
                Assert.True(sink.IsAbortedForTests);
            }
            finally
            {
                await sink.DisposeAsync();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Fact]
        public async Task AbortedDrainFailsClosedOnSubsequentWatermarkWithoutUploadingPartialData()
        {
            _pageSizeBytes = 512;
            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnWatermark, relation, new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 1,
                StagedTreeDrainPagesOverride = 1
            };

            var mem = new StreamMemoryManager("wm_abort_fail_closed");
            var (sm, alloc, _, _) = await CreateOperatorEnvAsync(sink, "wm_abort_fail_closed", customMemory: mem, registerForCleanup: false);

            try
            {
                int chunkCalls = 0;
                sink.StagedDrainChunkHookForTests = _ =>
                {
                    if (Interlocked.Increment(ref chunkCalls) == 2)
                    {
                        throw new InvalidOperationException("injected chunk 2 fault");
                    }
                };

                var batch = CreateBatch(Enumerable.Range(0, 120).Select(i => (new object?[] { (long)i, new string('v', 32) }, 1)).ToList(), 2, alloc);
                await SendDirectAndReturn(sink, batch, 1);

                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => sink.DirectWatermarkAsync(MakeWatermark(1)));
                Assert.Equal("injected chunk 2 fault", ex.Message);
                Assert.True(sink.IsAbortedForTests);
                Assert.Equal(0, sink.UploadCalls);

                // Subsequent watermark before restore must fail closed and must not upload partial Chunk 1 rows
                await Assert.ThrowsAsync<InvalidOperationException>(() => sink.DirectWatermarkAsync(MakeWatermark(2)));
                Assert.Equal(0, sink.UploadCalls);
                Assert.Empty(sink.Destination);
            }
            finally
            {
                await sink.DisposeAsync();
                sm.Dispose();
            }

            Assert.Equal(0, mem.GetAllocatedMemory());
            mem.Dispose();
        }

        [Fact]
        public async Task FetchExistingDataKeyInsertedThenRetractedBeforeInitialSendMatchesDirect()
        {
            static async IAsyncEnumerable<EventBatchData> ExistingRows(IMemoryAllocator alloc)
            {
                var c0 = Column.Create(alloc);
                var c1 = Column.Create(alloc);
                c0.Add(new Int64Value(1)); c1.Add(new StringValue("keep"));
                c0.Add(new Int64Value(4)); c1.Add(new StringValue("stale"));
                yield return new EventBatchData(new IColumn[] { c0, c1 });
                await Task.CompletedTask;
            }

            var relation = MakeWriteRelation(2);
            var direct = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 }, fetchExistingData: true, existingProvider: () => ExistingRows(GlobalMemoryManager.Instance))
            {
                StagedTreeBufferingOverride = false
            };
            var tier2 = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 }, fetchExistingData: true, existingProvider: () => ExistingRows(GlobalMemoryManager.Instance))
            {
                DeferEveryBatchForTests = true
            };
            var tier3 = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 }, fetchExistingData: true, existingProvider: () => ExistingRows(GlobalMemoryManager.Instance))
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024
            };
            foreach (var sink in new[] { direct, tier2, tier3 })
            {
                sink.Destination["I:1"] = "I:1|S:4:keep";
                sink.Destination["I:4"] = "I:4|S:5:stale";
            }

            var (smD, memD, _, _) = await CreateOperatorEnvAsync(direct, "ex_cancel_direct");
            var (sm2, mem2, _, _) = await CreateOperatorEnvAsync(tier2, "ex_cancel_tier2");
            var (sm3, mem3, _, _) = await CreateOperatorEnvAsync(tier3, "ex_cancel_tier3");

            var insert = new List<(object?[], int)> { (new object?[] { 1L, "keep" }, 1), (new object?[] { 4L, "temp" }, 1) };
            var retract = new List<(object?[], int)> { (new object?[] { 4L, "temp" }, -1) };
            await SendDirectAndReturn(direct, CreateBatch(insert, 2, memD), 1);
            await SendDirectAndReturn(direct, CreateBatch(retract, 2, memD), 2);
            await SendDirectAndReturn(tier2, CreateBatch(insert, 2, mem2), 1);
            await SendDirectAndReturn(tier2, CreateBatch(retract, 2, mem2), 2);
            await SendDirectAndReturn(tier3, CreateBatch(insert, 2, mem3), 1);
            await SendDirectAndReturn(tier3, CreateBatch(retract, 2, mem3), 2);

            await direct.DirectCheckpointAsync(1);
            await smD.CheckpointAsync();
            await tier2.DirectCheckpointAsync(1);
            await sm2.CheckpointAsync();
            await tier3.DirectCheckpointAsync(1);
            await sm3.CheckpointAsync();

            Assert.True(tier3.PreSortedSkipCountForTests > 0, "Expected the Tier-3 drain to run.");
            AssertDestinationEqual(direct.Destination, tier2.Destination);
            AssertDestinationEqual(direct.Destination, tier3.Destination);
            Assert.Equal(direct.UploadLog, tier3.UploadLog);
        }

        [Fact]
        public async Task TierThreeDisabledSinkDoesNotDeferThroughTierTwo()
        {
            _cachePageCount = 8192;
            _pageSizeBytes = 2048;

            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(ExecutionMode.OnCheckpoint, relation, new[] { 0 })
            {
                StagedTreeBufferingOverride = false
            };
            var (sm, mem, _, _) = await CreateOperatorEnvAsync(sink, "killswitch_no_tier2");

            var rng = new Random(99);
            string payload = new string('m', 300);
            bool deferredAny = false;
            for (int b = 0; b < 40; b++)
            {
                var rows = new List<(object?[], int)>(100);
                for (int i = 0; i < 100; i++)
                {
                    rows.Add((new object?[] { (long)rng.Next(100_000), $"{payload}_{b}_{i}" }, 1));
                }
                await SendDirectAndReturn(sink, CreateBatch(rows, 2, mem), b + 1);
                deferredAny |= sink.HasDeferredRows;
            }

            Assert.False(sink.IsBufferingForTests, "Staged buffering disabled, yet the Tier-2 latch engaged.");
            Assert.False(deferredAny, "Staged buffering disabled, yet batches were held back in the Tier-2 buffer.");

            await sink.DirectCheckpointAsync(1);
            await sm.CheckpointAsync();
        }

        [Theory]
        [InlineData(ExecutionMode.OnWatermark)]
        [InlineData(ExecutionMode.OnCheckpoint)]
        public async Task SinkReturnsToDormantAfterScatteredPhase(ExecutionMode mode)
        {
            _cachePageCount = 8192;
            _pageSizeBytes = 2048;

            var relation = MakeWriteRelation(2);
            var sink = new TestGroupedSink(mode, relation, new[] { 0 });
            var (sm, mem, _, _) = await CreateOperatorEnvAsync(sink, "redormancy_" + mode);

            var rng = new Random(99);
            string payload = new string('m', 300);
            for (int b = 0; b < 40; b++)
            {
                var rows = new List<(object?[], int)>(100);
                for (int i = 0; i < 100; i++)
                {
                    rows.Add((new object?[] { (long)rng.Next(100_000), $"{payload}_{b}_{i}" }, 1));
                }
                await SendDirectAndReturn(sink, CreateBatch(rows, 2, mem), b + 1);
            }
            Assert.True(sink.IsBufferingForTests, "Expected the scattered phase to latch Tier-2.");

            // The scattered phase ends: a watermark and a checkpoint pass
            await sink.DirectWatermarkAsync(MakeWatermark(1));
            await sink.DirectCheckpointAsync(1);
            await sm.CheckpointAsync();

            // Sequential phase: a small in-order batch must stay direct/dormant
            await SendDirectAndReturn(sink, CreateBatch(Enumerable.Range(0, 10).Select(i => (new object?[] { 200_000L + i, "seq" }, 1)).ToList(), 2, mem), 100);
            Assert.False(sink.IsBufferingForTests, $"{mode}: Tier-2 latch still set after a watermark and a checkpoint.");
            Assert.False(sink.HasDeferredRows, $"{mode}: a sequential batch after the scattered phase is still deferred.");

            await sink.DirectCheckpointAsync(2);
            await sm.CheckpointAsync();
        }

        [Theory]
        [InlineData("direct")]
        [InlineData("tier3")]
        public async Task KeySentBeforeCrashThenInsertedAndRetractedInReplayIsDeletedAfterRestore(string tier)
        {
            var relation = MakeWriteRelation(2);
            string sharedDir = Path.Combine(_directory, "replay_cancel_" + tier);
            string stateDir = Path.Combine(sharedDir, "state");
            Directory.CreateDirectory(stateDir);

            async Task<(TestGroupedSink Sink, StateManagerSync<StreamState> Sm, IMemoryAllocator Alloc, ReservoirPersistentStorage Storage)> StartAsync(string gen)
            {
                var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new LocalDiskProvider(stateDir) });
                var smMeter = new Meter($"replay-cancel-sm-{gen}-{Guid.NewGuid():N}");
                var opMeter = new Meter($"replay-cancel-op-{gen}-{Guid.NewGuid():N}");
                var mem = new StreamMemoryManager($"replay_cancel_{gen}");
                _meters.Add(smMeter);
                _meters.Add(opMeter);
                _memoryManagers.Add(mem);
                var sm = new StateManagerSync<StreamState>(new StateManagerOptions()
                {
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(sharedDir, "tmp_" + gen) }
                }, NullLoggerFactory.Instance, smMeter, "replay_cancel", GlobalMemoryManager.Instance);
                await sm.InitializeAsync();

                var sink = new TestGroupedSink(ExecutionMode.OnWatermark, relation, new[] { 0 });
                if (tier == "direct")
                {
                    sink.StagedTreeBufferingOverride = false;
                }
                else
                {
                    sink.StageEveryBatchForTests = true;
                    sink.StagedTreeMinSwapBytesOverride = 64L * 1024 * 1024;
                }
                sink.Setup("replay_cancel", "write_op");
                sink.CreateBlock();
                sink.Link();
                var client = sm.GetOrCreateClient("write_op");
                var opMem = new OperatorMemoryManager("replay_cancel", "write_op", opMeter, mem);
                var vh = new VertexHandler(
                    "replay_cancel",
                    "write_op",
                    (_, _) => { },
                    (_, _, _) => Task.CompletedTask,
                    new StreamMetrics("replay_cancel").GetOrCreateVertexMeter("write_op", () => ""),
                    client,
                    NullLoggerFactory.Instance,
                    opMem,
                    (_, _) => Task.CompletedTask);
                await sink.Initialize("write_op", 0, 0, vh, null);
                return (sink, sm, opMem, storage);
            }

            // Generation 1: checkpoint C1, then key 7 is sent on a watermark, then the process dies before the next checkpoint
            var gen1 = await StartAsync("g1");
            await gen1.Sink.DirectCheckpointAsync(1);
            await gen1.Sm.CheckpointAsync();
            await SendDirectAndReturn(gen1.Sink, CreateBatch(new[] { (new object?[] { 7L, "a" }, 1) }, 2, gen1.Alloc), 1);
            await gen1.Sink.DirectWatermarkAsync(MakeWatermark(1));
            Assert.Contains("I:7", gen1.Sink.Destination.Keys);
            var destination = new Dictionary<string, string>(gen1.Sink.Destination, StringComparer.Ordinal);
            await gen1.Sink.DisposeAsync();
            gen1.Sm.Dispose();
            gen1.Storage.Dispose();

            // Generation 2: restore C1, replay carries insert + retract of key 7 in one watermark window
            var gen2 = await StartAsync("g2");
            _stateManagers.Add(gen2.Sm);
            _storages.Add(gen2.Storage);
            try
            {
                foreach (var kv in destination)
                {
                    gen2.Sink.Destination[kv.Key] = kv.Value;
                }
                await SendDirectAndReturn(gen2.Sink, CreateBatch(new[] { (new object?[] { 7L, "a" }, 1) }, 2, gen2.Alloc), 2);
                await SendDirectAndReturn(gen2.Sink, CreateBatch(new[] { (new object?[] { 7L, "a" }, -1) }, 2, gen2.Alloc), 3);
                await gen2.Sink.DirectWatermarkAsync(MakeWatermark(2));

                Assert.DoesNotContain("I:7", gen2.Sink.Destination.Keys);
            }
            finally
            {
                await gen2.Sink.DisposeAsync();
            }
        }

        [Fact]
        public async Task OutOfCacheScatteredLoad_RoutesToL1WithZeroDirectFallbacksAndEmitsStagedMetrics()
        {
            string streamName = $"sink_beps_e2e_{Guid.NewGuid():N}";
            string expectedMeterPrefix = $"flowtide.{streamName}.";
            string expectedSmMeter = $"sm_{streamName}";
            var published = new HashSet<string>(StringComparer.Ordinal);
            long peakBuckets = 0;
            long peakBufferedBytes = 0;
            long lastBuckets = -1;
            long lastBufferedBytes = -1;
            long observedFallbacks = 0;
            long observedCacheMisses = 0;

            static void RecordMax(ref long target, long value)
            {
                long cur;
                while ((cur = Volatile.Read(ref target)) < value)
                {
                    if (Interlocked.CompareExchange(ref target, value, cur) == cur) break;
                }
            }

            using var listener = new System.Diagnostics.Metrics.MeterListener();
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name.StartsWith(expectedMeterPrefix, StringComparison.Ordinal) &&
                    instrument.Name.StartsWith("flowtide_staged_", StringComparison.Ordinal))
                {
                    lock (published)
                    {
                        published.Add(instrument.Name);
                    }
                    l.EnableMeasurementEvents(instrument);
                }
                else if (instrument.Meter.Name == expectedSmMeter &&
                         instrument.Name == "flowtide_lru_table_cache_misses")
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
            {
                if (instrument.Meter.Name == expectedSmMeter && instrument.Name == "flowtide_lru_table_cache_misses")
                {
                    Interlocked.Exchange(ref observedCacheMisses, value);
                    return;
                }
                if (!instrument.Meter.Name.StartsWith(expectedMeterPrefix, StringComparison.Ordinal)) return;
                if (instrument.Name == "flowtide_staged_buckets")
                {
                    Interlocked.Exchange(ref lastBuckets, value);
                    RecordMax(ref peakBuckets, value);
                }
                else if (instrument.Name == "flowtide_staged_buffered_bytes")
                {
                    Interlocked.Exchange(ref lastBufferedBytes, value);
                    RecordMax(ref peakBufferedBytes, value);
                }
                else if (instrument.Name == "flowtide_staged_direct_fallbacks")
                {
                    Interlocked.Exchange(ref observedFallbacks, value);
                }
            });
            listener.Start();

            string runDir = Path.Combine(_directory, streamName);
            Directory.CreateDirectory(runDir);
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new LocalDiskProvider(Path.Combine(runDir, "state"))
            });
            var mem = new StreamMemoryManager(streamName);
            using var smMeter = new Meter(expectedSmMeter);
            using var opMeter = new Meter($"op_{streamName}");
            using var sm = new StateManagerSync<StreamState>(
                new StateManagerOptions
                {
                    PersistentStorage = storage,
                    CachePageCount = 64,
                    MinCachePageCount = 32,
                    DefaultBPlusTreePageSizeBytes = 2048,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                },
                NullLoggerFactory.Instance,
                smMeter,
                streamName,
                mem);
            await sm.InitializeAsync();

            var sink = new TestGroupedSink(ExecutionMode.OnWatermark, MakeWriteRelation(4), new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 256 * 1024
            };
            sink.Setup(streamName, "write_op");
            sink.CreateBlock();
            sink.Link();
            var client = sm.GetOrCreateClient("write_op");
            var opMem = new OperatorMemoryManager(streamName, "write_op", opMeter, mem);
            var streamMetrics = new StreamMetrics(streamName);
            var vh = new VertexHandler(
                streamName,
                "write_op",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                streamMetrics.GetOrCreateVertexMeter("write_op", () => ""),
                client,
                NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);
            await sink.Initialize("write_op", 0, 0, vh, null);
            try
            {
                // Seed a multi-level (depth >= 2) output B+ tree first so B-epsilon key routing splits into L1 buckets.
                var expectedKeys = new HashSet<long>();
                var rng = new Random(2026);
                string pad = new string('p', 96);
                for (int b = 0; b < 8; b++)
                {
                    var seedRows = new List<(object?[], int)>(256);
                    for (int i = 0; i < 256; i++)
                    {
                        long k = ((long)rng.Next() << 16) ^ rng.Next();
                        if (expectedKeys.Add(k))
                        {
                            seedRows.Add((new object?[] { k, $"{pad}_{b}_{i}", (long)i, $"s_{k & 255}" }, 1));
                        }
                    }
                    await SendDirectAndReturn(sink, CreateBatch(seedRows, 4, opMem), b + 1);
                }
                await sink.DirectWatermarkAsync(MakeWatermark(1));
                Assert.Equal(expectedKeys.Count, sink.Destination.Count);

                // Now push scattered batches that trigger multiple root flushes while the cache is tiny (64 pages).
                listener.RecordObservableInstruments();
                long fallbacksBefore = sink.StagedDirectFallbacksCountForTests;
                long fallbacksMetricBefore = Volatile.Read(ref observedFallbacks);
                long cacheMissesBefore = Volatile.Read(ref observedCacheMisses);
                long swapsBefore = sink.StagedSwapsCount;
                Volatile.Write(ref peakBuckets, 0);
                Volatile.Write(ref peakBufferedBytes, 0);
                for (int b = 0; b < 16; b++)
                {
                    var rows = new List<(object?[], int)>(512);
                    for (int i = 0; i < 512; i++)
                    {
                        long k = ((long)rng.Next() << 16) ^ rng.Next();
                        if (expectedKeys.Add(k))
                        {
                            rows.Add((new object?[] { k, $"{pad}_m_{b}_{i}", (long)(b * 512 + i), $"v_{k & 511}" }, 1));
                        }
                    }
                    await SendDirectAndReturn(sink, CreateBatch(rows, 4, opMem), 100 + b);
                    listener.RecordObservableInstruments();
                }
                await sink.DirectWatermarkAsync(MakeWatermark(2));
                listener.RecordObservableInstruments();

                Assert.True(sink.StagedSwapsCount > swapsBefore, "Expected multiple B-epsilon root flushes on scattered sink load.");
                Assert.True(Volatile.Read(ref observedCacheMisses) > cacheMissesBefore, "Expected scattered sink load to trigger out-of-cache reads.");
                Assert.Equal(fallbacksBefore, sink.StagedDirectFallbacksCountForTests);
                Assert.Equal(fallbacksMetricBefore, Volatile.Read(ref observedFallbacks));
                Assert.Equal(expectedKeys.Count, sink.Destination.Count);
                lock (published)
                {
                    Assert.Contains("flowtide_staged_buckets", published);
                    Assert.Contains("flowtide_staged_buffered_bytes", published);
                    Assert.Contains("flowtide_staged_direct_fallbacks", published);
                    Assert.Contains("flowtide_staged_backpressure_ms", published);
                    Assert.Contains("flowtide_staged_root_flush_ms", published);
                }
                Assert.True(Volatile.Read(ref peakBuckets) > 0, "Expected non-zero mid-load staged buckets.");
                Assert.True(Volatile.Read(ref peakBufferedBytes) > 0, "Expected non-zero mid-load staged buffered bytes.");
                Assert.Equal(0, Volatile.Read(ref lastBuckets));
                Assert.Equal(0, Volatile.Read(ref lastBufferedBytes));
            }
            finally
            {
                await sink.DisposeAsync();
            }
        }

        [Theory]
        [InlineData(2026)]
        [InlineData(7)]
        [InlineData(424242)]
        public async Task OutOfCacheScatteredLoad_UpperLevelLocking_RoutesConcurrentlyWithExactResults(int seed)
        {
            string streamName = $"sink_beps_upper_{Guid.NewGuid():N}";
            string runDir = Path.Combine(_directory, streamName);
            Directory.CreateDirectory(runDir);
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new LocalDiskProvider(Path.Combine(runDir, "state"))
            });
            var mem = new StreamMemoryManager(streamName);
            using var smMeter = new Meter($"sm_{streamName}");
            using var opMeter = new Meter($"op_{streamName}");
            using var sm = new StateManagerSync<StreamState>(
                new StateManagerOptions
                {
                    PersistentStorage = storage,
                    CachePageCount = 64,
                    MinCachePageCount = 32,
                    DefaultBPlusTreePageSizeBytes = 2048,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                },
                NullLoggerFactory.Instance,
                smMeter,
                streamName,
                mem);
            await sm.InitializeAsync();

            var sink = new TestGroupedSink(ExecutionMode.OnWatermark, MakeWriteRelation(4), new[] { 0 })
            {
                StageEveryBatchForTests = true,
                StagedTreeMinSwapBytesOverride = 256 * 1024,
                UpperLevelLockingForTests = true
            };
            sink.Setup(streamName, "write_op");
            sink.CreateBlock();
            sink.Link();
            var client = sm.GetOrCreateClient("write_op");
            var opMem = new OperatorMemoryManager(streamName, "write_op", opMeter, mem);
            var streamMetrics = new StreamMetrics(streamName);
            var vh = new VertexHandler(
                streamName,
                "write_op",
                (_, _) => { },
                (_, _, _) => Task.CompletedTask,
                streamMetrics.GetOrCreateVertexMeter("write_op", () => ""),
                client,
                NullLoggerFactory.Instance,
                opMem,
                (_, _) => Task.CompletedTask);
            await sink.Initialize("write_op", 0, 0, vh, null);
            try
            {
                var expectedKeys = new HashSet<long>();
                var rng = new Random(seed);
                string pad = new string('p', 96);
                for (int b = 0; b < 8; b++)
                {
                    var seedRows = new List<(object?[], int)>(256);
                    for (int i = 0; i < 256; i++)
                    {
                        long k = ((long)rng.Next() << 16) ^ rng.Next();
                        if (expectedKeys.Add(k))
                        {
                            seedRows.Add((new object?[] { k, $"{pad}_{b}_{i}", (long)i, $"s_{k & 255}" }, 1));
                        }
                    }
                    await SendDirectAndReturn(sink, CreateBatch(seedRows, 4, opMem), b + 1);
                }
                await sink.DirectWatermarkAsync(MakeWatermark(1));
                Assert.Equal(expectedKeys.Count, sink.Destination.Count);

                long fallbacksBefore = sink.StagedDirectFallbacksCountForTests;
                long swapsBefore = sink.StagedSwapsCount;
                long l1WaitsBefore = sink.StagedRootFlushL1WaitsForTests;
                for (int b = 0; b < 24; b++)
                {
                    var rows = new List<(object?[], int)>(512);
                    for (int i = 0; i < 512; i++)
                    {
                        long k = ((long)rng.Next() << 16) ^ rng.Next();
                        if (expectedKeys.Add(k))
                        {
                            rows.Add((new object?[] { k, $"{pad}_m_{b}_{i}", (long)(b * 512 + i), $"v_{k & 511}" }, 1));
                        }
                    }
                    await SendDirectAndReturn(sink, CreateBatch(rows, 4, opMem), 100 + b);
                }
                await sink.DirectWatermarkAsync(MakeWatermark(2));

                Assert.True(sink.StagedSwapsCount > swapsBefore, "Expected multiple B-epsilon root flushes on scattered sink load.");
                Assert.True(sink.StagedUpperLockRoutesForTests > 0, "Expected root flushes routed under the upper-level read lock while the drainer was active.");
                Assert.Equal(l1WaitsBefore, sink.StagedRootFlushL1WaitsForTests);
                Assert.True(sink.StagedUpperLockWritesForTests > 0, "Expected drainer split/merge phases to take the upper-level write lock.");
                Assert.Equal(fallbacksBefore, sink.StagedDirectFallbacksCountForTests);
                Assert.Equal(expectedKeys.Count, sink.Destination.Count);
            }
            finally
            {
                await sink.DisposeAsync();
            }
        }
    }
}
