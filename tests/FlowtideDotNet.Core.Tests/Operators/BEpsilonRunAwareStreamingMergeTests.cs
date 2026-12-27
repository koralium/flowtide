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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.Comparers;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Queue;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonRunAwareStreamingMergeTests : IDisposable
    {
        private readonly string _rootDir = Path.Combine(Path.GetTempPath(), $"ft_beps_pr3_{Guid.NewGuid():N}");

        public BEpsilonRunAwareStreamingMergeTests()
        {
            Directory.CreateDirectory(_rootDir);
        }

        public void Dispose()
        {
            if (Directory.Exists(_rootDir))
            {
                try
                {
                    Directory.Delete(_rootDir, recursive: true);
                }
                catch
                {
                    // Best-effort cleanup of temp test directory.
                }
            }
        }

        private sealed class TestEnv : IDisposable
        {
            private readonly FileCachePersistentStorage _persistentStorage;
            private readonly Meter _meter;
            private readonly StreamMemoryManager _stateManagerMemory;
            public StateManagerSync<object> StateManager { get; }
            public StreamMemoryManager StateManagerMemory => _stateManagerMemory;
            public StreamMemoryManager OperatorMemory { get; }
            public OperatorMemoryManager Allocator { get; }

            private TestEnv(
                FileCachePersistentStorage persistentStorage,
                Meter meter,
                StreamMemoryManager stateManagerMemory,
                StateManagerSync<object> stateManager,
                StreamMemoryManager operatorMemory,
                OperatorMemoryManager allocator)
            {
                _persistentStorage = persistentStorage;
                _meter = meter;
                _stateManagerMemory = stateManagerMemory;
                StateManager = stateManager;
                OperatorMemory = operatorMemory;
                Allocator = allocator;
            }

            public static async Task<TestEnv> CreateAsync(string rootDir, string name, bool useSpillStore = true)
            {
                string dir = Path.Combine(rootDir, $"{name}_{Guid.NewGuid():N}");
                Directory.CreateDirectory(dir);
                var persistentStorage = new FileCachePersistentStorage(new FileCacheOptions
                {
                    DirectoryPath = Path.Combine(dir, "p")
                });
                var meter = new Meter($"pr3_{name}_{Guid.NewGuid():N}");
                var smMem = new StreamMemoryManager($"pr3_sm_{name}_{Guid.NewGuid():N}");
                var opMem = new StreamMemoryManager($"pr3_op_{name}_{Guid.NewGuid():N}");
                var allocator = new OperatorMemoryManager($"pr3_{name}", "op", meter, opMem);
                var stateManager = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = persistentStorage,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "t") },
                        SpillStoreOptions = new SpillStoreOptions
                        {
                            UseSpillStore = useSpillStore,
                            LocalDirectory = Path.Combine(dir, "s")
                        },
                        DefaultBPlusTreePageSizeBytes = 1024
                    },
                    NullLoggerFactory.Instance,
                    meter,
                    $"pr3_{name}",
                    smMem);
                try
                {
                    await stateManager.InitializeAsync();
                    return new TestEnv(persistentStorage, meter, smMem, stateManager, opMem, allocator);
                }
                catch
                {
                    stateManager.Dispose();
                    persistentStorage.Dispose();
                    opMem.Dispose();
                    smMem.Dispose();
                    meter.Dispose();
                    throw;
                }
            }

            public void Dispose()
            {
                StateManager.Dispose();
                _persistentStorage.Dispose();
                OperatorMemory.Dispose();
                _stateManagerMemory.Dispose();
                _meter.Dispose();
            }
        }

        private sealed class BudgetClient : IStateManagerClient, IStreamMergeMemoryBudget
        {
            private readonly IStateManagerClient _inner;
            private readonly long _budgetBytes;
            private long _inUse;
            private long _peakInUse;

            public BudgetClient(IStateManagerClient inner, long budgetBytes)
            {
                _inner = inner;
                _budgetBytes = budgetBytes;
            }

            public long MergeMemoryBudgetBytes => _budgetBytes;
            public long MergeMemoryInUseBytes => Volatile.Read(ref _inUse);
            public long PeakInUseBytes => Volatile.Read(ref _peakInUse);

            public bool TryAcquireMergeMemory(long bytes)
            {
                if (bytes <= 0)
                {
                    return true;
                }
                while (true)
                {
                    long cur = Volatile.Read(ref _inUse);
                    if (cur > _budgetBytes - bytes)
                    {
                        return false;
                    }
                    long next = cur + bytes;
                    if (Interlocked.CompareExchange(ref _inUse, next, cur) == cur)
                    {
                        long p;
                        while (next > (p = Volatile.Read(ref _peakInUse)))
                        {
                            Interlocked.CompareExchange(ref _peakInUse, next, p);
                        }
                        return true;
                    }
                }
            }

            public void ReleaseMergeMemory(long bytes)
            {
                if (bytes > 0)
                {
                    Interlocked.Add(ref _inUse, -bytes);
                }
            }

            public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(
                string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateTree(name, options);

            public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateEphemeralTree<K, V, TKeyContainer, TValueContainer>(
                string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateEphemeralTree(name, options);

            public ValueTask<IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(
                string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateAppendTree(name, options);

            public ValueTask<IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(
                string name, FlowtideQueueOptions<V, TValueContainer> options)
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateQueue(name, options);

            public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name) => _inner.GetOrCreateObjectStateAsync<T>(name);
            public bool StateExists(string name) => _inner.StateExists(name);
            public IStateManagerClient GetChildManager(string name) => _inner.GetChildManager(name);
        }

        private sealed class FaultingStagingTree :
            IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>,
            IBPlusTreeStaging<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>
        {
            private readonly IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> _innerTree;
            private readonly IBPlusTreeStaging<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> _innerStaging;
            private int _batchReadCalls;
            private int _singleReadCalls;

            public FaultingStagingTree(MultiJoinTreeWriter writer)
            {
                _innerTree = writer.Tree;
                _innerStaging = writer.Staging;
            }

            public bool? SupportsBatchOverride { get; set; }
            public int BatchReadCallCount => Volatile.Read(ref _batchReadCalls);
            public int SingleReadCallCount => Volatile.Read(ref _singleReadCalls);
            public ConcurrentBag<long> FreedPageIds { get; } = new();
            public ConcurrentDictionary<long, int> FreeCounts { get; } = new();
            public ConcurrentDictionary<long, byte> StoredPageIds { get; } = new();
            public ConcurrentDictionary<long, int> ReleaseCounts { get; } = new();
            public Action<long>? OnStore { get; set; }
            public Func<ReadOnlyMemory<long>, BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[], CancellationToken, ValueTask>? OnBatchRead { get; set; }
            public Func<long, ValueTask<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>>? OnSingleRead { get; set; }

            public bool SupportsBatchBufferPageRead => SupportsBatchOverride ?? _innerStaging.SupportsBatchBufferPageRead;

            public long StoreBufferPageDirect(ColumnKeyStorageContainer keys, MultiJoinWeightContainer values)
            {
                long id = _innerStaging.StoreBufferPageDirect(keys, values);
                StoredPageIds.TryAdd(id, 0);
                OnStore?.Invoke(id);
                return id;
            }

            public async ValueTask<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> ReadAndFreeBufferPageDirectAsync(long pageId)
            {
                Interlocked.Increment(ref _singleReadCalls);
                var page = OnSingleRead != null
                    ? await OnSingleRead(pageId).ConfigureAwait(false)
                    : await _innerStaging.ReadAndFreeBufferPageDirectAsync(pageId).ConfigureAwait(false);
                ReleaseCounts.AddOrUpdate(pageId, 1, (_, c) => c + 1);
                return page;
            }

            public async ValueTask ReadAndFreeBufferPagesDirectBatchAsync(
                ReadOnlyMemory<long> pageIds,
                BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] results,
                CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref _batchReadCalls);
                try
                {
                    if (OnBatchRead != null)
                    {
                        await OnBatchRead(pageIds, results, cancellationToken).ConfigureAwait(false);
                    }
                    else
                    {
                        await _innerStaging.ReadAndFreeBufferPagesDirectBatchAsync(pageIds, results, cancellationToken).ConfigureAwait(false);
                    }
                }
                finally
                {
                    RecordBatchReleases(pageIds.Span, results);
                }
            }

            private void RecordBatchReleases(
                ReadOnlySpan<long> span,
                BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] results)
            {
                for (int i = 0; i < span.Length; i++)
                {
                    if (results[i].HasValue)
                    {
                        ReleaseCounts.AddOrUpdate(span[i], 1, (_, c) => c + 1);
                    }
                }
            }

            public void FreeBufferPageDirect(long pageId)
            {
                FreedPageIds.Add(pageId);
                FreeCounts.AddOrUpdate(pageId, 1, (_, c) => c + 1);
                ReleaseCounts.AddOrUpdate(pageId, 1, (_, c) => c + 1);
                _innerStaging.FreeBufferPageDirect(pageId);
            }

            public void AssertAllStoredPagesReleasedExactlyOnce(bool requireNonEmpty = true, IReadOnlySet<long>? allowIdempotentRetryOnPageIds = null)
            {
                if (requireNonEmpty)
                {
                    Assert.NotEmpty(StoredPageIds);
                }
                foreach (long id in StoredPageIds.Keys)
                {
                    int actual = ReleaseCounts.TryGetValue(id, out int count) ? count : 0;
                    if (allowIdempotentRetryOnPageIds != null && allowIdempotentRetryOnPageIds.Contains(id))
                    {
                        Assert.True(actual >= 1, $"Stored page {id} in faulting batch was never released.");
                        int explicitFrees = FreeCounts.TryGetValue(id, out int fc) ? fc : 0;
                        Assert.True(explicitFrees <= 1, $"Stored page {id} in faulting batch had {explicitFrees} explicit FreeBufferPageDirect calls.");
                        Assert.True(actual - explicitFrees <= 1, $"Stored page {id} in faulting batch was read-and-freed {actual - explicitFrees} times.");
                    }
                    else
                    {
                        Assert.True(actual == 1, $"Stored page {id} expected exact-once release (1), observed {actual}.");
                    }
                }
                foreach (var kv in ReleaseCounts)
                {
                    if (allowIdempotentRetryOnPageIds != null && allowIdempotentRetryOnPageIds.Contains(kv.Key))
                    {
                        continue;
                    }
                    Assert.True(kv.Value == 1, $"Page {kv.Key} was released {kv.Value} times (double-free).");
                }
            }

            public void ClearBufferTempAllocations() => _innerStaging.ClearBufferTempAllocations();
            public ValueTask Upsert(in ColumnRowReference key, in MultiJoinWeight value) => _innerTree.Upsert(in key, in value);
            public ValueTask Delete(in ColumnRowReference key) => _innerTree.Delete(in key);
            public ValueTask<GenericWriteOperation> RMWNoResult(in ColumnRowReference key, in MultiJoinWeight value, in GenericWriteFunction<MultiJoinWeight> function) => _innerTree.RMWNoResult(in key, in value, in function);
            public ValueTask<(GenericWriteOperation operation, MultiJoinWeight result)> RMW(in ColumnRowReference key, in MultiJoinWeight value, in GenericWriteFunction<MultiJoinWeight> function) => _innerTree.RMW(in key, in value, in function);
            public ValueTask<TResult> ReadValue<TState, TResult>(in ColumnRowReference key, TState state, Func<TState, bool, MultiJoinWeight, TResult> reader) => _innerTree.ReadValue(in key, state, reader);
            public ValueTask<TResult> ReadValue<TResult>(in ColumnRowReference key, Func<bool, MultiJoinWeight, TResult> reader) => _innerTree.ReadValue(in key, reader);
            public ValueTask<TResult> ReadKey<TState, TResult>(in ColumnRowReference key, TState state, Func<TState, bool, ColumnRowReference, TResult> reader) => _innerTree.ReadKey(in key, state, reader);
            public ValueTask<TResult> ReadKey<TResult>(in ColumnRowReference key, Func<bool, ColumnRowReference, TResult> reader) => _innerTree.ReadKey(in key, reader);
            public ValueTask<ColumnKeyStorageContainer> GetLastKeyAsync() => _innerTree.GetLastKeyAsync();
            public IBPlusTreeIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateIterator() => _innerTree.CreateIterator();
            public IBPlusTreeIterator<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateBackwardIterator() => _innerTree.CreateBackwardIterator();
            Task<string> IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>.Print() => _innerTree.Print();
            public ValueTask Commit() => _innerTree.Commit();
            public ValueTask Clear() => _innerTree.Clear();
            public long CacheMisses => _innerTree.CacheMisses;
            public IBplusTreeBulkSearch<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer, TComparer> CreateBulkSearcher<TComparer>(TComparer comparer)
                where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>
                => _innerTree.CreateBulkSearcher(comparer);
            public IBplusTreeBulkSearch<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer, TComparer> CreateFirstMatchBulkSearcher<TComparer>(TComparer comparer)
                where TComparer : IBplusTreeComparer<ColumnRowReference, ColumnKeyStorageContainer>
                => _innerTree.CreateFirstMatchBulkSearcher(comparer);
            public IBPlusTreeBulkInserter<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> CreateBulkInserter() => _innerTree.CreateBulkInserter();
        }

        private sealed class RejectAfterNTaskScheduler : TaskScheduler
        {
            private readonly int _allowCount;
            private readonly int _maximumConcurrencyLevel;
            private int _calls;

            public RejectAfterNTaskScheduler(int allowCount, int maximumConcurrencyLevel = int.MaxValue)
            {
                _allowCount = allowCount;
                _maximumConcurrencyLevel = maximumConcurrencyLevel;
            }

            public int CallCount => Volatile.Read(ref _calls);
            public override int MaximumConcurrencyLevel => _maximumConcurrencyLevel;
            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;

            protected override void QueueTask(Task task)
            {
                int n = Interlocked.Increment(ref _calls);
                if (n > _allowCount)
                {
                    throw new InvalidOperationException($"Injected scheduler rejection at call {n}.");
                }
                ThreadPool.UnsafeQueueUserWorkItem(_ => TryExecuteTask(task), null);
            }
        }

        private static MultiJoinTreeWriter WrapWriter(MultiJoinTreeWriter real, FaultingStagingTree wrapper)
            => new()
            {
                Tree = wrapper,
                Inserter = real.Inserter,
                PrefetchInserter = real.PrefetchInserter,
                Comparer = real.Comparer,
                Sorter = real.Sorter,
                SortColumns = real.SortColumns,
                ColumnCount = real.ColumnCount,
                SortCount = real.SortCount
            };

        private static async Task<MultiJoinTreeWriter[]> OpenPairOfBufferStoresAsync(
            IStateManagerClient client,
            string prefix,
            IMemoryAllocator allocator,
            int pageSizeBytes = 4096)
        {
            var stores = new MultiJoinTreeWriter[2];
            for (int i = 0; i < 2; i++)
            {
                stores[i] = await MultiJoinInputState.CreateWriter(
                    client,
                    $"{prefix}_{i}",
                    new List<int> { 0 },
                    columnCount: 2,
                    allocator,
                    ephemeral: true,
                    pageSizeBytes: pageSizeBytes,
                    useOverlappedBufferReads: true,
                    padForMutation: false);
                await stores[i].Tree.Clear();
            }
            return stores;
        }

        private static BEpsilonBufferPageRef StoreIntStringPage(
            MultiJoinTreeWriter store,
            byte storeIdx,
            IReadOnlyList<(long? Key, string Val, int Weight)> rows,
            IMemoryAllocator allocator,
            bool continuesPreviousRun = false)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var wMem = allocator.AllocateMemory(Math.Max(1, rows.Count) * sizeof(int));
            var wSpan = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(wMem.Span);
            for (int i = 0; i < rows.Count; i++)
            {
                if (rows[i].Key.HasValue)
                {
                    c0.Add(new Int64Value(rows[i].Key!.Value));
                }
                else
                {
                    c0.Add(NullValue.Instance);
                }
                c1.Add(new StringValue(rows[i].Val));
                wSpan[i] = rows[i].Weight;
            }
            var kc = new ColumnKeyStorageContainer(2, new EventBatchData(new IColumn[] { c0, c1 }), rows.Count);
            var vc = new MultiJoinWeightContainer(wMem, rows.Count, allocator);
            long byteSize = Math.Max(16L, (long)kc.GetByteSize() + (long)rows.Count * sizeof(int));
            long pageId = store.Staging.StoreBufferPageDirect(kc, vc);
            return new BEpsilonBufferPageRef(pageId, storeIdx, byteSize, rows.Count, continuesPreviousRun);
        }

        private static BEpsilonBufferPageRef StoreStringKeyPage(
            MultiJoinTreeWriter store,
            byte storeIdx,
            IReadOnlyList<(string? Key, string Val, int Weight)> rows,
            IMemoryAllocator allocator,
            bool continuesPreviousRun = false)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var wMem = allocator.AllocateMemory(Math.Max(1, rows.Count) * sizeof(int));
            var wSpan = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(wMem.Span);
            for (int i = 0; i < rows.Count; i++)
            {
                if (rows[i].Key != null)
                {
                    c0.Add(new StringValue(rows[i].Key!));
                }
                else
                {
                    c0.Add(NullValue.Instance);
                }
                c1.Add(new StringValue(rows[i].Val));
                wSpan[i] = rows[i].Weight;
            }
            var kc = new ColumnKeyStorageContainer(2, new EventBatchData(new IColumn[] { c0, c1 }), rows.Count);
            var vc = new MultiJoinWeightContainer(wMem, rows.Count, allocator);
            long byteSize = Math.Max(16L, (long)kc.GetByteSize() + (long)rows.Count * sizeof(int));
            long pageId = store.Staging.StoreBufferPageDirect(kc, vc);
            return new BEpsilonBufferPageRef(pageId, storeIdx, byteSize, rows.Count, continuesPreviousRun);
        }

        private static EventBatchWeighted CreateIntStringBatch(IReadOnlyList<(long Key, string Val, int Weight)> rows, IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator);
            var iterations = new PrimitiveList<uint>(allocator);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                c1.Add(new StringValue(rows[i].Val));
                weights.Add(rows[i].Weight);
                iterations.Add(0);
            }
            var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { c0, c1 }));
            batch.Rent(1);
            return batch;
        }

        private static BEpsilonIncomingBatch WrapIncoming(EventBatchWeighted batch, IMemoryAllocator allocator, long estimatedBytes)
        {
            int count = batch.Count;
            var foldedIdx = new PrimitiveList<int>(allocator, count);
            var foldedW = new PrimitiveList<int>(allocator, count);
            for (int i = 0; i < count; i++)
            {
                foldedIdx.Add(i);
                foldedW.Add(batch.Weights[i]);
            }
            batch.Rent(1);
            return new BEpsilonIncomingBatch(batch, batch.EventBatchData, foldedIdx, foldedW, count, estimatedBytes);
        }

        private static void CollectIntStringRows(EventBatchWeighted chunk, List<(long? Key, string Val, int Weight)> dest)
        {
            var dv0 = new DataValueContainer();
            var dv1 = new DataValueContainer();
            for (int r = 0; r < chunk.Count; r++)
            {
                chunk.EventBatchData.Columns[0].GetValueAt(r, dv0, default);
                chunk.EventBatchData.Columns[1].GetValueAt(r, dv1, default);
                long? k = dv0.IsNull ? null : dv0.AsLong;
                dest.Add((k, dv1.AsString.ToString(), chunk.Weights[r]));
            }
        }

        private static void CollectStringKeyRows(EventBatchWeighted chunk, List<(string? Key, string Val, int Weight)> dest)
        {
            var dv0 = new DataValueContainer();
            var dv1 = new DataValueContainer();
            for (int r = 0; r < chunk.Count; r++)
            {
                chunk.EventBatchData.Columns[0].GetValueAt(r, dv0, default);
                chunk.EventBatchData.Columns[1].GetValueAt(r, dv1, default);
                string? k = dv0.IsNull ? null : dv0.AsString.ToString();
                dest.Add((k, dv1.AsString.ToString(), chunk.Weights[r]));
            }
        }

        private static void ClearTempAllocations(MultiJoinTreeWriter[] stores)
        {
            for (int i = 0; i < stores.Length; i++)
            {
                stores[i].Staging.ClearBufferTempAllocations();
            }
        }

        [Fact]
        public void ColumnStoreSerializer_PadForMutationFalse_ReducesSlabAllocationAndReusesPooledShellsAcrossTypes()
        {
            using var meter = new Meter($"pr3_pad_{Guid.NewGuid():N}");
            using var memPadded = new StreamMemoryManager("pad_true");
            using var memCompact = new StreamMemoryManager("pad_false");
            var allocPadded = new OperatorMemoryManager("pad_true", "op", meter, memPadded);
            var allocCompact = new OperatorMemoryManager("pad_false", "op", meter, memCompact);

            const int colCount = 7;
            var cols = new IColumn[colCount];
            for (int c = 0; c < colCount; c++)
            {
                cols[c] = Column.Create(allocPadded);
            }
            const int rowCount = 128;
            for (int i = 0; i < rowCount; i++)
            {
                if (i % 13 == 0) cols[0].Add(NullValue.Instance);
                else cols[0].Add(new Int64Value(i * 17L - 500));
                cols[1].Add(new DoubleValue(i * 0.25));
                if (i % 11 == 0) cols[2].Add(NullValue.Instance);
                else cols[2].Add(new StringValue($"row_{i:D4}_payload"));
                cols[3].Add(new BinaryValue(new byte[] { (byte)(i & 0xFF), (byte)((i * 3) & 0xFF), 0x5A }));
                cols[4].Add(new BoolValue((i & 1) == 0));
                cols[5].Add(new DecimalValue(i * 1.125m));
                cols[6].Add(new ListValue(new IDataValue[] { new Int64Value(i), new Int64Value(i + 1) }));
            }

            byte[] serialized;
            var paddedSerializer = new ColumnStoreSerializer(colCount, allocPadded, padForMutation: true);
            var compactSerializer = new ColumnStoreSerializer(colCount, allocCompact, padForMutation: false);
            using (var srcContainer = new ColumnKeyStorageContainer(colCount, new EventBatchData(cols), rowCount))
            {
                var bw = new ArrayBufferWriter<byte>();
                paddedSerializer.Serialize(bw, srcContainer);
                serialized = bw.WrittenSpan.ToArray();
            }
            Assert.Equal(0L, memPadded.GetAllocatedMemory());

            long paddedLiveBytes;
            long compactLiveBytes;
            IColumn[]? firstPaddedCols = null;
            IColumn[]? firstCompactCols = null;

            // Deserialize multiple times and verify ColumnShellPool reuses the exact same pooled Column instances.
            for (int iter = 0; iter < 4; iter++)
            {
                var rPadded = new SequenceReader<byte>(new ReadOnlySequence<byte>(serialized));
                var rCompact = new SequenceReader<byte>(new ReadOnlySequence<byte>(serialized));
                using var cPadded = paddedSerializer.Deserialize(ref rPadded);
                using var cCompact = compactSerializer.Deserialize(ref rCompact);
                paddedLiveBytes = memPadded.GetAllocatedMemory();
                compactLiveBytes = memCompact.GetAllocatedMemory();

                Assert.Equal(rowCount, cPadded.Count);
                Assert.Equal(rowCount, cCompact.Count);
                Assert.True(
                    compactLiveBytes < paddedLiveBytes,
                    $"Expected padForMutation=false ({compactLiveBytes} B) < padForMutation=true ({paddedLiveBytes} B) on iter {iter}.");

                if (iter == 0)
                {
                    firstPaddedCols = cPadded.Data.Columns.ToArray();
                    firstCompactCols = cCompact.Data.Columns.ToArray();
                }
                else
                {
                    for (int c = 0; c < colCount; c++)
                    {
                        Assert.Same(firstPaddedCols![c], cPadded.Data.Columns[c]);
                        Assert.Same(firstCompactCols![c], cCompact.Data.Columns[c]);
                    }
                }

                var dvA = new DataValueContainer();
                var dvB = new DataValueContainer();
                for (int r = 0; r < rowCount; r++)
                {
                    for (int c = 0; c < colCount; c++)
                    {
                        cPadded.Data.Columns[c].GetValueAt(r, dvA, default);
                        cCompact.Data.Columns[c].GetValueAt(r, dvB, default);
                        Assert.Equal(0, DataValueComparer.CompareTo(dvA, dvB));
                    }
                }
            }

            Assert.Equal(0L, memPadded.GetAllocatedMemory());
            Assert.Equal(0L, memCompact.GetAllocatedMemory());
        }

        [Fact]
        public async Task RunContinuityMetadata_StampedOnWrite_PreservedOnCommit_ClearedOnBucketMergeAndSteal()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "run_continuity");
            var client = env.StateManager.GetOrCreateClient("rc");
            var stores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator, pageSizeBytes: 1024);

            // 1. All 3 WriteSortedDiskPages* methods stamp ContinuesPreviousRun = false on page 0 and true on pages 1..N-1.
            var rows = Enumerable.Range(0, 120).Select(i => ((long?)i, new string('v', 80) + i, 1)).ToList();
            var seedPage = StoreIntStringPage(stores[0], 0, rows, env.Allocator);
            var loadedSeed = await stores[0].Staging.ReadAndFreeBufferPageDirectAsync(seedPage.PageId);
            var outSyncNoBounds = new List<BEpsilonBufferPageRef>();
            using (var m1 = new BEpsilonPageMerger(
                new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> { loadedSeed },
                null, 2, 0, new[] { 1 }, false, env.Allocator))
            {
                int written = m1.WriteSortedDiskPages(stores[0], 0, maxRowsPerPage: 30, targetPageBytes: 2048, outSyncNoBounds, out _, out _);
                Assert.True(written >= 4, $"Expected >= 4 pages, got {written}.");
                Assert.False(outSyncNoBounds[0].ContinuesPreviousRun);
                for (int i = 1; i < outSyncNoBounds.Count; i++)
                {
                    Assert.True(outSyncNoBounds[i].ContinuesPreviousRun);
                }
            }

            var outStream = new List<BEpsilonBufferPageRef>();
            await using (var mStream = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { new(outSyncNoBounds) },
                stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
            {
                var (writtenStream, _) = await mStream.WriteSortedDiskPagesStreamingAsync(stores[1], 1, maxRowsPerPage: 30, targetPageBytes: 2048, outStream, CancellationToken.None);
                Assert.True(writtenStream >= 4);
                Assert.False(outStream[0].ContinuesPreviousRun);
                for (int i = 1; i < outStream.Count; i++)
                {
                    Assert.True(outStream[i].ContinuesPreviousRun);
                }
            }

            var outWithBounds = new List<BEpsilonBufferPageRef>();
            var firstStreamLoaded = await stores[1].Staging.ReadAndFreeBufferPageDirectAsync(outStream[0].PageId);
            for (int i = 1; i < outStream.Count; i++)
            {
                stores[outStream[i].StoreIdx].Staging.FreeBufferPageDirect(outStream[i].PageId);
            }
            using (var mBounds = new BEpsilonPageMerger(
                new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> { firstStreamLoaded },
                null, 2, 0, new[] { 1 }, false, env.Allocator))
            {
                int written = mBounds.WriteSortedDiskPages(stores[0], 0, maxRowsPerPage: 8, targetPageBytes: 512, outWithBounds, out _, out _, keyBoundPrefixLength: 1, out _, out _);
                Assert.True(written >= 2);
                Assert.False(outWithBounds[0].ContinuesPreviousRun);
                for (int i = 1; i < outWithBounds.Count; i++)
                {
                    Assert.True(outWithBounds[i].ContinuesPreviousRun);
                }
            }
            for (int i = 0; i < outWithBounds.Count; i++)
            {
                stores[outWithBounds[i].StoreIdx].Staging.FreeBufferPageDirect(outWithBounds[i].PageId);
            }

            // 2. BEpsilonSiblingBuckets: CommitSpilledPages (both fast and metadata-fill paths), bucket merge, partial steal, full steal.
            static List<BEpsilonBufferPageRef> GetBucketPagesContaining(BEpsilonSiblingBuckets b, long pageId)
            {
                var dict = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_buckets", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .GetValue(b)!;
                return dict.Values.Single(bucket => bucket.Pages.Any(p => p.PageId == pageId)).Pages;
            }

            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 0, bufferPageTargetBytes: 1024, maxGroupFlushBytes: 8192, internalFlushBytes: 4096);
            var wb = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, env.Allocator);
            try
            {
                using var inc = WrapIncoming(wb, env.Allocator, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // Commit 1 on child 100 exercises fast-path commit clear at index 0 before any steal occurs.
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 1) }, new List<long> { 100L }, parentId: 1, groupSize: 1, order);
                var work1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, work1, out _);
                var callerPages1 = new List<BEpsilonBufferPageRef>
                {
                    new(10, 0, 500, 10, continuesPreviousRun: true),
                    new(11, 0, 500, 10, continuesPreviousRun: true)
                };
                buckets.CommitSpilledPages(work1, new[] { callerPages1 }, new long[] { 0 }, new[] { 1000L }, false);
                Assert.True(callerPages1[0].ContinuesPreviousRun); // Caller list was not mutated.
                var b100Pages = GetBucketPagesContaining(buckets, 10L);
                Assert.False(b100Pages[0].ContinuesPreviousRun); // Fast-path commit clear caught directly before steal.
                Assert.True(b100Pages[1].ContinuesPreviousRun);

                // Commit 1b on child 100 exercises fast-path commit clear at non-zero append index (index 2).
                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 1) }, new List<long> { 100L }, parentId: 1, groupSize: 1, order);
                var work1b = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, work1b, out _);
                var callerPages1b = new List<BEpsilonBufferPageRef>
                {
                    new(14, 0, 500, 10, continuesPreviousRun: true),
                    new(15, 0, 500, 10, continuesPreviousRun: true)
                };
                buckets.CommitSpilledPages(work1b, new[] { callerPages1b }, new long[] { 0 }, new[] { 1000L }, false);
                Assert.False(b100Pages[2].ContinuesPreviousRun);
                Assert.True(b100Pages[3].ContinuesPreviousRun);

                // Commit 2 on child 100 exercises metadata-fill path (ByteSize=0) clear directly before steal.
                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 1) }, new List<long> { 100L }, parentId: 1, groupSize: 1, order);
                var work2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, work2, out _);
                var callerPages2 = new List<BEpsilonBufferPageRef>
                {
                    new(12, 0, 0, 0, continuesPreviousRun: true),
                    new(13, 0, 0, 0, continuesPreviousRun: true)
                };
                buckets.CommitSpilledPages(work2, new[] { callerPages2 }, new long[] { 0 }, new[] { 1000L }, false);
                Assert.False(b100Pages[4].ContinuesPreviousRun);
                Assert.True(b100Pages[5].ContinuesPreviousRun);

                // Commit a separate bucket on child 200, set its page 0 flag to true, then merge child 200 into child 100 via groupSize=2.
                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 200L, 100L, 0, 1) }, new List<long> { 100L, 200L }, parentId: 1, groupSize: 1, order);
                var work3 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, work3, out _);
                buckets.CommitSpilledPages(work3, new[]
                {
                    new List<BEpsilonBufferPageRef>
                    {
                        new(20, 0, 500, 10, continuesPreviousRun: false),
                        new(21, 0, 500, 10, continuesPreviousRun: true)
                    }
                }, new long[] { 0 }, new[] { 1000L }, false);
                var b200Pages = GetBucketPagesContaining(buckets, 20L);
                b200Pages[0] = new BEpsilonBufferPageRef(20, 0, 500, 10, continuesPreviousRun: true);

                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 1), (0, 200L, 100L, 0, 1) }, new List<long> { 100L, 200L }, parentId: 1, groupSize: 2, order);
                buckets.DiscardUnspilledMemSlices();
                // Verify merge boundary clear directly before stealing.
                Assert.Equal(8, b100Pages.Count);
                Assert.False(b100Pages[6].ContinuesPreviousRun); // Page 20 cleared by bucket merge guard
                Assert.True(b100Pages[7].ContinuesPreviousRun);  // Page 21

                // Corrupt bucket 100's head to true so the full-steal guard is independently verified.
                b100Pages[0] = new BEpsilonBufferPageRef(10, 0, 500, 10, continuesPreviousRun: true);
                buckets.MarkDrainingToWatermark();
                var mergedItem = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(mergedItem);
                Assert.Equal(8, mergedItem!.Pages.Count);
                Assert.False(mergedItem.Pages[0].ContinuesPreviousRun); // Cleared by full-steal guard
                Assert.True(mergedItem.Pages[1].ContinuesPreviousRun);  // Page 11
                Assert.False(mergedItem.Pages[2].ContinuesPreviousRun); // Page 14
                Assert.True(mergedItem.Pages[3].ContinuesPreviousRun);  // Page 15
                Assert.False(mergedItem.Pages[4].ContinuesPreviousRun); // Page 12
                Assert.True(mergedItem.Pages[5].ContinuesPreviousRun);  // Page 13
                Assert.False(mergedItem.Pages[6].ContinuesPreviousRun); // Page 20
                Assert.True(mergedItem.Pages[7].ContinuesPreviousRun);  // Page 21
                buckets.ReleaseInFlightBytes(mergedItem.ByteSize, mergedItem);
                buckets.ResetForNextWatermark();

                // 3. Partial steal on height >= 2 bucket clears ContinuesPreviousRun on both stolen[0] and remaining nb.Pages[0].
                var l2Work = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 9001L, -1L, 0, 1) },
                    new List<long> { 9001L },
                    parentId: 1,
                    childHeight: 2,
                    totalRoutedBytes: 20_000,
                    l2Work,
                    out _);
                var l2Pages = new List<BEpsilonBufferPageRef>
                {
                    new(100, 0, 5000, 10, continuesPreviousRun: false),
                    new(101, 0, 5000, 10, continuesPreviousRun: true),
                    new(102, 0, 5000, 10, continuesPreviousRun: true),
                    new(103, 0, 5000, 10, continuesPreviousRun: true)
                };
                buckets.CommitSpilledPages(l2Work, new[] { l2Pages }, new long[] { 0 }, new[] { 20_000L }, false);
                // Corrupt head to true so partial steal's stolen[0] clear guard is independently verified.
                var l2BucketPages = GetBucketPagesContaining(buckets, 100L);
                l2BucketPages[0] = new BEpsilonBufferPageRef(100, 0, 5000, 10, continuesPreviousRun: true);
                buckets.MarkDrainingToWatermark();
                var part1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(part1);
                Assert.True(part1!.Pages.Count < 4, $"Expected partial steal (<4 pages), got {part1.Pages.Count}.");
                Assert.False(part1.Pages[0].ContinuesPreviousRun); // Cleared by partial-steal stolen[0] guard
                // Inspect remaining bucket head directly before taking part2 so remaining nb.Pages[0] clear guard is verified independently.
                Assert.NotEmpty(l2BucketPages);
                Assert.False(l2BucketPages[0].ContinuesPreviousRun); // Cleared by partial-steal remaining-head guard
                buckets.ReleaseInFlightBytes(part1.ByteSize, part1);

                var part2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(part2);
                Assert.False(part2!.Pages[0].ContinuesPreviousRun);
                for (int i = 1; i < part2.Pages.Count; i++)
                {
                    Assert.True(part2.Pages[i].ContinuesPreviousRun);
                }
                buckets.ReleaseInFlightBytes(part2.ByteSize, part2);
                buckets.ResetForNextWatermark();
            }
            finally
            {
                wb.Return();
            }

            ClearTempAllocations(stores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public void MeasureRunStreamingRequirements_MatchesBuildRunsFromPages_AndLookaheadFilterDefersHalfBudget()
        {
            const long kb = 1024L;
            const long mb = 1024L * 1024L;

            // Case 1: Empty & 1-page.
            BEpsilonTreeStage.MeasureRunStreamingRequirements(new List<BEpsilonBufferPageRef>(), out int rc0, out long ram0);
            Assert.Equal(0, rc0);
            Assert.Equal(0L, ram0);

            var single = new List<BEpsilonBufferPageRef> { new(1, 0, 60 * kb, 100) };
            BEpsilonTreeStage.MeasureRunStreamingRequirements(single, out int rc1, out long ram1);
            Assert.Equal(1, rc1);
            Assert.Equal(0L, ram1);

            // Case 2: All 1-page runs -> streamingRamBytes == 0.
            var onePageRuns = Enumerable.Range(0, 20).Select(i => new BEpsilonBufferPageRef(i, 0, 60 * kb, 100, continuesPreviousRun: false)).ToList();
            BEpsilonTreeStage.MeasureRunStreamingRequirements(onePageRuns, out int rcOne, out long ramOne);
            var builtOne = BEpsilonTreeStage.BuildRunsFromPages(onePageRuns, out _, out _, out int multiOne, out long builtRamOne);
            Assert.Equal(20, rcOne);
            Assert.Equal(20, builtOne.Count);
            Assert.Equal(0, multiOne);
            Assert.Equal(0L, ramOne);
            Assert.Equal(ramOne, builtRamOne);

            // Case 3: 4 multi-page runs (<= 8 -> batchCap = Clamp(16/4, 2, 8) = 4, maxLookahead = 16) with wide 200 KiB continuation pages.
            var fourRuns = new List<BEpsilonBufferPageRef>();
            for (int r = 0; r < 4; r++)
            {
                fourRuns.Add(new BEpsilonBufferPageRef(r * 10, 0, 60 * kb, 50, continuesPreviousRun: false));
                for (int p = 1; p < 6; p++)
                {
                    fourRuns.Add(new BEpsilonBufferPageRef(r * 10 + p, 0, 200 * kb, 50, continuesPreviousRun: true));
                }
            }
            BEpsilonTreeStage.MeasureRunStreamingRequirements(fourRuns, out int rc4, out long ram4);
            var built4 = BEpsilonTreeStage.BuildRunsFromPages(fourRuns, out var max4, out var tot4, out int multi4, out long builtRam4);
            Assert.Equal(4, rc4);
            Assert.Equal(4, built4.Count);
            Assert.Equal(4, multi4);
            Assert.Equal(ram4, builtRam4);
            long est200 = BEpsilonTreeStage.EstimatePageNativeBytes(200 * kb);
            Assert.Equal(4 * est200 + 16 * est200, ram4);
            Assert.All(max4, m => Assert.Equal(200 * kb, m));
            Assert.All(tot4, t => Assert.Equal(60 * kb + 5 * 200 * kb, t));

            // Case 4: 20 multi-page runs (> 8 -> maxLookahead = min(64, 20) = 20) with tiny 4 KiB pages honoring MinEstimatedDirectPageBytes (16 KiB).
            var twentyRuns = new List<BEpsilonBufferPageRef>();
            for (int r = 0; r < 20; r++)
            {
                twentyRuns.Add(new BEpsilonBufferPageRef(r * 10, 0, 4 * kb, 10, continuesPreviousRun: false));
                for (int p = 1; p < 5; p++)
                {
                    twentyRuns.Add(new BEpsilonBufferPageRef(r * 10 + p, 0, 4 * kb, 10, continuesPreviousRun: true));
                }
            }
            BEpsilonTreeStage.MeasureRunStreamingRequirements(twentyRuns, out int rc20, out long ram20);
            var built20 = BEpsilonTreeStage.BuildRunsFromPages(twentyRuns, out _, out _, out int multi20, out long builtRam20);
            Assert.Equal(20, rc20);
            Assert.Equal(20, built20.Count);
            Assert.Equal(20, multi20);
            Assert.Equal(ram20, builtRam20);
            // 20 active runs + min(64, 20) = 20 wave lookahead pages = 40 * 16 KiB floor.
            Assert.Equal(40 * BEpsilonTreeStage.MinEstimatedDirectPageBytes, ram20);

            // Case 4b: 12 runs of 4x60 KiB pages cap lookahead at 12 (streaming < direct), while 20 runs of 2x60 KiB let direct-with-lease win.
            var twelveRuns = new List<BEpsilonBufferPageRef>();
            for (int r = 0; r < 12; r++)
            {
                twelveRuns.Add(new BEpsilonBufferPageRef(r * 10, 0, 60 * kb, 50, continuesPreviousRun: false));
                for (int p = 1; p < 4; p++)
                {
                    twelveRuns.Add(new BEpsilonBufferPageRef(r * 10 + p, 0, 60 * kb, 50, continuesPreviousRun: true));
                }
            }
            BEpsilonTreeStage.MeasureRunStreamingRequirements(twelveRuns, out int rc12, out long ram12);
            Assert.Equal(12, rc12);
            Assert.Equal(24 * BEpsilonTreeStage.EstimatePageNativeBytes(60 * kb), ram12);
            Assert.True(ram12 < 48 * 60 * kb);

            // Case 5: LookaheadFilter accepts run-aware bucket whose raw byteSize > 128 MiB when streamingRamBytes fits,
            // uses min(direct, streaming) when pageCount <= MaxDirectMergePages, and defers hybrid lookahead when releasing current more than doubles hybridAvailableNowBytes.
            var runFilter = new BEpsilonLookaheadFilter(
                rejectInternalCascades: true,
                checkMergeBudget: true,
                baseDirectBytes: 2 * mb,
                minEstimatedDirectPageBytes: 16 * kb,
                maxDirectMergePages: BEpsilonTreeStage.ProductionMaxMergeRamPages,
                maxDirectMergeBytes: 128 * mb,
                minHybridPages: 34,
                availableNowBytes: 20 * mb,
                availableAfterCurrentBytes: 60 * mb,
                hybridAvailableNowBytes: 10 * mb,
                hybridAvailableAfterCurrentBytes: 25 * mb);
            // Raw byteSize is 300 MiB (> 128 MiB), but streamingRamBytes is 18 MiB (extra = 16 MiB <= availableNow 20 MiB) -> accept!
            Assert.True(runFilter.CanAccept(1, pageCount: 5000, byteSize: 300 * mb, runCount: 100, streamingRamBytes: 18 * mb));
            // Small multi-page bucket where direct (18 MiB) <= streaming (25 MiB) -> accepts using direct cost (extra = 16 MiB <= 20 MiB)!
            Assert.True(runFilter.CanAccept(1, pageCount: 300, byteSize: 18 * mb, runCount: 150, streamingRamBytes: 25 * mb));
            // streamingRamBytes is 40 MiB (extra = 38 MiB > availableNow 20 MiB, <= availableAfterCurrent 60 MiB) -> defer!
            Assert.False(runFilter.CanAccept(1, pageCount: 5000, byteSize: 300 * mb, runCount: 100, streamingRamBytes: 40 * mb));
            // Exceeds MaxDirectMergeBytes (200 MiB > 128 MiB): hybridAvailNow (10 MiB) < hybridAvailAfter - hybridAvailNow (15 MiB) -> defer!
            Assert.False(runFilter.CanAccept(1, pageCount: 5000, byteSize: 300 * mb, runCount: 5000, streamingRamBytes: 200 * mb));

            // Case 6: Allocation-free scan on a 4096-page all-1-page-run bucket allocates 0 managed bytes.
            var largeOnePageBucket = Enumerable.Range(0, 4096).Select(i => new BEpsilonBufferPageRef(i, 0, 60 * kb, 100, continuesPreviousRun: false)).ToList();
            BEpsilonTreeStage.MeasureRunStreamingRequirements(largeOnePageBucket, out _, out _); // Warm up JIT.
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            BEpsilonTreeStage.MeasureRunStreamingRequirements(largeOnePageBucket, out int rc4096, out long ram4096);
            long allocAfter = GC.GetAllocatedBytesForCurrentThread();
            Assert.Equal(4096, rc4096);
            Assert.Equal(0L, ram4096);
            Assert.Equal(0L, allocAfter - allocBefore);
        }

        [Fact]
        public async Task SharedWavePrefetch_Int64StringAndNullKeys_EmptyPagesAndUrgentCursorProgress_ProduceExactSortedOutput()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "wave_prefetch_types");
            var client = env.StateManager.GetOrCreateClient("wp");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // Part A: 72 multi-page Int64 runs (> WavePrefetchMaxBufferedPages=64 to trigger urgent-cursor progress),
            // including empty intermediate pages, duplicate keys across runs, and canceling tombstones.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                const int runCount = 72;
                var runs = new List<List<BEpsilonBufferPageRef>>(runCount);
                var expectedMap = new Dictionary<(long? Key, string Val), int>();
                for (int r = 0; r < runCount; r++)
                {
                    byte si = (byte)(r & 1);
                    var run = new List<BEpsilonBufferPageRef>(4);
                    // Put an empty page in the middle of every 5th run.
                    long baseKey = r % 3 == 0 ? 10L : 100L + r;
                    var p0 = new List<(long? Key, string Val, int Weight)>
                    {
                        // Null sorts before Int64 in DataValueComparer.
                        (r % 12 == 0 ? null : baseKey, $"p0_{r % 6}", 1),
                        (baseKey + 1, $"p0b_{r}", 1)
                    };
                    run.Add(StoreIntStringPage(stores[si], si, p0, env.Allocator));
                    if (r % 5 == 0)
                    {
                        run.Add(StoreIntStringPage(stores[si], si, Array.Empty<(long?, string, int)>(), env.Allocator, continuesPreviousRun: true));
                    }
                    var p1 = new List<(long? Key, string Val, int Weight)>
                    {
                        (baseKey + 1000, $"p1_{r % 9}", r % 4 == 0 ? -1 : 1),
                        (baseKey + 1001, $"p1b_{r}", 1)
                    };
                    var p2 = new List<(long? Key, string Val, int Weight)>
                    {
                        (baseKey + 2000, $"p2_{r}", 1)
                    };
                    run.Add(StoreIntStringPage(stores[si], si, p1, env.Allocator, continuesPreviousRun: true));
                    run.Add(StoreIntStringPage(stores[si], si, p2, env.Allocator, continuesPreviousRun: true));
                    runs.Add(run);

                    foreach (var row in p0.Concat(p1).Concat(p2))
                    {
                        var key = (row.Key, row.Val);
                        expectedMap[key] = expectedMap.TryGetValue(key, out int w) ? w + row.Weight : row.Weight;
                    }
                }

                var expected = expectedMap
                    .Where(kv => kv.Value != 0)
                    .Select(kv => (kv.Key.Key, kv.Key.Val, kv.Value))
                    .OrderBy(x => x.Key.HasValue ? 1 : 0)
                    .ThenBy(x => x.Key ?? 0L)
                    .ThenBy(x => x.Val, StringComparer.Ordinal)
                    .ToList();

                var actual = new List<(long? Key, string Val, int Weight)>();
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(17, false, new[] { 0 }, CancellationToken.None);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.Chunk != null)
                        {
                            try { CollectIntStringRows(res.Chunk, actual); }
                            finally { res.Chunk.Return(); }
                        }
                    }
                }

                Assert.True(f0.BatchReadCallCount >= 2);
                Assert.True(f1.BatchReadCallCount >= 2);
                Assert.Equal(expected, actual);
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();
            }

            // Part B: 14 multi-page String + Null Key0 runs exercising LastKey0Fallback heap comparisons & cleanup.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                const int runCount = 14;
                var runs = new List<List<BEpsilonBufferPageRef>>(runCount);
                var expected = new List<(string? Key, string Val, int Weight)>();
                for (int r = 0; r < runCount; r++)
                {
                    byte si = (byte)(r & 1);
                    var run = new List<BEpsilonBufferPageRef>(3);
                    var p0 = r % 3 == 0
                        ? new (string?, string, int)[] { (null, $"n_{r:D2}", 1), ($"a_{r:D2}_0", $"v_{r:D2}_0", 1) }
                        : new (string?, string, int)[] { ($"a_{r:D2}_0", $"v_{r:D2}_0", 1), ($"b_{r:D2}_0", $"v_{r:D2}_0b", 1) };
                    var p1 = new (string?, string, int)[] { ($"m_{r:D2}_1", $"v_{r:D2}_1", 1) };
                    var p2 = new (string?, string, int)[] { ($"z_{r:D2}_2", $"v_{r:D2}_2", 1) };
                    run.Add(StoreStringKeyPage(stores[si], si, p0, env.Allocator));
                    run.Add(StoreStringKeyPage(stores[si], si, p1, env.Allocator, continuesPreviousRun: true));
                    run.Add(StoreStringKeyPage(stores[si], si, p2, env.Allocator, continuesPreviousRun: true));
                    runs.Add(run);
                    expected.AddRange(p0);
                    expected.AddRange(p1);
                    expected.AddRange(p2);
                }
                expected = expected
                    .OrderBy(x => x.Key == null ? 0 : 1)
                    .ThenBy(x => x.Key, StringComparer.Ordinal)
                    .ThenBy(x => x.Val, StringComparer.Ordinal)
                    .ToList();

                var actual = new List<(string? Key, string Val, int Weight)>();
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(5, false, new[] { 0 }, CancellationToken.None);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.Chunk != null)
                        {
                            try { CollectStringKeyRows(res.Chunk, actual); }
                            finally { res.Chunk.Return(); }
                        }
                    }
                }

                Assert.True(f0.BatchReadCallCount >= 2);
                Assert.True(f1.BatchReadCallCount >= 2);
                Assert.Equal(expected, actual);
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();
            }

            // Part C: Empty initial pages, all-empty continuation pages, and all-empty runs under SharedWavePrefetch.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var emptyRows = Array.Empty<(long? Key, string Val, int Weight)>();
                var runs = new List<List<BEpsilonBufferPageRef>>(12);
                var expected = new List<(long? Key, string Val, int Weight)>();
                for (int r = 0; r < 12; r++)
                {
                    byte si = (byte)(r & 1);
                    var run = new List<BEpsilonBufferPageRef>(3);
                    if (r < 2)
                    {
                        // Empty initial page followed by non-empty continuations.
                        var p1 = new (long?, string, int)[] { (10L + r, $"ei_p1_{r}", 1) };
                        var p2 = new (long?, string, int)[] { (100L + r, $"ei_p2_{r}", 1) };
                        run.Add(StoreIntStringPage(stores[si], si, emptyRows, env.Allocator));
                        run.Add(StoreIntStringPage(stores[si], si, p1, env.Allocator, continuesPreviousRun: true));
                        run.Add(StoreIntStringPage(stores[si], si, p2, env.Allocator, continuesPreviousRun: true));
                        expected.AddRange(p1);
                        expected.AddRange(p2);
                    }
                    else if (r < 4)
                    {
                        // Non-empty initial page followed by all-empty continuations.
                        var p0 = new (long?, string, int)[] { (20L + r, $"ec_p0_{r}", 1) };
                        run.Add(StoreIntStringPage(stores[si], si, p0, env.Allocator));
                        run.Add(StoreIntStringPage(stores[si], si, emptyRows, env.Allocator, continuesPreviousRun: true));
                        run.Add(StoreIntStringPage(stores[si], si, emptyRows, env.Allocator, continuesPreviousRun: true));
                        expected.AddRange(p0);
                    }
                    else if (r < 6)
                    {
                        // Entirely empty run across all 3 pages.
                        run.Add(StoreIntStringPage(stores[si], si, emptyRows, env.Allocator));
                        run.Add(StoreIntStringPage(stores[si], si, emptyRows, env.Allocator, continuesPreviousRun: true));
                        run.Add(StoreIntStringPage(stores[si], si, emptyRows, env.Allocator, continuesPreviousRun: true));
                    }
                    else
                    {
                        var p0 = new (long?, string, int)[] { (30L + r, $"n_p0_{r}", 1) };
                        var p1 = new (long?, string, int)[] { (200L + r, $"n_p1_{r}", 1) };
                        run.Add(StoreIntStringPage(stores[si], si, p0, env.Allocator));
                        run.Add(StoreIntStringPage(stores[si], si, p1, env.Allocator, continuesPreviousRun: true));
                        expected.AddRange(p0);
                        expected.AddRange(p1);
                    }
                    runs.Add(run);
                }
                expected.Sort((a, b) => a.Key!.Value.CompareTo(b.Key!.Value));

                var actual = new List<(long? Key, string Val, int Weight)>();
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(8, false, new[] { 0 }, CancellationToken.None);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.Chunk != null)
                        {
                            try { CollectIntStringRows(res.Chunk, actual); }
                            finally { res.Chunk.Return(); }
                        }
                    }
                }

                Assert.Equal(expected, actual);
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();
            }

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task SharedWavePrefetch_FaultCancellationAndSchedulerRejection_CleanUpAllPagesWithZeroLeaks()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "wave_faults");
            var client = env.StateManager.GetOrCreateClient("wf");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // Case A: Partial batch read fault during wave prefetch frees unread entries and disposes loaded peers.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                int batchCalls0 = 0;
                f0.OnBatchRead = async (pageIds, results, ct) =>
                {
                    int call = Interlocked.Increment(ref batchCalls0);
                    if (call == 2)
                    {
                        // Load first page successfully, then fault before remaining pages are loaded.
                        results[0] = await realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(pageIds.Span[0]).ConfigureAwait(false);
                        throw new IOException("injected wave batch fault");
                    }
                    await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(pageIds, results, ct).ConfigureAwait(false);
                };

                var runs = new List<List<BEpsilonBufferPageRef>>(10);
                var waveP1Ids = new HashSet<long>();
                for (int r = 0; r < 10; r++)
                {
                    byte si = (byte)(r & 1);
                    var p0 = StoreIntStringPage(stores[si], si, new[] { ((long?)r, $"r{r}_p0", 1) }, env.Allocator);
                    var p1 = StoreIntStringPage(stores[si], si, new[] { ((long?)(100 + r), $"r{r}_p1", 1) }, env.Allocator, continuesPreviousRun: true);
                    var p2 = StoreIntStringPage(stores[si], si, new[] { ((long?)(200 + r), $"r{r}_p2", 1) }, env.Allocator, continuesPreviousRun: true);
                    waveP1Ids.Add(p1.PageId);
                    runs.Add(new List<BEpsilonBufferPageRef> { p0, p1, p2 });
                }

                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
                {
                    await Assert.ThrowsAsync<IOException>(async () =>
                    {
                        while (true)
                        {
                            var res = await merger.ReadNextChunkAsync(16, false, new[] { 0 }, CancellationToken.None);
                            if (res.Chunk == null && res.CanceledRows == 0) break;
                            res.Chunk?.Return();
                        }
                    });
                }
                // Non-faulting pages (p0 and unread p2) must be released strictly once; faulting wave p1 pages may receive
                // an idempotent FreeBufferPageDirect after partial batch disposal, and zero pages may remain live in staging.
                f0.AssertAllStoredPagesReleasedExactlyOnce(allowIdempotentRetryOnPageIds: waveP1Ids);
                f1.AssertAllStoredPagesReleasedExactlyOnce(allowIdempotentRetryOnPageIds: waveP1Ids);
                foreach (long id in f0.StoredPageIds.Keys)
                {
                    await Assert.ThrowsAnyAsync<Exception>(() => realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(id).AsTask());
                }
                foreach (long id in f1.StoredPageIds.Keys)
                {
                    await Assert.ThrowsAnyAsync<Exception>(() => realStores[1].Staging.ReadAndFreeBufferPageDirectAsync(id).AsTask());
                }
            }

            // Case B: Cancellation while wave InFlightTask is pending keeps ownership in state until DisposeAsync completes it.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var waveStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int batchCalls0 = 0;
                f0.OnBatchRead = async (pageIds, results, ct) =>
                {
                    int call = Interlocked.Increment(ref batchCalls0);
                    if (call == 2)
                    {
                        waveStarted.TrySetResult();
                        await releaseWave.Task.ConfigureAwait(false);
                    }
                    await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(pageIds, results, ct).ConfigureAwait(false);
                };

                var runs = new List<List<BEpsilonBufferPageRef>>(10);
                for (int r = 0; r < 10; r++)
                {
                    byte si = (byte)(r & 1);
                    runs.Add(new List<BEpsilonBufferPageRef>
                    {
                        StoreIntStringPage(stores[si], si, new[] { ((long?)r, $"r{r}_p0", 1) }, env.Allocator),
                        StoreIntStringPage(stores[si], si, new[] { ((long?)(100 + r), $"r{r}_p1", 1) }, env.Allocator, continuesPreviousRun: true)
                    });
                }

                using var cts = new CancellationTokenSource();
                var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None);
                try
                {
                    await waveStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    // Start the read before canceling so HarvestWaveInFlightAsync blocks on WaitAsync(ct).
                    var readTask = merger.ReadNextChunkAsync(16, false, new[] { 0 }, cts.Token).AsTask();
                    Assert.False(readTask.IsCompleted);
                    cts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    {
                        var res = await readTask.WaitAsync(TimeSpan.FromSeconds(10));
                        res.Chunk?.Return();
                    });
                }
                finally
                {
                    var disposeTask = merger.DisposeAsync().AsTask();
                    // DisposeAsync must wait for the still-owned in-flight wave before completing.
                    Assert.False(disposeTask.IsCompleted);
                    releaseWave.TrySetResult();
                    await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));
                }
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();
            }

            // Case C: Scheduler rejects follow-up wave prefetch -> heap & ownership remain consistent and DisposeAsync frees everything.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                var scheduler = new RejectAfterNTaskScheduler(allowCount: 1);
                var runs = new List<List<BEpsilonBufferPageRef>>(10);
                for (int r = 0; r < 10; r++)
                {
                    byte si = (byte)(r & 1);
                    runs.Add(new List<BEpsilonBufferPageRef>
                    {
                        StoreIntStringPage(stores[si], si, new[] { ((long?)r, $"r{r}_p0", 1) }, env.Allocator),
                        StoreIntStringPage(stores[si], si, new[] { ((long?)(100 + r), $"r{r}_p1", 1) }, env.Allocator, continuesPreviousRun: true),
                        StoreIntStringPage(stores[si], si, new[] { ((long?)(200 + r), $"r{r}_p2", 1) }, env.Allocator, continuesPreviousRun: true)
                    });
                }

                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None, scheduler))
                {
                    var ex = await Assert.ThrowsAsync<TaskSchedulerException>(async () =>
                    {
                        while (true)
                        {
                            var res = await merger.ReadNextChunkAsync(16, false, new[] { 0 }, CancellationToken.None);
                            if (res.Chunk == null && res.CanceledRows == 0) break;
                            res.Chunk?.Return();
                        }
                    });
                    Assert.IsType<InvalidOperationException>(ex.InnerException);
                }
                Assert.True(scheduler.CallCount >= 2);
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();
            }

            // Case D: Scheduler rejects initial wave prefetch (allowCount = 0) during CreateStreamingAsync -> exact-once cleanup.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                var scheduler = new RejectAfterNTaskScheduler(allowCount: 0);
                var runs = new List<List<BEpsilonBufferPageRef>>(10);
                for (int r = 0; r < 10; r++)
                {
                    byte si = (byte)(r & 1);
                    runs.Add(new List<BEpsilonBufferPageRef>
                    {
                        StoreIntStringPage(stores[si], si, new[] { ((long?)r, $"r{r}_p0", 1) }, env.Allocator),
                        StoreIntStringPage(stores[si], si, new[] { ((long?)(100 + r), $"r{r}_p1", 1) }, env.Allocator, continuesPreviousRun: true)
                    });
                }

                var ex = await Assert.ThrowsAsync<TaskSchedulerException>(async () =>
                {
                    await using var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                        runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None, scheduler);
                });
                Assert.IsType<InvalidOperationException>(ex.InnerException);
                Assert.Equal(1, scheduler.CallCount);
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();
            }

            // Case E: Synchronous Dispose() while wave InFlightTask is pending awaits wave cleanup with exact-once release.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var waveStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int batchCalls0 = 0;
                f0.OnBatchRead = async (pageIds, results, ct) =>
                {
                    int call = Interlocked.Increment(ref batchCalls0);
                    if (call == 2)
                    {
                        waveStarted.TrySetResult();
                        await releaseWave.Task.ConfigureAwait(false);
                    }
                    await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(pageIds, results, ct).ConfigureAwait(false);
                };

                var runs = new List<List<BEpsilonBufferPageRef>>(10);
                for (int r = 0; r < 10; r++)
                {
                    byte si = (byte)(r & 1);
                    runs.Add(new List<BEpsilonBufferPageRef>
                    {
                        StoreIntStringPage(stores[si], si, new[] { ((long?)r, $"s{r}_p0", 1) }, env.Allocator),
                        StoreIntStringPage(stores[si], si, new[] { ((long?)(100 + r), $"s{r}_p1", 1) }, env.Allocator, continuesPreviousRun: true),
                        StoreIntStringPage(stores[si], si, new[] { ((long?)(200 + r), $"s{r}_p2", 1) }, env.Allocator, continuesPreviousRun: true)
                    });
                }

                var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None);
                await waveStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
                var syncDisposeTask = Task.Run(() => merger.Dispose());
                Assert.False(syncDisposeTask.IsCompleted);
                releaseWave.TrySetResult();
                await syncDisposeTask.WaitAsync(TimeSpan.FromSeconds(10));
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();
            }

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingFastPullPath_CrossPageSameCursorDuplicates_ZeroWeightCancel_AndEpochWrap()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "fast_pull_epoch");
            var client = env.StateManager.GetOrCreateClient("fpe");
            var stores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // Run 0 exercises: (5L, keep_prior_pick) + (10L, k10) on Page A where Page A has a prior pick AND retires on zero-weight
            // cancel against Page B (testing winHadPriorPicks && winPageRetired retention!), plus key 20 spanning Page C -> D.
            var run0 = new List<BEpsilonBufferPageRef>
            {
                StoreIntStringPage(stores[0], 0, new (long?, string, int)[] { (5L, "keep_prior_pick", 1), (10L, "k10", 1), (10L, "k10", 1) }, env.Allocator),
                StoreIntStringPage(stores[0], 0, new (long?, string, int)[] { (10L, "k10", -2) }, env.Allocator, continuesPreviousRun: true),
                StoreIntStringPage(stores[0], 0, new (long?, string, int)[] { (15L, "k15", 1), (20L, "k20", 1), (20L, "k20", 2) }, env.Allocator, continuesPreviousRun: true),
                StoreIntStringPage(stores[0], 0, new (long?, string, int)[] { (20L, "k20", 3), (30L, "k30", 1), (31L, "k31", 1), (32L, "k32", 1) }, env.Allocator, continuesPreviousRun: true)
            };
            var run1 = new List<BEpsilonBufferPageRef>
            {
                StoreIntStringPage(stores[1], 1, new (long?, string, int)[] { (15L, "k15", -1), (25L, "k25", 1), (26L, "k26", 1), (27L, "k27", 1) }, env.Allocator),
                StoreIntStringPage(stores[1], 1, new (long?, string, int)[] { (31L, "k31", -1), (40L, "k40", 1), (41L, "k41", 1) }, env.Allocator, continuesPreviousRun: true)
            };

            var actual = new List<(long? Key, string Val, int Weight)>();
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
            {
                // Set _chunkEpoch after Chunk 1 (which retires pages) so Chunks 2 and 3 take the zero-retirement fast path,
                // proving Chunk 3's int.MaxValue -> 1 wraparound runs the cursor epoch reset loop independently of page rebuild.
                var epochField = typeof(BEpsilonPageMerger).GetField("_chunkEpoch", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var cursorsField = typeof(BEpsilonPageMerger).GetField("_cursors", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var lastPickEpochField = cursorsField.FieldType.GetElementType()!.GetField("LastPickChunkEpoch", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!;

                // Chunk 1 (targetRows=2): picks (5L, keep_prior_pick) from run0 p0, cancels (10L) across p0->p1 with winHadPriorPicks && winPageRetired,
                // cancels (15L), and picks (20L) across run0 p2->p3 (retiring run0 p0, p1, p2).
                var c1 = await merger.ReadNextChunkAsync(targetRows: 2, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                Assert.NotNull(c1.Chunk);
                try { CollectIntStringRows(c1.Chunk!, actual); }
                finally { c1.Chunk!.Return(); }

                // Now run1 p0 has (25L, 26L, 27L) with zero page retirements across Chunks 2 and 3.
                epochField.SetValue(merger, int.MaxValue - 2);

                // Chunk 2 (targetRows=1): picks (25L) from run1 p0 without retiring any page; fast return keeps LastPickChunkEpoch = int.MaxValue - 2.
                var c2 = await merger.ReadNextChunkAsync(targetRows: 1, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                Assert.NotNull(c2.Chunk);
                try { CollectIntStringRows(c2.Chunk!, actual); }
                finally { c2.Chunk!.Return(); }
                Assert.Equal(int.MaxValue - 1, (int)epochField.GetValue(merger)!);
                var cursorsArrBeforeWrap = (Array)cursorsField.GetValue(merger)!;
                Assert.Equal(int.MaxValue - 2, (int)lastPickEpochField.GetValue(cursorsArrBeforeWrap.GetValue(1)!)!);

                // Chunk 3 (targetRows=1): picks (26L) from run1 p0 without retiring any page; _chunkEpoch wraps int.MaxValue -> 1 and resets all cursors to 0.
                var c3 = await merger.ReadNextChunkAsync(targetRows: 1, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                Assert.NotNull(c3.Chunk);
                try { CollectIntStringRows(c3.Chunk!, actual); }
                finally { c3.Chunk!.Return(); }
                Assert.Equal(1, (int)epochField.GetValue(merger)!);
                var cursorsArr = (Array)cursorsField.GetValue(merger)!;
                Assert.Equal(0, (int)lastPickEpochField.GetValue(cursorsArr.GetValue(0)!)!);
                Assert.Equal(0, (int)lastPickEpochField.GetValue(cursorsArr.GetValue(1)!)!);

                int chunks = 3;
                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(targetRows: 2, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                    if (res.Chunk == null && res.CanceledRows == 0)
                    {
                        break;
                    }
                    if (res.Chunk != null)
                    {
                        chunks++;
                        try { CollectIntStringRows(res.Chunk, actual); }
                        finally { res.Chunk.Return(); }
                    }
                }
                Assert.True(chunks >= 4);
                int finalEpoch = (int)epochField.GetValue(merger)!;
                Assert.True(finalEpoch >= 1 && finalEpoch < int.MaxValue);
            }

            var expected = new List<(long? Key, string Val, int Weight)>
            {
                (5L, "keep_prior_pick", 1),
                (20L, "k20", 6),
                (25L, "k25", 1),
                (26L, "k26", 1),
                (27L, "k27", 1),
                (30L, "k30", 1),
                (32L, "k32", 1),
                (40L, "k40", 1),
                (41L, "k41", 1)
            };
            Assert.Equal(expected, actual);

            ClearTempAllocations(stores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_RunAwareSinglePass_RunAwareLargestRunsHybrid_AndCompactRunsMultiPassCleanup()
        {
            const long kb = 1024L;
            const long mb = 1024L * 1024L;
            using var env = await TestEnv.CreateAsync(_rootDir, "prepare_run_aware");

            // Part A: Run-Aware Single-Pass Streaming Merge (12 multi-page runs = 60 pages > 32, streams directly with 0 Pass-1 I/O).
            {
                var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("ra_single"), 16 * mb);
                await using var stage = new BEpsilonTreeStage(
                    budgetClient, env.Allocator, new List<int> { 0 }, 2, "ra_s",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 256, l1FlushBytes: 2 * mb, globalMaxBufferedBytes: 64 * mb,
                    bufferPageTargetBytes: 60 * 1024, TaskScheduler.Default);

                var allPages = new List<BEpsilonBufferPageRef>();
                long totalBytes = 0;
                long totalRows = 0;
                var expected = new List<(long? Key, string Val, int Weight)>();
                string pad = new string('A', 600);
                for (int r = 0; r < 12; r++)
                {
                    var rows = Enumerable.Range(0, 350).Select(i => ((long)(i * 20 + r), $"{pad}_{r}_{i}", 1)).ToList();
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int)); }
                    finally { wb.Return(); }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    Assert.True(stolen!.Pages.Count >= 3, $"Expected multi-page run, got {stolen.Pages.Count} pages.");
                    allPages.AddRange(stolen.Pages);
                    totalBytes += stolen.ByteSize;
                    totalRows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                    expected.AddRange(rows.Select(x => ((long?)x.Item1, x.Item2, x.Item3)));
                }
                Assert.True(allPages.Count > BEpsilonTreeStage.MaxMergeRamPages);
                expected.Sort((a, b) => a.Key!.Value.CompareTo(b.Key!.Value));

                var item = new BEpsilonWorkItem(allPages, totalRows, totalBytes);
                stage.BucketsForTests.EnqueueDirectItem(item, isFinalWatermarkFlush: true);
                var stolenItem = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(stolenItem);

                var actual = new List<(long? Key, string Val, int Weight)>();
                await stage.DrainWorkItemDirectAsync(stolenItem!, (chunk, _) =>
                {
                    CollectIntStringRows(chunk, actual);
                    return Task.CompletedTask;
                }, env.Allocator, CancellationToken.None);

                Assert.Equal(1, stage.RunAwareStreamingMergeCountForTests);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
                Assert.Equal(expected, actual);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            // Part B: Run-Aware Largest-Runs-First Hybrid Pass-1 keeps the largest runs even when small runs appear first in the bucket.
            {
                const int pageTarget = 32 * 1024; // baseDirect = 1 MiB
                var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("ra_hybrid"), 1080 * kb);
                await using var stage = new BEpsilonTreeStage(
                    budgetClient, env.Allocator, new List<int> { 0 }, 2, "ra_h",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 256, l1FlushBytes: 2 * mb, globalMaxBufferedBytes: 64 * mb,
                    bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

                var allPages = new List<BEpsilonBufferPageRef>();
                long totalBytes = 0;
                long totalRows = 0;
                var expected = new List<(long? Key, string Val, int Weight)>();
                string bigPad = new string('B', 900);
                // Put 54 tiny 1-page runs FIRST and 20 large 4-page runs AFTER so streaming RAM exceeds base+budget (2.08 MiB),
                // and only largest-runs-first sorting keeps all 20 large runs while compacting solely the tiny runs (<= 2 Pass-1 pages).
                for (int r = 0; r < 74; r++)
                {
                    bool isLarge = r >= 54;
                    var rows = isLarge
                        ? Enumerable.Range(0, 120).Select(i => ((long)(i * 100 + r), $"{bigPad}_{r:D2}_{i:D3}", 1)).ToList()
                        : new List<(long, string, int)> { (r * 1000L + 50, $"small_{r:D2}", 1) };
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int)); }
                    finally { wb.Return(); }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    allPages.AddRange(stolen!.Pages);
                    totalBytes += stolen.ByteSize;
                    totalRows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                    expected.AddRange(rows.Select(x => ((long?)x.Item1, x.Item2, x.Item3)));
                }
                expected = expected
                    .OrderBy(a => a.Key!.Value)
                    .ThenBy(a => a.Val, StringComparer.Ordinal)
                    .ToList();

                var item = new BEpsilonWorkItem(allPages, totalRows, totalBytes);
                stage.BucketsForTests.EnqueueDirectItem(item, isFinalWatermarkFlush: true);
                var stolenItem = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(stolenItem);

                var actual = new List<(long? Key, string Val, int Weight)>();
                await stage.DrainWorkItemDirectAsync(stolenItem!, (chunk, _) =>
                {
                    CollectIntStringRows(chunk, actual);
                    return Task.CompletedTask;
                }, env.Allocator, CancellationToken.None);

                Assert.Equal(1, stage.HybridPass1CompactionCountForTests);
                Assert.True(stage.Pass1PagesWrittenForTests <= 2,
                    $"Expected largest-runs-first hybrid to compact only tiny runs (<= 2 Pass-1 pages), actual: {stage.Pass1PagesWrittenForTests}.");
                Assert.True(budgetClient.PeakInUseBytes > 0 && budgetClient.PeakInUseBytes <= budgetClient.MergeMemoryBudgetBytes);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                Assert.Equal(expected, actual);
                stage.ResetForNextWatermark();
            }

            // Part C: Multi-pass CompactRunsToSuperRunsAsync (including all-1-page slice branch) + mid-Pass-2 cancellation with exact-once release.
            {
                var rawClient = env.StateManager.GetOrCreateClient("ra_mp");
                var zeroBudget = new BudgetClient(rawClient, 0);
                await using var stage = new BEpsilonTreeStage(
                    zeroBudget, env.Allocator, new List<int> { 0 }, 2, "ra_mp",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 256, l1FlushBytes: 64 * kb, globalMaxBufferedBytes: 64 * mb,
                    bufferPageTargetBytes: 16 * 1024, TaskScheduler.Default);

                // 68 runs on 16 KiB pages (baseDirect=512 KiB, activeBatchBudget=420 KiB, each run 220 KiB -> take=2 per slice)
                // produces 34 super-runs (> 32) triggering multi-pass reduction; runs 0..1 are 1-page to hit !anyMultiPageInSlice.
                var realStores = await OpenPairOfBufferStoresAsync(rawClient, "mp_buf", env.Allocator, pageSizeBytes: 16 * 1024);
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var inputRuns = new List<List<BEpsilonBufferPageRef>>(68);
                var inputMaxBytes = new long[68];
                var expected = new List<(long? Key, string Val, int Weight)>();
                for (int r = 0; r < 68; r++)
                {
                    byte si = (byte)(r & 1);
                    var run = new List<BEpsilonBufferPageRef>();
                    var p0 = StoreIntStringPage(stores[si], si, new[] { ((long?)(r * 10), $"mp_{r}_0", 1) }, env.Allocator);
                    var p0Big = new BEpsilonBufferPageRef(p0.PageId, p0.StoreIdx, byteSize: 220 * kb, rowCount: 1, continuesPreviousRun: false);
                    run.Add(p0Big);
                    expected.Add((r * 10L, $"mp_{r}_0", 1));
                    if (r >= 2 && r % 2 == 0)
                    {
                        var p1 = StoreIntStringPage(stores[si], si, new[] { ((long?)(r * 10 + 1), $"mp_{r}_1", 1) }, env.Allocator, continuesPreviousRun: true);
                        run.Add(new BEpsilonBufferPageRef(p1.PageId, p1.StoreIdx, byteSize: 220 * kb, rowCount: 1, continuesPreviousRun: true));
                        expected.Add((r * 10L + 1, $"mp_{r}_1", 1));
                    }
                    inputRuns.Add(run);
                    inputMaxBytes[r] = 220 * kb;
                }
                expected.Sort((a, b) => a.Key!.Value.CompareTo(b.Key!.Value));

                var compactMethod = typeof(BEpsilonTreeStage).GetMethod("CompactRunsToSuperRunsAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var task = (Task<(List<List<BEpsilonBufferPageRef>> Runs, long Canceled)>)compactMethod.Invoke(
                    stage, new object[] { stores, inputRuns, inputMaxBytes, 256, env.Allocator, CancellationToken.None, 0L })!;
                var (superRuns, _) = await task;
                Assert.True(superRuns.Count <= BEpsilonTreeStage.MaxMergeRamPages, $"Expected <= 32 super-runs after multi-pass reduction, got {superRuns.Count}.");

                var actual = new List<(long? Key, string Val, int Weight)>();
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    superRuns, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(64, false, new[] { 0 }, CancellationToken.None);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.Chunk != null)
                        {
                            try { CollectIntStringRows(res.Chunk, actual); }
                            finally { res.Chunk.Return(); }
                        }
                    }
                }
                Assert.Equal(expected, actual);
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();

                // Cancel on Pass 2 slice 2 of 3 so BOTH nextRuns (completed slice 1 output) AND unconsumed runs[rIdx..] (slice 3) must be freed.
                // Each Pass-1 slice merges 2 runs (4 rows x 3 KiB = ~12 KiB < 16 KiB target) into a single-page super-run, so Pass-2 slice 1
                // has zero continuation wave reads and Pass-2 batch read #2 is guaranteed to be slice 2's initial load after nextRuns.Add(outRun).
                var f0c = new FaultingStagingTree(realStores[0]);
                var f1c = new FaultingStagingTree(realStores[1]);
                var cancelStores = new[] { WrapWriter(realStores[0], f0c), WrapWriter(realStores[1], f1c) };
                using var cts = new CancellationTokenSource();
                var inputIds = new HashSet<long>();
                string pass2Payload = new string('P', 3 * 1024);

                var cancelRuns = new List<List<BEpsilonBufferPageRef>>(90);
                var cancelMaxBytes = new long[90];
                for (int r = 0; r < 90; r++)
                {
                    byte si = (byte)(r & 1);
                    var p0 = StoreIntStringPage(cancelStores[si], si, new[] { ((long?)(r * 10), $"c_{r}_0_{pass2Payload}", 1) }, env.Allocator);
                    var p1 = StoreIntStringPage(cancelStores[si], si, new[] { ((long?)(r * 10 + 1), $"c_{r}_1_{pass2Payload}", 1) }, env.Allocator, continuesPreviousRun: true);
                    inputIds.Add(p0.PageId);
                    inputIds.Add(p1.PageId);
                    cancelRuns.Add(new List<BEpsilonBufferPageRef>
                    {
                        new(p0.PageId, p0.StoreIdx, 220 * kb, 1, false),
                        new(p1.PageId, p1.StoreIdx, 220 * kb, 1, true)
                    });
                    cancelMaxBytes[r] = 220 * kb;
                }

                int inPass2 = 0;
                int pass2StoredPages = 0;
                int canceledOnSlice2 = 0;
                Action<long> onStore = _ =>
                {
                    if (Volatile.Read(ref inPass2) != 0)
                    {
                        Interlocked.Increment(ref pass2StoredPages);
                    }
                };
                f0c.OnStore = onStore;
                f1c.OnStore = onStore;
                Func<MultiJoinTreeWriter, ReadOnlyMemory<long>, BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[], CancellationToken, ValueTask> handleBatch =
                    async (realWriter, pageIds, results, ct) =>
                    {
                        bool isPass2Read = !inputIds.Contains(pageIds.Span[0]);
                        if (isPass2Read)
                        {
                            Volatile.Write(ref inPass2, 1);
                            if (Volatile.Read(ref pass2StoredPages) > 0)
                            {
                                // Slice 1 already completed into nextRuns (single-page super-runs have no wave reads);
                                // throwing before reading on slice 2 leaves slice 3 unconsumed in runs[rIdx..] with zero partial batch reads.
                                Volatile.Write(ref canceledOnSlice2, 1);
                                cts.Cancel();
                                ct.ThrowIfCancellationRequested();
                            }
                        }
                        await realWriter.Staging.ReadAndFreeBufferPagesDirectBatchAsync(pageIds, results, ct).ConfigureAwait(false);
                    };
                f0c.OnBatchRead = (ids, res, ct) => handleBatch(realStores[0], ids, res, ct);
                f1c.OnBatchRead = (ids, res, ct) => handleBatch(realStores[1], ids, res, ct);

                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                {
                    var t = (Task<(List<List<BEpsilonBufferPageRef>> Runs, long Canceled)>)compactMethod.Invoke(
                        stage, new object[] { cancelStores, cancelRuns, cancelMaxBytes, 256, env.Allocator, cts.Token, 0L })!;
                    await t;
                });

                Assert.Equal(1, Volatile.Read(ref canceledOnSlice2));
                Assert.True(Volatile.Read(ref pass2StoredPages) > 0, "Expected Pass 2 slice 1 to write completed nextRuns before slice 2 canceled.");
                Assert.True(f0c.FreeCounts.Count > 0 && f1c.FreeCounts.Count > 0,
                    $"Expected explicit catch-block frees on both stores for nextRuns and unconsumed Pass 2 runs; got store0={f0c.FreeCounts.Count}, store1={f1c.FreeCounts.Count}.");
                // Assert complete exact-once release across ALL stored pages BEFORE ClearTempAllocations.
                f0c.AssertAllStoredPagesReleasedExactlyOnce();
                f1c.AssertAllStoredPagesReleasedExactlyOnce();

                ClearTempAllocations(realStores);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public void ColumnStoreSerializer_PreservesExistingTwoArgumentConstructor()
        {
            Assert.NotNull(typeof(ColumnStoreSerializer).GetConstructor(new[] { typeof(int), typeof(IMemoryAllocator) }));
        }

        [Fact]
        public async Task RunAwareSinglePass_SkewedContinuationPages_StaysWithinAdmittedMemoryBudget()
        {
            const long mb = 1024L * 1024L;
            const int pageTarget = 60 * 1024;
            const long budgetBytes = 20 * mb;
            const long baseBytes = BEpsilonTreeStage.MaxMergeRamPages * (long)pageTarget;
            using var env = await TestEnv.CreateAsync(_rootDir, "skewed_run_budget");
            var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("skewed_budget"), budgetBytes);
            await using var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "skewed_budget",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 32 * mb, l1FlushBytes: 64 * mb, globalMaxBufferedBytes: 192 * mb,
                bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

            var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var realStores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { env.Allocator })!;
            var realWriter = realStores[0];
            Assert.True(realWriter.Staging.SupportsBatchBufferPageRead);
            var wrapper = new FaultingStagingTree(realWriter);
            var wrappedWriter = WrapWriter(realWriter, wrapper);
            realStores[0] = wrappedWriter;

            var pages = new List<BEpsilonBufferPageRef>();
            string largePayload = new string('L', (int)mb);
            string smallPayload = new string('s', pageTarget);
            long totalBytes = 0;
            for (int r = 0; r < 16; r++)
            {
                for (int p = 0; p < 66; p++)
                {
                    var page = StoreIntStringPage(
                        wrappedWriter, 0,
                        new[] { ((long?)(p * 16 + r), p < 2 ? largePayload : smallPayload, 1) },
                        env.Allocator, continuesPreviousRun: p > 0);
                    pages.Add(page);
                    totalBytes += page.ByteSize;
                }
            }

            var waveLoaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int readCalls = 0;
            int initialWavePageCount = 0;
            long initialWaveSinglePageId = -1;
            wrapper.OnBatchRead = async (ids, results, ct) =>
            {
                await realWriter.Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, results, ct).ConfigureAwait(false);
                // Read #1 is the initial run[0] batch; read #2 is the initial wave (batch or single read).
                if (Interlocked.Increment(ref readCalls) == 2)
                {
                    Volatile.Write(ref initialWavePageCount, ids.Length);
                    waveLoaded.TrySetResult();
                    await releaseWave.Task.ConfigureAwait(false);
                }
            };
            wrapper.OnSingleRead = async id =>
            {
                var page = await realWriter.Staging.ReadAndFreeBufferPageDirectAsync(id).ConfigureAwait(false);
                if (Interlocked.Increment(ref readCalls) == 2)
                {
                    Volatile.Write(ref initialWavePageCount, 1);
                    Volatile.Write(ref initialWaveSinglePageId, id);
                    waveLoaded.TrySetResult();
                    await releaseWave.Task.ConfigureAwait(false);
                }
                return page;
            };

            var item = new BEpsilonWorkItem(pages, pages.Count, totalBytes);
            stage.BucketsForTests.EnqueueDirectItem(item, isFinalWatermarkFlush: true);
            var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
            Assert.NotNull(stolen);
            long beforeDrainBytes = env.OperatorMemory.GetAllocatedMemory();
            Task? drainTask = null;
            try
            {
                drainTask = stage.DrainWorkItemDirectAsync(stolen!, (_, _) => Task.CompletedTask, env.Allocator, CancellationToken.None);
                await waveLoaded.Task.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(1, stage.RunAwareStreamingMergeCountForTests);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
                Assert.Equal(1, wrapper.BatchReadCallCount);
                Assert.Equal(1, wrapper.SingleReadCallCount);
                Assert.Equal(1, Volatile.Read(ref initialWavePageCount));
                Assert.Equal(pages[1].PageId, Volatile.Read(ref initialWaveSinglePageId));
                Assert.InRange(budgetClient.MergeMemoryInUseBytes, 1L, budgetBytes);
                long admittedAllowance = baseBytes + budgetClient.MergeMemoryInUseBytes;
                long liveMergeBytes = env.OperatorMemory.GetAllocatedMemory() - beforeDrainBytes;
                Assert.True(liveMergeBytes <= admittedAllowance,
                    $"Admitted {budgetClient.MergeMemoryInUseBytes} lease bytes plus {baseBytes} base bytes, " +
                    $"but active pages and the gated initial wave hold {liveMergeBytes} native bytes " +
                    $"against an admitted allowance of {admittedAllowance}.");
            }
            finally
            {
                releaseWave.TrySetResult();
                if (drainTask != null)
                {
                    await drainTask;
                }
            }
            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            wrapper.AssertAllStoredPagesReleasedExactlyOnce();
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RunAwareCompaction_OrdinaryPages_ReservesEnoughMemoryForInitialWave()
        {
            const long mb = 1024L * 1024L;
            const int pageTarget = 60 * 1024;
            const long baseBytes = BEpsilonTreeStage.MaxMergeRamPages * (long)pageTarget;
            using var env = await TestEnv.CreateAsync(_rootDir, "compaction_wave_budget");
            var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("compaction_budget"), 0);
            await using var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "compaction_budget",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 32 * mb, l1FlushBytes: 64 * mb, globalMaxBufferedBytes: 192 * mb,
                bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

            var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var realStores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { env.Allocator })!;
            var realWriter = realStores[0];
            Assert.True(realWriter.Staging.SupportsBatchBufferPageRead);
            var pages = new List<BEpsilonBufferPageRef>();
            string payload = new string('p', pageTarget - 64);
            long totalBytes = 0;
            for (int r = 0; r < 40; r++)
            {
                for (int p = 0; p < 2; p++)
                {
                    var page = StoreIntStringPage(
                        realWriter, 0, new[] { ((long?)(p * 40 + r), payload, 1) },
                        env.Allocator, continuesPreviousRun: p > 0);
                    Assert.InRange(page.ByteSize, pageTarget * 9L / 10, pageTarget);
                    pages.Add(page);
                    totalBytes += page.ByteSize;
                }
            }

            var waveLoaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var wrapper = new FaultingStagingTree(realWriter);
            int batchReads = 0;
            wrapper.OnBatchRead = async (ids, results, ct) =>
            {
                await realWriter.Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, results, ct);
                if (Interlocked.Increment(ref batchReads) == 2)
                {
                    waveLoaded.TrySetResult();
                    await releaseWave.Task;
                }
            };
            realStores[0] = WrapWriter(realWriter, wrapper);

            stage.BucketsForTests.EnqueueDirectItem(new BEpsilonWorkItem(pages, pages.Count, totalBytes), isFinalWatermarkFlush: true);
            var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
            Assert.NotNull(stolen);
            long beforeDrainBytes = env.OperatorMemory.GetAllocatedMemory();
            Task? drainTask = null;
            try
            {
                drainTask = stage.DrainWorkItemDirectAsync(stolen!, (_, _) => Task.CompletedTask, env.Allocator, CancellationToken.None);
                await waveLoaded.Task.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(0, stage.RunAwareStreamingMergeCountForTests);
                Assert.True(stage.Pass1CompactionCountForTests > 0);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                long liveMergeBytes = env.OperatorMemory.GetAllocatedMemory() - beforeDrainBytes;
                Assert.True(liveMergeBytes <= baseBytes,
                    $"Compaction has {baseBytes} base bytes and no extra lease, " +
                    $"but active ordinary pages and the gated initial wave hold {liveMergeBytes} native bytes.");
            }
            finally
            {
                releaseWave.TrySetResult();
                if (drainTask != null)
                {
                    await drainTask;
                }
            }
            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EffectiveMinMultiLevelChildren_AndProductionTuningDefaults_MatchConfiguredThresholds()
        {
            const long mb = 1024L * 1024L;
            using var env = await TestEnv.CreateAsync(_rootDir, "tuning_defaults");
            var client = env.StateManager.GetOrCreateClient("td");

            // Sub-4 MiB root flush or sub-32 KiB page target stays at MinRootChildrenForMultiLevelBuffering (32).
            await using (var sSmallRoot = new BEpsilonTreeStage(client, env.Allocator, new List<int> { 0 }, 2, "s1", false, false, 2 * mb, 2 * mb, 0, 60 * 1024, TaskScheduler.Default))
            {
                Assert.Equal(32, sSmallRoot.EffectiveMinMultiLevelChildren);
            }
            await using (var sSmallPage = new BEpsilonTreeStage(client, env.Allocator, new List<int> { 0 }, 2, "s2", false, false, 32 * mb, 32 * mb, 0, 16 * 1024, TaskScheduler.Default))
            {
                Assert.Equal(32, sSmallPage.EffectiveMinMultiLevelChildren);
            }
            // Production scale: Clamp(rootFlushBytes / 180 KiB, 32, 512).
            await using (var s16 = new BEpsilonTreeStage(client, env.Allocator, new List<int> { 0 }, 2, "s3", false, false, 16 * mb, 32 * mb, 0, 60 * 1024, TaskScheduler.Default))
            {
                Assert.Equal((int)((16 * mb) / (180L * 1024)), s16.EffectiveMinMultiLevelChildren);
            }
            await using (var s32 = new BEpsilonTreeStage(client, env.Allocator, new List<int> { 0 }, 2, "s4", false, false, 32 * mb, 32 * mb, 0, 60 * 1024, TaskScheduler.Default))
            {
                Assert.Equal((int)((32 * mb) / (180L * 1024)), s32.EffectiveMinMultiLevelChildren);
            }
            await using (var sHuge = new BEpsilonTreeStage(client, env.Allocator, new List<int> { 0 }, 2, "s5", false, false, 128 * mb, 128 * mb, 0, 60 * 1024, TaskScheduler.Default))
            {
                Assert.Equal(512, sHuge.EffectiveMinMultiLevelChildren);
            }

            // Coordinator defaults: 32 MiB L1, 128 MiB MaxGroup, 60 KiB BufferPageBytes.
            var defaults = new StagedTreeDefaults();
            Assert.Equal(32L * mb, defaults.L1FlushBytes);
            Assert.Equal(128L * mb, defaults.MaxGroupFlushBytes);
            Assert.Equal(60 * 1024, defaults.BufferPageBytes);

            // BEpsilonTreeStage constants.
            Assert.Equal(4096, BEpsilonTreeStage.ProductionMaxMergeRamPages);
            Assert.Equal(32 * 1024, BEpsilonTreeStage.MinProductionDirectMergePageTargetBytes);

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public void MultiJoinSecondaryDefaults_PreserveDirectHeadroomForInternalCascadeCapping()
        {
            const long mb = 1024L * 1024L;
            var secType = typeof(MultiJoinSecondaryStage);
            long l1Flush = (long)secType.GetField("DefaultL1FlushBytes", BindingFlags.Static | BindingFlags.NonPublic)!.GetRawConstantValue()!;
            long maxGroup = (long)secType.GetField("DefaultMaxGroupFlushBytes", BindingFlags.Static | BindingFlags.NonPublic)!.GetRawConstantValue()!;
            long maxBuffered = (long)secType.GetField("DefaultMaxBufferedBytes", BindingFlags.Static | BindingFlags.NonPublic)!.GetRawConstantValue()!;
            int pageBytes = (int)secType.GetField("DefaultBufferPageTargetBytes", BindingFlags.Static | BindingFlags.NonPublic)!.GetRawConstantValue()!;

            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: l1Flush,
                globalMaxBufferedBytes: maxBuffered,
                bufferPageTargetBytes: pageBytes,
                maxGroupFlushBytes: maxGroup,
                mergeBudgetProvider: () => 256 * mb);

            long safeDirectL1 = buckets.GetSafeDirectL1Bytes();
            Assert.True(
                safeDirectL1 < BEpsilonTreeStage.ProductionMaxDirectMergeBytes,
                $"Expected secondary defaults (L1={l1Flush / mb} MiB, page={pageBytes / 1024} KiB) to keep safeDirectL1Bytes ({safeDirectL1 / mb} MiB) strictly below ProductionMaxDirectMergeBytes ({BEpsilonTreeStage.ProductionMaxDirectMergeBytes / mb} MiB) so hasDirectHeadroom stays enabled.");
        }

        [Fact]
        public void ProductionDefaults_PreserveDirectHeadroomAndCapFloor()
        {
            const long mb = 1024L * 1024L;
            const long gb = 1024L * mb;

            // Primary StagedTreeDefaults (32 MiB L1, 128 MiB MaxGroup, 60 KiB page): headroom stays enabled and dynamic cap floor is 6 GiB.
            var defaults = new StagedTreeDefaults();
            var primaryBuckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: defaults.L1FlushBytes,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: defaults.BufferPageBytes,
                maxGroupFlushBytes: defaults.MaxGroupFlushBytes,
                mergeBudgetProvider: () => 256 * mb);
            Assert.True(primaryBuckets.GetSafeDirectL1Bytes() < BEpsilonTreeStage.ProductionMaxDirectMergeBytes);
            Assert.Equal(6L * gb, primaryBuckets.EffectiveMaxBufferedBytes);

            // Secondary defaults (64 MiB L1, 128 MiB MaxGroup, 60 KiB page): safeDirectL1 is capped at 96 MiB (< 128 MiB).
            var secondaryBuckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 64 * mb,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 60 * 1024,
                maxGroupFlushBytes: 128 * mb,
                mergeBudgetProvider: () => 256 * mb);
            Assert.Equal(96 * mb, secondaryBuckets.GetSafeDirectL1Bytes());
            Assert.True(secondaryBuckets.GetSafeDirectL1Bytes() < BEpsilonTreeStage.ProductionMaxDirectMergeBytes);
        }

        [Fact]
        public async Task SharedWavePrefetch_ExhaustedSinglePageRun_DoesNotBlockOnUnrelatedInFlightWave()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "wave_no_block_run_end");
            var client = env.StateManager.GetOrCreateClient("wnb");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);
            var f0 = new FaultingStagingTree(realStores[0]);
            var stores = new[] { WrapWriter(realStores[0], f0), realStores[1] };

            var waveStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int batchCalls = 0;
            f0.OnBatchRead = async (pageIds, results, ct) =>
            {
                if (Interlocked.Increment(ref batchCalls) == 2)
                {
                    waveStarted.TrySetResult();
                    await releaseWave.Task.ConfigureAwait(false);
                }
                await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(pageIds, results, ct).ConfigureAwait(false);
            };

            // 9 two-page runs (keys 100..108, 200..208) + 1 single-page run S (keys 0..3) all on store 0.
            var runs = new List<List<BEpsilonBufferPageRef>>(10);
            var expected = new List<(long? Key, string Val, int Weight)>();
            for (int r = 0; r < 9; r++)
            {
                var p0 = new (long?, string, int)[] { (100L + r, $"r{r}_p0", 1) };
                var p1 = new (long?, string, int)[] { (200L + r, $"r{r}_p1", 1) };
                runs.Add(new List<BEpsilonBufferPageRef>
                {
                    StoreIntStringPage(stores[0], 0, p0, env.Allocator),
                    StoreIntStringPage(stores[0], 0, p1, env.Allocator, continuesPreviousRun: true)
                });
                expected.AddRange(p0);
                expected.AddRange(p1);
            }
            var singleRunRows = new (long?, string, int)[] { (0L, "s0", 1), (1L, "s1", 1), (2L, "s2", 1), (3L, "s3", 1) };
            runs.Add(new List<BEpsilonBufferPageRef> { StoreIntStringPage(stores[0], 0, singleRunRows, env.Allocator) });
            expected.AddRange(singleRunRows);
            expected.Sort((a, b) => a.Key!.Value.CompareTo(b.Key!.Value));

            var actual = new List<(long? Key, string Val, int Weight)>();
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
            {
                try
                {
                    await waveStarted.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    // Draining all 4 rows of single-page run S hits run end while the wave for the other 9 runs is gated; must complete synchronously.
                    var chunkTask = merger.ReadNextChunkAsync(4, false, new[] { 0 }, CancellationToken.None);
                    Assert.True(chunkTask.IsCompleted, "Single-page run end blocked on unrelated in-flight wave.");
                    var first = await chunkTask;
                    Assert.NotNull(first.Chunk);
                    try { CollectIntStringRows(first.Chunk!, actual); }
                    finally { first.Chunk!.Return(); }
                }
                finally
                {
                    releaseWave.TrySetResult();
                }

                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(16, false, new[] { 0 }, CancellationToken.None);
                    if (res.Chunk == null && res.CanceledRows == 0) break;
                    if (res.Chunk != null)
                    {
                        try { CollectIntStringRows(res.Chunk, actual); }
                        finally { res.Chunk.Return(); }
                    }
                }
            }

            Assert.Equal(expected, actual);
            f0.AssertAllStoredPagesReleasedExactlyOnce();
            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task SharedWavePrefetch_ReadyCountFull_UrgentOverrideAndRunStateGuard_MakesForwardProgress()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "wave_ready_full");
            var client = env.StateManager.GetOrCreateClient("wrf");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);
            var f0 = new FaultingStagingTree(realStores[0]);
            var stores = new[] { WrapWriter(realStores[0], f0), realStores[1] };

            // Layout: runs 0..31 (32 trigger runs, LastKey0 = 1..32), runs 32..96 (65 runs, LastKey0 = 100).
            // Wave 1 pops runs 0..31 (32); reading run 0 harvests Wave 1 (ReadyCount=32), immediately launches Wave 2 (32 runs from 32..96),
            // and consumes run 0 (ReadyCount=31). After Wave 2 completes, run 1 harvests Wave 2 (ReadyCount=62) and runs 2..31 drain ReadyCount
            // down to exactly 32, launching Wave 3 (32 more runs from 32..96). Exactly 1 run among 32..96 stays in the heap (RunState=1);
            // giving it col1="a_urgent" makes it exhaust first, harvesting Wave 3 to ReadyCount=32+32=64 (avail=0) and triggering avail<=0 override!
            const int totalRuns = 97;
            var lastKeys = new long[totalRuns];
            for (int r = 0; r < 32; r++) lastKeys[r] = 1 + r;
            for (int r = 32; r < totalRuns; r++) lastKeys[r] = 100;

            var simHeap = new int[totalRuns];
            int simCount = 0;
            void SimPush(int c)
            {
                int idx = simCount++;
                simHeap[idx] = c;
                while (idx > 0)
                {
                    int p = (idx - 1) >> 1;
                    if (lastKeys[simHeap[idx]] >= lastKeys[simHeap[p]]) break;
                    (simHeap[idx], simHeap[p]) = (simHeap[p], simHeap[idx]);
                    idx = p;
                }
            }
            int SimPop()
            {
                int top = simHeap[0];
                int last = --simCount;
                if (last > 0)
                {
                    simHeap[0] = simHeap[last];
                    int idx = 0;
                    int half = simCount >> 1;
                    while (idx < half)
                    {
                        int child = (idx << 1) + 1;
                        int right = child + 1;
                        if (right < simCount && lastKeys[simHeap[right]] < lastKeys[simHeap[child]]) child = right;
                        if (lastKeys[simHeap[idx]] <= lastKeys[simHeap[child]]) break;
                        (simHeap[idx], simHeap[child]) = (simHeap[child], simHeap[idx]);
                        idx = child;
                    }
                }
                return top;
            }
            for (int r = 0; r < totalRuns; r++) SimPush(r);
            for (int i = 0; i < 32; i++) SimPop(); // Wave 1 (runs 0..31)
            for (int i = 0; i < 32; i++) SimPop(); // Wave 2 (32 runs from 32..96)
            for (int i = 0; i < 32; i++) SimPop(); // Wave 3 (32 runs from 32..96)
            int urgentIdx = SimPop();
            Assert.InRange(urgentIdx, 32, totalRuns - 1);

            var runs = new List<List<BEpsilonBufferPageRef>>(totalRuns);
            var expected = new List<(long? Key, string Val, int Weight)>();
            for (int r = 0; r < 32; r++)
            {
                var p0 = new (long?, string, int)[] { (1L + r, $"tr_{r:D2}", 1) };
                var p1 = new (long?, string, int)[] { (5000L + r, $"tr_{r:D2}_p1", 1) };
                runs.Add(new List<BEpsilonBufferPageRef>
                {
                    StoreIntStringPage(stores[0], 0, p0, env.Allocator),
                    StoreIntStringPage(stores[0], 0, p1, env.Allocator, continuesPreviousRun: true)
                });
                expected.AddRange(p0); expected.AddRange(p1);
            }
            for (int r = 32; r < totalRuns; r++)
            {
                string col1 = r == urgentIdx ? "a_urgent" : $"z_{r:D2}";
                var p0 = new (long?, string, int)[] { (100L, col1, 1) };
                var p1 = new (long?, string, int)[] { (6000L + r, $"k100_{r:D2}_p1", 1) };
                runs.Add(new List<BEpsilonBufferPageRef>
                {
                    StoreIntStringPage(stores[0], 0, p0, env.Allocator),
                    StoreIntStringPage(stores[0], 0, p1, env.Allocator, continuesPreviousRun: true)
                });
                expected.AddRange(p0); expected.AddRange(p1);
            }
            expected = expected.OrderBy(x => x.Key!.Value).ThenBy(x => x.Val, StringComparer.Ordinal).ToList();

            var wave2Finished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int batchReadCalls = 0;
            f0.OnBatchRead = async (ids, res, ct) =>
            {
                int call = Interlocked.Increment(ref batchReadCalls);
                await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct).ConfigureAwait(false);
                if (call == 3)
                {
                    // Call 1 = initial p0 batch, Call 2 = Wave 1, Call 3 = Wave 2.
                    wave2Finished.TrySetResult();
                }
            };

            int observedReadyCountOnUrgent = -1;
            BEpsilonPageMerger? mergerRef = null;
            var waveField = typeof(BEpsilonPageMerger).GetField("_wavePrefetch", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var readyCountField = waveField.FieldType.GetField("ReadyCount", BindingFlags.Instance | BindingFlags.Public)!;
            f0.OnSingleRead = async pageId =>
            {
                if (mergerRef != null)
                {
                    var wp = waveField.GetValue(mergerRef);
                    if (wp != null)
                    {
                        int rc = (int)readyCountField.GetValue(wp)!;
                        if (rc > observedReadyCountOnUrgent)
                        {
                            observedReadyCountOnUrgent = rc;
                        }
                    }
                }
                return await realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(pageId).ConfigureAwait(false);
            };

            var actual = new List<(long? Key, string Val, int Weight)>();
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
            {
                mergerRef = merger;
                // Read run 0 to harvest Wave 1 and launch Wave 2, then wait deterministically for Wave 2 to complete before draining runs 1..31.
                var first = await merger.ReadNextChunkAsync(1, false, new[] { 0 }, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(15));
                Assert.NotNull(first.Chunk);
                try { CollectIntStringRows(first.Chunk!, actual); }
                finally { first.Chunk!.Return(); }
                await wave2Finished.Task.WaitAsync(TimeSpan.FromSeconds(15));
                // Yield briefly until Wave 2's outer Task marks IsCompleted so run 1 harvests it immediately.
                var inFlightField = waveField.FieldType.GetField("InFlightTask", BindingFlags.Instance | BindingFlags.Public)!;
                var wpObj = waveField.GetValue(merger)!;
                if (inFlightField.GetValue(wpObj) is Task inFlightWave2)
                {
                    await inFlightWave2.WaitAsync(TimeSpan.FromSeconds(15));
                }

                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(1, false, new[] { 0 }, CancellationToken.None).AsTask().WaitAsync(TimeSpan.FromSeconds(15));
                    if (res.Chunk == null && res.CanceledRows == 0) break;
                    if (res.Chunk != null)
                    {
                        try { CollectIntStringRows(res.Chunk, actual); }
                        finally { res.Chunk.Return(); }
                    }
                }
            }

            Assert.Equal(BEpsilonPageMerger.WavePrefetchMaxBufferedPages, observedReadyCountOnUrgent);
            Assert.Equal(expected, actual);
            f0.AssertAllStoredPagesReleasedExactlyOnce();
            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_RunAwareHybridPass1_FaultAndCancellation_ReleaseAllPagesExactlyOnce()
        {
            const long kb = 1024L;
            const long mb = 1024L * 1024L;
            const int pageTarget = 32 * 1024;
            using var env = await TestEnv.CreateAsync(_rootDir, "hybrid_pass1_faults");

            foreach (bool useCancel in new[] { false, true })
            {
                var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient($"hyb_fault_{useCancel}"), 1350 * kb);
                await using var stage = new BEpsilonTreeStage(
                    budgetClient, env.Allocator, new List<int> { 0 }, 2, $"hf_{useCancel}",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 256, l1FlushBytes: 2 * mb, globalMaxBufferedBytes: 64 * mb,
                    bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

                var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var realStores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { env.Allocator })!;
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var wrapped = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                typeof(BEpsilonTreeStage).GetField("_bufferStores", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(stage, wrapped);

                // 20 large 4-page runs + 75 small 2-page runs all on store 0 so slice 1 completes into compactedRuns,
                // slice 2's initial load (ids.Length >= 10, synchronous on merger thread) deterministically faults/cancels
                // with zero multi-store wave race while slice 3 remains unconsumed and keptRuns are live!
                var pages = new List<BEpsilonBufferPageRef>();
                long totalBytes = 0;
                string bigPad = new string('B', 24 * 1024);
                string smallPad = new string('s', 18 * 1024);
                for (int r = 0; r < 95; r++)
                {
                    bool isLarge = r < 20;
                    int pCount = isLarge ? 4 : 2;
                    for (int p = 0; p < pCount; p++)
                    {
                        var page = StoreIntStringPage(
                            wrapped[0], 0,
                            new[] { ((long?)(p * 100 + r), isLarge ? bigPad : smallPad, 1) },
                            env.Allocator, continuesPreviousRun: p > 0);
                        pages.Add(page);
                        totalBytes += page.ByteSize;
                    }
                }

                // Trigger fault/cancel on slice 2's initial batch load (ids.Length >= 10 > max wave batch <= 4) after slice 1 stored outputs.
                int excessOutputsStored = 0;
                int triggeredOnSlice2 = 0;
                using var cts = new CancellationTokenSource();
                Action<long> onStore = _ => Interlocked.Increment(ref excessOutputsStored);
                f0.OnStore = onStore;
                f1.OnStore = onStore;
                f0.OnBatchRead = async (ids, res, ct) =>
                {
                    if (ids.Length >= 10 && Volatile.Read(ref excessOutputsStored) > 0)
                    {
                        Volatile.Write(ref triggeredOnSlice2, 1);
                        if (useCancel)
                        {
                            cts.Cancel();
                            ct.ThrowIfCancellationRequested();
                        }
                        else
                        {
                            throw new IOException("injected hybrid pass1 fault");
                        }
                    }
                    await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct).ConfigureAwait(false);
                };

                var item = new BEpsilonWorkItem(pages, pages.Count, totalBytes);
                stage.BucketsForTests.EnqueueDirectItem(item, isFinalWatermarkFlush: true);
                var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(stolen);

                if (useCancel)
                {
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(
                        () => stage.DrainWorkItemDirectAsync(stolen!, (_, _) => Task.CompletedTask, env.Allocator, cts.Token));
                }
                else
                {
                    await Assert.ThrowsAsync<IOException>(
                        () => stage.DrainWorkItemDirectAsync(stolen!, (_, _) => Task.CompletedTask, env.Allocator, CancellationToken.None));
                }

                Assert.Equal(1, Volatile.Read(ref triggeredOnSlice2));
                Assert.True(Volatile.Read(ref excessOutputsStored) > 0, "Expected slice 1 to store compacted output before slice 2 faulted/canceled.");
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                Assert.True(f0.FreeCounts.Count >= 80, $"Expected keptRuns + slice 1 output + unconsumed excess runs explicitly freed; got {f0.FreeCounts.Count}.");
                // Assert complete exact-once release BEFORE ClearTempAllocations.
                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce(requireNonEmpty: false);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RunAwareHybridPass1_SharedWavePrefetch_HonorsWaveReserveBudget()
        {
            const long mb = 1024L * 1024L;
            const int pageTarget = 60 * 1024;
            const long baseBytes = BEpsilonTreeStage.MaxMergeRamPages * (long)pageTarget;
            const long budgetBytes = 3 * mb; // <= 2*base -> hybridCeiling = 3 MiB; waveReserve = 384 KiB (~5 pages << 64!)
            using var env = await TestEnv.CreateAsync(_rootDir, "hybrid_wave_reserve");
            var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("hwr"), budgetBytes);
            await using var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "hwr",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 32 * mb, l1FlushBytes: 64 * mb, globalMaxBufferedBytes: 192 * mb,
                bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

            var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var realStores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { env.Allocator })!;
            var f0 = new FaultingStagingTree(realStores[0]);
            var f1 = new FaultingStagingTree(realStores[1]);
            var wrapped = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
            typeof(BEpsilonTreeStage).GetField("_bufferStores", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(stage, wrapped);

            // 50 runs x 4 ordinary 60 KiB pages (~12 MiB raw): exceeds single-pass (base+budget = 4.875 MiB),
            // enters Run-Aware Hybrid Pass-1 keeping ~41 runs + 1 super-run -> Pass 2 uses SharedWavePrefetch capped to waveReserve (~384 KiB).
            var pages = new List<BEpsilonBufferPageRef>();
            string payload = new string('h', pageTarget - 64);
            long totalBytes = 0;
            for (int r = 0; r < 50; r++)
            {
                for (int p = 0; p < 4; p++)
                {
                    var page = StoreIntStringPage(
                        wrapped[0], 0, new[] { ((long?)(p * 100 + r), payload, 1) },
                        env.Allocator, continuesPreviousRun: p > 0);
                    pages.Add(page);
                    totalBytes += page.ByteSize;
                }
            }

            var pass2WaveLoaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releasePass2Wave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int pass2Store0BatchCalls = 0;
            int pass2WaveBatchSize = 0;
            f0.OnBatchRead = async (ids, res, ct) =>
            {
                await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct).ConfigureAwait(false);
                // Store 0 receives Pass-2 initial load on call 1 and Pass-2 initial wave on call 2 (independent of any Store 1 compacted run).
                if (stage.HybridPass1CompactionCountForTests > 0 && Interlocked.Increment(ref pass2Store0BatchCalls) == 2)
                {
                    Volatile.Write(ref pass2WaveBatchSize, ids.Length);
                    pass2WaveLoaded.TrySetResult();
                    await releasePass2Wave.Task.ConfigureAwait(false);
                }
            };

            stage.BucketsForTests.EnqueueDirectItem(new BEpsilonWorkItem(pages, pages.Count, totalBytes), isFinalWatermarkFlush: true);
            var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
            Assert.NotNull(stolen);

            long beforeDrainBytes = env.OperatorMemory.GetAllocatedMemory();
            Task? drainTask = null;
            try
            {
                drainTask = stage.DrainWorkItemDirectAsync(stolen!, (_, _) => Task.CompletedTask, env.Allocator, CancellationToken.None);
                await pass2WaveLoaded.Task.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(1, stage.HybridPass1CompactionCountForTests);
                Assert.InRange(budgetClient.MergeMemoryInUseBytes, 1L, budgetBytes);
                int waveSize = Volatile.Read(ref pass2WaveBatchSize);
                Assert.InRange(waveSize, 1, 8);
                long liveMergeBytes = env.OperatorMemory.GetAllocatedMemory() - beforeDrainBytes;
                Assert.True(
                    liveMergeBytes <= baseBytes + budgetClient.MergeMemoryInUseBytes,
                    $"Hybrid Pass-2 live native memory ({liveMergeBytes} B) exceeded base ({baseBytes} B) + lease ({budgetClient.MergeMemoryInUseBytes} B) with waveSize={waveSize}.");
            }
            finally
            {
                releasePass2Wave.TrySetResult();
                if (drainTask != null)
                {
                    await drainTask;
                }
            }

            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            f0.AssertAllStoredPagesReleasedExactlyOnce();
            f1.AssertAllStoredPagesReleasedExactlyOnce(requireNonEmpty: false);
            stage.ResetForNextWatermark();
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_DirectWithLeasePreferredWhenSmallerThanStreaming()
        {
            const long mb = 1024L * 1024L;
            const int pageTarget = 60 * 1024;
            using var env = await TestEnv.CreateAsync(_rootDir, "direct_beats_streaming");
            var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("dbs"), 16 * mb);
            await using var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "dbs",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 32 * mb, l1FlushBytes: 64 * mb, globalMaxBufferedBytes: 192 * mb,
                bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

            var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var realStores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { env.Allocator })!;

            // 20 runs x 2 pages of 60 KiB = 40 pages (~2.4 MiB direct vs ~2.66 MiB streaming with native overhead):
            // direct-with-lease costs strictly less than streamingRamBytes and should be selected directly.
            var pages = new List<BEpsilonBufferPageRef>();
            string payload = new string('d', pageTarget - 64);
            long totalBytes = 0;
            var expected = new List<(long? Key, string Val, int Weight)>();
            for (int r = 0; r < 20; r++)
            {
                for (int p = 0; p < 2; p++)
                {
                    long k = p * 20 + r;
                    var page = StoreIntStringPage(realStores[0], 0, new[] { ((long?)k, payload, 1) }, env.Allocator, continuesPreviousRun: p > 0);
                    pages.Add(page);
                    totalBytes += page.ByteSize;
                    expected.Add((k, payload, 1));
                }
            }
            expected.Sort((a, b) => a.Key!.Value.CompareTo(b.Key!.Value));

            BEpsilonTreeStage.MeasureRunStreamingRequirements(pages, out int rc, out long streamingRam);
            Assert.Equal(20, rc);
            Assert.True(totalBytes <= streamingRam);

            stage.BucketsForTests.EnqueueDirectItem(new BEpsilonWorkItem(pages, pages.Count, totalBytes), isFinalWatermarkFlush: true);
            var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
            Assert.NotNull(stolen);

            var actual = new List<(long? Key, string Val, int Weight)>();
            await stage.DrainWorkItemDirectAsync(stolen!, (chunk, _) =>
            {
                CollectIntStringRows(chunk, actual);
                return Task.CompletedTask;
            }, env.Allocator, CancellationToken.None);

            Assert.Equal(0, stage.RunAwareStreamingMergeCountForTests);
            Assert.Equal(0, stage.Pass1CompactionCountForTests);
            Assert.True(budgetClient.PeakInUseBytes > 0 && budgetClient.PeakInUseBytes <= totalBytes);
            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            Assert.Equal(expected, actual);
            stage.ResetForNextWatermark();
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReduceSuperRunsAsync_CancelAfterCompletedFirstGroup_ReleasesNextRunsAndUnreadRunsExactlyOnce()
        {
            const long kb = 1024L;
            using var env = await TestEnv.CreateAsync(_rootDir, "reduce_completed_group_cancel");
            var client = env.StateManager.GetOrCreateClient("rcgc");
            await using var stage = new BEpsilonTreeStage(
                client, env.Allocator, new List<int> { 0 }, 2, "rcgc",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 64 * kb, globalMaxBufferedBytes: 64 * 1024 * kb,
                bufferPageTargetBytes: 16 * 1024, TaskScheduler.Default);
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator, pageSizeBytes: 16 * 1024);
            var f0 = new FaultingStagingTree(realStores[0]);
            var f1 = new FaultingStagingTree(realStores[1]);
            var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
            var runs = new List<List<BEpsilonBufferPageRef>>(90);
            var runMaxBytes = new List<long>(90);
            string payload = new string('P', 12 * 1024);
            for (int r = 0; r < 90; r++)
            {
                var page = StoreIntStringPage(stores[0], 0, new[] { ((long?)r, payload, 1) }, env.Allocator);
                runs.Add(new List<BEpsilonBufferPageRef> { page });
                runMaxBytes.Add(page.ByteSize);
            }

            int outputPagesStored = 0;
            int observedCompletedGroup = 0;
            int batchCalls = 0;
            using var cts = new CancellationTokenSource();
            f0.OnStore = _ => Interlocked.Increment(ref outputPagesStored);
            f1.OnStore = _ => Interlocked.Increment(ref outputPagesStored);
            f0.OnBatchRead = async (ids, results, ct) =>
            {
                if (Interlocked.Increment(ref batchCalls) == 2)
                {
                    // Single-page runs have no continuation reads, so batch two starts the second reduction group.
                    Assert.True(Volatile.Read(ref outputPagesStored) > 0);
                    Assert.Empty(runs[0]);
                    Assert.NotEmpty(runs[^1]);
                    Interlocked.Exchange(ref observedCompletedGroup, 1);
                    cts.Cancel();
                    ct.ThrowIfCancellationRequested();
                }
                await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, results, ct).ConfigureAwait(false);
            };

            var reduceMethod = typeof(BEpsilonTreeStage).GetMethod("ReduceSuperRunsAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
            {
                var task = (Task<(List<List<BEpsilonBufferPageRef>> Runs, long Canceled)>)reduceMethod.Invoke(
                    stage, new object[] { stores, runs, runMaxBytes, 32, 32, 480 * kb, 420 * kb, 256, env.Allocator, cts.Token })!;
                await task;
            });

            Assert.Equal(1, Volatile.Read(ref observedCompletedGroup));
            Assert.Equal(2, Volatile.Read(ref batchCalls));
            f0.AssertAllStoredPagesReleasedExactlyOnce();
            f1.AssertAllStoredPagesReleasedExactlyOnce(requireNonEmpty: false);
            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingSinglePagePrefetch_ZeroByteBudget_DoesNotScheduleEagerRead()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "single_prefetch_zero_budget", useSpillStore: false);
            var client = env.StateManager.GetOrCreateClient("spzb");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);
            Assert.False(realStores[0].Staging.SupportsBatchBufferPageRead);
            var f0 = new FaultingStagingTree(realStores[0]);
            var stores = new[] { WrapWriter(realStores[0], f0), realStores[1] };
            var runs = new List<List<BEpsilonBufferPageRef>>(4);
            for (int r = 0; r < 4; r++)
            {
                var firstRows = new (long? Key, string Val, int Weight)[64];
                for (int row = 0; row < firstRows.Length; row++)
                {
                    firstRows[row] = (r * 1000L + row, $"r{r}_{row}", 1);
                }
                runs.Add(new List<BEpsilonBufferPageRef>
                {
                    StoreIntStringPage(stores[0], 0, firstRows, env.Allocator),
                    StoreIntStringPage(stores[0], 0, new[] { ((long?)(r * 1000L + 64), $"r{r}_next", 1) }, env.Allocator, continuesPreviousRun: true)
                });
            }

            // Initial loading is serial at concurrency 1; rejecting any scheduled work exposes an eager read without a timing race.
            var scheduler = new RejectAfterNTaskScheduler(allowCount: 0, maximumConcurrencyLevel: 1);
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None,
                scheduler: scheduler, maxPrefetchBytes: 0))
            {
                Assert.Equal(4, f0.SingleReadCallCount);
                Assert.Equal(0, scheduler.CallCount);
                var chunk = await merger.ReadNextChunkAsync(32, false, new[] { 0 }, CancellationToken.None);
                Assert.NotNull(chunk.Chunk);
                try
                {
                    var actual = new List<(long? Key, string Val, int Weight)>();
                    CollectIntStringRows(chunk.Chunk!, actual);
                    Assert.Equal(32, actual.Count);
                    Assert.Equal(31L, actual[^1].Key);
                    Assert.Equal(0, scheduler.CallCount);
                    Assert.Equal(4, f0.SingleReadCallCount);
                    var cursors = (Array)typeof(BEpsilonPageMerger).GetField("_cursors", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(merger)!;
                    Assert.Equal(32, (int)cursors.GetType().GetElementType()!.GetField("Pos", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!.GetValue(cursors.GetValue(0)!)!);
                }
                finally
                {
                    chunk.Chunk!.Return();
                }
            }

            f0.AssertAllStoredPagesReleasedExactlyOnce();
            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EstimatePageNativeBytes_CoversSlabSizeClassBoundary()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "slab_size_class_estimate");
            var client = env.StateManager.GetOrCreateClient("ssce");
            var stores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);
            var page = StoreIntStringPage(
                stores[0], 0, new[] { ((long?)0, new string('B', 64 * 1024 + 1), 1) }, env.Allocator);
            long beforeRead = env.OperatorMemory.GetAllocatedMemory();
            var loaded = await stores[0].Staging.ReadAndFreeBufferPageDirectAsync(page.PageId);
            try
            {
                long livePageBytes = env.OperatorMemory.GetAllocatedMemory() - beforeRead;
                long estimate = BEpsilonTreeStage.EstimatePageNativeBytes(page.ByteSize);
                Assert.True(livePageBytes <= estimate,
                    $"Page with {page.ByteSize} logical bytes holds {livePageBytes} native bytes against estimate {estimate}.");
            }
            finally
            {
                loaded.Dispose();
            }
            ClearTempAllocations(stores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task Pass1FallbackPass2_ThirtyTwoOrdinaryRuns_KeepsReadAhead()
        {
            const long mb = 1024L * 1024L;
            const int pageTarget = 60 * 1024;
            using var env = await TestEnv.CreateAsync(_rootDir, "fallback_pass2_readahead");
            var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("fp2"), 0);
            await using var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "fp2",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 32 * mb, l1FlushBytes: 64 * mb, globalMaxBufferedBytes: 192 * mb,
                bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

            var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var realStores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { env.Allocator })!;

            // 1024 one-page runs of ~4 KiB with no lease: Pass-1 fallback writes 32 multi-page runs of ~60 KiB, 500+ row pages.
            const int inputPages = 1024;
            const int rowsPerPage = 40;
            string payload = new string('f', 80);
            var pages = new List<BEpsilonBufferPageRef>(inputPages);
            var expected = new List<(long? Key, string Val, int Weight)>(inputPages * rowsPerPage);
            long totalBytes = 0;
            for (int i = 0; i < inputPages; i++)
            {
                var rows = new (long?, string, int)[rowsPerPage];
                for (int j = 0; j < rowsPerPage; j++)
                {
                    long k = (long)j * inputPages + i;
                    rows[j] = (k, $"{k}_{payload}", 1);
                }
                var page = StoreIntStringPage(realStores[0], 0, rows, env.Allocator);
                pages.Add(page);
                totalBytes += page.ByteSize;
                expected.AddRange(rows);
            }
            expected.Sort((a, b) => a.Key!.Value.CompareTo(b.Key!.Value));

            var prepare = typeof(BEpsilonTreeStage).GetMethod("PrepareBucketAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var prepareTask = (Task)prepare.Invoke(stage, new object[] { realStores, new BEpsilonWorkItem(pages, inputPages * rowsPerPage, totalBytes), env.Allocator, CancellationToken.None })!;
            await prepareTask;
            object prepared = prepareTask.GetType().GetProperty("Result")!.GetValue(prepareTask)!;
            var runs = (List<List<BEpsilonBufferPageRef>>)prepared.GetType().GetField("Runs")!.GetValue(prepared)!;
            long maxPrefetchBytes = (long)prepared.GetType().GetField("MaxPrefetchBytes")!.GetValue(prepared)!;

            Assert.True(stage.Pass1CompactionCountForTests > 0);
            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            Assert.InRange(runs.Count, 28, BEpsilonTreeStage.MaxMergeRamPages);
            Assert.True(runs.Count(r => r.Count > 1) > 8, "Pass 2 must use shared wave prefetch.");
            long maxPageBytes = runs.SelectMany(r => r).Max(p => p.ByteSize);
            long onePage = BEpsilonTreeStage.EstimatePageNativeBytes(maxPageBytes);

            var continuationIds = new HashSet<long>(runs.SelectMany(r => r.Skip(1)).Select(p => p.PageId));
            var readAheadSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var f0 = new FaultingStagingTree(realStores[0]);
            var f1 = new FaultingStagingTree(realStores[1]);
            Func<MultiJoinTreeWriter, ReadOnlyMemory<long>, BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[], CancellationToken, ValueTask> onBatch =
                async (real, ids, res, ct) =>
                {
                    foreach (long id in ids.ToArray())
                    {
                        if (continuationIds.Contains(id))
                        {
                            readAheadSeen.TrySetResult();
                        }
                    }
                    await real.Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct).ConfigureAwait(false);
                };
            f0.OnBatchRead = (ids, res, ct) => onBatch(realStores[0], ids, res, ct);
            f1.OnBatchRead = (ids, res, ct) => onBatch(realStores[1], ids, res, ct);
            f0.OnSingleRead = async id =>
            {
                if (continuationIds.Contains(id)) readAheadSeen.TrySetResult();
                return await realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(id).ConfigureAwait(false);
            };
            f1.OnSingleRead = async id =>
            {
                if (continuationIds.Contains(id)) readAheadSeen.TrySetResult();
                return await realStores[1].Staging.ReadAndFreeBufferPageDirectAsync(id).ConfigureAwait(false);
            };
            var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

            // Keys interleave across runs in blocks of inputPages, so 12 blocks consume ~384 rows of every 500+ row first page: no cursor has crossed yet.
            int rowsBeforeAnyCrossing = 12 * inputPages;
            Assert.True(runs.All(r => r[0].RowCount > rowsBeforeAnyCrossing / runs.Count), "Probe must stop before any first page is exhausted.");
            var actual = new List<(long? Key, string Val, int Weight)>(expected.Count);
            bool readAheadBeforeFirstCrossing;
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None,
                TaskScheduler.Default, workerBudget: null, maxPrefetchBytes: maxPrefetchBytes))
            {
                while (actual.Count < rowsBeforeAnyCrossing)
                {
                    var res = await merger.ReadNextChunkAsync(Math.Min(256, rowsBeforeAnyCrossing - actual.Count), false, new[] { 0 }, CancellationToken.None);
                    Assert.NotNull(res.Chunk);
                    try { CollectIntStringRows(res.Chunk!, actual); }
                    finally { res.Chunk!.Return(); }
                }
                // No page crossing has happened, so only read-ahead (wave or base half-page prefetch) can request a continuation page.
                try
                {
                    await readAheadSeen.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    readAheadBeforeFirstCrossing = true;
                }
                catch (TimeoutException)
                {
                    readAheadBeforeFirstCrossing = false;
                }
                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(256, false, new[] { 0 }, CancellationToken.None);
                    if (res.Chunk == null && res.CanceledRows == 0) break;
                    if (res.Chunk != null)
                    {
                        try { CollectIntStringRows(res.Chunk, actual); }
                        finally { res.Chunk.Return(); }
                    }
                }
            }

            Assert.Equal(expected, actual);
            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
            Assert.True(readAheadBeforeFirstCrossing,
                $"Pass 2 over {runs.Count} ordinary runs (maxPrefetchBytes={maxPrefetchBytes}, one page={onePage}) issued no read-ahead; every page crossing waits on a blocking read, where base kept up to 4 single-page prefetches.");
        }

        [Fact]
        public async Task PrepareBucketAsync_AllSinglePageRuns_SkipsBuildRunsFromPages()
        {
            const long mb = 1024L * 1024L;
            const int pageTarget = 60 * 1024;
            using var env = await TestEnv.CreateAsync(_rootDir, "skip_build_runs");
            var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("sbr"), 16 * mb);
            await using var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "sbr",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 32 * mb, l1FlushBytes: 64 * mb, globalMaxBufferedBytes: 192 * mb,
                bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

            var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var realStores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { env.Allocator })!;

            // 1. 40 single-page runs > baseDirectBytes (direct-with-lease path) must not call BuildRunsFromPages.
            string payload = new string('z', pageTarget - 64);
            var singlePages = new List<BEpsilonBufferPageRef>(40);
            long singleBytes = 0;
            for (int i = 0; i < 40; i++)
            {
                var p = StoreIntStringPage(realStores[0], 0, new[] { ((long?)i, payload, 1) }, env.Allocator, continuesPreviousRun: false);
                singlePages.Add(p);
                singleBytes += p.ByteSize;
            }
            stage.BucketsForTests.EnqueueDirectItem(new BEpsilonWorkItem(singlePages, singlePages.Count, singleBytes), isFinalWatermarkFlush: true);
            var stolenSingle = stage.BucketsForTests.TryTakeNextBucketImmediate();
            Assert.NotNull(stolenSingle);
            await stage.DrainWorkItemDirectAsync(stolenSingle!, (_, _) => Task.CompletedTask, env.Allocator, CancellationToken.None);
            Assert.Equal(0, stage.BuildRunsCallCountForTests);
            Assert.Equal(0, stage.RunAwareStreamingMergeCountForTests);
            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);

            // 2. Multi-page bucket (> 32 pages, 12 runs x 3 pages) DOES call BuildRunsFromPages once.
            stage.ResetForNextWatermark();
            var multiPages = new List<BEpsilonBufferPageRef>(36);
            long multiBytes = 0;
            for (int r = 0; r < 12; r++)
            {
                for (int p = 0; p < 3; p++)
                {
                    var pr = StoreIntStringPage(realStores[0], 0, new[] { ((long?)(p * 20 + r), payload, 1) }, env.Allocator, continuesPreviousRun: p > 0);
                    multiPages.Add(pr);
                    multiBytes += pr.ByteSize;
                }
            }
            stage.BucketsForTests.EnqueueDirectItem(new BEpsilonWorkItem(multiPages, multiPages.Count, multiBytes), isFinalWatermarkFlush: true);
            var stolenMulti = stage.BucketsForTests.TryTakeNextBucketImmediate();
            Assert.NotNull(stolenMulti);
            await stage.DrainWorkItemDirectAsync(stolenMulti!, (_, _) => Task.CompletedTask, env.Allocator, CancellationToken.None);
            Assert.Equal(1, stage.BuildRunsCallCountForTests);
            Assert.Equal(1, stage.RunAwareStreamingMergeCountForTests);
            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            stage.ResetForNextWatermark();
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RunAwareSinglePass_SlabBoundaryPages_StaysWithinBasePlusAcquiredLease()
        {
            const long mb = 1024L * 1024L;
            const int pageTarget = 60 * 1024;
            const long baseBytes = BEpsilonTreeStage.MaxMergeRamPages * (long)pageTarget;
            using var env = await TestEnv.CreateAsync(_rootDir, "slab_boundary_merge");
            var budgetClient = new BudgetClient(env.StateManager.GetOrCreateClient("sbm"), 16 * mb);
            await using var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "sbm",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 32 * mb, l1FlushBytes: 64 * mb, globalMaxBufferedBytes: 192 * mb,
                bufferPageTargetBytes: pageTarget, TaskScheduler.Default);

            var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var realStores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { env.Allocator })!;
            var realWriter = realStores[0];

            // 16 runs x 4 pages of 64 KiB + 1 byte (each page rounds to 80 KiB mimalloc bin = 81,984 B native!).
            var pages = new List<BEpsilonBufferPageRef>();
            string boundaryPayload = new string('S', 64 * 1024 + 1);
            long totalBytes = 0;
            for (int r = 0; r < 16; r++)
            {
                for (int p = 0; p < 4; p++)
                {
                    var page = StoreIntStringPage(
                        realWriter, 0, new[] { ((long?)(p * 16 + r), boundaryPayload, 1) },
                        env.Allocator, continuesPreviousRun: p > 0);
                    pages.Add(page);
                    totalBytes += page.ByteSize;
                }
            }

            var waveLoaded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var wrapper = new FaultingStagingTree(realWriter);
            int batchReads = 0;
            wrapper.OnBatchRead = async (ids, results, ct) =>
            {
                await realWriter.Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, results, ct).ConfigureAwait(false);
                if (Interlocked.Increment(ref batchReads) == 2)
                {
                    waveLoaded.TrySetResult();
                    await releaseWave.Task.ConfigureAwait(false);
                }
            };
            realStores[0] = WrapWriter(realWriter, wrapper);

            stage.BucketsForTests.EnqueueDirectItem(new BEpsilonWorkItem(pages, pages.Count, totalBytes), isFinalWatermarkFlush: true);
            var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
            Assert.NotNull(stolen);

            long beforeDrainBytes = env.OperatorMemory.GetAllocatedMemory();
            Task? drainTask = null;
            try
            {
                drainTask = stage.DrainWorkItemDirectAsync(stolen!, (_, _) => Task.CompletedTask, env.Allocator, CancellationToken.None);
                await waveLoaded.Task.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(1, stage.RunAwareStreamingMergeCountForTests);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
                long leased = budgetClient.MergeMemoryInUseBytes;
                Assert.True(leased > 0);
                long liveMergeBytes = env.OperatorMemory.GetAllocatedMemory() - beforeDrainBytes;
                Assert.True(
                    liveMergeBytes <= baseBytes + leased,
                    $"Slab-boundary streaming merge held {liveMergeBytes} native bytes against base ({baseBytes}) + acquired lease ({leased}) = {baseBytes + leased}.");
            }
            finally
            {
                releaseWave.TrySetResult();
                if (drainTask != null)
                {
                    await drainTask;
                }
            }
            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            stage.ResetForNextWatermark();
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BEpsilonPageMerger_GatherAndCopyPicked_EmitsTightStringChunk()
        {
            const int oneMiB = 1024 * 1024;
            using var env = await TestEnv.CreateAsync(_rootDir, "merger_tight_chunk");
            var stores = await OpenPairOfBufferStoresAsync(env.StateManager.GetOrCreateClient("mtc"), "mtc", env.Allocator);
            string p0 = new string('A', oneMiB);
            string p1 = new string('B', oneMiB);
            string p2 = new string('C', oneMiB);
            var runs = new List<List<BEpsilonBufferPageRef>>
            {
                new() { StoreIntStringPage(stores[0], 0, new[] { ((long?)0L, p0, 1) }, env.Allocator) },
                new() { StoreIntStringPage(stores[0], 0, new[] { ((long?)1L, p1, 1) }, env.Allocator) },
                new() { StoreIntStringPage(stores[0], 0, new[] { ((long?)2L, p2, 1) }, env.Allocator) }
            };

            long chunkNativeBytes;
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                runs, stores, columnCount: 2, keyCol0: 0, remainingCols: new[] { 1 },
                keepZeroWeightTombstones: false, env.Allocator, CancellationToken.None))
            {
                var result = await merger.ReadNextChunkAsync(
                    targetRows: 16, alignChunksToKeyOrder: false, alignKeyOrder: null,
                    CancellationToken.None, maxPageBytes: 4 * oneMiB);
                Assert.NotNull(result.Chunk);
                try
                {
                    Assert.Equal(3, result.Chunk!.Count);
                    var dv = new DataValueContainer();
                    result.Chunk.EventBatchData.Columns[1].GetValueAt(0, dv, default);
                    Assert.Equal(p0, dv.AsString.ToString());
                    result.Chunk.EventBatchData.Columns[1].GetValueAt(1, dv, default);
                    Assert.Equal(p1, dv.AsString.ToString());
                    result.Chunk.EventBatchData.Columns[1].GetValueAt(2, dv, default);
                    Assert.Equal(p2, dv.AsString.ToString());
                }
                finally
                {
                    long beforeReturn = env.OperatorMemory.GetAllocatedMemory();
                    result.Chunk!.Return();
                    long afterReturn = env.OperatorMemory.GetAllocatedMemory();
                    chunkNativeBytes = beforeReturn - afterReturn;
                }
            }

            // 3 x 1 MiB string chunk must stay ~3 MiB instead of doubling to ~6 MiB.
            Assert.InRange(chunkNativeBytes, 3L * oneMiB, 4L * oneMiB);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BEpsilonTreeStage_CompactFoldedRows_SizesCompactedSparseViewTightly()
        {
            const long mb = 1024L * 1024L;
            using var env = await TestEnv.CreateAsync(_rootDir, "stage_compact_tight");
            using var srcMeter = new Meter($"compact_src_{Guid.NewGuid():N}");
            using var srcMem = new StreamMemoryManager($"compact_src_{Guid.NewGuid():N}");
            var srcAlloc = new OperatorMemoryManager("compact_src", "op", srcMeter, srcMem);

            await using (var stage = new BEpsilonTreeStage(
                env.StateManager.GetOrCreateClient("sct"), env.Allocator, new List<int> { 0 }, 2, "sct",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 32 * mb, l1FlushBytes: 64 * mb, globalMaxBufferedBytes: 192 * mb,
                bufferPageTargetBytes: 64 * 1024, TaskScheduler.Default))
            {
                // Backing batch holds 10 x 1 MiB strings; sparse view selects 3 rows (10 MiB > 2 * 3 MiB triggers CompactFoldedRows).
                var kCol = Column.Create(srcAlloc);
                var vCol = Column.Create(srcAlloc);
                using var viewOffsets = new PrimitiveList<int>(srcAlloc);
                var weights = new PrimitiveList<int>(srcAlloc);
                var iters = new PrimitiveList<uint>(srcAlloc);
                for (int i = 0; i < 10; i++)
                {
                    kCol.Add(new Int64Value(i));
                    vCol.Add(new StringValue(new string((char)('a' + i), (int)mb)));
                }
                viewOffsets.Add(8);
                viewOffsets.Add(2);
                viewOffsets.Add(5);
                for (int i = 0; i < 3; i++)
                {
                    weights.Add(1);
                    iters.Add(0);
                }
                var sparseBatch = new EventBatchWeighted(
                    weights,
                    iters,
                    new EventBatchData(new IColumn[]
                    {
                        new ColumnWithOffset(kCol, viewOffsets),
                        new ColumnWithOffset(vCol, viewOffsets)
                    }));
                sparseBatch.Rent(1);
                try
                {
                    long beforeAdd = env.OperatorMemory.GetAllocatedMemory();
                    stage.AddBatch(sparseBatch, 3 * mb);
                    long retainedBytes = env.OperatorMemory.GetAllocatedMemory() - beforeAdd;

                    // Compacted 3 x 1 MiB string batch must stay ~3 MiB instead of doubling to ~6 MiB.
                    Assert.InRange(retainedBytes, 3L * mb, 4L * mb);
                }
                finally
                {
                    sparseBatch.Return();
                }
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
            Assert.Equal(0L, srcMem.GetAllocatedMemory());
        }

        private sealed class CancelOnNthQueueTaskScheduler : TaskScheduler
        {
            private readonly int _cancelOnCall;
            private readonly Action _onCancel;
            private int _queued;

            public CancelOnNthQueueTaskScheduler(int cancelOnCall, Action onCancel)
            {
                _cancelOnCall = cancelOnCall;
                _onCancel = onCancel;
            }

            public int QueuedCount => Volatile.Read(ref _queued);

            protected override IEnumerable<Task>? GetScheduledTasks() => null;

            protected override void QueueTask(Task task)
            {
                if (Interlocked.Increment(ref _queued) == _cancelOnCall)
                {
                    _onCancel();
                }
                ThreadPool.UnsafeQueueUserWorkItem(static state =>
                {
                    var (sched, t) = ((CancelOnNthQueueTaskScheduler, Task))state!;
                    sched.TryExecuteTask(t);
                }, (this, task));
            }

            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        [Theory]
        [InlineData(2, 12, 3, 14)]  // RunBatchPrefetch: initial 2 batches ready, 3rd queue cancels while ReadyPages still holds pages.
        [InlineData(10, 3, 2, 10)]  // SharedWavePrefetch: initial wave 1 ready, wave 2 queue cancels while ReadyPages still holds pages.
        public async Task BufferedMidReadCancellation_AtPageBoundary_ThrowsAndLeaksZeroNativeBytes(
            int runCount,
            int pagesPerRun,
            int cancelOnQueueCall,
            int targetRows)
        {
            StreamMemoryManager smMem;
            using (var env = await TestEnv.CreateAsync(_rootDir, $"mid_cancel_{runCount}"))
            {
                smMem = env.StateManagerMemory;
                var client = env.StateManager.GetOrCreateClient("mc");
                var realStores = new[]
                {
                    await MultiJoinInputState.CreateWriter(client, "mc_0", new List<int> { 0 }, 2, env.Allocator, ephemeral: true, pageSizeBytes: 64 * 1024),
                    await MultiJoinInputState.CreateWriter(client, "mc_1", new List<int> { 0 }, 2, env.Allocator, ephemeral: true, pageSizeBytes: 64 * 1024)
                };

                var followUpGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var cts = new CancellationTokenSource();
                var scheduler = new CancelOnNthQueueTaskScheduler(cancelOnQueueCall, () => cts.Cancel());

                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                Func<ReadOnlyMemory<long>, BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[], CancellationToken, ValueTask> gateAfterCancel =
                    async (pageIds, results, ct) =>
                    {
                        if (cts.IsCancellationRequested)
                        {
                            await followUpGate.Task.ConfigureAwait(false);
                        }
                    };
                f0.OnBatchRead = async (ids, res, ct) =>
                {
                    await gateAfterCancel(ids, res, ct).ConfigureAwait(false);
                    await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct).ConfigureAwait(false);
                };
                f1.OnBatchRead = async (ids, res, ct) =>
                {
                    await gateAfterCancel(ids, res, ct).ConfigureAwait(false);
                    await realStores[1].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct).ConfigureAwait(false);
                };
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var runs = new List<List<BEpsilonBufferPageRef>>(runCount);
                for (int r = 0; r < runCount; r++)
                {
                    byte si = (byte)(r & 1);
                    var run = new List<BEpsilonBufferPageRef>(pagesPerRun);
                    for (int p = 0; p < pagesPerRun; p++)
                    {
                        long key = (long)p * 100L + r;
                        run.Add(StoreIntStringPage(stores[si], si, new[] { ((long?)key, $"r{r}_p{p}", 1) }, env.Allocator, continuesPreviousRun: p > 0));
                    }
                    runs.Add(run);
                }

                var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None, scheduler);
                try
                {
                    Assert.False(cts.IsCancellationRequested);
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    {
                        var res = await merger.ReadNextChunkAsync(targetRows, false, new[] { 0 }, cts.Token);
                        res.Chunk?.Return();
                    });
                    Assert.True(cts.IsCancellationRequested);
                }
                finally
                {
                    followUpGate.TrySetResult();
                    await merger.DisposeAsync();
                    await realStores[0].Tree.Clear();
                    await realStores[1].Tree.Clear();
                }

                f0.AssertAllStoredPagesReleasedExactlyOnce();
                f1.AssertAllStoredPagesReleasedExactlyOnce();
                Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
            }

            Assert.Equal(0L, smMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadNextChunkAsync_PreCanceledToken_ThrowsOnInMemoryAndExhaustedMergers()
        {
            using var env = await TestEnv.CreateAsync(_rootDir, "precanceled");
            using var canceledCts = new CancellationTokenSource();
            canceledCts.Cancel();

            // 1. In-memory (_runs == null) merger throws immediately on pre-canceled token.
            var kCol = Column.Create(env.Allocator);
            var vCol = Column.Create(env.Allocator);
            var w = new PrimitiveList<int>(env.Allocator, 1);
            var it = new PrimitiveList<uint>(env.Allocator, 1);
            kCol.Add(new Int64Value(1L));
            vCol.Add(new StringValue("a"));
            w.Add(1);
            it.Add(0);
            var batch = new EventBatchWeighted(w, it, new EventBatchData(new IColumn[] { kCol, vCol }));
            batch.Rent(1);
            try
            {
                var idx = new PrimitiveList<int>(env.Allocator, 1);
                var outW = new PrimitiveList<int>(env.Allocator, 1);
                idx.Add(0);
                outW.Add(1);
                batch.Rent(1);
                using var incoming = new BEpsilonIncomingBatch(batch, batch.EventBatchData, idx, outW, 1, 64);
                using var memMerger = new BEpsilonPageMerger(
                    null, new List<BEpsilonMemSlice> { new(incoming, 0, 1) }, 2, 0, new[] { 1 }, false, env.Allocator);
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                {
                    var res = await memMerger.ReadNextChunkAsync(16, false, new[] { 0 }, canceledCts.Token);
                    res.Chunk?.Return();
                });
            }
            finally
            {
                batch.Return();
            }

            // 2. Exhausted streaming merger also honors pre-canceled token.
            var client = env.StateManager.GetOrCreateClient("exh");
            var store = await MultiJoinInputState.CreateWriter(client, "exh_0", new List<int> { 0 }, 2, env.Allocator, ephemeral: true, pageSizeBytes: 64 * 1024);
            try
            {
                var run = new List<BEpsilonBufferPageRef>
                {
                    StoreIntStringPage(store, 0, new[] { ((long?)1L, "only", 1) }, env.Allocator)
                };
                await using var streamMerger = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { run }, new[] { store }, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None);
                var first = await streamMerger.ReadNextChunkAsync(16, false, new[] { 0 }, CancellationToken.None);
                first.Chunk?.Return();
                var eof = await streamMerger.ReadNextChunkAsync(16, false, new[] { 0 }, CancellationToken.None);
                Assert.Null(eof.Chunk);

                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                {
                    var res = await streamMerger.ReadNextChunkAsync(16, false, new[] { 0 }, canceledCts.Token);
                    res.Chunk?.Return();
                });
            }
            finally
            {
                await store.Tree.Clear();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }
    }
}
