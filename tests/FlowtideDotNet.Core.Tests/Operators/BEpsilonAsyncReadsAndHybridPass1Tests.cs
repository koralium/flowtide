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
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Runtime.InteropServices;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonAsyncReadsAndHybridPass1Tests : IDisposable
    {
        private readonly string _rootDir = Path.Combine(Path.GetTempPath(), $"ft_beps_d2_{Guid.NewGuid():N}");

        public BEpsilonAsyncReadsAndHybridPass1Tests()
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

        private sealed class SpillTestEnv : IDisposable
        {
            private readonly FileCachePersistentStorage _persistentStorage;
            private readonly Meter _meter;
            private readonly StreamMemoryManager _stateManagerMemory;
            public StateManagerSync<object> StateManager { get; }
            public StreamMemoryManager OperatorMemory { get; }
            public OperatorMemoryManager Allocator { get; }

            private SpillTestEnv(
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

            public static async Task<SpillTestEnv> CreateAsync(string rootDir, string name, bool useSpillStore = true)
            {
                string dir = Path.Combine(rootDir, $"{name}_{Guid.NewGuid():N}");
                Directory.CreateDirectory(dir);
                var persistentStorage = new FileCachePersistentStorage(new FileCacheOptions
                {
                    DirectoryPath = Path.Combine(dir, "p")
                });
                var meter = new Meter($"d2_{name}_{Guid.NewGuid():N}");
                var smMem = new StreamMemoryManager($"d2_sm_{name}_{Guid.NewGuid():N}");
                var opMem = new StreamMemoryManager($"d2_op_{name}_{Guid.NewGuid():N}");
                var allocator = new OperatorMemoryManager($"d2_{name}", "op", meter, opMem);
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
                    $"d2_{name}",
                    smMem);
                try
                {
                    await stateManager.InitializeAsync();
                    return new SpillTestEnv(persistentStorage, meter, smMem, stateManager, opMem, allocator);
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

        private sealed class ObservingMergeBudgetClient : IStateManagerClient, IStreamMergeMemoryBudget
        {
            private readonly IStateManagerClient _inner;
            private readonly long _budgetBytes;
            private long _inUseBytes;
            private long _peakInUseBytes;
            private int _successfulAcquires;
            private int _releases;

            public ObservingMergeBudgetClient(IStateManagerClient inner, long budgetBytes)
            {
                _inner = inner;
                _budgetBytes = budgetBytes;
            }

            public Action<long, bool>? OnAcquireAttempt { get; set; }
            public Action<long>? OnInUseSnapshot { get; set; }
            public int SuccessfulAcquireCount => Volatile.Read(ref _successfulAcquires);
            public int ReleaseCount => Volatile.Read(ref _releases);
            public long PeakInUseBytes => Volatile.Read(ref _peakInUseBytes);

            public long MergeMemoryBudgetBytes => _budgetBytes;
            public long MergeMemoryInUseBytes
            {
                get
                {
                    long snapshot = Volatile.Read(ref _inUseBytes);
                    OnInUseSnapshot?.Invoke(snapshot);
                    return snapshot;
                }
            }

            public bool TryAcquireMergeMemory(long bytes)
            {
                if (bytes <= 0)
                {
                    return true;
                }
                while (true)
                {
                    long cur = Volatile.Read(ref _inUseBytes);
                    if (cur + bytes > _budgetBytes)
                    {
                        OnAcquireAttempt?.Invoke(bytes, false);
                        return false;
                    }
                    long next = cur + bytes;
                    if (Interlocked.CompareExchange(ref _inUseBytes, next, cur) == cur)
                    {
                        Interlocked.Increment(ref _successfulAcquires);
                        long prevPeak = Volatile.Read(ref _peakInUseBytes);
                        while (next > prevPeak && Interlocked.CompareExchange(ref _peakInUseBytes, next, prevPeak) != prevPeak)
                        {
                            prevPeak = Volatile.Read(ref _peakInUseBytes);
                        }
                        OnAcquireAttempt?.Invoke(bytes, true);
                        return true;
                    }
                }
            }

            public void ReleaseMergeMemory(long bytes)
            {
                if (bytes <= 0)
                {
                    return;
                }
                Interlocked.Increment(ref _releases);
                while (true)
                {
                    long cur = Volatile.Read(ref _inUseBytes);
                    long next = Math.Max(0, cur - bytes);
                    if (Interlocked.CompareExchange(ref _inUseBytes, next, cur) == cur)
                    {
                        return;
                    }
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

            public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name)
                => _inner.GetOrCreateObjectStateAsync<T>(name);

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
                : this(writer.Tree)
            {
            }

            public FaultingStagingTree(IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> innerTree)
            {
                _innerTree = innerTree;
                _innerStaging = (IBPlusTreeStaging<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>)innerTree;
            }

            public bool? SupportsBatchOverride { get; set; }
            public int BatchReadCallCount => Volatile.Read(ref _batchReadCalls);
            public int SingleReadCallCount => Volatile.Read(ref _singleReadCalls);
            public ConcurrentBag<long> FreedPageIds { get; } = new();

            public Func<ReadOnlyMemory<long>, BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[], CancellationToken, ValueTask>? OnBatchRead { get; set; }
            public Func<long, ValueTask<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>>? OnSingleRead { get; set; }
            public Action<long>? OnFree { get; set; }
            public Action<long>? OnStore { get; set; }

            public bool SupportsBatchBufferPageRead => SupportsBatchOverride ?? _innerStaging.SupportsBatchBufferPageRead;

            public long StoreBufferPageDirect(ColumnKeyStorageContainer keys, MultiJoinWeightContainer values)
            {
                long pageId = _innerStaging.StoreBufferPageDirect(keys, values);
                OnStore?.Invoke(pageId);
                return pageId;
            }

            public ValueTask<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> ReadAndFreeBufferPageDirectAsync(long pageId)
            {
                Interlocked.Increment(ref _singleReadCalls);
                if (OnSingleRead != null)
                {
                    return OnSingleRead(pageId);
                }
                return _innerStaging.ReadAndFreeBufferPageDirectAsync(pageId);
            }

            public ValueTask ReadAndFreeBufferPagesDirectBatchAsync(
                ReadOnlyMemory<long> pageIds,
                BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[] results,
                CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref _batchReadCalls);
                if (OnBatchRead != null)
                {
                    return OnBatchRead(pageIds, results, cancellationToken);
                }
                return _innerStaging.ReadAndFreeBufferPagesDirectBatchAsync(pageIds, results, cancellationToken);
            }

            public void FreeBufferPageDirect(long pageId)
            {
                FreedPageIds.Add(pageId);
                OnFree?.Invoke(pageId);
                _innerStaging.FreeBufferPageDirect(pageId);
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

        private sealed class CountingTaskScheduler : TaskScheduler
        {
            private int _queueTaskCalls;
            public int QueueTaskCount => Volatile.Read(ref _queueTaskCalls);
            public override int MaximumConcurrencyLevel => 4;

            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();

            protected override void QueueTask(Task task)
            {
                Interlocked.Increment(ref _queueTaskCalls);
                ThreadPool.UnsafeQueueUserWorkItem(_ => TryExecuteTask(task), null);
            }

            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        private sealed class SyncCompletedValueTaskSource : System.Threading.Tasks.Sources.IValueTaskSource
        {
            private System.Threading.Tasks.Sources.ManualResetValueTaskSourceCore<bool> _core;
            private int _getResultCount;

            public int GetResultCount => Volatile.Read(ref _getResultCount);

            public ValueTask CreateCompleted()
            {
                _core.Reset();
                _core.SetResult(true);
                return new ValueTask(this, _core.Version);
            }

            public void GetResult(short token)
            {
                Interlocked.Increment(ref _getResultCount);
                _core.GetResult(token);
            }

            public System.Threading.Tasks.Sources.ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

            public void OnCompleted(Action<object?> continuation, object? state, short token, System.Threading.Tasks.Sources.ValueTaskSourceOnCompletedFlags flags)
                => _core.OnCompleted(continuation, state, token, flags);
        }

        private sealed class RejectingTaskScheduler : TaskScheduler
        {
            private int _queueTaskCalls;
            public int QueueTaskCount => Volatile.Read(ref _queueTaskCalls);
            public override int MaximumConcurrencyLevel => 4;

            protected override IEnumerable<Task> GetScheduledTasks() => Array.Empty<Task>();

            protected override void QueueTask(Task task)
            {
                Interlocked.Increment(ref _queueTaskCalls);
                throw new InvalidOperationException("Unexpected TaskScheduler.QueueTask on kernel-async batch read path.");
            }

            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        private sealed class NotifyingChannelWriter<T> : ChannelWriter<T>
        {
            private readonly ChannelWriter<T> _inner;
            public TaskCompletionSource BlockedOnFull { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public NotifyingChannelWriter(ChannelWriter<T> inner) => _inner = inner;

            public override bool TryComplete(Exception? error = null) => _inner.TryComplete(error);
            public override bool TryWrite(T item) => _inner.TryWrite(item);
            public override ValueTask<bool> WaitToWriteAsync(CancellationToken cancellationToken = default) => _inner.WaitToWriteAsync(cancellationToken);

            public override ValueTask WriteAsync(T item, CancellationToken cancellationToken = default)
            {
                if (_inner.TryWrite(item))
                {
                    return ValueTask.CompletedTask;
                }
                BlockedOnFull.TrySetResult();
                return _inner.WriteAsync(item, cancellationToken);
            }
        }

        private static MultiJoinTreeWriter WrapWriter(MultiJoinTreeWriter inner, FaultingStagingTree wrapper)
        {
            return new MultiJoinTreeWriter
            {
                Tree = wrapper,
                Inserter = inner.Inserter,
                PrefetchInserter = inner.PrefetchInserter,
                Comparer = inner.Comparer,
                Sorter = inner.Sorter,
                SortColumns = inner.SortColumns,
                ColumnCount = inner.ColumnCount,
                SortCount = inner.SortCount
            };
        }

        private static EventBatchWeighted CreateIntStringBatch(
            IReadOnlyList<(long Key, string Payload, int Weight)> rows,
            IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator, Math.Max(1, rows.Count));
            var iterations = new PrimitiveList<uint>(allocator, Math.Max(1, rows.Count));
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                c1.Add(new StringValue(rows[i].Payload));
                weights.Add(rows[i].Weight);
                iterations.Add(0);
            }
            var batch = new EventBatchWeighted(weights, iterations, new EventBatchData([c0, c1]));
            batch.Rent(1);
            return batch;
        }

        private static BEpsilonIncomingBatch WrapIncoming(EventBatchWeighted batch, long estBytes, IMemoryAllocator allocator)
        {
            int n = batch.Count;
            var idx = new PrimitiveList<int>(allocator, Math.Max(1, n));
            var w = new PrimitiveList<int>(allocator, Math.Max(1, n));
            for (int i = 0; i < n; i++)
            {
                idx.Add(i);
                w.Add(batch.Weights[i]);
            }
            batch.Rent(1);
            return new BEpsilonIncomingBatch(batch, batch.EventBatchData, idx, w, n, estBytes);
        }

        private static BEpsilonBufferPageRef StoreSortedPage(
            MultiJoinTreeWriter store,
            byte storeIdx,
            IReadOnlyList<(long Key, string Payload, int Weight)> rows,
            IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            FlowtideMemory wMem = allocator.AllocateMemory(Math.Max(1, rows.Count) * sizeof(int));
            var wSpan = MemoryMarshal.Cast<byte, int>(wMem.Span);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].Key));
                c1.Add(new StringValue(rows[i].Payload));
                wSpan[i] = rows[i].Weight;
            }
            var keyContainer = new ColumnKeyStorageContainer(2, new EventBatchData([c0, c1]), rows.Count);
            var valContainer = new MultiJoinWeightContainer(wMem, rows.Count, allocator);
            long pageBytes = Math.Max(16L, (long)keyContainer.GetByteSize() + (long)rows.Count * sizeof(int));
            long pageId = store.Staging.StoreBufferPageDirect(keyContainer, valContainer);
            return new BEpsilonBufferPageRef(pageId, storeIdx, pageBytes, rows.Count);
        }

        private static List<(long Key, string Payload, int Weight)> ReadPageRows(
            BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> page)
        {
            var result = new List<(long, string, int)>(page.Keys.Count);
            var dv = new DataValueContainer();
            for (int i = 0; i < page.Keys.Count; i++)
            {
                page.Keys._data.Columns[0].GetValueAt(i, dv, default);
                long k = dv.AsLong;
                page.Keys._data.Columns[1].GetValueAt(i, dv, default);
                string v = dv.AsString.ToString();
                result.Add((k, v, page.Values.Get(i).Value));
            }
            return result;
        }

        private static void CollectChunkRows(EventBatchWeighted chunk, List<(long Key, string Payload, int Weight)> dest)
        {
            var dv = new DataValueContainer();
            for (int i = 0; i < chunk.Count; i++)
            {
                chunk.EventBatchData.Columns[0].GetValueAt(i, dv, default);
                long k = dv.AsLong;
                chunk.EventBatchData.Columns[1].GetValueAt(i, dv, default);
                string v = dv.AsString.ToString();
                dest.Add((k, v, chunk.Weights[i]));
            }
        }

        private static async Task<MultiJoinTreeWriter[]> OpenPairOfBufferStoresAsync(
            IStateManagerClient client,
            string prefix,
            IMemoryAllocator allocator,
            int pageSizeBytes = 128 * 1024)
        {
            var s0 = await BEpsilonTreeStage.OpenBufferStoreAsync(client, $"{prefix}_0", new List<int> { 0 }, 2, allocator, pageSizeBytes);
            var s1 = await BEpsilonTreeStage.OpenBufferStoreAsync(client, $"{prefix}_1", new List<int> { 0 }, 2, allocator, pageSizeBytes);
            await s0.Tree.Clear();
            await s1.Tree.Clear();
            return new[] { s0, s1 };
        }

        private static void ClearTempAllocations(MultiJoinTreeWriter[] stores)
        {
            for (int i = 0; i < stores.Length; i++)
            {
                stores[i].Staging.ClearBufferTempAllocations();
            }
        }

        [Fact]
        public async Task ReadBufferPagesDirectBatchAsync_SingleAndMultiStore_PreservesOrderAndFreesSpillEntries()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "batch_ok", useSpillStore: true);
            using var legacyEnv = await SpillTestEnv.CreateAsync(_rootDir, "batch_legacy", useSpillStore: false);

            Assert.False(BEpsilonTreeStage.AllStoresSupportBatchBufferPageRead(Array.Empty<MultiJoinTreeWriter>()));

            var legacyStores = await OpenPairOfBufferStoresAsync(legacyEnv.StateManager.GetOrCreateClient("legacy"), "buf", legacyEnv.Allocator);
            Assert.False(BEpsilonTreeStage.AllStoresSupportBatchBufferPageRead(legacyStores));
            ClearTempAllocations(legacyStores);

            var client = env.StateManager.GetOrCreateClient("spill");
            var stores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);
            Assert.True(BEpsilonTreeStage.AllStoresSupportBatchBufferPageRead(stores));

            // 1. Single-store fast path (10 pages on store 0).
            var singleRefs = new List<BEpsilonBufferPageRef>(10);
            for (int p = 0; p < 10; p++)
            {
                var rows = new[] { ((long)(p * 10 + 1), $"s0-p{p}-a", 1), ((long)(p * 10 + 2), $"s0-p{p}-b", 2) };
                singleRefs.Add(StoreSortedPage(stores[0], 0, rows, env.Allocator));
            }
            var singleLoaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[10];
            await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, singleRefs, singleLoaded, CancellationToken.None);
            try
            {
                for (int p = 0; p < 10; p++)
                {
                    Assert.True(singleLoaded[p].HasValue);
                    var got = ReadPageRows(singleLoaded[p]!.Value);
                    Assert.Equal(2, got.Count);
                    Assert.Equal((p * 10L + 1, $"s0-p{p}-a", 1), got[0]);
                    Assert.Equal((p * 10L + 2, $"s0-p{p}-b", 2), got[1]);
                }
            }
            finally
            {
                for (int p = 0; p < singleLoaded.Length; p++)
                {
                    singleLoaded[p]?.Dispose();
                }
            }

            // 2. Multi-store interleaved path (12 pages across store 0 and store 1).
            var storePattern = new byte[] { 0, 1, 0, 1, 1, 0, 1, 0, 0, 1, 1, 0 };
            var multiRefs = new List<BEpsilonBufferPageRef>(storePattern.Length);
            for (int i = 0; i < storePattern.Length; i++)
            {
                byte si = storePattern[i];
                var rows = new[] { ((long)(1000 + i), $"ms-{i}-s{si}", i + 1) };
                multiRefs.Add(StoreSortedPage(stores[si], si, rows, env.Allocator));
            }
            var multiLoaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[storePattern.Length];
            await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, multiRefs, multiLoaded, CancellationToken.None);
            try
            {
                for (int i = 0; i < storePattern.Length; i++)
                {
                    Assert.True(multiLoaded[i].HasValue);
                    var got = ReadPageRows(multiLoaded[i]!.Value);
                    Assert.Single(got);
                    Assert.Equal((1000L + i, $"ms-{i}-s{storePattern[i]}", i + 1), got[0]);
                }
            }
            finally
            {
                for (int i = 0; i < multiLoaded.Length; i++)
                {
                    multiLoaded[i]?.Dispose();
                }
            }

            ClearTempAllocations(stores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadBufferPagesDirectBatchAsync_MultiStoreFaultNullSlotAndCancel_CleansUpAllOrNothing()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "batch_fault", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("fault");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // Subcase A: Store 0 succeeds, Store 1 faults asynchronously -> Store 0 pages disposed, loaded all null.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        await Task.Yield();
                        throw new IOException("injected store-1 batch fault");
                    }
                };
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                var refs = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[0], 0, new[] { (1L, "a", 1) }, env.Allocator),
                    StoreSortedPage(stores[1], 1, new[] { (2L, "b", 1) }, env.Allocator),
                    StoreSortedPage(stores[0], 0, new[] { (3L, "c", 1) }, env.Allocator),
                    StoreSortedPage(stores[1], 1, new[] { (4L, "d", 1) }, env.Allocator)
                };
                var loaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[refs.Count];

                await Assert.ThrowsAsync<IOException>(async () =>
                    await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, refs, loaded, CancellationToken.None));

                Assert.All(loaded, slot => Assert.False(slot.HasValue));
                // Free store 1's unread entries (since the injected mock threw before reading them).
                realStores[1].Staging.FreeBufferPageDirect(refs[1].PageId);
                realStores[1].Staging.FreeBufferPageDirect(refs[3].PageId);
            }

            // Subcase B: Null-slot validation on single-store and multi-store paths disposes all loaded pages.
            {
                var f0 = new FaultingStagingTree(realStores[0])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                        // Dispose and null out last slot to simulate a broken staging implementation.
                        res[ids.Length - 1]?.Dispose();
                        res[ids.Length - 1] = null;
                    }
                };
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                // Single-store null-slot check.
                var singleRefs = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[0], 0, new[] { (10L, "x", 1) }, env.Allocator),
                    StoreSortedPage(stores[0], 0, new[] { (11L, "y", 1) }, env.Allocator)
                };
                var singleLoaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[2];
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, singleRefs, singleLoaded, CancellationToken.None));
                Assert.All(singleLoaded, slot => Assert.False(slot.HasValue));

                // Multi-store null-slot check (Store 1 valid, Store 0 returns a null slot).
                var multiRefs = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[0], 0, new[] { (20L, "m0", 1) }, env.Allocator),
                    StoreSortedPage(stores[1], 1, new[] { (21L, "m1", 1) }, env.Allocator),
                    StoreSortedPage(stores[0], 0, new[] { (22L, "m2", 1) }, env.Allocator)
                };
                var multiLoaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[3];
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, multiRefs, multiLoaded, CancellationToken.None));
                Assert.All(multiLoaded, slot => Assert.False(slot.HasValue));
            }

            // Subcase C: Pre-canceled CancellationToken throws immediately without issuing store reads.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                var refs = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[0], 0, new[] { (30L, "c0", 1) }, env.Allocator),
                    StoreSortedPage(stores[1], 1, new[] { (31L, "c1", 1) }, env.Allocator)
                };
                var loaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[2];
                using var cts = new CancellationTokenSource();
                cts.Cancel();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, refs, loaded, cts.Token));
                Assert.Equal(0, f0.BatchReadCallCount);
                Assert.Equal(0, f1.BatchReadCallCount);
                realStores[0].Staging.FreeBufferPageDirect(refs[0].PageId);
                realStores[1].Staging.FreeBufferPageDirect(refs[1].PageId);
            }

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadPagesAsync_SpillStore_UsesBatchPathWithoutWorkerTasksOrBudget()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "readpages_batch", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("rp");
            var rejectingScheduler = new RejectingTaskScheduler();
            var budget = new BEpsilonTreeStage.SpillWorkerBudget(4);

            await using (var stage = new BEpsilonTreeStage(
                client,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                "rp_stage",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 64 * 1024,
                rejectingScheduler))
            {
                stage.SpillWorkerBudgetForTests = budget;

                // Spill 10 separate direct pages (>= 4 so legacy path would acquire worker budget and call QueueTask).
                var expected = new List<(long Key, string Payload, int Weight)>();
                for (int p = 0; p < 10; p++)
                {
                    var rows = new List<(long, string, int)>
                    {
                        (p * 10L + 1, $"p{p}-a", 1),
                        (p * 10L + 2, $"p{p}-b", 1)
                    };
                    expected.AddRange(rows);
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                }

                // Combine all 10 pages into one work item and drain via DrainWorkItemDirectAsync -> ReadPagesAsync.
                var allPages = new List<BEpsilonBufferPageRef>(10);
                long totalBytes = 0;
                long totalRows = 0;
                while (true)
                {
                    var item = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    if (item == null)
                    {
                        break;
                    }
                    allPages.AddRange(item.Pages);
                    totalBytes += item.ByteSize;
                    totalRows += item.RowCount;
                    stage.ReleaseInFlightBytes(item.ByteSize);
                }
                Assert.Equal(10, allPages.Count);

                var actual = new List<(long Key, string Payload, int Weight)>();
                await stage.DrainWorkItemDirectAsync(
                    new BEpsilonWorkItem(allPages, totalRows, totalBytes),
                    (chunk, ct) =>
                    {
                        CollectChunkRows(chunk, actual);
                        return Task.CompletedTask;
                    },
                    env.Allocator,
                    CancellationToken.None);

                Assert.Equal(expected, actual);
                Assert.Equal(0, rejectingScheduler.QueueTaskCount);
                Assert.Equal(0, budget.Active);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public void LookaheadFilter_DefersWithoutStealing_AndPreventsOuterNullableFallthrough()
        {
            using var opMem = new StreamMemoryManager($"d2_filter_{Guid.NewGuid():N}");
            using var meter = new Meter($"d2_filter_{Guid.NewGuid():N}");
            var allocator = new OperatorMemoryManager("d2_filter", "op", meter, opMem);

            const long mb = 1024L * 1024L;
            const long baseDirect = 4L * mb;
            const long budget = 8L * mb;
            const long minPageFloor = 16L * 1024L;

            // 1. RejectInternalCascades leaves L2 bucket untouched (P2 #13: never stolen into InFlight).
            {
                var buckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 2L * mb,
                    globalMaxBufferedBytes: 64L * mb,
                    bufferPageTargetBytes: 128 * 1024,
                    maxGroupFlushBytes: 12L * mb,
                    internalFlushBytes: 4L * mb);
                var wb = CreateIntStringBatch(new[] { (1L, "a", 1) }, allocator);
                try
                {
                    using var inc = WrapIncoming(wb, 5L * mb, allocator);
                    var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                    var touched = new List<BEpsilonBucket>();
                    var touchedSet = new HashSet<long>();
                    buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                    var spill = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill, out _);
                    buckets.CommitSpilledPages(
                        spill,
                        new[] { new List<BEpsilonBufferPageRef> { new(100, 0, 5L * mb, 100), new(101, 0, 5L * mb, 100) } },
                        new long[1],
                        new[] { 10L * mb },
                        isFinalWatermarkFlush: false);

                    long bufferedBefore = buckets.TotalBufferedBytes;
                    var rejectCascades = new BEpsilonLookaheadFilter(rejectInternalCascades: true);

                    Assert.Null(buckets.TryTakeNextBucketForLookahead(in rejectCascades));
                    Assert.Null(buckets.TryTakeNextBucketForLookaheadOuterNullable(in rejectCascades));
                    Assert.Equal(0L, buckets.InFlightBytes);
                    Assert.Equal(bufferedBefore, buckets.TotalBufferedBytes);

                    // Non-lookahead path still takes the L2 bucket immediately.
                    var taken = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(taken);
                    Assert.Equal(2, taken!.HeightAboveLeaves);
                    buckets.ReleaseInFlightBytes(taken.ByteSize, taken);
                }
                finally
                {
                    wb.Return();
                }
            }

            // 2. Below-50% budget deferral + falsifiable OuterNullable non-fallthrough (B1 strictly older than B0).
            {
                long fakeTicks = 100;
                var buckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 4L * mb,
                    globalMaxBufferedBytes: 64L * mb,
                    bufferPageTargetBytes: 128 * 1024,
                    maxGroupFlushBytes: 12L * mb,
                    internalFlushBytes: 16L * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                var wb = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, allocator);
                try
                {
                    using var inc = WrapIncoming(wb, 10L * mb, allocator);
                    var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                    var ordered = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        slices,
                        new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 20, 10, 1, 1) },
                        new List<long> { 10, 20 },
                        parentId: 1,
                        groupSize: 1,
                        ordered);
                    var spill = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(ordered, spill, out _);
                    Assert.Equal(2, spill.Count);
                    var spB0 = spill.Single(s => s.Target.MemberChildIds.Contains(10));
                    var spB1 = spill.Single(s => s.Target.MemberChildIds.Contains(20));

                    // Commit sub-threshold B1 FIRST at tick 100 so it is strictly older than B0 (tick 200);
                    // if OuterNullable fell through on deferral, TryStealSubThresholdOuterNullableLocked would pick B1!
                    fakeTicks = 100;
                    buckets.CommitSpilledPages(
                        new List<BEpsilonSpillWorkItem> { spB1 },
                        new[] { new List<BEpsilonBufferPageRef> { new(3, 0, 512 * 1024, 10) } },
                        new long[1],
                        new[] { 512L * 1024 },
                        isFinalWatermarkFlush: false);
                    fakeTicks = 200;
                    buckets.CommitSpilledPages(
                        new List<BEpsilonSpillWorkItem> { spB0 },
                        new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 5L * mb, 50), new(2, 0, 5L * mb, 50) } },
                        new long[1],
                        new[] { 10L * mb },
                        isFinalWatermarkFlush: false);

                    long bufferedBefore = buckets.TotalBufferedBytes;

                    // Case A: current holds 2.8 MiB (availNow=5.2 MiB, availAfterCurrent=8 MiB); B0 wants 6 MiB extra -> defer!
                    var deferFilter = new BEpsilonLookaheadFilter(
                        rejectInternalCascades: true,
                        checkMergeBudget: true,
                        baseDirectBytes: baseDirect,
                        minEstimatedDirectPageBytes: minPageFloor,
                        availableNowBytes: (long)(5.2 * mb),
                        availableAfterCurrentBytes: budget);
                    Assert.Null(buckets.TryTakeNextBucketForLookahead(in deferFilter));
                    Assert.Null(buckets.TryTakeNextBucketForLookaheadOuterNullable(in deferFilter));
                    Assert.Equal(0L, buckets.InFlightBytes);
                    Assert.Equal(bufferedBefore, buckets.TotalBufferedBytes);

                    // Case B: another operator holds 3.2 MiB, current holds 0.8 MiB -> availNow=4.0 MiB, availAfterCurrent=4.8 MiB.
                    // B0 wants 6 MiB > 4.8 MiB and Hybrid is already feasible (>= 4 MiB) -> do NOT defer.
                    var crossOpFilter = new BEpsilonLookaheadFilter(
                        rejectInternalCascades: true,
                        checkMergeBudget: true,
                        baseDirectBytes: baseDirect,
                        minEstimatedDirectPageBytes: minPageFloor,
                        availableNowBytes: 4L * mb,
                        availableAfterCurrentBytes: (long)(4.8 * mb));
                    var takenCross = buckets.TryTakeNextBucketForLookahead(in crossOpFilter);
                    Assert.NotNull(takenCross);
                    Assert.Equal(10L * mb, takenCross!.ByteSize);
                    buckets.ReleaseInFlightBytes(takenCross.ByteSize, takenCross);
                }
                finally
                {
                    wb.Return();
                }
            }

            // 2b. Step-3 elevator sweep: two ready distinguishable L1 buckets -> rejecting B0 must NOT advance _elevatorCursor.
            {
                var buckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 8L * mb,
                    globalMaxBufferedBytes: 16L * mb,
                    bufferPageTargetBytes: 128 * 1024,
                    maxGroupFlushBytes: 24L * mb,
                    internalFlushBytes: 32L * mb);
                var wb = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, allocator);
                try
                {
                    using var inc = WrapIncoming(wb, 20L * mb, allocator);
                    var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                    var ordered = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        slices,
                        new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 20, 10, 1, 1) },
                        new List<long> { 10, 20 },
                        parentId: 1,
                        groupSize: 1,
                        ordered);
                    var spill = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(ordered, spill, out _);
                    Assert.Equal(2, spill.Count);
                    var sp0 = spill.Single(s => s.Target.MemberChildIds.Contains(10));
                    var sp1 = spill.Single(s => s.Target.MemberChildIds.Contains(20));
                    // Both at 10 MiB (>= l1FlushBytes 8 MiB, < hot-preempt 24 MiB) so selection runs through Step 3 elevator cursor.
                    buckets.CommitSpilledPages(
                        new List<BEpsilonSpillWorkItem> { sp0, sp1 },
                        new[]
                        {
                            new List<BEpsilonBufferPageRef> { new(101, 0, 5L * mb, 50), new(102, 0, 5L * mb, 50) },
                            new List<BEpsilonBufferPageRef> { new(201, 0, 5L * mb, 50), new(202, 0, 5L * mb, 50) }
                        },
                        new long[2],
                        new[] { 10L * mb, 10L * mb },
                        isFinalWatermarkFlush: false);

                    Assert.Equal(0, buckets.ElevatorCursorForTests);
                    var deferFilter = new BEpsilonLookaheadFilter(
                        rejectInternalCascades: true,
                        checkMergeBudget: true,
                        baseDirectBytes: baseDirect,
                        minEstimatedDirectPageBytes: minPageFloor,
                        availableNowBytes: 5L * mb,
                        availableAfterCurrentBytes: budget);
                    Assert.Null(buckets.TryTakeNextBucketForLookahead(in deferFilter));
                    Assert.Equal(0, buckets.ElevatorCursorForTests);
                    Assert.Equal(0L, buckets.InFlightBytes);

                    // Next unfiltered take must STILL select bucket 0 (page IDs 101..102), not bucket 1!
                    var first = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(first);
                    Assert.Equal(101L, first!.Pages[0].PageId);
                    Assert.Equal(1, buckets.ElevatorCursorForTests);
                    buckets.ReleaseInFlightBytes(first.ByteSize, first);
                }
                finally
                {
                    wb.Return();
                }
            }

            // 2c. Sub-threshold OuterNullable filter enforcement (when TryStealNextBucketLocked returns null with deferredByFilter == false).
            {
                var buckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 20L * mb,
                    globalMaxBufferedBytes: 128L * mb,
                    bufferPageTargetBytes: 128 * 1024,
                    maxGroupFlushBytes: 24L * mb,
                    internalFlushBytes: 40L * mb);
                var wb = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, allocator);
                try
                {
                    using var inc = WrapIncoming(wb, 10L * mb, allocator);
                    var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                    var ordered = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        slices,
                        new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1) },
                        new List<long> { 10 },
                        parentId: 1,
                        groupSize: 1,
                        ordered);
                    var spill = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(ordered, spill, out _);
                    // Sub-threshold L1 (9 MiB < minIdleL1 = 10 MiB) wants 5 MiB extra -> rejected by filter in TryStealSubThresholdOuterNullableLocked.
                    buckets.CommitSpilledPages(
                        spill,
                        new[] { new List<BEpsilonBufferPageRef> { new(301, 0, 4L * mb, 50), new(302, 0, 5L * mb, 50) } },
                        new long[1],
                        new[] { 9L * mb },
                        isFinalWatermarkFlush: false);

                    var deferSubFilter = new BEpsilonLookaheadFilter(
                        rejectInternalCascades: true,
                        checkMergeBudget: true,
                        baseDirectBytes: baseDirect,
                        minEstimatedDirectPageBytes: minPageFloor,
                        availableNowBytes: 4L * mb,
                        availableAfterCurrentBytes: 6L * mb);
                    Assert.Null(buckets.TryTakeNextBucketForLookaheadOuterNullable(in deferSubFilter));
                    Assert.Equal(0L, buckets.InFlightBytes);
                }
                finally
                {
                    wb.Return();
                }

                // Also verify sub-threshold L2 internal bucket is rejected by RejectInternalCascades in TryStealSubThresholdOuterNullableLocked.
                var bucketsL2 = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 20L * mb,
                    globalMaxBufferedBytes: 128L * mb,
                    bufferPageTargetBytes: 128 * 1024,
                    maxGroupFlushBytes: 24L * mb,
                    internalFlushBytes: 40L * mb);
                var wb2 = CreateIntStringBatch(new[] { (1L, "a", 1) }, allocator);
                try
                {
                    using var inc2 = WrapIncoming(wb2, 1L * mb, allocator);
                    var touched = new List<BEpsilonBucket>();
                    var touchedSet = new HashSet<long>();
                    bucketsL2.AttachRoutedInternalSlices(
                        new List<BEpsilonMemSlice> { new(inc2, 0, 1) },
                        new List<(int, long, long, int, int)> { (0, 501, -1, 0, 1) },
                        parentId: 1,
                        childHeight: 2,
                        touched,
                        touchedSet);
                    var spill2 = new List<BEpsilonSpillWorkItem>();
                    bucketsL2.RefreshOrderAndDetachSpillWork(new List<long>(), spill2, out _);
                    bucketsL2.CommitSpilledPages(
                        spill2,
                        new[] { new List<BEpsilonBufferPageRef> { new(401, 0, 1L * mb, 10) } },
                        new long[1],
                        new[] { 1L * mb },
                        isFinalWatermarkFlush: false);

                    var rejectCascades = new BEpsilonLookaheadFilter(rejectInternalCascades: true);
                    Assert.Null(bucketsL2.TryTakeNextBucketForLookaheadOuterNullable(in rejectCascades));
                    Assert.Equal(0L, bucketsL2.InFlightBytes);
                }
                finally
                {
                    wb2.Return();
                }
            }

            // 2d. Direct CanAccept unit checks: MinEstimatedDirectPageBytes floor, PrepareBucketAsync gates (F13), and direct-already-fits guard.
            {
                // Floor: 400 tiny pages => 400 * 16 KiB = 6.25 MiB (extra = 2.25 MiB); availNow=1 MiB, availAfter=3 MiB => defer.
                var floorFilter = new BEpsilonLookaheadFilter(
                    rejectInternalCascades: true,
                    checkMergeBudget: true,
                    baseDirectBytes: baseDirect,
                    minEstimatedDirectPageBytes: minPageFloor,
                    availableNowBytes: 1L * mb,
                    availableAfterCurrentBytes: 3L * mb);
                Assert.False(floorFilter.CanAccept(heightAboveLeaves: 1, pageCount: 400, byteSize: 400 * 64));

                // F13 gate 1: pageCount > ProductionMaxMergeRamPages cannot full-direct merge; Hybrid already feasible (availNow=20 MiB >= 4 MiB) -> accept.
                var overPagesFilter = new BEpsilonLookaheadFilter(
                    rejectInternalCascades: true,
                    checkMergeBudget: true,
                    baseDirectBytes: baseDirect,
                    minEstimatedDirectPageBytes: minPageFloor,
                    availableNowBytes: 20L * mb,
                    availableAfterCurrentBytes: 30L * mb);
                Assert.True(overPagesFilter.CanAccept(heightAboveLeaves: 1, pageCount: BEpsilonTreeStage.ProductionMaxMergeRamPages + 100, byteSize: 30L * mb));

                // F13 gate 2: est > 128 MiB cannot full-direct merge; Hybrid already feasible -> accept.
                var overBytesFilter = new BEpsilonLookaheadFilter(
                    rejectInternalCascades: true,
                    checkMergeBudget: true,
                    baseDirectBytes: baseDirect,
                    minEstimatedDirectPageBytes: minPageFloor,
                    availableNowBytes: 60L * mb,
                    availableAfterCurrentBytes: 64L * mb);
                Assert.True(overBytesFilter.CanAccept(heightAboveLeaves: 1, pageCount: 800, byteSize: 150L * mb));

                // F13 gate 3: extra (71 MiB) > availableAfterCurrent (64 MiB), Hybrid already feasible (63 >= 4 MiB) -> accept.
                var overLimitFilter = new BEpsilonLookaheadFilter(
                    rejectInternalCascades: true,
                    checkMergeBudget: true,
                    baseDirectBytes: baseDirect,
                    minEstimatedDirectPageBytes: minPageFloor,
                    availableNowBytes: 63L * mb,
                    availableAfterCurrentBytes: 64L * mb);
                Assert.True(overLimitFilter.CanAccept(heightAboveLeaves: 1, pageCount: 600, byteSize: 75L * mb));

                // Edge: full direct ALREADY fits now (extra=1 MiB <= availNow=3.5 MiB) even though availNow < base (4 MiB) -> accept!
                var alreadyFitsFilter = new BEpsilonLookaheadFilter(
                    rejectInternalCascades: true,
                    checkMergeBudget: true,
                    baseDirectBytes: baseDirect,
                    minEstimatedDirectPageBytes: minPageFloor,
                    availableNowBytes: 7L * mb / 2,
                    availableAfterCurrentBytes: 9L * mb / 2);
                Assert.True(alreadyFitsFilter.CanAccept(heightAboveLeaves: 1, pageCount: 50, byteSize: 5L * mb));
            }

            // 3. Direct queue respects filter without dequeuing when deferred, and accepts when budget fits.
            {
                var buckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 4L * mb,
                    globalMaxBufferedBytes: 64L * mb,
                    bufferPageTargetBytes: 128 * 1024);
                var directItem = new BEpsilonWorkItem(
                    new List<BEpsilonBufferPageRef> { new(1, 0, 5L * mb, 50), new(2, 0, 5L * mb, 50) },
                    rowCount: 100,
                    byteSize: 10L * mb);
                buckets.EnqueueDirectItem(directItem, isFinalWatermarkFlush: false);

                var deferFilter = new BEpsilonLookaheadFilter(
                    rejectInternalCascades: true,
                    checkMergeBudget: true,
                    baseDirectBytes: baseDirect,
                    minEstimatedDirectPageBytes: minPageFloor,
                    availableNowBytes: 5L * mb,
                    availableAfterCurrentBytes: budget);
                Assert.Null(buckets.TryTakeNextBucketForLookahead(in deferFilter));
                Assert.Equal(0L, buckets.InFlightBytes);
                Assert.Equal(10L * mb, buckets.TotalBufferedBytes);

                var acceptFilter = new BEpsilonLookaheadFilter(
                    rejectInternalCascades: true,
                    checkMergeBudget: true,
                    baseDirectBytes: baseDirect,
                    minEstimatedDirectPageBytes: minPageFloor,
                    availableNowBytes: 6L * mb,
                    availableAfterCurrentBytes: budget);
                var taken = buckets.TryTakeNextBucketForLookahead(in acceptFilter);
                Assert.NotNull(taken);
                Assert.Equal(10L * mb, taken!.ByteSize);
                buckets.ReleaseInFlightBytes(taken.ByteSize, taken);
            }

            Assert.Equal(0L, opMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(0)] // RunContinuousElevatorProducerAsync
        [InlineData(1)] // RunContinuousElevatorProducerOuterAsync (preserved)
        [InlineData(2)] // RunContinuousElevatorProducerOuterAsync (nullable)
        public async Task ContinuousProducer_Below50PercentBudget_DefersLookaheadAndAvoidsPass1Compaction(int producerMode)
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, $"defer_m{producerMode}", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 8L * mb; // baseDirect = 4 MiB; budget = 8 MiB
            var budgetClient = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("defer"), budgetBytes);

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                $"defer_m{producerMode}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 2L * mb,
                globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes,
                TaskScheduler.Default,
                emitChunkRows: 8))
            {
                // Bucket 0: 54 pages x ~128 KiB ≈ 6.8 MiB -> needs ~2.8 MiB extra (35% < 50% budget!).
                // Bucket 1: 80 pages x ~128 KiB ≈ 10.0 MiB -> needs ~6.0 MiB extra (75% of budget; 35%+75% > 100%).
                string payload = new string('p', 4000);
                async Task<(BEpsilonWorkItem Item, int Rows)> BuildDirectBucketAsync(int pageCount, long keyBase)
                {
                    var pages = new List<BEpsilonBufferPageRef>(pageCount);
                    long bytes = 0;
                    int rows = 0;
                    for (int p = 0; p < pageCount; p++)
                    {
                        var pageRows = new List<(long, string, int)>(32);
                        for (int r = 0; r < 32; r++)
                        {
                            pageRows.Add((keyBase + p * 100L + r, $"{payload}-{p:D2}-{r:D2}", 1));
                        }
                        var wb = CreateIntStringBatch(pageRows, env.Allocator);
                        try
                        {
                            stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + pageRows.Count * sizeof(int));
                        }
                        finally
                        {
                            wb.Return();
                        }
                        var plan = stage.DetachLiveBatchesToPlan();
                        plan.DirectLeafFallback = true;
                        await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);

                        var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                        Assert.NotNull(stolen);
                        pages.AddRange(stolen!.Pages);
                        bytes += stolen.ByteSize;
                        rows += (int)stolen.RowCount;
                        stage.ReleaseInFlightBytes(stolen.ByteSize);
                    }
                    return (new BEpsilonWorkItem(pages, rows, bytes), rows);
                }

                var (bucket0, rows0) = await BuildDirectBucketAsync(54, 1_000_000L);
                var (bucket1, rows1) = await BuildDirectBucketAsync(80, 2_000_000L);

                // Precondition check: bucket0 extra lease is strictly below 50% of budget so #1422 alone would allow lookahead.
                long baseDirectBytes = 32L * pageTargetBytes;
                long extra0 = Math.Max(bucket0.ByteSize, bucket0.Pages.Count * 16L * 1024) - baseDirectBytes;
                long extra1 = Math.Max(bucket1.ByteSize, bucket1.Pages.Count * 16L * 1024) - baseDirectBytes;
                Assert.True(extra0 > 0 && extra0 < budgetBytes / 2, $"Expected 0 < extra0 ({extra0}) < 50% budget ({budgetBytes / 2}).");
                Assert.True(extra0 + extra1 > budgetBytes && extra1 <= budgetBytes, $"Expected extra0+extra1 ({extra0 + extra1}) > budget ({budgetBytes}) >= extra1 ({extra1}).");

                long subThresholdBytes = 0;
                int subThresholdRows = 0;
                if (producerMode == 2)
                {
                    // Stage a small sub-threshold L1 bucket to verify OuterNullable does not fall through while Bucket 1 is deferred.
                    var (subItem, subRows) = await BuildDirectBucketAsync(1, 3_000_000L);
                    subThresholdBytes = subItem.ByteSize;
                    subThresholdRows = subRows;
                    var wbSub = CreateIntStringBatch(new[] { (3_000_000L, "sub", 1) }, env.Allocator);
                    try
                    {
                        using var incSub = WrapIncoming(wbSub, subItem.ByteSize, env.Allocator);
                        var orderedSub = new List<long>();
                        stage.BucketsForTests.AttachRoutedToL1Buckets(
                            new List<BEpsilonMemSlice> { new(incSub, 0, 1) },
                            new List<(int, long, long, int, int)> { (0, 99, -1, 0, 1) },
                            new List<long> { 99 },
                            parentId: 1,
                            groupSize: 1,
                            orderedSub);
                        var spillSub = new List<BEpsilonSpillWorkItem>();
                        stage.BucketsForTests.RefreshOrderAndDetachSpillWork(orderedSub, spillSub, out _);
                        stage.BucketsForTests.CommitSpilledPages(
                            spillSub,
                            new[] { subItem.Pages },
                            new long[1],
                            new[] { subItem.ByteSize },
                            isFinalWatermarkFlush: false);
                    }
                    finally
                    {
                        wbSub.Return();
                    }
                }

                stage.BucketsForTests.EnqueueDirectItem(bucket0, isFinalWatermarkFlush: false);
                stage.BucketsForTests.EnqueueDirectItem(bucket1, isFinalWatermarkFlush: false);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var writer = new NotifyingChannelWriter<BEpsilonChunkResult>(ch.Writer);
                Task producer = producerMode switch
                {
                    0 => stage.RunContinuousElevatorProducerAsync(writer, env.Allocator, CancellationToken.None),
                    1 => stage.RunContinuousElevatorProducerOuterAsync(writer, env.Allocator, drainIdleSubThreshold: false, onProducerParkedIdle: null, CancellationToken.None),
                    _ => stage.RunContinuousElevatorProducerOuterAsync(writer, env.Allocator, drainIdleSubThreshold: true, onProducerParkedIdle: null, CancellationToken.None)
                };

                await writer.BlockedOnFull.Task.WaitAsync(TimeSpan.FromSeconds(30));

                // Lookahead must have deferred Bucket 1 without stealing it (or falling through to sub-threshold L1 in OuterNullable).
                Assert.Equal(bucket0.ByteSize, stage.InFlightBytes);
                Assert.Equal(bucket1.ByteSize + subThresholdBytes, stage.TotalBufferedBytes);
                Assert.Equal(extra0, budgetClient.MergeMemoryInUseBytes);

                stage.MarkDrainingToWatermark();
                int drainedRows = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null)
                    {
                        drainedRows += item.Chunk.Count;
                        item.Chunk.Return();
                    }
                    if (item.ReleaseBytes > 0)
                    {
                        stage.ReleaseInFlightBytes(item.ReleaseBytes);
                    }
                }
                await producer;

                Assert.Equal(rows0 + rows1 + subThresholdRows, drainedRows);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
                Assert.Equal(0, stage.HybridPass1CompactionCountForTests);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                Assert.Equal(2, budgetClient.SuccessfulAcquireCount);
                Assert.Equal(2, budgetClient.ReleaseCount);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_HybridPartialPass1_KeepsBudgetPagesAsDirectRunsAndCompactsOnlyExcess()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "hybrid_ok", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 10L * mb; // baseDirect = 4 MiB; hybridCeiling = (10 MiB - 1) / 2; full-direct ceiling = 14 MiB
            var budgetClient = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("hybrid"), budgetBytes);

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                "hybrid_ok",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 2L * mb,
                globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes,
                TaskScheduler.Default))
            {
                // Stage 120 pages x ~128 KiB (~15 MiB total > 4 MiB + 10 MiB full-direct limit) with overlapping keys across kept & excess ranges.
                const int pageCount = 120;
                string pad = new string('h', 3900);
                var expected = new SortedDictionary<(long Key, string Payload), int>();
                var allPages = new List<BEpsilonBufferPageRef>(pageCount);
                long totalBytes = 0;
                long totalRows = 0;

                for (int p = 0; p < pageCount; p++)
                {
                    var pageRows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++)
                    {
                        // Overlap keys across pages p and p+60 to test weight folding across kept direct runs and compacted excess runs.
                        long key = (p % 60) * 100L + r;
                        string val = (r == 0 && p >= 60) ? $"{pad}-shared-{key:D4}" : $"{pad}-{(r == 0 ? $"shared-{key:D4}" : $"p{p:D2}-r{r:D2}")}";
                        int weight = (r == 1 && p >= 60) ? -1 : 1;
                        if (r == 1)
                        {
                            val = $"{pad}-cancel-{key:D4}";
                        }
                        pageRows.Add((key, val, weight));
                        var dictKey = (key, val);
                        expected[dictKey] = (expected.TryGetValue(dictKey, out int cur) ? cur : 0) + weight;
                    }
                    pageRows.Sort((a, b) => a.Item1 != b.Item1 ? a.Item1.CompareTo(b.Item1) : string.CompareOrdinal(a.Item2, b.Item2));

                    var wb = CreateIntStringBatch(pageRows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + pageRows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);

                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    allPages.AddRange(stolen!.Pages);
                    totalBytes += stolen.ByteSize;
                    totalRows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }

                // Remove zero-weight canceled keys from expected map.
                foreach (var k in expected.Where(kv => kv.Value == 0).Select(kv => kv.Key).ToList())
                {
                    expected.Remove(k);
                }

                Assert.Equal(pageCount, allPages.Count);
                Assert.True(totalBytes > 14L * mb, $"Expected totalBytes ({totalBytes}) > 14 MiB to exceed full-direct budget.");

                var actual = new List<(long Key, string Payload, int Weight)>();
                await stage.DrainWorkItemDirectAsync(
                    new BEpsilonWorkItem(allPages, totalRows, totalBytes),
                    (chunk, ct) =>
                    {
                        CollectChunkRows(chunk, actual);
                        return Task.CompletedTask;
                    },
                    env.Allocator,
                    CancellationToken.None);

                Assert.Equal(1, stage.HybridPass1CompactionCountForTests);
                Assert.Equal(1, stage.Pass1CompactionCountForTests);
                Assert.True(stage.Pass1PagesWrittenForTests > 0 && stage.Pass1PagesWrittenForTests < 85,
                    $"Expected hybrid Pass-1 to write only excess pages (<85), wrote {stage.Pass1PagesWrittenForTests}.");
                Assert.True(budgetClient.PeakInUseBytes > 4L * mb && budgetClient.PeakInUseBytes <= 5L * mb,
                    $"Expected hybrid lease in (4 MiB, 5 MiB], got {budgetClient.PeakInUseBytes}.");
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                Assert.Equal(1, budgetClient.SuccessfulAcquireCount);
                Assert.Equal(1, budgetClient.ReleaseCount);

                // Verify exact sorted order and folded weights.
                Assert.Equal(expected.Count, actual.Count);
                int idx = 0;
                foreach (var kv in expected)
                {
                    Assert.Equal((kv.Key.Key, kv.Key.Payload, kv.Value), actual[idx++]);
                }

                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_HybridPartialPass1_CancelDuringExcessCompaction_ReleasesLeaseAndFreesKeptPages()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "hybrid_cancel", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 10L * mb; // hybridCeiling = (10 MiB - 1) / 2; full-direct ceiling = 14 MiB
            using var cts = new CancellationTokenSource();
            var budgetClient = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("hybrid_c"), budgetBytes)
            {
                // Cancel the moment Hybrid Partial Pass-1 succeeds in acquiring keepBytes.
                OnAcquireAttempt = (_, succeeded) =>
                {
                    if (succeeded)
                    {
                        cts.Cancel();
                    }
                }
            };
            var freedPages = new ConcurrentBag<long>();
            var client = new InterceptingEphemeralTreeClient(budgetClient, (_, tree) =>
            {
                var wrapper = new FaultingStagingTree(tree)
                {
                    OnFree = pageId => freedPages.Add(pageId)
                };
                return wrapper;
            });

            await using (var stage = new BEpsilonTreeStage(
                client,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                "hybrid_cancel",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 2L * mb,
                globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes,
                TaskScheduler.Default))
            {
                const int pageCount = 120;
                string pad = new string('c', 3900);
                var allPages = new List<BEpsilonBufferPageRef>(pageCount);
                long totalBytes = 0;
                long totalRows = 0;

                for (int p = 0; p < pageCount; p++)
                {
                    var pageRows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++)
                    {
                        pageRows.Add((p * 100L + r, $"{pad}-{p:D2}-{r:D2}", 1));
                    }
                    var wb = CreateIntStringBatch(pageRows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + pageRows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);

                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    allPages.AddRange(stolen!.Pages);
                    totalBytes += stolen.ByteSize;
                    totalRows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }

                // Enqueue and steal so InFlightBytes == totalBytes > 0 before DrainWorkItemDirectAsync.
                var workItem = new BEpsilonWorkItem(allPages, totalRows, totalBytes);
                stage.BucketsForTests.EnqueueDirectItem(workItem, isFinalWatermarkFlush: false);
                var inFlightItem = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(inFlightItem);
                Assert.Equal(totalBytes, stage.InFlightBytes);

                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    await stage.DrainWorkItemDirectAsync(
                        inFlightItem!,
                        (chunk, ct) => Task.CompletedTask,
                        env.Allocator,
                        cts.Token));

                // Pin kept + excess spill freeing BEFORE ResetForNextWatermark.
                var freedSet = freedPages.ToHashSet();
                foreach (var pr in allPages)
                {
                    Assert.Contains(pr.PageId, freedSet);
                }
                Assert.Equal(1, budgetClient.SuccessfulAcquireCount);
                Assert.Equal(1, budgetClient.ReleaseCount);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                Assert.Equal(0L, stage.InFlightBytes);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_HybridPartialPass1_ManyTinyPages_RespectsPageFloorAndBatchLimit()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "hybrid_tiny", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 10L * mb; // baseDirect = 4 MiB; hybridCeiling = (10 MiB - 1) / 2 = 5,242,879 B; 900 * 16 KiB = 14.4 MiB > 14 MiB -> Hybrid Partial Pass-1
            var budgetClient = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("hybrid_t"), budgetBytes);
            int maxPass1BatchPages = 0;
            HashSet<long>? excessPageIds = null;
            var client = new InterceptingEphemeralTreeClient(budgetClient, (_, tree) =>
            {
                var staging = (IBPlusTreeStaging<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>)tree;
                return new FaultingStagingTree(tree)
                {
                    OnBatchRead = (ids, res, ct) =>
                    {
                        var excessSet = Volatile.Read(ref excessPageIds);
                        if (excessSet != null && ids.Length > 0 && excessSet.Contains(ids.Span[0]))
                        {
                            int len = ids.Length;
                            int prev = Volatile.Read(ref maxPass1BatchPages);
                            while (len > prev && Interlocked.CompareExchange(ref maxPass1BatchPages, len, prev) != prev)
                            {
                                prev = Volatile.Read(ref maxPass1BatchPages);
                            }
                        }
                        return staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                    }
                };
            });

            await using (var stage = new BEpsilonTreeStage(
                client,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                "hybrid_tiny",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 2L * mb,
                globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes,
                TaskScheduler.Default))
            {
                const int tinyPages = 900;
                var allPages = new List<BEpsilonBufferPageRef>(tinyPages);
                long totalBytes = 0;

                for (int p = 0; p < tinyPages; p++)
                {
                    var wb = CreateIntStringBatch(new[] { ((long)p, $"t{p}", 1) }, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);

                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    allPages.AddRange(stolen!.Pages);
                    totalBytes += stolen.ByteSize;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }

                // Isolate Pass-1 batch-page tracking strictly to excess pages (159..899), excluding Pass-2 run[0] reads.
                Volatile.Write(ref excessPageIds, allPages.Skip(159).Select(p => p.PageId).ToHashSet());
                var actual = new List<(long Key, string Payload, int Weight)>(tinyPages);
                await stage.DrainWorkItemDirectAsync(
                    new BEpsilonWorkItem(allPages, tinyPages, totalBytes),
                    (chunk, ct) =>
                    {
                        CollectChunkRows(chunk, actual);
                        return Task.CompletedTask;
                    },
                    env.Allocator,
                    CancellationToken.None);

                Assert.Equal(1, stage.HybridPass1CompactionCountForTests);
                // floor((10 MiB - 1) / 2 / 32 KiB) = 159 kept pages = 5,210,112 B; both minKeepPageBytes=0 and minKeepPageBytes=16 KiB produce different leases!
                Assert.Equal(159L * (32 * 1024), budgetClient.PeakInUseBytes);
                Assert.True(stage.Pass1PagesWrittenForTests > 0, "Expected excess tiny pages to be compacted in Pass-1.");
                // 5,210,112 B / 16 KiB MinEstimatedDirectPageBytes = 318 pages max per Pass-1 excess read batch.
                Assert.InRange(maxPass1BatchPages, 32, 318);
                Assert.Equal(tinyPages, actual.Count);
                for (int i = 0; i < tinyPages; i++)
                {
                    Assert.Equal((i, $"t{i}", 1), actual[i]);
                }
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMerger_BatchedRunPrefetch_DrainsMultiPageRunsWithEmptyPagesAndSinglePageTail()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "stream_batch", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("sb");
            var stores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);
            Assert.True(BEpsilonTreeStage.AllStoresSupportBatchBufferPageRead(stores));

            var countingScheduler = new CountingTaskScheduler();
            var expected = new SortedDictionary<(long Key, string Payload), int>();

            // 2 multi-page runs (batchCap = 8):
            // Run 0: 11 pages -> page 0 empty (follow-up), page 5 empty (mid-run ReadyPages), page 10 is 1-page tail.
            // Run 1: 10 pages -> page 0 initial, pages 1..8 batch-8, page 9 is 1-page tail.
            var run0 = new List<BEpsilonBufferPageRef>(11);
            var run1 = new List<BEpsilonBufferPageRef>(10);

            for (int p = 0; p < 11; p++)
            {
                byte si = (byte)(p & 1);
                if (p == 0 || p == 5)
                {
                    run0.Add(StoreSortedPage(stores[si], si, Array.Empty<(long, string, int)>(), env.Allocator));
                    continue;
                }
                var rows = new List<(long, string, int)>(4);
                for (int r = 0; r < 4; r++)
                {
                    long k = p * 100L + r * 2;
                    string v = r == 0 ? $"shared-{k}" : $"r0-p{p}-{r}";
                    rows.Add((k, v, 1));
                    expected[(k, v)] = (expected.TryGetValue((k, v), out int cur) ? cur : 0) + 1;
                }
                run0.Add(StoreSortedPage(stores[si], si, rows, env.Allocator));
            }

            for (int p = 0; p < 10; p++)
            {
                byte si = (byte)((p + 1) & 1);
                var rows = new List<(long, string, int)>(4);
                for (int r = 0; r < 4; r++)
                {
                    long k = (p + 1) * 100L + r * 2 + (r == 0 ? 0 : 1);
                    string v = r == 0 ? $"shared-{k}" : $"r1-p{p}-{r}";
                    int w = (r == 0 && (p & 1) == 0) ? -1 : 1; // Half of shared keys cancel to 0 weight.
                    rows.Add((k, v, w));
                    expected[(k, v)] = (expected.TryGetValue((k, v), out int cur) ? cur : 0) + w;
                }
                run1.Add(StoreSortedPage(stores[si], si, rows, env.Allocator));
            }

            foreach (var k in expected.Where(kv => kv.Value == 0).Select(kv => kv.Key).ToList())
            {
                expected.Remove(k);
            }

            var actual = new List<(long Key, string Payload, int Weight)>();
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                stores,
                columnCount: 2,
                keyCol0: 0,
                remainingCols: new[] { 1 },
                keepZeroWeightTombstones: false,
                env.Allocator,
                CancellationToken.None,
                countingScheduler))
            {
                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(targetRows: 3, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                    if (res.Chunk == null && res.CanceledRows == 0)
                    {
                        break;
                    }
                    if (res.Chunk != null)
                    {
                        try
                        {
                            CollectChunkRows(res.Chunk, actual);
                        }
                        finally
                        {
                            res.Chunk.Return();
                        }
                    }
                }
            }

            // Batched prefetch dispatches one scheduler task per batch (far fewer than 18 single-page prefetch tasks).
            Assert.InRange(countingScheduler.QueueTaskCount, 2, 6);
            Assert.Equal(expected.Count, actual.Count);
            int idx = 0;
            foreach (var kv in expected)
            {
                Assert.Equal((kv.Key.Key, kv.Key.Payload, kv.Value), actual[idx++]);
            }

            ClearTempAllocations(stores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMerger_BatchedRunPrefetch_EarlyDisposeAsync_CleansUpInFlightAndReadyPages()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "stream_early", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("se");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            var secondBatchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondBatchGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int store0BatchCalls = 0;

            var f0 = new FaultingStagingTree(realStores[0])
            {
                OnBatchRead = async (ids, res, ct) =>
                {
                    int call = Interlocked.Increment(ref store0BatchCalls);
                    // Call 1: run[0] across runs. Call 2: first prefetch batch for run 0. Call 3: second prefetch batch -> gate it.
                    if (call == 3)
                    {
                        secondBatchStarted.TrySetResult();
                        await secondBatchGate.Task;
                    }
                    await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                }
            };
            var f1 = new FaultingStagingTree(realStores[1]);
            var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

            // Run 0 has 18 pages (all on store 0) so batch 1 reads pages 1..8 and triggers batch 2 (pages 9..16) once <=4 ready remain.
            // Run 1 has 10 pages (all on store 1) so multiPageRuns = 2 (batchCap = 8).
            var run0 = new List<BEpsilonBufferPageRef>(18);
            var run1 = new List<BEpsilonBufferPageRef>(10);
            for (int p = 0; p < 18; p++)
            {
                run0.Add(StoreSortedPage(stores[0], 0, new[] { (p * 10L, $"r0-{p}", 1) }, env.Allocator));
            }
            for (int p = 0; p < 10; p++)
            {
                run1.Add(StoreSortedPage(stores[1], 1, new[] { (10_000L + p * 10L, $"r1-{p}", 1) }, env.Allocator));
            }
            long unreadTailPageId = run0[17].PageId;

            var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                stores,
                columnCount: 2,
                keyCol0: 0,
                remainingCols: new[] { 1 },
                keepZeroWeightTombstones: false,
                env.Allocator,
                CancellationToken.None);

            // Read 6 rows from run 0 (consumes pages 0..5, leaving ReadyPages populated AND launching batch 2 gated in-flight).
            for (int i = 0; i < 6; i++)
            {
                var res = await merger.ReadNextChunkAsync(targetRows: 1, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                res.Chunk?.Return();
            }
            await secondBatchStarted.Task.WaitAsync(TimeSpan.FromSeconds(30));

            // Start DisposeAsync while batch 2 is still in-flight; assert DisposeAsync actually waits on InFlightTask before releasing the gate.
            var disposeTask = merger.DisposeAsync().AsTask();
            Assert.False(disposeTask.IsCompleted);
            secondBatchGate.TrySetResult();
            await disposeTask.WaitAsync(TimeSpan.FromSeconds(30));

            Assert.Contains(unreadTailPageId, f0.FreedPageIds);

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMerger_MoreThanEightMultiPageRuns_FallsBackToSinglePagePrefetch()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "stream_10runs", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("s10");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);
            var f0 = new FaultingStagingTree(realStores[0]);
            var f1 = new FaultingStagingTree(realStores[1]);
            var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

            const int runCount = 10;
            const int pagesPerRun = 3;
            var runs = new List<List<BEpsilonBufferPageRef>>(runCount);
            var expected = new List<(long Key, string Payload, int Weight)>();

            for (int r = 0; r < runCount; r++)
            {
                var run = new List<BEpsilonBufferPageRef>(pagesPerRun);
                for (int p = 0; p < pagesPerRun; p++)
                {
                    byte si = (byte)((r + p) & 1);
                    long k = p * 100L + r;
                    string v = $"run{r}-p{p}";
                    expected.Add((k, v, 1));
                    run.Add(StoreSortedPage(stores[si], si, new[] { (k, v, 1) }, env.Allocator));
                }
                runs.Add(run);
            }
            expected.Sort((a, b) => a.Key.CompareTo(b.Key));

            var actual = new List<(long Key, string Payload, int Weight)>();
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                runs,
                stores,
                columnCount: 2,
                keyCol0: 0,
                remainingCols: new[] { 1 },
                keepZeroWeightTombstones: false,
                env.Allocator,
                CancellationToken.None))
            {
                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(targetRows: 4, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                    if (res.Chunk == null && res.CanceledRows == 0)
                    {
                        break;
                    }
                    if (res.Chunk != null)
                    {
                        try
                        {
                            CollectChunkRows(res.Chunk, actual);
                        }
                        finally
                        {
                            res.Chunk.Return();
                        }
                    }
                }
            }

            // >8 multi-page runs on batch-capable stores use SharedWavePrefetch (batched wave reads, far fewer single reads than fallback).
            Assert.True(f0.BatchReadCallCount >= 2, $"Expected wave prefetch batch calls on store 0, got {f0.BatchReadCallCount}.");
            Assert.True(f1.BatchReadCallCount >= 2, $"Expected wave prefetch batch calls on store 1, got {f1.BatchReadCallCount}.");
            Assert.True(
                f0.SingleReadCallCount + f1.SingleReadCallCount < runCount * (pagesPerRun - 1) / 2,
                $"Expected wave prefetch to batch follow-up reads, got {f0.SingleReadCallCount + f1.SingleReadCallCount} single reads.");
            Assert.Equal(expected, actual);

            // When batch reads are unsupported, >8 multi-page runs fall back to single-page prefetch cleanly.
            var fb0 = new FaultingStagingTree(realStores[0]) { SupportsBatchOverride = false };
            var fb1 = new FaultingStagingTree(realStores[1]) { SupportsBatchOverride = false };
            var fallbackStores = new[] { WrapWriter(realStores[0], fb0), WrapWriter(realStores[1], fb1) };
            var fallbackRuns = new List<List<BEpsilonBufferPageRef>>(runCount);
            for (int r = 0; r < runCount; r++)
            {
                byte si = (byte)(r & 1);
                var run = new List<BEpsilonBufferPageRef>(pagesPerRun);
                for (int p = 0; p < pagesPerRun; p++)
                {
                    long k = p * 100L + r;
                    run.Add(StoreSortedPage(fallbackStores[si], si, new[] { (k, $"run{r}-p{p}", 1) }, env.Allocator));
                }
                fallbackRuns.Add(run);
            }
            var fallbackActual = new List<(long Key, string Payload, int Weight)>();
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                fallbackRuns, fallbackStores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
            {
                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(targetRows: 4, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                    if (res.Chunk == null && res.CanceledRows == 0) break;
                    if (res.Chunk != null)
                    {
                        try { CollectChunkRows(res.Chunk, fallbackActual); }
                        finally { res.Chunk.Return(); }
                    }
                }
            }
            Assert.Equal(0, fb0.BatchReadCallCount + fb1.BatchReadCallCount);
            Assert.Equal(runCount * pagesPerRun, fb0.SingleReadCallCount + fb1.SingleReadCallCount);
            Assert.Equal(expected, fallbackActual);

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMerger_CreateStreamingAsync_P1_7_FaultDuringEmptyFirstPageFollowUp_DisposesLoadedPeersAndFreesUnread()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "p1_7", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("p1_7");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            long faultPageId = -1;
            var f0 = new FaultingStagingTree(realStores[0])
            {
                OnSingleRead = pageId =>
                {
                    if (pageId == faultPageId)
                    {
                        return ValueTask.FromException<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(
                            new IOException("injected P1#7 follow-up fault"));
                    }
                    return realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(pageId);
                }
            };
            var f1 = new FaultingStagingTree(realStores[1]);
            var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

            // 3 runs: run 0 page 0 is empty, run 0 page 1 faults on follow-up; runs 1 & 2 have non-empty page 0 already batch-loaded.
            var r0p0 = StoreSortedPage(stores[0], 0, Array.Empty<(long, string, int)>(), env.Allocator);
            var r0p1 = StoreSortedPage(stores[0], 0, new[] { (1L, "r0p1", 1) }, env.Allocator);
            var r0p2 = StoreSortedPage(stores[0], 0, new[] { (2L, "r0p2", 1) }, env.Allocator);
            faultPageId = r0p1.PageId;

            var r1p0 = StoreSortedPage(stores[1], 1, new[] { (10L, "r1p0", 1) }, env.Allocator);
            var r1p1 = StoreSortedPage(stores[1], 1, new[] { (11L, "r1p1", 1) }, env.Allocator);

            var r2p0 = StoreSortedPage(stores[0], 0, new[] { (20L, "r2p0", 1) }, env.Allocator);
            var r2p1 = StoreSortedPage(stores[0], 0, new[] { (21L, "r2p1", 1) }, env.Allocator);

            var runs = new List<List<BEpsilonBufferPageRef>>
            {
                new() { r0p0, r0p1, r0p2 },
                new() { r1p0, r1p1 },
                new() { r2p0, r2p1 }
            };

            await Assert.ThrowsAsync<IOException>(async () =>
                await BEpsilonPageMerger.CreateStreamingAsync(
                    runs,
                    stores,
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: false,
                    env.Allocator,
                    CancellationToken.None));

            // Every unread page (including the faulted follow-up page r0p1) must be freed; batch-loaded peers r1p0 & r2p0 must be disposed without double-freeing.
            Assert.Contains(r0p1.PageId, f0.FreedPageIds);
            Assert.Contains(r0p2.PageId, f0.FreedPageIds);
            Assert.Contains(r2p1.PageId, f0.FreedPageIds);
            Assert.Contains(r1p1.PageId, f1.FreedPageIds);
            Assert.DoesNotContain(r1p0.PageId, f1.FreedPageIds);
            Assert.DoesNotContain(r2p0.PageId, f0.FreedPageIds);

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMerger_BatchedRunPrefetch_MidStreamCancelAndReadFault_CleansUpAllResources()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "stream_cancel_fault", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("scf");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // Subcase A: Mid-stream CancellationToken cancels WaitAsync(ct) without detaching InFlightTask; DisposeAsync awaits and frees everything.
            {
                var prefetchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var prefetchGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int callCount = 0;

                var f0 = new FaultingStagingTree(realStores[0])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        int c = Interlocked.Increment(ref callCount);
                        if (c == 2)
                        {
                            prefetchStarted.TrySetResult();
                            await prefetchGate.Task;
                        }
                        await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                    }
                };
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var run0 = new List<BEpsilonBufferPageRef>(12);
                var run1 = new List<BEpsilonBufferPageRef>(4);
                for (int p = 0; p < 12; p++)
                {
                    run0.Add(StoreSortedPage(stores[0], 0, new[] { (p * 10L, $"c0-{p}", 1) }, env.Allocator));
                }
                for (int p = 0; p < 4; p++)
                {
                    run1.Add(StoreSortedPage(stores[1], 1, new[] { (1000L + p * 10L, $"c1-{p}", 1) }, env.Allocator));
                }
                long unreadTailPageId = run0[11].PageId;

                var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                    stores,
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: false,
                    env.Allocator,
                    CancellationToken.None);

                await prefetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(30));

                using var cts = new CancellationTokenSource();
                // Request 2 rows: row 0 exhausts run0[0], forcing AdvanceStreamingCursorAsync to wait on gated batch prefetch.
                var readTask = merger.ReadNextChunkAsync(targetRows: 2, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, cts.Token).AsTask();
                cts.Cancel();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await readTask.WaitAsync(TimeSpan.FromSeconds(30)));

                // DisposeAsync must remain incomplete until the still-in-flight prefetch task completes.
                var disposeTask = merger.DisposeAsync().AsTask();
                Assert.False(disposeTask.IsCompleted);
                prefetchGate.TrySetResult();
                await disposeTask.WaitAsync(TimeSpan.FromSeconds(30));

                Assert.Contains(unreadTailPageId, f0.FreedPageIds);
            }

            // Subcase B: Mid-stream IOException in ReadRunBatchPagesAsync frees batch refs and DisposeAsync cleans up remaining runs.
            {
                int callCount = 0;
                var f0 = new FaultingStagingTree(realStores[0])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        int c = Interlocked.Increment(ref callCount);
                        if (c == 2)
                        {
                            await Task.Yield();
                            throw new IOException("injected mid-stream prefetch fault");
                        }
                        await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                    }
                };
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var run0 = new List<BEpsilonBufferPageRef>(12);
                var run1 = new List<BEpsilonBufferPageRef>(4);
                for (int p = 0; p < 12; p++)
                {
                    run0.Add(StoreSortedPage(stores[0], 0, new[] { (p * 10L, $"f0-{p}", 1) }, env.Allocator));
                }
                for (int p = 0; p < 4; p++)
                {
                    run1.Add(StoreSortedPage(stores[1], 1, new[] { (1000L + p * 10L, $"f1-{p}", 1) }, env.Allocator));
                }
                long failedBatchPageId = run0[1].PageId;
                long unreadTailPageId = run0[11].PageId;

                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                    stores,
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: false,
                    env.Allocator,
                    CancellationToken.None))
                {
                    await Assert.ThrowsAsync<IOException>(async () =>
                    {
                        while (true)
                        {
                            var res = await merger.ReadNextChunkAsync(targetRows: 2, alignChunksToKeyOrder: false, alignKeyOrder: new[] { 0 }, CancellationToken.None);
                            if (res.Chunk == null && res.CanceledRows == 0)
                            {
                                break;
                            }
                            res.Chunk?.Return();
                        }
                    });
                }

                Assert.Contains(failedBatchPageId, f0.FreedPageIds);
                Assert.Contains(unreadTailPageId, f0.FreedPageIds);
            }

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        private sealed class InterceptingEphemeralTreeClient : IStateManagerClient, IStreamMergeMemoryBudget
        {
            private readonly IStateManagerClient _inner;
            private readonly IStreamMergeMemoryBudget? _budget;
            private readonly Func<string, IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>, IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> _wrapTree;

            public InterceptingEphemeralTreeClient(
                IStateManagerClient inner,
                Func<string, IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>, IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> wrapTree)
            {
                _inner = inner;
                _budget = inner as IStreamMergeMemoryBudget;
                _wrapTree = wrapTree;
            }

            public long MergeMemoryBudgetBytes => _budget?.MergeMemoryBudgetBytes ?? 0;
            public long MergeMemoryInUseBytes => _budget?.MergeMemoryInUseBytes ?? 0;
            public bool TryAcquireMergeMemory(long bytes) => _budget?.TryAcquireMergeMemory(bytes) ?? false;
            public void ReleaseMergeMemory(long bytes) => _budget?.ReleaseMergeMemory(bytes);

            public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(
                string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
                => _inner.GetOrCreateTree(name, options);

            public async ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateEphemeralTree<K, V, TKeyContainer, TValueContainer>(
                string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
                where TKeyContainer : IKeyContainer<K>
                where TValueContainer : IValueContainer<V>
            {
                var tree = await _inner.GetOrCreateEphemeralTree(name, options);
                if (tree is IBPlusTree<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer> typed)
                {
                    return (IBPlusTree<K, V, TKeyContainer, TValueContainer>)_wrapTree(name, typed);
                }
                return tree;
            }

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

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task StreamingMerger_FallbackReadFault_FreesFailedSpillEntry(bool failPrefetch)
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, $"fallback_fault_{failPrefetch}", useSpillStore: true);
            var realStores = await OpenPairOfBufferStoresAsync(env.StateManager.GetOrCreateClient("fallback"), "buf", env.Allocator);
            var f0 = new FaultingStagingTree(realStores[0]) { SupportsBatchOverride = false };
            var f1 = new FaultingStagingTree(realStores[1]) { SupportsBatchOverride = false };
            var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

            var runs = new List<List<BEpsilonBufferPageRef>>(9);
            for (int r = 0; r < 9; r++)
            {
                byte s = (byte)(r % 2);
                var run = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[s], s, new[] { (100L * r, $"r{r}p0", 1) }, env.Allocator),
                    StoreSortedPage(stores[s], s, new[] { (100L * r + 1, $"r{r}p1", 1) }, env.Allocator)
                };
                if (failPrefetch)
                {
                    run.Add(StoreSortedPage(stores[s], s, new[] { (100L * r + 2, $"r{r}p2", 1) }, env.Allocator));
                }
                runs.Add(run);
            }
            long failedPageId = runs[0][failPrefetch ? 2 : 1].PageId;
            f0.OnSingleRead = pageId => pageId == failedPageId
                ? ValueTask.FromException<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(
                    new IOException("injected fallback read fault before entry consumption"))
                : realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(pageId);

            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
            {
                await Assert.ThrowsAsync<IOException>(async () =>
                {
                    var chunk = await merger.ReadNextChunkAsync(failPrefetch ? 3 : 2, false, new[] { 0 }, CancellationToken.None);
                    chunk.Chunk?.Return();
                });
            }

            Assert.Contains(failedPageId, f0.FreedPageIds);
            bool failedEntryRemainsReadable = false;
            try
            {
                var leakedPage = await realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(failedPageId);
                failedEntryRemainsReadable = true;
                leakedPage.Dispose();
            }
            catch
            {
                // Expected: entry was freed on fault cleanup and is no longer readable.
            }
            Assert.False(failedEntryRemainsReadable, "Failed follow-up entry must not remain readable after DisposeAsync.");

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CompactPagesToRunsAsync_HybridPartialPass1_SkewedExcessPages_RespectsLeasedPass1BatchBudget()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "hybrid_skew", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 12L * mb; // hybridCeiling = (12 MiB - 1) / 2 > baseDirect (4 MiB) -> exercises dynamic Pass-1 byte slicing
            var budgetClient = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("hybrid_skew"), budgetBytes);
            var pageBytesById = new ConcurrentDictionary<long, long>();
            long maxSinglePass1BatchBytes = 0;
            bool inPass1 = false;

            var client = new InterceptingEphemeralTreeClient(budgetClient, (_, tree) =>
            {
                var staging = (IBPlusTreeStaging<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>)tree;
                var wrapper = new FaultingStagingTree(tree);
                wrapper.OnBatchRead = async (ids, res, ct) =>
                {
                    if (Volatile.Read(ref inPass1))
                    {
                        long batchBytes = 0;
                        for (int i = 0; i < ids.Length; i++)
                        {
                            if (pageBytesById.TryGetValue(ids.Span[i], out long pb))
                            {
                                batchBytes += pb;
                            }
                        }
                        long prev = Volatile.Read(ref maxSinglePass1BatchBytes);
                        while (batchBytes > prev && Interlocked.CompareExchange(ref maxSinglePass1BatchBytes, batchBytes, prev) != prev)
                        {
                            prev = Volatile.Read(ref maxSinglePass1BatchBytes);
                        }
                    }
                    await staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                };
                return wrapper;
            });

            await using (var stage = new BEpsilonTreeStage(
                client,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                "hybrid_skew",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 2L * mb,
                globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes,
                TaskScheduler.Default))
            {
                string pad = new string('s', 3900);
                var allPages = new List<BEpsilonBufferPageRef>();
                long totalBytes = 0;
                long totalRows = 0;

                async Task AddSpilledPageAsync(List<(long, string, int)> rows)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    foreach (var p in stolen!.Pages)
                    {
                        pageBytesById[p.PageId] = p.ByteSize;
                    }
                    allPages.AddRange(stolen.Pages);
                    totalBytes += stolen.ByteSize;
                    totalRows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }

                // 48 full pages (~6 MiB kept), 300 tiny excess pages, 100 full excess pages (~12.2 MiB -> total ~18.1 MiB > 16 MiB full direct limit).
                for (int p = 0; p < 48; p++)
                {
                    var rows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++)
                    {
                        rows.Add((p * 100L + r, $"{pad}-k{p:D2}-{r:D2}", 1));
                    }
                    await AddSpilledPageAsync(rows);
                }
                for (int p = 0; p < 300; p++)
                {
                    await AddSpilledPageAsync(new List<(long, string, int)> { (100_000L + p, $"t{p}", 1) });
                }
                for (int p = 0; p < 100; p++)
                {
                    var rows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++)
                    {
                        rows.Add((200_000L + p * 100L + r, $"{pad}-e{p:D2}-{r:D2}", 1));
                    }
                    await AddSpilledPageAsync(rows);
                }

                Volatile.Write(ref inPass1, true);
                await stage.DrainWorkItemDirectAsync(
                    new BEpsilonWorkItem(allPages, totalRows, totalBytes),
                    (chunk, ct) => Task.CompletedTask,
                    env.Allocator,
                    CancellationToken.None);
                Volatile.Write(ref inPass1, false);

                Assert.Equal(1, stage.HybridPass1CompactionCountForTests);
                long leasedCap = budgetClient.PeakInUseBytes;
                Assert.True(leasedCap > 4L * mb && leasedCap <= 6L * mb, $"Expected dynamic Pass-1 lease in (4 MiB, 6 MiB], got {leasedCap}.");
                Assert.True(
                    maxSinglePass1BatchBytes <= leasedCap + pageTargetBytes,
                    $"Expected Pass-1 batch read <= {leasedCap + pageTargetBytes} bytes, but loaded {maxSinglePass1BatchBytes} bytes on a {leasedCap}-byte lease.");
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMerger_BatchedRunPrefetch_LookaheadStaysWithinSixteenPages()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "stream_cap_16", useSpillStore: true);
            var stores = await OpenPairOfBufferStoresAsync(env.StateManager.GetOrCreateClient("cap16"), "buf", env.Allocator);

            foreach (int runCount in new[] { 1, 2, 3, 4, 8 })
            {
                var runs = new List<List<BEpsilonBufferPageRef>>(runCount);
                const int pagesPerRun = 20;
                for (int r = 0; r < runCount; r++)
                {
                    var run = new List<BEpsilonBufferPageRef>(pagesPerRun);
                    byte si = (byte)(r & 1);
                    for (int p = 0; p < pagesPerRun; p++)
                    {
                        run.Add(StoreSortedPage(stores[si], si, new[] { ((long)p * runCount + r, $"r{r}p{p}", 1) }, env.Allocator));
                    }
                    runs.Add(run);
                }

                int consumed = 0;
                int peakLookahead = 0;
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
                {
                    var states = (Array)typeof(BEpsilonPageMerger).GetField("_runBatchPrefetches",
                        System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(merger)!;
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(1, false, new[] { 0 }, CancellationToken.None);
                        if (res.Chunk == null && res.CanceledRows == 0)
                        {
                            break;
                        }
                        if (res.Chunk != null)
                        {
                            consumed += res.Chunk.Count;
                            res.Chunk.Return();
                        }
                        var pending = new List<Task>();
                        foreach (var state in states)
                        {
                            if (state?.GetType().GetField("InFlightTask")!.GetValue(state) is Task task)
                            {
                                pending.Add(task);
                            }
                        }
                        if (pending.Count > 0)
                        {
                            await Task.WhenAll(pending);
                        }
                        int lookahead = 0;
                        foreach (var state in states)
                        {
                            if (state == null)
                            {
                                continue;
                            }
                            foreach (string fieldName in new[] { "ReadyPages", "InFlightPages" })
                            {
                                var pages = (Array)state.GetType().GetField(fieldName)!.GetValue(state)!;
                                foreach (var page in pages)
                                {
                                    if (page != null)
                                    {
                                        lookahead++;
                                    }
                                }
                            }
                        }
                        peakLookahead = Math.Max(peakLookahead, lookahead);
                    }
                }

                Assert.Equal(runCount * pagesPerRun, consumed);
                Assert.True(peakLookahead <= 16, $"runCount={runCount} retained {peakLookahead} lookahead pages; maximum is 16.");
            }

            ClearTempAllocations(stores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public void LookaheadFilter_DefersWhenReleasingCurrentEnablesHybrid()
        {
            const long mb = 1024L * 1024L;
            var filter = new BEpsilonLookaheadFilter(
                rejectInternalCascades: true,
                checkMergeBudget: true,
                baseDirectBytes: 4 * mb,
                minEstimatedDirectPageBytes: 16 * 1024,
                availableNowBytes: 7 * mb / 2,
                availableAfterCurrentBytes: 9 * mb / 2);

            Assert.False(filter.CanAccept(heightAboveLeaves: 1, pageCount: 256, byteSize: 32 * mb));
        }

        [Fact]
        public async Task ReadBufferPagesDirectBatchAsync_MultiStoreSyncThrowCancelAndValueTaskConsumption()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "batch_sync_vt", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("svt");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // 1. Store 0 gated in-flight while Store 1 throws synchronously outside ValueTask -> must await Store 0 before returning pooled arrays.
            {
                var store0Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var store0Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var f0 = new FaultingStagingTree(realStores[0])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        store0Started.TrySetResult();
                        await store0Gate.Task;
                        await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                    }
                };
                var f1 = new FaultingStagingTree(realStores[1])
                {
                    OnBatchRead = (ids, res, ct) => throw new IOException("injected synchronous store-1 throw")
                };
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                var refs = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[0], 0, new[] { (1L, "a", 1) }, env.Allocator),
                    StoreSortedPage(stores[1], 1, new[] { (2L, "b", 1) }, env.Allocator)
                };
                var loaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[2];

                var readTask = BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, refs, loaded, CancellationToken.None).AsTask();
                await store0Started.Task.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.False(readTask.IsCompleted);

                store0Gate.TrySetResult();
                await Assert.ThrowsAsync<IOException>(async () => await readTask.WaitAsync(TimeSpan.FromSeconds(30)));
                Assert.All(loaded, slot => Assert.False(slot.HasValue));
                realStores[1].Staging.FreeBufferPageDirect(refs[1].PageId);
            }

            // 2. Store 0 throws synchronously -> submission loop stops immediately without calling Store 1.
            {
                var f0 = new FaultingStagingTree(realStores[0])
                {
                    OnBatchRead = (ids, res, ct) => throw new IOException("injected synchronous store-0 throw")
                };
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                var refs = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[0], 0, new[] { (10L, "x", 1) }, env.Allocator),
                    StoreSortedPage(stores[1], 1, new[] { (11L, "y", 1) }, env.Allocator)
                };
                var loaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[2];

                await Assert.ThrowsAsync<IOException>(async () =>
                    await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, refs, loaded, CancellationToken.None));
                Assert.Equal(0, f1.BatchReadCallCount);
                realStores[0].Staging.FreeBufferPageDirect(refs[0].PageId);
                realStores[1].Staging.FreeBufferPageDirect(refs[1].PageId);
            }

            // 3. Synchronously completed IValueTaskSource ValueTasks must be consumed via GetResult() on every store (no blocking wait on pool threads).
            {
                var src0 = new SyncCompletedValueTaskSource();
                var src1 = new SyncCompletedValueTaskSource();
                var p0Ref = StoreSortedPage(realStores[0], 0, new[] { (20L, "vt0", 1) }, env.Allocator);
                var p1Ref = StoreSortedPage(realStores[1], 1, new[] { (21L, "vt1", 1) }, env.Allocator);
                BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>? preloaded0 =
                    await realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(p0Ref.PageId);
                BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>? preloaded1 =
                    await realStores[1].Staging.ReadAndFreeBufferPageDirectAsync(p1Ref.PageId);

                try
                {
                    var f0 = new FaultingStagingTree(realStores[0])
                    {
                        OnBatchRead = (ids, res, ct) =>
                        {
                            res[0] = preloaded0;
                            preloaded0 = null;
                            return src0.CreateCompleted();
                        }
                    };
                    var f1 = new FaultingStagingTree(realStores[1])
                    {
                        OnBatchRead = (ids, res, ct) =>
                        {
                            res[0] = preloaded1;
                            preloaded1 = null;
                            return src1.CreateCompleted();
                        }
                    };
                    var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                    var refs = new List<BEpsilonBufferPageRef> { p0Ref, p1Ref };
                    var loaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[2];

                    await BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, refs, loaded, CancellationToken.None);
                    try
                    {
                        Assert.Equal(1, src0.GetResultCount);
                        Assert.Equal(1, src1.GetResultCount);
                        Assert.All(loaded, slot => Assert.True(slot.HasValue));
                    }
                    finally
                    {
                        for (int i = 0; i < loaded.Length; i++)
                        {
                            loaded[i]?.Dispose();
                        }
                    }
                }
                finally
                {
                    preloaded0?.Dispose();
                    preloaded1?.Dispose();
                }
            }

            // 4. Mid-flight CancellationToken cancels Store 1 while Store 0 succeeds -> Store 0 pages disposed, loaded all null.
            {
                using var cts = new CancellationTokenSource();
                var store1Waiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        store1Waiting.TrySetResult();
                        await Task.Delay(Timeout.Infinite, ct);
                    }
                };
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                var refs = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[0], 0, new[] { (30L, "mc0", 1) }, env.Allocator),
                    StoreSortedPage(stores[1], 1, new[] { (31L, "mc1", 1) }, env.Allocator)
                };
                var loaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[2];

                var readTask = BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, refs, loaded, cts.Token).AsTask();
                await store1Waiting.Task.WaitAsync(TimeSpan.FromSeconds(30));
                cts.Cancel();

                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await readTask.WaitAsync(TimeSpan.FromSeconds(30)));
                Assert.All(loaded, slot => Assert.False(slot.HasValue));
                realStores[1].Staging.FreeBufferPageDirect(refs[1].PageId);
            }

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadBufferPagesDirectBatchAsync_EarlierStoreAsyncFault_AwaitsLaterInFlightStore()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "batch_await_all", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("await_all");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // Inline continuations so Store 0's fault runs the await-loop continuation before Task.Run returns.
            var store0Fault = new TaskCompletionSource();
            var store1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var store1Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var f0 = new FaultingStagingTree(realStores[0])
            {
                OnBatchRead = (ids, res, ct) => new ValueTask(store0Fault.Task)
            };
            var f1 = new FaultingStagingTree(realStores[1])
            {
                OnBatchRead = async (ids, res, ct) =>
                {
                    store1Started.TrySetResult();
                    await store1Gate.Task;
                    await realStores[1].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                }
            };
            var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
            var refs = new List<BEpsilonBufferPageRef>
            {
                StoreSortedPage(stores[0], 0, new[] { (1L, "a", 1) }, env.Allocator),
                StoreSortedPage(stores[1], 1, new[] { (2L, "b", 1) }, env.Allocator)
            };
            var loaded = new BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>?[2];

            var readTask = BEpsilonTreeStage.ReadBufferPagesDirectBatchAsync(stores, refs, loaded, CancellationToken.None).AsTask();
            try
            {
                await store1Started.Task.WaitAsync(TimeSpan.FromSeconds(30));
                await Task.Run(() => store0Fault.SetException(new IOException("injected async store-0 fault")));

                // Store 1 still holds the pooled pageId/result arrays, so ReadBufferPagesDirectBatchAsync must not return yet.
                Assert.False(readTask.IsCompleted);
            }
            finally
            {
                store1Gate.TrySetResult();
            }

            await Assert.ThrowsAsync<IOException>(async () => await readTask.WaitAsync(TimeSpan.FromSeconds(30)));
            Assert.All(loaded, slot => Assert.False(slot.HasValue));
            realStores[0].Staging.FreeBufferPageDirect(refs[0].PageId);

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public void LookaheadFilter_MaxDirectMergeBytesGate_AndProductionBudgetHybridDeferral()
        {
            const long mb = 1024L * 1024L;

            // Isolates MaxDirectMergeBytes gate: 640 pages x 240 KiB = 150 MiB > 128 MiB; never full-direct, hybrid already feasible -> accept.
            var byteGateFilter = new BEpsilonLookaheadFilter(
                rejectInternalCascades: true,
                checkMergeBudget: true,
                baseDirectBytes: 32L * 240 * 1024,
                minEstimatedDirectPageBytes: 16 * 1024,
                availableNowBytes: 140L * mb,
                availableAfterCurrentBytes: 150L * mb);
            Assert.True(byteGateFilter.CanAccept(heightAboveLeaves: 1, pageCount: 640, byteSize: 150L * mb));

            // Production 64 MiB budget (hybrid ceiling = 32 MiB - 1): current holds 10 MiB, peer holds 20 MiB -> hybridAvailNow ~ 2 MiB < 4 MiB, hybridAvailAfter ~ 12 MiB >= 4 MiB -> defer!
            var prodHybridDeferFilter = new BEpsilonLookaheadFilter(
                rejectInternalCascades: true,
                checkMergeBudget: true,
                baseDirectBytes: 4L * mb,
                minEstimatedDirectPageBytes: 16 * 1024,
                availableNowBytes: 34L * mb,
                availableAfterCurrentBytes: 44L * mb,
                hybridAvailableNowBytes: 2L * mb - 1,
                hybridAvailableAfterCurrentBytes: 12L * mb - 1);
            Assert.False(prodHybridDeferFilter.CanAccept(heightAboveLeaves: 1, pageCount: 600, byteSize: 75L * mb));
        }

        [Fact]
        public async Task ReadPagesAsync_BatchPathFaultAndCancel_FreesAllUnreadSpillEntriesAndLeaksZeroNativeBytes()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "readpages_fault", useSpillStore: true);
            var baseClient = env.StateManager.GetOrCreateClient("rp_fault");

            // Subcase A: Batch read faults with IOException -> ReadPagesAsync catch frees every unread page ID before ResetForNextWatermark.
            // Subcase B: Mid-flight cancellation during gated batch read -> ReadPagesAsync catch frees every unread page ID.
            foreach (bool cancelMode in new[] { false, true })
            {
                var freedPages = new ConcurrentBag<long>();
                var batchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var client = new InterceptingEphemeralTreeClient(baseClient, (_, tree) =>
                {
                    return new FaultingStagingTree(tree)
                    {
                        OnFree = id => freedPages.Add(id),
                        OnBatchRead = async (ids, res, ct) =>
                        {
                            batchStarted.TrySetResult();
                            if (cancelMode)
                            {
                                await Task.Delay(Timeout.Infinite, ct);
                            }
                            await Task.Yield();
                            throw new IOException("injected ReadPagesAsync batch fault");
                        }
                    };
                });

                await using (var stage = new BEpsilonTreeStage(
                    client,
                    env.Allocator,
                    new List<int> { 0 },
                    columnCount: 2,
                    $"rp_fault_{cancelMode}",
                    keepZeroWeightTombstones: false,
                    alignChunksToKeyOrder: false,
                    rootFlushBytes: 256,
                    l1FlushBytes: 1024 * 1024,
                    globalMaxBufferedBytes: 16 * 1024 * 1024,
                    bufferPageTargetBytes: 64 * 1024,
                    TaskScheduler.Default))
                {
                    var allPages = new List<BEpsilonBufferPageRef>(6);
                    long totalBytes = 0;
                    long totalRows = 0;
                    for (int p = 0; p < 6; p++)
                    {
                        var wb = CreateIntStringBatch(new[] { ((long)p, $"v{p}", 1) }, env.Allocator);
                        try
                        {
                            stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + sizeof(int));
                        }
                        finally
                        {
                            wb.Return();
                        }
                        var plan = stage.DetachLiveBatchesToPlan();
                        plan.DirectLeafFallback = true;
                        await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                        var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                        Assert.NotNull(stolen);
                        allPages.AddRange(stolen!.Pages);
                        totalBytes += stolen.ByteSize;
                        totalRows += stolen.RowCount;
                        stage.ReleaseInFlightBytes(stolen.ByteSize);
                    }

                    stage.BucketsForTests.EnqueueDirectItem(new BEpsilonWorkItem(allPages, totalRows, totalBytes), isFinalWatermarkFlush: false);
                    var inFlight = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(inFlight);
                    Assert.Equal(totalBytes, stage.InFlightBytes);

                    using var cts = new CancellationTokenSource();
                    var drainTask = stage.DrainWorkItemDirectAsync(inFlight!, (chunk, ct) => Task.CompletedTask, env.Allocator, cts.Token);
                    if (cancelMode)
                    {
                        await batchStarted.Task.WaitAsync(TimeSpan.FromSeconds(30));
                        cts.Cancel();
                        await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await drainTask.WaitAsync(TimeSpan.FromSeconds(30)));
                    }
                    else
                    {
                        await Assert.ThrowsAsync<IOException>(async () => await drainTask.WaitAsync(TimeSpan.FromSeconds(30)));
                    }

                    // Pin ReadPagesAsync catch loop freeing every page ID BEFORE ResetForNextWatermark.
                    var freedSet = freedPages.ToHashSet();
                    foreach (var pr in allPages)
                    {
                        Assert.Contains(pr.PageId, freedSet);
                    }
                    Assert.Equal(0L, stage.InFlightBytes);
                    stage.ResetForNextWatermark();
                }
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(0)] // Mid-compaction IOException after 1st excess Pass-1 run written
        [InlineData(1)] // Mid-compaction CancellationToken after 1st excess Pass-1 run written
        [InlineData(2)] // Pass-2 fault after Hybrid PrepareBucketAsync returned leasedMergeBytes > 0
        public async Task PrepareBucketAsync_HybridPartialPass1_MidCompactionAndPass2Faults_ReleasesLeaseAndFreesAllPages(int faultMode)
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, $"hybrid_mid_{faultMode}", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 10L * mb; // hybridCeiling = (10 MiB - 1) / 2 (~39 kept pages); 160 pages (~20 MiB > 14 MiB) -> >=3 Pass-1 batches
            var budgetClient = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient($"hm_{faultMode}"), budgetBytes);

            var freedPages = new ConcurrentBag<long>();
            var pass1WrittenRunPages = new ConcurrentBag<long>();
            var readPages = new ConcurrentBag<long>();
            using var cts = new CancellationTokenSource();
            int pass1BatchReads = 0;
            bool inDrain = false;

            var client = new InterceptingEphemeralTreeClient(budgetClient, (_, tree) =>
            {
                var staging = (IBPlusTreeStaging<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>)tree;
                return new FaultingStagingTree(tree)
                {
                    OnStore = pageId =>
                    {
                        if (Volatile.Read(ref inDrain))
                        {
                            pass1WrittenRunPages.Add(pageId);
                        }
                    },
                    OnFree = pageId => freedPages.Add(pageId),
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        if (Volatile.Read(ref inDrain) && faultMode != 2)
                        {
                            int call = Interlocked.Increment(ref pass1BatchReads);
                            if (call == 2)
                            {
                                if (faultMode == 0)
                                {
                                    await Task.Yield();
                                    throw new IOException("injected mid-compaction Pass-1 fault");
                                }
                                cts.Cancel();
                                ct.ThrowIfCancellationRequested();
                            }
                        }
                        await staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                        for (int i = 0; i < ids.Length; i++)
                        {
                            readPages.Add(ids.Span[i]);
                        }
                    }
                };
            });

            await using (var stage = new BEpsilonTreeStage(
                client,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                $"hybrid_mid_{faultMode}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 2L * mb,
                globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes,
                TaskScheduler.Default))
            {
                const int pageCount = 160;
                string pad = new string('m', 3900);
                var allPages = new List<BEpsilonBufferPageRef>(pageCount);
                long totalBytes = 0;
                long totalRows = 0;

                for (int p = 0; p < pageCount; p++)
                {
                    var pageRows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++)
                    {
                        pageRows.Add((p * 100L + r, $"{pad}-{p:D3}-{r:D2}", 1));
                    }
                    var wb = CreateIntStringBatch(pageRows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + pageRows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    allPages.AddRange(stolen!.Pages);
                    totalBytes += stolen.ByteSize;
                    totalRows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }

                stage.BucketsForTests.EnqueueDirectItem(new BEpsilonWorkItem(allPages, totalRows, totalBytes), isFinalWatermarkFlush: false);
                var inFlight = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(inFlight);
                Assert.Equal(totalBytes, stage.InFlightBytes);

                Volatile.Write(ref inDrain, true);
                Task drainTask = stage.DrainWorkItemDirectAsync(
                    inFlight!,
                    (chunk, ct) => faultMode == 2
                        ? Task.FromException(new IOException("injected Pass-2 applyChunk fault"))
                        : Task.CompletedTask,
                    env.Allocator,
                    cts.Token);

                if (faultMode == 1)
                {
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await drainTask);
                }
                else
                {
                    await Assert.ThrowsAsync<IOException>(async () => await drainTask);
                }
                Volatile.Write(ref inDrain, false);

                // Every page written during the first excess batch(es) MUST exist (proving partial compaction progress occurred!).
                Assert.NotEmpty(pass1WrittenRunPages);

                // Every input page (kept + excess) and every newly written Pass-1 run page must be either consumed by read or explicitly freed BEFORE ResetForNextWatermark.
                var cleanedSet = freedPages.Concat(readPages).ToHashSet();
                foreach (var pr in allPages)
                {
                    Assert.Contains(pr.PageId, cleanedSet);
                }
                foreach (long runPageId in pass1WrittenRunPages)
                {
                    Assert.Contains(runPageId, cleanedSet);
                }
                if (faultMode != 2)
                {
                    // Kept prefix (pages 0..31+) were never read and MUST appear specifically in FreedPageIds.
                    var freedSet = freedPages.ToHashSet();
                    for (int k = 0; k < 32; k++)
                    {
                        Assert.Contains(allPages[k].PageId, freedSet);
                    }
                    // Written partial Pass-1 run pages were never read in Pass-2 and MUST appear specifically in FreedPageIds.
                    foreach (long runPageId in pass1WrittenRunPages)
                    {
                        Assert.Contains(runPageId, freedSet);
                    }
                }
                else
                {
                    Assert.Equal(1, stage.HybridPass1CompactionCountForTests);
                }

                Assert.Equal(1, budgetClient.SuccessfulAcquireCount);
                Assert.Equal(1, budgetClient.ReleaseCount);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                Assert.Equal(0L, stage.InFlightBytes);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_HybridPartialPass1_LeavesGlobalBudgetHeadroomForPeerOperator()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "hybrid_peer", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 16L * mb; // hybridCeiling = (16 MiB - 1) / 2 (leaves >8 MiB headroom for peer operator)
            var sharedBudget = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("peer_shared"), budgetBytes);

            await using var stageA = new BEpsilonTreeStage(
                sharedBudget, env.Allocator, new List<int> { 0 }, 2, "peer_a",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 2L * mb, globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes, TaskScheduler.Default);
            await using var stageB = new BEpsilonTreeStage(
                sharedBudget, env.Allocator, new List<int> { 0 }, 2, "peer_b",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 2L * mb, globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes, TaskScheduler.Default);

            string pad = new string('g', 3900);
            async Task<BEpsilonWorkItem> BuildPagesAsync(BEpsilonTreeStage stage, int count, long keyBase)
            {
                var pages = new List<BEpsilonBufferPageRef>(count);
                long bytes = 0;
                long rows = 0;
                for (int p = 0; p < count; p++)
                {
                    var pageRows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++)
                    {
                        pageRows.Add((keyBase + p * 100L + r, $"{pad}-{p:D3}-{r:D2}", 1));
                    }
                    var wb = CreateIntStringBatch(pageRows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + pageRows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    pages.AddRange(stolen!.Pages);
                    bytes += stolen.ByteSize;
                    rows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }
                return new BEpsilonWorkItem(pages, rows, bytes);
            }

            // Stage A: 170 pages (~21 MiB > 4 MiB + 16 MiB) -> Hybrid stays strictly < 50% (< 8 MiB), preserving #1422 lookahead stream-wide.
            // Stage B: 64 pages (~8 MiB -> needs ~4 MiB extra) -> must direct-merge while Stage A is mid-Pass-2.
            // Stage C: 170 pages (second concurrent hybrid candidate) -> must NOT grab the second half of the global budget.
            await using var stageC = new BEpsilonTreeStage(
                sharedBudget, env.Allocator, new List<int> { 0 }, 2, "peer_c",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 2L * mb, globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes, TaskScheduler.Default);

            var itemA = await BuildPagesAsync(stageA, 170, 1_000_000L);
            var itemB = await BuildPagesAsync(stageB, 64, 2_000_000L);
            var itemC = await BuildPagesAsync(stageC, 170, 3_000_000L);

            bool peerDrainedConcurrently = false;
            await stageA.DrainWorkItemDirectAsync(
                itemA,
                async (chunk, ct) =>
                {
                    if (!peerDrainedConcurrently)
                    {
                        peerDrainedConcurrently = true;
                        long inUseByA = sharedBudget.MergeMemoryInUseBytes;
                        // Hybrid lease stays strictly below 50% of global budget so #1422 lookahead remains enabled stream-wide.
                        Assert.InRange(inUseByA, 4L * mb, budgetBytes / 2 - 1);
                        Assert.True(inUseByA < budgetBytes - inUseByA);
                        // Concurrent second hybrid candidate sees remaining <50% headroom < baseDirectBytes and falls back to 0-lease Pass-1 rather than monopolizing 94-100%.
                        await stageC.DrainWorkItemDirectAsync(itemC, (_, _) => Task.CompletedTask, env.Allocator, ct);
                        Assert.Equal(0, stageC.HybridPass1CompactionCountForTests);
                        Assert.Equal(inUseByA, sharedBudget.MergeMemoryInUseBytes);
                        // Peer direct-merge bucket still fits comfortably in the reserved >50% headroom.
                        await stageB.DrainWorkItemDirectAsync(itemB, (_, _) => Task.CompletedTask, env.Allocator, ct);
                    }
                },
                env.Allocator,
                CancellationToken.None);

            Assert.True(peerDrainedConcurrently);
            Assert.Equal(1, stageA.HybridPass1CompactionCountForTests);
            Assert.Equal(0, stageB.Pass1CompactionCountForTests);
            Assert.Equal(1, stageC.Pass1CompactionCountForTests);
            Assert.Equal(0L, sharedBudget.MergeMemoryInUseBytes);

            stageA.ResetForNextWatermark();
            stageB.ResetForNextWatermark();
            stageC.ResetForNextWatermark();
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_HybridPartialPass1_SmallBudget_LeavesPeerHeadroom()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "hybrid_small_peer", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long baseDirectBytes = 32L * pageTargetBytes;
            const long budgetBytes = 7L * mb; // <= 2 * baseDirectBytes: hybrid caps at baseDirectBytes so peer direct merge still fits
            var sharedBudget = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("small_peer_shared"), budgetBytes);

            await using var stageA = new BEpsilonTreeStage(
                sharedBudget, env.Allocator, new List<int> { 0 }, 2, "small_peer_a",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 2L * mb, globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes, TaskScheduler.Default);
            await using var stageB = new BEpsilonTreeStage(
                sharedBudget, env.Allocator, new List<int> { 0 }, 2, "small_peer_b",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 2L * mb, globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes, TaskScheduler.Default);

            string pad = new string('s', 3000);
            async Task<BEpsilonWorkItem> BuildPagesAsync(BEpsilonTreeStage stage, int count, long keyBase)
            {
                var pages = new List<BEpsilonBufferPageRef>(count);
                long bytes = 0;
                long rows = 0;
                for (int p = 0; p < count; p++)
                {
                    var pageRows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++)
                    {
                        pageRows.Add((keyBase + p * 100L + r, $"{pad}-{p:D3}-{r:D2}", 1));
                    }
                    var wb = CreateIntStringBatch(pageRows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + pageRows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    pages.AddRange(stolen!.Pages);
                    bytes += stolen.ByteSize;
                    rows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }
                return new BEpsilonWorkItem(pages, rows, bytes);
            }

            var itemA = await BuildPagesAsync(stageA, 170, 1_000_000L);
            var itemB = await BuildPagesAsync(stageB, 48, 2_000_000L);

            bool peerDrained = false;
            long inUseByA = -1;
            await stageA.DrainWorkItemDirectAsync(
                itemA,
                async (chunk, ct) =>
                {
                    if (!peerDrained)
                    {
                        peerDrained = true;
                        inUseByA = sharedBudget.MergeMemoryInUseBytes;
                        await stageB.DrainWorkItemDirectAsync(itemB, (_, _) => Task.CompletedTask, env.Allocator, ct);
                    }
                },
                env.Allocator,
                CancellationToken.None);

            Assert.True(peerDrained);
            Assert.Equal(1, stageA.HybridPass1CompactionCountForTests);
            Assert.InRange(inUseByA, 1, baseDirectBytes);
            Assert.Equal(0, stageB.Pass1CompactionCountForTests);
            Assert.Equal(0L, sharedBudget.MergeMemoryInUseBytes);

            stageA.ResetForNextWatermark();
            stageB.ResetForNextWatermark();
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_HybridPartialPass1_ConcurrentBudgetSnapshots_PreserveGlobalHalfBudgetHeadroom()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "hybrid_snapshot_race", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 16L * mb;
            var sharedBudget = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("snapshot_shared"), budgetBytes);

            await using var stageA = new BEpsilonTreeStage(
                sharedBudget, env.Allocator, new List<int> { 0 }, 2, "snapshot_a",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 2L * mb, globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes, TaskScheduler.Default);
            await using var stageB = new BEpsilonTreeStage(
                sharedBudget, env.Allocator, new List<int> { 0 }, 2, "snapshot_b",
                keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                rootFlushBytes: 256, l1FlushBytes: 2L * mb, globalMaxBufferedBytes: 64L * mb,
                bufferPageTargetBytes: pageTargetBytes, TaskScheduler.Default);

            string pad = new string('s', 3900);
            async Task<BEpsilonWorkItem> BuildPagesAsync(BEpsilonTreeStage stage, long keyBase)
            {
                var pages = new List<BEpsilonBufferPageRef>(170);
                long bytes = 0;
                long rows = 0;
                for (int p = 0; p < 170; p++)
                {
                    var pageRows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++)
                    {
                        pageRows.Add((keyBase + p * 100L + r, $"{pad}-{p:D3}-{r:D2}", 1));
                    }
                    var wb = CreateIntStringBatch(pageRows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + pageRows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    pages.AddRange(stolen!.Pages);
                    bytes += stolen.ByteSize;
                    rows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }
                return new BEpsilonWorkItem(pages, rows, bytes);
            }

            var itemA = await BuildPagesAsync(stageA, 1_000_000L);
            var itemB = await BuildPagesAsync(stageB, 2_000_000L);

            using var bothSnapshotsCaptured = new CountdownEvent(2);
            using var releaseSnapshots = new ManualResetEventSlim(false);
            var snapshots = new long[2];
            int snapshotCount = 0;
            sharedBudget.OnInUseSnapshot = snapshot =>
            {
                int index = Interlocked.Increment(ref snapshotCount) - 1;
                if (index < snapshots.Length)
                {
                    snapshots[index] = snapshot;
                    bothSnapshotsCaptured.Signal();
                    if (!releaseSnapshots.Wait(TimeSpan.FromSeconds(30)))
                    {
                        throw new TimeoutException("Concurrent hybrid snapshot gate was not released.");
                    }
                }
            };

            var bothEmitting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseEmissions = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int emitting = 0;
            async Task PauseFirstEmission(EventBatchWeighted chunk, CancellationToken ct)
            {
                if (Interlocked.Increment(ref emitting) <= 2)
                {
                    if (Volatile.Read(ref emitting) == 2)
                    {
                        bothEmitting.TrySetResult();
                    }
                    await releaseEmissions.Task.WaitAsync(ct);
                }
            }

            var drainA = Task.Run(() => stageA.DrainWorkItemDirectAsync(itemA, PauseFirstEmission, env.Allocator, CancellationToken.None));
            var drainB = Task.Run(() => stageB.DrainWorkItemDirectAsync(itemB, PauseFirstEmission, env.Allocator, CancellationToken.None));
            try
            {
                Assert.True(bothSnapshotsCaptured.Wait(TimeSpan.FromSeconds(30)));
                Assert.All(snapshots, snapshot => Assert.Equal(0L, snapshot));
                releaseSnapshots.Set();
                await bothEmitting.Task.WaitAsync(TimeSpan.FromSeconds(30));
                long inUse = sharedBudget.MergeMemoryInUseBytes;
                Assert.True(inUse < budgetBytes - inUse,
                    $"Concurrent hybrid leases held {inUse} of {budgetBytes} bytes; expected aggregate usage strictly below 50%.");
            }
            finally
            {
                releaseSnapshots.Set();
                releaseEmissions.TrySetResult();
                await Task.WhenAll(drainA, drainB);
            }

            Assert.Equal(0L, sharedBudget.MergeMemoryInUseBytes);
            stageA.ResetForNextWatermark();
            stageB.ResetForNextWatermark();
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ContinuousProducer_ProductionBudget_DefersHybridLookaheadViaHybridCeiling()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "prod_hybrid_defer", useSpillStore: true);
            const long mb = 1024L * 1024L;
            const int pageTargetBytes = 128 * 1024;
            const long budgetBytes = 64L * mb; // hybridCeiling = 32 MiB - 1; baseDirect = 4 MiB
            var sharedBudget = new ObservingMergeBudgetClient(env.StateManager.GetOrCreateClient("phd"), budgetBytes);

            // Peer holds 22 MiB; Bucket 0 leases ~8 MiB -> inUse = 30 MiB < 32 MiB (50% gate allows lookahead!),
            // hybridAvailNow = ~2 MiB < 4 MiB, hybridAvailAfter = ~10 MiB >= 4 MiB.
            // Bucket 1 has > ProductionMaxMergeRamPages tiny pages (full-direct ineligible, hybrid eligible) -> must defer via hybridAvailableNowBytes wiring!
            long peerHold = 22L * mb;
            Assert.True(sharedBudget.TryAcquireMergeMemory(peerHold));
            try
            {
                await using var stage = new BEpsilonTreeStage(
                    sharedBudget, env.Allocator, new List<int> { 0 }, 2, "phd_stage",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 256, l1FlushBytes: 2L * mb, globalMaxBufferedBytes: 64L * mb,
                    bufferPageTargetBytes: pageTargetBytes, TaskScheduler.Default, emitChunkRows: 8);

                string pad = new string('p', 3900);
                var b0Pages = new List<BEpsilonBufferPageRef>(96);
                long b0Bytes = 0;
                long b0Rows = 0;
                for (int p = 0; p < 96; p++)
                {
                    var rows = new List<(long, string, int)>(32);
                    for (int r = 0; r < 32; r++) rows.Add((p * 100L + r, $"{pad}-{p:D2}-{r:D2}", 1));
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int)); }
                    finally { wb.Return(); }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    b0Pages.AddRange(stolen!.Pages);
                    b0Bytes += stolen.ByteSize;
                    b0Rows += stolen.RowCount;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }
                var bucket0 = new BEpsilonWorkItem(b0Pages, b0Rows, b0Bytes);

                int b1Count = BEpsilonTreeStage.ProductionMaxMergeRamPages + 50;
                var b1Pages = new List<BEpsilonBufferPageRef>(b1Count);
                long b1Bytes = 0;
                for (int p = 0; p < b1Count; p++)
                {
                    var wb = CreateIntStringBatch(new[] { (1_000_000L + p, $"t{p}", 1) }, env.Allocator);
                    try { stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + sizeof(int)); }
                    finally { wb.Return(); }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    b1Pages.AddRange(stolen!.Pages);
                    b1Bytes += stolen.ByteSize;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }
                var bucket1 = new BEpsilonWorkItem(b1Pages, b1Count, b1Bytes);

                stage.BucketsForTests.EnqueueDirectItem(bucket0, isFinalWatermarkFlush: false);
                stage.BucketsForTests.EnqueueDirectItem(bucket1, isFinalWatermarkFlush: false);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var writer = new NotifyingChannelWriter<BEpsilonChunkResult>(ch.Writer);
                var producer = stage.RunContinuousElevatorProducerAsync(writer, env.Allocator, CancellationToken.None);

                await writer.BlockedOnFull.Task.WaitAsync(TimeSpan.FromSeconds(30));

                // Lookahead must have deferred Bucket 1 via TryBuildLookaheadFilter's hybridAvailableNowBytes/hybridAvailableAfterCurrentBytes wiring!
                Assert.Equal(bucket0.ByteSize, stage.InFlightBytes);
                Assert.Equal(bucket1.ByteSize, stage.TotalBufferedBytes);

                stage.MarkDrainingToWatermark();
                int drainedRows = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null) { drainedRows += item.Chunk.Count; item.Chunk.Return(); }
                    if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                }
                await producer;

                Assert.Equal(b0Rows + b1Count, drainedRows);
                Assert.Equal(1, stage.HybridPass1CompactionCountForTests);
                stage.ResetForNextWatermark();
            }
            finally
            {
                sharedBudget.ReleaseMergeMemory(peerHold);
            }

            Assert.Equal(0L, sharedBudget.MergeMemoryInUseBytes);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CompactPagesToRunsAsync_SmallPageTargetNonHybrid_PreservesOriginalBatchSizing()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "small_target", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("small_t");

            await using (var stage = new BEpsilonTreeStage(
                client,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                "small_t",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 64,
                l1FlushBytes: 1024,
                globalMaxBufferedBytes: 4 * 1024 * 1024,
                bufferPageTargetBytes: 1024, // < 16 KiB: non-hybrid small-page caller
                TaskScheduler.Default))
            {
                const int pageCount = 100;
                var allPages = new List<BEpsilonBufferPageRef>(pageCount);
                long totalBytes = 0;

                for (int p = 0; p < pageCount; p++)
                {
                    var wb = CreateIntStringBatch(new[] { ((long)p, $"s{p:D3}-" + new string('z', 200), 1) }, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    allPages.AddRange(stolen!.Pages);
                    totalBytes += stolen.ByteSize;
                    stage.ReleaseInFlightBytes(stolen.ByteSize);
                }

                int seen = 0;
                await stage.DrainWorkItemDirectAsync(
                    new BEpsilonWorkItem(allPages, pageCount, totalBytes),
                    (chunk, ct) =>
                    {
                        seen += chunk.Count;
                        return Task.CompletedTask;
                    },
                    env.Allocator,
                    CancellationToken.None);

                Assert.Equal(pageCount, seen);
                Assert.Equal(1, stage.Pass1CompactionCountForTests);
                Assert.Equal(0, stage.HybridPass1CompactionCountForTests);
                // With preserved 32-page batches (no 16 KiB floor on non-hybrid), 100 small pages (~250 B) compact in 4 runs (<= 40 pages written, NOT 50 runs + multi-level round).
                Assert.True(stage.Pass1PagesWrittenForTests <= 40, $"Expected <= 40 Pass-1 pages written without spurious multi-level round, got {stage.Pass1PagesWrittenForTests}.");
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ContinuousProducer_L2CascadeInLookaheadPosition_IsNotStolenAndCascadesCleanly()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "l2_lookahead", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("l2_la");

            await using (var stage = new BEpsilonTreeStage(
                client,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                "l2_la",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 64 * 1024,
                TaskScheduler.Default,
                emitChunkRows: 4))
            {
                async Task<BEpsilonWorkItem> SpillItemAsync(long keyBase, int rowCount)
                {
                    var rows = Enumerable.Range(0, rowCount).Select(r => (keyBase + r, $"v-{keyBase + r}-" + new string('x', 100), 1)).ToList();
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, wb.EventBatchData.GetByteSize() + rows.Count * sizeof(int));
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                    var stolen = stage.BucketsForTests.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    stage.ReleaseInFlightBytes(stolen!.ByteSize);
                    return stolen;
                }

                var l1Item = await SpillItemAsync(1000L, 20);
                var l2Backing = await SpillItemAsync(2000L, 10);
                var l2Item = new BEpsilonInternalWorkItem(l2Backing.Pages, l2Backing.RowCount, l2Backing.ByteSize, heightAboveLeaves: 2);

                // Enqueue L1 followed by L2 in lookahead position; L2 must NOT be stolen while L1 is blocked on channel write.
                stage.BucketsForTests.EnqueueDirectItem(l1Item, isFinalWatermarkFlush: false);
                stage.BucketsForTests.EnqueueDirectItem(l2Item, isFinalWatermarkFlush: false);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var writer = new NotifyingChannelWriter<BEpsilonChunkResult>(ch.Writer);
                var producer = stage.RunContinuousElevatorProducerAsync(writer, env.Allocator, CancellationToken.None);

                await writer.BlockedOnFull.Task.WaitAsync(TimeSpan.FromSeconds(30));

                Assert.Equal(l1Item.ByteSize, stage.InFlightBytes);
                Assert.Equal(l2Item.ByteSize, stage.TotalBufferedBytes);
                Assert.Equal(0L, stage.InternalCascadesForTests);

                stage.MarkDrainingToWatermark();
                int drainedRows = 0;
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null)
                    {
                        drainedRows += item.Chunk.Count;
                        item.Chunk.Return();
                    }
                    if (item.ReleaseBytes > 0)
                    {
                        stage.ReleaseInFlightBytes(item.ReleaseBytes);
                    }
                }
                await producer;

                Assert.Equal(30, drainedRows);
                Assert.Equal(1L, stage.InternalCascadesForTests);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMerger_BatchedRunPrefetch_EightVsNineBoundaryMixedRunsAndOffThreadDispatch()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "stream_boundary", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("sb_b");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // 1. Exact boundary multiPageRuns == 8 (uses per-run batch prefetch with zero 1-page ReadSync stalls on even tails) vs multiPageRuns == 9 (uses shared wave prefetch).
            foreach (int runCount in new[] { 8, 9 })
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                // 5 pages/run = 1 initial + 2 full batches of 2 (even remainder so m=8 must issue 0 single-page ReadSync calls).
                const int pagesPerRun = 5;
                var runs = new List<List<BEpsilonBufferPageRef>>(runCount);
                for (int r = 0; r < runCount; r++)
                {
                    byte si = (byte)(r & 1);
                    var run = new List<BEpsilonBufferPageRef>(pagesPerRun);
                    for (int p = 0; p < pagesPerRun; p++)
                    {
                        run.Add(StoreSortedPage(stores[si], si, new[] { (p * 100L + r, $"r{r}p{p}", 1) }, env.Allocator));
                    }
                    runs.Add(run);
                }

                int rows = 0;
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(3, false, new[] { 0 }, CancellationToken.None);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.Chunk != null) { rows += res.Chunk.Count; res.Chunk.Return(); }
                    }
                }

                Assert.Equal(runCount * pagesPerRun, rows);
                if (runCount == 8)
                {
                    // Initial run[0] (2 calls) + 2 batches of 2 per run (16 calls) = 18 batch calls, 0 single-page ReadSync calls.
                    Assert.True(f0.BatchReadCallCount + f1.BatchReadCallCount > 2);
                    Assert.Equal(0, f0.SingleReadCallCount + f1.SingleReadCallCount);
                }
                else
                {
                    // 9 multi-page runs on batch-capable stores use SharedWavePrefetch (batched wave reads, far fewer calls than 36 single reads).
                    Assert.True(f0.BatchReadCallCount + f1.BatchReadCallCount > 2);
                    Assert.True(
                        f0.SingleReadCallCount + f1.SingleReadCallCount < 18,
                        $"Expected batched wave prefetch to avoid per-page fallback (36 single reads), got {f0.SingleReadCallCount + f1.SingleReadCallCount}.");
                }
            }

            // 2. Mixed 50 one-page runs + 2 multi-page runs (exercises Hybrid Pass-2 O(L) sizer reconciliation with maxPageBytes > 0 AND batched prefetch).
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };
                var scheduler = new CountingTaskScheduler();
                var runs = new List<List<BEpsilonBufferPageRef>>(52);
                for (int r = 0; r < 50; r++)
                {
                    byte si = (byte)(r & 1);
                    runs.Add(new List<BEpsilonBufferPageRef>(1)
                    {
                        StoreSortedPage(stores[si], si, new[] { (r * 10L, $"one-{r}", 1), (r * 10L + 1, $"one-{r}-b", 1) }, env.Allocator)
                    });
                }
                for (int m = 0; m < 2; m++)
                {
                    var run = new List<BEpsilonBufferPageRef>(6);
                    for (int p = 0; p < 6; p++)
                    {
                        run.Add(StoreSortedPage(stores[m], (byte)m, new[] { (p * 100L + m + 2, $"multi-{m}-{p}", 1) }, env.Allocator));
                    }
                    runs.Add(run);
                }

                int rows = 0;
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None, scheduler))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(4, false, new[] { 0 }, CancellationToken.None, maxPageBytes: 256);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.Chunk != null) { rows += res.Chunk.Count; res.Chunk.Return(); }
                    }
                }

                Assert.Equal(112, rows);
                Assert.True(scheduler.QueueTaskCount >= 2);
                Assert.True(f0.BatchReadCallCount + f1.BatchReadCallCount >= 4);
            }

            // 3. Initial run[0] batch read across 1-page runs uses ZERO TaskScheduler.QueueTask calls.
            {
                var rejectingScheduler = new RejectingTaskScheduler();
                var runs = new List<List<BEpsilonBufferPageRef>>(6);
                for (int r = 0; r < 6; r++)
                {
                    byte si = (byte)(r & 1);
                    runs.Add(new List<BEpsilonBufferPageRef>(1)
                    {
                        StoreSortedPage(realStores[si], si, new[] { ((long)r, $"init-{r}", 1) }, env.Allocator)
                    });
                }

                int rows = 0;
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    runs, realStores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None, rejectingScheduler))
                {
                    while (true)
                    {
                        var res = await merger.ReadNextChunkAsync(10, false, new[] { 0 }, CancellationToken.None);
                        if (res.Chunk == null && res.CanceledRows == 0) break;
                        if (res.Chunk != null) { rows += res.Chunk.Count; res.Chunk.Return(); }
                    }
                }
                Assert.Equal(6, rows);
                Assert.Equal(0, rejectingScheduler.QueueTaskCount);
            }

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StreamingMerger_SyncDisposeCreateFaultsAndSinglePageTailFault_CleansUpAllResources()
        {
            using var env = await SpillTestEnv.CreateAsync(_rootDir, "stream_neg", useSpillStore: true);
            var client = env.StateManager.GetOrCreateClient("sn");
            var realStores = await OpenPairOfBufferStoresAsync(client, "buf", env.Allocator);

            // Subcase A: Synchronous Dispose() while batch prefetch is gated in-flight waits for completion, disposes pages, and frees unread tail.
            {
                var batchStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var batchGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int calls = 0;
                var f0 = new FaultingStagingTree(realStores[0])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        if (Interlocked.Increment(ref calls) == 2)
                        {
                            batchStarted.TrySetResult();
                            await batchGate.Task;
                        }
                        await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                    }
                };
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var run0 = new List<BEpsilonBufferPageRef>(12);
                var run1 = new List<BEpsilonBufferPageRef>(4);
                for (int p = 0; p < 12; p++) run0.Add(StoreSortedPage(stores[0], 0, new[] { (p * 10L, $"sd0-{p}", 1) }, env.Allocator));
                for (int p = 0; p < 4; p++) run1.Add(StoreSortedPage(stores[1], 1, new[] { (1000L + p * 10L, $"sd1-{p}", 1) }, env.Allocator));
                long unreadTailId = run0[11].PageId;

                var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                    stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None);
                await batchStarted.Task.WaitAsync(TimeSpan.FromSeconds(30));

                var states = (Array)typeof(BEpsilonPageMerger).GetField("_runBatchPrefetches",
                    System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(merger)!;
                var state0 = states.GetValue(0)!;
                var inFlightField = state0.GetType().GetField("InFlightTask")!;
                Assert.NotNull(inFlightField.GetValue(state0));

                var disposeFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var disposeThread = new Thread(() =>
                {
                    try
                    {
                        merger.Dispose();
                        disposeFinished.TrySetResult();
                    }
                    catch (Exception ex)
                    {
                        disposeFinished.TrySetException(ex);
                    }
                })
                { IsBackground = true };
                disposeThread.Start();
                try
                {
                    // Wait until Dispose() enters the batch-drain loop and clears state0.InFlightTask right before inFlight.GetAwaiter().GetResult().
                    var sw = System.Diagnostics.Stopwatch.StartNew();
                    while (!disposeFinished.Task.IsCompleted && sw.Elapsed < TimeSpan.FromSeconds(30))
                    {
                        Thread.MemoryBarrier();
                        if (inFlightField.GetValue(state0) == null)
                        {
                            break;
                        }
                        await Task.Delay(1);
                    }
                    // Give a mutant that skipped inFlight.GetAwaiter().GetResult() time to complete Dispose(); real code cannot complete while batchGate is closed.
                    await Task.WhenAny(disposeFinished.Task, Task.Delay(50));
                    Assert.False(disposeFinished.Task.IsCompleted);
                    Assert.Null(inFlightField.GetValue(state0));
                    Assert.DoesNotContain(unreadTailId, f0.FreedPageIds);
                }
                finally
                {
                    batchGate.TrySetResult();
                    await disposeFinished.Task.WaitAsync(TimeSpan.FromSeconds(30));
                }
                Assert.Contains(unreadTailId, f0.FreedPageIds);
            }

            // Subcase B: CreateStreamingAsync initial ReadBufferPagesDirectBatchAsync fault frees every run from index 0.
            {
                var f0 = new FaultingStagingTree(realStores[0])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        await Task.Yield();
                        throw new IOException("injected initial run[0] batch fault");
                    }
                };
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var r0p0 = StoreSortedPage(stores[0], 0, new[] { (1L, "a", 1) }, env.Allocator);
                var r0p1 = StoreSortedPage(stores[0], 0, new[] { (2L, "b", 1) }, env.Allocator);
                var r1p0 = StoreSortedPage(stores[1], 1, new[] { (3L, "c", 1) }, env.Allocator);
                var r1p1 = StoreSortedPage(stores[1], 1, new[] { (4L, "d", 1) }, env.Allocator);

                await Assert.ThrowsAsync<IOException>(async () =>
                    await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { new() { r0p0, r0p1 }, new() { r1p0, r1p1 } },
                        stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None));

                Assert.Contains(r0p0.PageId, f0.FreedPageIds);
                Assert.Contains(r0p1.PageId, f0.FreedPageIds);
                Assert.Contains(r1p0.PageId, f1.FreedPageIds);
                Assert.Contains(r1p1.PageId, f1.FreedPageIds);
            }

            // Subcase C: CreateStreamingAsync StartInitialRunBatchPrefetches fault (scheduler rejection AND canceled token) disposes initial pages & frees unread runs.
            {
                var f0 = new FaultingStagingTree(realStores[0]);
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                var r0p0 = StoreSortedPage(stores[0], 0, new[] { (10L, "p0", 1) }, env.Allocator);
                var r0p1 = StoreSortedPage(stores[0], 0, new[] { (11L, "p1", 1) }, env.Allocator);
                var r1p0 = StoreSortedPage(stores[1], 1, new[] { (20L, "q0", 1) }, env.Allocator);
                var r1p1 = StoreSortedPage(stores[1], 1, new[] { (21L, "q1", 1) }, env.Allocator);

                await Assert.ThrowsAsync<TaskSchedulerException>(async () =>
                    await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { new() { r0p0, r0p1 }, new() { r1p0, r1p1 } },
                        stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None, new RejectingTaskScheduler()));

                Assert.Contains(r0p1.PageId, f0.FreedPageIds);
                Assert.Contains(r1p1.PageId, f1.FreedPageIds);

                // Single-store run[0] batch read has no post-await ct check, so canceling after load deterministically hits CreateStreamingAsync's ct check before StartInitialRunBatchPrefetches.
                using var cts = new CancellationTokenSource();
                var cancelScheduler = new RejectingTaskScheduler();
                var fc0 = new FaultingStagingTree(realStores[0])
                {
                    OnBatchRead = async (ids, res, ct) =>
                    {
                        await realStores[0].Staging.ReadAndFreeBufferPagesDirectBatchAsync(ids, res, ct);
                        cts.Cancel();
                    }
                };
                var fc1 = new FaultingStagingTree(realStores[1]);
                var cStores = new[] { WrapWriter(realStores[0], fc0), WrapWriter(realStores[1], fc1) };
                var c0p0 = StoreSortedPage(cStores[0], 0, new[] { (30L, "c0", 1) }, env.Allocator);
                var c0p1 = StoreSortedPage(cStores[0], 0, new[] { (31L, "c1", 1) }, env.Allocator);
                var c1p0 = StoreSortedPage(cStores[0], 0, new[] { (40L, "d0", 1) }, env.Allocator);
                var c1p1 = StoreSortedPage(cStores[0], 0, new[] { (41L, "d1", 1) }, env.Allocator);

                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { new() { c0p0, c0p1 }, new() { c1p0, c1p1 } },
                        cStores, 2, 0, new[] { 1 }, false, env.Allocator, cts.Token, cancelScheduler));

                Assert.Equal(0, cancelScheduler.QueueTaskCount);
                Assert.Contains(c0p1.PageId, fc0.FreedPageIds);
                Assert.Contains(c1p1.PageId, fc0.FreedPageIds);
            }

            // Subcase D: ReadRunBatchPagesAsync count == 1 tail fault frees the failed tail spill entry.
            {
                long faultTailId = -1;
                var f0 = new FaultingStagingTree(realStores[0])
                {
                    OnSingleRead = pageId => pageId == faultTailId
                        ? ValueTask.FromException<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>(
                            new IOException("injected count==1 tail fault"))
                        : realStores[0].Staging.ReadAndFreeBufferPageDirectAsync(pageId)
                };
                var f1 = new FaultingStagingTree(realStores[1]);
                var stores = new[] { WrapWriter(realStores[0], f0), WrapWriter(realStores[1], f1) };

                // 2 runs: run 0 has 2 pages (page 0 initial, page 1 is a count==1 prefetch!), run 1 has 2 pages.
                var run0 = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[0], 0, new[] { (1L, "t0", 1) }, env.Allocator),
                    StoreSortedPage(stores[0], 0, new[] { (2L, "t1", 1) }, env.Allocator)
                };
                var run1 = new List<BEpsilonBufferPageRef>
                {
                    StoreSortedPage(stores[1], 1, new[] { (100L, "u0", 1) }, env.Allocator),
                    StoreSortedPage(stores[1], 1, new[] { (101L, "u1", 1) }, env.Allocator)
                };
                faultTailId = run0[1].PageId;

                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                    stores, 2, 0, new[] { 1 }, false, env.Allocator, CancellationToken.None))
                {
                    await Assert.ThrowsAsync<IOException>(async () =>
                    {
                        var res = await merger.ReadNextChunkAsync(3, false, new[] { 0 }, CancellationToken.None);
                        res.Chunk?.Return();
                    });
                }

                Assert.Contains(faultTailId, f0.FreedPageIds);
            }

            ClearTempAllocations(realStores);
            Assert.Equal(0L, env.OperatorMemory.GetAllocatedMemory());
        }
    }
}
