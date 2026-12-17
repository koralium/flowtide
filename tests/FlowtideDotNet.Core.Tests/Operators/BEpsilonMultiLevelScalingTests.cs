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
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Queue;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonMultiLevelScalingTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), $"ft_beps_d4_{Guid.NewGuid():N}");
        private Meter? _meter;
        private StreamMemoryManager? _streamMemory;
        private OperatorMemoryManager? _allocator;

        public Task InitializeAsync()
        {
            Directory.CreateDirectory(_directory);
            _meter = new Meter($"beps_d4_{Guid.NewGuid():N}");
            _streamMemory = new StreamMemoryManager($"beps_d4_test_{Guid.NewGuid():N}");
            _allocator = new OperatorMemoryManager("beps_d4_test", "beps_d4_op", _meter, _streamMemory);
            return Task.CompletedTask;
        }

        public Task DisposeAsync()
        {
            _meter?.Dispose();
            if (Directory.Exists(_directory))
            {
                try { Directory.Delete(_directory, recursive: true); } catch { }
            }
            return Task.CompletedTask;
        }

        private sealed class TrackedStageEnv : IDisposable
        {
            public readonly string RootDir;
            public readonly Meter Meter;
            public readonly StreamMemoryManager StreamMemory;
            public readonly OperatorMemoryManager Allocator;
            public readonly FileCachePersistentStorage PersistentStorage;
            public readonly StateManagerSync<object> StateManager;

            private TrackedStageEnv(
                string rootDir,
                Meter meter,
                StreamMemoryManager streamMemory,
                OperatorMemoryManager allocator,
                FileCachePersistentStorage persistentStorage,
                StateManagerSync<object> stateManager)
            {
                RootDir = rootDir;
                Meter = meter;
                StreamMemory = streamMemory;
                Allocator = allocator;
                PersistentStorage = persistentStorage;
                StateManager = stateManager;
            }

            public static async Task<TrackedStageEnv> CreateAsync(string parentDir, string tag)
            {
                string dir = Path.Combine(parentDir, $"{tag}_{Guid.NewGuid():N}");
                Directory.CreateDirectory(dir);
                var meter = new Meter($"beps_d4_env_{Guid.NewGuid():N}");
                var streamMemory = new StreamMemoryManager($"beps_d4_env_{Guid.NewGuid():N}");
                var allocator = new OperatorMemoryManager("beps_d4_env", tag, meter, streamMemory);
                var persistent = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(dir, "p") });
                var sm = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 4096,
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(dir, "tmp") }
                }, NullLoggerFactory.Instance, meter, $"beps_d4_{tag}", streamMemory);
                await sm.InitializeAsync();
                return new TrackedStageEnv(dir, meter, streamMemory, allocator, persistent, sm);
            }

            public void Dispose()
            {
                StateManager.Dispose();
                PersistentStorage.Dispose();
                Meter.Dispose();
            }
        }

        private static EventBatchWeighted CreateIntStringBatch(IReadOnlyList<(long Key, string Val, int Weight)> rows, IMemoryAllocator allocator)
        {
            var keyCol = Column.Create(allocator);
            var valCol = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator);
            var iterations = new PrimitiveList<uint>(allocator);
            for (int i = 0; i < rows.Count; i++)
            {
                keyCol.Add(new Int64Value(rows[i].Key));
                valCol.Add(new StringValue(rows[i].Val));
                weights.Add(rows[i].Weight);
                iterations.Add(0);
            }
            var wb = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { keyCol, valCol }));
            wb.Rent(1);
            return wb;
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
            return new BEpsilonIncomingBatch(batch, batch.EventBatchData, foldedIdx, foldedW, count, estimatedBytes);
        }

        private static void CommitSingleBucket(
            BEpsilonSiblingBuckets buckets,
            List<BEpsilonMemSlice> slices,
            long bucketId,
            long parentId,
            int height,
            int pageCount,
            long pageBytes,
            long firstPageId)
        {
            var work = new List<BEpsilonSpillWorkItem>();
            long totalBytes = pageCount * pageBytes;
            buckets.PrepareChildSpillWorkForCascade(
                slices,
                new List<(int, long, long, int, int)> { (0, bucketId, -1L, 0, 1) },
                new List<long> { bucketId },
                parentId,
                height,
                totalBytes,
                work,
                out _);
            var pages = Enumerable.Range(0, pageCount)
                .Select(p => new BEpsilonBufferPageRef(firstPageId + p, 0, pageBytes, 100))
                .ToList();
            buckets.CommitSpilledPages(work, new[] { pages }, new long[] { 0 }, new[] { totalBytes }, isFinalWatermarkFlush: false);
        }

        private sealed class SyntheticBudgetClient : IStateManagerClient, IStreamMergeMemoryBudget
        {
            private readonly IStateManagerClient _inner;
            private long _inUse;
            private long _peakInUse;

            public SyntheticBudgetClient(IStateManagerClient inner, long budgetBytes)
            {
                _inner = inner;
                MergeMemoryBudgetBytes = budgetBytes;
            }

            public long MergeMemoryBudgetBytes { get; set; }
            public long MergeMemoryInUseBytes => Volatile.Read(ref _inUse);
            public long PeakMergeMemoryInUseBytes => Volatile.Read(ref _peakInUse);

            public bool TryAcquireMergeMemory(long bytes)
            {
                if (bytes <= 0) return true;
                while (true)
                {
                    long cur = Volatile.Read(ref _inUse);
                    if (cur + bytes > MergeMemoryBudgetBytes) return false;
                    long next = cur + bytes;
                    if (Interlocked.CompareExchange(ref _inUse, next, cur) == cur)
                    {
                        while (true)
                        {
                            long peak = Volatile.Read(ref _peakInUse);
                            if (next <= peak || Interlocked.CompareExchange(ref _peakInUse, next, peak) == peak)
                            {
                                break;
                            }
                        }
                        return true;
                    }
                }
            }

            public void ReleaseMergeMemory(long bytes)
            {
                if (bytes > 0) Interlocked.Add(ref _inUse, -bytes);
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

        private sealed class SyntheticMultiLevelRouter :
            IBPlusTreeKeyRouter<ColumnRowReference>,
            IBPlusTreeUpperLevelGuardHost
        {
            private readonly int _depth;
            private readonly long _rootId;
            private readonly Dictionary<long, List<long>> _childrenByNode;
            private readonly Dictionary<long, int> _depthByNode;
            private readonly Func<long, int, int>? _childIndexPicker;

            public SyntheticMultiLevelRouter(
                int depth,
                long rootId,
                Dictionary<long, List<long>> childrenByNode,
                Dictionary<long, int> depthByNode,
                Func<long, int, int>? childIndexPicker = null)
            {
                _depth = depth;
                _rootId = rootId;
                _childrenByNode = childrenByNode;
                _depthByNode = depthByNode;
                _childIndexPicker = childIndexPicker;
            }

            public IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }
            public int RoutingDepth => _depth;
            public bool SupportsConcurrentRouting => true;
            public int AsyncRouteCalls;
            public bool ForceCacheMissOnRoot;

            public bool IsRoutingNodeCached(long pageId) => true;

            public bool TryRouteSingleLevelBatchFromCache(
                long nodeId,
                ReadOnlySpan<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren,
                out long resolvedNodeId,
                out int depth,
                out int childCount,
                out long missingPageId)
            {
                if (ForceCacheMissOnRoot && nodeId < 0)
                {
                    resolvedNodeId = _rootId;
                    depth = _depth;
                    childCount = 0;
                    missingPageId = _rootId;
                    return false;
                }
                return RouteCore(nodeId, inputSlices, outputSlices, orderedChildren, out resolvedNodeId, out depth, out childCount, out missingPageId);
            }

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                Interlocked.Increment(ref AsyncRouteCalls);
                RouteCore(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int d, out int cc, out _);
                return new ValueTask<(long, int, int)>((resolved, d, cc));
            }

            public ValueTask WarmRoutingNodeAsync(long pageId) => ValueTask.CompletedTask;

            private bool RouteCore(
                long nodeId,
                ReadOnlySpan<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren,
                out long resolvedNodeId,
                out int depth,
                out int childCount,
                out long missingPageId)
            {
                resolvedNodeId = nodeId < 0 ? _rootId : nodeId;
                missingPageId = -1;
                depth = _depthByNode.TryGetValue(resolvedNodeId, out int d) ? d : 1;
                outputSlices.Clear();
                orderedChildren?.Clear();
                if (!_childrenByNode.TryGetValue(resolvedNodeId, out var children) || children.Count == 0)
                {
                    childCount = 0;
                    return true;
                }
                childCount = children.Count;
                if (orderedChildren != null)
                {
                    orderedChildren.AddRange(children);
                }
                for (int s = 0; s < inputSlices.Length; s++)
                {
                    var slice = inputSlices[s];
                    if (slice.Length <= 0) continue;
                    var idxSpan = MemoryMarshal.Cast<byte, int>(slice.SortedIndicesBytes.Span);
                    int runStart = 0;
                    while (runStart < slice.Length)
                    {
                        int row0 = idxSpan[slice.Offset + runStart];
                        int cIdx = _childIndexPicker != null
                            ? Math.Clamp(_childIndexPicker(resolvedNodeId, row0), 0, children.Count - 1)
                            : (row0 % children.Count);
                        int runEnd = runStart + 1;
                        while (runEnd < slice.Length)
                        {
                            int rowN = idxSpan[slice.Offset + runEnd];
                            int cNext = _childIndexPicker != null
                                ? Math.Clamp(_childIndexPicker(resolvedNodeId, rowN), 0, children.Count - 1)
                                : (rowN % children.Count);
                            if (cNext != cIdx) break;
                            runEnd++;
                        }
                        long cid = children[cIdx];
                        long prevCid = cIdx > 0 ? children[cIdx - 1] : -1;
                        outputSlices.Add((s, cid, prevCid, runStart, runEnd - runStart));
                        runStart = runEnd;
                    }
                }
                return true;
            }
        }

        [Fact]
        public void DynamicBufferedCap_ScalesPast16GiBUpTo256GiB_ResetsOnWatermarkAndFree_AndPreservesExplicitCap()
        {
            const long sixGb = 6144L * 1024 * 1024;
            const long twentyFourGb = 24L * 1024 * 1024 * 1024;
            const long maxDynamicGb = 256L * 1024 * 1024 * 1024;
            const long explicitCap = 512L * 1024 * 1024;

            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4L * 1024 * 1024,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 240 * 1024);
            var cappedBuckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4L * 1024 * 1024,
                globalMaxBufferedBytes: explicitCap,
                bufferPageTargetBytes: 240 * 1024);
            Assert.Equal(sixGb, buckets.EffectiveMaxBufferedBytes);
            Assert.Equal(explicitCap, cappedBuckets.EffectiveMaxBufferedBytes);

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // 128 live L2 buckets => 128 * 16 * 12 MiB = 24 GiB (above previous 16 GiB ceiling).
                var routed128 = Enumerable.Range(0, 128).Select(i => (0, 1000L + i, -1L, 0, 1)).ToList();
                var children128 = Enumerable.Range(0, 128).Select(i => 1000L + i).ToList();
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices, routed128, children128, parentId: 1, childHeight: 2, totalRoutedBytes: 128 * 64, spill, out _);
                Assert.Equal(twentyFourGb, buckets.EffectiveMaxBufferedBytes);

                // 2000 live L2 buckets => 375 GiB raw, clamped at exact 256 GiB.
                var routed2000 = Enumerable.Range(0, 2000).Select(i => (0, 5000L + i, -1L, 0, 1)).ToList();
                var children2000 = Enumerable.Range(0, 2000).Select(i => 5000L + i).ToList();
                spill.Clear();
                buckets.PrepareChildSpillWorkForCascade(slices, routed2000, children2000, parentId: 1, childHeight: 2, totalRoutedBytes: 2000 * 64, spill, out _);
                Assert.Equal(maxDynamicGb, buckets.EffectiveMaxBufferedBytes);

                // ResetForNextWatermark resets 256 GiB back to 6 GiB.
                buckets.ResetForNextWatermark();
                Assert.Equal(sixGb, buckets.EffectiveMaxBufferedBytes);

                // FreeAllPages also resets 256 GiB back to 6 GiB.
                spill.Clear();
                buckets.PrepareChildSpillWorkForCascade(slices, routed2000, children2000, parentId: 1, childHeight: 2, totalRoutedBytes: 2000 * 64, spill, out _);
                Assert.Equal(maxDynamicGb, buckets.EffectiveMaxBufferedBytes);
                buckets.FreeAllPages(stores: null);
                Assert.Equal(sixGb, buckets.EffectiveMaxBufferedBytes);

                // Explicit cap remains pinned regardless of live topology.
                spill.Clear();
                cappedBuckets.PrepareChildSpillWorkForCascade(slices, routed2000, children2000, parentId: 1, childHeight: 2, totalRoutedBytes: 2000 * 64, spill, out _);
                Assert.Equal(explicitCap, cappedBuckets.EffectiveMaxBufferedBytes);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SafeDirectL1Bytes_ClampsAtProductionMaxDirectMergeBytes_Respects128KiBGate_AndHandlesBudgetEdges()
        {
            const long mb = 1024L * 1024L;

            // 15k-cache budget (~109.4 MiB, 240 KiB pages): base(7.5) + budget(109.4) = 116.9 MiB < 128 MiB -> 75% = ~87.6 MiB.
            var b15k = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, mergeBudgetProvider: () => 114_688_000L);
            Assert.Equal(((32L * 240 * 1024 + 114_688_000L) * 3L) / 4L, b15k.GetSafeDirectL1Bytes());

            // Large 256 MiB budget with 240 KiB pages clamps maxDirectBytes at 128 MiB -> 75% = 96 MiB.
            var b256 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, mergeBudgetProvider: () => 256 * mb);
            Assert.Equal(96 * mb, b256.GetSafeDirectL1Bytes());

            // Small page target (< 128 KiB) mirrors PrepareBucketAsync by capping maxDirectBytes at 32 * pageTarget (2 MiB -> floor 2 * l1Flush = 2 MiB, not 48 MiB).
            var bSub128k = new BEpsilonSiblingBuckets(1 * mb, 0, 64 * 1024, mergeBudgetProvider: () => 256 * mb);
            Assert.Equal(2 * mb, bSub128k.GetSafeDirectL1Bytes());

            // Overflow guard: long.MaxValue mergeBudget saturates cleanly.
            var bMax = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, mergeBudgetProvider: () => long.MaxValue);
            Assert.Equal(96 * mb, bMax.GetSafeDirectL1Bytes());

            // Negative / zero budget floors at 2 * l1FlushBytes.
            var bZero = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, mergeBudgetProvider: () => -100);
            Assert.Equal(8 * mb, bZero.GetSafeDirectL1Bytes());

            // Non-production (< 1 MiB L1) uses max(2 * l1, 2 * maxGroup).
            var bSmall = new BEpsilonSiblingBuckets(64 * 1024, 0, 8 * 1024, maxGroupFlushBytes: 192 * 1024, mergeBudgetProvider: () => 256 * mb);
            Assert.Equal(384 * 1024, bSmall.GetSafeDirectL1Bytes());
        }

        [Fact]
        public void ShouldBufferAtInternalLevel_LiveHeightForAllScales_L1OverflowThreshold_AndPendingIsolation()
        {
            const long mb = 1024L * 1024L;
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);

            Assert.False(buckets.ShouldBufferAtInternalLevel(1));
            Assert.False(buckets.ShouldBufferAtInternalLevel(2));
            Assert.False(buckets.ShouldBufferAtInternalLevel(3));

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // Unspilled MemSlices-only L2 frontier must not self-trigger.
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 8001L, -1L, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                Assert.False(buckets.ShouldBufferAtInternalLevel(2));
                buckets.DiscardUnspilledMemSlices();

                // 15 saturated committed L1 buckets (< 16 minimum) do not trigger height 2.
                for (int i = 0; i < 15; i++)
                {
                    CommitSingleBucket(buckets, slices, 1000L + i, 1, 1, 1, 170 * mb, 100 + i);
                }
                Assert.False(buckets.ShouldBufferAtInternalLevel(2));

                // Pending-only 16th L1 does not raise activeL1Count until committed.
                var w16 = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices, new List<(int, long, long, int, int)> { (0, 1015L, -1L, 0, 1) }, new List<long> { 1015L }, 1, 1, 10 * mb, w16, out _);
                Assert.False(buckets.ShouldBufferAtInternalLevel(2));
                buckets.CommitSpilledPages(w16, new[] { new List<BEpsilonBufferPageRef> { new(115, 0, 10 * mb, 100) } }, new long[] { 0 }, new[] { 10 * mb }, false);
                Assert.True(buckets.ShouldBufferAtInternalLevel(2));
                Assert.False(buckets.ShouldBufferAtInternalLevel(3));

                // Pending-only 17th L1 does not dilute the 160 MiB committed L1 average.
                var wPending = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices, new List<(int, long, long, int, int)> { (0, 1099L, -1L, 0, 1) }, new List<long> { 1099L }, 1, 1, 1 * mb, wPending, out _);
                Assert.True(buckets.ShouldBufferAtInternalLevel(2));

                // Reset clears state; pending-spill L3 triggers height 3 only.
                buckets.ResetForNextWatermark();
                Assert.False(buckets.ShouldBufferAtInternalLevel(2));

                var l3Work = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices, new List<(int, long, long, int, int)> { (0, 9001L, -1L, 0, 1) }, new List<long> { 9001L }, 1, 3, 16 * mb, l3Work, out _);
                Assert.True(buckets.ShouldBufferAtInternalLevel(3));
                Assert.False(buckets.ShouldBufferAtInternalLevel(2));

                buckets.FreeAllPages(stores: null);
                Assert.False(buckets.ShouldBufferAtInternalLevel(3));

                // Small-scale (< 1 MiB L1) still detects live internal buckets at heightAboveLeaves >= 2.
                var smallBuckets = new BEpsilonSiblingBuckets(64 * 1024, 0, 8 * 1024, internalFlushBytes: 256 * 1024);
                Assert.False(smallBuckets.ShouldBufferAtInternalLevel(2));
                CommitSingleBucket(smallBuckets, slices, 7001L, 1, 2, 1, 32 * 1024, 700);
                Assert.True(smallBuckets.ShouldBufferAtInternalLevel(2));
                Assert.False(smallBuckets.ShouldBufferAtInternalLevel(3));
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void ComputeCascadeL1GroupSize_PacksNormalCascade_ScalesHugeSource_AndClampsOverflow()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                var orderedL1 = new List<long>(150);
                var routedL1 = new List<(int, long, long, int, int)>(150);
                for (int c = 0; c < 150; c++)
                {
                    long cid = 1000 + c;
                    orderedL1.Add(cid);
                    routedL1.Add((0, cid, c > 0 ? cid - 1 : -1, 0, 1));
                }

                // Normal 32 MiB L2 -> L1 cascade packs into ~15-16 grouped buckets.
                var bucketsNormal = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, internalFlushBytes: 32 * mb);
                var normalSpill = new List<BEpsilonSpillWorkItem>();
                bucketsNormal.PrepareChildSpillWorkForCascade(slices, routedL1, orderedL1, 500, 1, 32 * mb, normalSpill, out _);
                Assert.InRange(normalSpill.Count, 10, 25);

                // Huge 3.2 GiB source L2 scales groupSize down so each L1 fits single-pass.
                var bucketsHuge = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 114_688_000L);
                var hugeSpill = new List<BEpsilonSpillWorkItem>();
                bucketsHuge.PrepareChildSpillWorkForCascade(slices, routedL1, orderedL1, 500, 1, 32 * mb, hugeSpill, out _, 0, 3200 * mb);
                Assert.InRange(hugeSpill.Count, 45, 75);

                // Tiny routedBytes (1 B) with large secondary minBucketBytes (24 MiB) clamps to maxGroup=32 (~5 groups).
                var bucketsTiny = new BEpsilonSiblingBuckets(48 * mb, 1024 * mb, 240 * 1024, maxGroupFlushBytes: 96 * mb, internalFlushBytes: 96 * mb);
                var tinySpill = new List<BEpsilonSpillWorkItem>();
                bucketsTiny.PrepareChildSpillWorkForCascade(slices, routedL1, orderedL1, 500, 1, 1, tinySpill, out _);
                Assert.InRange(tinySpill.Count, 4, 8);

                // long.MaxValue sourceBucketTotalBytes does not overflow ceiling division (scales down to gs=1 -> 150 groups).
                var bucketsMaxSource = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
                var maxSpill = new List<BEpsilonSpillWorkItem>();
                bucketsMaxSource.PrepareChildSpillWorkForCascade(slices, routedL1, orderedL1, 500, 1, 32 * mb, maxSpill, out _, 0, long.MaxValue);
                Assert.Equal(150, maxSpill.Count);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task PinStateLifecycle_TracksMonotonicInitialBytes_AndResetsOnFullStealRemoveResetAndFree()
        {
            const long mb = 1024L * 1024L;
            var pinnedIdField = typeof(BEpsilonSiblingBuckets).GetField("_pinnedInternalCascadeBucketId", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var pinnedInitialField = typeof(BEpsilonSiblingBuckets).GetField("_pinnedInternalCascadeInitialBytes", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var pinnedSlicesField = typeof(BEpsilonSiblingBuckets).GetField("_pinnedInternalBackpressureSlices", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var bucketsField = typeof(BEpsilonSiblingBuckets).GetField("_buckets", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var removeMethod = typeof(BEpsilonSiblingBuckets).GetMethod("RemoveBucketLocked", BindingFlags.Instance | BindingFlags.NonPublic)!;

            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4 * mb,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 240 * 1024,
                trackKeyBounds: true,
                internalFlushBytes: 32 * mb,
                mergeBudgetProvider: () => 114_688_000L);

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // 1. Monotonic initial-byte tracking across slices and mid-cascade growth.
                CommitSingleBucket(buckets, slices, 9001L, 1, 2, 20, 40 * mb, 100);
                var s1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(s1);
                Assert.IsType<BEpsilonBoundedWorkItem>(s1);
                Assert.Equal(40 * mb, s1!.ByteSize);
                Assert.Equal(800 * mb, s1.SourceBucketTotalBytes);
                buckets.ReleaseInFlightBytes(s1.ByteSize, s1);

                var s2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(s2);
                Assert.Equal(40 * mb, s2!.ByteSize);
                Assert.Equal(800 * mb, s2.SourceBucketTotalBytes);
                buckets.ReleaseInFlightBytes(s2.ByteSize, s2);

                CommitSingleBucket(buckets, slices, 9001L, 1, 2, 10, 40 * mb, 200);
                var s3 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(s3);
                Assert.Equal(1120 * mb, s3!.SourceBucketTotalBytes);
                buckets.ReleaseInFlightBytes(s3.ByteSize, s3);

                var s4 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(s4);
                Assert.Equal(1120 * mb, s4!.SourceBucketTotalBytes);
                buckets.ReleaseInFlightBytes(s4.ByteSize, s4);

                // 2. Full steal resets all three pin fields (including positive BP slice counter) even when a pending spill keeps 9001 alive.
                var keepAlivePending = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices, new List<(int, long, long, int, int)> { (0, 9001L, -1L, 0, 1) }, new List<long> { 9001L }, 1, 2, 1 * mb, keepAlivePending, out _);
                var bp1 = buckets.WaitForBufferSpaceAsync(buckets.EffectiveMaxBufferedBytes - 10 * mb, CancellationToken.None);
                Assert.False(bp1.IsCompleted);
                try
                {
                    var bpSlice = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(bpSlice);
                    Assert.True((int)pinnedSlicesField.GetValue(buckets)! > 0);
                    buckets.ReleaseInFlightBytes(bpSlice!.ByteSize, bpSlice);

                    while (true)
                    {
                        var rem = buckets.TryTakeNextBucketImmediate();
                        if (rem == null) break;
                        buckets.ReleaseInFlightBytes(rem.ByteSize, rem);
                    }
                    Assert.Equal(0L, (long)pinnedIdField.GetValue(buckets)!);
                    Assert.Equal(0L, (long)pinnedInitialField.GetValue(buckets)!);
                    Assert.Equal(0, (int)pinnedSlicesField.GetValue(buckets)!);
                }
                finally
                {
                    if (!bp1.IsCompleted)
                    {
                        buckets.FreeAllPages(stores: null);
                    }
                }
                await bp1.WaitAsync(TimeSpan.FromSeconds(10));

                // Commit smaller 760 MiB into same bucket 9001 under backpressure -> reports 760 MiB, positive BP counter.
                var pages760 = Enumerable.Range(0, 19).Select(p => new BEpsilonBufferPageRef(300 + p, 0, 40 * mb, 100)).ToList();
                buckets.CommitSpilledPages(keepAlivePending, new[] { pages760 }, new long[] { 0 }, new[] { 760 * mb }, false);
                using var bp2Cts = new CancellationTokenSource();
                var bp2 = buckets.WaitForBufferSpaceAsync(buckets.EffectiveMaxBufferedBytes - 10 * mb, bp2Cts.Token);
                Assert.False(bp2.IsCompleted);
                try
                {
                    var fresh = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(fresh);
                    Assert.Equal(760 * mb, fresh!.SourceBucketTotalBytes);
                    buckets.ReleaseInFlightBytes(fresh.ByteSize, fresh);

                    // 3. ResetForNextWatermark clears all three pin fields including positive BP slice counter.
                    Assert.Equal(9001L, (long)pinnedIdField.GetValue(buckets)!);
                    Assert.True((int)pinnedSlicesField.GetValue(buckets)! > 0);
                    buckets.ResetForNextWatermark();
                    Assert.Equal(0L, (long)pinnedIdField.GetValue(buckets)!);
                    Assert.Equal(0L, (long)pinnedInitialField.GetValue(buckets)!);
                    Assert.Equal(0, (int)pinnedSlicesField.GetValue(buckets)!);
                }
                finally
                {
                    bp2Cts.Cancel();
                }
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => bp2.WaitAsync(TimeSpan.FromSeconds(10)));

                // 4. FreeAllPages clears all three pin fields including positive BP slice counter.
                CommitSingleBucket(buckets, slices, 9001L, 1, 2, 20, 40 * mb, 400);
                var bp3 = buckets.WaitForBufferSpaceAsync(buckets.EffectiveMaxBufferedBytes - 10 * mb, CancellationToken.None);
                Assert.False(bp3.IsCompleted);
                try
                {
                    var pFree = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(pFree);
                    buckets.ReleaseInFlightBytes(pFree!.ByteSize, pFree);
                    Assert.Equal(9001L, (long)pinnedIdField.GetValue(buckets)!);
                    Assert.True((int)pinnedSlicesField.GetValue(buckets)! > 0);
                    buckets.FreeAllPages(stores: null);
                    Assert.Equal(0L, (long)pinnedIdField.GetValue(buckets)!);
                    Assert.Equal(0L, (long)pinnedInitialField.GetValue(buckets)!);
                    Assert.Equal(0, (int)pinnedSlicesField.GetValue(buckets)!);
                }
                finally
                {
                    if (!bp3.IsCompleted)
                    {
                        buckets.FreeAllPages(stores: null);
                    }
                }
                await bp3.WaitAsync(TimeSpan.FromSeconds(10));

                // 5. RemoveBucketLocked clears all three pin fields including positive BP slice counter.
                CommitSingleBucket(buckets, slices, 9001L, 1, 2, 20, 40 * mb, 500);
                var bp4 = buckets.WaitForBufferSpaceAsync(buckets.EffectiveMaxBufferedBytes - 10 * mb, CancellationToken.None);
                Assert.False(bp4.IsCompleted);
                try
                {
                    var pRem = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(pRem);
                    buckets.ReleaseInFlightBytes(pRem!.ByteSize, pRem);
                    Assert.Equal(9001L, (long)pinnedIdField.GetValue(buckets)!);
                    Assert.True((int)pinnedSlicesField.GetValue(buckets)! > 0);
                    var dict = (Dictionary<long, BEpsilonBucket>)bucketsField.GetValue(buckets)!;
                    var pinnedBucket = dict[9001L];
                    removeMethod.Invoke(buckets, new object[] { pinnedBucket });
                    Assert.Equal(0L, (long)pinnedIdField.GetValue(buckets)!);
                    Assert.Equal(0L, (long)pinnedInitialField.GetValue(buckets)!);
                    Assert.Equal(0, (int)pinnedSlicesField.GetValue(buckets)!);
                }
                finally
                {
                    buckets.FreeAllPages(stores: null);
                }
                await bp4.WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step05_PinnedL2Cascade_FinishesSlicesBeforeSmallL1_PreservesPinAcrossFullL1Drain_AndRespectsLookaheadFilter()
        {
            const long mb = 1024L * 1024L;
            const long mergeBudget = 114_688_000L;
            var pinnedIdField = typeof(BEpsilonSiblingBuckets).GetField("_pinnedInternalCascadeBucketId", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4 * mb,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 240 * 1024,
                maxGroupFlushBytes: 12 * mb,
                internalFlushBytes: 32 * mb,
                mergeBudgetProvider: () => mergeBudget);

            long safeDirect = buckets.GetSafeDirectL1Bytes();
            Assert.InRange(safeDirect, 75 * mb, 100 * mb);

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // 800 MiB L2 bucket (above ~700 MiB idle L2 threshold).
                CommitSingleBucket(buckets, slices, 9001L, 1, 2, 20, 40 * mb, 100);
                var first = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(first);
                Assert.Equal(2, first!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(first.ByteSize, first);

                // 30 MiB L1 bucket (< safeDirect, 30 + 40 <= 116.9 MiB).
                CommitSingleBucket(buckets, slices, 2001L, 9001L, 1, 1, 30 * mb, 201);

                // D2 Lookahead must not steal pinned L2 and must not bypass Step 0.5 to steal sub-ceiling L1.
                long bufferedBeforeLookahead = buckets.TotalBufferedBytes;
                var rejectCascades = new BEpsilonLookaheadFilter(rejectInternalCascades: true);
                Assert.Null(buckets.TryTakeNextBucketForLookahead(in rejectCascades));
                Assert.Null(buckets.TryTakeNextBucketForLookaheadOuterNullable(in rejectCascades));
                Assert.Equal(0L, buckets.InFlightBytes);
                Assert.Equal(bufferedBeforeLookahead, buckets.TotalBufferedBytes);

                // Real take continues pinned L2 before draining 30 MiB L1.
                var second = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(second);
                Assert.Equal(2, second!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(second.ByteSize, second);

                // Push L1 to 95 MiB (>= safeDirect ~87.6 MiB) -> fullL1 safety valve triggers while respecting lookahead filter.
                CommitSingleBucket(buckets, slices, 2001L, 9001L, 1, 65, 1 * mb, 202);
                long bufferedWithFullL1 = buckets.TotalBufferedBytes;
                var deferFullL1 = new BEpsilonLookaheadFilter(
                    rejectInternalCascades: true,
                    checkMergeBudget: true,
                    baseDirectBytes: 32L * 240 * 1024,
                    minEstimatedDirectPageBytes: 16 * 1024,
                    maxDirectMergePages: 1024,
                    maxDirectMergeBytes: 128 * mb,
                    minHybridPages: 34,
                    availableNowBytes: 20 * mb,
                    availableAfterCurrentBytes: 100 * mb);
                Assert.Null(buckets.TryTakeNextBucketForLookahead(in deferFullL1));
                Assert.Equal(0L, buckets.InFlightBytes);
                Assert.Equal(bufferedWithFullL1, buckets.TotalBufferedBytes);

                // Real take drains fullL1 (95 MiB) first while preserving pin 9001.
                var third = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(third);
                Assert.Equal(1, third!.HeightAboveLeaves);
                Assert.Equal(95 * mb, third.ByteSize);
                Assert.Equal(9001L, (long)pinnedIdField.GetValue(buckets)!);
                buckets.ReleaseInFlightBytes(third.ByteSize, third);

                // Resumed L2 slice preserves 800 MiB SourceBucketTotalBytes (kills pin-clear on fullL1).
                var fourth = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(fourth);
                Assert.Equal(2, fourth!.HeightAboveLeaves);
                Assert.Equal(800 * mb, fourth.SourceBucketTotalBytes);
                buckets.ReleaseInFlightBytes(fourth.ByteSize, fourth);

                // On large Wall-1 cap (6 GiB, productionL2ReadyBytes > 0), pinned L2 does NOT yield after 8 slices under hard backpressure.
                var bpBuckets = new BEpsilonSiblingBuckets(4 * mb, 6 * 1024 * mb, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
                CommitSingleBucket(bpBuckets, slices, 9100L, 1, 2, 100, 64 * mb, 1000);
                var s0 = bpBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(s0);
                Assert.Equal(2, s0!.HeightAboveLeaves);
                bpBuckets.ReleaseInFlightBytes(s0.ByteSize, s0);
                CommitSingleBucket(bpBuckets, slices, 2100L, 9100L, 1, 20, 1 * mb, 2000);
                for (int i = 0; i < 10; i++)
                {
                    var next = bpBuckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(next);
                    Assert.Equal(2, next!.HeightAboveLeaves);
                    bpBuckets.ReleaseInFlightBytes(next.ByteSize, next);
                }
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void Step05AndStep0_PinnedCascade_ReservesDirectMergeHeadroomBeforeAnotherSlice(bool watermark)
        {
            const long mb = 1024L * 1024L;
            const int pageBytes = 240 * 1024;
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, pageBytes, maxGroupFlushBytes: 12 * mb, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
            Assert.Equal(96 * mb, buckets.GetSafeDirectL1Bytes());

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                long nextPageId = 100;

                void CommitMetadata(long childId, int height, long bytes)
                {
                    var work = new List<BEpsilonSpillWorkItem>();
                    buckets.PrepareChildSpillWorkForCascade(
                        slices,
                        new List<(int, long, long, int, int)> { (0, childId, -1L, 0, 1) },
                        new List<long> { childId },
                        height == 1 ? 9001L : 1L,
                        height,
                        bytes,
                        work,
                        out _);
                    var pages = new List<BEpsilonBufferPageRef>();
                    for (long remaining = bytes; remaining > 0; remaining -= pageBytes)
                    {
                        pages.Add(new BEpsilonBufferPageRef(nextPageId++, 0, Math.Min(pageBytes, remaining), 1));
                    }
                    buckets.CommitSpilledPages(work, new[] { pages }, new long[] { 0 }, new[] { bytes }, false);
                }

                // Pin an 832 MiB L2, then place an 89 MiB L1 child below the 96 MiB valve.
                CommitMetadata(9001L, 2, 832 * mb);
                var initial = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(initial);
                Assert.Equal(2, initial!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(initial.ByteSize, initial);
                CommitMetadata(2001L, 1, 89 * mb);
                if (watermark)
                {
                    buckets.MarkDrainingToWatermark();
                }

                bool sawL1 = false;
                for (int slice = 0; slice < 64; slice++)
                {
                    var next = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(next);
                    try
                    {
                        if (next!.HeightAboveLeaves == 1)
                        {
                            sawL1 = true;
                            Assert.True(next.Pages.Count <= 1024);
                            Assert.True(next.ByteSize <= 128 * mb,
                                $"L1 reached {next.ByteSize / (double)mb:F2} MiB before draining; exceeds 128 MiB direct ceiling.");
                            break;
                        }
                        Assert.Equal(2, next.HeightAboveLeaves);
                        Assert.True(89 * mb + next.ByteSize <= 128 * mb);
                        long hotBytes = next.ByteSize * 7 / 10;
                        CommitMetadata(2001L, 1, hotBytes);
                        CommitMetadata(2002L, 1, next.ByteSize - hotBytes);
                    }
                    finally
                    {
                        buckets.ReleaseInFlightBytes(next!.ByteSize, next);
                    }
                }
                Assert.True(sawL1);

                // Empty-L1 secondary cascade (F29/F13): even with no L1 present, first slice stays <= 128 MiB in both normal and watermark modes.
                var secBuckets = new BEpsilonSiblingBuckets(48 * mb, 1024 * mb, 240 * 1024, maxGroupFlushBytes: 96 * mb, internalFlushBytes: 96 * mb, mergeBudgetProvider: () => 256 * mb);
                CommitSingleBucket(secBuckets, slices, 9500L, 1, 2, 400, 1 * mb, 50_000);
                if (watermark)
                {
                    secBuckets.MarkDrainingToWatermark();
                }
                var secFirst = secBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(secFirst);
                Assert.Equal(2, secFirst!.HeightAboveLeaves);
                Assert.True(secFirst.ByteSize <= 128 * mb,
                    $"Empty-L1 secondary slice was {secFirst.ByteSize / (double)mb:F2} MiB; exceeds 128 MiB direct ceiling.");
                secBuckets.ReleaseInFlightBytes(secFirst.ByteSize, secFirst);

                // With a 90 MiB child L1 present on secondary, next take stays within 128 MiB (both normal and watermark).
                CommitSingleBucket(secBuckets, slices, 2500L, 9500L, 1, 90, 1 * mb, 60_000);
                var secNext = secBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(secNext);
                Assert.True(secNext!.HeightAboveLeaves == 1 || 90 * mb + secNext.ByteSize <= 128 * mb);
                secBuckets.ReleaseInFlightBytes(secNext.ByteSize, secNext);

                // Prospective page-count headroom (F1/F13/F33): 767 x 40 KiB L1 child never exceeds 1024 pages after next cascade.
                var pageBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, pageBytes, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
                CommitSingleBucket(pageBuckets, slices, 9600L, 1, 2, 4000, pageBytes, 70_000);
                var pInit = pageBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(pInit);
                pageBuckets.ReleaseInFlightBytes(pInit!.ByteSize, pInit);
                CommitSingleBucket(pageBuckets, slices, 2600L, 9600L, 1, 767, 40 * 1024, 80_000);
                if (watermark)
                {
                    pageBuckets.MarkDrainingToWatermark();
                }
                var pNext = pageBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(pNext);
                if (pNext!.HeightAboveLeaves == 2)
                {
                    int appendedPages = (int)((pNext.ByteSize + pageBytes - 1) / pageBytes);
                    Assert.True(767 + appendedPages <= 1024);
                }
                pageBuckets.ReleaseInFlightBytes(pNext.ByteSize, pNext);

                // MinEstimatedDirectPageBytes (F27): 550 x 10 KiB pages (8.59 MiB estimated) trips 6 MiB valve on 8 MiB maxDirect.
                var tinyPageBuckets = new BEpsilonSiblingBuckets(1 * mb, 0, 128 * 1024, internalFlushBytes: 8 * mb, mergeBudgetProvider: () => 4 * mb);
                CommitSingleBucket(tinyPageBuckets, slices, 9650L, 1, 2, 64, 256 * 1024, 85_000);
                CommitSingleBucket(tinyPageBuckets, slices, 2650L, 9650L, 1, 550, 10 * 1024, 86_000);
                if (watermark)
                {
                    tinyPageBuckets.MarkDrainingToWatermark();
                }
                var tinyNext = tinyPageBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(tinyNext);
                Assert.Equal(1, tinyNext!.HeightAboveLeaves);
                tinyPageBuckets.ReleaseInFlightBytes(tinyNext.ByteSize, tinyNext);

                // Unrelated L1 scoping and slice floor (F31): 89 MiB secondary budget (maxDirect 96.5 MiB, safeDirect 96 MiB).
                var bandBuckets = new BEpsilonSiblingBuckets(48 * mb, 1024 * mb, pageBytes, maxGroupFlushBytes: 96 * mb, internalFlushBytes: 96 * mb, mergeBudgetProvider: () => 89 * mb);
                CommitSingleBucket(bandBuckets, slices, 9700L, 1, 2, 1600, pageBytes, 90_000);
                var bInit = bandBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(bInit);
                bandBuckets.ReleaseInFlightBytes(bInit!.ByteSize, bInit);
                // Unrelated 95.9 MiB L1 (different ParentId) does not shrink active L2 slices to 2-page micro-slices.
                CommitSingleBucket(bandBuckets, slices, 2701L, 9999L, 1, 409, pageBytes, 95_000);
                if (watermark)
                {
                    bandBuckets.MarkDrainingToWatermark();
                }
                var bUnrelated = bandBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(bUnrelated);
                Assert.Equal(2, bUnrelated!.HeightAboveLeaves);
                Assert.True(bUnrelated.ByteSize >= 64 * mb,
                    $"Unrelated L1 shrank active L2 slice to {bUnrelated.ByteSize / (double)mb:F2} MiB.");
                bandBuckets.ReleaseInFlightBytes(bUnrelated.ByteSize, bUnrelated);
                // Child 95.9 MiB L1 (matching ParentId) drains immediately rather than degenerating to 2-page slices.
                CommitSingleBucket(bandBuckets, slices, 2702L, 9700L, 1, 409, pageBytes, 96_000);
                var bChild = bandBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(bChild);
                Assert.Equal(1, bChild!.HeightAboveLeaves);
                bandBuckets.ReleaseInFlightBytes(bChild.ByteSize, bChild);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task Step05_PinnedUpperYield_SelectsLowerCommittedWork_RespectsSpaceWakeAndNonBackpressure_AndPreservesLookahead()
        {
            const long mb = 1024L * 1024L;
            var pinnedIdField = typeof(BEpsilonSiblingBuckets).GetField("_pinnedInternalCascadeBucketId", BindingFlags.Instance | BindingFlags.NonPublic)!;
            const int childCount = 150;
            var batch = CreateIntStringBatch(Enumerable.Range(0, childCount).Select(i => ((long)i, "a", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64 * mb);
                var singleSlice = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var fullSlice = new List<BEpsilonMemSlice> { new(inc, 0, childCount) };

                // Subcase A (F2): 8 BP slices of L3 into 150 sub-threshold L2 children (3.41 MiB < 8 MiB) must yield to height 2, not re-pin L3.
                const long sixGb = 6 * 1024 * mb;
                var l3ToL2 = new BEpsilonSiblingBuckets(4 * mb, sixGb, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
                CommitSingleBucket(l3ToL2, fullSlice, 9900L, 1, 3, 96, 64 * mb, 100);

                var children = Enumerable.Range(0, childCount).Select(i => 10_000L + i).ToList();
                var routed = Enumerable.Range(0, childCount).Select(i => (0, children[i], i == 0 ? -1L : children[i - 1], i, 1)).ToList();
                long bytesPerChildPerSlice = 64 * mb / childCount;
                for (int slice = 0; slice < 8; slice++)
                {
                    var src = l3ToL2.TryTakeNextBucketImmediate();
                    Assert.NotNull(src);
                    Assert.Equal(3, src!.HeightAboveLeaves);
                    var childWork = new List<BEpsilonSpillWorkItem>();
                    l3ToL2.PrepareChildSpillWorkForCascade(fullSlice, routed, children, 9900L, 2, src.ByteSize, childWork, out _);
                    l3ToL2.CommitSpilledPages(
                        childWork,
                        childWork.Select((_, c) => new List<BEpsilonBufferPageRef> { new(1000 + slice * childCount + c, 0, bytesPerChildPerSlice, 1) }).ToArray(),
                        new long[childCount],
                        Enumerable.Repeat(bytesPerChildPerSlice, childCount).ToArray(),
                        false);
                    l3ToL2.ReleaseInFlightBytes(src.ByteSize, src);
                }
                Assert.True(l3ToL2.TotalBufferedBytes >= sixGb * 85 / 100);
                Assert.True(8 * bytesPerChildPerSlice < 8 * mb);
                var yieldedL2 = l3ToL2.TryTakeNextBucketImmediate();
                Assert.NotNull(yieldedL2);
                Assert.Equal(2, yieldedL2!.HeightAboveLeaves);
                Assert.Equal(0L, (long)pinnedIdField.GetValue(l3ToL2)!);
                l3ToL2.ReleaseInFlightBytes(yieldedL2.ByteSize, yieldedL2);

                // Subcase B (F9/F18/F23): Non-BP L3 slices never yield and do not consume BP slice quota; _spaceWakeTcs (< 85%) triggers 8-slice yield without mutating pin on lookahead.
                var spaceWakeBuckets = new BEpsilonSiblingBuckets(4 * mb, sixGb, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
                CommitSingleBucket(spaceWakeBuckets, singleSlice, 9901L, 1, 3, 25, 64 * mb, 20_000);
                // 1600 MiB < 85% of 6 GiB -> not under backpressure; Step 3b/4a pins L3.
                var nb1 = spaceWakeBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(nb1);
                Assert.Equal(3, nb1!.HeightAboveLeaves);
                spaceWakeBuckets.ReleaseInFlightBytes(nb1.ByteSize, nb1);
                CommitSingleBucket(spaceWakeBuckets, singleSlice, 2001L, 9901L, 1, 40, 1 * mb, 21_000);

                // 9 more slices outside backpressure must all stay on L3 (kills deleting bpNow guard and verifies non-BP slices don't burn BP quota).
                for (int i = 0; i < 9; i++)
                {
                    var s = spaceWakeBuckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(s);
                    Assert.Equal(3, s!.HeightAboveLeaves);
                    spaceWakeBuckets.ReleaseInFlightBytes(s.ByteSize, s);
                }

                // Now park WaitForBufferSpaceAsync while buffered < 85% to trigger bpNow solely via _spaceWakeTcs != null.
                Assert.True(spaceWakeBuckets.TotalBufferedBytes < sixGb * 85 / 100);
                var parked = spaceWakeBuckets.WaitForBufferSpaceAsync(sixGb, CancellationToken.None);
                Assert.False(parked.IsCompleted);
                try
                {
                    for (int slice = 1; slice <= 8; slice++)
                    {
                        var s = spaceWakeBuckets.TryTakeNextBucketImmediate();
                        Assert.NotNull(s);
                        Assert.Equal(3, s!.HeightAboveLeaves);
                        spaceWakeBuckets.ReleaseInFlightBytes(s.ByteSize, s);
                    }
                    var pinnedInitialField = typeof(BEpsilonSiblingBuckets).GetField("_pinnedInternalCascadeInitialBytes", BindingFlags.Instance | BindingFlags.NonPublic)!;
                    var pinnedSlicesField = typeof(BEpsilonSiblingBuckets).GetField("_pinnedInternalBackpressureSlices", BindingFlags.Instance | BindingFlags.NonPublic)!;

                    // Lookahead deferral must not clear pin state.
                    var deferAllL1 = new BEpsilonLookaheadFilter(
                        rejectInternalCascades: true,
                        checkMergeBudget: true,
                        baseDirectBytes: 8 * mb,
                        minEstimatedDirectPageBytes: 16 * 1024,
                        maxDirectMergePages: 1024,
                        maxDirectMergeBytes: 128 * mb,
                        minHybridPages: 34,
                        availableNowBytes: 0,
                        availableAfterCurrentBytes: 64 * mb);
                    Assert.Null(spaceWakeBuckets.TryTakeNextBucketForLookahead(in deferAllL1));
                    Assert.Equal(9901L, (long)pinnedIdField.GetValue(spaceWakeBuckets)!);
                    Assert.Equal(1600 * mb, (long)pinnedInitialField.GetValue(spaceWakeBuckets)!);
                    Assert.Equal(8, (int)pinnedSlicesField.GetValue(spaceWakeBuckets)!);

                    // Accepted lookahead yield steals the L1 without mutating any _pinnedInternalCascade* state (F25/F30).
                    var acceptL1 = new BEpsilonLookaheadFilter(rejectInternalCascades: true);
                    var lookaheadL1 = spaceWakeBuckets.TryTakeNextBucketForLookahead(in acceptL1);
                    Assert.NotNull(lookaheadL1);
                    Assert.Equal(1, lookaheadL1!.HeightAboveLeaves);
                    Assert.Equal(9901L, (long)pinnedIdField.GetValue(spaceWakeBuckets)!);
                    Assert.Equal(1600 * mb, (long)pinnedInitialField.GetValue(spaceWakeBuckets)!);
                    Assert.Equal(8, (int)pinnedSlicesField.GetValue(spaceWakeBuckets)!);
                    spaceWakeBuckets.ReleaseInFlightBytes(lookaheadL1.ByteSize, lookaheadL1);

                    // Real 9th BP take yields to the next 40 MiB L1 and clears all pin fields.
                    CommitSingleBucket(spaceWakeBuckets, singleSlice, 2002L, 9901L, 1, 40, 1 * mb, 22_000);
                    var yieldedL1 = spaceWakeBuckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(yieldedL1);
                    Assert.Equal(1, yieldedL1!.HeightAboveLeaves);
                    Assert.Equal(40 * mb, yieldedL1.ByteSize);
                    Assert.Equal(0L, (long)pinnedIdField.GetValue(spaceWakeBuckets)!);
                    Assert.Equal(0L, (long)pinnedInitialField.GetValue(spaceWakeBuckets)!);
                    Assert.Equal(0, (int)pinnedSlicesField.GetValue(spaceWakeBuckets)!);
                    spaceWakeBuckets.ReleaseInFlightBytes(yieldedL1.ByteSize, yieldedL1);
                }
                finally
                {
                    spaceWakeBuckets.FreeAllPages(stores: null);
                }
                await parked.WaitAsync(TimeSpan.FromSeconds(10));

                // Subcase C (F14): On explicit 1 GiB small cap (productionL2ReadyBytes == 0), pinned L2 under hard backpressure yields to L1 within <= 8 takes.
                var smallCapBuckets = new BEpsilonSiblingBuckets(4 * mb, 1024 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
                CommitSingleBucket(smallCapBuckets, singleSlice, 9001L, 1, 2, 900, 1 * mb, 30_000);
                var smallParked = smallCapBuckets.WaitForBufferSpaceAsync(1024 * mb, CancellationToken.None);
                Assert.False(smallParked.IsCompleted);
                try
                {
                    var firstL2 = smallCapBuckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(firstL2);
                    Assert.Equal(2, firstL2!.HeightAboveLeaves);
                    smallCapBuckets.ReleaseInFlightBytes(firstL2.ByteSize, firstL2);

                    CommitSingleBucket(smallCapBuckets, singleSlice, 2001L, 9001L, 1, 40, 1 * mb, 40_000);
                    bool drainedL1 = false;
                    for (int take = 0; take < 8 && !drainedL1; take++)
                    {
                        var w = smallCapBuckets.TryTakeNextBucketImmediate();
                        Assert.NotNull(w);
                        smallCapBuckets.ReleaseInFlightBytes(w!.ByteSize, w);
                        drainedL1 = w.HeightAboveLeaves == 1;
                    }
                    Assert.True(drainedL1);
                }
                finally
                {
                    smallCapBuckets.FreeAllPages(stores: null);
                }
                await smallParked.WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step0_Watermark_PrefersPinnedL2AtBestHeight_DrainsFullL1WhileCascading_PreservesElevatorOrder_AndDisablesZeroBudgetValve()
        {
            const long mb = 1024L * 1024L;
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // Phase 1 (F5/F4): Dedicated watermark pinned-L2 preference with NO L3 bucket present.
                CommitSingleBucket(buckets, slices, 9001L, 1, 2, 20, 40 * mb, 100);
                var pinTake = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(pinTake);
                Assert.Equal(2, pinTake!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(pinTake.ByteSize, pinTake);

                // Add larger competing L2 (9002 = 1000 MiB, page IDs 200..224); pinned 9001 (760 MiB remaining, page IDs 101..119) wins at watermark.
                CommitSingleBucket(buckets, slices, 9002L, 1, 2, 25, 40 * mb, 200);
                buckets.MarkDrainingToWatermark();
                var wmPinned = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(wmPinned);
                Assert.Equal(2, wmPinned!.HeightAboveLeaves);
                Assert.Equal(800 * mb, wmPinned.SourceBucketTotalBytes);
                Assert.InRange(wmPinned.Pages[0].PageId, 100L, 119L);
                buckets.ReleaseInFlightBytes(wmPinned.ByteSize, wmPinned);
                buckets.ResetForNextWatermark();

                // Phase 2: Full L1 drains first while L3/L2 exist, then L3 (highest height) cascades in capped slices before L2.
                CommitSingleBucket(buckets, slices, 9001L, 1, 2, 20, 40 * mb, 100);
                CommitSingleBucket(buckets, slices, 9900L, 1, 3, 5, 40 * mb, 300);
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 0, 1) }, new List<long> { 10L, 20L }, 1, 1, order);
                var l1Spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, l1Spill, out _);
                buckets.CommitSpilledPages(l1Spill, new[] { new List<BEpsilonBufferPageRef> { new(401, 0, 100 * mb, 100) }, new List<BEpsilonBufferPageRef> { new(402, 0, 120 * mb, 100) } }, new long[] { 0, 0 }, new[] { 100 * mb, 120 * mb }, false);

                buckets.MarkDrainingToWatermark();
                var wm1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(wm1);
                Assert.Equal(1, wm1!.HeightAboveLeaves);
                Assert.Equal(120 * mb, wm1.ByteSize);
                buckets.ReleaseInFlightBytes(wm1.ByteSize, wm1);

                var wm2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(wm2);
                Assert.Equal(1, wm2!.HeightAboveLeaves);
                Assert.Equal(100 * mb, wm2.ByteSize);
                buckets.ReleaseInFlightBytes(wm2.ByteSize, wm2);

                var wm3 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(wm3);
                Assert.Equal(3, wm3!.HeightAboveLeaves);
                Assert.True(wm3.ByteSize < 200 * mb);
                buckets.ReleaseInFlightBytes(wm3.ByteSize, wm3);
                buckets.ResetForNextWatermark();

                // Phase 3: Without L2+ buckets at watermark, L1 drains in left-to-right elevator order (100 MiB before 120 MiB).
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 0, 1) }, new List<long> { 10L, 20L }, 1, 1, order2);
                var l1Spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order2, l1Spill2, out _);
                buckets.CommitSpilledPages(l1Spill2, new[] { new List<BEpsilonBufferPageRef> { new(501, 0, 100 * mb, 100) }, new List<BEpsilonBufferPageRef> { new(502, 0, 120 * mb, 100) } }, new long[] { 0, 0 }, new[] { 100 * mb, 120 * mb }, false);

                buckets.MarkDrainingToWatermark();
                var elev1 = buckets.TryTakeNextBucketImmediate();
                var elev2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(elev1);
                Assert.NotNull(elev2);
                Assert.Equal(100 * mb, elev1!.ByteSize);
                Assert.Equal(120 * mb, elev2!.ByteSize);
                buckets.ReleaseInFlightBytes(elev1.ByteSize, elev1);
                buckets.ReleaseInFlightBytes(elev2.ByteSize, elev2);

                // Phase 4 (F16): With zero merge budget, watermark does not fire an 8 MiB valve above the 7.5 MiB base ceiling.
                var zeroBudget = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, internalFlushBytes: 32 * mb);
                CommitSingleBucket(zeroBudget, slices, 9001L, 1, 2, 10, 40 * mb, 600);
                CommitSingleBucket(zeroBudget, slices, 10L, 9001L, 1, 1, 9 * mb, 700);
                zeroBudget.MarkDrainingToWatermark();
                var zeroWm = zeroBudget.TryTakeNextBucketImmediate();
                Assert.NotNull(zeroWm);
                Assert.Equal(2, zeroWm!.HeightAboveLeaves);
                zeroBudget.ReleaseInFlightBytes(zeroWm.ByteSize, zeroWm);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step1b_Step3b_Step4a_LargeReservoirThresholds_2GiBNonInversion_AndSecondaryPreservation()
        {
            const long mb = 1024L * 1024L;
            long fakeTicks = 100;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // 1. Large dynamic budgeted reservoir (6 GiB cap, 256 MiB budget -> minIdleInt = 768 MiB, readyL2 = 1152 MiB).
                var large = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                CommitSingleBucket(large, slices, 9001L, 1, 2, 1, 500 * mb, 1);
                Assert.Null(large.TryTakeNextBucketImmediate());

                // Step 3b picks oldest LastTouchedTicks (9002 = 1200 MiB) over heavier newer 9003 (1500 MiB).
                fakeTicks = 200;
                CommitSingleBucket(large, slices, 9002L, 1, 2, 1, 1200 * mb, 2);
                fakeTicks = 300;
                CommitSingleBucket(large, slices, 9003L, 1, 2, 1, 1500 * mb, 3);
                var step3bPick = large.TryTakeNextBucketImmediate();
                Assert.NotNull(step3bPick);
                Assert.Equal(2, step3bPick!.HeightAboveLeaves);
                Assert.Equal(1200 * mb, step3bPick.ByteSize);
                large.ReleaseInFlightBytes(step3bPick.ByteSize, step3bPick);

                // 2. Explicit 2 GiB cap (F8): Step 3b clamps to effectiveCap/2 (1024 MiB >= 768 MiB idle) so 40 MiB L2 stays parked.
                var twoGb = new BEpsilonSiblingBuckets(4 * mb, 2048 * mb, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
                CommitSingleBucket(twoGb, slices, 9010L, 1, 2, 1, 40 * mb, 10);
                Assert.Null(twoGb.TryTakeNextBucketImmediate());
                CommitSingleBucket(twoGb, slices, 9011L, 1, 2, 1, 800 * mb, 11);
                var twoGbIdle = twoGb.TryTakeNextBucketImmediate();
                Assert.NotNull(twoGbIdle);
                Assert.Equal(800 * mb, twoGbIdle!.ByteSize);
                twoGb.ReleaseInFlightBytes(twoGbIdle.ByteSize, twoGbIdle);

                // 3. Secondary 1 GiB cap (F15/F9): Step 1b preempts ready L1 for >= 2x L2, Step 3b keeps heaviest tie-break, Step 4a triggers at 24 MiB.
                var secondary = new BEpsilonSiblingBuckets(48 * mb, 1024 * mb, 240 * 1024, maxGroupFlushBytes: 96 * mb, internalFlushBytes: 96 * mb, mergeBudgetProvider: () => 256 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                var secOrder = new List<long>();
                secondary.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1) }, new List<long> { 10L }, 1, 1, secOrder);
                var secL1Spill = new List<BEpsilonSpillWorkItem>();
                secondary.RefreshOrderAndDetachSpillWork(secOrder, secL1Spill, out _);
                secondary.CommitSpilledPages(secL1Spill, new[] { new List<BEpsilonBufferPageRef> { new(20, 0, 60 * mb, 100) } }, new long[] { 0 }, new[] { 60 * mb }, false);
                CommitSingleBucket(secondary, slices, 500L, 1, 2, 4, 50 * mb, 21); // 200 MiB >= 2 * 96 MiB
                var step1bPick = secondary.TryTakeNextBucketImmediate();
                Assert.NotNull(step1bPick);
                Assert.Equal(2, step1bPick!.HeightAboveLeaves);
                secondary.ReleaseInFlightBytes(step1bPick.ByteSize, step1bPick);
                secondary.ResetForNextWatermark();

                // Secondary Step 3b preserves heaviest-first tie-break (120 MiB newer beats 100 MiB older).
                fakeTicks = 100;
                CommitSingleBucket(secondary, slices, 501L, 1, 2, 1, 100 * mb, 30);
                fakeTicks = 500;
                CommitSingleBucket(secondary, slices, 502L, 1, 2, 1, 120 * mb, 31);
                var sec3b = secondary.TryTakeNextBucketImmediate();
                Assert.NotNull(sec3b);
                Assert.Equal(120 * mb, sec3b!.ByteSize);
                secondary.ReleaseInFlightBytes(sec3b.ByteSize, sec3b);
                secondary.ResetForNextWatermark();

                // Secondary Step 4a cascades at 24 MiB.
                CommitSingleBucket(secondary, slices, 503L, 1, 2, 1, 24 * mb, 40);
                var sec4a = secondary.TryTakeNextBucketImmediate();
                Assert.NotNull(sec4a);
                Assert.Equal(24 * mb, sec4a!.ByteSize);
                secondary.ReleaseInFlightBytes(sec4a.ByteSize, sec4a);

                // 4. Tiny 1-byte merge budget (F16) does not activate 768/1152 MiB thresholds.
                var tinyBudget = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 1);
                CommitSingleBucket(tinyBudget, slices, 9020L, 1, 2, 1, 40 * mb, 50);
                var tinyPick = tinyBudget.TryTakeNextBucketImmediate();
                Assert.NotNull(tinyPick);
                Assert.Equal(40 * mb, tinyPick!.ByteSize);
                tinyBudget.ReleaseInFlightBytes(tinyPick.ByteSize, tinyPick);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(3, false, false)]
        [InlineData(3, true, false)]
        [InlineData(4, false, false)]
        [InlineData(4, true, false)]
        [InlineData(3, false, true)]
        [InlineData(4, true, true)]
        public async Task Stage1Routing_StopsAtHeight2ViaShouldBufferAtInternalLevel_LiveL2AndL1Saturation(
            int treeDepth,
            bool useAsyncRoutePath,
            bool triggerByL1Saturation)
        {
            const long mb = 1024L * 1024L;
            using var env = await TrackedStageEnv.CreateAsync(_directory, $"s1_{treeDepth}_{useAsyncRoutePath}_{triggerByL1Saturation}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("s1"), 256 * mb);

            var children = treeDepth == 3
                ? new Dictionary<long, List<long>>
                {
                    [1] = new() { 100, 101, 102, 103 },
                    [100] = new() { 1000, 1001, 1002, 1003 },
                    [101] = new() { 1004, 1005, 1006, 1007 },
                    [102] = new() { 1008, 1009, 1010, 1011 },
                    [103] = new() { 1012, 1013, 1014, 1015 }
                }
                : new Dictionary<long, List<long>>
                {
                    [1] = new() { 10, 11 },
                    [10] = new() { 100, 101 },
                    [11] = new() { 102, 103 },
                    [100] = new() { 1000, 1001, 1002, 1003 },
                    [101] = new() { 1004, 1005, 1006, 1007 },
                    [102] = new() { 1008, 1009, 1010, 1011 },
                    [103] = new() { 1012, 1013, 1014, 1015 }
                };
            var depths = treeDepth == 3
                ? new Dictionary<long, int> { [1] = 3, [100] = 2, [101] = 2, [102] = 2, [103] = 2 }
                : new Dictionary<long, int> { [1] = 4, [10] = 3, [11] = 3, [100] = 2, [101] = 2, [102] = 2, [103] = 2 };
            var router = new SyntheticMultiLevelRouter(depth: treeDepth, rootId: 1, children, depths)
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "d4_s1",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 4 * mb,
                l1FlushBytes: 4 * mb,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 240 * 1024,
                scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);

                var seedBatch = CreateIntStringBatch(new[] { (1L, "seed", 1) }, env.Allocator);
                try
                {
                    using var inc = WrapIncoming(seedBatch, env.Allocator, 64);
                    var seedSlices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                    if (triggerByL1Saturation)
                    {
                        for (int i = 0; i < 16; i++)
                        {
                            CommitSingleBucket(stage.BucketsForTests, seedSlices, 1000L + i, 100, 1, 1, 160 * mb, 900 + i);
                        }
                    }
                    else
                    {
                        CommitSingleBucket(stage.BucketsForTests, seedSlices, 100L, 10, 2, 1, 8 * mb, 999);
                    }
                }
                finally
                {
                    seedBatch.Return();
                }

                Assert.True(stage.BucketsForTests.ShouldBufferAtInternalLevel(2));
                Assert.False(stage.BucketsForTests.ShouldBufferAtInternalLevel(3));

                var rows = Enumerable.Range(0, 16).Select(i => ((long)i, $"v{i}", 1)).ToList();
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
                try
                {
                    if (useAsyncRoutePath)
                    {
                        plan = await stage.RoutePlanAsync(plan, CancellationToken.None);
                        Assert.True(router.AsyncRouteCalls >= 1);
                    }
                    else
                    {
                        var missing = new List<long>();
                        Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                        Assert.Empty(missing);
                    }
                    Assert.False(plan.DirectLeafFallback);
                    Assert.Null(plan.DirectFallbackSlices);
                    Assert.NotNull(plan.SpillWork);
                    Assert.NotEmpty(plan.SpillWork!);
                    Assert.All(plan.SpillWork!, w => Assert.Equal(2, w.Target.HeightAboveLeaves));
                }
                finally
                {
                    if (plan.RawBatches != null)
                    {
                        for (int i = 0; i < plan.RawBatches.Count; i++)
                        {
                            plan.RawBatches[i].Dispose();
                        }
                    }
                    stage.BucketsForTests.FreeAllPages(stores: null);
                    stage.ResetForNextWatermark();
                }
            }

            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task CascadeInternalWorkItem_PropagatesSourceBucketTotalBytes_SingleAndMultiGroup(bool multiGroupDepth3)
        {
            const long mb = 1024L * 1024L;
            using var env = await TrackedStageEnv.CreateAsync(_directory, $"cas_{multiGroupDepth3}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("cas"), 114_688_000L);

            var children = new Dictionary<long, List<long>>();
            var depths = new Dictionary<long, int>();
            Func<long, int, int> picker;
            int totalRows;
            if (!multiGroupDepth3)
            {
                children[1] = Enumerable.Range(0, 150).Select(i => 1000L + i).ToList();
                depths[1] = 2;
                picker = (_, rowIdx) => rowIdx % 150;
                totalRows = 150;
            }
            else
            {
                children[1] = new() { 10, 11 };
                depths[1] = 3;
                children[10] = Enumerable.Range(0, 150).Select(i => 1000L + i).ToList();
                children[11] = Enumerable.Range(0, 150).Select(i => 2000L + i).ToList();
                depths[10] = 2;
                depths[11] = 2;
                // 150 rows to node 10 + 150 rows to node 11 across all 150 L1 children of each:
                // Equal split (3.2 GiB / 2 = 1.6 GiB per group) creates ~25 groups per node (~50 total);
                // dropping propagation creates ~10 total and passing unscaled 3.2 GiB creates ~100 total.
                picker = (nodeId, rowIdx) => nodeId == 1 ? (rowIdx < 150 ? 0 : 1) : (rowIdx % 150);
                totalRows = 300;
            }

            var router = new SyntheticMultiLevelRouter(multiGroupDepth3 ? 3 : 2, rootId: 1, children, depths, picker);
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "d4_cas",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 4 * mb,
                l1FlushBytes: 4 * mb,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 240 * 1024,
                scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);
                stage.EmitChunkMaxBytesOverrideForTests = 1024;

                var rows = Enumerable.Range(0, totalRows).Select(i => ((long)i, $"row_{i:D3}", 1)).ToList();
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
                var backing = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(backing);
                stage.ReleaseInFlightBytes(backing!.ByteSize);

                var l2Item = new BEpsilonInternalWorkItem(
                    backing.Pages,
                    backing.RowCount,
                    backing.ByteSize,
                    heightAboveLeaves: 2,
                    sourceLastTouchedTicks: 0,
                    sourceBucketTotalBytes: 3200 * mb);
                stage.BucketsForTests.EnqueueDirectItem(l2Item, isFinalWatermarkFlush: false);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = stage.RunContinuousElevatorProducerAsync(ch.Writer, env.Allocator, CancellationToken.None);

                stage.MarkDrainingToWatermark();
                int emittedRows = 0;
                int l1Drains = 0;
                var drainTask = Task.Run(async () =>
                {
                    await foreach (var res in ch.Reader.ReadAllAsync())
                    {
                        if (res.Chunk != null)
                        {
                            emittedRows += res.Chunk.Count;
                            res.Chunk.Return();
                        }
                        if (res.ReleaseBytes > 0)
                        {
                            l1Drains++;
                            stage.ReleaseInFlightBytes(res.ReleaseBytes);
                        }
                    }
                });
                await Task.WhenAll(producer, drainTask).WaitAsync(TimeSpan.FromSeconds(30));

                Assert.Equal(totalRows, emittedRows);
                Assert.Equal(1L, stage.InternalCascadesForTests);
                Assert.True(budgetClient.PeakMergeMemoryInUseBytes > 0);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                if (!multiGroupDepth3)
                {
                    Assert.InRange(l1Drains, 45, 75);
                }
                else
                {
                    Assert.InRange(l1Drains, 40, 65);
                }

                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CascadeInternalWorkItem_SkewedMultiGroup_UsesProportionalSourceEstimates_AndReleasesChunkLease()
        {
            const long mb = 1024L * 1024L;
            using var env = await TrackedStageEnv.CreateAsync(_directory, "cas_skew");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("cas_skew"), 114_688_000L);

            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 10, 11 },
                [10] = Enumerable.Range(0, 150).Select(i => 1000L + i).ToList(),
                [11] = Enumerable.Range(0, 150).Select(i => 2000L + i).ToList()
            };
            var depths = new Dictionary<long, int> { [1] = 3, [10] = 2, [11] = 2 };
            // 5% (150 rows) to node 10 across all 150 L1 children + 95% (2850 rows) to node 11 across all 150 L1 children.
            var router = new SyntheticMultiLevelRouter(
                3,
                rootId: 1,
                children,
                depths,
                (nodeId, rowIdx) => nodeId == 1 ? (rowIdx < 150 ? 0 : 1) : nodeId == 10 ? rowIdx : (rowIdx - 150) / 19);
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "d4_skew",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 4 * mb,
                l1FlushBytes: 4 * mb,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 240 * 1024,
                scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);
                stage.EmitChunkMaxBytesOverrideForTests = 1024;

                var rows = Enumerable.Range(0, 3000).Select(i => ((long)i, $"row_{i:D4}", 1)).ToList();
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
                var backing = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(backing);
                stage.ReleaseInFlightBytes(backing!.ByteSize);

                var l2Item = new BEpsilonInternalWorkItem(
                    backing.Pages,
                    backing.RowCount,
                    backing.ByteSize,
                    heightAboveLeaves: 2,
                    sourceLastTouchedTicks: 0,
                    sourceBucketTotalBytes: 3200 * mb);
                stage.BucketsForTests.EnqueueDirectItem(l2Item, isFinalWatermarkFlush: false);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = stage.RunContinuousElevatorProducerAsync(ch.Writer, env.Allocator, CancellationToken.None);
                stage.MarkDrainingToWatermark();

                int emittedRows = 0;
                int lastSide = -1;
                var drains = new int[2];
                var drainTask = Task.Run(async () =>
                {
                    await foreach (var res in ch.Reader.ReadAllAsync())
                    {
                        if (res.Chunk != null)
                        {
                            try
                            {
                                lastSide = res.Chunk.EventBatchData.Columns[0].GetValueAt(0, default).AsLong < 150 ? 0 : 1;
                                emittedRows += res.Chunk.Count;
                            }
                            finally
                            {
                                res.Chunk.Return();
                            }
                        }
                        if (res.ReleaseBytes > 0)
                        {
                            drains[lastSide]++;
                            stage.ReleaseInFlightBytes(res.ReleaseBytes);
                        }
                    }
                });
                await Task.WhenAll(producer, drainTask).WaitAsync(TimeSpan.FromSeconds(30));

                Assert.Equal(3000, emittedRows);
                Assert.Equal(1L, stage.InternalCascadesForTests);
                Assert.True(budgetClient.PeakMergeMemoryInUseBytes > 0);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                Assert.InRange(drains[0], 4, 8);
                Assert.InRange(drains[1], 45, 60);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }
    }
}
