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
using System.Diagnostics;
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
        public void SafeDirectL1Bytes_ClampsAtProductionMaxDirectMergeBytes_Respects32KiBGate_AndHandlesBudgetEdges()
        {
            const long mb = 1024L * 1024L;

            // 15k-cache budget (~109.4 MiB, 240 KiB pages): base(7.5) + budget(109.4) = 116.9 MiB < 128 MiB -> 75% = ~87.6 MiB.
            var b15k = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, mergeBudgetProvider: () => 114_688_000L);
            Assert.Equal(((32L * 240 * 1024 + 114_688_000L) * 3L) / 4L, b15k.GetSafeDirectL1Bytes());

            // Large 256 MiB budget with 240 KiB or 60 KiB pages clamps maxDirectBytes at 128 MiB -> 75% = 96 MiB.
            var b256 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, mergeBudgetProvider: () => 256 * mb);
            Assert.Equal(96 * mb, b256.GetSafeDirectL1Bytes());
            var b60k = new BEpsilonSiblingBuckets(4 * mb, 0, 60 * 1024, mergeBudgetProvider: () => 256 * mb);
            Assert.Equal(96 * mb, b60k.GetSafeDirectL1Bytes());

            // Small page target (< 32 KiB) mirrors PrepareBucketAsync by capping maxDirectBytes at 32 * pageTarget (512 KiB -> floor 2 * l1Flush = 2 MiB).
            var bSub32k = new BEpsilonSiblingBuckets(1 * mb, 0, 16 * 1024, mergeBudgetProvider: () => 256 * mb);
            Assert.Equal(2 * mb, bSub32k.GetSafeDirectL1Bytes());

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
        public void ShouldBufferAtInternalLevel_LiveHeightForAllScales_NoPrematureL1Saturation_AndPendingIsolation()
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

                // Large committed L1 buckets alone do NOT prematurely trigger L2 overflow.
                for (int i = 0; i < 16; i++)
                {
                    CommitSingleBucket(buckets, slices, 1000L + i, 1, 1, 1, 170 * mb, 100 + i);
                }
                Assert.False(buckets.ShouldBufferAtInternalLevel(2));
                Assert.False(buckets.ShouldBufferAtInternalLevel(3));

                // Live pending-spill or committed L2 bucket activates height 2 stickiness only.
                var l2Work = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices, new List<(int, long, long, int, int)> { (0, 8100L, -1L, 0, 1) }, new List<long> { 8100L }, 1, 2, 16 * mb, l2Work, out _);
                Assert.True(buckets.ShouldBufferAtInternalLevel(2));
                Assert.False(buckets.ShouldBufferAtInternalLevel(3));
                buckets.CommitSpilledPages(l2Work, new[] { new List<BEpsilonBufferPageRef> { new(150, 0, 16 * mb, 100) } }, new long[] { 0 }, new[] { 16 * mb }, false);
                Assert.True(buckets.ShouldBufferAtInternalLevel(2));
                Assert.False(buckets.ShouldBufferAtInternalLevel(3));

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
        public void Step05_PinnedL2Cascade_FinishesWaveBeforeL1_YieldsUnderBackpressure_AndRespectsLookaheadFilter()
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

                // 30 MiB L1 bucket.
                CommitSingleBucket(buckets, slices, 2001L, 9001L, 1, 1, 30 * mb, 201);

                // D2 Lookahead must not steal pinned L2 and must not bypass Step 0.5 to steal L1.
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

                // Even when child L1 reaches 95 MiB (>= safeDirect), pinned L2 finishes its coalesced wave
                // rather than splitting the subtree into two cold leaf sweeps, while preserving 800 MiB initial bytes.
                CommitSingleBucket(buckets, slices, 2001L, 9001L, 1, 65, 1 * mb, 202);
                Assert.Null(buckets.TryTakeNextBucketForLookahead(in rejectCascades));

                var third = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(third);
                Assert.Equal(2, third!.HeightAboveLeaves);
                Assert.Equal(800 * mb, third.SourceBucketTotalBytes);
                Assert.Equal(9001L, (long)pinnedIdField.GetValue(buckets)!);
                buckets.ReleaseInFlightBytes(third.ByteSize, third);

                // On a bounded cap (6 GiB) under hard backpressure (>= 85%), pinned L2 yields to L1 right after 8 BP slices.
                var bpBuckets = new BEpsilonSiblingBuckets(4 * mb, 6 * 1024 * mb, 240 * 1024, internalFlushBytes: 32 * mb, mergeBudgetProvider: () => 256 * mb);
                CommitSingleBucket(bpBuckets, slices, 9100L, 1, 2, 100, 64 * mb, 1000);
                var s0 = bpBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(s0);
                Assert.Equal(2, s0!.HeightAboveLeaves);
                bpBuckets.ReleaseInFlightBytes(s0.ByteSize, s0);
                CommitSingleBucket(bpBuckets, slices, 2100L, 9100L, 1, 20, 1 * mb, 2000);
                // s0 was BP slice 1; slices 2..8 stay on pinned L2, and the 9th take yields to L1 and clears pin.
                for (int i = 0; i < 7; i++)
                {
                    var next = bpBuckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(next);
                    Assert.Equal(2, next!.HeightAboveLeaves);
                    bpBuckets.ReleaseInFlightBytes(next.ByteSize, next);
                }
                var yielded = bpBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(yielded);
                Assert.Equal(1, yielded!.HeightAboveLeaves);
                Assert.Equal(0L, (long)pinnedIdField.GetValue(bpBuckets)!);
                bpBuckets.ReleaseInFlightBytes(yielded.ByteSize, yielded);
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
        public void Step05AndStep0_CascadeSliceCap_StaysDirectMergeSafe_AndCoalescesIntoExistingL1(bool watermark)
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

                // Pin an 832 MiB L2 with an existing 120 MiB child L1: all remaining L2 slices coalesce first
                // in direct-merge-safe chunks (<= 128 MiB) before the child L1 drains once.
                CommitMetadata(9001L, 2, 832 * mb);
                var initial = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(initial);
                Assert.Equal(2, initial!.HeightAboveLeaves);
                Assert.True(initial.ByteSize <= 128 * mb);
                buckets.ReleaseInFlightBytes(initial.ByteSize, initial);
                CommitMetadata(2001L, 1, 120 * mb);
                if (watermark)
                {
                    buckets.MarkDrainingToWatermark();
                }

                int l2Slices = 0;
                bool sawL1AfterL2 = false;
                for (int step = 0; step < 32; step++)
                {
                    var next = buckets.TryTakeNextBucketImmediate();
                    if (next == null)
                    {
                        break;
                    }
                    try
                    {
                        if (next.HeightAboveLeaves == 2)
                        {
                            Assert.False(sawL1AfterL2);
                            Assert.True(next.ByteSize <= 128 * mb,
                                $"L2 cascade slice was {next.ByteSize / (double)mb:F2} MiB; exceeds 128 MiB direct ceiling.");
                            l2Slices++;
                        }
                        else
                        {
                            Assert.Equal(1, next.HeightAboveLeaves);
                            sawL1AfterL2 = true;
                        }
                    }
                    finally
                    {
                        buckets.ReleaseInFlightBytes(next.ByteSize, next);
                    }
                }
                Assert.True(l2Slices >= 10);
                Assert.True(sawL1AfterL2);

                // Secondary cascade (internalFlushBytes = 96 MiB -> maxInternalCascade = 192 MiB):
                // slice cap stays within 128 MiB direct-merge ceiling even with empty or large existing L1.
                var secBuckets = new BEpsilonSiblingBuckets(48 * mb, 1024 * mb, pageBytes, maxGroupFlushBytes: 96 * mb, internalFlushBytes: 96 * mb, mergeBudgetProvider: () => 256 * mb);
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

                // Even with a 90 MiB existing child L1, next slice stays full-sized (>= 64 MiB, <= 128 MiB) without micro-slicing or premature L1 drain.
                CommitSingleBucket(secBuckets, slices, 2500L, 9500L, 1, 90, 1 * mb, 60_000);
                var secNext = secBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(secNext);
                Assert.Equal(2, secNext!.HeightAboveLeaves);
                Assert.InRange(secNext.ByteSize, 64 * mb, 128 * mb);
                secBuckets.ReleaseInFlightBytes(secNext.ByteSize, secNext);

                // Smaller merge budget (89 MiB -> maxDirect 96.5 MiB): L2 cascade slice stays <= maxDirect without shrinking for unrelated/child L1.
                var bandBuckets = new BEpsilonSiblingBuckets(48 * mb, 1024 * mb, pageBytes, maxGroupFlushBytes: 96 * mb, internalFlushBytes: 96 * mb, mergeBudgetProvider: () => 89 * mb);
                CommitSingleBucket(bandBuckets, slices, 9700L, 1, 2, 1600, pageBytes, 90_000);
                var bInit = bandBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(bInit);
                Assert.Equal(2, bInit!.HeightAboveLeaves);
                Assert.True(bInit.ByteSize <= 97 * mb);
                bandBuckets.ReleaseInFlightBytes(bInit.ByteSize, bInit);
                CommitSingleBucket(bandBuckets, slices, 2701L, 9999L, 1, 409, pageBytes, 95_000);
                CommitSingleBucket(bandBuckets, slices, 2702L, 9700L, 1, 409, pageBytes, 96_000);
                if (watermark)
                {
                    bandBuckets.MarkDrainingToWatermark();
                }
                var bNext = bandBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(bNext);
                Assert.Equal(2, bNext!.HeightAboveLeaves);
                Assert.InRange(bNext.ByteSize, 64 * mb, 97 * mb);
                bandBuckets.ReleaseInFlightBytes(bNext.ByteSize, bNext);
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
        public void Step0_Watermark_PureTopDownCoalescing_PrefersPinnedAtBestHeight_PreservesElevatorOrder_AndHandlesZeroBudget()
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

                // Phase 2: Pure top-down coalescing at watermark: ALL L3 cascades first, then ALL L2 cascades
                // (even when 100 MiB and 120 MiB L1s already exist), and ONLY THEN L1 drains in left-to-right elevator order.
                CommitSingleBucket(buckets, slices, 9001L, 1, 2, 4, 40 * mb, 100);
                CommitSingleBucket(buckets, slices, 9900L, 1, 3, 5, 40 * mb, 300);
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 0, 1) }, new List<long> { 10L, 20L }, 1, 1, order);
                var l1Spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, l1Spill, out _);
                buckets.CommitSpilledPages(l1Spill, new[] { new List<BEpsilonBufferPageRef> { new(401, 0, 100 * mb, 100) }, new List<BEpsilonBufferPageRef> { new(402, 0, 120 * mb, 100) } }, new long[] { 0, 0 }, new[] { 100 * mb, 120 * mb }, false);

                buckets.MarkDrainingToWatermark();
                var heights = new List<int>();
                var l1Bytes = new List<long>();
                for (int step = 0; step < 32; step++)
                {
                    var w = buckets.TryTakeNextBucketImmediate();
                    if (w == null)
                    {
                        break;
                    }
                    heights.Add(w.HeightAboveLeaves);
                    if (w.HeightAboveLeaves >= 2)
                    {
                        Assert.True(w.ByteSize <= 128 * mb);
                    }
                    else
                    {
                        l1Bytes.Add(w.ByteSize);
                    }
                    buckets.ReleaseInFlightBytes(w.ByteSize, w);
                }
                Assert.Contains(3, heights);
                Assert.Contains(2, heights);
                Assert.Contains(1, heights);
                for (int i = 1; i < heights.Count; i++)
                {
                    Assert.True(heights[i] <= heights[i - 1], $"Expected non-increasing heights, saw {string.Join(",", heights)}");
                }
                Assert.Equal(new[] { 100 * mb, 120 * mb }, l1Bytes);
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

                // Phase 4 (F16): With zero merge budget, watermark still cascades L2 before L1.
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
        public async Task Stage1Routing_StopsAtHeight2OnlyForLiveL2_AndDescendsToL1DespiteLargeL1Buckets(
            int treeDepth,
            bool useAsyncRoutePath,
            bool seedLargeL1InsteadOfLiveL2)
        {
            const long mb = 1024L * 1024L;
            using var env = await TrackedStageEnv.CreateAsync(_directory, $"s1_{treeDepth}_{useAsyncRoutePath}_{seedLargeL1InsteadOfLiveL2}");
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
                    if (seedLargeL1InsteadOfLiveL2)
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

                Assert.Equal(!seedLargeL1InsteadOfLiveL2, stage.BucketsForTests.ShouldBufferAtInternalLevel(2));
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
                    int expectedHeight = seedLargeL1InsteadOfLiveL2 ? 1 : 2;
                    Assert.All(plan.SpillWork!, w => Assert.Equal(expectedHeight, w.Target.HeightAboveLeaves));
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

        [Fact]
        public void RightEdgeSplitAbsorption_SameParentInteriorUnboundedEmptyMergeAndCascade()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var sentinelMapField = typeof(BEpsilonSiblingBuckets).GetField("_sentinelToBucket", BindingFlags.Instance | BindingFlags.NonPublic)!;

            var batch = CreateIntStringBatch(Enumerable.Range(0, 8).Select(i => ((long)i, $"v{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 8 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 8) };

                // 1. Same-parent interior right-edge split and rightmost unbounded split absorb into non-empty buckets.
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var childToGroup = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;
                var sentinelMap = (Dictionary<long, BEpsilonBucket>)sentinelMapField.GetValue(buckets)!;

                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 1), (0, 200L, 100L, 1, 1), (0, 300L, 200L, 2, 1) },
                    new List<long> { 100L, 200L, 300L },
                    parentId: 1,
                    groupSize: 1,
                    order1,
                    isRightmostParent: true);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                buckets.CommitSpilledPages(
                    spill1,
                    spill1.Select((_, i) => new List<BEpsilonBufferPageRef> { new(10 + i, 0, 1 * mb, 1) }).ToArray(),
                    new long[spill1.Count],
                    Enumerable.Repeat(1 * mb, spill1.Count).ToArray(),
                    false);

                var b100 = childToGroup[100L];
                var b200 = childToGroup[200L];
                var b300 = childToGroup[300L];
                Assert.Equal(200L, b100.RightSentinelChildId);
                Assert.Equal(300L, b200.RightSentinelChildId);
                Assert.Equal(-2L, b300.RightSentinelChildId);
                Assert.Same(b100, sentinelMap[200L]);
                Assert.Same(b200, sentinelMap[300L]);

                // 100 splits right into [100, 101, 102] before sentinel 200; 300 splits right into [300, 301] at rightmost edge.
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 101L, 100L, 0, 1), (0, 102L, 101L, 1, 1), (0, 301L, 300L, 2, 1) },
                    new List<long> { 100L, 101L, 102L, 200L, 300L, 301L },
                    parentId: 1,
                    groupSize: 1,
                    order2,
                    isRightmostParent: true);
                Assert.Same(b100, childToGroup[101L]);
                Assert.Same(b100, childToGroup[102L]);
                Assert.Same(b200, childToGroup[200L]);
                Assert.Same(b300, childToGroup[301L]);
                Assert.Equal(200L, b100.RightSentinelChildId);
                Assert.Equal(-2L, b300.RightSentinelChildId);
                buckets.DiscardUnspilledMemSlices();

                // 2. Empty bucket must NOT absorb right-edge split children even if previously rightmost.
                var emptyTest = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var emptyMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(emptyTest)!;
                var ordE1 = new List<long>();
                emptyTest.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) },
                    new List<long> { 10L, 20L },
                    parentId: 1,
                    groupSize: 1,
                    ordE1,
                    isRightmostParent: true);
                var b10Empty = emptyMap[10L];
                Assert.Equal(20L, b10Empty.RightSentinelChildId);
                // 10 has MemSlices only (Pages == 0, PendingSpillCount == 0): split child 11 must get its own bucket.
                var ordE2 = new List<long>();
                emptyTest.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 11L, 10L, 2, 1) },
                    new List<long> { 10L, 11L, 20L },
                    parentId: 1,
                    groupSize: 1,
                    ordE2,
                    isRightmostParent: true);
                Assert.NotSame(b10Empty, emptyMap[11L]);

                // 3. Bucket merge transfers >=0 right sentinel, clears stale sentinel on merge to parent edge, and preserves outer sentinel on interior merge.
                var unboundedField = typeof(BEpsilonSiblingBuckets).GetField("_unboundedRightmostBucket", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var removeMethod = typeof(BEpsilonSiblingBuckets).GetMethod("RemoveBucketLocked", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var mergeBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var mergeMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(mergeBuckets)!;
                var mergeSentinels = (Dictionary<long, BEpsilonBucket>)sentinelMapField.GetValue(mergeBuckets)!;
                var ordM1 = new List<long>();
                mergeBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1) },
                    new List<long> { 10L, 20L, 30L },
                    parentId: 1,
                    groupSize: 1,
                    ordM1,
                    isRightmostParent: false);
                var spillM1 = new List<BEpsilonSpillWorkItem>();
                mergeBuckets.RefreshOrderAndDetachSpillWork(ordM1, spillM1, out _);
                mergeBuckets.CommitSpilledPages(
                    spillM1,
                    spillM1.Select((_, i) => new List<BEpsilonBufferPageRef> { new(200 + i, 0, 512 * 1024, 1) }).ToArray(),
                    new long[spillM1.Count],
                    Enumerable.Repeat(512L * 1024, spillM1.Count).ToArray(),
                    false);
                var mb10 = mergeMap[10L];
                var mb20 = mergeMap[20L];
                var mb30 = mergeMap[30L];
                Assert.Equal(20L, mb10.RightSentinelChildId);
                Assert.Equal(30L, mb20.RightSentinelChildId);
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelParentEdge, mb30.RightSentinelChildId);

                // Merge [10, 20] under groupSize=2 while keeping 30 separate: mb10 must inherit mb20's sentinel 30.
                var ordM2a = new List<long>();
                mergeBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) },
                    new List<long> { 10L, 20L },
                    parentId: 1,
                    groupSize: 2,
                    ordM2a,
                    isRightmostParent: false);
                Assert.Same(mb10, mergeMap[20L]);
                Assert.Equal(30L, mb10.RightSentinelChildId);
                Assert.Same(mb10, mergeSentinels[30L]);
                Assert.Equal(-1L, mb20.RightSentinelChildId);
                mergeBuckets.DiscardUnspilledMemSlices();

                // Merge all [10, 20, 30] under groupSize=4: mb10 inherits parent-edge sentinel (-3) and clears old _sentinelToBucket[30].
                var ordM2 = new List<long>();
                mergeBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1) },
                    new List<long> { 10L, 20L, 30L },
                    parentId: 1,
                    groupSize: 4,
                    ordM2,
                    isRightmostParent: false);
                Assert.Same(mb10, mergeMap[30L]);
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelParentEdge, mb10.RightSentinelChildId);
                Assert.Empty(mergeSentinels);
                Assert.Equal(-1L, mb30.RightSentinelChildId);
                mergeBuckets.DiscardUnspilledMemSlices();

                // 4. Unmergeable interior bucket (PendingSpillCount > 0) does NOT corrupt outer bucket's sentinel, and interior merge preserves outer sentinel.
                var interiorBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var intMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(interiorBuckets)!;
                var intSentinels = (Dictionary<long, BEpsilonBucket>)sentinelMapField.GetValue(interiorBuckets)!;
                var ordI1 = new List<long>();
                interiorBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 12L, 10L, 1, 1) },
                    new List<long> { 10L, 12L },
                    parentId: 1,
                    groupSize: 4,
                    ordI1,
                    isRightmostParent: true);
                var spillI1 = new List<BEpsilonSpillWorkItem>();
                interiorBuckets.RefreshOrderAndDetachSpillWork(ordI1, spillI1, out _);
                interiorBuckets.CommitSpilledPages(spillI1, new[] { new List<BEpsilonBufferPageRef> { new(300, 0, 1 * mb, 1) } }, new long[] { 0 }, new[] { 1 * mb }, false);
                var outerBucket = intMap[10L];
                Assert.Same(outerBucket, intMap[12L]);
                Assert.Equal(-2L, outerBucket.RightSentinelChildId);
                Assert.Same(outerBucket, unboundedField.GetValue(interiorBuckets));

                // Create an independent bucket on child 11 with PendingSpillCount > 0 (cannot merge into outerBucket).
                var pendingMid = new List<BEpsilonSpillWorkItem>();
                interiorBuckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 11L, -1L, 0, 1) },
                    new List<long> { 11L },
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 64,
                    pendingMid,
                    out _);
                Assert.NotSame(outerBucket, intMap[11L]);

                var ordI2 = new List<long>();
                interiorBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 12L, 11L, 1, 1) },
                    new List<long> { 10L, 11L, 12L },
                    parentId: 1,
                    groupSize: 4,
                    ordI2,
                    isRightmostParent: false);
                Assert.Equal(-2L, outerBucket.RightSentinelChildId);
                Assert.Equal(12L, intMap[11L].RightSentinelChildId);
                Assert.Same(intMap[11L], intSentinels[12L]);

                // Commit pendingMid so PendingSpillCount drops to 0, then heal-merge interior bucket 11 into outerBucket: outerBucket must preserve -2 sentinel!
                interiorBuckets.CommitSpilledPages(pendingMid, new[] { new List<BEpsilonBufferPageRef> { new(301, 0, 256 * 1024, 1) } }, new long[] { 0 }, new[] { 256L * 1024 }, false);
                interiorBuckets.DiscardUnspilledMemSlices();
                var ordI3 = new List<long>();
                interiorBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 12L, 11L, 1, 1) },
                    new List<long> { 10L, 11L, 12L },
                    parentId: 1,
                    groupSize: 4,
                    ordI3,
                    isRightmostParent: false);
                Assert.Same(outerBucket, intMap[11L]);
                Assert.Equal(-2L, outerBucket.RightSentinelChildId);
                Assert.Empty(intSentinels);
                Assert.Same(outerBucket, unboundedField.GetValue(interiorBuckets));

                // RemoveBucketLocked clears _unboundedRightmostBucket and live _sentinelToBucket entries.
                removeMethod.Invoke(interiorBuckets, new object[] { outerBucket });
                Assert.Null(unboundedField.GetValue(interiorBuckets));
                interiorBuckets.DiscardUnspilledMemSlices();

                // FreeAllPages clears both _sentinelToBucket and _unboundedRightmostBucket.
                var freeBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var freeSentinels = (Dictionary<long, BEpsilonBucket>)sentinelMapField.GetValue(freeBuckets)!;
                var ordF = new List<long>();
                freeBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) },
                    new List<long> { 10L, 20L },
                    parentId: 1,
                    groupSize: 1,
                    ordF,
                    isRightmostParent: true);
                Assert.Single(freeSentinels);
                Assert.NotNull(unboundedField.GetValue(freeBuckets));
                freeBuckets.FreeAllPages(null);
                Assert.Empty(freeSentinels);
                Assert.Null(unboundedField.GetValue(freeBuckets));

                // 5. Cascade PrepareChildSpillWorkForCascade absorbs right-edge splits and never leaks pruned sentinels.
                var casBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var casMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(casBuckets)!;
                var casSentinels = (Dictionary<long, BEpsilonBucket>)sentinelMapField.GetValue(casBuckets)!;
                var casWork1 = new List<BEpsilonSpillWorkItem>();
                casBuckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 500L, -1L, 0, 1), (0, 700L, 600L, 1, 1) },
                    new List<long> { 500L, 600L, 700L },
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 12 * mb,
                    casWork1,
                    out _);
                casBuckets.CommitSpilledPages(
                    casWork1,
                    casWork1.Select((_, i) => new List<BEpsilonBufferPageRef> { new(400 + i, 0, 1 * mb, 1) }).ToArray(),
                    new long[casWork1.Count],
                    Enumerable.Repeat(1 * mb, casWork1.Count).ToArray(),
                    false);
                // Unrouted 600 was pruned before recording sentinels, so 500's sentinel is 600 and 600 has no bucket in _sentinelToBucket as owner.
                var cas500 = casMap[500L];
                Assert.False(casMap.ContainsKey(600L));
                Assert.Equal(600L, cas500.RightSentinelChildId);
                Assert.Same(cas500, casSentinels[600L]);
                Assert.Single(casSentinels);

                // Split 500 -> [500, 501] before sentinel 600 during cascade: 501 absorbs into cas500 while 600 stays outside.
                var casWork2 = new List<BEpsilonSpillWorkItem>();
                casBuckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 501L, 500L, 0, 1), (0, 600L, 501L, 1, 1) },
                    new List<long> { 500L, 501L, 600L, 700L },
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 16 * mb,
                    casWork2,
                    out _);
                Assert.Same(cas500, casMap[501L]);
                Assert.NotSame(cas500, casMap[600L]);

                // Reset clears _sentinelToBucket completely.
                casBuckets.ResetForNextWatermark();
                Assert.Empty(casSentinels);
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
        public async Task RightEdgeSplitAbsorption_CrossParentStep075_AndStage1SyncAsyncPropagation(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var sentinelMapField = typeof(BEpsilonSiblingBuckets).GetField("_sentinelToBucket", BindingFlags.Instance | BindingFlags.NonPublic)!;

            // Part A: Direct unit check of Step 0.75 Branch 1 (_sentinelToBucket), Branch 2 (prevAdjacentRightmostBucketId + RightSentinelUnbounded), and non-split negative guard.
            var unitBatch = CreateIntStringBatch(Enumerable.Range(0, 8).Select(i => ((long)i, $"u{i}", 1)).ToArray(), _allocator!);
            try
            {
                // 256 KiB/row keeps ComputeGroupSize == 1 so each child stays its own L1 bucket in DetachInternalAndRouteChildren.
                using var inc = WrapIncoming(unitBatch, _allocator!, 8L * 256 * 1024);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 8) };

                // Branch 1: P0=[10,20], P1=[30,40] -> 20's bucket gets sentinel 30; then 20 splits and 21 migrates to P1=[21,30,40] -> 21 absorbs into B20 via _sentinelToBucket.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var map1 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b1)!;
                var sent1 = (Dictionary<long, BEpsilonBucket>)sentinelMapField.GetValue(b1)!;
                var p0Order = new List<long>();
                var touched0 = new List<BEpsilonBucket>();
                var touchedSet0 = new HashSet<long>();
                b1.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 2), (0, 101L, 100L, 2, 2) }, parentId: 1, childHeight: 2, touched0, touchedSet0);
                b1.DetachInternalAndRouteChildren(touched0[0], new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new List<long> { 10L, 20L }, 100L, 1, null, null, p0Order, isRightmostParent: false, prevAdjacentRightmostBucketId: 0, out long p0Rightmost);
                Assert.NotEqual(0L, p0Rightmost);
                b1.DetachInternalAndRouteChildren(touched0[1], new List<(int, long, long, int, int)> { (0, 30L, -1L, 0, 1), (0, 40L, 30L, 1, 1) }, new List<long> { 30L, 40L }, 101L, 1, null, null, p0Order, isRightmostParent: true, prevAdjacentRightmostBucketId: p0Rightmost, out _);
                var sp1 = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(p0Order, sp1, out _);
                b1.CommitSpilledPages(sp1, sp1.Select((_, i) => new List<BEpsilonBufferPageRef> { new(10 + i, 0, 1 * mb, 1) }).ToArray(), new long[sp1.Count], Enumerable.Repeat(1 * mb, sp1.Count).ToArray(), false);

                var b20 = map1[20L];
                Assert.Equal(30L, b20.RightSentinelChildId);
                Assert.Same(b20, sent1[30L]);

                // Non-split negative check (F22): unmap 30 (remove b30) and re-route P1=[30,40] with prevAdjacentRightmostBucketId=b20.BucketId -> 30 must NOT absorb into b20!
                var removeBucket = typeof(BEpsilonSiblingBuckets).GetMethod("RemoveBucketLocked", BindingFlags.Instance | BindingFlags.NonPublic)!;
                removeBucket.Invoke(b1, new object[] { map1[30L] });
                Assert.False(map1.ContainsKey(30L));
                var tNeg = new List<BEpsilonBucket>();
                var tsNeg = new HashSet<long>();
                b1.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 101L, -1L, 2, 2) }, parentId: 1, childHeight: 2, tNeg, tsNeg);
                var ordNeg = new List<long>();
                b1.DetachInternalAndRouteChildren(tNeg[0], new List<(int, long, long, int, int)> { (0, 30L, -1L, 0, 1), (0, 40L, 30L, 1, 1) }, new List<long> { 30L, 40L }, 101L, 1, null, null, ordNeg, isRightmostParent: true, prevAdjacentRightmostBucketId: b20.BucketId, out _);
                Assert.NotSame(b20, map1[30L]);
                var spNeg = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ordNeg, spNeg, out _);
                b1.CommitSpilledPages(spNeg, spNeg.Select((_, i) => new List<BEpsilonBufferPageRef> { new(20 + i, 0, 1 * mb, 1) }).ToArray(), new long[spNeg.Count], Enumerable.Repeat(1 * mb, spNeg.Count).ToArray(), false);
                var b30Before = map1[30L];
                Assert.NotSame(b20, b30Before);

                // Positive interior cross-parent split into a new middle parent P_mid=[21,22] (prevSentinel 30 absent from P_mid): Branch 2 absorbs 21 and 22 into b20.
                var tMid = new List<BEpsilonBucket>();
                var tsMid = new HashSet<long>();
                b1.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 105L, -1L, 0, 2) }, parentId: 1, childHeight: 2, tMid, tsMid);
                var ordMid = new List<long>();
                b1.DetachInternalAndRouteChildren(tMid[0], new List<(int, long, long, int, int)> { (0, 21L, -1L, 0, 1), (0, 22L, 21L, 1, 1) }, new List<long> { 21L, 22L }, 105L, 1, null, null, ordMid, isRightmostParent: false, prevAdjacentRightmostBucketId: b20.BucketId, out _);
                Assert.Same(b20, map1[21L]);
                Assert.Same(b20, map1[22L]);
                b1.DiscardUnspilledMemSlices();

                // Now 23 migrates to front of P1=[23, 30, 40] even with prevAdjacentRightmostBucketId = 0: Branch 1 absorbs 23 via _sentinelToBucket[30].
                var ordSplit1 = new List<long>();
                b1.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 23L, -1L, 0, 1), (0, 30L, 23L, 1, 1) },
                    new List<long> { 23L, 30L, 40L },
                    parentId: 101L,
                    groupSize: 1,
                    ordSplit1,
                    isRightmostParent: true);
                Assert.Same(b20, map1[23L]);
                Assert.Same(b30Before, map1[30L]);
                b1.DiscardUnspilledMemSlices();

                // Branch 2: Rightmost P0=[10,20] gets RightSentinelUnbounded (-2), then splits into P0'=[10,20] and P1=[21,22].
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var map2 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2)!;
                var ordB2 = new List<long>();
                b2.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new List<long> { 10L, 20L }, 100L, 1, ordB2, isRightmostParent: true);
                var sp2 = new List<BEpsilonSpillWorkItem>();
                b2.RefreshOrderAndDetachSpillWork(ordB2, sp2, out _);
                b2.CommitSpilledPages(sp2, sp2.Select((_, i) => new List<BEpsilonBufferPageRef> { new(50 + i, 0, 1 * mb, 1) }).ToArray(), new long[sp2.Count], Enumerable.Repeat(1 * mb, sp2.Count).ToArray(), false);
                var b2Right = map2[20L];
                Assert.Equal(-2L, b2Right.RightSentinelChildId);

                // Route P0'=[10,20] (no longer rightmost) and adjacent P1=[21,22] (now rightmost).
                var t2 = new List<BEpsilonBucket>();
                var ts2 = new HashSet<long>();
                b2.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 2), (0, 101L, 100L, 2, 2) }, 1L, 2, t2, ts2);
                var ordB2Split = new List<long>();
                b2.DetachInternalAndRouteChildren(t2[0], new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new List<long> { 10L, 20L }, 100L, 1, null, null, ordB2Split, isRightmostParent: false, prevAdjacentRightmostBucketId: 0, out long b2P0Right);
                Assert.Equal(b2Right.BucketId, b2P0Right);
                b2.DetachInternalAndRouteChildren(t2[1], new List<(int, long, long, int, int)> { (0, 21L, -1L, 0, 1), (0, 22L, 21L, 1, 1) }, new List<long> { 21L, 22L }, 101L, 1, null, null, ordB2Split, isRightmostParent: true, prevAdjacentRightmostBucketId: b2P0Right, out long b2P1Right);
                Assert.Same(b2Right, map2[21L]);
                Assert.Same(b2Right, map2[22L]);
                Assert.Equal(b2Right.BucketId, b2P1Right);
                Assert.Equal(-2L, b2Right.RightSentinelChildId);
                b2.DiscardUnspilledMemSlices();
            }
            finally
            {
                unitBatch.Return();
            }

            // Part B: End-to-end Stage 1 depth-3 sync/async routing propagates isRightmostParent and prevAdjacentRightmostBucketId across adjacent L2 parents.
            using var env = await TrackedStageEnv.CreateAsync(_directory, $"xparent_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("xp"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 100 },
                [100] = new() { 1000, 1001 }
            };
            var depths = new Dictionary<long, int> { [1] = 3, [100] = 2 };
            var router = new SyntheticMultiLevelRouter(
                depth: 3,
                rootId: 1,
                children,
                depths,
                (nodeId, rowIdx) =>
                {
                    if (nodeId == 1)
                    {
                        return children[1].Count == 1 ? 0 : (rowIdx < 4 ? 0 : 1);
                    }
                    return rowIdx % children[nodeId].Count;
                })
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "xp",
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

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteAndCommitFlushAsync(IReadOnlyList<(long, string, int)> rows, bool commit)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        plan = await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    else
                    {
                        var missing = new List<long>();
                        Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                        Assert.Empty(missing);
                    }
                    if (commit)
                    {
                        var sp = plan.SpillWork!;
                        stage.BucketsForTests.CommitSpilledPages(
                            sp,
                            sp.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(900 + idx, 0, 1 * mb, 1) }).ToArray(),
                            new long[sp.Count],
                            Enumerable.Repeat(1 * mb, sp.Count).ToArray(),
                            false);
                        if (plan.RawBatches != null)
                        {
                            for (int i = 0; i < plan.RawBatches.Count; i++) plan.RawBatches[i].Dispose();
                        }
                    }
                    return plan;
                }

                // Flush 1: single rightmost L2 parent (100) -> rightmost L1 child 1001 gets RightSentinelUnbounded (-2).
                var rows1 = Enumerable.Range(0, 4).Select(i => ((long)i, $"r1_{i}", 1)).ToList();
                await RouteAndCommitFlushAsync(rows1, commit: true);
                var stageChildMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b1001 = stageChildMap[1001L];
                Assert.Equal(-2L, b1001.RightSentinelChildId);

                // Simulate right-edge split of L2 parent 100 into adjacent L2 parents [100, 101] where 101=[1002, 1003].
                children[1] = new() { 100, 101 };
                children[101] = new() { 1002, 1003 };
                depths[101] = 2;

                var rows2 = Enumerable.Range(0, 8).Select(i => ((long)i, $"r2_{i}", 1)).ToList();
                var plan2 = await RouteAndCommitFlushAsync(rows2, commit: false);
                try
                {
                    // Stage 1 propagated prevAdjacentRightmostBucketId from L2 100 -> L2 101, so 1002 and 1003 absorb into b1001.
                    Assert.Same(b1001, stageChildMap[1002L]);
                    Assert.Same(b1001, stageChildMap[1003L]);
                    Assert.Equal(-2L, b1001.RightSentinelChildId);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(plan2.PendingSpillBytes, plan2.SpillWork);
                    if (plan2.RawBatches != null)
                    {
                        for (int i = 0; i < plan2.RawBatches.Count; i++) plan2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(stores: null);
                    stage.ResetForNextWatermark();
                }
            }

            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void TrafficAwareL1Grouping_Floor180KiB_KeepsFatChildrenStandalone_PacksCold_RespectsMergeCap_AndPreservesInteriorSplits()
        {
            const long kb = 1024L;
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            // Production scale with 128 KiB pages: (128*3)/4 = 96 KiB < 180 KiB floor -> ComputeGroupSize uses 180 KiB floor.
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 128 * (int)kb);
            // 10 children with 1,200 KiB total => 120 KiB/child: would be gs=1 under 96 KiB, but gs=2 under 180 KiB floor!
            Assert.Equal(2, buckets.ComputeGroupSize(1200 * kb, 10));
            Assert.Equal(1, buckets.ComputeGroupSize(1800 * kb, 10));

            // 10 rows with AvgRowBytes = 20 KiB each (1 row = 20 KiB, 2 rows = 40 KiB, 10 rows = 200 KiB >= 180 KiB).
            var batch = CreateIntStringBatch(Enumerable.Range(0, 20).Select(i => ((long)i, $"t{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 20L * 20 * kb);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 20) };
                var childToGroup = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;

                // Cold children 10 (40 KiB), 11 (40 KiB), fat 12 (200 KiB), then 3 cold children 13, 14, 15 (40 KiB each) under groupSize=4:
                // 10+11 pack together (80 KiB < 180 KiB); fat 12 (>= 180 KiB) stays standalone; 13+14+15 (runLen=3 > shortRunLimit=2) start a new cold bucket.
                var routed = new List<(int, long, long, int, int)>
                {
                    (0, 10L, -1L, 0, 2),   // 40 KiB
                    (0, 11L, 10L, 2, 2),   // 40 KiB
                    (0, 12L, 11L, 4, 10),  // 200 KiB (fat)
                    (0, 13L, 12L, 14, 2),  // 40 KiB
                    (0, 14L, 13L, 16, 2),  // 40 KiB
                    (0, 15L, 14L, 18, 2)   // 40 KiB
                };
                var ord = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, routed, new List<long> { 10L, 11L, 12L, 13L, 14L, 15L }, 1L, groupSize: 4, ord);
                Assert.Same(childToGroup[10L], childToGroup[11L]);
                Assert.NotSame(childToGroup[11L], childToGroup[12L]);
                Assert.NotSame(childToGroup[12L], childToGroup[13L]);
                Assert.Same(childToGroup[13L], childToGroup[14L]);
                Assert.Same(childToGroup[14L], childToGroup[15L]);

                // Commit buckets so they persist, then test Step 1 merge traffic cap: two fat adjacent buckets (200 KiB each) must NOT merge!
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(10 + i, 0, 100 * kb, 1) }).ToArray(), new long[sp.Count], Enumerable.Repeat(100 * kb, sp.Count).ToArray(), false);

                var b1011 = childToGroup[10L];
                var b12 = childToGroup[12L];
                var b13 = childToGroup[13L];
                // Route 200 KiB to b1011 (10), 200 KiB to b12 (12), and 200 KiB to b13 (13): all >= 180 KiB -> must NOT merge;
                // AND split child 105 (200 KiB fat!) inside b1011 [10, 105, 11] MUST still absorb as interior split!
                var routed2 = new List<(int, long, long, int, int)>
                {
                    (0, 10L, -1L, 0, 10),   // 200 KiB
                    (0, 105L, 10L, 0, 10),  // 200 KiB interior split between 10 and 11
                    (0, 12L, 11L, 10, 10),  // 200 KiB
                    (0, 13L, 12L, 0, 10)    // 200 KiB
                };
                var ord2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, routed2, new List<long> { 10L, 105L, 11L, 12L, 13L, 14L, 15L }, 1L, groupSize: 4, ord2);
                Assert.Same(b1011, childToGroup[105L]);
                Assert.NotSame(b1011, childToGroup[12L]);
                Assert.Same(b12, childToGroup[12L]);
                Assert.NotSame(b12, childToGroup[13L]);
                Assert.Same(b13, childToGroup[13L]);
                buckets.DiscardUnspilledMemSlices();

                // Isolated merge predicate guards (F5) at minFlushBytes = 180 KiB (20 KiB/row), each pair on its own 2-child parent:
                var predBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, 128 * (int)kb);
                var predMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(predBuckets)!;
                foreach (var (a, b, parentId, pageBase) in new[] { (1L, 2L, 10L, 50), (3L, 4L, 20L, 60), (5L, 6L, 30L, 70) })
                {
                    var ordP = new List<long>();
                    predBuckets.AttachRoutedToL1Buckets(
                        slices,
                        new List<(int, long, long, int, int)> { (0, a, -1L, 0, 1), (0, b, a, 1, 1) },
                        new List<long> { a, b },
                        parentId,
                        groupSize: 1,
                        ordP);
                    var spP = new List<BEpsilonSpillWorkItem>();
                    predBuckets.RefreshOrderAndDetachSpillWork(ordP, spP, out _);
                    predBuckets.CommitSpilledPages(spP, spP.Select((_, i) => new List<BEpsilonBufferPageRef> { new(pageBase + i, 0, 100 * kb, 1) }).ToArray(), new long[spP.Count], Enumerable.Repeat(100 * kb, spP.Count).ToArray(), false);
                }

                // (a) 180 + 180 KiB (sum 360 <= 360, neither < 180) -> rejected by "at least one small" predicate.
                var ordPa = new List<long>();
                predBuckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 1L, -1L, 0, 9), (0, 2L, 1L, 9, 9) }, new List<long> { 1L, 2L }, 10L, groupSize: 2, ordPa);
                Assert.NotSame(predMap[1L], predMap[2L]);

                // (b) 100 + 300 KiB (one < 180, sum 400 > 360) -> rejected by "combined <= 2 * minFlushBytes" predicate.
                var ordPb = new List<long>();
                predBuckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 3L, -1L, 0, 5), (0, 4L, 3L, 5, 15) }, new List<long> { 3L, 4L }, 20L, groupSize: 2, ordPb);
                Assert.NotSame(predMap[3L], predMap[4L]);

                // (c) 100 + 200 KiB (one < 180 AND sum 300 <= 360) -> accepted.
                var ordPc = new List<long>();
                predBuckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 5L, -1L, 0, 5), (0, 6L, 5L, 5, 10) }, new List<long> { 5L, 6L }, 30L, groupSize: 2, ordPc);
                Assert.Same(predMap[5L], predMap[6L]);
                predBuckets.DiscardUnspilledMemSlices();
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void RefreshOrderAndDetachSpillWork_EmitsL1InLeftToRightKeyOrder_ThenUnindexedBucketsWithoutDuplicates()
        {
            const long mb = 1024L * 1024L;
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)i, $"k{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 1024);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };

                // Insert L1 buckets into _buckets in scrambled order (30, 10, 40, 20), plus an internal height-2 bucket 900.
                var dummy = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 30L, -1L, 0, 1) }, new List<long> { 30L }, 1L, 1, dummy);
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10L, -1L, 1, 1) }, new List<long> { 10L }, 1L, 1, dummy);
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 40L, -1L, 2, 1) }, new List<long> { 40L }, 1L, 1, dummy);
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 20L, -1L, 3, 1) }, new List<long> { 20L }, 1L, 1, dummy);
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 900L, -1L, 4, 2) }, 1L, 2, touched, touchedSet);

                var spillWork = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long> { 10L, 20L, 30L, 40L }, spillWork, out long pendingBytes);

                Assert.Equal(5, spillWork.Count);
                Assert.Equal(new[] { 10L, 20L, 30L, 40L, 900L }, spillWork.Select(w => w.Target.BucketId).ToArray());
                Assert.Equal(6L * 1024, pendingBytes);
                buckets.RollbackPendingSpillBytes(pendingBytes, spillWork);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step1HotPreempt_SkewedOnlyFloor_Step4aFreshIdleGate_AndDynamicCapUnitBytes()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // 1. Production hot-preempt floor separates 20 MiB from 24 MiB.
                var hotBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 8 * mb, bufferPageTargetBytes: 240 * 1024, maxGroupFlushBytes: 12 * mb);
                var hotOrder = new List<long>();
                hotBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 0, 1) },
                    new List<long> { 10L, 20L },
                    1L,
                    groupSize: 1,
                    hotOrder);
                var hotSpill = new List<BEpsilonSpillWorkItem>();
                hotBuckets.RefreshOrderAndDetachSpillWork(hotOrder, hotSpill, out _);
                hotBuckets.CommitSpilledPages(
                    hotSpill,
                    new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 4 * mb, 10) }, new List<BEpsilonBufferPageRef> { new(2, 0, 20 * mb, 10) } },
                    new long[] { 0, 0 },
                    new[] { 4 * mb, 20 * mb },
                    false);
                var elevFirst = hotBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(elevFirst);
                Assert.Equal(4 * mb, elevFirst!.ByteSize);
                hotBuckets.ReleaseInFlightBytes(elevFirst.ByteSize, elevFirst);
                hotBuckets.ResetForNextWatermark();

                // Skewed 24 MiB bucket at cursor 0 preempts in Step 1 without advancing the elevator cursor.
                var unboundedHotBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 0, bufferPageTargetBytes: 240 * 1024, maxGroupFlushBytes: 12 * mb);
                hotOrder.Clear();
                unboundedHotBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 0, 1), (0, 30L, 20L, 0, 1) },
                    new List<long> { 10L, 20L, 30L },
                    1L,
                    groupSize: 1,
                    hotOrder);
                hotSpill.Clear();
                unboundedHotBuckets.RefreshOrderAndDetachSpillWork(hotOrder, hotSpill, out _);
                unboundedHotBuckets.CommitSpilledPages(
                    hotSpill,
                    new[]
                    {
                        new List<BEpsilonBufferPageRef> { new(3, 0, 24 * mb, 10) },
                        new List<BEpsilonBufferPageRef> { new(4, 0, 5 * mb, 10) },
                        new List<BEpsilonBufferPageRef> { new(5, 0, 5 * mb, 10) }
                    },
                    new long[] { 0, 0, 0 },
                    new[] { 24 * mb, 5 * mb, 5 * mb },
                    false);
                Assert.Equal(0, unboundedHotBuckets.ElevatorCursorForTests);
                var hotFirst = unboundedHotBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(hotFirst);
                Assert.Equal(24 * mb, hotFirst!.ByteSize);
                Assert.Equal(0, unboundedHotBuckets.ElevatorCursorForTests);
                unboundedHotBuckets.ReleaseInFlightBytes(hotFirst.ByteSize, hotFirst);

                // 2. Step 4a fresh-idle gate: holds fresh L1 on L1-only reservoirs below 85% cap; drains at >= 2s, watermark, or hard backpressure.
                var defaultPathBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 16 * mb, bufferPageTargetBytes: 240 * 1024);
                CommitSingleBucket(defaultPathBuckets, slices, 10L, 1L, 1, 1, 3 * mb, 90);
                Assert.Null(defaultPathBuckets.TryTakeNextBucketImmediate());
                defaultPathBuckets.MarkDrainingToWatermark();
                var wmBypass = defaultPathBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(wmBypass);
                defaultPathBuckets.ReleaseInFlightBytes(wmBypass!.ByteSize, wmBypass);

                long fakeTicks = Stopwatch.Frequency * 10L;
                var idleBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 16 * mb, bufferPageTargetBytes: 240 * 1024)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                CommitSingleBucket(idleBuckets, slices, 10L, 1L, 1, 1, 3 * mb, 100);
                // 3 MiB < 8 MiB (50% cap), touched at t=10s. At t=11s (+1s < 2s) -> skipped!
                fakeTicks = Stopwatch.Frequency * 11L;
                Assert.Null(idleBuckets.TryTakeNextBucketImmediate());
                // At t=12s (+2s >= 2s) -> drained!
                fakeTicks = Stopwatch.Frequency * 12L;
                var staleDrain = idleBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(staleDrain);
                Assert.Equal(3 * mb, staleDrain!.ByteSize);
                idleBuckets.ReleaseInFlightBytes(staleDrain.ByteSize, staleDrain);

                // Hard backpressure (_spaceWakeTcs != null) bypasses Step 4a and drains a fresh 3 MiB L1 immediately.
                fakeTicks = Stopwatch.Frequency * 15L;
                CommitSingleBucket(idleBuckets, slices, 10L, 1L, 1, 1, 3 * mb, 105);
                var bpWait = idleBuckets.WaitForBufferSpaceAsync(16 * mb, CancellationToken.None);
                Assert.False(bpWait.IsCompleted);
                try
                {
                    var bpDrain = idleBuckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(bpDrain);
                    Assert.Equal(3 * mb, bpDrain!.ByteSize);
                    idleBuckets.ReleaseInFlightBytes(bpDrain.ByteSize, bpDrain);
                }
                finally
                {
                    idleBuckets.FreeAllPages(null);
                }
                Assert.True(bpWait.IsCompleted);

                // L1-only production reservoirs hold fresh buckets at 56% cap and drain at >= 85% cap.
                fakeTicks = Stopwatch.Frequency * 20L;
                CommitSingleBucket(idleBuckets, slices, 10L, 1L, 1, 1, 3 * mb, 101);
                CommitSingleBucket(idleBuckets, slices, 20L, 1L, 1, 1, 3 * mb, 102);
                CommitSingleBucket(idleBuckets, slices, 30L, 1L, 1, 1, 3 * mb, 103);
                Assert.Null(idleBuckets.TryTakeNextBucketImmediate());
                CommitSingleBucket(idleBuckets, slices, 40L, 1L, 1, 1, 3 * mb, 104);
                CommitSingleBucket(idleBuckets, slices, 50L, 1L, 1, 1, 3 * mb, 105);
                var steadyCapDrain = idleBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(steadyCapDrain);
                Assert.Equal(3 * mb, steadyCapDrain!.ByteSize);
                idleBuckets.ReleaseInFlightBytes(steadyCapDrain.ByteSize, steadyCapDrain);

                // 3. UpdateDynamicCapLocked caps capUnitBytes at 4 MiB even when _l1FlushBytes is 32 MiB.
                var largeL1 = new BEpsilonSiblingBuckets(l1FlushBytes: 32 * mb, globalMaxBufferedBytes: 0, bufferPageTargetBytes: 240 * 1024);
                var routed128 = Enumerable.Range(0, 128).Select(i => (0, 1000L + i, -1L, 0, 1)).ToList();
                var children128 = Enumerable.Range(0, 128).Select(i => 1000L + i).ToList();
                var capSpill = new List<BEpsilonSpillWorkItem>();
                largeL1.PrepareChildSpillWorkForCascade(slices, routed128, children128, 1L, 2, 128 * 64, capSpill, out _);
                // 128 * 16 * 4 MiB * 3 = 24 GiB (would be 192 GiB without the 4 MiB capUnitBytes ceiling).
                Assert.Equal(24L * 1024 * 1024 * 1024, largeL1.EffectiveMaxBufferedBytes);
                largeL1.RollbackPendingSpillBytes(capSpill.Sum(w => w.MemBytes), capSpill);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void RightEdgeSplitAbsorption_PartialParentScan_PreservesSpanningBucketSentinel()
        {
            const long mb = 1024L * 1024;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)i, $"v{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            var interiorPending = new List<BEpsilonSpillWorkItem>();
            long interiorPendingBytes = 0;
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 12L, 10L, 1, 1), (0, 30L, 12L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new List<long> { 10L, 12L, 30L, 40L }, 1, 2, order);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(
                    spill,
                    spill.Select((_, i) => new List<BEpsilonBufferPageRef> { new(900 + i, 0, mb, 2) }).ToArray(),
                    new long[spill.Count],
                    Enumerable.Repeat(mb, spill.Count).ToArray(),
                    false);
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var spanning = map[10L];
                Assert.Same(spanning, map[12L]);
                Assert.NotSame(spanning, map[30L]);
                Assert.Equal(30L, spanning.RightSentinelChildId);

                buckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 11L, -1L, 3, 1) },
                    new List<long> { 11L }, 1, 1, 64, interiorPending, out interiorPendingBytes);

                order.Clear();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 4, 1) },
                    new List<long> { 10L, 11L }, 1, 1, order);
                order.Clear();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 13L, 12L, 5, 1) },
                    new List<long> { 12L, 13L, 30L }, 2, 1, order, isRightmostParent: true);

                Assert.Same(spanning, map[13L]);
            }
            finally
            {
                buckets.RollbackPendingSpillBytes(interiorPendingBytes, interiorPending);
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void RightEdgeSplitAbsorption_CascadeCreatedRightmostBucket_AbsorbsTailSplit()
        {
            const long mb = 1024L * 1024;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)i, $"v{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            var pending = new List<BEpsilonSpillWorkItem>();
            long pendingBytes = 0;
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 12 * mb);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var initial = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 500L, -1L, 0, 2), (0, 700L, 500L, 2, 2) },
                    new List<long> { 500L, 700L },
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 8 * mb,
                    initial,
                    out _);
                buckets.CommitSpilledPages(
                    initial,
                    initial.Select((_, i) => new List<BEpsilonBufferPageRef> { new(800 + i, 0, 4 * mb, 2) }).ToArray(),
                    new long[initial.Count],
                    Enumerable.Repeat(4 * mb, initial.Count).ToArray(),
                    false);

                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var originalRightmost = map[700L];

                buckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 500L, -1L, 0, 1), (0, 700L, 500L, 1, 1), (0, 701L, 700L, 2, 1) },
                    new List<long> { 500L, 700L, 701L },
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 6 * mb,
                    pending,
                    out pendingBytes);

                Assert.Same(originalRightmost, map[701L]);
            }
            finally
            {
                buckets.RollbackPendingSpillBytes(pendingBytes, pending);
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void StaleSelfSentinel_DoesNotAbsorbWholeAdjacentParent()
        {
            const long kb = 1024L;
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;

            var batch = CreateIntStringBatch(Enumerable.Range(0, 20).Select(i => ((long)i, $"s{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 20L * 20 * kb);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 20) };

                var ord1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 10) },
                    new List<long> { 10L, 20L, 30L },
                    parentId: 1,
                    groupSize: 4,
                    ord1);
                var o = map[10L];
                Assert.Same(o, map[20L]);
                Assert.NotSame(o, map[30L]);
                Assert.Equal(30L, o.RightSentinelChildId);

                var sp1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord1, sp1, out _);
                Assert.Equal(2, sp1.Count);
                Assert.Same(o, sp1[0].Target);
                buckets.CommitSpilledPages(
                    sp1,
                    new[] { new List<BEpsilonBufferPageRef> { new(100, 0, 1 * mb, 2) }, new List<BEpsilonBufferPageRef>() },
                    new long[2],
                    new[] { 1 * mb, 0L },
                    false);
                Assert.False(map.ContainsKey(30L));

                var ord2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 12, 1), (0, 30L, 20L, 13, 1) },
                    new List<long> { 10L, 20L, 30L },
                    parentId: 1,
                    groupSize: 4,
                    ord2);
                Assert.Same(o, map[30L]);

                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 2L, -1L, 14, 3) }, parentId: 1, childHeight: 2, touched, touchedSet);
                buckets.DetachInternalAndRouteChildren(
                    touched[0],
                    new List<(int, long, long, int, int)> { (0, 40L, -1L, 0, 1), (0, 50L, 40L, 1, 1), (0, 60L, 50L, 2, 1) },
                    new List<long> { 40L, 50L, 60L },
                    2L,
                    1,
                    null,
                    null,
                    ord2,
                    isRightmostParent: false,
                    prevAdjacentRightmostBucketId: o.BucketId,
                    out _);

                Assert.NotSame(o, map[40L]);
                Assert.NotSame(o, map[50L]);
                Assert.NotSame(o, map[60L]);
                buckets.DiscardUnspilledMemSlices();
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
        public async Task SparseDepth4Frontier_DoesNotAbsorbSplitOfSkippedMiddleParentIntoLeftBucket(bool asyncRoute)
        {
            const long mb = 1024L * 1024;
            var router = new SparseDepth4Router();
            await using var stage = new BEpsilonTreeStage(null!, _allocator!, new List<int> { 0 },
                1, "sparse_depth4", false, false, 4 * mb, 4 * mb, 0, 240 * 1024,
                TaskScheduler.Default, keyBoundPrefixLength: 1);
            stage.SetKeyRouter(router);
            var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(stage.BucketsForTests)!;

            async Task RouteAndCommit(params long[] keys)
            {
                var column = Column.Create(_allocator!);
                var weights = new PrimitiveList<int>(_allocator!);
                var iterations = new PrimitiveList<uint>(_allocator!);
                var indices = new PrimitiveList<int>(_allocator!);
                var foldedWeights = new PrimitiveList<int>(_allocator!);
                for (int i = 0; i < keys.Length; i++)
                {
                    column.Add(new Int64Value(keys[i]));
                    weights.Add(1);
                    iterations.Add(0);
                    indices.Add(i);
                    foldedWeights.Add(1);
                }
                var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { column }));
                batch.Rent(2);
                try
                {
                    using var incoming = new BEpsilonIncomingBatch(batch, batch.EventBatchData,
                        indices, foldedWeights, keys.Length, keys.Length * 256L * 1024);
                    var plan = new BEpsilonTreeStage.RootFlushPlan
                    {
                        RootSlices = new List<BEpsilonMemSlice> { new(incoming, 0, keys.Length) },
                        RootRows = keys.Length,
                        RootBytes = keys.Length * 256L * 1024
                    };
                    if (asyncRoute)
                    {
                        plan = await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    else
                    {
                        Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, new List<long>()));
                    }
                    var work = plan.SpillWork!;
                    var pages = new List<BEpsilonBufferPageRef>[work.Count];
                    var minimums = new IDataValue[]?[work.Count];
                    var maximums = new IDataValue[]?[work.Count];
                    var actual = new long[work.Count];
                    for (int i = 0; i < work.Count; i++)
                    {
                        long min = long.MaxValue;
                        long max = long.MinValue;
                        foreach (var slice in work[i].Slices)
                        {
                            for (int row = slice.Offset; row < slice.Offset + slice.Length; row++)
                            {
                                long key = keys[slice.Entry.FoldedIdx[row]];
                                min = Math.Min(min, key);
                                max = Math.Max(max, key);
                            }
                        }
                        pages[i] = new List<BEpsilonBufferPageRef> { new(10000 + i, 0, mb, (int)work[i].MemRows) };
                        actual[i] = mb;
                        minimums[i] = new IDataValue[] { new Int64Value(min) };
                        maximums[i] = new IDataValue[] { new Int64Value(max) };
                    }
                    stage.BucketsForTests.CommitSpilledPages(work, pages, new long[work.Count], actual,
                        false, minimums, maximums);
                }
                finally
                {
                    batch.Return();
                }
            }

            try
            {
                await RouteAndCommit(0, 20, 30);
                var left = map[1000];
                var middle = map[2000];
                Assert.NotSame(left, middle);
                Assert.Equal(2000L, left.RightSentinelChildId);
                Assert.Equal(-2L, middle.RightSentinelChildId);
                Assert.Equal(30L, middle.MaxKey![0].AsLong);

                router.Split = true;
                await RouteAndCommit(0, 30);

                Assert.True(BEpsilonKeyBounds.CompareKeys(left.MaxKey!, middle.MinKey!) < 0,
                    $"Live L1 ranges overlap: left max {left.MaxKey![0].AsLong}, middle min {middle.MinKey![0].AsLong}; split child owner {map[3000].BucketId}");
                Assert.Same(middle, map[3000]);
            }
            finally
            {
                stage.BucketsForTests.FreeAllPages(null);
                stage.ResetForNextWatermark();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        private sealed class SparseDepth4Router : IBPlusTreeKeyRouter<ColumnRowReference>
        {
            public bool Split;

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                Route(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int count);
                return ValueTask.FromResult((resolved, depth, count));
            }

            public bool TryRouteSingleLevelBatchFromCache(long nodeId,
                ReadOnlySpan<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren, out long resolvedNodeId, out int depth, out int childCount, out long missingPageId)
            {
                Route(nodeId, inputSlices, outputSlices, orderedChildren, out resolvedNodeId, out depth, out childCount);
                missingPageId = -1;
                return true;
            }

            private void Route(long nodeId,
                ReadOnlySpan<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren, out long resolvedNodeId, out int depth, out int childCount)
            {
                resolvedNodeId = nodeId < 0 ? 1 : nodeId;
                long[] children = resolvedNodeId switch
                {
                    1 => Split ? new long[] { 10, 20, 30 } : new long[] { 10, 20 },
                    10 => new long[] { 100 },
                    20 => new long[] { 200 },
                    30 => new long[] { 300 },
                    100 => new long[] { 1000 },
                    200 => new long[] { 2000 },
                    300 => new long[] { 3000 },
                    _ => throw new InvalidOperationException()
                };
                depth = resolvedNodeId == 1 ? 4 : resolvedNodeId < 100 ? 3 : 2;
                childCount = children.Length;
                outputSlices.Clear();
                orderedChildren!.Clear();
                orderedChildren.AddRange(children);
                var scratch = new DataValueContainer();
                for (int s = 0; s < inputSlices.Length; s++)
                {
                    var slice = inputSlices[s];
                    var indices = MemoryMarshal.Cast<byte, int>(slice.SortedIndicesBytes.Span);
                    for (int row = 0; row < slice.Length; row++)
                    {
                        slice.BatchRepKey.referenceBatch.Columns[0].GetValueAt(indices[slice.Offset + row], scratch, default);
                        int index = resolvedNodeId == 1 ? scratch.AsLong < 10 ? 0 : Split && scratch.AsLong >= 25 ? 2 : 1 : 0;
                        outputSlices.Add((s, children[index], index == 0 ? -1 : children[index - 1], row, 1));
                    }
                }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Depth4_SkippedMiddleL3_DoesNotFabricateCrossSubtreeAdjacency(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, $"d4_skip_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("d4s"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 10, 20, 30 },
                [10] = new() { 100, 101 },
                [20] = new() { 200, 201 },
                [30] = new() { 300, 301 },
                [100] = new() { 1000 },
                [101] = new() { 1010 },
                [200] = new() { 2000 },
                [201] = new() { 2010 },
                [300] = new() { 3000 },
                [301] = new() { 3010 }
            };
            var depths = new Dictionary<long, int>
            {
                [1] = 4,
                [10] = 3, [20] = 3, [30] = 3,
                [100] = 2, [101] = 2, [200] = 2, [201] = 2, [300] = 2, [301] = 2
            };
            bool routeToL3_20 = true;
            var router = new SyntheticMultiLevelRouter(
                depth: 4,
                rootId: 1,
                children,
                depths,
                (nodeId, rowIdx) =>
                {
                    if (nodeId == 1)
                    {
                        return routeToL3_20 ? (rowIdx < 2 ? 0 : 1) : (rowIdx < 2 ? 0 : 2);
                    }
                    if (nodeId == 10) return 1;
                    if (nodeId == 20) return 0;
                    if (nodeId == 30) return 0;
                    return 0;
                })
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "d4s",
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

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteFlushAsync(IReadOnlyList<(long, string, int)> rows, bool commit)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        plan = await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    else
                    {
                        var missing = new List<long>();
                        Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                        Assert.Empty(missing);
                    }
                    if (commit)
                    {
                        var sp = plan.SpillWork!;
                        stage.BucketsForTests.CommitSpilledPages(
                            sp,
                            sp.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(900 + idx, 0, 1 * mb, 1) }).ToArray(),
                            new long[sp.Count],
                            Enumerable.Repeat(1 * mb, sp.Count).ToArray(),
                            false);
                        if (plan.RawBatches != null)
                        {
                            for (int i = 0; i < plan.RawBatches.Count; i++) plan.RawBatches[i].Dispose();
                        }
                    }
                    return plan;
                }

                await RouteFlushAsync(Enumerable.Range(0, 4).Select(i => ((long)i, $"r1_{i}", 1)).ToList(), commit: true);
                var stageChildMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b1010 = stageChildMap[1010L];
                Assert.Equal(2000L, b1010.RightSentinelChildId);

                routeToL3_20 = false;
                var plan2 = await RouteFlushAsync(Enumerable.Range(0, 4).Select(i => ((long)i, $"r2_{i}", 1)).ToList(), commit: false);
                try
                {
                    Assert.NotSame(b1010, stageChildMap[3000L]);
                    Assert.Equal(2000L, b1010.RightSentinelChildId);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(plan2.PendingSpillBytes, plan2.SpillWork);
                    if (plan2.RawBatches != null)
                    {
                        for (int i = 0; i < plan2.RawBatches.Count; i++) plan2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(stores: null);
                    stage.ResetForNextWatermark();
                }
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task RightmostParentCrossParentSplit_AppendOnlyFlushToNewParentOnly_AbsorbsIntoUnboundedBucket(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, $"append_xsplit_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("axp"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 100 },
                [100] = new() { 1000, 1001 }
            };
            var depths = new Dictionary<long, int> { [1] = 3, [100] = 2 };
            var router = new SyntheticMultiLevelRouter(
                depth: 3,
                rootId: 1,
                children,
                depths,
                (nodeId, rowIdx) => nodeId == 1 ? children[1].Count - 1 : rowIdx % children[nodeId].Count)
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "axp",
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

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteFlushAsync(IReadOnlyList<(long, string, int)> rows, bool commit)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        plan = await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    else
                    {
                        var missing = new List<long>();
                        Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                        Assert.Empty(missing);
                    }
                    if (commit)
                    {
                        var sp = plan.SpillWork!;
                        stage.BucketsForTests.CommitSpilledPages(
                            sp,
                            sp.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(900 + idx, 0, 1 * mb, 1) }).ToArray(),
                            new long[sp.Count],
                            Enumerable.Repeat(1 * mb, sp.Count).ToArray(),
                            false);
                        if (plan.RawBatches != null)
                        {
                            for (int i = 0; i < plan.RawBatches.Count; i++) plan.RawBatches[i].Dispose();
                        }
                    }
                    return plan;
                }

                await RouteFlushAsync(Enumerable.Range(0, 4).Select(i => ((long)i, $"r1_{i}", 1)).ToList(), commit: true);
                var stageChildMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b1001 = stageChildMap[1001L];
                Assert.Equal(-2L, b1001.RightSentinelChildId);

                children[1] = new() { 100, 101 };
                children[101] = new() { 1002, 1003 };
                depths[101] = 2;

                var plan2 = await RouteFlushAsync(Enumerable.Range(0, 4).Select(i => ((long)i, $"r2_{i}", 1)).ToList(), commit: false);
                try
                {
                    Assert.Same(b1001, stageChildMap[1002L]);
                    Assert.Same(b1001, stageChildMap[1003L]);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(plan2.PendingSpillBytes, plan2.SpillWork);
                    if (plan2.RawBatches != null)
                    {
                        for (int i = 0; i < plan2.RawBatches.Count; i++) plan2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(stores: null);
                    stage.ResetForNextWatermark();
                }
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void PrepareChildSpillWorkForCascade_CrossParentSplitAndRightmostEdge_AbsorbsWithoutOverlap()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)i, $"c{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6L * 256 * 1024);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };

                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var map1 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b1)!;
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                b1.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 2), (0, 101L, 100L, 2, 2) }, 1L, 2, touched, touchedSet);
                var ord = new List<long>();
                b1.DetachInternalAndRouteChildren(touched[0], new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new List<long> { 10L, 20L }, 100L, 1, null, null, ord, false, 0, out long p0Right);
                b1.DetachInternalAndRouteChildren(touched[1], new List<(int, long, long, int, int)> { (0, 30L, -1L, 0, 1), (0, 40L, 30L, 1, 1) }, new List<long> { 30L, 40L }, 101L, 1, null, null, ord, true, p0Right, out _);
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(10 + i, 0, 1 * mb, 1) }).ToArray(), new long[sp.Count], Enumerable.Repeat(1 * mb, sp.Count).ToArray(), false);
                var b20 = map1[20L];
                Assert.Equal(30L, b20.RightSentinelChildId);

                var casWork = new List<BEpsilonSpillWorkItem>();
                b1.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 21L, -1L, 0, 1), (0, 30L, 21L, 1, 1) },
                    new List<long> { 21L, 30L, 40L },
                    parentId: 101L,
                    childHeight: 1,
                    totalRoutedBytes: 12 * mb,
                    casWork,
                    out long pb1);
                Assert.Same(b20, map1[21L]);
                b1.RollbackPendingSpillBytes(pb1, casWork);

                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var map2 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2)!;
                var cw1 = new List<BEpsilonSpillWorkItem>();
                b2.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 500L, -1L, 0, 1), (0, 600L, 500L, 1, 1) },
                    new List<long> { 500L, 600L },
                    parentId: 100L,
                    childHeight: 1,
                    totalRoutedBytes: 12 * mb,
                    cw1,
                    out _);
                b2.CommitSpilledPages(cw1, cw1.Select((_, i) => new List<BEpsilonBufferPageRef> { new(100 + i, 0, 1 * mb, 1) }).ToArray(), new long[cw1.Count], Enumerable.Repeat(1 * mb, cw1.Count).ToArray(), false);
                var b600 = map2[600L];

                var cw2 = new List<BEpsilonSpillWorkItem>();
                b2.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 601L, 600L, 0, 1) },
                    new List<long> { 500L, 600L, 601L },
                    parentId: 100L,
                    childHeight: 1,
                    totalRoutedBytes: 12 * mb,
                    cw2,
                    out long pb2);
                Assert.Same(b600, map2[601L]);
                b2.RollbackPendingSpillBytes(pb2, cw2);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void NonRightmostParentRoutedAlone_SameParentRightEdgeSplit_AbsorbsIntoRightmostBucket()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 4).Select(i => ((long)i, $"n{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 4L * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 4) };
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;

                var ord1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 1), (0, 200L, 100L, 1, 1) },
                    new List<long> { 100L, 200L },
                    parentId: 10L,
                    groupSize: 1,
                    ord1,
                    isRightmostParent: false);
                var sp1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord1, sp1, out _);
                buckets.CommitSpilledPages(sp1, sp1.Select((_, i) => new List<BEpsilonBufferPageRef> { new(10 + i, 0, 1 * mb, 1) }).ToArray(), new long[sp1.Count], Enumerable.Repeat(1 * mb, sp1.Count).ToArray(), false);
                var b200 = map[200L];

                var ord2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 201L, 200L, 2, 1) },
                    new List<long> { 100L, 200L, 201L },
                    parentId: 10L,
                    groupSize: 1,
                    ord2,
                    isRightmostParent: false);
                Assert.Same(b200, map[201L]);
                buckets.DiscardUnspilledMemSlices();
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void DeletedInParentSentinel_DoesNotOverAbsorbTrailingChildren_AndStep3NextGroupAndGroupSizeGuards()
        {
            const long kb = 1024L;
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            // F30: ComputeGroupSize clamps as double before casting to int.
            var gsBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            Assert.Equal(128, gsBuckets.ComputeGroupSize(parentBytes: 1, childCount: 12000));

            var batch = CreateIntStringBatch(Enumerable.Range(0, 25).Select(i => ((long)i, $"d{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 25L * 20 * kb);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 25) };

                // F25: Deleting in-parent sentinel child 20 from [10,20,30,40] must NOT over-absorb 30 and 40 into B10.
                var delBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var delMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(delBuckets)!;
                var ord1 = new List<long>();
                delBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1) },
                    new List<long> { 10L, 20L, 30L, 40L },
                    parentId: 1,
                    groupSize: 1,
                    ord1,
                    isRightmostParent: false);
                var sp1 = new List<BEpsilonSpillWorkItem>();
                delBuckets.RefreshOrderAndDetachSpillWork(ord1, sp1, out _);
                delBuckets.CommitSpilledPages(sp1, new[] { new List<BEpsilonBufferPageRef> { new(10, 0, 1 * mb, 1) } }, new long[] { 0 }, new[] { 1 * mb }, false);
                var b10 = delMap[10L];
                Assert.Equal(20L, b10.RightSentinelChildId);

                var ord2 = new List<long>();
                delBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 30L, 10L, 1, 1), (0, 40L, 30L, 2, 1) },
                    new List<long> { 10L, 30L, 40L },
                    parentId: 1,
                    groupSize: 1,
                    ord2,
                    isRightmostParent: false);
                Assert.NotSame(b10, delMap[30L]);
                Assert.NotSame(b10, delMap[40L]);
                delBuckets.DiscardUnspilledMemSlices();

                // F15: Step 3 nextGroup short-run [u1 20 KiB, u2 200 KiB fat, X -> N] must NOT absorb fat u2 into N.
                var nextRunBuckets = new BEpsilonSiblingBuckets(4 * mb, 0, 128 * (int)kb);
                var nextMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(nextRunBuckets)!;
                var ordN1 = new List<long>();
                nextRunBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 100L, -1L, 0, 1) },
                    new List<long> { 100L },
                    parentId: 1,
                    groupSize: 1,
                    ordN1);
                var spN1 = new List<BEpsilonSpillWorkItem>();
                nextRunBuckets.RefreshOrderAndDetachSpillWork(ordN1, spN1, out _);
                nextRunBuckets.CommitSpilledPages(spN1, new[] { new List<BEpsilonBufferPageRef> { new(20, 0, 100 * kb, 1) } }, new long[] { 0 }, new[] { 100 * kb }, false);
                var bN = nextMap[100L];

                var ordN2 = new List<long>();
                nextRunBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 50L, -1L, 0, 1), (0, 60L, 50L, 1, 10), (0, 100L, 60L, 11, 1) },
                    new List<long> { 50L, 60L, 100L },
                    parentId: 1,
                    groupSize: 6,
                    ordN2);
                Assert.NotSame(bN, nextMap[60L]);
                nextRunBuckets.DiscardUnspilledMemSlices();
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
        public async Task FreshIdleGate_AsyncDrainerWakesOnTimerExpiry_AndWatermarkImmediateWake(bool useOuterPreserved)
        {
            const long mb = 1024L * 1024L;
            long fakeTicks = Stopwatch.Frequency * 10L;
            var delayEntered = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseDelay = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 16 * mb, bufferPageTargetBytes: 240 * 1024)
            {
                TimestampProviderForTests = () => Volatile.Read(ref fakeTicks),
                DelayAsyncForTests = async (delayMs, ct) =>
                {
                    delayEntered.TrySetResult(delayMs);
                    await releaseDelay.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // 1. Fresh 3 MiB L1 below 50% cap parks async drainer with a 2000ms timer and drains on timer expiry with no external event.
                CommitSingleBucket(buckets, slices, 10L, 1L, 1, 1, 3 * mb, 100);
                var takeTask = useOuterPreserved
                    ? buckets.TakeNextBucketOuterPreservedAsync(null, CancellationToken.None).AsTask()
                    : buckets.TakeNextBucketAsync(CancellationToken.None).AsTask();

                int requestedDelayMs = await delayEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2000, requestedDelayMs);
                Assert.False(takeTask.IsCompleted);
                Assert.True(buckets.IsOuterProducerParkedIdle);

                Volatile.Write(ref fakeTicks, Stopwatch.Frequency * 12L);
                releaseDelay.SetResult(true);

                var stolen = await takeTask.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(stolen);
                Assert.Equal(3 * mb, stolen!.ByteSize);
                Assert.False(buckets.IsOuterProducerParkedIdle);
                buckets.ReleaseInFlightBytes(stolen.ByteSize, stolen);

                // 2. Watermark wakes parked drainer immediately without waiting for the fresh-idle delay timer.
                delayEntered = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
                releaseDelay = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                Volatile.Write(ref fakeTicks, Stopwatch.Frequency * 20L);
                CommitSingleBucket(buckets, slices, 20L, 1L, 1, 1, 3 * mb, 101);
                var wmTask = useOuterPreserved
                    ? buckets.TakeNextBucketOuterPreservedAsync(null, CancellationToken.None).AsTask()
                    : buckets.TakeNextBucketAsync(CancellationToken.None).AsTask();
                await delayEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(wmTask.IsCompleted);

                buckets.MarkDrainingToWatermark();
                var wmItem = await wmTask.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(wmItem);
                Assert.Equal(3 * mb, wmItem!.ByteSize);
                Assert.False(buckets.IsOuterProducerParkedIdle);
                buckets.ReleaseInFlightBytes(wmItem.ByteSize, wmItem);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void RightEdgeSplitAbsorption_MemberCapAndDynamicCapBound()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 0, bufferPageTargetBytes: 240 * 1024);
            var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // 1. Stale historical IDs prune cleanly over 600 right-edge split/merge cycles while never rejecting absorption.
                var ord = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 1000L, -1L, 0, 1) }, new List<long> { 1000L }, 1L, 1, ord, isRightmostParent: true);
                var keepAliveSpill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, keepAliveSpill, out long keepAliveBytes);
                var tailBucket = map[1000L];
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelUnbounded, tailBucket.RightSentinelChildId);

                var ordered = new List<long> { 1000L };
                for (int i = 1; i <= 600; i++)
                {
                    long nextCid = 1000L + i;
                    ordered.Add(nextCid);
                    var o = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        slices,
                        new List<(int, long, long, int, int)> { (0, nextCid, nextCid - 1, 0, 1) },
                        ordered,
                        1L,
                        1,
                        o,
                        isRightmostParent: true);
                    Assert.Same(tailBucket, map[nextCid]);
                    buckets.DiscardUnspilledMemSlices();
                    if (ordered.Count > 2)
                    {
                        // Merge-into-left deletes interior leaves while keeping the parent's first leaf (1000) live.
                        ordered.RemoveAt(1);
                    }
                }

                // Ordered contains {1000, 1599, 1600} on iteration 600; all 598 deleted interior IDs are pruned.
                Assert.Equal(3, tailBucket.MemberChildIds.Count);
                Assert.Equal(3, map.Count);
                Assert.Equal(6144L * mb, buckets.EffectiveMaxBufferedBytes);
                buckets.RollbackPendingSpillBytes(keepAliveBytes, keepAliveSpill);

                // 2. Dynamic cap clamps absorbed live members per bucket at 256:
                //    (a) 3 buckets x 300 live members = 900 total -> 3 * 256 * 12 MiB = 9216 MiB (unclamped: 10800 MiB).
                //    (b) Skewed 600 + 200 + 200 = 1000 total -> (256 + 200 + 200) * 12 MiB = 7872 MiB (aggregate clamp: 9216 MiB).
                var capBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 0, bufferPageTargetBytes: 240 * 1024);
                var capMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(capBuckets)!;
                var capOrder = new List<long>();
                capBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10_000L, -1L, 0, 1), (0, 20_000L, 10_000L, 0, 1), (0, 30_000L, 20_000L, 0, 1) },
                    new() { 10_000L, 20_000L, 30_000L },
                    1L,
                    1,
                    capOrder,
                    isRightmostParent: true);
                var capSpill = new List<BEpsilonSpillWorkItem>();
                capBuckets.RefreshOrderAndDetachSpillWork(capOrder, capSpill, out long capSpillBytes);
                var bA = capMap[10_000L];
                var bB = capMap[20_000L];
                var bC = capMap[30_000L];

                // Build 900 live children: 300 in bA (before sentinel 20_000), 300 in bB (before sentinel 30_000), 300 in bC (unbounded).
                var liveChildren = new List<long>(900);
                var liveRouted = new List<(int, long, long, int, int)>(900);
                long prev = -1L;
                for (int g = 0; g < 3; g++)
                {
                    long baseId = (g + 1) * 10_000L;
                    for (int k = 0; k < 300; k++)
                    {
                        long cid = baseId + k;
                        liveChildren.Add(cid);
                        liveRouted.Add((0, cid, prev, 0, 1));
                        prev = cid;
                    }
                }
                capOrder.Clear();
                capBuckets.AttachRoutedToL1Buckets(slices, liveRouted, liveChildren, 1L, 1, capOrder, isRightmostParent: true);
                Assert.Same(bA, capMap[10_299L]);
                Assert.Same(bB, capMap[20_299L]);
                Assert.Same(bC, capMap[30_299L]);
                Assert.Equal(300, bA.MemberChildIds.Count);
                Assert.Equal(300, bB.MemberChildIds.Count);
                Assert.Equal(300, bC.MemberChildIds.Count);
                Assert.Equal(900, capMap.Count);
                Assert.Equal(9216L * mb, capBuckets.EffectiveMaxBufferedBytes);
                capBuckets.DiscardUnspilledMemSlices();
                capBuckets.RollbackPendingSpillBytes(capSpillBytes, capSpill);

                // Skewed per-bucket clamp check: 600 + 200 + 200 -> (256 + 200 + 200) * 12 MiB = 7872 MiB (aggregate clamp would yield 9216 MiB).
                var skewBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 0, bufferPageTargetBytes: 240 * 1024);
                var skewMap = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(skewBuckets)!;
                var skewOrder = new List<long>();
                skewBuckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10_000L, -1L, 0, 1), (0, 20_000L, 10_000L, 0, 1), (0, 30_000L, 20_000L, 0, 1) },
                    new() { 10_000L, 20_000L, 30_000L },
                    1L,
                    1,
                    skewOrder,
                    isRightmostParent: true);
                var skewSpill = new List<BEpsilonSpillWorkItem>();
                skewBuckets.RefreshOrderAndDetachSpillWork(skewOrder, skewSpill, out long skewSpillBytes);
                var sA = skewMap[10_000L];
                var sB = skewMap[20_000L];
                var sC = skewMap[30_000L];
                var skewCounts = new[] { 600, 200, 200 };
                var skewChildren = new List<long>(1000);
                var skewRouted = new List<(int, long, long, int, int)>(1000);
                prev = -1L;
                for (int g = 0; g < 3; g++)
                {
                    long baseId = (g + 1) * 10_000L;
                    for (int k = 0; k < skewCounts[g]; k++)
                    {
                        long cid = baseId + k;
                        skewChildren.Add(cid);
                        skewRouted.Add((0, cid, prev, 0, 1));
                        prev = cid;
                    }
                }
                skewOrder.Clear();
                skewBuckets.AttachRoutedToL1Buckets(slices, skewRouted, skewChildren, 1L, 1, skewOrder, isRightmostParent: true);
                Assert.Equal(600, sA.MemberChildIds.Count);
                Assert.Equal(200, sB.MemberChildIds.Count);
                Assert.Equal(200, sC.MemberChildIds.Count);
                Assert.Equal(7872L * mb, skewBuckets.EffectiveMaxBufferedBytes);
                skewBuckets.DiscardUnspilledMemSlices();
                skewBuckets.RollbackPendingSpillBytes(skewSpillBytes, skewSpill);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(1)]
        [InlineData(5)]
        public async Task SkewedL2Wave_CoalescesIntoSingleChildL1_FallsBackToPass1WithBoundedMergeMemory(int mergeBudgetMiB)
        {
            const long mb = 1024L * 1024L;
            using var env = await TrackedStageEnv.CreateAsync(_directory, $"skew_pass1_{mergeBudgetMiB}");
            // Tight merge budget at production 128 KiB page target forces full Pass-1 (1 MiB) for both levels,
            // or Run-Aware Hybrid Partial Pass-1 on source L2 and Run-Aware Single-Pass Streaming on coalesced child L1 (5 MiB).
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient($"skew_p1_{mergeBudgetMiB}"), mergeBudgetMiB * mb);

            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 10, 11 },
                [10] = new() { 1000, 1001 },
                [11] = new() { 2000, 2001 }
            };
            var depths = new Dictionary<long, int> { [1] = 3, [10] = 2, [11] = 2 };
            // 100% skewed: every cascaded row routes to single leaf 1000 under L2 10.
            var router = new SyntheticMultiLevelRouter(3, rootId: 1, children, depths, (_, _) => 0);
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: $"skew_p1_{mergeBudgetMiB}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 4 * mb,
                l1FlushBytes: 4 * mb,
                globalMaxBufferedBytes: 0,
                bufferPageTargetBytes: 128 * 1024,
                scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);
                stage.EmitChunkMaxBytesOverrideForTests = 256 * 1024;

                // Spill 40 batches (~270 KiB each, ~10.8 MiB total, >34 pages) with unique, duplicate, and canceling keys
                // into one L2 bucket so both source L2 and coalesced single child L1 exceed direct-merge budget.
                const int pageBatches = 40;
                const int rowsPerBatch = 128;
                string pad = new string('x', 2000);
                var allPages = new List<BEpsilonBufferPageRef>();
                var expectedWeights = new Dictionary<(long Key, string Val), int>();
                long totalBytes = 0;
                long totalRows = 0;
                for (int b = 0; b < pageBatches; b++)
                {
                    var rows = new List<(long, string, int)>(rowsPerBatch);
                    for (int r = 0; r < 96; r++)
                    {
                        rows.Add(((long)(b * 100 + r), $"s{b:D2}_{r:D3}_{pad}", 1));
                    }
                    for (int r = 0; r < 16; r++)
                    {
                        // Shared duplicate keys across batches with mixed +/- weights to verify exact cross-run folding.
                        rows.Add((10_000L + r, $"dup_{r:D2}_{pad}", (b % 3 == 0) ? -1 : 1));
                    }
                    for (int r = 0; r < 16; r++)
                    {
                        // Canceling key pairs across even/odd batches to verify zero-weight tombstones disappear cleanly.
                        rows.Add((20_000L + (b / 2) * 16 + r, $"cancel_{r:D2}_{pad}", (b & 1) == 0 ? 1 : -1));
                    }
                    foreach (var row in rows)
                    {
                        var key = (row.Item1, row.Item2);
                        expectedWeights[key] = expectedWeights.TryGetValue(key, out int w) ? w + row.Item3 : row.Item3;
                    }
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
                    allPages.AddRange(backing!.Pages);
                    totalBytes += backing.ByteSize;
                    totalRows += backing.RowCount;
                    stage.ReleaseInFlightBytes(backing.ByteSize);
                }

                var expectedRows = expectedWeights
                    .Where(kv => kv.Value != 0)
                    .Select(kv => (kv.Key.Key, kv.Key.Val, kv.Value))
                    .OrderBy(x => x.Key)
                    .ThenBy(x => x.Val, StringComparer.Ordinal)
                    .ToList();

                Assert.True(allPages.Count > BEpsilonTreeStage.MaxMergeRamPages + 2, $"Expected >34 L2 pages, got {allPages.Count}.");
                var l2Item = new BEpsilonInternalWorkItem(allPages, totalRows, totalBytes, heightAboveLeaves: 2);
                stage.BucketsForTests.EnqueueDirectItem(l2Item, isFinalWatermarkFlush: false);

                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = stage.RunContinuousElevatorProducerAsync(ch.Writer, env.Allocator, CancellationToken.None);
                stage.MarkDrainingToWatermark();

                var actualRows = new List<(long Key, string Val, int Weight)>(expectedRows.Count);
                var dvKey = new DataValueContainer();
                var dvVal = new DataValueContainer();
                var drainTask = Task.Run(async () =>
                {
                    await foreach (var res in ch.Reader.ReadAllAsync())
                    {
                        if (res.Chunk != null)
                        {
                            var cols = res.Chunk.EventBatchData.Columns;
                            for (int i = 0; i < res.Chunk.Count; i++)
                            {
                                cols[0].GetValueAt(i, dvKey, default);
                                cols[1].GetValueAt(i, dvVal, default);
                                actualRows.Add((dvKey.AsLong, dvVal.AsString.ToString(), res.Chunk.Weights[i]));
                            }
                            res.Chunk.Return();
                        }
                        if (res.ReleaseBytes > 0)
                        {
                            stage.ReleaseInFlightBytes(res.ReleaseBytes);
                        }
                    }
                });
                await Task.WhenAll(producer, drainTask).WaitAsync(TimeSpan.FromSeconds(60));

                Assert.Equal(expectedRows, actualRows);
                Assert.Equal(1L, stage.InternalCascadesForTests);
                if (mergeBudgetMiB == 1)
                {
                    Assert.True(stage.Pass1CompactionCountForTests >= 2,
                        $"Expected full Pass-1 for both source L2 and oversized child L1; actual: {stage.Pass1CompactionCountForTests}.");
                    Assert.Equal(0L, stage.HybridPass1CompactionCountForTests);
                }
                else
                {
                    // Source L2 uses Run-Aware Hybrid Partial Pass-1, while the coalesced child L1 preserves multi-page
                    // sorted runs from L2 cascade chunks and streams directly in a single pass with zero redundant Pass-1 I/O.
                    Assert.True(stage.HybridPass1CompactionCountForTests >= 1,
                        $"Expected Run-Aware Hybrid Partial Pass-1 for source L2; actual: {stage.HybridPass1CompactionCountForTests}.");
                    Assert.True(stage.RunAwareStreamingMergeCountForTests >= 1,
                        $"Expected Run-Aware Single-Pass Streaming Merge for coalesced child L1; actual: {stage.RunAwareStreamingMergeCountForTests}.");
                    Assert.True(budgetClient.PeakMergeMemoryInUseBytes > 0,
                        "Expected non-zero merge-memory lease during Hybrid Partial Pass-1.");
                }
                Assert.True(budgetClient.PeakMergeMemoryInUseBytes <= budgetClient.MergeMemoryBudgetBytes);
                Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
                stage.ResetForNextWatermark();
            }

            Assert.Equal(0L, budgetClient.MergeMemoryInUseBytes);
            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Stage1_ContinuePathFallback_BreaksAdjacencyAcrossSiblingParents(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, $"cont_adj_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("ca"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 100, 101, 102 },
                [100] = new() { 1000 },
                [101] = new() { 2000 },
                [102] = new() { 3000 }
            };
            var depths = new Dictionary<long, int> { [1] = 3, [100] = 2, [101] = 2, [102] = 2 };
            int routeCount = 2;
            var router = new SyntheticMultiLevelRouter(
                depth: 3,
                rootId: 1,
                children,
                depths,
                (nodeId, rowIdx) => nodeId == 1 ? (rowIdx % routeCount) : 0)
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "ca",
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

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteAsync(IReadOnlyList<(long, string, int)> rows)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        return await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    var missing = new List<long>();
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                    Assert.Empty(missing);
                    return plan;
                }

                // Flush 1: commit L2 100 -> 1000 and L2 101 -> 2000 (b1000 gets sentinel 2000).
                var plan1 = await RouteAsync(new[] { (0L, "a", 1), (1L, "b", 1) });
                stage.BucketsForTests.CommitSpilledPages(
                    plan1.SpillWork!,
                    plan1.SpillWork!.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(900 + idx, 0, 1 * mb, 1) }).ToArray(),
                    new long[plan1.SpillWork!.Count],
                    Enumerable.Repeat(1 * mb, plan1.SpillWork!.Count).ToArray(),
                    false);
                if (plan1.RawBatches != null)
                {
                    for (int i = 0; i < plan1.RawBatches.Count; i++) plan1.RawBatches[i].Dispose();
                }

                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b1000 = map[1000L];
                Assert.Equal(2000L, b1000.RightSentinelChildId);

                // Make L2 101 have empty children (childCount == 0 -> triggers continue-path fallback in Stage 1) while routing 100, 101, 102.
                children[101] = new();
                routeCount = 3;
                var plan2 = await RouteAsync(new[] { (0L, "c", 1), (1L, "d", 1), (2L, "e", 1) });
                try
                {
                    // Because 101 fell back instead of routing children, 102 has a level-order gap from 100 and must NOT receive b1000 as adjacent predecessor.
                    Assert.NotSame(b1000, map[3000L]);
                    Assert.Equal(2000L, b1000.RightSentinelChildId);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(plan2.PendingSpillBytes, plan2.SpillWork);
                    if (plan2.RawBatches != null)
                    {
                        for (int i = 0; i < plan2.RawBatches.Count; i++) plan2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(null);
                    stage.ResetForNextWatermark();
                }
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void RemoveBoundedBucket_ClearsItsLiveSentinelEntry()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (100L, "v1", 1), (200L, "v2", 1) }, _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 128);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var sentinels = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_sentinelToBucket", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;

                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L, 20L }, 1, 1, order);
                var owner = map[10L];
                var work = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, work, out _);
                buckets.CommitSpilledPages(work, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 64, 1) } }, new long[1], new long[] { 64 }, false);
                Assert.Same(owner, sentinels[20L]);

                typeof(BEpsilonSiblingBuckets).GetMethod("RemoveBucketLocked", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .Invoke(buckets, new object[] { owner });
                Assert.False(sentinels.ContainsKey(20L));
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void RightEdgeSplit_After512HistoricalIds_WithTwoLiveLeaves_StillAbsorbs()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (100L, "tail", 1) }, _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;

                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 1000L, -1L, 0, 1) }, new() { 1000L }, 1, 1, order, isRightmostParent: true);
                var initial = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, initial, out _);
                buckets.CommitSpilledPages(initial, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 64, 1) } }, new long[1], new long[] { 64 }, false,
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(100) } }, new IDataValue[]?[] { new IDataValue[] { new Int64Value(100) } });
                var historicalOwner = map[1000L];

                for (int i = 1; i <= 511; i++)
                {
                    long splitChild = 1000L + i;
                    order.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, splitChild, 1000L, 0, 1) }, new() { 1000L, splitChild }, 1, 1, order, isRightmostParent: true);
                    Assert.Same(historicalOwner, map[splitChild]);
                    buckets.DiscardUnspilledMemSlices();
                }

                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 1512L, 1000L, 0, 1) }, new() { 1000L, 1512L }, 1, 1, order, isRightmostParent: true);
                Assert.Same(historicalOwner, map[1512L]);
                Assert.Equal(2, historicalOwner.MemberChildIds.Count);
                Assert.Equal(2, map.Count);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void ParentSplit_LeadingInteriorSplitBeforeMappedOwnerMember_AbsorbsWithoutLeftParentRouted()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "v", 1), (2L, "v", 1), (3L, "v", 1), (100L, "v", 1), (200L, "v", 1), (300L, "v", 1), (150L, "v", 1) }, _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 7 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 7) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;

                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices,
                    new() { (0, 20L, -1L, 0, 1), (0, 21L, 20L, 1, 1), (0, 23L, 21L, 2, 1), (0, 30L, 23L, 3, 1), (0, 40L, 30L, 4, 1), (0, 50L, 40L, 5, 1) },
                    new() { 20L, 21L, 23L, 30L, 40L, 50L }, 1, 3, order, isRightmostParent: true);
                var initial = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, initial, out _);
                Assert.Equal(2, initial.Count);
                buckets.CommitSpilledPages(initial,
                    new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 192, 3) }, new List<BEpsilonBufferPageRef> { new(2, 0, 192, 3) } },
                    new long[2], new long[] { 192, 192 }, false,
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(1) }, new IDataValue[] { new Int64Value(100) } },
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(3) }, new IDataValue[] { new Int64Value(300) } });
                var historicalOwner = map[30L];
                Assert.Same(historicalOwner, map[40L]);
                Assert.Same(historicalOwner, map[50L]);

                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 35L, -1L, 6, 1) }, new() { 35L, 40L, 50L }, 2, 1, order, isRightmostParent: true);
                Assert.Same(historicalOwner, map[35L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void DeletedSentinel_AtNonRightmostParentTail_DoesNotAbsorbUntouchedAdjacentParent()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (100L, "v", 1), (200L, "v", 1), (300L, "v", 1) }, _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 192);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 3) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;

                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L, 20L }, 1, 1, order);
                var owner = map[10L];
                var work = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, work, out _);
                buckets.CommitSpilledPages(work, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 64, 1) } }, new long[1], new long[] { 64 }, false);
                Assert.Equal(20L, owner.RightSentinelChildId);
                Assert.False(owner.RightSentinelIsCrossParent);

                // Leaf 20 is deleted; untouched adjacent P1=[30,40] must not be absorbed into B10.
                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, order);
                var pending = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices,
                    new() { (0, 30L, -1L, 1, 1), (0, 40L, 30L, 2, 1) }, new() { 30L, 40L },
                    2, 1, 12L * mb, pending, out long pendingBytes,
                    isRightmostParent: true, prevAdjacentRightmostBucketId: owner.BucketId);
                try
                {
                    Assert.NotSame(owner, map[30L]);
                    Assert.NotSame(owner, map[40L]);
                }
                finally
                {
                    buckets.RollbackPendingSpillBytes(pendingBytes, pending);
                }
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void ParentSplitInsideBucket_TailSplitChildAbsorbsIntoSpanningBucket()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)i, $"v{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;

                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 12L, 10L, 1, 1), (0, 30L, 12L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 12L, 30L, 40L }, 1, 2, order);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(
                    spill,
                    spill.Select((_, i) => new List<BEpsilonBufferPageRef> { new(900 + i, 0, mb, 2) }).ToArray(),
                    new long[spill.Count],
                    Enumerable.Repeat(mb, spill.Count).ToArray(),
                    false);
                var g = map[10L];
                Assert.Same(g, map[12L]);
                Assert.Equal(30L, g.RightSentinelChildId);

                // Leaf 10 splits into [10,11] and P splits into P1=[10,11], P2=[12,30,40].
                order.Clear();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 11L, 10L, 4, 1) },
                    new() { 10L, 11L }, 1, 1, order);
                Assert.Same(g, map[11L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SpanningBucketAfterParentSplit_LeftPartRightEdgeSplitStillAbsorbs()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 8).Select(i => ((long)i, $"s{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 8L * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 8) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;

                var ord1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 1, ord1, isRightmostParent: true);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord1, spill, out _);
                buckets.CommitSpilledPages(
                    spill,
                    spill.Select((_, i) => new List<BEpsilonBufferPageRef> { new(10 + i, 0, mb, 1) }).ToArray(),
                    new long[spill.Count],
                    Enumerable.Repeat(mb, spill.Count).ToArray(),
                    false);
                var b20 = map[20L];
                Assert.Equal(30L, b20.RightSentinelChildId);

                var ord2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 21L, 20L, 4, 1) }, new() { 21L, 30L, 40L }, 2, 1, ord2, isRightmostParent: true);
                Assert.Same(b20, map[21L]);
                buckets.DiscardUnspilledMemSlices();

                var ord3 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 25L, 20L, 5, 1) }, new() { 10L, 20L, 25L }, 1, 1, ord3, isRightmostParent: false);
                Assert.Same(b20, map[25L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void DeletedRightmostMemberLeaf_DoesNotFreezeStaleSelfSentinelOrParentEdge()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 8).Select(i => ((long)i, $"r{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 8 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 8) };

                // Variant 1: deleted RightmostMemberChildId (20) must not freeze self-sentinel 30 when 30 joins b10.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var map1 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 2, ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(100 + i, 0, mb, 2) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);
                var b10 = map1[10L];
                var b30 = map1[30L];
                typeof(BEpsilonSiblingBuckets).GetMethod("RemoveBucketLocked", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .Invoke(b1, new object[] { b30 });

                // Leaf 20 deleted; 30 normal-fills into b10 at groupSize=2 while 40,50 stay outside so 40 becomes b10's new sentinel.
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 30L, 10L, 4, 1) }, new() { 10L, 30L, 40L, 50L }, 1, 2, ord);
                Assert.Same(b10, map1[30L]);
                Assert.Equal(40L, b10.RightSentinelChildId);
                b1.DiscardUnspilledMemSlices();

                // 30 splits into [30,31]: 31 must absorb into b10.
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 31L, 30L, 5, 1) }, new() { 10L, 30L, 31L, 40L, 50L }, 1, 1, ord);
                Assert.Same(b10, map1[31L]);
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // Variant 2: non-rightmost P1=[10,20] (B has -3); leaf 20 deleted and P1 merges with P2=[50,60].
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var map2 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new() { 10L, 20L }, 1, 2, ord, isRightmostParent: false);
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 50L, -1L, 2, 1), (0, 60L, 50L, 3, 1) }, new() { 50L, 60L }, 2, 2, ord, isRightmostParent: false);
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(200 + i, 0, mb, 2) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);
                var bucketB = map2[10L];
                var bucketE = map2[50L];
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelParentEdge, bucketB.RightSentinelChildId);

                // Leaf 20 deleted and P1 merges with P2 -> [10,50,60]; sentinel must update to 50 so draining E does not absorb 50,60.
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 4, 1) }, new() { 10L, 50L, 60L }, 1, 1, ord, isRightmostParent: false);
                Assert.Equal(50L, bucketB.RightSentinelChildId);
                b2.DiscardUnspilledMemSlices();
                typeof(BEpsilonSiblingBuckets).GetMethod("RemoveBucketLocked", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .Invoke(b2, new object[] { bucketE });

                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 50L, 10L, 5, 1), (0, 60L, 50L, 6, 1) }, new() { 10L, 50L, 60L }, 1, 1, ord, isRightmostParent: false);
                Assert.NotSame(bucketB, map2[50L]);
                Assert.NotSame(bucketB, map2[60L]);
                b2.DiscardUnspilledMemSlices();
                b2.FreeAllPages(null);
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
        public async Task ParentEdgeSentinel_NewMiddleParentOnly_EndToEndStage1_AbsorbsHistoricalRightEdgeSplit(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, $"mid_parent_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("mp"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 100, 300 },
                [100] = new() { 10, 20 },
                [300] = new() { 30, 40 }
            };
            var depths = new Dictionary<long, int> { [1] = 3, [100] = 2, [300] = 2 };
            int targetRootChildIdx = 0;
            int targetLeafChildIdx = 1;
            var router = new SyntheticMultiLevelRouter(
                depth: 3,
                rootId: 1,
                children,
                depths,
                (nodeId, _) => nodeId == 1 ? targetRootChildIdx : targetLeafChildIdx)
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "mp",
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

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteAsync(IReadOnlyList<(long, string, int)> rows)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        return await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    var missing = new List<long>();
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                    Assert.Empty(missing);
                    return plan;
                }

                // Flush 1: route only non-rightmost P100=[10,20] (child 20); P300 gets 0 rows.
                var plan1 = await RouteAsync(new[] { (20L, "a", 1) });
                stage.BucketsForTests.CommitSpilledPages(
                    plan1.SpillWork!,
                    plan1.SpillWork!.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(800 + idx, 0, mb, 1) }).ToArray(),
                    new long[plan1.SpillWork!.Count],
                    Enumerable.Repeat(mb, plan1.SpillWork!.Count).ToArray(),
                    false);
                if (plan1.RawBatches != null)
                {
                    for (int i = 0; i < plan1.RawBatches.Count; i++) plan1.RawBatches[i].Dispose();
                }

                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b20 = map[20L];
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelParentEdge, b20.RightSentinelChildId);

                // Leaf 20 splits into [20,21] and P100 splits creating middle parent P200=[21]; Root=[100,200,300].
                // Flush 2 routes ONLY middle parent P200 (P100 and P300 receive 0 rows).
                children[1] = new() { 100, 200, 300 };
                children[200] = new() { 21 };
                depths[200] = 2;
                targetRootChildIdx = 1;
                targetLeafChildIdx = 0;

                var plan2 = await RouteAsync(new[] { (21L, "b", 1) });
                try
                {
                    Assert.Same(b20, map[21L]);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(plan2.PendingSpillBytes, plan2.SpillWork);
                    if (plan2.RawBatches != null)
                    {
                        for (int i = 0; i < plan2.RawBatches.Count; i++) plan2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(null);
                    stage.ResetForNextWatermark();
                }
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task FreshIdleGate_RealTimerExpiry_WakesAsyncDrainerWithoutTestHook(bool useOuterPreserved)
        {
            const long mb = 1024L * 1024L;
            long windowTicks = Math.Max(1L, Stopwatch.Frequency / 50L);
            long nowTicks = 10_000L;
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * mb, globalMaxBufferedBytes: 16 * mb, bufferPageTargetBytes: 240 * 1024)
            {
                FreshIdleWindowTicks = windowTicks,
                TimestampProviderForTests = () => Volatile.Read(ref nowTicks)
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // 1. Freeze logical clock until take is parked on the real WaitAsync timer (no DelayAsyncForTests hook), then advance.
                CommitSingleBucket(buckets, slices, 10L, 1L, 1, 1, 3 * mb, 500);
                var pendingTake = (useOuterPreserved
                    ? buckets.TakeNextBucketOuterPreservedAsync(null, CancellationToken.None)
                    : buckets.TakeNextBucketAsync(CancellationToken.None)).AsTask();
                Assert.False(pendingTake.IsCompleted, "Drainer should park on the real fresh-idle timer while clock is frozen.");
                Volatile.Write(ref nowTicks, 10_000L + windowTicks);

                var stolen = await pendingTake.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(stolen);
                Assert.Equal(3 * mb, stolen!.ByteSize);
                Assert.False(buckets.IsOuterProducerParkedIdle);
                buckets.ReleaseInFlightBytes(stolen.ByteSize, stolen);

                // 2. Cancellation while parked on the real WaitAsync timer must observe OperationCanceledException immediately.
                buckets.FreshIdleWindowTicks = Stopwatch.Frequency * 10L;
                Volatile.Write(ref nowTicks, 20_000L);
                CommitSingleBucket(buckets, slices, 20L, 1L, 1, 1, 3 * mb, 500);
                using var cts = new CancellationTokenSource();
                var cancelTake = (useOuterPreserved
                    ? buckets.TakeNextBucketOuterPreservedAsync(null, cts.Token)
                    : buckets.TakeNextBucketAsync(cts.Token)).AsTask();
                Assert.False(cancelTake.IsCompleted, "Drainer should stay parked until cancelled.");
                var cancelSignal = Task.Run(() => cts.Cancel());
                try
                {
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => cancelTake.WaitAsync(TimeSpan.FromSeconds(5)));
                }
                finally
                {
                    buckets.MarkDrainingToWatermark();
                    await cancelSignal.WaitAsync(TimeSpan.FromSeconds(5));
                }
            }
            finally
            {
                buckets.MarkDrainingToWatermark();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void ParentEdgeSentinel_BoundaryGuards_NegativeMultiSplitCascadeAndDisplacedUnbounded()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var boundaryField = typeof(BEpsilonSiblingBuckets).GetField("_sentinelBoundaryToBucket", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 10).Select(i => ((long)i, $"b{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 10 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 10) };

                // 1. Pre-existing right sibling P2 in [1,2,3] is NOT absorbed; upgrading P2 sets exact child sentinel 30.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m1 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b1)!;
                var bnd1 = (Dictionary<long, BEpsilonBucket>)boundaryField.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 20L, 10L, 0, 1) }, new() { 10L, 20L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 0);
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                var owner1 = m1[20L];
                Assert.Same(owner1, bnd1[2L]);

                // Routing pre-existing right sibling P2 must NOT absorb P2 and must upgrade sentinel to child 30 while preserving boundary 2.
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 1, 1) }, new() { 30L, 40L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 1);
                Assert.NotSame(owner1, m1[30L]);
                Assert.Equal(30L, owner1.RightSentinelChildId);
                Assert.True(owner1.RightSentinelIsCrossParent);
                Assert.Same(owner1, bnd1[2L]);
                b1.DiscardUnspilledMemSlices();

                // Even after P2 was routed, if P1 splits creating middle parent P15=[21] before P2 and ONLY P15 is routed (via cascade too), 21 still absorbs into owner1.
                var cascadeMidPending = new List<BEpsilonSpillWorkItem>();
                b1.PrepareChildSpillWorkForCascade(slices, new() { (0, 21L, -1L, 2, 1) }, new() { 21L }, 15, 1, 12L * mb, cascadeMidPending, out long cmBytes,
                    isRightmostParent: false, prevAdjacentRightmostBucketId: 0, rightBoundaryNodeId: 2,
                    parentLevelOrder: new List<long> { 1, 15, 2, 3 }, parentLevelOrderIndex: 1);
                try
                {
                    Assert.Same(owner1, m1[21L]);
                }
                finally
                {
                    b1.RollbackPendingSpillBytes(cmBytes, cascadeMidPending);
                    b1.FreeAllPages(null);
                }

                // 2. Unrelated left sibling P0 in [0,1,3] is NOT absorbed; P1 re-routed alone after split preserves boundary 3;
                //    multi-split [1, mid1(11), mid2(12), 3] routing mid1 alone DOES absorb; RemoveBucketLocked clears boundary.
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2)!;
                var bnd2 = (Dictionary<long, BEpsilonBucket>)boundaryField.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 20L, 10L, 0, 1) }, new() { 10L, 20L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 0, 1, 3 }, parentLevelOrderIndex: 1);
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(2, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                var owner2 = m2[20L];

                // Unrelated left sibling P0 must NOT absorb into owner2.
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 5L, -1L, 1, 1) }, new() { 5L }, 0, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 1, parentLevelOrder: new List<long> { 0, 1, 3 }, parentLevelOrderIndex: 0);
                Assert.NotSame(owner2, m2[5L]);
                b2.DiscardUnspilledMemSlices();

                // P1 splits twice into [1, 11, 12, 3]. Re-routing P1 alone first must keep historical boundary 3 (not narrow to 11).
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 20L, 10L, 2, 1) }, new() { 10L, 20L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 11, parentLevelOrder: new List<long> { 0, 1, 11, 12, 3 }, parentLevelOrderIndex: 1);
                Assert.Equal(3L, owner2.RightSentinelBoundaryNodeId);
                b2.DiscardUnspilledMemSlices();

                // Routing only middle parent 11 (two hops left of boundary 3) absorbs into owner2 via multi-split check.
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 21L, -1L, 3, 1) }, new() { 21L }, 11, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 12, parentLevelOrder: new List<long> { 0, 1, 11, 12, 3 }, parentLevelOrderIndex: 2);
                Assert.Same(owner2, m2[21L]);
                b2.DiscardUnspilledMemSlices();

                // Removing owner2 clears _sentinelBoundaryToBucket.
                typeof(BEpsilonSiblingBuckets).GetMethod("RemoveBucketLocked", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .Invoke(b2, new object[] { owner2 });
                Assert.Empty(bnd2);
                b2.FreeAllPages(null);

                // 3. Moved in-parent sentinel (Split A): P0=[10,20,30] splits to P0=[10], P1=[11,20,30]; routing P0 then P1 still absorbs 11 via Branch 1.
                var b3 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m3 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b3)!;
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L, 20L, 30L }, 1, 1, ord, isRightmostParent: true);
                sp.Clear();
                b3.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b3.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(3, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                var b10 = m3[10L];
                Assert.Equal(20L, b10.RightSentinelChildId);

                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 1, 1) }, new() { 10L }, 1, 1, ord, isRightmostParent: false);
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 11L, -1L, 2, 1) }, new() { 11L, 20L, 30L }, 2, 1, ord,
                    isRightmostParent: true, prevAdjacentRightmostBucketId: b10.BucketId);
                Assert.Same(b10, m3[11L]);
                b3.DiscardUnspilledMemSlices();
                b3.FreeAllPages(null);

                // 4. Same-parent deleted leftmost member does NOT falsely absorb leading unmapped children, while cascade cross-parent interior split DOES absorb.
                var b4 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m4 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b4)!;
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 0, 1), (0, 40L, 30L, 1, 1) }, new() { 10L, 20L, 30L, 40L }, 1, 2, ord, isRightmostParent: true);
                sp.Clear();
                b4.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b4.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(4, 0, mb, 2) } }, new long[1], new[] { mb }, false);
                var bRight = m4[30L];
                Assert.Same(bRight, m4[40L]);

                // Leaf 30 deleted in SAME parent 1 -> [10,20,40]; 10,20 must NOT falsely absorb into bRight.
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 2, 1), (0, 20L, 10L, 3, 1) }, new() { 10L, 20L, 40L }, 1, 1, ord, isRightmostParent: true);
                Assert.NotSame(bRight, m4[10L]);
                Assert.NotSame(bRight, m4[20L]);
                b4.DiscardUnspilledMemSlices();
                b4.FreeAllPages(null);

                // Cascade variant of A2-2: cross-parent leading interior split absorbs via PrepareChildSpillWorkForCascade.
                var b5 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m5 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b5)!;
                ord.Clear();
                b5.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 0, 1), (0, 40L, 30L, 1, 1), (0, 50L, 40L, 2, 1) }, new() { 30L, 40L, 50L }, 1, 3, ord, isRightmostParent: true);
                sp.Clear();
                b5.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b5.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(5, 0, mb, 3) } }, new long[1], new[] { mb }, false);
                var histCascade = m5[30L];
                var cPending = new List<BEpsilonSpillWorkItem>();
                b5.PrepareChildSpillWorkForCascade(slices, new() { (0, 35L, -1L, 3, 1) }, new() { 35L, 40L, 50L }, 2, 1, 12L * mb, cPending, out long cBytes, isRightmostParent: true);
                try
                {
                    Assert.Same(histCascade, m5[35L]);
                }
                finally
                {
                    b5.RollbackPendingSpillBytes(cBytes, cPending);
                    b5.FreeAllPages(null);
                }

                // 5. F45: displaced _unboundedRightmostBucket transitions to RightSentinelParentEdge instead of RightSentinelNone.
                var b6 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m6 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b6)!;
                ord.Clear();
                b6.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord, isRightmostParent: true);
                var oldUnbounded = m6[10L];
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelUnbounded, oldUnbounded.RightSentinelChildId);
                // Another parent becomes rightmost while oldUnbounded has no pages yet (so Branch 3 does not absorb).
                ord.Clear();
                b6.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 1, 1) }, new() { 20L }, 2, 1, ord, isRightmostParent: true);
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelUnbounded, m6[20L].RightSentinelChildId);
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelParentEdge, oldUnbounded.RightSentinelChildId);
                b6.DiscardUnspilledMemSlices();
                b6.FreeAllPages(null);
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
        public async Task ParentEdgeSentinel_Depth4L3Split_NewMiddleSubtreeOnly_AbsorbsHistoricalRightEdgeSplit(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, $"mid_d4_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("md4"), 256 * mb);
            // Depth 4: Root(1) -> [L3_1000, L3_3000]; L3_1000 -> [P100, P101]; P101 -> [10, 20].
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 1000, 3000 },
                [1000] = new() { 100, 101 },
                [3000] = new() { 300, 301 },
                [100] = new() { 1, 2 },
                [101] = new() { 10, 20 },
                [300] = new() { 30, 40 },
                [301] = new() { 50, 60 }
            };
            var depths = new Dictionary<long, int>
            {
                [1] = 4, [1000] = 3, [3000] = 3,
                [100] = 2, [101] = 2, [300] = 2, [301] = 2
            };
            int rootIdx = 0;
            int l3Idx = 1;
            int l2Idx = 1;
            var router = new SyntheticMultiLevelRouter(
                depth: 4,
                rootId: 1,
                children,
                depths,
                (nodeId, _) => nodeId == 1 ? rootIdx : (depths[nodeId] == 3 ? l3Idx : l2Idx))
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient,
                env.Allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "md4",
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

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteAsync(IReadOnlyList<(long, string, int)> rows)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        return await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    var missing = new List<long>();
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                    Assert.Empty(missing);
                    return plan;
                }

                // Flush 1: route only leaf 20 under P101 (rightmost child of non-rightmost L3_1000); inherited right boundary = L3_3000.
                var plan1 = await RouteAsync(new[] { (20L, "a", 1) });
                stage.BucketsForTests.CommitSpilledPages(
                    plan1.SpillWork!,
                    plan1.SpillWork!.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(850 + idx, 0, mb, 1) }).ToArray(),
                    new long[plan1.SpillWork!.Count],
                    Enumerable.Repeat(mb, plan1.SpillWork!.Count).ToArray(),
                    false);
                if (plan1.RawBatches != null)
                {
                    for (int i = 0; i < plan1.RawBatches.Count; i++) plan1.RawBatches[i].Dispose();
                }

                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b20 = map[20L];
                Assert.Equal(3000L, b20.RightSentinelBoundaryNodeId);

                // Leaf 20 splits into [20,21], P101 splits creating P200=[21], and L3_1000 splits creating L3_2000=[P200];
                // Root=[1000, 2000, 3000]. Flush 2 routes ONLY leaf 21 under L3_2000 -> P200.
                children[1] = new() { 1000, 2000, 3000 };
                children[2000] = new() { 200 };
                children[200] = new() { 21 };
                depths[2000] = 3;
                depths[200] = 2;
                rootIdx = 1;
                l3Idx = 0;
                l2Idx = 0;

                var plan2 = await RouteAsync(new[] { (21L, "b", 1) });
                try
                {
                    Assert.Same(b20, map[21L]);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(plan2.PendingSpillBytes, plan2.SpillWork);
                    if (plan2.RawBatches != null)
                    {
                        for (int i = 0; i < plan2.RawBatches.Count; i++) plan2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(null);
                    stage.ResetForNextWatermark();
                }
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task DepthGrowth_HistoricalBoundaryBelowUnroutedAncestor_AbsorbsMiddleParentOnly(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            using var env = await TrackedStageEnv.CreateAsync(_directory, $"growth_boundary_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("gb"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 100, 300, 350 },
                [100] = new() { 10, 15, 20 },
                [300] = new() { 30, 40 },
                [350] = new() { 50, 60 }
            };
            var depths = new Dictionary<long, int> { [1] = 3, [100] = 2, [300] = 2, [350] = 2 };
            var router = new SyntheticMultiLevelRouter(3, 1, children, depths, (nodeId, _) => nodeId == 1 ? 0 : 2)
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();
            await using (var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "gb", false, false,
                4 * mb, 4 * mb, 0, 240 * 1024, scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteAsync()
                {
                    var wb = CreateIntStringBatch(new[] { (20L, "same historical key", 1) }, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        return await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    var missing = new List<long>();
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                    Assert.Empty(missing);
                    return plan;
                }

                var plan1 = await RouteAsync();
                stage.BucketsForTests.CommitSpilledPages(
                    plan1.SpillWork!,
                    plan1.SpillWork!.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(980 + idx, 0, mb, 1) }).ToArray(),
                    new long[plan1.SpillWork!.Count],
                    Enumerable.Repeat(mb, plan1.SpillWork!.Count).ToArray(), false);
                if (plan1.RawBatches != null)
                {
                    for (int i = 0; i < plan1.RawBatches.Count; i++) plan1.RawBatches[i].Dispose();
                }
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stage.BucketsForTests)!;
                var owner = map[20L];
                Assert.Equal(300L, owner.RightSentinelBoundaryNodeId);

                // Root growth preserves old root 1 as left internal node and moves P300 under new right L3 node 3000.
                children[4000] = new() { 1, 3000 };
                children[1] = new() { 100, 200 };
                children[3000] = new() { 300, 350 };
                children[200] = new() { 21, 22 };
                depths[4000] = 4;
                depths[1] = 3;
                depths[3000] = 3;
                depths[200] = 2;
                var grownRouter = new SyntheticMultiLevelRouter(4, 4000, children, depths, (nodeId, _) => nodeId == 1 ? 1 : 0)
                {
                    ForceCacheMissOnRoot = useAsyncRoutePath
                };
                stage.SetKeyRouter(grownRouter);
                stage.SetUpperLevelCascadeGuard(upperLock, grownRouter);

                var plan2 = await RouteAsync();
                try
                {
                    Assert.Same(owner, map[21L]);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(plan2.PendingSpillBytes, plan2.SpillWork);
                    if (plan2.RawBatches != null)
                    {
                        for (int i = 0; i < plan2.RawBatches.Count; i++) plan2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(null);
                    stage.ResetForNextWatermark();
                }
            }
            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void SpanningBucket_SplitMergeChurn_KeepsHistoricalMembershipBounded()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (100L, "a", 1), (200L, "b", 1) }, _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 128);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices,
                    new() { (0, 1000L, 500L, 0, 1), (0, 2000L, 1000L, 1, 1) },
                    new() { 500L, 1000L, 2000L, 3000L, 4000L, 5000L }, 1, 3, order, isRightmostParent: true);
                var owner = map[1000L];
                Assert.Same(owner, map[2000L]);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(spill, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 128, 2) } }, new long[1], new long[] { 128 }, false);

                for (int i = 1; i <= 600; i++)
                {
                    order.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, 1000L, 500L, 0, 1) },
                        new() { 500L, 1000L }, 1, 1, order, isRightmostParent: false, rightBoundaryNodeId: 2);
                    buckets.DiscardUnspilledMemSlices();

                    long splitChild = 10000L + i;
                    order.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, splitChild, 2000L, 1, 1) },
                        new() { 2000L, splitChild, 3000L, 4000L, 5000L }, 2, 1, order, isRightmostParent: true);
                    Assert.Same(owner, map[splitChild]);
                    buckets.DiscardUnspilledMemSlices();
                }

                Assert.Equal(4, owner.MemberChildIds.Count);
                Assert.Equal(4, map.Count);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void InternalBorrow_MovesLiveMembersBetweenAdjacentParents_DoesNotPruneOwnership()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 8).Select(i => ((long)i, $"ib{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 8 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 8) };

                // 1. Left borrow (A3-2): live 500,1000 move from rightmost P2 to P1; routing P2 must not prune them.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m1 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices,
                    new() { (0, 1000L, 500L, 0, 1), (0, 2000L, 1000L, 1, 1) },
                    new() { 500L, 1000L, 2000L, 3000L, 4000L, 5000L }, 2, 3, ord, isRightmostParent: true);
                var owner1 = m1[1000L];
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 128, 2) } }, new long[1], new long[] { 128 }, false);

                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 2000L, -1L, 1, 1) }, new() { 2000L, 3000L, 4000L, 5000L }, 2, 1, ord, isRightmostParent: true);
                b1.DiscardUnspilledMemSlices();
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 1000L, 500L, 0, 1) }, new() { 50L, 100L, 250L, 500L, 1000L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                Assert.Same(owner1, m1[1000L]);
                Assert.Same(owner1, m1[500L]);
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // 2. Left borrow (B-N2 left): non-rightmost P2=[21..26] borrows 21,22 to P1.
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices,
                    new() { (0, 21L, -1L, 0, 1), (0, 22L, 21L, 1, 1), (0, 23L, 22L, 2, 1), (0, 24L, 23L, 3, 1), (0, 25L, 24L, 4, 1), (0, 26L, 25L, 5, 1) },
                    new() { 21L, 22L, 23L, 24L, 25L, 26L }, 200, 3, ord);
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(700 + i, 0, mb, 3) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);
                var owner2 = m2[21L];
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 23L, -1L, 6, 1) }, new() { 23L, 24L, 25L, 26L }, 200, 1, ord);
                Assert.True(m2.TryGetValue(21L, out var o21) && ReferenceEquals(o21, owner2));
                Assert.True(m2.TryGetValue(22L, out var o22) && ReferenceEquals(o22, owner2));
                b2.DiscardUnspilledMemSlices();
                b2.FreeAllPages(null);

                // 3. Right borrow (B-N2 right): R=[10..14] (boundary 200) borrows 13,14 to R2.
                var b3 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m3 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b3)!;
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 11L, 10L, 1, 1), (0, 12L, 11L, 2, 1), (0, 13L, 12L, 3, 1), (0, 14L, 13L, 4, 1) },
                    new() { 10L, 11L, 12L, 13L, 14L }, 100, 2, ord, isRightmostParent: false, rightBoundaryNodeId: 200);
                sp.Clear();
                b3.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b3.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(750 + i, 0, mb, 2) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);
                var owner3 = m3[12L];
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 12L, -1L, 5, 1) }, new() { 10L, 11L, 12L }, 100, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200);
                Assert.True(m3.TryGetValue(13L, out var o13) && ReferenceEquals(o13, owner3));
                Assert.True(m3.TryGetValue(14L, out var o14) && ReferenceEquals(o14, owner3));
                b3.DiscardUnspilledMemSlices();
                b3.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void DeletedOrMovedInParentSentinel_ThenSameParentTailSplits_StillAbsorbsHistoricalRange()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 8).Select(i => ((long)(50 + i * 50), $"s{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 8 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 8) };

                // 1. Deleted in-parent sentinel (A3-3): P1=[10,20,30,40] -> 30,40 merge into 20 -> 20 splits to [20,21].
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
                var m1 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 2, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                var owner1 = m1[20L];
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(900, 0, 128, 2) } }, new long[1], new long[] { 128 }, false);

                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 2, 1) }, new() { 10L, 20L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                b1.DiscardUnspilledMemSlices();
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 21L, 20L, 3, 1) }, new() { 10L, 20L, 21L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                Assert.Same(owner1, m1[21L]);
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // 2. Moved in-parent sentinel (B-N1): P=[10,20,30,40] splits to [10,20] | [30,40]; P routed alone then 20 splits.
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 1, ord);
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(800 + i, 0, mb, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);
                var owner2 = m2[20L];
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 20L, 10L, 4, 1) }, new() { 10L, 20L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                b2.DiscardUnspilledMemSlices();
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 21L, 20L, 5, 1) }, new() { 10L, 20L, 21L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                Assert.Same(owner2, m2[21L]);
                b2.DiscardUnspilledMemSlices();
                b2.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void DeletedRightmostMemberAndSentinel_UpdatesSentinelAndBlocksFalseAbsorptionPastBoundary()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)((i + 1) * 100), $"d{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };

                // 1. Reviewer C (F43/F57): deleting 20 & 30 from [10,20,30,40] updates sentinel to 40 so split 11 absorbs.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m1 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 2, ord, isRightmostParent: false);
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(300 + i, 0, mb, 2) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);
                var b10 = m1[10L];

                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 4, 1) }, new() { 10L, 40L }, 1, 1, ord, isRightmostParent: false);
                b1.DiscardUnspilledMemSlices();
                Assert.Equal(40L, b10.RightSentinelChildId);

                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 11L, 10L, 5, 1) }, new() { 10L, 11L, 40L }, 1, 1, ord, isRightmostParent: false);
                Assert.Same(b10, m1[11L]);
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // 2. Reviewer A (F25/F43): after deleting 20 & 30 and draining right bucket, untouched 40 must NOT absorb into b10.
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
                var m2 = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 2, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                var hist2 = m2[10L];
                var right2 = m2[40L];
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp,
                    new[] { new List<BEpsilonBufferPageRef> { new(910, 0, 128, 2) }, new List<BEpsilonBufferPageRef> { new(911, 0, 128, 2) } },
                    new long[2], new long[] { 128, 128 }, false);

                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L, 40L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                b2.DiscardUnspilledMemSlices();

                var bufLock = typeof(BEpsilonSiblingBuckets).GetField("_bufLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(b2)!;
                BEpsilonWorkItem drained;
                lock (bufLock)
                {
                    drained = (BEpsilonWorkItem)typeof(BEpsilonSiblingBuckets)
                        .GetMethod("StealBucketPagesLocked", BindingFlags.Instance | BindingFlags.NonPublic)!
                        .Invoke(b2, new object[] { right2, 0L, false })!;
                }
                b2.ReleaseInFlightBytes(drained.ByteSize, drained);
                Assert.False(m2.ContainsKey(40L));

                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 40L, 10L, 3, 1) }, new() { 10L, 40L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                Assert.NotSame(hist2, m2[40L]);
                b2.DiscardUnspilledMemSlices();
                b2.FreeAllPages(null);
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
        public async Task ParentEdgeSentinel_Depth4L3Split_MultiChildMiddleL3_NonLastL2Child_AbsorbsHistoricalRightEdgeSplit(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, $"mid_d4_multi_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("md4m"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 1000, 3000 },
                [1000] = new() { 100, 101 },
                [3000] = new() { 300, 301 },
                [100] = new() { 1, 2 },
                [101] = new() { 10, 20 },
                [300] = new() { 30, 40 },
                [301] = new() { 50, 60 }
            };
            var depths = new Dictionary<long, int>
            {
                [1] = 4, [1000] = 3, [3000] = 3,
                [100] = 2, [101] = 2, [300] = 2, [301] = 2
            };
            int rootIdx = 0;
            int l3Idx = 1;
            int l2Idx = 1;
            var router = new SyntheticMultiLevelRouter(
                depth: 4,
                rootId: 1,
                children,
                depths,
                (nodeId, _) => nodeId == 1 ? rootIdx : (depths[nodeId] == 3 ? l3Idx : l2Idx))
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "md4m", false, false,
                4 * mb, 4 * mb, 0, 240 * 1024, scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteAsync(IReadOnlyList<(long, string, int)> rows)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        return await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    var missing = new List<long>();
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                    Assert.Empty(missing);
                    return plan;
                }

                var plan1 = await RouteAsync(new[] { (20L, "a", 1) });
                stage.BucketsForTests.CommitSpilledPages(
                    plan1.SpillWork!,
                    plan1.SpillWork!.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(860 + idx, 0, mb, 1) }).ToArray(),
                    new long[plan1.SpillWork!.Count],
                    Enumerable.Repeat(mb, plan1.SpillWork!.Count).ToArray(), false);
                if (plan1.RawBatches != null)
                {
                    for (int i = 0; i < plan1.RawBatches.Count; i++) plan1.RawBatches[i].Dispose();
                }

                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b20 = map[20L];
                Assert.Equal(3000L, b20.RightSentinelBoundaryNodeId);

                // Realistic multi-child middle L3_2000=[P200, P201]; split leaf 21 lands in non-last P200.
                children[1] = new() { 1000, 2000, 3000 };
                children[2000] = new() { 200, 201 };
                children[200] = new() { 21 };
                children[201] = new() { 22 };
                depths[2000] = 3;
                depths[200] = 2;
                depths[201] = 2;
                rootIdx = 1;
                l3Idx = 0;
                l2Idx = 0;

                var plan2 = await RouteAsync(new[] { (21L, "b", 1) });
                try
                {
                    Assert.Same(b20, map[21L]);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(plan2.PendingSpillBytes, plan2.SpillWork);
                    if (plan2.RawBatches != null)
                    {
                        for (int i = 0; i < plan2.RawBatches.Count; i++) plan2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(null);
                    stage.ResetForNextWatermark();
                }
            }
            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Depth4_CrossL3AdjacentFlush_AndLeftOfOwnerNegativeGuards(bool useAsyncRoutePath)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, $"d4_adj_neg_{useAsyncRoutePath}");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("d4an"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 1000, 3000 },
                [1000] = new() { 100, 101 },
                [3000] = new() { 300, 301 },
                [100] = new() { 1, 2 },
                [101] = new() { 10, 20 },
                [300] = new() { 30, 40 },
                [301] = new() { 50, 60 }
            };
            var depths = new Dictionary<long, int>
            {
                [1] = 4, [1000] = 3, [3000] = 3,
                [100] = 2, [101] = 2, [300] = 2, [301] = 2
            };
            Func<long, int, int> routeSelector = (nodeId, rowIdx) =>
            {
                if (nodeId == 1) return rowIdx == 0 ? 0 : 1;
                if (nodeId == 1000) return 1;
                if (nodeId == 3000) return 0;
                if (nodeId == 101) return 1;
                return 0;
            };
            var router = new SyntheticMultiLevelRouter(4, 1, children, depths, (n, r) => routeSelector(n, r))
            {
                ForceCacheMissOnRoot = useAsyncRoutePath
            };
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "d4an", false, false,
                4 * mb, 4 * mb, 0, 240 * 1024, scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);

                async Task<BEpsilonTreeStage.RootFlushPlan> RouteAsync(IReadOnlyList<(long, string, int)> rows)
                {
                    var wb = CreateIntStringBatch(rows, env.Allocator);
                    try
                    {
                        stage.AddBatch(wb, 2 * mb);
                    }
                    finally
                    {
                        wb.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (useAsyncRoutePath)
                    {
                        return await stage.RoutePlanAsync(plan, CancellationToken.None);
                    }
                    var missing = new List<long>();
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missing, allowFrontierFallback: false));
                    Assert.Empty(missing);
                    return plan;
                }

                // Flush 1 routes adjacent cross-L3 parents 101 (last of 1000) AND 300 (first of 3000) together.
                var plan1 = await RouteAsync(new[] { (20L, "a", 1), (30L, "b", 1) });
                stage.BucketsForTests.CommitSpilledPages(
                    plan1.SpillWork!,
                    plan1.SpillWork!.Select((_, idx) => new List<BEpsilonBufferPageRef> { new(870 + idx, 0, mb, 1) }).ToArray(),
                    new long[plan1.SpillWork!.Count],
                    Enumerable.Repeat(mb, plan1.SpillWork!.Count).ToArray(), false);
                if (plan1.RawBatches != null)
                {
                    for (int i = 0; i < plan1.RawBatches.Count; i++) plan1.RawBatches[i].Dispose();
                }

                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b20 = map[20L];
                Assert.Equal(30L, b20.RightSentinelChildId);
                Assert.True(b20.RightSentinelIsCrossParent);
                Assert.Equal(3000L, b20.RightSentinelBoundaryNodeId);

                // Negative guard 1: unmapped left sibling P100 in same L3_1000 must NOT absorb into b20 on P101.
                routeSelector = (nodeId, _) => 0;
                var planNeg1 = await RouteAsync(new[] { (1L, "n1", 1) });
                try
                {
                    Assert.NotSame(b20, map[1L]);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(planNeg1.PendingSpillBytes, planNeg1.SpillWork);
                    if (planNeg1.RawBatches != null)
                    {
                        for (int i = 0; i < planNeg1.RawBatches.Count; i++) planNeg1.RawBatches[i].Dispose();
                    }
                }

                // Positive F53: P101 splits within L3_1000 -> [100, 101, 102]; routing ONLY P102 absorbs into b20 via boundary 3000.
                children[1000] = new() { 100, 101, 102 };
                children[102] = new() { 21 };
                depths[102] = 2;
                routeSelector = (nodeId, _) => nodeId == 1000 ? 2 : 0;
                var planPos = await RouteAsync(new[] { (21L, "p1", 1) });
                try
                {
                    Assert.Same(b20, map[21L]);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(planPos.PendingSpillBytes, planPos.SpillWork);
                    if (planPos.RawBatches != null)
                    {
                        for (int i = 0; i < planPos.RawBatches.Count; i++) planPos.RawBatches[i].Dispose();
                    }
                }

                // Negative guard 2: left-side L3 split moves P101 into L3_1500=[1001, 101, 102]; routing unmapped 1001 must NOT absorb into b20.
                children[1] = new() { 1000, 1500, 3000 };
                children[1000] = new() { 100 };
                children[1500] = new() { 1001, 101, 102 };
                children[1001] = new() { 5, 6 };
                depths[1500] = 3;
                depths[1001] = 2;
                routeSelector = (nodeId, _) => nodeId == 1 ? 1 : 0;
                var planNeg2 = await RouteAsync(new[] { (5L, "n2", 1) });
                try
                {
                    Assert.NotSame(b20, map[5L]);
                }
                finally
                {
                    stage.BucketsForTests.RollbackPendingSpillBytes(planNeg2.PendingSpillBytes, planNeg2.SpillWork);
                    if (planNeg2.RawBatches != null)
                    {
                        for (int i = 0; i < planNeg2.RawBatches.Count; i++) planNeg2.RawBatches[i].Dispose();
                    }
                    stage.BucketsForTests.FreeAllPages(null);
                    stage.ResetForNextWatermark();
                }
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void BoundaryGuards_OutOfOrderMiddleParent_ParentMerge_MergeTransfer_AndSurvivingGuards()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var boundaryField = typeof(BEpsilonSiblingBuckets).GetField("_sentinelBoundaryToBucket", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 12).Select(i => ((long)(i + 1), $"g{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 12 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 12) };

                // 1. F59: out-of-order middle parents [1, 2, 3, 4] routing P3 then P2 keeps RightmostParentId == 3 and RightmostMemberChildId == 30.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m1 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 4, parentLevelOrder: new List<long> { 1, 4 }, parentLevelOrderIndex: 0);
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(501, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                var owner1 = m1[10L];

                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 1, 1) }, new() { 30L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 4, parentLevelOrder: new List<long> { 1, 2, 3, 4 }, parentLevelOrderIndex: 2);
                Assert.Same(owner1, m1[30L]);
                Assert.Equal(3L, owner1.RightmostParentId);
                Assert.Equal(30L, owner1.RightmostMemberChildId);
                b1.DiscardUnspilledMemSlices();

                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 2, 1) }, new() { 20L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 2, 3, 4 }, parentLevelOrderIndex: 1);
                Assert.Same(owner1, m1[20L]);
                Assert.Equal(3L, owner1.RightmostParentId);
                Assert.Equal(30L, owner1.RightmostMemberChildId);
                b1.DiscardUnspilledMemSlices();

                // F52 guard: gap marker between segments stops Step 3 left-neighbor walk (assert boundary map stays live and owned by owner1).
                var bnd1 = (Dictionary<long, BEpsilonBucket>)boundaryField.GetValue(b1)!;
                Assert.Same(owner1, bnd1[4L]);
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 88L, -1L, 4, 1) }, new() { 88L }, 11, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 12,
                    parentLevelOrder: new List<long> { 1, BEpsilonTreeStage.LevelOrderGapMarker, 11, 12, 4 }, parentLevelOrderIndex: 2);
                Assert.NotSame(owner1, m1[88L]);
                b1.DiscardUnspilledMemSlices();

                // F52 guard: owner's own parent routed with all-unmapped children must NOT self-absorb via IsEligibleBoundaryOwnerLocked.
                Assert.Same(owner1, bnd1[4L]);
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 99L, -1L, 3, 1) }, new() { 99L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 4, parentLevelOrder: new List<long> { 1, 4 }, parentLevelOrderIndex: 0);
                Assert.NotSame(owner1, m1[99L]);
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // 2. F60: Branch 1b parent-merge deleted-leftmost guard (P2 merges into P1=[1,2,20,30]; P2 absent from parentLevelOrder).
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new() { 10L, 20L, 30L }, 2, 2, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 1);
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(502, 0, mb, 2) } }, new long[1], new[] { mb }, false);
                var mergedOwner = m2[20L];

                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 1L, -1L, 2, 1), (0, 2L, 1L, 3, 1) }, new() { 1L, 2L, 20L, 30L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 3 }, parentLevelOrderIndex: 0);
                Assert.NotSame(mergedOwner, m2[1L]);
                Assert.NotSame(mergedOwner, m2[2L]);
                b2.DiscardUnspilledMemSlices();
                b2.FreeAllPages(null);

                // 3. F61 + F52: bucket merge transfers non-negative curBoundary AND clears stale prevGroup boundary when curBoundary < 0.
                var b3 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m3 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b3)!;
                var bnd3 = (Dictionary<long, BEpsilonBucket>)boundaryField.GetValue(b3)!;
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 99);
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 1, 1) }, new() { 20L }, 2, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 55);
                var prevB = m3[10L];
                var curB = m3[20L];
                Assert.Equal(99L, prevB.RightSentinelBoundaryNodeId);
                Assert.Equal(55L, curB.RightSentinelBoundaryNodeId);
                sp.Clear();
                b3.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b3.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(530 + i, 0, 128, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(128L, sp.Count).ToArray(), false);
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new() { 10L, 20L }, 1, 2, ord, isRightmostParent: false, rightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone);
                Assert.Same(prevB, m3[20L]);
                Assert.Equal(55L, prevB.RightSentinelBoundaryNodeId);
                Assert.Same(prevB, bnd3[55L]);
                Assert.False(bnd3.ContainsKey(99L));
                b3.DiscardUnspilledMemSlices();

                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 2, 1) }, new() { 30L }, 3, 1, ord, isRightmostParent: false, rightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone);
                var curNoBnd = m3[30L];
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelNone, curNoBnd.RightSentinelBoundaryNodeId);
                sp.Clear();
                b3.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b3.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(540 + i, 0, 128, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(128L, sp.Count).ToArray(), false);
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 30L, 20L, 2, 1) }, new() { 10L, 20L, 30L }, 1, 3, ord, isRightmostParent: false, rightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone);
                Assert.Same(prevB, m3[30L]);
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelNone, prevB.RightSentinelBoundaryNodeId);
                Assert.False(bnd3.ContainsKey(55L));
                b3.DiscardUnspilledMemSlices();
                b3.FreeAllPages(null);

                // 4. F52: adjacency boundary set when P1 had no boundary, empty-owner guard, Step 3 nextGroup leftmost update, and cascade pruning.
                var b4 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m4 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b4)!;
                var bnd4 = (Dictionary<long, BEpsilonBucket>)boundaryField.GetValue(b4)!;
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord, isRightmostParent: false);
                var p1Owner = m4[10L];
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelNone, p1Owner.RightSentinelBoundaryNodeId);
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 1, 1) }, new() { 30L }, 2, 1, ord, isRightmostParent: false, prevAdjacentRightmostBucketId: p1Owner.BucketId);
                Assert.Equal(2L, p1Owner.RightSentinelBoundaryNodeId);
                Assert.Same(p1Owner, bnd4[2L]);
                sp.Clear();
                b4.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b4.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(510 + i, 0, mb, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 15L, -1L, 2, 1) }, new() { 15L }, 15, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 15, 2 }, parentLevelOrderIndex: 1);
                Assert.Same(p1Owner, m4[15L]);
                b4.DiscardUnspilledMemSlices();
                b4.FreeAllPages(null);

                // Empty owner (Pages==0 && PendingSpill==0) must NOT absorb via IsEligibleBoundaryOwnerLocked.
                var b4Empty = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m4Empty = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b4Empty)!;
                ord.Clear();
                b4Empty.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord, isRightmostParent: false, rightBoundaryNodeId: 2);
                var emptyOwner = m4Empty[10L];
                ord.Clear();
                b4Empty.AttachRoutedToL1Buckets(slices, new() { (0, 14L, -1L, 2, 1) }, new() { 14L }, 14, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 14, 2 }, parentLevelOrderIndex: 1);
                Assert.NotSame(emptyOwner, m4Empty[14L]);
                b4Empty.DiscardUnspilledMemSlices();
                b4Empty.FreeAllPages(null);

                var b5 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m5 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b5)!;
                ord.Clear();
                b5.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 0, 1), (0, 30L, 20L, 1, 1) }, new() { 20L, 30L }, 1, 2, ord, isRightmostParent: true);
                var nextG = m5[20L];
                Assert.Equal(20L, nextG.LeftmostMemberChildId);
                sp.Clear();
                b5.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b5.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(550, 0, 128, 2) } }, new long[1], new long[] { 128 }, false);
                ord.Clear();
                b5.AttachRoutedToL1Buckets(slices, new() { (0, 5L, -1L, 2, 1) }, new() { 5L, 20L, 30L }, 1, 2, ord, isRightmostParent: true);
                Assert.Same(nextG, m5[5L]);
                Assert.Equal(5L, nextG.LeftmostMemberChildId);
                b5.DiscardUnspilledMemSlices();
                b5.FreeAllPages(null);

                var b6 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m6 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b6)!;
                ord.Clear();
                b6.AttachRoutedToL1Buckets(slices, new() { (0, 100L, -1L, 0, 1) }, new() { 100L }, 1, 1, ord, isRightmostParent: true);
                sp.Clear();
                b6.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b6.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(520, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                var cascadeOwner = m6[100L];
                for (int i = 1; i <= 10; i++)
                {
                    long sc = 100L + i;
                    var cp = new List<BEpsilonSpillWorkItem>();
                    b6.PrepareChildSpillWorkForCascade(slices, new() { (0, sc, 100L, 1, 1) }, new() { 100L, sc }, 1, 1, 12L * mb, cp, out long cpBytes, isRightmostParent: true);
                    Assert.Same(cascadeOwner, m6[sc]);
                    b6.RollbackPendingSpillBytes(cpBytes, cp);
                }
                Assert.Equal(2, cascadeOwner.MemberChildIds.Count);
                Assert.Equal(2, m6.Count);
                b6.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task Stage2Cascade_NewMiddleParentOnly_EndToEnd_AbsorbsHistoricalRightEdgeSplit()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, "stage2_cascade_mid_parent");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("s2mp"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 100, 300 },
                [100] = new() { 10, 20 },
                [300] = new() { 30, 40 }
            };
            var depths = new Dictionary<long, int> { [1] = 3, [100] = 2, [300] = 2 };
            int rootIdx = 0;
            int leafIdx = 1;
            var router = new SyntheticMultiLevelRouter(3, 1, children, depths, (nodeId, _) => nodeId == 1 ? rootIdx : leafIdx);
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "s2mp", false, false,
                4 * mb, 4 * mb, 64 * mb, 240 * 1024, scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);

                // Step 1: Spill real L1 bucket b20 at tail of non-rightmost P100=[10,20] (boundary 300).
                var wb1 = CreateIntStringBatch(new[] { (20L, "hist", 1) }, env.Allocator);
                try { stage.AddBatch(wb1, 2 * mb); } finally { wb1.Return(); }
                var plan1 = stage.DetachLiveBatchesToPlan();
                var missing = new List<long>();
                Assert.True(stage.TryRoutePlanFromCache(ref plan1, CancellationToken.None, missing, allowFrontierFallback: false));
                Assert.Empty(missing);
                await stage.SpillAndCommitPlanAsync(plan1, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);

                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b20 = map[20L];
                Assert.Equal(300L, b20.RightSentinelBoundaryNodeId);

                // Step 2: Spill a real backing page for an L2 work item carrying split key 21.
                var wb2 = CreateIntStringBatch(new[] { (21L, "split", 1) }, env.Allocator);
                try { stage.AddBatch(wb2, 2 * mb); } finally { wb2.Return(); }
                var plan2 = stage.DetachLiveBatchesToPlan();
                plan2.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan2, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                var backing = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(backing);
                var l2Item = new BEpsilonInternalWorkItem(new List<BEpsilonBufferPageRef>(backing!.Pages), backing.RowCount, backing.ByteSize, heightAboveLeaves: 2);
                stage.ReleaseInFlightBytes(backing.ByteSize);

                // Step 3: P100 splits creating middle parent P200=[21]; Root=[100,200,300].
                // Direct-queued l2Item cascades BEFORE L1 buckets drain; absorbing 21 into b20 coalesces both rows into 1 L1 chunk.
                children[1] = new() { 100, 200, 300 };
                children[200] = new() { 21 };
                depths[200] = 2;
                rootIdx = 1;
                leafIdx = 0;

                stage.BucketsForTests.EnqueueDirectItem(l2Item, isFinalWatermarkFlush: false);
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = stage.RunContinuousElevatorProducerAsync(ch.Writer, env.Allocator, CancellationToken.None);
                stage.MarkDrainingToWatermark();

                int emittedRows = 0;
                int emittedChunks = 0;
                var emittedKeys = new List<long>();
                var drainTask = Task.Run(async () =>
                {
                    await foreach (var res in ch.Reader.ReadAllAsync())
                    {
                        if (res.Chunk != null)
                        {
                            emittedChunks++;
                            emittedRows += res.Chunk.Count;
                            for (int r = 0; r < res.Chunk.Count; r++)
                            {
                                emittedKeys.Add(res.Chunk.EventBatchData.Columns[0].GetValueAt(r, default).AsLong);
                            }
                            res.Chunk.Return();
                        }
                        if (res.ReleaseBytes > 0)
                        {
                            stage.ReleaseInFlightBytes(res.ReleaseBytes);
                        }
                    }
                });
                await Task.WhenAll(producer, drainTask).WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(1L, stage.InternalCascadesForTests);
                Assert.Equal(2, emittedRows);
                Assert.Equal(1, emittedChunks);
                Assert.Equal(new long[] { 20L, 21L }, emittedKeys);
                stage.ResetForNextWatermark();
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void ParentSplitMergeChurn_RemovesRetiredTailIndexAliases()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(50 + i * 50), $"r{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 384);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var tails = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_tailBucketByParent", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 40L, 30L, 0, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 4, order, isRightmostParent: true);
                var owner = map[40L];
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(spill, new[] { new List<BEpsilonBufferPageRef> { new(901, 0, 128, 1) } }, new long[1], new long[] { 128 }, false);

                for (int i = 0; i < 600; i++)
                {
                    order.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, 40L, 30L, 0, 1) },
                        new() { 30L, 40L }, 10000L + i, 1, order, isRightmostParent: true);
                    buckets.DiscardUnspilledMemSlices();
                    order.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, 20L, 10L, 1, 1) },
                        new() { 10L, 20L, 30L, 40L }, 1, 1, order, isRightmostParent: true);
                    buckets.DiscardUnspilledMemSlices();
                }
                Assert.Equal(4, owner.MemberChildIds.Count);
                Assert.Single(tails);

                var bufLock = typeof(BEpsilonSiblingBuckets).GetField("_bufLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                BEpsilonWorkItem item;
                lock (bufLock)
                {
                    item = (BEpsilonWorkItem)typeof(BEpsilonSiblingBuckets)
                        .GetMethod("StealBucketPagesLocked", BindingFlags.Instance | BindingFlags.NonPublic)!
                        .Invoke(buckets, new object[] { owner, 0L, false })!;
                }
                buckets.ReleaseInFlightBytes(item.ByteSize, item);
                Assert.Empty(map);
                Assert.Empty(tails);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SentinelDisappearsAndTailSplitsBetweenFlushes_AbsorbsHistoricalOwner()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(50 + i * 50), $"sd{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 384);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 2, order, isRightmostParent: false, rightBoundaryNodeId: 2);
                var owner = map[20L];
                Assert.Equal(30L, owner.RightSentinelChildId);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(spill, new[] { new List<BEpsilonBufferPageRef> { new(902, 0, 128, 2) } }, new long[1], new long[] { 128 }, false);

                // Between flushes, 30/40 disappear and 20 splits into [20,21] without an intermediate flush on [10,20].
                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 21L, 20L, 3, 1) },
                    new() { 10L, 20L, 21L }, 1, 1, order, isRightmostParent: false, rightBoundaryNodeId: 2);
                Assert.Same(owner, map[21L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void DeletedOuterAnchor_DoesNotAuthorizeAbsorptionPastHistoricalSentinel()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(50 + i * 50), $"da{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 384);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L, 50L }, 1, 2, order, isRightmostParent: false, rightBoundaryNodeId: 2);
                var owner = map[10L];
                var right = map[40L];
                Assert.Equal(30L, owner.RightSentinelChildId);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(spill,
                    spill.Select((_, i) => new List<BEpsilonBufferPageRef> { new(905 + i, 0, 128, 2) }).ToArray(),
                    new long[spill.Count], Enumerable.Repeat(128L, spill.Count).ToArray(), false);

                // Delete 20, 30, and outer anchor 50, leaving [10,40]; prune must retire 20 and update sentinel to 40.
                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) },
                    new() { 10L, 40L }, 1, 1, order, isRightmostParent: false, rightBoundaryNodeId: 2);
                buckets.DiscardUnspilledMemSlices();
                Assert.Equal(40L, owner.RightSentinelChildId);

                var bufLock = typeof(BEpsilonSiblingBuckets).GetField("_bufLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                BEpsilonWorkItem item;
                lock (bufLock)
                {
                    item = (BEpsilonWorkItem)typeof(BEpsilonSiblingBuckets)
                        .GetMethod("StealBucketPagesLocked", BindingFlags.Instance | BindingFlags.NonPublic)!
                        .Invoke(buckets, new object[] { right, 0L, false })!;
                }
                buckets.ReleaseInFlightBytes(item.ByteSize, item);
                Assert.False(map.ContainsKey(40L));

                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 40L, 10L, 3, 1) },
                    new() { 10L, 40L }, 1, 1, order, isRightmostParent: false, rightBoundaryNodeId: 2);
                Assert.NotSame(owner, map[40L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void OutOfOrderMiddleParentInDifferentContainer_DoesNotRewindRightmost()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(50 + i * 50), $"oc{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 384);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 20L, 10L, 0, 1) },
                    new() { 10L, 20L }, 1, 2, order, isRightmostParent: false, rightBoundaryNodeId: 3000,
                    parentLevelOrder: new() { 5, 1 }, parentLevelOrderIndex: 1, inheritedRightBoundaryNodeId: 3000, parentContainerId: 1000);
                var owner = map[20L];
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(spill, new[] { new List<BEpsilonBufferPageRef> { new(910, 0, 128, 1) } }, new long[1], new long[] { 128 }, false);

                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 1, 1) },
                    new() { 30L, 31L }, 3, 1, order, isRightmostParent: false, rightBoundaryNodeId: 4,
                    parentLevelOrder: new() { 3, 4 }, parentLevelOrderIndex: 0, inheritedRightBoundaryNodeId: 3000, parentContainerId: 2000);
                Assert.Same(owner, map[30L]);
                Assert.Equal(3L, owner.RightmostParentId);
                buckets.DiscardUnspilledMemSlices();

                order.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 25L, -1L, 2, 1) },
                    new() { 25L, 26L }, 2, 1, order, isRightmostParent: false, rightBoundaryNodeId: 2000,
                    parentLevelOrder: new() { 5, 1, 2 }, parentLevelOrderIndex: 2, inheritedRightBoundaryNodeId: 2000, parentContainerId: 1000);
                Assert.Same(owner, map[25L]);
                Assert.Equal(3L, owner.RightmostParentId);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Branch1b_Depth4CrossContainerSplit_InteriorOrUnboundedBucket_AbsorbsLeadingSplitChild()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)((i + 1) * 10), $"b1b_{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };

                var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;
                var ord = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 20L, -1L, 0, 1), (0, 30L, 20L, 1, 1), (0, 40L, 30L, 2, 1), (0, 50L, 40L, 3, 1) },
                    new() { 20L, 30L, 40L, 50L },
                    parentId: 101L, groupSize: 2, ord, isRightmostParent: false, rightBoundaryNodeId: 3000L,
                    parentLevelOrder: new List<long> { 100L, 101L }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 3000L, parentContainerId: 1000L);
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(701 + i, 0, mb, 2) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);
                var owner = map[20L];
                Assert.Same(owner, map[30L]);
                Assert.Equal(40L, owner.RightSentinelChildId);
                Assert.Equal(BEpsilonSiblingBuckets.RightSentinelNone, owner.ParentContainerId);

                ord.Clear();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 25L, -1L, 2, 1) },
                    new() { 25L, 30L, 40L },
                    parentId: 200L, groupSize: 1, ord, isRightmostParent: false, rightBoundaryNodeId: 201L,
                    parentLevelOrder: new List<long> { 200L, 201L }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 3000L, parentContainerId: 2000L);
                try
                {
                    Assert.Same(owner, map[25L]);
                }
                finally
                {
                    buckets.DiscardUnspilledMemSlices();
                    buckets.FreeAllPages(null);
                }
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step2AndStep3_AfterInternalParentMerge_DoNotAbsorbPreExistingParents()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 8).Select(i => ((long)(i + 1), $"pm{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 8 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 8) };

                // 1. Step 3 container snapshot after parent merge + root growth (F65 Step 3): P3 must NOT absorb into P1's tail.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m1 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new() { 10L, 20L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100);
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 2, 1), (0, 40L, 30L, 3, 1) }, new() { 30L, 40L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100);
                var tail1 = m1[20L];
                var u1 = m1[30L];
                var v1 = m1[40L];
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(610 + i, 0, mb, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);

                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 50L, -1L, 4, 1) }, new() { 50L, 60L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 500, parentLevelOrder: new List<long> { 1, 3 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 500, parentContainerId: 100);
                Assert.True(u1.Pages.Count > 0 && v1.Pages.Count > 0);
                Assert.NotSame(tail1, m1[50L]);
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // 2. Step 2 same-container deleted rightmost parent (F65 Step 2 & F72): P1 must NOT absorb into deleted P3's owner.
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 0, 1), (0, 30L, 20L, 1, 1) }, new() { 20L, 30L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 300, parentContainerId: 200);
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 40L, -1L, 2, 1), (0, 50L, 40L, 3, 1) }, new() { 40L, 50L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 300, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 300, parentContainerId: 200);
                var owner2 = m2[50L];
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(630 + i, 0, mb, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);

                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 5L, -1L, 4, 1) }, new() { 5L, 6L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 300, parentContainerId: 200);
                Assert.NotSame(owner2, m2[5L]);
                b2.DiscardUnspilledMemSlices();
                b2.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void AtParentTailBucket_NewMiddleParentOnly_AbsorbsHistoricalRightEdgeSplit()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 8).Select(i => ((long)(i + 1), $"rt{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 8 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 8) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var ord = new List<long>();

                buckets.AttachRoutedToL1Buckets(slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 9, parentLevelOrder: new List<long> { 1, 9 }, parentLevelOrderIndex: 0);
                var b20 = map[20L];
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(650 + i, 0, mb, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);

                ord.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 20L, 10L, 4, 1) }, new() { 10L, 20L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 9 }, parentLevelOrderIndex: 0);
                buckets.DiscardUnspilledMemSlices();
                Assert.True(b20.RightSentinelAtParentTail);

                ord.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 21L, -1L, 5, 1) }, new() { 21L }, 5, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 5, 2, 9 }, parentLevelOrderIndex: 1);
                Assert.Same(b20, map[21L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task Stage2Cascade_Depth4L3Split_MultiChildMiddleL3_EndToEnd_AbsorbsHistoricalRightEdgeSplit()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;

            using var env = await TrackedStageEnv.CreateAsync(_directory, "stage2_cascade_d4_mid");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("s2d4"), 256 * mb);
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 1000, 3000 },
                [1000] = new() { 100, 101 },
                [3000] = new() { 300, 301 },
                [100] = new() { 1, 2 },
                [101] = new() { 10, 20 },
                [300] = new() { 30, 40 },
                [301] = new() { 50, 60 }
            };
            var depths = new Dictionary<long, int>
            {
                [1] = 4, [1000] = 3, [3000] = 3,
                [100] = 2, [101] = 2, [300] = 2, [301] = 2
            };
            int rootIdx = 0;
            int l3Idx = 1;
            int l2Idx = 1;
            var router = new SyntheticMultiLevelRouter(4, 1, children, depths,
                (nodeId, _) => nodeId == 1 ? rootIdx : (depths[nodeId] == 3 ? l3Idx : l2Idx));
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "s2d4", false, false,
                4 * mb, 4 * mb, 64 * mb, 240 * 1024, scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);

                // Step 1: Spill real L1 bucket b20 at tail of L3_1000 -> P101=[10,20] (boundary 3000).
                var wb1 = CreateIntStringBatch(new[] { (20L, "hist", 1) }, env.Allocator);
                try { stage.AddBatch(wb1, 2 * mb); } finally { wb1.Return(); }
                var plan1 = stage.DetachLiveBatchesToPlan();
                var missing = new List<long>();
                Assert.True(stage.TryRoutePlanFromCache(ref plan1, CancellationToken.None, missing, allowFrontierFallback: false));
                Assert.Empty(missing);
                await stage.SpillAndCommitPlanAsync(plan1, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);

                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b20 = map[20L];
                Assert.Equal(3000L, b20.RightSentinelBoundaryNodeId);

                // Step 2: Spill a real backing page for an L2 work item carrying split key 21.
                var wb2 = CreateIntStringBatch(new[] { (21L, "split", 1) }, env.Allocator);
                try { stage.AddBatch(wb2, 2 * mb); } finally { wb2.Return(); }
                var plan2 = stage.DetachLiveBatchesToPlan();
                plan2.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan2, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                var backing = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(backing);
                var l2Item = new BEpsilonInternalWorkItem(new List<BEpsilonBufferPageRef>(backing!.Pages), backing.RowCount, backing.ByteSize, heightAboveLeaves: 2);
                stage.ReleaseInFlightBytes(backing.ByteSize);

                // Step 3: Depth-4 L3 split creates multi-child middle L3_2000=[200,201]; split leaf 21 lands in non-last P200=[21].
                // L3_1000 is unrouted, so cascade MUST propagate rightBoundaryNodeId/inheritedRightBoundaryNodeId/parentContainerId via levelParentMeta.
                children[1] = new() { 1000, 2000, 3000 };
                children[2000] = new() { 200, 201 };
                children[200] = new() { 21 };
                children[201] = new() { 22 };
                depths[2000] = 3;
                depths[200] = 2;
                depths[201] = 2;
                rootIdx = 1;
                l3Idx = 0;
                l2Idx = 0;

                stage.BucketsForTests.EnqueueDirectItem(l2Item, isFinalWatermarkFlush: false);
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = stage.RunContinuousElevatorProducerAsync(ch.Writer, env.Allocator, CancellationToken.None);
                stage.MarkDrainingToWatermark();

                int emittedRows = 0;
                int emittedChunks = 0;
                var emittedKeys = new List<long>();
                var drainTask = Task.Run(async () =>
                {
                    await foreach (var res in ch.Reader.ReadAllAsync())
                    {
                        if (res.Chunk != null)
                        {
                            emittedChunks++;
                            emittedRows += res.Chunk.Count;
                            for (int r = 0; r < res.Chunk.Count; r++)
                            {
                                emittedKeys.Add(res.Chunk.EventBatchData.Columns[0].GetValueAt(r, default).AsLong);
                            }
                            res.Chunk.Return();
                        }
                        if (res.ReleaseBytes > 0)
                        {
                            stage.ReleaseInFlightBytes(res.ReleaseBytes);
                        }
                    }
                });
                await Task.WhenAll(producer, drainTask).WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(1L, stage.InternalCascadesForTests);
                Assert.Equal(2, emittedRows);
                Assert.Equal(1, emittedChunks);
                Assert.Equal(new long[] { 20L, 21L }, emittedKeys);
                stage.ResetForNextWatermark();
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public async Task Stage2Cascade_Depth4CrossL3Split_DirectRightBoundaryOnly_AbsorbsHistoricalRightEdgeSplit()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            using var env = await TrackedStageEnv.CreateAsync(_directory, "stage2_cascade_d4_direct");
            var budgetClient = new SyntheticBudgetClient(env.StateManager.GetOrCreateClient("s2d4direct"), 256 * mb);

            // Depth-4 tree: Root[1] -> L3_1000=[100,101], L3_3000=[300]. L2_100's immediate right boundary is L2_101 (NOT L3_3000).
            var children = new Dictionary<long, List<long>>
            {
                [1] = new() { 1000, 3000 },
                [1000] = new() { 100, 101 },
                [3000] = new() { 300 },
                [100] = new() { 10 },
                [101] = new() { 20 },
                [300] = new() { 30 }
            };
            var depths = new Dictionary<long, int>
            {
                [1] = 4, [1000] = 3, [3000] = 3,
                [100] = 2, [101] = 2, [300] = 2
            };
            int rootIdx = 0;
            int l3Idx = 0;
            int l2Idx = 0;
            var router = new SyntheticMultiLevelRouter(4, 1, children, depths,
                (nodeId, _) => nodeId == 1 ? rootIdx : (depths[nodeId] == 3 ? l3Idx : l2Idx));
            var upperLock = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                budgetClient, env.Allocator, new List<int> { 0 }, 2, "s2d4direct", false, false,
                4 * mb, 4 * mb, 64 * mb, 240 * 1024, scheduler: TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upperLock, router);

                // Step 1: Spill real L1 bucket b10 at L2_100 (boundary = L2_101, inherited = L3_3000).
                var wb1 = CreateIntStringBatch(new[] { (10L, "hist", 1) }, env.Allocator);
                try { stage.AddBatch(wb1, 2 * mb); } finally { wb1.Return(); }
                var plan1 = stage.DetachLiveBatchesToPlan();
                var missing = new List<long>();
                Assert.True(stage.TryRoutePlanFromCache(ref plan1, CancellationToken.None, missing, allowFrontierFallback: false));
                Assert.Empty(missing);
                await stage.SpillAndCommitPlanAsync(plan1, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);

                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(stage.BucketsForTests)!;
                var b10 = map[10L];
                Assert.Equal(101L, b10.RightSentinelBoundaryNodeId);

                // Step 2: Spill a real backing page for an L2 work item carrying split key 15.
                var wb2 = CreateIntStringBatch(new[] { (15L, "split", 1) }, env.Allocator);
                try { stage.AddBatch(wb2, 2 * mb); } finally { wb2.Return(); }
                var plan2 = stage.DetachLiveBatchesToPlan();
                plan2.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan2, isFinalWatermarkFlush: false, env.Allocator, CancellationToken.None);
                var backing = stage.BucketsForTests.TryTakeNextBucketImmediate();
                Assert.NotNull(backing);
                var l2Item = new BEpsilonInternalWorkItem(new List<BEpsilonBufferPageRef>(backing!.Pages), backing.RowCount, backing.ByteSize, heightAboveLeaves: 2);
                stage.ReleaseInFlightBytes(backing.ByteSize);

                // Step 3: L2_100 splits off L2_150=[15] and L3_1000 splits into L3_1000=[100] and L3_2000=[150, 101].
                // Routing ONLY L2_150 at idx=0 of L3_2000 means Step 2 (inherited=3000) misses and Step 3 (idx=0) is skipped:
                // ONLY Step 1 via Stage-2 cascade's immediate rightBoundaryNodeId=101 can absorb leaf 15 into b10.
                children[1] = new() { 1000, 2000, 3000 };
                children[1000] = new() { 100 };
                children[2000] = new() { 150, 101 };
                children[150] = new() { 15 };
                depths[2000] = 3;
                depths[150] = 2;
                rootIdx = 1;
                l3Idx = 0;
                l2Idx = 0;

                stage.BucketsForTests.EnqueueDirectItem(l2Item, isFinalWatermarkFlush: false);
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = stage.RunContinuousElevatorProducerAsync(ch.Writer, env.Allocator, CancellationToken.None);
                stage.MarkDrainingToWatermark();

                int emittedRows = 0;
                int emittedChunks = 0;
                var emittedKeys = new List<long>();
                var drainTask = Task.Run(async () =>
                {
                    await foreach (var res in ch.Reader.ReadAllAsync())
                    {
                        if (res.Chunk != null)
                        {
                            emittedChunks++;
                            emittedRows += res.Chunk.Count;
                            for (int r = 0; r < res.Chunk.Count; r++)
                            {
                                emittedKeys.Add(res.Chunk.EventBatchData.Columns[0].GetValueAt(r, default).AsLong);
                            }
                            res.Chunk.Return();
                        }
                        if (res.ReleaseBytes > 0)
                        {
                            stage.ReleaseInFlightBytes(res.ReleaseBytes);
                        }
                    }
                });
                await Task.WhenAll(producer, drainTask).WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(1L, stage.InternalCascadesForTests);
                Assert.Equal(2, emittedRows);
                Assert.Equal(1, emittedChunks);
                Assert.Equal(new long[] { 10L, 15L }, emittedKeys);
                stage.ResetForNextWatermark();
            }

            env.Dispose();
            Assert.Equal(0L, env.StreamMemory.GetAllocatedMemory());
        }

        [Fact]
        public void Round4DeltaGuards_Branch1bSameParent_Step1Step2Step3_CrossParentMergeTail_AndSnapshotCleanup()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var tailsField = typeof(BEpsilonSiblingBuckets).GetField("_tailBucketByParent", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var parentSnapField = typeof(BEpsilonSiblingBuckets).GetField("_parentLastChildren", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var lastContainerSnapField = typeof(BEpsilonSiblingBuckets).GetField("_lastContainerSnapshot", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 10).Select(i => ((long)(i + 1), $"dg{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 10 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 10) };

                // 1. F52: Branch 1b firstOwner.LeftmostParentId != parentId independently blocks same-parent absorption when LeftAnchor was borrowed away.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m1 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 30L, 20L, 0, 1), (0, 40L, 30L, 1, 1) },
                    new() { 10L, 20L, 30L, 40L }, 1, 2, ord, isRightmostParent: false);
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(710, 0, mb, 2) } }, new long[1], new[] { mb }, false);
                var bRight = m1[30L];
                // Leaf 10 (LeftAnchor of 30) left-borrowed away and leaf 30 deleted -> [20, 40] with parentLevelOrder == null;
                // 30 stays mapped (cannot be pruned without LeftAnchor 10), so LeftmostParentId != parentId is the SOLE guard blocking 20.
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 2, 1) }, new() { 20L, 40L }, 1, 1, ord, isRightmostParent: false);
                Assert.NotSame(bRight, m1[20L]);
                Assert.True(m1.ContainsKey(30L));
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // 2a. F69: Unmasked Step 3 bnd == parentId and between-rejection guards (ParentContainerChildrenSnapshot == null so ONLY these guards reject).
                var b2a = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2a = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2a)!;
                ord.Clear();
                b2a.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: null, parentLevelOrderIndex: -1,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100);
                var ownerNoSnap = m2a[10L];
                Assert.Null(ownerNoSnap.ParentContainerChildrenSnapshot);
                sp.Clear();
                b2a.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2a.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(712, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                // Unbuffered P15 sits between P1 and P2: parentLevelOrder[j+1]=15 != bnd(2) and snapshot is null, so ONLY bnd == parentId rejects P2.
                ord.Clear();
                b2a.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 1, 1) }, new() { 20L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 15, 2 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 500, parentContainerId: 100);
                Assert.NotSame(ownerNoSnap, m2a[20L]);
                b2a.DiscardUnspilledMemSlices();
                // P2 lies strictly between P1 and P16 with snapshot null: parentLevelOrder[j+1]=15 != 2, so ONLY SegmentContainsParent(j+2..idx, 2) rejects P16.
                ord.Clear();
                b2a.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 2, 1) }, new() { 30L }, 16, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 500, parentLevelOrder: new List<long> { 1, 15, 2, 16 }, parentLevelOrderIndex: 3,
                    inheritedRightBoundaryNodeId: 500, parentContainerId: 100);
                Assert.NotSame(ownerNoSnap, m2a[30L]);
                b2a.DiscardUnspilledMemSlices();
                b2a.FreeAllPages(null);

                // 2b. F73: Step 3 deleted parent before root growth ([P1,P2,P3,P4] -> delete P2 -> [P1,P3,P4]) AND clean removal of snapshots.
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 3, 4 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100);
                var ownerP1 = m2[10L];
                Assert.Equal(new long[] { 1, 2, 3, 4 }, ownerP1.ParentContainerChildrenSnapshot);
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(711, 0, mb, 1) } }, new long[1], new[] { mb }, false);

                // F73: P2 deleted -> [1, 3, 4] + root growth (inherited 500); routing P4 must NOT absorb into ownerP1.
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 40L, -1L, 3, 1) }, new() { 40L }, 4, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 500, parentLevelOrder: new List<long> { 1, 3, 4 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 500, parentContainerId: 100);
                Assert.NotSame(ownerP1, m2[40L]);
                b2.DiscardUnspilledMemSlices();

                // Clean removal empties _tailBucketByParent, _parentLastChildren, ownerP1.ParentContainerChildrenSnapshot, and _lastContainerSnapshot.
                typeof(BEpsilonSiblingBuckets).GetMethod("RemoveBucketLocked", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .Invoke(b2, new object[] { ownerP1 });
                Assert.Empty((Dictionary<long, BEpsilonBucket>)tailsField.GetValue(b2)!);
                Assert.Empty((Dictionary<long, long[]>)parentSnapField.GetValue(b2)!);
                Assert.Null(ownerP1.ParentContainerChildrenSnapshot);
                Assert.Null(lastContainerSnapField.GetValue(b2));
                b2.FreeAllPages(null);

                // 3. F74: Cross-parent non-interior bucket merge transfers _tailBucketByParent[curRightmostParent] AND per-bucket container snapshot.
                var b3 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m3 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b3)!;
                var tails3 = (Dictionary<long, BEpsilonBucket>)tailsField.GetValue(b3)!;
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new() { 10L, 20L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 0, parentContainerId: 100);
                var prev3 = m3[10L];
                var cur3 = m3[20L];
                sp.Clear();
                b3.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b3.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(720 + i, 0, 128, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(128L, sp.Count).ToArray(), false);
                // Split P1 -> [1, 15, 2, 3] and route new middle parent 15 so cur3 spans P1 and P15 with _tailBucketByParent[15] = cur3.
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 25L, -1L, 2, 1) }, new() { 25L }, 15, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2,
                    parentLevelOrder: new List<long> { 1, 15, 2, 3 }, parentLevelOrderIndex: 1, parentContainerId: 100);
                Assert.Same(cur3, m3[25L]);
                Assert.Same(cur3, tails3[15L]);
                b3.DiscardUnspilledMemSlices();
                // Now merge prev3 + cur3 on P1 at gs=3: _tailBucketByParent[15] and container snapshot must transfer to prev3!
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new() { 10L, 20L }, 1, 3, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 15, parentLevelOrder: new List<long> { 1, 15, 2, 3 }, parentLevelOrderIndex: 0, parentContainerId: 100);
                Assert.Same(prev3, m3[20L]);
                Assert.Same(prev3, tails3[15L]);
                Assert.Equal(15L, prev3.RightmostParentId);
                Assert.Equal(100L, prev3.ParentContainerId);
                Assert.Equal(new long[] { 1, 2, 3 }, prev3.ParentContainerChildrenSnapshot);
                b3.DiscardUnspilledMemSlices();
                b3.FreeAllPages(null);

                // 3b. F69: Merging a cross-parent AtParentTail bucket into prevGroup on P1 preserves RightSentinelAtParentTail, boundary, and snapshot
                //     solely via merge transfer (RecordRightSentinelsLocked skips re-derivation because RightmostMemberChildId=25 is in P15).
                var b3b = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m3b = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b3b)!;
                ord.Clear();
                b3b.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1) }, new() { 10L, 20L, 30L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 0, parentContainerId: 100);
                var prev3b = m3b[10L];
                var cur3b = m3b[20L];
                sp.Clear();
                b3b.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b3b.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(725 + i, 0, 128, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(128L, sp.Count).ToArray(), false);
                // P1 splits off P15=[25, 30]: Branch 1 matches _sentinelToBucket[30]=cur3b so cur3b spans P1(20) and P15(25) with in-parent sentinel 30.
                ord.Clear();
                b3b.AttachRoutedToL1Buckets(slices, new() { (0, 25L, -1L, 3, 1), (0, 30L, 25L, 2, 1) }, new() { 25L, 30L }, 15, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 15, 2, 3 }, parentLevelOrderIndex: 1, parentContainerId: 100);
                Assert.Same(cur3b, m3b[25L]);
                Assert.Equal(30L, cur3b.RightSentinelChildId);
                Assert.Equal(15L, cur3b.RightmostParentId);
                b3b.DiscardUnspilledMemSlices();
                // Leaf 30 disappears from P15 -> cur3b transitions to AtParentTail on P15 with boundary 2 and container 100.
                ord.Clear();
                b3b.AttachRoutedToL1Buckets(slices, new() { (0, 25L, -1L, 3, 1) }, new() { 25L }, 15, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 15, 2, 3 }, parentLevelOrderIndex: 1, parentContainerId: 100);
                Assert.True(cur3b.RightSentinelAtParentTail);
                Assert.Equal(2L, cur3b.RightSentinelBoundaryNodeId);
                Assert.Equal(100L, cur3b.ParentContainerId);
                b3b.DiscardUnspilledMemSlices();
                // Merge prev3b + cur3b on P1=[10,20] at gs=3: RecordRightSentinelsLocked hits rightEdgeInAnotherParent=true (25 in P15),
                // so prev3b's AtParentTail, boundary 2, and container snapshot come EXCLUSIVELY from the merge transfer!
                ord.Clear();
                b3b.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) }, new() { 10L, 20L }, 1, 3, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 15, parentLevelOrder: new List<long> { 1, 15, 2, 3 }, parentLevelOrderIndex: 0, parentContainerId: 100);
                Assert.Same(prev3b, m3b[20L]);
                Assert.True(prev3b.RightSentinelAtParentTail);
                Assert.Equal(30L, prev3b.RightSentinelChildId);
                Assert.Equal(2L, prev3b.RightSentinelBoundaryNodeId);
                Assert.Equal(100L, prev3b.ParentContainerId);
                Assert.Equal(new long[] { 1, 15, 2, 3 }, prev3b.ParentContainerChildrenSnapshot);
                b3b.DiscardUnspilledMemSlices();
                b3b.FreeAllPages(null);

                // 4. F75 + F69 + F82: Step 1 direct match with owner extending right (set up via public AttachRoutedToL1Buckets) does NOT rewind RightmostParentId;
                //    Step 2 null-order fallback absorbs when !sameContainer and rejects when sameContainer.
                var b4 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m4 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b4)!;
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 0, parentContainerId: 100);
                var owner4 = m4[10L];
                sp.Clear();
                b4.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b4.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(730, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                // P1 splits into [1, 15, 16, 2, 3]; routing P16 first extends owner4 to RightmostParentId=16 while retaining boundary 2.
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 1, 1) }, new() { 20L }, 16, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 15, 16, 2, 3 }, parentLevelOrderIndex: 2, parentContainerId: 100);
                Assert.Same(owner4, m4[20L]);
                Assert.Equal(16L, owner4.RightmostParentId);
                b4.DiscardUnspilledMemSlices();
                // Routing P15 with boundary 2 hits Step 1: DoesOwnerExtendRight sees 16 strictly right of P15 and preserves RightmostParentId=16.
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 15L, -1L, 2, 1) }, new() { 15L }, 15, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 15, 16, 2, 3 }, parentLevelOrderIndex: 1, parentContainerId: 100);
                Assert.Same(owner4, m4[15L]);
                Assert.Equal(16L, owner4.RightmostParentId);
                b4.DiscardUnspilledMemSlices();

                // Step 2 null-order branch: sameContainer=true rejects, sameContainer=false absorbs.
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 60L, -1L, 3, 1) }, new() { 60L }, 60, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 61, parentLevelOrder: null, parentLevelOrderIndex: -1,
                    inheritedRightBoundaryNodeId: 2, parentContainerId: 100);
                Assert.NotSame(owner4, m4[60L]);
                b4.DiscardUnspilledMemSlices();
                ord.Clear();
                b4.AttachRoutedToL1Buckets(slices, new() { (0, 70L, -1L, 4, 1) }, new() { 70L }, 70, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 71, parentLevelOrder: null, parentLevelOrderIndex: -1,
                    inheritedRightBoundaryNodeId: 2, parentContainerId: 200);
                Assert.Same(owner4, m4[70L]);
                b4.DiscardUnspilledMemSlices();
                b4.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(2)]
        public void Step3_ContainerSnapshotOverwriteByEarlierParent_StillAbsorbsAfterRootGrowthOrL3Split(int unrelatedRouteMode)
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)((i + 1) * 10), $"cs_{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;
                var ord = new List<long>();

                // Flush 1: Container C100 = [10, 20, 30, 40, 50] (no inherited right boundary); P20 commits ownerP1 with boundary 30.
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 200L, -1L, 0, 1) }, new() { 200L }, 20L, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 30L,
                    parentLevelOrder: new List<long> { 10L, 20L, 30L, 40L, 50L }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100L);
                var ownerP1 = map[200L];
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(740, 0, mb, 1) } }, new long[1], new[] { mb }, false);

                // Mode 2: P20 splits off P25 while C100 still has inherited=-1; P10 routes BEFORE C100 splits (same (container, boundary) era).
                if (unrelatedRouteMode == 2)
                {
                    ord.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, 100L, -1L, 1, 1) }, new() { 100L }, 10L, 1, ord,
                        isRightmostParent: false, rightBoundaryNodeId: 20L,
                        parentLevelOrder: new List<long> { 10L, 20L, 25L, 30L, 40L, 50L }, parentLevelOrderIndex: 0,
                        inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100L);
                }

                // Pure split: P20 -> [20, 25], C100 -> [10, 20, 25] (inherited 200) and C200 = [30, 40, 50].
                // Mode 1: Routing earlier parent P10 in C100 post-split must NOT overwrite ownerP1's pre-split container snapshot.
                var postSplitOrder = new List<long> { 10L, 20L, 25L };
                if (unrelatedRouteMode == 1)
                {
                    ord.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, 100L, -1L, 1, 1) }, new() { 100L }, 10L, 1, ord,
                        isRightmostParent: false, rightBoundaryNodeId: 20L,
                        parentLevelOrder: postSplitOrder, parentLevelOrderIndex: 0,
                        inheritedRightBoundaryNodeId: 200L, parentContainerId: 100L);
                }

                // Route P25: must absorb into ownerP1 via Step 3 containerSplitOrRootGrowth in all modes.
                ord.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 250L, -1L, 2, 1) }, new() { 250L }, 25L, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200L,
                    parentLevelOrder: postSplitOrder, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 200L, parentContainerId: 100L);
                Assert.Same(ownerP1, map[250L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void DeadMemberOfMergedAwayParent_IsPrunedByLiveAnchors()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(50 + i * 50), $"ma{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024, trackKeyBounds: true);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 384);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var snaps = (Dictionary<long, long[]>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_parentLastChildren", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var tails = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                    .GetField("_tailBucketByParent", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(buckets)!;
                var order = new List<long>();

                // W=10 holds [101,102,201,203]; gs=2 gives owner={201,203}.
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 201L, 102L, 0, 1), (0, 203L, 201L, 1, 1) },
                    new() { 101L, 102L, 201L, 203L }, 10, 2, order, isRightmostParent: false);
                var owner = map[201L];
                Assert.Same(owner, map[203L]);
                Assert.Equal(2, owner.MemberChildIds.Count);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(spill, new[] { new List<BEpsilonBufferPageRef> { new(940, 0, 128, 2) } }, new long[1], new long[] { 128 }, false);

                for (int i = 0; i < 50; i++)
                {
                    // W splits into W=[101,102] | X=[201,203], then leaf 201 splits off n between 201 and 203.
                    long x = 20000L + i;
                    long n = 30000L + i;
                    order.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, n, 201L, 2, 1) },
                        new() { 201L, n, 203L }, x, 2, order, isRightmostParent: false);
                    Assert.Same(owner, map[n]);
                    buckets.DiscardUnspilledMemSlices();

                    // n merges back into 201 and X merges back into W; anchors 201 and 203 are live in W so n is provably dead.
                    order.Clear();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, 201L, 102L, 0, 1) },
                        new() { 101L, 102L, 201L, 203L }, 10, 2, order, isRightmostParent: false);
                    buckets.DiscardUnspilledMemSlices();
                }

                Assert.Equal(2, owner.MemberChildIds.Count);
                Assert.Equal(2, map.Count);
                Assert.Single(snaps);
                Assert.Single(tails);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step1DirectBoundary_OwnerParentMovedRightByL3Borrow_DoesNotAbsorbLeftParent()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(i + 1), $"l3b{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;
                var ord = new List<long>();

                // Container 100=[P1,P2,P3] with right sibling 200; P3=[30,40] gives b30 and tail b40 (boundary 200).
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 0, 1), (0, 40L, 30L, 1, 1) }, new() { 30L, 40L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                var b30 = map[30L];
                var b40 = map[40L];
                Assert.Equal(200L, b40.RightSentinelBoundaryNodeId);
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(950 + i, 0, mb, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);

                // L3 borrow moves P3 into container 200, so P2 becomes the last child of 100 with right boundary 200; P2's children are unmapped.
                ord.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 2, 1) }, new() { 20L, 25L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1, 2 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                Assert.True(b30.Pages.Count > 0);
                Assert.NotSame(b40, map[20L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void DoesOwnerExtendRight_AfterL3LeftBorrow_AdvancesRightmostParent()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(i + 1), $"lb{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;
                var ord = new List<long>();

                // C1(100)=[P1(1), P2(2), P3(3)]: P1 commits owner with boundary P2(2) and ParentContainerId=100.
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                var owner = map[10L];
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(960, 0, mb, 1) } }, new long[1], new[] { mb }, false);

                // L3 left-borrow moves P1 into C0(50)=[P0(0), P1(1)]; flushing P1 updates Leftmost/RightmostParentContainerId=50 while ParentContainerId stays 100.
                ord.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 1, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 100, parentLevelOrder: new List<long> { 0, 1 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 100, parentContainerId: 50);
                buckets.DiscardUnspilledMemSlices();
                Assert.Equal(50L, owner.LeftmostParentContainerId);
                Assert.Equal(50L, owner.RightmostParentContainerId);

                // P1 splits off P1_new(15) at the left edge of C1(100)=[15, 2, 3]; routing P1_new must absorb AND advance RightmostParentId to 15 (container 100).
                ord.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 15L, -1L, 2, 1) }, new() { 15L }, 15, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 15, 2, 3 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                Assert.Same(owner, map[15L]);
                Assert.Equal(15L, owner.RightmostParentId);
                Assert.Equal(100L, owner.RightmostParentContainerId);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step1DirectBoundary_OwnerParentRoutedInRightContainerAfterL3Borrow_DoesNotAbsorbLeftParent()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(i + 1), $"l3r{i}", 1)).ToArray(), _allocator!);
            var buckets = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };
                var map = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(buckets)!;
                var ord = new List<long>();

                // Container 100=[P1,P2,P3] with right sibling 200; P3=[30,40] gives b30 and tail b40 (boundary 200).
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 0, 1), (0, 40L, 30L, 1, 1) }, new() { 30L, 40L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                var b30 = map[30L];
                var b40 = map[40L];
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(sp, sp.Select((_, i) => new List<BEpsilonBufferPageRef> { new(970 + i, 0, mb, 1) }).ToArray(),
                    new long[sp.Count], Enumerable.Repeat(mb, sp.Count).ToArray(), false);

                // L3 borrow moves P3 into container 200=[3,4]; routing P3 there moves b40's leftmost container to 200 while keeping boundary 200 and container 100.
                ord.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 40L, 30L, 2, 1) }, new() { 30L, 40L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 4, parentLevelOrder: new List<long> { 3, 4 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 300, parentContainerId: 200);
                buckets.DiscardUnspilledMemSlices();
                Assert.Equal(200L, b40.LeftmostParentContainerId);
                Assert.Equal(200L, b40.RightSentinelBoundaryNodeId);
                Assert.Equal(100L, b40.ParentContainerId);
                Assert.Contains(2L, b40.ParentContainerChildrenSnapshot!);

                // P2 is now the last child of 100 (right boundary 200) with unmapped children; it pre-existed in b40's snapshot and must not absorb across live b30.
                ord.Clear();
                buckets.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 3, 1) }, new() { 20L, 25L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1, 2 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                Assert.True(b30.Pages.Count > 0);
                Assert.NotSame(b40, map[20L]);
            }
            finally
            {
                buckets.DiscardUnspilledMemSlices();
                buckets.FreeAllPages(null);
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step1AndStep2_OwnerStartParentMergedLeft_StillAbsorbsSplitProduct()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 6).Select(i => ((long)(100 + i * 200), $"mrg{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 6 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 6) };

                // 1. Step 1 (F84a): Root 100=[P1,P2,P3]; P2=[20,30] gives tail b30 (boundary 3, snapshot [1,2,3]).
                //    P2 merges into P1 and P1 splits off P4=[31,32] -> Root=[1,4,3]; routing P4 absorbs into b30.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m1 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b1)!;
                var ord = new List<long>();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 30L, 20L, 0, 1) }, new() { 20L, 30L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100);
                var b30 = m1[30L];
                var sp = new List<BEpsilonSpillWorkItem>();
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(980, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 31L, 30L, 1, 1) }, new() { 31L, 32L }, 4, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 4, 3 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100);
                Assert.Same(b30, m1[31L]);
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // 2. Step 2 (F78iii / A): C10=[30,40,50,60] with boundary C20; P60 commits owner70 (snapshot [30,40,50,60]).
                //    P60 merges into P50 and splits produce [30,40,50,110,120]; routing only middle P110 (bnd 120, inh 20) absorbs into owner70.
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 70L, 65L, 0, 5) }, new() { 65L, 70L }, 60, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 20, parentLevelOrder: new List<long> { 30, 40, 50, 60 }, parentLevelOrderIndex: 3,
                    inheritedRightBoundaryNodeId: 20, parentContainerId: 10);
                var owner70 = m2[70L];
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(981, 0, mb, 5) } }, new long[1], new[] { mb }, false);
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 1110L, -1L, 1, 1) }, new() { 1110L, 1111L }, 110, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 120, parentLevelOrder: new List<long> { 30, 40, 50, 110, 120 }, parentLevelOrderIndex: 3,
                    inheritedRightBoundaryNodeId: 20, parentContainerId: 10);
                Assert.Same(owner70, m2[1110L]);
                b2.DiscardUnspilledMemSlices();
                b2.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Round6DeltaGuards_Step1Step2_ExtendRight_PruneFallback_InPlaceSnapshot_CacheShare_AndNonTailIntermediate()
        {
            const long mb = 1024L * 1024L;
            var childToGroupField = typeof(BEpsilonSiblingBuckets).GetField("_childToGroup", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var tailsField = typeof(BEpsilonSiblingBuckets).GetField("_tailBucketByParent", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var batch = CreateIntStringBatch(Enumerable.Range(0, 10).Select(i => ((long)(i + 1), $"r6g{i}", 1)).ToArray(), _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 10 * 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 10) };
                var ord = new List<long>();
                var sp = new List<BEpsilonSpillWorkItem>();

                // 1. F85(a) + F85(c/d): Step 1 ownerStartsRight AND null-snapshot sameContainer fallback.
                var b1 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m1 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b1)!;
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 0, 1) }, new() { 30L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: null, parentLevelOrderIndex: -1,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                var ownerP3 = m1[30L];
                Assert.Null(ownerP3.ParentContainerChildrenSnapshot);
                b1.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b1.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(990, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                // (a) Different container (200 != 100) so sameContainer is false; startParent=3 lies strictly right of P2 in [1,2,3,4], so ONLY ownerStartsRight rejects.
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 1, 1) }, new() { 20L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1, 2, 3, 4 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 200);
                Assert.NotSame(ownerP3, m1[20L]);
                b1.DiscardUnspilledMemSlices();
                // (c/d) Same container (100) with null snapshot: startParent=3 absent from [1] in [1,2], so null-snapshot fallback rejects P2.
                ord.Clear();
                b1.AttachRoutedToL1Buckets(slices, new() { (0, 21L, -1L, 2, 1) }, new() { 21L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1, 2 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                Assert.NotSame(ownerP3, m1[21L]);
                b1.DiscardUnspilledMemSlices();
                b1.FreeAllPages(null);

                // 2. F85(e): Step 2 unified startParent (LeftmostParentId=1 left, ParentId=16 right) absorbs middle P15.
                var b2 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m2 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b2)!;
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                var owner1 = m2[10L];
                sp.Clear();
                b2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b2.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(991, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                // Route P16 first -> owner1.LeftmostParentId=1, owner1.ParentId=16, owner1.RightmostParentId=16.
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 16L, -1L, 1, 1) }, new() { 16L }, 16, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1, 15, 16 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                Assert.Same(owner1, m2[16L]);
                Assert.Equal(16L, owner1.ParentId);
                Assert.Equal(1L, owner1.LeftmostParentId);
                b2.DiscardUnspilledMemSlices();
                // Route P15 (rightBoundary=16 misses Step 1, inherited=200 hits Step 2): unified startParent=1 is left so P15 absorbs!
                ord.Clear();
                b2.AttachRoutedToL1Buckets(slices, new() { (0, 15L, -1L, 2, 1) }, new() { 15L }, 15, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 16, parentLevelOrder: new List<long> { 1, 15, 16 }, parentLevelOrderIndex: 1,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                Assert.Same(owner1, m2[15L]);
                b2.DiscardUnspilledMemSlices();
                b2.FreeAllPages(null);

                // 3. F85(f): DoesOwnerExtendRight early return when RightmostParentId lies strictly left in [segStart, idx) after L3 merge-back.
                var b3 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m3 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b3)!;
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                var owner3 = m3[10L];
                sp.Clear();
                b3.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b3.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(992, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                // Absorb P2 in split container 150 -> LeftmostContainer=100, ParentContainer=100, RightmostParent=2, RightmostContainer=150.
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 20L, -1L, 1, 1) }, new() { 20L }, 2, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 2 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 150);
                Assert.Same(owner3, m3[20L]);
                Assert.Equal(150L, owner3.RightmostParentContainerId);
                b3.DiscardUnspilledMemSlices();
                // Container 150 merges back into 100=[1,2,3]; P3 routes at idx=2: RightmostParentId=2 is strictly left in [1,2), so early return advances to 3!
                ord.Clear();
                b3.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 2, 1) }, new() { 30L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 200, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                Assert.Same(owner3, m3[30L]);
                Assert.Equal(3L, owner3.RightmostParentId);
                Assert.Equal(100L, owner3.RightmostParentContainerId);
                b3.DiscardUnspilledMemSlices();
                b3.FreeAllPages(null);

                // 4a. F85(j1): Cross-parent metaPrevChildren fallback prunes dead member when its RightAnchor also disappeared.
                var b4a = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m4a = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b4a)!;
                ord.Clear();
                b4a.AttachRoutedToL1Buckets(slices, new() { (0, 201L, -1L, 0, 1), (0, 300L, 201L, 1, 1) },
                    new() { 201L, 300L, 203L, 204L }, 2000, 2, ord, isRightmostParent: false);
                var owner4a = m4a[201L];
                Assert.Same(owner4a, m4a[300L]);
                sp.Clear();
                b4a.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b4a.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(993, 0, mb, 2) } }, new long[1], new[] { mb }, false);
                // 300 and its RightAnchor 204 both disappear while X=2000 merges into W=10=[101, 201, 203]; ONLY _parentLastChildren[2000] proves 300 dead via live 203.
                ord.Clear();
                b4a.AttachRoutedToL1Buckets(slices, new() { (0, 201L, 101L, 0, 1) }, new() { 101L, 201L, 203L }, 10, 2, ord, isRightmostParent: false);
                Assert.False(m4a.ContainsKey(300L));
                b4a.DiscardUnspilledMemSlices();
                b4a.FreeAllPages(null);

                // 4b. F85(j2): parentIdChanged=true on cross-parent prune retires _tailBucketByParent[2000] even when zero live members reparent in that pass.
                var b4b = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m4b = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b4b)!;
                var tails4b = (Dictionary<long, BEpsilonBucket>)tailsField.GetValue(b4b)!;
                ord.Clear();
                b4b.AttachRoutedToL1Buckets(slices, new() { (0, 201L, -1L, 0, 1), (0, 300L, 201L, 1, 1) },
                    new() { 201L, 300L, 204L }, 2000, 2, ord, isRightmostParent: false);
                var owner4b = m4b[201L];
                sp.Clear();
                b4b.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b4b.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(997, 0, mb, 2) } }, new long[1], new[] { mb }, false);
                // 300 disappears and 204 moves right -> routing 2000=[201] registers tails4b[2000]=owner4b while 300 keeps meta=(2000,201,204).
                ord.Clear();
                b4b.AttachRoutedToL1Buckets(slices, new() { (0, 201L, -1L, 0, 1) }, new() { 201L }, 2000, 2, ord, isRightmostParent: false);
                b4b.DiscardUnspilledMemSlices();
                Assert.Same(owner4b, tails4b[2000L]);
                // Move 201 to W=10=[101,201] first so 201 already has ParentId=10 (300 alone still pins 2000 in tails4b).
                ord.Clear();
                b4b.AttachRoutedToL1Buckets(slices, new() { (0, 201L, 101L, 0, 1) }, new() { 101L, 201L }, 10, 2, ord, isRightmostParent: false);
                b4b.DiscardUnspilledMemSlices();
                Assert.True(m4b.ContainsKey(300L));
                Assert.Same(owner4b, tails4b[2000L]);
                // Now unmapped 204 moves into W=10=[101,201,204]: zero live members reparent, 300 is pruned by anchors (201,204), and parentIdChanged retires tails4b[2000]!
                ord.Clear();
                b4b.AttachRoutedToL1Buckets(slices, new() { (0, 201L, 101L, 0, 1) }, new() { 101L, 201L, 204L }, 10, 2, ord, isRightmostParent: false);
                Assert.False(m4b.ContainsKey(300L));
                Assert.False(tails4b.ContainsKey(2000L));
                b4b.DiscardUnspilledMemSlices();
                b4b.FreeAllPages(null);

                // 5. F85(k): Equal-length in-place parent snapshot copy updates _parentLastChildren[1] from [10,20,30,40] to [10,20,30,41].
                var b5 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m5 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b5)!;
                ord.Clear();
                b5.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L, 20L, 30L, 40L }, 1, 1, ord, isRightmostParent: false);
                var owner5 = m5[10L];
                sp.Clear();
                b5.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b5.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(994, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                // Re-record at equal length 4 with 40 replaced by 41.
                ord.Clear();
                b5.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L, 20L, 30L, 41L }, 1, 1, ord, isRightmostParent: false);
                b5.DiscardUnspilledMemSlices();
                // 20 and 30 disappear while 41 survives: updated snapshot sees 41 live right of sentinel 20, so 41 must NOT absorb into owner5.
                ord.Clear();
                b5.AttachRoutedToL1Buckets(slices, new() { (0, 41L, 10L, 1, 1) }, new() { 10L, 41L }, 1, 1, ord, isRightmostParent: false);
                Assert.NotSame(owner5, m5[41L]);
                b5.DiscardUnspilledMemSlices();
                b5.FreeAllPages(null);

                // 6. F86: 1-slot container snapshot cache shares the exact same immutable array across different L3 containers with identical dense segment.
                var b6 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m6 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b6)!;
                var denseSeg = new List<long> { 1, 2, 3, 4 };
                ord.Clear();
                b6.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: denseSeg, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: 200, parentContainerId: 100);
                ord.Clear();
                b6.AttachRoutedToL1Buckets(slices, new() { (0, 30L, -1L, 1, 1) }, new() { 30L }, 3, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 4, parentLevelOrder: denseSeg, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 300, parentContainerId: 200);
                Assert.NotNull(m6[10L].ParentContainerChildrenSnapshot);
                Assert.Same(m6[10L].ParentContainerChildrenSnapshot, m6[30L].ParentContainerChildrenSnapshot);
                b6.DiscardUnspilledMemSlices();
                b6.FreeAllPages(null);

                // 7. F87: Step 3 containerSplitOrRootGrowth rejects when an intermediate parent owns a live non-tail bucket.
                var b7 = new BEpsilonSiblingBuckets(4 * mb, 0, 240 * 1024);
                var m7 = (Dictionary<long, BEpsilonBucket>)childToGroupField.GetValue(b7)!;
                ord.Clear();
                b7.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1) }, new() { 10L }, 1, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 2, parentLevelOrder: new List<long> { 1, 2, 3 }, parentLevelOrderIndex: 0,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100);
                var b7Owner = m7[10L];
                sp.Clear();
                b7.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b7.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(995, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                // P2 splits -> [1, 2, 15, 3]; P15=[150, 151] creates non-tail bucket bm on 150 only (no tail entry for P15).
                ord.Clear();
                b7.AttachRoutedToL1Buckets(slices, new() { (0, 150L, -1L, 1, 1) }, new() { 150L, 151L }, 15, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 2, 15, 3 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: BEpsilonSiblingBuckets.RightSentinelNone, parentContainerId: 100);
                sp.Clear();
                b7.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                b7.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(996, 0, mb, 1) } }, new long[1], new[] { mb }, false);
                // P15 splits off P16, P2 merges into P1, and container grows (inh=500): routing P16 must NOT absorb into b7Owner across live bm in P15.
                ord.Clear();
                b7.AttachRoutedToL1Buckets(slices, new() { (0, 160L, -1L, 2, 1) }, new() { 160L }, 16, 1, ord,
                    isRightmostParent: false, rightBoundaryNodeId: 3, parentLevelOrder: new List<long> { 1, 15, 16, 3 }, parentLevelOrderIndex: 2,
                    inheritedRightBoundaryNodeId: 500, parentContainerId: 100);
                Assert.NotSame(b7Owner, m7[160L]);
                b7.DiscardUnspilledMemSlices();
                b7.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void ElevatorPeakL1Floor_IsolatesStep3BelowBackpressureAndScalesWithBucketCount()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 256);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 4) };
                long fakeTicks = Stopwatch.Frequency * 100L;

                // Four-bucket elevator peak isolated below backpressure.
                var k4 = new BEpsilonSiblingBuckets(32 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 128 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                var ord = new List<long>();
                k4.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L },
                    1L,
                    1,
                    ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                k4.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                k4.CommitSpilledPages(
                    sp,
                    new[]
                    {
                        new List<BEpsilonBufferPageRef> { new(1, 0, 170 * mb, 100) },
                        new List<BEpsilonBufferPageRef> { new(2, 0, 100 * mb, 100) },
                        new List<BEpsilonBufferPageRef> { new(3, 0, 80 * mb, 100) },
                        new List<BEpsilonBufferPageRef> { new(4, 0, 60 * mb, 100) }
                    },
                    new long[4],
                    new[] { 170 * mb, 100 * mb, 80 * mb, 60 * mb },
                    false);
                Assert.Null(k4.TryTakeNextBucketImmediate());

                CommitSingleBucket(k4, slices, 10L, 1L, 1, 1, 10 * mb, 5);
                Assert.Equal(420 * mb, k4.TotalBufferedBytes);
                var k4Taken = k4.TryTakeNextBucketImmediate();
                Assert.NotNull(k4Taken);
                Assert.Equal(180 * mb, k4Taken!.ByteSize);
                Assert.Equal(1, k4.ElevatorCursorForTests);
                k4.AssertIncrementalCountersConsistentForTests();
                k4.ReleaseInFlightBytes(k4Taken.ByteSize, k4Taken);
                k4.FreeAllPages(null);

                // Eight-bucket elevator peak isolated below backpressure.
                var k8 = new BEpsilonSiblingBuckets(32 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 128 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                var routed8 = new List<(int, long, long, int, int)>(8);
                var children8 = new List<long>(8);
                for (int i = 0; i < 8; i++)
                {
                    routed8.Add((0, 100L + i, i == 0 ? -1L : 99L + i, i % 4, 1));
                    children8.Add(100L + i);
                }
                ord.Clear();
                k8.AttachRoutedToL1Buckets(slices, routed8, children8, 1L, 1, ord);
                sp.Clear();
                k8.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                var pages8 = Enumerable.Range(0, 8)
                    .Select(i => new List<BEpsilonBufferPageRef> { new(100 + i, 0, (i == 0 ? 90 : 40) * mb, 10) })
                    .ToArray();
                var sizes8 = Enumerable.Range(0, 8).Select(i => (i == 0 ? 90L : 40L) * mb).ToArray();
                k8.CommitSpilledPages(sp, pages8, new long[8], sizes8, false);
                Assert.Null(k8.TryTakeNextBucketImmediate());

                CommitSingleBucket(k8, slices, 100L, 1L, 1, 1, 10 * mb, 109);
                Assert.Equal(380 * mb, k8.TotalBufferedBytes);
                var k8Taken = k8.TryTakeNextBucketImmediate();
                Assert.NotNull(k8Taken);
                Assert.Equal(100 * mb, k8Taken!.ByteSize);
                k8.AssertIncrementalCountersConsistentForTests();
                k8.ReleaseInFlightBytes(k8Taken.ByteSize, k8Taken);
                k8.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void LookaheadInFlightGuard_EnforcesCumulativeQuarterCapBoundary()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 256);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 4) };
                long fakeTicks = Stopwatch.Frequency * 100L;

                // Exact-equality quarter-cap acceptance.
                var eqBuckets = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                var routed8 = Enumerable.Range(0, 8).Select(i => (0, 10L + i, i == 0 ? -1L : 9L + i, i % 4, 1)).ToList();
                var children8 = Enumerable.Range(0, 8).Select(i => 10L + i).ToList();
                var ord = new List<long>();
                eqBuckets.AttachRoutedToL1Buckets(slices, routed8, children8, 1L, 1, ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                eqBuckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                var pages8 = Enumerable.Range(0, 8).Select(i => new List<BEpsilonBufferPageRef> { new(100 + i, 0, 64 * mb, 10) }).ToArray();
                eqBuckets.CommitSpilledPages(sp, pages8, new long[8], Enumerable.Repeat(64 * mb, 8).ToArray(), false);
                var eqFirst = eqBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(eqFirst);
                Assert.Equal(64 * mb, eqFirst!.ByteSize);
                var eqNext = eqBuckets.TryTakeNextBucketForLookahead();
                Assert.NotNull(eqNext);
                Assert.Equal(64 * mb, eqNext!.ByteSize);
                eqBuckets.ReleaseInFlightBytes(eqFirst.ByteSize, eqFirst);
                eqBuckets.ReleaseInFlightBytes(eqNext.ByteSize, eqNext);
                eqBuckets.FreeAllPages(null);

                // Cumulative crossing rejection with an older small candidate guarding OuterNullable non-fallthrough.
                long crossTicks = Stopwatch.Frequency * 90L;
                var crossBuckets = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => crossTicks
                };
                var routed8Cross = Enumerable.Range(0, 8).Select(i => (0, 100L + i, i == 0 ? -1L : 99L + i, i % 4, 1)).ToList();
                var children8Cross = Enumerable.Range(0, 8).Select(i => 100L + i).ToList();
                ord.Clear();
                crossBuckets.AttachRoutedToL1Buckets(slices, new() { (0, 107L, 106L, 0, 1) }, children8Cross, 1L, 1, ord);
                sp.Clear();
                crossBuckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                crossBuckets.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(207, 0, 16 * mb, 10) } }, new long[1], new[] { 16 * mb }, false);

                crossTicks = Stopwatch.Frequency * 100L;
                ord.Clear();
                crossBuckets.AttachRoutedToL1Buckets(slices, routed8Cross.Take(7).ToList(), children8Cross, 1L, 1, ord);
                sp.Clear();
                crossBuckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                var pages7 = Enumerable.Range(0, 7).Select(i => new List<BEpsilonBufferPageRef> { new(200 + i, 0, 80 * mb, 10) }).ToArray();
                crossBuckets.CommitSpilledPages(sp, pages7, new long[7], Enumerable.Repeat(80 * mb, 7).ToArray(), false);
                var crossFirst = crossBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(crossFirst);
                Assert.Equal(80 * mb, crossFirst!.ByteSize);
                Assert.Equal(1, crossBuckets.ElevatorCursorForTests);
                Assert.Null(crossBuckets.TryTakeNextBucketForLookahead());
                Assert.Null(crossBuckets.TryTakeNextBucketForLookaheadOuterNullable());
                Assert.Equal(1, crossBuckets.ElevatorCursorForTests);
                Assert.Equal(80 * mb, crossBuckets.InFlightBytes);

                // Releasing in-flight bytes allows the next normal take.
                crossBuckets.ReleaseInFlightBytes(crossFirst.ByteSize, crossFirst);
                var crossSecond = crossBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(crossSecond);
                Assert.Equal(80 * mb, crossSecond!.ByteSize);
                Assert.Equal(2, crossBuckets.ElevatorCursorForTests);
                crossBuckets.ReleaseInFlightBytes(crossSecond.ByteSize, crossSecond);
                crossBuckets.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void Step1HotPreempt_HoldsBalancedBuckets_DrainsSoleAndSkewedBuckets()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 256);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 4) };
                long fakeTicks = Stopwatch.Frequency * 100L;

                // Balanced buckets above the hot floor stay buffered below the elevator peak.
                var balanced = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                var ord = new List<long>();
                balanced.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L },
                    1L,
                    1,
                    ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                balanced.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                balanced.CommitSpilledPages(
                    sp,
                    Enumerable.Range(0, 4).Select(i => new List<BEpsilonBufferPageRef> { new(501 + i, 0, 30 * mb, 10) }).ToArray(),
                    new long[4],
                    new[] { 30 * mb, 30 * mb, 30 * mb, 30 * mb },
                    false);
                Assert.Null(balanced.TryTakeNextBucketImmediate());
                balanced.FreeAllPages(null);

                // Sole active L1 bucket drains at the hot floor.
                var sole = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                CommitSingleBucket(sole, slices, 10L, 1L, 1, 1, 30 * mb, 601);
                var soleTaken = sole.TryTakeNextBucketImmediate();
                Assert.NotNull(soleTaken);
                Assert.Equal(30 * mb, soleTaken!.ByteSize);
                sole.ReleaseInFlightBytes(soleTaken.ByteSize, soleTaken);
                sole.FreeAllPages(null);

                // Skewed bucket at cursor 0 preempts in Step 1 without advancing the elevator cursor.
                var skewed = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                ord.Clear();
                skewed.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L },
                    1L,
                    1,
                    ord);
                sp.Clear();
                skewed.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                skewed.CommitSpilledPages(
                    sp,
                    new[]
                    {
                        new List<BEpsilonBufferPageRef> { new(701, 0, 30 * mb, 10) },
                        new List<BEpsilonBufferPageRef> { new(702, 0, 5 * mb, 10) },
                        new List<BEpsilonBufferPageRef> { new(703, 0, 5 * mb, 10) },
                        new List<BEpsilonBufferPageRef> { new(704, 0, 5 * mb, 10) }
                    },
                    new long[4],
                    new[] { 30 * mb, 5 * mb, 5 * mb, 5 * mb },
                    false);
                Assert.Equal(0, skewed.ElevatorCursorForTests);
                var skewedTaken = skewed.TryTakeNextBucketImmediate();
                Assert.NotNull(skewedTaken);
                Assert.Equal(30 * mb, skewedTaken!.ByteSize);
                Assert.Equal(0, skewed.ElevatorCursorForTests);
                skewed.AssertIncrementalCountersConsistentForTests();
                skewed.ReleaseInFlightBytes(skewedTaken.ByteSize, skewedTaken);
                skewed.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void L1OnlyProductionSkewedAbsorbedBucket_ScalesBaseThresholdByMemberCount()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 256);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 4) };
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => Stopwatch.Frequency * 100L
                };

                // Absorb two tail children into bucket 10 so its member count reaches three.
                var ord = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 200L, 10L, 1, 1) },
                    new() { 10L, 200L },
                    1L,
                    1,
                    ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                for (long split = 11; split <= 12; split++)
                {
                    ord.Clear();
                    var children = split == 11 ? new List<long> { 10L, 11L, 200L } : new List<long> { 10L, 11L, 12L, 200L };
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, split, split - 1, 0, 1) }, children, 1L, 1, ord);
                    buckets.DiscardUnspilledMemSlices();
                }
                // Skewed bucket 10 stays buffered below its member-scaled floor.
                buckets.CommitSpilledPages(
                    sp,
                    new[]
                    {
                        new List<BEpsilonBufferPageRef> { new(801, 0, 10 * mb, 10) },
                        new List<BEpsilonBufferPageRef> { new(802, 0, 1 * mb, 10) }
                    },
                    new long[2],
                    new[] { 10 * mb, 1 * mb },
                    false);
                Assert.Null(buckets.TryTakeNextBucketImmediate());

                // Reaching the member-scaled floor drains bucket 10.
                CommitSingleBucket(buckets, slices, 10L, 1L, 1, 1, 2 * mb, 803);
                var taken = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(taken);
                Assert.Equal(12 * mb, taken!.ByteSize);
                buckets.AssertIncrementalCountersConsistentForTests();
                buckets.ReleaseInFlightBytes(taken.ByteSize, taken);
                buckets.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void MultiLevelFreshIdleSweep_DrainsAtHalfCapAndRevertsWhenL2Drains()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                long fakeTicks = Stopwatch.Frequency * 100L;
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 64 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb, internalFlushBytes: 16 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };

                // Persisted L2 with fresh sub-threshold L1 buckets below half cap.
                var intSpill = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices, new() { (0, 500L, -1L, 0, 1) }, new() { 500L }, 1L, 2, 64, intSpill, out _);
                buckets.CommitSpilledPages(intSpill, new[] { new List<BEpsilonBufferPageRef> { new(900, 0, 2 * mb, 10) } }, new long[1], new[] { 2 * mb }, false);
                for (int i = 0; i < 9; i++)
                {
                    CommitSingleBucket(buckets, slices, 100L + i, 500L, 1, 1, 3 * mb, 901 + i);
                }
                Assert.Null(buckets.TryTakeNextBucketImmediate());

                // Reaching half cap triggers multi-level fresh-idle drain.
                CommitSingleBucket(buckets, slices, 110L, 500L, 1, 1, 3 * mb, 910);
                var idleTaken = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(idleTaken);
                Assert.Equal(1, idleTaken!.HeightAboveLeaves);
                Assert.Equal(3 * mb, idleTaken.ByteSize);
                buckets.ReleaseInFlightBytes(idleTaken.ByteSize, idleTaken);

                // Draining the last L2 normally restores L1-only fresh holding without a reset.
                intSpill.Clear();
                buckets.PrepareChildSpillWorkForCascade(slices, new() { (0, 500L, -1L, 0, 1) }, new() { 500L }, 1L, 2, 64, intSpill, out _);
                buckets.CommitSpilledPages(intSpill, new[] { new List<BEpsilonBufferPageRef> { new(911, 0, 14 * mb, 10) } }, new long[1], new[] { 14 * mb }, false);
                var l2Item = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(l2Item);
                Assert.Equal(2, l2Item!.HeightAboveLeaves);
                Assert.Equal(16 * mb, l2Item.ByteSize);
                buckets.ReleaseInFlightBytes(l2Item.ByteSize, l2Item);
                buckets.AssertIncrementalCountersConsistentForTests();

                for (int i = 0; i < 3; i++)
                {
                    CommitSingleBucket(buckets, slices, 200L + i, 1L, 1, 1, 3 * mb, 920 + i);
                }
                Assert.Equal(36 * mb, buckets.TotalBufferedBytes);
                Assert.Null(buckets.TryTakeNextBucketImmediate());
                buckets.AssertIncrementalCountersConsistentForTests();
                buckets.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SkewDetectionAtK2_RejectsBalancedTwoToOneAndDrainsFourToOne()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 128);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                var skewK2 = new BEpsilonSiblingBuckets(32 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 128 * mb)
                {
                    TimestampProviderForTests = () => Stopwatch.Frequency * 100L
                };
                var ord = new List<long>();
                skewK2.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1) },
                    new() { 10L, 20L },
                    1L,
                    1,
                    ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                skewK2.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                skewK2.CommitSpilledPages(
                    sp,
                    new[]
                    {
                        new List<BEpsilonBufferPageRef> { new(301, 0, 60 * mb, 100) },
                        new List<BEpsilonBufferPageRef> { new(302, 0, 30 * mb, 100) }
                    },
                    new long[2],
                    new[] { 60 * mb, 30 * mb },
                    false);
                Assert.Null(skewK2.TryTakeNextBucketImmediate());

                CommitSingleBucket(skewK2, slices, 10L, 1L, 1, 1, 60 * mb, 303);
                var skewedDrain = skewK2.TryTakeNextBucketImmediate();
                Assert.NotNull(skewedDrain);
                Assert.Equal(120 * mb, skewedDrain!.ByteSize);
                skewK2.ReleaseInFlightBytes(skewedDrain.ByteSize, skewedDrain);
                skewK2.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void TransientInternalRoutingFrontier_DoesNotCollapseL1OnlyReservoirDrainPolicy()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 256);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 4) };
                long fakeTicks = Stopwatch.Frequency * 100L;

                var buckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 4 * mb,
                    globalMaxBufferedBytes: 512 * mb,
                    bufferPageTargetBytes: 240 * 1024,
                    maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };

                var ord = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)>
                    {
                        (0, 10L, -1L, 0, 1),
                        (0, 20L, 10L, 1, 1),
                        (0, 30L, 20L, 2, 1),
                        (0, 40L, 30L, 3, 1)
                    },
                    new List<long> { 10L, 20L, 30L, 40L },
                    parentId: 1L,
                    groupSize: 1,
                    ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(
                    sp,
                    new[]
                    {
                        new List<BEpsilonBufferPageRef> { new(1, 0, 40 * mb, 100) },
                        new List<BEpsilonBufferPageRef> { new(2, 0, 40 * mb, 100) },
                        new List<BEpsilonBufferPageRef> { new(3, 0, 40 * mb, 100) },
                        new List<BEpsilonBufferPageRef> { new(4, 0, 40 * mb, 100) }
                    },
                    new long[4],
                    new[] { 40 * mb, 40 * mb, 40 * mb, 40 * mb },
                    false);
                Assert.Null(buckets.TryTakeNextBucketImmediate());

                // Attach a transient MemSlices-only L2 routing frontier without persisted or pending spill pages.
                var frontier = new List<BEpsilonBucket>();
                var frontierSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 500L, -1L, 0, 1) },
                    parentId: -1L,
                    childHeight: 2,
                    frontier,
                    frontierSet);
                try
                {
                    Assert.Null(buckets.TryTakeNextBucketImmediate());
                }
                finally
                {
                    buckets.DiscardUnspilledMemSlices();
                    buckets.FreeAllPages(null);
                }
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void MultiLevelAbsorbedL1Bucket_DrainsAtStoredGroupThreshold()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 256);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 3) };
                long fakeTicks = Stopwatch.Frequency * 100L;

                // Case 1: Three children at groupSize 2 drain at the cruise-discounted group threshold under a live L2.
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 64 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb, internalFlushBytes: 32 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                var intSpill = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 500L, -1L, 0, 1) },
                    new List<long> { 500L },
                    1L,
                    2,
                    64,
                    intSpill,
                    out _);
                buckets.CommitSpilledPages(intSpill, new[] { new List<BEpsilonBufferPageRef> { new(401, 0, 2 * mb, 10) } }, new long[1], new[] { 2 * mb }, false);
                var ord = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1) },
                    new List<long> { 10L, 20L, 30L },
                    parentId: 500L,
                    groupSize: 2,
                    ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                Assert.Single(sp);
                buckets.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(402, 0, 7 * mb, 10) } }, new long[1], new[] { 7 * mb }, false);
                var taken = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(taken);
                Assert.Equal(1, taken!.HeightAboveLeaves);
                Assert.Equal(7 * mb, taken.ByteSize);
                buckets.ReleaseInFlightBytes(taken.ByteSize, taken);
                buckets.FreeAllPages(null);

                // Case 2: Three-member absorbed group drains at its stored 4 MiB threshold under a live L2.
                var absorbed = new BEpsilonSiblingBuckets(4 * mb, 64 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb, internalFlushBytes: 32 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                ord.Clear();
                absorbed.AttachRoutedToL1Buckets(slices, new() { (0, 100L, -1L, 0, 1) }, new() { 100L }, 500L, 1, ord, isRightmostParent: true);
                sp.Clear();
                absorbed.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                for (int child = 101; child <= 102; child++)
                {
                    ord.Clear();
                    var children = child == 101 ? new List<long> { 100L, 101L } : new List<long> { 100L, 101L, 102L };
                    absorbed.AttachRoutedToL1Buckets(slices, new() { (0, (long)child, child - 1L, 0, 1) }, children, 500L, 1, ord, isRightmostParent: true);
                    absorbed.DiscardUnspilledMemSlices();
                }
                absorbed.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 5 * mb, 1) } }, new long[1], new[] { 5 * mb }, false);
                intSpill.Clear();
                absorbed.PrepareChildSpillWorkForCascade(slices, new() { (0, 500L, -1L, 0, 1) }, new() { 500L }, 1L, 2, 64, intSpill, out _);
                absorbed.CommitSpilledPages(intSpill, new[] { new List<BEpsilonBufferPageRef> { new(2, 0, 2 * mb, 1) } }, new long[1], new[] { 2 * mb }, false);
                var absorbedTaken = absorbed.TryTakeNextBucketImmediate();
                Assert.NotNull(absorbedTaken);
                Assert.Equal(5 * mb, absorbedTaken!.ByteSize);
                absorbed.ReleaseInFlightBytes(absorbedTaken.ByteSize, absorbedTaken);
                absorbed.FreeAllPages(null);

                // Case 3: No-cruise multi-level three-member group holds at 7 MiB and drains at its stored 8 MiB threshold.
                var noCruise = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb, internalFlushBytes: 32 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                ord.Clear();
                noCruise.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1) },
                    new List<long> { 10L, 20L, 30L },
                    parentId: 500L,
                    groupSize: 2,
                    ord);
                sp.Clear();
                noCruise.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                Assert.Single(sp);
                noCruise.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(450, 0, 7 * mb, 10) } }, new long[1], new[] { 7 * mb }, false);
                for (int i = 0; i < 16; i++)
                {
                    long cid = 1000L + i;
                    ord.Clear();
                    noCruise.AttachRoutedToL1Buckets(slices, new() { (0, cid, -1L, 0, 1) }, new() { cid }, 6000L + i, 1, ord);
                    sp.Clear();
                    noCruise.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                    noCruise.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(451 + i, 0, 1 * mb, 1) } }, new long[1], new[] { 1 * mb }, false);
                }
                intSpill.Clear();
                noCruise.PrepareChildSpillWorkForCascade(slices, new() { (0, 500L, -1L, 0, 1) }, new() { 500L }, 1L, 2, 64, intSpill, out _);
                noCruise.CommitSpilledPages(intSpill, new[] { new List<BEpsilonBufferPageRef> { new(490, 0, 2 * mb, 1) } }, new long[1], new[] { 2 * mb }, false);
                Assert.Null(noCruise.TryTakeNextBucketImmediate());
                ord.Clear();
                noCruise.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 10L, -1L, 0, 1) },
                    new List<long> { 10L, 20L, 30L },
                    parentId: 500L,
                    groupSize: 2,
                    ord);
                sp.Clear();
                noCruise.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                noCruise.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(491, 0, 1 * mb, 1) } }, new long[1], new[] { 1 * mb }, false);
                var noCruiseTaken = noCruise.TryTakeNextBucketImmediate();
                Assert.NotNull(noCruiseTaken);
                Assert.Equal(8 * mb, noCruiseTaken!.ByteSize);
                noCruise.ReleaseInFlightBytes(noCruiseTaken.ByteSize, noCruiseTaken);
                noCruise.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void MultiLevelCruiseStart_IncludesInternalBucketThresholdsAndOrderedGroupCount()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb, internalFlushBytes: 32 * mb)
                {
                    TimestampProviderForTests = () => Stopwatch.Frequency * 100L
                };
                // Sixteen committed groups plus one pending ordered group keep activeGroups above 16.
                var extraPending = new List<BEpsilonSpillWorkItem>();
                long extraPendingBytes = 0;
                for (int i = 0; i < 16; i++)
                {
                    long firstChild = 100L + i * 3;
                    var ord = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        slices,
                        new() { (0, firstChild, -1L, 0, 1), (0, firstChild + 1, firstChild, 0, 1), (0, firstChild + 2, firstChild + 1, 0, 1) },
                        new() { firstChild, firstChild + 1, firstChild + 2 },
                        5000L + i,
                        3,
                        ord);
                    var sp = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                    buckets.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(1000L + i, 0, 10 * mb, 3) } }, new long[1], new[] { 10 * mb }, false);
                }
                {
                    long firstChild = 100L + 16 * 3;
                    var ord = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        slices,
                        new() { (0, firstChild, -1L, 0, 1), (0, firstChild + 1, firstChild, 0, 1), (0, firstChild + 2, firstChild + 1, 0, 1) },
                        new() { firstChild, firstChild + 1, firstChild + 2 },
                        5016L,
                        3,
                        ord);
                    buckets.RefreshOrderAndDetachSpillWork(ord, extraPending, out extraPendingBytes);
                }
                var intSpill = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(slices, new() { (0, 500L, -1L, 0, 1) }, new() { 500L }, 1L, 2, 64, intSpill, out _);
                buckets.CommitSpilledPages(intSpill, new[] { new List<BEpsilonBufferPageRef> { new(2000L, 0, 2 * mb, 1) } }, new long[1], new[] { 2 * mb }, false);

                try
                {
                    // Internal threshold and ordered group count keep cruise off.
                    Assert.Null(buckets.TryTakeNextBucketImmediate());
                    buckets.AssertIncrementalCountersConsistentForTests();
                }
                finally
                {
                    buckets.RollbackPendingSpillBytes(extraPendingBytes, extraPending);
                    buckets.FreeAllPages(null);
                }
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void UniformTwoBucketRefill_AfterOneDrain_PreservesElevatorFloor()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var buckets = new BEpsilonSiblingBuckets(32 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 128 * mb)
                {
                    TimestampProviderForTests = () => Stopwatch.Frequency * 100L
                };

                void CommitUniformPair(long bytes, long firstPageId)
                {
                    var ord = new List<long>();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 0, 1) }, new() { 10L, 20L }, 1L, 1, ord);
                    var sp = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                    buckets.CommitSpilledPages(
                        sp,
                        new[]
                        {
                            new List<BEpsilonBufferPageRef> { new(firstPageId, 0, bytes, 1) },
                            new List<BEpsilonBufferPageRef> { new(firstPageId + 1, 0, bytes, 1) }
                        },
                        new long[2],
                        new[] { bytes, bytes },
                        false);
                }

                CommitUniformPair(218 * mb, 10);
                var first = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(first);
                Assert.Equal(218 * mb, first!.ByteSize);

                // Uniform post-drain refill across both buckets.
                CommitUniformPair(16 * mb, 12);
                buckets.ReleaseInFlightBytes(first.ByteSize, first);

                // Remaining bucket stays buffered below the elevator floor.
                Assert.Null(buckets.TryTakeNextBucketImmediate());
                buckets.AssertIncrementalCountersConsistentForTests();
                buckets.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void PendingInternalSpillFromDetach_ActivatesMultiLevelDrainPolicy()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 256);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 4) };
                long fakeTicks = Stopwatch.Frequency * 100L;
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => fakeTicks
                };
                var ord = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new() { (0, 10L, -1L, 0, 1), (0, 20L, 10L, 1, 1), (0, 30L, 20L, 2, 1), (0, 40L, 30L, 3, 1) },
                    new() { 10L, 20L, 30L, 40L },
                    1L,
                    1,
                    ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                buckets.CommitSpilledPages(
                    sp,
                    Enumerable.Range(0, 4).Select(i => new List<BEpsilonBufferPageRef> { new(1 + i, 0, 40 * mb, 100) }).ToArray(),
                    new long[4],
                    new[] { 40 * mb, 40 * mb, 40 * mb, 40 * mb },
                    false);
                Assert.Null(buckets.TryTakeNextBucketImmediate());

                // Root-flush internal slices detached into a pending spill.
                buckets.AttachRoutedInternalSlices(slices, new() { (0, 500L, -1L, 0, 1) }, -1L, 2, new List<BEpsilonBucket>(), new HashSet<long>());
                Assert.Null(buckets.TryTakeNextBucketImmediate());
                var l2Spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), l2Spill, out long l2PendingBytes);
                try
                {
                    Assert.Single(l2Spill);
                    Assert.Equal(2, l2Spill[0].Target.HeightAboveLeaves);
                    Assert.Equal(1, l2Spill[0].Target.PendingSpillCount);
                    var pendingTaken = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(pendingTaken);
                    Assert.Equal(40 * mb, pendingTaken!.ByteSize);
                    buckets.ReleaseInFlightBytes(pendingTaken.ByteSize, pendingTaken);
                }
                finally
                {
                    buckets.RollbackPendingSpillBytes(l2PendingBytes, l2Spill);
                    buckets.FreeAllPages(null);
                }
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void HotRangeChange_AfterAnotherHotRangeDrain_PreservesSkewPreemption()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => Stopwatch.Frequency * 100L
                };
                long pageId = 1;

                void Commit(long[] bucketIds, long bytes)
                {
                    var routing = new List<(int, long, long, int, int)>(bucketIds.Length);
                    foreach (long id in bucketIds)
                    {
                        routing.Add((0, id, id == 10L ? -1L : id - 10L, 0, 1));
                    }
                    var ord = new List<long>();
                    buckets.AttachRoutedToL1Buckets(slices, routing, new() { 10L, 20L, 30L, 40L }, 1L, 1, ord);
                    var sp = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                    Assert.Equal(bucketIds.Length, sp.Count);
                    var pages = sp.Select(_ => new List<BEpsilonBufferPageRef> { new(pageId++, 0, bytes, 1) }).ToArray();
                    buckets.CommitSpilledPages(sp, pages, new long[sp.Count], Enumerable.Repeat(bytes, sp.Count).ToArray(), false);
                }

                Commit(new[] { 10L, 20L, 30L, 40L }, 4 * mb);
                Assert.Null(buckets.TryTakeNextBucketImmediate());

                // First hot range preempts and drains.
                Commit(new[] { 10L }, 26 * mb);
                var firstHot = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(firstHot);
                Assert.Equal(30 * mb, firstHot!.ByteSize);
                buckets.ReleaseInFlightBytes(firstHot.ByteSize, firstHot);

                // Second hot range preempts after the first has drained.
                Commit(new[] { 20L }, 26 * mb);
                var secondHot = buckets.TryTakeNextBucketImmediate();
                if (secondHot != null)
                {
                    buckets.ReleaseInFlightBytes(secondHot.ByteSize, secondHot);
                }
                Assert.NotNull(secondHot);
                Assert.Equal(30 * mb, secondHot!.ByteSize);

                // Third hot range also preempts after the second has drained.
                Commit(new[] { 30L }, 26 * mb);
                var thirdHot = buckets.TryTakeNextBucketImmediate();
                if (thirdHot != null)
                {
                    buckets.ReleaseInFlightBytes(thirdHot.ByteSize, thirdHot);
                }
                Assert.NotNull(thirdHot);
                Assert.Equal(30 * mb, thirdHot!.ByteSize);
                buckets.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void BalancedBucketRefill_WithSeparateInitialCommits_PreservesElevatorFloor()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var buckets = new BEpsilonSiblingBuckets(32 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 128 * mb)
                {
                    TimestampProviderForTests = () => Stopwatch.Frequency * 100L
                };

                void CommitOne(long bucketId, long bytes, long pageId)
                {
                    var ord = new List<long>();
                    buckets.AttachRoutedToL1Buckets(slices, new() { (0, bucketId, bucketId == 10L ? -1L : 10L, 0, 1) }, new() { 10L, 20L }, 1L, 1, ord);
                    var sp = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                    Assert.Single(sp);
                    buckets.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(pageId, 0, bytes, 1) } }, new long[1], new[] { bytes }, false);
                }

                // Separate initial commits to two balanced buckets.
                CommitOne(10L, 218 * mb, 10);
                CommitOne(20L, 218 * mb, 11);
                var first = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(first);
                Assert.Equal(218 * mb, first!.ByteSize);

                // Separate equal post-drain refill commits keep the remaining bucket buffered.
                CommitOne(10L, 16 * mb, 12);
                CommitOne(20L, 16 * mb, 13);
                buckets.ReleaseInFlightBytes(first.ByteSize, first);

                var second = buckets.TryTakeNextBucketImmediate();
                if (second != null)
                {
                    buckets.ReleaseInFlightBytes(second.ByteSize, second);
                }
                Assert.Null(second);
                buckets.AssertIncrementalCountersConsistentForTests();
                buckets.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void ConcurrentHotBuckets_DrainSequentiallyWithoutNewCommits()
        {
            const long mb = 1024L * 1024L;
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, _allocator!, 64);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var buckets = new BEpsilonSiblingBuckets(4 * mb, 512 * mb, 240 * 1024, maxGroupFlushBytes: 12 * mb)
                {
                    TimestampProviderForTests = () => Stopwatch.Frequency * 100L
                };
                var routed = Enumerable.Range(0, 10).Select(i => (0, 10L + i, i == 0 ? -1L : 9L + i, 0, 1)).ToList();
                var children = Enumerable.Range(0, 10).Select(i => 10L + i).ToList();
                var ord = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, routed, children, 1L, 1, ord);
                var sp = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(ord, sp, out _);
                var sizes = new[] { 30 * mb, 28 * mb, 26 * mb, 1 * mb, 1 * mb, 1 * mb, 1 * mb, 1 * mb, 1 * mb, 1 * mb };
                var pages = sizes.Select((s, idx) => new List<BEpsilonBufferPageRef> { new(100 + idx, 0, s, 10) }).ToArray();
                buckets.CommitSpilledPages(sp, pages, new long[10], sizes, false);

                // Three hot buckets preempt back-to-back via previous-epoch fallback before remaining cold peers hold.
                foreach (long expected in new[] { 30 * mb, 28 * mb, 26 * mb })
                {
                    var hot = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(hot);
                    Assert.Equal(expected, hot!.ByteSize);
                    buckets.ReleaseInFlightBytes(hot.ByteSize, hot);
                    buckets.AssertIncrementalCountersConsistentForTests();
                }
                Assert.Null(buckets.TryTakeNextBucketImmediate());
                buckets.FreeAllPages(null);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }
    }
}
