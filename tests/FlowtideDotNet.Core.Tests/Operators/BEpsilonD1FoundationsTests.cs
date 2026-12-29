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
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonD1FoundationsTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), $"ft_beps_d1_{Guid.NewGuid():N}");
        private StateManagerSync<object>? _stateManager;
        private FileCachePersistentStorage? _persistentStorage;
        private Meter? _meter;
        private StreamMemoryManager? _streamMemory;
        private OperatorMemoryManager? _allocator;

        public async Task InitializeAsync()
        {
            Directory.CreateDirectory(_directory);
            _persistentStorage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "p") });
            _meter = new Meter($"beps_d1_{Guid.NewGuid():N}");
            _streamMemory = new StreamMemoryManager($"beps_d1_{Guid.NewGuid():N}");
            _allocator = new OperatorMemoryManager("beps_d1", "op1", _meter, _streamMemory);
            _stateManager = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = _persistentStorage,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024
                },
                NullLoggerFactory.Instance,
                _meter,
                "beps_d1_test",
                GlobalMemoryManager.Instance);
            await _stateManager.InitializeAsync();
        }

        public async Task DisposeAsync()
        {
            _stateManager?.Dispose();
            _persistentStorage?.Dispose();
            _meter?.Dispose();
            if (Directory.Exists(_directory))
            {
                try { Directory.Delete(_directory, true); } catch { }
            }
            await Task.CompletedTask;
        }

        private static EventBatchWeighted CreateIntIntStringBatch(
            IReadOnlyList<(long K0, long? K1, string Val, int Weight)> rows,
            IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var c2 = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                c0.Add(new Int64Value(rows[i].K0));
                if (rows[i].K1.HasValue)
                {
                    c1.Add(new Int64Value(rows[i].K1!.Value));
                }
                else
                {
                    c1.Add(NullValue.Instance);
                }
                c2.Add(new StringValue(rows[i].Val));
                weights.Add(rows[i].Weight);
                iterations.Add(0);
            }
            var batch = new EventBatchWeighted(weights, iterations, new EventBatchData([c0, c1, c2]));
            batch.Rent(1);
            return batch;
        }

        private BEpsilonIncomingBatch WrapIncoming(EventBatchWeighted batch, int[] keyCols, long estimatedBytes)
        {
            int count = batch.Count;
            var rawIndices = new int[count];
            for (int i = 0; i < count; i++)
            {
                rawIndices[i] = i;
            }
            var dvA = new DataValueContainer();
            var dvB = new DataValueContainer();
            Array.Sort(rawIndices, (a, b) =>
            {
                for (int k = 0; k < keyCols.Length; k++)
                {
                    batch.EventBatchData.Columns[keyCols[k]].GetValueAt(a, dvA, default);
                    batch.EventBatchData.Columns[keyCols[k]].GetValueAt(b, dvB, default);
                    int cmp = FlowtideDotNet.Core.ColumnStore.Comparers.DataValueComparer.CompareTo(dvA, dvB);
                    if (cmp != 0) return cmp;
                }
                return 0;
            });
            var idx = new PrimitiveList<int>(_allocator!, Math.Max(1, count));
            var w = new PrimitiveList<int>(_allocator!, Math.Max(1, count));
            for (int i = 0; i < count; i++)
            {
                idx.Add(rawIndices[i]);
                w.Add(batch.Weights[rawIndices[i]]);
            }
            batch.Rent(1);
            return new BEpsilonIncomingBatch(batch, batch.EventBatchData, idx, w, count, estimatedBytes);
        }

        private static bool[] GetCursorKey1IsInt64Flags(BEpsilonPageMerger merger)
        {
            var cursorsField = typeof(BEpsilonPageMerger).GetField("_cursors", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var countField = typeof(BEpsilonPageMerger).GetField("_cursorCount", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var cursors = (Array)cursorsField.GetValue(merger)!;
            int count = (int)countField.GetValue(merger)!;
            var key1FlagField = cursors.GetType().GetElementType()!.GetField("Key1IsInt64", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)!;
            var result = new bool[count];
            for (int i = 0; i < count; i++)
            {
                result[i] = (bool)key1FlagField.GetValue(cursors.GetValue(i)!)!;
            }
            return result;
        }

        private static Dictionary<long, BEpsilonBucket> GetBucketsMap(BEpsilonSiblingBuckets siblingBuckets)
        {
            var field = typeof(BEpsilonSiblingBuckets).GetField("_buckets", BindingFlags.Instance | BindingFlags.NonPublic)!;
            return (Dictionary<long, BEpsilonBucket>)field.GetValue(siblingBuckets)!;
        }

        private async Task<(List<BEpsilonBufferPageRef> Pages, long Rows, long Bytes, Dictionary<(long, string), long> Expected)> SpillFortyPartialPagesAndStealAsync(
            BEpsilonTreeStage stage,
            IMemoryAllocator opAlloc,
            int keyBaseOffset = 0)
        {
            var expected = new Dictionary<(long, string), long>();
            for (int flush = 0; flush < 40; flush++)
            {
                var c0 = Column.Create(opAlloc);
                var c1 = Column.Create(opAlloc);
                var weights = new PrimitiveList<int>(opAlloc, 4);
                var iters = new PrimitiveList<uint>(opAlloc, 4);
                for (int r = 0; r < 4; r++)
                {
                    long k = keyBaseOffset + flush * 10L + r;
                    string v = $"p_{keyBaseOffset}_{flush}_{r}";
                    c0.Add(new Int64Value(k));
                    c1.Add(new StringValue(v));
                    weights.Add(1);
                    iters.Add(0);
                    expected[(k, v)] = 1;
                }
                var batch = new EventBatchWeighted(weights, iters, new EventBatchData([c0, c1]));
                batch.Rent(1);
                try
                {
                    stage.AddBatch(batch, 512);
                }
                finally { batch.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, _allocator!, CancellationToken.None);
            }

            var stolen = new List<BEpsilonWorkItem>();
            var probeCol = Column.Create(opAlloc);
            probeCol.Add(new Int64Value(keyBaseOffset));
            var probe = new EventBatchData([probeCol]);
            try
            {
                Assert.True(stage.TryStealOverlappingBuckets(probe, [0], new[] { 0 }, new DataValueContainer(), stolen, out bool fullFlush, out Task? wait));
                Assert.False(fullFlush);
                Assert.Null(wait);
            }
            finally { probe.Dispose(); }

            var pages = new List<BEpsilonBufferPageRef>();
            long rows = 0;
            long bytes = 0;
            foreach (var s in stolen)
            {
                pages.AddRange(s.Pages);
                rows += s.RowCount;
                bytes += s.ByteSize;
                stage.ReleaseInFlightBytes(s.ByteSize);
            }
            Assert.Equal(40, pages.Count);
            return (pages, rows, bytes, expected);
        }

        [Fact]
        public void RecordWarmBatchIfProgress_DetectsProgressInvalidIdsAndEvictionThrash()
        {
            HashSet<long>? warmed = null;

            Assert.False(BEpsilonTreeStage.RecordWarmBatchIfProgress(new List<long>(), ref warmed));
            Assert.Null(warmed);

            Assert.False(BEpsilonTreeStage.RecordWarmBatchIfProgress(new List<long> { 10, -1 }, ref warmed));
            Assert.Null(warmed);

            Assert.True(BEpsilonTreeStage.RecordWarmBatchIfProgress(new List<long> { 10, 20 }, ref warmed));
            Assert.NotNull(warmed);
            Assert.Equal(2, warmed!.Count);

            // Distinct nodes at the next tree level represent forward progress.
            Assert.True(BEpsilonTreeStage.RecordWarmBatchIfProgress(new List<long> { 30, 40 }, ref warmed));
            Assert.Equal(4, warmed!.Count);

            // Re-seeing any previously warmed ID indicates cache eviction thrash and must stop immediately.
            Assert.False(BEpsilonTreeStage.RecordWarmBatchIfProgress(new List<long> { 50, 20 }, ref warmed));
            Assert.DoesNotContain(50, warmed!);
        }

        private sealed class CancelingWarmRouter : IBPlusTreeKeyRouter<ColumnRowReference>
        {
            private readonly CancellationTokenSource _cts;
            public int WarmCalls { get; private set; }

            public CancelingWarmRouter(CancellationTokenSource cts) => _cts = cts;

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
                => ValueTask.FromResult((nodeId, 1, 0));

            public ValueTask WarmRoutingNodeAsync(long pageId)
            {
                WarmCalls++;
                _cts.Cancel();
                return ValueTask.CompletedTask;
            }
        }

        [Fact]
        public async Task WarmKeyRouterNodesAsync_ObservesCancellationTokenAcrossColdBatch()
        {
            var client = _stateManager!.GetOrCreateClient($"d1_warm_cancel_{Guid.NewGuid():N}");
            await using var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"d1_wc_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 4096,
                globalMaxBufferedBytes: 1024 * 1024,
                bufferPageTargetBytes: 1024,
                TaskScheduler.Default);

            using var cts = new CancellationTokenSource();
            var router = new CancelingWarmRouter(cts);
            stage.SetKeyRouter(router);

            await Assert.ThrowsAsync<OperationCanceledException>(async () =>
                await stage.WarmKeyRouterNodesAsync(new List<long> { 10, 20, 30, 40, 50 }, cts.Token));
            Assert.Equal(1, router.WarmCalls);

            // Already-canceled token stops before even a single-page warm.
            await Assert.ThrowsAsync<OperationCanceledException>(async () =>
                await stage.WarmKeyRouterNodesAsync(new List<long> { 99 }, cts.Token));
            Assert.Equal(1, router.WarmCalls);
        }

        [Fact]
        public async Task PrepareBucketAsync_SingleItemWithFortyPartialPagesWithinBaseBudget_SkipsPass1Compaction()
        {
            var client = _stateManager!.GetOrCreateClient($"d1_extrabytes40_{Guid.NewGuid():N}");
            using var opStreamMem = new StreamMemoryManager($"d1_eb40_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("d1_eb40", "op_merge", _meter!, opStreamMem);
            await using (var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"d1_eb40_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 128 * 1024,
                TaskScheduler.Default))
            {
                var (pages, rows, bytes, expected) = await SpillFortyPartialPagesAndStealAsync(stage, opAlloc);
                Assert.True(bytes <= 32L * 128 * 1024);

                var actual = new Dictionary<(long, string), long>();
                var dv = new DataValueContainer();
                await stage.DrainWorkItemDirectAsync(
                    new BEpsilonWorkItem(pages, rows, bytes),
                    (chunk, ct) =>
                    {
                        for (int r = 0; r < chunk.Count; r++)
                        {
                            chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                            long k = dv.AsLong;
                            chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                            string v = dv.AsString.ToString();
                            actual[(k, v)] = (actual.TryGetValue((k, v), out long cur) ? cur : 0) + chunk.Weights[r];
                        }
                        return Task.CompletedTask;
                    },
                    opAlloc,
                    CancellationToken.None);

                // Base code leased extraBytes == 0, treated that as failure and ran Pass-1 here.
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
                Assert.Equal(expected.Count, actual.Count);
                foreach (var kv in expected)
                {
                    Assert.True(actual.TryGetValue(kv.Key, out long got));
                    Assert.Equal(kv.Value, got);
                }
            }
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task PrepareBucketAsync_ExtraBytesLease_HandlesGrantDenialAndReadFailureRelease()
        {
            var client = _stateManager!.GetOrCreateClient($"d1_lease_{Guid.NewGuid():N}");
            var budget = Assert.IsAssignableFrom<IStreamMergeMemoryBudget>(client);
            using var opStreamMem = new StreamMemoryManager($"d1_lease_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("d1_lease", "op_merge", _meter!, opStreamMem);
            const long baseDirectBytes = 32L * 128 * 1024;
            const long extraBytes = 1024L * 1024;

            await using (var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"d1_lease_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256,
                l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 128 * 1024,
                TaskScheduler.Default))
            {
                // 1. Grant + release when ByteSize > baseDirectBytes.
                var (pages1, rows1, _, expected1) = await SpillFortyPartialPagesAndStealAsync(stage, opAlloc, keyBaseOffset: 0);
                long observedInUseDuringDrain = 0;
                var actual1 = new Dictionary<(long, string), long>();
                var dv = new DataValueContainer();
                await stage.DrainWorkItemDirectAsync(
                    new BEpsilonWorkItem(pages1, rows1, baseDirectBytes + extraBytes),
                    (chunk, ct) =>
                    {
                        observedInUseDuringDrain = Math.Max(observedInUseDuringDrain, budget.MergeMemoryInUseBytes);
                        for (int r = 0; r < chunk.Count; r++)
                        {
                            chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                            long k = dv.AsLong;
                            chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                            actual1[(k, dv.AsString.ToString())] = chunk.Weights[r];
                        }
                        return Task.CompletedTask;
                    },
                    opAlloc,
                    CancellationToken.None);

                Assert.Equal(extraBytes, observedInUseDuringDrain);
                Assert.Equal(0L, budget.MergeMemoryInUseBytes);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
                Assert.Equal(expected1, actual1);

                // 2. Budget denial forces Pass-1 compaction while preserving every row.
                var (pages2, rows2, _, expected2) = await SpillFortyPartialPagesAndStealAsync(stage, opAlloc, keyBaseOffset: 10_000);
                long fullBudget = budget.MergeMemoryBudgetBytes;
                Assert.True(budget.TryAcquireMergeMemory(fullBudget));
                try
                {
                    var actual2 = new Dictionary<(long, string), long>();
                    await stage.DrainWorkItemDirectAsync(
                        new BEpsilonWorkItem(pages2, rows2, baseDirectBytes + extraBytes),
                        (chunk, ct) =>
                        {
                            for (int r = 0; r < chunk.Count; r++)
                            {
                                chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                                long k = dv.AsLong;
                                chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                                actual2[(k, dv.AsString.ToString())] = chunk.Weights[r];
                            }
                            return Task.CompletedTask;
                        },
                        opAlloc,
                        CancellationToken.None);

                    Assert.True(stage.Pass1CompactionCountForTests >= 1);
                    Assert.Equal(expected2, actual2);
                }
                finally
                {
                    budget.ReleaseMergeMemory(fullBudget);
                }
                Assert.Equal(0L, budget.MergeMemoryInUseBytes);

                // 3. Cancellation/failure inside ReadPagesAsync after lease acquisition releases extraBytes in catch.
                var (pages3, rows3, _, _) = await SpillFortyPartialPagesAndStealAsync(stage, opAlloc, keyBaseOffset: 20_000);
                using var canceledCts = new CancellationTokenSource();
                canceledCts.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    await stage.DrainWorkItemDirectAsync(
                        new BEpsilonWorkItem(pages3, rows3, baseDirectBytes + extraBytes),
                        (_, _) => Task.CompletedTask,
                        opAlloc,
                        canceledCts.Token));
                Assert.Equal(0L, budget.MergeMemoryInUseBytes);
            }
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ComputeMaxRowsPerPage_AppliesTwentyFivePercentHeadroom()
        {
            var client = _stateManager!.GetOrCreateClient($"d1_rowcap_{Guid.NewGuid():N}");
            await using var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"d1_rc_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 1024,
                l1FlushBytes: 4096,
                globalMaxBufferedBytes: 1024 * 1024,
                bufferPageTargetBytes: 240 * 1024,
                TaskScheduler.Default);

            var method = typeof(BEpsilonTreeStage).GetMethod("ComputeMaxRowsPerPage", BindingFlags.Instance | BindingFlags.NonPublic)!;
            // 240 KiB = 245,760 B; +25% = 307,200 B; avgRowBytes = 100 -> 3,072 (base without headroom would be 2,457).
            int maxRows = (int)method.Invoke(stage, new object[] { 100_000L, 1_000L })!;
            Assert.Equal(3072, maxRows);
        }

        [Fact]
        public void SiblingBuckets_ComputeGroupSize_AndBoundaryAbsorption_AvoidPowerOfTwoJumpAndOrphans()
        {
            // Non-power-of-two ComputeGroupSize with 75% page target.
            var prodBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4 * 1024 * 1024, globalMaxBufferedBytes: 64 * 1024 * 1024, bufferPageTargetBytes: 240 * 1024);
            // minBucketBytes = 180 KiB; childCount = 100, parentBytes = 6 MiB -> raw = ceil(100 * 180 / 6144) = 3 (not rounded up to 4).
            Assert.Equal(3, prodBuckets.ComputeGroupSize(parentBytes: 6L * 1024 * 1024, childCount: 100));
            // Clamped to maxGroup = 128.
            Assert.Equal(128, prodBuckets.ComputeGroupSize(parentBytes: 64 * 1024, childCount: 10_000));

            // Test left-edge short unmapped run absorption into nextGroup AND long unmapped run creating a new bucket.
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 256 * 1024, bufferPageTargetBytes: 1024);
            var batch1 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a", 1), (20L, (long?)2L, "b", 1), (30L, (long?)3L, "c", 1), (40L, (long?)4L, "d", 1)
            }, _allocator!);
            var batch2 = CreateIntIntStringBatch(new[]
            {
                (5L, (long?)0L, "l0", 1), (6L, (long?)0L, "l1", 1),
                (10L, (long?)1L, "a2", 1), (20L, (long?)2L, "b2", 1), (30L, (long?)3L, "c2", 1), (40L, (long?)4L, "d2", 1),
                (50L, (long?)5L, "r0", 1), (60L, (long?)6L, "r1", 1), (70L, (long?)7L, "r2", 1)
            }, _allocator!);
            try
            {
                using var inc1 = WrapIncoming(batch1, [0, 1, 2], 400);
                using var inc2 = WrapIncoming(batch2, [0, 1, 2], 900);

                // Round 1: 1 full bucket of groupSize=4 covering [10,20,30,40].
                var slices1 = new List<BEpsilonMemSlice> { new(inc1, 0, 4) };
                var routed1 = new List<(int, long, long, int, int)>
                {
                    (0, 10, -1, 0, 1), (0, 20, 10, 1, 1), (0, 30, 20, 2, 1), (0, 40, 30, 3, 1)
                };
                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices1, routed1, new List<long> { 10, 20, 30, 40, 50, 60, 70 }, parentId: 1, groupSize: 4, order1);
                Assert.Single(order1);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                buckets.CommitSpilledPages(spill1, new[] { new List<BEpsilonBufferPageRef> { new(5001, 0, 400, 4) } }, new long[1], false);

                // Round 2:
                // - 2 unmapped left children [5, 6] (runLen=2 <= shortRunLimit=2, 4+2 <= absorbCap=6) -> absorbed into nextGroup [10..40].
                // - 3 unmapped right children [50, 60, 70] (runLen=3 > shortRunLimit=2) -> spawns a 2nd bucket cleanly.
                var children2 = new List<long> { 5, 6, 10, 20, 30, 40, 50, 60, 70 };
                var slices2 = new List<BEpsilonMemSlice> { new(inc2, 0, 9) };
                var routed2 = new List<(int, long, long, int, int)>(9);
                for (int i = 0; i < children2.Count; i++)
                {
                    routed2.Add((0, children2[i], i == 0 ? -1 : children2[i - 1], i, 1));
                }
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices2, routed2, children2, parentId: 1, groupSize: 4, order2);
                Assert.Equal(2, order2.Count);
                Assert.Equal(2, buckets.BucketCount);

                var map = GetBucketsMap(buckets);
                Assert.Equal(new long[] { 5, 6, 10, 20, 30, 40 }, map[order2[0]].MemberChildIds.OrderBy(x => x).ToArray());
                Assert.Equal(new long[] { 50, 60, 70 }, map[order2[1]].MemberChildIds.OrderBy(x => x).ToArray());

                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order2, spill2, out _);
                buckets.CommitSpilledPages(
                    spill2,
                    new[]
                    {
                        new List<BEpsilonBufferPageRef> { new(5002, 1, 600, 6) },
                        new List<BEpsilonBufferPageRef> { new(5003, 1, 300, 3) }
                    },
                    new long[2],
                    true);

                int drainedCount = 0;
                while (buckets.TryTakeNextBucketImmediate() is { } item)
                {
                    drainedCount += item.Pages.Count;
                    buckets.ReleaseInFlightBytes(item.ByteSize);
                }
                Assert.Equal(3, drainedCount);
                Assert.Equal(0, buckets.TotalBufferedBytes);
            }
            finally
            {
                batch1.Return();
                batch2.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_TrailingBoundarySplit_AbsorbsIntoPreviousFullBucket()
        {
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 256 * 1024, bufferPageTargetBytes: 1024);
            var batch1 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a", 1), (20L, (long?)2L, "b", 1),
                (30L, (long?)3L, "c", 1), (40L, (long?)4L, "d", 1)
            }, _allocator!);
            var batch2 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a2", 1), (20L, (long?)2L, "b2", 1),
                (30L, (long?)3L, "c2", 1), (40L, (long?)4L, "d2", 1), (45L, (long?)4L, "split", 1)
            }, _allocator!);
            try
            {
                using var inc1 = WrapIncoming(batch1, [0, 1, 2], 400);
                using var inc2 = WrapIncoming(batch2, [0, 1, 2], 500);
                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(inc1, 0, 4) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 20, 10, 1, 1), (0, 30, 20, 2, 1), (0, 40, 30, 3, 1) },
                    new List<long> { 10, 20, 30, 40 }, parentId: 1, groupSize: 4, order1);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                buckets.CommitSpilledPages(spill1, new[] { new List<BEpsilonBufferPageRef> { new(7101, 0, 400, 4) } }, new long[1], false);

                // A trailing split has no next bucket or mapped successor to mask previous-bucket absorption.
                var children2 = new List<long> { 10, 20, 30, 40, 45 };
                var routed2 = children2.Select((id, i) => (0, id, i == 0 ? -1L : children2[i - 1], i, 1)).ToList();
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(inc2, 0, 5) }, routed2, children2,
                    parentId: 1, groupSize: 4, order2);

                Assert.Single(order2);
                Assert.Equal(order1[0], order2[0]);
                Assert.Equal(children2.ToArray(), GetBucketsMap(buckets)[order2[0]].MemberChildIds.OrderBy(x => x).ToArray());
            }
            finally
            {
                batch1.Return();
                batch2.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_InteriorSplitBeyondAbsorbCap_AbsorbsAllSplitChildrenIntoEnclosingBucket()
        {
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 256 * 1024, bufferPageTargetBytes: 1024);
            var b1 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a", 1), (20L, (long?)2L, "b", 1), (30L, (long?)3L, "c", 1), (40L, (long?)4L, "d", 1)
            }, _allocator!);
            var b2 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a", 1), (15L, (long?)1L, "s1", 1), (20L, (long?)2L, "b", 1), (22L, (long?)2L, "s2", 1),
                (25L, (long?)2L, "s3", 1), (30L, (long?)3L, "c", 1), (35L, (long?)3L, "s4", 1), (40L, (long?)4L, "d", 1)
            }, _allocator!);
            try
            {
                using var inc1 = WrapIncoming(b1, [0, 1, 2], 400);
                using var inc2 = WrapIncoming(b2, [0, 1, 2], 800);

                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(inc1, 0, 4) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 20, 10, 1, 1), (0, 30, 20, 2, 1), (0, 40, 30, 3, 1) },
                    new List<long> { 10, 20, 30, 40 },
                    parentId: 1,
                    groupSize: 4,
                    order1);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                buckets.CommitSpilledPages(spill1, new[] { new List<BEpsilonBufferPageRef> { new(7001, 0, 400, 4) } }, new long[1], false);

                // 4 interior splits push member count to 8 > absorbCap (6), isolating Case 1 interior absorption.
                var children2 = new List<long> { 10, 15, 20, 22, 25, 30, 35, 40 };
                var routed2 = new List<(int, long, long, int, int)>(8);
                for (int i = 0; i < children2.Count; i++)
                {
                    routed2.Add((0, children2[i], i == 0 ? -1 : children2[i - 1], i, 1));
                }
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(new List<BEpsilonMemSlice> { new(inc2, 0, 8) }, routed2, children2, parentId: 1, groupSize: 4, order2);

                Assert.Single(order2);
                Assert.Equal(1, buckets.BucketCount);
                var map = GetBucketsMap(buckets);
                Assert.Equal(children2.ToArray(), map[order2[0]].MemberChildIds.OrderBy(x => x).ToArray());
            }
            finally
            {
                b1.Return();
                b2.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_InteriorOrphanHealing_MergesPagesAndKeyBounds_AndRespectsCapsAndPendingSpill()
        {
            // Part A + B: curIsInteriorToPrev heals an interleaved orphan (merging pages + key bounds), blocked while PendingSpillCount > 0.
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 256 * 1024, bufferPageTargetBytes: 1024, trackKeyBounds: true);
            var bA = CreateIntIntStringBatch(new[] { (10L, (long?)1L, "a", 1), (40L, (long?)4L, "d", 1) }, _allocator!);
            var bB = CreateIntIntStringBatch(new[] { (25L, (long?)2L, "mid", 1) }, _allocator!);
            var bAll = CreateIntIntStringBatch(new[] { (10L, (long?)1L, "a2", 1), (25L, (long?)2L, "m2", 1), (40L, (long?)4L, "d2", 1) }, _allocator!);
            try
            {
                using var incA = WrapIncoming(bA, [0, 1, 2], 200);
                using var incB = WrapIncoming(bB, [0, 1, 2], 100);
                using var incAll = WrapIncoming(bAll, [0, 1, 2], 300);

                // Create enclosing bucket A covering [10, 40].
                var oA = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incA, 0, 2) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 40, 10, 1, 1) },
                    new List<long> { 10, 40 },
                    parentId: 1,
                    groupSize: 4,
                    oA);
                var spA = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(oA, spA, out _);
                buckets.CommitSpilledPages(
                    spA,
                    new[] { new List<BEpsilonBufferPageRef> { new(8001, 0, 200, 2) } },
                    new long[1],
                    null,
                    false,
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(10) } },
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(40) } });

                // Create interleaved orphan bucket B covering [25] with PendingSpillCount = 1 first.
                var oB = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incB, 0, 1) },
                    new List<(int, long, long, int, int)> { (0, 25, -1, 0, 1) },
                    new List<long> { 25 },
                    parentId: 1,
                    groupSize: 1,
                    oB);
                var spB = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(oB, spB, out _);

                // While B has PendingSpillCount == 1, healing merge into A must NOT occur.
                var oPending = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incAll, 0, 3) },
                    new List<(int, long, long, int, int)>(),
                    new List<long> { 10, 25, 40 },
                    parentId: 1,
                    groupSize: 1,
                    oPending);
                Assert.Equal(2, buckets.BucketCount);

                // Commit B's page with key range [20, 30] and re-attach with groupSize == 1 -> curIsInteriorToPrev heals B into A!
                buckets.CommitSpilledPages(
                    spB,
                    new[] { new List<BEpsilonBufferPageRef> { new(8002, 0, 100, 1) } },
                    new long[1],
                    null,
                    false,
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(20) } },
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(50) } });

                var oHeal = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incAll, 0, 3) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 25, 10, 1, 1), (0, 40, 25, 2, 1) },
                    new List<long> { 10, 25, 40 },
                    parentId: 1,
                    groupSize: 1,
                    oHeal);
                Assert.Single(oHeal);
                Assert.Equal(1, buckets.BucketCount);
                var healed = GetBucketsMap(buckets)[oHeal[0]];
                Assert.Equal(2, healed.Pages.Count);
                Assert.Equal(new long[] { 10, 25, 40 }, healed.MemberChildIds.OrderBy(x => x).ToArray());
                Assert.Equal(10L, healed.MinKey![0].AsLong);
                Assert.Equal(50L, healed.MaxKey![0].AsLong);

                // Part C (F11): Normal merge cap stays threshold*2 (24 MiB), NOT 48 MiB, when not healing an interior orphan.
                var prodBuckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 4 * 1024 * 1024,
                    globalMaxBufferedBytes: 1024L * 1024 * 1024,
                    bufferPageTargetBytes: 240 * 1024,
                    maxGroupFlushBytes: 12 * 1024 * 1024);
                var oProd1 = new List<long>();
                prodBuckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incAll, 0, 3) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 25, 10, 1, 1) },
                    new List<long> { 10, 25, 40 },
                    parentId: 1,
                    groupSize: 1,
                    oProd1);
                var spProd = new List<BEpsilonSpillWorkItem>();
                prodBuckets.RefreshOrderAndDetachSpillWork(oProd1, spProd, out _);
                Assert.Equal(2, spProd.Count);
                var pages20MiB_A = Enumerable.Range(0, 84).Select(i => new BEpsilonBufferPageRef(9000 + i, 0, 250 * 1024, 100)).ToList();
                var pages20MiB_B = Enumerable.Range(0, 84).Select(i => new BEpsilonBufferPageRef(9200 + i, 0, 250 * 1024, 100)).ToList();
                prodBuckets.CommitSpilledPages(
                    spProd,
                    new[] { pages20MiB_A, pages20MiB_B },
                    new long[2],
                    new long[] { 20L * 1024 * 1024, 20L * 1024 * 1024 },
                    false);

                var oProd2 = new List<long>();
                prodBuckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incAll, 0, 3) },
                    new List<(int, long, long, int, int)>(),
                    new List<long> { 10, 25, 40 },
                    parentId: 1,
                    groupSize: 3,
                    oProd2);
                Assert.Equal(2, prodBuckets.BucketCount);
                prodBuckets.MarkDrainingToWatermark();
                var taken = prodBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(taken);
                Assert.True(taken!.ByteSize <= 24L * 1024 * 1024, $"Normal merge exceeded 2x threshold: {taken.ByteSize}");
                prodBuckets.ReleaseInFlightBytes(taken.ByteSize);

                // Part D: MaxMergedPages (512) blocks merging two 300-page buckets even when bytes are tiny.
                var pageCapBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 1024 * 1024, globalMaxBufferedBytes: 64 * 1024 * 1024, bufferPageTargetBytes: 1024);
                var oPc1 = new List<long>();
                pageCapBuckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incA, 0, 2) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 40, 10, 1, 1) },
                    new List<long> { 10, 40 },
                    parentId: 1,
                    groupSize: 1,
                    oPc1);
                var spPc = new List<BEpsilonSpillWorkItem>();
                pageCapBuckets.RefreshOrderAndDetachSpillWork(oPc1, spPc, out _);
                var p300A = Enumerable.Range(0, 300).Select(i => new BEpsilonBufferPageRef(10000 + i, 0, 64, 1)).ToList();
                var p300B = Enumerable.Range(0, 300).Select(i => new BEpsilonBufferPageRef(11000 + i, 0, 64, 1)).ToList();
                pageCapBuckets.CommitSpilledPages(spPc, new[] { p300A, p300B }, new long[2], false);

                var oPc2 = new List<long>();
                pageCapBuckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incA, 0, 2) },
                    new List<(int, long, long, int, int)>(),
                    new List<long> { 10, 40 },
                    parentId: 1,
                    groupSize: 4,
                    oPc2);
                Assert.Equal(2, pageCapBuckets.BucketCount);
            }
            finally
            {
                bA.Return();
                bB.Return();
                bAll.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_InteriorOrphanHealing_RejectsCombinedBytesAtHealingCap()
        {
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 256 * 1024, bufferPageTargetBytes: 1024);
            var batch = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "left", 1), (25L, (long?)2L, "orphan", 1), (40L, (long?)4L, "right", 1)
            }, _allocator!);
            try
            {
                using var incoming = WrapIncoming(batch, [0, 1, 2], 300);
                var enclosingOrder = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incoming, 0, 3) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 40, 10, 2, 1) },
                    new List<long> { 10, 40 }, parentId: 1, groupSize: 4, enclosingOrder);
                var enclosingSpill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(enclosingOrder, enclosingSpill, out _);
                buckets.CommitSpilledPages(enclosingSpill,
                    new[] { new List<BEpsilonBufferPageRef> { new(13001, 0, 4096, 2) } },
                    new long[1], new long[] { 4096 }, false);

                var orphanOrder = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incoming, 0, 3) },
                    new List<(int, long, long, int, int)> { (0, 25, -1, 1, 1) },
                    new List<long> { 25 }, parentId: 1, groupSize: 1, orphanOrder);
                var orphanSpill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(orphanOrder, orphanSpill, out _);
                buckets.CommitSpilledPages(orphanSpill,
                    new[] { new List<BEpsilonBufferPageRef> { new(13002, 0, 4096, 1) } },
                    new long[1], new long[] { 4096 }, false);

                // With group size one the healing cap is exactly 2 * 4096 bytes.
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice>(), new List<(int, long, long, int, int)>(),
                    new List<long> { 10, 25, 40 }, parentId: 1, groupSize: 1, order);

                Assert.Equal(2, buckets.BucketCount);
                Assert.Equal(new long[] { 10, 40 }, GetBucketsMap(buckets)[enclosingOrder[0]].MemberChildIds.OrderBy(x => x).ToArray());
                Assert.Equal(new long[] { 25 }, GetBucketsMap(buckets)[orphanOrder[0]].MemberChildIds.ToArray());
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_PrepareChildSpillWorkForCascade_AbsorbsInteriorAndBoundarySplits()
        {
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 256 * 1024, bufferPageTargetBytes: 1024);
            var b1 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a", 1), (20L, (long?)2L, "b", 1), (30L, (long?)3L, "c", 1), (40L, (long?)4L, "d", 1)
            }, _allocator!);
            var b2 = CreateIntIntStringBatch(new[]
            {
                (5L, (long?)0L, "l", 1), (10L, (long?)1L, "a2", 1), (15L, (long?)1L, "s1", 1),
                (20L, (long?)2L, "b2", 1), (30L, (long?)3L, "c2", 1), (40L, (long?)4L, "d2", 1)
            }, _allocator!);
            var b3 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a3", 1), (25L, (long?)2L, "s2", 1), (40L, (long?)4L, "d3", 1)
            }, _allocator!);
            try
            {
                using var inc1 = WrapIncoming(b1, [0, 1, 2], 400);
                using var inc2 = WrapIncoming(b2, [0, 1, 2], 600);
                using var inc3 = WrapIncoming(b3, [0, 1, 2], 6000);

                // Round 1 (small bytes -> gs=8): 1 bucket covering [10,20,30,40].
                var sp1 = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(
                    new List<BEpsilonMemSlice> { new(inc1, 0, 4) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 20, 10, 1, 1), (0, 30, 20, 2, 1), (0, 40, 30, 3, 1) },
                    new List<long> { 10, 20, 30, 40 },
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 400,
                    sp1,
                    out _);
                Assert.Single(sp1);
                buckets.CommitSpilledPages(sp1, new[] { new List<BEpsilonBufferPageRef> { new(12001, 0, 400, 4) } }, new long[1], false);

                // Round 2: left boundary [5] + interior split [15] absorbed into the same bucket.
                var sp2 = new List<BEpsilonSpillWorkItem>();
                var c2 = new List<long> { 5, 10, 15, 20, 30, 40 };
                var r2 = c2.Select((id, i) => (0, id, i == 0 ? -1L : c2[i - 1], i, 1)).ToList();
                buckets.PrepareChildSpillWorkForCascade(
                    new List<BEpsilonMemSlice> { new(inc2, 0, 6) },
                    r2,
                    c2,
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 600,
                    sp2,
                    out _);
                Assert.Single(sp2);
                Assert.Equal(1, buckets.BucketCount);
                buckets.CommitSpilledPages(sp2, new[] { new List<BEpsilonBufferPageRef> { new(12002, 0, 600, 6) } }, new long[1], false);

                // Round 3: large bytes (selects gs == 1) with interior split [25] must still absorb into enclosing bucket.
                var sp3 = new List<BEpsilonSpillWorkItem>();
                var c3 = new List<long> { 10, 25, 40 };
                var r3 = c3.Select((id, i) => (0, id, i == 0 ? -1L : c3[i - 1], i, 1)).ToList();
                buckets.PrepareChildSpillWorkForCascade(
                    new List<BEpsilonMemSlice> { new(inc3, 0, 3) },
                    r3,
                    c3,
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 6000,
                    sp3,
                    out _);
                Assert.Single(sp3);
                Assert.Equal(1, buckets.BucketCount);
                Assert.Contains(25L, sp3[0].Target.MemberChildIds);
            }
            finally
            {
                b1.Return();
                b2.Return();
                b3.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task BEpsilonPageMerger_Key1Int64_DirectAndStreaming_HandlesWidthsExtremesNullsOffsetsAndZeroWeightFolding()
        {
            // Run 0: non-null Int64 key1 (width 8: long.MinValue/long.MaxValue) -> Key1IsInt64 = true.
            var rows0 = new List<(long K0, long? K1, string Val, int Weight)>
            {
                (1L, long.MinValue, "min", 1),
                (1L, -1L, "neg", 2),
                (1L, 0L, "cancel_me", 1),
                (1L, long.MaxValue, "max", 1),
                (2L, 100L, "dup", 3),
                (3L, 10L, "same", 1),       // equal K0 & Val, different K1
                (4L, 7L, "alpha", 1),       // equal (K0, K1), tie-break on Val (startCol = 1)
            };
            // Run 1: non-null Int16 (width 2: 1000) and Int32 (width 4: 100_000) key1 -> Key1IsInt64 = true.
            var rows1 = new List<(long K0, long? K1, string Val, int Weight)>
            {
                (1L, -1L, "neg", 1),
                (1L, 0L, "cancel_me", -1),
                (1L, 5L, "mid", 1),
                (1L, 1000L, "w2", 1),       // width 2
                (2L, 100L, "dup", -1),
                (3L, 20L, "same", 2),       // equal K0 & Val, different K1 vs Run 0
                (4L, 7L, "alpha", 3),       // folds with Run 0 (4,7,"alpha")
                (4L, 7L, "beta", 2),        // distinct Val on same (K0, K1)
            };
            // Run 2: width 4 (100_000) non-null Int64 key1 -> Key1IsInt64 = true.
            var rows2 = new List<(long K0, long? K1, string Val, int Weight)>
            {
                (1L, 100_000L, "w4", 1),
                (1L, 1000L, "w2", 2)
            };
            // Run 3: nullable key1 (contains null) -> Key1IsInt64 = false (mixed true vs false fallback).
            var rows3 = new List<(long K0, long? K1, string Val, int Weight)>
            {
                (1L, null, "null_k1", 1),
                (1L, -1L, "neg", 1),
                (2L, null, "null_k2", 2),
                (3L, null, "same", 4)       // equal K0 & Val, null vs int K1
            };

            var b0 = CreateIntIntStringBatch(rows0, _allocator!);
            var b1 = CreateIntIntStringBatch(rows1, _allocator!);
            var b2 = CreateIntIntStringBatch(rows2, _allocator!);
            var b3 = CreateIntIntStringBatch(rows3, _allocator!);
            try
            {
                using var inc0 = WrapIncoming(b0, [0, 1, 2], 1024);
                using var inc1 = WrapIncoming(b1, [0, 1, 2], 1024);
                using var inc2 = WrapIncoming(b2, [0, 1, 2], 1024);
                using var inc3 = WrapIncoming(b3, [0, 1, 2], 1024);

                var expected = new List<(long K0, long? K1, string Val, int Weight)>
                {
                    (1L, null, "null_k1", 1),
                    (1L, long.MinValue, "min", 1),
                    (1L, -1L, "neg", 4),
                    (1L, 5L, "mid", 1),
                    (1L, 1000L, "w2", 3),
                    (1L, 100_000L, "w4", 1),
                    (1L, long.MaxValue, "max", 1),
                    (2L, null, "null_k2", 2),
                    (2L, 100L, "dup", 2),
                    (3L, null, "same", 4),
                    (3L, 10L, "same", 1),
                    (3L, 20L, "same", 2),
                    (4L, 7L, "alpha", 4),
                    (4L, 7L, "beta", 2)
                };

                // 1. Direct in-memory merge + verify Key1IsInt64 fast-path engagement.
                var slices = new List<BEpsilonMemSlice>
                {
                    new(inc0, 0, inc0.OutCount),
                    new(inc1, 0, inc1.OutCount),
                    new(inc2, 0, inc2.OutCount),
                    new(inc3, 0, inc3.OutCount)
                };
                var directActual = new List<(long K0, long? K1, string Val, int Weight)>();
                using (var merger = new BEpsilonPageMerger(null, slices, columnCount: 3, keyCol0: 0, remainingCols: [1, 2], keepZeroWeightTombstones: false, _allocator!))
                {
                    var flags = GetCursorKey1IsInt64Flags(merger);
                    Assert.Equal(new[] { true, true, true, false }, flags);

                    var dv = new DataValueContainer();
                    while (true)
                    {
                        var res = merger.ReadNextChunk(3, false, [0]);
                        if (res.Chunk == null) break;
                        try
                        {
                            for (int r = 0; r < res.Chunk.Count; r++)
                            {
                                res.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                                long k0 = dv.AsLong;
                                res.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                                long? k1 = dv.IsNull ? null : dv.AsLong;
                                res.Chunk.EventBatchData.Columns[2].GetValueAt(r, dv, default);
                                directActual.Add((k0, k1, dv.AsString.ToString(), res.Chunk.Weights[r]));
                            }
                        }
                        finally { res.Chunk.Return(); }
                    }
                }
                Assert.Equal(expected, directActual);

                // 2. keepZeroWeightTombstones = true retains zero-weight tombstone for (1, 0, "cancel_me").
                var tombActual = new List<(long K0, long? K1, string Val, int Weight)>();
                using (var tm = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc0, 0, inc0.OutCount), new(inc1, 0, inc1.OutCount) }, 3, 0, [1, 2], keepZeroWeightTombstones: true, _allocator!))
                {
                    var dv = new DataValueContainer();
                    while (true)
                    {
                        var res = tm.ReadNextChunk(16, false, [0]);
                        if (res.Chunk == null) break;
                        try
                        {
                            for (int r = 0; r < res.Chunk.Count; r++)
                            {
                                res.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                                long k0 = dv.AsLong;
                                res.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                                long? k1 = dv.IsNull ? null : dv.AsLong;
                                res.Chunk.EventBatchData.Columns[2].GetValueAt(r, dv, default);
                                tombActual.Add((k0, k1, dv.AsString.ToString(), res.Chunk.Weights[r]));
                            }
                        }
                        finally { res.Chunk.Return(); }
                    }
                }
                Assert.Contains((1L, (long?)0L, "cancel_me", 0), tombActual);

                // 3. Streaming multi-page merge + non-null -> nullable page transition.
                var streamClient = _stateManager!.GetOrCreateClient($"d1_key1_stream_{Guid.NewGuid():N}");
                var store = await MultiJoinInputState.CreateWriter(streamClient, $"d1_k1_{Guid.NewGuid():N}", new List<int> { 0, 1 }, 3, _allocator!, ephemeral: true);
                try
                {
                    var run0 = new List<BEpsilonBufferPageRef>();
                    var run1 = new List<BEpsilonBufferPageRef>();
                    var run2 = new List<BEpsilonBufferPageRef>();
                    var run3 = new List<BEpsilonBufferPageRef>();
                    using (var m0 = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc0, 0, inc0.OutCount) }, 3, 0, [1, 2], false, _allocator!))
                        m0.WriteSortedDiskPages(store, 0, maxRowsPerPage: 2, run0, out _);
                    using (var m1 = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc1, 0, inc1.OutCount) }, 3, 0, [1, 2], false, _allocator!))
                        m1.WriteSortedDiskPages(store, 0, maxRowsPerPage: 2, run1, out _);
                    using (var m2 = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc2, 0, inc2.OutCount) }, 3, 0, [1, 2], false, _allocator!))
                        m2.WriteSortedDiskPages(store, 0, maxRowsPerPage: 2, run2, out _);
                    using (var m3 = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc3, 0, inc3.OutCount) }, 3, 0, [1, 2], false, _allocator!))
                        m3.WriteSortedDiskPages(store, 0, maxRowsPerPage: 2, run3, out _);

                    Assert.True(run0.Count >= 3);

                    var streamActual = new List<(long K0, long? K1, string Val, int Weight)>();
                    using (var sm = await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { run0, run1, run2, run3 },
                        new[] { store },
                        columnCount: 3,
                        keyCol0: 0,
                        remainingCols: [1, 2],
                        keepZeroWeightTombstones: false,
                        _allocator!,
                        CancellationToken.None))
                    {
                        var dv = new DataValueContainer();
                        while (true)
                        {
                            var res = await sm.ReadNextChunkAsync(2, false, [0], CancellationToken.None);
                            if (res.Chunk == null) break;
                            try
                            {
                                for (int r = 0; r < res.Chunk.Count; r++)
                                {
                                    res.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                                    long k0 = dv.AsLong;
                                    res.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                                    long? k1 = dv.IsNull ? null : dv.AsLong;
                                    res.Chunk.EventBatchData.Columns[2].GetValueAt(r, dv, default);
                                    streamActual.Add((k0, k1, dv.AsString.ToString(), res.Chunk.Weights[r]));
                                }
                            }
                            finally { res.Chunk.Return(); }
                        }
                    }
                    Assert.Equal(expected, streamActual);

                    // Streaming non-null page -> nullable page transition on a single run (flips Key1IsInt64 true -> false).
                    var transRows = new List<(long K0, long? K1, string Val, int Weight)>
                    {
                        (1L, 10L, "p0a", 1), (1L, 20L, "p0b", 1),
                        (2L, null, "p1a", 1), (2L, 30L, "p1b", 1)
                    };
                    var bTrans = CreateIntIntStringBatch(transRows, _allocator!);
                    var bOther = CreateIntIntStringBatch(new[] { (2L, (long?)null, "p1a", 2), (2L, (long?)5L, "other", 1) }, _allocator!);
                    try
                    {
                        using var incT = WrapIncoming(bTrans, [0, 1, 2], 512);
                        using var incO = WrapIncoming(bOther, [0, 1, 2], 256);
                        var runT = new List<BEpsilonBufferPageRef>();
                        var runO = new List<BEpsilonBufferPageRef>();
                        using (var mT = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(incT, 0, incT.OutCount) }, 3, 0, [1, 2], false, _allocator!))
                            mT.WriteSortedDiskPages(store, 0, maxRowsPerPage: 2, runT, out _);
                        using (var mO = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(incO, 0, incO.OutCount) }, 3, 0, [1, 2], false, _allocator!))
                            mO.WriteSortedDiskPages(store, 0, maxRowsPerPage: 2, runO, out _);
                        Assert.Equal(2, runT.Count);

                        var transActual = new List<(long K0, long? K1, string Val, int Weight)>();
                        using (var smT = await BEpsilonPageMerger.CreateStreamingAsync(
                            new List<List<BEpsilonBufferPageRef>> { runT, runO },
                            new[] { store },
                            3, 0, [1, 2], false, _allocator!, CancellationToken.None))
                        {
                            // Page 0 of runT has only non-null K1 -> Key1IsInt64 == true initially.
                            Assert.True(GetCursorKey1IsInt64Flags(smT)[0]);
                            var dv = new DataValueContainer();
                            while (true)
                            {
                                var res = await smT.ReadNextChunkAsync(2, false, [0], CancellationToken.None);
                                if (res.Chunk == null) break;
                                try
                                {
                                    for (int r = 0; r < res.Chunk.Count; r++)
                                    {
                                        res.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                                        long k0 = dv.AsLong;
                                        res.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                                        long? k1 = dv.IsNull ? null : dv.AsLong;
                                        res.Chunk.EventBatchData.Columns[2].GetValueAt(r, dv, default);
                                        transActual.Add((k0, k1, dv.AsString.ToString(), res.Chunk.Weights[r]));
                                    }
                                }
                                finally { res.Chunk.Return(); }
                            }
                        }
                        Assert.Equal(new List<(long, long?, string, int)>
                        {
                            (1L, 10L, "p0a", 1),
                            (1L, 20L, "p0b", 1),
                            (2L, null, "p1a", 3),
                            (2L, 5L, "other", 1),
                            (2L, 30L, "p1b", 1)
                        }, transActual);
                    }
                    finally
                    {
                        bTrans.Return();
                        bOther.Return();
                    }
                }
                finally
                {
                    await store.Tree.Clear();
                }

                // 4. Multi-cursor ColumnWithOffset (non-null offsets fast path) where ignoring offsets breaks ordering & folding.
                var baseCol0 = Column.Create(_allocator!);
                var baseCol1 = Column.Create(_allocator!);
                baseCol0.Add(new Int64Value(10)); baseCol0.Add(new Int64Value(10));
                baseCol1.Add(new Int64Value(50)); baseCol1.Add(new Int64Value(20));
                var offsets = new PrimitiveList<int>(_allocator!, 2);
                offsets.Add(1); offsets.Add(0); // logical K1 = [20, 50]
                var view1 = new ColumnWithOffset(baseCol1, offsets);
                var wOff = new PrimitiveList<int>(_allocator!, 2); wOff.Add(1); wOff.Add(1);
                var iOff = new PrimitiveList<uint>(_allocator!, 2); iOff.Add(0); iOff.Add(0);
                var offBatch = new EventBatchWeighted(wOff, iOff, new EventBatchData([baseCol0, view1]));
                offBatch.Rent(1);

                var compCol0 = Column.Create(_allocator!);
                var compCol1 = Column.Create(_allocator!);
                compCol0.Add(new Int64Value(10)); compCol0.Add(new Int64Value(10));
                compCol1.Add(new Int64Value(20)); compCol1.Add(new Int64Value(30)); // cancels 20, orders 30 < 50
                var wComp = new PrimitiveList<int>(_allocator!, 2); wComp.Add(-1); wComp.Add(2);
                var iComp = new PrimitiveList<uint>(_allocator!, 2); iComp.Add(0); iComp.Add(0);
                var compBatch = new EventBatchWeighted(wComp, iComp, new EventBatchData([compCol0, compCol1]));
                compBatch.Rent(1);
                try
                {
                    using var incOff = WrapIncoming(offBatch, [0, 1], 256);
                    using var incComp = WrapIncoming(compBatch, [0, 1], 256);
                    using var offMerger = new BEpsilonPageMerger(
                        null,
                        new List<BEpsilonMemSlice> { new(incOff, 0, incOff.OutCount), new(incComp, 0, incComp.OutCount) },
                        2, 0, [1], false, _allocator!);
                    Assert.Equal(new[] { true, true }, GetCursorKey1IsInt64Flags(offMerger));

                    var rOff = offMerger.ReadNextChunk(10, false, [0]);
                    try
                    {
                        Assert.NotNull(rOff.Chunk);
                        Assert.Equal(2, rOff.Chunk!.Count);
                        var dv = new DataValueContainer();
                        rOff.Chunk.EventBatchData.Columns[1].GetValueAt(0, dv, default);
                        Assert.Equal(30L, dv.AsLong);
                        Assert.Equal(2, rOff.Chunk.Weights[0]);
                        rOff.Chunk.EventBatchData.Columns[1].GetValueAt(1, dv, default);
                        Assert.Equal(50L, dv.AsLong);
                        Assert.Equal(1, rOff.Chunk.Weights[1]);
                    }
                    finally { rOff.Chunk?.Return(); }
                }
                finally
                {
                    offBatch.Return();
                    compBatch.Return();
                }

                // 5. ColumnWithOffset containing NullValueIndex must reject Key1IsInt64 fast path and merge accurately.
                var nBase0 = Column.Create(_allocator!);
                var nBase1 = Column.Create(_allocator!);
                nBase0.Add(new Int64Value(10)); nBase0.Add(new Int64Value(10));
                nBase1.Add(new Int64Value(50)); nBase1.Add(new Int64Value(20));
                var nOffsets = new PrimitiveList<int>(_allocator!, 2);
                nOffsets.Add(ColumnWithOffset.NullValueIndex); nOffsets.Add(1); // logical K1 = [null, 20]
                var nView1 = new ColumnWithOffset(nBase1, nOffsets);
                var nw = new PrimitiveList<int>(_allocator!, 2); nw.Add(1); nw.Add(1);
                var ni = new PrimitiveList<uint>(_allocator!, 2); ni.Add(0); ni.Add(0);
                var nullOffBatch = new EventBatchWeighted(nw, ni, new EventBatchData([nBase0, nView1]));
                nullOffBatch.Rent(1);

                var peer0 = Column.Create(_allocator!);
                var peer1 = Column.Create(_allocator!);
                peer0.Add(new Int64Value(10)); peer0.Add(new Int64Value(10));
                peer1.Add(NullValue.Instance); peer1.Add(new Int64Value(15));
                var pw = new PrimitiveList<int>(_allocator!, 2); pw.Add(3); pw.Add(1);
                var pi = new PrimitiveList<uint>(_allocator!, 2); pi.Add(0); pi.Add(0);
                var peerBatch = new EventBatchWeighted(pw, pi, new EventBatchData([peer0, peer1]));
                peerBatch.Rent(1);
                try
                {
                    using var incNOff = WrapIncoming(nullOffBatch, [0, 1], 256);
                    using var incPeer = WrapIncoming(peerBatch, [0, 1], 256);
                    using var nMerger = new BEpsilonPageMerger(
                        null,
                        new List<BEpsilonMemSlice> { new(incNOff, 0, incNOff.OutCount), new(incPeer, 0, incPeer.OutCount) },
                        2, 0, [1], false, _allocator!);
                    Assert.Equal(new[] { false, false }, GetCursorKey1IsInt64Flags(nMerger));

                    var rN = nMerger.ReadNextChunk(10, false, [0]);
                    try
                    {
                        Assert.NotNull(rN.Chunk);
                        Assert.Equal(3, rN.Chunk!.Count);
                        var dv = new DataValueContainer();
                        rN.Chunk.EventBatchData.Columns[1].GetValueAt(0, dv, default);
                        Assert.True(dv.IsNull);
                        Assert.Equal(4, rN.Chunk.Weights[0]);
                        rN.Chunk.EventBatchData.Columns[1].GetValueAt(1, dv, default);
                        Assert.Equal(15L, dv.AsLong);
                        Assert.Equal(1, rN.Chunk.Weights[1]);
                        rN.Chunk.EventBatchData.Columns[1].GetValueAt(2, dv, default);
                        Assert.Equal(20L, dv.AsLong);
                        Assert.Equal(1, rN.Chunk.Weights[2]);
                    }
                    finally { rN.Chunk?.Return(); }
                }
                finally
                {
                    nullOffBatch.Return();
                    peerBatch.Return();
                }

                // 6. Single-column batch (_keyCol1 == -1).
                var singleCol = Column.Create(_allocator!);
                singleCol.Add(new Int64Value(9)); singleCol.Add(new Int64Value(3)); singleCol.Add(new Int64Value(9));
                var wS = new PrimitiveList<int>(_allocator!, 3); wS.Add(1); wS.Add(2); wS.Add(4);
                var iS = new PrimitiveList<uint>(_allocator!, 3); iS.Add(0); iS.Add(0); iS.Add(0);
                var sBatch = new EventBatchWeighted(wS, iS, new EventBatchData([singleCol]));
                sBatch.Rent(1);
                try
                {
                    using var incS = WrapIncoming(sBatch, [0], 128);
                    using var sMerger = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(incS, 0, incS.OutCount) }, 1, 0, Array.Empty<int>(), false, _allocator!);
                    var rS = sMerger.ReadNextChunk(10, false, [0]);
                    try
                    {
                        Assert.NotNull(rS.Chunk);
                        Assert.Equal(2, rS.Chunk!.Count);
                        var dv = new DataValueContainer();
                        rS.Chunk.EventBatchData.Columns[0].GetValueAt(0, dv, default); Assert.Equal(3L, dv.AsLong); Assert.Equal(2, rS.Chunk.Weights[0]);
                        rS.Chunk.EventBatchData.Columns[0].GetValueAt(1, dv, default); Assert.Equal(9L, dv.AsLong); Assert.Equal(5, rS.Chunk.Weights[1]);
                    }
                    finally { rS.Chunk?.Return(); }
                }
                finally { sBatch.Return(); }
            }
            finally
            {
                b0.Return();
                b1.Return();
                b2.Return();
                b3.Return();
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task BEpsilonPageMerger_Key1Int64_StreamingSwapToNullablePage_AgainstFastPeer_ResetsFastPath()
        {
            var client = _stateManager!.GetOrCreateClient($"d1_key1_swap_{Guid.NewGuid():N}");
            var store = await MultiJoinInputState.CreateWriter(client, $"d1_k1s_{Guid.NewGuid():N}", new List<int> { 0, 1 }, 3, _allocator!, ephemeral: true);
            var bTrans = CreateIntIntStringBatch(new[]
            {
                (1L, (long?)10L, "p0a", 1), (1L, (long?)20L, "p0b", 1),
                (2L, (long?)null, "p1a", 1), (2L, (long?)30L, "p1b", 1)
            }, _allocator!);
            var bFast = CreateIntIntStringBatch(new[] { (2L, (long?)5L, "f0", 1), (2L, (long?)40L, "f1", 1) }, _allocator!);
            try
            {
                using var incT = WrapIncoming(bTrans, [0, 1, 2], 512);
                using var incF = WrapIncoming(bFast, [0, 1, 2], 256);
                var runT = new List<BEpsilonBufferPageRef>();
                var runF = new List<BEpsilonBufferPageRef>();
                using (var mT = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(incT, 0, incT.OutCount) }, 3, 0, [1, 2], false, _allocator!))
                    mT.WriteSortedDiskPages(store, 0, maxRowsPerPage: 2, runT, out _);
                using (var mF = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(incF, 0, incF.OutCount) }, 3, 0, [1, 2], false, _allocator!))
                    mF.WriteSortedDiskPages(store, 0, maxRowsPerPage: 2, runF, out _);
                Assert.Equal(2, runT.Count);
                Assert.Single(runF);

                var actual = new List<(long K0, long? K1, string Val, int Weight)>();
                using (var sm = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { runT, runF },
                    new[] { store },
                    3, 0, [1, 2], false, _allocator!, CancellationToken.None))
                {
                    // Both runs start on non-null pages, so both cursors take the fast path.
                    var flags = GetCursorKey1IsInt64Flags(sm);
                    Assert.True(flags[0]);
                    Assert.True(flags[1]);
                    var dv = new DataValueContainer();
                    while (true)
                    {
                        var res = await sm.ReadNextChunkAsync(2, false, [0], CancellationToken.None);
                        if (res.Chunk == null) break;
                        try
                        {
                            for (int r = 0; r < res.Chunk.Count; r++)
                            {
                                res.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                                long k0 = dv.AsLong;
                                res.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                                long? k1 = dv.IsNull ? null : dv.AsLong;
                                res.Chunk.EventBatchData.Columns[2].GetValueAt(r, dv, default);
                                actual.Add((k0, k1, dv.AsString.ToString(), res.Chunk.Weights[r]));
                            }
                        }
                        finally { res.Chunk.Return(); }
                    }
                }

                // A stale Key1 fast path after the swap would rank runT's null K1 as 20 and emit f0 (K1 = 5) first.
                Assert.Equal(new List<(long, long?, string, int)>
                {
                    (1L, 10L, "p0a", 1),
                    (1L, 20L, "p0b", 1),
                    (2L, null, "p1a", 1),
                    (2L, 5L, "f0", 1),
                    (2L, 30L, "p1b", 1),
                    (2L, 40L, "f1", 1)
                }, actual);
            }
            finally
            {
                bTrans.Return();
                bFast.Return();
                await store.Tree.Clear();
            }
        }

        [Fact]
        public async Task BPlusTree_IsRoutingNodeCached_DetectsColdInternalNodesWarmsAndPreservesRentBalance()
        {
            string localDir = Path.Combine(_directory, $"cache_probe_{Guid.NewGuid():N}");
            Directory.CreateDirectory(localDir);
            using var persist = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(localDir, "p") });
            using var localMeter = new Meter($"d1_cache_probe_{Guid.NewGuid():N}");
            using var treeStreamMem = new StreamMemoryManager($"d1_cache_probe_{Guid.NewGuid():N}");
            var treeAlloc = new OperatorMemoryManager("d1_cache_probe", "op_tree", localMeter, treeStreamMem);
            using (var sm = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = persist,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(localDir, "t") },
                    DefaultBPlusTreePageSizeBytes = 512,
                    CachePageCount = 16,
                    MinCachePageCount = 4
                },
                NullLoggerFactory.Instance,
                localMeter,
                "d1_cache_probe",
                GlobalMemoryManager.Instance))
            {
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("probe_client");
                var writer = await MultiJoinInputState.CreateWriter(client, "probe_tree", new List<int> { 0 }, 2, treeAlloc, ephemeral: false);
                var guardHost = Assert.IsAssignableFrom<IBPlusTreeUpperLevelGuardHost>(writer.Tree);
                var router = Assert.IsAssignableFrom<IBPlusTreeKeyRouter<ColumnRowReference>>(writer.Tree);

                // Insert until RoutingDepth >= 3 and root has >= 3 internal children so a middle child can be evicted deterministically.
                const int rowCount = 3000;
                var c0 = Column.Create(treeAlloc);
                var c1 = Column.Create(treeAlloc);
                var w = new PrimitiveList<int>(treeAlloc, rowCount);
                var it = new PrimitiveList<uint>(treeAlloc, rowCount);
                for (int i = 0; i < rowCount; i++)
                {
                    c0.Add(new Int64Value(i));
                    c1.Add(new StringValue($"payload_value_{i:D8}_padding_for_splits"));
                    w.Add(1);
                    it.Add(0);
                }
                var batch = new EventBatchWeighted(w, it, new EventBatchData([c0, c1]));
                batch.Rent(1);
                try
                {
                    for (int i = 0; i < rowCount; i++)
                    {
                        await writer.Tree.Upsert(new ColumnRowReference { referenceBatch = batch.EventBatchData, RowIndex = i }, new MultiJoinWeight(1));
                    }
                    await writer.Tree.Commit();
                    await sm.CheckpointAsync();
                    Assert.True(guardHost.RoutingDepth >= 3, $"Expected RoutingDepth >= 3, got {guardHost.RoutingDepth}");

                    // Discover real child internal node IDs from the root (level depth - 1 >= 2).
                    var orderedChildren = new List<long>();
                    var outSlices = new List<(int, long, long, int, int)>();
                    var idxBytes = new byte[sizeof(int) * 2];
                    BitConverter.TryWriteBytes(idxBytes.AsSpan(0, 4), 0);
                    BitConverter.TryWriteBytes(idxBytes.AsSpan(4, 4), rowCount - 1);
                    var probeSlices = new (ColumnRowReference, ReadOnlyMemory<byte>, int, int)[]
                    {
                        (new ColumnRowReference { referenceBatch = batch.EventBatchData, RowIndex = 0 }, idxBytes, 0, 2)
                    };
                    await router.WarmRoutingNodeAsync(-1);
                    Assert.True(router.TryRouteSingleLevelBatchFromCache(-1, probeSlices, outSlices, orderedChildren, out _, out int routedDepth, out int childCount, out _));
                    Assert.True(routedDepth >= 3);
                    Assert.True(childCount >= 3, $"Expected >= 3 root children to isolate a middle internal node, got {childCount}");

                    // Deterministically evict a middle internal child via S3-FIFO ForceCleanup (no reliance on the 10 ms PeriodicTimer).
                    var cacheTable = typeof(StateManagerSync).GetField("m_cacheTable", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(sm)!;
                    var forceCleanup = cacheTable.GetType().GetMethod("ForceCleanup", BindingFlags.Instance | BindingFlags.NonPublic)!;
                    long coldChildId = orderedChildren[childCount / 2];
                    Assert.True(coldChildId > 0);
                    for (int attempt = 0; attempt < 8 && router.IsRoutingNodeCached(coldChildId); attempt++)
                    {
                        using var iter = writer.Tree.CreateIterator();
                        await iter.SeekFirst();
                        await foreach (var _ in iter)
                        {
                        }
                        await (Task)forceCleanup.Invoke(cacheTable, null)!;
                    }
                    Assert.False(router.IsRoutingNodeCached(coldChildId));

                    // Batch-warm the cold internal node -> becomes cached.
                    await router.WarmRoutingNodesAsync(new[] { -1L, coldChildId });
                    Assert.True(router.IsRoutingNodeCached(-1));
                    Assert.True(router.IsRoutingNodeCached(coldChildId));

                    // Repeated probes on the cached non-root internal node must return their rents (RentCount stays 1).
                    var peekMethod = typeof(StateManagerSync).GetMethod("TryPeekCacheEntry", BindingFlags.Instance | BindingFlags.NonPublic)!;
                    var peekArgs = new object?[] { coldChildId, null };
                    Assert.True((bool)peekMethod.Invoke(sm, peekArgs)!);
                    var cachedNode = Assert.IsAssignableFrom<BaseNode<ColumnRowReference, ColumnKeyStorageContainer>>(peekArgs[1]!.GetType().GetProperty("Value")!.GetValue(peekArgs[1])!);
                    Assert.Equal(1, cachedNode.RentCount);
                    for (int p = 0; p < 10; p++)
                    {
                        Assert.True(router.IsRoutingNodeCached(coldChildId));
                    }
                    Assert.Equal(1, cachedNode.RentCount);
                }
                finally
                {
                    batch.Return();
                    await writer.Tree.Clear();
                }
            }
            Assert.Equal(0L, treeStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_InteriorSplitDuringGroupSizeOneFlush_PreservesDisjointKeyRanges()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4096,
                globalMaxBufferedBytes: 256 * 1024,
                bufferPageTargetBytes: 1024);

            var batch1 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a", 1),
                (20L, (long?)2L, "b", 1),
                (30L, (long?)3L, "c", 1),
                (40L, (long?)4L, "d", 1)
            }, _allocator!);
            var batch2 = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a2", 1),
                (20L, (long?)2L, "b2", 1),
                (25L, (long?)2L, "split", 1),
                (30L, (long?)3L, "c2", 1),
                (40L, (long?)4L, "d2", 1)
            }, _allocator!);

            try
            {
                using var inc1 = WrapIncoming(batch1, [0, 1, 2], 400);
                using var inc2 = WrapIncoming(batch2, [0, 1, 2], 500);

                // Round 1 (small flush, groupSize = 4): 1 multi-child bucket covering [10, 20, 30, 40].
                var slices1 = new List<BEpsilonMemSlice> { new(inc1, 0, 4) };
                var routed1 = new List<(int, long, long, int, int)>
                {
                    (0, 10, -1, 0, 1), (0, 20, 10, 1, 1), (0, 30, 20, 2, 1), (0, 40, 30, 3, 1)
                };
                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices1, routed1, new List<long> { 10, 20, 30, 40 }, parentId: 1, groupSize: 4, order1);
                Assert.Single(order1);

                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                buckets.CommitSpilledPages(spill1, new[] { new List<BEpsilonBufferPageRef> { new(6001, 0, 400, 4) } }, new long[1], false);

                // Round 2 (larger flush, groupSize = 1) after interior B+Tree split inserts child 25 between 20 and 30.
                // Child 25 must be absorbed into the enclosing bucket so key ranges stay disjoint and contiguous.
                var children2 = new List<long> { 10, 20, 25, 30, 40 };
                var slices2 = new List<BEpsilonMemSlice> { new(inc2, 0, 5) };
                var routed2 = new List<(int, long, long, int, int)>(5);
                for (int i = 0; i < children2.Count; i++)
                {
                    routed2.Add((0, children2[i], i == 0 ? -1 : children2[i - 1], i, 1));
                }
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices2, routed2, children2, parentId: 1, groupSize: 1, order2);

                Assert.Single(order2);
                Assert.Equal(1, buckets.BucketCount);
                Assert.Equal(children2.ToArray(), GetBucketsMap(buckets)[order2[0]].MemberChildIds.OrderBy(x => x).ToArray());
            }
            finally
            {
                batch1.Return();
                batch2.Return();
            }
        }

        [Fact]
        public void SiblingBuckets_InteriorSplit_WhenLaterBatchSelectsGroupSizeOne_DoesNotInterleaveBuckets()
        {
            var buckets = new BEpsilonSiblingBuckets(4096, 256 * 1024, 1024);
            var b1 = CreateIntIntStringBatch(new[] { (10L, (long?)1L, "a", 1), (30L, (long?)3L, "c", 1) }, _allocator!);
            var b2 = CreateIntIntStringBatch(new[] { (10L, (long?)1L, "a2", 1), (20L, (long?)2L, "b2", 1), (30L, (long?)3L, "c2", 1) }, _allocator!);
            try
            {
                using var initial = WrapIncoming(b1, [0, 1, 2], 384);
                using var afterSplit = WrapIncoming(b2, [0, 1, 2], 3072);

                int initialGroupSize = buckets.ComputeGroupSize(initial.EstimatedBytes, 2);
                int nextGroupSize = buckets.ComputeGroupSize(afterSplit.EstimatedBytes, 3);
                Assert.Equal(4, initialGroupSize);
                Assert.Equal(1, nextGroupSize);

                var firstOrder = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    [new BEpsilonMemSlice(initial, 0, 2)],
                    [(0, 10, -1, 0, 1), (0, 30, 10, 1, 1)],
                    [10, 30], 1, initialGroupSize, firstOrder);
                Assert.Single(firstOrder);

                var nextOrder = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    [new BEpsilonMemSlice(afterSplit, 0, 3)],
                    [(0, 10, -1, 0, 1), (0, 20, 10, 1, 1), (0, 30, 20, 2, 1)],
                    [10, 20, 30], 1, nextGroupSize, nextOrder);

                Assert.Single(nextOrder);
                Assert.Equal(nextOrder.Count, nextOrder.Distinct().Count());
            }
            finally
            {
                b1.Return();
                b2.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_UnmergedInteriorOrphan_PreservesEnclosingPrevGroupForSubsequentSplitsAndHealing()
        {
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 256 * 1024, bufferPageTargetBytes: 1024);
            var bA = CreateIntIntStringBatch(new[] { (10L, (long?)1L, "a", 1), (40L, (long?)4L, "d", 1) }, _allocator!);
            var bB = CreateIntIntStringBatch(new[] { (20L, (long?)2L, "b", 1) }, _allocator!);
            var bC = CreateIntIntStringBatch(new[] { (25L, (long?)2L, "c", 1) }, _allocator!);
            var bAll = CreateIntIntStringBatch(new[]
            {
                (10L, (long?)1L, "a2", 1), (20L, (long?)2L, "b2", 1), (25L, (long?)2L, "c2", 1),
                (30L, (long?)3L, "split", 1), (40L, (long?)4L, "d2", 1)
            }, _allocator!);
            try
            {
                using var incA = WrapIncoming(bA, [0, 1, 2], 200);
                using var incB = WrapIncoming(bB, [0, 1, 2], 100);
                using var incC = WrapIncoming(bC, [0, 1, 2], 100);
                using var incAll = WrapIncoming(bAll, [0, 1, 2], 500);

                // Enclosing bucket A owns [10, 40].
                var oA = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incA, 0, 2) },
                    new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1), (0, 40, 10, 1, 1) },
                    new List<long> { 10, 40 }, parentId: 1, groupSize: 4, oA);
                var spA = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(oA, spA, out _);
                buckets.CommitSpilledPages(spA, new[] { new List<BEpsilonBufferPageRef> { new(14001, 0, 200, 2) } }, new long[1], false);

                // Unmergeable interior orphan B owns [20] with PendingSpillCount == 1.
                var oB = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incB, 0, 1) },
                    new List<(int, long, long, int, int)> { (0, 20, -1, 0, 1) },
                    new List<long> { 20 }, parentId: 1, groupSize: 1, oB);
                var spB = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(oB, spB, out _);

                // Healable interior orphan C owns [25] with PendingSpillCount == 0.
                var oC = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    new List<BEpsilonMemSlice> { new(incC, 0, 1) },
                    new List<(int, long, long, int, int)> { (0, 25, -1, 0, 1) },
                    new List<long> { 25 }, parentId: 1, groupSize: 1, oC);
                var spC = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(oC, spC, out _);
                buckets.CommitSpilledPages(spC, new[] { new List<BEpsilonBufferPageRef> { new(14002, 0, 100, 1) } }, new long[1], false);

                // Attach [10, 20 (pending), 25 (healable), 30 (new unmapped split), 40] at groupSize = 1.
                // B cannot merge yet, but prevGroup must stay A so C heals into A and unmapped split 30 absorbs into A.
                var children = new List<long> { 10, 20, 25, 30, 40 };
                var routed = children.Select((id, i) => (0, id, i == 0 ? -1L : children[i - 1], i, 1)).ToList();
                var oAll = new List<long>();
                buckets.AttachRoutedToL1Buckets(new List<BEpsilonMemSlice> { new(incAll, 0, 5) }, routed, children, parentId: 1, groupSize: 1, oAll);

                Assert.Equal(2, buckets.BucketCount);
                var map = GetBucketsMap(buckets);
                Assert.Equal(new long[] { 10, 25, 30, 40 }, map[oA[0]].MemberChildIds.OrderBy(x => x).ToArray());
                Assert.Equal(new long[] { 20 }, map[oB[0]].MemberChildIds.ToArray());

                // Also verify PrepareChildSpillWorkForCascade preserves enclosing prevGroup past unmerged interior orphan B for unmapped split 35.
                var cascadeSpill = new List<BEpsilonSpillWorkItem>();
                var cChildren = new List<long> { 10, 20, 25, 30, 35, 40 };
                var cRouted = new List<(int, long, long, int, int)> { (0, 35, 30, 3, 1) };
                buckets.PrepareChildSpillWorkForCascade(
                    new List<BEpsilonMemSlice> { new(incAll, 0, 5) },
                    cRouted,
                    cChildren,
                    parentId: 1,
                    childHeight: 1,
                    totalRoutedBytes: 6000,
                    cascadeSpill,
                    out _);
                Assert.Equal(2, buckets.BucketCount);
                Assert.Equal(new long[] { 10, 25, 30, 35, 40 }, map[oA[0]].MemberChildIds.OrderBy(x => x).ToArray());

                buckets.CommitSpilledPages(spB, new[] { new List<BEpsilonBufferPageRef> { new(14003, 0, 100, 1) } }, new long[1], false);
            }
            finally
            {
                bA.Return();
                bB.Return();
                bC.Return();
                bAll.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }
    }
}
