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

using FlowtideDotNet.Base.Metrics;
using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonTreeStageTests : IAsyncLifetime
    {
        private readonly string _directory = Path.Combine(Path.GetTempPath(), $"ft_beps_tests_{Guid.NewGuid():N}");
        private StateManagerSync<object>? _stateManager;
        private FileCachePersistentStorage? _persistentStorage;
        private Meter? _meter;
        private StreamMemoryManager? _streamMemory;
        private OperatorMemoryManager? _allocator;

        public async Task InitializeAsync()
        {
            Directory.CreateDirectory(_directory);
            _persistentStorage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "p") });
            _meter = new Meter($"beps_{Guid.NewGuid():N}");
            _streamMemory = new StreamMemoryManager($"beps_{Guid.NewGuid():N}");
            _allocator = new OperatorMemoryManager("beps", "op1", _meter, _streamMemory);
            _stateManager = new StateManagerSync<object>(
                new StateManagerOptions()
                {
                    PersistentStorage = _persistentStorage,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = Path.Combine(_directory, "t") },
                    DefaultBPlusTreePageSizeBytes = 1024
                },
                NullLoggerFactory.Instance,
                _meter,
                "beps_test",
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

        private static EventBatchWeighted CreateIntStringBatch(IReadOnlyList<(long Key, string Val, int Weight)> rows, IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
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

        private static EventBatchWeighted CreateStringIntBatch(IReadOnlyList<(string? Key, long Val, int Weight)> rows, IMemoryAllocator allocator)
        {
            var c0 = Column.Create(allocator);
            var c1 = Column.Create(allocator);
            var weights = new PrimitiveList<int>(allocator, rows.Count);
            var iterations = new PrimitiveList<uint>(allocator, rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                if (rows[i].Key == null)
                {
                    c0.Add(NullValue.Instance);
                }
                else
                {
                    c0.Add(new StringValue(rows[i].Key!));
                }
                c1.Add(new Int64Value(rows[i].Val));
                weights.Add(rows[i].Weight);
                iterations.Add(0);
            }
            var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { c0, c1 }));
            batch.Rent(1);
            return batch;
        }

        private BEpsilonIncomingBatch WrapIncoming(EventBatchWeighted batch, long estBytes)
        {
            int n = batch.Count;
            var idx = new PrimitiveList<int>(_allocator!, Math.Max(1, n));
            var w = new PrimitiveList<int>(_allocator!, Math.Max(1, n));
            for (int i = 0; i < n; i++)
            {
                idx.Add(i);
                w.Add(batch.Weights[i]);
            }
            batch.Rent(1);
            return new BEpsilonIncomingBatch(batch, batch.EventBatchData, idx, w, n, estBytes);
        }

        [Fact]
        public void SiblingBuckets_ContiguousMergeAndEmptyPrunePreserveOrderAndPages()
        {
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 1024, globalMaxBufferedBytes: 64 * 1024, bufferPageTargetBytes: 1024);
            var batch1 = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) }, _allocator!);
            var batch2 = CreateIntStringBatch(new[] { (10L, "e", 1), (20L, "f", 1), (30L, "g", 1), (40L, "h", 1) }, _allocator!);

            try
            {
                using var inc1 = WrapIncoming(batch1, 400);
                using var inc2 = WrapIncoming(batch2, 400);

                // Round 1: groupSize = 1 across 4 children [100, 200, 300, 400].
                var slices1 = new List<BEpsilonMemSlice> { new(inc1, 0, 4) };
                var routed1 = new List<(int, long, long, int, int)>
                {
                    (0, 100, -1, 0, 1),
                    (0, 200, 100, 1, 1),
                    (0, 300, 200, 2, 1),
                    (0, 400, 300, 3, 1)
                };
                var children1 = new List<long> { 100, 200, 300, 400 };
                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices1, routed1, children1, parentId: 1, groupSize: 1, order1);
                Assert.Equal(4, order1.Count);

                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                Assert.Equal(4, spill1.Count);

                // Commit 1 synthetic page per bucket so they survive as non-empty buckets.
                var pages1 = new List<BEpsilonBufferPageRef>[spill1.Count];
                for (int i = 0; i < spill1.Count; i++)
                {
                    pages1[i] = new List<BEpsilonBufferPageRef> { new(1000 + i, 0) };
                }
                buckets.CommitSpilledPages(spill1, pages1, new long[spill1.Count], isFinalWatermarkFlush: false);

                // Round 2: groupSize grows to 2, plus a new split child 250 between 200 and 300.
                // Contiguous merging must merge [100,200] and [250,300] (or [300,400]) preserving all 4 pages in left-to-right order.
                var slices2 = new List<BEpsilonMemSlice> { new(inc2, 0, 4) };
                var routed2 = new List<(int, long, long, int, int)>
                {
                    (0, 100, -1, 0, 1),
                    (0, 250, 200, 1, 1),
                    (0, 300, 250, 2, 1),
                    (0, 400, 300, 3, 1)
                };
                var children2 = new List<long> { 100, 200, 250, 300, 400 };
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices2, routed2, children2, parentId: 1, groupSize: 2, order2);

                // Order must have no duplicate group IDs and be strictly fewer than 5 due to sibling merging.
                Assert.Equal(order2.Count, order2.Distinct().Count());
                Assert.True(order2.Count <= 3, $"Expected <= 3 merged groups, got {order2.Count}");

                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order2, spill2, out _);
                var pages2 = new List<BEpsilonBufferPageRef>[spill2.Count];
                for (int i = 0; i < spill2.Count; i++)
                {
                    pages2[i] = new List<BEpsilonBufferPageRef> { new(2000 + i, 1) };
                }
                buckets.CommitSpilledPages(spill2, pages2, new long[spill2.Count], isFinalWatermarkFlush: true);

                // Drain all pages in watermark mode and verify every committed page (4 + spill2.Count) is returned exactly once.
                var drainedPages = new HashSet<long>();
                while (true)
                {
                    var item = buckets.TryTakeNextBucketImmediate();
                    if (item == null)
                    {
                        break;
                    }
                    foreach (var p in item.Pages)
                    {
                        Assert.True(drainedPages.Add(p.PageId), $"Duplicate page {p.PageId}");
                    }
                    buckets.ReleaseInFlightBytes(item.ByteSize);
                }

                Assert.Equal(4 + spill2.Count, drainedPages.Count);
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
        public void SiblingBuckets_InteriorAndBoundarySplitsAbsorbWithoutSpawningOrphans()
        {
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 4096, globalMaxBufferedBytes: 256 * 1024, bufferPageTargetBytes: 1024);
            var batch1 = CreateIntStringBatch(new[]
            {
                (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1),
                (5L, "e", 1), (6L, "f", 1), (7L, "g", 1), (8L, "h", 1)
            }, _allocator!);
            var batch2 = CreateIntStringBatch(new[]
            {
                (10L, "i", 1), (11L, "j", 1), (12L, "k", 1), (13L, "l", 1),
                (14L, "m", 1), (15L, "n", 1), (16L, "o", 1), (17L, "p", 1),
                (18L, "q", 1), (19L, "r", 1), (20L, "s", 1)
            }, _allocator!);

            try
            {
                using var inc1 = WrapIncoming(batch1, 800);
                using var inc2 = WrapIncoming(batch2, 1100);

                // Round 1: 8 children packed into 2 full buckets of groupSize = 4: [10,20,30,40] and [50,60,70,80].
                var slices1 = new List<BEpsilonMemSlice> { new(inc1, 0, 8) };
                var routed1 = new List<(int, long, long, int, int)>
                {
                    (0, 10, -1, 0, 1), (0, 20, 10, 1, 1), (0, 30, 20, 2, 1), (0, 40, 30, 3, 1),
                    (0, 50, 40, 4, 1), (0, 60, 50, 5, 1), (0, 70, 60, 6, 1), (0, 80, 70, 7, 1)
                };
                var children1 = new List<long> { 10, 20, 30, 40, 50, 60, 70, 80 };
                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices1, routed1, children1, parentId: 1, groupSize: 4, order1);
                Assert.Equal(2, order1.Count);

                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                Assert.Equal(2, spill1.Count);
                var pages1 = new[]
                {
                    new List<BEpsilonBufferPageRef> { new(3001, 0, 400, 4) },
                    new List<BEpsilonBufferPageRef> { new(3002, 0, 400, 4) }
                };
                buckets.CommitSpilledPages(spill1, pages1, new long[2], isFinalWatermarkFlush: false);

                // Round 2: interior splits inside BOTH full buckets (25 between 20 and 30; 65 between 60 and 70)
                // plus a right-edge split (45 between 40 and 50). None may spawn tiny 1-child orphan buckets
                // or duplicate group IDs in left-to-right order.
                var slices2 = new List<BEpsilonMemSlice> { new(inc2, 0, 11) };
                var children2 = new List<long> { 10, 20, 25, 30, 40, 45, 50, 60, 65, 70, 80 };
                var routed2 = new List<(int, long, long, int, int)>(11);
                for (int i = 0; i < children2.Count; i++)
                {
                    routed2.Add((0, children2[i], i == 0 ? -1 : children2[i - 1], i, 1));
                }
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices2, routed2, children2, parentId: 1, groupSize: 4, order2);

                Assert.Equal(2, order2.Count);
                Assert.Equal(order2.Count, order2.Distinct().Count());
                Assert.Equal(2, buckets.BucketCount);

                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order2, spill2, out _);
                Assert.Equal(2, spill2.Count);
                var pages2 = new[]
                {
                    new List<BEpsilonBufferPageRef> { new(3003, 1, 600, 6) },
                    new List<BEpsilonBufferPageRef> { new(3004, 1, 500, 5) }
                };
                buckets.CommitSpilledPages(spill2, pages2, new long[2], isFinalWatermarkFlush: true);

                var drainedPages = new HashSet<long>();
                while (true)
                {
                    var item = buckets.TryTakeNextBucketImmediate();
                    if (item == null) break;
                    foreach (var p in item.Pages)
                    {
                        Assert.True(drainedPages.Add(p.PageId), $"Duplicate page {p.PageId}");
                    }
                    buckets.ReleaseInFlightBytes(item.ByteSize);
                }

                Assert.Equal(4, drainedPages.Count);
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
        public async Task SiblingBuckets_HotBucketPreemptAndBackpressureSafetyValveWorkWithoutDeadlock()
        {
            // l1FlushBytes = 2000, globalMaxBufferedBytes = 1500 (smaller than l1FlushBytes to exercise safety valve!)
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 2000, globalMaxBufferedBytes: 1500, bufferPageTargetBytes: 1024);
            var batch = CreateIntStringBatch(new[] { (1L, "x", 1), (2L, "y", 1) }, _allocator!);

            try
            {
                using var inc = WrapIncoming(batch, 1600);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                var routed = new List<(int, long, long, int, int)>
                {
                    (0, 10, -1, 0, 1),
                    (0, 20, 10, 1, 1)
                };
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, routed, new List<long> { 10, 20 }, parentId: 1, groupSize: 1, order);

                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                var pages = new[]
                {
                    new List<BEpsilonBufferPageRef> { new(501, 0) },
                    new List<BEpsilonBufferPageRef> { new(502, 0) }
                };
                buckets.CommitSpilledPages(spill, pages, new long[2], isFinalWatermarkFlush: false);

                // Both buckets have 800 bytes (< l1FlushBytes = 2000), yet total is 1600 >= 1500 (backpressured!).
                Assert.True(buckets.IsBackpressured(liveRawBytes: 100));
                var waitSpaceTask = buckets.WaitForBufferSpaceAsync(liveRawBytes: 100, CancellationToken.None);
                Assert.False(waitSpaceTask.IsCompleted);

                // Safety valve must still yield a bucket even though each bucket < l1FlushBytes!
                var first = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(first);
                // While first item is still in-flight, space waiter must remain blocked.
                Assert.False(waitSpaceTask.IsCompleted);

                // Releasing in-flight bytes drops total from 1600 -> 800 (< 1500 - 100), waking Stage 1 immediately.
                buckets.ReleaseInFlightBytes(first!.ByteSize);
                await waitSpaceTask.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(buckets.IsBackpressured(liveRawBytes: 100));
                // Also verify hot-bucket preempt (Step 1: DiskBytes >= 2 * l1FlushBytes) fires ahead of cruise order.
                var hotBuckets = new BEpsilonSiblingBuckets(l1FlushBytes: 500, globalMaxBufferedBytes: 100_000, bufferPageTargetBytes: 1024);
                using var hotInc = WrapIncoming(batch, 1600);
                var hotSlices = new List<BEpsilonMemSlice> { new(hotInc, 0, 2) };
                var hotRouted = new List<(int, long, long, int, int)>
                {
                    (0, 10, -1, 0, 1),
                    (0, 20, 10, 1, 1)
                };
                var hotOrder = new List<long>();
                hotBuckets.AttachRoutedToL1Buckets(hotSlices, hotRouted, new List<long> { 10, 20 }, parentId: 1, groupSize: 1, hotOrder);
                var hotSpill = new List<BEpsilonSpillWorkItem>();
                hotBuckets.RefreshOrderAndDetachSpillWork(hotOrder, hotSpill, out _);
                hotBuckets.CommitSpilledPages(hotSpill, new[] { new List<BEpsilonBufferPageRef> { new(601, 0) }, new List<BEpsilonBufferPageRef> { new(602, 0) } }, new long[2], isFinalWatermarkFlush: false);
                // Add another spill ONLY to bucket 20 so bucket 20 reaches 1600 >= 2 * 500 (hot preempt!) while bucket 10 is at 800.
                using var hotInc2 = WrapIncoming(batch, 800);
                var hotSlices2 = new List<BEpsilonMemSlice> { new(hotInc2, 1, 1) };
                var hotRouted2 = new List<(int, long, long, int, int)> { (0, 20, 10, 0, 1) };
                var hotOrder2 = new List<long>();
                hotBuckets.AttachRoutedToL1Buckets(hotSlices2, hotRouted2, new List<long> { 10, 20 }, parentId: 1, groupSize: 1, hotOrder2);
                var hotSpill2 = new List<BEpsilonSpillWorkItem>();
                hotBuckets.RefreshOrderAndDetachSpillWork(hotOrder2, hotSpill2, out _);
                hotBuckets.CommitSpilledPages(hotSpill2, new[] { new List<BEpsilonBufferPageRef> { new(603, 0) } }, new long[1], isFinalWatermarkFlush: false);
                var preempted = hotBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(preempted);
                Assert.Equal(2, preempted!.Pages.Count);
                Assert.Equal(602, preempted.Pages[0].PageId);
                Assert.Equal(603, preempted.Pages[1].PageId);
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
        public void PageMerger_Int64FastPathAndGenericKeys_ExactFoldingTombstonesAndKeyAlignment(bool keepZeroWeightTombstones)
        {
            // Part 1: Int64 Key0 fast path with duplicates, cancellations, pure weight-0 no-op, and key-aligned chunks.
            var b1 = CreateIntStringBatch(new[]
            {
                (1L, "a", 1),
                (1L, "b", 1),
                (1L, "c", 1),
                (2L, "cancel", 1),
                (4L, "keep", 2)
            }, _allocator!);
            var b2 = CreateIntStringBatch(new[]
            {
                (1L, "d", 1),
                (1L, "e", 1),
                (2L, "cancel", -1),
                (4L, "keep", 3)
            }, _allocator!);

            try
            {
                using var inc1 = WrapIncoming(b1, 512);
                using var inc2 = WrapIncoming(b2, 512);
                var slices = new List<BEpsilonMemSlice>
                {
                    new(inc1, 0, inc1.OutCount),
                    new(inc2, 0, inc2.OutCount)
                };

                var emitted = new List<(long Key, string Val, int Weight)>();
                var lastContinuesFlags = new List<bool>();
                long totalCanceled = 0;

                using (var merger = new BEpsilonPageMerger(
                    pages: null,
                    memSlices: slices,
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: keepZeroWeightTombstones,
                    allocator: _allocator!))
                {
                    var keyOrder = new List<int> { 0 };
                    while (true)
                    {
                        var res = merger.ReadNextChunk(2, true, keyOrder);
                        totalCanceled += res.CanceledRows;
                        if (res.Chunk == null)
                        {
                            if (res.CanceledRows == 0)
                            {
                                break;
                            }
                            continue;
                        }
                        try
                        {
                            lastContinuesFlags.Add(res.LastGroupContinues);
                            var c0 = res.Chunk.EventBatchData.Columns[0];
                            var c1 = res.Chunk.EventBatchData.Columns[1];
                            var dv = new DataValueContainer();
                            for (int r = 0; r < res.Chunk.Count; r++)
                            {
                                c0.GetValueAt(r, dv, default);
                                long k = dv.AsLong;
                                c1.GetValueAt(r, dv, default);
                                string v = dv.AsString.ToString();
                                emitted.Add((k, v, res.Chunk.Weights[r]));
                            }
                        }
                        finally
                        {
                            res.Chunk.Return();
                        }
                    }
                }

                // Key 1 has 5 rows ("a".."e"), so with maxRows=2 and alignChunksToKeyOrder=true,
                // chunk 1 must report LastGroupContinues=true while chunk 2/3 continue key 1.
                Assert.Contains(true, lastContinuesFlags);
                Assert.False(lastContinuesFlags[^1]);

                // (4, "keep") folded 2 + 3 = 5.
                Assert.Contains((4L, "keep", 5), emitted);

                // (2, "cancel") folded +1 + -1 = 0: emitted as tombstone iff keepZeroWeightTombstones.
                if (keepZeroWeightTombstones)
                {
                    Assert.Contains((2L, "cancel", 0), emitted);
                }
                else
                {
                    Assert.DoesNotContain(emitted, x => x.Key == 2L);
                    Assert.True(totalCanceled >= 2);
                }

                // Verify global ascending sort order.
                for (int i = 1; i < emitted.Count; i++)
                {
                    int cmp = emitted[i - 1].Key.CompareTo(emitted[i].Key);
                    if (cmp == 0)
                    {
                        cmp = string.CompareOrdinal(emitted[i - 1].Val, emitted[i].Val);
                    }
                    Assert.True(cmp < 0, $"Out of order at {i}: {emitted[i - 1]} vs {emitted[i]}");
                }
            }
            finally
            {
                b1.Return();
                b2.Return();
            }

            // Part 2: Generic string + null Key0 path (each input slice is pre-sorted: NULLs first).
            var s1 = CreateStringIntBatch(new[] { ((string?)null, 1L, 1), ("beta", 2L, 1) }, _allocator!);
            var s2 = CreateStringIntBatch(new[] { ((string?)null, 1L, 2), ("alpha", 3L, 1) }, _allocator!);
            try
            {
                using var incS1 = WrapIncoming(s1, 256);
                using var incS2 = WrapIncoming(s2, 256);
                using var merger = new BEpsilonPageMerger(
                    pages: null,
                    memSlices: new List<BEpsilonMemSlice> { new(incS1, 0, incS1.OutCount), new(incS2, 0, incS2.OutCount) },
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: keepZeroWeightTombstones,
                    allocator: _allocator!);

                var res = merger.ReadNextChunk(16, false, new List<int> { 0 });
                Assert.NotNull(res.Chunk);
                try
                {
                    Assert.Equal(3, res.Chunk!.Count);
                    var c0 = res.Chunk.EventBatchData.Columns[0];
                    var dv = new DataValueContainer();
                    c0.GetValueAt(0, dv, default);
                    Assert.True(dv.IsNull);
                    Assert.Equal(3, res.Chunk.Weights[0]); // folded 1 + 2
                    c0.GetValueAt(1, dv, default);
                    Assert.Equal("alpha", dv.AsString.ToString());
                    c0.GetValueAt(2, dv, default);
                    Assert.Equal("beta", dv.AsString.ToString());
                }
                finally
                {
                    res.Chunk!.Return();
                }
            }
            finally
            {
                s1.Return();
                s2.Return();
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task BEpsilonTreeStage_EndToEnd_MultiWatermarkAndAbortCleanupZeroLeaks(bool withKeyRouter)
        {
            var client = _stateManager!.GetOrCreateClient($"beps_e2e_{Guid.NewGuid():N}");
            MultiJoinTreeWriter? mainTree = null;
            if (withKeyRouter)
            {
                mainTree = await MultiJoinInputState.CreateWriter(client, "main_tree", new List<int> { 0 }, 2, _allocator!, ephemeral: false, pageSizeBytes: 512);
                // Seed enough rows into mainTree so height >= 2 and RouteSingleLevelBatchAsync routes into sibling buckets!
                string pad = new string('p', 64);
                var seedRows = Enumerable.Range(0, 600).Select(i => ((long)(i * 10), $"{pad}_{i:D4}", 1)).ToList();
                var seedBatch = CreateIntStringBatch(seedRows, _allocator!);
                try
                {
                    mainTree.Prepare(seedBatch.EventBatchData, seedBatch.Count);
                    for (int i = 0; i < seedBatch.Count; i++)
                    {
                        mainTree.Values[i] = new MultiJoinWeight(seedBatch.Weights[i]);
                    }
                    await mainTree.Inserter.ApplyBatch(mainTree.Refs, mainTree.Values, seedBatch.Count, mainTree.Sorted, mainTree.Tags, new MultiJoinSecondaryMutator(2), seedBatch.Count * 80);
                    mainTree.Release(seedBatch.Count);
                }
                finally
                {
                    seedBatch.Return();
                }
            }

            var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "e2e",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 4096,
                l1FlushBytes: 2048,
                globalMaxBufferedBytes: 128 * 1024,
                bufferPageTargetBytes: 2048,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 64);

            if (mainTree != null)
            {
                stage.SetKeyRouter(mainTree.Tree as IBPlusTreeKeyRouter<ColumnRowReference>);
            }

            try
            {
                // Watermark 1 & Watermark 2: verify exact net rows across two full cycles.
                for (int wm = 1; wm <= 2; wm++)
                {
                    var expected = new Dictionary<(long, string), long>();
                    var rng = new Random(100 + wm);
                    var chunkChannel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                    var producerTask = Task.Run(() => stage.RunContinuousElevatorProducerAsync(chunkChannel.Writer, _allocator!, CancellationToken.None));

                    var actual = new Dictionary<(long, string), long>();
                    var consumerTask = Task.Run(async () =>
                    {
                        var dv = new DataValueContainer();
                        await foreach (var item in chunkChannel.Reader.ReadAllAsync())
                        {
                            if (item.Chunk == null)
                            {
                                if (item.ReleaseBytes > 0)
                                {
                                    stage.ReleaseInFlightBytes(item.ReleaseBytes);
                                }
                                continue;
                            }
                            try
                            {
                                var c0 = item.Chunk.EventBatchData.Columns[0];
                                var c1 = item.Chunk.EventBatchData.Columns[1];
                                for (int r = 0; r < item.Chunk.Count; r++)
                                {
                                    c0.GetValueAt(r, dv, default);
                                    long k = dv.AsLong;
                                    c1.GetValueAt(r, dv, default);
                                    string v = dv.AsString.ToString();
                                    var tuple = (k, v);
                                    long next = (actual.TryGetValue(tuple, out long cur) ? cur : 0) + item.Chunk.Weights[r];
                                    if (next == 0) actual.Remove(tuple);
                                    else actual[tuple] = next;
                                }
                            }
                            finally
                            {
                                item.Chunk.Return();
                            }
                        }
                    });

                    for (int b = 0; b < 6; b++)
                    {
                        var rows = new List<(long, string, int)>(150);
                        for (int i = 0; i < 150; i++)
                        {
                            long k = rng.Next(0, 6000);
                            string v = $"wm{wm}_{k % 7}";
                            int w = (i % 5 == 0) ? -1 : 1;
                            rows.Add((k, v, w));
                            var tuple = (k, v);
                            long next = (expected.TryGetValue(tuple, out long cur) ? cur : 0) + w;
                            if (next == 0) expected.Remove(tuple);
                            else expected[tuple] = next;
                        }
                        var batch = CreateIntStringBatch(rows, _allocator!);
                        try
                        {
                            stage.AddBatch(batch, 150 * 48);
                        }
                        finally
                        {
                            batch.Return();
                        }

                        if (stage.ShouldFlushRoot || b == 5)
                        {
                            var plan = stage.DetachLiveBatchesToPlan();
                            if (stage.HasKeyRouter)
                            {
                                bool routed = false;
                                for (int attempt = 0; attempt < 32; attempt++)
                                {
                                    if (stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, out long missingPageId))
                                    {
                                        routed = true;
                                        break;
                                    }
                                    if (missingPageId >= 0)
                                    {
                                        await stage.WarmKeyRouterNodeAsync(missingPageId);
                                    }
                                    else
                                    {
                                        break;
                                    }
                                }
                                if (!routed)
                                {
                                    plan.DirectLeafFallback = true;
                                }
                            }
                            else
                            {
                                plan.DirectLeafFallback = true;
                            }
                            await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: b == 5, _allocator!, CancellationToken.None);
                        }
                    }

                    await producerTask;
                    await consumerTask;
                    Assert.Equal(expected.Count, actual.Count);
                    foreach (var kv in expected)
                    {
                        Assert.True(actual.TryGetValue(kv.Key, out long got), $"Missing {kv.Key} on wm {wm}");
                        Assert.Equal(kv.Value, got);
                    }
                    stage.ResetForNextWatermark();
                }

                // Cycle 3: True MID-DRAIN cancellation (cancel after producer yields chunk 1 while more buckets/chunks remain) + ClearOnAbortAsync leaves zero leaks (F41).
                for (int f = 0; f < 12; f++)
                {
                    var abortRows = Enumerable.Range(f * 128, 128).Select(i => ((long)i, $"abort_{i}", 1)).ToList();
                    var abortBatch = CreateIntStringBatch(abortRows, _allocator!);
                    try
                    {
                        stage.AddBatch(abortBatch, 128 * 48);
                    }
                    finally
                    {
                        abortBatch.Return();
                    }
                    var abortPlan = stage.DetachLiveBatchesToPlan();
                    abortPlan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(abortPlan, isFinalWatermarkFlush: f == 11, _allocator!, CancellationToken.None);
                }

                using var cts = new CancellationTokenSource();
                var abortCh = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var abortProducer = Task.Run(() =>
                    stage.RunContinuousElevatorProducerAsync(abortCh.Writer, _allocator!, cts.Token));
                // Wait for chunk 1 to be produced, then cancel while remaining buckets/chunks are still queued/blocked on the bounded channel.
                bool gotChunk = false;
                while (await abortCh.Reader.WaitToReadAsync())
                {
                    if (abortCh.Reader.TryRead(out var firstItem))
                    {
                        if (firstItem.Chunk != null)
                        {
                            gotChunk = true;
                            firstItem.Chunk.Return();
                            cts.Cancel();
                            break;
                        }
                        if (firstItem.ReleaseBytes > 0) stage.ReleaseInFlightBytes(firstItem.ReleaseBytes);
                    }
                }
                Assert.True(gotChunk, "Expected producer to emit at least one chunk before mid-drain cancellation.");
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await abortProducer.WaitAsync(TimeSpan.FromSeconds(5)));
                while (abortCh.Reader.TryRead(out var remItem))
                {
                    remItem.Chunk?.Return();
                }
                Assert.True(stage.HasData, "Expected unconsumed buckets to remain in stage before ClearOnAbortAsync.");
                await stage.ClearOnAbortAsync();
                Assert.False(stage.HasData);
            }
            finally
            {
                await stage.DisposeAsync();
                if (mainTree != null)
                {
                    await mainTree.Tree.Clear();
                }
            }

            // Dispose state manager so cached B+ tree pages release native memory before asserting 0 leaks.
            _stateManager.Dispose();
            _stateManager = null;
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task PageMerger_StreamingMultiPageRuns_FoldsAlignsAndDisposesZeroLeaks(bool keepZeroWeightTombstones)
        {
            var client = _stateManager!.GetOrCreateClient($"beps_stream_merger_{Guid.NewGuid():N}");
            var store0 = await MultiJoinInputState.CreateWriter(client, "run_store_0", new List<int> { 0 }, 2, _allocator!, ephemeral: true, pageSizeBytes: 512);
            var store1 = await MultiJoinInputState.CreateWriter(client, "run_store_1", new List<int> { 0 }, 2, _allocator!, ephemeral: true, pageSizeBytes: 512);
            await store0.Tree.Clear();
            await store1.Tree.Clear();
            var stores = new[] { store0, store1 };

            BEpsilonBufferPageRef WritePage(byte storeIdx, IReadOnlyList<(long Key, string Val, int Weight)> rows)
            {
                var batch = CreateIntStringBatch(rows, _allocator!);
                try
                {
                    using var inc = WrapIncoming(batch, rows.Count * 32);
                    var pages = new List<BEpsilonBufferPageRef>();
                    using var m = new BEpsilonPageMerger(
                        null,
                        new List<BEpsilonMemSlice> { new(inc, 0, inc.OutCount) },
                        columnCount: 2,
                        keyCol0: 0,
                        remainingCols: new[] { 1 },
                        keepZeroWeightTombstones: true,
                        allocator: _allocator!);
                    m.WriteSortedDiskPages(stores[storeIdx], storeIdx, maxRowsPerPage: 64, pages, out _);
                    return Assert.Single(pages);
                }
                finally
                {
                    batch.Return();
                }
            }

            // Build 2 multi-page sorted runs where keys span across page boundaries and duplicate rows fold across runs.
            var run0 = new List<BEpsilonBufferPageRef>
            {
                WritePage(0, new[] { (1L, "a", 1), (1L, "b", 1), (2L, "cancel", 1) }),
                WritePage(0, new[] { (2L, "keep", 2), (5L, "z", 1) })
            };
            var run1 = new List<BEpsilonBufferPageRef>
            {
                WritePage(1, new[] { (1L, "c", 1), (1L, "d", 1), (2L, "cancel", -1) }),
                WritePage(1, new[] { (2L, "keep", 3), (4L, "m", 1) })
            };

            var emitted = new List<(long Key, string Val, int Weight)>();
            var lastContinues = new List<bool>();
            long totalCanceled = 0;

            using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                stores,
                columnCount: 2,
                keyCol0: 0,
                remainingCols: new[] { 1 },
                keepZeroWeightTombstones: keepZeroWeightTombstones,
                allocator: _allocator!,
                CancellationToken.None))
            {
                var keyOrder = new List<int> { 0 };
                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(2, true, keyOrder, CancellationToken.None);
                    totalCanceled += res.CanceledRows;
                    if (res.Chunk == null)
                    {
                        if (res.CanceledRows == 0)
                        {
                            break;
                        }
                        continue;
                    }
                    try
                    {
                        lastContinues.Add(res.LastGroupContinues);
                        var c0 = res.Chunk.EventBatchData.Columns[0];
                        var c1 = res.Chunk.EventBatchData.Columns[1];
                        var dv = new DataValueContainer();
                        for (int r = 0; r < res.Chunk.Count; r++)
                        {
                            c0.GetValueAt(r, dv, default);
                            long k = dv.AsLong;
                            c1.GetValueAt(r, dv, default);
                            string v = dv.AsString.ToString();
                            emitted.Add((k, v, res.Chunk.Weights[r]));
                        }
                    }
                    finally
                    {
                        res.Chunk.Return();
                    }
                }
            }

            Assert.Contains((2L, "keep", 5), emitted);
            Assert.Contains((4L, "m", 1), emitted);
            Assert.Contains((5L, "z", 1), emitted);
            if (keepZeroWeightTombstones)
            {
                Assert.Contains((2L, "cancel", 0), emitted);
            }
            else
            {
                Assert.DoesNotContain(emitted, x => x.Key == 2L && x.Val == "cancel");
                Assert.True(totalCanceled >= 2);
            }
            for (int i = 1; i < emitted.Count; i++)
            {
                int cmp = emitted[i - 1].Key.CompareTo(emitted[i].Key);
                if (cmp == 0) cmp = string.CompareOrdinal(emitted[i - 1].Val, emitted[i].Val);
                Assert.True(cmp < 0, $"Out of order at {i}: {emitted[i - 1]} vs {emitted[i]}");
            }

            // Early-dispose test: leave unread pages on disk and verify Dispose frees them cleanly with zero leaks.
            var abortRun = new List<BEpsilonBufferPageRef>
            {
                WritePage(0, new[] { (10L, "p0", 1) }),
                WritePage(0, new[] { (20L, "p1", 1) }),
                WritePage(0, new[] { (30L, "p2", 1) })
            };
            using (var abortMerger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { abortRun },
                stores,
                columnCount: 2,
                keyCol0: 0,
                remainingCols: new[] { 1 },
                keepZeroWeightTombstones: false,
                allocator: _allocator!,
                CancellationToken.None))
            {
                // Intentionally read nothing and dispose immediately.
            }

            await store0.Tree.Clear();
            await store1.Tree.Clear();
            _stateManager.Dispose();
            _stateManager = null;
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task BEpsilonTreeStage_BoundedRamTwoPassCompaction_ExactOutputAndZeroLeaks()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_2pass_{Guid.NewGuid():N}");
            var mainTree = await MultiJoinInputState.CreateWriter(client, "main_2pass", new List<int> { 0 }, 2, _allocator!, ephemeral: false, pageSizeBytes: 512);
            string pad = new string('q', 64);
            var seedRows = Enumerable.Range(0, 600).Select(i => ((long)(i * 10), $"{pad}_{i:D4}", 1)).ToList();
            var seedBatch = CreateIntStringBatch(seedRows, _allocator!);
            try
            {
                mainTree.Prepare(seedBatch.EventBatchData, seedBatch.Count);
                for (int i = 0; i < seedBatch.Count; i++)
                {
                    mainTree.Values[i] = new MultiJoinWeight(seedBatch.Weights[i]);
                }
                await mainTree.Inserter.ApplyBatch(mainTree.Refs, mainTree.Values, seedBatch.Count, mainTree.Sorted, mainTree.Tags, new MultiJoinSecondaryMutator(2), seedBatch.Count * 80);
                mainTree.Release(seedBatch.Count);
            }
            finally
            {
                seedBatch.Return();
            }

            // Use a high L1 flush threshold so 60 root flushes accumulate > 32 pages (~1.5 MB total) in buckets before
            // watermark drain, exercising Pass-1 compaction + Pass-2 streaming merge and proving bounded merge peak RAM (F21).
            var mergePeakAlloc = new PeakTrackingAllocator(_allocator!);
            const int targetPageBytes = 16 * 1024;
            var stage = new BEpsilonTreeStage(
                client,
                mergePeakAlloc,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "twopass",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: true,
                rootFlushBytes: 256,
                l1FlushBytes: 64 * 1024 * 1024,
                globalMaxBufferedBytes: 64 * 1024 * 1024,
                bufferPageTargetBytes: targetPageBytes,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 32);
            stage.SetKeyRouter(mainTree.Tree as IBPlusTreeKeyRouter<ColumnRowReference>);

            try
            {
                var expected = new Dictionary<(long, string), long>();
                var rng = new Random(777);
                string compactionPad = new string('p', 900);
                long totalRawSpilledBytes = 0;

                // Spill 60 separate batches (~24 KB each, ~1.44 MB total) before starting the drain so buckets trigger Pass-1 compaction.
                for (int flush = 0; flush < 60; flush++)
                {
                    var rows = new List<(long, string, int)>(24);
                    for (int i = 0; i < 24; i++)
                    {
                        long k = rng.Next(0, 6000);
                        string v = $"v_{k % 5}_{compactionPad}";
                        int w = (i % 4 == 0) ? -1 : 1;
                        rows.Add((k, v, w));
                        var tuple = (k, v);
                        long next = (expected.TryGetValue(tuple, out long cur) ? cur : 0) + w;
                        if (next == 0) expected.Remove(tuple);
                        else expected[tuple] = next;
                    }
                    var batch = CreateIntStringBatch(rows, _allocator!);
                    try
                    {
                        long bBytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                        totalRawSpilledBytes += bBytes;
                        stage.AddBatch(batch, bBytes);
                    }
                    finally
                    {
                        batch.Return();
                    }
                    var plan = stage.DetachLiveBatchesToPlan();
                    if (!stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, out _))
                    {
                        plan.DirectLeafFallback = true;
                    }
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: flush == 59, mergePeakAlloc, CancellationToken.None);
                }

                long peakBaseline = mergePeakAlloc.CurrentBytes;
                mergePeakAlloc.ResetPeak();
                var chunkChannel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producerTask = Task.Run(() => stage.RunContinuousElevatorProducerAsync(chunkChannel.Writer, mergePeakAlloc, CancellationToken.None));

                var actual = new Dictionary<(long, string), long>();
                var dv = new DataValueContainer();
                await foreach (var item in chunkChannel.Reader.ReadAllAsync())
                {
                    if (item.Chunk == null)
                    {
                        if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                        continue;
                    }
                    try
                    {
                        var c0 = item.Chunk.EventBatchData.Columns[0];
                        var c1 = item.Chunk.EventBatchData.Columns[1];
                        for (int r = 0; r < item.Chunk.Count; r++)
                        {
                            c0.GetValueAt(r, dv, default);
                            long k = dv.AsLong;
                            c1.GetValueAt(r, dv, default);
                            string v = dv.AsString.ToString();
                            var tuple = (k, v);
                            long next = (actual.TryGetValue(tuple, out long cur) ? cur : 0) + item.Chunk.Weights[r];
                            if (next == 0) actual.Remove(tuple);
                            else actual[tuple] = next;
                        }
                    }
                    finally
                    {
                        item.Chunk.Return();
                    }
                }

                await producerTask;
                long extraMergePeak = mergePeakAlloc.PeakBytes - peakBaseline;
                Assert.True(stage.Pass1CompactionCountForTests >= 1, "Expected Pass-1 compaction to run for >32 pages.");
                Assert.True(extraMergePeak < totalRawSpilledBytes,
                    $"Expected bounded two-pass merge peak ({extraMergePeak:N0} B) to stay below loading all spilled pages ({totalRawSpilledBytes:N0} B).");
                Assert.Equal(0L, mergePeakAlloc.CurrentBytes);
                Assert.Equal(expected.Count, actual.Count);
                foreach (var kv in expected)
                {
                    Assert.True(actual.TryGetValue(kv.Key, out long got), $"Missing {kv.Key}");
                    Assert.Equal(kv.Value, got);
                }
                Assert.Equal(0L, stage.TotalStagedRows);
            }
            finally
            {
                await stage.DisposeAsync();
                await mainTree.Tree.Clear();
            }

            _stateManager.Dispose();
            _stateManager = null;
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void PageMerger_ColumnWithOffsetFastPathAndNullFallback_ExactOutputAndZeroLeaks()
        {
            // Backing batch with rows out of order; ColumnWithOffset selects a sorted subset (like Exchange output).
            var backing = CreateIntStringBatch(new[]
            {
                (30L, "thirty", 1),
                (10L, "ten", 2),
                (20L, "twenty", 1),
                (40L, "forty", 1)
            }, _allocator!);

            var directBatch = CreateIntStringBatch(new[]
            {
                (10L, "ten", 3),
                (25L, "twentyfive", 1)
            }, _allocator!);

            // Non-null view selecting rows [1 (10), 2 (20), 0 (30)] in sorted order.
            var viewOffsets = new PrimitiveList<int>(_allocator!, 3);
            viewOffsets.Add(1);
            viewOffsets.Add(2);
            viewOffsets.Add(0);

            var viewWeights = new PrimitiveList<int>(_allocator!, 3);
            viewWeights.Add(2);
            viewWeights.Add(1);
            viewWeights.Add(1);
            var viewIters = new PrimitiveList<uint>(_allocator!, 3);
            viewIters.Add(0);
            viewIters.Add(0);
            viewIters.Add(0);

            var viewCol0 = new ColumnWithOffset(backing.EventBatchData.Columns[0], viewOffsets);
            var viewCol1 = new ColumnWithOffset(backing.EventBatchData.Columns[1], viewOffsets);
            var viewBatch = new EventBatchWeighted(viewWeights, viewIters, new EventBatchData(new IColumn[] { viewCol0, viewCol1 }));
            viewBatch.Rent(1);

            // Nullable view with NullValueIndex (-1) in offset 0 -> must cleanly take the nullable fallback.
            var nullOffsets = new PrimitiveList<int>(_allocator!, 2);
            nullOffsets.Add(ColumnWithOffset.NullValueIndex);
            nullOffsets.Add(3); // (40, "forty")

            var nullWeights = new PrimitiveList<int>(_allocator!, 2);
            nullWeights.Add(1);
            nullWeights.Add(2);
            var nullIters = new PrimitiveList<uint>(_allocator!, 2);
            nullIters.Add(0);
            nullIters.Add(0);

            var nullCol0 = new ColumnWithOffset(backing.EventBatchData.Columns[0], nullOffsets);
            var nullCol1 = new ColumnWithOffset(backing.EventBatchData.Columns[1], nullOffsets);
            var nullBatch = new EventBatchWeighted(nullWeights, nullIters, new EventBatchData(new IColumn[] { nullCol0, nullCol1 }));
            nullBatch.Rent(1);

            try
            {
                // Part 1: Mixed direct Column + non-null ColumnWithOffset (exercises unwrapped Int64 + String fast gather).
                using (var incView = WrapIncoming(viewBatch, 256))
                using (var incDirect = WrapIncoming(directBatch, 256))
                using (var merger = new BEpsilonPageMerger(
                    pages: null,
                    memSlices: new List<BEpsilonMemSlice>
                    {
                        new(incView, 0, incView.OutCount),
                        new(incDirect, 0, incDirect.OutCount)
                    },
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: false,
                    allocator: _allocator!))
                {
                    var res = merger.ReadNextChunk(16, false, new List<int> { 0 });
                    Assert.NotNull(res.Chunk);
                    try
                    {
                        var actual = new List<(long Key, string Val, int Weight)>();
                        var dv = new DataValueContainer();
                        for (int r = 0; r < res.Chunk!.Count; r++)
                        {
                            res.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                            long k = dv.AsLong;
                            res.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                            actual.Add((k, dv.AsString.ToString(), res.Chunk.Weights[r]));
                        }
                        Assert.Equal(new[]
                        {
                            (10L, "ten", 5),
                            (20L, "twenty", 1),
                            (25L, "twentyfive", 1),
                            (30L, "thirty", 1)
                        }, actual);
                    }
                    finally
                    {
                        res.Chunk!.Return();
                    }
                }

                // Part 2: ColumnWithOffset containing NullValueIndex (-1) must fall back safely and emit NULL first.
                using (var incNull = WrapIncoming(nullBatch, 256))
                using (var incDirect = WrapIncoming(directBatch, 256))
                using (var merger = new BEpsilonPageMerger(
                    pages: null,
                    memSlices: new List<BEpsilonMemSlice>
                    {
                        new(incNull, 0, incNull.OutCount),
                        new(incDirect, 0, incDirect.OutCount)
                    },
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: false,
                    allocator: _allocator!))
                {
                    var res = merger.ReadNextChunk(16, false, new List<int> { 0 });
                    Assert.NotNull(res.Chunk);
                    try
                    {
                        Assert.Equal(4, res.Chunk!.Count);
                        var dv = new DataValueContainer();
                        res.Chunk.EventBatchData.Columns[0].GetValueAt(0, dv, default);
                        Assert.True(dv.IsNull);
                        res.Chunk.EventBatchData.Columns[1].GetValueAt(0, dv, default);
                        Assert.True(dv.IsNull);
                        res.Chunk.EventBatchData.Columns[0].GetValueAt(3, dv, default);
                        Assert.Equal(40L, dv.AsLong);
                        res.Chunk.EventBatchData.Columns[1].GetValueAt(3, dv, default);
                        Assert.Equal("forty", dv.AsString.ToString());
                        Assert.Equal(2, res.Chunk.Weights[3]);
                    }
                    finally
                    {
                        res.Chunk!.Return();
                    }
                }
            }
            finally
            {
                viewBatch.Return();
                nullBatch.Return();
                directBatch.Return();
                backing.Return();
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void PageMerger_PrimitiveFastGatherTypes_DecimalTimestampBoolNull_ExactOutputAndZeroLeaks()
        {
            const int rowsPerBatch = 40; // > 32 rows to span multiple 32-bit words in BoolColumn BitmapList
            EventBatchWeighted MakeBatch(int startKey, int step)
            {
                var cKey = Column.Create(_allocator!);
                var cDec = Column.Create(_allocator!);
                var cTs = Column.Create(_allocator!);
                var cBool = Column.Create(_allocator!);
                var cNull = Column.Create(_allocator!);
                var weights = new PrimitiveList<int>(_allocator!, rowsPerBatch);
                var iters = new PrimitiveList<uint>(_allocator!, rowsPerBatch);
                for (int i = 0; i < rowsPerBatch; i++)
                {
                    long k = startKey + (long)i * step;
                    cKey.Add(new Int64Value(k));
                    cDec.Add(new DecimalValue(k * 1.25m));
                    cTs.Add(new TimestampTzValue(1_700_000_000_000L + k * 1000L, (short)(k % 60)));
                    cBool.Add(new BoolValue((k % 3) == 0));
                    cNull.Add(NullValue.Instance);
                    weights.Add(1);
                    iters.Add(0);
                }
                var batch = new EventBatchWeighted(weights, iters, new EventBatchData(new IColumn[] { cKey, cDec, cTs, cBool, cNull }));
                batch.Rent(1);
                return batch;
            }

            var b1 = MakeBatch(0, 2); // even keys: 0, 2, 4, ..., 78
            var b2 = MakeBatch(1, 2); // odd keys: 1, 3, 5, ..., 79
            try
            {
                using var inc1 = WrapIncoming(b1, 4096);
                using var inc2 = WrapIncoming(b2, 4096);
                using var merger = new BEpsilonPageMerger(
                    pages: null,
                    memSlices: new List<BEpsilonMemSlice>
                    {
                        new(inc1, 0, inc1.OutCount),
                        new(inc2, 0, inc2.OutCount)
                    },
                    columnCount: 5,
                    keyCol0: 0,
                    remainingCols: new[] { 1, 2, 3, 4 },
                    keepZeroWeightTombstones: false,
                    allocator: _allocator!);

                var res = merger.ReadNextChunk(256, false, new List<int> { 0 });
                Assert.NotNull(res.Chunk);
                try
                {
                    Assert.Equal(rowsPerBatch * 2, res.Chunk!.Count);
                    var cols = res.Chunk.EventBatchData.Columns;
                    var dv = new DataValueContainer();
                    for (int r = 0; r < res.Chunk.Count; r++)
                    {
                        cols[0].GetValueAt(r, dv, default);
                        Assert.Equal((long)r, dv.AsLong);

                        cols[1].GetValueAt(r, dv, default);
                        Assert.Equal(r * 1.25m, dv.AsDecimal);

                        cols[2].GetValueAt(r, dv, default);
                        Assert.Equal(new TimestampTzValue(1_700_000_000_000L + r * 1000L, (short)(r % 60)), dv.AsTimestamp);

                        cols[3].GetValueAt(r, dv, default);
                        Assert.Equal((r % 3) == 0, dv.AsBool);

                        cols[4].GetValueAt(r, dv, default);
                        Assert.True(dv.IsNull);
                    }
                }
                finally
                {
                    res.Chunk!.Return();
                }
            }
            finally
            {
                b1.Return();
                b2.Return();
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task PageMerger_LastGroupContinues_CancelingTrailingGroupDoesNotLieOrDeadlock()
        {
            // F5 regression: 2 * targetRows = 8 surviving rows for k=5, followed by canceling (k=5, "cancel", +1/-1) across pages.
            var rowsP0 = new List<(long, string, int)>();
            for (int i = 0; i < 8; i++) rowsP0.Add((5L, $"v_{i:D2}", 1));
            rowsP0.Add((5L, "z_cancel", 1));
            var rowsP1 = new List<(long, string, int)> { (5L, "z_cancel", -1), (6L, "next_group", 1) };

            var b0 = CreateIntStringBatch(rowsP0, _allocator!);
            var b1 = CreateIntStringBatch(rowsP1, _allocator!);
            try
            {
                // 1-pass check (with trailing k=6)
                using var inc0 = WrapIncoming(b0, 1024);
                using var inc1 = WrapIncoming(b1, 1024);
                using (var merger = new BEpsilonPageMerger(
                    null,
                    new List<BEpsilonMemSlice> { new(inc0, 0, inc0.OutCount), new(inc1, 0, inc1.OutCount) },
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: false,
                    _allocator!))
                {
                    var c1 = merger.ReadNextChunk(targetRows: 4, alignChunksToKeyOrder: true, alignKeyOrder: new[] { 0 });
                    try
                    {
                        Assert.NotNull(c1.Chunk);
                        Assert.Equal(8, c1.Chunk!.Count);
                        // Remaining (k=5, "z_cancel", +1/-1) folded to 0, so k=5 MUST NOT claim continuation!
                        Assert.False(c1.LastGroupContinues);
                    }
                    finally { c1.Chunk?.Return(); }

                    var c2 = merger.ReadNextChunk(targetRows: 4, alignChunksToKeyOrder: true, alignKeyOrder: new[] { 0 });
                    try
                    {
                        Assert.NotNull(c2.Chunk);
                        Assert.Equal(1, c2.Chunk!.Count);
                        var dv = new DataValueContainer();
                        c2.Chunk.EventBatchData.Columns[0].GetValueAt(0, dv, default);
                        Assert.Equal(6L, dv.AsLong);
                        Assert.False(c2.LastGroupContinues);
                    }
                    finally { c2.Chunk?.Return(); }

                    // Idempotent Dispose check (F25)
                    merger.Dispose();
                }

                // 2-pass streaming check WITH a surviving k=5 row AFTER the canceling pair (must confirm LastGroupContinues=true and emit carried row on Chunk 2!).
                var streamClient = _stateManager!.GetOrCreateClient($"f5_stream_client_{Guid.NewGuid():N}");
                var store = await MultiJoinInputState.CreateWriter(streamClient, $"f5_stream_{Guid.NewGuid():N}", new List<int> { 0 }, 2, _allocator!, ephemeral: true);
                var rowsP1Survive = new List<(long, string, int)> { (5L, "z_cancel", -1), (5L, "zz_survive", 1) };
                var b1s = CreateIntStringBatch(rowsP1Survive, _allocator!);
                try
                {
                    using var inc0s = WrapIncoming(b0, 1024);
                    using var inc1s = WrapIncoming(b1s, 1024);
                    var run0 = new List<BEpsilonBufferPageRef>();
                    var run1 = new List<BEpsilonBufferPageRef>();
                    using (var m0 = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc0s, 0, inc0s.OutCount) }, 2, 0, new[] { 1 }, false, _allocator!))
                    {
                        m0.WriteSortedDiskPages(store, 0, 100, run0, out _);
                    }
                    using (var m1 = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc1s, 0, inc1s.OutCount) }, 2, 0, new[] { 1 }, false, _allocator!))
                    {
                        m1.WriteSortedDiskPages(store, 0, 100, run1, out _);
                    }

                    using var sMerger = await BEpsilonPageMerger.CreateStreamingAsync(
                        new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                        new[] { store },
                        columnCount: 2,
                        keyCol0: 0,
                        remainingCols: new[] { 1 },
                        keepZeroWeightTombstones: false,
                        _allocator!,
                        CancellationToken.None);

                    var sc1 = await sMerger.ReadNextChunkAsync(4, true, new[] { 0 }, CancellationToken.None);
                    try
                    {
                        Assert.NotNull(sc1.Chunk);
                        Assert.Equal(8, sc1.Chunk!.Count);
                        Assert.True(sc1.LastGroupContinues);
                    }
                    finally { sc1.Chunk?.Return(); }

                    var sc2 = await sMerger.ReadNextChunkAsync(4, true, new[] { 0 }, CancellationToken.None);
                    try
                    {
                        Assert.NotNull(sc2.Chunk);
                        Assert.Equal(1, sc2.Chunk!.Count);
                        var dv = new DataValueContainer();
                        sc2.Chunk.EventBatchData.Columns[1].GetValueAt(0, dv, default);
                        Assert.Equal("zz_survive", dv.AsString.ToString());
                        Assert.False(sc2.LastGroupContinues);
                    }
                    finally { sc2.Chunk?.Return(); }
                }
                finally
                {
                    b1s.Return();
                    await store.Tree.Clear();
                }
            }
            finally
            {
                b0.Return();
                b1.Return();
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        private sealed class PeakTrackingAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private long _current;
            private long _peak;

            public PeakTrackingAllocator(IMemoryAllocator inner) => _inner = inner;
            public long CurrentBytes => Volatile.Read(ref _current);
            public long PeakBytes => Volatile.Read(ref _peak);

            public void ResetPeak() => Volatile.Write(ref _peak, Volatile.Read(ref _current));

            private void UpdatePeak(long val)
            {
                long prev;
                while (val > (prev = Volatile.Read(ref _peak)))
                {
                    if (Interlocked.CompareExchange(ref _peak, val, prev) == prev) break;
                }
            }

            public System.Buffers.IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public System.Buffers.IMemoryOwner<byte> Realloc(System.Buffers.IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);

            public FlowtideMemory AllocateMemory(int size)
            {
                var m = _inner.AllocateMemory(size);
                UpdatePeak(Interlocked.Add(ref _current, m.Length));
                return m;
            }

            public void Free(ref FlowtideMemory memory)
            {
                int len = memory.Length;
                _inner.Free(ref memory);
                Interlocked.Add(ref _current, -len);
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                int oldLen = memory.Length;
                _inner.Realloc(ref memory, size);
                UpdatePeak(Interlocked.Add(ref _current, memory.Length - oldLen));
            }
        }

        [Fact]
        public async Task PageMerger_StreamingDuplicateCursorRetiresPickedPage_NoUafOrCorruption()
        {
            // R2-F1 regression: tests BOTH surviving-pick and canceling-pick when duplicate run 1 retires a picked page P1.
            var client = _stateManager!.GetOrCreateClient($"r2f1_client_{Guid.NewGuid():N}");
            var store = await MultiJoinInputState.CreateWriter(client, $"r2f1_store_{Guid.NewGuid():N}", new List<int> { 0 }, 2, _allocator!, ephemeral: true);

            // Trigger 1 (surviving): Run 1 has P1=[(5,"p1_keep",+1),(10,"dup",+1)] and P1b=[(30,"end",+1)].
            // Run 0 has P0=[(10,"dup",+1),(20,"cancel",+1)] and P0b=[(20,"cancel",-1)]? Put (20,"cancel",-1) in Run 1 P1b!
            // Fold k=5 picks from P1 (P1.PageHasPicks=true).
            // Fold k=10: winIdx=0 (P0, PageHasPicks=false), duplicate nextIdx=1 retires P1 into _retiredPages!
            // P0 MUST get PageHasPicks=true so when k=20 cancels and finishes P0 in the SAME chunk, P0 is NOT disposed!
            var bP0 = CreateIntStringBatch(new[] { (10L, "dup_keep", 1), (20L, "cancel_me", 1) }, _allocator!);
            var bP1 = CreateIntStringBatch(new[] { (5L, "p1_picked", 1), (10L, "dup_keep", 1) }, _allocator!);
            var bP1b = CreateIntStringBatch(new[] { (20L, "cancel_me", -1), (30L, "tail", 1) }, _allocator!);

            // Trigger 2 (canceling): Run 1 has Q1=[(5,"q1_picked",+1),(10,"cancel_dup",-1)].
            // Run 0 has Q0=[(10,"cancel_dup",+1),(20,"q0_keep",+1)].
            // Fold k=5 picks from Q1 (Q1.PageHasPicks=true).
            // Fold k=10: winIdx=0 stays in Q0 (PageHasPicks=false), duplicate nextIdx=1 cancels sumWeight=0 and retires Q1!
            // Merger MUST NOT dispose Q1 (which has picked k=5!) or overwrite Q0's live batch slot!
            var bQ0 = CreateIntStringBatch(new[] { (10L, "cancel_dup", 1), (20L, "q0_keep", 1) }, _allocator!);
            var bQ1 = CreateIntStringBatch(new[] { (5L, "q1_picked", 1), (10L, "cancel_dup", -1) }, _allocator!);

            try
            {
                // Run Trigger 1
                var r0 = new List<BEpsilonBufferPageRef>();
                var r1 = new List<BEpsilonBufferPageRef>();
                using (var inc = WrapIncoming(bP0, 512))
                using (var m = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc, 0, inc.OutCount) }, 2, 0, new[] { 1 }, false, _allocator!))
                    m.WriteSortedDiskPages(store, 0, 10, r0, out _);
                using (var inc = WrapIncoming(bP1, 512))
                using (var m = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc, 0, inc.OutCount) }, 2, 0, new[] { 1 }, false, _allocator!))
                    m.WriteSortedDiskPages(store, 0, 10, r1, out _);
                using (var inc = WrapIncoming(bP1b, 512))
                using (var m = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc, 0, inc.OutCount) }, 2, 0, new[] { 1 }, false, _allocator!))
                    m.WriteSortedDiskPages(store, 0, 10, r1, out _);

                using (var sm = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { r0, r1 }, new[] { store }, 2, 0, new[] { 1 }, false, _allocator!, CancellationToken.None))
                {
                    var res = await sm.ReadNextChunkAsync(100, false, null, CancellationToken.None);
                    try
                    {
                        Assert.NotNull(res.Chunk);
                        Assert.Equal(3, res.Chunk!.Count);
                        var dv = new DataValueContainer();
                        res.Chunk.EventBatchData.Columns[0].GetValueAt(0, dv, default); Assert.Equal(5L, dv.AsLong);
                        res.Chunk.EventBatchData.Columns[1].GetValueAt(0, dv, default); Assert.Equal("p1_picked", dv.AsString.ToString());
                        res.Chunk.EventBatchData.Columns[0].GetValueAt(1, dv, default); Assert.Equal(10L, dv.AsLong);
                        res.Chunk.EventBatchData.Columns[1].GetValueAt(1, dv, default); Assert.Equal("dup_keep", dv.AsString.ToString());
                        Assert.Equal(2, res.Chunk.Weights[1]);
                        res.Chunk.EventBatchData.Columns[0].GetValueAt(2, dv, default); Assert.Equal(30L, dv.AsLong);
                        res.Chunk.EventBatchData.Columns[1].GetValueAt(2, dv, default); Assert.Equal("tail", dv.AsString.ToString());
                    }
                    finally { res.Chunk?.Return(); }
                }

                // Run Trigger 2
                var q0 = new List<BEpsilonBufferPageRef>();
                var q1 = new List<BEpsilonBufferPageRef>();
                using (var inc = WrapIncoming(bQ0, 512))
                using (var m = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc, 0, inc.OutCount) }, 2, 0, new[] { 1 }, false, _allocator!))
                    m.WriteSortedDiskPages(store, 0, 10, q0, out _);
                using (var inc = WrapIncoming(bQ1, 512))
                using (var m = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(inc, 0, inc.OutCount) }, 2, 0, new[] { 1 }, false, _allocator!))
                    m.WriteSortedDiskPages(store, 0, 10, q1, out _);

                using (var sm2 = await BEpsilonPageMerger.CreateStreamingAsync(
                    new List<List<BEpsilonBufferPageRef>> { q0, q1 }, new[] { store }, 2, 0, new[] { 1 }, false, _allocator!, CancellationToken.None))
                {
                    var res2 = await sm2.ReadNextChunkAsync(100, false, null, CancellationToken.None);
                    try
                    {
                        Assert.NotNull(res2.Chunk);
                        Assert.Equal(2, res2.Chunk!.Count);
                        var dv = new DataValueContainer();
                        res2.Chunk.EventBatchData.Columns[0].GetValueAt(0, dv, default); Assert.Equal(5L, dv.AsLong);
                        res2.Chunk.EventBatchData.Columns[1].GetValueAt(0, dv, default); Assert.Equal("q1_picked", dv.AsString.ToString());
                        res2.Chunk.EventBatchData.Columns[0].GetValueAt(1, dv, default); Assert.Equal(20L, dv.AsLong);
                        res2.Chunk.EventBatchData.Columns[1].GetValueAt(1, dv, default); Assert.Equal("q0_keep", dv.AsString.ToString());
                    }
                    finally { res2.Chunk?.Return(); }
                }
            }
            finally
            {
                bP0.Return(); bP1.Return(); bP1b.Return();
                bQ0.Return(); bQ1.Return();
                await store.Tree.Clear();
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task PageMerger_StreamingCancelingChurn_BoundsPeakNativeRamAndZeroLeaks()
        {
            // F9 regression: track TRUE PEAK native bytes DURING ReadNextChunkAsync across 2 runs x 40 canceling pages.
            var peakAlloc = new PeakTrackingAllocator(_allocator!);
            var churnClient = _stateManager!.GetOrCreateClient($"f9_churn_client_{Guid.NewGuid():N}");
            var store = await MultiJoinInputState.CreateWriter(churnClient, $"f9_churn_{Guid.NewGuid():N}", new List<int> { 0 }, 2, peakAlloc, ephemeral: true);
            var pad = new string('p', 512);
            var runPos = new List<BEpsilonBufferPageRef>();
            var runNeg = new List<BEpsilonBufferPageRef>();
            const int pagesPerRun = 40;
            const int rowsPerPage = 32;

            for (int p = 0; p < pagesPerRun; p++)
            {
                var posRows = new List<(long, string, int)>(rowsPerPage);
                var negRows = new List<(long, string, int)>(rowsPerPage);
                for (int r = 0; r < rowsPerPage; r++)
                {
                    long k = p * rowsPerPage + r;
                    posRows.Add((k, $"{k}_{pad}", 1));
                    negRows.Add((k, $"{k}_{pad}", -1));
                }
                if (p == pagesPerRun - 1)
                {
                    posRows.Add((999_999L, "survivor", 1));
                }
                var bp = CreateIntStringBatch(posRows, peakAlloc);
                var bn = CreateIntStringBatch(negRows, peakAlloc);
                try
                {
                    using var ip = WrapIncoming(bp, 1024);
                    using var ineg = WrapIncoming(bn, 1024);
                    using (var mp = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(ip, 0, ip.OutCount) }, 2, 0, new[] { 1 }, false, peakAlloc))
                    {
                        mp.WriteSortedDiskPages(store, 0, rowsPerPage + 2, runPos, out _);
                    }
                    using (var mn = new BEpsilonPageMerger(null, new List<BEpsilonMemSlice> { new(ineg, 0, ineg.OutCount) }, 2, 0, new[] { 1 }, false, peakAlloc))
                    {
                        mn.WriteSortedDiskPages(store, 0, rowsPerPage + 2, runNeg, out _);
                    }
                }
                finally
                {
                    bp.Return();
                    bn.Return();
                }
            }

            long perPageEst = rowsPerPage * 750L; // ~24 KiB per 32-row page (80 pages would be ~1.9 MiB)
            long maxExpectedPages = BEpsilonPageMerger.MaxBatchLookaheadPagesTotal + 2 + 4; // 16 lookahead + 2 active + in-flight overlap slack
            long maxExpectedBytes = maxExpectedPages * perPageEst;
            peakAlloc.ResetPeak();
            using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { runPos, runNeg },
                new[] { store },
                columnCount: 2,
                keyCol0: 0,
                remainingCols: new[] { 1 },
                keepZeroWeightTombstones: false,
                peakAlloc,
                CancellationToken.None))
            {
                var res = await merger.ReadNextChunkAsync(4096, false, null, CancellationToken.None);
                try
                {
                    long peakDuringRead = peakAlloc.PeakBytes;
                    // Bounded by lookahead + active pages (~528 KiB); leaking all 80 retired pages spikes > 1.4 MiB.
                    Assert.True(peakDuringRead < maxExpectedBytes,
                        $"Peak native RAM during streaming canceling churn was {peakDuringRead} bytes (expected < {maxExpectedBytes})");
                    Assert.NotNull(res.Chunk);
                    Assert.Equal(1, res.Chunk!.Count);
                    Assert.Equal(pagesPerRun * rowsPerPage * 2L, res.CanceledRows);
                }
                finally
                {
                    res.Chunk?.Return();
                }
            }

            await store.Tree.Clear();
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
            if (_stateManager!.SpillStoreForTests != null)
            {
                await _stateManager.SpillStoreForTests.FlushAllAsync();
                Assert.Equal(0L, _stateManager.SpillStoreForTests.TileAllocator.LivePackedBytes);
            }
        }

        [Fact]
        public async Task PageMerger_StreamingZeroWeightPages_NeverGatherFromDisposedPage()
        {
            // Run 0 pages cancel fully, leaving free chunk slots before gathering on both disk-streaming and chunk-reading paths.
            var client = _stateManager!.GetOrCreateClient($"stale_slot_client_{Guid.NewGuid():N}");
            var store = await MultiJoinInputState.CreateWriter(client, $"stale_slot_{Guid.NewGuid():N}", new List<int> { 0 }, 1, _allocator!, ephemeral: true);

            // 1. WriteSortedDiskPagesStreamingAsync path
            var run0 = new List<BEpsilonBufferPageRef>
            {
                new(StoreInt64Page(store, (2, 1)), 0),
                new(StoreInt64Page(store, (4, 1)), 0),
            };
            var run1 = new List<BEpsilonBufferPageRef>
            {
                new(StoreInt64Page(store, (1, 1), (2, -1), (3, 1), (4, -1), (5, 1)), 0),
            };

            var outRun = new List<BEpsilonBufferPageRef>();
            long canceled;
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { run0, run1 },
                new[] { store },
                columnCount: 1,
                keyCol0: 0,
                remainingCols: Array.Empty<int>(),
                keepZeroWeightTombstones: false,
                _allocator!,
                CancellationToken.None))
            {
                (_, canceled) = await merger.WriteSortedDiskPagesStreamingAsync(store, 0, maxRowsPerPage: 1024, targetPageBytes: 64 * 1024, outRun, CancellationToken.None);
            }

            var rows = new List<(long Key, int Weight)>();
            foreach (var pageRef in outRun)
            {
                using var page = await store.Staging.ReadAndFreeBufferPageDirectAsync(pageRef.PageId);
                var keyCol = page.Keys._data.Columns[0];
                for (int i = 0; i < page.Keys.Count; i++)
                {
                    rows.Add((keyCol.GetValueAt(i, default).AsLong, page.Values.Get(i).Value));
                }
            }
            Assert.Equal(new (long, int)[] { (1, 1), (3, 1), (5, 1) }, rows);
            Assert.Equal(4L, canceled);

            // 2. ReadNextChunkAsync path (exercises both direct disposal of a duplicate page and winner-cancel disposal)
            var chunkRun0 = new List<BEpsilonBufferPageRef>
            {
                new(StoreInt64Page(store, (2, 1)), 0),
                new(StoreInt64Page(store, (4, 1)), 0),
            };
            var chunkRun1 = new List<BEpsilonBufferPageRef>
            {
                new(StoreInt64Page(store, (1, 1), (2, -1), (3, 1), (4, -1), (5, 1)), 0),
            };
            var chunkRun2 = new List<BEpsilonBufferPageRef>
            {
                new(StoreInt64Page(store, (3, 1)), 0),
                new(StoreInt64Page(store, (5, -1)), 0),
            };

            var chunkRows = new List<(long Key, int Weight)>();
            long chunkCanceled = 0;
            await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { chunkRun0, chunkRun1, chunkRun2 },
                new[] { store },
                columnCount: 1,
                keyCol0: 0,
                remainingCols: Array.Empty<int>(),
                keepZeroWeightTombstones: false,
                _allocator!,
                CancellationToken.None))
            {
                while (true)
                {
                    var res = await merger.ReadNextChunkAsync(1024, alignChunksToKeyOrder: false, alignKeyOrder: null, CancellationToken.None);
                    chunkCanceled += res.CanceledRows;
                    if (res.Chunk == null)
                    {
                        break;
                    }
                    try
                    {
                        var keyCol = res.Chunk.EventBatchData.Columns[0];
                        for (int i = 0; i < res.Chunk.Count; i++)
                        {
                            chunkRows.Add((keyCol.GetValueAt(i, default).AsLong, res.Chunk.Weights[i]));
                        }
                    }
                    finally
                    {
                        res.Chunk.Return();
                    }
                }
            }
            Assert.Equal(new (long, int)[] { (1, 1), (3, 2) }, chunkRows);
            Assert.Equal(7L, chunkCanceled);

            // Multi-chunk sub-case (targetRows=2): exercises ReleaseRetiredStreamingPages and slot reuse across chunks.
            var mcRun0 = new List<BEpsilonBufferPageRef>
            {
                new(StoreInt64Page(store, (1, 1), (2, 1)), 0),
                new(StoreInt64Page(store, (4, 1)), 0),
                new(StoreInt64Page(store, (6, 1)), 0),
            };
            var mcRun1 = new List<BEpsilonBufferPageRef>
            {
                new(StoreInt64Page(store, (1, 1), (2, -1), (3, 1), (4, -1), (5, 1), (6, 1)), 0),
            };
            var mcRows = new List<(long Key, int Weight)>();
            int mcChunkCount = 0;
            await using (var mcMerger = await BEpsilonPageMerger.CreateStreamingAsync(
                new List<List<BEpsilonBufferPageRef>> { mcRun0, mcRun1 },
                new[] { store },
                columnCount: 1,
                keyCol0: 0,
                remainingCols: Array.Empty<int>(),
                keepZeroWeightTombstones: false,
                _allocator!,
                CancellationToken.None))
            {
                while (true)
                {
                    var res = await mcMerger.ReadNextChunkAsync(2, alignChunksToKeyOrder: false, alignKeyOrder: null, CancellationToken.None);
                    if (res.Chunk == null)
                    {
                        break;
                    }
                    mcChunkCount++;
                    try
                    {
                        var keyCol = res.Chunk.EventBatchData.Columns[0];
                        for (int i = 0; i < res.Chunk.Count; i++)
                        {
                            mcRows.Add((keyCol.GetValueAt(i, default).AsLong, res.Chunk.Weights[i]));
                        }
                    }
                    finally
                    {
                        res.Chunk.Return();
                    }
                }
            }
            Assert.True(mcChunkCount >= 2, $"Expected multiple chunks, got {mcChunkCount}");
            Assert.Equal(new (long, int)[] { (1, 2), (3, 1), (5, 1), (6, 2) }, mcRows);

            await store.Tree.Clear();
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        private long StoreInt64Page(MultiJoinTreeWriter store, params (long Key, int Weight)[] rows)
        {
            var col = Column.Create(_allocator!);
            var weights = new MultiJoinWeightContainer(_allocator!);
            for (int i = 0; i < rows.Length; i++)
            {
                col.Add(new Int64Value(rows[i].Key));
                weights.Insert(i, new MultiJoinWeight(rows[i].Weight));
            }
            var keys = new ColumnKeyStorageContainer(1, new EventBatchData(new IColumn[] { col }), rows.Length);
            return store.Staging.StoreBufferPageDirect(keys, weights);
        }

        [Fact]
        public void SiblingBuckets_ChurnPrunesEmptiedBucketsAndPreservesUntouchedLiveBucket()
        {
            // F10 & F23 regression: verify untouched bucket 1 is preserved in _orderedGroupIds WITHOUT watermark fallback.
            var buckets = new BEpsilonSiblingBuckets(l1FlushBytes: 100, globalMaxBufferedBytes: 100_000, bufferPageTargetBytes: 1024);
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                // Untouched live bucket (childId = 1) with 120 bytes (>= l1FlushBytes = 100, < hot preempt 200).
                using (var incKeep = WrapIncoming(batch, 120))
                {
                    var orderKeep = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        new List<BEpsilonMemSlice> { new(incKeep, 0, 1) },
                        new List<(int, long, long, int, int)> { (0, 1, -1, 0, 1) },
                        new List<long> { 1 },
                        parentId: 10,
                        groupSize: 1,
                        orderKeep);
                    var spillKeep = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(orderKeep, spillKeep, out _);
                    buckets.CommitSpilledPages(spillKeep, new[] { new List<BEpsilonBufferPageRef> { new(999, 0) } }, new long[1], false);
                }

                // Churn 500 distinct L1 child IDs at 250 bytes (>= hot preempt 200 so each steals immediately ahead of bucket 1).
                for (long cid = 100; cid < 600; cid++)
                {
                    using var inc = WrapIncoming(batch, 250);
                    var order = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        new List<BEpsilonMemSlice> { new(inc, 0, 1) },
                        new List<(int, long, long, int, int)> { (0, cid, -1, 0, 1) },
                        new List<long> { cid },
                        parentId: 20,
                        groupSize: 1,
                        order);
                    // Include a phantom deleted gid so buggy seen.Add(gid) && _buckets.ContainsKey(gid) would drop bucket 1 (F23).
                    order.Insert(0, 999_999L);
                    var spill = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                    buckets.CommitSpilledPages(spill, new[] { new List<BEpsilonBufferPageRef> { new(cid, 0) } }, new long[1], false);
                    var stolen = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(stolen);
                    Assert.Equal(cid, stolen!.Pages[0].PageId);
                    buckets.ReleaseInFlightBytes(stolen.ByteSize);
                }

                // Without calling MarkDrainingToWatermark(), elevator Step 3 (_orderedGroupIds) MUST find untouched bucket 1 (page 999)!
                var remaining = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(remaining);
                Assert.Single(remaining!.Pages);
                Assert.Equal(999, remaining.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(remaining.ByteSize);
                Assert.Null(buckets.TryTakeNextBucketImmediate());
                Assert.Equal(0, buckets.BucketCountForTests);
            }
            finally
            {
                batch.Return();
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task WideRowsRespectBufferPageByteTargetAndBoundStage2PeakRam()
        {
            // F16/F3/F40 red test: wide 2 KB rows must NOT be forced to a 4096-row (~8 MB) floor per page.
            var peakAlloc = new PeakTrackingAllocator(GlobalMemoryManager.Instance);
            var client = _stateManager!.GetOrCreateClient($"beps_wide_rows_{Guid.NewGuid():N}");
            const int targetPageBytes = 64 * 1024;
            var stage = new BEpsilonTreeStage(
                client,
                peakAlloc,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "wide_rows",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256 * 1024,
                l1FlushBytes: 256 * 1024,
                globalMaxBufferedBytes: 64L * 1024 * 1024,
                bufferPageTargetBytes: targetPageBytes,
                scheduler: TaskScheduler.Default);

            var widePad = new string('W', 2048);
            try
            {
                // Stage 1024 wide 2 KB rows (~2 MB total) and spill via direct fallback -> must produce multiple ~64 KB pages, not 1 giant 4096-row page.
                var rows = new List<(long Key, string Val, int Weight)>(1024);
                for (int i = 0; i < 1024; i++)
                {
                    rows.Add((i, $"{i:D6}_{widePad}", 1));
                }
                var batch = CreateIntStringBatch(rows, GlobalMemoryManager.Instance);
                try
                {
                    stage.AddBatch(batch, 1024L * 2100);
                }
                finally
                {
                    batch.Return();
                }

                var plan = await stage.PrepareAndRouteLiveBatchesAsync(CancellationToken.None);
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, peakAlloc, CancellationToken.None);

                var bucketsField = typeof(BEpsilonTreeStage).GetField("_buckets", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
                var buckets = (BEpsilonSiblingBuckets)bucketsField.GetValue(stage)!;
                var item = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(item);
                Assert.True(item!.Pages.Count >= 16,
                    $"Expected >= 16 temp pages for ~2 MB of 2 KB rows at {targetPageBytes}B target, got {item.Pages.Count}");
                buckets.ReleaseInFlightBytes(item.ByteSize);
                // Re-enqueue not needed; free the pages via DisposeAsync by putting them back or freeing via _bufferStores.
                var storesField = typeof(BEpsilonTreeStage).GetField("_bufferStores", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
                var stores = (MultiJoinTreeWriter[])storesField.GetValue(stage)!;
                foreach (var p in item.Pages)
                {
                    stores[p.StoreIdx].Staging.FreeBufferPageDirect(p.PageId);
                }
            }
            finally
            {
                await stage.DisposeAsync();
            }

            Assert.Equal(0L, peakAlloc.CurrentBytes);
        }

        [Fact]
        public async Task RoutedSkewedRowsRespectStage2NativeByteBudget()
        {
            var peakAlloc = new PeakTrackingAllocator(GlobalMemoryManager.Instance);
            var client = _stateManager!.GetOrCreateClient($"beps_skewed_rows_{Guid.NewGuid():N}");
            var mainTree = await MultiJoinInputState.CreateWriter(client, "main", new List<int> { 0 }, 2, _allocator!, ephemeral: false, pageSizeBytes: 512);
            var seed = CreateIntStringBatch(Enumerable.Range(0, 600).Select(i => ((long)(i * 10), new string('s', 64), 1)).ToList(), _allocator!);
            try
            {
                mainTree.Prepare(seed.EventBatchData, seed.Count);
                for (int i = 0; i < seed.Count; i++) mainTree.Values[i] = new MultiJoinWeight(1);
                await mainTree.Inserter.ApplyBatch(mainTree.Refs, mainTree.Values, seed.Count, mainTree.Sorted, mainTree.Tags, new MultiJoinSecondaryMutator(2), seed.Count * 80);
                mainTree.Release(seed.Count);
            }
            finally { seed.Return(); }

            const int targetPageBytes = 64 * 1024;
            const int flushes = 32;
            var stage = new BEpsilonTreeStage(client, peakAlloc, new List<int> { 0 }, 2, "skewed", false, false,
                rootFlushBytes: 256 * 1024, l1FlushBytes: 256 * 1024, globalMaxBufferedBytes: 64L * 1024 * 1024,
                bufferPageTargetBytes: targetPageBytes, scheduler: TaskScheduler.Default);
            stage.SetKeyRouter(mainTree.Tree as IBPlusTreeKeyRouter<ColumnRowReference>);
            var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage).GetField("_buckets", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
            MultiJoinTreeWriter[]? stores = null;
            BEpsilonWorkItem? wideItem = null;
            List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>? loaded = null;
            List<List<BEpsilonBufferPageRef>>? runs = null;
            bool runsConsumed = false;
            long leasedMergeBytes = 0;
            try
            {
                for (int f = 0; f < flushes; f++)
                {
                    var rows = new List<(long, string, int)>(8192);
                    for (int r = 0; r < 64; r++) rows.Add((-1L, $"{f:D2}_{r:D2}_" + new string('w', 4096), 1));
                    for (int r = 64; r < 8192; r++) rows.Add((100_000L + r, string.Empty, 1));
                    var batch = CreateIntStringBatch(rows, GlobalMemoryManager.Instance);
                    try
                    {
                        long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                        stage.AddBatch(batch, bytes);
                    }
                    finally { batch.Return(); }
                    var plan = stage.DetachLiveBatchesToPlan();
                    while (!stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, out long missingPageId))
                    {
                        await stage.WarmKeyRouterNodeAsync(missingPageId);
                    }
                    Assert.False(plan.DirectLeafFallback);
                    await stage.SpillAndCommitPlanAsync(plan, f == flushes - 1, peakAlloc, CancellationToken.None);
                }

                stores = (MultiJoinTreeWriter[])typeof(BEpsilonTreeStage).GetField("_bufferStores", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
                wideItem = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(wideItem);
                Assert.True(wideItem!.Pages.Count >= flushes);
                Assert.Equal(flushes * 64, wideItem.RowCount);
                Assert.True(wideItem.ByteSize >= flushes * 64L * 4096L,
                    $"Expected actual bucket bytes >= {flushes * 64L * 4096L}, got {wideItem.ByteSize}.");

                long baseline = peakAlloc.CurrentBytes;
                peakAlloc.ResetPeak();
                var prepareTask = (Task)typeof(BEpsilonTreeStage).GetMethod("PrepareBucketAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                    .Invoke(stage, new object[] { stores, wideItem, peakAlloc, CancellationToken.None })!;
                await prepareTask;
                var prepared = prepareTask.GetType().GetProperty("Result")!.GetValue(prepareTask)!;
                loaded = (List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>>?)prepared.GetType().GetField("DirectPages")!.GetValue(prepared);
                runs = (List<List<BEpsilonBufferPageRef>>?)prepared.GetType().GetField("Runs")!.GetValue(prepared);
                leasedMergeBytes = (long)prepared.GetType().GetField("LeasedMergeBytes")!.GetValue(prepared)!;
                long maxPrefetchBytes = (long)prepared.GetType().GetField("MaxPrefetchBytes")!.GetValue(prepared)!;
                Assert.Null(loaded);
                Assert.NotNull(runs);
                Assert.Equal(flushes, runs!.Count);
                Assert.Equal(1, stage.RunAwareStreamingMergeCountForTests);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);

                BEpsilonTreeStage.MeasureRunStreamingRequirements(wideItem.Pages, out int measuredRunCount, out long streamingRamBytes);
                Assert.Equal(flushes, measuredRunCount);

                // Drain the entire run-aware streaming merge under peakAlloc so active, wave, and retired pages are measured.
                var drainRuns = runs;
                runs = null;
                runsConsumed = true;
                int drainedRows = 0;
                long firstKey = 0;
                await using (var merger = await BEpsilonPageMerger.CreateStreamingAsync(
                    drainRuns,
                    stores,
                    columnCount: 2,
                    keyCol0: 0,
                    remainingCols: new[] { 1 },
                    keepZeroWeightTombstones: false,
                    allocator: peakAlloc,
                    ct: CancellationToken.None,
                    scheduler: TaskScheduler.Default,
                    maxPrefetchBytes: maxPrefetchBytes))
                {
                    while (true)
                    {
                        var nextChunk = await merger.ReadNextChunkAsync(64, false, new[] { 0 }, CancellationToken.None, maxPageBytes: 256 * 1024);
                        if (nextChunk.Chunk == null && nextChunk.CanceledRows == 0)
                        {
                            break;
                        }
                        if (nextChunk.Chunk != null)
                        {
                            try
                            {
                                if (drainedRows == 0)
                                {
                                    firstKey = nextChunk.Chunk.EventBatchData.Columns[0].GetValueAt(0, default).AsLong;
                                }
                                drainedRows += nextChunk.Chunk.Count;
                            }
                            finally
                            {
                                nextChunk.Chunk.Return();
                            }
                        }
                    }
                }
                Assert.Equal(-1L, firstKey);
                Assert.Equal(flushes * 64, drainedRows);

                long extraNativeBytes = peakAlloc.PeakBytes - baseline;
                long allowedDrainBytes = streamingRamBytes + (long)flushes * targetPageBytes;
                Assert.True(extraNativeBytes > targetPageBytes, $"Expected non-trivial streaming native peak, got {extraNativeBytes} B.");
                Assert.True(extraNativeBytes <= allowedDrainBytes,
                    $"Draining {wideItem.Pages.Count} pages across {flushes} runs peaked at {extraNativeBytes} extra native bytes against streamingRamBytes={streamingRamBytes} + base={flushes * targetPageBytes} (total {allowedDrainBytes}); bucket bytes were {wideItem.ByteSize}.");
            }
            finally
            {
                if (loaded != null) foreach (var page in loaded) page.Dispose();
                if (runs != null && stores != null)
                {
                    foreach (var run in runs)
                    {
                        foreach (var page in run) stores[page.StoreIdx].Staging.FreeBufferPageDirect(page.PageId);
                    }
                }
                if (leasedMergeBytes > 0 && client is IStreamMergeMemoryBudget leaseClient)
                {
                    leaseClient.ReleaseMergeMemory(leasedMergeBytes);
                }
                if (wideItem != null)
                {
                    if (stores != null && loaded == null && runs == null && !runsConsumed)
                    {
                        foreach (var page in wideItem.Pages) stores[page.StoreIdx].Staging.FreeBufferPageDirect(page.PageId);
                    }
                    buckets.ReleaseInFlightBytes(wideItem.ByteSize);
                }
                await stage.DisposeAsync();
                await mainTree.Tree.Clear();
            }
            Assert.Equal(0L, peakAlloc.CurrentBytes);
        }

        [Fact]
        public async Task IntermediateCompactionKeepsSkewedRunPagesByteBounded()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_intermediate_{Guid.NewGuid():N}");
            const int targetPageBytes = 1024;
            const int wideRowBytes = 900;
            var peakAlloc = new PeakTrackingAllocator(_allocator!);
            var stage = new BEpsilonTreeStage(client, peakAlloc, new List<int> { 0 }, 2,
                "intermediate", false, false, 1024, 1024, 64L * 1024 * 1024,
                targetPageBytes, TaskScheduler.Default);
            BEpsilonWorkItem? item = null;
            MultiJoinTreeWriter[]? stores = null;
            List<List<BEpsilonBufferPageRef>>? runs = null;
            var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage).GetField("_buckets", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
            try
            {
                var rows = new List<(long, string, int)>();
                for (int i = 0; i < 64; i++) rows.Add((i, new string('w', wideRowBytes), 1));
                for (int i = 64; i < 65536 + 64; i++) rows.Add((i, string.Empty, 1));
                var batch = CreateIntStringBatch(rows, _allocator!);
                try
                {
                    long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                    stage.AddBatch(batch, bytes);
                }
                finally { batch.Return(); }
                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, true, peakAlloc, CancellationToken.None);
                item = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(item);
                Assert.True(item!.Pages.Count > 1024, $"Need >32 Pass-1 runs, got {item.Pages.Count} pages.");
                stores = (MultiJoinTreeWriter[])typeof(BEpsilonTreeStage).GetField("_bufferStores", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
                long baselineBytes = peakAlloc.CurrentBytes;
                peakAlloc.ResetPeak();
                var task = (Task)typeof(BEpsilonTreeStage).GetMethod("PrepareBucketAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                    .Invoke(stage, new object[] { stores, item, peakAlloc, CancellationToken.None })!;
                await task;
                var prepared = task.GetType().GetProperty("Result")!.GetValue(task)!;
                runs = (List<List<BEpsilonBufferPageRef>>)prepared.GetType().GetField("Runs")!.GetValue(prepared)!;
                Assert.NotNull(runs);
                long extraNativePeak = peakAlloc.PeakBytes - baselineBytes;
                long largestPage = 0;
                foreach (var run in runs)
                {
                    while (run.Count > 0)
                    {
                        var pageRef = run[0];
                        run.RemoveAt(0);
                        var page = await stores[pageRef.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(pageRef.PageId);
                        try { largestPage = Math.Max(largestPage, (long)page.Keys.GetByteSize() + page.Keys.Count * sizeof(int)); }
                        finally { page.Dispose(); }
                    }
                }
                Assert.True(largestPage <= targetPageBytes + wideRowBytes + 32,
                    $"Intermediate compaction wrote a {largestPage}-byte page at a {targetPageBytes}-byte target, although every row fits in the target; native peak was {extraNativePeak} bytes.");
                Assert.True(extraNativePeak <= 2L * 32 * targetPageBytes,
                    $"Intermediate compaction retained {extraNativePeak} native bytes against a {32 * targetPageBytes}-byte merge budget.");
            }
            finally
            {
                if (stores != null && runs != null)
                    foreach (var run in runs)
                        foreach (var page in run) stores[page.StoreIdx].Staging.FreeBufferPageDirect(page.PageId);
                if (item != null) buckets.ReleaseInFlightBytes(item.ByteSize);
                await stage.DisposeAsync();
            }
            _stateManager.Dispose();
            _stateManager = null;
            Assert.Equal(0L, peakAlloc.CurrentBytes);
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task AddBatch_SparseViewCompactionFailure_DoesNotLeakFoldedBuffers()
        {
            // Red test for F1 compaction exception path: if CompactFoldedRows throws inside AddBatch,
            // foldedIdx and foldedW must be disposed immediately without leaking native memory.
            var failAlloc = new FailOnLargeReallocAllocator(GlobalMemoryManager.Instance, failAtBytes: 8192);
            var stage = new BEpsilonTreeStage(
                client: null!,
                failAlloc,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "sparse_leak",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 64 * 1024,
                l1FlushBytes: 64 * 1024,
                globalMaxBufferedBytes: 256 * 1024,
                bufferPageTargetBytes: 16 * 1024,
                scheduler: TaskScheduler.Default);

            var srcAlloc = GlobalMemoryManager.Instance;
            var baseK = Column.Create(srcAlloc);
            var baseV = Column.Create(srcAlloc);
            var bigVal = new string('A', 10_000);
            for (int i = 0; i < 64; i++)
            {
                baseK.Add(new Int64Value(i));
                baseV.Add(new StringValue(bigVal));
            }
            var offsets = new PrimitiveList<int>(srcAlloc, 1);
            offsets.Add(0);
            var weights = new PrimitiveList<int>(srcAlloc, 1);
            weights.Add(1);
            var iters = new PrimitiveList<uint>(srcAlloc, 1);
            iters.Add(0);
            var batch = new EventBatchWeighted(weights, iters,
                new EventBatchData(new IColumn[] { new ColumnWithOffset(baseK, offsets), new ColumnWithOffset(baseV, offsets) }));
            batch.Rent(1);

            try
            {
                Assert.Throws<IOException>(() => stage.AddBatch(batch, 10_016));
                Assert.True(failAlloc.FailureInjected);
            }
            finally
            {
                batch.Return();
                await stage.DisposeAsync();
            }

            Assert.Equal(0L, failAlloc.OutstandingBytes);
        }

        [Fact]
        public async Task MixedWidthSpillCutsPagesByBytesNotAverageRowWidth()
        {
            const int targetPageBytes = 64 * 1024;
            var client = _stateManager!.GetOrCreateClient($"beps_mixed_width_{Guid.NewGuid():N}");
            var stage = new BEpsilonTreeStage(client, _allocator!, new List<int> { 0 }, 2, "mixed_width", false, false,
                rootFlushBytes: 64L * 1024 * 1024, l1FlushBytes: 64L * 1024 * 1024, globalMaxBufferedBytes: 256L * 1024 * 1024,
                bufferPageTargetBytes: targetPageBytes, scheduler: TaskScheduler.Default);
            var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage).GetField("_buckets", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
            BEpsilonWorkItem? item = null;
            MultiJoinTreeWriter[]? stores = null;
            int freedPages = 0;
            int largestPageBytes = 0;
            try
            {
                // 64 wide rows sort first and 8128 empty rows follow, so the average row is small but the first pages are all wide
                var rows = new List<(long, string, int)>(8192);
                for (int r = 0; r < 64; r++) rows.Add((r, new string('w', 4096), 1));
                for (int r = 64; r < 8192; r++) rows.Add((r, string.Empty, 1));
                var batch = CreateIntStringBatch(rows, GlobalMemoryManager.Instance);
                try
                {
                    long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                    stage.AddBatch(batch, bytes);
                }
                finally { batch.Return(); }
                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);

                stores = (MultiJoinTreeWriter[])typeof(BEpsilonTreeStage).GetField("_bufferStores", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
                item = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(item);
                Assert.Equal(8192, item!.RowCount);
                for (; freedPages < item.Pages.Count; freedPages++)
                {
                    var p = item.Pages[freedPages];
                    var page = await stores[p.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(p.PageId);
                    try
                    {
                        largestPageBytes = Math.Max(largestPageBytes, page.Keys.GetByteSize() + page.Keys.Count * sizeof(int));
                    }
                    finally { page.Dispose(); }
                }
            }
            finally
            {
                if (item != null)
                {
                    if (stores != null)
                    {
                        for (int i = freedPages; i < item.Pages.Count; i++) stores[item.Pages[i].StoreIdx].Staging.FreeBufferPageDirect(item.Pages[i].PageId);
                    }
                    buckets.ReleaseInFlightBytes(item.ByteSize);
                }
                await stage.DisposeAsync();
            }

            Assert.True(largestPageBytes <= 2 * targetPageBytes,
                $"A spill page holds {largestPageBytes} bytes against a {targetPageBytes}-byte page target; pages must be cut by bytes, not by the average row width.");
        }

        [Fact]
        public async Task MultiLevelRunCompactionCutsPagesByBytes()
        {
            const int targetPageBytes = 1024;
            var client = _stateManager!.GetOrCreateClient($"beps_multilevel_{Guid.NewGuid():N}");
            var stage = new BEpsilonTreeStage(client, _allocator!, new List<int> { 0 }, 2, "multilevel", false, false,
                rootFlushBytes: 256L * 1024 * 1024, l1FlushBytes: 256L * 1024 * 1024, globalMaxBufferedBytes: 1024L * 1024 * 1024,
                bufferPageTargetBytes: targetPageBytes, scheduler: TaskScheduler.Default);
            var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage).GetField("_buckets", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
            BEpsilonWorkItem? item = null;
            MultiJoinTreeWriter[]? stores = null;
            List<List<BEpsilonBufferPageRef>>? runs = null;
            int largestPageBytes = 0;
            try
            {
                // 200 wide rows sort first and 55,000 narrow rows follow: over 1,024 one-KB pages force the multi-level run merge
                var rows = new List<(long, string, int)>(55_200);
                for (int r = 0; r < 200; r++) rows.Add((r, new string('w', 4096), 1));
                for (int r = 200; r < 55_200; r++) rows.Add((r, string.Empty, 1));
                var batch = CreateIntStringBatch(rows, GlobalMemoryManager.Instance);
                try
                {
                    long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                    stage.AddBatch(batch, bytes);
                }
                finally { batch.Return(); }
                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);

                stores = (MultiJoinTreeWriter[])typeof(BEpsilonTreeStage).GetField("_bufferStores", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!.GetValue(stage)!;
                item = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(item);
                Assert.True(item!.Pages.Count > 32 * 32, $"Expected over 1,024 spilled pages, got {item.Pages.Count}");

                var prepareTask = (Task)typeof(BEpsilonTreeStage).GetMethod("PrepareBucketAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                    .Invoke(stage, new object[] { stores, item, _allocator!, CancellationToken.None })!;
                await prepareTask;
                var prepared = prepareTask.GetType().GetProperty("Result")!.GetValue(prepareTask)!;
                runs = (List<List<BEpsilonBufferPageRef>>?)prepared.GetType().GetField("Runs")!.GetValue(prepared);
                Assert.NotNull(runs);
                Assert.True(runs!.Count <= 32);

                foreach (var run in runs)
                {
                    while (run.Count > 0)
                    {
                        var p = run[run.Count - 1];
                        run.RemoveAt(run.Count - 1);
                        var page = await stores[p.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(p.PageId);
                        try
                        {
                            largestPageBytes = Math.Max(largestPageBytes, page.Keys.GetByteSize() + page.Keys.Count * sizeof(int));
                        }
                        finally { page.Dispose(); }
                    }
                }
            }
            finally
            {
                if (runs != null && stores != null)
                {
                    foreach (var run in runs)
                    {
                        foreach (var p in run) stores[p.StoreIdx].Staging.FreeBufferPageDirect(p.PageId);
                    }
                }
                if (item != null)
                {
                    buckets.ReleaseInFlightBytes(item.ByteSize);
                }
                await stage.DisposeAsync();
            }

            // One wide row may overshoot the target; many wide rows in one page may not
            Assert.True(largestPageBytes <= targetPageBytes + 8 * 1024,
                $"A multi-level merged run page holds {largestPageBytes} bytes against a {targetPageBytes}-byte page target.");
        }

        [Fact]
        public async Task TwoPassMergePeakCountsLoadedPages()
        {
            const int targetPageBytes = 4 * 1024;
            var peakAlloc = new PeakTrackingAllocator(GlobalMemoryManager.Instance);
            var client = _stateManager!.GetOrCreateClient($"beps_two_pass_peak_{Guid.NewGuid():N}");
            // The stage, its page stores and the producer share one tracking allocator, so loaded pages are counted
            var stage = new BEpsilonTreeStage(client, peakAlloc, new List<int> { 0 }, 2, "two_pass_peak", false, false,
                rootFlushBytes: 256L * 1024 * 1024, l1FlushBytes: 256L * 1024 * 1024, globalMaxBufferedBytes: 1024L * 1024 * 1024,
                bufferPageTargetBytes: targetPageBytes, scheduler: TaskScheduler.Default, emitChunkRows: 64);
            long emittedRows = 0;
            long extraPeak;
            try
            {
                // One direct item of several hundred pages, so Pass-1 must merge it in 32-page batches
                var input = new List<(long, string, int)>(20_000);
                string pad = new string('p', 100);
                for (int r = 0; r < 20_000; r++) input.Add((r, pad, 1));
                var batch = CreateIntStringBatch(input, GlobalMemoryManager.Instance);
                try
                {
                    long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                    stage.AddBatch(batch, bytes);
                }
                finally { batch.Return(); }
                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, peakAlloc, CancellationToken.None);

                long baseline = peakAlloc.CurrentBytes;
                peakAlloc.ResetPeak();
                var channel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = Task.Run(() => stage.RunContinuousElevatorProducerAsync(channel.Writer, peakAlloc, CancellationToken.None));
                while (await channel.Reader.WaitToReadAsync())
                {
                    while (channel.Reader.TryRead(out var item))
                    {
                        if (item.Chunk != null)
                        {
                            emittedRows += item.Chunk.Count;
                            item.Chunk.Return();
                        }
                        if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                    }
                }
                await producer;
                extraPeak = peakAlloc.PeakBytes - baseline;
                Assert.True(stage.Pass1CompactionCountForTests >= 1, "Expected Pass-1 compaction for several hundred pages.");
            }
            finally
            {
                await stage.DisposeAsync();
            }

            Assert.Equal(20_000, emittedRows);
            Assert.True(extraPeak <= 128L * targetPageBytes,
                $"The two-pass merge held {extraPeak} extra native bytes; 32 pages of {targetPageBytes} bytes per pass plus chunks should stay under {128L * targetPageBytes}.");
            Assert.Equal(0L, peakAlloc.CurrentBytes);
        }

        [Fact]
        public async Task SiblingBuckets_BackpressurePrefersLowestInternalHeightAndCapsCascadeSteal()
        {
            // l1Flush=1000, internalFlush=4000 -> maxInternalCascadeBytes = 8000, partial steal triggers > 10000.
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 1000,
                globalMaxBufferedBytes: 20_000,
                bufferPageTargetBytes: 1024,
                trackKeyBounds: true,
                maxGroupFlushBytes: 3000,
                internalFlushBytes: 4000);
            var batch = CreateIntStringBatch(new[] { (10L, "a", 1), (20L, "b", 1), (30L, "c", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 3000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 3) };

                // Create one large L3 bucket (height 3, 10 pages, 20_000 bytes) and one L2 bucket (height 2, 1 page, 2_000 bytes).
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 300, -1, 0, 2) }, parentId: 1, childHeight: 3, touched, touchedSet);
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 200, -1, 2, 1) }, parentId: 300, childHeight: 2, touched, touchedSet);

                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill, out _);
                Assert.Equal(2, spill.Count);

                var l3Pages = new List<BEpsilonBufferPageRef>();
                for (int i = 0; i < 10; i++) l3Pages.Add(new BEpsilonBufferPageRef(3000 + i, 0));
                var l2Pages = new List<BEpsilonBufferPageRef> { new(2000, 0) };

                var written = new List<BEpsilonBufferPageRef>[2];
                var actualBytes = new long[2];
                var minKeys = new IDataValue[]?[2];
                var maxKeys = new IDataValue[]?[2];
                for (int i = 0; i < 2; i++)
                {
                    if (spill[i].Target.BucketId == 300)
                    {
                        written[i] = l3Pages;
                        actualBytes[i] = 20_000;
                        minKeys[i] = new IDataValue[] { new Int64Value(10) };
                        maxKeys[i] = new IDataValue[] { new Int64Value(20) };
                    }
                    else
                    {
                        written[i] = l2Pages;
                        actualBytes[i] = 2_000;
                        minKeys[i] = new IDataValue[] { new Int64Value(30) };
                        maxKeys[i] = new IDataValue[] { new Int64Value(30) };
                    }
                }
                buckets.CommitSpilledPages(spill, written, new long[2], actualBytes, isFinalWatermarkFlush: false, minKeys, maxKeys);

                Assert.Equal(22_000, buckets.TotalBufferedBytes);
                Assert.True(buckets.IsBackpressured(liveRawBytes: 500));
                var waitTask = buckets.WaitForBufferSpaceAsync(liveRawBytes: 500, CancellationToken.None);
                Assert.False(waitTask.IsCompleted);

                // Under backpressure with no L1 buckets, Step 4 must pick closest-to-leaves (L2 height=2) BEFORE L3 (height=3)
                // once L2 >= minReadyInternalBytes (2000), skipping Step 3b even though L3 (20_000) >= internalFlush (4000).
                var first = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(first);
                Assert.Equal(2, first!.HeightAboveLeaves);
                Assert.Equal(2_000, first.ByteSize);

                // Stage a tiny L2 bucket (500 < minReadyInternalBytes = 2000) while L3 still has 20_000 bytes:
                // Step 4 must pick a capped L3 slice instead of thrashing the tiny 500B L2 bucket.
                var touchedTiny = new List<BEpsilonBucket>();
                var touchedTinySet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 2, 1) }, parentId: 300, childHeight: 2, touchedTiny, touchedTinySet);
                var tinySpill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), tinySpill, out _);
                buckets.CommitSpilledPages(
                    tinySpill,
                    new[] { new List<BEpsilonBufferPageRef> { new(2001, 0) } },
                    new long[] { 0 },
                    new long[] { 500 },
                    isFinalWatermarkFlush: false,
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(30) } },
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(30) } });

                // Next steal must pick a capped slice of L3 (partial steal < 10 pages) and preserve exact total bytes!
                var second = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(second);
                Assert.Equal(3, second!.HeightAboveLeaves);
                Assert.InRange(second.Pages.Count, 1, 9);
                Assert.True(second.ByteSize < 20_000);
                Assert.Equal(22_500, buckets.TotalBufferedBytes + buckets.InFlightBytes);

                // Releasing full first + second leaves exact remaining L3 + tiny L2 bytes.
                buckets.ReleaseInFlightBytes(first.ByteSize, first);
                buckets.ReleaseInFlightBytes(second.ByteSize, second);
                Assert.Equal(20_500 - second.ByteSize, buckets.TotalBufferedBytes);
                Assert.Equal(0, buckets.InFlightBytes);

                // Watermark mode must drain the remaining L3 bucket in bounded top-down slices (capped at
                // maxInternalCascadeBytes) and finish all L3 pages BEFORE taking the tiny L2 bucket.
                buckets.MarkDrainingToWatermark();
                int expectedRemainingL3 = 10 - second.Pages.Count;
                int stolenWatermarkL3Pages = 0;
                int watermarkL3Slices = 0;
                while (stolenWatermarkL3Pages < expectedRemainingL3)
                {
                    var wmItem = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(wmItem);
                    Assert.Equal(3, wmItem!.HeightAboveLeaves);
                    Assert.InRange(wmItem.Pages.Count, 1, expectedRemainingL3 - stolenWatermarkL3Pages);
                    stolenWatermarkL3Pages += wmItem.Pages.Count;
                    watermarkL3Slices++;
                    buckets.ReleaseInFlightBytes(wmItem.ByteSize, wmItem);
                }
                Assert.True(watermarkL3Slices >= 2, $"Expected capped watermark L3 cascade slices, got {watermarkL3Slices}.");
                Assert.Equal(500, buckets.TotalBufferedBytes);
                var wmL2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(wmL2);
                Assert.Equal(2, wmL2!.HeightAboveLeaves);
                Assert.Equal(0, buckets.TotalBufferedBytes);
                buckets.ReleaseInFlightBytes(wmL2.ByteSize, wmL2);
                await waitTask.WaitAsync(TimeSpan.FromSeconds(5));
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_BackpressureDrainsL1OnceL1BatchReachesThresholdDespiteSmallBuckets()
        {
            // l1Flush = 4000 (half = 2000), maxGroup = 6000, cap = 48_000 -> l1BackpressureBatch = min(8000, 6000) = 6000.
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4000,
                globalMaxBufferedBytes: 48_000,
                bufferPageTargetBytes: 1024,
                maxGroupFlushBytes: 6000,
                internalFlushBytes: 16_000);
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1), (5L, "e", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 5000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 5) };

                // Stage 1 large L2 bucket (45_000 bytes) + 1 tiny L1 bucket (1_500 bytes < l1Flush/2 = 2000, totalL1 = 1500 < 6000).
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 200, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10, -1, 1, 1) }, new List<long> { 10 }, parentId: 200, groupSize: 1, order);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                var pages = new List<BEpsilonBufferPageRef>[spill.Count];
                var bytes = new long[spill.Count];
                for (int i = 0; i < spill.Count; i++)
                {
                    pages[i] = new List<BEpsilonBufferPageRef> { new(100 + i, 0) };
                    bytes[i] = spill[i].Target.HeightAboveLeaves == 2 ? 45_000 : 1_500;
                }
                buckets.CommitSpilledPages(spill, pages, new long[spill.Count], bytes, isFinalWatermarkFlush: false);

                // Under backpressure with only 1 tiny 1500B L1 bucket (< 2000 and totalL1=1500 < 6000), Step 4 cascades L2 first.
                var wait1 = buckets.WaitForBufferSpaceAsync(liveRawBytes: 5000, CancellationToken.None);
                Assert.False(wait1.IsCompleted);
                var stolen1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(stolen1);
                Assert.Equal(2, stolen1!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(stolen1.ByteSize, stolen1);

                // Now simulate 5 small L1 buckets (each 1_500B < 2_000B, totalL1 = 7_500B >= 6_000B) alongside another L2 bucket (42_000B).
                var touched2 = new List<BEpsilonBucket>();
                var touchedSet2 = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 0, 1) }, parentId: 1, childHeight: 2, touched2, touchedSet2);
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)> { (0, 11, 10, 1, 1), (0, 12, 11, 2, 1), (0, 13, 12, 3, 1), (0, 14, 13, 4, 1) },
                    new List<long> { 10, 11, 12, 13, 14 },
                    parentId: 201,
                    groupSize: 1,
                    order2);
                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order2, spill2, out _);
                var pages2 = new List<BEpsilonBufferPageRef>[spill2.Count];
                var bytes2 = new long[spill2.Count];
                for (int i = 0; i < spill2.Count; i++)
                {
                    pages2[i] = new List<BEpsilonBufferPageRef> { new(200 + i, 0) };
                    bytes2[i] = spill2[i].Target.HeightAboveLeaves == 2 ? 42_000 : 1_500;
                }
                buckets.CommitSpilledPages(spill2, pages2, new long[spill2.Count], bytes2, isFinalWatermarkFlush: false);

                // Even though every L1 bucket is < l1Flush/2 (1500 < 2000) and an L2 bucket exists, totalL1=7500 >= 6000
                // so Step 4 must drain L1 immediately to free space instead of cascading L2!
                var stolen2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(stolen2);
                Assert.Equal(1, stolen2!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(stolen2.ByteSize, stolen2);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task SiblingBuckets_PartialInFlightReleaseWakesSpaceWaiterWhileKeepingKeyBoundsTracked()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 2000,
                globalMaxBufferedBytes: 5000,
                bufferPageTargetBytes: 1024,
                trackKeyBounds: true);
            var batch = CreateIntStringBatch(new[] { (100L, "a", 1), (200L, "b", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 6000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10, -1, 0, 2) }, new List<long> { 10 }, parentId: 1, groupSize: 1, order);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                buckets.CommitSpilledPages(
                    spill,
                    new[] { new List<BEpsilonBufferPageRef> { new(1, 0) } },
                    new long[] { 0 },
                    new long[] { 6000 },
                    isFinalWatermarkFlush: false,
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(100) } },
                    new IDataValue[]?[] { new IDataValue[] { new Int64Value(200) } });

                var spaceWait = buckets.WaitForBufferSpaceAsync(liveRawBytes: 500, CancellationToken.None);
                Assert.False(spaceWait.IsCompleted);

                var item = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(item);
                Assert.Equal(6000, buckets.InFlightBytes);
                Assert.False(spaceWait.IsCompleted);

                // Partial release drops in-flight bytes from 6000 -> 1, waking the space waiter immediately
                // while keeping key-bound overlap active for probes hitting [100..200].
                buckets.ReleasePartialInFlightBytes(5999);
                await spaceWait.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, buckets.InFlightBytes);

                var probeCol = Column.Create(_allocator!);
                probeCol.Add(new Int64Value(150));
                using var probeBatch = new EventBatchData(new IColumn[] { probeCol });
                var stolenOut = new List<BEpsilonWorkItem>();
                bool stole = buckets.TryStealOverlappingBuckets(probeBatch, new[] { 0 }, new[] { 0 }, new DataValueContainer(), stolenOut, out bool fullFlush, out var waitInFlight);
                Assert.False(stole);
                Assert.False(fullFlush);
                Assert.NotNull(waitInFlight);
                Assert.False(waitInFlight!.IsCompleted);

                // Final completion release removes the item from _inFlightItems and wakes the overlapping probe.
                buckets.ReleaseInFlightBytes(1, item);
                await waitInFlight.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(0, buckets.InFlightBytes);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task RunContinuousElevatorProducer_IncrementalInFlightRelease_ReleasesBytesPerChunk()
        {
            var client = _stateManager!.GetOrCreateClient($"beps_inc_release_{Guid.NewGuid():N}");
            var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                2,
                "inc_release",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 256 * 1024,
                l1FlushBytes: 4096,
                globalMaxBufferedBytes: 1024 * 1024,
                bufferPageTargetBytes: 1024,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 50);
            try
            {
                var rows = new List<(long, string, int)>(500);
                for (int i = 0; i < 500; i++) rows.Add((i, "payload_value", 1));
                var batch = CreateIntStringBatch(rows, _allocator!);
                try
                {
                    long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                    stage.AddBatch(batch, bytes);
                }
                finally { batch.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);

                var channel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = Task.Run(() => stage.RunContinuousElevatorProducerAsync(channel.Writer, _allocator!, CancellationToken.None, incrementalInFlightRelease: true));

                int chunksWithPartialRelease = 0;
                int finalSentinels = 0;
                long totalRows = 0;
                bool sawMidBucketDrop = false;
                long initialInFlight = 0;
                long totalPartialReleased = 0;
                long totalSentinelReleased = 0;

                await foreach (var item in channel.Reader.ReadAllAsync())
                {
                    if (item.Chunk == null)
                    {
                        if (item.ReleaseBytes > 0)
                        {
                            finalSentinels++;
                            totalSentinelReleased += item.ReleaseBytes;
                            stage.ReleaseInFlightBytes(item.ReleaseBytes);
                        }
                        continue;
                    }
                    try
                    {
                        if (initialInFlight == 0)
                        {
                            initialInFlight = stage.InFlightBytes;
                        }
                        totalRows += item.Chunk.Count;
                        if (item.ReleaseBytes > 0)
                        {
                            chunksWithPartialRelease++;
                            totalPartialReleased += item.ReleaseBytes;
                            long before = stage.InFlightBytes;
                            stage.ReleasePartialInFlightBytes(item.ReleaseBytes);
                            long after = stage.InFlightBytes;
                            if (after < before && after > 0)
                            {
                                sawMidBucketDrop = true;
                            }
                        }
                    }
                    finally
                    {
                        item.Chunk.Return();
                    }
                }
                await producer;

                Assert.Equal(500, totalRows);
                Assert.True(chunksWithPartialRelease >= 4, $"Expected incremental release across chunks, got {chunksWithPartialRelease}.");
                Assert.True(sawMidBucketDrop, "Expected InFlightBytes to drop mid-bucket before the final completion sentinel.");
                Assert.Equal(1, finalSentinels);
                Assert.Equal(initialInFlight, totalPartialReleased + totalSentinelReleased);
                Assert.Equal(0L, stage.InFlightBytes);
            }
            finally
            {
                await stage.ClearOnAbortAsync();
                await stage.DisposeAsync();
            }
        }

        [Fact]
        public void SiblingBuckets_BackpressureConcentratesPartialSlicesOnPinnedUpperBucket()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 1000,
                globalMaxBufferedBytes: 30_000,
                bufferPageTargetBytes: 1024,
                maxGroupFlushBytes: 3000,
                internalFlushBytes: 4000);
            var batch = CreateIntStringBatch(new[] { (10L, "a", 1), (20L, "b", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 2000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                // Two L3 buckets: bucket 301 has 22_000 bytes (10 pages), bucket 302 has 20_000 bytes (10 pages).
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 301, -1, 0, 1), (0, 302, 301, 1, 1) }, parentId: 1, childHeight: 3, touched, touchedSet);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill, out _);
                var written = new List<BEpsilonBufferPageRef>[2];
                var actualBytes = new long[2];
                for (int i = 0; i < 2; i++)
                {
                    var list = new List<BEpsilonBufferPageRef>();
                    long baseId = spill[i].Target.BucketId == 301 ? 1000 : 2000;
                    for (int p = 0; p < 10; p++) list.Add(new BEpsilonBufferPageRef(baseId + p, 0));
                    written[i] = list;
                    actualBytes[i] = spill[i].Target.BucketId == 301 ? 22_000 : 20_000;
                }
                buckets.CommitSpilledPages(spill, written, new long[2], actualBytes, isFinalWatermarkFlush: false);

                var waitTask = buckets.WaitForBufferSpaceAsync(liveRawBytes: 1000, CancellationToken.None);
                Assert.False(waitTask.IsCompleted);

                // First steal picks heaviest L3 bucket (301, page IDs 1000..1009) and pins it.
                var slice1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(slice1);
                Assert.Equal(3, slice1!.HeightAboveLeaves);
                Assert.All(slice1.Pages, p => Assert.InRange(p.PageId, 1000, 1009));

                // Even though bucket 302 (20_000) is now heavier than bucket 301 (~15_400 remaining),
                // second steal must stay pinned on bucket 301 so its children fill rapidly.
                var slice2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(slice2);
                Assert.Equal(3, slice2!.HeightAboveLeaves);
                Assert.All(slice2.Pages, p => Assert.InRange(p.PageId, 1000, 1009));

                buckets.ReleaseInFlightBytes(slice1.ByteSize, slice1);
                buckets.ReleaseInFlightBytes(slice2.ByteSize, slice2);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_IdleDrainSkipsTinyWarmupBucketsAndDrainsReadyL2Below85Percent()
        {
            const long mb = 1024L * 1024L;
            // Production MultiJoin parameters: l1Flush=16 MB, maxGroup=48 MB, internalFlush=32 MB (minIdleInternal=8 MB), cap=16 GB.
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 16 * mb,
                globalMaxBufferedBytes: 16L * 1024 * mb,
                bufferPageTargetBytes: 240 * 1024,
                maxGroupFlushBytes: 48 * mb,
                internalFlushBytes: 32 * mb);
            const int bucketCount = 200;
            var rows = new List<(long, string, int)>(bucketCount);
            for (int i = 0; i < bucketCount; i++) rows.Add((i + 1, "x", 1));
            var batch = CreateIntStringBatch(rows, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, bucketCount * 100);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, bucketCount) };
                var routed = new List<(int, long, long, int, int)>(bucketCount);
                for (int i = 0; i < bucketCount; i++) routed.Add((0, 1000 + i, i == 0 ? -1 : 999 + i, i, 1));

                // Phase 1: small warm-up (200 * 2 MB = 400 MB, every L2 < 8 MB minIdleInternal):
                // must return null so tiny warm-up buckets aren't thrashed.
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, routed, parentId: 1, childHeight: 2, touched, touchedSet);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill1, out _);
                var pages1 = new List<BEpsilonBufferPageRef>[spill1.Count];
                var bytes1 = new long[spill1.Count];
                for (int i = 0; i < spill1.Count; i++)
                {
                    pages1[i] = new List<BEpsilonBufferPageRef> { new(10_000 + i, 0) };
                    bytes1[i] = 2 * mb;
                }
                buckets.CommitSpilledPages(spill1, pages1, new long[spill1.Count], bytes1, isFinalWatermarkFlush: false);
                Assert.Null(buckets.TryTakeNextBucketImmediate());

                // Phase 2: grow those 200 L2 buckets to 10 MB each (2 GB total, well below 85% = 13.6 GB
                // and below 32 MB internalFlush, but >= 8 MB minIdleInternal): Stage 2 must drain immediately.
                touched.Clear();
                touchedSet.Clear();
                buckets.AttachRoutedInternalSlices(slices, routed, parentId: 1, childHeight: 2, touched, touchedSet);
                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill2, out _);
                var pages2 = new List<BEpsilonBufferPageRef>[spill2.Count];
                var bytes2 = new long[spill2.Count];
                for (int i = 0; i < spill2.Count; i++)
                {
                    pages2[i] = new List<BEpsilonBufferPageRef> { new(20_000 + i, 0) };
                    bytes2[i] = 8 * mb;
                }
                buckets.CommitSpilledPages(spill2, pages2, new long[spill2.Count], bytes2, isFinalWatermarkFlush: false);

                var stolen = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(stolen);
                Assert.Equal(2, stolen!.HeightAboveLeaves);
                Assert.Equal(10 * mb, stolen.ByteSize);
                buckets.ReleaseInFlightBytes(stolen.ByteSize, stolen);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_IdleLruSweepDrainsL1InElevatorOrderThenClosestToLeaves()
        {
            long fakeNow = 1_000;
            // l1Flush = 1000 -> minIdleL1Bytes = 250; internalFlush = 4000 -> minIdleInternalBytes = 1000.
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 1000,
                globalMaxBufferedBytes: 100_000,
                bufferPageTargetBytes: 512,
                maxGroupFlushBytes: 3000,
                internalFlushBytes: 4000)
            {
                TimestampProviderForTests = () => fakeNow
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1), (5L, "e", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 5000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 5) };
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(
                    slices,
                    new List<(int, long, long, int, int)>
                    {
                        (0, 10, -1, 0, 1),
                        (0, 20, 10, 1, 1),
                        (0, 30, 20, 2, 1)
                    },
                    new List<long> { 10, 20, 30 },
                    parentId: 1,
                    groupSize: 1,
                    order);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill1, out _);
                var pages1 = new List<BEpsilonBufferPageRef>[spill1.Count];
                var bytes1 = new long[spill1.Count];
                for (int i = 0; i < spill1.Count; i++)
                {
                    long bid = spill1[i].Target.BucketId;
                    pages1[i] = new List<BEpsilonBufferPageRef> { new(bid, 0) };
                    // Bucket 10: 500B (>= 250), Bucket 20: 100B (< 250 tiny straggler), Bucket 30: 500B (>= 250).
                    bytes1[i] = bid == 20 ? 100 : 500;
                }
                buckets.CommitSpilledPages(spill1, pages1, new long[spill1.Count], bytes1, isFinalWatermarkFlush: false);

                // Also stage L3 (height 3, 1500B) and L2 (height 2, 1200B).
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 300, -1, 3, 1) }, parentId: 1, childHeight: 3, touched, touchedSet);
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 200, -1, 4, 1) }, parentId: 300, childHeight: 2, touched, touchedSet);
                var spillInt = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spillInt, out _);
                var pagesInt = new List<BEpsilonBufferPageRef>[spillInt.Count];
                var bytesInt = new long[spillInt.Count];
                for (int i = 0; i < spillInt.Count; i++)
                {
                    pagesInt[i] = new List<BEpsilonBufferPageRef> { new(spillInt[i].Target.BucketId, 0) };
                    bytesInt[i] = spillInt[i].Target.HeightAboveLeaves == 3 ? 1500 : 1200;
                }
                buckets.CommitSpilledPages(spillInt, pagesInt, new long[spillInt.Count], bytesInt, isFinalWatermarkFlush: false);

                // Sweeps eligible L1 buckets in left-to-right elevator order (10 then 30), skipping tiny 100B bucket 20.
                var d1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(d1);
                Assert.Equal(1, d1!.HeightAboveLeaves);
                Assert.Equal(10, d1.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(d1.ByteSize, d1);

                var d2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(d2);
                Assert.Equal(1, d2!.HeightAboveLeaves);
                Assert.Equal(30, d2.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(d2.ByteSize, d2);

                // Closest-to-leaves internal (L2) cascades BEFORE L3.
                var dL2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(dL2);
                Assert.Equal(2, dL2!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(dL2.ByteSize, dL2);

                var dL3 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(dL3);
                Assert.Equal(3, dL3!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(dL3.ByteSize, dL3);

                // Tiny 100B L1 straggler remains untouched until watermark.
                Assert.Null(buckets.TryTakeNextBucketImmediate());
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_IdleCascadePreservesTimestampAndDrainsChildL1BeforeNextL2()
        {
            long fakeNow = 1_000;
            // l1Flush = 2000 -> minIdleL1 = 500; internalFlush = 8000 -> minIdleInternal = 2000; maxGroup = 4000 -> l1BackpressureBatch = 4000.
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 2000,
                globalMaxBufferedBytes: 200_000,
                bufferPageTargetBytes: 256,
                maxGroupFlushBytes: 4000,
                internalFlushBytes: 8000)
            {
                TimestampProviderForTests = () => fakeNow
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1), (5L, "e", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 5000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 5) };

                // Stage L2 bucket 201 at t=1_000 and L2 bucket 202 at t=1_500.
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 0, 2) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spillInt1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spillInt1, out _);
                buckets.CommitSpilledPages(spillInt1, new[] { new List<BEpsilonBufferPageRef> { new(201, 0) } }, new long[] { 0 }, new long[] { 3000 }, isFinalWatermarkFlush: false);

                fakeNow = 1_500;
                touched.Clear();
                touchedSet.Clear();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 202, 201, 2, 2) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spillInt2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spillInt2, out _);
                buckets.CommitSpilledPages(spillInt2, new[] { new List<BEpsilonBufferPageRef> { new(202, 0) } }, new long[] { 0 }, new long[] { 3500 }, isFinalWatermarkFlush: false);

                // First take must pick oldest L2 bucket (201 at t=1_000) even though 202 is heavier, and carry SourceLastTouchedTicks=1_000.
                var firstL2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(firstL2);
                Assert.Equal(2, firstL2!.HeightAboveLeaves);
                Assert.Equal(201, firstL2.Pages[0].PageId);
                Assert.Equal(1_000, firstL2.SourceLastTouchedTicks);

                // Simulate cascading firstL2 into two brand-new child L1 buckets (11, 12) at 800B each (>= minIdleL1=500).
                var cascadeSpill = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(
                    slices,
                    new List<(int, long, long, int, int)>
                    {
                        (0, 11, -1, 0, 1),
                        (0, 12, 11, 1, 1)
                    },
                    new List<long> { 11, 12 },
                    parentId: 201,
                    childHeight: 1,
                    totalRoutedBytes: 1600,
                    cascadeSpill,
                    out _,
                    sourceLastTouchedTicks: firstL2.SourceLastTouchedTicks);
                var cPages = new List<BEpsilonBufferPageRef>[cascadeSpill.Count];
                var cBytes = new long[cascadeSpill.Count];
                for (int i = 0; i < cascadeSpill.Count; i++)
                {
                    cPages[i] = new List<BEpsilonBufferPageRef> { new(cascadeSpill[i].Target.BucketId, 0) };
                    cBytes[i] = 800;
                }
                buckets.CommitSpilledPages(cascadeSpill, cPages, new long[cascadeSpill.Count], cBytes, isFinalWatermarkFlush: false);
                Assert.Equal(1_000, cascadeSpill[0].Target.LastTouchedTicks);
                Assert.Equal(1_000, cascadeSpill[1].Target.LastTouchedTicks);
                buckets.ReleaseInFlightBytes(firstL2.ByteSize, firstL2);

                // Next TWO takes must drain the cascaded child L1 buckets (11 and 12) BEFORE touching L2 bucket 202.
                var drain1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(drain1);
                Assert.Equal(1, drain1!.HeightAboveLeaves);
                Assert.Equal(11, drain1.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(drain1.ByteSize, drain1);

                var drain2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(drain2);
                Assert.Equal(1, drain2!.HeightAboveLeaves);
                Assert.Equal(12, drain2.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(drain2.ByteSize, drain2);

                // Add 10 sub-threshold L1 buckets (450B each < minIdleL1=500B, total 4500B >= l1BackpressureBatch=4000B)
                // to verify the high-fanout guard drains L1 before cascading the second L2.
                var fanoutRouted = new List<(int, long, long, int, int)>();
                var fanoutOrder = new List<long>();
                for (int k = 0; k < 10; k++)
                {
                    long cid = 300 + k;
                    fanoutRouted.Add((0, cid, k == 0 ? -1 : cid - 1, 0, 1));
                    fanoutOrder.Add(cid);
                }
                var fanoutSpill = new List<BEpsilonSpillWorkItem>();
                buckets.PrepareChildSpillWorkForCascade(
                    slices,
                    fanoutRouted,
                    fanoutOrder,
                    parentId: 201,
                    childHeight: 1,
                    totalRoutedBytes: 20_000,
                    fanoutSpill,
                    out _,
                    sourceLastTouchedTicks: 1_000);
                Assert.Equal(10, fanoutSpill.Count);
                var fPages = new List<BEpsilonBufferPageRef>[fanoutSpill.Count];
                var fBytes = new long[fanoutSpill.Count];
                for (int i = 0; i < fanoutSpill.Count; i++)
                {
                    fPages[i] = new List<BEpsilonBufferPageRef> { new(fanoutSpill[i].Target.BucketId, 0) };
                    fBytes[i] = 450;
                }
                buckets.CommitSpilledPages(fanoutSpill, fPages, new long[fanoutSpill.Count], fBytes, isFinalWatermarkFlush: false);

                // Must drain L1 until totalL1Disk < 4000 (4500 -> 4050 -> 3600).
                var fanoutDrain1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(fanoutDrain1);
                Assert.Equal(1, fanoutDrain1!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(fanoutDrain1.ByteSize, fanoutDrain1);

                var fanoutDrain2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(fanoutDrain2);
                Assert.Equal(1, fanoutDrain2!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(fanoutDrain2.ByteSize, fanoutDrain2);

                // Now totalL1Disk is 3600B < 4000B -> next take cascades L2 bucket 202.
                var secondL2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(secondL2);
                Assert.Equal(2, secondL2!.HeightAboveLeaves);
                Assert.Equal(202, secondL2.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(secondL2.ByteSize, secondL2);

                // Remaining 8 sub-threshold L1 stragglers stay untouched until watermark.
                Assert.Null(buckets.TryTakeNextBucketImmediate());
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_SlowDripKeepsOlderLruTimestampAndDrainsBeforeFastGrowingBucket()
        {
            long fakeNow = 1_000;
            // internalFlush = 16_000 -> significantBytes = 1_000 (thresh/16), minIdleInternal = 4_000.
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4_000,
                globalMaxBufferedBytes: 1_000_000,
                bufferPageTargetBytes: 256,
                maxGroupFlushBytes: 12_000,
                internalFlushBytes: 16_000)
            {
                TimestampProviderForTests = () => fakeNow
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 2000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };

                // Initial burst at t=1_000 puts 5_000B into L2 buckets 201 and 202.
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(
                    slices,
                    new List<(int, long, long, int, int)>
                    {
                        (0, 201, -1, 0, 1),
                        (0, 202, 201, 1, 1)
                    },
                    parentId: 1,
                    childHeight: 2,
                    touched,
                    touchedSet);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill1, out _);
                var p1 = new List<BEpsilonBufferPageRef>[spill1.Count];
                var b1 = new long[spill1.Count];
                for (int i = 0; i < spill1.Count; i++)
                {
                    p1[i] = new List<BEpsilonBufferPageRef> { new(spill1[i].Target.BucketId, 0) };
                    b1[i] = 5_000;
                }
                buckets.CommitSpilledPages(spill1, p1, new long[spill1.Count], b1, isFinalWatermarkFlush: false);

                // At t=1_500: bucket 201 gets a tiny 200B drip (< 1_000B significantBytes -> keeps t=1_000),
                // while bucket 202 gets a fast 1_500B burst (>= 1_000B -> refreshes to t=1_500).
                fakeNow = 1_500;
                touched.Clear();
                touchedSet.Clear();
                buckets.AttachRoutedInternalSlices(
                    slices,
                    new List<(int, long, long, int, int)>
                    {
                        (0, 201, -1, 0, 1),
                        (0, 202, 201, 1, 1)
                    },
                    parentId: 1,
                    childHeight: 2,
                    touched,
                    touchedSet);
                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill2, out _);
                var p2 = new List<BEpsilonBufferPageRef>[spill2.Count];
                var b2 = new long[spill2.Count];
                for (int i = 0; i < spill2.Count; i++)
                {
                    long bid = spill2[i].Target.BucketId;
                    p2[i] = new List<BEpsilonBufferPageRef> { new(bid + 1000, 0) };
                    b2[i] = bid == 201 ? 200 : 1_500;
                }
                buckets.CommitSpilledPages(spill2, p2, new long[spill2.Count], b2, isFinalWatermarkFlush: false);

                // Slow-dripping bucket 201 (older timestamp t=1_000) must drain BEFORE fast-growing bucket 202 (t=1_500)
                // even though bucket 202 is heavier (6_500B vs 5_200B).
                var first = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(first);
                Assert.Equal(2, first!.HeightAboveLeaves);
                Assert.Equal(5_200, first.ByteSize);
                buckets.ReleaseInFlightBytes(first.ByteSize, first);

                var second = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(second);
                Assert.Equal(2, second!.HeightAboveLeaves);
                Assert.Equal(6_500, second.ByteSize);
                buckets.ReleaseInFlightBytes(second.ByteSize, second);

                Assert.Null(buckets.TryTakeNextBucketImmediate());
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_FullStealResetsLastTouchedTicksForReusedBucket()
        {
            long fakeNow = 1_000;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4_000,
                globalMaxBufferedBytes: 1_000_000,
                bufferPageTargetBytes: 256,
                maxGroupFlushBytes: 12_000,
                internalFlushBytes: 16_000)
            {
                TimestampProviderForTests = () => fakeNow
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 2000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };

                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill1, out _);
                buckets.CommitSpilledPages(spill1, new[] { new List<BEpsilonBufferPageRef> { new(201, 0) } }, new long[] { 0 }, new long[] { 5_000 }, isFinalWatermarkFlush: false);

                fakeNow = 2_000;
                touched.Clear();
                touchedSet.Clear();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var pendingSpill201 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), pendingSpill201, out _);

                var drained201 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(drained201);
                Assert.Equal(201, drained201!.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(drained201.ByteSize, drained201);

                touched.Clear();
                touchedSet.Clear();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 202, 201, 1, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spill202 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill202, out _);
                buckets.CommitSpilledPages(spill202, new[] { new List<BEpsilonBufferPageRef> { new(202, 0) } }, new long[] { 0 }, new long[] { 5_000 }, isFinalWatermarkFlush: false);

                fakeNow = 50_000;
                var cascadeSpill201 = new List<BEpsilonSpillWorkItem>
                {
                    new(pendingSpill201[0].Target, pendingSpill201[0].Slices, pendingSpill201[0].MemBytes, pendingSpill201[0].MemRows, fromCascade: true, sourceLastTouchedTicks: 49_000)
                };
                buckets.CommitSpilledPages(cascadeSpill201, new[] { new List<BEpsilonBufferPageRef> { new(1201, 0) } }, new long[] { 0 }, new long[] { 5_000 }, isFinalWatermarkFlush: false);

                var next = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(next);
                Assert.Equal(202, next!.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(next.ByteSize, next);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task RunContinuousElevatorProducer_VariableWidthRows_DoesNotGrantPrematureCapCredit()
        {
            var client = _stateManager!.GetOrCreateClient($"varwidth_inc_release_{Guid.NewGuid():N}");
            var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                2,
                "varwidth_inc_release",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 1024 * 1024,
                l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 1024 * 1024,
                bufferPageTargetBytes: 1024 * 1024,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 50);
            try
            {
                // 50 narrow rows (keys 1..50, 1-byte string) + 50 wide rows (keys 51..100, 140-byte string)
                // packed onto one buffer page (~7500B total, narrow half < 1000B, wide half > 6500B).
                var wide = new string('W', 140);
                var rows = new List<(long, string, int)>(100);
                for (int i = 1; i <= 50; i++) rows.Add((i, "a", 1));
                for (int i = 51; i <= 100; i++) rows.Add((i, wide, 1));
                var batch = CreateIntStringBatch(rows, _allocator!);
                try
                {
                    long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                    stage.AddBatch(batch, bytes);
                }
                finally
                {
                    batch.Return();
                }

                var plan = stage.DetachLiveBatchesToPlan();
                plan.DirectLeafFallback = true;
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);
                long initialBuffered = stage.TotalBufferedBytes;
                Assert.True(initialBuffered > 7000, $"Expected > 7000B total, got {initialBuffered}");

                var channel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = Task.Run(() => stage.RunContinuousElevatorProducerAsync(channel.Writer, _allocator!, CancellationToken.None, incrementalInFlightRelease: true));

                long firstChunkRelease = -1;
                long totalReleased = 0;
                long totalRows = 0;
                await foreach (var item in channel.Reader.ReadAllAsync())
                {
                    if (item.Chunk == null)
                    {
                        if (item.ReleaseBytes > 0)
                        {
                            totalReleased += item.ReleaseBytes;
                            stage.ReleaseInFlightBytes(item.ReleaseBytes);
                        }
                        continue;
                    }
                    try
                    {
                        totalRows += item.Chunk.Count;
                        if (firstChunkRelease < 0)
                        {
                            firstChunkRelease = item.ReleaseBytes;
                            // First 50 narrow rows (~900B) MUST NOT release row-proportional ~50% (~3800B)
                            // while the ~6600B wide suffix is still pending on the same unretired page!
                            Assert.True(
                                stage.InFlightBytes - item.ReleaseBytes >= 6000,
                                $"Premature cap credit granted after narrow prefix: initial={initialBuffered}, firstRelease={item.ReleaseBytes}, remaining={stage.InFlightBytes - item.ReleaseBytes}");
                        }
                        if (item.ReleaseBytes > 0)
                        {
                            totalReleased += item.ReleaseBytes;
                            stage.ReleasePartialInFlightBytes(item.ReleaseBytes);
                        }
                    }
                    finally
                    {
                        item.Chunk.Return();
                    }
                }
                await producer;

                Assert.Equal(100, totalRows);
                Assert.Equal(initialBuffered, totalReleased);
                Assert.Equal(0L, stage.InFlightBytes);
            }
            finally
            {
                await stage.ClearOnAbortAsync();
                await stage.DisposeAsync();
            }
        }

        [Fact]
        public void TryStealOverlappingBuckets_DenseProbeWithActiveIdleDrainGoesStraightToFullFlush()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 16_000,
                globalMaxBufferedBytes: 1_000_000,
                bufferPageTargetBytes: 256,
                maxGroupFlushBytes: 48_000,
                internalFlushBytes: 32_000,
                trackKeyBounds: true);

            const int bucketCount = 40;
            var rows = new List<(long, string, int)>(bucketCount);
            for (int i = 0; i < bucketCount; i++) rows.Add((i * 100L, "v", 1));
            var batch = CreateIntStringBatch(rows, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, bucketCount * 100);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, bucketCount) };
                var routed = new List<(int, long, long, int, int)>(bucketCount);
                var order = new List<long>(bucketCount);
                for (int i = 0; i < bucketCount; i++)
                {
                    long cid = 100 + i;
                    routed.Add((0, cid, i == 0 ? -1 : cid - 1, i, 1));
                    order.Add(cid);
                }
                var outOrder = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, routed, order, parentId: 1, groupSize: 1, outOrder);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(outOrder, spill, out _);
                var pages = new List<BEpsilonBufferPageRef>[spill.Count];
                var bytes = new long[spill.Count];
                var minKeys = new IDataValue[]?[spill.Count];
                var maxKeys = new IDataValue[]?[spill.Count];
                for (int i = 0; i < spill.Count; i++)
                {
                    long bid = spill[i].Target.BucketId;
                    int idx = (int)(bid - 100);
                    pages[i] = new List<BEpsilonBufferPageRef> { new(bid, 0) };
                    bytes[i] = 5_000; // >= MinIdleL1 (4_000), < l1Flush (16_000)
                    minKeys[i] = new IDataValue[] { new Int64Value(idx * 100L) };
                    maxKeys[i] = new IDataValue[] { new Int64Value(idx * 100L + 50L) };
                }
                buckets.CommitSpilledPages(spill, pages, new long[spill.Count], bytes, isFinalWatermarkFlush: false, minKeys, maxKeys);

                // Stage 2 takes bucket #0 and prefetches bucket #1.
                var cur = buckets.TryTakeNextBucketImmediate();
                var prefetched = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(cur);
                Assert.NotNull(prefetched);

                // Dense probe touching all 40 disjoint buckets must immediately choose shouldFullFlush
                // without waiting for in-flight buckets one by one.
                int[] distinctRows = new int[bucketCount];
                for (int i = 0; i < bucketCount; i++) distinctRows[i] = i;
                var stolen = new List<BEpsilonWorkItem>();
                var scratch = new DataValueContainer();
                bool stole = buckets.TryStealOverlappingBuckets(
                    batch.EventBatchData,
                    new[] { 0 },
                    distinctRows,
                    scratch,
                    stolen,
                    out bool shouldFullFlush,
                    out var waitForInFlight);

                Assert.False(stole);
                Assert.True(shouldFullFlush);
                Assert.Null(waitForInFlight);

                buckets.ReleaseInFlightBytes(cur!.ByteSize, cur);
                buckets.ReleaseInFlightBytes(prefetched!.ByteSize, prefetched);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_OrderedL1IdleSweepPrefersOldestLruThenElevatorOrder()
        {
            long fakeNow = 200;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 1000,
                globalMaxBufferedBytes: 100_000,
                bufferPageTargetBytes: 128,
                maxGroupFlushBytes: 3000,
                internalFlushBytes: 4000)
            {
                TimestampProviderForTests = () => fakeNow
            };
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 2000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };
                // Bucket 10 committed at t=200 (newer, at cursor index 0).
                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1) }, new List<long> { 10, 20 }, parentId: 1, groupSize: 1, order1);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                buckets.CommitSpilledPages(spill1, new[] { new List<BEpsilonBufferPageRef> { new(10, 0) } }, new long[] { 0 }, new long[] { 400 }, isFinalWatermarkFlush: false);

                // Bucket 20 committed at t=100 (older, at cursor index 1).
                fakeNow = 100;
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 20, 10, 1, 1) }, new List<long> { 10, 20 }, parentId: 1, groupSize: 1, order2);
                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order2, spill2, out _);
                buckets.CommitSpilledPages(spill2, new[] { new List<BEpsilonBufferPageRef> { new(20, 0) } }, new long[] { 0 }, new long[] { 400 }, isFinalWatermarkFlush: false);

                // Even though cursor starts at bucket 10, older bucket 20 (t=100) must drain first.
                var first = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(first);
                Assert.Equal(20, first!.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(first.ByteSize, first);

                var second = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(second);
                Assert.Equal(10, second!.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(second.ByteSize, second);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_PartialStealMultiJoinProbeBoundsAndEmptyProbeInFlightItemsGate()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 1000,
                globalMaxBufferedBytes: 40_000,
                bufferPageTargetBytes: 256,
                maxGroupFlushBytes: 3000,
                internalFlushBytes: 4000,
                trackKeyBounds: true);
            var batch = CreateIntStringBatch(new[] { (10L, "a", 1), (50L, "b", 1), (500L, "c", 1) }, _allocator!);
            try
            {
                var parent = new BEpsilonBucket { BucketId = 200, ParentId = 300, HeightAboveLeaves = 2, FlushThresholdBytes = 4000 };
                for (int i = 0; i < 10; i++)
                {
                    var work = new BEpsilonSpillWorkItem(parent, new List<BEpsilonMemSlice>(), memBytes: 0, memRows: 1);
                    buckets.CommitSpilledPages(
                        new List<BEpsilonSpillWorkItem> { work },
                        new[] { new List<BEpsilonBufferPageRef> { new(100 + i, 0, 2000, 1) } },
                        new long[] { 0 },
                        new long[] { 2000 },
                        isFinalWatermarkFlush: false,
                        new[] { new IDataValue[] { new Int64Value(10L) } },
                        new[] { new IDataValue[] { new Int64Value(50L) } });
                }

                // Partial steal leaves remaining pages on parent with conservative [10, 50] bounds.
                var partial = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(partial);
                Assert.Equal(2, partial!.HeightAboveLeaves);
                Assert.Equal(4, partial.Pages.Count);
                Assert.Equal(8000L, partial.ByteSize);

                // Even if partial release drains InFlightBytes to 0, _inFlightItems still tracks the item.
                buckets.ReleasePartialInFlightBytes(partial.ByteSize);
                Assert.Equal(0L, buckets.InFlightBytes);

                var stolen = new List<BEpsilonWorkItem>();
                var scratch = new DataValueContainer();

                // Empty-probe path must still request full flush because _inFlightItems.Count > 0 (F12).
                buckets.TryStealOverlappingBuckets(batch.EventBatchData, new[] { 0 }, ReadOnlySpan<int>.Empty, scratch, stolen, out bool emptyFullFlush, out _);
                Assert.True(emptyFullFlush);

                // Overlapping probe [10] sees remaining parent [10..50] (1 live bucket <= 4 -> shouldFullFlush).
                // Add 5 disjoint non-overlapping buckets so selective path runs.
                for (int b = 0; b < 5; b++)
                {
                    var other = new BEpsilonBucket { BucketId = 300 + b, ParentId = 1, HeightAboveLeaves = 1, FlushThresholdBytes = 1000 };
                    var w = new BEpsilonSpillWorkItem(other, new List<BEpsilonMemSlice>(), memBytes: 0, memRows: 1);
                    buckets.CommitSpilledPages(
                        new List<BEpsilonSpillWorkItem> { w },
                        new[] { new List<BEpsilonBufferPageRef> { new(300 + b, 0, 500, 1) } },
                        new long[] { 0 },
                        new long[] { 500 },
                        isFinalWatermarkFlush: false,
                        new[] { new IDataValue[] { new Int64Value(1000L + b * 100) } },
                        new[] { new IDataValue[] { new Int64Value(1050L + b * 100) } });
                }

                // Probe key 500 (disjoint from [10..50] and [1000..1450]) -> neither waits nor flushes.
                bool stoleDisjoint = buckets.TryStealOverlappingBuckets(batch.EventBatchData, new[] { 0 }, new[] { 2 }, scratch, stolen, out bool disjointFull, out var disjointWait);
                Assert.False(stoleDisjoint);
                Assert.False(disjointFull);
                Assert.Null(disjointWait);

                // Probe key 10 (overlaps in-flight partial steal AND remaining parent) -> waits on in-flight item.
                bool stoleOverlap = buckets.TryStealOverlappingBuckets(batch.EventBatchData, new[] { 0 }, new[] { 0 }, scratch, stolen, out bool overlapFull, out var overlapWait);
                Assert.False(stoleOverlap);
                Assert.False(overlapFull);
                Assert.NotNull(overlapWait);

                // Complete in-flight partial steal -> wait completes; probe key 10 now steals remaining parent pages!
                buckets.ReleaseInFlightBytes(0, partial);
                Assert.True(overlapWait!.IsCompleted);

                stolen.Clear();
                bool stoleRem = buckets.TryStealOverlappingBuckets(batch.EventBatchData, new[] { 0 }, new[] { 0 }, scratch, stolen, out bool remFull, out var remWait);
                Assert.True(stoleRem);
                Assert.False(remFull);
                Assert.Null(remWait);
                Assert.Single(stolen);
                Assert.Equal(6, stolen[0].Pages.Count);
                Assert.Equal(12_000L, stolen[0].ByteSize);
                buckets.ReleaseInFlightBytes(stolen[0].ByteSize, stolen[0]);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task SiblingBuckets_TakeNextBucketAsync_WakesImmediatelyOnIdleCommit()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 2000,
                globalMaxBufferedBytes: 100_000,
                bufferPageTargetBytes: 256,
                maxGroupFlushBytes: 6000,
                internalFlushBytes: 8000);
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 1000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };

                // Commit sub-floor 100B (< MinIdleL1=500B): TakeNextBucketAsync must wait.
                var order1 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1) }, new List<long> { 10 }, parentId: 1, groupSize: 1, order1);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order1, spill1, out _);
                buckets.CommitSpilledPages(spill1, new[] { new List<BEpsilonBufferPageRef> { new(70, 0) } }, new long[] { 0 }, new long[] { 100 }, isFinalWatermarkFlush: false);

                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
                var takeTask = buckets.TakeNextBucketAsync(cts.Token).AsTask();
                Assert.False(takeTask.IsCompleted);

                // Commit 600B more (total 700B >= MinIdleL1=500B): must wake immediately without watermark.
                var order2 = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1) }, new List<long> { 10 }, parentId: 1, groupSize: 1, order2);
                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order2, spill2, out _);
                buckets.CommitSpilledPages(spill2, new[] { new List<BEpsilonBufferPageRef> { new(71, 0) } }, new long[] { 0 }, new long[] { 600 }, isFinalWatermarkFlush: false);

                var item = await takeTask;
                Assert.NotNull(item);
                Assert.Equal(700L, item!.ByteSize);
                buckets.ReleaseInFlightBytes(item.ByteSize, item);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_GetTelemetrySnapshot_IsCoherentAndSeparatesL2AndL3Max()
        {
            const long mb = 1024L * 1024L;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4 * mb,
                globalMaxBufferedBytes: 512 * mb,
                bufferPageTargetBytes: 256 * 1024,
                maxGroupFlushBytes: 12 * mb,
                internalFlushBytes: 16 * mb);

            var l2 = new BEpsilonBucket { BucketId = 200, ParentId = 300, HeightAboveLeaves = 2, FlushThresholdBytes = 16 * mb };
            var l3 = new BEpsilonBucket { BucketId = 300, ParentId = 1, HeightAboveLeaves = 3, FlushThresholdBytes = 16 * mb };
            buckets.CommitSpilledPages(
                new List<BEpsilonSpillWorkItem> { new(l2, new List<BEpsilonMemSlice>(), 0, 1), new(l3, new List<BEpsilonMemSlice>(), 0, 1) },
                new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 2 * mb, 1) }, new List<BEpsilonBufferPageRef> { new(2, 0, 80 * mb, 1) } },
                new long[] { 0, 0 },
                new long[] { 2 * mb, 80 * mb },
                isFinalWatermarkFlush: false);

            var snap = buckets.GetTelemetrySnapshot();
            Assert.Equal(82 * mb, snap.BufferedBytes);
            Assert.Equal(0L, snap.InFlightBytes);
            Assert.Equal(1, snap.LiveL2Buckets);
            Assert.Equal(2 * mb, snap.MaxL2Bytes);
            Assert.Equal(1, snap.LiveL3Buckets);
            Assert.Equal(80 * mb, snap.MaxL3Bytes);
        }

        [Fact]
        public async Task RunContinuousElevatorProducer_StreamingRunsIncrementalRelease_VariableWidthAndCancellation()
        {
            // Force two-pass streaming Runs (> 32 pages) with narrow prefix + wide suffix rows,
            // verify conservative release + exact byte conservation, then verify mid-bucket cancellation cleanup.
            for (int mode = 0; mode < 2; mode++)
            {
                bool cancelMidBucket = mode == 1;
                var client = _stateManager!.GetOrCreateClient($"beps_stream_inc_{mode}_{Guid.NewGuid():N}");
                var stage = new BEpsilonTreeStage(
                    client,
                    _allocator!,
                    new List<int> { 0 },
                    2,
                    $"stream_inc_{mode}",
                    keepZeroWeightTombstones: false,
                    alignChunksToKeyOrder: false,
                    rootFlushBytes: 256 * 1024,
                    l1FlushBytes: 4096,
                    globalMaxBufferedBytes: 4 * 1024 * 1024,
                    bufferPageTargetBytes: 512,
                    scheduler: TaskScheduler.Default,
                    emitChunkRows: 20);
                try
                {
                    var wide = new string('W', 120);
                    // 40 separate narrow/wide batches so SpillAndCommitPlanAsync writes > 32 pages -> triggers Pass 1 streaming Runs!
                    var rows = new List<(long, string, int)>(400);
                    for (int i = 0; i < 200; i++) rows.Add((i, "a", 1));
                    for (int i = 200; i < 400; i++) rows.Add((i, wide, 1));
                    var batch = CreateIntStringBatch(rows, _allocator!);
                    try
                    {
                        long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                        stage.AddBatch(batch, bytes);
                    }
                    finally { batch.Return(); }

                    var plan = stage.DetachLiveBatchesToPlan();
                    plan.DirectLeafFallback = true;
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);
                    long initialBuffered = stage.TotalBufferedBytes;

                    using var cts = new CancellationTokenSource();
                    var channel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                    var producer = Task.Run(() => stage.RunContinuousElevatorProducerAsync(channel.Writer, _allocator!, cts.Token, incrementalInFlightRelease: true));

                    long totalPartial = 0;
                    long totalSentinel = 0;
                    long totalRows = 0;
                    int chunksWithRelease = 0;
                    bool canceledTriggered = false;
                    long remainingAfterNarrowPrefix = -1;
                    try
                    {
                        await foreach (var item in channel.Reader.ReadAllAsync())
                        {
                            if (item.Chunk == null)
                            {
                                if (item.ReleaseBytes > 0)
                                {
                                    totalSentinel += item.ReleaseBytes;
                                    stage.ReleaseInFlightBytes(item.ReleaseBytes);
                                }
                                continue;
                            }
                            try
                            {
                                totalRows += item.Chunk.Count;
                                if (item.ReleaseBytes > 0)
                                {
                                    chunksWithRelease++;
                                    totalPartial += item.ReleaseBytes;
                                    stage.ReleasePartialInFlightBytes(item.ReleaseBytes);
                                    if (cancelMidBucket && !canceledTriggered)
                                    {
                                        // Deterministically wait until the producer has queued at least one follow-up chunk in the channel before cancelling.
                                        SpinWait.SpinUntil(() => channel.Reader.Count > 0, TimeSpan.FromSeconds(5));
                                        canceledTriggered = true;
                                        cts.Cancel();
                                        break;
                                    }
                                }
                                if (!cancelMidBucket && remainingAfterNarrowPrefix < 0 && totalRows >= 200)
                                {
                                    remainingAfterNarrowPrefix = stage.InFlightBytes;
                                }
                            }
                            finally
                            {
                                item.Chunk.Return();
                            }
                        }
                    }
                    catch (OperationCanceledException) when (cancelMidBucket) { }

                    if (cancelMidBucket)
                    {
                        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => producer);
                        int queuedChunks = 0;
                        long queuedReleaseBytes = 0;
                        // Drain any remaining queued chunks and return native memory.
                        while (channel.Reader.TryRead(out var rem))
                        {
                            if (rem.Chunk != null)
                            {
                                queuedChunks++;
                                rem.Chunk.Return();
                                if (rem.ReleaseBytes > 0)
                                {
                                    queuedReleaseBytes += rem.ReleaseBytes;
                                    stage.ReleasePartialInFlightBytes(rem.ReleaseBytes);
                                }
                            }
                            else if (rem.ReleaseBytes > 0)
                            {
                                queuedReleaseBytes += rem.ReleaseBytes;
                                stage.ReleaseInFlightBytes(rem.ReleaseBytes);
                            }
                        }
                        Assert.True(canceledTriggered);
                        Assert.True(queuedChunks >= 1, $"Expected >= 1 queued chunk at cancellation, got {queuedChunks}");
                        Assert.True(totalPartial > 0, "Expected at least one partial release before cancellation.");
                        Assert.Equal(0L, stage.InFlightBytes);
                    }
                    else
                    {
                        await producer;
                        Assert.Equal(400, totalRows);
                        Assert.True(stage.Pass1CompactionCountForTests >= 1, "Expected two-pass streaming Runs path.");
                        Assert.True(chunksWithRelease >= 4, $"Expected >= 4 partial releases across streaming runs, got {chunksWithRelease}");
                        // 200 narrow rows (~3.2 KB) vs 200 wide rows (~25+ KB): conservative release must keep >65% of initialBuffered in flight after narrow prefix
                        // (row-proportional would release ~50% here).
                        Assert.True(
                            remainingAfterNarrowPrefix > initialBuffered * 65 / 100,
                            $"Streaming Runs granted premature cap credit after narrow prefix: initial={initialBuffered}, remainingAfter200Narrow={remainingAfterNarrowPrefix}");
                        Assert.Equal(initialBuffered, totalPartial + totalSentinel);
                        Assert.Equal(0L, stage.InFlightBytes);
                    }
                }
                finally
                {
                    await stage.ClearOnAbortAsync();
                    await stage.DisposeAsync();
                }
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task CascadeInternalWorkItemAsync_IncrementalProgressReleaseTimestampForwardingAndFaultRollback()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"beps_casc_inc_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "p") });
                using var mem = new StreamMemoryManager("casc_inc");
                using var opMem = new StreamMemoryManager("casc_inc_op");
                using var smMeter = new Meter($"sm_casc_inc_{Guid.NewGuid():N}");
                using var sm = new StateManagerSync<object>(
                    new StateManagerOptions
                    {
                        PersistentStorage = storage,
                        CachePageCount = 256,
                        MinCachePageCount = 64,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                    },
                    NullLoggerFactory.Instance,
                    smMeter,
                    "casc_inc",
                    mem);
                await sm.InitializeAsync();
                var client = sm.GetOrCreateClient("casc_op");
                var alloc = new OperatorMemoryManager("casc", "op1", smMeter, opMem);

                var mainTree = await MultiJoinInputState.CreateWriter(
                    client,
                    "casc_main",
                    new List<int> { 0 },
                    2,
                    alloc,
                    ephemeral: false,
                    pageSizeBytes: 512);
                var host = (IBPlusTreeUpperLevelGuardHost)mainTree.Tree;
                var upper = new BEpsilonUpperLevelLock();
                host.UpperLevelGuard = upper;

                // Seed mainTree until RoutingDepth >= 3 (1 KB pages reach Depth 3 in ~1,500 rows).
                string pad = new string('p', 96);
                long seedKey = 0;
                while (host.RoutingDepth < 3 && seedKey < 10_000)
                {
                    var rows = new List<(long, string, int)>(64);
                    for (int i = 0; i < 64; i++) rows.Add((seedKey++ * 100L, $"{pad}_{seedKey}", 1));
                    var batch = CreateIntStringBatch(rows, GlobalMemoryManager.Instance);
                    try
                    {
                        mainTree.Prepare(batch.EventBatchData, batch.Count);
                        for (int i = 0; i < batch.Count; i++) mainTree.Values[i] = new MultiJoinWeight(1);
                        await mainTree.Inserter.ApplyBatch(mainTree.Refs, mainTree.Values, batch.Count, mainTree.Sorted, mainTree.Tags, new MultiJoinSecondaryMutator(2), batch.Count * 120);
                        mainTree.Release(batch.Count);
                    }
                    finally { batch.Return(); }
                }
                Assert.True(host.RoutingDepth >= 3, $"Expected Depth >= 3, got {host.RoutingDepth}");

                // Part 1: Verify mid-cascade incremental InFlightBytes release AND real-router SourceLastTouchedTicks forwarding.
                long nowTicks = 5_000L;
                var stage = new BEpsilonTreeStage(
                    client,
                    alloc,
                    new List<int> { 0 },
                    2,
                    "casc_stage",
                    keepZeroWeightTombstones: false,
                    alignChunksToKeyOrder: false,
                    rootFlushBytes: 4 * 1024,
                    l1FlushBytes: 256 * 1024,
                    globalMaxBufferedBytes: 64L * 1024 * 1024,
                    bufferPageTargetBytes: 512,
                    scheduler: TaskScheduler.Default,
                    emitChunkRows: 16);
                stage.SetKeyRouter((IBPlusTreeKeyRouter<ColumnRowReference>)mainTree.Tree);
                stage.SetUpperLevelCascadeGuard(upper, host);
                stage.SetMultiLevelBufferingForTests(true);

                var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage)
                    .GetField("_buckets", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                    .GetValue(stage)!;
                buckets.TimestampProviderForTests = () => Volatile.Read(ref nowTicks);

                try
                {
                    // Stage rows spanning the seeded keyspace so they land in L2 internal bucket(s) at t=5000.
                    var stageRows = new List<(long, string, int)>(400);
                    for (int i = 0; i < 400; i++)
                    {
                        long k = (i % (int)Math.Max(1, seedKey)) * 100L + 50;
                        stageRows.Add((k, $"casc_{i}_" + new string('v', 48), 1));
                    }
                    var batch = CreateIntStringBatch(stageRows, GlobalMemoryManager.Instance);
                    try
                    {
                        long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count) + batch.Count * (long)sizeof(int);
                        stage.AddBatch(batch, bytes);
                    }
                    finally { batch.Return(); }

                    var plan = stage.DetachLiveBatchesToPlan();
                    await upper.EnterReadAsync();
                    try { plan = await stage.RoutePlanAsync(plan, CancellationToken.None); }
                    finally { upper.ExitRead(); }
                    Assert.False(plan.DirectLeafFallback);
                    await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: false, alloc, CancellationToken.None);

                    var snapBefore = stage.GetTelemetrySnapshot();
                    Assert.True(snapBefore.L2Bytes > 0, $"Expected L2 bytes > 0 before cascade, got L1={snapBefore.L1Bytes}, L2={snapBefore.L2Bytes}, L3={snapBefore.L3Bytes}");

                    // Advance clock before cascading so forwarded SourceLastTouchedTicks (5000) is clearly distinct from nowTicks (90000).
                    Volatile.Write(ref nowTicks, 90_000L);

                    // Steal an internal L2 item and run CascadeInternalWorkItemAsync directly while observing mid-cascade InFlightBytes drops.
                    var internalItem = buckets.TryTakeNextBucketImmediate();
                    if (internalItem == null)
                    {
                        buckets.MarkDrainingToWatermark();
                        internalItem = buckets.TryTakeNextBucketImmediate();
                    }
                    Assert.NotNull(internalItem);
                    Assert.True(internalItem!.HeightAboveLeaves >= 2, $"Expected internal item (H>=2), got H={internalItem.HeightAboveLeaves}");
                    Assert.Equal(5_000L, internalItem.SourceLastTouchedTicks);

                    long initialInFlight = stage.InFlightBytes;
                    long minObservedInFlightDuringSpill = initialInFlight;
                    int spillHookCalls = 0;
                    stage.OnSpillWorkItemForTests = _ =>
                    {
                        Interlocked.Increment(ref spillHookCalls);
                        long cur = stage.InFlightBytes;
                        if (cur > 0 && cur < minObservedInFlightDuringSpill)
                        {
                            minObservedInFlightDuringSpill = cur;
                        }
                    };

                    var stores = (MultiJoinTreeWriter[])typeof(BEpsilonTreeStage)
                        .GetField("_bufferStores", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                        .GetValue(stage)!;
                    var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                    var cascadeMethod = typeof(BEpsilonTreeStage).GetMethod(
                        "CascadeInternalWorkItemAsync",
                        System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
                    await (Task)cascadeMethod.Invoke(stage, new object[] { stores, internalItem, ch.Writer, alloc, CancellationToken.None })!;

                    Assert.True(spillHookCalls >= 2, $"Expected multiple cascade chunk spills, got {spillHookCalls}");
                    Assert.True(
                        minObservedInFlightDuringSpill < initialInFlight,
                        $"Expected InFlightBytes to drop mid-cascade (initial={initialInFlight}, minDuringSpill={minObservedInFlightDuringSpill}).");
                    Assert.Equal(0L, stage.InFlightBytes);

                    // Verify real-router timestamp forwarding: cascaded L1 buckets must inherit 5_000L (NOT 90_000L and NOT 0).
                    var bucketDict = (Dictionary<long, BEpsilonBucket>)typeof(BEpsilonSiblingBuckets)
                        .GetField("_buckets", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!
                        .GetValue(buckets)!;
                    int l1Checked = 0;
                    foreach (var kv in bucketDict)
                    {
                        if (kv.Value.HeightAboveLeaves == 1 && kv.Value.DiskBytes > 0)
                        {
                            Assert.Equal(5_000L, kv.Value.LastTouchedTicks);
                            l1Checked++;
                        }
                    }
                    Assert.True(l1Checked > 0, "Expected at least one cascaded L1 bucket.");

                    // Part 2: Fault mid-cascade after partial release and verify rollback leaves InFlightBytes == 0 and no leaked memory.
                    stage.OnSpillWorkItemForTests = null;
                    await stage.ClearOnAbortAsync();

                    var batch2 = CreateIntStringBatch(stageRows, GlobalMemoryManager.Instance);
                    try
                    {
                        long bytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch2.EventBatchData, batch2.Count) + batch2.Count * (long)sizeof(int);
                        stage.AddBatch(batch2, bytes);
                    }
                    finally { batch2.Return(); }
                    var plan2 = stage.DetachLiveBatchesToPlan();
                    await upper.EnterReadAsync();
                    try { plan2 = await stage.RoutePlanAsync(plan2, CancellationToken.None); }
                    finally { upper.ExitRead(); }
                    await stage.SpillAndCommitPlanAsync(plan2, isFinalWatermarkFlush: false, alloc, CancellationToken.None);

                    buckets.MarkDrainingToWatermark();
                    var internalItem2 = buckets.TryTakeNextBucketImmediate();
                    Assert.NotNull(internalItem2);
                    Assert.True(internalItem2!.HeightAboveLeaves >= 2);

                    long initialInFlight2 = stage.InFlightBytes;
                    bool sawPartialReleaseBeforeFault = false;
                    stage.OnSpillWorkItemForTests = _ =>
                    {
                        if (stage.InFlightBytes < initialInFlight2)
                        {
                            sawPartialReleaseBeforeFault = true;
                            throw new InvalidOperationException("Simulated cascade spill failure after partial release");
                        }
                    };

                    var ch2 = BEpsilonTreeStage.CreateContinuousChunkChannel();
                    await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    {
                        await (Task)cascadeMethod.Invoke(stage, new object[] { stores, internalItem2, ch2.Writer, alloc, CancellationToken.None })!;
                    });
                    Assert.True(sawPartialReleaseBeforeFault, "Fault must deterministically trigger after at least one mid-cascade partial release.");
                    Assert.Equal(0L, stage.InFlightBytes);
                }
                finally
                {
                    stage.OnSpillWorkItemForTests = null;
                    await stage.ClearOnAbortAsync();
                    await stage.DisposeAsync();
                    await mainTree.Tree.Clear();
                }

                Assert.Equal(0L, opMem.GetAllocatedMemory());
                sm.Dispose();
                Assert.Equal(0L, mem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task SiblingBuckets_ProbeWaitCompletionWakesParkedIdleDrainer()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 16_000,
                globalMaxBufferedBytes: 1_000_000,
                bufferPageTargetBytes: 256,
                maxGroupFlushBytes: 48_000,
                internalFlushBytes: 32_000,
                trackKeyBounds: true);

            const int bucketCount = 3;
            var rows = new List<(long, string, int)>(bucketCount);
            for (int i = 0; i < bucketCount; i++) rows.Add((i * 100L, "v", 1));
            var batch = CreateIntStringBatch(rows, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, bucketCount * 100);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, bucketCount) };
                var routed = new List<(int, long, long, int, int)>(bucketCount);
                var order = new List<long>(bucketCount);
                for (int i = 0; i < bucketCount; i++)
                {
                    long cid = 100 + i;
                    routed.Add((0, cid, i == 0 ? -1 : cid - 1, i, 1));
                    order.Add(cid);
                }
                var outOrder = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, routed, order, parentId: 1, groupSize: 1, outOrder);
                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(outOrder, spill, out _);
                var pages = new List<BEpsilonBufferPageRef>[spill.Count];
                var bytes = new long[spill.Count];
                var minKeys = new IDataValue[]?[spill.Count];
                var maxKeys = new IDataValue[]?[spill.Count];
                for (int i = 0; i < spill.Count; i++)
                {
                    long bid = spill[i].Target.BucketId;
                    int idx = (int)(bid - 100);
                    pages[i] = new List<BEpsilonBufferPageRef> { new(bid, 0) };
                    bytes[i] = 5_000;
                    minKeys[i] = new IDataValue[] { new Int64Value(idx * 100L) };
                    maxKeys[i] = new IDataValue[] { new Int64Value(idx * 100L + 50L) };
                }
                buckets.CommitSpilledPages(spill, pages, new long[spill.Count], bytes, isFinalWatermarkFlush: false, minKeys, maxKeys);

                // Stage 2 idle-drains one bucket (Step 4a).
                var first = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(first);

                // Sparse probe on that bucket's min key overlaps only the in-flight item, so it waits.
                int probeRow = (int)(first!.Pages[0].PageId - 100);
                var stolen = new List<BEpsilonWorkItem>();
                var scratch = new DataValueContainer();
                buckets.TryStealOverlappingBuckets(batch.EventBatchData, new[] { 0 }, new[] { probeRow }, scratch, stolen, out bool fullFlush, out var probeWait);
                Assert.False(fullFlush);
                Assert.NotNull(probeWait);

                // Stage 2 asks for more work while the probe waits: Step 4a is suppressed, so it parks.
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
                var takeTask = buckets.TakeNextBucketAsync(cts.Token).AsTask();
                Assert.False(takeTask.IsCompleted);

                // Final release ends the probe wait; SignalInFlightDoneLocked must wake the parked idle drainer without a new commit.
                buckets.ReleaseInFlightBytes(first.ByteSize, first);
                await probeWait!.WaitAsync(TimeSpan.FromSeconds(5));
                var next = await takeTask.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(next);
                buckets.ReleaseInFlightBytes(next!.ByteSize, next);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task PageMerger_DirectSourceByteTracking_HandlesSingleCursorFastPathAndEmptyMemSlice()
        {
            var client = _stateManager!.GetOrCreateClient($"pm_srcbytes_{Guid.NewGuid():N}");
            var store = await MultiJoinInputState.CreateWriter(client, $"pm_srcbytes_store_{Guid.NewGuid():N}", new List<int> { 0 }, 1, _allocator!, ephemeral: true);
            var rows = new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) };
            var batch = CreateIntStringBatch(rows, _allocator!);
            try
            {
                // 1. Single-page direct merger hitting the single-active-cursor fast path must credit ConsumedSourceBytes == TotalSourceBytes on exhaustion (F39/F42).
                long pageId1 = StoreInt64Page(store, (1, 1), (2, 1), (3, 1), (4, 1));
                var page1 = await store.Staging.ReadAndFreeBufferPageDirectAsync(pageId1);
                var pageRefs = new List<BEpsilonBufferPageRef> { new(pageId1, 0, byteSize: 1_000, rowCount: 4) };
                using (var merger = new BEpsilonPageMerger(
                    new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> { page1 },
                    null,
                    columnCount: 1,
                    keyCol0: 0,
                    remainingCols: Array.Empty<int>(),
                    keepZeroWeightTombstones: false,
                    allocator: _allocator!,
                    sourcePageRefs: pageRefs))
                {
                    Assert.Equal(1_000L, merger.TotalSourceBytes);
                    Assert.Equal(0L, merger.ConsumedSourceBytes);

                    var c1 = merger.ReadNextChunk(2, alignChunksToKeyOrder: false, null);
                    Assert.NotNull(c1.Chunk);
                    c1.Chunk!.Return();
                    Assert.Equal(0L, merger.ConsumedSourceBytes);

                    var c2 = merger.ReadNextChunk(2, alignChunksToKeyOrder: false, null);
                    Assert.NotNull(c2.Chunk);
                    c2.Chunk!.Return();
                    Assert.Equal(1_000L, merger.ConsumedSourceBytes);
                }

                // 2. Direct merger with 1 non-empty page + 1 empty BEpsilonMemSlice + sourcePageRefs must NOT double-count page 0 (F37/F43).
                long pageId2 = StoreInt64Page(store, (1, 1), (2, 1), (3, 1), (4, 1));
                var page2 = await store.Staging.ReadAndFreeBufferPageDirectAsync(pageId2);
                var batch1Col = CreateIntStringBatch(rows, _allocator!);
                try
                {
                    using var inc = WrapIncoming(batch1Col, 100);
                    var emptySlices = new List<BEpsilonMemSlice> { new(inc, 0, 0) };
                    using (var merger2 = new BEpsilonPageMerger(
                        new List<BPlusTreeBufferPage<ColumnRowReference, MultiJoinWeight, ColumnKeyStorageContainer, MultiJoinWeightContainer>> { page2 },
                        emptySlices,
                        columnCount: 1,
                        keyCol0: 0,
                        remainingCols: Array.Empty<int>(),
                        keepZeroWeightTombstones: false,
                        allocator: _allocator!,
                        sourcePageRefs: pageRefs))
                    {
                        Assert.Equal(1_000L, merger2.TotalSourceBytes);
                        Assert.Equal(0L, merger2.ConsumedSourceBytes);

                        var c = merger2.ReadNextChunk(10, alignChunksToKeyOrder: false, null);
                        Assert.NotNull(c.Chunk);
                        c.Chunk!.Return();
                        Assert.Equal(1_000L, merger2.ConsumedSourceBytes);
                    }
                }
                finally
                {
                    batch1Col.Return();
                }
            }
            finally
            {
                batch.Return();
                await store.Tree.Clear();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_FullStealResetsLastTouchedTicks_NonCascadeSmallSpill()
        {
            long fakeNow = 1_000;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4_000,
                globalMaxBufferedBytes: 500_000,
                bufferPageTargetBytes: 128,
                internalFlushBytes: 16_000)
            {
                TimestampProviderForTests = () => fakeNow
            };
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 100);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spill1 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill1, out _);
                buckets.CommitSpilledPages(spill1, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 18_000, 1) } }, new long[] { 0 }, new long[] { 18_000 }, isFinalWatermarkFlush: false);

                // Attach a pending spill to 201 so 201 remains in _buckets across a full steal.
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spillPending = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spillPending, out _);

                var stolen1 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(stolen1);
                buckets.ReleaseInFlightBytes(stolen1!.ByteSize, stolen1);

                // Bucket 202 commits at t=2000 (older than 201's subsequent non-cascade refill at t=50000).
                fakeNow = 2_000;
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 202, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spill2 = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spill2, out _);
                buckets.CommitSpilledPages(spill2, new[] { new List<BEpsilonBufferPageRef> { new(2, 0, 5_000, 1) } }, new long[] { 0 }, new long[] { 5_000 }, isFinalWatermarkFlush: false);

                // Refill 201 via a NON-CASCADE small spill (< internalFlush/16 = 1000 B) at t=50000 (then bring above minReadyInternal).
                // Without F9 reset, LastTouchedTicks stays stuck at stale 1000 (since 200 B < 1000 B doesn't refresh touch)!
                fakeNow = 50_000;
                buckets.CommitSpilledPages(spillPending, new[] { new List<BEpsilonBufferPageRef> { new(3, 0, 200, 1) } }, new long[] { 0 }, new long[] { 200 }, isFinalWatermarkFlush: false);
                // Top up 201 via small non-cascade spills at t=50000 to reach >= minReadyInternal (4000) without triggering touch refresh (each < 1000 B).
                for (int k = 0; k < 5; k++)
                {
                    buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 201, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                    var sp = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(new List<long>(), sp, out _);
                    buckets.CommitSpilledPages(sp, new[] { new List<BEpsilonBufferPageRef> { new(10 + k, 0, 900, 1) } }, new long[] { 0 }, new long[] { 900 }, isFinalWatermarkFlush: false);
                }

                // Bucket 202 (t=2000) must drain before 201 (t=50000).
                var next = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(next);
                Assert.Equal(2, next!.Pages[0].PageId);
                buckets.ReleaseInFlightBytes(next.ByteSize, next);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_CascadeCommitAdvancesExistingBucketTimestampAndHonorsStep1b3bPin()
        {
            long fakeNow = 1_000;
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 4_000,
                globalMaxBufferedBytes: 500_000,
                bufferPageTargetBytes: 1_000,
                internalFlushBytes: 8_000)
            {
                TimestampProviderForTests = () => fakeNow
            };
            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 100);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 1) };
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();

                // Part 1: Cascade into an existing bucket (t=1000) with newer sourceLastTouchedTicks=5000 must advance LastTouchedTicks to 5000 (F30).
                var target301 = new BEpsilonBucket { BucketId = 301, ParentId = 1, HeightAboveLeaves = 2, FlushThresholdBytes = 8_000 };
                var w1 = new BEpsilonSpillWorkItem(target301, new List<BEpsilonMemSlice>(), memBytes: 0, memRows: 1, fromCascade: true, sourceLastTouchedTicks: 1_000);
                buckets.CommitSpilledPages(new List<BEpsilonSpillWorkItem> { w1 }, new[] { new List<BEpsilonBufferPageRef> { new(1, 0, 2_000, 1) } }, new long[] { 0 }, new long[] { 2_000 }, isFinalWatermarkFlush: false);

                fakeNow = 9_000;
                var w2 = new BEpsilonSpillWorkItem(target301, new List<BEpsilonMemSlice>(), memBytes: 0, memRows: 1, fromCascade: true, sourceLastTouchedTicks: 5_000);
                buckets.CommitSpilledPages(new List<BEpsilonSpillWorkItem> { w2 }, new[] { new List<BEpsilonBufferPageRef> { new(2, 0, 2_000, 1) } }, new long[] { 0 }, new long[] { 2_000 }, isFinalWatermarkFlush: false);
                Assert.Equal(5_000L, target301.LastTouchedTicks);

                // Part 2: Step 3b/1b pin override: partially steal bucket A (401), then make bucket B (402) heavier;
                // next Step 3b steal must still finish pinned bucket A before switching to heavier B (F30).
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 401, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spA = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spA, out _);
                // 36 KB in A: first partial steal takes 16 KB (2x internalFlush), leaving 20 KB (>= 2x internalFlush=16 KB) pinned in A!
                var pagesA = Enumerable.Range(100, 36).Select(id => new BEpsilonBufferPageRef(id, 0, 1_000, 1)).ToList();
                buckets.CommitSpilledPages(spA, new[] { pagesA }, new long[] { 0 }, new long[] { 36_000 }, isFinalWatermarkFlush: false);

                var firstSlice = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(firstSlice);
                Assert.InRange(firstSlice!.Pages[0].PageId, 100, 135);
                buckets.ReleaseInFlightBytes(firstSlice.ByteSize, firstSlice);

                // Add bucket B (402) heavier than A's remainder (20 KB remaining in A vs 24 KB in B).
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 402, -1, 0, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var spB = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spB, out _);
                var pagesB = Enumerable.Range(200, 24).Select(id => new BEpsilonBufferPageRef(id, 0, 1_000, 1)).ToList();
                buckets.CommitSpilledPages(spB, new[] { pagesB }, new long[] { 0 }, new long[] { 24_000 }, isFinalWatermarkFlush: false);

                // Step 3b must prefer pinned bucket A (pages 100..135) over heavier unpinned bucket B (pages 200..223).
                var secondSlice = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(secondSlice);
                Assert.InRange(secondSlice!.Pages[0].PageId, 100, 135);
                buckets.ReleaseInFlightBytes(secondSlice.ByteSize, secondSlice);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        private sealed class FailOnLargeReallocAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private readonly int _failAtBytes;
            private long _outstanding;

            public FailOnLargeReallocAllocator(IMemoryAllocator inner, int failAtBytes)
            {
                _inner = inner;
                _failAtBytes = failAtBytes;
            }

            public bool FailureInjected { get; private set; }
            public long OutstandingBytes => Volatile.Read(ref _outstanding);
            public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);

            public FlowtideMemory AllocateMemory(int size)
            {
                var mem = _inner.AllocateMemory(size);
                Interlocked.Add(ref _outstanding, mem.Length);
                return mem;
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                if (size >= _failAtBytes)
                {
                    FailureInjected = true;
                    throw new IOException("Injected compaction realloc failure.");
                }
                int oldLen = memory.Length;
                _inner.Realloc(ref memory, size);
                Interlocked.Add(ref _outstanding, memory.Length - oldLen);
            }

            public void Free(ref FlowtideMemory memory)
            {
                int oldLen = memory.Length;
                _inner.Free(ref memory);
                Interlocked.Add(ref _outstanding, -oldLen);
            }
        }

        private sealed class FrontierCacheMockRouter : IBPlusTreeKeyRouter<ColumnRowReference>, IBPlusTreeUpperLevelGuardHost
        {
            private readonly int _l2Count;
            private readonly int _cacheCapacity;
            private readonly bool _pinRoot;
            private readonly Queue<long> _fifo = new();
            private readonly HashSet<long> _cached = new();

            public int BatchWarmCalls { get; private set; }
            public int SingleWarmCalls { get; private set; }
            public int ChildRouteCalls { get; private set; }
            public IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }
            public int RoutingDepth => 3;
            public bool SupportsConcurrentRouting => true;

            public FrontierCacheMockRouter(int l2Count, int cacheCapacity, bool pinRoot = true)
            {
                _l2Count = l2Count;
                _cacheCapacity = cacheCapacity;
                _pinRoot = pinRoot;
            }

            public bool IsRoutingNodeCached(long pageId) => (_pinRoot && (pageId < 0 || pageId == 1)) || _cached.Contains(pageId < 0 ? 1 : pageId);

            public ValueTask WarmRoutingNodeAsync(long pageId)
            {
                SingleWarmCalls++;
                Admit(pageId);
                return ValueTask.CompletedTask;
            }

            public ValueTask WarmRoutingNodesAsync(ReadOnlyMemory<long> pageIds, CancellationToken cancellationToken = default)
            {
                BatchWarmCalls++;
                var span = pageIds.Span;
                for (int i = 0; i < span.Length; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    Admit(span[i]);
                }
                return ValueTask.CompletedTask;
            }

            private void Admit(long pageId)
            {
                if ((_pinRoot && pageId == 1) || _cached.Contains(pageId))
                {
                    return;
                }
                while (_cached.Count >= _cacheCapacity && _fifo.Count > 0)
                {
                    _cached.Remove(_fifo.Dequeue());
                }
                if (_cacheCapacity > 0)
                {
                    _cached.Add(pageId);
                    _fifo.Enqueue(pageId);
                }
            }

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int count, out _);
                return ValueTask.FromResult((resolved, depth, count));
            }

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
                outputSlices.Clear();
                orderedChildren?.Clear();

                if (nodeId < 0 || nodeId == 1)
                {
                    resolvedNodeId = 1;
                    depth = 3;
                    if (!_pinRoot && !_cached.Contains(1))
                    {
                        childCount = 0;
                        missingPageId = 1;
                        return false;
                    }
                    childCount = _l2Count;
                    missingPageId = -1;
                    for (int c = 0; c < _l2Count; c++)
                    {
                        orderedChildren?.Add(100 + c);
                    }
                    // Partition each input slice evenly across all _l2Count L2 nodes.
                    for (int s = 0; s < inputSlices.Length; s++)
                    {
                        int len = inputSlices[s].Length;
                        int per = Math.Max(1, len / _l2Count);
                        int off = 0;
                        for (int c = 0; c < _l2Count && off < len; c++)
                        {
                            int take = c == _l2Count - 1 ? len - off : Math.Min(per, len - off);
                            outputSlices.Add((s, 100 + c, c == 0 ? -1 : 99 + c, off, take));
                            off += take;
                        }
                    }
                    return true;
                }

                resolvedNodeId = nodeId;
                depth = 2;
                if (!_cached.Contains(nodeId))
                {
                    childCount = 0;
                    missingPageId = nodeId;
                    return false;
                }
                ChildRouteCalls++;
                missingPageId = -1;
                long l1Child = 10_000 + (nodeId - 100);
                orderedChildren?.Add(l1Child);
                childCount = 1;
                for (int s = 0; s < inputSlices.Length; s++)
                {
                    outputSlices.Add((s, l1Child, -1, 0, inputSlices[s].Length));
                }
                return true;
            }
        }

        [Fact]
        public async Task ColdRootEvictedByFrontierWarm_CoordinatorKeepsInternalFrontier()
        {
            const int l2Count = 25;
            var client = _stateManager!.GetOrCreateClient($"cold_root_frontier_{Guid.NewGuid():N}");
            using var metrics = new StreamMetrics($"cold_root_frontier_{Guid.NewGuid():N}");
            await using var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 2, "cold_root_frontier") },
                new StagedTreeDefaults { Buffering = true, UpperLevelLocking = true },
                TaskScheduler.Default,
                (_, _, _) => throw new InvalidOperationException("Direct processing must not run."),
                (_, _, _) => throw new InvalidOperationException("Drain processing must not run."));
            await coordinator.InitializeOrRestore(client, _allocator!, metrics.GetOrCreateVertexMeter("v", () => ""));
            var router = new FrontierCacheMockRouter(l2Count, cacheCapacity: 8, pinRoot: false);
            coordinator.SetKeyRouter(0, router);
            await using var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"cold_root_frontier_stage_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 1024,
                l1FlushBytes: 4096,
                globalMaxBufferedBytes: 1_000_000,
                bufferPageTargetBytes: 1024,
                TaskScheduler.Default);
            stage.SetKeyRouter(router);
            stage.SetUpperLevelCascadeGuard(coordinator.UpperLevelLockForTests(0), router);
            var rows = Enumerable.Range(0, l2Count * 4).Select(i => ((long)i, $"v_{i}", 1)).ToList();
            var batch = CreateIntStringBatch(rows, _allocator!);
            try
            {
                stage.AddBatch(batch, rows.Count * 32L);
            }
            finally
            {
                batch.Return();
            }

            // Select the production foreground route while a drain is active, without starting a worker.
            var staged = coordinator.GetStaged(0);
            staged.DrainTask = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task;
            var drainingCount = typeof(StagedTreeCoordinator).GetField("_drainingCount", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            drainingCount.SetValue(coordinator, 1);
            try
            {
                var flushMethod = typeof(StagedTreeCoordinator).GetMethod("FlushBEpsilonRootAsync", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
                var flush = (IAsyncEnumerable<FlowtideDotNet.Core.StreamEventBatch>)flushMethod.Invoke(coordinator, new object[] { 0, stage, false, CancellationToken.None })!;
                await foreach (var _ in flush)
                {
                    Assert.Fail("No drain output was queued.");
                }

                Assert.Equal(1, router.BatchWarmCalls);
                Assert.Equal(0, coordinator.StagedDirectFallbacksCountForTests);
                Assert.Equal(l2Count, stage.BucketCount);
            }
            finally
            {
                staged.DrainTask = null;
                drainingCount.SetValue(coordinator, 0);
            }
        }

        [Fact]
        public async Task ColdFrontier_BatchWarmsAllNodesInOneRound_AndFallsBackToFrontierOnTinyCache()
        {
            const int l2Count = 25; // Exceeds old MaxColdWarms = 16 while staying below MinRootChildrenForMultiLevelBuffering = 32
            var client = _stateManager!.GetOrCreateClient($"cold_frontier_{Guid.NewGuid():N}");
            var rows = Enumerable.Range(0, l2Count * 4).Select(i => ((long)i, $"v_{i}", 1)).ToList();

            // Part 1: Cache holds all 25 L2 nodes -> 1 batch warm + 1 retry routes cleanly to L1 with 0 DirectLeafFallback.
            var routerFull = new FrontierCacheMockRouter(l2Count, cacheCapacity: 32);
            var upperFull = new BEpsilonUpperLevelLock();
            await using (var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"cf_full_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 1024,
                l1FlushBytes: 4096,
                globalMaxBufferedBytes: 1_000_000,
                bufferPageTargetBytes: 1024,
                TaskScheduler.Default))
            {
                stage.SetKeyRouter(routerFull);
                stage.SetUpperLevelCascadeGuard(upperFull, routerFull);
                var batch = CreateIntStringBatch(rows, _allocator!);
                try
                {
                    stage.AddBatch(batch, rows.Count * 32L);
                }
                finally { batch.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                try
                {
                    var missingIds = new List<long>();
                    HashSet<long>? warmed = null;

                    // Pass 0: collects ALL 25 cold L2 nodes in one zero-I/O pass without routing any child.
                    Assert.False(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: false));
                    Assert.Equal(l2Count, missingIds.Count);
                    Assert.Equal(0, routerFull.ChildRouteCalls);
                    Assert.True(BEpsilonTreeStage.RecordWarmBatchIfProgress(missingIds, ref warmed));

                    await stage.WarmKeyRouterNodesAsync(missingIds);
                    Assert.Equal(1, routerFull.BatchWarmCalls);

                    // Pass 1: all 25 L2 nodes are warm -> routes directly to L1 buckets on first retry.
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: false));
                    Assert.False(plan.DirectLeafFallback);
                    Assert.Equal(l2Count, routerFull.ChildRouteCalls);
                    Assert.NotNull(plan.SpillWork);
                    Assert.Equal(l2Count, plan.SpillWork!.Count);
                    Assert.All(plan.SpillWork, w => Assert.Equal(1, w.Target.HeightAboveLeaves));
                }
                finally
                {
                    stage.DisposePlan(ref plan);
                }
            }

            // Part 2: Tiny cache (holds only 8 of 25 L2 nodes) -> detects thrash on retry and gracefully buffers at
            // the 25 already-routed L2 internal buckets (HeightAboveLeaves == 2) instead of collapsing to DirectLeafFallback.
            var routerTiny = new FrontierCacheMockRouter(l2Count, cacheCapacity: 8);
            var upperTiny = new BEpsilonUpperLevelLock();
            await using (var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                $"cf_tiny_{Guid.NewGuid():N}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 1024,
                l1FlushBytes: 4096,
                globalMaxBufferedBytes: 1_000_000,
                bufferPageTargetBytes: 1024,
                TaskScheduler.Default))
            {
                stage.SetKeyRouter(routerTiny);
                stage.SetUpperLevelCascadeGuard(upperTiny, routerTiny);
                var batch = CreateIntStringBatch(rows, _allocator!);
                try
                {
                    stage.AddBatch(batch, rows.Count * 32L);
                }
                finally { batch.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                try
                {
                    var missingIds = new List<long>();
                    HashSet<long>? warmed = null;

                    Assert.False(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: false));
                    Assert.Equal(l2Count, missingIds.Count);
                    Assert.True(BEpsilonTreeStage.RecordWarmBatchIfProgress(missingIds, ref warmed));
                    await stage.WarmKeyRouterNodesAsync(missingIds);

                    // Retry sees 17 already-evicted nodes from the batch we just warmed -> RecordWarmBatchIfProgress stops thrashing immediately.
                    Assert.False(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: false));
                    Assert.Equal(l2Count - 8, missingIds.Count);
                    Assert.False(BEpsilonTreeStage.RecordWarmBatchIfProgress(missingIds, ref warmed));

                    // Final pass with allowFrontierFallback=true keeps all 25 L2 internal buckets (0 DirectLeafFallback).
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: true));
                    Assert.False(plan.DirectLeafFallback);
                    Assert.NotNull(plan.SpillWork);
                    Assert.Equal(l2Count, plan.SpillWork!.Count);
                    Assert.All(plan.SpillWork, w => Assert.Equal(2, w.Target.HeightAboveLeaves));
                }
                finally
                {
                    stage.DisposePlan(ref plan);
                }
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        private sealed class EvictionRaceMockRouter : IBPlusTreeKeyRouter<ColumnRowReference>, IBPlusTreeUpperLevelGuardHost
        {
            private readonly int _l2Count;
            private readonly long _evictedNodeId;
            private bool _evictOnRoute = true;

            public IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }
            public int RoutingDepth => 3;
            public bool SupportsConcurrentRouting => true;

            public EvictionRaceMockRouter(int l2Count, long evictedNodeId)
            {
                _l2Count = l2Count;
                _evictedNodeId = evictedNodeId;
            }

            // Returns true during pre-scan even for _evictedNodeId, simulating eviction between pre-scan and routing.
            public bool IsRoutingNodeCached(long pageId) => true;

            public ValueTask WarmRoutingNodeAsync(long pageId)
            {
                if (pageId == _evictedNodeId)
                {
                    _evictOnRoute = false;
                }
                return ValueTask.CompletedTask;
            }

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int count, out _);
                return ValueTask.FromResult((resolved, depth, count));
            }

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
                outputSlices.Clear();
                orderedChildren?.Clear();
                if (nodeId < 0 || nodeId == 1)
                {
                    resolvedNodeId = 1;
                    depth = 3;
                    missingPageId = -1;
                    childCount = _l2Count;
                    for (int c = 0; c < _l2Count; c++)
                    {
                        orderedChildren?.Add(100 + c);
                    }
                    for (int s = 0; s < inputSlices.Length; s++)
                    {
                        int len = inputSlices[s].Length;
                        int per = Math.Max(1, len / _l2Count);
                        int off = 0;
                        for (int c = 0; c < _l2Count && off < len; c++)
                        {
                            int take = c == _l2Count - 1 ? len - off : Math.Min(per, len - off);
                            outputSlices.Add((s, 100 + c, c == 0 ? -1 : 99 + c, off, take));
                            off += take;
                        }
                    }
                    return true;
                }

                resolvedNodeId = nodeId;
                depth = 2;
                if (_evictOnRoute && nodeId == _evictedNodeId)
                {
                    childCount = 0;
                    missingPageId = nodeId;
                    return false;
                }
                missingPageId = -1;
                long l1Child = 10_000 + (nodeId - 100);
                orderedChildren?.Add(l1Child);
                childCount = 1;
                for (int s = 0; s < inputSlices.Length; s++)
                {
                    outputSlices.Add((s, l1Child, -1, 0, inputSlices[s].Length));
                }
                return true;
            }
        }

        [Fact]
        public async Task ColdFrontier_MidLoopEvictionRace_PreservesAllRowsUnderFallbackAndRetry()
        {
            const int l2Count = 10;
            const long evictedId = 105;
            var client = _stateManager!.GetOrCreateClient($"evict_race_{Guid.NewGuid():N}");
            var rows = Enumerable.Range(0, l2Count * 4).Select(i => ((long)i, $"v_{i}", 1)).ToList();

            // 1. allowFrontierFallback=false retries cleanly after warming the mid-loop evicted node; allowFrontierFallback=true with multi-level OFF returns false.
            var routerRetry = new EvictionRaceMockRouter(l2Count, evictedId);
            await using (var stage = new BEpsilonTreeStage(
                client, _allocator!, new List<int> { 0 }, 2, $"er_retry_{Guid.NewGuid():N}",
                false, false, 1024, 4096, 1_000_000, 1024, TaskScheduler.Default))
            {
                stage.SetKeyRouter(routerRetry); // Multi-level buffering intentionally OFF.
                var batch = CreateIntStringBatch(rows, _allocator!);
                try { stage.AddBatch(batch, rows.Count * 32L); }
                finally { batch.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                try
                {
                    var missingIds = new List<long>();
                    // Even with allowFrontierFallback=true, multi-level OFF must return false and report evictedId.
                    Assert.False(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: true));
                    Assert.Contains(evictedId, missingIds);

                    await stage.WarmKeyRouterNodesAsync(missingIds, CancellationToken.None);
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: false));
                    Assert.NotNull(plan.SpillWork);
                    Assert.Equal(rows.Count, plan.SpillWork!.Sum(w => w.MemRows));
                    Assert.All(plan.SpillWork, w => Assert.Equal(1, w.Target.HeightAboveLeaves));
                }
                finally { stage.DisposePlan(ref plan); }
            }

            // 2. allowFrontierFallback=true with multi-level ON: evicted node stays at height 2 while siblings descend to height 1, conserving 100% of rows.
            var routerFb = new EvictionRaceMockRouter(l2Count, evictedId);
            var upper = new BEpsilonUpperLevelLock();
            await using (var stage = new BEpsilonTreeStage(
                client, _allocator!, new List<int> { 0 }, 2, $"er_fb_{Guid.NewGuid():N}",
                false, false, 1024, 4096, 1_000_000, 1024, TaskScheduler.Default))
            {
                stage.SetKeyRouter(routerFb);
                stage.SetUpperLevelCascadeGuard(upper, routerFb);
                var batch = CreateIntStringBatch(rows, _allocator!);
                try { stage.AddBatch(batch, rows.Count * 32L); }
                finally { batch.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                try
                {
                    var missingIds = new List<long>();
                    Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: true));
                    Assert.False(plan.DirectLeafFallback);
                    Assert.NotNull(plan.SpillWork);
                    Assert.Equal(rows.Count, plan.SpillWork!.Sum(w => w.MemRows));
                    Assert.Single(plan.SpillWork, w => w.Target.HeightAboveLeaves == 2 && w.Target.BucketId == evictedId);
                    Assert.Equal(l2Count - 1, plan.SpillWork.Count(w => w.Target.HeightAboveLeaves == 1));
                }
                finally { stage.DisposePlan(ref plan); }
            }

            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        private sealed class Depth4CascadeMockRouter : IBPlusTreeKeyRouter<ColumnRowReference>, IBPlusTreeUpperLevelGuardHost
        {
            private readonly int _l3Count;
            private readonly int _l2PerL3;
            private readonly HashSet<long> _cached = new() { 1 };

            public int BatchWarmCalls { get; private set; }
            public int LastBatchWarmSize { get; private set; }
            public int L3RouteCallsBeforeFirstBatchWarm { get; private set; }
            public IBPlusTreeUpperLevelGuard? UpperLevelGuard { get; set; }
            public int RoutingDepth => 4;
            public bool SupportsConcurrentRouting => true;

            public Depth4CascadeMockRouter(int l3Count, int l2PerL3, params long[] preCachedIds)
            {
                _l3Count = l3Count;
                _l2PerL3 = l2PerL3;
                foreach (var id in preCachedIds)
                {
                    _cached.Add(id);
                }
            }

            public bool IsRoutingNodeCached(long pageId) => _cached.Contains(pageId < 0 ? 1 : pageId);

            public ValueTask WarmRoutingNodeAsync(long pageId)
            {
                _cached.Add(pageId < 0 ? 1 : pageId);
                return ValueTask.CompletedTask;
            }

            public ValueTask WarmRoutingNodesAsync(ReadOnlyMemory<long> pageIds, CancellationToken cancellationToken = default)
            {
                BatchWarmCalls++;
                LastBatchWarmSize = pageIds.Length;
                var span = pageIds.Span;
                for (int i = 0; i < span.Length; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    _cached.Add(span[i] < 0 ? 1 : span[i]);
                }
                return ValueTask.CompletedTask;
            }

            public ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
                long nodeId,
                ReadOnlyMemory<(ColumnRowReference BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
                List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
                List<long>? orderedChildren = null)
            {
                TryRouteSingleLevelBatchFromCache(nodeId, inputSlices.Span, outputSlices, orderedChildren, out long resolved, out int depth, out int count, out _);
                return ValueTask.FromResult((resolved, depth, count));
            }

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
                outputSlices.Clear();
                orderedChildren?.Clear();
                long id = nodeId < 0 ? 1 : nodeId;
                if (id >= 200 && id < 300 && BatchWarmCalls == 0)
                {
                    L3RouteCallsBeforeFirstBatchWarm++;
                }
                if (!_cached.Contains(id))
                {
                    resolvedNodeId = id;
                    depth = id == 1 ? 4 : (id < 300 ? 3 : 2);
                    childCount = 0;
                    missingPageId = id;
                    return false;
                }
                missingPageId = -1;
                if (id == 1)
                {
                    resolvedNodeId = 1;
                    depth = 4;
                    childCount = _l3Count;
                    for (int c = 0; c < _l3Count; c++) orderedChildren?.Add(200 + c);
                    for (int s = 0; s < inputSlices.Length; s++)
                    {
                        int len = inputSlices[s].Length;
                        int per = Math.Max(1, len / _l3Count);
                        int off = 0;
                        for (int c = 0; c < _l3Count && off < len; c++)
                        {
                            int take = c == _l3Count - 1 ? len - off : Math.Min(per, len - off);
                            outputSlices.Add((s, 200 + c, c == 0 ? -1 : 199 + c, off, take));
                            off += take;
                        }
                    }
                    return true;
                }
                if (id >= 200 && id < 300)
                {
                    int l3Idx = (int)(id - 200);
                    resolvedNodeId = id;
                    depth = 3;
                    childCount = _l2PerL3;
                    long firstL2 = 300 + l3Idx * _l2PerL3;
                    for (int c = 0; c < _l2PerL3; c++) orderedChildren?.Add(firstL2 + c);
                    for (int s = 0; s < inputSlices.Length; s++)
                    {
                        int len = inputSlices[s].Length;
                        int per = Math.Max(1, len / _l2PerL3);
                        int off = 0;
                        for (int c = 0; c < _l2PerL3 && off < len; c++)
                        {
                            int take = c == _l2PerL3 - 1 ? len - off : Math.Min(per, len - off);
                            outputSlices.Add((s, firstL2 + c, c == 0 ? -1 : firstL2 + c - 1, off, take));
                            off += take;
                        }
                    }
                    return true;
                }
                resolvedNodeId = id;
                depth = 2;
                long l1Child = 10_000 + id;
                orderedChildren?.Add(l1Child);
                childCount = 1;
                for (int s = 0; s < inputSlices.Length; s++)
                {
                    outputSlices.Add((s, l1Child, -1, 0, inputSlices[s].Length));
                }
                return true;
            }
        }

        [Fact]
        public async Task CascadeBucketDownOneLevelAsync_Depth4ColdFrontier_PreScansAndBatchWarmsPerLevel()
        {
            const int l3Count = 4;
            const int l2PerL3 = 2;
            var client = _stateManager!.GetOrCreateClient($"cascade_d4_{Guid.NewGuid():N}");
            using var opStreamMem = new StreamMemoryManager($"cascade_d4_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("cascade_d4", "op_merge", _meter!, opStreamMem);
            var router = new Depth4CascadeMockRouter(l3Count, l2PerL3);
            var upper = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                client, _allocator!, new List<int> { 0 }, 2, $"cd4_{Guid.NewGuid():N}",
                false, false, 1024, 4096, 1_000_000, 1024, TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upper, router);
                stage.SetMultiLevelBufferingForTests(true);

                var rows = Enumerable.Range(0, 64).Select(i => ((long)i, $"v_{i}", 1)).ToList();
                var batch = CreateIntStringBatch(rows, opAlloc);
                try { stage.AddBatch(batch, rows.Count * 32L); }
                finally { batch.Return(); }

                // Route root to height-3 buckets (L3 nodes 200..203 stay cold) and spill as watermark.
                var plan = stage.DetachLiveBatchesToPlan();
                var missingIds = new List<long>();
                Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: false));
                Assert.Equal(l3Count, plan.SpillWork!.Count);
                Assert.All(plan.SpillWork, w => Assert.Equal(3, w.Target.HeightAboveLeaves));
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);

                // Drain cascades height 3 -> height 2 -> height 1 -> leaves; the cascade pre-scan must batch-warm cold L3/L2 nodes.
                var chunkChannel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = Task.Run(() => stage.RunContinuousElevatorProducerAsync(chunkChannel.Writer, opAlloc, CancellationToken.None));
                var actual = new Dictionary<(long, string), long>();
                var dv = new DataValueContainer();
                await foreach (var item in chunkChannel.Reader.ReadAllAsync())
                {
                    if (item.Chunk == null)
                    {
                        if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                        continue;
                    }
                    try
                    {
                        for (int r = 0; r < item.Chunk.Count; r++)
                        {
                            item.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                            long k = dv.AsLong;
                            item.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                            string v = dv.AsString.ToString();
                            actual[(k, v)] = (actual.TryGetValue((k, v), out long cur) ? cur : 0) + item.Chunk.Weights[r];
                        }
                    }
                    finally { item.Chunk.Return(); }
                }
                await producer;

                Assert.True(router.BatchWarmCalls >= 1, "Expected cascade pre-scan to batch-warm cold internal nodes.");
                Assert.Equal(0, router.L3RouteCallsBeforeFirstBatchWarm);
                Assert.Equal(rows.Count, actual.Count);
                foreach (var (k, v, w) in rows)
                {
                    Assert.Equal(w, actual[(k, v)]);
                }
            }
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task CascadeBucketDownOneLevelAsync_PartiallyWarmLevel_PreScanWarmsBeforeRoutingCachedGroups()
        {
            const int l3Count = 4;
            const int l2PerL3 = 2;
            var client = _stateManager!.GetOrCreateClient($"cascade_d4_warm_{Guid.NewGuid():N}");
            using var opStreamMem = new StreamMemoryManager($"cascade_d4_warm_op_{Guid.NewGuid():N}");
            var opAlloc = new OperatorMemoryManager("cascade_d4_warm", "op_merge", _meter!, opStreamMem);
            // L3 node 200 is resident and 201..203 are cold, so only the pre-scan can avoid routing 200 before the warm.
            var router = new Depth4CascadeMockRouter(l3Count, l2PerL3, 200);
            var upper = new BEpsilonUpperLevelLock();

            await using (var stage = new BEpsilonTreeStage(
                client, _allocator!, new List<int> { 0 }, 2, $"cd4w_{Guid.NewGuid():N}",
                false, false, 1024, 4096, 1_000_000, 1024, TaskScheduler.Default))
            {
                stage.SetKeyRouter(router);
                stage.SetUpperLevelCascadeGuard(upper, router);
                stage.SetMultiLevelBufferingForTests(true);

                var rows = Enumerable.Range(0, 64).Select(i => ((long)i, $"v_{i}", 1)).ToList();
                var batch = CreateIntStringBatch(rows, opAlloc);
                try { stage.AddBatch(batch, rows.Count * 32L); }
                finally { batch.Return(); }

                var plan = stage.DetachLiveBatchesToPlan();
                var missingIds = new List<long>();
                Assert.True(stage.TryRoutePlanFromCache(ref plan, CancellationToken.None, missingIds, allowFrontierFallback: false));
                Assert.Equal(l3Count, plan.SpillWork!.Count);
                await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);

                var chunkChannel = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var producer = Task.Run(() => stage.RunContinuousElevatorProducerAsync(chunkChannel.Writer, opAlloc, CancellationToken.None));
                var actual = new Dictionary<(long, string), long>();
                var dv = new DataValueContainer();
                await foreach (var item in chunkChannel.Reader.ReadAllAsync())
                {
                    if (item.Chunk == null)
                    {
                        if (item.ReleaseBytes > 0) stage.ReleaseInFlightBytes(item.ReleaseBytes);
                        continue;
                    }
                    try
                    {
                        for (int r = 0; r < item.Chunk.Count; r++)
                        {
                            item.Chunk.EventBatchData.Columns[0].GetValueAt(r, dv, default);
                            long k = dv.AsLong;
                            item.Chunk.EventBatchData.Columns[1].GetValueAt(r, dv, default);
                            string v = dv.AsString.ToString();
                            actual[(k, v)] = (actual.TryGetValue((k, v), out long cur) ? cur : 0) + item.Chunk.Weights[r];
                        }
                    }
                    finally { item.Chunk.Return(); }
                }
                await producer;

                Assert.True(router.BatchWarmCalls >= 1);
                Assert.Equal(0, router.L3RouteCallsBeforeFirstBatchWarm);
                Assert.Equal(rows.Count, actual.Count);
                foreach (var (k, v, w) in rows)
                {
                    Assert.Equal(w, actual[(k, v)]);
                }
            }
            Assert.Equal(0L, opStreamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task MultiJoinSecondaryStage_ColdRootEvictedByFrontierWarm_KeepsInternalFrontier()
        {
            const int l2Count = 25;
            var client = _stateManager!.GetOrCreateClient($"mj_cold_root_{Guid.NewGuid():N}");
            var writer = await MultiJoinInputState.CreateWriter(client, $"mj_sec_{Guid.NewGuid():N}", new List<int> { 0 }, 2, _allocator!, ephemeral: false);
            var dummyCols = new IColumn[] { Column.Create(_allocator!), Column.Create(_allocator!) };
            var writeBatch = new EventBatchData(dummyCols);
            var secIndex = new MultiJoinSecondaryIndex
            {
                Layout = new[] { 0, 1 },
                Writer = writer,
                AllColumns = new List<int> { 0, 1 },
                WriteColumns = dummyCols,
                WriteBatch = writeBatch
            };

            try
            {
                await using var beps = new BEpsilonTreeStage(
                    client, _allocator!, new List<int> { 0 }, 2, $"mj_beps_{Guid.NewGuid():N}",
                    false, false, 1024, 4096, 1_000_000, 1024, TaskScheduler.Default);
                await using var secStage = new MultiJoinSecondaryStage(0, 0, secIndex, keyLength: 1, client, _allocator!, TaskScheduler.Default);
                var router = new FrontierCacheMockRouter(l2Count, cacheCapacity: 8, pinRoot: false);
                var upperLock = new BEpsilonUpperLevelLock();

                beps.SetKeyRouter(router);
                beps.SetUpperLevelCascadeGuard(upperLock, router);

                typeof(MultiJoinSecondaryStage).GetField("_upperLock", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.SetValue(secStage, upperLock);
                typeof(MultiJoinSecondaryStage).GetField("_upperHost", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.SetValue(secStage, router);

                var rows = Enumerable.Range(0, l2Count * 4).Select(i => ((long)i, $"v_{i}", 1)).ToList();
                var batch = CreateIntStringBatch(rows, _allocator!);
                try { beps.AddBatch(batch, rows.Count * 32L); }
                finally { batch.Return(); }

                // Park _drainTask so FlushLiveRawToBucketsAsync does not spawn a background drain worker during the test.
                var drainTaskField = typeof(MultiJoinSecondaryStage).GetField("_drainTask", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                drainTaskField.SetValue(secStage, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task);
                try
                {
                    var flushMethod = typeof(MultiJoinSecondaryStage).GetMethod("FlushLiveRawToBucketsAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
                    await (Task)flushMethod.Invoke(secStage, new object[] { beps, false, CancellationToken.None })!;

                    Assert.Equal(1, router.BatchWarmCalls);
                    Assert.Equal(l2Count, beps.BucketCount);
                }
                finally
                {
                    drainTaskField.SetValue(secStage, null);
                }
            }
            finally
            {
                writeBatch.Dispose();
                await writer.Tree.Clear();
            }
        }

        [Fact]
        public void IdleL1Sweep_ScalesMinIdleBytesToHalfBucketThresholdInProduction_AndPreservesQuarterInSmallTests()
        {
            // 1. Production-scale (>= 1 MiB): a 32 MiB bucket must NOT idle-drain at 15 MiB and MUST drain at 16 MiB (thresh / 2).
            const long l1Flush = 16L * 1024 * 1024;
            const long maxGroupFlush = 48L * 1024 * 1024;
            var prodBuckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: l1Flush,
                globalMaxBufferedBytes: 512L * 1024 * 1024,
                bufferPageTargetBytes: 240 * 1024,
                trackKeyBounds: false,
                maxGroupFlushBytes: maxGroupFlush)
            {
                FreshIdleWindowTicks = 0
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, _allocator!);
            try
            {
                // Attach 2 children into one L1 group (groupSize = 2 -> FlushThresholdBytes = 2 * 16 MiB = 32 MiB).
                using (var inc = WrapIncoming(batch, 128))
                {
                    var order = new List<long>();
                    prodBuckets.AttachRoutedToL1Buckets(
                        new List<BEpsilonMemSlice> { new(inc, 0, 2) },
                        new List<(int, long, long, int, int)> { (0, 100, -1, 0, 1), (0, 200, 100, 1, 1) },
                        new List<long> { 100, 200 },
                        parentId: 1,
                        groupSize: 2,
                        order);
                    var spill = new List<BEpsilonSpillWorkItem>();
                    prodBuckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                    Assert.Single(spill);
                    prodBuckets.CommitSpilledPages(
                        spill,
                        new[] { new List<BEpsilonBufferPageRef> { new(1001, 0, byteSize: 15L * 1024 * 1024, rowCount: 10_000) } },
                        new long[1],
                        actualBytesPerWork: new[] { 15L * 1024 * 1024 },
                        isFinalWatermarkFlush: false);
                }

                // 15 MiB < 32 MiB / 2 (16 MiB) -> idle sweep must wait for more coalescing (would have drained under old 1 MiB cap or thresh/4 = 8 MiB).
                Assert.Null(prodBuckets.TryTakeNextBucketImmediate());

                // Add 1 MiB more (total 16 MiB == thresh / 2) -> idle sweep now takes the bucket.
                using (var inc2 = WrapIncoming(batch, 1L * 1024 * 1024))
                {
                    var order2 = new List<long>();
                    prodBuckets.AttachRoutedToL1Buckets(
                        new List<BEpsilonMemSlice> { new(inc2, 0, 1) },
                        new List<(int, long, long, int, int)> { (0, 100, -1, 0, 1) },
                        new List<long> { 100, 200 },
                        parentId: 1,
                        groupSize: 2,
                        order2);
                    var spill2 = new List<BEpsilonSpillWorkItem>();
                    prodBuckets.RefreshOrderAndDetachSpillWork(order2, spill2, out _);
                    prodBuckets.CommitSpilledPages(
                        spill2,
                        new[] { new List<BEpsilonBufferPageRef> { new(1002, 0, byteSize: 1L * 1024 * 1024, rowCount: 1_000) } },
                        new long[1],
                        actualBytesPerWork: new[] { 1L * 1024 * 1024 },
                        isFinalWatermarkFlush: false);
                }

                var stolen = prodBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(stolen);
                Assert.Equal(2, stolen!.Pages.Count);
                prodBuckets.ReleaseInFlightBytes(stolen.ByteSize);

                // 2. Small test-scale (< 1 MiB): keeps l1FlushBytes / 4 floor (256 B for 1024 B).
                var smallBuckets = new BEpsilonSiblingBuckets(
                    l1FlushBytes: 1024,
                    globalMaxBufferedBytes: 64 * 1024,
                    bufferPageTargetBytes: 1024);
                using (var incSmall = WrapIncoming(batch, 256))
                {
                    var orderSmall = new List<long>();
                    smallBuckets.AttachRoutedToL1Buckets(
                        new List<BEpsilonMemSlice> { new(incSmall, 0, 1) },
                        new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1) },
                        new List<long> { 10 },
                        parentId: 1,
                        groupSize: 1,
                        orderSmall);
                    var spillSmall = new List<BEpsilonSpillWorkItem>();
                    smallBuckets.RefreshOrderAndDetachSpillWork(orderSmall, spillSmall, out _);
                    smallBuckets.CommitSpilledPages(
                        spillSmall,
                        new[] { new List<BEpsilonBufferPageRef> { new(2001, 0, byteSize: 256, rowCount: 2) } },
                        new long[1],
                        actualBytesPerWork: new[] { 256L },
                        isFinalWatermarkFlush: false);
                }
                var smallStolen = smallBuckets.TryTakeNextBucketImmediate();
                Assert.NotNull(smallStolen);
                smallBuckets.ReleaseInFlightBytes(smallStolen!.ByteSize);
            }
            finally
            {
                batch.Return();
            }
        }

        [Fact]
        public async Task AdaptiveEmitChunkRows_ScalesUpForNarrowRowsAndDownForWideRows()
        {
            var client = _stateManager!.GetOrCreateClient($"adaptive_emit_test_{Guid.NewGuid():N}");
            await using var adaptive = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "adapt",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 16 * 1024,
                l1FlushBytes: 64 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 64 * 1024,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 4096,
                emitChunkTargetBytes: 512 * 1024);

            // Narrow 12-byte secondary rows scale up to the 32,768-row cap (~384-512 KiB).
            Assert.Equal(32768, adaptive.ComputeEffectiveEmitChunkRows(byteSize: 12L * 100_000, rowCount: 100_000));
            // 20-24 B/row round down to 16,384 (power of two, avoiding stepped LOH reallocations in BPlusTreeBulkInserter).
            Assert.Equal(16384, adaptive.ComputeEffectiveEmitChunkRows(byteSize: 20L * 100_000, rowCount: 100_000));
            Assert.Equal(16384, adaptive.ComputeEffectiveEmitChunkRows(byteSize: 24L * 100_000, rowCount: 100_000));
            // Medium 64-byte rows target ~8,192 rows (~512 KiB).
            Assert.Equal(8192, adaptive.ComputeEffectiveEmitChunkRows(byteSize: 64L * 100_000, rowCount: 100_000));
            // Wide 512-byte rows scale down to 1,024 rows (~512 KiB) so RAM stays bounded.
            Assert.Equal(1024, adaptive.ComputeEffectiveEmitChunkRows(byteSize: 512L * 100_000, rowCount: 100_000));
            // Ultra-wide 8 KiB rows clamp at the 256-row floor.
            Assert.Equal(256, adaptive.ComputeEffectiveEmitChunkRows(byteSize: 8192L * 10_000, rowCount: 10_000));
            // Zero/invalid inputs fall back to _emitChunkRows.
            Assert.Equal(4096, adaptive.ComputeEffectiveEmitChunkRows(byteSize: 0, rowCount: 100));
            Assert.Equal(4096, adaptive.ComputeEffectiveEmitChunkRows(byteSize: 100, rowCount: 0));

            // Disabled (default = 0) preserves exact emitChunkRows regardless of row width.
            await using var fixedStage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "fixed",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 16 * 1024,
                l1FlushBytes: 64 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 64 * 1024,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 4096);
            Assert.Equal(4096, fixedStage.ComputeEffectiveEmitChunkRows(byteSize: 12L * 100_000, rowCount: 100_000));
            Assert.Equal(4096, fixedStage.ComputeEffectiveEmitChunkRows(byteSize: 8192L * 10_000, rowCount: 10_000));

            // Small explicit emitChunkRows (< 256) respects minRows = Math.Min(_emitChunkRows, 256).
            await using var smallMinStage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "smallmin",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 16 * 1024,
                l1FlushBytes: 64 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: 64 * 1024,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 64,
                emitChunkTargetBytes: 512 * 1024);
            Assert.Equal(64, smallMinStage.ComputeEffectiveEmitChunkRows(byteSize: 16_384L * 1000, rowCount: 1000));
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(false, true)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public async Task AdaptiveEmitChunkRows_AllFourEmissionPaths_ScaleNarrowRowsAndRespectByteCap(bool useContinuousProducer, bool forceStreamingRuns)
        {
            var client = _stateManager!.GetOrCreateClient($"adaptive_emit_paths_{useContinuousProducer}_{forceStreamingRuns}_{Guid.NewGuid():N}");
            int pageTargetBytes = forceStreamingRuns ? 16 * 1024 : 64 * 1024;
            await using var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: $"ep_{useContinuousProducer}_{forceStreamingRuns}",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 16 * 1024,
                l1FlushBytes: 64 * 1024,
                globalMaxBufferedBytes: 16 * 1024 * 1024,
                bufferPageTargetBytes: pageTargetBytes,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 4096,
                emitChunkTargetBytes: 512 * 1024);

            // 16 KiB pages with 45k narrow rows spill > 32 pages as 1 multi-page run (Run-Aware Streaming); 64 KiB pages with 10k rows stay DirectPages.
            int narrowRowCount = forceStreamingRuns ? 45_000 : 10_000;
            var narrowRows = Enumerable.Range(0, narrowRowCount).Select(i => ((long)i, "x", 1)).ToList();
            var narrowBatch = CreateIntStringBatch(narrowRows, _allocator!);
            try
            {
                stage.AddBatch(narrowBatch, narrowBatch.EventBatchData.GetByteSize() + narrowRowCount * sizeof(int));
            }
            finally
            {
                narrowBatch.Return();
            }
            var plan = stage.DetachLiveBatchesToPlan();
            plan.DirectLeafFallback = true;
            await stage.SpillAndCommitPlanAsync(plan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);

            var emittedChunkSizes = new List<int>();
            long emittedWeightSum = 0;
            if (useContinuousProducer)
            {
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, _allocator!, CancellationToken.None);
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null)
                    {
                        emittedChunkSizes.Add(item.Chunk.Count);
                        for (int r = 0; r < item.Chunk.Count; r++) emittedWeightSum += item.Chunk.Weights[r];
                        item.Chunk.Return();
                    }
                    if (item.ReleaseBytes > 0)
                    {
                        stage.ReleaseInFlightBytes(item.ReleaseBytes);
                    }
                }
                await prod;
            }
            else
            {
                var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage)
                    .GetField("_buckets", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .GetValue(stage)!;
                while (buckets.TryTakeNextBucketImmediate() is { } workItem)
                {
                    await stage.DrainWorkItemDirectAsync(workItem, (chunk, _) =>
                    {
                        emittedChunkSizes.Add(chunk.Count);
                        for (int r = 0; r < chunk.Count; r++) emittedWeightSum += chunk.Weights[r];
                        return Task.CompletedTask;
                    }, _allocator!, CancellationToken.None);
                }
            }

            Assert.Equal(narrowRowCount, emittedChunkSizes.Sum());
            Assert.Equal(narrowRowCount, emittedWeightSum);
            Assert.Equal(0L, stage.InFlightBytes);
            if (forceStreamingRuns)
            {
                Assert.Equal(1, stage.RunAwareStreamingMergeCountForTests);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
            }
            else
            {
                Assert.Equal(0, stage.RunAwareStreamingMergeCountForTests);
                Assert.Equal(0, stage.Pass1CompactionCountForTests);
            }
            Assert.True(emittedChunkSizes.Max() > 4096, $"Expected narrow-row adaptive emit chunk > 4096 rows, observed [{string.Join(", ", emittedChunkSizes)}].");
            if (!forceStreamingRuns)
            {
                Assert.Single(emittedChunkSizes);
            }

            // Wide-row hard byte-cap check: 32 KiB cap sits well below the streaming retired-page limit so all 4 paths enforce emitMaxBytes.
            stage.ResetForNextWatermark();
            stage.EmitChunkMaxBytesOverrideForTests = 32 * 1024;
            int streamingBeforeWide = stage.RunAwareStreamingMergeCountForTests;
            const int wideRowCount = 512;
            var wideVal = new string('W', 1024);
            var wideRows = Enumerable.Range(0, wideRowCount).Select(i => ((long)i, wideVal, 1)).ToList();
            var wideBatch = CreateIntStringBatch(wideRows, _allocator!);
            try
            {
                stage.AddBatch(wideBatch, wideBatch.EventBatchData.GetByteSize() + wideRowCount * sizeof(int));
            }
            finally
            {
                wideBatch.Return();
            }
            var widePlan = stage.DetachLiveBatchesToPlan();
            widePlan.DirectLeafFallback = true;
            await stage.SpillAndCommitPlanAsync(widePlan, isFinalWatermarkFlush: true, _allocator!, CancellationToken.None);

            var wideChunkSizes = new List<int>();
            long maxWideChunkBytes = 0;
            if (useContinuousProducer)
            {
                var ch = BEpsilonTreeStage.CreateContinuousChunkChannel();
                var prod = stage.RunContinuousElevatorProducerAsync(ch.Writer, _allocator!, CancellationToken.None);
                await foreach (var item in ch.Reader.ReadAllAsync())
                {
                    if (item.Chunk != null)
                    {
                        wideChunkSizes.Add(item.Chunk.Count);
                        maxWideChunkBytes = Math.Max(maxWideChunkBytes, item.Chunk.EventBatchData.GetByteSize());
                        item.Chunk.Return();
                    }
                    if (item.ReleaseBytes > 0)
                    {
                        stage.ReleaseInFlightBytes(item.ReleaseBytes);
                    }
                }
                await prod;
            }
            else
            {
                var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage)
                    .GetField("_buckets", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                    .GetValue(stage)!;
                while (buckets.TryTakeNextBucketImmediate() is { } workItem)
                {
                    await stage.DrainWorkItemDirectAsync(workItem, (chunk, _) =>
                    {
                        wideChunkSizes.Add(chunk.Count);
                        maxWideChunkBytes = Math.Max(maxWideChunkBytes, chunk.EventBatchData.GetByteSize());
                        return Task.CompletedTask;
                    }, _allocator!, CancellationToken.None);
                }
            }

            Assert.Equal(wideRowCount, wideChunkSizes.Sum());
            Assert.Equal(0L, stage.InFlightBytes);
            Assert.Equal(forceStreamingRuns ? streamingBeforeWide + 1 : streamingBeforeWide, stage.RunAwareStreamingMergeCountForTests);
            Assert.Equal(0, stage.Pass1CompactionCountForTests);
            Assert.True(wideChunkSizes.Count >= 8, $"Expected 32 KiB hard byte cap to split ~512 KiB of wide rows into >= 8 chunks, got {wideChunkSizes.Count}.");
            Assert.True(maxWideChunkBytes <= 64 * 1024, $"Expected emitted chunk bytes bounded near 32 KiB cap, got {maxWideChunkBytes} B.");
        }

        [Fact]
        public async Task IdleL1Sweep_MultiLevelSecondaryScale_DoesNotBypassHalfThresholdOnSmallL2AndSubThresholdL1()
        {
            const long rootFlush = 16L * 1024 * 1024;
            const long l1Flush = 48L * 1024 * 1024;
            const long maxGroupFlush = 96L * 1024 * 1024;
            const long maxBuffered = 1024L * 1024 * 1024;
            const int pageTarget = 240 * 1024;

            var client = _stateManager!.GetOrCreateClient($"ml_sec_idle_test_{Guid.NewGuid():N}");
            await using var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "mlsec",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: rootFlush,
                l1FlushBytes: l1Flush,
                globalMaxBufferedBytes: maxBuffered,
                bufferPageTargetBytes: pageTarget,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 4096,
                maxGroupFlushBytes: maxGroupFlush,
                emitChunkTargetBytes: 512 * 1024);

            var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage)
                .GetField("_buckets", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .GetValue(stage)!;
            buckets.FreshIdleWindowTicks = 0;

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, _allocator!);
            try
            {
                // Stage 16 grouped L1 buckets (96 MiB flush, 48 MiB min idle) at 6 MiB each (totalL1Disk = 96 MiB = 9.4% cap).
                for (int g = 0; g < 16; g++)
                {
                    long c0 = 1000L + g * 2;
                    long c1 = c0 + 1;
                    using var inc = WrapIncoming(batch, 128);
                    var order = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        new List<BEpsilonMemSlice> { new(inc, 0, 2) },
                        new List<(int, long, long, int, int)> { (0, c0, -1, 0, 1), (0, c1, c0, 1, 1) },
                        new List<long> { c0, c1 },
                        parentId: 100 + g,
                        groupSize: 2,
                        order);
                    var spill = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                    buckets.CommitSpilledPages(
                        spill,
                        new[] { new List<BEpsilonBufferPageRef> { new(2000 + g, 0, byteSize: 6L * 1024 * 1024, rowCount: 1000) } },
                        new long[1],
                        actualBytesPerWork: new[] { 6L * 1024 * 1024 },
                        isFinalWatermarkFlush: false);
                }

                // Stage 1 L2 internal bucket holding 12 MiB (total buffered = 108 MiB = 10.5% of 1 GiB cap).
                using (var incL2 = WrapIncoming(batch, 12L * 1024 * 1024))
                {
                    var touched = new List<BEpsilonBucket>();
                    var touchedSet = new HashSet<long>();
                    buckets.AttachRoutedInternalSlices(
                        new List<BEpsilonMemSlice> { new(incL2, 0, 2) },
                        new List<(int, long, long, int, int)> { (0, 500, -1, 0, 2) },
                        parentId: 1,
                        childHeight: 2,
                        touched,
                        touchedSet);
                    var spillL2 = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spillL2, out _);
                    buckets.CommitSpilledPages(
                        spillL2,
                        new[] { new List<BEpsilonBufferPageRef> { new(5000, 0, byteSize: 12L * 1024 * 1024, rowCount: 2000) } },
                        new long[1],
                        actualBytesPerWork: new[] { 12L * 1024 * 1024 },
                        isFinalWatermarkFlush: false);
                }

                // Neither 12 MiB L2 (< 24 MiB MinIdleInternalBytes) nor 6 MiB L1 (< 48 MiB GetMinIdleL1Bytes) may be stolen at 10.5% cap.
                var stolen = buckets.TryTakeNextBucketImmediate();
                if (stolen != null)
                {
                    buckets.ReleaseInFlightBytes(stolen.ByteSize, stolen);
                }
                Assert.Null(stolen);
                Assert.True(
                    buckets.InternalFlushBytes >= maxGroupFlush,
                    $"Expected InternalFlushBytes >= maxGroupFlushBytes ({maxGroupFlush / (1024 * 1024)} MiB), got {buckets.InternalFlushBytes / (1024 * 1024)} MiB.");

                // Growing L2 to 24 MiB (== MinIdleInternalBytes) must cascade L2 rather than draining a 6 MiB L1 bucket (< 512 MiB floor).
                using (var incL2b = WrapIncoming(batch, 12L * 1024 * 1024))
                {
                    var touched = new List<BEpsilonBucket>();
                    var touchedSet = new HashSet<long>();
                    buckets.AttachRoutedInternalSlices(
                        new List<BEpsilonMemSlice> { new(incL2b, 0, 2) },
                        new List<(int, long, long, int, int)> { (0, 500, -1, 0, 2) },
                        parentId: 1,
                        childHeight: 2,
                        touched,
                        touchedSet);
                    var spillL2b = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(new List<long>(), spillL2b, out _);
                    buckets.CommitSpilledPages(
                        spillL2b,
                        new[] { new List<BEpsilonBufferPageRef> { new(5001, 0, byteSize: 12L * 1024 * 1024, rowCount: 2000) } },
                        new long[1],
                        actualBytesPerWork: new[] { 12L * 1024 * 1024 },
                        isFinalWatermarkFlush: false);
                }
                var stolenL2 = buckets.TryTakeNextBucketImmediate();
                Assert.NotNull(stolenL2);
                Assert.Equal(2, stolenL2!.HeightAboveLeaves);
                buckets.ReleaseInFlightBytes(stolenL2.ByteSize, stolenL2);
            }
            finally
            {
                batch.Return();
            }
        }

        [Fact]
        public async Task SmallThresholdRootFlush_DoesNotInflateInternalFlushBytesToProductionMaxGroupFlush()
        {
            var client = _stateManager!.GetOrCreateClient($"small_root_internal_{Guid.NewGuid():N}");
            await using var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "small_root",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 64 * 1024,
                l1FlushBytes: 16L * 1024 * 1024,
                globalMaxBufferedBytes: 1024 * 1024,
                bufferPageTargetBytes: 16 * 1024,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 4096,
                maxGroupFlushBytes: 48L * 1024 * 1024);

            var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage)
                .GetField("_buckets", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .GetValue(stage)!;

            Assert.True(
                buckets.InternalFlushBytes <= 8L * 64 * 1024,
                $"Expected small-threshold InternalFlushBytes <= 512 KiB, got {buckets.InternalFlushBytes} B.");
        }

        [Fact]
        public async Task IntermediateRootFlush_DoesNotInvertInternalFlushBelowMaxGroupFlush()
        {
            var client = _stateManager!.GetOrCreateClient($"mid_root_internal_{Guid.NewGuid():N}");
            await using var stage = new BEpsilonTreeStage(
                client,
                _allocator!,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "mid_root",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 2L * 1024 * 1024,
                l1FlushBytes: 48L * 1024 * 1024,
                globalMaxBufferedBytes: 512L * 1024 * 1024,
                bufferPageTargetBytes: 240 * 1024,
                scheduler: TaskScheduler.Default,
                emitChunkRows: 4096,
                maxGroupFlushBytes: 96L * 1024 * 1024);

            var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage)
                .GetField("_buckets", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .GetValue(stage)!;
            long actualMaxGroupFlush = (long)typeof(BEpsilonSiblingBuckets)
                .GetField("_maxGroupFlushBytes", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
                .GetValue(buckets)!;

            Assert.True(
                buckets.InternalFlushBytes >= actualMaxGroupFlush,
                $"Expected InternalFlushBytes ({buckets.InternalFlushBytes} B) >= _maxGroupFlushBytes ({actualMaxGroupFlush} B).");
        }

        [Fact]
        public void SiblingBuckets_DrainIdleSubThreshold_EnabledDrainsSubThresholdL1AndL2OldestFirstWhilePreservingFullBucketPriority()
        {
            long clock = 1000;
            // Production-scale thresholds: l1Flush=16 MiB (normal idle floor = 8 MiB), internalFlush=48 MiB (normal idle floor = 12 MiB).
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 16L * 1024 * 1024,
                globalMaxBufferedBytes: 512L * 1024 * 1024,
                bufferPageTargetBytes: 240 * 1024,
                maxGroupFlushBytes: 48L * 1024 * 1024,
                internalFlushBytes: 48L * 1024 * 1024)
            {
                TimestampProviderForTests = () => clock
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1), (3L, "c", 1), (4L, "d", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 4000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 4) };

                // Bucket 10 (L1): 2 MiB (< 8 MiB normal idle floor), touched at t=1000 (oldest).
                // Bucket 11 (L1): 3 MiB (< 8 MiB normal idle floor), touched at t=2000 (newer).
                // Bucket 12 (L1): 16 MiB (full >= l1Flush), touched at t=3000 (newest).
                // Bucket 200 (L2): 4 MiB (< 12 MiB normal internal idle floor), touched at t=500.
                void CommitL1(long childId, int sliceOffset, long diskBytes, long ts)
                {
                    clock = ts;
                    var order = new List<long>();
                    buckets.AttachRoutedToL1Buckets(
                        slices,
                        new List<(int, long, long, int, int)> { (0, childId, -1, sliceOffset, 1) },
                        new List<long> { 10, 11, 12 },
                        parentId: 200,
                        groupSize: 1,
                        order);
                    var spill = new List<BEpsilonSpillWorkItem>();
                    buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                    buckets.CommitSpilledPages(
                        spill,
                        new[] { new List<BEpsilonBufferPageRef> { new(childId * 10, 0, byteSize: diskBytes, rowCount: 100) } },
                        new long[1],
                        new[] { diskBytes },
                        isFinalWatermarkFlush: false);
                }

                CommitL1(10, 0, 2L * 1024 * 1024, 1000);
                CommitL1(11, 1, 3L * 1024 * 1024, 2000);
                CommitL1(12, 2, 16L * 1024 * 1024, 3000);

                clock = 500;
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 200, -1, 3, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);
                var l2Spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(new List<long>(), l2Spill, out _);
                buckets.CommitSpilledPages(
                    l2Spill,
                    new[] { new List<BEpsilonBufferPageRef> { new(2000, 0, byteSize: 4L * 1024 * 1024, rowCount: 100) } },
                    new long[1],
                    new[] { 4L * 1024 * 1024 },
                    isFinalWatermarkFlush: false);

                // Pick 1: Full L1 bucket 12 (16 MiB) STILL drains first via Step 3.
                var p1 = buckets.TryTakeNextBucketForLookaheadOuterNullable();
                Assert.NotNull(p1);
                Assert.Equal(16L * 1024 * 1024, p1!.ByteSize);
                buckets.ReleaseInFlightBytes(p1.ByteSize, p1);

                // Pick 2: Outer nullable drains oldest sub-threshold L1 bucket 10 (2 MiB, t=1000) instead of parking.
                var p2 = buckets.TryTakeNextBucketForLookaheadOuterNullable();
                Assert.NotNull(p2);
                Assert.Equal(2L * 1024 * 1024, p2!.ByteSize);
                buckets.ReleaseInFlightBytes(p2.ByteSize, p2);

                // Pick 3: Outer nullable drains remaining sub-threshold L1 bucket 11 (3 MiB, t=2000).
                var p3 = buckets.TryTakeNextBucketForLookaheadOuterNullable();
                Assert.NotNull(p3);
                Assert.Equal(3L * 1024 * 1024, p3!.ByteSize);
                buckets.ReleaseInFlightBytes(p3.ByteSize, p3);

                // Pick 4: Outer nullable drains sub-threshold L2 bucket 200 (4 MiB < 12 MiB) instead of parking.
                var p4 = buckets.TryTakeNextBucketForLookaheadOuterNullable();
                Assert.NotNull(p4);
                Assert.Equal(2, p4!.HeightAboveLeaves);
                Assert.Equal(4L * 1024 * 1024, p4.ByteSize);
                buckets.ReleaseInFlightBytes(p4.ByteSize, p4);

                Assert.Equal(0L, buckets.TotalBufferedBytes);
                Assert.Null(buckets.TryTakeNextBucketForLookaheadOuterNullable());
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public void SiblingBuckets_BaselineTake_ParksSubThresholdL1AndL2Buckets()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 16L * 1024 * 1024,
                globalMaxBufferedBytes: 512L * 1024 * 1024,
                bufferPageTargetBytes: 240 * 1024,
                maxGroupFlushBytes: 48L * 1024 * 1024,
                internalFlushBytes: 48L * 1024 * 1024)
            {
                FreshIdleWindowTicks = 0
            };

            var batch = CreateIntStringBatch(new[] { (1L, "a", 1), (2L, "b", 1) }, _allocator!);
            try
            {
                using var inc = WrapIncoming(batch, 2000);
                var slices = new List<BEpsilonMemSlice> { new(inc, 0, 2) };

                // Sub-threshold L1 (4 MiB < 8 MiB) + sub-threshold L2 (4 MiB < 12 MiB) must stay parked on baseline take.
                var order = new List<long>();
                buckets.AttachRoutedToL1Buckets(slices, new List<(int, long, long, int, int)> { (0, 10, -1, 0, 1) }, new List<long> { 10 }, parentId: 200, groupSize: 1, order);
                var touched = new List<BEpsilonBucket>();
                var touchedSet = new HashSet<long>();
                buckets.AttachRoutedInternalSlices(slices, new List<(int, long, long, int, int)> { (0, 200, -1, 1, 1) }, parentId: 1, childHeight: 2, touched, touchedSet);

                var spill = new List<BEpsilonSpillWorkItem>();
                buckets.RefreshOrderAndDetachSpillWork(order, spill, out _);
                var pages = new List<BEpsilonBufferPageRef>[spill.Count];
                var bytes = new long[spill.Count];
                for (int i = 0; i < spill.Count; i++)
                {
                    pages[i] = new List<BEpsilonBufferPageRef> { new(100 + i, 0, byteSize: 4L * 1024 * 1024, rowCount: 100) };
                    bytes[i] = 4L * 1024 * 1024;
                }
                buckets.CommitSpilledPages(spill, pages, new long[spill.Count], bytes, isFinalWatermarkFlush: false);

                Assert.Null(buckets.TryTakeNextBucketImmediate());
                Assert.Equal(8L * 1024 * 1024, buckets.TotalBufferedBytes);
            }
            finally
            {
                batch.Return();
            }
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }

        [Fact]
        public async Task SiblingBuckets_OuterTakeParkingState_ClearsOnSignalCancelAndCallbackFailure()
        {
            var buckets = new BEpsilonSiblingBuckets(
                l1FlushBytes: 16L * 1024 * 1024,
                globalMaxBufferedBytes: 512L * 1024 * 1024,
                bufferPageTargetBytes: 240 * 1024);

            // 1. Cancellation clears parked classification.
            using (var cts = new CancellationTokenSource())
            {
                var parked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var takeTask = buckets.TakeNextBucketOuterPreservedAsync(() =>
                {
                    Assert.True(buckets.IsOuterProducerParkedIdle);
                    parked.TrySetResult();
                }, cts.Token).AsTask();
                await parked.Task.WaitAsync(TimeSpan.FromSeconds(10));
                cts.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => takeTask);
                Assert.False(buckets.IsOuterProducerParkedIdle);
            }

            // 2. Callback failure clears parked classification.
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await buckets.TakeNextBucketOuterNullableAsync(() => throw new InvalidOperationException("callback boom"), CancellationToken.None));
            Assert.False(buckets.IsOuterProducerParkedIdle);

            // 3. SignalDrainWakeLocked (via MarkDrainingToWatermark) clears parked classification before waking.
            var parked2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var takeTask2 = buckets.TakeNextBucketOuterNullableAsync(() => parked2.TrySetResult(), CancellationToken.None).AsTask();
            await parked2.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.True(buckets.IsOuterProducerParkedIdle);
            buckets.MarkDrainingToWatermark();
            Assert.False(buckets.IsOuterProducerParkedIdle);
            Assert.Null(await takeTask2.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal(0L, _streamMemory!.GetAllocatedMemory());
        }
    }
}
