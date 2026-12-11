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

            long singlePagePairEst = rowsPerPage * 2 * 600L; // ~38 KB per pair of pages (80 pages would be ~1.5+ MB)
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
                    // Retaining all 80 pages in _retiredPages would spike peakDuringRead > 1.4 MB.
                    Assert.True(peakDuringRead < singlePagePairEst * 10,
                        $"Peak native RAM during streaming canceling churn was {peakDuringRead} bytes (expected < {singlePagePairEst * 10})");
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
        }

        [Fact]
        public async Task PageMerger_StreamingZeroWeightPages_NeverGatherFromDisposedPage()
        {
            // Run 0 pages cancel fully, so their chunk slots borrow live pages.
            var client = _stateManager!.GetOrCreateClient($"stale_slot_client_{Guid.NewGuid():N}");
            var store = await MultiJoinInputState.CreateWriter(client, $"stale_slot_{Guid.NewGuid():N}", new List<int> { 0 }, 1, _allocator!, ephemeral: true);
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
                Assert.True(loaded != null || (runs != null && runs.Count > 0));
                if (loaded != null)
                {
                    Assert.Equal(-1L, loaded[0].Keys._data.Columns[0].GetValueAt(0, default).AsLong);
                }
                else
                {
                    Assert.True(stage.Pass1CompactionCountForTests >= 1);
                    var firstRef = runs![0][0];
                    var firstPage = await stores[firstRef.StoreIdx].Staging.ReadAndFreeBufferPageDirectAsync(firstRef.PageId);
                    runs[0].RemoveAt(0);
                    try
                    {
                        Assert.Equal(-1L, firstPage.Keys._data.Columns[0].GetValueAt(0, default).AsLong);
                    }
                    finally
                    {
                        firstPage.Dispose();
                    }
                }
                long extraNativeBytes = peakAlloc.PeakBytes - baseline;
                Assert.True(extraNativeBytes <= 2L * flushes * targetPageBytes,
                    $"Preparing {wideItem.Pages.Count} pages retained {extraNativeBytes} extra native bytes against a {flushes * targetPageBytes}-byte merge budget; reported bucket bytes were {wideItem.ByteSize}.");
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
                if (wideItem != null)
                {
                    if (stores != null && loaded == null && runs == null)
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
    }
}
