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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [Collection("SpillStoreConcurrencyRace")]
    public sealed class SpillStoreBatchReadTests
    {
        private sealed class RefCountedSpillPayload : ICacheObject
        {
            public readonly byte[] Data;
            private int _rentCount;
            private bool _removedFromCache;

            public RefCountedSpillPayload(byte[] data, int initialRent = 1)
            {
                Data = data;
                _rentCount = initialRent;
            }

            public int ByteSize => Data.Length;
            public int RentCount => Volatile.Read(ref _rentCount);
            public bool RemovedFromCache { get => _removedFromCache; set => _removedFromCache = value; }
            public void EnterWriteLock() { }
            public void ExitWriteLock() { }
            public void Return() => Interlocked.Decrement(ref _rentCount);
            public bool TryRent()
            {
                while (true)
                {
                    int cur = Volatile.Read(ref _rentCount);
                    if (cur <= 0)
                    {
                        return false;
                    }
                    if (Interlocked.CompareExchange(ref _rentCount, cur + 1, cur) == cur)
                    {
                        return true;
                    }
                }
            }
            public bool TryReclaimForEviction()
            {
                _removedFromCache = true;
                return true;
            }
        }

        private sealed class RefCountedSpillPayloadSerializer : IStateSerializer<RefCountedSpillPayload>
        {
            public ConcurrentBag<RefCountedSpillPayload> Created { get; } = new();
            public Action<RefCountedSpillPayload>? OnDeserialized { get; set; }

            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;

            public RefCountedSpillPayload Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                var arr = new byte[length];
                bytes.Slice(0, length).CopyTo(arr);
                var payload = new RefCountedSpillPayload(arr);
                Created.Add(payload);
                OnDeserialized?.Invoke(payload);
                return payload;
            }

            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);

            public void Serialize(in IBufferWriter<byte> bufferWriter, in RefCountedSpillPayload value)
            {
                if (value.Data.Length > 0)
                {
                    var span = bufferWriter.GetSpan(value.Data.Length);
                    value.Data.CopyTo(span);
                    bufferWriter.Advance(value.Data.Length);
                }
            }

            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(bufferWriter, (RefCountedSpillPayload)value);
        }

        private sealed class FakeNonDisposableBPlusTreeNode : IBPlusTreeNode
        {
            private int _rentCount = 1;
            public long Id => 999;
            public int ByteSize => 64;
            public int GetByteSize() => 64;
            public int GetByteSize(int start, int end) => 64;
            public int RentCount => Volatile.Read(ref _rentCount);
            public bool RemovedFromCache { get; set; }
            public void EnterWriteLock() { }
            public void ExitWriteLock() { }
            public void Return() => Interlocked.Decrement(ref _rentCount);
            public bool TryRent()
            {
                Interlocked.Increment(ref _rentCount);
                return true;
            }
            public bool TryReclaimForEviction() => true;
        }

        private sealed class CustomBatchDirectStateClient : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>
        {
            private readonly Func<ReadOnlyMemory<long>, IBPlusTreeNode?[], CancellationToken, ValueTask> _batchRead;

            public CustomBatchDirectStateClient(Func<ReadOnlyMemory<long>, IBPlusTreeNode?[], CancellationToken, ValueTask> batchRead)
            {
                _batchRead = batchRead;
            }

            public BPlusTreeMetadata? Metadata { get; set; }
            public int BPlusTreePageSize => 64;
            public int BPlusTreePageSizeBytes => 4096;
            public int MaxHeldPages => 8;
            public long CacheMisses => 0;
            public bool SupportsBatchDirectRead => true;
            public bool AddOrUpdate(in long key, IBPlusTreeNode value) => false;
            public ValueTask Commit() => ValueTask.CompletedTask;
            public void Delete(in long key) { }
            public long GetNewPageId() => 1;
            public ValueTask<IBPlusTreeNode?> GetValue(in long key) => ValueTask.FromResult<IBPlusTreeNode?>(null);
            public Task InitializeSerializerAsync() => Task.CompletedTask;
            public ValueTask Reset(bool clearMetadata) => ValueTask.CompletedTask;
            public ValueTask<bool> PrepareClearAsync() => throw new NotSupportedException();
            public bool IsStored(long pageId) => throw new NotSupportedException();
            public ValueTask ClearAsync(List<long>? storedPages) => throw new NotSupportedException();
            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value) { value = null; return false; }
            public Task WaitForNotFullAsync() => Task.CompletedTask;
            public ValueTask ReadAndFreeBatchFromTempFileCacheAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results, CancellationToken cancellationToken = default)
                => _batchRead(keys, results, cancellationToken);
        }

        private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!condition())
            {
                if (DateTime.UtcNow >= deadline)
                {
                    Assert.Fail($"Condition not met within {timeout.TotalSeconds:F1}s.");
                }
                await Task.Delay(5).ConfigureAwait(false);
            }
        }

        [Fact]
        public async Task ReadAndFreeDirectBatchAsync_SlidingWindow_MixedChunkDiskRunAndScatter_RemovesAllAndZeroLeak()
        {
            using var streamMem = new StreamMemoryManager("spill_direct_batch_sliding");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            const int diskCount = 48; // > MaxBatchInFlightDiskReads (32) to exercise sliding window + LBA sort
            const int chunkCount = 6;
            const int runCount = 2;
            const int scatterCount = 1;
            const int total = diskCount + runCount + scatterCount + chunkCount;

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                var expected = new byte[total][];
                var keys = new long[total];

                // 1. Write 48 Packed direct pages, 2 Run pages, and 1 Scatter page, then flush to disk.
                for (int i = 0; i < diskCount; i++)
                {
                    long k = 1000 + i;
                    keys[i] = k;
                    expected[i] = SpillStoreTestHelpers.MakePattern(16 * 1024 + (i % 7) * 513, (byte)(i + 1));
                    handle.WriteDirect(k, new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                }
                for (int i = 0; i < runCount; i++)
                {
                    int slot = diskCount + i;
                    long k = 2000 + i;
                    keys[slot] = k;
                    expected[slot] = SpillStoreTestHelpers.MakePattern(SpillLayout.MaxPackedPayloadBytes + 12_345 + i * 4096, (byte)(100 + i));
                    handle.WriteDirect(k, new SerializableObject(new SpillTestPayload(expected[slot]), serializer));
                }
                {
                    int slot = diskCount + runCount;
                    long k = 3000;
                    keys[slot] = k;
                    expected[slot] = SpillStoreTestHelpers.MakePattern(SpillLayout.ChunkSizeBytes + 65_536, 211);
                    handle.WriteDirect(k, new SerializableObject(new SpillTestPayload(expected[slot]), serializer));
                }
                await store.FlushAllAsync();

                // 2. Write 6 Packed pages kept hot in open RAM chunk (not flushed).
                for (int i = 0; i < chunkCount; i++)
                {
                    int slot = diskCount + runCount + scatterCount + i;
                    long k = 4000 + i;
                    keys[slot] = k;
                    expected[slot] = SpillStoreTestHelpers.MakePattern(8 * 1024 + i * 257, (byte)(180 + i));
                    handle.WriteDirect(k, new SerializableObject(new SpillTestPayload(expected[slot]), serializer));
                }

                // 3. Shuffle request order to verify LBA sorting restores results into caller's original slot order.
                var perm = Enumerable.Range(0, total).Reverse().ToArray();
                var reqKeys = perm.Select(p => keys[p]).ToArray();
                var results = new SpillTestPayload?[total];

                await handle.ReadAndFreeDirectBatchAsync(reqKeys, serializer, results);

                for (int r = 0; r < total; r++)
                {
                    int orig = perm[r];
                    Assert.NotNull(results[r]);
                    Assert.Equal(expected[orig], results[r]!.Data);
                    Assert.False(handle.ContainsKey(reqKeys[r]), $"Key {reqKeys[r]} was not removed by ReadAndFreeDirectBatchAsync.");
                }
                Assert.Equal(0L, store.ScratchPool.InUseBytes);

                // Verify pre-canceled token throws without touching remaining entries.
                handle.WriteDirect(9999, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(4096, 7)), serializer));
                using var cts = new CancellationTokenSource();
                cts.Cancel();
                var canceledResults = new SpillTestPayload?[2];
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    await handle.ReadAndFreeDirectBatchAsync(new long[] { 9999, 9998 }, serializer, canceledResults, cts.Token));
                Assert.True(handle.ContainsKey(9999));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadBatchAsync_OverlappedTransport_SubmitsConcurrentlyInMonotonicLbaOrderAndCapsSlidingWindow()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_overlapped_qd32");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: true);

            const int count = 50; // > 32 to test both initial QD=32 wave and sliding-window refill
            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var keys = new long[count];
                var expected = new byte[count][];
                for (int i = 0; i < count; i++)
                {
                    keys[i] = i + 1;
                    expected[i] = SpillStoreTestHelpers.MakePattern(20 * 1024, (byte)(i + 10));
                    handle.Write(keys[i], 1, new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                }
                await store.FlushAllAsync();

                var submittedOffsets = new ConcurrentQueue<long>();
                int inFlight = 0;
                int maxInFlight = 0;
                var initialWaveReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseInitialWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                transport.BeforeAsyncReadHook = async (offset, _, ct) =>
                {
                    submittedOffsets.Enqueue(offset);
                    int cur = Interlocked.Increment(ref inFlight);
                    int prev;
                    do
                    {
                        prev = Volatile.Read(ref maxInFlight);
                        if (cur <= prev) break;
                    } while (Interlocked.CompareExchange(ref maxInFlight, cur, prev) != prev);

                    if (cur >= 32)
                    {
                        initialWaveReached.TrySetResult();
                    }
                    try
                    {
                        await releaseInitialWave.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                    finally
                    {
                        Interlocked.Decrement(ref inFlight);
                    }
                };

                // Reverse key order so LBA sorting must reorder submissions monotonically.
                var reversed = keys.Reverse().ToArray();
                var results = new SpillTestPayload?[count];
                var readTask = handle.ReadBatchAsync(reversed, serializer, results).AsTask();
                try
                {
                    // All 32 initial window reads must enter BeforeAsyncReadHook concurrently before any completes.
                    await initialWaveReached.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.Equal(32, Volatile.Read(ref inFlight));
                }
                finally
                {
                    releaseInitialWave.TrySetResult();
                }

                await readTask.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(Volatile.Read(ref maxInFlight) <= 32, $"Sliding window breached QD=32 cap: maxInFlight={maxInFlight}");
                Assert.Equal(32, Volatile.Read(ref maxInFlight));

                var offsets = submittedOffsets.ToArray();
                Assert.Equal(count, offsets.Length);
                for (int i = 1; i < offsets.Length; i++)
                {
                    Assert.True(offsets[i] >= offsets[i - 1], $"Offsets were not submitted in monotonic LBA order: [{i - 1}]={offsets[i - 1]} > [{i}]={offsets[i]}");
                }

                for (int i = 0; i < count; i++)
                {
                    Assert.Equal(expected[count - 1 - i], results[i]!.Data);
                }
                Assert.Equal(0L, store.ScratchPool.InUseBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadBatchAsync_NonOverlappedTransport_ExecutesConcurrentlyAcrossBoundedWorkersAndWindows()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_non_overlapped_workers");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: false);

            const int count = 40; // Spans 2 non-overlapped windows (32 + 8)
            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                Assert.False(handle.UsesOverlappedReadsForTests);

                var keys = new long[count];
                var expected = new byte[count][];
                for (int i = 0; i < count; i++)
                {
                    keys[i] = i + 1;
                    expected[i] = SpillStoreTestHelpers.MakePattern(16 * 1024, (byte)(i + 5));
                    handle.Write(keys[i], 1, new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                }
                await store.FlushAllAsync();

                // Hold the first worker until a second worker enters BeforeReadHook to prove concurrency (> 1)
                // while tracking maxInFlight to verify the <= 8 worker cap without a disposable wait handle.
                int inFlight = 0;
                int maxInFlight = 0;
                var secondWorkerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int entered = 0;
                transport.BeforeReadHook = (_, _) =>
                {
                    int cur = Interlocked.Increment(ref inFlight);
                    int prev;
                    do
                    {
                        prev = Volatile.Read(ref maxInFlight);
                        if (cur <= prev) break;
                    } while (Interlocked.CompareExchange(ref maxInFlight, cur, prev) != prev);

                    try
                    {
                        int idx = Interlocked.Increment(ref entered);
                        if (idx == 1)
                        {
                            Assert.True(secondWorkerEntered.Task.Wait(TimeSpan.FromSeconds(10)), "Non-overlapped batch read serialized at QD=1.");
                        }
                        else if (idx == 2)
                        {
                            secondWorkerEntered.TrySetResult();
                        }
                    }
                    finally
                    {
                        Interlocked.Decrement(ref inFlight);
                    }
                };

                var results = new SpillTestPayload?[count];
                try
                {
                    await handle.ReadBatchAsync(keys.Reverse().ToArray(), serializer, results).AsTask().WaitAsync(TimeSpan.FromSeconds(15));
                }
                finally
                {
                    secondWorkerEntered.TrySetResult();
                }

                int observedMax = Volatile.Read(ref maxInFlight);
                Assert.True(observedMax >= 2, $"Expected >= 2 concurrent non-overlapped workers, got {observedMax}.");
                Assert.True(observedMax <= 8, $"Non-overlapped workers breached <= 8 cap: maxInFlight={observedMax}.");
                for (int i = 0; i < count; i++)
                {
                    Assert.Equal(expected[count - 1 - i], results[i]!.Data);
                }
                Assert.Equal(0L, store.ScratchPool.InUseBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StartBatchRead_MidSubmitFailure_PreservesInFlightBufferAndTilePinUntilIoCompletes()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_mid_submit_dma_safe");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: true);
            var read0Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFirstRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 1)), serializer));
                await store.FlushAllAsync();
                handle.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 2)), serializer));
                await store.FlushAllAsync();

                Assert.True(handle.Table.TryGet(1, out var e1));
                Assert.True(handle.Table.TryGet(2, out var e2));
                Assert.NotEqual(e1.Location, e2.Location);
                uint firstTile = Math.Min(e1.Location, e2.Location);

                int asyncReadIdx = 0;
                transport.BeforeAsyncReadHook = async (_, _, _) =>
                {
                    if (Interlocked.Increment(ref asyncReadIdx) == 1)
                    {
                        read0Started.TrySetResult();
                        await releaseFirstRead.Task.ConfigureAwait(false);
                    }
                };
                store.OnBeforeBatchDiskSubmitForTests = idx =>
                {
                    if (idx == 1)
                    {
                        throw new InvalidOperationException("Injected synchronous mid-submit failure.");
                    }
                };

                try
                {
                    var ex = Assert.Throws<InvalidOperationException>(() => handle.StartBatchRead(new long[] { 1, 2 }));
                    Assert.Contains("mid-submit", ex.Message);

                    await read0Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    // While read #0 is STILL in-flight, its scratch buffer must stay leased and its tile must stay pinned.
                    Assert.True(store.ScratchPool.InUseBytes > 0, "Scratch buffer was disposed while async DMA read was still in flight.");
                    Assert.True(store.TileAllocator.GetMetadataSnapshot(firstTile).PinCount >= 1, "Tile was unpinned while async DMA read was still in flight.");
                }
                finally
                {
                    store.OnBeforeBatchDiskSubmitForTests = null;
                    releaseFirstRead.TrySetResult();
                }

                // Once read #0 completes, detached cleanup must return both scratch buffer and tile pin cleanly.
                await WaitUntilAsync(() =>
                    store.ScratchPool.InUseBytes == 0 &&
                    store.TileAllocator.GetMetadataSnapshot(firstTile).PinCount == 0,
                    TimeSpan.FromSeconds(10));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StartBatchRead_MidSubmitFailure_StoreDisposeAndRecoveryDrainDetachedCleanupAndReportIoFault()
        {
            // Part 1: Detached start-failure drain on a live store reports IOException via TriggerTerminalFailure once.
            using (var streamMem = new StreamMemoryManager("spill_batch_mid_submit_live_io_fault"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: true);
                var read0Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseFirstRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var sentinelIo = new IOException("Detached read failure during live start-failure drain.");
                int callbacks = 0;

                using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null,
                    onTerminalFailure: _ => Interlocked.Increment(ref callbacks), transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    handle.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 1)), serializer));
                    await store.FlushAllAsync();
                    handle.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 2)), serializer));
                    await store.FlushAllAsync();

                    int asyncReadIdx = 0;
                    transport.BeforeAsyncReadHook = async (_, _, _) =>
                    {
                        if (Interlocked.Increment(ref asyncReadIdx) == 1)
                        {
                            read0Started.TrySetResult();
                            await releaseFirstRead.Task.ConfigureAwait(false);
                            throw sentinelIo;
                        }
                    };
                    store.OnBeforeBatchDiskSubmitForTests = idx =>
                    {
                        if (idx == 1)
                        {
                            throw new InvalidOperationException("Injected synchronous mid-submit failure.");
                        }
                    };

                    try
                    {
                        Assert.Throws<InvalidOperationException>(() => handle.StartBatchRead(new long[] { 1, 2 }));
                        await read0Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    }
                    finally
                    {
                        store.OnBeforeBatchDiskSubmitForTests = null;
                        releaseFirstRead.TrySetResult();
                    }

                    await WaitUntilAsync(() => store.ScratchPool.InUseBytes == 0 && store.TerminalFailure != null, TimeSpan.FromSeconds(10));
                    Assert.Same(sentinelIo, store.TerminalFailure);
                    Assert.Equal(1, Volatile.Read(ref callbacks));
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // Part 2: SpillStore.Dispose() blocks until detached start-failure drain finishes (0 native bytes leaked).
            using (var streamMem = new StreamMemoryManager("spill_batch_mid_submit_dispose_drain"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: true);
                var read0Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseFirstRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var disposeDrainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    handle.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 1)), serializer));
                    await store.FlushAllAsync();
                    handle.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 2)), serializer));
                    await store.FlushAllAsync();

                    int asyncReadIdx = 0;
                    transport.BeforeAsyncReadHook = async (_, _, _) =>
                    {
                        if (Interlocked.Increment(ref asyncReadIdx) == 1)
                        {
                            read0Started.TrySetResult();
                            await releaseFirstRead.Task.ConfigureAwait(false);
                        }
                    };
                    store.OnBeforeBatchDiskSubmitForTests = idx =>
                    {
                        if (idx == 1)
                        {
                            throw new InvalidOperationException("Injected synchronous mid-submit failure.");
                        }
                    };
                    store.OnBeforeDetachedBatchDrainWaitForTests = () => disposeDrainEntered.TrySetResult();

                    // Release gate inside using (var store = ...) so an early assertion/timeout failure
                    // always unblocks detached drains BEFORE implicit store.Dispose() runs.
                    Task? disposeTask = null;
                    try
                    {
                        Assert.Throws<InvalidOperationException>(() => handle.StartBatchRead(new long[] { 1, 2 }));
                        await read0Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        store.OnBeforeBatchDiskSubmitForTests = null;

                        disposeTask = Task.Run(() => store.Dispose());
                        await disposeDrainEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        Assert.False(disposeTask.IsCompleted, "SpillStore.Dispose() returned before detached start-failure drain finished.");
                    }
                    finally
                    {
                        store.OnBeforeBatchDiskSubmitForTests = null;
                        releaseFirstRead.TrySetResult();
                    }

                    await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));
                }

                // Once SpillStore.Dispose() returns, detached drain must already have released all native scratch memory.
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // Part 3: ResetAfterRecovery() also drains detached start-failure cleanups and isolates stale IOException from epoch 1.
            using (var streamMem = new StreamMemoryManager("spill_batch_mid_submit_recovery_drain"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: true);
                var read0Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseFirstRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var recoveryDrainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    handle.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 1)), serializer));
                    await store.FlushAllAsync();
                    handle.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 2)), serializer));
                    await store.FlushAllAsync();

                    int asyncReadIdx = 0;
                    transport.BeforeAsyncReadHook = async (_, _, _) =>
                    {
                        if (Interlocked.Increment(ref asyncReadIdx) == 1)
                        {
                            read0Started.TrySetResult();
                            await releaseFirstRead.Task.ConfigureAwait(false);
                            throw new IOException("Stale epoch-0 detached failure.");
                        }
                    };
                    store.OnBeforeBatchDiskSubmitForTests = idx =>
                    {
                        if (idx == 1)
                        {
                            throw new InvalidOperationException("Injected mid-submit failure.");
                        }
                    };
                    store.OnBeforeDetachedBatchDrainWaitForTests = () => recoveryDrainEntered.TrySetResult();

                    // Release gate inside using (var store = ...) so any early failure releases before implicit Dispose().
                    Task? recoveryTask = null;
                    try
                    {
                        Assert.Throws<InvalidOperationException>(() => handle.StartBatchRead(new long[] { 1, 2 }));
                        await read0Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        store.OnBeforeBatchDiskSubmitForTests = null;

                        handle.ResetTree();
                        recoveryTask = Task.Run(() => store.ResetAfterRecovery());
                        await recoveryDrainEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        Assert.False(recoveryTask.IsCompleted);
                    }
                    finally
                    {
                        store.OnBeforeBatchDiskSubmitForTests = null;
                        releaseFirstRead.TrySetResult();
                    }

                    await recoveryTask.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                    Assert.Null(store.TerminalFailure);
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task StartBatchRead_RecoveryDuringSubmission_WaitsForSubmissionAndDetachedIo()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_submission_recovery");
            var allocator = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: true);
            var firstReadEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFirstRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var submissionEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSubmission = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var recoveryDrainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using (var store = new SpillStore(allocator, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 1)), serializer));
                handle.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 2)), serializer));
                await store.FlushAllAsync();

                int submitted = 0;
                transport.BeforeAsyncReadHook = async (_, _, _) =>
                {
                    if (Interlocked.Increment(ref submitted) == 1)
                    {
                        firstReadEntered.TrySetResult();
                        await releaseFirstRead.Task.ConfigureAwait(false);
                    }
                };

                var submissionFailure = new InvalidOperationException("Injected failure during initial batch submission.");
                store.OnBeforeBatchDiskSubmitForTests = index =>
                {
                    if (index == 1)
                    {
                        submissionEntered.TrySetResult();
                        releaseSubmission.Task.GetAwaiter().GetResult();
                        throw submissionFailure;
                    }
                };
                store.OnBeforeRecoveryDrainForTests = () => recoveryDrainEntered.TrySetResult();

                Exception? submissionError = null;
                Exception? recoveryError = null;
                ISpillBatchReadHandle? unexpectedOperation = null;
                var submissionThread = new Thread(() =>
                {
                    try
                    {
                        unexpectedOperation = handle.StartBatchRead(new long[] { 1, 2 });
                    }
                    catch (Exception ex)
                    {
                        submissionError = ex;
                    }
                }) { IsBackground = true };
                var recoveryThread = new Thread(() =>
                {
                    try
                    {
                        store.ResetAfterRecovery();
                    }
                    catch (Exception ex)
                    {
                        recoveryError = ex;
                    }
                }) { IsBackground = true };
                bool recoveryStarted = false;

                try
                {
                    submissionThread.Start();
                    await firstReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    await submissionEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                    handle.ResetTree();
                    recoveryThread.Start();
                    recoveryStarted = true;
                    await recoveryDrainEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.True(SpinWait.SpinUntil(
                        () => !recoveryThread.IsAlive || (recoveryThread.ThreadState & ThreadState.WaitSleepJoin) != 0,
                        TimeSpan.FromSeconds(10)));
                    Assert.True(recoveryThread.IsAlive, "Recovery returned while StartBatchRead was still submitting its initial window.");

                    releaseSubmission.TrySetResult();
                    Assert.True(submissionThread.Join(TimeSpan.FromSeconds(10)));
                    Assert.Same(submissionFailure, submissionError);
                    Assert.True(SpinWait.SpinUntil(
                        () => !recoveryThread.IsAlive || (recoveryThread.ThreadState & ThreadState.WaitSleepJoin) != 0,
                        TimeSpan.FromSeconds(10)));
                    Assert.True(recoveryThread.IsAlive, "Recovery returned before the detached initial read finished.");

                    releaseFirstRead.TrySetResult();
                    Assert.True(recoveryThread.Join(TimeSpan.FromSeconds(10)));
                    Assert.Null(recoveryError);
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                }
                finally
                {
                    releaseSubmission.TrySetResult();
                    releaseFirstRead.TrySetResult();
                    Assert.True(submissionThread.Join(TimeSpan.FromSeconds(10)));
                    if (recoveryStarted)
                    {
                        Assert.True(recoveryThread.Join(TimeSpan.FromSeconds(10)));
                    }
                    if (unexpectedOperation != null)
                    {
                        await unexpectedOperation.DisposeAsync();
                    }
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task StartBatchRead_DisposeUnusedHandle_ReportsIoFailureAndIsolatesStaleEpoch(bool overlapped)
        {
            using var streamMem = new StreamMemoryManager($"spill_batch_dispose_io_fault_{overlapped}");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: overlapped);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var sentinel = new IOException("Injected read failure while disposing unused batch.");
            int callbacks = 0;

            using (var store = new SpillStore(streamMem.CreateOperatorMemoryManager("spill"), new SpillStoreOptions(), null,
                onTerminalFailure: _ => Interlocked.Increment(ref callbacks), transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                for (int i = 1; i <= 2; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(new byte[4096]), serializer));
                }
                await store.FlushAllAsync();

                if (overlapped)
                {
                    transport.BeforeAsyncReadHook = async (_, _, _) =>
                    {
                        entered.TrySetResult();
                        await release.Task.ConfigureAwait(false);
                        throw sentinel;
                    };
                }
                else
                {
                    transport.BeforeReadHook = (_, _) =>
                    {
                        entered.TrySetResult();
                        release.Task.GetAwaiter().GetResult();
                        throw sentinel;
                    };
                }

                var batch = handle.StartBatchRead(new long[] { 1, 2 })!;
                try
                {
                    await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    var dispose = batch.DisposeAsync().AsTask();
                    release.TrySetResult();
                    await dispose.WaitAsync(TimeSpan.FromSeconds(10));

                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                    Assert.Same(sentinel, store.TerminalFailure);
                    Assert.Equal(1, Volatile.Read(ref callbacks));
                }
                finally
                {
                    release.TrySetResult();
                    await batch.DisposeAsync();
                }

                // Recover to epoch 1, gate an epoch-1 read, recover to epoch 2, then release with IOException:
                // stale epoch-1 cleanup must NOT poison epoch 2.
                transport.BeforeAsyncReadHook = null;
                transport.BeforeReadHook = null;
                handle.ResetTree();
                store.ResetAfterRecovery();
                Assert.Null(store.TerminalFailure);

                for (int i = 1; i <= 2; i++)
                {
                    handle.Write(i, 2, new SerializableObject(new SpillTestPayload(new byte[4096]), serializer));
                }
                await store.FlushAllAsync();

                var entered2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var release2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (overlapped)
                {
                    transport.BeforeAsyncReadHook = async (_, _, _) =>
                    {
                        entered2.TrySetResult();
                        await release2.Task.ConfigureAwait(false);
                        throw new IOException("Stale epoch-1 fault on unused dispose.");
                    };
                }
                else
                {
                    transport.BeforeReadHook = (_, _) =>
                    {
                        entered2.TrySetResult();
                        release2.Task.GetAwaiter().GetResult();
                        throw new IOException("Stale epoch-1 fault on unused dispose.");
                    };
                }

                var staleBatch = handle.StartBatchRead(new long[] { 1, 2 })!;
                try
                {
                    await entered2.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    handle.ResetTree();
                    store.ResetAfterRecovery();

                    var dispose2 = staleBatch.DisposeAsync().AsTask();
                    release2.TrySetResult();
                    await dispose2.WaitAsync(TimeSpan.FromSeconds(10));

                    Assert.Null(store.TerminalFailure);
                    Assert.Equal(1, Volatile.Read(ref callbacks));
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                }
                finally
                {
                    release2.TrySetResult();
                    await staleBatch.DisposeAsync();
                }
            }
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadBatchAsync_NonOverlappedTransport_IoErrorWithConcurrentCancel_StillTriggersTerminalFailure()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_non_overlapped_io_vs_cancel");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: false);
            int terminalCallbacks = 0;

            using (var store = new SpillStore(
                alloc,
                new SpillStoreOptions(),
                spillFilePath: null,
                onTerminalFailure: _ => Interlocked.Increment(ref terminalCallbacks),
                transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                const int count = 8;
                var keys = new long[count];
                for (int i = 0; i < count; i++)
                {
                    keys[i] = i + 1;
                    handle.Write(keys[i], 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, (byte)(i + 1))), serializer));
                }
                await store.FlushAllAsync();

                var offsets = new List<long>();
                for (int i = 0; i < count; i++)
                {
                    Assert.True(handle.Table.TryGet(keys[i], out var e));
                    offsets.Add(SpillLayout.TileOffset(e.Location) + RawTransferHelper.AlignDown(e.Offset, 4096));
                }
                offsets.Sort();
                long offset0 = offsets[0];
                long offset1 = offsets[1];

                var sentinelIo = new IOException("Simulated non-overlapped disk fault on slot 1.");
                var slot1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                transport.BeforeReadHook = (offset, _) =>
                {
                    if (offset == offset0)
                    {
                        slot1Entered.Task.Wait(TimeSpan.FromSeconds(10));
                        throw new OperationCanceledException("Simulated concurrent cancel on slot 0.");
                    }
                    if (offset == offset1)
                    {
                        slot1Entered.TrySetResult();
                        throw sentinelIo;
                    }
                };

                var results = new SpillTestPayload?[count];
                try
                {
                    var thrown = await Assert.ThrowsAsync<IOException>(async () =>
                        await handle.ReadBatchAsync(keys, serializer, results).AsTask().WaitAsync(TimeSpan.FromSeconds(15)));
                    Assert.Same(sentinelIo, thrown);
                }
                finally
                {
                    slot1Entered.TrySetResult();
                }

                Assert.Same(sentinelIo, store.TerminalFailure);
                Assert.Equal(1, Volatile.Read(ref terminalCallbacks));
                Assert.All(results, r => Assert.Null(r));
                Assert.Equal(0L, store.ScratchPool.InUseBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task StartBatchRead_ConcurrentRecoveryAndDisposal_RejectsCrossEpochAndDrainsCleanly(bool overlapped)
        {
            using var streamMem = new StreamMemoryManager($"spill_batch_recovery_epoch_{overlapped}");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new RefCountedSpillPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: overlapped);

            using (var store = new SpillStore(
                alloc,
                new SpillStoreOptions { BufferBytes = 4L * SpillLayout.ChunkSizeBytes, MaxRecordBytes = 16 * 1024 * 1024 },
                spillFilePath: null,
                transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // 1. Cross-epoch Packed + Run batch must reject after ResetTree + ResetAfterRecovery.
                byte[] epoch0Packed = SpillStoreTestHelpers.MakePattern(16 * 1024, 11);
                byte[] epoch0Run = SpillStoreTestHelpers.MakePattern(SpillLayout.MaxPackedPayloadBytes + 4096, 22);
                handle.Write(1, 1, new SerializableObject(new RefCountedSpillPayload(epoch0Packed), serializer));
                handle.Write(2, 1, new SerializableObject(new RefCountedSpillPayload(epoch0Run), serializer));
                await store.FlushAllAsync();

                var op = handle.StartBatchRead(new long[] { 1, 2 })!;
                handle.ResetTree();
                store.ResetAfterRecovery();

                byte[] epoch1Run = SpillStoreTestHelpers.MakePattern(SpillLayout.MaxPackedPayloadBytes + 4096, 99);
                handle.Write(2, 2, new SerializableObject(new RefCountedSpillPayload(epoch1Run), serializer));
                await store.FlushAllAsync();

                var results = new RefCountedSpillPayload?[2];
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await op.CompleteAsync(serializer, results));
                Assert.All(results, r => Assert.Null(r));
                Assert.Equal(0L, store.ScratchPool.InUseBytes);

                // 2. Large (> 32) batch gated between windows: recovery mid-read rejects old batch (both success and IOException)
                // without poisoning the recovered epoch or corrupting replacement records.
                handle.ResetTree();
                store.ResetAfterRecovery();
                const int largeCount = 40;
                var largeKeys = new long[largeCount];
                for (int i = 0; i < largeCount; i++)
                {
                    largeKeys[i] = 100 + i;
                    handle.Write(largeKeys[i], 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(16 * 1024, (byte)(i + 1))), serializer));
                }
                await store.FlushAllAsync();

                var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int gateHits = 0;
                if (overlapped)
                {
                    transport.BeforeAsyncReadHook = async (_, _, _) =>
                    {
                        if (Interlocked.Increment(ref gateHits) == 1)
                        {
                            entered.TrySetResult();
                            await release.Task.ConfigureAwait(false);
                        }
                    };
                }
                else
                {
                    transport.BeforeReadHook = (_, _) =>
                    {
                        if (Interlocked.Increment(ref gateHits) == 1)
                        {
                            entered.TrySetResult();
                            release.Task.GetAwaiter().GetResult();
                        }
                    };
                }

                var largeOp = handle.StartBatchRead(largeKeys)!;
                try
                {
                    await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    handle.ResetTree();
                    store.ResetAfterRecovery();

                    // Write replacement data for same page IDs in the new epoch.
                    byte[] replacement = SpillStoreTestHelpers.MakePattern(16 * 1024, 240);
                    transport.BeforeAsyncReadHook = null;
                    transport.BeforeReadHook = null;
                    handle.Write(100, 10, new SerializableObject(new RefCountedSpillPayload(replacement), serializer));
                    await store.FlushAllAsync();

                    var largeResults = new RefCountedSpillPayload?[largeCount];
                    var completeTask = largeOp.CompleteAsync(serializer, largeResults).AsTask();
                    release.TrySetResult();
                    await Assert.ThrowsAsync<InvalidOperationException>(async () => await completeTask.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.All(largeResults, r => Assert.Null(r));
                    Assert.Null(store.TerminalFailure);
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);

                    // Verify replacement data in new epoch is completely intact.
                    var verify = await handle.ReadAsync(100, serializer);
                    Assert.Equal(replacement, verify.Data);
                    verify.Return();
                }
                finally
                {
                    release.TrySetResult();
                    await largeOp.DisposeAsync();
                }

                // 3. Active gated read held across store.Dispose() drains cleanly with 0 leaked native bytes.
                var disposeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var disposeRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (overlapped)
                {
                    transport.BeforeAsyncReadHook = async (_, _, _) =>
                    {
                        disposeEntered.TrySetResult();
                        await disposeRelease.Task.ConfigureAwait(false);
                    };
                }
                else
                {
                    transport.BeforeReadHook = (_, _) =>
                    {
                        disposeEntered.TrySetResult();
                        disposeRelease.Task.GetAwaiter().GetResult();
                    };
                }

                var postDisposeOp = handle.StartBatchRead(new long[] { 100 })!;
                try
                {
                    await disposeEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    store.Dispose();
                    disposeRelease.TrySetResult();
                    var postResults = new RefCountedSpillPayload?[1];
                    await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                        await postDisposeOp.CompleteAsync(serializer, postResults).AsTask().WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.All(postResults, r => Assert.Null(r));
                }
                finally
                {
                    disposeRelease.TrySetResult();
                    await postDisposeOp.DisposeAsync();
                }

                // Every deserialized RefCountedSpillPayload created during aborted batches must have RentCount == 0.
                Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StartBatchRead_RecoveryBeforeFallbackResolution_PreservesReplacementDirectPage()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_recovery_fallback_replacement");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new RefCountedSpillPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                const long key = 17;
                byte[] original = SpillStoreTestHelpers.MakePattern(SpillLayout.MaxPackedPayloadBytes + 4096, 11);
                byte[] replacement = SpillStoreTestHelpers.MakePattern(SpillLayout.MaxPackedPayloadBytes + 4096, 22);
                handle.WriteDirect(key, new SerializableObject(new RefCountedSpillPayload(original), serializer));
                handle.WriteDirect(key + 1, new SerializableObject(new RefCountedSpillPayload(original), serializer));
                await store.FlushAllAsync();

                var op = store.StartBatchRead(handle, new long[] { key, key + 1 }, removeAfterRead: true);
                var results = new RefCountedSpillPayload?[2];
                using var completionEntered = new ManualResetEventSlim();
                Exception? completionError = null;
                var completionThread = new Thread(() =>
                {
                    completionEntered.Set();
                    try
                    {
                        op.CompleteAsync(serializer, results).AsTask().GetAwaiter().GetResult();
                    }
                    catch (Exception ex)
                    {
                        completionError = ex;
                    }
                }) { IsBackground = true };

                try
                {
                    lock (handle.Table.SyncRoot)
                    {
                        completionThread.Start();
                        Assert.True(completionEntered.Wait(TimeSpan.FromSeconds(10)));
                        // The fallback's first blocking operation is the table lock, after CompleteAsync's batch epoch guard.
                        Assert.True(SpinWait.SpinUntil(
                            () => (completionThread.ThreadState & ThreadState.WaitSleepJoin) != 0,
                            TimeSpan.FromSeconds(10)));

                        handle.ResetTree();
                        store.ResetAfterRecovery();
                        handle.WriteDirect(key, new SerializableObject(new RefCountedSpillPayload(replacement), serializer));
                    }

                    Assert.True(completionThread.Join(TimeSpan.FromSeconds(10)));
                    Assert.IsType<InvalidOperationException>(completionError);
                    Assert.All(results, r => Assert.Null(r));
                    Assert.True(handle.ContainsKey(key), "The old batch consumed the replacement direct page before rejecting its stale epoch.");
                    var actual = await handle.ReadAsync(key, serializer);
                    Assert.Equal(replacement, actual.Data);
                    actual.Return();
                    Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
                }
                finally
                {
                    Assert.True(completionThread.Join(TimeSpan.FromSeconds(10)));
                    await op.DisposeAsync();
                    foreach (var result in results) result?.Return();
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadBatchAsync_SlidingWindowContinuation_IoFaultAndCancellation_CleanUpAndReturnAllRents()
        {
            const int count = 48; // > 32 so reads 33..48 are submitted during active sliding-window continuation

            // Part 1: Storage IOException injected on continuation read #35 while CompleteAsync is actively draining.
            using (var streamMem = new StreamMemoryManager("spill_batch_continuation_io_fault"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new RefCountedSpillPayloadSerializer();
                var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: true);
                int callbacks = 0;

                using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null,
                    onTerminalFailure: _ => Interlocked.Increment(ref callbacks), transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var keys = new long[count];
                    var tiles = new uint[count];
                    for (int i = 0; i < count; i++)
                    {
                        keys[i] = i + 1;
                        handle.Write(keys[i], 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, (byte)(i + 1))), serializer));
                    }
                    await store.FlushAllAsync();
                    for (int i = 0; i < count; i++)
                    {
                        Assert.True(handle.Table.TryGet(keys[i], out var e));
                        tiles[i] = e.Location;
                    }

                    var sentinelIo = new IOException("Injected continuation-window read failure at read #35.");
                    var continuationEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseContinuation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int submitted = 0;
                    transport.BeforeAsyncReadHook = async (_, _, _) =>
                    {
                        int n = Interlocked.Increment(ref submitted);
                        if (n == 35)
                        {
                            continuationEntered.TrySetResult();
                            await releaseContinuation.Task.ConfigureAwait(false);
                            throw sentinelIo;
                        }
                    };

                    var results = new RefCountedSpillPayload?[count];
                    var readTask = handle.ReadBatchAsync(keys, serializer, results).AsTask();
                    try
                    {
                        await continuationEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        // Reads 33..35 can only be submitted after earlier initial-window slots were already deserialized.
                        Assert.True(serializer.Created.Count >= 3, $"Expected >= 3 deserialized results before continuation fault, got {serializer.Created.Count}.");
                    }
                    finally
                    {
                        releaseContinuation.TrySetResult();
                    }

                    var thrown = await Assert.ThrowsAsync<IOException>(async () => await readTask.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Same(sentinelIo, thrown);
                    Assert.Same(sentinelIo, store.TerminalFailure);
                    Assert.Equal(1, Volatile.Read(ref callbacks));
                    Assert.All(results, r => Assert.Null(r));
                    Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                    foreach (var tile in tiles)
                    {
                        Assert.Equal(0, store.TileAllocator.GetMetadataSnapshot(tile).PinCount);
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // Part 2: Cancellation after continuation read #35 is submitted while CompleteAsync is actively running.
            using (var streamMem = new StreamMemoryManager("spill_batch_continuation_cancel"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new RefCountedSpillPayloadSerializer();
                var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: true);

                using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var keys = new long[count];
                    var tiles = new uint[count];
                    for (int i = 0; i < count; i++)
                    {
                        keys[i] = i + 1;
                        handle.Write(keys[i], 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, (byte)(i + 1))), serializer));
                    }
                    await store.FlushAllAsync();
                    for (int i = 0; i < count; i++)
                    {
                        Assert.True(handle.Table.TryGet(keys[i], out var e));
                        tiles[i] = e.Location;
                    }

                    var continuationEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseContinuation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int gatedTileId = -1;
                    int submitted = 0;
                    transport.BeforeAsyncReadHook = async (offset, _, _) =>
                    {
                        int n = Interlocked.Increment(ref submitted);
                        if (n == 35)
                        {
                            Volatile.Write(ref gatedTileId, (int)(offset / SpillLayout.TileSizeBytes));
                            continuationEntered.TrySetResult();
                            await releaseContinuation.Task.ConfigureAwait(false);
                        }
                    };

                    using var cts = new CancellationTokenSource();
                    var results = new RefCountedSpillPayload?[count];
                    var readTask = handle.ReadBatchAsync(keys, serializer, results, cts.Token).AsTask();
                    try
                    {
                        await continuationEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        Assert.True(serializer.Created.Count >= 3, $"Expected >= 3 deserialized results before continuation cancel, got {serializer.Created.Count}.");
                        cts.Cancel();

                        await Task.Delay(50);
                        Assert.False(readTask.IsCompleted, "ReadBatchAsync returned before active continuation transfer finished.");
                        Assert.True(store.ScratchPool.InUseBytes > 0);
                        Assert.True(store.TileAllocator.GetMetadataSnapshot((uint)Volatile.Read(ref gatedTileId)).PinCount >= 1);
                    }
                    finally
                    {
                        releaseContinuation.TrySetResult();
                    }

                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await readTask.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Null(store.TerminalFailure);
                    Assert.All(results, r => Assert.Null(r));
                    Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                    foreach (var tile in tiles)
                    {
                        Assert.Equal(0, store.TileAllocator.GetMetadataSnapshot(tile).PinCount);
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Theory]
        [InlineData(true, 6)]
        [InlineData(true, 40)]
        [InlineData(false, 6)]
        public async Task ReadBatchAsync_ActiveTransferCancellation_HoldsScratchAndPinsUntilIoFinishes(bool overlapped, int count)
        {
            using var streamMem = new StreamMemoryManager($"spill_batch_live_cancel_{overlapped}_{count}");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new RefCountedSpillPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: overlapped);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var keys = new long[count];
                for (int i = 0; i < count; i++)
                {
                    keys[i] = i + 1;
                    handle.Write(keys[i], 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, (byte)(i + 1))), serializer));
                }
                await store.FlushAllAsync();

                var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int gatedTileId = -1;
                int gateHits = 0;
                if (overlapped)
                {
                    transport.BeforeAsyncReadHook = async (offset, _, _) =>
                    {
                        // Gate without observing ct so we deterministically verify DMA scratch/pin lifetime
                        // remains intact until the underlying transfer actually finishes.
                        if (Interlocked.Increment(ref gateHits) == 1)
                        {
                            Volatile.Write(ref gatedTileId, (int)(offset / SpillLayout.TileSizeBytes));
                            entered.TrySetResult();
                            await release.Task.ConfigureAwait(false);
                        }
                    };
                }
                else
                {
                    transport.BeforeReadHook = (offset, _) =>
                    {
                        if (Interlocked.Increment(ref gateHits) == 1)
                        {
                            Volatile.Write(ref gatedTileId, (int)(offset / SpillLayout.TileSizeBytes));
                            entered.TrySetResult();
                            release.Task.GetAwaiter().GetResult();
                        }
                    };
                }

                using var cts = new CancellationTokenSource();
                var op = handle.StartBatchRead(keys, cts.Token)!;
                try
                {
                    await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    uint gatedTile = (uint)Volatile.Read(ref gatedTileId);
                    cts.Cancel();

                    var results = new RefCountedSpillPayload?[count];
                    var completeTask = op.CompleteAsync(serializer, results).AsTask();

                    // While the gated active transfer is still running, CompleteAsync must NOT return and must keep scratch/pins alive.
                    await Task.Delay(60);
                    Assert.False(completeTask.IsCompleted, "CompleteAsync returned before active DMA transfer finished.");
                    Assert.True(store.ScratchPool.InUseBytes > 0, "Scratch buffer was freed while transfer was still in flight.");
                    Assert.True(store.TileAllocator.GetMetadataSnapshot(gatedTile).PinCount >= 1, "Tile was unpinned while transfer was still in flight.");

                    release.TrySetResult();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await completeTask.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Null(store.TerminalFailure);
                    Assert.All(results, r => Assert.Null(r));
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                    Assert.Equal(0, store.TileAllocator.GetMetadataSnapshot(gatedTile).PinCount);
                    Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
                }
                finally
                {
                    release.TrySetResult();
                    await op.DisposeAsync();
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ReadBatchAsync_IoErrorCorruptHeaderAndPreDecodeCancel_ReturnAllRentsAndCleanUp(bool overlapped)
        {
            // 1. Mid-batch IOException triggers terminal failure once, calls Return() on already-deserialized items, and frees all buffers.
            using (var streamMem = new StreamMemoryManager($"spill_batch_io_fault_{overlapped}"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new RefCountedSpillPayloadSerializer();
                var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: overlapped);
                int callbacks = 0;
                using (var store = new SpillStore(alloc, new SpillStoreOptions(), null,
                    onTerminalFailure: _ => Interlocked.Increment(ref callbacks), transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    // Include 2 chunk-hot keys (deserialized in Phase B2) + 8 flushed disk keys so rollback MUST call Return() on chunk results!
                    var keys = new long[10];
                    for (int i = 0; i < 8; i++)
                    {
                        keys[i] = i + 1;
                        handle.Write(keys[i], 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(32 * 1024, (byte)i)), serializer));
                    }
                    await store.FlushAllAsync();
                    for (int i = 8; i < 10; i++)
                    {
                        keys[i] = i + 1;
                        handle.Write(keys[i], 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(4096, (byte)i)), serializer));
                    }

                    var sentinel = new IOException("Simulated mid-batch read failure.");
                    int readCount = 0;
                    transport.BeforeReadHook = (_, _) =>
                    {
                        if (Interlocked.Increment(ref readCount) == 5)
                        {
                            throw sentinel;
                        }
                    };

                    var results = new RefCountedSpillPayload?[10];
                    var thrown = await Assert.ThrowsAsync<IOException>(async () => await handle.ReadBatchAsync(keys, serializer, results));
                    Assert.Same(sentinel, thrown);
                    Assert.Same(sentinel, store.TerminalFailure);
                    Assert.Equal(1, Volatile.Read(ref callbacks));
                    Assert.All(results, r => Assert.Null(r));
                    Assert.NotEmpty(serializer.Created);
                    Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                }
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 2. Corrupt packed disk header triggers InvalidDataException, terminal failure, and returns prior deserialized rents.
            using (var streamMem = new StreamMemoryManager($"spill_batch_corrupt_header_{overlapped}"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new RefCountedSpillPayloadSerializer();
                var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: overlapped);
                int callbacks = 0;
                using (var store = new SpillStore(alloc, new SpillStoreOptions(), null,
                    onTerminalFailure: _ => Interlocked.Increment(ref callbacks), transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    handle.Write(1, 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 1)), serializer));
                    await store.FlushAllAsync();
                    handle.Write(2, 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 2)), serializer));
                    await store.FlushAllAsync();

                    Assert.True(handle.Table.TryGet(2, out var e2));
                    long corruptOffset = SpillLayout.TileOffset(e2.Location);
                    byte[] zeros = new byte[SpillLayout.TileSizeBytes];
                    transport.WriteAt(corruptOffset, zeros);

                    var results = new RefCountedSpillPayload?[2];
                    await Assert.ThrowsAsync<InvalidDataException>(async () => await handle.ReadBatchAsync(new long[] { 1, 2 }, serializer, results));
                    Assert.IsType<InvalidDataException>(store.TerminalFailure);
                    Assert.Equal(1, Volatile.Read(ref callbacks));
                    Assert.All(results, r => Assert.Null(r));
                    Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                }
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 3. Pre-decode cancellation does NOT trigger TerminalFailure and cleans up all resources.
            using (var streamMem = new StreamMemoryManager($"spill_batch_cancel_predecode_{overlapped}"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new RefCountedSpillPayloadSerializer();
                var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true, supportsOverlappedAsyncReads: overlapped);
                using (var store = new SpillStore(alloc, new SpillStoreOptions(), null, transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var keys = new long[6];
                    for (int i = 0; i < 6; i++)
                    {
                        keys[i] = i + 1;
                        handle.Write(keys[i], 1, new SerializableObject(new RefCountedSpillPayload(SpillStoreTestHelpers.MakePattern(32 * 1024, (byte)i)), serializer));
                    }
                    await store.FlushAllAsync();

                    using var cts = new CancellationTokenSource();
                    var op = handle.StartBatchRead(keys, cts.Token)!;
                    cts.Cancel();

                    var results = new RefCountedSpillPayload?[6];
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await op.CompleteAsync(serializer, results));
                    Assert.Null(store.TerminalFailure);
                    Assert.All(results, r => Assert.Null(r));
                    Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                }
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task ReadBatchAsync_AllowMissingFallbackRunAndScatter_ReturnsNullOrThrowsAndReturnsRents()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_allow_missing");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new RefCountedSpillPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(
                alloc,
                new SpillStoreOptions { BufferBytes = 4L * SpillLayout.ChunkSizeBytes, MaxRecordBytes = 16 * 1024 * 1024 },
                spillFilePath: null,
                transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                // Write one Run (300 KiB > 256 KiB tile) and one Scatter (1200 KiB > 1 MiB chunk) and flush both.
                byte[] runData = SpillStoreTestHelpers.MakeKeyStampedPayload(10, 1, 300 * 1024);
                byte[] scatterData = SpillStoreTestHelpers.MakeKeyStampedPayload(20, 1, 1200 * 1024);
                handle.Write(10, 1, new SerializableObject(new RefCountedSpillPayload(runData), serializer));
                handle.Write(20, 1, new SerializableObject(new RefCountedSpillPayload(scatterData), serializer));
                await store.FlushAllAsync();

                // Start batch read containing Run + Scatter + absent key (99), then free Run (10) BEFORE CompleteAsync.
                long[] keys = { 10, 20, 99 };
                var batchHandle = handle.StartBatchRead(keys);
                Assert.NotNull(batchHandle);
                handle.Free(10);

                var results = new RefCountedSpillPayload?[3];
                await batchHandle!.CompleteAsync(serializer, results, allowMissing: true);
                Assert.Null(results[0]); // Run freed concurrently before Phase B4
                Assert.NotNull(results[1]);
                Assert.Equal(scatterData, results[1]!.Data);
                results[1]!.Return();
                Assert.Null(results[2]); // Never existed

                // With allowMissing: false, freeing a fallback Scatter key before CompleteAsync throws and calls Return() on Packed key 30.
                byte[] packedData = SpillStoreTestHelpers.MakeKeyStampedPayload(30, 1, 4096);
                handle.Write(30, 1, new SerializableObject(new RefCountedSpillPayload(packedData), serializer));
                await store.FlushAllAsync();

                var strictHandle = handle.StartBatchRead(new long[] { 30, 20 });
                Assert.NotNull(strictHandle);
                handle.Free(20);

                var strictResults = new RefCountedSpillPayload?[2];
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await strictHandle!.CompleteAsync(serializer, strictResults, allowMissing: false));
                Assert.All(strictResults, r => Assert.Null(r));
                Assert.All(serializer.Created, p => Assert.Equal(0, p.RentCount));
                Assert.Equal(0L, store.ScratchPool.InUseBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ReadAndFreeDirectBatchAsync_DuplicateKeys_ThrowsArgumentExceptionAcrossAllRecordClasses()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_remove_dup_keys");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                handle.WriteDirect(1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(8192, 1)), serializer));
                handle.WriteDirect(2, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(300 * 1024, 2)), serializer));
                await store.FlushAllAsync();
                handle.WriteDirect(3, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(4096, 3)), serializer));

                var results = new SpillTestPayload?[2];
                // Packed disk, Run disk, and Chunk hot must all consistently reject duplicate keys on removeAfterRead: true.
                await Assert.ThrowsAsync<ArgumentException>(async () =>
                    await handle.ReadAndFreeDirectBatchAsync(new long[] { 1, 1 }, serializer, results));
                await Assert.ThrowsAsync<ArgumentException>(async () =>
                    await handle.ReadAndFreeDirectBatchAsync(new long[] { 2, 2 }, serializer, results));
                await Assert.ThrowsAsync<ArgumentException>(async () =>
                    await handle.ReadAndFreeDirectBatchAsync(new long[] { 3, 3 }, serializer, results));

                // Large (> 16) duplicate key array also rejected consistently.
                var largeDup = Enumerable.Range(10, 20).Select(x => (long)x).ToArray();
                largeDup[19] = largeDup[3];
                await Assert.ThrowsAsync<ArgumentException>(async () =>
                    await handle.ReadAndFreeDirectBatchAsync(largeDup, serializer, new SpillTestPayload?[20]));

                // Entries remain intact after rejected duplicate calls.
                Assert.True(handle.ContainsKey(1));
                Assert.True(handle.ContainsKey(2));
                Assert.True(handle.ContainsKey(3));
                Assert.Equal(0L, store.ScratchPool.InUseBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task SpillBatchReadOperation_ConcurrentCompleteAndDispose_SerializedWithoutDoubleFreeOrLeak()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_concurrent_complete_dispose");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new RefCountedSpillPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] p1 = SpillStoreTestHelpers.MakePattern(16 * 1024, 1);
                byte[] p2 = SpillStoreTestHelpers.MakePattern(16 * 1024, 2);
                handle.Write(1, 1, new SerializableObject(new RefCountedSpillPayload(p1), serializer));
                handle.Write(2, 1, new SerializableObject(new RefCountedSpillPayload(p2), serializer));
                await store.FlushAllAsync();

                int hits = 0;
                transport.BeforeAsyncReadHook = async (_, _, _) =>
                {
                    if (Interlocked.Increment(ref hits) == 1)
                    {
                        entered.TrySetResult();
                        await release.Task.ConfigureAwait(false);
                    }
                };

                var op = handle.StartBatchRead(new long[] { 1, 2 })!;
                var results = new RefCountedSpillPayload?[2];
                try
                {
                    await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    var completeTask = op.CompleteAsync(serializer, results).AsTask();
                    await Task.Delay(30);

                    // Invoke DisposeAsync concurrently while CompleteAsync is suspended awaiting I/O:
                    // DisposeAsync must wait for CompleteAsync's cleanup rather than racing on scratch buffers or pins.
                    var concurrentDispose = op.DisposeAsync().AsTask();
                    await Task.Delay(30);
                    Assert.False(concurrentDispose.IsCompleted);
                    Assert.True(store.ScratchPool.InUseBytes > 0);

                    release.TrySetResult();
                    await completeTask.WaitAsync(TimeSpan.FromSeconds(10));
                    await concurrentDispose.WaitAsync(TimeSpan.FromSeconds(10));

                    Assert.Equal(p1, results[0]!.Data);
                    Assert.Equal(p2, results[1]!.Data);
                    results[0]!.Return();
                    results[1]!.Return();
                    Assert.Equal(0L, store.ScratchPool.InUseBytes);
                }
                finally
                {
                    release.TrySetResult();
                    await op.DisposeAsync();
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StartPrefetchUncachedBatch_ActiveInFlightCommit_FlushesPendingPageAndPreservesCheckpointIntegrity()
        {
            using var streamMem = new StreamMemoryManager("spill_prefetch_commit_race");
            using var meter = new Meter($"spill_prefetch_commit_{Guid.NewGuid():N}");
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
            using (var manager = new StateManagerSync<int>(new StateManagerOptions
            {
                PersistentStorage = persistent,
                CachePageCount = 16,
                MinCachePageCount = 0,
                BackgroundCommit = true,
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    BufferBytes = 2L * SpillLayout.ChunkSizeBytes,
                    TransportFactoryForTests = _ => transport
                }
            }, NullLoggerFactory.Instance, meter, "prefetch_commit", streamMem))
            {
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = manager.GetOrCreateClient("op");
                var treeAlloc = streamMem.CreateOperatorMemoryManager("op");
                var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await client.GetOrCreateTree("t",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        BucketSize = 8,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = 256,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(treeAlloc),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(treeAlloc),
                        MemoryAllocator = treeAlloc
                    });

                for (long k = 0; k < 200; k++)
                {
                    await tree.Upsert(k, k * 10);
                }

                // Evict modified pages to SpillStore and flush to disk.
                for (int i = 0; i < 600; i++)
                {
                    await manager.CacheTable.ForceCleanup();
                }
                await manager.SpillStoreForTests!.FlushAllAsync();

                var sync = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;
                var spilledKeys = sync.SpillVersionKeysForTests;
                Assert.True(spilledKeys.Count >= 4, $"Expected >= 4 spilled pages, got {spilledKeys.Count}.");

                var prefetchKeys = spilledKeys.Take(4).ToArray();
                var prefetch = sync.StartPrefetchUncachedBatch(prefetchKeys);
                Assert.NotNull(prefetch);

                // Pause the background commit walk on its first page so m_generation != null while CompleteAsync runs!
                var walkPaused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseWalk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int hookArmed = 1;
                manager.PageWriteHookForTests = (_, _) =>
                {
                    if (Interlocked.Exchange(ref hookArmed, 0) == 1)
                    {
                        walkPaused.TrySetResult();
                        return releaseWalk.Task;
                    }
                    return Task.CompletedTask;
                };

                try
                {
                    await tree.Commit();
                    await walkPaused.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.True(sync.HasCommitInFlight, "Expected active in-flight background commit (m_generation != null).");
                    Assert.Contains(prefetchKeys, k => sync.IsOwedForTests(k));

                    // Complete prefetch WHILE background commit walk is actively paused (m_generation != null).
                    var results = new IBPlusTreeNode?[prefetchKeys.Length];
                    await prefetch!.CompleteAsync(results);
                    for (int i = 0; i < results.Length; i++)
                    {
                        Assert.NotNull(results[i]);
                        Assert.False(sync.IsOwedForTests(prefetchKeys[i]));
                        if (manager.TryPeekCacheEntry(prefetchKeys[i], out var entry))
                        {
                            Assert.False(Volatile.Read(ref entry.OwesCheckpointWrite));
                        }
                        results[i]!.Return();
                    }
                }
                finally
                {
                    releaseWalk.TrySetResult();
                    manager.PageWriteHookForTests = null;
                }

                manager.Metadata = 7;
                await manager.CheckpointAsync();

                // Mutate tree after checkpoint and recover back to verify exact checkpointed data.
                for (long k = 0; k < 200; k++)
                {
                    await tree.Upsert(k, -1);
                }
                await manager.InitializeAsync(checkpointVersion: manager.LastCompletedCheckpointVersion);
                Assert.Equal(7, manager.Metadata);
                using (var iter = tree.CreateIterator())
                {
                    await iter.SeekFirst();
                    long expectedKey = 0;
                    await foreach (var page in iter)
                    {
                        foreach (var kv in page)
                        {
                            Assert.Equal(expectedKey, kv.Key);
                            Assert.Equal(expectedKey * 10, kv.Value);
                            expectedKey++;
                        }
                    }
                    Assert.Equal(200L, expectedKey);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StartPrefetchUncachedBatch_ConcurrentWarmOverwriteAndDelete_DoesNotCrashOrResurrectStaleData()
        {
            using var streamMem = new StreamMemoryManager("spill_prefetch_warm_overwrite_delete");
            using var meter = new Meter($"spill_prefetch_races_{Guid.NewGuid():N}");
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
            using (var manager = new StateManagerSync<int>(new StateManagerOptions
            {
                PersistentStorage = persistent,
                CachePageCount = 16,
                MinCachePageCount = 0,
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    BufferBytes = 2L * SpillLayout.ChunkSizeBytes,
                    TransportFactoryForTests = _ => transport
                }
            }, NullLoggerFactory.Instance, meter, "prefetch_races", streamMem))
            {
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = manager.GetOrCreateClient("op");
                var treeAlloc = streamMem.CreateOperatorMemoryManager("op");
                var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await client.GetOrCreateTree("t",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        BucketSize = 8,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = 256,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(treeAlloc),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(treeAlloc),
                        MemoryAllocator = treeAlloc
                    });

                for (long k = 0; k < 400; k++)
                {
                    await tree.Upsert(k, k);
                }

                var sync = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;

                var leafIds = new HashSet<long>();
                var walk = new Queue<long>();
                walk.Enqueue(sync.Metadata!.Root);
                while (walk.Count > 0)
                {
                    long nid = walk.Dequeue();
                    var node = await sync.GetValue(nid);
                    try
                    {
                        if (node is InternalNode<long, long, PrimitiveListKeyContainer<long>> internalNode)
                        {
                            for (int c = 0; c < internalNode.children.Count; c++)
                            {
                                walk.Enqueue(internalNode.children[c]);
                            }
                        }
                        else if (node is LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                        {
                            leafIds.Add(nid);
                        }
                    }
                    finally
                    {
                        node?.Return();
                    }
                }

                for (int i = 0; i < 800; i++)
                {
                    await manager.CacheTable.ForceCleanup();
                }
                await manager.SpillStoreForTests!.FlushAllAsync();

                var spilledLeafKeys = sync.SpillVersionKeysForTests.Where(id => leafIds.Contains(id)).ToList();
                Assert.True(spilledLeafKeys.Count >= 4, $"Expected >= 4 spilled leaf pages, got {spilledLeafKeys.Count}.");

                long keyWarm = spilledLeafKeys[0];
                long keyOverwrite = spilledLeafKeys[1];
                long keyNormal = spilledLeafKeys[2];
                long keyDup = spilledLeafKeys[2];
                long[] batch = { keyWarm, keyOverwrite, keyNormal, keyDup };

                var prefetch = sync.StartPrefetchUncachedBatch(batch);
                Assert.NotNull(prefetch);

                // 1. Concurrently warm keyWarm into S3-FIFO cache (must not throw duplicate AddOrUpdate error).
                await sync.TryWarmPageAsync(keyWarm);
                Assert.True(manager.TryPeekCacheEntry(keyWarm, out _));

                // 2. Concurrently load and overwrite keyOverwrite with a modified leaf so pre-overwrite spill copy is stale.
                var existing = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)(await sync.GetValue(keyOverwrite))!;
                long sentinelKey = existing.keys.Get(0);
                existing.values.Update(0, 999_999L);
                sync.AddOrUpdate(keyOverwrite, existing);
                existing.Return();

                // 3. Concurrently delete an unpersisted spilled page before CompleteAsync: must fail with persistent miss and not resurrect into cache.
                long keyDeleted = spilledLeafKeys[3];
                var deletePrefetch = sync.StartPrefetchUncachedBatch(new long[] { keyDeleted, keyNormal });
                Assert.NotNull(deletePrefetch);
                sync.Delete(keyDeleted);
                var deleteResults = new IBPlusTreeNode?[2];
                await Assert.ThrowsAsync<FlowtidePersistentStorageException>(async () => await deletePrefetch!.CompleteAsync(deleteResults));
                Assert.All(deleteResults, r => Assert.Null(r));
                Assert.False(manager.TryPeekCacheEntry(keyDeleted, out _));

                // Complete prefetch: must return cached keyWarm, updated keyOverwrite (999_999L), and valid keyNormal + duplicate.
                var results = new IBPlusTreeNode?[batch.Length];
                await prefetch!.CompleteAsync(results);
                try
                {
                    Assert.All(results, r => Assert.NotNull(r));
                    var owLeaf = Assert.IsType<LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(results[1]);
                    Assert.Equal(sentinelKey, owLeaf.keys.Get(0));
                    Assert.Equal(999_999L, owLeaf.values.Get(0));
                    Assert.Same(results[2], results[3]);
                }
                finally
                {
                    for (int i = 0; i < results.Length; i++)
                    {
                        results[i]?.Return();
                    }
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task FetchUncachedBatchAsync_MixedCachedSpilledDuplicatesAndConcurrentWarm_SucceedsOnBothBackends(bool useSpillStore)
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_fetch_batch_{useSpillStore}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var streamMem = new StreamMemoryManager($"fetch_batch_{useSpillStore}");
                using var meter = new Meter($"fetch_batch_m_{Guid.NewGuid():N}");
                var transport = useSpillStore ? new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true) : null;

                using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
                using (var manager = new StateManagerSync<int>(new StateManagerOptions
                {
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") },
                    CachePageCount = 16,
                    MinCachePageCount = 0,
                    SpillStoreOptions = new SpillStoreOptions
                    {
                        UseSpillStore = useSpillStore,
                        BufferBytes = 2L * SpillLayout.ChunkSizeBytes,
                        TransportFactoryForTests = transport != null ? _ => transport : null
                    }
                }, NullLoggerFactory.Instance, meter, "fetch_batch", streamMem))
                {
                    await manager.InitializeAsync();
                    await manager.CacheTable.StopCleanupTask();

                    var client = manager.GetOrCreateClient("op");
                    var treeAlloc = streamMem.CreateOperatorMemoryManager("op");
                    var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await client.GetOrCreateTree("t",
                        new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                        {
                            BucketSize = 8,
                            UseByteBasedPageSizes = true,
                            PageSizeBytes = 256,
                            Comparer = new PrimitiveListComparer<long>(),
                            KeySerializer = new PrimitiveListKeyContainerSerializer<long>(treeAlloc),
                            ValueSerializer = new PrimitiveListValueContainerSerializer<long>(treeAlloc),
                            MemoryAllocator = treeAlloc
                        });

                    for (long k = 0; k < 300; k++)
                    {
                        await tree.Upsert(k, k * 3);
                    }
                    for (int i = 0; i < 600; i++)
                    {
                        await manager.CacheTable.ForceCleanup();
                    }
                    if (useSpillStore)
                    {
                        await manager.SpillStoreForTests!.FlushAllAsync();
                    }

                    var sync = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;
                    var spilledKeys = sync.SpillVersionKeysForTests;
                    Assert.True(spilledKeys.Count >= 5);

                    // Warm spilledKeys[0] before batch; on SpillStore also race TryWarmPageAsync on spilledKeys[2]
                    // INSIDE BeforeAsyncReadHook while FetchUncachedBatchAsync is in flight!
                    await sync.TryWarmPageAsync(spilledKeys[0]);
                    long racingWarmKey = spilledKeys[2];
                    Task? racingWarmTask = null;
                    var batchReadEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseBatchRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    if (transport != null)
                    {
                        int armed = 1;
                        transport.BeforeAsyncReadHook = async (_, _, _) =>
                        {
                            if (Interlocked.Exchange(ref armed, 0) == 1)
                            {
                                batchReadEntered.TrySetResult();
                                await releaseBatchRead.Task.ConfigureAwait(false);
                            }
                        };
                    }

                    long[] keys = { spilledKeys[0], spilledKeys[1], racingWarmKey, spilledKeys[1], spilledKeys[3] };
                    var results = new IBPlusTreeNode?[keys.Length];
                    try
                    {
                        var fetchTask = sync.FetchUncachedBatchAsync(keys, results).AsTask();
                        if (transport != null)
                        {
                            await batchReadEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                            // Concurrently warm racingWarmKey into cache while FetchUncachedBatchAsync is mid-I/O.
                            racingWarmTask = sync.TryWarmPageAsync(racingWarmKey).AsTask();
                            await racingWarmTask.WaitAsync(TimeSpan.FromSeconds(10));
                            Assert.True(manager.TryPeekCacheEntry(racingWarmKey, out _));
                            releaseBatchRead.TrySetResult();
                        }
                        await fetchTask.WaitAsync(TimeSpan.FromSeconds(10));
                        Assert.All(results, r => Assert.NotNull(r));
                        Assert.Same(results[1], results[3]);
                    }
                    finally
                    {
                        releaseBatchRead.TrySetResult();
                        if (transport != null)
                        {
                            transport.BeforeAsyncReadHook = null;
                        }
                        for (int i = 0; i < results.Length; i++)
                        {
                            results[i]?.Return();
                        }
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task FetchUncachedBatchAsync_SpillStore_ConcurrentAddOrUpdateConflict_ThrowsAndReturnsBothRents()
        {
            using var streamMem = new StreamMemoryManager("spill_fetch_pub_conflict");
            using var meter = new Meter($"spill_fetch_pub_conflict_{Guid.NewGuid():N}");
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
            using (var manager = new StateManagerSync<int>(new StateManagerOptions
            {
                PersistentStorage = persistent,
                CachePageCount = 16,
                MinCachePageCount = 0,
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    BufferBytes = 2L * SpillLayout.ChunkSizeBytes,
                    TransportFactoryForTests = _ => transport
                }
            }, NullLoggerFactory.Instance, meter, "spill_pub_conflict", streamMem))
            {
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                SyncStateClient<RefCountedSpillPayload, BPlusTreeMetadata>? syncClient = null;
                RefCountedSpillPayload? staleDeserialized = null;
                long conflictKey = -1;
                var serializer = new RefCountedSpillPayloadSerializer();
                serializer.OnDeserialized = obj =>
                {
                    if (conflictKey >= 0 && obj.Data.Length == 64 && obj.Data[0] == 0xAA)
                    {
                        staleDeserialized = obj;
                        syncClient!.AddOrUpdate(conflictKey, new RefCountedSpillPayload(new byte[64]));
                    }
                };

                syncClient = (SyncStateClient<RefCountedSpillPayload, BPlusTreeMetadata>)await manager.CreateClientAsync<RefCountedSpillPayload, BPlusTreeMetadata>(
                    "op_conflict",
                    new StateClientOptions<RefCountedSpillPayload> { ValueSerializer = serializer },
                    streamMem.CreateOperatorMemoryManager("op_conflict"));

                long kConflict = syncClient.GetNewPageId();
                long kOk = syncClient.GetNewPageId();
                var dConflict = new byte[64];
                dConflict[0] = 0xAA;
                var dOk = new byte[64];
                dOk[0] = 0xBB;
                syncClient.AddOrUpdate(kConflict, new RefCountedSpillPayload(dConflict));
                syncClient.AddOrUpdate(kOk, new RefCountedSpillPayload(dOk));

                for (int i = 0; i < 64; i++)
                {
                    long k = syncClient.GetNewPageId();
                    syncClient.AddOrUpdate(k, new RefCountedSpillPayload(new byte[64]));
                    await manager.CacheTable.ForceCleanup();
                }
                await manager.SpillStoreForTests!.FlushAllAsync();
                Assert.True(syncClient.HasSpillVersionForTests(kConflict));
                Assert.True(syncClient.HasSpillVersionForTests(kOk));

                conflictKey = kConflict;
                var results = new RefCountedSpillPayload?[2];
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await syncClient.FetchUncachedBatchAsync(new[] { kConflict, kOk }, results));

                Assert.NotNull(staleDeserialized);
                Assert.Equal(0, staleDeserialized!.RentCount);
                Assert.Null(results[0]);
                Assert.Null(results[1]);
                if (syncClient.TryGetCachedValue(kOk, out var cachedOk))
                {
                    Assert.Equal(2, cachedOk!.RentCount);
                    cachedOk.Return();
                    Assert.Equal(1, cachedOk.RentCount);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task StartPrefetchUncachedBatch_CacheTelemetry_CountsMissesExactlyAndIgnoresUnusedDispose()
        {
            using var streamMem = new StreamMemoryManager("spill_prefetch_telemetry");
            string meterName = $"spill_prefetch_telemetry_{Guid.NewGuid():N}";
            using var meter = new Meter(meterName);

            long observedOtelMisses = 0;
            using var listener = new MeterListener();
            listener.InstrumentPublished = (inst, l) =>
            {
                if (inst.Meter == meter && inst.Name == "flowtide_cache_read_misses")
                {
                    l.EnableMeasurementEvents(inst);
                }
            };
            listener.SetMeasurementEventCallback<long>((_, val, _, _) => Volatile.Write(ref observedOtelMisses, val));
            listener.Start();

            using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
            using (var manager = new StateManagerSync<int>(new StateManagerOptions
            {
                PersistentStorage = persistent,
                CachePageCount = 16,
                MinCachePageCount = 0,
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    BufferBytes = 2L * SpillLayout.ChunkSizeBytes,
                    TransportFactoryForTests = _ => new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)
                }
            }, NullLoggerFactory.Instance, meter, "prefetch_telemetry", streamMem))
            {
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = manager.GetOrCreateClient("op");
                var treeAlloc = streamMem.CreateOperatorMemoryManager("op");
                var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await client.GetOrCreateTree("t",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        BucketSize = 8,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = 256,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(treeAlloc),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(treeAlloc),
                        MemoryAllocator = treeAlloc
                    });

                for (long k = 0; k < 400; k++)
                {
                    await tree.Upsert(k, k);
                }
                for (int i = 0; i < 800; i++)
                {
                    await manager.CacheTable.ForceCleanup();
                }
                await manager.SpillStoreForTests!.FlushAllAsync();

                var sync = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;
                var spilledKeys = sync.SpillVersionKeysForTests;
                Assert.True(spilledKeys.Count >= 5, $"Expected >= 5 spilled pages, got {spilledKeys.Count}.");

                // Warm key 0 so it is cached.
                await sync.TryWarmPageAsync(spilledKeys[0]);
                listener.RecordObservableInstruments();
                long otelBefore = Volatile.Read(ref observedOtelMisses);
                long clientBefore = sync.CacheMisses;

                // 1. Start prefetch and dispose WITHOUT completing: must add 0 misses to both counters.
                var unused = sync.StartPrefetchUncachedBatch(new long[] { spilledKeys[1], spilledKeys[2] });
                Assert.NotNull(unused);
                await unused!.DisposeAsync();

                listener.RecordObservableInstruments();
                Assert.Equal(clientBefore, sync.CacheMisses);
                Assert.Equal(otelBefore, Volatile.Read(ref observedOtelMisses));

                // 2. Complete prefetch with 4 unique spilled misses + 1 cached hit + 1 duplicate spilled key -> exact +4 misses.
                long[] batch = { spilledKeys[0], spilledKeys[1], spilledKeys[2], spilledKeys[3], spilledKeys[4], spilledKeys[1] };
                var handle = sync.StartPrefetchUncachedBatch(batch);
                Assert.NotNull(handle);
                var results = new IBPlusTreeNode?[batch.Length];
                await handle!.CompleteAsync(results);
                try
                {
                    Assert.All(results, r => Assert.NotNull(r));
                }
                finally
                {
                    for (int i = 0; i < results.Length; i++)
                    {
                        results[i]?.Return();
                    }
                }

                listener.RecordObservableInstruments();
                Assert.Equal(clientBefore + 4, sync.CacheMisses);
                Assert.Equal(otelBefore + 4, Volatile.Read(ref observedOtelMisses));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task BPlusTreeStaging_ReadAndFreeBufferPagesDirectBatchAsync_RoundTripAndFaultCleanup_ZeroLeak(bool useSpillStore)
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_stg_batch_{useSpillStore}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var streamMem = new StreamMemoryManager($"spill_btree_staging_batch_{useSpillStore}");
                using var meter = new Meter($"spill_btree_staging_{Guid.NewGuid():N}");
                var transport = useSpillStore ? new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true) : null;

                using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
                using (var manager = new StateManagerSync<int>(new StateManagerOptions
                {
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") },
                    CachePageCount = 32,
                    MinCachePageCount = 16,
                    SpillStoreOptions = new SpillStoreOptions
                    {
                        UseSpillStore = useSpillStore,
                        BufferBytes = 2L * SpillLayout.ChunkSizeBytes,
                        TransportFactoryForTests = transport != null ? _ => transport : null
                    }
                }, NullLoggerFactory.Instance, meter, "btree_staging_batch", streamMem))
                {
                    await manager.InitializeAsync();
                    var client = manager.GetOrCreateClient("op");
                    var treeAlloc = streamMem.CreateOperatorMemoryManager("op");
                    var tree = await client.GetOrCreateEphemeralTree("stg",
                        new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                        {
                            BucketSize = 64,
                            Comparer = new PrimitiveListComparer<long>(),
                            KeySerializer = new PrimitiveListKeyContainerSerializer<long>(treeAlloc),
                            ValueSerializer = new PrimitiveListValueContainerSerializer<long>(treeAlloc),
                            MemoryAllocator = treeAlloc
                        });

                    var staging = (IBPlusTreeStaging<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)tree;
                    Assert.Equal(useSpillStore, staging.SupportsBatchBufferPageRead);

                    // 1. Store 40 buffer pages (> 32 sliding window), flush (when SpillStore), and ReadAndFreeBufferPagesDirectBatchAsync.
                    const int pageCount = 40;
                    var pageIds = new long[pageCount];
                    for (int p = 0; p < pageCount; p++)
                    {
                        var kc = new PrimitiveListKeyContainer<long>(treeAlloc);
                        var vc = new PrimitiveListValueContainer<long>(treeAlloc);
                        for (int r = 0; r < 16; r++)
                        {
                            kc.Add(p * 100L + r);
                            vc.Insert(r, p * 1000L + r);
                        }
                        pageIds[p] = staging.StoreBufferPageDirect(kc, vc);
                    }
                    if (useSpillStore)
                    {
                        await manager.SpillStoreForTests!.FlushAllAsync();
                    }

                    var pages = new BPlusTreeBufferPage<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>?[pageCount];
                    await staging.ReadAndFreeBufferPagesDirectBatchAsync(pageIds, pages);
                    try
                    {
                        for (int p = 0; p < pageCount; p++)
                        {
                            Assert.True(pages[p].HasValue);
                            var page = pages[p]!.Value;
                            Assert.Equal(16, page.Keys.Count);
                            Assert.Equal(p * 100L, page.Keys.Get(0));
                            Assert.Equal(p * 1000L + 15, page.Values.Get(15));
                        }
                    }
                    finally
                    {
                        for (int p = 0; p < pageCount; p++)
                        {
                            pages[p]?.Dispose();
                        }
                    }

                    // 2. Mid-batch fault must dispose already-deserialized buffer pages and clear results with 0 native leak.
                    if (transport != null)
                    {
                        var faultIds = new long[6];
                        for (int p = 0; p < 6; p++)
                        {
                            var kc = new PrimitiveListKeyContainer<long>(treeAlloc);
                            var vc = new PrimitiveListValueContainer<long>(treeAlloc);
                            kc.Add(p);
                            vc.Insert(0, p * 7);
                            faultIds[p] = staging.StoreBufferPageDirect(kc, vc);
                        }
                        await manager.SpillStoreForTests!.FlushAllAsync();

                        int reads = 0;
                        transport.BeforeReadHook = (_, _) =>
                        {
                            if (Interlocked.Increment(ref reads) == 4)
                            {
                                throw new IOException("Injected staging batch read failure.");
                            }
                        };

                        var faultPages = new BPlusTreeBufferPage<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>?[6];
                        await Assert.ThrowsAsync<IOException>(async () => await staging.ReadAndFreeBufferPagesDirectBatchAsync(faultIds, faultPages));
                        Assert.All(faultPages, p => Assert.Null(p));
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task BPlusTreeStaging_ReadAndFreeBufferPagesDirectBatchAsync_InvalidNodeType_CallsReturnAndDisposesPriorWrappers()
        {
            using var streamMem = new StreamMemoryManager("spill_btree_staging_invalid_node");
            var treeAlloc = streamMem.CreateOperatorMemoryManager("op");

            var validKc = new PrimitiveListKeyContainer<long>(treeAlloc);
            var validVc = new PrimitiveListValueContainer<long>(treeAlloc);
            validKc.Add(42);
            validVc.Insert(0, 420);
            var validLeaf = new LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(1, validKc, validVc);
            var invalidNonDisposable = new FakeNonDisposableBPlusTreeNode();
            var trailingNonDisposable = new FakeNonDisposableBPlusTreeNode();

            var fakeClient = new CustomBatchDirectStateClient((_, rawNodes, _) =>
            {
                rawNodes[0] = validLeaf;
                rawNodes[1] = invalidNonDisposable;
                rawNodes[2] = trailingNonDisposable;
                return ValueTask.CompletedTask;
            });

            var tree = new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(
                fakeClient,
                new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 64,
                    PageSizeBytes = 4096,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(treeAlloc),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(treeAlloc),
                    MemoryAllocator = treeAlloc
                });

            var results = new BPlusTreeBufferPage<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>?[3];
            // Slot 0 wraps validLeaf into results[0]; slot 1 fails the LeafNode cast with InvalidCastException;
            // catch must dispose results[0] (freeing validLeaf native memory) and call Return() on slots 1 & 2 without throwing.
            await Assert.ThrowsAsync<InvalidCastException>(async () =>
                await tree.ReadAndFreeBufferPagesDirectBatchAsync(new long[] { 1, 2, 3 }, results));

            Assert.All(results, r => Assert.Null(r));
            Assert.Equal(0, invalidNonDisposable.RentCount);
            Assert.Equal(0, trailingNonDisposable.RentCount);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task BatchReadApis_BoundaryArgumentsAndHandleLifecycle_ValidateAndCleanUp()
        {
            using var streamMem = new StreamMemoryManager("spill_batch_boundaries");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] p1 = SpillStoreTestHelpers.MakePattern(4096, 5);
                byte[] p2 = SpillStoreTestHelpers.MakePattern(4096, 6);
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(p1), serializer));
                handle.Write(2, 1, new SerializableObject(new SpillTestPayload(p2), serializer));
                await store.FlushAllAsync();

                // 1. n == 0 and n == 1 fast paths.
                var emptyResults = Array.Empty<SpillTestPayload?>();
                await handle.ReadBatchAsync(ReadOnlyMemory<long>.Empty, serializer, emptyResults);
                var singleResult = new SpillTestPayload?[1];
                await handle.ReadBatchAsync(new long[] { 1 }, serializer, singleResult);
                Assert.Equal(p1, singleResult[0]!.Data);
                await handle.ReadBatchAsync(new long[] { 999 }, serializer, singleResult, allowMissing: true);
                Assert.Null(singleResult[0]);

                // 2. Null & short results / null serializer validation.
                await Assert.ThrowsAsync<ArgumentNullException>(async () =>
                    await handle.ReadBatchAsync(new long[] { 1, 2 }, null!, new SpillTestPayload?[2]));
                await Assert.ThrowsAsync<ArgumentNullException>(async () =>
                    await handle.ReadBatchAsync(new long[] { 1, 2 }, serializer, null!));
                await Assert.ThrowsAsync<ArgumentException>(async () =>
                    await handle.ReadBatchAsync(new long[] { 1, 2 }, serializer, new SpillTestPayload?[1]));

                // 3. EmptyBatchReadHandle validates null args and rejects double CompleteAsync.
                var emptyHandle = handle.StartBatchRead(ReadOnlyMemory<long>.Empty)!;
                await Assert.ThrowsAsync<ArgumentNullException>(async () =>
                    await emptyHandle.CompleteAsync<SpillTestPayload>(null!, emptyResults));
                await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                    await emptyHandle.CompleteAsync(serializer, emptyResults));

                // 4. SpillBatchReadOperation cleans up on invalid args and rejects double CompleteAsync / post-DisposeAsync CompleteAsync.
                var opBadArgs = handle.StartBatchRead(new long[] { 1, 2 })!;
                await Assert.ThrowsAsync<ArgumentNullException>(async () =>
                    await opBadArgs.CompleteAsync(serializer, null!));
                Assert.Equal(0L, store.ScratchPool.InUseBytes);

                var opDouble = handle.StartBatchRead(new long[] { 1, 2 })!;
                var okRes = new SpillTestPayload?[2];
                await opDouble.CompleteAsync(serializer, okRes);
                await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                    await opDouble.CompleteAsync(serializer, okRes));

                var opDisposed = handle.StartBatchRead(new long[] { 1, 2 })!;
                await opDisposed.DisposeAsync();
                await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                    await opDisposed.CompleteAsync(serializer, okRes));
                Assert.Equal(0L, store.ScratchPool.InUseBytes);
            }

            // 5. StateBatchPrefetchHandle null/short args cleanup and double CompleteAsync / post-DisposeAsync rejection.
            using (var meter = new Meter($"spill_prefetch_bounds_{Guid.NewGuid():N}"))
            using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
            using (var manager = new StateManagerSync<int>(new StateManagerOptions
            {
                PersistentStorage = persistent,
                CachePageCount = 16,
                MinCachePageCount = 0,
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    BufferBytes = 2L * SpillLayout.ChunkSizeBytes,
                    TransportFactoryForTests = _ => new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)
                }
            }, NullLoggerFactory.Instance, meter, "prefetch_bounds", streamMem))
            {
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = manager.GetOrCreateClient("op");
                var treeAlloc = streamMem.CreateOperatorMemoryManager("op");
                var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await client.GetOrCreateTree("t",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        BucketSize = 8,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = 256,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(treeAlloc),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(treeAlloc),
                        MemoryAllocator = treeAlloc
                    });

                for (long k = 0; k < 200; k++) await tree.Upsert(k, k);
                for (int i = 0; i < 600; i++) await manager.CacheTable.ForceCleanup();
                await manager.SpillStoreForTests!.FlushAllAsync();

                var sync = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;
                var spilledKeys = sync.SpillVersionKeysForTests;
                Assert.True(spilledKeys.Count >= 2);
                long[] pair = { spilledKeys[0], spilledKeys[1] };

                await Assert.ThrowsAsync<ArgumentNullException>(async () => await sync.FetchUncachedBatchAsync(pair, null!));
                await Assert.ThrowsAsync<ArgumentNullException>(async () => await sync.ReadAndFreeBatchFromTempFileCacheAsync(pair, null!));
                await Assert.ThrowsAsync<ArgumentNullException>(async () => await tree.ReadAndFreeBufferPagesDirectBatchAsync(pair, null!));

                // Default IStateClient.FetchUncachedBatchAsync validates null and short results even when keys is empty.
                IStateClient<IBPlusTreeNode, BPlusTreeMetadata> defaultClient = new CustomBatchDirectStateClient((_, _, _) => ValueTask.CompletedTask);
                await Assert.ThrowsAsync<ArgumentNullException>(async () => await defaultClient.FetchUncachedBatchAsync(ReadOnlyMemory<long>.Empty, null!));
                await Assert.ThrowsAsync<ArgumentException>(async () => await defaultClient.FetchUncachedBatchAsync(pair, new IBPlusTreeNode?[1]));

                var prefNull = sync.StartPrefetchUncachedBatch(pair)!;
                await Assert.ThrowsAsync<ArgumentNullException>(async () => await prefNull.CompleteAsync(null!));
                Assert.Equal(0L, manager.SpillStoreForTests!.ScratchPool.InUseBytes);

                var prefShort = sync.StartPrefetchUncachedBatch(pair)!;
                await Assert.ThrowsAsync<ArgumentException>(async () => await prefShort.CompleteAsync(new IBPlusTreeNode?[1]));
                Assert.Equal(0L, manager.SpillStoreForTests!.ScratchPool.InUseBytes);

                var prefDisposed = sync.StartPrefetchUncachedBatch(pair)!;
                await prefDisposed.DisposeAsync();
                await Assert.ThrowsAsync<ObjectDisposedException>(async () => await prefDisposed.CompleteAsync(new IBPlusTreeNode?[2]));

                var prefDouble = sync.StartPrefetchUncachedBatch(pair)!;
                var res = new IBPlusTreeNode?[2];
                await prefDouble.CompleteAsync(res);
                for (int i = 0; i < res.Length; i++) res[i]?.Return();
                await Assert.ThrowsAsync<ObjectDisposedException>(async () => await prefDouble.CompleteAsync(res));
                Assert.Equal(0L, manager.SpillStoreForTests!.ScratchPool.InUseBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }
    }
}
