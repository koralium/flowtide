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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillStoreAsyncFlusherTests
    {
        [Fact]
        public async Task OverlappedAsyncFlusher_KeepsMultipleChunksInFlight_AndPreservesDataWithZeroLeak()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_flush");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            int currentInFlight = 0;
            int peakInFlight = 0;
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var reachedConcurrency = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.BeforeAsyncWriteHook = async (_, _, ct) =>
            {
                int now = Interlocked.Increment(ref currentInFlight);
                int prev;
                while (now > (prev = Volatile.Read(ref peakInFlight)))
                {
                    Interlocked.CompareExchange(ref peakInFlight, now, prev);
                }
                if (now >= 3)
                {
                    reachedConcurrency.TrySetResult();
                }
                try
                {
                    await gate.Task.WaitAsync(ct).ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Decrement(ref currentInFlight);
                }
            };

            var opts = new SpillStoreOptions { BufferBytes = 32L * 1024 * 1024 };
            const int pageCount = 24;
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                var expected = new byte[pageCount][];
                var keys = new long[pageCount];
                for (int i = 0; i < pageCount; i++)
                {
                    keys[i] = 5000 + i;
                    expected[i] = SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 17));
                    handle.WriteDirect(keys[i], new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                }

                var flushTask = store.FlushAllAsync();
                try
                {
                    await reachedConcurrency.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(Volatile.Read(ref peakInFlight) >= 3, $"Expected >= 3 overlapped async chunk writes in flight, observed {peakInFlight}.");
                }
                finally
                {
                    gate.TrySetResult();
                }
                await flushTask.WaitAsync(TimeSpan.FromSeconds(5));

                var results = new SpillTestPayload?[pageCount];
                await handle.ReadAndFreeDirectBatchAsync(keys, serializer, results);
                for (int i = 0; i < pageCount; i++)
                {
                    Assert.NotNull(results[i]);
                    Assert.Equal(expected[i], results[i]!.Data);
                }
                Assert.False(handle.HasSpilledPages);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_SaturatedWindowCapsAtMaxInFlight_AndStartsNextOnOutOfOrderCompletion()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_saturated_ooo");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            // BufferBytes = 8 MiB => maxInFlight = 2.
            int writeSeq = 0;
            int currentInFlight = 0;
            int peakInFlight = 0;
            var write1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var write2Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var write3Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var write4Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release3 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release4 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            transport.BeforeAsyncWriteHook = async (_, _, ct) =>
            {
                int seq = Interlocked.Increment(ref writeSeq);
                int now = Interlocked.Increment(ref currentInFlight);
                int prev;
                while (now > (prev = Volatile.Read(ref peakInFlight)))
                {
                    Interlocked.CompareExchange(ref peakInFlight, now, prev);
                }
                try
                {
                    switch (seq)
                    {
                        case 1:
                            write1Started.TrySetResult();
                            await release1.Task.WaitAsync(ct).ConfigureAwait(false);
                            break;
                        case 2:
                            write2Started.TrySetResult();
                            await release2.Task.WaitAsync(ct).ConfigureAwait(false);
                            break;
                        case 3:
                            write3Started.TrySetResult();
                            await release3.Task.WaitAsync(ct).ConfigureAwait(false);
                            break;
                        case 4:
                            write4Started.TrySetResult();
                            await release4.Task.WaitAsync(ct).ConfigureAwait(false);
                            break;
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref currentInFlight);
                }
            };

            var opts = new SpillStoreOptions { BufferBytes = 8L * 1024 * 1024 };
            const int pageCount = 16; // 4 full 1 MiB chunks
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                var expected = new byte[pageCount][];
                for (int i = 0; i < pageCount; i++)
                {
                    expected[i] = SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 3));
                    handle.WriteDirect(6000 + i, new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                }

                var flushTask = store.FlushAllAsync();
                try
                {
                    await Task.WhenAll(write1Started.Task, write2Started.Task).WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(2, Volatile.Read(ref peakInFlight));
                    Assert.False(write3Started.Task.IsCompleted);

                    // Release write #2 FIRST (out-of-order): write #3 must start immediately while write #1 stays held!
                    release2.TrySetResult();
                    await write3Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(2, Volatile.Read(ref peakInFlight));
                    Assert.False(write4Started.Task.IsCompleted);

                    // Release write #1: write #4 must enter the freed slot while write #3 is held.
                    release1.TrySetResult();
                    await write4Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(2, Volatile.Read(ref peakInFlight));
                }
                finally
                {
                    release1.TrySetResult();
                    release2.TrySetResult();
                    release3.TrySetResult();
                    release4.TrySetResult();
                }

                await flushTask.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(2, Volatile.Read(ref peakInFlight));
                Assert.Equal(4, Volatile.Read(ref writeSeq));

                for (int i = 0; i < pageCount; i++)
                {
                    Assert.Equal(expected[i], (await handle.ReadAsync(6000 + i, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_NewChunksSealedWhileWriteInFlight_JoinWindowWithoutWaitingForFirstWrite()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_join_window");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            int currentInFlight = 0;
            var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var threeInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseAll = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.BeforeAsyncWriteHook = async (_, _, ct) =>
            {
                int now = Interlocked.Increment(ref currentInFlight);
                if (now >= 1)
                {
                    firstStarted.TrySetResult();
                }
                if (now >= 3)
                {
                    threeInFlight.TrySetResult();
                }
                try
                {
                    await releaseAll.Task.WaitAsync(ct).ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Decrement(ref currentInFlight);
                }
            };

            var opts = new SpillStoreOptions { BufferBytes = 16L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                var expected = new byte[12][];
                for (int i = 0; i < 4; i++)
                {
                    expected[i] = SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 1));
                    handle.WriteDirect(100 + i, new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                }

                var flush1 = store.FlushAllAsync();
                try
                {
                    await firstStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    for (int i = 4; i < 12; i++)
                    {
                        expected[i] = SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 1));
                        handle.WriteDirect(100 + i, new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                    }
                    var flush2 = store.FlushAllAsync();

                    await threeInFlight.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    releaseAll.TrySetResult();
                    await Task.WhenAll(flush1, flush2).WaitAsync(TimeSpan.FromSeconds(5));
                }
                finally
                {
                    releaseAll.TrySetResult();
                }

                for (int i = 0; i < 12; i++)
                {
                    var obj = await handle.ReadAsync(100 + i, serializer);
                    Assert.Equal(expected[i], obj.Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_DrainingToLowWater_ContinuesOverlappedDrainDownToLowWater()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_hysteresis");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            // BufferBytes = 16 MiB => highWater = 12 MiB, lowWater = 8 MiB, maxInFlight = 4.
            int writeSeq = 0;
            int currentInFlight = 0;
            int peakInFlight = 0;
            var fourInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFirstWave = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var writeFiveStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            transport.BeforeAsyncWriteHook = async (_, _, ct) =>
            {
                int seq = Interlocked.Increment(ref writeSeq);
                int now = Interlocked.Increment(ref currentInFlight);
                int prev;
                while (now > (prev = Volatile.Read(ref peakInFlight)))
                {
                    Interlocked.CompareExchange(ref peakInFlight, now, prev);
                }
                try
                {
                    if (seq <= 4)
                    {
                        if (now >= 4)
                        {
                            fourInFlight.TrySetResult();
                        }
                        await releaseFirstWave.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                    else if (seq == 5)
                    {
                        writeFiveStarted.TrySetResult();
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref currentInFlight);
                }
            };

            var opts = new SpillStoreOptions { BufferBytes = 16L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                // 1. Direct wake-predicate check below highWater: HasWakeableQueueWork MUST return false when
                //    drainingToLowWater is false and true when drainingToLowWater is true.
                handle.WriteDirect(1400, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(64 * 1024, 1)), serializer));
                store.SealAnyOpenChunksAndWakeFlusher(forceFlushAll: false);
                Assert.False(store.HasWakeableQueueWork(drainingToLowWater: false));
                Assert.True(store.HasWakeableQueueWork(drainingToLowWater: true));

                // 2. Genuinely gated overlapped hysteresis drain: push past 12 MiB highWater, hold 4 concurrent writes
                //    in flight, release them so InUseBytes drops below 12 MiB (still > 8 MiB lowWater), and assert write #5
                //    starts automatically without FlushAllAsync.
                try
                {
                    for (int i = 0; i < 48; i++)
                    {
                        handle.WriteDirect(1500 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                    }

                    await fourInFlight.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(4, Volatile.Read(ref peakInFlight));
                    releaseFirstWave.TrySetResult();

                    await writeFiveStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                }
                finally
                {
                    releaseFirstWave.TrySetResult();
                }

                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(store.FlushedChunksTotal >= 13);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_SuspendedRunAndNonContiguousPacked_PreserveDataHandleOverwriteAndAbortOnMidRunFault()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_suspended_run_packed");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            const int regularTiles = 24;
            var opts = new SpillStoreOptions
            {
                BufferBytes = 8L * 1024 * 1024,
                MaxLocalDiskBytes = (regularTiles + SpillLayout.DefaultEmergencyReserveTiles) * SpillLayout.TileSizeBytes
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // 1. Genuinely suspended contiguous Run write (3 tiles, 600 KiB): exercises PendingFlushMode.Run + RunLease handoff.
                var runStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseRun = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    runStarted.TrySetResult();
                    await releaseRun.Task.WaitAsync(ct).ConfigureAwait(false);
                };

                byte[] contiguousRun = SpillStoreTestHelpers.MakePattern(600 * 1024, 123);
                handle.Write(950, 1, new SerializableObject(new SpillTestPayload(contiguousRun), serializer));
                var flushRun = store.FlushAllAsync();
                try
                {
                    await runStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(1, transport.ActiveOperations);
                }
                finally
                {
                    releaseRun.TrySetResult();
                }
                await flushRun.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(contiguousRun, (await handle.ReadAsync(950, serializer)).Data);
                Assert.Equal(3, store.TileAllocator.InUseTiles);

                // 2. Overwrite Run key while its async Run write is suspended -> !moved path releases all 3 Run tiles cleanly.
                var runOverwriteStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseRunOverwrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int runWriteArmed = 1;
                transport.BeforeAsyncWriteHook = async (_, len, ct) =>
                {
                    if (len >= 3 * SpillLayout.TileSizeBytes && Interlocked.Exchange(ref runWriteArmed, 0) == 1)
                    {
                        runOverwriteStarted.TrySetResult();
                        await releaseRunOverwrite.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                handle.Write(951, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(600 * 1024, 124)), serializer));
                var flushRunOverwrite = store.FlushAllAsync();
                byte[] replacement = SpillStoreTestHelpers.MakePattern(32 * 1024, 200);
                try
                {
                    await runOverwriteStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    // Overwrite key 951 with a tiny Packed record while the 3-tile Run write is suspended.
                    handle.Write(951, 2, new SerializableObject(new SpillTestPayload(replacement), serializer));
                }
                finally
                {
                    releaseRunOverwrite.TrySetResult();
                }
                await flushRunOverwrite.WaitAsync(TimeSpan.FromSeconds(5));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(replacement, (await handle.ReadAsync(951, serializer)).Data);
                // Key 950 (3 tiles) + key 951 replacement (1 packed tile) = 4 tiles (no leaked Run tiles!).
                Assert.Equal(4, store.TileAllocator.InUseTiles);

                // 3. Fragment disk to exercise WritePackedTileRunsAsync (both suspended success AND mid-run fault rollback).
                transport.BeforeAsyncWriteHook = null;
                handle.ResetTree();
                Assert.Equal(0, store.TileAllocator.InUseTiles);

                var fillPage = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 30);
                for (int i = 0; i < regularTiles; i++)
                {
                    handle.Write(200 + i, 1, new SerializableObject(new SpillTestPayload(fillPage), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(regularTiles, store.TileAllocator.InUseTiles);

                var tailIds = new uint[SpillLayout.DefaultEmergencyReserveTiles];
                var tailGens = new uint[SpillLayout.DefaultEmergencyReserveTiles];
                Assert.True(store.TileAllocator.TryAllocateTiles(
                    tailIds.Length,
                    fromReservation: false,
                    tailIds,
                    tailGens,
                    requireContiguous: true,
                    useEmergencyReserve: true));
                try
                {
                    for (int i = 0; i < regularTiles; i += 2)
                    {
                        handle.Free(200 + i);
                    }

                    // 3a. Non-contiguous 2-tile Packed chunk -> WritePackedTileRunsAsync issues >= 2 write calls.
                    int nonContigCalls = 0;
                    var secondRunGated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseSecondRun = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                    {
                        if (Interlocked.Increment(ref nonContigCalls) == 2)
                        {
                            secondRunGated.TrySetResult();
                            await releaseSecondRun.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };

                    long writesBefore = transport.WriteCalls;
                    byte[] pA = SpillStoreTestHelpers.MakePattern(240 * 1024, 111);
                    byte[] pB = SpillStoreTestHelpers.MakePattern(240 * 1024, 112);
                    handle.Write(901, 1, new SerializableObject(new SpillTestPayload(pA), serializer));
                    handle.Write(902, 1, new SerializableObject(new SpillTestPayload(pB), serializer));
                    var flushNonContig = store.FlushAllAsync();
                    try
                    {
                        await secondRunGated.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    }
                    finally
                    {
                        releaseSecondRun.TrySetResult();
                    }
                    await flushNonContig.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(transport.WriteCalls - writesBefore >= 2, "Non-contiguous packed chunk must issue >= 2 tile-run writes.");
                    Assert.Equal(pA, (await handle.ReadAsync(901, serializer)).Data);
                    Assert.Equal(pB, (await handle.ReadAsync(902, serializer)).Data);

                    // 3b. Mid-run fault on the 2nd tile run of WritePackedTileRunsAsync -> aborts ALL reserved tiles cleanly.
                    int faultCalls = 0;
                    transport.BeforeAsyncWriteHook = (_, _, _) =>
                    {
                        if (Interlocked.Increment(ref faultCalls) == 2)
                        {
                            throw new IOException("Simulated failure on 2nd packed tile run");
                        }
                        return ValueTask.CompletedTask;
                    };

                    int inUseBeforeFault = (int)store.TileAllocator.InUseTiles;
                    handle.Write(903, 1, new SerializableObject(new SpillTestPayload(pA), serializer));
                    handle.Write(904, 1, new SerializableObject(new SpillTestPayload(pB), serializer));
                    await Assert.ThrowsAnyAsync<IOException>(async () =>
                        await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.NotNull(store.TerminalFailure);
                    Assert.Equal(inUseBeforeFault, store.TileAllocator.InUseTiles);
                }
                finally
                {
                    for (int t = 0; t < tailIds.Length; t++)
                    {
                        store.TileAllocator.AbortReservedTile(tailIds[t], tailGens[t]);
                    }
                }
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_SuspendedScatterFallback_HandlesNormalOverwriteFaultRecoveryAndCancelWithZeroLeak()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_scatter_lifecycle");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            const int regularTiles = 24;
            var opts = new SpillStoreOptions
            {
                BufferBytes = 16L * 1024 * 1024,
                MaxLocalDiskBytes = (regularTiles + SpillLayout.DefaultEmergencyReserveTiles) * SpillLayout.TileSizeBytes
            };

            // Helper to set up fragmented disk with 12 alternating free regular tiles and 8 pinned reserve tiles.
            async Task<(uint[] tailIds, uint[] tailGens)> FragmentDiskAsync(SpillStore store, SpillTreeHandle handle)
            {
                transport.BeforeAsyncWriteHook = null;
                var fillPage = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 33);
                for (int i = 0; i < regularTiles; i++)
                {
                    handle.Write(200 + i, 1, new SerializableObject(new SpillTestPayload(fillPage), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));

                var tailIds = new uint[SpillLayout.DefaultEmergencyReserveTiles];
                var tailGens = new uint[SpillLayout.DefaultEmergencyReserveTiles];
                Assert.True(store.TileAllocator.TryAllocateTiles(
                    tailIds.Length,
                    fromReservation: false,
                    tailIds,
                    tailGens,
                    requireContiguous: true,
                    useEmergencyReserve: true));

                for (int i = 0; i < regularTiles; i += 2)
                {
                    handle.Free(200 + i);
                }
                return (tailIds, tailGens);
            }

            static void ReleaseTail(SpillStore store, uint[] tailIds, uint[] tailGens)
            {
                for (int t = 0; t < tailIds.Length; t++)
                {
                    store.TileAllocator.AbortReservedTile(tailIds[t], tailGens[t]);
                }
            }

            // Cases 1-4 inside one store across clean resets/recoveries.
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var (tailIds, tailGens) = await FragmentDiskAsync(store, handle);
                try
                {
                    long baseInUseTiles = store.TileAllocator.InUseTiles; // 12 live regular + 8 pinned reserve = 20

                    // Case 1: Normal suspended async Scatter fallback (2-tile Run -> 2 scatter part writes).
                    int partCalls = 0;
                    var part2Gated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releasePart2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                    {
                        if (Interlocked.Increment(ref partCalls) == 2)
                        {
                            part2Gated.TrySetResult();
                            await releasePart2.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };

                    byte[] runPayload = SpillStoreTestHelpers.MakePattern(380 * 1024, 99);
                    handle.Write(900, 1, new SerializableObject(new SpillTestPayload(runPayload), serializer));
                    var flush1 = store.FlushAllAsync();
                    try
                    {
                        await part2Gated.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(1, transport.ActiveOperations);
                    }
                    finally
                    {
                        releasePart2.TrySetResult();
                    }
                    await flush1.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(1L, store.ScatterFallbackRunsTotal);
                    Assert.Equal(1L, store.ScatterRegistry.ActiveCount);
                    Assert.Equal(baseInUseTiles + 2, store.TileAllocator.InUseTiles);
                    Assert.Equal(runPayload, (await handle.ReadAsync(900, serializer)).Data);
                    handle.Free(900);
                    Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                    Assert.Equal(baseInUseTiles, store.TileAllocator.InUseTiles);

                    // Case 2: Key freed while Scatter write is suspended -> TryConditionalMove == false (!moved) releases scatter & tiles!
                    int moveCalls = 0;
                    var movePart2Gated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseMovePart2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                    {
                        if (Interlocked.Increment(ref moveCalls) == 2)
                        {
                            movePart2Gated.TrySetResult();
                            await releaseMovePart2.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };

                    handle.Write(901, 1, new SerializableObject(new SpillTestPayload(runPayload), serializer));
                    var flush2 = store.FlushAllAsync();
                    try
                    {
                        await movePart2Gated.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        handle.Free(901);
                    }
                    finally
                    {
                        releaseMovePart2.TrySetResult();
                    }
                    await flush2.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.False(handle.ContainsKey(901));
                    Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                    Assert.Equal(baseInUseTiles, store.TileAllocator.InUseTiles);

                    // Case 3: Mid-write IOException on Scatter part 2 -> cleans up scatter descriptor, scratch, lease, and reserved tiles.
                    int faultCalls = 0;
                    transport.BeforeAsyncWriteHook = (_, _, _) =>
                    {
                        if (Interlocked.Increment(ref faultCalls) == 2)
                        {
                            throw new IOException("Simulated Scatter part 2 write fault");
                        }
                        return ValueTask.CompletedTask;
                    };

                    handle.Write(902, 1, new SerializableObject(new SpillTestPayload(runPayload), serializer));
                    await Assert.ThrowsAnyAsync<IOException>(async () =>
                        await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.NotNull(store.TerminalFailure);
                    Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                    Assert.Equal(baseInUseTiles, store.TileAllocator.InUseTiles);
                }
                finally
                {
                    ReleaseTail(store, tailIds, tailGens);
                }

                // Recover from Case 3 fault and test Case 4: Recovery epoch change while Scatter write is suspended.
                transport.BeforeAsyncWriteHook = null;
                handle.ResetTree();
                store.ResetAfterRecovery();
                Assert.Null(store.TerminalFailure);
                Assert.Equal(0, store.TileAllocator.InUseTiles);

                var (tailIds4, tailGens4) = await FragmentDiskAsync(store, handle);
                try
                {
                    int seq4 = 0;
                    var scatterStarted4 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseScatter4 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var recoveryWaiting4 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.OnAfterRecoveryEnterWaitForFlushesForTests = () => recoveryWaiting4.TrySetResult();

                    transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                    {
                        int s = Interlocked.Increment(ref seq4);
                        if (s == 1)
                        {
                            // First write (Packed chunk) waits until Scatter chunk (write #2) starts, then faults epoch.
                            await scatterStarted4.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                            throw new IOException("Trigger epoch fault while Scatter write is in flight");
                        }
                        if (s == 2)
                        {
                            scatterStarted4.TrySetResult();
                            await releaseScatter4.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                        }
                    };

                    // Queue 1 Packed chunk + 1 Scatter Run chunk together so both are in flight concurrently.
                    handle.Write(910, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, 5)), serializer));
                    handle.Write(911, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(380 * 1024, 6)), serializer));
                    var flush4 = store.FlushAllAsync();

                    await scatterStarted4.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    await Assert.ThrowsAnyAsync<IOException>(async () => await flush4.WaitAsync(TimeSpan.FromSeconds(5)));

                    handle.ResetTree();
                    var recoveryTask = Task.Run(() => store.ResetAfterRecovery());
                    try
                    {
                        await recoveryWaiting4.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.False(recoveryTask.IsCompleted);
                    }
                    finally
                    {
                        releaseScatter4.TrySetResult();
                    }

                    await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Null(store.TerminalFailure);
                    Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                    Assert.Equal(tailIds4.Length, store.TileAllocator.InUseTiles);
                }
                finally
                {
                    ReleaseTail(store, tailIds4, tailGens4);
                }
            }

            // Case 5: Shutdown cancellation during suspended Scatter write -> clean unwind with 0 leaks.
            using (var cancelTransport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                var cancelStore = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: cancelTransport);
                var cancelHandle = cancelStore.CreateTreeHandle(SpillPlacementClass.Committing);
                var fillPage = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 34);
                for (int i = 0; i < regularTiles; i++)
                {
                    cancelHandle.Write(200 + i, 1, new SerializableObject(new SpillTestPayload(fillPage), serializer));
                }
                await cancelStore.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));

                var tailIds5 = new uint[SpillLayout.DefaultEmergencyReserveTiles];
                var tailGens5 = new uint[SpillLayout.DefaultEmergencyReserveTiles];
                Assert.True(cancelStore.TileAllocator.TryAllocateTiles(
                    tailIds5.Length,
                    fromReservation: false,
                    tailIds5,
                    tailGens5,
                    requireContiguous: true,
                    useEmergencyReserve: true));
                for (int i = 0; i < regularTiles; i += 2)
                {
                    cancelHandle.Free(200 + i);
                }

                var scatterPart2Hit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var neverComplete = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int cCalls = 0;
                cancelTransport.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    if (Interlocked.Increment(ref cCalls) == 2)
                    {
                        scatterPart2Hit.TrySetResult();
                        await neverComplete.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                cancelHandle.Write(999, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(380 * 1024, 7)), serializer));
                var flush5 = cancelStore.FlushAllAsync();
                await scatterPart2Hit.Task.WaitAsync(TimeSpan.FromSeconds(5));

                cancelHandle.Dispose();
                cancelStore.Dispose();
                try
                {
                    await flush5.WaitAsync(TimeSpan.FromSeconds(5));
                }
                catch (OperationCanceledException)
                {
                }
                Assert.Equal(0, cancelTransport.ActiveOperations);
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_FaultDuringInFlightWrites_DrainsCleanlyWithZeroLeak()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_flush_fault");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            int writeAttempt = 0;
            var secondStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var terminalFailureSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var holdSecondWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            transport.BeforeAsyncWriteHook = async (_, _, ct) =>
            {
                int seq = Interlocked.Increment(ref writeAttempt);
                if (seq == 1)
                {
                    await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                    throw new IOException("Simulated async chunk write failure");
                }
                if (seq == 2)
                {
                    secondStarted.TrySetResult();
                    await holdSecondWrite.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                }
            };

            var opts = new SpillStoreOptions { BufferBytes = 32L * 1024 * 1024 };
            using (var store = new SpillStore(
                alloc,
                opts,
                spillFilePath: null,
                onTerminalFailure: _ => terminalFailureSeen.TrySetResult(),
                transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                for (int i = 0; i < 12; i++)
                {
                    handle.WriteDirect(7000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                }

                var flushTask = store.FlushAllAsync();
                try
                {
                    await secondStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    // Hold write #2 UNTIL write #1's terminal failure callback has actually fired!
                    await terminalFailureSeen.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(transport.ActiveOperations >= 1, "Write #2 must still be actively in flight when write #1 triggers terminal failure.");
                }
                finally
                {
                    holdSecondWrite.TrySetResult();
                }

                await Assert.ThrowsAnyAsync<IOException>(async () => await flushTask.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.NotNull(store.TerminalFailure);
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_UnexpectedTaskCancellation_TriggersTerminalFailureAndRecovers()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_unexpected_cancel");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            // Simulate an async write task completing in Canceled state while store shutdown token is NOT canceled.
            int cancelOnce = 1;
            transport.BeforeAsyncWriteHook = (_, _, _) =>
            {
                if (Interlocked.Exchange(ref cancelOnce, 0) == 1)
                {
                    var tcs = new TaskCompletionSource();
                    tcs.SetCanceled();
                    return new ValueTask(tcs.Task);
                }
                return ValueTask.CompletedTask;
            };

            var opts = new SpillStoreOptions { BufferBytes = 8L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                handle.WriteDirect(7100, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, 1)), serializer));
                await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.IsType<OperationCanceledException>(store.TerminalFailure);
                Assert.Equal(0, store.TileAllocator.InUseTiles);

                handle.ResetTree();
                store.ResetAfterRecovery();
                Assert.Null(store.TerminalFailure);

                byte[] fresh = SpillStoreTestHelpers.MakePattern(200 * 1024, 2);
                handle.WriteDirect(7101, new SerializableObject(new SpillTestPayload(fresh), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(fresh, (await handle.ReadAsync(7101, serializer)).Data);
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_DisposeWhileWritesInFlight_AwaitsDmaCompletionWithZeroLeak()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_dispose_inflight");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            int currentInFlight = 0;
            int resumeVerifiedCount = 0;
            var threeInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWrites = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var disposeEnteredWait = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            transport.BeforeAsyncWriteHook = async (_, _, _) =>
            {
                // Ignore ct to simulate an already-submitted kernel IOCP DMA: buffers and transport MUST stay live until return.
                if (Interlocked.Increment(ref currentInFlight) >= 3)
                {
                    threeInFlight.TrySetResult();
                }
                try
                {
                    await releaseWrites.Task.ConfigureAwait(false);
                    // Side-effect assertions at DMA completion: neither transport nor chunk buffers may have been freed early!
                    Assert.False(transport.IsRetired);
                    Assert.False(transport.IsClosed);
                    Assert.True(streamMem.GetAllocatedMemory() > 0);
                    Interlocked.Increment(ref resumeVerifiedCount);
                }
                finally
                {
                    Interlocked.Decrement(ref currentInFlight);
                }
            };

            var opts = new SpillStoreOptions { BufferBytes = 32L * 1024 * 1024 };
            var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport);
            var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer);
            store.OnBeforeDisposeWaitForFlusherForTests = () => disposeEnteredWait.TrySetResult();

            Task? flushTask = null;
            Task? disposeTask = null;
            try
            {
                for (int i = 0; i < 16; i++)
                {
                    handle.WriteDirect(8000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                }

                flushTask = store.FlushAllAsync();
                await threeInFlight.Task.WaitAsync(TimeSpan.FromSeconds(5));

                disposeTask = Task.Run(() =>
                {
                    handle.Dispose();
                    store.Dispose();
                });

                // Deterministic rendezvous proving Dispose() has cancelled shutdownCts and entered _flusherTask wait.
                await disposeEnteredWait.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(disposeTask.IsCompleted, "Dispose() must wait for all in-flight overlapped writes before freeing pools/transport.");
                Assert.False(transport.IsRetired);
                Assert.False(transport.IsClosed);
                Assert.True(transport.ActiveOperations >= 3);
                Assert.True(streamMem.GetAllocatedMemory() > 0);
            }
            finally
            {
                releaseWrites.TrySetResult();
                if (disposeTask != null)
                {
                    await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));
                }
                else
                {
                    handle.Dispose();
                    store.Dispose();
                }

                if (flushTask != null)
                {
                    try
                    {
                        await flushTask.WaitAsync(TimeSpan.FromSeconds(5));
                    }
                    catch (OperationCanceledException)
                    {
                    }
                }
            }

            Assert.True(Volatile.Read(ref resumeVerifiedCount) >= 3);
            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_AbortFailureDuringShutdownAndDrain_StillAwaitsRemainingDmaReleasesLeasesAndUnblocksRecovery()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_abort_exception_safety");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            // Part 1: Throwing AbortReservedTile on slot 0 during Dispose() must NOT skip awaiting remaining in-flight DMA slots.
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                int writeSeq = 0;
                int resumedOthers = 0;
                var threeInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseOthers = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var disposeEnteredWait = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var abortThrew = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                transport.BeforeAsyncWriteHook = async (_, _, _) =>
                {
                    int seq = Interlocked.Increment(ref writeSeq);
                    if (seq >= 3)
                    {
                        threeInFlight.TrySetResult();
                    }
                    if (seq == 1)
                    {
                        await releaseFirst.Task.ConfigureAwait(false);
                    }
                    else
                    {
                        await releaseOthers.Task.ConfigureAwait(false);
                        Assert.False(transport.IsRetired);
                        Assert.True(streamMem.GetAllocatedMemory() > 0);
                        Interlocked.Increment(ref resumedOthers);
                    }
                };

                var opts = new SpillStoreOptions { BufferBytes = 32L * 1024 * 1024 };
                var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport);
                var handle = store.CreateTreeHandle(SpillPlacementClass.Committing);
                store.OnBeforeDisposeWaitForFlusherForTests = () => disposeEnteredWait.TrySetResult();

                int throwOnce = 1;
                store.OnBeforeAbortReservedTileForTests = _ =>
                {
                    if (Interlocked.Exchange(ref throwOnce, 0) == 1)
                    {
                        abortThrew.TrySetResult();
                        throw new InvalidOperationException("Simulated tile abort invariant violation");
                    }
                };

                Task? flushTask = null;
                Task? disposeTask = null;
                try
                {
                    // 1 Run chunk (tests RunLease inner finally too!) + 2 Packed chunks -> 3 concurrent writes in flight.
                    handle.Write(8100, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(600 * 1024, 1)), serializer));
                    for (int i = 0; i < 8; i++)
                    {
                        handle.Write(8200 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 2))), serializer));
                    }

                    flushTask = store.FlushAllAsync();
                    await threeInFlight.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    disposeTask = Task.Run(() =>
                    {
                        handle.Dispose();
                        store.Dispose();
                    });
                    await disposeEnteredWait.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    // Release write #1 first so it enters shutdown drain and throws inside AbortReservedTileWithHook.
                    releaseFirst.TrySetResult();
                    await abortThrew.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    // Remaining in-flight DMA slots must STILL be awaited before Dispose() returns or frees pools/transport!
                    Assert.False(disposeTask.IsCompleted);
                    Assert.False(transport.IsRetired);
                    Assert.True(transport.ActiveOperations >= 2);
                    Assert.True(streamMem.GetAllocatedMemory() > 0);
                }
                finally
                {
                    releaseFirst.TrySetResult();
                    releaseOthers.TrySetResult();
                    if (disposeTask != null)
                    {
                        await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));
                    }
                    else
                    {
                        handle.Dispose();
                        store.Dispose();
                    }
                    if (flushTask != null)
                    {
                        try { await flushTask.WaitAsync(TimeSpan.FromSeconds(5)); } catch (OperationCanceledException) { }
                    }
                }

                Assert.True(Volatile.Read(ref resumedOthers) >= 2);
                Assert.Equal(0, transport.ActiveOperations);
            }

            // Part 2: Throwing AbortReservedTile during normal fault drain must still decrement _flushingCount and release RunLease so ResetAfterRecovery does not deadlock.
            using (var transport2 = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                int failOnce = 1;
                transport2.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    if (Interlocked.Exchange(ref failOnce, 0) == 1)
                    {
                        await Task.Yield();
                        throw new IOException("Write fault forcing tile abort");
                    }
                };

                var opts2 = new SpillStoreOptions { BufferBytes = 8L * 1024 * 1024 };
                using (var store2 = new SpillStore(alloc, opts2, spillFilePath: null, transportOverride: transport2))
                using (var handle2 = store2.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    int throwAbortOnce = 1;
                    store2.OnBeforeAbortReservedTileForTests = _ =>
                    {
                        if (Interlocked.Exchange(ref throwAbortOnce, 0) == 1)
                        {
                            throw new InvalidOperationException("Simulated abort failure during live drain");
                        }
                    };

                    handle2.Write(8300, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(600 * 1024, 9)), serializer));
                    await Assert.ThrowsAnyAsync<Exception>(async () =>
                        await store2.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5)));

                    // If _flushingCount leaked or RunLease blocked cleanup, ResetAfterRecovery would hang here.
                    handle2.ResetTree();
                    var recoveryTask = Task.Run(() => store2.ResetAfterRecovery());
                    await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Null(store2.TerminalFailure);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Flusher_ResetAfterRecoveryWhileWritesInFlight_DrainsStaleEpochBlocksStalePublishAndReopensCleanly(bool overlappedAsyncWrites)
        {
            using var streamMem = new StreamMemoryManager("spill_recovery_inflight_" + overlappedAsyncWrites);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites);

            int writeAttempt = 0;
            var staleWriteStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var thirdWriteStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseStaleSuccess = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseStaleFault = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var recoveryWaitingForFlushes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            if (overlappedAsyncWrites)
            {
                transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    int seq = Interlocked.Increment(ref writeAttempt);
                    if (seq == 1)
                    {
                        await thirdWriteStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                        throw new IOException("Epoch 0 fault #1");
                    }
                    if (seq == 2)
                    {
                        staleWriteStarted.TrySetResult();
                        // Stale write #2 SUCCEEDS after recovery begins: epochValid MUST block publishing its tiles!
                        await releaseStaleSuccess.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                        return;
                    }
                    if (seq == 3)
                    {
                        thirdWriteStarted.TrySetResult();
                        // Stale write #3 FAULTS after recovery begins: must NOT re-poison epoch 1!
                        await releaseStaleFault.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
                        throw new IOException("Stale epoch 0 fault #3");
                    }
                };
            }
            else
            {
                // Sync worker (Linux production path): hold a single in-flight write while recovery enters drain,
                // then let it succeed -> stale-epoch publish check must abort tiles instead of publishing!
                transport.BeforeWriteHook = (_, _) =>
                {
                    int seq = Interlocked.Increment(ref writeAttempt);
                    if (seq == 1)
                    {
                        staleWriteStarted.TrySetResult();
                        releaseStaleSuccess.Task.Wait(TimeSpan.FromSeconds(5));
                    }
                };
            }

            var opts = new SpillStoreOptions { BufferBytes = 32L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                store.OnAfterRecoveryEnterWaitForFlushesForTests = () => recoveryWaitingForFlushes.TrySetResult();

                int pages = overlappedAsyncWrites ? 12 : 4;
                for (int i = 0; i < pages; i++)
                {
                    handle.WriteDirect(9000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                }

                var flushTask = store.FlushAllAsync();
                if (overlappedAsyncWrites)
                {
                    await Task.WhenAll(staleWriteStarted.Task, thirdWriteStarted.Task).WaitAsync(TimeSpan.FromSeconds(5));
                    await Assert.ThrowsAnyAsync<IOException>(async () => await flushTask.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.NotNull(store.TerminalFailure);
                }
                else
                {
                    await staleWriteStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                }

                long flushedBeforeRecovery = store.FlushedChunksTotal;
                handle.ResetTree();
                var recoveryTask = Task.Run(() => store.ResetAfterRecovery());
                try
                {
                    // Deterministic rendezvous proving ResetAfterRecovery entered Monitor.Wait for _flushingCount == 0.
                    await recoveryWaitingForFlushes.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.False(recoveryTask.IsCompleted, "ResetAfterRecovery must wait for all in-flight flushes to drain.");
                }
                finally
                {
                    releaseStaleSuccess.TrySetResult();
                    releaseStaleFault.TrySetResult();
                }

                await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5));
                if (!overlappedAsyncWrites)
                {
                    await flushTask.WaitAsync(TimeSpan.FromSeconds(5));
                }

                Assert.Null(store.TerminalFailure);
                Assert.Equal(flushedBeforeRecovery, store.FlushedChunksTotal);
                Assert.Equal(0, store.TileAllocator.InUseTiles);

                // New-epoch writes and reads must succeed cleanly with zero stale-epoch poisoning or leaked tiles.
                byte[] fresh = SpillStoreTestHelpers.MakePattern(240 * 1024, 77);
                handle.WriteDirect(9999, new SerializableObject(new SpillTestPayload(fresh), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Null(store.TerminalFailure);
                Assert.Equal(flushedBeforeRecovery + 1, store.FlushedChunksTotal);
                Assert.Equal(fresh, (await handle.ReadAsync(9999, serializer)).Data);
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Flusher_DeadChunksSkippedWithoutDiskWrites_AndFlushAllAsyncWaiterCompletesAtomically(bool overlappedAsyncWrites)
        {
            using var streamMem = new StreamMemoryManager("spill_dead_and_atomic_waiter_" + overlappedAsyncWrites);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites);

            var opts = new SpillStoreOptions { BufferBytes = 32L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                for (int i = 0; i < 8; i++)
                {
                    handle.WriteDirect(3000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                }
                for (int i = 0; i < 8; i++)
                {
                    handle.FreeDirect(3000 + i);
                }

                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(0L, transport.WriteCalls);
                Assert.True(store.SkippedDeadChunksTotal >= 1);

                int injected = 0;
                store.OnAfterFlushQueueEmptyBeforeNotifyForTests = () =>
                {
                    if (Interlocked.Exchange(ref injected, 1) == 0)
                    {
                        handle.WriteDirect(3999, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(64 * 1024, 55)), serializer));
                        store.SealAnyOpenChunksAndWakeFlusher(forceFlushAll: false);
                    }
                };

                handle.WriteDirect(3500, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, 44)), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, Volatile.Read(ref injected));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(true, true)]
        public async Task Flusher_CollectorFaultDuringDrain_SurvivesAndResumesAfterRecovery(bool overlappedAsyncWrites, bool nonIoException)
        {
            using var streamMem = new StreamMemoryManager($"spill_collector_fault_{overlappedAsyncWrites}_{nonIoException}");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites);

            // 48 total tiles (40 regular + 8 reserve): 75% diskTight threshold = 36 tiles.
            var opts = new SpillStoreOptions
            {
                BufferBytes = 32L * 1024 * 1024,
                MaxLocalDiskBytes = (40 + SpillLayout.DefaultEmergencyReserveTiles) * SpillLayout.TileSizeBytes
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                const int tileCount = 36;
                var halfTilePayload = SpillStoreTestHelpers.MakePattern(120 * 1024, seed: 21);
                for (int i = 0; i < tileCount * 2; i++)
                {
                    handle.Write(10_000 + i, 1, new SerializableObject(new SpillTestPayload(halfTilePayload), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(tileCount, store.TileAllocator.LivePackedTiles);

                for (int i = 0; i < tileCount * 2; i += 2)
                {
                    handle.Free(10_000 + i);
                }

                if (nonIoException)
                {
                    store.OnAfterCollectReadBeforeMoveForTests = _ => throw new InvalidOperationException("Simulated non-I/O collector invariant fault");
                }
                else
                {
                    transport.BeforeReadHook = (_, _) => throw new IOException("Simulated collector read I/O fault");
                }

                handle.Write(20_000, 1, new SerializableObject(new SpillTestPayload(halfTilePayload), serializer));
                if (nonIoException)
                {
                    await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                        await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.IsType<InvalidOperationException>(store.TerminalFailure);
                }
                else
                {
                    await Assert.ThrowsAnyAsync<IOException>(async () =>
                        await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.IsType<IOException>(store.TerminalFailure);
                }

                // Clear injected fault, recover, and verify flusher is alive and flushes new-epoch writes cleanly.
                transport.BeforeReadHook = null;
                store.OnAfterCollectReadBeforeMoveForTests = null;
                handle.ResetTree();
                store.ResetAfterRecovery();
                Assert.Null(store.TerminalFailure);

                byte[] fresh = SpillStoreTestHelpers.MakePattern(200 * 1024, seed: 73);
                handle.Write(30_000, 1, new SerializableObject(new SpillTestPayload(fresh), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(3));
                Assert.Equal(fresh, (await handle.ReadAsync(30_000, serializer)).Data);
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_TightMaxLocalDiskBytesWithInFlightOverwrittenChunk_DrainsInsteadOfFalseCapacityFailure()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_tight_disk_inflight");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            int writeSeq = 0;
            var chunk1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var terminalFailureSeen = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);

            transport.BeforeAsyncWriteHook = async (_, _, ct) =>
            {
                if (Interlocked.Increment(ref writeSeq) == 1)
                {
                    chunk1Started.TrySetResult();
                    await releaseChunk1.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            };

            var opts = new SpillStoreOptions
            {
                BufferBytes = 32L * 1024 * 1024,
                MaxLocalDiskBytes = (4 + SpillLayout.DefaultEmergencyReserveTiles) * SpillLayout.TileSizeBytes
            };

            using (var store = new SpillStore(
                alloc,
                opts,
                spillFilePath: null,
                onTerminalFailure: ex =>
                {
                    terminalFailureSeen.TrySetResult(ex);
                    releaseChunk1.TrySetResult();
                },
                transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                var deferredCapacityHit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.OnDeferredCapacityForTests = () => deferredCapacityHit.TrySetResult();

                for (int i = 0; i < 4; i++)
                {
                    handle.WriteDirect(1000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 1))), serializer));
                }
                var flush1 = store.FlushAllAsync();
                try
                {
                    await chunk1Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    for (int i = 0; i < 4; i++)
                    {
                        handle.FreeDirect(1000 + i);
                    }

                    var expected = new byte[4][];
                    for (int i = 0; i < 4; i++)
                    {
                        expected[i] = SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 50));
                        handle.WriteDirect(2000 + i, new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                    }
                    var flush2 = store.FlushAllAsync();

                    // Deterministic rendezvous proving chunk 2 hit DeferredCapacity while chunk 1 was still in flight.
                    await deferredCapacityHit.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.False(terminalFailureSeen.Task.IsCompleted, "Deferred capacity while in-flight writes exist must not trigger terminal failure.");
                    releaseChunk1.TrySetResult();

                    await Task.WhenAll(flush1, flush2).WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Null(store.TerminalFailure);

                    for (int i = 0; i < 4; i++)
                    {
                        Assert.Equal(expected[i], (await handle.ReadAsync(2000 + i, serializer)).Data);
                    }
                }
                finally
                {
                    releaseChunk1.TrySetResult();
                }
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task OverlappedAsyncFlusher_MetadataLimitedTileGrowth_DefersWhileWritesOwnReservedTiles(bool isRunChunk)
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_metadata_defer_" + isRunChunk);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            int writeSeq = 0;
            var chunk1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseChunk1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var terminalFailureSeen = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);

            transport.BeforeAsyncWriteHook = async (_, _, ct) =>
            {
                if (Interlocked.Increment(ref writeSeq) == 1)
                {
                    chunk1Started.TrySetResult();
                    await releaseChunk1.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            };

            var opts = new SpillStoreOptions
            {
                BufferBytes = 32L * 1024 * 1024,
                MetadataBytes = 2L * 1024 * 1024
            };

            using (var store = new SpillStore(
                alloc,
                opts,
                spillFilePath: null,
                onTerminalFailure: ex =>
                {
                    terminalFailureSeen.TrySetResult(ex);
                    releaseChunk1.TrySetResult();
                },
                transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                // Materialize extent 0 and pre-occupy all regular tiles except 4 so chunk 1 consumes the last 4 regular tiles.
                int regularTiles = SpillLayout.TilesPerExtent - SpillLayout.DefaultEmergencyReserveTiles;
                int preOccupiedCount = regularTiles - SpillLayout.TilesPerChunk;
                var preIds = new uint[preOccupiedCount];
                var preGens = new uint[preOccupiedCount];
                Assert.Equal(SpillTileReservationOutcome.Reserved, store.TileAllocator.TryReserveTiles(preOccupiedCount));
                Assert.True(store.TileAllocator.TryAllocateTiles(preOccupiedCount, fromReservation: true, preIds, preGens));
                for (int i = 0; i < preOccupiedCount; i++)
                {
                    store.TileAllocator.PublishTile(
                        preIds[i],
                        SpillTileKind.RunStart,
                        SpillPlacementClass.Committing,
                        SpillLayout.MaxPackedPayloadBytes,
                        preGens[i],
                        liveRecordCount: 1);
                }

                // Pre-grow the tree table so writes for keys 1000..1003 and 2000..2003 need no table metadata,
                // then pin all remaining MetadataBytes so any extent-1 growth throws SpillCapacityException("MetadataBytes").
                for (int i = 0; i < 4; i++)
                {
                    handle.WriteDirect(1000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 1))), serializer));
                }
                for (int i = 0; i < 4; i++)
                {
                    handle.WriteDirect(2000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, (byte)(i + 1))), serializer));
                    handle.FreeDirect(2000 + i);
                }
                // Rewrite chunk 1 cleanly after table warmup.
                for (int i = 0; i < 4; i++)
                {
                    handle.FreeDirect(1000 + i);
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));

                long metadataHold = opts.MetadataBytes - store.MetadataBudget.TotalBytes;
                Assert.True(metadataHold > 0);
                Assert.True(store.MetadataBudget.TryReserveLive(metadataHold));
                try
                {
                    // 1. Write chunk 1 (4 tiles) and gate its async write so those 4 tiles are held in Reserved state.
                    for (int i = 0; i < 4; i++)
                    {
                        handle.WriteDirect(1000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 10))), serializer));
                    }
                    var flush1 = store.FlushAllAsync();
                    try
                    {
                        await chunk1Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                        // 2. Free chunk 1's keys while write #1 is in flight (draining write #1 will return all 4 tiles).
                        for (int i = 0; i < 4; i++)
                        {
                            handle.FreeDirect(1000 + i);
                        }

                        // 3. Register deferred-capacity observer BEFORE submitting chunk 2 (Run WriteDirect seals and
                        //    signals immediately) while extent 0 has 0 regular free tiles and extent 1 growth throws MetadataBytes.
                        var deferredCapacityHit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        store.OnDeferredCapacityForTests = () => deferredCapacityHit.TrySetResult();

                        byte[]? expectedRun = null;
                        byte[][]? expectedPacked = null;
                        if (isRunChunk)
                        {
                            expectedRun = SpillStoreTestHelpers.MakePattern(600 * 1024, 88);
                            handle.WriteDirect(2000, new SerializableObject(new SpillTestPayload(expectedRun), serializer));
                        }
                        else
                        {
                            expectedPacked = new byte[4][];
                            for (int i = 0; i < 4; i++)
                            {
                                expectedPacked[i] = SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 50));
                                handle.WriteDirect(2000 + i, new SerializableObject(new SpillTestPayload(expectedPacked[i]), serializer));
                            }
                        }

                        var flush2 = store.FlushAllAsync();
                        await deferredCapacityHit.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.False(terminalFailureSeen.Task.IsCompleted, "MetadataBytes growth while writes are in flight must defer instead of triggering terminal failure.");
                        releaseChunk1.TrySetResult();

                        await Task.WhenAll(flush1, flush2).WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Null(store.TerminalFailure);

                        if (isRunChunk)
                        {
                            Assert.Equal(expectedRun, (await handle.ReadAsync(2000, serializer)).Data);
                        }
                        else
                        {
                            for (int i = 0; i < 4; i++)
                            {
                                Assert.Equal(expectedPacked![i], (await handle.ReadAsync(2000 + i, serializer)).Data);
                            }
                        }
                    }
                    finally
                    {
                        releaseChunk1.TrySetResult();
                    }
                }
                finally
                {
                    store.MetadataBudget.ReleaseLive(metadataHold);
                    for (int i = 0; i < preOccupiedCount; i++)
                    {
                        store.TileAllocator.ReleaseExclusiveTile(preIds[i], preGens[i]);
                    }
                }
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_SustainedOverlappedChurn_TriggersOpportunisticCollection()
        {
            using var streamMem = new StreamMemoryManager("spill_overlapped_opportunistic_collect");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            // Pin write #1 continuously in slot 1 AND slide-gate writes #2..#22 across slots 2..8:
            // write k >= 2 only finishes AFTER write k+1 has entered BeforeAsyncWriteHook, guaranteeing every
            // churn write enters inFlight (never completes inline) and drains via DrainCompletedFlushes while inFlight.Count >= 2.
            bool holdFirstChurnWrite = false;
            int churnWriteSeq = 0;
            object slideLock = new object();
            TaskCompletionSource? prevSlideGate = null;
            var write1Pinned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWrite1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var collectorEnteredWhileInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            transport.BeforeAsyncWriteHook = async (_, _, ct) =>
            {
                if (!Volatile.Read(ref holdFirstChurnWrite))
                {
                    return;
                }
                int seq = Interlocked.Increment(ref churnWriteSeq);
                if (seq == 1)
                {
                    write1Pinned.TrySetResult();
                    await releaseWrite1.Task.WaitAsync(ct).ConfigureAwait(false);
                }
                else
                {
                    TaskCompletionSource? myGate = null;
                    TaskCompletionSource? toRelease = null;
                    lock (slideLock)
                    {
                        if (Volatile.Read(ref holdFirstChurnWrite))
                        {
                            myGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            toRelease = prevSlideGate;
                            prevSlideGate = myGate;
                        }
                    }
                    toRelease?.TrySetResult();
                    if (myGate != null)
                    {
                        await myGate.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                }
            };

            // Unbounded MaxLocalDiskBytes (= 0), BufferBytes = 32 MiB (highWater = 24 MiB, maxInFlight = 8).
            // Queueing 22 sparse chunks stays below 24 MiB highWater while exceeding BackgroundCollectChunkInterval (16).
            var opts = new SpillStoreOptions { BufferBytes = 32L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Seed 40 packed tiles (120 x 80 KiB -> 3 records/tile).
                var payload = SpillStoreTestHelpers.MakePattern(80 * 1024, seed: 41);
                for (int i = 0; i < 120; i++)
                {
                    handle.Write(40_000 + i, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(store.TileAllocator.LivePackedTiles >= 32);

                // Free 2 of every 3 records -> tiles drop to ~33% live (< 50% opportunistic threshold).
                for (int i = 0; i < 120; i++)
                {
                    if ((i % 3) != 0)
                    {
                        handle.Free(40_000 + i);
                    }
                }

                store.OnAfterCollectReadBeforeMoveForTests = _ =>
                {
                    if (Volatile.Read(ref holdFirstChurnWrite) && !releaseWrite1.Task.IsCompleted)
                    {
                        collectorEnteredWhileInFlight.TrySetResult();
                    }
                };

                Volatile.Write(ref holdFirstChurnWrite, true);
                try
                {
                    var sparseChunkPayload = SpillStoreTestHelpers.MakePattern(8 * 1024, seed: 42);
                    for (int c = 0; c < 22; c++)
                    {
                        handle.Write(50_000 + c, 1, new SerializableObject(new SpillTestPayload(sparseChunkPayload), serializer));
                        store.SealAnyOpenChunksAndWakeFlusher(forceFlushAll: false);
                    }
                    var flushTask = store.FlushAllAsync();

                    await write1Pinned.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    // Opportunistic collection MUST run inside DrainCompletedFlushes while write #1 is STILL pinned in flight!
                    await collectorEnteredWhileInFlight.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(transport.ActiveOperations >= 1, "Write #1 must still be in flight when opportunistic collection runs.");

                    lock (slideLock)
                    {
                        Volatile.Write(ref holdFirstChurnWrite, false);
                        prevSlideGate?.TrySetResult();
                        prevSlideGate = null;
                    }
                    releaseWrite1.TrySetResult();
                    await flushTask.WaitAsync(TimeSpan.FromSeconds(5));
                }
                finally
                {
                    lock (slideLock)
                    {
                        Volatile.Write(ref holdFirstChurnWrite, false);
                        prevSlideGate?.TrySetResult();
                        prevSlideGate = null;
                    }
                    releaseWrite1.TrySetResult();
                }

                Assert.True(store.CollectedTilesTotal > 0, $"Expected opportunistic collector to reclaim fragmented tiles under sustained overlap, observed {store.CollectedTilesTotal}.");
            }

            Assert.Equal(0, transport.ActiveOperations);
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task NonDeclinableRentChunkBuffer_PreservesUnrelatedOpenChunkWhileFlusherBusy_AndSealsWhenFlusherIdle()
        {
            using var streamMem = new StreamMemoryManager("spill_rent_pressure_release");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true);

            // Part 1: Budget = 4 MiB (4 chunks). Committing holds 1 open chunk; StagingBuffer saturates remaining 3 chunks
            // while write #1 is gated -> non-declinable WriteDirect must wait for StagingBuffer flush WITHOUT sealing Committing's open chunk!
            int writeSeq = 0;
            var write1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWrite1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var rentEnteredWait = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var opts = new SpillStoreOptions { BufferBytes = 4L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                // 1a. Warm up stale _chunkReturnedSignal permits via normal flushes first (exercises stale-permit drain too!).
                for (int i = 0; i < 40; i++)
                {
                    staging.WriteDirect(100 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                staging.ResetTree();

                // Install async write gate AFTER warm-up so write #1 gates the pressure-release phase.
                transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    if (Interlocked.Increment(ref writeSeq) == 1)
                    {
                        write1Started.TrySetResult();
                        await releaseWrite1.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                // 1b. Open 1 half-empty Committing chunk (1 MiB in use).
                byte[] commitData = SpillStoreTestHelpers.MakePattern(32 * 1024, 88);
                committing.Write(60_000, 1, new SerializableObject(new SpillTestPayload(commitData), serializer));
                Assert.True(store.HasOpenChunkForTests(SpillPlacementClass.Committing));

                // 1c. Fill 3 full StagingBuffer chunks (3 MiB -> 4/4 MiB budget saturated, flusher busy with write #1 gated).
                for (int i = 0; i < 12; i++)
                {
                    staging.WriteDirect(61_000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                }
                await write1Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // 1d. Trigger non-declinable WriteDirect while budget is 4/4 full and flusher is busy -> blocks in RentChunkBuffer.
                store.OnBeforeRentChunkBufferWaitForTests = () => rentEnteredWait.TrySetResult();
                byte[] extraData = SpillStoreTestHelpers.MakePattern(240 * 1024, 99);
                var writerTask = Task.Run(() =>
                    staging.WriteDirect(62_000, new SerializableObject(new SpillTestPayload(extraData), serializer)));

                try
                {
                    // Deterministic rendezvous proving writerTask actually ran RentChunkBuffer's hasPendingWork check and entered wait.
                    await rentEnteredWait.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    // Committing's open chunk MUST still be open (not prematurely sealed while flusher already has pending work!).
                    Assert.True(store.HasOpenChunkForTests(SpillPlacementClass.Committing));

                    releaseWrite1.TrySetResult();
                    await writerTask.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(store.HasOpenChunkForTests(SpillPlacementClass.Committing));
                }
                finally
                {
                    releaseWrite1.TrySetResult();
                }

                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(commitData, (await committing.ReadAsync(60_000, serializer)).Data);
                Assert.Equal(extraData, (await staging.ReadAsync(62_000, serializer)).Data);
                staging.ResetTree();
            }

            using (var transport2 = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            using (var store2 = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = 3L * 1024 * 1024 }, spillFilePath: null, transportOverride: transport2))
            using (var committing2 = store2.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var ephemeral2 = store2.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            using (var staging2 = store2.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                committing2.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(32 * 1024, 1)), serializer));
                ephemeral2.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(32 * 1024, 2)), serializer));
                staging2.WriteDirect(3, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(32 * 1024, 3)), serializer));

                // All 3 MiB of ChunkPool are held by 3 open chunks with 0 queued/in-flight work.
                Assert.Equal(3L * 1024 * 1024, store2.ChunkPool.InUseBytes);
                Assert.Equal(0L, store2.FlushedChunksTotal);

                // A Run-sized non-declinable WriteDirect needs a fresh chunk -> must seal open chunks and wait for flusher!
                byte[] runData = SpillStoreTestHelpers.MakePattern(600 * 1024, 4);
                staging2.WriteDirect(4, new SerializableObject(new SpillTestPayload(runData), serializer));
                Assert.True(store2.FlushedChunksTotal >= 1, "Idle RentChunkBuffer fallback must seal open chunks to free buffer budget.");
                Assert.Equal(runData, (await staging2.ReadAsync(4, serializer)).Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_RealFileTransport_CoversPackedRunScatterCollectorDeepCleanCommitWalkAndRecovery()
        {
            string dir = Path.Combine(Path.GetTempPath(), $"spill_async_flusher_real_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill_real.bin");
            try
            {
                using var streamMem = new StreamMemoryManager("spill_async_flusher_real");
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                var opts = new SpillStoreOptions { BufferBytes = 32L * 1024 * 1024 };

                using (var store = new SpillStore(alloc, opts, filePath))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
                    {
                        Assert.True(store.Transport.SupportsOverlappedAsyncWrites, "Windows real-file transport must enable overlapped async writes.");
                    }

                    // 1. Sub-tile Packed pages (small 16 KiB + 120 KiB), multi-tile Run pages (600 KiB), and Scatter page (> 1 MiB).
                    const int packedCount = 32;
                    var packedExpected = new Dictionary<long, byte[]>();
                    for (int i = 0; i < packedCount; i++)
                    {
                        int len = (i % 2 == 0) ? 16 * 1024 : 120 * 1024;
                        byte[] data = SpillStoreTestHelpers.MakePattern(len, (byte)(i + 7));
                        packedExpected[4000 + i] = data;
                        handle.Write(4000 + i, 1, new SerializableObject(new SpillTestPayload(data), serializer));
                    }

                    byte[] runExpected = SpillStoreTestHelpers.MakePattern(600 * 1024, 91);
                    handle.Write(4500, 1, new SerializableObject(new SpillTestPayload(runExpected), serializer));

                    byte[] scatterExpected = SpillStoreTestHelpers.MakePattern(1200 * 1024, 92);
                    handle.Write(4600, 1, new SerializableObject(new SpillTestPayload(scatterExpected), serializer));

                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.True(store.FlushedChunksTotal > 0);
                    Assert.Equal(1L, store.ScatterRegistry.ActiveCount);

                    // 2. Verify Packed sub-tile reads, Run read, Scatter read, and BeginCommitWalk.
                    Assert.Equal(runExpected, (await handle.ReadAsync(4500, serializer)).Data);
                    Assert.Equal(scatterExpected, (await handle.ReadAsync(4600, serializer)).Data);

                    var walkKeys = new long[] { 4000, 4001, 4500, 4600 };
                    using (var walk = handle.BeginCommitWalk(walkKeys))
                    {
                        using var owned0 = await walk.ReadOwnedAsync(4000, 1);
                        Assert.True(owned0.Memory.Span.SequenceEqual(packedExpected[4000]));
                        using var ownedRun = await walk.ReadOwnedAsync(4500, 1);
                        Assert.True(ownedRun.Memory.Span.SequenceEqual(runExpected));
                        using var ownedScatter = await walk.ReadOwnedAsync(4600, 1);
                        Assert.True(ownedScatter.Memory.Span.SequenceEqual(scatterExpected));
                    }

                    // 3. Free half of packed pages to create fragmentation, run Collector pass + IdleDeepClean truncation.
                    for (int i = 0; i < packedCount; i += 2)
                    {
                        handle.Free(4000 + i);
                    }
                    store.RunCollectorPass();
                    store.IdleDeepClean();

                    for (int i = 1; i < packedCount; i += 2)
                    {
                        Assert.Equal(packedExpected[4000 + i], (await handle.ReadAsync(4000 + i, serializer)).Data);
                    }

                    // 4. ResetTree + ResetAfterRecovery reopens a fresh spill file on the real OS transport.
                    handle.ResetTree();
                    store.ResetAfterRecovery();
                    Assert.Null(store.TerminalFailure);
                    Assert.Equal(0, store.TileAllocator.InUseTiles);

                    byte[] postRecovery = SpillStoreTestHelpers.MakePattern(200 * 1024, 155);
                    handle.Write(4999, 1, new SerializableObject(new SpillTestPayload(postRecovery), serializer));
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.Equal(postRecovery, (await handle.ReadAsync(4999, serializer)).Data);
                    handle.Free(4999);
                    store.IdleDeepClean();
                }

                // After dispose, no spill files (neither original nor recovery-reopened) may remain in dir.
                Assert.Empty(Directory.GetFiles(dir));
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Flusher_FlushAllAsyncFastPath_CompletesPreExistingIdleWaiters(bool overlappedAsyncWrites)
        {
            using var streamMem = new StreamMemoryManager("spill_flushall_fastpath_" + overlappedAsyncWrites);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites);

            // BufferBytes = 16 MiB (highWater = 12 MiB) so below-high-water sealed chunks stay warm unless _forceFlushAll is set.
            var opts = new SpillStoreOptions { BufferBytes = 16L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                var flusherParkedAfterZero = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseFlusher = new ManualResetEventSlim(false);
                int parkOnce = 1;
                store.OnAfterFlushingCountZeroForTests = () =>
                {
                    if (Interlocked.Exchange(ref parkOnce, 0) == 1)
                    {
                        flusherParkedAfterZero.TrySetResult();
                        releaseFlusher.Wait(TimeSpan.FromSeconds(5));
                    }
                };

                // 1. Write 1 chunk and start flush1; flusher finishes chunk 1, decrements _flushingCount to 0,
                //    and parks BEFORE re-entering Step 2 to capture _flushIdleWaiters.
                handle.WriteDirect(70_000, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(64 * 1024, 19)), serializer));
                var flush1 = store.FlushAllAsync();
                try
                {
                    await flusherParkedAfterZero.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.False(flush1.IsCompleted);

                    // 2. Call flush2 on the exact fast path (_flushQueue.Count == 0 && _flushingCount == 0):
                    //    flush2 clears _forceFlushAll = 0 and MUST atomically complete flush1's pre-existing idle waiter!
                    var flush2 = store.FlushAllAsync();
                    Assert.True(flush2.IsCompletedSuccessfully);

                    // 3. Seal a below-high-water chunk BEFORE releasing the flusher: if flush2 failed to drain flush1's
                    //    waiter, the flusher will see _flushQueue.Count == 1 with _forceFlushAll == 0 and sleep forever.
                    handle.WriteDirect(70_001, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(64 * 1024, 20)), serializer));
                    store.SealAnyOpenChunksAndWakeFlusher(forceFlushAll: false);
                }
                finally
                {
                    releaseFlusher.Set();
                }

                await flush1.WaitAsync(TimeSpan.FromSeconds(2));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Flusher_ConcurrentDisposeAndResetAfterRecovery_SerializesCleanlyWithZeroLeak(bool overlappedAsyncWrites)
        {
            using var streamMem = new StreamMemoryManager("spill_dispose_recovery_race_" + overlappedAsyncWrites);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var opts = new SpillStoreOptions { BufferBytes = 8L * 1024 * 1024 };

            // Scenario 1: Owned real-file ResetAfterRecovery parked inside _recoveryLock/_collectorLock/_fileLengthLock
            // right before _tileAllocator.TryTruncateTrailingFreeExtents while Dispose() reaches teardown.
            // Without _recoveryLock serialization in Dispose(), Dispose() disposes _tileAllocator (dropping TotalTiles to 0)
            // and frees native pools underneath ResetAfterRecovery before blocking on _fileLengthLock.
            string dir = Path.Combine(Path.GetTempPath(), $"spill_dispose_recovery_{overlappedAsyncWrites}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill.bin");
            try
            {
                var store = new SpillStore(alloc, opts, filePath);
                var handle = store.CreateTreeHandle(SpillPlacementClass.Committing);
                var recoveryInCriticalSection = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var disposeReadyToTeardown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseRecovery = new ManualResetEventSlim(false);
                long allocatorTilesAtResume = -1;
                long allocatedMemoryAtResume = -1;

                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(200 * 1024, 11)), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(store.TileAllocator.TotalTiles > 0);
                handle.ResetTree();

                store.OnAfterRecoveryEnteredCriticalSectionForTests = () =>
                {
                    recoveryInCriticalSection.TrySetResult();
                    releaseRecovery.Wait(TimeSpan.FromSeconds(5));
                    allocatorTilesAtResume = store.TileAllocator.TotalTiles;
                    allocatedMemoryAtResume = streamMem.GetAllocatedMemory();
                };
                store.OnAfterDisposeFlusherJoinedForTests = () => disposeReadyToTeardown.TrySetResult();

                var recoveryTask = Task.Run(() => store.ResetAfterRecovery());
                Task? disposeTask = null;
                try
                {
                    await recoveryInCriticalSection.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    disposeTask = Task.Run(() =>
                    {
                        handle.Dispose();
                        store.Dispose();
                    });
                    await disposeReadyToTeardown.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    // Give Dispose a brief window to race into teardown if _recoveryLock serialization were missing.
                    SpinWait.SpinUntil(() => disposeTask.IsCompleted || store.TileAllocator.TotalTiles == 0, 50);
                    Assert.False(disposeTask.IsCompleted, "Dispose() must wait for ResetAfterRecovery() to exit _recoveryLock.");
                    Assert.True(store.TileAllocator.TotalTiles > 0, "Dispose() must not dispose _tileAllocator while ResetAfterRecovery() holds _recoveryLock.");
                }
                finally
                {
                    releaseRecovery.Set();
                }

                await Task.WhenAll(recoveryTask, disposeTask!).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref allocatorTilesAtResume) > 0);
                Assert.True(Volatile.Read(ref allocatedMemoryAtResume) > 0);
                Assert.Empty(Directory.GetFiles(dir));
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }

            // Scenario 2: Active RunCollectorPass parked inside _collectorLock (without holding _fileLengthLock)
            // while Dispose() reaches teardown. Without _collectorLock serialization in Dispose(), Dispose() completes
            // and retires transport/pools underneath the running collector pass!
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites))
            {
                var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport);
                var handle = store.CreateTreeHandle(SpillPlacementClass.Committing);
                var collectorInLock = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var disposeReadyToTeardown = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseCollector = new ManualResetEventSlim(false);
                bool retiredAtCollectorResume = true;
                long allocatedMemoryAtCollectorResume = -1;

                var halfTile = SpillStoreTestHelpers.MakePattern(120 * 1024, 31);
                for (int i = 0; i < 8; i++)
                {
                    handle.Write(50 + i, 1, new SerializableObject(new SpillTestPayload(halfTile), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                for (int i = 0; i < 8; i += 2)
                {
                    handle.Free(50 + i);
                }

                int parkCollectorOnce = 1;
                store.OnAfterCollectReadBeforeMoveForTests = _ =>
                {
                    if (Interlocked.Exchange(ref parkCollectorOnce, 0) == 1)
                    {
                        collectorInLock.TrySetResult();
                        releaseCollector.Wait(TimeSpan.FromSeconds(5));
                        retiredAtCollectorResume = transport.IsRetired;
                        allocatedMemoryAtCollectorResume = streamMem.GetAllocatedMemory();
                    }
                };
                store.OnAfterDisposeFlusherJoinedForTests = () => disposeReadyToTeardown.TrySetResult();

                var collectTask = Task.Run(() => store.RunCollectorPass());
                Task? disposeTask = null;
                try
                {
                    await collectorInLock.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    disposeTask = Task.Run(() =>
                    {
                        handle.Dispose();
                        store.Dispose();
                    });
                    await disposeReadyToTeardown.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    SpinWait.SpinUntil(() => disposeTask.IsCompleted || transport.IsRetired, 50);
                    Assert.False(disposeTask.IsCompleted, "Dispose() must wait for RunCollectorPass() to exit _collectorLock.");
                    Assert.False(transport.IsRetired, "Dispose() must not retire transport while RunCollectorPass() holds _collectorLock.");
                    Assert.True(streamMem.GetAllocatedMemory() > 0);
                }
                finally
                {
                    releaseCollector.Set();
                }

                await Task.WhenAll(collectTask, disposeTask!).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(retiredAtCollectorResume);
                Assert.True(Volatile.Read(ref allocatedMemoryAtCollectorResume) > 0);
                Assert.Equal(0, transport.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Flusher_ForegroundScatterWriteWhileChunkFlushing_WaitsOrDeclinesInsteadOfFalseCapacityFailure(bool overlappedAsyncWrites)
        {
            using var streamMem = new StreamMemoryManager("spill_scatter_vs_inflight_flush_" + overlappedAsyncWrites);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            // Part 1 & 2: Tight MaxLocalDiskBytes = 5 regular tiles + 8 emergency reserve.
            // A 4-tile background chunk in flight leaves 1 regular free tile; a 5-tile (> 1 MiB) foreground Scatter write
            // must wait (non-declinable) or decline cleanly (declinable) instead of triggering terminal failure.
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites))
            {
                int gateChunkWrite = 0;
                var chunkStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                if (overlappedAsyncWrites)
                {
                    transport.BeforeAsyncWriteHook = async (_, len, ct) =>
                    {
                        if (len == SpillLayout.ChunkSizeBytes && Interlocked.Exchange(ref gateChunkWrite, 0) == 1)
                        {
                            chunkStarted.TrySetResult();
                            await releaseChunk.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };
                }
                else
                {
                    transport.BeforeWriteHook = (_, len) =>
                    {
                        if (len == SpillLayout.ChunkSizeBytes && Interlocked.Exchange(ref gateChunkWrite, 0) == 1)
                        {
                            chunkStarted.TrySetResult();
                            releaseChunk.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                        }
                    };
                }

                var opts = new SpillStoreOptions
                {
                    BufferBytes = 8L * 1024 * 1024,
                    MaxLocalDiskBytes = (5 + SpillLayout.DefaultEmergencyReserveTiles) * SpillLayout.TileSizeBytes
                };

                using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    // Part 1: Non-declinable 5-tile Scatter (> 1 MiB) waits for gated 4-tile chunk whose keys were freed.
                    Volatile.Write(ref gateChunkWrite, 1);
                    for (int i = 0; i < 4; i++)
                    {
                        handle.Write(100 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 1))), serializer));
                    }
                    var flush1 = store.FlushAllAsync();
                    byte[] scatterPayload = SpillStoreTestHelpers.MakePattern(1200 * 1024, 77);
                    Task? scatterTask = null;
                    try
                    {
                        await chunkStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        for (int i = 0; i < 4; i++)
                        {
                            handle.Free(100 + i);
                        }

                        var scatterWaiting = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        store.OnForegroundScatterWaitingForFlushesForTests = () => scatterWaiting.TrySetResult();

                        scatterTask = Task.Run(() =>
                            handle.WriteDirect(500, new SerializableObject(new SpillTestPayload(scatterPayload), serializer)));

                        // Deterministic rendezvous proving non-declinable Scatter waited on in-flight flush instead of failing!
                        await scatterWaiting.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.False(scatterTask.IsFaulted, $"Non-declinable Scatter must wait for in-flight flush instead of faulting: {scatterTask.Exception?.GetBaseException()}");
                        Assert.Null(store.TerminalFailure);
                    }
                    finally
                    {
                        store.OnForegroundScatterWaitingForFlushesForTests = null;
                        releaseChunk.TrySetResult();
                        try
                        {
                            await Task.WhenAll(flush1, scatterTask ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(10));
                        }
                        catch
                        {
                            // Preserve body failure after joining background tasks.
                        }
                    }

                    await Task.WhenAll(flush1, scatterTask!).WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Null(store.TerminalFailure);
                    Assert.Equal(scatterPayload, (await handle.ReadAsync(500, serializer)).Data);
                    handle.FreeDirect(500);
                    Assert.Equal(0, store.TileAllocator.InUseTiles);

                    // Part 2: Declinable 5-tile Scatter while 4-tile chunk is in flight -> declines gracefully without poisoning TerminalFailure!
                    chunkStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    Volatile.Write(ref gateChunkWrite, 1);
                    for (int i = 0; i < 4; i++)
                    {
                        handle.Write(200 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 10))), serializer));
                    }
                    var flush2 = store.FlushAllAsync();
                    try
                    {
                        await chunkStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        for (int i = 0; i < 4; i++)
                        {
                            handle.Free(200 + i);
                        }

                        var declined = Assert.Throws<SpillAdmissionDeclinedException>(() =>
                        {
                            using (CodecWorkspacePool.EnterDeclinableScope())
                            {
                                handle.Write(501, 1, new SerializableObject(new SpillTestPayload(scatterPayload), serializer));
                            }
                        });
                        Assert.Equal("MaxLocalDiskBytes", declined.BudgetName);
                        Assert.Null(store.TerminalFailure);
                    }
                    finally
                    {
                        releaseChunk.TrySetResult();
                        try
                        {
                            await flush2.WaitAsync(TimeSpan.FromSeconds(10));
                        }
                        catch
                        {
                            // Preserve body failure after joining flush task.
                        }
                    }

                    await flush2.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Null(store.TerminalFailure);
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            // Part 3: Tight MetadataBytes allowing 1 extent, 5 regular tiles left; 4-tile chunk in flight ->
            // declinable 5-tile Scatter must decline cleanly and non-declinable 5-tile Scatter must wait instead of failing on extent-1 MetadataBytes growth!
            using (var transport2 = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites))
            {
                int gateChunkWrite2 = 0;
                var chunkStarted2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseChunk2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                if (overlappedAsyncWrites)
                {
                    transport2.BeforeAsyncWriteHook = async (_, len, ct) =>
                    {
                        if (len == SpillLayout.ChunkSizeBytes && Interlocked.Exchange(ref gateChunkWrite2, 0) == 1)
                        {
                            chunkStarted2.TrySetResult();
                            await releaseChunk2.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };
                }
                else
                {
                    transport2.BeforeWriteHook = (_, len) =>
                    {
                        if (len == SpillLayout.ChunkSizeBytes && Interlocked.Exchange(ref gateChunkWrite2, 0) == 1)
                        {
                            chunkStarted2.TrySetResult();
                            releaseChunk2.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                        }
                    };
                }

                var opts2 = new SpillStoreOptions
                {
                    BufferBytes = 8L * 1024 * 1024,
                    MetadataBytes = 2L * 1024 * 1024
                };

                using (var store2 = new SpillStore(alloc, opts2, spillFilePath: null, transportOverride: transport2))
                using (var handle2 = store2.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    // Pre-occupy 256 - 8 - 5 = 243 tiles in extent 0 so 5 regular tiles remain.
                    int preOccupied = SpillLayout.TilesPerExtent - SpillLayout.DefaultEmergencyReserveTiles - 5;
                    var preIds = new uint[preOccupied];
                    var preGens = new uint[preOccupied];
                    Assert.Equal(SpillTileReservationOutcome.Reserved, store2.TileAllocator.TryReserveTiles(preOccupied));
                    Assert.True(store2.TileAllocator.TryAllocateTiles(preOccupied, fromReservation: true, preIds, preGens));
                    for (int i = 0; i < preOccupied; i++)
                    {
                        store2.TileAllocator.PublishTile(preIds[i], SpillTileKind.RunStart, SpillPlacementClass.Committing, SpillLayout.MaxPackedPayloadBytes, preGens[i], liveRecordCount: 1);
                    }

                    // Warm up tree table and leave ~2 KiB headroom for scatter descriptor (too small for a 4 KiB extent!).
                    for (int i = 0; i < 4; i++)
                    {
                        handle2.Write(300 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                        handle2.Free(300 + i);
                    }
                    handle2.Write(600, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, 9)), serializer));
                    handle2.Free(600);
                    handle2.Write(601, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, 10)), serializer));
                    handle2.Free(601);
                    await store2.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));

                    int extentMetaBytes = SpillMetadataBudget.PredictAllocatedBytes(SpillLayout.TilesPerExtent * SpillTileAllocator.TileMetadataSizeBytes);
                    int scatterListBytes = SpillMetadataBudget.PredictAllocatedBytes(5 * sizeof(uint));
                    long metadataHold = opts2.MetadataBytes - store2.MetadataBudget.TotalBytes - scatterListBytes;
                    Assert.True(metadataHold > 0 && scatterListBytes < extentMetaBytes);
                    Assert.True(store2.MetadataBudget.TryReserveLive(metadataHold));

                    try
                    {
                        Volatile.Write(ref gateChunkWrite2, 1);
                        for (int i = 0; i < 4; i++)
                        {
                            handle2.Write(300 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 20))), serializer));
                        }
                        var flush3 = store2.FlushAllAsync();
                        byte[] scatterPayload = SpillStoreTestHelpers.MakePattern(1200 * 1024, 99);
                        Task? scatterTask2 = null;
                        try
                        {
                            await chunkStarted2.Task.WaitAsync(TimeSpan.FromSeconds(5));
                            for (int i = 0; i < 4; i++)
                            {
                                handle2.Free(300 + i);
                            }

                            // Declinable 5-tile Scatter under tight MetadataBytes while chunk is in flight must decline cleanly without poisoning TerminalFailure.
                            Assert.Throws<SpillAdmissionDeclinedException>(() =>
                            {
                                using (CodecWorkspacePool.EnterDeclinableScope())
                                {
                                    handle2.Write(601, 1, new SerializableObject(new SpillTestPayload(scatterPayload), serializer));
                                }
                            });
                            Assert.Null(store2.TerminalFailure);

                            var scatterWaiting2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            store2.OnForegroundScatterWaitingForFlushesForTests = () => scatterWaiting2.TrySetResult();

                            scatterTask2 = Task.Run(() =>
                                handle2.WriteDirect(600, new SerializableObject(new SpillTestPayload(scatterPayload), serializer)));

                            await scatterWaiting2.Task.WaitAsync(TimeSpan.FromSeconds(5));
                            Assert.False(scatterTask2.IsFaulted, $"Non-declinable Scatter under MetadataBytes pressure must wait for in-flight flush: {scatterTask2.Exception?.GetBaseException()}");
                            Assert.Null(store2.TerminalFailure);
                        }
                        finally
                        {
                            store2.OnForegroundScatterWaitingForFlushesForTests = null;
                            releaseChunk2.TrySetResult();
                            try
                            {
                                await Task.WhenAll(flush3, scatterTask2 ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(10));
                            }
                            catch
                            {
                                // Preserve body failure before outer metadata/tile cleanup.
                            }
                        }

                        await Task.WhenAll(flush3, scatterTask2!).WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Null(store2.TerminalFailure);
                        Assert.Equal(scatterPayload, (await handle2.ReadAsync(600, serializer)).Data);
                    }
                    finally
                    {
                        store2.MetadataBudget.ReleaseLive(metadataHold);
                        for (int i = 0; i < preOccupied; i++)
                        {
                            store2.TileAllocator.ReleaseExclusiveTile(preIds[i], preGens[i]);
                        }
                    }
                }
                Assert.Equal(0, transport2.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Flusher_ForegroundScatterReservation_ChunkDrainsAfterFailedAttemptBeforeFlushCountRead_RetriesAdmission(bool overlappedAsyncWrites)
        {
            using var streamMem = new StreamMemoryManager("spill_scatter_completion_race_" + overlappedAsyncWrites);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            // Part 1: Tight MaxLocalDiskBytes — background chunk completes and decrements _flushingCount to 0
            // AFTER TryReserveTiles returns Impossible and BEFORE foreground checks _flushingCount.
            // Both non-declinable WriteDirect and declinable Write must detect the intervening completion and retry.
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites))
            {
                int gateChunkWrite = 0;
                var chunkStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                if (overlappedAsyncWrites)
                {
                    transport.BeforeAsyncWriteHook = async (_, len, ct) =>
                    {
                        if (len == SpillLayout.ChunkSizeBytes && Interlocked.Exchange(ref gateChunkWrite, 0) == 1)
                        {
                            chunkStarted.TrySetResult();
                            await releaseChunk.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };
                }
                else
                {
                    transport.BeforeWriteHook = (_, len) =>
                    {
                        if (len == SpillLayout.ChunkSizeBytes && Interlocked.Exchange(ref gateChunkWrite, 0) == 1)
                        {
                            chunkStarted.TrySetResult();
                            releaseChunk.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                        }
                    };
                }

                var opts = new SpillStoreOptions
                {
                    BufferBytes = 8L * 1024 * 1024,
                    MaxLocalDiskBytes = (5 + SpillLayout.DefaultEmergencyReserveTiles) * SpillLayout.TileSizeBytes
                };

                using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var maxDiskCases = new (bool Declinable, int InterceptOnAttempt, long KeyBase, long ScatterKey, byte Seed)[]
                    {
                        (false, 1, 100, 500, 77),
                        (false, 2, 150, 502, 79),
                        (true, 1, 200, 501, 88)
                    };
                    foreach (var testCase in maxDiskCases)
                    {
                        bool declinable = testCase.Declinable;
                        int interceptOnAttempt = testCase.InterceptOnAttempt;
                        chunkStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        var reservationFailed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        var resumeReservation = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        var flushingCountZero = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                        int impossibleCount = 0;
                        long keyBase = testCase.KeyBase;
                        long scatterKey = testCase.ScatterKey;
                        byte[] payload = SpillStoreTestHelpers.MakePattern(1200 * 1024, testCase.Seed);
                        Task? flush = null;
                        Task? foreground = null;

                        store.OnAfterFlushingCountZeroForTests = () => flushingCountZero.TrySetResult();
                        store.OnAfterForegroundScatterReservationAttemptForTests = outcome =>
                        {
                            if (outcome == SpillTileReservationOutcome.Impossible &&
                                Interlocked.Increment(ref impossibleCount) == interceptOnAttempt)
                            {
                                reservationFailed.TrySetResult();
                                resumeReservation.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                            }
                        };

                        try
                        {
                            Volatile.Write(ref gateChunkWrite, 1);
                            for (int i = 0; i < 4; i++)
                            {
                                handle.Write(keyBase + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 1))), serializer));
                            }
                            flush = store.FlushAllAsync();
                            await chunkStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                            for (int i = 0; i < 4; i++)
                            {
                                handle.Free(keyBase + i);
                            }

                            foreground = Task.Run(() =>
                            {
                                if (declinable)
                                {
                                    using (CodecWorkspacePool.EnterDeclinableScope())
                                    {
                                        handle.Write(scatterKey, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                                    }
                                }
                                else
                                {
                                    handle.WriteDirect(scatterKey, new SerializableObject(new SpillTestPayload(payload), serializer));
                                }
                            });

                            await reservationFailed.Task.WaitAsync(TimeSpan.FromSeconds(5));
                            releaseChunk.TrySetResult();
                            await flushingCountZero.Task.WaitAsync(TimeSpan.FromSeconds(5));
                            Assert.True(store.TileAllocator.FreeTiles - SpillLayout.DefaultEmergencyReserveTiles >= 5);
                            resumeReservation.TrySetResult();

                            await Task.WhenAll(flush, foreground).WaitAsync(TimeSpan.FromSeconds(5));
                            Assert.Null(store.TerminalFailure);
                            Assert.Equal(payload, (await handle.ReadAsync(scatterKey, serializer)).Data);
                            if (declinable)
                            {
                                handle.Free(scatterKey);
                            }
                            else
                            {
                                handle.FreeDirect(scatterKey);
                            }
                            Assert.Equal(0, store.TileAllocator.InUseTiles);
                        }
                        finally
                        {
                            store.OnAfterFlushingCountZeroForTests = null;
                            store.OnAfterForegroundScatterReservationAttemptForTests = null;
                            releaseChunk.TrySetResult();
                            resumeReservation.TrySetResult();
                            try
                            {
                                await Task.WhenAll(flush ?? Task.CompletedTask, foreground ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(10));
                            }
                            catch
                            {
                                // Preserve test failure after joining tasks.
                            }
                        }
                    }
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            // Part 2: Tight MetadataBytes — background chunk completes and decrements _flushingCount to 0
            // AFTER TryReserveTiles throws SpillCapacityException and BEFORE foreground checks _flushingCount.
            using (var transport2 = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites))
            {
                int gateChunkWrite2 = 0;
                var chunkStarted2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseChunk2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                if (overlappedAsyncWrites)
                {
                    transport2.BeforeAsyncWriteHook = async (_, len, ct) =>
                    {
                        if (len == SpillLayout.ChunkSizeBytes && Interlocked.Exchange(ref gateChunkWrite2, 0) == 1)
                        {
                            chunkStarted2.TrySetResult();
                            await releaseChunk2.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                    };
                }
                else
                {
                    transport2.BeforeWriteHook = (_, len) =>
                    {
                        if (len == SpillLayout.ChunkSizeBytes && Interlocked.Exchange(ref gateChunkWrite2, 0) == 1)
                        {
                            chunkStarted2.TrySetResult();
                            releaseChunk2.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                        }
                    };
                }

                var opts2 = new SpillStoreOptions
                {
                    BufferBytes = 8L * 1024 * 1024,
                    MetadataBytes = 2L * 1024 * 1024
                };

                using (var store2 = new SpillStore(alloc, opts2, spillFilePath: null, transportOverride: transport2))
                using (var handle2 = store2.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    int preOccupied = SpillLayout.TilesPerExtent - SpillLayout.DefaultEmergencyReserveTiles - 5;
                    var preIds = new uint[preOccupied];
                    var preGens = new uint[preOccupied];
                    Assert.Equal(SpillTileReservationOutcome.Reserved, store2.TileAllocator.TryReserveTiles(preOccupied));
                    Assert.True(store2.TileAllocator.TryAllocateTiles(preOccupied, fromReservation: true, preIds, preGens));
                    for (int i = 0; i < preOccupied; i++)
                    {
                        store2.TileAllocator.PublishTile(preIds[i], SpillTileKind.RunStart, SpillPlacementClass.Committing, SpillLayout.MaxPackedPayloadBytes, preGens[i], liveRecordCount: 1);
                    }

                    for (int i = 0; i < 4; i++)
                    {
                        handle2.Write(300 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                        handle2.Free(300 + i);
                    }
                    handle2.Write(600, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, 9)), serializer));
                    handle2.Free(600);
                    handle2.Write(601, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, 10)), serializer));
                    handle2.Free(601);
                    handle2.Write(602, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, 11)), serializer));
                    handle2.Free(602);
                    await store2.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));

                    int extentMetaBytes = SpillMetadataBudget.PredictAllocatedBytes(SpillLayout.TilesPerExtent * SpillTileAllocator.TileMetadataSizeBytes);
                    int scatterListBytes = SpillMetadataBudget.PredictAllocatedBytes(5 * sizeof(uint));
                    long metadataHold = opts2.MetadataBytes - store2.MetadataBudget.TotalBytes - scatterListBytes;
                    Assert.True(metadataHold > 0 && scatterListBytes < extentMetaBytes);
                    Assert.True(store2.MetadataBudget.TryReserveLive(metadataHold));

                    try
                    {
                        var metaCases = new (bool Declinable, int InterceptOnAttempt, long ScatterKey, byte Seed)[]
                        {
                            (false, 1, 600, 99),
                            (false, 2, 602, 105),
                            (true, 1, 601, 111)
                        };
                        foreach (var testCase in metaCases)
                        {
                            bool declinable = testCase.Declinable;
                            int interceptOnAttempt = testCase.InterceptOnAttempt;
                            chunkStarted2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            releaseChunk2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            var exceptionCaught = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            var resumeCatch = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            var flushingCountZero2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            int exceptionCount = 0;
                            long scatterKey = testCase.ScatterKey;
                            byte[] payload = SpillStoreTestHelpers.MakePattern(1200 * 1024, testCase.Seed);
                            Task? flush = null;
                            Task? foreground = null;

                            store2.OnAfterFlushingCountZeroForTests = () => flushingCountZero2.TrySetResult();
                            store2.OnAfterForegroundScatterReservationCapacityExceptionForTests = () =>
                            {
                                if (Interlocked.Increment(ref exceptionCount) == interceptOnAttempt)
                                {
                                    exceptionCaught.TrySetResult();
                                    resumeCatch.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                                }
                            };

                            try
                            {
                                Volatile.Write(ref gateChunkWrite2, 1);
                                for (int i = 0; i < 4; i++)
                                {
                                    handle2.Write(300 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 20))), serializer));
                                }
                                flush = store2.FlushAllAsync();
                                await chunkStarted2.Task.WaitAsync(TimeSpan.FromSeconds(5));
                                for (int i = 0; i < 4; i++)
                                {
                                    handle2.Free(300 + i);
                                }

                                foreground = Task.Run(() =>
                                {
                                    if (declinable)
                                    {
                                        using (CodecWorkspacePool.EnterDeclinableScope())
                                        {
                                            handle2.Write(scatterKey, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                                        }
                                    }
                                    else
                                    {
                                        handle2.WriteDirect(scatterKey, new SerializableObject(new SpillTestPayload(payload), serializer));
                                    }
                                });

                                await exceptionCaught.Task.WaitAsync(TimeSpan.FromSeconds(5));
                                releaseChunk2.TrySetResult();
                                await flushingCountZero2.Task.WaitAsync(TimeSpan.FromSeconds(5));
                                Assert.True(store2.TileAllocator.FreeTiles - SpillLayout.DefaultEmergencyReserveTiles >= 5);
                                resumeCatch.TrySetResult();

                                await Task.WhenAll(flush, foreground).WaitAsync(TimeSpan.FromSeconds(5));
                                Assert.Null(store2.TerminalFailure);
                                Assert.Equal(payload, (await handle2.ReadAsync(scatterKey, serializer)).Data);
                                if (declinable)
                                {
                                    handle2.Free(scatterKey);
                                }
                                else
                                {
                                    handle2.FreeDirect(scatterKey);
                                }
                            }
                            finally
                            {
                                store2.OnAfterFlushingCountZeroForTests = null;
                                store2.OnAfterForegroundScatterReservationCapacityExceptionForTests = null;
                                releaseChunk2.TrySetResult();
                                resumeCatch.TrySetResult();
                                try
                                {
                                    await Task.WhenAll(flush ?? Task.CompletedTask, foreground ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(10));
                                }
                                catch
                                {
                                    // Preserve test failure before outer cleanup.
                                }
                            }
                        }
                    }
                    finally
                    {
                        store2.MetadataBudget.ReleaseLive(metadataHold);
                        for (int i = 0; i < preOccupied; i++)
                        {
                            store2.TileAllocator.ReleaseExclusiveTile(preIds[i], preGens[i]);
                        }
                    }
                }
                Assert.Equal(0, transport2.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Flusher_ForegroundScatterReservation_FlushPublishesIntoAlreadySweptClass_RestartsCollection(bool overlappedAsyncWrites)
        {
            using var streamMem = new StreamMemoryManager("spill_scatter_sweep_completion_" + overlappedAsyncWrites);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            // Part 1: Tight MaxLocalDiskBytes — a background flush publishes compactable Committing tiles and
            // drains _flushingCount to 0 while EphemeralTree is swept (after Committing already returned 0 gain).
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites))
            {
                var opts = new SpillStoreOptions
                {
                    BufferBytes = 8L * 1024 * 1024,
                    MaxLocalDiskBytes = (10 + SpillLayout.DefaultEmergencyReserveTiles) * SpillLayout.TileSizeBytes
                };
                using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
                using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
                using (var ephemeral = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    committing.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(120 * 1024, 1)), serializer));
                    ephemeral.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(120 * 1024, 2)), serializer));
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(2, store.TileAllocator.LivePackedTiles);

                    var chunkStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseChunk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var flushingZero = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int collectReads = 0;

                    if (overlappedAsyncWrites)
                    {
                        transport.BeforeAsyncWriteHook = async (_, len, ct) =>
                        {
                            if (len == SpillLayout.ChunkSizeBytes)
                            {
                                chunkStarted.TrySetResult();
                                await releaseChunk.Task.WaitAsync(ct).ConfigureAwait(false);
                            }
                        };
                    }
                    else
                    {
                        transport.BeforeWriteHook = (_, len) =>
                        {
                            if (len == SpillLayout.ChunkSizeBytes)
                            {
                                chunkStarted.TrySetResult();
                                releaseChunk.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                            }
                        };
                    }

                    store.OnAfterFlushingCountZeroForTests = () => flushingZero.TrySetResult();
                    store.OnAfterCollectReadBeforeMoveForTests = _ =>
                    {
                        if (Interlocked.Increment(ref collectReads) == 2)
                        {
                            // Committing sweep already finished with 0 gain; finish flush while EphemeralTree is swept.
                            releaseChunk.TrySetResult();
                            flushingZero.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                        }
                    };

                    Task? flush = null;
                    Task? foreground = null;
                    try
                    {
                        for (int i = 0; i < 8; i++)
                        {
                            committing.Write(100 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(100 * 1024, (byte)(i + 3))), serializer));
                        }
                        flush = store.FlushAllAsync();
                        await chunkStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        for (int i = 0; i < 8; i += 2)
                        {
                            committing.Free(100 + i);
                        }
                        Assert.Equal(4, store.TileAllocator.FreeTiles - SpillLayout.DefaultEmergencyReserveTiles);

                        var payload = SpillStoreTestHelpers.MakePattern(1200 * 1024, 99);
                        foreground = Task.Run(() => committing.WriteDirect(500, new SerializableObject(new SpillTestPayload(payload), serializer)));
                        await foreground.WaitAsync(TimeSpan.FromSeconds(10));
                        await flush.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.True(collectReads >= 2);
                        Assert.True(flushingZero.Task.IsCompletedSuccessfully);
                        Assert.Null(store.TerminalFailure);
                        Assert.Equal(payload, (await committing.ReadAsync(500, serializer)).Data);
                        committing.FreeDirect(500);
                    }
                    finally
                    {
                        store.OnAfterCollectReadBeforeMoveForTests = null;
                        store.OnAfterFlushingCountZeroForTests = null;
                        releaseChunk.TrySetResult();
                        try
                        {
                            await Task.WhenAll(flush ?? Task.CompletedTask, foreground ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(10));
                        }
                        catch
                        {
                            // Preserve body failure after joining background tasks.
                        }
                    }
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            // Part 2: Tight MetadataBytes — same mid-sweep publication into Committing during EphemeralTree sweep
            // must restart collection instead of letting Step 2 propagate SpillCapacityException("MetadataBytes").
            using (var transport2 = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites))
            {
                var opts2 = new SpillStoreOptions
                {
                    BufferBytes = 8L * 1024 * 1024,
                    MetadataBytes = 2L * 1024 * 1024
                };
                using (var store2 = new SpillStore(alloc, opts2, spillFilePath: null, transportOverride: transport2))
                using (var committing2 = store2.CreateTreeHandle(SpillPlacementClass.Committing))
                using (var ephemeral2 = store2.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    // Pre-occupy 256 - 8 - 10 = 238 tiles in extent 0 so 10 regular tiles remain.
                    int preOccupied = SpillLayout.TilesPerExtent - SpillLayout.DefaultEmergencyReserveTiles - 10;
                    var preIds = new uint[preOccupied];
                    var preGens = new uint[preOccupied];
                    Assert.Equal(SpillTileReservationOutcome.Reserved, store2.TileAllocator.TryReserveTiles(preOccupied));
                    Assert.True(store2.TileAllocator.TryAllocateTiles(preOccupied, fromReservation: true, preIds, preGens));
                    for (int i = 0; i < preOccupied; i++)
                    {
                        store2.TileAllocator.PublishTile(preIds[i], SpillTileKind.RunStart, SpillPlacementClass.Committing, SpillLayout.MaxPackedPayloadBytes, preGens[i], liveRecordCount: 1);
                    }

                    // Warm up tree tables so metadata headroom is deterministic.
                    for (int i = 0; i < 8; i++)
                    {
                        committing2.Write(100 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(100 * 1024, (byte)(i + 1))), serializer));
                        committing2.Free(100 + i);
                    }
                    committing2.Write(500, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, 9)), serializer));
                    committing2.Free(500);
                    committing2.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(120 * 1024, 1)), serializer));
                    ephemeral2.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(120 * 1024, 2)), serializer));
                    await store2.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(2, store2.TileAllocator.LivePackedTiles);

                    int extentMetaBytes = SpillMetadataBudget.PredictAllocatedBytes(SpillLayout.TilesPerExtent * SpillTileAllocator.TileMetadataSizeBytes);
                    int scatterListBytes = SpillMetadataBudget.PredictAllocatedBytes(5 * sizeof(uint));
                    long metadataHold = opts2.MetadataBytes - store2.MetadataBudget.TotalBytes - scatterListBytes;
                    Assert.True(metadataHold > 0 && scatterListBytes < extentMetaBytes);
                    Assert.True(store2.MetadataBudget.TryReserveLive(metadataHold));

                    var chunkStarted2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseChunk2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var flushingZero2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int collectReads2 = 0;
                    Task? flush2 = null;
                    Task? foreground2 = null;

                    if (overlappedAsyncWrites)
                    {
                        transport2.BeforeAsyncWriteHook = async (_, len, ct) =>
                        {
                            if (len == SpillLayout.ChunkSizeBytes)
                            {
                                chunkStarted2.TrySetResult();
                                await releaseChunk2.Task.WaitAsync(ct).ConfigureAwait(false);
                            }
                        };
                    }
                    else
                    {
                        transport2.BeforeWriteHook = (_, len) =>
                        {
                            if (len == SpillLayout.ChunkSizeBytes)
                            {
                                chunkStarted2.TrySetResult();
                                releaseChunk2.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                            }
                        };
                    }

                    store2.OnAfterFlushingCountZeroForTests = () => flushingZero2.TrySetResult();
                    store2.OnAfterCollectReadBeforeMoveForTests = _ =>
                    {
                        if (Interlocked.Increment(ref collectReads2) == 2)
                        {
                            releaseChunk2.TrySetResult();
                            flushingZero2.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                        }
                    };

                    try
                    {
                        for (int i = 0; i < 8; i++)
                        {
                            committing2.Write(100 + i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(100 * 1024, (byte)(i + 20))), serializer));
                        }
                        flush2 = store2.FlushAllAsync();
                        await chunkStarted2.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        for (int i = 0; i < 8; i += 2)
                        {
                            committing2.Free(100 + i);
                        }
                        Assert.Equal(4, store2.TileAllocator.FreeTiles - SpillLayout.DefaultEmergencyReserveTiles);

                        var payload = SpillStoreTestHelpers.MakePattern(1200 * 1024, 105);
                        foreground2 = Task.Run(() => committing2.WriteDirect(500, new SerializableObject(new SpillTestPayload(payload), serializer)));
                        await foreground2.WaitAsync(TimeSpan.FromSeconds(10));
                        await flush2.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.True(collectReads2 >= 2);
                        Assert.True(flushingZero2.Task.IsCompletedSuccessfully);
                        Assert.Null(store2.TerminalFailure);
                        Assert.Equal(payload, (await committing2.ReadAsync(500, serializer)).Data);
                        committing2.FreeDirect(500);
                    }
                    finally
                    {
                        store2.OnAfterCollectReadBeforeMoveForTests = null;
                        store2.OnAfterFlushingCountZeroForTests = null;
                        releaseChunk2.TrySetResult();
                        try
                        {
                            await Task.WhenAll(flush2 ?? Task.CompletedTask, foreground2 ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(10));
                        }
                        catch
                        {
                            // Preserve body failure before outer cleanup.
                        }
                        store2.MetadataBudget.ReleaseLive(metadataHold);
                        for (int i = 0; i < preOccupied; i++)
                        {
                            store2.TileAllocator.ReleaseExclusiveTile(preIds[i], preGens[i]);
                        }
                    }
                }
                Assert.Equal(0, transport2.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task Flusher_ForegroundScatterReservation_CollectorLockedStep2DetectsInterveningFlushCompletion_RetriesAdmission(bool overlappedAsyncWrites)
        {
            using var streamMem = new StreamMemoryManager("spill_scatter_step2_retry_guard_" + overlappedAsyncWrites);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: overlappedAsyncWrites))
            {
                var opts = new SpillStoreOptions
                {
                    BufferBytes = 8L * 1024 * 1024,
                    MaxLocalDiskBytes = (6 + SpillLayout.DefaultEmergencyReserveTiles) * SpillLayout.TileSizeBytes
                };

                using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
                using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
                using (var ephemeral = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    // Occupy 2 of 6 regular tiles across 2 classes (120 KiB each): maxPossibleGain = 1 >= neededGain (1),
                    // so Step 1 returns Declined and runs the fair multi-class sweep with 0 gain before reaching Step 2.
                    committing.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(120 * 1024, 1)), serializer));
                    ephemeral.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(120 * 1024, 2)), serializer));
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(2, store.TileAllocator.LivePackedTiles);
                    Assert.Equal(4, store.TileAllocator.FreeTiles - SpillLayout.DefaultEmergencyReserveTiles);

                    int step2Intercepted = 0;
                    int collectReads = 0;
                    store.OnAfterCollectReadBeforeMoveForTests = _ => Interlocked.Increment(ref collectReads);
                    store.OnAfterForegroundScatterReservationAttemptForTests = outcome =>
                    {
                        if (outcome == SpillTileReservationOutcome.Impossible && Interlocked.Exchange(ref step2Intercepted, 1) == 0)
                        {
                            // Reached Step 2 after zero-gain multi-class sweep with _flushingCount == 0;
                            // now run and complete a background flush + free an existing record before Step 2 checks completion sequence.
                            ephemeral.Free(1);
                            committing.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, 5)), serializer));
                            committing.Free(2);
                            store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                            Assert.True(store.TileAllocator.FreeTiles - SpillLayout.DefaultEmergencyReserveTiles >= 5);
                        }
                    };

                    try
                    {
                        var payload = SpillStoreTestHelpers.MakePattern(1200 * 1024, 42);
                        await Task.Run(() => committing.WriteDirect(500, new SerializableObject(new SpillTestPayload(payload), serializer)))
                            .WaitAsync(TimeSpan.FromSeconds(10));

                        Assert.Equal(1, Volatile.Read(ref step2Intercepted));
                        Assert.True(Volatile.Read(ref collectReads) >= 2);
                        Assert.Null(store.TerminalFailure);
                        Assert.Equal(payload, (await committing.ReadAsync(500, serializer)).Data);
                        committing.FreeDirect(500);
                    }
                    finally
                    {
                        store.OnAfterForegroundScatterReservationAttemptForTests = null;
                        store.OnAfterCollectReadBeforeMoveForTests = null;
                    }
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_NonContiguousPackedChunk_SubmitsSubRunsConcurrentlyAndDrainsOnFault()
        {
            using var streamMem = new StreamMemoryManager("spill_parallel_noncontig_runs");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            // Part 1: Checkerboard free tiles (even indices free, odd occupied -> 64 free >= 8 emergency reserve + 4, 0 contiguous runs).
            // A single 4-tile packed chunk must get 4 isolated non-contiguous tiles and submit all 4 sub-runs in parallel.
            const int totalTiles = 128;
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                var opts = new SpillStoreOptions
                {
                    BufferBytes = 4L * 1024 * 1024,
                    MaxLocalDiskBytes = totalTiles * SpillLayout.TileSizeBytes
                };
                using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
                using (var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
                {
                    // Occupy all 128 tiles, then punch isolated 1-tile holes at every even index (0, 2, 4, ..., 126).
                    Assert.Equal(SpillTileReservationOutcome.Reserved, store.TileAllocator.TryReserveTiles(totalTiles, useEmergencyReserve: true));
                    uint[] preIds = new uint[totalTiles];
                    uint[] preGens = new uint[totalTiles];
                    Assert.True(store.TileAllocator.TryAllocateTiles(totalTiles, fromReservation: true, preIds, preGens));
                    for (int i = 0; i < totalTiles; i += 2)
                    {
                        store.TileAllocator.AbortReservedTile(preIds[i], preGens[i]);
                    }

                    int currentInFlight = 0;
                    int peakInFlight = 0;
                    var allFourEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseAll = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                    {
                        int cur = Interlocked.Increment(ref currentInFlight);
                        int prev;
                        while (cur > (prev = Volatile.Read(ref peakInFlight)))
                        {
                            Interlocked.CompareExchange(ref peakInFlight, cur, prev);
                        }
                        if (cur >= 4)
                        {
                            allFourEntered.TrySetResult();
                        }
                        try
                        {
                            await releaseAll.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                        finally
                        {
                            Interlocked.Decrement(ref currentInFlight);
                        }
                    };

                    var expected = new byte[4][];
                    for (int i = 0; i < 4; i++)
                    {
                        expected[i] = SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 11));
                        staging.WriteDirect(9000 + i, new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                    }

                    var flushTask = store.FlushAllAsync();
                    try
                    {
                        // Proves all 4 non-contiguous tile writes were submitted concurrently instead of serially!
                        await allFourEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(4, Volatile.Read(ref peakInFlight));
                    }
                    finally
                    {
                        releaseAll.TrySetResult();
                    }

                    await flushTask.WaitAsync(TimeSpan.FromSeconds(5));
                    for (int i = 0; i < 4; i++)
                    {
                        Assert.Equal(expected[i], (await staging.ReadAsync(9000 + i, serializer)).Data);
                    }
                    staging.ResetTree();
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            // Part 2: Faulting sub-run #1 while sub-run #2 is still in flight must drain sub-run #2 cleanly before retiring the chunk.
            using (var transport2 = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                var opts2 = new SpillStoreOptions
                {
                    BufferBytes = 4L * 1024 * 1024,
                    MaxLocalDiskBytes = totalTiles * SpillLayout.TileSizeBytes
                };
                using (var store2 = new SpillStore(alloc, opts2, spillFilePath: null, transportOverride: transport2))
                using (var staging2 = store2.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
                {
                    Assert.Equal(SpillTileReservationOutcome.Reserved, store2.TileAllocator.TryReserveTiles(totalTiles, useEmergencyReserve: true));
                    uint[] preIds = new uint[totalTiles];
                    uint[] preGens = new uint[totalTiles];
                    Assert.True(store2.TileAllocator.TryAllocateTiles(totalTiles, fromReservation: true, preIds, preGens));
                    for (int i = 1; i < totalTiles; i += 2)
                    {
                        store2.TileAllocator.AbortReservedTile(preIds[i], preGens[i]);
                    }

                    int seq = 0;
                    var run1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var run2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var run4Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var run1FaultTcs = new TaskCompletionSource();
                    var releaseRun2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    transport2.BeforeAsyncWriteHook = async (_, _, ct) =>
                    {
                        int s = Interlocked.Increment(ref seq);
                        if (s == 1)
                        {
                            run1Entered.TrySetResult();
                            await run1FaultTcs.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                        else if (s == 2)
                        {
                            run2Entered.TrySetResult();
                            await releaseRun2.Task.WaitAsync(ct).ConfigureAwait(false);
                        }
                        else if (s == 4)
                        {
                            run4Entered.TrySetResult();
                        }
                    };

                    for (int i = 0; i < 4; i++)
                    {
                        staging2.WriteDirect(9100 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)(i + 21))), serializer));
                    }

                    var flushTask2 = store2.FlushAllAsync();
                    try
                    {
                        await Task.WhenAll(run1Entered.Task, run2Entered.Task, run4Entered.Task).WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.True(transport2.ActiveOperations >= 2);

                        // Fault sub-run #1 on default ThreadPool context so ConfigureAwait(false) drains #1 synchronously while #2 stays held.
                        await Task.Run(() => run1FaultTcs.TrySetException(new IOException("Injected fault on non-contiguous sub-run #1")));
                        Assert.False(flushTask2.IsCompleted);
                        Assert.Null(store2.TerminalFailure);
                        Assert.True(transport2.ActiveOperations >= 1);
                        Assert.True(store2.ChunkPool.InUseBytes >= SpillLayout.ChunkSizeBytes);
                    }
                    finally
                    {
                        run1FaultTcs.TrySetResult();
                        releaseRun2.TrySetResult();
                    }

                    await Assert.ThrowsAnyAsync<IOException>(() => flushTask2.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.NotNull(store2.TerminalFailure);
                }
                Assert.Equal(0, transport2.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task WritePackedTileRuns_EarlierSubRunFaultsOrCancels_DrainsLaterInFlightSubRunsBeforeSurfacing()
        {
            var chunkMem = new byte[SpillLayout.ChunkSizeBytes];
            uint[] tileIds = { 0, 2, 4, 6 };

            // Case 1: Earlier pending sub-run #1 faults asynchronously while later sub-run #2 is in flight.
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                var scratch = new Task?[SpillLayout.TilesPerChunk];
                var run1FaultTcs = new TaskCompletionSource();
                var releaseRun2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int submitted = 0;
                transport.BeforeAsyncWriteHook = (_, _, ct) =>
                {
                    return Interlocked.Increment(ref submitted) switch
                    {
                        1 => new ValueTask(run1FaultTcs.Task),
                        2 => new ValueTask(releaseRun2.Task.WaitAsync(ct)),
                        _ => ValueTask.CompletedTask
                    };
                };

                Task writeTask = SpillStore.WritePackedTileRunsAsync(transport, chunkMem, tileIds, tileIds.Length, scratch, CancellationToken.None).AsTask();
                try
                {
                    Assert.Equal(4, Volatile.Read(ref submitted));
                    Assert.Equal(2, transport.ActiveOperations);

                    // Faulting sub-run #1 on default ThreadPool context runs ConfigureAwait(false) continuations inline so #1 drains synchronously while #2 stays held.
                    await Task.Run(() => run1FaultTcs.SetException(new IOException("Injected fault on sub-run #1")));
                    Assert.False(writeTask.IsCompleted);
                    Assert.Equal(1, transport.ActiveOperations);
                }
                finally
                {
                    run1FaultTcs.TrySetResult();
                    releaseRun2.TrySetResult();
                }

                var ex = await Assert.ThrowsAsync<IOException>(() => writeTask.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal("Injected fault on sub-run #1", ex.Message);
                Assert.Equal(0, transport.ActiveOperations);
                Assert.All(scratch, t => Assert.Null(t));
            }

            // Case 2: Earlier pending sub-run #1 cancels asynchronously while later sub-run #2 is in flight.
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                var scratch = new Task?[SpillLayout.TilesPerChunk];
                var run1CancelTcs = new TaskCompletionSource();
                var releaseRun2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int submitted = 0;
                transport.BeforeAsyncWriteHook = (_, _, ct) =>
                {
                    return Interlocked.Increment(ref submitted) switch
                    {
                        1 => new ValueTask(run1CancelTcs.Task),
                        2 => new ValueTask(releaseRun2.Task.WaitAsync(ct)),
                        _ => ValueTask.CompletedTask
                    };
                };

                Task writeTask = SpillStore.WritePackedTileRunsAsync(transport, chunkMem, tileIds, tileIds.Length, scratch, CancellationToken.None).AsTask();
                try
                {
                    Assert.Equal(4, Volatile.Read(ref submitted));
                    Assert.Equal(2, transport.ActiveOperations);

                    await Task.Run(() => run1CancelTcs.SetCanceled());
                    Assert.False(writeTask.IsCompleted);
                    Assert.Equal(1, transport.ActiveOperations);
                }
                finally
                {
                    run1CancelTcs.TrySetResult();
                    releaseRun2.TrySetResult();
                }

                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writeTask.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal(0, transport.ActiveOperations);
                Assert.All(scratch, t => Assert.Null(t));
            }

            // Case 3: Sub-run #2 faults synchronously while sub-run #1 is in flight -> short-circuits #3/#4 and still drains #1.
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                var scratch = new Task?[SpillLayout.TilesPerChunk];
                var releaseRun1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int submitted = 0;
                transport.BeforeAsyncWriteHook = (_, _, ct) =>
                {
                    return Interlocked.Increment(ref submitted) switch
                    {
                        1 => new ValueTask(releaseRun1.Task.WaitAsync(ct)),
                        2 => ValueTask.FromException(new IOException("Injected sync fault on sub-run #2")),
                        _ => ValueTask.CompletedTask
                    };
                };

                Task writeTask = SpillStore.WritePackedTileRunsAsync(transport, chunkMem, tileIds, tileIds.Length, scratch, CancellationToken.None).AsTask();
                try
                {
                    Assert.Equal(2, Volatile.Read(ref submitted));
                    Assert.False(writeTask.IsCompleted);
                    Assert.Equal(1, transport.ActiveOperations);
                }
                finally
                {
                    releaseRun1.TrySetResult();
                }

                var ex = await Assert.ThrowsAsync<IOException>(() => writeTask.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal("Injected sync fault on sub-run #2", ex.Message);
                Assert.Equal(0, transport.ActiveOperations);
                Assert.All(scratch, t => Assert.Null(t));
            }
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_RentChunkBuffer_WakesMultipleConcurrentWaitersWithoutTimeout()
        {
            using var streamMem = new StreamMemoryManager("spill_rent_multi_waiter");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                int writeSeq = 0;
                var write1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseWrite1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    if (Interlocked.Increment(ref writeSeq) == 1)
                    {
                        write1Started.TrySetResult();
                        await releaseWrite1.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                var opts = new SpillStoreOptions { BufferBytes = 4L * 1024 * 1024 };
                using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
                using (var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
                {
                    // Use a 30 s slice and timeout vs 10 s WaitAsync so a lost wakeup fails deterministically (Dispose test pins PulseAll vs Pulse).
                    store.RentChunkBufferWaitSliceMsForTests = 30_000;
                    store.RentChunkBufferWaitTimeoutMsForTests = 30_000;

                    // Saturate all 4 MiB while write #1 is gated.
                    for (int i = 0; i < 16; i++)
                    {
                        staging.WriteDirect(7000 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                    }
                    await write1Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    int waitersRegistered = 0;
                    int signaledWaits = 0;
                    int timedOutWaits = 0;
                    var bothRegistered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.OnRentChunkBufferWaitRegisteredForTests = () =>
                    {
                        if (Interlocked.Increment(ref waitersRegistered) == 2)
                        {
                            bothRegistered.TrySetResult();
                        }
                    };
                    store.OnAfterRentChunkBufferWaitForTests = signaled =>
                    {
                        if (signaled) Interlocked.Increment(ref signaledWaits);
                        else Interlocked.Increment(ref timedOutWaits);
                    };

                    var pA = SpillStoreTestHelpers.MakePattern(240 * 1024, 71);
                    var pB = SpillStoreTestHelpers.MakePattern(240 * 1024, 72);
                    var w1 = Task.Run(() => staging.WriteDirect(7100, new SerializableObject(new SpillTestPayload(pA), serializer)));
                    var w2 = Task.Run(() => staging.WriteDirect(7101, new SerializableObject(new SpillTestPayload(pB), serializer)));

                    try
                    {
                        await bothRegistered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        releaseWrite1.TrySetResult();
                        await Task.WhenAll(w1, w2).WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    finally
                    {
                        releaseWrite1.TrySetResult();
                        store.OnRentChunkBufferWaitRegisteredForTests = null;
                        store.OnAfterRentChunkBufferWaitForTests = null;
                    }

                    Assert.Equal(0, Volatile.Read(ref timedOutWaits));
                    Assert.True(Volatile.Read(ref signaledWaits) >= 2);
                    Assert.Equal(0L, store.ChunkPool.OutOfBudgetAllocationsCount);

                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(pA, (await staging.ReadAsync(7100, serializer)).Data);
                    Assert.Equal(pB, (await staging.ReadAsync(7101, serializer)).Data);
                    staging.ResetTree();
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_RentChunkBuffer_EpochGuardPreventsLostWakeupBeforeMonitorWait()
        {
            using var streamMem = new StreamMemoryManager("spill_rent_epoch_guard");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                int writeSeq = 0;
                var write1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseWrite1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    if (Interlocked.Increment(ref writeSeq) == 1)
                    {
                        write1Started.TrySetResult();
                        await releaseWrite1.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                var opts = new SpillStoreOptions { BufferBytes = 4L * 1024 * 1024 };
                using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
                using (var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
                {
                    store.RentChunkBufferWaitSliceMsForTests = 30_000;
                    store.RentChunkBufferWaitTimeoutMsForTests = 30_000;

                    for (int i = 0; i < 16; i++)
                    {
                        staging.WriteDirect(7200 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                    }
                    await write1Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    int triggered = 0;
                    int monitorWaitCalls = 0;
                    var flusherDrained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.OnAfterFlushingCountZeroForTests = () =>
                    {
                        if (Volatile.Read(ref triggered) != 0)
                        {
                            flusherDrained.TrySetResult();
                        }
                    };
                    store.OnBeforeRentChunkBufferLockForTests = () =>
                    {
                        if (Interlocked.Exchange(ref triggered, 1) == 0)
                        {
                            // Complete write #1 before entering lock(_chunkReturnLock) so SignalChunkReturned advances epoch with 0 waiters.
                            releaseWrite1.TrySetResult();
                            flusherDrained.Task.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
                        }
                    };
                    store.OnAfterRentChunkBufferWaitForTests = _ => Interlocked.Increment(ref monitorWaitCalls);

                    var pA = SpillStoreTestHelpers.MakePattern(240 * 1024, 73);
                    try
                    {
                        await Task.Run(() => staging.WriteDirect(7300, new SerializableObject(new SpillTestPayload(pA), serializer)))
                            .WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    finally
                    {
                        releaseWrite1.TrySetResult();
                        store.OnAfterFlushingCountZeroForTests = null;
                        store.OnBeforeRentChunkBufferLockForTests = null;
                        store.OnAfterRentChunkBufferWaitForTests = null;
                    }

                    Assert.Equal(1, Volatile.Read(ref triggered));
                    Assert.Equal(0, Volatile.Read(ref monitorWaitCalls));
                    Assert.Equal(0L, store.ChunkPool.OutOfBudgetAllocationsCount);

                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(pA, (await staging.ReadAsync(7300, serializer)).Data);
                    staging.ResetTree();
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_RentChunkBuffer_WakesAllParkedWaitersImmediatelyOnDisposeAndTerminalFailure()
        {
            using var streamMem = new StreamMemoryManager("spill_rent_wake_dispose_fault");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            // Part 1: Dispose() emits a single SignalChunkReturned() while write #1 stays held; both waiters must wake immediately.
            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                int writeSeq = 0;
                var write1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseWrite1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                transport.BeforeAsyncWriteHook = async (_, _, _) =>
                {
                    if (Interlocked.Increment(ref writeSeq) == 1)
                    {
                        write1Started.TrySetResult();
                        await releaseWrite1.Task.ConfigureAwait(false);
                    }
                };

                var opts = new SpillStoreOptions { BufferBytes = 4L * 1024 * 1024 };
                var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport);
                using var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer);
                Task? disposeTask = null;
                try
                {
                    store.RentChunkBufferWaitSliceMsForTests = 30_000;
                    store.RentChunkBufferWaitTimeoutMsForTests = 30_000;

                    for (int i = 0; i < 16; i++)
                    {
                        staging.WriteDirect(7400 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                    }
                    await write1Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    int registered = 0;
                    int signaledWaits = 0;
                    int timedOutWaits = 0;
                    var bothRegistered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.OnRentChunkBufferWaitRegisteredForTests = () =>
                    {
                        if (Interlocked.Increment(ref registered) == 2)
                        {
                            bothRegistered.TrySetResult();
                        }
                    };
                    store.OnAfterRentChunkBufferWaitForTests = signaled =>
                    {
                        if (signaled) Interlocked.Increment(ref signaledWaits);
                        else Interlocked.Increment(ref timedOutWaits);
                    };

                    var pA = SpillStoreTestHelpers.MakePattern(240 * 1024, 74);
                    var pB = SpillStoreTestHelpers.MakePattern(240 * 1024, 75);
                    var w1 = Task.Run(() => staging.WriteDirect(7500, new SerializableObject(new SpillTestPayload(pA), serializer)));
                    var w2 = Task.Run(() => staging.WriteDirect(7501, new SerializableObject(new SpillTestPayload(pB), serializer)));

                    await bothRegistered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    disposeTask = Task.Run(() => store.Dispose());

                    // While write #1 is still blocked (no chunk returned), Dispose's single PulseAll must wake both waiters well before 30 s.
                    await Assert.ThrowsAsync<ObjectDisposedException>(() => w1.WaitAsync(TimeSpan.FromSeconds(10)));
                    await Assert.ThrowsAsync<ObjectDisposedException>(() => w2.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Equal(0, Volatile.Read(ref timedOutWaits));
                    Assert.Equal(2, Volatile.Read(ref signaledWaits));
                    Assert.Equal(0L, store.ChunkPool.OutOfBudgetAllocationsCount);
                }
                finally
                {
                    store.OnRentChunkBufferWaitRegisteredForTests = null;
                    store.OnAfterRentChunkBufferWaitForTests = null;
                    releaseWrite1.TrySetResult();
                    if (disposeTask != null)
                    {
                        await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    else
                    {
                        store.Dispose();
                    }
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            // Part 2: Terminal failure wakes both parked waiters immediately with IOException before the 30 s slice expires.
            using (var transport2 = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                int writeSeq = 0;
                var write1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var faultWrite1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                transport2.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    if (Interlocked.Increment(ref writeSeq) == 1)
                    {
                        write1Started.TrySetResult();
                        await faultWrite1.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                var opts2 = new SpillStoreOptions { BufferBytes = 4L * 1024 * 1024 };
                using (var store2 = new SpillStore(alloc, opts2, spillFilePath: null, transportOverride: transport2))
                using (var staging2 = store2.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
                {
                    store2.RentChunkBufferWaitSliceMsForTests = 30_000;
                    store2.RentChunkBufferWaitTimeoutMsForTests = 30_000;

                    for (int i = 0; i < 16; i++)
                    {
                        staging2.WriteDirect(7600 + i, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                    }
                    await write1Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    int registered = 0;
                    int signaledWaits = 0;
                    int timedOutWaits = 0;
                    var bothRegistered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store2.OnRentChunkBufferWaitRegisteredForTests = () =>
                    {
                        if (Interlocked.Increment(ref registered) == 2)
                        {
                            bothRegistered.TrySetResult();
                        }
                    };
                    store2.OnAfterRentChunkBufferWaitForTests = signaled =>
                    {
                        if (signaled) Interlocked.Increment(ref signaledWaits);
                        else Interlocked.Increment(ref timedOutWaits);
                    };

                    var pA = SpillStoreTestHelpers.MakePattern(240 * 1024, 76);
                    var pB = SpillStoreTestHelpers.MakePattern(240 * 1024, 77);
                    var w1 = Task.Run(() => staging2.WriteDirect(7700, new SerializableObject(new SpillTestPayload(pA), serializer)));
                    var w2 = Task.Run(() => staging2.WriteDirect(7701, new SerializableObject(new SpillTestPayload(pB), serializer)));

                    try
                    {
                        await bothRegistered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                        faultWrite1.TrySetException(new IOException("Injected terminal write failure"));

                        await Assert.ThrowsAsync<IOException>(() => w1.WaitAsync(TimeSpan.FromSeconds(10)));
                        await Assert.ThrowsAsync<IOException>(() => w2.WaitAsync(TimeSpan.FromSeconds(10)));
                        Assert.Equal(0, Volatile.Read(ref timedOutWaits));
                        Assert.Equal(2, Volatile.Read(ref signaledWaits));
                        Assert.Equal(0L, store2.ChunkPool.OutOfBudgetAllocationsCount);
                    }
                    finally
                    {
                        faultWrite1.TrySetResult();
                        store2.OnRentChunkBufferWaitRegisteredForTests = null;
                        store2.OnAfterRentChunkBufferWaitForTests = null;
                    }
                }
                Assert.Equal(0, transport2.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task OverlappedAsyncFlusher_RentChunkBuffer_IdleFlusherRechecksEpochBeforeOutOfBudgetFallback()
        {
            using var streamMem = new StreamMemoryManager("spill_rent_idle_epoch_recheck");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();

            using (var transport = new InMemoryFaultRawFileTransport(
                alignment: 4096,
                enforceAlignment: true,
                supportsOverlappedAsyncReads: true,
                supportsOverlappedAsyncWrites: true))
            {
                int writeSeq = 0;
                var write1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseWrite1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                transport.BeforeAsyncWriteHook = async (_, _, ct) =>
                {
                    if (Interlocked.Increment(ref writeSeq) == 1)
                    {
                        write1Started.TrySetResult();
                        await releaseWrite1.Task.WaitAsync(ct).ConfigureAwait(false);
                    }
                };

                // BufferBytes = 4 MiB: 1 open Staging chunk (1 MiB) + 3 MiB held rentals saturate budget while flusher is idle, so a
                // 300 KiB Run write enters RentChunkBuffer directly with hasPendingWork == false -> seals Staging and sets sealedOpenChunks = true.
                var opts = new SpillStoreOptions { BufferBytes = 4L * SpillLayout.ChunkSizeBytes };
                using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
                using (var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
                {
                    staging.WriteDirect(7800, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, 1)), serializer));
                    var pads = new SpillPooledBuffer[3];
                    for (int i = 0; i < pads.Length; i++)
                    {
                        Assert.True(store.ChunkPool.TryRent(SpillLayout.ChunkSizeBytes, allowOutOfBudget: false, out pads[i]));
                    }

                    int hookCalls = 0;
                    SpillPooledBuffer held = default;
                    var flusherDrained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.OnAfterFlushingCountZeroForTests = () =>
                    {
                        if (Volatile.Read(ref hookCalls) >= 1)
                        {
                            flusherDrained.TrySetResult();
                        }
                    };
                    store.OnBeforeRentChunkBufferFlusherBusyCheckForTests = () =>
                    {
                        int call = Interlocked.Increment(ref hookCalls);
                        if (call == 1)
                        {
                            // Wait until write #1 starts, then let it finish (advancing _chunkReturnEpoch and making flusher idle)
                            // while temporarily re-occupying the freed 1 MiB; without the !flusherBusy epoch re-check, RentChunkBuffer
                            // breaks immediately (sealedOpenChunks is already true) to allowOutOfBudget: true and spills out of budget.
                            write1Started.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                            releaseWrite1.TrySetResult();
                            flusherDrained.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
                            Assert.True(store.ChunkPool.TryRent(SpillLayout.ChunkSizeBytes, allowOutOfBudget: false, out held));
                        }
                        else if (call == 2 && held.IsValid)
                        {
                            // Epoch re-check retried the loop cleanly; release the temporary rental so the Run write stays in budget.
                            held.Dispose();
                            held = default;
                        }
                    };

                    var pA = SpillStoreTestHelpers.MakePattern(300 * 1024, 78);
                    try
                    {
                        await Task.Run(() => staging.WriteDirect(7900, new SerializableObject(new SpillTestPayload(pA), serializer)))
                            .WaitAsync(TimeSpan.FromSeconds(30));
                    }
                    finally
                    {
                        releaseWrite1.TrySetResult();
                        store.OnBeforeRentChunkBufferFlusherBusyCheckForTests = null;
                        store.OnAfterFlushingCountZeroForTests = null;
                        if (held.IsValid)
                        {
                            held.Dispose();
                        }
                        for (int i = 0; i < pads.Length; i++)
                        {
                            if (pads[i].IsValid)
                            {
                                pads[i].Dispose();
                            }
                        }
                    }

                    Assert.Equal(2, Volatile.Read(ref hookCalls));
                    Assert.Equal(0L, store.ChunkPool.OutOfBudgetAllocationsCount);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(pA, (await staging.ReadAsync(7900, serializer)).Data);
                    staging.ResetTree();
                }
                Assert.Equal(0, transport.ActiveOperations);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }
    }
}
