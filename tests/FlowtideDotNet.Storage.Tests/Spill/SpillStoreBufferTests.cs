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
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillStoreBufferTests
    {
        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        [InlineData(4096)]
        [InlineData(240 * 1024)]
        [InlineData(SpillLayout.MaxPackedPayloadBytes)]
        [InlineData(SpillLayout.MaxPackedPayloadBytes + 1)]
        [InlineData(SpillLayout.MaxRunPayloadBytes)]
        [InlineData(SpillLayout.MaxRunPayloadBytes + 1)]
        [InlineData(2 * 1024 * 1024 + 12345)]
        public async Task RoundTrip_AllRecordClassesAndBoundaries_ChunkAndDisk_ZeroNativeLeak(int payloadLen)
        {
            using var streamMem = new StreamMemoryManager($"spill_rt_{payloadLen}");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] expected = SpillStoreTestHelpers.MakePattern(payloadLen, seed: 7);
                handle.Write(key: 100L, version: 1L, new SerializableObject(new SpillTestPayload(expected), serializer));

                Assert.True(handle.ContainsKey(100L));
                Assert.True(handle.HasVersion(100L, 1L));
                Assert.False(handle.HasVersion(100L, 2L));

                // Read while in open/sealed chunk (or direct disk for Scatter).
                var beforeFlush = await handle.ReadAsync(100L, serializer);
                Assert.Equal(expected, beforeFlush.Data);

                // Force flush to disk and read back via aligned O_DIRECT-style transport.
                await store.FlushAllAsync();
                var afterFlush = await handle.ReadAsync(100L, serializer);
                Assert.Equal(expected, afterFlush.Data);

                // ReadOwnedAsync must validate exact expectedVersion.
                using (var owned = await handle.ReadOwnedAsync(100L, expectedVersion: 1L))
                {
                    Assert.Equal(expected, owned.Memory.ToArray());
                }
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await handle.ReadOwnedAsync(100L, expectedVersion: 99L));

                // Free and verify tiles + scatter slots return cleanly.
                handle.Free(100L);
                Assert.False(handle.ContainsKey(100L));
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task WriteDirect_StagingBuffer_PacksOnePerTileAndFreesImmediatelyOnReadAndFree()
        {
            using var streamMem = new StreamMemoryManager("spill_direct_staging");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                const int pageCount = 6;
                var payloads = new byte[pageCount][];
                for (int i = 0; i < pageCount; i++)
                {
                    payloads[i] = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: (byte)(i + 1));
                    handle.WriteDirect(1000L + i, new SerializableObject(new SpillTestPayload(payloads[i]), serializer));
                }

                await store.FlushAllAsync();
                Assert.Equal(pageCount, store.TileAllocator.InUseTiles);

                // ReadAndFreeDirectAsync must return exact bytes and release each whole 256 KiB tile immediately.
                for (int i = 0; i < pageCount; i++)
                {
                    var read = await handle.ReadAndFreeDirectAsync(1000L + i, serializer);
                    Assert.Equal(payloads[i], read.Data);
                    Assert.False(handle.ContainsKey(1000L + i));
                }

                Assert.Equal(0L, store.TileAllocator.InUseTiles);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void WriteDirect_DoesNotMarkHasSpilledPagesOrPopulateVersionKeys()
        {
            using var streamMem = new StreamMemoryManager("spill_direct_no_version_pollution");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var payload = new byte[4096];
                handle.WriteDirect(999L, new SerializableObject(new SpillTestPayload(payload), serializer));

                // Direct staging pages must not mark the B+ tree as having spilled pages or populate spill-version keys.
                Assert.False(handle.HasSpilledPages);
                Assert.Empty(handle.SpillVersionKeysForTests);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task FragmentedDisk_RunFallsBackToScatterCleanlyAndFreesAllTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_run_scatter_fallback");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            var opts = new SpillStoreOptions { MaxLocalDiskBytes = SpillLayout.ExtentSizeBytes }; // Exactly 1 extent = 256 tiles.
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Fill all 248 normal tiles of extent 0 (leaving the 8-tile tail 248..255 as emergency reserve).
                int normalTiles = SpillLayout.TilesPerExtent - SpillLayout.DefaultEmergencyReserveTiles;
                byte[] fillPage = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 5);
                for (int i = 0; i < normalTiles; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(fillPage), serializer));
                }
                await store.FlushAllAsync();
                Assert.Equal(normalTiles, store.TileAllocator.InUseTiles);

                // Hold the contiguous 8-tile tail (248..255) like an in-flight collector, then free 15 alternating tiles (0, 2, ..., 28)
                // so FreeTiles = 15 (> 8 emergency reserve + 3 needed) while max contiguous free run is 1.
                var tailIds = new uint[8];
                var tailGens = new uint[8];
                Assert.True(store.TileAllocator.TryAllocateTiles(8, fromReservation: false, tailIds, tailGens, requireContiguous: true, useEmergencyReserve: true));
                try
                {
                    for (int i = 0; i < 30; i += 2)
                    {
                        handle.Free(i);
                    }

                    // Write a 3-tile Run record (~700 KiB): no 3-tile contiguous run exists, so flusher falls back to Scatter.
                    byte[] runPayload = SpillStoreTestHelpers.MakePattern(700 * 1024, seed: 99);
                    handle.Write(999L, 1L, new SerializableObject(new SpillTestPayload(runPayload), serializer));
                    await store.FlushAllAsync();

                    Assert.True(store.ScatterFallbackRunsTotal >= 1, "Expected fragmented Run to fall back to Scatter.");
                    var readBack = await handle.ReadAsync(999L, serializer);
                    Assert.Equal(runPayload, readBack.Data);

                    handle.Free(999L);
                    Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                }
                finally
                {
                    for (int t = 0; t < tailIds.Length; t++)
                    {
                        store.TileAllocator.AbortReservedTile(tailIds[t], tailGens[t]);
                    }
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task DeadChunk_AllRecordsFreedBeforeFlush_SkipsDiskWriteCompletely()
        {
            using var streamMem = new StreamMemoryManager("spill_dead_chunk");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Write 4 records into an open chunk, then free all of them before sealing/flushing.
                for (int i = 0; i < 4; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(16 * 1024, (byte)i)), serializer));
                }
                for (int i = 0; i < 4; i++)
                {
                    handle.Free(i);
                }

                await store.FlushAllAsync();
                Assert.True(store.SkippedDeadChunksTotal >= 1, "Dead chunk should skip disk I/O.");
                Assert.Equal(0L, transport.WriteCalls);
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task DeclinableAdmission_UnderChunkBufferPressure_ThrowsDeclinedWithoutBlocking()
        {
            using var streamMem = new StreamMemoryManager("spill_declinable_pressure");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // BufferBytes = 1 MiB (exactly 1 chunk buffer). Hold the flusher on the first sealed chunk so the 2nd chunk declines.
            var opts = new SpillStoreOptions { BufferBytes = SpillLayout.ChunkSizeBytes };
            var flusherBlocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseFlusher = new ManualResetEventSlim(false);
            int blockedOnce = 0;

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                bool gateReleased = false;
                store.OnBeforeFlushChunkForTests = _ =>
                {
                    if (Interlocked.Exchange(ref blockedOnce, 1) == 0)
                    {
                        flusherBlocked.TrySetResult();
                        gateReleased = releaseFlusher.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                try
                {
                    // Fill chunk 0 completely (4 × 240 KiB) so it seals and blocks inside the flusher.
                    for (int i = 0; i < 4; i++)
                    {
                        handle.Write(i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, (byte)i)), serializer));
                    }
                    static void WriteInDeclinableScope(SpillTreeHandle h, long key, byte seed, SpillTestPayloadSerializer s, bool expectDeclined)
                    {
                        using var scope = CodecWorkspacePool.EnterDeclinableScope();
                        if (expectDeclined)
                        {
                            Assert.Throws<SpillAdmissionDeclinedException>(() =>
                                h.Write(key, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, seed)), s)));
                        }
                        else
                        {
                            h.Write(key, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(240 * 1024, seed)), s));
                        }
                    }

                    // Seal chunk 0 by writing 5th record inside declinable scope.
                    WriteInDeclinableScope(handle, 4, 4, serializer, expectDeclined: true);

                    await flusherBlocked.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    releaseFlusher.Set();
                    await store.FlushAllAsync();
                    Assert.True(gateReleased, "Flusher gate timed out before release.");

                    // After flusher releases chunk 0, declinable write succeeds immediately.
                    WriteInDeclinableScope(handle, 4, 4, serializer, expectDeclined: false);
                    await store.FlushAllAsync();
                    Assert.Equal(5, handle.SpillVersionKeysForTests.Count);
                }
                finally
                {
                    releaseFlusher.Set();
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task MaxRecordBytes_ExceededThrowsSpillCapacityException_AndFlusherFaultFiresTerminalCallbackAndRecovers()
        {
            using var streamMem = new StreamMemoryManager("spill_fault_recover");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            Exception? capturedFailure = null;
            var failureTcs = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
            var opts = new SpillStoreOptions { MaxRecordBytes = 64 * 1024 };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, onTerminalFailure: ex =>
            {
                capturedFailure = ex;
                failureTcs.TrySetResult(ex);
            }, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // 1. Payload > MaxRecordBytes throws SpillCapacityException cleanly without leaking scratch.
                Assert.Throws<SpillCapacityException>(() =>
                    handle.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(80 * 1024, 1)), serializer)));

                // 2. Inject write I/O error into transport and flush -> must fire terminal failure callback.
                int failWrite = 1;
                transport.BeforeWriteHook = (_, _) =>
                {
                    if (Interlocked.Exchange(ref failWrite, 0) == 1)
                    {
                        throw new IOException("Simulated disk write failure");
                    }
                };
                handle.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(16 * 1024, 2)), serializer));
                var flushEx = await Assert.ThrowsAsync<IOException>(() => store.FlushAllAsync());
                Assert.Contains("Simulated disk write failure", flushEx.Message);

                var ex = await failureTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.NotNull(ex);
                Assert.Same(ex, capturedFailure);
                Assert.Throws<IOException>(() => handle.Write(3, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(1024, 3)), serializer)));

                // 3. Reset tree + ResetAfterRecovery -> store accepts writes again cleanly.
                handle.ResetTree();
                store.ResetAfterRecovery();
                byte[] fresh = SpillStoreTestHelpers.MakePattern(8 * 1024, 55);
                handle.Write(10, 1, new SerializableObject(new SpillTestPayload(fresh), serializer));
                await store.FlushAllAsync();
                var read = await handle.ReadAsync(10, serializer);
                Assert.Equal(fresh, read.Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EnsureFileLengthForTile_UnalignedMaxLocalDiskBytes_AlignsForDirectTransport()
        {
            using var streamMem = new StreamMemoryManager("spill_unaligned_max_disk");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 12 decimal MB: 45 tiles (37 normal + 8 emergency reserve), not a multiple of 4096 (12_000_000 % 4096 == 1536).
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 12_000_000,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // 33 × 240 KiB = 33 tiles (8.25 MiB) steps file growth across 8 MiB -> clamped ceiling;
                // SetLength must stay tile/sector-aligned for aligned direct-IO transports.
                var page = new byte[240 * 1024];
                page.AsSpan().Fill(0x55);
                for (int i = 0; i < 33; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(page), serializer));
                }

                await store.FlushAllAsync();
                Assert.Null(store.TerminalFailure);
                Assert.Equal(33L, store.TileAllocator.InUseTiles);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ScratchWriter_AdvanceZeroBeforeGetSpan_DoesNotThrow()
        {
            using var streamMem = new StreamMemoryManager("spill_scratch_advance_zero");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            using (var pool = new SpillBufferPool(alloc, budgetBytes: 1024 * 1024, alignment: 4096))
            using (var writer = new SpillScratchWriter(pool, maxRecordBytes: 1024 * 1024, allowOutOfBudget: false))
            {
                writer.Advance(0);
                Assert.Equal(0, writer.WrittenCount);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ScratchWriter_NonPowerOfTwoMaxRecordBytes_GrowsLogarithmically()
        {
            using var streamMem = new StreamMemoryManager("spill_scratch_log_growth");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            using (var pool = new SpillBufferPool(alloc, budgetBytes: 8 * 1024 * 1024, alignment: 4096))
            {
                // Non-power-of-2 cap > 1 MiB should still grow logarithmically up to the cap instead of reallocating per chunk.
                const int maxRecord = 3 * 1024 * 1024;
                using var writer = new SpillScratchWriter(pool, maxRecordBytes: maxRecord, allowOutOfBudget: false);

                int reallocCount = 0;
                int lastCap = 0;
                int chunk = 4096;
                int total = 0;
                while (total + chunk <= maxRecord)
                {
                    var span = writer.GetSpan(chunk);
                    int currentCap = total + span.Length;
                    if (currentCap != lastCap)
                    {
                        reallocCount++;
                        lastCap = currentCap;
                    }
                    writer.Advance(chunk);
                    total += chunk;
                }

                Assert.True(reallocCount <= 12, $"Expected logarithmic growth (<= 12 reallocs), got {reallocCount} reallocs.");
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_ContiguousFreeRun_StraddlingExtentBoundary_FindsRun()
        {
            using var streamMem = new StreamMemoryManager("spill_contiguous_extent_boundary");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var ta = new SpillTileAllocator(alloc, budget, maxDiskBytes: 2L * SpillLayout.ExtentSizeBytes, emergencyReserveTiles: 0))
            {
                // Allocate all 512 tiles across Extent 0 (0..255) and Extent 1 (256..511), leaving allocation cursor at Extent 1.
                var allIds = new uint[512];
                var allGens = new uint[512];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(512));
                Assert.True(ta.TryAllocateTiles(512, fromReservation: true, allIds, allGens, requireContiguous: false));
                for (int i = 0; i < 512; i++)
                {
                    ta.PublishTile(allIds[i], SpillTileKind.RunStart, SpillPlacementClass.Committing, 1024, allGens[i], 1);
                }

                // Free tiles 254, 255 (tail of Extent 0) and 256, 257 (head of Extent 1) -> contiguous 4-tile run [254..257].
                ta.ReleaseExclusiveTile(254);
                ta.ReleaseExclusiveTile(255);
                ta.ReleaseExclusiveTile(256);
                ta.ReleaseExclusiveTile(257);

                Span<uint> runIds = stackalloc uint[4];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                bool found = ta.TryAllocateTiles(4, fromReservation: true, runIds, requireContiguous: true);
                Assert.True(found, "Expected TryAllocateTiles(requireContiguous: true) to find contiguous run [254..257] straddling extent 0 -> 1.");
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task BufferPool_CommittedBytes_NeverBreachesBudgetUnderConcurrency()
        {
            using var streamMem = new StreamMemoryManager("spill_pool_budget_concurrency");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            const long budget = 2L * SpillLayout.ChunkSizeBytes;

            using (var pool = new SpillBufferPool(alloc, budgetBytes: budget, alignment: 4096))
            {
                Assert.True(pool.TryRent(SpillLayout.ChunkSizeBytes, allowOutOfBudget: false, out var b0));
                Assert.True(pool.TryRent(SpillLayout.ChunkSizeBytes, allowOutOfBudget: false, out var b1));
                b0.Dispose();
                b1.Dispose();

                long maxObservedInUse = 0;
                using var start = new ManualResetEventSlim(false);
                var workers = new Task[4];
                for (int w = 0; w < workers.Length; w++)
                {
                    workers[w] = Task.Run(() =>
                    {
                        start.Wait();
                        for (int i = 0; i < 400; i++)
                        {
                            if (pool.TryRent(SpillLayout.ChunkSizeBytes, allowOutOfBudget: false, out var buf))
                            {
                                try
                                {
                                    Assert.False(buf.IsOutOfBudget);
                                    long cur = pool.InUseBytes;
                                    long prev;
                                    do
                                    {
                                        prev = Volatile.Read(ref maxObservedInUse);
                                        if (cur <= prev) break;
                                    }
                                    while (Interlocked.CompareExchange(ref maxObservedInUse, cur, prev) != prev);
                                    Assert.True(cur <= budget, $"Budget breached: InUseBytes={cur} > BudgetBytes={budget}");
                                }
                                finally
                                {
                                    buf.Dispose();
                                }
                            }
                            if ((i & 31) == 0)
                            {
                                pool.TrimAllIdle();
                            }
                        }
                    });
                }

                start.Set();
                await Task.WhenAll(workers);
                Assert.Equal(0L, pool.InUseBytes);
                Assert.True(maxObservedInUse <= budget);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task FlushAllAsync_UnderWriteBackRing_CompletesWhenNewChunkSealedBeforeNotify()
        {
            using var streamMem = new StreamMemoryManager("spill_writeback_ring_flushall");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // BufferBytes = 64 MiB activates the 75%/50% write-back ring (48 MiB high-water).
            var opts = new SpillStoreOptions { BufferBytes = 64L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                int injectedOnce = 0;
                store.OnAfterFlushQueueEmptyBeforeNotifyForTests = () =>
                {
                    if (Interlocked.Exchange(ref injectedOnce, 1) == 0)
                    {
                        // Seal a fresh live chunk below high-water right after queue becomes empty.
                        var extra = new byte[16 * 1024];
                        extra.AsSpan().Fill(0x5A);
                        handle.Write(2, 1, new SerializableObject(new SpillTestPayload(extra), serializer));
                        handle.OnEvictionPassEnded(wroteAny: true);
                    }
                };

                var seed = new byte[16 * 1024];
                seed.AsSpan().Fill(0x2B);
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(seed), serializer));

                // Must complete promptly instead of hanging waiting for chunk 2 below 48 MiB high-water.
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, Volatile.Read(ref injectedOnce));

                // Subsequent FlushAllAsync flushes chunk 2 cleanly too.
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(seed, (await handle.ReadAsync(1, serializer)).Data);
                Assert.Equal(0x5A, (await handle.ReadAsync(2, serializer)).Data[0]);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task DefaultBufferBytes_Is8MiB_AndRespectsMaxProcessMemoryCap()
        {
            Assert.Equal(8L * 1024 * 1024, SpillStoreOptions.DefaultBufferBytes);
            var defaultOpts = new SpillStoreOptions();
            Assert.Equal(SpillStoreOptions.DefaultBufferBytes, defaultOpts.BufferBytes);

            var largeOpts = new SpillStoreOptions { BufferBytes = 64L * 1024 * 1024 };
            Assert.Equal(8L * 1024 * 1024, largeOpts.ResolveEffectiveBufferBytes(128L * 1024 * 1024));
            Assert.Equal(4L * 1024 * 1024, defaultOpts.ResolveEffectiveBufferBytes(64L * 1024 * 1024));
            Assert.Equal(8L * 1024 * 1024, defaultOpts.ResolveEffectiveScratchBytes(128L * 1024 * 1024));

            // Explicit BufferBytes = 64 MiB activates the 75%/50% write-back ring (chunks stay warm below 48 MiB).
            using var streamMem = new StreamMemoryManager("spill_writeback_ring_warm");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = 64L * 1024 * 1024 }, null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var page = new byte[240 * 1024];
                page.AsSpan().Fill(0x71);
                for (int i = 0; i < 6; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(page), serializer));
                }
                // 2 MiB << 48 MiB high-water: sealed chunk stays warm in RAM without eager disk write until FlushAllAsync.
                await Task.Delay(50);
                Assert.Equal(0L, transport.WriteCalls);
                await store.FlushAllAsync();
                Assert.True(transport.WriteCalls > 0);
            }
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task AlternatingTreesInChunk_FlushesAndReadsAllRecordsIntact()
        {
            using var streamMem = new StreamMemoryManager("spill_alternating_trees");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), null, transportOverride: transport))
            using (var treeA = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var treeB = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                for (int i = 0; i < 80; i++)
                {
                    var dA = new byte[4096];
                    dA.AsSpan().Fill((byte)(i + 1));
                    var dB = new byte[4096];
                    dB.AsSpan().Fill((byte)(200 - i));
                    treeA.Write(i, 1, new SerializableObject(new SpillTestPayload(dA), serializer));
                    treeB.Write(i, 1, new SerializableObject(new SpillTestPayload(dB), serializer));
                }

                await store.FlushAllAsync();

                for (int i = 0; i < 80; i++)
                {
                    var rA = await treeA.ReadAsync(i, serializer);
                    var rB = await treeB.ReadAsync(i, serializer);
                    Assert.Equal((byte)(i + 1), rA.Data[0]);
                    Assert.Equal((byte)(200 - i), rB.Data[0]);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void DisposedSpillStore_IsCollectibleAndEmitsTaggedMetricsOnlyWhileAlive()
        {
            using var streamMem = new StreamMemoryManager("spill_meter_gc");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            string meterName = $"spill_store_gc_meter_{Guid.NewGuid():N}";
            using var meter = new Meter(meterName);

            var observedTags = new List<(string Instrument, string? Stream, string? Pool)>();
            using var listener = new MeterListener();
            listener.InstrumentPublished = (inst, l) =>
            {
                if (inst.Meter == meter) l.EnableMeasurementEvents(inst);
            };
            listener.SetMeasurementEventCallback<long>((inst, val, tags, _) =>
            {
                string? stream = null;
                string? pool = null;
                for (int i = 0; i < tags.Length; i++)
                {
                    if (tags[i].Key == "stream") stream = tags[i].Value as string;
                    if (tags[i].Key == "pool") pool = tags[i].Value as string;
                }
                observedTags.Add((inst.Name, stream, pool));
            });
            listener.Start();

            [MethodImpl(MethodImplOptions.NoInlining)]
            WeakReference CreateAndDisposeStore()
            {
                using var store = new SpillStore(
                    alloc,
                    new SpillStoreOptions(),
                    spillFilePath: null,
                    meter: meter,
                    streamName: "metrics_stream_1",
                    transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true));

                listener.RecordObservableInstruments();
                Assert.Contains(observedTags, t => t.Instrument == "flowtide_spill_local_bytes" && t.Stream == "metrics_stream_1");
                Assert.Contains(observedTags, t => t.Instrument == "flowtide_spill_buffer_pool_out_of_budget_in_use_bytes" && t.Stream == "metrics_stream_1" && t.Pool == "chunk");
                Assert.Contains(observedTags, t => t.Instrument == "flowtide_spill_buffer_pool_out_of_budget_in_use_bytes" && t.Stream == "metrics_stream_1" && t.Pool == "scratch");
                return new WeakReference(store);
            }

            WeakReference wr = CreateAndDisposeStore();
            observedTags.Clear();

            for (int i = 0; i < 6 && wr.IsAlive; i++)
            {
                GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
                GC.WaitForPendingFinalizers();
            }

            listener.RecordObservableInstruments();
            Assert.Empty(observedTags);
            Assert.False(wr.IsAlive, "Disposed SpillStore remained strongly rooted by caller-owned Meter.");
            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EndToEnd_RealDisk_PackedRunScatterCollectTruncateRecoveryAndCleanup()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_spill_realdisk_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            string spillPath = Path.Combine(runDir, "spill_main.bin");
            try
            {
                using var streamMem = new StreamMemoryManager("spill_realdisk_e2e");
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();

                using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = 2L * 1024 * 1024 }, spillFilePath: spillPath))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    // 1. Packed, Run, and Scatter records written to real disk transport.
                    var packed = new byte[12_345];
                    packed.AsSpan().Fill(0x19);
                    var run = new byte[600 * 1024];
                    run.AsSpan().Fill(0x2A);
                    var scatter = new byte[SpillLayout.MaxRunPayloadBytes + 12_345];
                    scatter.AsSpan().Fill(0x3B);

                    handle.Write(1, 1, new SerializableObject(new SpillTestPayload(packed), serializer));
                    handle.Write(2, 1, new SerializableObject(new SpillTestPayload(run), serializer));
                    handle.Write(3, 1, new SerializableObject(new SpillTestPayload(scatter), serializer));

                    // Fragmented packed set for collector verification.
                    for (int i = 10; i < 42; i++)
                    {
                        var p = new byte[32 * 1024];
                        p.AsSpan().Fill((byte)i);
                        handle.Write(i, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                    }

                    await store.FlushAllAsync();
                    Assert.True(store.FlushedChunksTotal > 0);

                    Assert.Equal(packed, (await handle.ReadAsync(1, serializer)).Data);
                    Assert.Equal(run, (await handle.ReadAsync(2, serializer)).Data);
                    Assert.Equal(scatter, (await handle.ReadAsync(3, serializer)).Data);

                    // Fragment and collect on real disk (keep keys 10, 14, 18, ..., 38).
                    for (int i = 10; i < 42; i++)
                    {
                        if ((i - 10) % 4 != 0) handle.Free(i);
                    }
                    int gain = store.RunCollectorPass(maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes * 65 / 100, maxCandidates: 32);
                    Assert.True(gain > 0);

                    for (int i = 10; i < 42; i += 4)
                    {
                        var r = await handle.ReadAsync(i, serializer);
                        Assert.Equal((byte)i, r.Data[0]);
                        Assert.Equal((byte)i, r.Data[r.Data.Length - 1]);
                    }

                    // Reset, truncate via IdleDeepClean, and verify recovery reopens a fresh spill file cleanly.
                    handle.ResetTree();
                    store.IdleDeepClean();
                    Assert.Equal(0L, store.TileAllocator.TotalTiles);

                    store.TriggerTerminalFailure(new IOException("Simulated recovery trigger"));
                    store.ResetAfterRecovery();
                    Assert.Null(store.TerminalFailure);

                    handle.Write(99, 1, new SerializableObject(new SpillTestPayload(packed), serializer));
                    await store.FlushAllAsync();
                    Assert.Equal(packed, (await handle.ReadAsync(99, serializer)).Data);
                }

                // All owned spill files must be removed cleanly on Dispose.
                Assert.Empty(Directory.GetFiles(runDir));
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Fact]
        public void TileAllocator_SwarContiguousRunSearch_FindsWordAndExtentBoundaryRuns_AndRejectsWrapAround()
        {
            using var streamMem = new StreamMemoryManager("spill_swar_runs");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);

            // 2 full extents (512 tiles) + 1 partial tail extent (70 tiles) = 582 tiles total.
            long maxDiskBytes = 582L * SpillLayout.TileSizeBytes;
            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: maxDiskBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(582));
                uint[] allIds = new uint[582];
                uint[] allGens = new uint[582];
                Assert.True(ta.TryAllocateTiles(582, fromReservation: true, allIds, allGens, requireContiguous: false));

                void FreeRange(int start, int length)
                {
                    for (int i = start; i < start + length; i++)
                    {
                        ta.AbortReservedTile(allIds[i], allGens[i]);
                    }
                }

                // 1. Free [580..581] (end of partial extent 2) and [0..1] (start of extent 0): must NOT bridge wrap-around!
                FreeRange(580, 2);
                FreeRange(0, 2);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Span<uint> run4 = stackalloc uint[4];
                Assert.False(ta.TryAllocateTiles(4, fromReservation: true, run4, requireContiguous: true));
                ta.ReleaseReservedTiles(4);

                // 2. Free [62..65] straddling 64-bit word boundary (word 0 -> word 1 in extent 0).
                FreeRange(62, 4);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, requireContiguous: true));
                Assert.Equal(new uint[] { 62, 63, 64, 65 }, run4.ToArray());

                // 3. Free [254..258] (5 tiles) straddling extent 0 -> extent 1, where extent 0 has only 2 free (< 5) at its tail!
                FreeRange(254, 5);
                Span<uint> run5 = stackalloc uint[5];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(5));
                Assert.True(ta.TryAllocateTiles(5, fromReservation: true, run5, requireContiguous: true));
                Assert.Equal(new uint[] { 254, 255, 256, 257, 258 }, run5.ToArray());

                // 4. Free 65 contiguous tiles [310..374] straddling multiple 64-bit words in extent 1.
                FreeRange(310, 65);
                uint[] run65 = new uint[65];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(65));
                Assert.True(ta.TryAllocateTiles(65, fromReservation: true, run65, requireContiguous: true));
                Assert.Equal(310u, run65[0]);
                Assert.Equal(374u, run65[64]);

                // 5. Free 7 contiguous tiles [573..579] inside partial tail extent 2 (which already has [580..581] free -> [573..581]).
                FreeRange(573, 7);
                Span<uint> run7 = stackalloc uint[7];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(7));
                Assert.True(ta.TryAllocateTiles(7, fromReservation: true, run7, requireContiguous: true));
                Assert.Equal(573u, run7[0]);
                Assert.Equal(579u, run7[6]);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_SwarContiguousRunSearch_ExercisesIntraWordRunsForAllBranches()
        {
            using var streamMem = new StreamMemoryManager("spill_swar_intraword");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);

            // 2 full extents + 1 partial tail extent (70 tiles) = 582 tiles total.
            const int totalTiles = 582;
            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                uint[] allIds = new uint[totalTiles];
                uint[] allGens = new uint[totalTiles];
                Assert.True(ta.TryAllocateTiles(totalTiles, fromReservation: true, allIds, allGens, requireContiguous: false));

                void FreeRange(int start, int length)
                {
                    for (int i = start; i < start + length; i++)
                    {
                        ta.AbortReservedTile(allIds[i], allGens[i]);
                    }
                }

                // Every run below lies strictly inside a single partially occupied 64-bit word so TryFindRunInWord must return true.
                // count = 2 (bits 10..11 in word 0 of extent 0) after verifying two non-adjacent 1-bit holes cannot satisfy count = 2.
                FreeRange(4, 1);
                FreeRange(6, 1);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(2));
                Span<uint> run2 = stackalloc uint[2];
                Assert.False(ta.TryAllocateTiles(2, fromReservation: true, run2, requireContiguous: true));
                ta.ReleaseReservedTiles(2);
                FreeRange(10, 2);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(2));
                Assert.True(ta.TryAllocateTiles(2, fromReservation: true, run2, requireContiguous: true));
                Assert.Equal(new uint[] { 10, 11 }, run2.ToArray());

                // count = 3 (bits 20..22 in word 0) after verifying isolated 2-bit + 1-bit holes (4 free total) fail.
                FreeRange(14, 2);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(3));
                Span<uint> run3 = stackalloc uint[3];
                Assert.False(ta.TryAllocateTiles(3, fromReservation: true, run3, requireContiguous: true));
                ta.ReleaseReservedTiles(3);
                FreeRange(20, 3);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(3));
                Assert.True(ta.TryAllocateTiles(3, fromReservation: true, run3, requireContiguous: true));
                Assert.Equal(new uint[] { 20, 21, 22 }, run3.ToArray());

                // count = 4 (bits 30..33 in word 0) after verifying isolated 3-bit + smaller holes (7 free total) fail.
                FreeRange(24, 3);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Span<uint> run4 = stackalloc uint[4];
                Assert.False(ta.TryAllocateTiles(4, fromReservation: true, run4, requireContiguous: true));
                ta.ReleaseReservedTiles(4);
                FreeRange(30, 4);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, requireContiguous: true));
                Assert.Equal(new uint[] { 30, 31, 32, 33 }, run4.ToArray());

                // count = 5 (generic SWAR path, bits 40..44 in word 0) after verifying isolated 4-bit + smaller holes fail.
                FreeRange(35, 4);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(5));
                Span<uint> run5 = stackalloc uint[5];
                Assert.False(ta.TryAllocateTiles(5, fromReservation: true, run5, requireContiguous: true));
                ta.ReleaseReservedTiles(5);
                FreeRange(40, 5);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(5));
                Assert.True(ta.TryAllocateTiles(5, fromReservation: true, run5, requireContiguous: true));
                Assert.Equal(new uint[] { 40, 41, 42, 43, 44 }, run5.ToArray());

                // count = 17 (multi-doubling SWAR path, bits 10..26 in word 2 of extent 0) after verifying a 16-bit hole fails.
                FreeRange(70, 16);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(17));
                uint[] run17 = new uint[17];
                Assert.False(ta.TryAllocateTiles(17, fromReservation: true, run17, requireContiguous: true));
                ta.ReleaseReservedTiles(17);
                FreeRange(128 + 10, 17);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(17));
                Assert.True(ta.TryAllocateTiles(17, fromReservation: true, run17, requireContiguous: true));
                Assert.Equal(138u, run17[0]);
                Assert.Equal(154u, run17[16]);
            }

            // Partial final word intra-word run: extent 2 word 1 covers tiles [576..581] (6 bits); free [577..580] only.
            using (var taPartial = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, taPartial.TryReserveTiles(totalTiles));
                uint[] allIds = new uint[totalTiles];
                uint[] allGens = new uint[totalTiles];
                Assert.True(taPartial.TryAllocateTiles(totalTiles, fromReservation: true, allIds, allGens, requireContiguous: false));
                for (int i = 577; i <= 580; i++)
                {
                    taPartial.AbortReservedTile(allIds[i], allGens[i]);
                }

                Span<uint> run4 = stackalloc uint[4];
                Assert.Equal(SpillTileReservationOutcome.Reserved, taPartial.TryReserveTiles(4));
                Assert.True(taPartial.TryAllocateTiles(4, fromReservation: true, run4, requireContiguous: true));
                Assert.Equal(new uint[] { 577, 578, 579, 580 }, run4.ToArray());
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_ContiguousRunSearch_RejectsWrapAroundFromFullFinalExtent()
        {
            using var streamMem = new StreamMemoryManager("spill_swar_wrap_full_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);

            // 3 full extents so the tail run of extent 2 is carried by the fast-skip path into the wrap boundary.
            const int totalTiles = 768;
            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                uint[] allIds = new uint[totalTiles];
                uint[] allGens = new uint[totalTiles];
                // Classless allocation leaves the next-fit cursor on extent 2 so the scan starts there and wraps to extent 0.
                Assert.True(ta.TryAllocateTiles(totalTiles, fromReservation: true, allIds, allGens, requireContiguous: true));
                Assert.Equal(2, ta.NextAllocExtentForTests);

                foreach (int i in new[] { 766, 767, 0, 1 })
                {
                    ta.AbortReservedTile(allIds[i], allGens[i]);
                }

                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Span<uint> run4 = stackalloc uint[4];
                Assert.False(ta.TryAllocateTiles(4, fromReservation: true, run4, requireContiguous: true));
                ta.ReleaseReservedTiles(4);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_ContiguousRunSearch_FastSkipExtendsMultiWordTailRunAcrossExtentBoundary()
        {
            using var streamMem = new StreamMemoryManager("spill_swar_tail64_extend");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int totalTiles = 512;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                uint[] allIds = new uint[totalTiles];
                uint[] allGens = new uint[totalTiles];
                Assert.True(ta.TryAllocateTiles(totalTiles, fromReservation: true, allIds, allGens, requireContiguous: true));

                // Free 76 trailing tiles [180..255] in extent 0 (all 64 bits of word 3 + top 12 bits of word 2) and 10 leading tiles [256..265] in extent 1.
                for (int i = 180; i <= 265; i++)
                {
                    ta.AbortReservedTile(allIds[i], allGens[i]);
                }

                // Request count = 80 > 76 (freeInExt in extent 0): fast-skip must extend tailOnes == 64 into word 2 to carry all 76 tiles into extent 1.
                uint[] run80 = new uint[80];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(80));
                Assert.True(ta.TryAllocateTiles(80, fromReservation: true, run80, Span<uint>.Empty, requireContiguous: true));
                Assert.Equal(180u, run80[0]);
                Assert.Equal(259u, run80[79]);
                ta.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_ContiguousRunSearch_BridgesAcrossStartExtentBoundary_AndStopsAtIneligibleClass()
        {
            using var streamMem = new StreamMemoryManager("spill_swar_bridge_start_extent");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int totalTiles = 768;
            const int committing = (int)SpillPlacementClass.Committing;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            // Part 1: startExtent = 1; free [254..257] bridges the tail of extent 0 (startExtent - 1) into extent 1 (startExtent).
            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                uint[] allIds = new uint[totalTiles];
                uint[] allGens = new uint[totalTiles];
                Assert.True(ta.TryAllocateTiles(totalTiles, fromReservation: true, allIds, allGens, requireContiguous: true));

                // Move classless next-fit cursor onto extent 1.
                ta.AbortReservedTile(allIds[300], allGens[300]);
                Span<uint> one = stackalloc uint[1];
                Span<uint> oneGen = stackalloc uint[1];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(1));
                Assert.True(ta.TryAllocateTiles(1, fromReservation: true, one, oneGen, requireContiguous: true));
                Assert.Equal(300u, one[0]);

                foreach (int i in new[] { 254, 255, 256, 257 })
                {
                    ta.AbortReservedTile(allIds[i], allGens[i]);
                }

                Span<uint> run4 = stackalloc uint[4];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, requireContiguous: true));
                Assert.Equal(new uint[] { 254, 255, 256, 257 }, run4.ToArray());
            }

            // Part 2: Pass 1 must NOT bridge from extent 0 (Committing) into extent 1 (Staging) when startExtent = 1.
            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                uint[] e0Ids = new uint[256];
                uint[] e0Gens = new uint[256];
                uint[] e1Ids = new uint[256];
                uint[] e1Gens = new uint[256];
                uint[] e2Ids = new uint[256];
                uint[] e2Gens = new uint[256];
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, e0Ids, e0Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, e1Ids, e1Gens, requireContiguous: true, preferredPlacementClass: staging));
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, e2Ids, e2Gens, requireContiguous: true, preferredPlacementClass: committing));

                // Move Committing cursor to extent 1 (initially Committing), then free and reassign extent 1 to Staging so
                // Pass 1 starts on Staging extent 1 and must NOT bridge extent 0's tail [254,255] into Staging's head [256,257].
                for (int i = 0; i < 256; i++)
                {
                    ta.AbortReservedTile(e1Ids[i], e1Gens[i]);
                }
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(256));
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, e1Ids, e1Gens, requireContiguous: true, preferredPlacementClass: committing));
                for (int i = 0; i < 256; i++)
                {
                    ta.AbortReservedTile(e1Ids[i], e1Gens[i]);
                }
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(256));
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, e1Ids, e1Gens, requireContiguous: true, preferredPlacementClass: staging));

                // Free [254, 255] in Committing extent 0, two isolated single tiles in Committing extent 2 (so Pass 1 runs with
                // 4 Committing free tiles total), and [256, 257] in Staging extent 1. Pass 1 starts at extent 1, wraps to extent 0,
                // carries runLen=2, and must break at Staging extent 1 (4 Pass-1 probes), then Pass 2 borrows [254..257] (> 4 probes).
                ta.AbortReservedTile(e0Ids[254], e0Gens[254]);
                ta.AbortReservedTile(e0Ids[255], e0Gens[255]);
                ta.AbortReservedTile(e1Ids[0], e1Gens[0]);
                ta.AbortReservedTile(e1Ids[1], e1Gens[1]);
                ta.AbortReservedTile(e2Ids[10], e2Gens[10]);
                ta.AbortReservedTile(e2Ids[12], e2Gens[12]);

                Span<uint> run4 = stackalloc uint[4];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, Span<uint>.Empty, requireContiguous: true, preferredPlacementClass: committing));
                Assert.Equal(new uint[] { 254, 255, 256, 257 }, run4.ToArray());
                Assert.True(ta.LastAllocationExtentProbesForTests > 4, $"Expected Pass 1 to reject cross-class bridge at startExtent=1 and fall back to Pass 2, got probes={ta.LastAllocationExtentProbesForTests}");
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(1)]
        [InlineData(2)]
        [InlineData(3)]
        [InlineData(4)]
        public void TileAllocator_ContiguousRunSearch_MatchesBruteForceModel(int seed)
        {
            using var streamMem = new StreamMemoryManager($"spill_swar_model_{seed}");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            var rng = new Random(seed);
            int[] counts = { 2, 3, 4, 5, 7, 31, 63, 64, 65, 100, 130, 255, 256, 257, 300 };
            double[] freeRatios = { 0.3, 0.6, 0.9, 0.97 };

            for (int round = 0; round < 16; round++)
            {
                // Alternate a partial tail extent (ends mid-word) with a full tail extent (reaches the wrap guard).
                int totalTiles = round % 2 == 0 ? 582 : 768;
                using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
                {
                    Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                    uint[] allIds = new uint[totalTiles];
                    uint[] allGens = new uint[totalTiles];
                    Assert.True(ta.TryAllocateTiles(totalTiles, fromReservation: true, allIds, allGens, requireContiguous: true));

                    bool[] free = new bool[totalTiles];
                    double ratio = freeRatios[round % freeRatios.Length];
                    for (int i = 0; i < totalTiles; i++)
                    {
                        Assert.Equal((uint)i, allIds[i]);
                        if (rng.NextDouble() < ratio)
                        {
                            ta.AbortReservedTile(allIds[i], allGens[i]);
                            free[i] = true;
                        }
                    }
                    int freeCount = free.Count(f => f);
                    ta.VerifyAffinityBucketsForTests();

                    for (int trial = 0; trial < 64; trial++)
                    {
                        int count = counts[rng.Next(counts.Length)];
                        int cls = rng.Next(-1, 3);
                        if (count > freeCount)
                        {
                            continue;
                        }

                        bool exists = false;
                        int run = 0;
                        for (int i = 0; i < totalTiles && !exists; i++)
                        {
                            run = free[i] ? run + 1 : 0;
                            exists = run >= count;
                        }

                        uint[] ids = new uint[count];
                        uint[] gens = new uint[count];
                        Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(count));
                        bool ok = ta.TryAllocateTiles(count, fromReservation: true, ids, gens, requireContiguous: true, preferredPlacementClass: cls);
                        Assert.True(exists == ok, $"seed={seed} round={round} trial={trial} count={count} cls={cls} exists={exists} ok={ok}");
                        if (!ok)
                        {
                            ta.ReleaseReservedTiles(count);
                            continue;
                        }

                        ta.VerifyAffinityBucketsForTests();
                        for (int i = 0; i < count; i++)
                        {
                            Assert.Equal(ids[0] + (uint)i, ids[i]);
                            Assert.True(free[ids[i]], $"tile {ids[i]} was not free");
                        }
                        for (int i = 0; i < count; i++)
                        {
                            ta.AbortReservedTile(ids[i], gens[i]);
                        }
                        ta.VerifyAffinityBucketsForTests();
                    }
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_SoftPlacementClassAffinity_ResetBeatsBorrowAndBorrowKeepsContiguity()
        {
            using var streamMem = new StreamMemoryManager("spill_extent_affinity_reset");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int committing = (int)SpillPlacementClass.Committing;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: -1, emergencyReserveTiles: 0))
            {
                // Grow exactly 3 unassigned extents (768 tiles).
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(768));
                ta.ReleaseReservedTiles(768);

                uint[] Alloc(int count, int cls, out uint[] gens)
                {
                    uint[] ids = new uint[count];
                    gens = new uint[count];
                    Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(count));
                    Assert.True(ta.TryAllocateTiles(count, fromReservation: true, ids, gens, requireContiguous: true, preferredPlacementClass: cls));
                    for (int i = 1; i < count; i++)
                    {
                        Assert.Equal(ids[0] + (uint)i, ids[i]);
                    }
                    ta.VerifyAffinityBucketsForTests();
                    return ids;
                }

                // Extent 0 -> Staging (filled), extent 1 -> Committing (filled), extent 2 -> Staging.
                uint[] stg0 = Alloc(4, staging, out var stg0Gens);
                Assert.Equal(0u, stg0[0]);
                Alloc(252, staging, out _);
                Assert.Equal(256u, Alloc(256, committing, out _)[0]);
                uint[] stg2 = Alloc(4, staging, out var stg2Gens);
                Assert.Equal(512u, stg2[0]);

                // Extent 0 gets a free 4-run but stays Staging; extent 2 becomes completely free and must drop its affinity.
                for (int i = 0; i < 4; i++)
                {
                    ta.AbortReservedTile(stg0[i], stg0Gens[i]);
                    ta.AbortReservedTile(stg2[i], stg2Gens[i]);
                }
                ta.VerifyAffinityBucketsForTests();

                // With the reset, Pass 1 claims unassigned extent 2 (tile 512); without it, Pass 2 would borrow Staging's extent 0 (tile 0).
                Assert.Equal(512u, Alloc(4, committing, out _)[0]);

                // Fill the rest of extent 2; the next Committing run must skip Pass 1 in O(1) and borrow extent 0 contiguously.
                Assert.Equal(516u, Alloc(252, committing, out _)[0]);
                Assert.Equal(0u, Alloc(4, committing, out _)[0]);
                Assert.Equal(1, ta.LastAllocationExtentProbesForTests);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_SoftPlacementClassAffinity_FragmentedOwnClassCachesNegativeRunSearchAndInvalidatesOnFree()
        {
            using var streamMem = new StreamMemoryManager("spill_affinity_neg_cache");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int stagingExtents = 16;
            const int committingExtents = 64;
            const int totalTiles = (stagingExtents + committingExtents) * SpillLayout.TilesPerExtent;
            const int committing = (int)SpillPlacementClass.Committing;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                uint[] stg0Ids = new uint[SpillLayout.TilesPerExtent];
                uint[] stg0Gens = new uint[SpillLayout.TilesPerExtent];
                uint[] ids = new uint[SpillLayout.TilesPerExtent];
                uint[] gens = new uint[SpillLayout.TilesPerExtent];

                // Create 16 Staging extents with 2 isolated single free tiles each (32 total free, 0 contiguous 4-runs).
                for (int e = 0; e < stagingExtents; e++)
                {
                    Assert.True(ta.TryAllocateTiles(SpillLayout.TilesPerExtent, fromReservation: true, ids, gens, requireContiguous: true, preferredPlacementClass: staging));
                    if (e == 0)
                    {
                        Array.Copy(ids, stg0Ids, ids.Length);
                        Array.Copy(gens, stg0Gens, gens.Length);
                    }
                    ta.AbortReservedTile(ids[0], gens[0]);
                    ta.AbortReservedTile(ids[2], gens[2]);
                }

                // Create 64 Committing extents each with a contiguous 4-run at offset 0..3.
                for (int e = 0; e < committingExtents; e++)
                {
                    Assert.True(ta.TryAllocateTiles(SpillLayout.TilesPerExtent, fromReservation: true, ids, gens, requireContiguous: true, preferredPlacementClass: committing));
                    for (int t = 0; t < 4; t++)
                    {
                        ta.AbortReservedTile(ids[t], gens[t]);
                    }
                }

                // 1st Staging 4-run discovers no contiguous 4-run in own-class extents, records negative cache, and borrows from Committing.
                Span<uint> run4 = stackalloc uint[4];
                Span<uint> run4Gens = stackalloc uint[4];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: staging));
                Assert.True(run4[0] >= (uint)(stagingExtents * SpillLayout.TilesPerExtent));
                for (int t = 0; t < 4; t++)
                {
                    ta.AbortReservedTile(run4[t], run4Gens[t]);
                }

                // 2nd Staging 4-run skips Pass 1 in O(1) via negative-run cache (probing only 1 borrow extent!).
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: staging));
                Assert.Equal(1, ta.LastAllocationExtentProbesForTests);
                for (int t = 0; t < 4; t++)
                {
                    ta.AbortReservedTile(run4[t], run4Gens[t]);
                }

                // Freeing tiles 1 and 3 in Staging extent 0 forms a contiguous 4-run [0..3] and invalidates Staging's negative cache.
                ta.AbortReservedTile(stg0Ids[1], stg0Gens[1]);
                ta.AbortReservedTile(stg0Ids[3], stg0Gens[3]);

                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: staging));
                Assert.Equal(new uint[] { 0, 1, 2, 3 }, run4.ToArray());
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_SoftPlacementClassAffinity_IsolatedOwnClassFreeKeepsFailedPreferredSearchSkipped()
        {
            using var streamMem = new StreamMemoryManager("spill_affinity_isolated_free");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int committingExtents = 64;
            const int stagingExtents = 16;
            const int totalTiles = (committingExtents + stagingExtents) * SpillLayout.TilesPerExtent;
            const int committing = (int)SpillPlacementClass.Committing;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                var cIds = new uint[committingExtents][];
                var cGens = new uint[committingExtents][];
                uint[] ids = new uint[SpillLayout.TilesPerExtent];
                uint[] gens = new uint[SpillLayout.TilesPerExtent];

                // Long-lived class: 64 Committing extents fragmented by isolated single-tile holes (no 4-run).
                for (int e = 0; e < committingExtents; e++)
                {
                    cIds[e] = new uint[SpillLayout.TilesPerExtent];
                    cGens[e] = new uint[SpillLayout.TilesPerExtent];
                    Assert.True(ta.TryAllocateTiles(SpillLayout.TilesPerExtent, fromReservation: true, cIds[e], cGens[e], requireContiguous: true, preferredPlacementClass: committing));
                    ta.AbortReservedTile(cIds[e][0], cGens[e][0]);
                    ta.AbortReservedTile(cIds[e][2], cGens[e][2]);
                }

                // Short-lived class: 16 Staging extents, each with a free 4-run.
                for (int e = 0; e < stagingExtents; e++)
                {
                    Assert.True(ta.TryAllocateTiles(SpillLayout.TilesPerExtent, fromReservation: true, ids, gens, requireContiguous: true, preferredPlacementClass: staging));
                    for (int t = 0; t < 4; t++)
                    {
                        ta.AbortReservedTile(ids[t], gens[t]);
                    }
                }

                Span<uint> run4 = stackalloc uint[4];
                Span<uint> run4Gens = stackalloc uint[4];
                void AllocAndReturnCommittingRun(out uint firstTile, out int probes)
                {
                    Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                    Span<uint> got = stackalloc uint[4];
                    Span<uint> gotGens = stackalloc uint[4];
                    Assert.True(ta.TryAllocateTiles(4, fromReservation: true, got, gotGens, requireContiguous: true, preferredPlacementClass: committing));
                    firstTile = got[0];
                    probes = ta.LastAllocationExtentProbesForTests;
                    for (int t = 0; t < 4; t++)
                    {
                        ta.AbortReservedTile(got[t], gotGens[t]);
                    }
                }

                // First miss records the negative cache and borrows a Staging run; the repeat is O(1).
                AllocAndReturnCommittingRun(out uint first, out _);
                Assert.Equal((uint)(committingExtents * SpillLayout.TilesPerExtent), first);
                AllocAndReturnCommittingRun(out _, out int warmProbes);
                Assert.Equal(1, warmProbes);

                // Steady state: an isolated Committing tile dies between allocations; it cannot form a 4-run, so Pass 1 must stay skipped.
                for (int i = 0; i < 8; i++)
                {
                    ta.AbortReservedTile(cIds[i][100], cGens[i][100]);
                    AllocAndReturnCommittingRun(out _, out int probes);
                    Assert.True(probes <= 2, $"Isolated own-class free re-opened a failed Pass 1: iteration {i} probed {probes} extents.");
                }

                // A free that does complete a 4-run must still re-open Pass 1 (intra-word, cross-word, and cross-extent).
                ta.AbortReservedTile(cIds[0][1], cGens[0][1]);
                ta.AbortReservedTile(cIds[0][3], cGens[0][3]);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.Equal(new uint[] { 0, 1, 2, 3 }, run4.ToArray());

                // Re-miss to populate negative cache, then complete a cross-word 4-run [62..65] by freeing bit 63 last.
                AllocAndReturnCommittingRun(out _, out _);
                ta.AbortReservedTile(cIds[1][62], cGens[1][62]);
                ta.AbortReservedTile(cIds[1][64], cGens[1][64]);
                ta.AbortReservedTile(cIds[1][65], cGens[1][65]);
                AllocAndReturnCommittingRun(out _, out int beforeCrossWordProbes);
                Assert.Equal(1, beforeCrossWordProbes);
                ta.AbortReservedTile(cIds[1][63], cGens[1][63]);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.Equal(new uint[] { 318, 319, 320, 321 }, run4.ToArray());

                // Re-miss to populate negative cache, then complete a cross-extent 4-run [254..257] freeing extent 0's tail slot 255 LAST
                // (pins the forward slot + 1 + above == TilesPerExtent cross-extent invalidation branch).
                AllocAndReturnCommittingRun(out _, out _);
                ta.AbortReservedTile(cIds[1][1], cGens[1][1]);
                ta.AbortReservedTile(cIds[0][254], cGens[0][254]);
                AllocAndReturnCommittingRun(out _, out int beforeCrossExtFwdProbes);
                Assert.Equal(1, beforeCrossExtFwdProbes);
                ta.AbortReservedTile(cIds[0][255], cGens[0][255]);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.Equal(new uint[] { 254, 255, 256, 257 }, run4.ToArray());

                // Re-miss with [510, 511, 512] already free (3 < 4), then free extent 2's slot 1 (tile 513, forming [512,513,514] = 3 < 4
                // inside extent 2 alone, but bridging backwards via slot 0 into extent 1's free tail [510,511] to form [510..514]).
                // Pins the backward below == slot cross-extent invalidation branch.
                ta.AbortReservedTile(cIds[1][254], cGens[1][254]);
                ta.AbortReservedTile(cIds[1][255], cGens[1][255]);
                AllocAndReturnCommittingRun(out _, out _);
                AllocAndReturnCommittingRun(out _, out int beforeCrossExtBwdProbes);
                Assert.Equal(1, beforeCrossExtBwdProbes);
                ta.AbortReservedTile(cIds[2][1], cGens[2][1]);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.Equal(new uint[] { 510, 511, 512, 513 }, run4.ToArray());
                ta.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_SoftPlacementClassAffinity_OwnClassFreeMeasuresWordStartRunAndStopsAtLastExtent()
        {
            using var streamMem = new StreamMemoryManager("spill_affinity_word_start_last_extent_free");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int committing = (int)SpillPlacementClass.Committing;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: 512 * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(512));
                uint[] sIds = new uint[256];
                uint[] sGens = new uint[256];
                uint[] cIds = new uint[256];
                uint[] cGens = new uint[256];
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, sIds, sGens, requireContiguous: true, preferredPlacementClass: staging));
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, cIds, cGens, requireContiguous: true, preferredPlacementClass: committing));

                // Staging extent 0: a free 4-run to borrow; Committing extent 1 (the last extent): slots {62,63} | {65} | {127} (bit 63 of word 1).
                for (int t = 0; t < 4; t++)
                {
                    ta.AbortReservedTile(sIds[t], sGens[t]);
                }
                foreach (int t in new[] { 62, 63, 65, 127 })
                {
                    ta.AbortReservedTile(cIds[t], cGens[t]);
                }

                Span<uint> run4 = stackalloc uint[4];
                Span<uint> run4Gens = stackalloc uint[4];
                int AllocAndReturnCommittingRun()
                {
                    Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                    Span<uint> got = stackalloc uint[4];
                    Span<uint> gotGens = stackalloc uint[4];
                    Assert.True(ta.TryAllocateTiles(4, fromReservation: true, got, gotGens, requireContiguous: true, preferredPlacementClass: committing));
                    Assert.Equal(0u, got[0]);
                    for (int t = 0; t < 4; t++)
                    {
                        ta.AbortReservedTile(got[t], gotGens[t]);
                    }
                    return ta.LastAllocationExtentProbesForTests;
                }

                // Pass 1 misses and records the negative cache; the repeat skips Pass 1 and borrows from extent 0 in one probe.
                AllocAndReturnCommittingRun();
                Assert.Equal(1, AllocAndReturnCommittingRun());

                // Freeing the last slot of the last extent must not probe a successor extent, and keeps the cache.
                ta.AbortReservedTile(cIds[255], cGens[255]);
                Assert.Equal(1, AllocAndReturnCommittingRun());

                // Freeing slot 64 (bit 0 of word 1) joins {62,63} from word 0 with {65}: the 4-run must re-open Pass 1.
                ta.AbortReservedTile(cIds[64], cGens[64]);
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.Equal(new uint[] { 318, 319, 320, 321 }, run4.ToArray());
                ta.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_SoftPlacementClassAffinity_GrowthReopensFailedPreferredSearch()
        {
            using var streamMem = new StreamMemoryManager("spill_affinity_growth_reopens");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int committing = (int)SpillPlacementClass.Committing;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: -1, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(512));
                uint[] cIds = new uint[256];
                uint[] cGens = new uint[256];
                uint[] sIds = new uint[256];
                uint[] sGens = new uint[256];
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, cIds, cGens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, sIds, sGens, requireContiguous: true, preferredPlacementClass: staging));

                // Committing extent 0: 4 isolated holes (Pass 1 runs and misses); Staging extent 1: a free 4-run to borrow.
                foreach (int t in new[] { 0, 2, 4, 6 })
                {
                    ta.AbortReservedTile(cIds[t], cGens[t]);
                }
                for (int t = 0; t < 4; t++)
                {
                    ta.AbortReservedTile(sIds[t], sGens[t]);
                }

                Span<uint> run4 = stackalloc uint[4];
                Span<uint> run4Gens = stackalloc uint[4];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.Equal(256u, run4[0]);
                for (int t = 0; t < 4; t++)
                {
                    ta.AbortReservedTile(run4[t], run4Gens[t]);
                }

                // 8 free tiles; reserving 9 grows a fresh unassigned extent, which must re-open Committing's Pass 1.
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(9));
                ta.ReleaseReservedTiles(5);
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.Equal(512u, run4[0]);
                ta.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_GatherFreeTilesViaBitmaps_PrefersOwnClassBeforeBorrowing()
        {
            using var streamMem = new StreamMemoryManager("spill_gather_two_phase");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int totalTiles = 512;
            const int committing = (int)SpillPlacementClass.Committing;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                uint[] sIds = new uint[256];
                uint[] sGens = new uint[256];
                uint[] cIds = new uint[256];
                uint[] cGens = new uint[256];
                // Place Staging in extent 0 and Committing in extent 1 so a naive linear scan from extent 0 would pick {0,2,4,6} and fail.
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, sIds, sGens, requireContiguous: true, preferredPlacementClass: staging));
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, cIds, cGens, requireContiguous: true, preferredPlacementClass: committing));

                // Create isolated non-contiguous holes: 4 in Staging extent 0, 2 in Committing extent 1.
                ta.AbortReservedTile(sIds[0], sGens[0]);
                ta.AbortReservedTile(sIds[2], sGens[2]);
                ta.AbortReservedTile(sIds[4], sGens[4]);
                ta.AbortReservedTile(sIds[6], sGens[6]);
                ta.AbortReservedTile(cIds[0], cGens[0]);
                ta.AbortReservedTile(cIds[2], cGens[2]);

                // Non-contiguous Committing allocation of 4 tiles must gather own-class {256, 258} first, then borrow {0, 2}.
                Span<uint> got = stackalloc uint[4];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, got, Span<uint>.Empty, requireContiguous: false, preferredPlacementClass: committing));
                Assert.Equal(new uint[] { 256, 258, 0, 2 }, got.ToArray());

                // With 0 own-class/unassigned free tiles remaining, next non-contiguous Committing allocation borrows {4, 6}.
                Span<uint> got2 = stackalloc uint[2];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(2));
                Assert.True(ta.TryAllocateTiles(2, fromReservation: true, got2, Span<uint>.Empty, requireContiguous: false, preferredPlacementClass: committing));
                Assert.Equal(new uint[] { 4, 6 }, got2.ToArray());
                ta.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_TryTruncateTrailingFreeExtents_ResetsCursorsAndAffinityBuckets()
        {
            using var streamMem = new StreamMemoryManager("spill_truncate_affinity_cursors");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int committing = (int)SpillPlacementClass.Committing;
            const int ephemeral = (int)SpillPlacementClass.EphemeralTree;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: -1, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(768));
                uint[] e0Ids = new uint[256];
                uint[] e0Gens = new uint[256];
                uint[] e1Ids = new uint[256];
                uint[] e1Gens = new uint[256];
                uint[] e2Ids = new uint[4];
                uint[] e2Gens = new uint[4];
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, e0Ids, e0Gens, requireContiguous: true, preferredPlacementClass: committing));
                Assert.True(ta.TryAllocateTiles(256, fromReservation: true, e1Ids, e1Gens, requireContiguous: true, preferredPlacementClass: staging));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, e2Ids, e2Gens, requireContiguous: true, preferredPlacementClass: ephemeral));
                ta.ReleaseReservedTiles(252);
                Assert.Equal(2, ta.GetNextAllocExtentForClassForTests(SpillPlacementClass.EphemeralTree));

                // Free extent 2 completely so it resets to unassigned and can be truncated while EphemeralTree's cursor points to extent 2.
                for (int i = 0; i < 4; i++)
                {
                    ta.AbortReservedTile(e2Ids[i], e2Gens[i]);
                }
                Assert.True(ta.TryTruncateTrailingFreeExtents(1, out long newLen));
                Assert.Equal(512L * SpillLayout.TileSizeBytes, newLen);
                Assert.Equal(0, ta.GetNextAllocExtentForClassForTests(SpillPlacementClass.EphemeralTree));
                ta.VerifyAffinityBucketsForTests();

                // Free a 4-run in extent 0 and allocate for EphemeralTree: must borrow cleanly with exact affinity bucket accounting.
                for (int i = 0; i < 4; i++)
                {
                    ta.AbortReservedTile(e0Ids[i], e0Gens[i]);
                }
                Span<uint> run4 = stackalloc uint[4];
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, Span<uint>.Empty, requireContiguous: true, preferredPlacementClass: ephemeral));
                Assert.Equal(new uint[] { 0, 1, 2, 3 }, run4.ToArray());
                ta.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_SoftPlacementClassAffinity_RepeatedBorrowingSkipsEmptyPreferredPassInConstantProbes()
        {
            using var streamMem = new StreamMemoryManager("spill_affinity_o1_borrow");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var meta = new SpillMetadataBudget(-1);
            const int extentCount = 256;
            const int totalTiles = extentCount * SpillLayout.TilesPerExtent;
            const int committing = (int)SpillPlacementClass.Committing;
            const int staging = (int)SpillPlacementClass.StagingBuffer;

            using (var ta = new SpillTileAllocator(alloc, meta, maxDiskBytes: totalTiles * (long)SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                // Populate all N extents as Committing with 252 allocated + 4 contiguous free tiles each.
                Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(totalTiles));
                uint[] ids = new uint[SpillLayout.TilesPerExtent];
                uint[] gens = new uint[SpillLayout.TilesPerExtent];
                for (int e = 0; e < extentCount; e++)
                {
                    Assert.True(ta.TryAllocateTiles(SpillLayout.TilesPerExtent, fromReservation: true, ids, gens, requireContiguous: true, preferredPlacementClass: committing));
                    for (int t = 0; t < 4; t++)
                    {
                        ta.AbortReservedTile(ids[t], gens[t]);
                    }
                }

                // Repeatedly allocate+abort 4-tile and 1-tile StagingBuffer runs: Pass 1 must skip in O(1) without scanning N extents.
                Span<uint> run4 = stackalloc uint[4];
                Span<uint> run4Gens = stackalloc uint[4];
                for (int iter = 0; iter < 8; iter++)
                {
                    Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(4));
                    Assert.True(ta.TryAllocateTiles(4, fromReservation: true, run4, run4Gens, requireContiguous: true, preferredPlacementClass: staging));
                    Assert.Equal(1, ta.LastAllocationExtentProbesForTests);
                    for (int t = 0; t < 4; t++)
                    {
                        ta.AbortReservedTile(run4[t], run4Gens[t]);
                    }
                }

                Span<uint> run1 = stackalloc uint[1];
                Span<uint> run1Gens = stackalloc uint[1];
                for (int iter = 0; iter < 8; iter++)
                {
                    Assert.Equal(SpillTileReservationOutcome.Reserved, ta.TryReserveTiles(1));
                    Assert.True(ta.TryAllocateTiles(1, fromReservation: true, run1, run1Gens, requireContiguous: true, preferredPlacementClass: staging));
                    Assert.Equal(1, ta.LastAllocationExtentProbesForTests);
                    ta.AbortReservedTile(run1[0], run1Gens[0]);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmptyStreamNameStateManagerDoesNotPublishSpillMetrics()
        {
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_empty_stream_metrics_{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);
            var observedSpillInstruments = new List<string>();
            using var meter = new Meter($"test_empty_stream_{Guid.NewGuid():N}");
            using var listener = new MeterListener();
            listener.InstrumentPublished = (inst, ml) =>
            {
                if (ReferenceEquals(inst.Meter, meter) && inst.Name.StartsWith("flowtide_spill_", StringComparison.Ordinal))
                {
                    lock (observedSpillInstruments)
                    {
                        observedSpillInstruments.Add(inst.Name);
                    }
                    ml.EnableMeasurementEvents(inst);
                }
            };
            listener.Start();

            try
            {
                using var manager = new StateManagerSync<object>(new StateManagerOptions()
                {
                    CachePageCount = 100,
                    MinCachePageCount = 0,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = tempDir },
                    SpillStoreOptions = new SpillStoreOptions()
                    {
                        BufferBytes = 2 * 1024 * 1024,
                        ScratchBytes = 4 * 1024 * 1024,
                        CodecPoolBytes = 4 * 1024 * 1024,
                        DisableRemoteSpill = true
                    }
                }, NullLoggerFactory.Instance, meter, string.Empty, GlobalMemoryManager.Instance);

                await manager.InitializeAsync();
                listener.RecordObservableInstruments();

                Assert.NotNull(manager.SpillStoreForTests);
                Assert.NotNull(manager.CodecWorkspacePool);
                Assert.Empty(observedSpillInstruments);
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task NamedStreamStateManagerPublishesTaggedSpillMetrics()
        {
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_named_stream_metrics_{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);
            var observedMeasurements = new List<(string Instrument, string? Stream)>();
            using var meter = new Meter($"test_named_stream_{Guid.NewGuid():N}");
            using var listener = new MeterListener();
            listener.InstrumentPublished = (inst, ml) =>
            {
                if (ReferenceEquals(inst.Meter, meter) && inst.Name.StartsWith("flowtide_spill_", StringComparison.Ordinal))
                {
                    ml.EnableMeasurementEvents(inst);
                }
            };
            listener.SetMeasurementEventCallback<long>((inst, _, tags, _) =>
            {
                if (!ReferenceEquals(inst.Meter, meter))
                {
                    return;
                }
                string? stream = null;
                for (int i = 0; i < tags.Length; i++)
                {
                    if (tags[i].Key == "stream")
                    {
                        stream = tags[i].Value as string;
                        break;
                    }
                }
                lock (observedMeasurements)
                {
                    observedMeasurements.Add((inst.Name, stream));
                }
            });
            listener.Start();

            try
            {
                using var manager = new StateManagerSync<object>(new StateManagerOptions()
                {
                    CachePageCount = 100,
                    MinCachePageCount = 0,
                    TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = tempDir },
                    SpillStoreOptions = new SpillStoreOptions()
                    {
                        BufferBytes = 2 * 1024 * 1024,
                        ScratchBytes = 4 * 1024 * 1024,
                        CodecPoolBytes = 4 * 1024 * 1024
                    }
                }, NullLoggerFactory.Instance, meter, "named_stream", GlobalMemoryManager.Instance);

                await manager.InitializeAsync();
                listener.RecordObservableInstruments();

                Assert.NotNull(manager.SpillStoreForTests);
                Assert.NotNull(manager.CodecWorkspacePool);
                Assert.Contains(observedMeasurements, m => m.Instrument == "flowtide_spill_local_bytes" && m.Stream == "named_stream");
                Assert.Contains(observedMeasurements, m => m.Instrument == "flowtide_spill_codec_pool_bytes" && m.Stream == "named_stream");
                Assert.All(observedMeasurements, m => Assert.Equal("named_stream", m.Stream));
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }
    }
}
