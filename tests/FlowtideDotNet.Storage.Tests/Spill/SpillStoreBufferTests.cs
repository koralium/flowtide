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
using FlowtideDotNet.Storage.StateManager.Internal;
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
    }
}
