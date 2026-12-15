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
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [CollectionDefinition("SpillStoreConcurrencyRace", DisableParallelization = true)]
    public sealed class SpillStoreConcurrencyRaceCollection
    {
    }

    [Collection("SpillStoreConcurrencyRace")]
    public sealed class SpillStoreConcurrencyTests
    {
        [Fact]
        public async Task ConcurrentLockFreePins_ReadersWritersCollectorAndIdleTruncate_ZeroCorruptionZeroLeak()
        {
            using var streamMem = new StreamMemoryManager("spill_lockfree_stress");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096);
            var opts = new SpillStoreOptions
            {
                BufferBytes = 4L * 1024 * 1024,
                ScratchBytes = 16L * 1024 * 1024
            };
            var serializer = new SpillTestPayloadSerializer();
            const int KeyCount = 128;

            using (var store = new SpillStore(mem, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var bulkHandle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                // Seed all keys into Extent 0 first so live keys reside in Extent 0 while trailing Extent 1 is freeable.
                for (long k = 0; k < KeyCount; k++)
                {
                    var payload = SpillStoreTestHelpers.MakeKeyStampedPayload(k, version: 1, len: 16 * 1024 + (int)(k % 5) * 1024);
                    handle.Write(k, version: 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                }
                await store.FlushAllAsync();

                // Expand into Extent 1 (>= 512 tiles) via bulkHandle, then release bulkHandle so Extent 1 is
                // completely free and eligible for IdleDeepClean truncation concurrently with readers/writers/collector.
                byte[] extPage = new byte[240 * 1024];
                extPage.AsSpan().Fill(0x33);
                for (int i = 0; i < 260; i++)
                {
                    bulkHandle.WriteDirect(10_000L + i, new SerializableObject(new SpillTestPayload(extPage), serializer));
                }
                await store.FlushAllAsync();
                Assert.True(store.TileAllocator.TotalTiles >= 512);
                bulkHandle.ResetTree();

                using var cts = new CancellationTokenSource();
                var token = cts.Token;
                using var startGate = new ManualResetEventSlim(false);
                using var writersGate = new ManualResetEventSlim(false);
                int collectorRuns = 0;
                int readerHits = 0;
                int truncationsObserved = 0;
                long prevTotalTiles = store.TileAllocator.TotalTiles;

                // 4 parallel readers hammering lock-free TryPinLiveTile / TryPinChunkRaw + Unpin.
                var readers = new Task[4];
                for (int r = 0; r < readers.Length; r++)
                {
                    int readerId = r;
                    readers[r] = Task.Run(async () =>
                    {
                        startGate.Wait();
                        var rng = new Random(1000 + readerId);
                        while (!token.IsCancellationRequested)
                        {
                            long k = rng.Next(0, KeyCount);
                            if (handle.TryReadAsync(k, serializer, out var vt))
                            {
                                var obj = await vt;
                                SpillStoreTestHelpers.AssertKeyStampedPayload(k, obj.Data);
                                Interlocked.Increment(ref readerHits);
                            }
                        }
                    });
                }

                // 2 writers constantly overwriting, deleting, and re-writing keys across chunks & disk tiles.
                var writers = new Task[2];
                for (int w = 0; w < writers.Length; w++)
                {
                    int writerId = w;
                    writers[w] = Task.Run(() =>
                    {
                        writersGate.Wait(token);
                        long ver = 2 + writerId * 100_000L;
                        for (int iter = 0; iter < 500; iter++)
                        {
                            long k = (iter * 13 + writerId * 7) % KeyCount;
                            if ((iter & 7) == 0)
                            {
                                handle.Free(k);
                            }
                            else
                            {
                                long v = ++ver;
                                var payload = SpillStoreTestHelpers.MakeKeyStampedPayload(k, v, len: 12 * 1024 + (iter % 5) * 1024);
                                handle.Write(k, v, new SerializableObject(new SpillTestPayload(payload), serializer));
                            }
                        }
                    });
                }

                // 1 collector / IdleDeepClean loop competing with concurrent lock-free readers & writers.
                var collector = Task.Run(() =>
                {
                    startGate.Wait();
                    while (!token.IsCancellationRequested || Volatile.Read(ref collectorRuns) < 2)
                    {
                        store.IdleDeepClean();
                        long curTotal = store.TileAllocator.TotalTiles;
                        if (curTotal < prevTotalTiles)
                        {
                            Interlocked.Increment(ref truncationsObserved);
                            prevTotalTiles = curTotal;
                        }
                        if (!writersGate.IsSet)
                        {
                            writersGate.Set();
                        }
                        store.RunCollectorPass(maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1, maxCandidates: 16);
                        Interlocked.Increment(ref collectorRuns);
                        if (token.IsCancellationRequested && Volatile.Read(ref collectorRuns) >= 2)
                        {
                            break;
                        }
                        Thread.Yield();
                    }
                });

                startGate.Set();
                await Task.WhenAll(writers);
                cts.Cancel();
                await Task.WhenAll(readers);
                await collector;
                await store.FlushAllAsync();

                Assert.True(Volatile.Read(ref readerHits) > 0, "Expected readers to verify spilled keys concurrently.");
                Assert.True(Volatile.Read(ref collectorRuns) >= 2, "Expected collector to run multiple passes.");
                Assert.True(store.CollectedTilesTotal > 0, "Expected collector to process fragmented tiles.");
                Assert.True(Volatile.Read(ref truncationsObserved) > 0, "Expected IdleDeepClean to truncate trailing free extent.");

                // Verify every surviving key reads back cleanly with intact key stamp.
                for (long k = 0; k < KeyCount; k++)
                {
                    if (handle.TryReadAsync(k, serializer, out var vt))
                    {
                        var obj = await vt;
                        SpillStoreTestHelpers.AssertKeyStampedPayload(k, obj.Data);
                    }
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_ConcurrentFlush_SerializesBehindZeroTruncationAndPreservesLivePage()
        {
            using var streamMem = new StreamMemoryManager("spill_truncate_race");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var inner = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            var transport = new InterceptingRawFileTransport(inner);

            using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = SpillLayout.ChunkSizeBytes * 2 }, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Flush one record to materialize Extent 0, then free it so Extent 0 is completely free.
                var seed = new byte[16 * 1024];
                seed.AsSpan().Fill(0x11);
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(seed), serializer));
                await store.FlushAllAsync();
                handle.Free(1);
                Assert.Equal(0L, store.TileAllocator.InUseTiles);

                // Pause IdleDeepClean right before _transport.SetLength(0).
                var truncateEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseTruncate = new ManualResetEventSlim(false);
                int gatedOnce = 0;
                transport.BeforeSetLengthHook = len =>
                {
                    if (len == 0 && Interlocked.Exchange(ref gatedOnce, 1) == 0)
                    {
                        truncateEntered.TrySetResult();
                        if (!releaseTruncate.Wait(TimeSpan.FromSeconds(15)))
                        {
                            throw new TimeoutException("Truncate gate was not released.");
                        }
                    }
                };

                Task? idleTask = null;
                Task flushTask = Task.CompletedTask;
                try
                {
                    idleTask = Task.Run(() => store.IdleDeepClean());
                    await truncateEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                    // Concurrently write and flush a new live record; EnsureFileLengthForTile must serialize behind SetLength(0).
                    var livePayload = new byte[16 * 1024];
                    livePayload.AsSpan().Fill(0x7E);
                    handle.Write(999, 1, new SerializableObject(new SpillTestPayload(livePayload), serializer));
                    flushTask = store.FlushAllAsync();
                    await Task.Delay(50);
                    Assert.False(flushTask.IsCompleted);

                    // Release IdleDeepClean -> completes SetLength(0), then FlushAllAsync extends and writes live tile 0.
                    releaseTruncate.Set();
                    await idleTask.WaitAsync(TimeSpan.FromSeconds(10));
                    idleTask = null;
                    await flushTask.WaitAsync(TimeSpan.FromSeconds(10));

                    var read = await handle.ReadAsync(999, serializer);
                    Assert.Equal(livePayload, read.Data);
                }
                finally
                {
                    releaseTruncate.Set();
                    if (idleTask != null)
                    {
                        try { await idleTask.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                    }
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ChunkIdReuse_GenerationPreventsCrossTreeLiveBytesCorruption()
        {
            using var streamMem = new StreamMemoryManager("spill_chunk_gen_reuse");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = SpillLayout.ChunkSizeBytes * 4 }, spillFilePath: null, transportOverride: transport))
            using (var treeA = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var treeB = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var payloadA = new byte[16 * 1024];
                payloadA.AsSpan().Fill(0xAA);
                treeA.Write(1, 1, new SerializableObject(new SpillTestPayload(payloadA), serializer));

                // Capture treeA's chunk entry before flushing recycles the ChunkId.
                Assert.True(treeA.Table.TryGet(1, out var staleEntryA));
                Assert.Equal(SpillLocationKind.Chunk, staleEntryA.LocationKind);
                uint oldChunkId = staleEntryA.Location;
                uint oldGen = staleEntryA.ChunkGeneration;
                Assert.True(oldGen > 0);

                await store.FlushAllAsync();

                // TreeB writes into a fresh chunk that reuses oldChunkId with a higher generation.
                var payloadB = new byte[16 * 1024];
                payloadB.AsSpan().Fill(0xBB);
                treeB.Write(2, 1, new SerializableObject(new SpillTestPayload(payloadB), serializer));
                Assert.True(treeB.Table.TryGet(2, out var liveEntryB));
                Assert.Equal(SpillLocationKind.Chunk, liveEntryB.LocationKind);
                Assert.Equal(oldChunkId, liveEntryB.Location);
                Assert.NotEqual(oldGen, liveEntryB.ChunkGeneration);

                // Delayed ReleaseStorageForEntry for the stale generation must not decrement treeB's live bytes.
                store.ReleaseStorageForEntry(in staleEntryA);

                await store.FlushAllAsync();
                var readB = await treeB.ReadAsync(2, serializer);
                Assert.Equal(payloadB, readB.Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task RetireChunk_WhileActiveWriterPinned_DefersBufferDisposeAndRejectsInstall()
        {
            using var streamMem = new StreamMemoryManager("spill_retire_active_writer");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = SpillLayout.ChunkSizeBytes * 2 }, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var writerEntered = new TaskCompletionSource<SpillChunk>(TaskCreationOptions.RunContinuationsAsynchronously);
                using var releaseWriter = new ManualResetEventSlim(false);
                int pausedOnce = 0;

                store.OnAfterPackedReserveForTests = chunk =>
                {
                    if (Interlocked.Exchange(ref pausedOnce, 1) == 0)
                    {
                        writerEntered.TrySetResult(chunk);
                        Assert.True(releaseWriter.Wait(TimeSpan.FromSeconds(10)), "Writer pause gate timed out.");
                    }
                };

                Task writerTask = Task.Run(() =>
                {
                    var payload = new byte[16 * 1024];
                    payload.AsSpan().Fill(0x3C);
                    handle.Write(1, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                });

                try
                {
                    SpillChunk activeChunk = await writerEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(activeChunk.HasBuffer);

                    // Fault and reset the store while the writer still holds an active writer pin on the chunk.
                    store.TriggerTerminalFailure(new IOException("Injected fault while writer active"));
                    store.ResetAfterRecovery();

                    // Active writer pin keeps the native chunk buffer alive until the writer exits.
                    Assert.True(activeChunk.HasBuffer, "Chunk native buffer was disposed while ActiveWriters > 0.");

                    releaseWriter.Set();
                    await Assert.ThrowsAsync<InvalidOperationException>(() => writerTask.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.False(handle.ContainsKey(1));

                    // Once the writer exits, the retired chunk buffer is disposed cleanly.
                    Assert.False(activeChunk.HasBuffer);
                }
                finally
                {
                    releaseWriter.Set();
                    try { await writerTask.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ConcurrentResetTree_DuringPackedWrite_RejectsStaleIncarnationWithoutLeakingTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_concurrent_reset_tree");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = SpillLayout.ChunkSizeBytes * 2 }, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                int resetOnce = 0;
                store.OnAfterPackedReserveForTests = _ =>
                {
                    if (Interlocked.Exchange(ref resetOnce, 1) == 0)
                    {
                        handle.ResetTree();
                    }
                };

                var payload = new byte[16 * 1024];
                payload.AsSpan().Fill(0x44);

                Assert.Throws<InvalidOperationException>(() =>
                    handle.Write(1, 1, new SerializableObject(new SpillTestPayload(payload), serializer)));
                Assert.False(handle.ContainsKey(1));

                await store.FlushAllAsync();
                Assert.Equal(0L, store.TileAllocator.InUseTiles);

                // New writes on the post-reset incarnation succeed and flush cleanly.
                handle.Write(2, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                await store.FlushAllAsync();
                Assert.Equal(payload, (await handle.ReadAsync(2, serializer)).Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task PackedInstall_RetirementDuringTableAllocation_DoesNotPublishDanglingEntry()
        {
            using var memory = new StreamMemoryManager("spill_packed_install_retire_race");
            using var allocator = new GatedMetadataAllocator(memory.CreateOperatorMemoryManager("spill"));
            using (var store = new SpillStore(allocator,
                new SpillStoreOptions { BufferBytes = 2L * SpillLayout.ChunkSizeBytes }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                SpillChunk? reservedChunk = null;
                store.OnAfterPackedReserveForTests = chunk => reservedChunk = chunk;
                allocator.Arm = true;
                var writer = Task.Run(() => handle.Write(1, 1,
                    new SerializableObject(new SpillTestPayload(new byte[16 * 1024]), serializer)));
                try
                {
                    // Gate the first table segment allocation while Table.SyncRoot is held.
                    Assert.True(allocator.Entered.Wait(TimeSpan.FromSeconds(10)));
                    Assert.NotNull(reservedChunk);
                    store.TriggerTerminalFailure(new IOException("Injected fault after packed install checks"));
                    store.ResetAfterRecovery();
                    Assert.True(reservedChunk!.IsRetiredForDisposal);
                    allocator.Release.Set();
                    try
                    {
                        await writer.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    catch (InvalidOperationException)
                    {
                        // Rejecting the write is valid; publishing unreadable storage is not.
                    }

                    if (handle.ContainsKey(1))
                    {
                        var value = await handle.ReadAsync(1, serializer);
                        Assert.Equal(16 * 1024, value.Data.Length);
                    }
                }
                finally
                {
                    allocator.Release.Set();
                    try { await writer.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task StaleRunEpochRejection_DoesNotRemoveReplacementWithReusedVersion()
        {
            using var memory = new StreamMemoryManager("spill_stale_run_epoch_cleanup");
            using var allocator = new GatedMetadataAllocator(memory.CreateOperatorMemoryManager("spill"));
            using (var store = new SpillStore(allocator,
                new SpillStoreOptions { BufferBytes = 2L * SpillLayout.ChunkSizeBytes }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var storeLock = typeof(SpillStore).GetField("_storeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(store)!;
                allocator.Arm = true;
                var writer = Task.Run(() => handle.Write(1, 1,
                    new SerializableObject(new SpillTestPayload(new byte[400 * 1024]), serializer)));
                try
                {
                    Assert.True(allocator.Entered.Wait(TimeSpan.FromSeconds(10)));
                    lock (storeLock)
                    {
                        // The old Run has passed its initial epoch guard but has not finished its table allocation.
                        store.ResetAfterRecovery();
                        allocator.Release.Set();
                        lock (handle.Table.SyncRoot)
                        {
                            // Joining the writer's table lock confirms its old entry was installed before waiting to enqueue.
                            Assert.True(handle.Table.TryGet_Locked(1, out var oldEntry));
                            Assert.Equal(SpillRecordClass.Run, oldEntry.RecordClass);
                        }

                        // Recovery permits page-id and spill-version reuse while enqueue remains gated by _storeLock.
                        handle.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[] { 42 }), serializer));
                        Assert.True(handle.ContainsKey(1));
                    }

                    try
                    {
                        await writer.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    catch (InvalidOperationException)
                    {
                        // Rejecting the old write is valid; deleting the new epoch's replacement entry is not.
                    }
                    Assert.True(handle.ContainsKey(1), "Old Run cleanup removed the new epoch's replacement.");
                    Assert.Equal(new byte[] { 42 }, (await handle.ReadAsync(1, serializer)).Data);
                }
                finally
                {
                    allocator.Release.Set();
                    try { await writer.WaitAsync(TimeSpan.FromSeconds(10)); } catch { }
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }
    }
}
