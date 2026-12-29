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
    [Collection("SpillStoreConcurrencyRace")]
    public sealed class SpillStoreEmergencyReserveTests
    {
        [Fact]
        public async Task EmergencyCollection_ActiveSurvivorReservation_DoesNotProveCapacityImpossible()
        {
            using var memory = new StreamMemoryManager("spill_reserve_active_survivor");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 10L * SpillLayout.TileSizeBytes,
                    BufferBytes = 64L * SpillLayout.ChunkSizeBytes
                }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var releaseCollector = new ManualResetEventSlim())
            {
                var serializer = new SpillTestPayloadSerializer();
                var value = new SerializableObject(new SpillTestPayload(new byte[100 * 1024]), serializer);
                handle.Write(1, 1, value);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                handle.Write(2, 1, value);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                var collectorEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.OnBeforeCollectTileWriteForTests = _ =>
                {
                    collectorEntered.TrySetResult();
                    Assert.True(releaseCollector.Wait(TimeSpan.FromSeconds(10)));
                };
                var collection = Task.Run(() => store.RunCollectorPass(
                    maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1,
                    maxCandidates: 32));
                Task? flush = null;
                try
                {
                    await collectorEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.Equal(7, store.TileAllocator.FreeTiles);
                    var flushEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.OnBeforeFlushChunkForTests = _ => flushEntered.TrySetResult();
                    handle.Write(3, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                    flush = store.FlushAllAsync();
                    await flushEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    // The flusher has arrived and must wait for the collector's temporary reservation to finish.
                    Assert.False(((IAsyncResult)flush).AsyncWaitHandle.WaitOne(TimeSpan.FromMilliseconds(150)));
                }
                finally
                {
                    releaseCollector.Set();
                    await collection.WaitAsync(TimeSpan.FromSeconds(10));
                    store.OnBeforeCollectTileWriteForTests = null;
                    store.OnBeforeFlushChunkForTests = null;
                    if (flush != null)
                    {
                        try
                        {
                            await flush.WaitAsync(TimeSpan.FromSeconds(10));
                        }
                        catch
                        {
                            // Handled by the await below.
                        }
                    }
                }
                await flush!.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                using var owned = await handle.ReadOwnedAsync(3, 1);
                Assert.Equal(1024, owned.Length);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_TransientHintCapturedBeforeReservation_DoesNotProveCapacityImpossible()
        {
            using var memory = new StreamMemoryManager("spill_reserve_stale_hint");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 10L * SpillLayout.TileSizeBytes,
                    BufferBytes = 64L * SpillLayout.ChunkSizeBytes
                }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var value = new SerializableObject(new SpillTestPayload(new byte[100 * 1024]), serializer);
                handle.Write(1, 1, value);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                handle.Write(2, 1, value);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(8, store.TileAllocator.FreeTiles);

                var flags = BindingFlags.Instance | BindingFlags.NonPublic;
                var allocatorLock = typeof(SpillTileAllocator).GetField("_lock", flags)!.GetValue(store.TileAllocator)!;
                var collectorLock = typeof(SpillStore).GetField("_collectorLock", flags)!.GetValue(store)!;
                var reserve = typeof(SpillStore).GetMethod("ReserveTilesWithFairCollectionAndWait", flags)!;
                using var admissionStarted = new ManualResetEventSlim();
                using var admissionCompleted = new ManualResetEventSlim();
                using var admissionCancellation = new CancellationTokenSource();
                SpillTileReservationOutcome? result = null;
                Exception? admissionFailure = null;
                bool admissionStartedThread = false;
                bool collectorHookReached = false;
                var admission = new Thread(() =>
                {
                    admissionStarted.Set();
                    try
                    {
                        result = (SpillTileReservationOutcome)reserve.Invoke(store,
                            new object[] { 1, false, admissionCancellation.Token })!;
                    }
                    catch (Exception ex)
                    {
                        admissionFailure = ex is TargetInvocationException invocation ? invocation.InnerException : ex;
                    }
                    finally
                    {
                        admissionCompleted.Set();
                    }
                }) { IsBackground = true };

                Monitor.Enter(collectorLock);
                Monitor.Enter(allocatorLock);
                try
                {
                    admission.Start();
                    admissionStartedThread = true;
                    Assert.True(admissionStarted.Wait(TimeSpan.FromSeconds(10)));
                    // The caller has captured its zero hint and is blocked entering the allocator.
                    Assert.True(SpinWait.SpinUntil(
                        () => (admission.ThreadState & ThreadState.WaitSleepJoin) != 0,
                        TimeSpan.FromSeconds(10)));
                    Assert.False(admissionCompleted.IsSet);

                    store.OnBeforeCollectTileWriteForTests = _ =>
                    {
                        collectorHookReached = true;
                        Assert.Equal(7, store.TileAllocator.FreeTiles);
                        Monitor.Exit(allocatorLock);
                        try
                        {
                            // A stale zero hint must not turn a temporary emergency-collector reservation into Impossible.
                            Assert.False(admissionCompleted.Wait(TimeSpan.FromMilliseconds(150)),
                                $"Admission completed during collection: result={result}, exception={admissionFailure}.");
                        }
                        finally
                        {
                            Monitor.Enter(allocatorLock);
                        }
                    };
                    Assert.Equal(1, store.RunCollectorPass(
                        maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1,
                        maxCandidates: 32));
                    Assert.True(collectorHookReached);
                }
                finally
                {
                    store.OnBeforeCollectTileWriteForTests = null;
                    Monitor.Exit(allocatorLock);
                    Monitor.Exit(collectorLock);
                    if (admissionStartedThread)
                    {
                        if (!admissionCompleted.Wait(TimeSpan.FromSeconds(10)))
                        {
                            admissionCancellation.Cancel();
                        }
                        Assert.True(admission.Join(TimeSpan.FromSeconds(10)));
                        if (result == SpillTileReservationOutcome.Reserved)
                        {
                            store.TileAllocator.ReleaseReservedTiles(1);
                        }
                    }
                }

                Assert.Null(admissionFailure);
                Assert.Equal(SpillTileReservationOutcome.Reserved, result);
                Assert.Null(store.TerminalFailure);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_ConcurrentNormalFlush_CannotBrickEmergencyReserve()
        {
            using var streamMem = new StreamMemoryManager("spill_reserve_concurrent_normal_flush");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 32 tiles total: 24 normal + 8 emergency reserve.
            // 14 live tiles compact to 13 bins (peak drawdown = 13 > 8); collector must not rely on unprotected
            // normal free tiles that concurrent flushes can claim mid-plan.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 32L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var ephemeral = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            using (var releaseCollector = new ManualResetEventSlim(false))
            {
                long nextKey = 1;
                for (int v = 0; v < 14; v++)
                {
                    for (int k = 0; k < 13; k++)
                    {
                        SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 18_700 - k * 20 - v, serializer);
                    }
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }

                Assert.Equal(14L, store.TileAllocator.LivePackedTiles);
                Assert.Equal(18L, store.TileAllocator.FreeTiles);

                var batch0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int writeCount = 0;
                store.OnBeforeCollectTileWriteForTests = _ =>
                {
                    if (Interlocked.Increment(ref writeCount) == 1)
                    {
                        batch0Entered.TrySetResult();
                        Assert.True(releaseCollector.Wait(TimeSpan.FromSeconds(10)));
                    }
                };

                var collectTask = Task.Run(() => store.RunCollectorPass(
                    maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1,
                    maxCandidates: 32));
                try
                {
                    await Task.WhenAny(batch0Entered.Task, collectTask).WaitAsync(TimeSpan.FromSeconds(10));

                    for (int i = 0; i < 6; i++)
                    {
                        SpillStoreTestHelpers.WriteFrame(ephemeral, 5000 + i, 240_000, serializer);
                        await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                    }
                }
                finally
                {
                    releaseCollector.Set();
                    await collectTask.WaitAsync(TimeSpan.FromSeconds(10));
                    store.OnBeforeCollectTileWriteForTests = null;
                }

                Assert.True(store.TileAllocator.FreeTiles > 0, $"Emergency reserve exhausted: FreeTiles={store.TileAllocator.FreeTiles}, InUseTiles={store.TileAllocator.InUseTiles}");
                SpillStoreTestHelpers.WriteFrame(committing, 10_000, 1024, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_MidPlanSurplusStolenByConcurrentFlush_PreservesEmergencyReserve()
        {
            using var streamMem = new StreamMemoryManager("spill_reserve_mid_plan_surplus");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 38 tiles total: 30 normal + 8 emergency reserve.
            // Component A (16 tiles -> 8 bins) frees surplus tiles mid-plan; Component B (14 tiles -> 13 bins)
            // would exceed the 8-tile exclusive reserve if concurrent normal flushes claim Component A's surplus.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 38L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var ephemeral = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            using (var releaseCollector = new ManualResetEventSlim(false))
            {
                long nextKey = 1;
                for (int v = 0; v < 16; v++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 125_000, serializer);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int v = 0; v < 14; v++)
                {
                    for (int k = 0; k < 13; k++)
                    {
                        SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 18_700 - k * 20 - v, serializer);
                    }
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }

                Assert.Equal(30L, store.TileAllocator.LivePackedTiles);
                Assert.Equal(8L, store.TileAllocator.FreeTiles);

                var batch2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                int writeCount = 0;
                store.OnBeforeCollectTileWriteForTests = _ =>
                {
                    if (Interlocked.Increment(ref writeCount) == 3)
                    {
                        batch2Entered.TrySetResult();
                        Assert.True(releaseCollector.Wait(TimeSpan.FromSeconds(10)));
                    }
                };

                var collectTask = Task.Run(() => store.RunCollectorPass(
                    maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1,
                    maxCandidates: 32));
                try
                {
                    await Task.WhenAny(batch2Entered.Task, collectTask).WaitAsync(TimeSpan.FromSeconds(10));

                    for (int i = 0; i < 4; i++)
                    {
                        SpillStoreTestHelpers.WriteFrame(ephemeral, 5000 + i, 240_000, serializer);
                        await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                    }
                }
                finally
                {
                    releaseCollector.Set();
                    await collectTask.WaitAsync(TimeSpan.FromSeconds(10));
                    store.OnBeforeCollectTileWriteForTests = null;
                }

                Assert.True(store.TileAllocator.FreeTiles > 0, $"Emergency reserve exhausted: FreeTiles={store.TileAllocator.FreeTiles}, InUseTiles={store.TileAllocator.InUseTiles}");
                SpillStoreTestHelpers.WriteFrame(committing, 10_000, 1024, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_IdleDeepCleanTruncation_PreservesReserveForSubsequentCollection()
        {
            using var streamMem = new StreamMemoryManager("spill_reserve_after_idle_truncation");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 264 tiles total: Extent 0 = 256 normal tiles, Extent 1 = 8 emergency reserve tiles.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 264L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                long nextKey = 1;
                for (int t = 0; t < 256; t++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 120_000, serializer);
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 120_000, serializer);
                    if ((t & 3) == 3)
                    {
                        await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                    }
                }

                Assert.Equal(256L, store.TileAllocator.LivePackedTiles);
                Assert.Equal(264L, store.TileAllocator.TotalTiles);
                Assert.Equal(8L, store.TileAllocator.FreeTiles);

                // IdleDeepClean must not strand the collector with zero reserve headroom while Extent 0 is live.
                store.IdleDeepClean();

                for (long k = 1; k <= 512; k += 2)
                {
                    committing.Free(k);
                }

                SpillStoreTestHelpers.WriteFrame(committing, 10_000, 1024, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024 - SpillLayout.RecordHeaderSize, (await committing.ReadAsync(10_000, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_ExhaustsReserveOnPinnedVictims_ResumesAfterReaderPinsDrain()
        {
            using var memory = new StreamMemoryManager("spill_reserve_pinned_victims_resume");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 32L * SpillLayout.TileSizeBytes,
                    BufferBytes = 2L * SpillLayout.ChunkSizeBytes
                }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var secondBatchEntered = new ManualResetEventSlim())
            using (var releaseSecondBatch = new ManualResetEventSlim())
            {
                var serializer = new SpillTestPayloadSerializer();
                const int payloadLength = 80 * 1024 - SpillLayout.RecordHeaderSize;
                for (int tile = 0; tile < 24; tile++)
                {
                    for (int slot = 0; slot < 2; slot++)
                    {
                        int key = tile * 2 + slot;
                        var bytes = new byte[payloadLength];
                        bytes.AsSpan().Fill((byte)key);
                        handle.Write(key, 1, new SerializableObject(new SpillTestPayload(bytes), serializer));
                    }
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                Assert.Equal(24, store.TileAllocator.LivePackedTiles);
                Assert.Equal(8, store.TileAllocator.FreeTiles);

                var pins = new List<(uint Tile, uint Generation)>();
                Task<int>? collection = null;
                Thread? collectorThread = null;
                try
                {
                    for (uint tile = 0; tile < 24; tile++)
                    {
                        Assert.True(store.TileAllocator.TryPinLiveTile(tile, out uint generation));
                        pins.Add((tile, generation));
                    }
                    int batches = 0;
                    store.OnBeforeCollectTileWriteForTests = _ =>
                    {
                        if (Interlocked.Increment(ref batches) == 2)
                        {
                            secondBatchEntered.Set();
                            Assert.True(releaseSecondBatch.Wait(TimeSpan.FromSeconds(10)));
                        }
                    };
                    collection = Task.Run(() =>
                    {
                        Volatile.Write(ref collectorThread, Thread.CurrentThread);
                        return store.RunCollectorPass(
                            maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1,
                            maxCandidates: 32);
                    });
                    Assert.True(secondBatchEntered.Wait(TimeSpan.FromSeconds(10)));
                    Assert.Equal(0, store.TileAllocator.FreeTiles);
                    Assert.Equal(4, store.TileAllocator.ActiveEmergencyCollectorTiles);
                    releaseSecondBatch.Set();

                    // Twelve emptied source tiles are retained by readers after two four-tile batches.
                    Assert.True(SpinWait.SpinUntil(() => collection.IsCompleted ||
                        (store.TileAllocator.PinnedPendingReturnTiles == 12 &&
                         store.TileAllocator.ActiveEmergencyCollectorTiles == 0 &&
                         (Volatile.Read(ref collectorThread)!.ThreadState & ThreadState.WaitSleepJoin) != 0),
                        TimeSpan.FromSeconds(10)));
                    Assert.False(collection.IsCompleted, "Collector abandoned its partially completed plan.");
                    Assert.Equal(0, store.TileAllocator.FreeTiles);
                    Assert.Equal(12, store.TileAllocator.PinnedPendingReturnTiles);
                }
                finally
                {
                    releaseSecondBatch.Set();
                    foreach (var pin in pins)
                    {
                        store.TileAllocator.UnpinTile(pin.Tile, pin.Generation);
                    }
                    if (collection != null)
                    {
                        await collection.WaitAsync(TimeSpan.FromSeconds(10));
                    }
                    store.OnBeforeCollectTileWriteForTests = null;
                }

                Assert.NotNull(collection);
                Assert.Equal(8, await collection);
                Assert.Equal(16, store.TileAllocator.LivePackedTiles);
                Assert.Equal(16, store.TileAllocator.FreeTiles);
                Assert.Equal(0, store.TileAllocator.PinnedPendingReturnTiles);
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0, store.ScratchPool.InUseBytes);
                Assert.Null(store.TerminalFailure);
                for (int key = 0; key < 48; key++)
                {
                    var payload = await handle.ReadAsync(key, serializer);
                    Assert.Equal(payloadLength, payload.Data.Length);
                    Assert.True(payload.Data.AsSpan().IndexOfAnyExcept((byte)key) < 0);
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task CollectorMaterializationReadFailure_ReturnsPreallocatedDestinationAndReleasesResources()
        {
            using var memory = new StreamMemoryManager("spill_collector_materialization_rollback");
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            int callbacks = 0;
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions { MaxLocalDiskBytes = 10L * SpillLayout.TileSizeBytes }, null,
                onTerminalFailure: _ => Interlocked.Increment(ref callbacks), transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var value = new SerializableObject(new SpillTestPayload(new byte[100 * 1024]), serializer);
                handle.Write(1, 1, value);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                handle.Write(2, 1, value);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                long freeBefore = store.TileAllocator.FreeTiles;
                var sentinel = new IOException("Phase 3 materialization read failed.");
                int reads = 0;
                transport.BeforeReadHook = (_, _) =>
                {
                    if (++reads == 3)
                    {
                        Assert.Equal(freeBefore - 1, store.TileAllocator.FreeTiles);
                        throw sentinel;
                    }
                };

                Assert.Same(sentinel, Assert.Throws<IOException>(() => store.RunCollectorPass(
                    maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1, maxCandidates: 32)));
                Assert.Equal(3, reads);
                Assert.Same(sentinel, store.TerminalFailure);
                Assert.Equal(1, callbacks);
                Assert.Equal(freeBefore, store.TileAllocator.FreeTiles);
                Assert.Equal(2, store.TileAllocator.InUseTiles);
                Assert.Equal(SpillTileState.Live, store.TileAllocator.GetMetadataSnapshot(0).State);
                Assert.Equal(SpillTileState.Live, store.TileAllocator.GetMetadataSnapshot(1).State);
                Assert.Equal(0, store.TileAllocator.PinnedPendingReturnTiles);
                Assert.Equal(0, store.ScratchPool.InUseBytes);
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }
    }
}
