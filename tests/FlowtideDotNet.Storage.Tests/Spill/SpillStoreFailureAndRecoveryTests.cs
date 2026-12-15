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
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillStoreFailureAndRecoveryTests
    {
        [Fact]
        public async Task FlushPackedChunk_TombstonedWriteAfterMetadataDecline_DoesNotLeakDiskTile()
        {
            using var streamMem = new StreamMemoryManager("spill_tombstone_tile_leak");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // Budget sized to hold 1 tile extent + both trees' initial segments+dirs when idle,
            // so reserving the remaining headroom as Transient triggers a declinable MetadataBytes tombstone on treeB.
            int extentPred = SpillMetadataBudget.PredictAllocatedBytes(SpillLayout.TilesPerExtent * SpillTileAllocator.TileMetadataSizeBytes);
            int tableSegPred = SpillMetadataBudget.PredictAllocatedBytes(SpillTable.InitialSegmentSlots * SpillTable.EntrySizeBytes);
            int tableDirPred = SpillMetadataBudget.PredictAllocatedBytes(sizeof(int));
            long tightMetadata = extentPred + 2 * (tableSegPred + tableDirPred) + 1024;

            var opts = new SpillStoreOptions
            {
                MetadataBytes = tightMetadata,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var treeA = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var treeB = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var payload = new byte[16 * 1024];
                payload.AsSpan().Fill(0xAB);

                // First flush materializes extent 0 metadata and treeA's initial table segment.
                treeA.Write(0, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                await store.FlushAllAsync();
                treeA.Free(0);
                Assert.Equal(0L, store.TileAllocator.InUseTiles);

                // Tree A writes a live record into open chunk 1.
                treeA.Write(1, 1, new SerializableObject(new SpillTestPayload(payload), serializer));

                // Tree B reserves a slot in the same open chunk, then declines table upsert under transient
                // MetadataBytes pressure -> writes tombstone without terminally faulting the store.
                long transientHold = opts.MetadataBytes - store.MetadataBudget.TotalBytes;
                Assert.True(store.MetadataBudget.TryReserveTransient(transientHold));
                try
                {
                    static void WriteDeclinable(SpillTreeHandle h, byte[] data, SpillTestPayloadSerializer s)
                    {
                        using var scope = CodecWorkspacePool.EnterDeclinableScope();
                        Assert.Throws<SpillAdmissionDeclinedException>(() =>
                            h.Write(1, 1, new SerializableObject(new SpillTestPayload(data), s)));
                    }

                    WriteDeclinable(treeB, payload, serializer);
                }
                finally
                {
                    store.MetadataBudget.ReleaseTransient(transientHold);
                }

                // Flush chunk 1 to disk: tile contains 1 live record + 1 tombstone.
                await store.FlushAllAsync();
                Assert.Equal(1L, store.TileAllocator.InUseTiles);

                // Free the only live record on the tile; tile must immediately become Free (InUseTiles == 0).
                treeA.Free(1);
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void WriteRun_MetadataCapacityThrows_ReleasesUninstalledChunk()
        {
            using var memory = new StreamMemoryManager("spill_run_metadata_capacity");
            var options = new SpillStoreOptions { MetadataBytes = 2 * SpillLayout.ChunkSizeBytes };
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"), options, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                long held = options.MetadataBytes - store.MetadataBudget.TotalBytes;
                Assert.True(store.MetadataBudget.TryReserveLive(held));
                try
                {
                    var serializable = new SerializableObject(new SpillTestPayload(new byte[512 * 1024]), new SpillTestPayloadSerializer());
                    Assert.Throws<SpillCapacityException>(() => handle.Write(1, 1, serializable));
                    Assert.False(handle.ContainsKey(1));
                    Assert.Equal(0L, store.ChunkPool.InUseBytes);
                }
                finally
                {
                    store.MetadataBudget.ReleaseLive(held);
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RunInChunk_ReadAndFreeDirect_ScratchAllocFailure_DoesNotDeleteRecord()
        {
            using var streamMem = new StreamMemoryManager("spill_run_chunk_scratch_alloc_fail");
            var alloc = new ThrowOnSizeAllocator(streamMem.CreateOperatorMemoryManager("spill"), "Injected scratch allocation failure.");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // Large write-back ring keeps the Run chunk in RAM (not flushed to disk yet).
            var opts = new SpillStoreOptions { BufferBytes = 64L * 1024 * 1024 };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var runPayload = new byte[400 * 1024];
                runPayload.AsSpan().Fill(0x5C);
                handle.WriteDirect(1, new SerializableObject(new SpillTestPayload(runPayload), serializer));

                Assert.True(handle.Table.TryGet(1, out var entry));
                Assert.Equal(SpillLocationKind.Chunk, entry.LocationKind);
                Assert.Equal(SpillRecordClass.Run, entry.RecordClass);

                store.ScratchPool.TrimAllIdle();
                // 400 KiB rounds up to 512 KiB bucket in SpillBufferPool.
                alloc.ThrowOnSize = 512 * 1024;
                Assert.Throws<InvalidOperationException>(() => { _ = handle.ReadAndFreeDirectAsync(1, serializer); });

                // Scratch allocation failed before deserialization started — record must remain intact.
                alloc.ThrowOnSize = null;
                Assert.True(handle.ContainsKey(1), "Direct-staged Run-in-Chunk record was deleted when scratch allocation threw before deserialization.");
                var recovered = await handle.ReadAndFreeDirectAsync(1, serializer);
                Assert.Equal(runPayload, recovered.Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ScatterRead_BounceAllocationThrows_ReleasesDestinationNativeBuffer()
        {
            using var memory = new StreamMemoryManager("spill_scatter_bounce_alloc_fail");
            var allocator = new ThrowOnSizeAllocator(memory.CreateOperatorMemoryManager("spill"), "Injected scatter bounce allocation failure.");
            using (var store = new SpillStore(allocator, new SpillStoreOptions(), null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[2 * SpillLayout.ChunkSizeBytes]), new SpillTestPayloadSerializer()));
                store.ScratchPool.TrimAllIdle();
                allocator.ThrowOnSize = SpillLayout.ChunkSizeBytes;
                Assert.Throws<InvalidOperationException>(() => { _ = handle.ReadOwnedAsync(1, 1); });
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ScatterFree_WithUnpinnedTileCallbacksInProgress_DeclinesInsteadOfTerminalCapacityFailure()
        {
            using var memory = new StreamMemoryManager("spill_scatter_return_in_progress");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions { MaxLocalDiskBytes = 16L * SpillLayout.TileSizeBytes }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var payload = new SerializableObject(new SpillTestPayload(new byte[5 * SpillLayout.MaxPackedPayloadBytes]), serializer);
                handle.Write(1, 1, payload);
                Assert.Equal(5, store.TileAllocator.InUseTiles);

                var allocatorLock = typeof(SpillTileAllocator).GetField("_lock", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(store.TileAllocator)!;
                Task free = Task.CompletedTask;
                Exception? observed = null;
                bool releaseStarted = false;
                Monitor.Enter(allocatorLock);
                try
                {
                    // Free removes the table entry and retires the unpinned scatter before its tile callback enters this lock.
                    free = Task.Run(() => handle.Free(1));
                    releaseStarted = SpinWait.SpinUntil(() => store.ScatterRegistry.ActiveCount == 0, TimeSpan.FromSeconds(10));
                    if (releaseStarted)
                    {
                        static Exception? TryDeclinableWrite(SpillTreeHandle h, SerializableObject obj)
                        {
                            using var scope = CodecWorkspacePool.EnterDeclinableScope();
                            return Record.Exception(() => h.Write(2, 1, obj));
                        }

                        observed = TryDeclinableWrite(handle, payload);
                    }
                }
                finally
                {
                    Monitor.Exit(allocatorLock);
                }
                await free.WaitAsync(TimeSpan.FromSeconds(10));

                Assert.True(releaseStarted);
                Assert.IsType<SpillAdmissionDeclinedException>(observed);
                Assert.Null(store.TerminalFailure);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void PinnedScatterRelease_UnderTightMaxDisk_DeclinesInsteadOfTerminalFault()
        {
            using var streamMem = new StreamMemoryManager("spill_pinned_scatter_decline");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 16 tiles total: 8 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions { MaxLocalDiskBytes = 16L * SpillLayout.TileSizeBytes };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var scatterPayload = new byte[5 * SpillLayout.MaxPackedPayloadBytes];
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(scatterPayload), serializer));
                Assert.Equal(5L, store.TileAllocator.InUseTiles);

                // Pin the Scatter record like an active reader, then free key 1.
                Assert.True(handle.Table.TryGet(1, out var entry1));
                Assert.Equal(SpillLocationKind.Scatter, entry1.LocationKind);
                Assert.True(store.ScatterRegistry.TryPin(entry1.Location, entry1.Offset, out var pin));
                try
                {
                    handle.Free(1);
                    Assert.Equal(1L, store.ScatterRegistry.RetiredPendingUnpinCount);

                    // Under declinable eviction scope, writing a 5-tile Scatter must decline rather than
                    // permanently faulting the store while 5 tiles are pending unpin.
                    static void TryDeclinableWrite(SpillTreeHandle h, byte[] data, SpillTestPayloadSerializer s)
                    {
                        using var scope = CodecWorkspacePool.EnterDeclinableScope();
                        Assert.Throws<SpillAdmissionDeclinedException>(() =>
                            h.Write(2, 1, new SerializableObject(new SpillTestPayload(data), s)));
                    }

                    TryDeclinableWrite(handle, scatterPayload, serializer);
                    Assert.Null(store.TerminalFailure);
                }
                finally
                {
                    pin.Dispose();
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task TransientPinnedScatterMetadata_DoesNotBecomePermanentCapacityFailure()
        {
            using var memory = new StreamMemoryManager("spill_transient_pinned_scatter_metadata");
            var options = new SpillStoreOptions { MetadataBytes = 2 * SpillLayout.ChunkSizeBytes };
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"), options, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var first = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var second = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                first.WriteDirect(1, new SerializableObject(new SpillTestPayload(new byte[2 * 1024 * 1024]), serializer));
                Assert.True(first.Table.TryGet(1, out var entry));
                Assert.True(store.ScatterRegistry.TryPin(entry.Location, entry.Offset, out var pin));
                first.FreeDirect(1);
                Assert.True(store.MetadataBudget.TransientBytes > 0);

                long firstTableBytes = SpillMetadataBudget.PredictAllocatedBytes(4096)
                    + SpillMetadataBudget.PredictAllocatedBytes(sizeof(int));
                long held = options.MetadataBytes - store.MetadataBudget.LiveBytes - firstTableBytes;
                Assert.True(store.MetadataBudget.TryReserveLive(held));
                try
                {
                    var write = Task.Run(() => second.WriteDirect(2,
                        new SerializableObject(new SpillTestPayload(new byte[4096]), serializer)));
                    var completed = await Task.WhenAny(write, Task.Delay(TimeSpan.FromSeconds(2)));
                    pin!.Dispose();
                    if (completed == write)
                    {
                        await write;
                    }
                    else
                    {
                        await write.WaitAsync(TimeSpan.FromSeconds(5));
                    }
                    Assert.Null(store.TerminalFailure);
                }
                finally
                {
                    pin!.Dispose();
                    store.MetadataBudget.ReleaseLive(held);
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(4096)]
        [InlineData(512 * 1024)]
        [InlineData(2 * 1024 * 1024)]
        public void PermanentMetadataCapacity_NotifiesTerminalFailure(int payloadBytes)
        {
            using var memory = new StreamMemoryManager("spill_permanent_metadata_capacity");
            var options = new SpillStoreOptions { MetadataBytes = 2 * SpillLayout.ChunkSizeBytes };
            int callbacks = 0;
            Exception? notified = null;
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"), options, null,
                onTerminalFailure: error => { notified = error; callbacks++; },
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                long held = options.MetadataBytes - store.MetadataBudget.TotalBytes;
                Assert.True(store.MetadataBudget.TryReserveLive(held));
                try
                {
                    var ex = Assert.Throws<SpillCapacityException>(() => handle.WriteDirect(1,
                        new SerializableObject(new SpillTestPayload(new byte[payloadBytes]), new SpillTestPayloadSerializer())));
                    Assert.Same(ex, store.TerminalFailure);
                    Assert.Same(ex, notified);
                    Assert.Equal(1, callbacks);
                }
                finally
                {
                    store.MetadataBudget.ReleaseLive(held);
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task PackedRead_IoFailure_EntersTerminalStateAndNotifiesOnce()
        {
            using var memory = new StreamMemoryManager("spill_packed_read_io_failure");
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            Exception? observed = null;
            int callbacks = 0;
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"), new SpillStoreOptions(), null,
                onTerminalFailure: error => { observed = error; callbacks++; }, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[4096]), new SpillTestPayloadSerializer()));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                var sentinel = new IOException("Injected foreground spill read failure.");
                transport.BeforeReadHook = (_, _) => throw sentinel;

                Assert.Same(sentinel, Assert.Throws<IOException>(() => { _ = handle.ReadOwnedAsync(1, 1); }));
                Assert.Same(sentinel, store.TerminalFailure);
                Assert.Same(sentinel, observed);
                Assert.Equal(1, callbacks);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task WriteScatterSetLengthFailure_AndNonDeclinableWriteDirect_PropagateFaultsCleanly()
        {
            // 1. WriteScatter SetLength IOException triggers TerminalFailure and invokes onTerminalFailure once.
            using (var streamMem = new StreamMemoryManager("spill_scatter_setlength_fault"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                var inner = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
                var transport = new InterceptingRawFileTransport(inner);
                var sentinel = new IOException("ENOSPC on Scatter SetLength");
                transport.BeforeSetLengthHook = _ => throw sentinel;

                int callbacks = 0;
                Exception? observed = null;
                using (var store = new SpillStore(alloc, new SpillStoreOptions(), null, onTerminalFailure: ex => { observed = ex; callbacks++; }, transportOverride: transport))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    var scatterData = new byte[SpillLayout.MaxRunPayloadBytes + 8192];
                    var thrown = Assert.Throws<IOException>(() =>
                        handle.WriteDirect(1, new SerializableObject(new SpillTestPayload(scatterData), serializer)));
                    Assert.Same(sentinel, thrown);
                    Assert.Same(sentinel, store.TerminalFailure);
                    Assert.Same(sentinel, observed);
                    Assert.Equal(1, callbacks);
                    Assert.Equal(0L, store.TileAllocator.InUseTiles);
                    Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                }
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // 2. Non-declinable WriteDirect retries under transient metadata pressure and throws SpillCapacityException on permanent saturation.
            using (var streamMem = new StreamMemoryManager("spill_direct_non_declinable"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                var opts = new SpillStoreOptions { MetadataBytes = 2 * SpillLayout.ChunkSizeBytes };
                using (var store = new SpillStore(alloc, opts, null, transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
                using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
                {
                    long transientHeld = opts.MetadataBytes - store.MetadataBudget.TotalBytes;
                    Assert.True(store.MetadataBudget.TryReserveTransient(transientHeld));
                    var releaseTask = Task.Run(async () =>
                    {
                        await Task.Delay(50);
                        store.MetadataBudget.ReleaseTransient(transientHeld);
                    });
                    handle.WriteDirect(1, new SerializableObject(new SpillTestPayload(new byte[4096]), serializer));
                    await releaseTask;
                    Assert.Null(store.TerminalFailure);
                    Assert.True(handle.ContainsKey(1));

                    long liveHeld = opts.MetadataBytes - store.MetadataBudget.TotalBytes;
                    Assert.True(store.MetadataBudget.TryReserveLive(liveHeld));
                    try
                    {
                        using var handle2 = store.CreateTreeHandle(SpillPlacementClass.Committing);
                        var ex = Assert.Throws<SpillCapacityException>(() =>
                            handle2.WriteDirect(2, new SerializableObject(new SpillTestPayload(new byte[4096]), serializer)));
                        Assert.IsNotType<SpillAdmissionDeclinedException>(ex);
                        Assert.Same(ex, store.TerminalFailure);
                    }
                    finally
                    {
                        store.MetadataBudget.ReleaseLive(liveHeld);
                    }
                }
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task CollectorIoFailure_EntersTerminalStateAndReleasesAllResources()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_io_failure");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            int callbacks = 0;
            using (var store = new SpillStore(alloc, new SpillStoreOptions(), null, onTerminalFailure: _ => callbacks++, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                for (int i = 0; i < 20; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(new byte[32 * 1024]), serializer));
                }
                await store.FlushAllAsync();
                for (int i = 0; i < 20; i++)
                {
                    if (i % 4 != 0) handle.Free(i);
                }

                var sentinel = new IOException("Injected collector ReadExact failure");
                transport.BeforeReadHook = (_, _) => throw sentinel;

                var thrown = Assert.Throws<IOException>(() =>
                    store.RunCollectorPass(maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes * 65 / 100, maxCandidates: 16));
                Assert.Same(sentinel, thrown);
                Assert.Same(sentinel, store.TerminalFailure);
                Assert.Equal(1, callbacks);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                Assert.Equal(0L, store.ScratchPool.InUseBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task DeadBatchException_FaultsStoreCleanlyWithoutHangingWaiters()
        {
            using var streamMem = new StreamMemoryManager("spill_dead_batch_exception");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = SpillLayout.ChunkSizeBytes * 2 }, null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var sentinel = new InvalidOperationException("Injected deadBatch hook error");
                store.OnBeforeFlushChunkForTests = _ => throw sentinel;

                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[4096]), serializer));
                handle.Free(1);

                var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Same(sentinel, ex);
                Assert.Same(sentinel, store.TerminalFailure);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task CreateTreeHandleDuringTerminalFailure_SucceedsForFaultedClientRegistration()
        {
            using var streamMem = new StreamMemoryManager("spill_create_handle_during_fault");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = SpillLayout.ChunkSizeBytes * 2 }, spillFilePath: null, transportOverride: transport))
            using (var treeA = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                transport.BeforeWriteHook = (_, _) => throw new IOException("Simulated disk failure");
                treeA.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[4096]), serializer));
                await Assert.ThrowsAsync<IOException>(() => store.FlushAllAsync());
                Assert.NotNull(store.TerminalFailure);

                // Handle creation performs no disk I/O and must succeed during a terminal failure epoch so
                // StateManagerSync can register fault-marked clients cleanly without leaking sessions.
                using var treeB = store.CreateTreeHandle(SpillPlacementClass.Committing);
                Assert.NotNull(treeB);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ResetAfterRecovery_WhileOldEpochFlushInFlight_DoesNotRepoisonNewEpoch()
        {
            using var streamMem = new StreamMemoryManager("spill_recovery_old_epoch_drain");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            var writeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseWrite = new ManualResetEventSlim(false);
            int pauseOnce = 0;

            using (var store = new SpillStore(alloc, new SpillStoreOptions { BufferBytes = SpillLayout.ChunkSizeBytes * 2 }, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                transport.BeforeWriteHook = (_, _) =>
                {
                    if (Interlocked.Exchange(ref pauseOnce, 1) == 0)
                    {
                        writeEntered.TrySetResult();
                        releaseWrite.Wait(TimeSpan.FromSeconds(10));
                        throw new IOException("Old epoch delayed disk error");
                    }
                };

                using var recoveryDone = new ManualResetEventSlim(false);
                Task? recoveryTask = null;
                try
                {
                    handle.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[16 * 1024]), serializer));
                    var flushTask = store.FlushAllAsync();
                    await writeEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    store.TriggerTerminalFailure(new IOException("Initial epoch failure"));
                    handle.ResetTree();

                    var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.OnBeforeRecoveryDrainForTests = () => drainEntered.TrySetResult();
                    recoveryTask = Task.Run(() =>
                    {
                        store.ResetAfterRecovery();
                        recoveryDone.Set();
                    });

                    // Confirm deterministic arrival at the drain boundary before checking that recovery blocks on the old write.
                    await drainEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.False(
                        recoveryDone.Wait(TimeSpan.FromMilliseconds(150)),
                        "ResetAfterRecovery returned before the in-flight old-epoch flush drained.");
                    releaseWrite.Set();
                    await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(recoveryDone.IsSet);
                    try { await flushTask.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }

                    await Task.Delay(50);
                    Assert.Null(store.TerminalFailure);
                }
                finally
                {
                    releaseWrite.Set();
                    if (recoveryTask != null)
                    {
                        try { await recoveryTask.WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
                    }
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ResetAfterRecovery_FreshFileFailure_PreservesTerminalFailureAndThrows()
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_spill_recfail_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            string spillPath = Path.Combine(runDir, "spill_main.bin");
            try
            {
                using var streamMem = new StreamMemoryManager("spill_recovery_fresh_file_fail");
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: spillPath))
                {
                    var initialFault = new IOException("Initial disk fault");
                    store.TriggerTerminalFailure(initialFault);

                    // Point _spillFilePath under an existing file so opening the fresh spill file fails.
                    string blockerFile = Path.Combine(runDir, "not_a_dir");
                    File.WriteAllText(blockerFile, "x");
                    typeof(SpillStore)
                        .GetField("_spillFilePath", BindingFlags.NonPublic | BindingFlags.Instance)!
                        .SetValue(store, Path.Combine(blockerFile, "spill.bin"));

                    Assert.ThrowsAny<IOException>(() => store.ResetAfterRecovery());
                    Assert.Same(initialFault, store.TerminalFailure);

                    typeof(SpillStore)
                        .GetField("_spillFilePath", BindingFlags.NonPublic | BindingFlags.Instance)!
                        .SetValue(store, spillPath);
                }
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task ResetAfterRecovery_EarlyReturnOnRetiredTransport_DoesNotDoubleNotifyPriorFailure()
        {
            using var memory = new StreamMemoryManager("spill_recovery_no_double_notify");
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            var priorFailure = new IOException("Initial failure on non-owned transport.");
            int engineCallbacks = 0;
            int userCallbacks = 0;
            var engineCalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var userCalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
            using (var meter = new Meter("spill_recovery_no_double_notify"))
            using (var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
            {
                PersistentStorage = storage,
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    TransportFactoryForTests = _ => transport
                },
                OnStorageFailure = _ =>
                {
                    Interlocked.Increment(ref userCallbacks);
                    userCalled.TrySetResult();
                    return Task.CompletedTask;
                }
            }, NullLoggerFactory.Instance, meter, "spill_recovery_no_double_notify", memory,
            engineStorageFailureHandler: _ =>
            {
                Interlocked.Increment(ref engineCallbacks);
                engineCalled.TrySetResult();
                return Task.CompletedTask;
            }))
            {
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();
                var store = Assert.IsType<SpillStore>(manager.SpillStoreForTests);

                store.TriggerTerminalFailure(priorFailure);
                await Task.WhenAll(engineCalled.Task, userCalled.Task).WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Same(priorFailure, manager.StorageFailure);

                // Retire the non-owned transport so ResetAfterRecovery early-returns leaving TerminalFailure == priorFailure.
                transport.BeginRetire();
                await manager.InitializeAsync();
                await Task.Delay(100);

                Assert.Same(priorFailure, manager.StorageFailure);
                Assert.Equal(1, Volatile.Read(ref engineCallbacks));
                Assert.Equal(1, Volatile.Read(ref userCallbacks));
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ResetAfterRecovery_PostResetFailureAdoption_UpdatesClientFaultAndDeliversCallbacksOnce()
        {
            using var memory = new StreamMemoryManager("spill_post_reset_failure_adoption");
            var oldFailure = new IOException("Prior manager failure being recovered.");
            var newFailure = new IOException("Spill failure after store reset.");
            var engineErrors = new ConcurrentQueue<Exception>();
            var userErrors = new ConcurrentQueue<Exception>();
            var oldEngineCalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var oldUserCalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var newEngineCalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var newUserCalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() }))
            using (var meter = new Meter("spill_post_reset_failure_adoption"))
            using (var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
            {
                PersistentStorage = storage,
                SpillStoreOptions = new SpillStoreOptions
                {
                    UseSpillStore = true,
                    TransportFactoryForTests = _ => new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)
                },
                OnStorageFailure = error =>
                {
                    userErrors.Enqueue(error);
                    if (ReferenceEquals(error, oldFailure)) oldUserCalled.TrySetResult();
                    if (ReferenceEquals(error, newFailure)) newUserCalled.TrySetResult();
                    return Task.CompletedTask;
                }
            }, NullLoggerFactory.Instance, meter, "spill_post_reset_failure_adoption", memory,
            engineStorageFailureHandler: error =>
            {
                engineErrors.Enqueue(error);
                if (ReferenceEquals(error, oldFailure)) oldEngineCalled.TrySetResult();
                if (ReferenceEquals(error, newFailure)) newEngineCalled.TrySetResult();
                return Task.CompletedTask;
            }))
            {
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();
                var client = new RecordingFaultStateClient();
                var registry = (Dictionary<string, StateClient>)typeof(StateManagerSync)
                    .GetField("_stateClients", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;
                registry.Add("recording", client);
                var store = Assert.IsType<SpillStore>(manager.SpillStoreForTests);
                var failureLock = typeof(StateManagerSync)
                    .GetField("m_failureLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(manager)!;
                var recoveryLock = typeof(SpillStore)
                    .GetField("_recoveryLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(store)!;

                manager.FailStorage(oldFailure);
                await Task.WhenAll(oldEngineCalled.Task, oldUserCalled.Task).WaitAsync(TimeSpan.FromSeconds(15));
                Assert.Same(oldFailure, client.CommitFault);

                using var drainEntered = new ManualResetEventSlim(false);
                using var releaseDrain = new ManualResetEventSlim(false);
                store.OnBeforeRecoveryDrainForTests = () =>
                {
                    drainEntered.Set();
                    if (!releaseDrain.Wait(TimeSpan.FromSeconds(20)))
                    {
                        throw new TimeoutException("Recovery drain gate timed out.");
                    }
                };
                var recovery = Task.Run(() => manager.InitializeAsync());
                try
                {
                    Assert.True(drainEntered.Wait(TimeSpan.FromSeconds(15)));
                    lock (failureLock)
                    {
                        releaseDrain.Set();
                        bool joinedRecovery = false;
                        try
                        {
                            joinedRecovery = Monitor.TryEnter(recoveryLock, TimeSpan.FromSeconds(15));
                            Assert.True(joinedRecovery, "Store reset did not release its recovery lock.");
                            Assert.Null(store.TerminalFailure);
                        }
                        finally
                        {
                            if (joinedRecovery) Monitor.Exit(recoveryLock);
                        }

                        // The manager is parked before reconciliation; trigger a fresh spill fault after reset.
                        store.TriggerTerminalFailure(newFailure);
                        Assert.Same(newFailure, store.TerminalFailure);
                        Assert.Same(oldFailure, manager.StorageFailure);
                    }

                    await recovery.WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.Same(newFailure, manager.StorageFailure);
                    Assert.True(manager.IsEvictionAdmissionClosed);
                    Assert.True(client.HasCommitFault);
                    Assert.Same(newFailure, client.CommitFault);
                    Assert.Same(newFailure, client.LastMarkedFailure);
                    var callbackFailure = await Record.ExceptionAsync(() =>
                        Task.WhenAll(newEngineCalled.Task, newUserCalled.Task).WaitAsync(TimeSpan.FromSeconds(15)));
                    Assert.Null(callbackFailure);

                    manager.FailStorage(newFailure);
                    Assert.Equal(new Exception[] { oldFailure, newFailure }, engineErrors.ToArray());
                    Assert.Equal(new Exception[] { oldFailure, newFailure }, userErrors.ToArray());
                }
                finally
                {
                    releaseDrain.Set();
                    store.OnBeforeRecoveryDrainForTests = null;
                    await recovery.WaitAsync(TimeSpan.FromSeconds(15));
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }
    }
}
