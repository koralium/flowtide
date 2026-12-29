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
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Diagnostics;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [Collection("SpillStoreConcurrencyRace")]
    public sealed class SpillStoreIdleReclaimTests
    {
        private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
        {
            var sw = Stopwatch.StartNew();
            while (!predicate() && sw.Elapsed < timeout)
            {
                await Task.Delay(15);
            }
            Assert.True(predicate(), $"Condition did not become true within {timeout}.");
        }

        [Fact]
        public async Task IdleDeepClean_SinglePackedTileInHighExtent_EvacuatesAndTruncatesFile()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_single_packed_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Grow across 3 extents (768 tiles = 192 MiB) using 240 KiB packed records (> 65% tile fill).
                const int pageCount = 520;
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 5, multiplier: 17);
                byte[] survivorBytes = SpillStoreTestHelpers.MakeKeyStampedPayload(pageCount - 1, 1, 240 * 1024);

                for (int i = 0; i < pageCount - 1; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                handle.WriteDirect(pageCount - 1, new SerializableObject(new SpillTestPayload(survivorBytes), serializer));
                await store.FlushAllAsync();

                Assert.True(store.TileAllocator.TotalTiles >= 768, $"Expected >= 3 extents, got {store.TileAllocator.TotalTiles} tiles.");
                Assert.True(handle.Table.TryGet(pageCount - 1, out var beforeEntry));
                Assert.Equal(SpillLocationKind.LocalTile, beforeEntry.LocationKind);
                Assert.True(beforeEntry.Location >= 2 * SpillLayout.TilesPerExtent, $"Expected survivor in extent >= 2, got tile {beforeEntry.Location}.");

                // Free every record except the single high-extent survivor.
                for (int i = 0; i < pageCount - 1; i++)
                {
                    handle.Free(i);
                }
                Assert.Equal(1L, store.TileAllocator.InUseTiles);

                store.IdleDeepClean();

                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
                Assert.Equal(1L, store.TileAllocator.InUseTiles);
                Assert.True(handle.Table.TryGet(pageCount - 1, out var afterEntry));
                Assert.Equal(SpillLocationKind.LocalTile, afterEntry.LocationKind);
                Assert.True(afterEntry.Location < SpillLayout.TilesPerExtent, $"Expected survivor evacuated into extent 0, got tile {afterEntry.Location}.");

                var roundTrip = await handle.ReadAsync(pageCount - 1, serializer);
                Assert.Equal(survivorBytes, roundTrip.Data);

                handle.Free(pageCount - 1);
                store.IdleDeepClean();
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.TileAllocator.TotalTiles);
                Assert.Equal(0L, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_FragmentedPackedTilesAcrossExtents_CompactsIntoLowestExtentAndTruncates()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_fragmented_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Write ~320 tiles of 32 KiB packed records (8 records per tile -> 2,560 records spanning >= 2 extents).
                const int totalRecords = 2400;
                var expected = new Dictionary<long, byte[]>();
                for (int i = 0; i < totalRecords; i++)
                {
                    byte[] payload = SpillStoreTestHelpers.MakeKeyStampedPayload(i, 1, 32 * 1024);
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                    if (i % 20 == 0)
                    {
                        expected[i] = payload;
                    }
                }
                await store.FlushAllAsync();
                Assert.True(store.TileAllocator.TotalTiles >= 512, $"Expected >= 2 extents, got {store.TileAllocator.TotalTiles} tiles.");

                // Free 95% of records so fragmented tiles remain across both extents.
                for (int i = 0; i < totalRecords; i++)
                {
                    if (i % 20 != 0)
                    {
                        handle.Free(i);
                    }
                }

                // A bounded sequence of idle deep-clean ticks compacts fragmented tiles down and truncates extent 1.
                for (int tick = 0; tick < 8 && (store.TileAllocator.TotalTiles > SpillLayout.TilesPerExtent || store.TileAllocator.InUseTiles > 32); tick++)
                {
                    store.IdleDeepClean();
                }

                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
                Assert.True(store.TileAllocator.InUseTiles <= 32, $"Expected compacted tiles <= 32, got {store.TileAllocator.InUseTiles}.");

                foreach (var (key, data) in expected)
                {
                    var got = await handle.ReadAsync(key, serializer);
                    Assert.Equal(data, got.Data);
                }

                foreach (var key in expected.Keys)
                {
                    handle.Free(key);
                }
                store.IdleDeepClean();
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.TileAllocator.LivePackedBytes);
                Assert.Equal(0L, store.TileAllocator.TotalTiles);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_RunInHighExtentAndBoundaryStraddlingRun_EvacuatesAndTruncatesFile()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_run_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Occupy tiles 0..253 in extent 0 so a 3-tile Run straddles tiles 254, 255, 256 across the extent boundary.
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 11, multiplier: 19);
                for (int i = 0; i < 254; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();
                Assert.Equal(254L, store.TileAllocator.InUseTiles);

                const long straddlingRunKey = 10_000;
                const long highExtentRunKey = 10_001;
                byte[] straddlingBytes = SpillStoreTestHelpers.MakeKeyStampedPayload(straddlingRunKey, 1, 700 * 1024);
                byte[] highExtentBytes = SpillStoreTestHelpers.MakeKeyStampedPayload(highExtentRunKey, 1, 600 * 1024);

                handle.WriteDirect(straddlingRunKey, new SerializableObject(new SpillTestPayload(straddlingBytes), serializer));
                handle.WriteDirect(highExtentRunKey, new SerializableObject(new SpillTestPayload(highExtentBytes), serializer));
                await store.FlushAllAsync();

                Assert.True(store.TileAllocator.TotalTiles >= 512);
                Assert.True(handle.Table.TryGet(straddlingRunKey, out var straddleBefore));
                Assert.Equal(SpillRecordClass.Run, straddleBefore.RecordClass);
                int straddleTiles = SpillLayout.ComputeTileCount((int)straddleBefore.Length);
                Assert.Equal(3, straddleTiles);
                Assert.True(straddleBefore.Location < SpillLayout.TilesPerExtent &&
                            straddleBefore.Location + (uint)straddleTiles > SpillLayout.TilesPerExtent,
                    $"Expected straddling Run across tile 256, got start={straddleBefore.Location} count={straddleTiles}.");

                Assert.True(handle.Table.TryGet(highExtentRunKey, out var highBefore));
                Assert.Equal(SpillRecordClass.Run, highBefore.RecordClass);
                Assert.True(highBefore.Location >= SpillLayout.TilesPerExtent, $"Expected second Run in extent >= 1, got start={highBefore.Location}.");

                // Free all packed filler tiles in extent 0 so only the two Runs remain.
                for (int i = 0; i < 254; i++)
                {
                    handle.Free(i);
                }
                Assert.Equal(6L, store.TileAllocator.InUseTiles);

                store.IdleDeepClean();

                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
                Assert.Equal(6L, store.TileAllocator.InUseTiles);

                Assert.True(handle.Table.TryGet(straddlingRunKey, out var straddleAfter));
                Assert.True(straddleAfter.Location + 3 <= SpillLayout.TilesPerExtent);
                Assert.True(handle.Table.TryGet(highExtentRunKey, out var highAfter));
                Assert.True(highAfter.Location + 3 <= SpillLayout.TilesPerExtent);

                Assert.Equal(straddlingBytes, (await handle.ReadAsync(straddlingRunKey, serializer)).Data);
                Assert.Equal(highExtentBytes, (await handle.ReadAsync(highExtentRunKey, serializer)).Data);

                handle.Free(straddlingRunKey);
                handle.Free(highExtentRunKey);
                store.IdleDeepClean();
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.TileAllocator.TotalTiles);
                Assert.Equal(0L, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_ScatterInHighExtent_EvacuatesAndTruncatesFile()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_scatter_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Fill extent 0 plus 4 tiles of extent 1 so the Scatter record allocates into extent 1.
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 23, multiplier: 13);
                for (int i = 0; i < 260; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long scatterKey = 20_000;
                byte[] scatterBytes = SpillStoreTestHelpers.MakeKeyStampedPayload(scatterKey, 1, 1500 * 1024);
                handle.WriteDirect(scatterKey, new SerializableObject(new SpillTestPayload(scatterBytes), serializer));
                await store.FlushAllAsync();

                int expectedScatterTiles = SpillLayout.ComputeTileCount(scatterBytes.Length);
                Assert.True(expectedScatterTiles >= 6);
                Assert.True(handle.Table.TryGet(scatterKey, out var beforeEntry));
                Assert.Equal(SpillLocationKind.Scatter, beforeEntry.LocationKind);
                Assert.True(store.TileAllocator.TotalTiles >= 512);

                for (int i = 0; i < 260; i++)
                {
                    handle.Free(i);
                }
                Assert.Equal(expectedScatterTiles, store.TileAllocator.InUseTiles);

                store.IdleDeepClean();

                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
                Assert.Equal(expectedScatterTiles, store.TileAllocator.InUseTiles);
                Assert.Equal(1L, store.ScatterRegistry.ActiveCount);

                var roundTrip = await handle.ReadAsync(scatterKey, serializer);
                Assert.Equal(scatterBytes, roundTrip.Data);

                handle.Free(scatterKey);
                store.IdleDeepClean();
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                Assert.Equal(0L, store.TileAllocator.TotalTiles);
                Assert.Equal(0L, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_NearExtentBoundaryWithEmergencyReserve_AvoidsWastedEvacuationUntilTruncatable()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_reserve_boundary");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Write 260 packed tiles (extent 0 full, 4 tiles in extent 1), then free 10 from extent 0 ->
                // 250 live tiles + 8 emergency reserve = 258 > 256, so extent 1 cannot be truncated yet.
                var expected = new Dictionary<long, byte[]>();
                for (int i = 0; i < 260; i++)
                {
                    byte[] payload = SpillStoreTestHelpers.MakeKeyStampedPayload(i, 1, 240 * 1024);
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(payload), serializer));
                    expected[i] = payload;
                }
                await store.FlushAllAsync();
                Assert.Equal(512L, store.TileAllocator.TotalTiles);

                for (int i = 0; i < 10; i++)
                {
                    handle.Free(i);
                    expected.Remove(i);
                }
                Assert.Equal(250L, store.TileAllocator.InUseTiles);

                long collectedBefore = store.CollectedTilesTotal;
                store.IdleDeepClean();

                Assert.Equal(collectedBefore, store.CollectedTilesTotal);
                Assert.Equal(512L, store.TileAllocator.TotalTiles);

                // Free 10 more tiles -> 240 live + 8 emergency reserve = 248 <= 256 -> extent 1 can now truncate.
                for (int i = 10; i < 20; i++)
                {
                    handle.Free(i);
                    expected.Remove(i);
                }
                Assert.Equal(240L, store.TileAllocator.InUseTiles);

                store.IdleDeepClean();

                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
                Assert.Equal(240L, store.TileAllocator.InUseTiles);

                foreach (var (key, data) in expected)
                {
                    Assert.Equal(data, (await handle.ReadAsync(key, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_ConcurrentReadsWritesAndFreesDuringTailEvacuation_PreservesDataAndNoLeaks()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_concurrent_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Seed extents 0..2 with filler + mixed Packed, Run, and Scatter records in high extents.
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 31, multiplier: 17);
                for (int i = 0; i < 516; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                var truth = new Dictionary<long, (long Version, byte[] Data)>();
                var truthLock = new object();
                var freeableKeys = new long[] { 1008, 1009, 2001, 3001 };

                // Add 10 Packed, 2 Run, and 2 Scatter records into extent 2.
                for (long k = 1000; k < 1010; k++)
                {
                    byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 200 * 1024);
                    handle.WriteDirect(k, new SerializableObject(new SpillTestPayload(data), serializer));
                    truth[k] = (1, data);
                }
                for (long k = 2000; k < 2002; k++)
                {
                    byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 600 * 1024);
                    handle.WriteDirect(k, new SerializableObject(new SpillTestPayload(data), serializer));
                    truth[k] = (1, data);
                }
                for (long k = 3000; k < 3002; k++)
                {
                    byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 1300 * 1024);
                    handle.WriteDirect(k, new SerializableObject(new SpillTestPayload(data), serializer));
                    truth[k] = (1, data);
                }
                await store.FlushAllAsync();
                Assert.True(store.TileAllocator.TotalTiles >= 768);

                for (int i = 0; i < 516; i++)
                {
                    handle.Free(i);
                }

                // Coordinate all three workers with explicit start and progress gates.
                using var startGate = new ManualResetEventSlim(false);
                int workerDone = 0;
                int readsCompleted = 0;
                int writesCompleted = 0;
                int freesCompleted = 0;
                int idleCompleted = 0;

                var readerTask = Task.Run(async () =>
                {
                    startGate.Wait(TimeSpan.FromSeconds(10));
                    var rng = new Random(12345);
                    while (Volatile.Read(ref workerDone) == 0 || Volatile.Read(ref readsCompleted) < 40)
                    {
                        long key;
                        lock (truthLock)
                        {
                            var keys = truth.Keys.ToArray();
                            if (keys.Length == 0)
                            {
                                break;
                            }
                            key = keys[rng.Next(keys.Length)];
                        }

                        bool isFreeable = Array.IndexOf(freeableKeys, key) >= 0;
                        if (handle.TryReadAsync(key, serializer, out var readTask))
                        {
                            var got = await readTask;
                            SpillStoreTestHelpers.AssertKeyStampedPayload(key, got.Data);
                        }
                        else
                        {
                            Assert.True(isFreeable, $"Non-freeable key {key} was unexpectedly missing during concurrent read.");
                        }
                        Interlocked.Increment(ref readsCompleted);
                    }
                });

                var writerTask = Task.Run(() =>
                {
                    startGate.Wait(TimeSpan.FromSeconds(10));
                    long nextVersion = 2;
                    long[] mutableKeys = { 1000, 1001, 1002, 2000, 3000 };
                    int[] mutableSizes = { 128 * 1024, 160 * 1024, 96 * 1024, 600 * 1024, 1200 * 1024 };

                    for (int step = 0; step < 20; step++)
                    {
                        int idx = step % mutableKeys.Length;
                        long targetKey = mutableKeys[idx];
                        long ver = nextVersion++;
                        byte[] updated = SpillStoreTestHelpers.MakeKeyStampedPayload(targetKey, ver, mutableSizes[idx]);
                        lock (truthLock)
                        {
                            handle.Write(targetKey, ver, new SerializableObject(new SpillTestPayload(updated), serializer));
                            truth[targetKey] = (ver, updated);
                        }
                        Interlocked.Increment(ref writesCompleted);

                        if (step < freeableKeys.Length)
                        {
                            long freeKey = freeableKeys[step];
                            lock (truthLock)
                            {
                                handle.Free(freeKey);
                                truth.Remove(freeKey);
                            }
                            Interlocked.Increment(ref freesCompleted);
                        }
                        Thread.Yield();
                    }
                });

                var idleTask = Task.Run(() =>
                {
                    startGate.Wait(TimeSpan.FromSeconds(10));
                    while (Volatile.Read(ref workerDone) == 0 || Volatile.Read(ref idleCompleted) < 4)
                    {
                        store.IdleDeepClean();
                        Interlocked.Increment(ref idleCompleted);
                        Thread.Yield();
                    }
                });

                startGate.Set();
                await writerTask.WaitAsync(TimeSpan.FromSeconds(30));
                Volatile.Write(ref workerDone, 1);
                await Task.WhenAll(readerTask, idleTask).WaitAsync(TimeSpan.FromSeconds(30));

                Assert.True(Volatile.Read(ref readsCompleted) >= 40);
                Assert.Equal(20, Volatile.Read(ref writesCompleted));
                Assert.Equal(freeableKeys.Length, Volatile.Read(ref freesCompleted));
                Assert.True(Volatile.Read(ref idleCompleted) >= 4);

                await store.FlushAllAsync();
                Assert.Null(store.TerminalFailure);

                for (int i = 0; i < 6 && store.TileAllocator.TotalTiles > SpillLayout.TilesPerExtent; i++)
                {
                    store.IdleDeepClean();
                }

                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                store.TileAllocator.VerifyAffinityBucketsForTests();
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);

                foreach (var (key, (_, data)) in truth)
                {
                    var got = await handle.ReadAsync(key, serializer);
                    Assert.Equal(data, got.Data);
                }
                foreach (long freedKey in freeableKeys)
                {
                    Assert.False(handle.ContainsKey(freedKey));
                }

                foreach (var key in truth.Keys)
                {
                    handle.Free(key);
                }
                store.IdleDeepClean();
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.TileAllocator.TotalTiles);
                Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                Assert.Equal(0L, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_SparseRemoteBlobsBelowProactiveThreshold_CompactsToSingleBlob()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_remote_compaction");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            // RemoteBlobTargetBytes = 512 KiB -> proactive compaction floor is 4 * 512 KiB = 2 MiB.
            // We create 6 remote blobs totaling ~1.4 MiB (below proactive threshold), then free almost everything.
            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 512 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;

                var surviving = new Dictionary<long, byte[]>();
                long keyId = 1;

                for (int blobIdx = 0; blobIdx < 6; blobIdx++)
                {
                    long blobFirstKey = keyId;
                    for (int r = 0; r < 14; r++)
                    {
                        byte[] payload = SpillStoreTestHelpers.MakeKeyStampedPayload(keyId, 1, 16 * 1024);
                        handle.Write(keyId, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                        if (r == 0)
                        {
                            surviving[keyId] = payload;
                        }
                        keyId++;
                    }
                    await store.FlushAllAsync();

                    var outcome = await store.RunRemoteOffloadPassAsync(
                        remote,
                        emergency: true,
                        deletesHealthy: true,
                        compactionHealthy: true,
                        CancellationToken.None);
                    Assert.Equal(RemoteWorkPassOutcome.Progressed, outcome);

                    // Free 13 of 14 records in this blob, leaving 1 surviving 16 KiB record per blob.
                    for (long k = blobFirstKey + 1; k < keyId; k++)
                    {
                        handle.Free(k);
                    }
                }

                Assert.Equal(6L, remote.Directory.ActiveBlobCount);
                Assert.True(remote.Directory.AllocatedBytes < 4L * remote.Directory.RemoteBlobTargetBytes,
                    $"Expected total remote bytes ({remote.Directory.AllocatedBytes}) below proactive threshold ({4L * remote.Directory.RemoteBlobTargetBytes}).");
                Assert.False(remote.Directory.ShouldTriggerProactiveCompaction());
                Assert.True(remote.Directory.ShouldTriggerIdleCompaction());
                Assert.Equal(0L, remote.CompactionBlobsTotal);

                // Trigger idle deep clean -> must signal remote worker to compact the 6 sparse blobs into 1 dense blob.
                store.IdleDeepClean();

                await WaitUntilAsync(
                    () => remote.Directory.ActiveBlobCount == 1 && remote.Directory.DeletingBytes == 0,
                    TimeSpan.FromSeconds(10));

                Assert.True(remote.CompactionBlobsTotal >= 1);
                Assert.Equal(remote.Directory.LiveBytes, remote.Directory.AllocatedBytes);
                Assert.Equal(0L, remote.FailuresTotal);
                Assert.False(remote.Directory.ShouldTriggerIdleCompaction());

                foreach (var (key, data) in surviving)
                {
                    var got = await handle.ReadAsync(key, serializer);
                    Assert.Equal(data, got.Data);
                }

                foreach (var key in surviving.Keys)
                {
                    handle.Free(key);
                }

                await WaitUntilAsync(
                    () => remote.Directory.ActiveBlobCount == 0 && remote.Directory.DeletingBytes == 0,
                    TimeSpan.FromSeconds(10));

                Assert.Equal(0L, remote.Directory.AllocatedBytes);
                Assert.Equal(0L, remote.Directory.LiveBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_SingleRemoteBlobCompaction_RespectsMinimumDeadByteThreshold()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_remote_single_threshold");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 1024 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;

                // Create 1 small remote blob (~128 KiB) with 2 records, free 1 (~64 KiB dead < 256 KiB tile threshold).
                byte[] smallKeep = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 48 * 1024);
                byte[] smallDrop = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 80 * 1024);
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(smallKeep), serializer));
                handle.Write(2, 1, new SerializableObject(new SpillTestPayload(smallDrop), serializer));
                await store.FlushAllAsync();

                Assert.Equal(
                    RemoteWorkPassOutcome.Progressed,
                    await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));

                handle.Free(2);
                Assert.Equal(1L, remote.Directory.ActiveBlobCount);
                Assert.False(remote.Directory.ShouldTriggerIdleCompaction());

                using var workerParked = new ManualResetEventSlim(false);
                int observedSleepMs = int.MinValue;
                remote.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    Volatile.Write(ref observedSleepMs, sleepMs);
                    workerParked.Set();
                };
                store.IdleDeepClean();
                remote.SignalWorker();
                Assert.True(workerParked.Wait(TimeSpan.FromSeconds(5)));
                remote.OnBeforeWorkerWaitForTests = null;
                Assert.Equal(-1, Volatile.Read(ref observedSleepMs));
                Assert.Equal(0L, remote.CompactionBlobsTotal);

                // Free the small blob and replace with 1 large sparse blob (~512 KiB, 480 KiB dead >= 256 KiB threshold).
                handle.Free(1);
                await WaitUntilAsync(() => remote.Directory.ActiveBlobCount == 0, TimeSpan.FromSeconds(10));

                byte[] largeKeep = SpillStoreTestHelpers.MakeKeyStampedPayload(10, 1, 16 * 1024);
                handle.Write(10, 1, new SerializableObject(new SpillTestPayload(largeKeep), serializer));
                for (long k = 11; k <= 25; k++)
                {
                    handle.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 32 * 1024)), serializer));
                }
                await store.FlushAllAsync();

                Assert.Equal(
                    RemoteWorkPassOutcome.Progressed,
                    await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));

                for (long k = 11; k <= 25; k++)
                {
                    handle.Free(k);
                }
                Assert.Equal(1L, remote.Directory.ActiveBlobCount);
                Assert.True(remote.Directory.ShouldTriggerIdleCompaction());

                store.IdleDeepClean();
                await WaitUntilAsync(
                    () => remote.CompactionBlobsTotal >= 1 && remote.Directory.ActiveBlobCount == 1 && remote.Directory.DeletingBytes == 0,
                    TimeSpan.FromSeconds(10));

                Assert.Equal(remote.Directory.LiveBytes, remote.Directory.AllocatedBytes);
                Assert.Equal(largeKeep, (await handle.ReadAsync(10, serializer)).Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_PinnedHighExtentPackedTile_DefersTruncateUntilUnpinThenShrinks()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_pinned_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                const int pageCount = 520;
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 9, multiplier: 17);
                byte[] survivorBytes = SpillStoreTestHelpers.MakeKeyStampedPayload(pageCount - 1, 1, 240 * 1024);

                for (int i = 0; i < pageCount - 1; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                handle.WriteDirect(pageCount - 1, new SerializableObject(new SpillTestPayload(survivorBytes), serializer));
                await store.FlushAllAsync();

                for (int i = 0; i < pageCount - 1; i++)
                {
                    handle.Free(i);
                }

                Assert.True(handle.Table.TryGet(pageCount - 1, out var beforeEntry));
                uint pinnedTile = beforeEntry.Location;
                Assert.True(pinnedTile >= 2 * SpillLayout.TilesPerExtent);
                Assert.True(store.TileAllocator.TryPinLiveTile(pinnedTile, out uint pinnedGen));

                try
                {
                    store.IdleDeepClean();

                    // Survivor relocated into extent 0 while pinned old tile remains safely RetiredPendingUnpin.
                    Assert.True(handle.Table.TryGet(pageCount - 1, out var movedEntry));
                    Assert.True(movedEntry.Location < SpillLayout.TilesPerExtent);
                    Assert.Equal(SpillTileState.RetiredPendingUnpin, store.TileAllocator.GetMetadataSnapshot(pinnedTile).State);
                    Assert.True(store.TileAllocator.TotalTiles >= 768);
                }
                finally
                {
                    store.TileAllocator.UnpinTile(pinnedTile, pinnedGen);
                }

                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                store.IdleDeepClean();

                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
                Assert.Equal(survivorBytes, (await handle.ReadAsync(pageCount - 1, serializer)).Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        private sealed class ToggleWriteFaultMemoryProvider : MemoryFileProvider, FlowtideDotNet.Storage.Persistence.Reservoir.IReservoirStorageProvider
        {
            public bool FailWrites { get; set; }
            public int WriteAttempts => Volatile.Read(ref _writeAttempts);
            private int _writeAttempts;

            public new Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, System.IO.Pipelines.PipeReader data, CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref _writeAttempts);
                if (FailWrites)
                {
                    return Task.FromException(new IOException("Simulated transient idle compaction write failure."));
                }
                return base.WriteDataFileAsync(fileId, crc64, size, isBundled, data, cancellationToken);
            }
        }

        [Fact]
        public async Task IdleDeepClean_RemoteCompactionFailure_DoesNotSpinAndSucceedsOnNextIdle()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_remote_retry");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new ToggleWriteFaultMemoryProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 512 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;

                var surviving = new Dictionary<long, byte[]>();
                long keyId = 1;
                for (int blobIdx = 0; blobIdx < 3; blobIdx++)
                {
                    long firstKey = keyId;
                    for (int r = 0; r < 10; r++)
                    {
                        byte[] payload = SpillStoreTestHelpers.MakeKeyStampedPayload(keyId, 1, 16 * 1024);
                        handle.Write(keyId, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                        if (r == 0)
                        {
                            surviving[keyId] = payload;
                        }
                        keyId++;
                    }
                    await store.FlushAllAsync();
                    Assert.Equal(
                        RemoteWorkPassOutcome.Progressed,
                        await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                    for (long k = firstKey + 1; k < keyId; k++)
                    {
                        handle.Free(k);
                    }
                }

                // Inject a write failure during idle compaction: it should attempt once, clear the idle flag, drain the failed slot, and park indefinitely.
                using var parkedAfterFailure = new ManualResetEventSlim(false);
                int parkedSleepMs = int.MinValue;
                int writesBefore = provider.WriteAttempts;
                provider.FailWrites = true;
                remote.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    if (provider.WriteAttempts > writesBefore && remote.Directory.DeletingBytes == 0)
                    {
                        Volatile.Write(ref parkedSleepMs, sleepMs);
                        parkedAfterFailure.Set();
                    }
                };
                store.IdleDeepClean();

                Assert.True(parkedAfterFailure.Wait(TimeSpan.FromSeconds(10)));
                remote.OnBeforeWorkerWaitForTests = null;
                Assert.Equal(writesBefore + 1, provider.WriteAttempts);
                Assert.Equal(-1, Volatile.Read(ref parkedSleepMs));
                Assert.Equal(3L, remote.Directory.ActiveBlobCount);

                // Once remote recovers, the next IdleDeepClean compacts cleanly.
                provider.FailWrites = false;
                remote.SetNextCompactionAttemptTickMsForTests(0);
                store.IdleDeepClean();

                await WaitUntilAsync(
                    () => remote.Directory.ActiveBlobCount == 1 && remote.Directory.DeletingBytes == 0,
                    TimeSpan.FromSeconds(10));

                foreach (var (key, data) in surviving)
                {
                    Assert.Equal(data, (await handle.ReadAsync(key, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public Task IdleDeepClean_RunMoveLostWhileDestinationPinned_ReturnsSourcePinsAndReservations()
        {
            return RunLostMoveWithPinnedDestinationAsync(recordBytes: 600 * 1024, expectedClass: SpillRecordClass.Run);
        }

        [Fact]
        public Task IdleDeepClean_ScatterMoveLostWhileDestinationPinned_ReturnsSourcePinsAndReservations()
        {
            return RunLostMoveWithPinnedDestinationAsync(recordBytes: 1500 * 1024, expectedClass: SpillRecordClass.Scatter);
        }

        private static async Task RunLostMoveWithPinnedDestinationAsync(int recordBytes, SpillRecordClass expectedClass)
        {
            using var streamMem = new StreamMemoryManager("spill_tail_lost_move_" + expectedClass);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 41, multiplier: 17);
                for (int i = 0; i < 260; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long recordKey = 50_000;
                byte[] recordData = SpillStoreTestHelpers.MakeKeyStampedPayload(recordKey, 1, recordBytes);
                handle.WriteDirect(recordKey, new SerializableObject(new SpillTestPayload(recordData), serializer));
                await store.FlushAllAsync();

                Assert.True(handle.Table.TryGet(recordKey, out var before));
                Assert.Equal(expectedClass, before.RecordClass);
                int recordTiles = SpillLayout.ComputeTileCount((int)before.Length);

                for (int i = 0; i < 260; i++)
                {
                    handle.Free(i);
                }
                Assert.Equal((long)recordTiles, store.TileAllocator.InUseTiles);

                using var freeDone = new ManualResetEventSlim(false);
                using var tableLockHeld = new ManualResetEventSlim(false);
                int destWrites = 0;
                long firstDestTile = -1;
                int abort = 0;
                bool hookSawLock = false;

                transport.BeforeWriteHook = (offset, length) =>
                {
                    if (offset >= SpillLayout.ExtentSizeBytes)
                    {
                        return;
                    }
                    int n = Interlocked.Increment(ref destWrites);
                    if (n == 1)
                    {
                        Volatile.Write(ref firstDestTile, offset / SpillLayout.TileSizeBytes);
                    }
                    if (n == recordTiles)
                    {
                        handle.Free(recordKey);
                        freeDone.Set();
                        hookSawLock = tableLockHeld.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                uint pinnedGen = 0;
                bool destPinned = false;
                var pinner = Task.Run(() =>
                {
                    freeDone.Wait(TimeSpan.FromSeconds(30));
                    if (Volatile.Read(ref abort) != 0 || Volatile.Read(ref firstDestTile) < 0)
                    {
                        return;
                    }
                    uint destTile = (uint)Volatile.Read(ref firstDestTile);
                    Monitor.Enter(handle.Table.SyncRoot);
                    try
                    {
                        tableLockHeld.Set();
                        var sw = Stopwatch.StartNew();
                        while (sw.Elapsed < TimeSpan.FromSeconds(10))
                        {
                            if (store.TileAllocator.GetMetadataSnapshot(destTile).State == SpillTileState.Live)
                            {
                                destPinned = store.TileAllocator.TryPinLiveTile(destTile, out pinnedGen);
                                break;
                            }
                            Thread.Yield();
                        }
                    }
                    finally
                    {
                        Monitor.Exit(handle.Table.SyncRoot);
                    }
                });

                store.IdleDeepClean();
                Volatile.Write(ref abort, 1);
                freeDone.Set();
                await pinner.WaitAsync(TimeSpan.FromSeconds(30));
                transport.BeforeWriteHook = null;

                Assert.Equal(recordTiles, Volatile.Read(ref destWrites));
                Assert.True(hookSawLock, "Pinner never took the table lock.");
                Assert.True(destPinned, "Destination head was never published while the table lock was held.");
                Assert.False(handle.ContainsKey(recordKey));

                store.TileAllocator.UnpinTile((uint)firstDestTile, pinnedGen);

                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                Assert.Null(store.TerminalFailure);

                store.IdleDeepClean();
                Assert.Equal(0L, store.TileAllocator.TotalTiles);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_ScatterSpanningRetainedExtent_MovesOnlyTailPartsAndTruncates()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_spanning_scatter");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 7);
                for (int i = 0; i < 100; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long scatterKey = 10_000;
                byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(scatterKey, 1, 200 * SpillLayout.MaxPackedPayloadBytes);
                handle.WriteDirect(scatterKey, new SerializableObject(new SpillTestPayload(data), serializer));
                await store.FlushAllAsync();

                Assert.True(handle.Table.TryGet(scatterKey, out var entry));
                Assert.Equal(SpillLocationKind.Scatter, entry.LocationKind);
                Assert.True(store.ScatterRegistry.TryPin(entry.Location, entry.Offset, out var pin));
                using (pin)
                {
                    Assert.Equal(100U, pin!.Tiles[0]);
                    Assert.Equal(299U, pin.Tiles[199]);
                }

                for (int i = 0; i < 100; i++)
                {
                    handle.Free(i);
                }
                Assert.Equal(200L, store.TileAllocator.InUseTiles);
                Assert.True(store.TileAllocator.InUseTiles + store.TileAllocator.EmergencyReserveTiles <= SpillLayout.TilesPerExtent);

                for (int i = 0; i < 4; i++)
                {
                    store.IdleDeepClean();
                }

                Assert.Null(store.TerminalFailure);
                Assert.Equal(data, (await handle.ReadAsync(scatterKey, serializer)).Data);
                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_FullPackedTailTilesAtReserveBoundary_DoesNotExpandTileCountOrBlockTruncation()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_packed_ffd_no_expand");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 53, multiplier: 19);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                // Two full packed tiles whose combined records expand to 3 bins under FFD if unguarded.
                int[] tileAFrames = { 133_690, 65_534, 62_912 };
                int[] tileBFrames = { 104_854, 91_748, 65_534 };
                long key = 10_000;
                for (int i = 0; i < tileAFrames.Length; i++)
                {
                    SpillStoreTestHelpers.WriteFrame(handle, key++, tileAFrames[i], serializer);
                }
                await store.FlushAllAsync();
                for (int i = 0; i < tileBFrames.Length; i++)
                {
                    SpillStoreTestHelpers.WriteFrame(handle, key++, tileBFrames[i], serializer);
                }
                await store.FlushAllAsync();

                Assert.Equal(512L, store.TileAllocator.TotalTiles);
                Assert.Equal(258L, store.TileAllocator.InUseTiles);

                for (int i = 0; i < 10; i++)
                {
                    handle.Free(i);
                }
                Assert.Equal(248L, store.TileAllocator.InUseTiles);

                store.IdleDeepClean();

                Assert.Equal(248L, store.TileAllocator.InUseTiles);
                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_HighRunWithFragmentedLowerSpace_EvacuatesAndTruncates()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_fragmented_run_destinations");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 9);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long runKey = 10_000;
                byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(runKey, 1, 700 * 1024);
                handle.WriteDirect(runKey, new SerializableObject(new SpillTestPayload(data), serializer));
                await store.FlushAllAsync();
                Assert.True(handle.Table.TryGet(runKey, out var entry));
                Assert.Equal(SpillRecordClass.Run, entry.RecordClass);
                Assert.Equal((uint)SpillLayout.TilesPerExtent, entry.Location);

                for (int i = 0; i < SpillLayout.TilesPerExtent; i += 2)
                {
                    handle.Free(i);
                }
                Assert.Equal(131L, store.TileAllocator.InUseTiles);
                Assert.True(store.TileAllocator.InUseTiles + store.TileAllocator.EmergencyReserveTiles <= SpillLayout.TilesPerExtent);

                for (int i = 0; i < 4; i++)
                {
                    store.IdleDeepClean();
                }

                Assert.Null(store.TerminalFailure);
                Assert.True(handle.Table.TryGet(runKey, out var afterEntry));
                Assert.Equal(SpillLocationKind.Scatter, afterEntry.LocationKind);
                Assert.Equal(SpillRecordClass.Scatter, afterEntry.RecordClass);
                Assert.Equal(data, (await handle.ReadAsync(runKey, serializer)).Data);
                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_PartialScatterRelocationWithOldReaderPinAndConcurrentFree_ProtectsRetainedLowTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_partial_scatter_reader_uaf");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 13);
                for (int i = 0; i < 100; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long scatterKey = 10_000;
                byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(scatterKey, 1, 200 * SpillLayout.MaxPackedPayloadBytes);
                handle.WriteDirect(scatterKey, new SerializableObject(new SpillTestPayload(data), serializer));
                await store.FlushAllAsync();

                for (int i = 0; i < 100; i++)
                {
                    handle.Free(i);
                }

                // Hold a reader pin on the original Scatter descriptor before partial tail evacuation.
                Assert.True(handle.Table.TryGet(scatterKey, out var oldEntry));
                Assert.True(store.ScatterRegistry.TryPin(oldEntry.Location, oldEntry.Offset, out var oldReaderPin));
                uint[] retainedLowTiles;
                try
                {
                    retainedLowTiles = oldReaderPin!.Tiles.Slice(0, 156).ToArray();
                    store.IdleDeepClean();

                    // Table now points to a replacement Scatter whose high parts moved into extent 0.
                    Assert.True(handle.Table.TryGet(scatterKey, out var newEntry));
                    Assert.NotEqual(oldEntry.Location, newEntry.Location);

                    // Free the replacement Scatter while the old reader pin is still active.
                    handle.Free(scatterKey);

                    // Retained low tiles must remain RetiredPendingUnpin (protected from reuse) while oldReaderPin lives.
                    for (int i = 0; i < retainedLowTiles.Length; i++)
                    {
                        var meta = store.TileAllocator.GetMetadataSnapshot(retainedLowTiles[i]);
                        Assert.Equal(SpillTileState.RetiredPendingUnpin, meta.State);
                    }
                    Assert.True(store.TileAllocator.PinnedPendingReturnTiles >= retainedLowTiles.Length);
                }
                finally
                {
                    oldReaderPin?.Dispose();
                }

                // Releasing the old reader pin must drain every retained tile pin and scatter entry cleanly.
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                store.TileAllocator.VerifyAffinityBucketsForTests();

                store.IdleDeepClean();
                Assert.Equal(0L, store.TileAllocator.TotalTiles);
                Assert.Equal(0L, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_ActiveReaderPinOnHighExtentRun_DefersTruncateUntilUnpinThenShrinks()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_pinned_run_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 17);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long runKey = 10_000;
                byte[] runData = SpillStoreTestHelpers.MakeKeyStampedPayload(runKey, 1, 600 * 1024);
                handle.WriteDirect(runKey, new SerializableObject(new SpillTestPayload(runData), serializer));
                await store.FlushAllAsync();

                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Free(i);
                }

                Assert.True(handle.Table.TryGet(runKey, out var before));
                uint oldStart = before.Location;
                int runTiles = SpillLayout.ComputeTileCount((int)before.Length);
                uint[] pinGens = new uint[runTiles];
                for (int t = 0; t < runTiles; t++)
                {
                    Assert.True(store.TileAllocator.TryPinLiveTile(oldStart + (uint)t, out pinGens[t]));
                }

                try
                {
                    store.IdleDeepClean();

                    Assert.True(handle.Table.TryGet(runKey, out var after));
                    Assert.True(after.Location + (uint)runTiles <= SpillLayout.TilesPerExtent);
                    for (int t = 0; t < runTiles; t++)
                    {
                        Assert.Equal(SpillTileState.RetiredPendingUnpin, store.TileAllocator.GetMetadataSnapshot(oldStart + (uint)t).State);
                    }
                    Assert.Equal(512L, store.TileAllocator.TotalTiles);
                }
                finally
                {
                    for (int t = 0; t < runTiles; t++)
                    {
                        store.TileAllocator.UnpinTile(oldStart + (uint)t, pinGens[t]);
                    }
                }

                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                store.IdleDeepClean();
                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(SpillLayout.ExtentSizeBytes, transport.Length);
                Assert.Equal(runData, (await handle.ReadAsync(runKey, serializer)).Data);
                store.TileAllocator.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_PackedOverwriteAndFreeMidEvacuation_RollsBackLostMovesCleanly()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_packed_lost_move");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 29);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                // Place 3 records in one high-extent Packed tile: keyA overwritten, keyB freed, keyC stays.
                const long keyA = 10_000;
                const long keyB = 10_001;
                const long keyC = 10_002;
                byte[] aV1 = SpillStoreTestHelpers.MakeKeyStampedPayload(keyA, 1, 64 * 1024);
                byte[] aV2 = SpillStoreTestHelpers.MakeKeyStampedPayload(keyA, 2, 64 * 1024);
                byte[] bV1 = SpillStoreTestHelpers.MakeKeyStampedPayload(keyB, 1, 64 * 1024);
                byte[] cV1 = SpillStoreTestHelpers.MakeKeyStampedPayload(keyC, 1, 64 * 1024);
                handle.Write(keyA, 1, new SerializableObject(new SpillTestPayload(aV1), serializer));
                handle.Write(keyB, 1, new SerializableObject(new SpillTestPayload(bV1), serializer));
                handle.Write(keyC, 1, new SerializableObject(new SpillTestPayload(cV1), serializer));
                await store.FlushAllAsync();

                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Free(i);
                }

                int raced = 0;
                store.OnBeforeCollectTileWriteForTests = _ =>
                {
                    if (Interlocked.Exchange(ref raced, 1) == 0)
                    {
                        handle.Write(keyA, 2, new SerializableObject(new SpillTestPayload(aV2), serializer));
                        handle.Free(keyB);
                    }
                };

                store.IdleDeepClean();
                store.OnBeforeCollectTileWriteForTests = null;
                await store.FlushAllAsync();

                Assert.Equal(1, raced);
                Assert.False(handle.ContainsKey(keyB));
                Assert.Equal(aV2, (await handle.ReadAsync(keyA, serializer)).Data);
                Assert.Equal(cV1, (await handle.ReadAsync(keyC, serializer)).Data);
                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                store.TileAllocator.VerifyAffinityBucketsForTests();

                handle.Free(keyA);
                handle.Free(keyC);
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.TileAllocator.LivePackedBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(200 * 1024, nameof(SpillRecordClass.Packed))]
        [InlineData(600 * 1024, nameof(SpillRecordClass.Run))]
        [InlineData(1500 * 1024, nameof(SpillRecordClass.Scatter))]
        public async Task IdleDeepClean_IoFaultMidCopy_SetsTerminalFailureAndLeaksZeroResources(int recordBytes, string expectedClassName)
        {
            var expectedClass = Enum.Parse<SpillRecordClass>(expectedClassName);
            using var streamMem = new StreamMemoryManager("spill_idle_io_fault_" + expectedClassName);
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 37);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long recordKey = 20_000;
                byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(recordKey, 1, recordBytes);
                handle.WriteDirect(recordKey, new SerializableObject(new SpillTestPayload(data), serializer));
                await store.FlushAllAsync();
                Assert.True(handle.Table.TryGet(recordKey, out var before));
                Assert.Equal(expectedClass, before.RecordClass);

                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Free(i);
                }

                long tilesBefore = store.TileAllocator.InUseTiles;
                long scatterBefore = store.ScatterRegistry.ActiveCount;
                int faulted = 0;
                transport.BeforeWriteHook = (offset, _) =>
                {
                    if (offset < SpillLayout.ExtentSizeBytes && Interlocked.Exchange(ref faulted, 1) == 0)
                    {
                        throw new IOException("Injected tail-evacuation write failure.");
                    }
                };

                store.IdleDeepClean();
                transport.BeforeWriteHook = null;

                Assert.Equal(1, faulted);
                Assert.IsType<IOException>(store.TerminalFailure);
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                Assert.Equal(tilesBefore, store.TileAllocator.InUseTiles);
                Assert.Equal(scatterBefore, store.ScatterRegistry.ActiveCount);
                store.TileAllocator.VerifyAffinityBucketsForTests();

                store.ResetAfterRecovery();
                Assert.Null(store.TerminalFailure);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_RecoveryDuringLargeScatterCopy_AbortsRemainingCopiesPromptlyAndCleansUp()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_recovery_abort_scatter");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var innerTransport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            var transport = new InterceptingRawFileTransport(innerTransport);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 47);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long scatterKey = 30_000;
                const int scatterTiles = 30;
                byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(scatterKey, 1, scatterTiles * SpillLayout.MaxPackedPayloadBytes);
                handle.WriteDirect(scatterKey, new SerializableObject(new SpillTestPayload(data), serializer));
                await store.FlushAllAsync();

                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Free(i);
                }

                using var recoveryEntered = new ManualResetEventSlim(false);
                int copyReads = 0;
                bool sawRecoveryEntered = false;
                Task? recoveryTask = null;

                store.OnBeforeRecoveryDrainForTests = () => recoveryEntered.Set();
                transport.BeforeReadHook = offset =>
                {
                    if (offset < SpillLayout.ExtentSizeBytes)
                    {
                        return;
                    }
                    int n = Interlocked.Increment(ref copyReads);
                    // Read 1 is the victim head read; read 2 is the first tile copy inside EvacuateScatterTailVictim.
                    if (n == 2)
                    {
                        recoveryTask = Task.Run(() => store.ResetAfterRecovery());
                        sawRecoveryEntered = recoveryEntered.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                store.IdleDeepClean();
                Assert.NotNull(recoveryTask);
                await recoveryTask!.WaitAsync(TimeSpan.FromSeconds(10));
                transport.BeforeReadHook = null;
                store.OnBeforeRecoveryDrainForTests = null;

                // Assert outside the transport hook so IdleDeepClean's catch block cannot mask a timeout.
                Assert.True(sawRecoveryEntered);

                // Epoch check inside the per-tile copy loop must abort immediately instead of copying all 30 tiles.
                Assert.True(Volatile.Read(ref copyReads) <= 3, $"Expected prompt abort after recovery, saw {copyReads} reads.");
                Assert.Null(store.TerminalFailure);
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                Assert.Equal(scatterTiles, store.TileAllocator.InUseTiles);
                Assert.Equal(1L, store.ScatterRegistry.ActiveCount);
                Assert.Equal(data, (await handle.ReadAsync(scatterKey, serializer)).Data);

                handle.ResetTree();
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_DisposeMidTailEvacuation_WaitsAndCleansUpWithoutLeaks()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_dispose_mid_evac");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport);
            var handle = store.CreateTreeHandle(SpillPlacementClass.Committing);
            try
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 59);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long scatterKey = 40_000;
                byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(scatterKey, 1, 10 * SpillLayout.MaxPackedPayloadBytes);
                handle.WriteDirect(scatterKey, new SerializableObject(new SpillTestPayload(data), serializer));
                await store.FlushAllAsync();

                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Free(i);
                }

                using var firstWriteReached = new ManualResetEventSlim(false);
                using var disposeWaitingForCollector = new ManualResetEventSlim(false);
                using var allowContinue = new ManualResetEventSlim(false);
                int hooked = 0;
                store.OnAfterDisposeFlusherJoinedForTests = () => disposeWaitingForCollector.Set();
                transport.BeforeWriteHook = (offset, _) =>
                {
                    if (offset < SpillLayout.ExtentSizeBytes && Interlocked.Exchange(ref hooked, 1) == 0)
                    {
                        firstWriteReached.Set();
                        allowContinue.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                var idleTask = Task.Run(() => store.IdleDeepClean());
                Assert.True(firstWriteReached.Wait(TimeSpan.FromSeconds(10)));

                var disposeTask = Task.Run(() =>
                {
                    handle.Dispose();
                    store.Dispose();
                });

                Assert.True(disposeWaitingForCollector.Wait(TimeSpan.FromSeconds(10)));
                allowContinue.Set();

                await Task.WhenAll(idleTask, disposeTask).WaitAsync(TimeSpan.FromSeconds(10));
            }
            finally
            {
                handle.Dispose();
                store.Dispose();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_EmergencyReserveFloorAndByteBudget_PreservesReserveAndBoundsPerTickCopies()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_reserve_and_budget");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Write 752 low fillers + 264-part Scatter -> 1016 live + 8 ER = 1024 tiles (4 extents exact, 248 parts in extent 3).
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 61);
                for (int i = 0; i < 752; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long scatterKey = 60_000;
                byte[] scatterData = SpillStoreTestHelpers.MakeKeyStampedPayload(scatterKey, 1, 264 * SpillLayout.MaxPackedPayloadBytes);
                handle.WriteDirect(scatterKey, new SerializableObject(new SpillTestPayload(scatterData), serializer));
                await store.FlushAllAsync();

                // Free 256 low fillers -> 496 low fillers + 264 Scatter = 760 live (760 + 8 ER = 768 = 3 extents).
                for (int i = 0; i < 256; i++)
                {
                    handle.Free(i);
                }
                Assert.Equal(760L, store.TileAllocator.InUseTiles);
                Assert.Equal(1024L, store.TileAllocator.TotalTiles);

                long minFreeTilesObserved = long.MaxValue;
                int writesInTick = 0;
                transport.BeforeWriteHook = (offset, _) =>
                {
                    Interlocked.Increment(ref writesInTick);
                    long curFree = store.TileAllocator.FreeTiles;
                    long prev;
                    do
                    {
                        prev = Volatile.Read(ref minFreeTilesObserved);
                        if (curFree >= prev) break;
                    }
                    while (Interlocked.CompareExchange(ref minFreeTilesObserved, curFree, prev) != prev);
                };

                store.IdleDeepClean();

                Assert.True(Volatile.Read(ref writesInTick) > 0);
                Assert.True(Volatile.Read(ref writesInTick) <= 64, $"Expected bounded <= 64 tile writes per tick, saw {writesInTick}.");
                Assert.True(Volatile.Read(ref minFreeTilesObserved) >= store.TileAllocator.EmergencyReserveTiles,
                    $"FreeTiles dipped to {minFreeTilesObserved} below EmergencyReserveTiles={store.TileAllocator.EmergencyReserveTiles}.");

                // Subsequent ticks finish relocating all 256 tail parts and truncate extent 3 cleanly.
                for (int tick = 0; tick < 8 && store.TileAllocator.TotalTiles > 768; tick++)
                {
                    Volatile.Write(ref writesInTick, 0);
                    store.IdleDeepClean();
                    Assert.True(Volatile.Read(ref writesInTick) <= 64);
                }
                transport.BeforeWriteHook = null;

                Assert.Equal(768L, store.TileAllocator.TotalTiles);
                Assert.Equal(3L * SpillLayout.ExtentSizeBytes, transport.Length);
                Assert.Equal(scatterData, (await handle.ReadAsync(scatterKey, serializer)).Data);
                store.TileAllocator.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_ContiguousRunAcrossWordBoundary_RelocatesIntoExactWordStraddlingRun()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_word_boundary_run");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Fill extent 0 completely, place a 3-tile Run in extent 1, then free tiles 62, 63, 64 (straddling
                // 64-bit bitmap word 0/1) plus 10 isolated non-contiguous tiles so 62..64 is the ONLY 3-tile contiguous run.
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 67);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long runKey = 70_000;
                byte[] runData = SpillStoreTestHelpers.MakeKeyStampedPayload(runKey, 1, 700 * 1024);
                handle.WriteDirect(runKey, new SerializableObject(new SpillTestPayload(runData), serializer));
                await store.FlushAllAsync();

                handle.Free(62);
                handle.Free(63);
                handle.Free(64);
                for (int i = 100; i < 120; i += 2)
                {
                    handle.Free(i);
                }

                store.IdleDeepClean();

                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.True(handle.Table.TryGet(runKey, out var after));
                Assert.Equal(SpillRecordClass.Run, after.RecordClass);
                Assert.Equal(62U, after.Location);
                Assert.Equal(runData, (await handle.ReadAsync(runKey, serializer)).Data);
                store.TileAllocator.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ShouldTriggerIdleCompaction_DiscriminatingMatrix_EnforcesPinRatioDeadBytesAndDeletingGuards()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_remote_dir_matrix");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var dir = new SpillRemoteBlobDirectory(
                alloc,
                budget,
                maxRemoteBytes: -1,
                remoteBlobTargetBytes: 4 * 1024 * 1024,
                maxDeletionDebtBytes: 64L * 1024 * 1024))
            {
                (uint Slot, uint Gen) AddBlob(int totalBytes, int liveBytes, int liveRecs)
                {
                    Assert.Equal(RemoteReservationOutcome.Reserved, dir.TryReserveUploadSlot(totalBytes, false, true, true, 0, out uint slot, out uint gen, out _, out _));
                    dir.PublishSlot(slot, gen, totalBytes, totalBytes, liveRecs + (totalBytes > liveBytes ? 1 : 0));
                    dir.EndPublish(slot, gen, out _, out _, out _);
                    if (totalBytes > liveBytes)
                    {
                        dir.ReleaseRecord(slot, gen, totalBytes - liveBytes, out _, out _, out _);
                    }
                    return (slot, gen);
                }

                // 1. Pinned sparse blobs must not trigger; unpinning triggers (discriminates PinCount == 0).
                var (s1, g1) = AddBlob(100_000, 10_000, 1);
                var (s2, g2) = AddBlob(100_000, 10_000, 1);
                Assert.True(dir.TryPin(s1, g1, out _, out _));
                Assert.True(dir.TryPin(s2, g2, out _, out _));
                Assert.False(dir.ShouldTriggerIdleCompaction());
                dir.Unpin(s1, g1, out _, out _, out _);
                Assert.False(dir.ShouldTriggerIdleCompaction()); // 1 unpinned sparse blob with 90 KiB dead < 256 KiB.
                dir.Unpin(s2, g2, out _, out _, out _);
                Assert.True(dir.ShouldTriggerIdleCompaction()); // 2 unpinned sparse blobs.

                // 2. Dense blob keeping liveAllocated <= 2 * liveBytes blocks trigger even with 2 unpinned sparse blobs.
                // s1+s2 have allocated=200k, live=20k. Adding dense 160k -> allocated=360k, live=180k (exact 2x boundary -> false).
                var (sDense, gDense) = AddBlob(160_000, 160_000, 2);
                Assert.False(dir.ShouldTriggerIdleCompaction());
                // Releasing 1 byte from sDense makes allocated=360k > 2 * 179,999 -> true (discriminates exact > 2x boundary).
                dir.ReleaseRecord(sDense, gDense, 1, out _, out _, out _);
                Assert.True(dir.ShouldTriggerIdleCompaction());

                // Retire all 3 blobs (verify deleting bytes are excluded from liveAllocated).
                dir.ReleaseRecord(s1, g1, 10_000, out bool del1, out _, out _);
                dir.ReleaseRecord(s2, g2, 10_000, out bool del2, out _, out _);
                dir.ReleaseRecord(sDense, gDense, 159_999, out bool del3, out _, out _);
                Assert.True(del1 && del2 && del3);
                Assert.True(dir.DeletingBytes > 0);
                Assert.False(dir.ShouldTriggerIdleCompaction());

                // Complete deletes and verify exact single-blob dead-byte threshold (TileSizeBytes - 1 vs TileSizeBytes).
                Assert.True(dir.CompleteDelete(s1, g1));
                Assert.True(dir.CompleteDelete(s2, g2));
                Assert.True(dir.CompleteDelete(sDense, gDense));

                int justBelowTotal = SpillLayout.TileSizeBytes + 99;
                var (sBelow, gBelow) = AddBlob(justBelowTotal, 100, 1); // dead = TileSizeBytes - 1
                Assert.False(dir.ShouldTriggerIdleCompaction());
                dir.ReleaseRecord(sBelow, gBelow, 100, out _, out _, out _);
                Assert.True(dir.CompleteDelete(sBelow, gBelow));

                int exactTotal = SpillLayout.TileSizeBytes + 100;
                var (sExact, gExact) = AddBlob(exactTotal, 100, 1); // dead = TileSizeBytes
                Assert.True(dir.ShouldTriggerIdleCompaction());
                dir.ReleaseRecord(sExact, gExact, 100, out _, out _, out _);
                Assert.True(dir.CompleteDelete(sExact, gExact));
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_ConcurrentIdleSignalDuringNoWork_IsNotLost()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_remote_seq_no_loss");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            // Use 256 KiB blob target so pass 1 selects 2 blobs (~192 KiB live) while 2 more sparse blobs stay unpinned.
            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 256 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;

                var surviving = new Dictionary<long, byte[]>();
                long keyId = 1;
                for (int b = 0; b < 4; b++)
                {
                    long first = keyId;
                    for (int r = 0; r < 5; r++)
                    {
                        byte[] payload = SpillStoreTestHelpers.MakeKeyStampedPayload(keyId, 1, 48 * 1024);
                        handle.Write(keyId, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                        if (r < 2) surviving[keyId] = payload;
                        keyId++;
                    }
                    await store.FlushAllAsync();
                    Assert.Equal(RemoteWorkPassOutcome.Progressed,
                        await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                    for (long k = first + 2; k < keyId; k++)
                    {
                        handle.Free(k);
                    }
                }
                Assert.Equal(4L, remote.Directory.ActiveBlobCount);
                Assert.False(remote.Directory.ShouldTriggerProactiveCompaction());

                // Pause inside compaction upload (2 blobs pinned, 2 sparse blobs still unpinned), send a fresh OnIdleDeepClean, and fail pass 1.
                using var uploadStarted = new ManualResetEventSlim(false);
                using var allowUpload = new ManualResetEventSlim(false);
                int hooked = 0;
                remote.OnBeforeCompactionUploadForTests = (_, _) =>
                {
                    if (Interlocked.Exchange(ref hooked, 1) == 0)
                    {
                        uploadStarted.Set();
                        allowUpload.Wait(TimeSpan.FromSeconds(10));
                        return ValueTask.FromException(new IOException("Transient failure during concurrent idle request."));
                    }
                    return ValueTask.CompletedTask;
                };

                store.IdleDeepClean();
                Assert.True(uploadStarted.Wait(TimeSpan.FromSeconds(10)));

                // A fresh OnIdleDeepClean arrives while pass 1 is in flight; its monotonic seq must survive pass 1's failure clear.
                Assert.True(remote.Directory.ShouldTriggerIdleCompaction());
                remote.OnIdleDeepClean();
                allowUpload.Set();

                // The concurrent idle request must run pass 2 automatically after pass 1 fails, reducing 4 blobs to 3 (1 dense + 2 remaining).
                await WaitUntilAsync(
                    () => remote.CompactionBlobsTotal >= 1 && remote.Directory.ActiveBlobCount == 3 && remote.Directory.DeletingBytes == 0,
                    TimeSpan.FromSeconds(10));
                remote.OnBeforeCompactionUploadForTests = null;

                foreach (var (k, data) in surviving)
                {
                    Assert.Equal(data, (await handle.ReadAsync(k, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_IdleRequestDuringEmergencyWindow_DoesNotLeakIntoActiveLoad()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_remote_no_sticky_latch");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 512 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;

                long keyId = 1;
                for (int b = 0; b < 3; b++)
                {
                    long first = keyId;
                    for (int r = 0; r < 10; r++)
                    {
                        byte[] payload = SpillStoreTestHelpers.MakeKeyStampedPayload(keyId, 1, 16 * 1024);
                        handle.Write(keyId, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                        keyId++;
                    }
                    await store.FlushAllAsync();
                    Assert.Equal(RemoteWorkPassOutcome.Progressed,
                        await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                    for (long k = first + 1; k < keyId; k++)
                    {
                        handle.Free(k);
                    }
                }
                Assert.True(remote.Directory.ShouldTriggerIdleCompaction());

                // Activate an emergency request, send OnIdleDeepClean while emergency is active, wait deterministically until
                // the worker discards the idle request under emergencyActive, then clear emergency and confirm zero compaction.
                using var emergencyWait = new ManualResetEventSlim(false);
                int idleSent = 0;
                remote.OnBeforeWorkerWaitForTests = _ =>
                {
                    if (Volatile.Read(ref idleSent) != 0 && !remote.HasPendingIdleCompactionForTests)
                    {
                        emergencyWait.Set();
                    }
                };
                remote.RequestEmergencyOffloadAndCheckProgress(1, null, out _, out _);
                remote.OnIdleDeepClean();
                Volatile.Write(ref idleSent, 1);
                remote.SignalWorker();
                Assert.True(emergencyWait.Wait(TimeSpan.FromSeconds(5)));

                using var postEmergencyWait = new ManualResetEventSlim(false);
                int postSleepMs = int.MinValue;
                remote.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    // Ignore emergency retry iterations that began before the clear; wait for the worker to park.
                    if (sleepMs == -1)
                    {
                        Volatile.Write(ref postSleepMs, sleepMs);
                        postEmergencyWait.Set();
                    }
                };
                remote.ClearEmergencyRequestIfResolved();
                remote.SignalWorker();
                Assert.True(postEmergencyWait.Wait(TimeSpan.FromSeconds(5)));
                remote.OnBeforeWorkerWaitForTests = null;

                Assert.Equal(-1, Volatile.Read(ref postSleepMs));
                Assert.Equal(0L, remote.CompactionBlobsTotal);
                Assert.Equal(3L, remote.Directory.ActiveBlobCount);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_IdleRequestDuringProgressingEmergency_DoesNotCompactAfterEmergencyResolves()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_progressing_emergency");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();
            long compactions = -1;

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 512 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;
                long keyId = 1;
                for (int b = 0; b < 3; b++)
                {
                    long first = keyId;
                    for (int r = 0; r < 10; r++)
                    {
                        handle.Write(keyId, 1, new SerializableObject(new SpillTestPayload(
                            SpillStoreTestHelpers.MakeKeyStampedPayload(keyId, 1, 16 * 1024)), serializer));
                        keyId++;
                    }
                    await store.FlushAllAsync();
                    Assert.Equal(RemoteWorkPassOutcome.Progressed,
                        await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true,
                            compactionHealthy: true, CancellationToken.None));
                    for (long k = first + 1; k < keyId; k++)
                    {
                        handle.Free(k);
                    }
                }

                byte[] localPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(keyId, 1, 16 * 1024);
                handle.Write(keyId, 1, new SerializableObject(new SpillTestPayload(localPayload), serializer));
                await store.FlushAllAsync();
                Assert.True(remote.Directory.ShouldTriggerIdleCompaction());
                Assert.False(remote.Directory.ShouldTriggerProactiveCompaction());

                using var uploadStarted = new ManualResetEventSlim(false);
                using var allowUpload = new ManualResetEventSlim(false);
                using var workerParked = new ManualResetEventSlim(false);
                long offloadsBefore = remote.OffloadBlobsTotal;
                remote.OnBeforeOffloadUploadForTests = (_, _) =>
                {
                    uploadStarted.Set();
                    Assert.True(allowUpload.Wait(TimeSpan.FromSeconds(10)));
                    return ValueTask.CompletedTask;
                };
                remote.OnBeforeWorkerWaitForTests = sleepMs =>
                {
                    if (remote.OffloadBlobsTotal > offloadsBefore && sleepMs == -1)
                    {
                        workerParked.Set();
                    }
                };

                try
                {
                    Assert.True(remote.RequestEmergencyOffloadAndCheckProgress(1, null, out _, out _));
                    Assert.True(uploadStarted.Wait(TimeSpan.FromSeconds(10)));
                    remote.OnIdleDeepClean();
                    allowUpload.Set();
                    Assert.True(workerParked.Wait(TimeSpan.FromSeconds(10)));
                    Assert.Equal(offloadsBefore + 1, remote.OffloadBlobsTotal);
                    compactions = remote.CompactionBlobsTotal;
                    Assert.Equal(localPayload, (await handle.ReadAsync(keyId, serializer)).Data);
                }
                finally
                {
                    allowUpload.Set();
                    remote.OnBeforeOffloadUploadForTests = null;
                    remote.OnBeforeWorkerWaitForTests = null;
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
            Assert.Equal(0L, compactions);
        }

        [Fact]
        public void ShouldTriggerIdleCompaction_DeletingDebtDoesNotInflateLiveAllocationRatio()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_deleting_ratio");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            using (var dir = new SpillRemoteBlobDirectory(alloc, new SpillMetadataBudget(),
                maxRemoteBytes: -1, remoteBlobTargetBytes: 4 * 1024 * 1024,
                maxDeletionDebtBytes: 64L * 1024 * 1024))
            {
                (uint Slot, uint Gen) AddBlob(int totalBytes, int liveBytes)
                {
                    Assert.Equal(RemoteReservationOutcome.Reserved,
                        dir.TryReserveUploadSlot(totalBytes, false, true, true, 0,
                            out uint slot, out uint gen, out _, out _));
                    dir.PublishSlot(slot, gen, totalBytes, totalBytes, totalBytes > liveBytes ? 2 : 1);
                    dir.EndPublish(slot, gen, out _, out _, out _);
                    if (totalBytes > liveBytes)
                    {
                        dir.ReleaseRecord(slot, gen, totalBytes - liveBytes, out _, out _, out _);
                    }
                    return (slot, gen);
                }

                AddBlob(100_000, 10_000);
                AddBlob(100_000, 10_000);
                AddBlob(160_000, 160_000);
                Assert.False(dir.ShouldTriggerIdleCompaction());

                var (deletingSlot, deletingGen) = AddBlob(300_000, 1);
                dir.ReleaseRecord(deletingSlot, deletingGen, 1, out bool enqueueDelete, out _, out _);
                Assert.True(enqueueDelete);
                Assert.Equal(4L, dir.ActiveBlobCount);
                Assert.Equal(300_000L, dir.DeletingBytes);
                Assert.Equal(660_000L, dir.AllocatedBytes);
                Assert.Equal(180_000L, dir.LiveBytes);
                Assert.False(dir.ShouldTriggerIdleCompaction());
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void LowestExtentAllocation_PreservesEmergencyFloorWithOutstandingWriterReservations()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_reserve_floor");
            using (var tiles = new SpillTileAllocator(streamMem.CreateOperatorMemoryManager("spill"),
                new SpillMetadataBudget(), maxDiskBytes: 16L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 8))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(8));
                Assert.Equal(8L, tiles.FreeTiles);
                uint[] ids = new uint[1];
                uint[] gens = new uint[1];
                Assert.False(tiles.TryReserveAndAllocateLowestExtentTiles(1, 1, ids, gens, requireContiguous: false));
                Assert.Equal(8L, tiles.FreeTiles);
                Assert.Equal(0L, tiles.InUseTiles);
                Assert.Equal(0, tiles.ActiveEmergencyCollectorTiles);

                tiles.ReleaseReservedTiles(1);
                Assert.True(tiles.TryReserveAndAllocateLowestExtentTiles(1, 1, ids, gens, requireContiguous: false));
                Assert.Equal(8L, tiles.FreeTiles);
                tiles.AbortReservedTile(ids[0], gens[0]);
                tiles.EndCollectorBatchReservation(1);
                tiles.ReleaseReservedTiles(7);
                tiles.VerifyAffinityBucketsForTests();
                Assert.Equal(16L, tiles.FreeTiles);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_LostScatterMove_ChargesCopiesAgainstPerTickBudget()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_lost_copy_budget");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            int destinationWrites = 0;
            int lostMoves = 0;

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 71);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long firstKey = 80_000;
                const int partsPerScatter = 30;
                var payloads = new Dictionary<long, byte[]>();
                for (int i = 0; i < 3; i++)
                {
                    long key = firstKey + i;
                    byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(key, 1, partsPerScatter * SpillLayout.MaxPackedPayloadBytes);
                    payloads.Add(key, data);
                    handle.WriteDirect(key, new SerializableObject(new SpillTestPayload(data), serializer));
                    await store.FlushAllAsync();
                    Assert.True(handle.Table.TryGet(key, out var entry));
                    Assert.Equal(SpillRecordClass.Scatter, entry.RecordClass);
                }

                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Free(i);
                }

                transport.BeforeWriteHook = (offset, _) =>
                {
                    if (offset >= SpillLayout.ExtentSizeBytes)
                    {
                        return;
                    }
                    int count = Interlocked.Increment(ref destinationWrites);
                    if (count == partsPerScatter)
                    {
                        handle.Free(firstKey);
                        Interlocked.Increment(ref lostMoves);
                    }
                };

                try
                {
                    store.IdleDeepClean();
                }
                finally
                {
                    transport.BeforeWriteHook = null;
                }

                Assert.Equal(1, lostMoves);
                Assert.False(handle.ContainsKey(firstKey));
                Assert.Null(store.TerminalFailure);
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                store.TileAllocator.VerifyAffinityBucketsForTests();
                for (int i = 1; i < 3; i++)
                {
                    long key = firstKey + i;
                    Assert.Equal(payloads[key], (await handle.ReadAsync(key, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
            Assert.True(destinationWrites <= 64, $"Expected at most 64 tail destination writes in one idle tick, observed {destinationWrites}.");
        }

        [Fact]
        public async Task IdleDeepClean_PartialTailEvacuation_NewWritesLandBelowSourceExtent()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_cursor_reset");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 83);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long firstTailKey = 10_000;
                const int tailCount = 120;
                var payloads = new Dictionary<long, byte[]>();
                for (int i = 0; i < tailCount; i++)
                {
                    long key = firstTailKey + i;
                    byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(key, 1, 240 * 1024);
                    payloads.Add(key, data);
                    handle.WriteDirect(key, new SerializableObject(new SpillTestPayload(data), serializer));
                }
                await store.FlushAllAsync();

                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Free(i);
                }

                int CountHighTailKeys()
                {
                    int high = 0;
                    foreach (var key in payloads.Keys)
                    {
                        Assert.True(handle.Table.TryGet(key, out var entry));
                        Assert.Equal(SpillLocationKind.LocalTile, entry.LocationKind);
                        if (entry.Location >= SpillLayout.TilesPerExtent)
                        {
                            high++;
                        }
                    }
                    return high;
                }

                int highBefore = CountHighTailKeys();
                Assert.True(highBefore > 64, $"Expected more tail tiles than one idle copy budget, got {highBefore}.");
                Assert.Equal(2 * SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);

                // One tick copies at most 64 tiles, so the tail extent stays allocated.
                store.IdleDeepClean();
                int highAfter = CountHighTailKeys();
                Assert.True(highAfter > 0 && highAfter < highBefore, $"Expected a partial evacuation, got {highBefore} -> {highAfter}.");
                Assert.Equal(2 * SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);

                const long newKey = 20_000;
                byte[] newData = SpillStoreTestHelpers.MakeKeyStampedPayload(newKey, 1, 240 * 1024);
                handle.WriteDirect(newKey, new SerializableObject(new SpillTestPayload(newData), serializer));
                await store.FlushAllAsync();
                Assert.True(handle.Table.TryGet(newKey, out var newEntry));
                Assert.Equal(SpillLocationKind.LocalTile, newEntry.LocationKind);
                Assert.True(newEntry.Location < SpillLayout.TilesPerExtent, $"Expected a write after partial evacuation below the source extent, got tile {newEntry.Location}.");
                payloads.Add(newKey, newData);

                for (int tick = 0; tick < 4 && store.TileAllocator.TotalTiles > SpillLayout.TilesPerExtent; tick++)
                {
                    store.IdleDeepClean();
                }
                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.Null(store.TerminalFailure);
                foreach (var pair in payloads)
                {
                    Assert.Equal(pair.Value, (await handle.ReadAsync(pair.Key, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TailEvacuation_OutstandingWriterReservationsPreventTruncation_DoesNotSelectVictims()
        {
            using var memory = new StreamMemoryManager("spill_idle_reserved_tail_feasibility");
            using (var tiles = new SpillTileAllocator(memory.CreateOperatorMemoryManager("spill"),
                new SpillMetadataBudget(), maxDiskBytes: -1, emergencyReserveTiles: 8))
            {
                int count = SpillLayout.TilesPerExtent + 1;
                var ids = new uint[count];
                var generations = new uint[count];
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(count));
                Assert.True(tiles.TryAllocateTiles(count, fromReservation: true, ids, generations));
                for (int i = 0; i < count; i++)
                {
                    tiles.PublishTile(ids[i], SpillTileKind.Packed, SpillPlacementClass.Committing,
                        liveBytes: 4096, expectedGeneration: generations[i], liveRecordCount: 1);
                }
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    tiles.ReleaseLiveBytes(ids[i], 4096);
                }
                Assert.Equal(1L, tiles.InUseTiles);
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(248));
                var victims = new List<SpillOffloadVictim>();
                try
                {
                    Assert.Equal(0, tiles.TryBeginEvacuateTailExtentTiles(32, out int sourceExtent, victims));
                    Assert.Equal(-1, sourceExtent);
                    Assert.Empty(victims);
                }
                finally
                {
                    foreach (var victim in victims)
                    {
                        tiles.EndCollect(victim.TileIndex, victim.Generation);
                    }
                    tiles.ReleaseReservedTiles(248);
                }
                tiles.VerifyAffinityBucketsForTests();
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(0)]
        [InlineData(1)]
        public async Task IdleDeepClean_CorruptRunHeaderDuringScatterConversion_RejectsRewriteAndCleansUp(int corruptPart)
        {
            using var memory = new StreamMemoryManager("spill_idle_corrupt_run_header");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"), new SpillStoreOptions(),
                spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 9);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long key = 10_000;
                byte[] data = SpillStoreTestHelpers.MakeKeyStampedPayload(key, 1, 700 * 1024);
                handle.WriteDirect(key, new SerializableObject(new SpillTestPayload(data), serializer));
                await store.FlushAllAsync();
                Assert.True(handle.Table.TryGet(key, out var before));
                Assert.Equal(SpillRecordClass.Run, before.RecordClass);
                Assert.Equal((uint)SpillLayout.TilesPerExtent, before.Location);

                for (int i = 0; i < SpillLayout.TilesPerExtent; i += 2)
                {
                    handle.Free(i);
                }

                byte[] header = new byte[4096];
                long offset = SpillLayout.TileOffset(before.Location + (uint)corruptPart);
                Assert.Equal(header.Length, transport.ReadAt(offset, header));
                if (corruptPart == 0)
                {
                    var old = SpillRecordHeader.ReadFrom(header.AsSpan(SpillLayout.TileHeaderSize));
                    new SpillRecordHeader(old.HandleId, old.Incarnation, old.PageId, old.SpillVersion,
                        old.PayloadLength + 1, old.TileCount, old.Flags).WriteTo(header.AsSpan(SpillLayout.TileHeaderSize));
                }
                else
                {
                    var old = SpillPartHeader.ReadFrom(header.AsSpan(SpillLayout.TileHeaderSize));
                    new SpillPartHeader(old.HandleId, old.Incarnation, old.PageId + 1, old.SpillVersion,
                        old.PartPayloadLength, old.PartIndex, old.PartCount).WriteTo(header.AsSpan(SpillLayout.TileHeaderSize));
                }
                Assert.Equal(header.Length, transport.WriteAt(offset, header));

                long inUseBefore = store.TileAllocator.InUseTiles;
                store.IdleDeepClean();

                Assert.IsType<InvalidDataException>(store.TerminalFailure);
                Assert.True(handle.Table.TryGet(key, out var after));
                Assert.Equal(SpillRecordClass.Run, after.RecordClass);
                Assert.Equal(before.Location, after.Location);
                Assert.Equal(inUseBefore, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.ScatterRegistry.ActiveCount);
                Assert.Equal(0, store.TileAllocator.ActiveEmergencyCollectorTiles);
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                store.TileAllocator.VerifyAffinityBucketsForTests();
                store.ResetAfterRecovery();
                Assert.Null(store.TerminalFailure);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        private static List<SpillOffloadVictim> SelectColdSoftOffloadVictims(
            SpillTileAllocator allocator,
            SpillPlacementClass placementClass,
            int maxTiles)
        {
            var output = new List<SpillOffloadVictim>();
            bool anyMarked = false;
            for (int pass = 0; pass < 2; pass++)
            {
                if (pass > 0 && !anyMarked)
                {
                    break;
                }
                anyMarked = false;
                long cursor = 0;
                long observed = allocator.TotalTiles;
                long remaining = observed;
                while (remaining > 0 && output.Count < maxTiles)
                {
                    allocator.TrySelectOffloadVictimsSlice(
                        placementClass,
                        emergency: false,
                        secondChancePass: pass,
                        maxTiles,
                        maxLiveBytesBudget: -1,
                        maxSingleVictimLiveBytes: -1,
                        maxExtentsToScan: 16,
                        ref cursor,
                        ref remaining,
                        ref observed,
                        output,
                        out _,
                        out bool marked);
                    if (marked)
                    {
                        anyMarked = true;
                    }
                }
            }
            return output;
        }

        private static void ReleaseSoftOffloadVictims(SpillTileAllocator allocator, List<SpillOffloadVictim> victims)
        {
            for (int i = 0; i < victims.Count; i++)
            {
                var v = victims[i];
                if (v.Kind == SpillTileKind.Packed)
                {
                    allocator.EndCollect(v.TileIndex, v.Generation);
                }
                else
                {
                    allocator.UnpinTile(v.TileIndex, v.Generation);
                }
            }
        }

        [Fact]
        public async Task IdleDeepClean_RunTailEvacuation_PreservesHotAndColdClockRecency()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_run_clock_preservation");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 91);
                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long hotRunKey = 10_000;
                const long coldRunKey = 10_001;
                byte[] hotData = SpillStoreTestHelpers.MakeKeyStampedPayload(hotRunKey, 1, 700 * 1024);
                byte[] coldData = SpillStoreTestHelpers.MakeKeyStampedPayload(coldRunKey, 1, 700 * 1024);
                handle.Write(hotRunKey, 1, new SerializableObject(new SpillTestPayload(hotData), serializer));
                handle.Write(coldRunKey, 1, new SerializableObject(new SpillTestPayload(coldData), serializer));
                await store.FlushAllAsync();

                Assert.True(handle.Table.TryGet(hotRunKey, out var hotBefore));
                Assert.True(handle.Table.TryGet(coldRunKey, out var coldBefore));
                Assert.Equal(SpillRecordClass.Run, hotBefore.RecordClass);
                Assert.Equal(SpillRecordClass.Run, coldBefore.RecordClass);
                Assert.True(hotBefore.Location >= SpillLayout.TilesPerExtent);
                Assert.True(coldBefore.Location >= SpillLayout.TilesPerExtent);

                // Read only the hot Run so its head tile has CLOCK=3 while the cold Run remains CLOCK=0.
                Assert.Equal(hotData, (await handle.ReadAsync(hotRunKey, serializer)).Data);

                for (int i = 0; i < SpillLayout.TilesPerExtent; i++)
                {
                    handle.Free(i);
                }

                store.IdleDeepClean();

                Assert.Null(store.TerminalFailure);
                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.True(handle.Table.TryGet(hotRunKey, out var hotAfter));
                Assert.True(handle.Table.TryGet(coldRunKey, out var coldAfter));
                Assert.Equal(SpillRecordClass.Run, hotAfter.RecordClass);
                Assert.Equal(SpillRecordClass.Run, coldAfter.RecordClass);
                Assert.True(hotAfter.Location < SpillLayout.TilesPerExtent);
                Assert.True(coldAfter.Location < SpillLayout.TilesPerExtent);

                var victims = SelectColdSoftOffloadVictims(store.TileAllocator, SpillPlacementClass.EphemeralTree, maxTiles: 16);
                try
                {
                    Assert.Contains(victims, v => v.TileIndex == coldAfter.Location);
                    Assert.DoesNotContain(victims, v => v.TileIndex == hotAfter.Location);
                }
                finally
                {
                    ReleaseSoftOffloadVictims(store.TileAllocator, victims);
                }

                Assert.Equal(hotData, (await handle.ReadAsync(hotRunKey, serializer)).Data);
                Assert.Equal(coldData, (await handle.ReadAsync(coldRunKey, serializer)).Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_ScatterTailEvacuation_PreservesRetainedColdAndRelocatedHotClockRecency()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_scatter_clock_preservation");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            using var provider = new MemoryFileProvider();

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                byte[] filler = SpillStoreTestHelpers.MakePattern(240 * 1024, seed: 97);
                for (int i = 0; i < 240; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(filler), serializer));
                }
                await store.FlushAllAsync();

                const long coldSpanningKey = 20_000;
                const long hotTailKey = 20_001;
                byte[] coldData = SpillStoreTestHelpers.MakeKeyStampedPayload(coldSpanningKey, 1, 24 * SpillLayout.MaxPackedPayloadBytes);
                byte[] hotData = SpillStoreTestHelpers.MakeKeyStampedPayload(hotTailKey, 1, 8 * SpillLayout.MaxPackedPayloadBytes);
                handle.Write(coldSpanningKey, 1, new SerializableObject(new SpillTestPayload(coldData), serializer));
                handle.Write(hotTailKey, 1, new SerializableObject(new SpillTestPayload(hotData), serializer));
                await store.FlushAllAsync();

                Assert.True(handle.Table.TryGet(coldSpanningKey, out var coldBefore));
                Assert.True(handle.Table.TryGet(hotTailKey, out var hotBefore));
                Assert.Equal(SpillRecordClass.Scatter, coldBefore.RecordClass);
                Assert.Equal(SpillRecordClass.Scatter, hotBefore.RecordClass);

                uint coldHeadBefore;
                uint hotHeadBefore;
                Assert.True(store.ScatterRegistry.TryPin(coldBefore.Location, coldBefore.Offset, out var coldPinBefore));
                try
                {
                    coldHeadBefore = coldPinBefore.Tiles[0];
                    Assert.True(coldHeadBefore < SpillLayout.TilesPerExtent);
                    int highCount = 0;
                    for (int p = 0; p < coldPinBefore.Tiles.Length; p++)
                    {
                        if (coldPinBefore.Tiles[p] >= SpillLayout.TilesPerExtent) highCount++;
                    }
                    Assert.True(highCount > 0);
                }
                finally
                {
                    coldPinBefore.Dispose();
                }

                Assert.True(store.ScatterRegistry.TryPin(hotBefore.Location, hotBefore.Offset, out var hotPinBefore));
                try
                {
                    hotHeadBefore = hotPinBefore.Tiles[0];
                    Assert.True(hotHeadBefore >= SpillLayout.TilesPerExtent);
                }
                finally
                {
                    hotPinBefore.Dispose();
                }

                // Read only the tail Scatter so its head tile has CLOCK=3 while the spanning Scatter head stays CLOCK=0.
                Assert.Equal(hotData, (await handle.ReadAsync(hotTailKey, serializer)).Data);

                for (int i = 0; i < 240; i++)
                {
                    handle.Free(i);
                }

                store.IdleDeepClean();

                Assert.Null(store.TerminalFailure);
                Assert.Equal(SpillLayout.TilesPerExtent, store.TileAllocator.TotalTiles);
                Assert.True(handle.Table.TryGet(coldSpanningKey, out var coldAfter));
                Assert.True(handle.Table.TryGet(hotTailKey, out var hotAfter));

                uint coldHeadAfter;
                uint hotHeadAfter;
                Assert.True(store.ScatterRegistry.TryPin(coldAfter.Location, coldAfter.Offset, out var coldPinAfter));
                try
                {
                    coldHeadAfter = coldPinAfter.Tiles[0];
                    Assert.Equal(coldHeadBefore, coldHeadAfter);
                }
                finally
                {
                    coldPinAfter.Dispose();
                }

                Assert.True(store.ScatterRegistry.TryPin(hotAfter.Location, hotAfter.Offset, out var hotPinAfter));
                try
                {
                    hotHeadAfter = hotPinAfter.Tiles[0];
                    Assert.True(hotHeadAfter < SpillLayout.TilesPerExtent);
                    Assert.NotEqual(hotHeadBefore, hotHeadAfter);
                }
                finally
                {
                    hotPinAfter.Dispose();
                }

                var victims = SelectColdSoftOffloadVictims(store.TileAllocator, SpillPlacementClass.EphemeralTree, maxTiles: 16);
                try
                {
                    Assert.Contains(victims, v => v.TileIndex == coldHeadAfter);
                    Assert.DoesNotContain(victims, v => v.TileIndex == hotHeadAfter);
                }
                finally
                {
                    ReleaseSoftOffloadVictims(store.TileAllocator, victims);
                }

                Assert.Equal(coldData, (await handle.ReadAsync(coldSpanningKey, serializer)).Data);
                Assert.Equal(hotData, (await handle.ReadAsync(hotTailKey, serializer)).Data);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        private sealed class FailingFirstDeleteProvider : MemoryFileProvider
        {
            private readonly ManualResetEventSlim _firstDeleteEntered;
            private readonly ManualResetEventSlim _releaseFirstDelete;
            private int _deleteCalls;

            public FailingFirstDeleteProvider(ManualResetEventSlim firstDeleteEntered, ManualResetEventSlim releaseFirstDelete)
            {
                _firstDeleteEntered = firstDeleteEntered;
                _releaseFirstDelete = releaseFirstDelete;
            }

            public override Task DeleteDataFileAsync(ulong fileId, CancellationToken cancellationToken = default)
            {
                if (Interlocked.Increment(ref _deleteCalls) == 1)
                {
                    _firstDeleteEntered.Set();
                    _releaseFirstDelete.Wait(TimeSpan.FromSeconds(10));
                    return Task.FromException(new IOException("Transient delete failure."));
                }
                return base.DeleteDataFileAsync(fileId, cancellationToken);
            }
        }

        [Fact]
        public async Task IdleDeepClean_CappedRemoteHeadroomWithPendingDelete_RetainsIdleRequestAndCompactsAfterDelete()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_capped_delete_deferral");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var firstDeleteEntered = new ManualResetEventSlim(false);
            using var releaseFirstDelete = new ManualResetEventSlim(false);
            using var provider = new FailingFirstDeleteProvider(firstDeleteEntered, releaseFirstDelete);

            using (var store = new SpillStore(alloc, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 256 * 1024,
                MaxRemoteBytes = 480 * 1024,
                DisableProactiveRemoteOffloadForTests = true
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                await store.InitializeRemoteAsync();
                var remote = store.RemoteTier!;

                var surviving = new Dictionary<long, byte[]>();
                long keyId = 1;
                var blobFirstKeys = new long[3];
                for (int b = 0; b < 3; b++)
                {
                    blobFirstKeys[b] = keyId;
                    for (int r = 0; r < 4; r++)
                    {
                        byte[] payload = SpillStoreTestHelpers.MakeKeyStampedPayload(keyId, 1, 39 * 1024);
                        handle.Write(keyId, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                        if (b > 0 && r == 0)
                        {
                            surviving[keyId] = payload;
                        }
                        keyId++;
                    }
                    await store.FlushAllAsync();
                    Assert.Equal(RemoteWorkPassOutcome.Progressed,
                        await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
                }

                Assert.Equal(3L, remote.Directory.ActiveBlobCount);
                Assert.True(remote.Directory.GetRemainingCompactionHeadroomBytes() < 39 * 1024);

                // Make blob 0 fully dead so it enters the delete queue while blobs 1 and 2 become sparse.
                for (long k = blobFirstKeys[0]; k < blobFirstKeys[0] + 4; k++)
                {
                    handle.Free(k);
                }
                for (int b = 1; b < 3; b++)
                {
                    for (long k = blobFirstKeys[b] + 1; k < blobFirstKeys[b] + 4; k++)
                    {
                        handle.Free(k);
                    }
                }

                // Wait for the worker to pause on blob 0's first delete attempt.
                try
                {
                    Assert.True(firstDeleteEntered.Wait(TimeSpan.FromSeconds(5)));
                    Assert.False(remote.Directory.ShouldTriggerProactiveCompaction());
                    Assert.True(remote.Directory.ShouldTriggerIdleCompaction());

                    using var afterNoWorkWait = new ManualResetEventSlim(false);
                    int captured = 0;
                    int pendingAfterNoWork = 0;
                    remote.OnBeforeWorkerWaitForTests = sleepMs =>
                    {
                        if (sleepMs > 0 && Interlocked.Exchange(ref captured, 1) == 0)
                        {
                            Volatile.Write(ref pendingAfterNoWork, remote.HasPendingIdleCompactionForTests ? 1 : 0);
                            afterNoWorkWait.Set();
                        }
                    };

                    try
                    {
                        // Send idle compaction while headroom is blocked by blob 0's pending delete, then release the transient delete failure.
                        store.IdleDeepClean();
                        releaseFirstDelete.Set();

                        Assert.True(afterNoWorkWait.Wait(TimeSpan.FromSeconds(5)));
                        Assert.Equal(1, Volatile.Read(ref pendingAfterNoWork));
                    }
                    finally
                    {
                        remote.OnBeforeWorkerWaitForTests = null;
                    }
                }
                finally
                {
                    releaseFirstDelete.Set();
                }

                // Once blob 0's delete retry frees headroom, the preserved idle request must compact blobs 1 and 2 automatically.
                await WaitUntilAsync(
                    () => remote.CompactionBlobsTotal == 1 && remote.Directory.ActiveBlobCount == 1 && remote.Directory.DeletingBytes == 0,
                    TimeSpan.FromSeconds(10));

                foreach (var pair in surviving)
                {
                    Assert.Equal(pair.Value, (await handle.ReadAsync(pair.Key, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }
    }
}
