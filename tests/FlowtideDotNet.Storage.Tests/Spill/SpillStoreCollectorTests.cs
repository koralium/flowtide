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

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [Collection("SpillStoreConcurrencyRace")]
    public sealed class SpillStoreCollectorTests
    {
        [Fact]
        public async Task EmergencyCollectorCursor_AfterSuccessfulCollectionAndChurn_WrapsWithoutFaulting()
        {
            using var memory = new StreamMemoryManager("spill_collector_cursor_wrap");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions { MaxLocalDiskBytes = 41L * SpillLayout.TileSizeBytes, BufferBytes = 2L * SpillLayout.ChunkSizeBytes }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var small = new SerializableObject(new SpillTestPayload(new byte[1024]), serializer);
                var halfTile = new SerializableObject(new SpillTestPayload(new byte[100 * 1024]), serializer);
                for (int i = 0; i < 33; i++)
                {
                    handle.Write(i * 2, 1, halfTile);
                    handle.Write(i * 2 + 1, 1, halfTile);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int i = 0; i < 32; i++) handle.Free(i * 2 + 1);

                // Pressure flush performs a 32-victim collection and leaves its rolling cursor at tile 32.
                handle.Write(1000, 1, small);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(store.CollectedTilesTotal >= 32);
                handle.Write(1001, 1, small);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                for (int i = 0; i < 32; i++) handle.Free(i * 2);
                Assert.Equal(3, store.TileAllocator.LivePackedTiles);

                // Keep the remaining normal disk capacity live in an exclusive Scatter record.
                var scatter = new SerializableObject(new SpillTestPayload(new byte[30 * SpillLayout.MaxPackedPayloadBytes]), serializer);
                handle.Write(5000, 1, scatter);
                Assert.Equal(33, store.TileAllocator.InUseTiles);

                // The two low-index 1 KiB records can combine, while tile 32's two 100 KiB records need one tile on their own.
                handle.Write(1002, 1, small);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                using var owned = await handle.ReadOwnedAsync(1002, 1);
                Assert.Equal(1024, owned.Length);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void EmergencyCollectorCursor_ReportsCandidatesSkippedBeforeCursor()
        {
            using var memory = new StreamMemoryManager("spill_collector_cursor_skipped");
            var budget = new SpillMetadataBudget();
            using (var tiles = new SpillTileAllocator(memory.CreateOperatorMemoryManager("spill"), budget,
                maxDiskBytes: 64L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(33));
                var ids = new uint[33];
                var generations = new uint[33];
                Assert.True(tiles.TryAllocateTiles(33, true, ids, generations));
                for (int i = 0; i < ids.Length; i++)
                {
                    tiles.PublishTile(ids[i], SpillTileKind.Packed, SpillPlacementClass.Committing, 1024, generations[i], 1);
                }

                var selected = new List<(uint TileIndex, uint Generation, int LiveBytes, SpillPlacementClass PlacementClass)>();
                Assert.Equal(32, tiles.TryBeginCollectFragmentedPackedTiles(2048, 32, selected,
                    out bool moreInitially, advanceCursorOnOverflow: true));
                Assert.True(moreInitially);
                foreach (var victim in selected) tiles.EndCollect(victim.TileIndex, victim.Generation);

                // Retain two candidates before the cursor and one at its current position after ordinary frees.
                for (int i = 2; i < 32; i++) tiles.ReleaseLiveBytes(ids[i], 1024, 1);
                Assert.Equal(3, tiles.LivePackedTiles);

                int selectedCount = tiles.TryBeginCollectFragmentedPackedTiles(2048, 32, selected,
                    out bool moreAfterChurn, advanceCursorOnOverflow: true);
                foreach (var victim in selected) tiles.EndCollect(victim.TileIndex, victim.Generation);

                Assert.True(moreAfterChurn || selectedCount == 3,
                    $"Only {selectedCount} of 3 eligible tiles were visited but hadMoreCandidates was false.");
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
            Assert.Equal(0L, budget.TotalBytes);
        }

        [Fact]
        public async Task EmergencyCollectorCursor_PartialTailWrapsToEarlierCompactableTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_cursor_partial_tail");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 46 tiles total: 38 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 46L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var rec100k = new byte[100 * 1024];
                var rec75k = new byte[75 * 1024];
                var rec240k = new byte[240 * 1024];

                for (int i = 0; i < 12; i++)
                {
                    handle.Write(1000 + i, 1, new SerializableObject(new SpillTestPayload(rec75k), serializer));
                }
                await store.FlushAllAsync();
                for (int i = 2; i < 12; i += 3)
                {
                    handle.Free(1000 + i);
                }
                for (int i = 0; i < 68; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(rec100k), serializer));
                }
                await store.FlushAllAsync();
                Assert.Equal(38L, store.TileAllocator.InUseTiles);

                // First pressure flush compacts tiles 0..3 into 3 tiles and advances cursor to tile 32.
                handle.Write(2000, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);

                // Keep 9 sparse 100 KiB tiles at index < 32 and 1 sparse 100 KiB tile at index >= 32,
                // then fill the remaining 28 normal tiles with 240 KiB indivisible records.
                var keysByTile = new Dictionary<uint, List<long>>();
                for (int i = 0; i < 68; i++)
                {
                    if (handle.Table.TryGet(i, out var e))
                    {
                        if (!keysByTile.TryGetValue(e.Location, out var list))
                        {
                            list = new List<long>();
                            keysByTile[e.Location] = list;
                        }
                        list.Add(i);
                    }
                }
                for (int i = 0; i < 12; i++) handle.Free(1000 + i);
                handle.Free(2000);

                uint highTile = uint.MaxValue;
                var lowTiles = new List<uint>();
                foreach (var tid in keysByTile.Keys.OrderBy(t => t))
                {
                    if (tid >= 32 && highTile == uint.MaxValue)
                    {
                        highTile = tid;
                    }
                    else if (tid < 32 && lowTiles.Count < 9)
                    {
                        lowTiles.Add(tid);
                    }
                }
                Assert.NotEqual(uint.MaxValue, highTile);
                Assert.Equal(9, lowTiles.Count);

                var keptTiles = new HashSet<uint>(lowTiles) { highTile };
                foreach (var kvp in keysByTile)
                {
                    if (keptTiles.Contains(kvp.Key))
                    {
                        for (int k = 1; k < kvp.Value.Count; k++)
                        {
                            handle.Free(kvp.Value[k]);
                        }
                    }
                    else
                    {
                        foreach (var key in kvp.Value)
                        {
                            handle.Free(key);
                        }
                    }
                }

                for (int i = 0; i < 28; i++)
                {
                    handle.Write(3000 + i, 1, new SerializableObject(new SpillTestPayload(rec240k), serializer));
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(38L, store.TileAllocator.InUseTiles);

                // Cursor starts at 32 and sees only 1 sparse tile in the tail, so it must wrap to reach the 9 tiles < 32.
                handle.Write(5000, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await handle.ReadAsync(5000, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollectorCursor_PersistentIndivisibleTailEviction_DoesNotStarveCompactableTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_tail_eviction");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 43 tiles total: 35 normal + 8 emergency reserve.
            // 29 tiles of [140k, 10k], 3 compactable tiles of [85k, 85k] (3 -> 2 bins), and 3 indivisible [180k] tiles.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 43L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                long nextKey = 1;
                for (int t = 0; t < 29; t++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 140_000, serializer);
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 10_000, serializer);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int t = 0; t < 3; t++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 85_000, serializer);
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 85_000, serializer);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int t = 0; t < 3; t++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 180_000, serializer);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }

                Assert.Equal(35L, store.TileAllocator.LivePackedTiles);

                SpillStoreTestHelpers.WriteFrame(committing, 10_000, 1024, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024 - SpillLayout.RecordHeaderSize, (await committing.ReadAsync(10_000, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollectorCursor_HalfWindowAdvance_SweepsFullDiskToCompactableTail()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_half_window_sweep");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 166 tiles total: 158 normal + 8 emergency reserve.
            // 140 uncompactable divisible tiles + 16 indivisible [180k] tiles + 2 compactable [81k, 81k] tail tiles.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 166L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                long nextKey = 1;
                for (int t = 0; t < 140; t++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 150_000, serializer);
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 10_000 + t * 8, serializer);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int t = 0; t < 16; t++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 180_000, serializer);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int t = 0; t < 2; t++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 81_000, serializer);
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 81_000, serializer);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }

                Assert.Equal(158L, store.TileAllocator.LivePackedTiles);

                SpillStoreTestHelpers.WriteFrame(committing, 10_000, 1024, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024 - SpillLayout.RecordHeaderSize, (await committing.ReadAsync(10_000, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_ReclaimsTilesOutsideFirstIndivisibleVictimSample()
        {
            using var memory = new StreamMemoryManager("spill_collector_outside_indivisible_sample");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions { MaxLocalDiskBytes = 43L * SpillLayout.TileSizeBytes }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var indivisible = new SerializableObject(new SpillTestPayload(new byte[140 * 1024]), serializer);
                for (int i = 0; i < 32; i++) handle.Write(i, 1, indivisible);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                var smaller = new SerializableObject(new SpillTestPayload(new byte[80 * 1024]), serializer);
                for (int i = 0; i < 9; i++) handle.Write(100 + i, 1, smaller);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                for (int i = 2; i < 9; i += 3) handle.Free(100 + i);
                handle.Write(1000, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));

                // The six remaining 80 KiB records fit in two tiles, freeing the tile this flush requires.
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                using var owned = await handle.ReadOwnedAsync(1000, 1);
                Assert.Equal(1024, owned.Length);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_TwoSparseTilesSeparatedByUncompactableTiles_CompactsWithoutFaulting()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_separated_sparse_tiles");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 72 tiles total: 64 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 72L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var rec100k = new byte[100 * 1024];
                var rec120k = new byte[120 * 1024];

                // Tile 0: 1 x 100 KiB.
                handle.Write(1, 1, new SerializableObject(new SpillTestPayload(rec100k), serializer));
                await store.FlushAllAsync();

                // Tiles 1..31: 31 tiles of 2 x 120 KiB = 240 KiB.
                for (int i = 0; i < 62; i++)
                {
                    handle.Write(100 + i, 1, new SerializableObject(new SpillTestPayload(rec120k), serializer));
                }
                await store.FlushAllAsync();

                // Tile 32: 1 x 100 KiB (pairs with Tile 0 to reclaim 1 tile).
                handle.Write(2, 1, new SerializableObject(new SpillTestPayload(rec100k), serializer));
                await store.FlushAllAsync();

                // Tiles 33..63: 31 tiles of 2 x 120 KiB = 240 KiB.
                for (int i = 0; i < 62; i++)
                {
                    handle.Write(200 + i, 1, new SerializableObject(new SpillTestPayload(rec120k), serializer));
                }
                await store.FlushAllAsync();

                Assert.Equal(64L, store.TileAllocator.InUseTiles);

                handle.Write(999, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await handle.ReadAsync(999, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_IndivisiblePairing_RespectsPlacementClass()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_indivisible_placement_class");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 12 tiles total: 4 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 12L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
            {
                // StagingBuffer Tile 0 (20 KiB) + Tile 3 (150 KiB) pair within StagingBuffer even though
                // two smaller Committing indivisible tiles (140 KiB) sit in between.
                staging.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[20 * 1024]), serializer));
                await store.FlushAllAsync();

                committing.Write(10, 1, new SerializableObject(new SpillTestPayload(new byte[140 * 1024]), serializer));
                committing.Write(11, 1, new SerializableObject(new SpillTestPayload(new byte[140 * 1024]), serializer));
                await store.FlushAllAsync();

                staging.Write(2, 1, new SerializableObject(new SpillTestPayload(new byte[150 * 1024]), serializer));
                await store.FlushAllAsync();

                Assert.Equal(4L, store.TileAllocator.InUseTiles);

                committing.Write(99, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await committing.ReadAsync(99, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_IndivisiblePairAfterGreaterThanHalfCapDivisible_CompactsWithoutFaulting()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_indivisible_after_divisible");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 11 tiles total: 3 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 11L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Tile 0: [100k], Tile 1: [110k, 110k], Tile 2: [160k] -> Tile 0 + Tile 2 compact into 1 tile.
                committing.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[100_000]), serializer));
                await store.FlushAllAsync();

                committing.Write(2, 1, new SerializableObject(new SpillTestPayload(new byte[110_000]), serializer));
                committing.Write(3, 1, new SerializableObject(new SpillTestPayload(new byte[110_000]), serializer));
                await store.FlushAllAsync();

                committing.Write(4, 1, new SerializableObject(new SpillTestPayload(new byte[160_000]), serializer));
                await store.FlushAllAsync();

                Assert.Equal(3L, store.TileAllocator.InUseTiles);

                committing.Write(99, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await committing.ReadAsync(99, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_IndivisibleReplacement_DoesNotStarveOtherPlacementClass()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_other_class_progress");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 55 tiles total: 47 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 55L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var ephemeral = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                var rec100k = new byte[100_000];
                var rec163k = new byte[163_000];
                var rec60k = new byte[60_000];
                var rec160k = new byte[160_000];
                var rec29k = new byte[29_000];

                committing.Write(1, 1, new SerializableObject(new SpillTestPayload(rec100k), serializer));
                await store.FlushAllAsync();

                for (int i = 0; i < 16; i++)
                {
                    committing.Write(100 + i * 2, 1, new SerializableObject(new SpillTestPayload(rec163k), serializer));
                    committing.Write(100 + i * 2 + 1, 1, new SerializableObject(new SpillTestPayload(rec60k), serializer));
                    await store.FlushAllAsync();
                }

                for (int i = 0; i < 15; i++)
                {
                    committing.Write(500 + i, 1, new SerializableObject(new SpillTestPayload(rec160k), serializer));
                    await store.FlushAllAsync();
                }

                // Class 1: 15 tiles of 8 x 29k compact cleanly into 14 tiles (1 reclaimable tile).
                for (int t = 0; t < 15; t++)
                {
                    for (int r = 0; r < 8; r++)
                    {
                        ephemeral.Write(1000 + t * 8 + r, 1, new SerializableObject(new SpillTestPayload(rec29k), serializer));
                    }
                    await store.FlushAllAsync();
                }

                Assert.Equal(47L, store.TileAllocator.InUseTiles);

                committing.Write(9999, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await committing.ReadAsync(9999, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_PerClassTailReplacement_DoesNotStarveLaterPlacementClassPair()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_per_class_tail_replace");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 57 tiles total: 49 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 57L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var ephemeral = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                var rec20k = new byte[20_000];
                var rec100k = new byte[100_000];
                var rec163k = new byte[163_000];
                var rec60k = new byte[60_000];
                var rec160k = new byte[160_000];

                ephemeral.Write(1, 1, new SerializableObject(new SpillTestPayload(rec20k), serializer));
                await store.FlushAllAsync();

                committing.Write(1, 1, new SerializableObject(new SpillTestPayload(rec100k), serializer));
                await store.FlushAllAsync();

                for (int i = 0; i < 30; i++)
                {
                    committing.Write(100 + i * 2, 1, new SerializableObject(new SpillTestPayload(rec163k), serializer));
                    committing.Write(100 + i * 2 + 1, 1, new SerializableObject(new SpillTestPayload(rec60k), serializer));
                    await store.FlushAllAsync();
                }

                for (int i = 0; i < 16; i++)
                {
                    committing.Write(500 + i, 1, new SerializableObject(new SpillTestPayload(rec160k), serializer));
                    await store.FlushAllAsync();
                }

                // Class 1's [160k] tile pairs with Class 1's [20k] tile to reclaim 1 tile.
                ephemeral.Write(2, 1, new SerializableObject(new SpillTestPayload(rec160k), serializer));
                await store.FlushAllAsync();

                Assert.Equal(49L, store.TileAllocator.InUseTiles);

                ephemeral.Write(9999, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await ephemeral.ReadAsync(9999, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_TwoSmallAndTwoLargePairableTiles_ReservesTwoTiles()
        {
            using var memory = new StreamMemoryManager("spill_collector_two_small_two_large");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 12L * SpillLayout.TileSizeBytes,
                    BufferBytes = 64L * SpillLayout.ChunkSizeBytes
                }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                for (int i = 0; i < 4; i++)
                {
                    int size = i < 2 ? 80 * 1024 : 150 * 1024;
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(new byte[size]), serializer));
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                Assert.Equal(4, store.TileAllocator.LivePackedTiles);

                // Each large record pairs with one small record, producing two 230 KiB survivor tiles and freeing 2 tiles.
                handle.Write(1000, 1, new SerializableObject(new SpillTestPayload(new byte[400 * 1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                using var owned = await handle.ReadOwnedAsync(1000, 1);
                Assert.Equal(400 * 1024, owned.Length);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_FullerSmallRecordTileFillsEarlierVictimHoles()
        {
            using var memory = new StreamMemoryManager("spill_collector_donor_fills_holes");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 26L * SpillLayout.TileSizeBytes,
                    BufferBytes = 64L * SpillLayout.ChunkSizeBytes
                }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var large = new SerializableObject(new SpillTestPayload(new byte[120 * 1024]), serializer);
                var small = new SerializableObject(new SpillTestPayload(new byte[15 * 1024]), serializer);
                for (int tile = 0; tile < 17; tile++)
                {
                    handle.Write(2 * tile, 1, large);
                    handle.Write(2 * tile + 1, 1, large);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int i = 0; i < 17; i++) handle.Write(100 + i, 1, small);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(18, store.TileAllocator.LivePackedTiles);

                // Every 240 KiB tile has room for one of the donor tile's seventeen 15 KiB records.
                Assert.True(2 * SpillLayout.ComputeRecordFrameBytes(120 * 1024)
                    + SpillLayout.ComputeRecordFrameBytes(15 * 1024) <= SpillTileAllocator.MaxPackedTileUsableBytes);
                handle.Write(1000, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                using var owned = await handle.ReadOwnedAsync(1000, 1);
                Assert.Equal(1024, owned.Length);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_DonorTileOfSmallRecordsFillsSingleRecord240KiBTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_donor_fills_240k");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 26 tiles total: 18 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 26L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var large240k = new SerializableObject(new SpillTestPayload(new byte[240 * 1024]), serializer);
                var small15k = new SerializableObject(new SpillTestPayload(new byte[15 * 1024]), serializer);

                for (int t = 0; t < 17; t++)
                {
                    committing.Write(t, 1, large240k);
                    await store.FlushAllAsync();
                }

                // 1 donor tile of 17 x 15 KiB distributes one record into each 240 KiB tile, freeing 1 tile.
                for (int i = 0; i < 17; i++)
                {
                    committing.Write(100 + i, 1, small15k);
                }
                await store.FlushAllAsync();

                Assert.Equal(18L, store.TileAllocator.InUseTiles);

                committing.Write(999, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await committing.ReadAsync(999, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_DonorSeparatedFromCompatibleSinksByOtherClass_CompactsWithoutFaulting()
        {
            using var memory = new StreamMemoryManager("spill_collector_donor_separated_by_class");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 105L * SpillLayout.TileSizeBytes,
                    BufferBytes = 64L * SpillLayout.ChunkSizeBytes
                }, null,
                transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var sinks = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            using (var decoys = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var sinkRecord = new SerializableObject(new SpillTestPayload(new byte[120 * 1024]), serializer);
                var decoyRecord = new SerializableObject(new SpillTestPayload(new byte[125 * 1024]), serializer);
                var donorRecord = new SerializableObject(new SpillTestPayload(new byte[15 * 1024]), serializer);

                for (int tile = 0; tile < 32; tile++)
                {
                    sinks.Write(tile * 2, 1, sinkRecord);
                    sinks.Write(tile * 2 + 1, 1, sinkRecord);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int tile = 0; tile < 32; tile++)
                {
                    decoys.Write(tile * 2, 1, decoyRecord);
                    decoys.Write(tile * 2 + 1, 1, decoyRecord);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int record = 0; record < 17; record++) sinks.Write(100 + record, 1, donorRecord);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                for (int tile = 32; tile < 64; tile++)
                {
                    decoys.Write(tile * 2, 1, decoyRecord);
                    decoys.Write(tile * 2 + 1, 1, decoyRecord);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                Assert.Equal(97, store.TileAllocator.LivePackedTiles);

                // The seventeen donor records fit into seventeen compatible sink tiles, freeing the donor tile.
                Assert.True(2 * SpillLayout.ComputeRecordFrameBytes(120 * 1024)
                    + SpillLayout.ComputeRecordFrameBytes(15 * 1024) <= SpillTileAllocator.MaxPackedTileUsableBytes);
                sinks.Write(1000, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                using var owned = await sinks.ReadOwnedAsync(1000, 1);
                Assert.Equal(1024, owned.Length);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_MultiRecordGreaterThanHalfCapDivisible_SplitsAcrossTwoIndivisibleTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_split_divisible_gt_half");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 11 tiles total: 3 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 11L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Tile 0: [70k, 70k], Tiles 1 & 2: [180k] each -> packs as [180k + 70k] x 2, freeing 1 tile.
                committing.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[70 * 1024]), serializer));
                committing.Write(2, 1, new SerializableObject(new SpillTestPayload(new byte[70 * 1024]), serializer));
                await store.FlushAllAsync();

                committing.Write(3, 1, new SerializableObject(new SpillTestPayload(new byte[180 * 1024]), serializer));
                await store.FlushAllAsync();
                committing.Write(4, 1, new SerializableObject(new SpillTestPayload(new byte[180 * 1024]), serializer));
                await store.FlushAllAsync();

                Assert.Equal(3L, store.TileAllocator.InUseTiles);

                committing.Write(99, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await committing.ReadAsync(99, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_MultiRecordAtOrBelowHalfCapDivisible_SplitsAcrossTwoIndivisibleTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_split_divisible_le_half");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 11 tiles total: 3 normal + 8 emergency reserve.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 11L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Tile 0: [60k, 60k], Tiles 1 & 2: [140k] each -> packs as [140k + 60k] x 2, freeing 1 tile.
                committing.Write(1, 1, new SerializableObject(new SpillTestPayload(new byte[60 * 1024]), serializer));
                committing.Write(2, 1, new SerializableObject(new SpillTestPayload(new byte[60 * 1024]), serializer));
                await store.FlushAllAsync();

                committing.Write(3, 1, new SerializableObject(new SpillTestPayload(new byte[140 * 1024]), serializer));
                await store.FlushAllAsync();
                committing.Write(4, 1, new SerializableObject(new SpillTestPayload(new byte[140 * 1024]), serializer));
                await store.FlushAllAsync();

                Assert.Equal(3L, store.TileAllocator.InUseTiles);

                committing.Write(99, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await committing.ReadAsync(99, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_FfdSplitsVictimsAcrossReserve_OrdersBinsToAvoidExhaustion()
        {
            using var memory = new StreamMemoryManager("spill_collector_ffd_bin_ordering");
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"), new SpillStoreOptions
            {
                MaxLocalDiskBytes = (24 + 8L) * SpillLayout.TileSizeBytes,
                BufferBytes = 64L * SpillLayout.ChunkSizeBytes
            }, null, transportOverride: new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                for (int tile = 0; tile < 24; tile++)
                {
                    SpillStoreTestHelpers.WriteFrame(handle, tile * 2, 110_000 - tile * 8, serializer);
                    SpillStoreTestHelpers.WriteFrame(handle, tile * 2 + 1, 30_000 + tile * 8, serializer);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                Assert.Equal(24, store.TileAllocator.LivePackedTiles);

                // FFD's first eight bins pair large records from victims 0..15 with small records from 23..16;
                // greedy victim-completing bin ordering empties victims before exhausting the 8-tile reserve.
                SpillStoreTestHelpers.WriteFrame(handle, 1000, 1024, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Null(store.TerminalFailure);
                using var owned = await handle.ReadOwnedAsync(1000, 1);
                Assert.Equal(1024 - SpillLayout.RecordHeaderSize, owned.Length);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_FfdPhase3_CompletesVictimsBeforeExhaustingEmergencyReserve()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_ffd_reserve_cap");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 26 tiles total: 18 normal + 8 emergency reserve.
            // 18 victims each hold [120 KiB, 20 KiB] = 140 KiB (~9.85 tiles live total; 7 full tiles reclaimable).
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 26L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var large120k = new SerializableObject(new SpillTestPayload(new byte[120 * 1024]), serializer);
                var small20k = new SerializableObject(new SpillTestPayload(new byte[20 * 1024]), serializer);

                for (int t = 0; t < 18; t++)
                {
                    committing.Write(t * 2, 1, large120k);
                    committing.Write(t * 2 + 1, 1, small20k);
                    await store.FlushAllAsync();
                }

                Assert.Equal(18L, store.TileAllocator.InUseTiles);

                committing.Write(999, 1, new SerializableObject(new SpillTestPayload(new byte[1024]), serializer));
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024, (await committing.ReadAsync(999, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_DropVictim_DropsDenseMultiBinTilesBeforeSparseHighAverageTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_drop_victim_multi_bin");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 21 tiles total: 13 normal + 8 emergency reserve.
            // V0 & V1 ([125k] each) compact cleanly into 1 bin; V2..V12 are dense 11-record tiles spanning >8 bins.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 21L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                long nextKey = 1;
                SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 125_000, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 125_000, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                for (int v = 0; v < 11; v++)
                {
                    for (int k = 0; k < 11; k++)
                    {
                        SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 22_000 - k * 100 - v, serializer);
                    }
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }

                Assert.Equal(13L, store.TileAllocator.LivePackedTiles);

                SpillStoreTestHelpers.WriteFrame(committing, 10_000, 1024, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024 - SpillLayout.RecordHeaderSize, (await committing.ReadAsync(10_000, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyCollection_DropVictim_DropsDenseTilesBeforeSparseSmallRecordDonor()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_drop_victim_dense_first");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 19 tiles total: 11 normal + 8 emergency reserve.
            // 9 dense 9-record tiles (~238 KiB) + 2 sparse 10-record donor tiles (~122 KiB) that compact 2 -> 1.
            var opts = new SpillStoreOptions
            {
                MaxLocalDiskBytes = 19L * SpillLayout.TileSizeBytes,
                BufferBytes = SpillLayout.ChunkSizeBytes * 2
            };

            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                long nextKey = 1;
                for (int v = 0; v < 9; v++)
                {
                    for (int k = 0; k < 9; k++)
                    {
                        SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 26_600 - k * 20 - v, serializer);
                    }
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }
                for (int k = 0; k < 10; k++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 12_200, serializer);
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                for (int k = 0; k < 10; k++)
                {
                    SpillStoreTestHelpers.WriteFrame(committing, nextKey++, 12_110, serializer);
                }
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Equal(11L, store.TileAllocator.LivePackedTiles);

                SpillStoreTestHelpers.WriteFrame(committing, 10_000, 1024, serializer);
                await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

                Assert.Null(store.TerminalFailure);
                Assert.Equal(1024 - SpillLayout.RecordHeaderSize, (await committing.ReadAsync(10_000, serializer)).Data.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ZeroGainCollectorPass_DoesNotWriteOrIncrementCollectedTilesTotal()
        {
            using var memory = new StreamMemoryManager("spill_collector_zero_gain_telemetry");
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            using (var store = new SpillStore(memory.CreateOperatorMemoryManager("spill"),
                new SpillStoreOptions { BufferBytes = 2L * SpillLayout.ChunkSizeBytes }, null,
                transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var serializer = new SpillTestPayloadSerializer();
                var payload = new SerializableObject(new SpillTestPayload(new byte[100 * 1024]), serializer);
                for (int i = 0; i < 4; i++)
                {
                    handle.Write(i * 2, 1, payload);
                    handle.Write(i * 2 + 1, 1, payload);
                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
                }

                long writesBefore = transport.WriteCalls;
                int reclaimed = store.RunCollectorPass(
                    maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1,
                    maxCandidates: 32);

                Assert.Equal(0, reclaimed);
                Assert.Equal(writesBefore, transport.WriteCalls);
                Assert.Equal(0L, store.CollectedTilesTotal);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }
    }
}
