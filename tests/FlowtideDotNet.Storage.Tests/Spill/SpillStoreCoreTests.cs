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
using System.Diagnostics;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillStoreCoreTests
    {
        [Theory]
        [InlineData(0, (byte)SpillRecordClass.Packed, 1)]
        [InlineData(1, (byte)SpillRecordClass.Packed, 1)]
        [InlineData(240 * 1024, (byte)SpillRecordClass.Packed, 1)]
        [InlineData(SpillLayout.MaxPackedPayloadBytes, (byte)SpillRecordClass.Packed, 1)]
        [InlineData(SpillLayout.MaxPackedPayloadBytes + 1, (byte)SpillRecordClass.Run, 2)]
        [InlineData(SpillLayout.MaxRunPayloadBytes, (byte)SpillRecordClass.Run, 4)]
        [InlineData(SpillLayout.MaxRunPayloadBytes + 1, (byte)SpillRecordClass.Scatter, 5)]
        [InlineData((int)SpillStoreOptions.DefaultMaxRecordBytes, (byte)SpillRecordClass.Scatter, 1025)]
        public void ClassifyRecord_AndComputeTileCount_ExactAtAllBoundaries(int payloadBytes, byte expectedClassByte, int expectedTiles)
        {
            Assert.Equal((SpillRecordClass)expectedClassByte, SpillLayout.ClassifyRecord(payloadBytes));
            Assert.Equal(expectedTiles, SpillLayout.ComputeTileCount(payloadBytes));
        }

        [Fact]
        public void ClassifyRecord_AboveMaxRecordBytes_ThrowsSpillCapacityException()
        {
            var ex = Assert.Throws<SpillCapacityException>(() =>
                SpillLayout.ClassifyRecord(1025, maxRecordBytes: 1024, pageKey: 77));
            Assert.Equal("MaxRecordBytes", ex.BudgetName);
            Assert.Equal(1025, ex.RequestedBytes);
            Assert.Equal(1024, ex.LimitBytes);
            Assert.Equal(77L, ex.PageKey);
        }

        [Fact]
        public void TileRecordAndPartHeaders_RoundTripExactly()
        {
            Span<byte> buf = stackalloc byte[64];
            buf.Fill(0xCC);

            var tileHdr = new SpillTileHeader(SpillTileKind.Packed, SpillPlacementClass.StagingBuffer, recordCount: 1, usedBytes: 240 * 1024 + 40);
            tileHdr.WriteTo(buf);
            var readTile = SpillTileHeader.ReadFrom(buf);
            Assert.Equal(SpillTileKind.Packed, readTile.Kind);
            Assert.Equal((byte)SpillPlacementClass.StagingBuffer, readTile.PlacementClass);
            Assert.Equal((ushort)1, readTile.RecordCount);
            Assert.Equal(240 * 1024 + 40, readTile.UsedBytes);

            ushort flags = SpillRecordHeader.PackFlags(SpillRecordClass.Run, SpillPlacementClass.Committing);
            var recHdr = new SpillRecordHeader(handleId: 5, incarnation: 9, pageId: 123456789L, spillVersion: 42L, payloadLength: 300_000, tileCount: 2, flags: flags);
            recHdr.WriteTo(buf.Slice(SpillLayout.TileHeaderSize));
            var readRec = SpillRecordHeader.ReadFrom(buf.Slice(SpillLayout.TileHeaderSize));
            Assert.Equal(5, readRec.HandleId);
            Assert.Equal(9, readRec.Incarnation);
            Assert.Equal(123456789L, readRec.PageId);
            Assert.Equal(42L, readRec.SpillVersion);
            Assert.Equal(300_000, readRec.PayloadLength);
            Assert.Equal((ushort)2, readRec.TileCount);
            Assert.Equal(SpillRecordClass.Run, readRec.RecordClass);
            Assert.Equal(SpillPlacementClass.Committing, readRec.PlacementClass);

            var partHdr = new SpillPartHeader(handleId: 5, incarnation: 9, pageId: 123456789L, spillVersion: 42L, partPayloadLength: 37_896, partIndex: 1, partCount: 2);
            partHdr.WriteTo(buf.Slice(SpillLayout.TileHeaderSize));
            var readPart = SpillPartHeader.ReadFrom(buf.Slice(SpillLayout.TileHeaderSize));
            Assert.Equal(5, readPart.HandleId);
            Assert.Equal(9, readPart.Incarnation);
            Assert.Equal(123456789L, readPart.PageId);
            Assert.Equal(42L, readPart.SpillVersion);
            Assert.Equal(37_896, readPart.PartPayloadLength);
            Assert.Equal((ushort)1, readPart.PartIndex);
            Assert.Equal((ushort)2, readPart.PartCount);
        }

        [Fact]
        public void TileAllocator_PinnedTileCollectedBecomesRetiredPendingUnpin_AndCollectorPinProtectsUntilEndCollect()
        {
            using var streamMem = new StreamMemoryManager("spill_tile_pins");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: -1))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(4));
                Span<uint> allocated = stackalloc uint[4];
                Span<uint> generations = stackalloc uint[4];
                Assert.True(tiles.TryAllocateTiles(4, fromReservation: true, allocated, generations));
                Assert.Equal(0u, allocated[0]);
                Assert.Equal(1u, allocated[1]);
                Assert.Equal(2u, allocated[2]);
                Assert.Equal(3u, allocated[3]);

                uint gen0 = tiles.PublishTile(0, SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 16_384, expectedGeneration: generations[0]);
                Assert.Equal(generations[0], gen0);
                Assert.True(tiles.TryPinTile(0, gen0));
                Assert.Equal(1, tiles.GetMetadataSnapshot(0).PinCount);

                // Collection pins the tile too (PinCount becomes 2) so concurrent ReleaseLiveBytes cannot free it under the collector.
                Assert.True(tiles.TryBeginCollect(0, out uint collectGen));
                Assert.Equal(gen0, collectGen);
                Assert.Equal(SpillTileState.Collecting, tiles.GetMetadataSnapshot(0).State);
                Assert.Equal(2, tiles.GetMetadataSnapshot(0).PinCount);

                tiles.ReleaseLiveBytes(0, 16_384);
                var snap = tiles.GetMetadataSnapshot(0);
                Assert.Equal(SpillTileState.RetiredPendingUnpin, snap.State);
                Assert.Equal(1, tiles.PinnedPendingReturnTiles);
                Assert.False(tiles.TryPinTile(0, gen0));

                Assert.Throws<InvalidOperationException>(() => tiles.UnpinTile(0, gen0 + 1));

                // Reader unpins -> still held by collector pin until EndCollect!
                tiles.UnpinTile(0, gen0);
                Assert.Equal(SpillTileState.RetiredPendingUnpin, tiles.GetMetadataSnapshot(0).State);
                Assert.Equal(1, tiles.GetMetadataSnapshot(0).PinCount);

                // Collector ends -> PinCount reaches 0, tile frees and bumps Generation!
                tiles.EndCollect(0, collectGen);
                var freedSnap = tiles.GetMetadataSnapshot(0);
                Assert.Equal(SpillTileState.Free, freedSnap.State);
                Assert.True(freedSnap.Generation > gen0);
                Assert.Equal(0, tiles.PinnedPendingReturnTiles);

                // Duplicate EndCollect is a safe no-op.
                tiles.EndCollect(0, collectGen);

                // State guards throw in Release builds too (e.g. double abort or invalid publish).
                tiles.AbortReservedTile(1, expectedGeneration: generations[1]);
                Assert.Throws<InvalidOperationException>(() => tiles.AbortReservedTile(1));
                Assert.Throws<InvalidOperationException>(() => tiles.PublishTile(1, SpillTileKind.Packed, SpillPlacementClass.Committing, 1024));
                tiles.AbortReservedTile(2, expectedGeneration: generations[2]);
                tiles.AbortReservedTile(3, expectedGeneration: generations[3]);
                Assert.Equal(0, tiles.InUseTiles);
                Assert.Equal(tiles.TotalTiles, tiles.FreeTiles);

                Assert.Equal(1, tiles.GetTrailingFreeExtentCount());
                Assert.True(tiles.TryTruncateTrailingFreeExtents(1, out long newLen));
                Assert.Equal(0L, newLen);
                Assert.Equal(0, tiles.TotalTiles);
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_TruncateAndRegrow_NeverReissuesGenerationForAbaPinOrEndCollect()
        {
            using var streamMem = new StreamMemoryManager("spill_tile_aba");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: -1, emergencyReserveTiles: 0);

            Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(1));
            Span<uint> ids = stackalloc uint[1];
            Assert.True(tiles.TryAllocateTiles(1, fromReservation: true, ids));
            uint tile0 = ids[0];
            uint gen1 = tiles.PublishTile(tile0, SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 1024);
            Assert.True(tiles.TryBeginCollect(tile0, out uint oldCollectorGen));
            Assert.Equal(gen1, oldCollectorGen);

            // Release live bytes and finish collection before truncating.
            tiles.ReleaseLiveBytes(tile0, 1024);
            Assert.False(tiles.TryTruncateTrailingFreeExtents(1, out _)); // Collector pin protects tile until EndCollect!
            tiles.EndCollect(tile0, oldCollectorGen);
            Assert.True(tiles.TryTruncateTrailingFreeExtents(1, out _));
            Assert.Equal(0, tiles.TotalTiles);

            // Regrow extent and publish a new unrelated tile at index 0.
            Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(1));
            Assert.True(tiles.TryAllocateTiles(1, fromReservation: true, ids));
            Assert.Equal(tile0, ids[0]);
            uint gen2 = tiles.PublishTile(tile0, SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 2048);

            Assert.NotEqual(gen1, gen2);
            Assert.False(tiles.TryPinTile(tile0, gen1));

            // Delayed EndCollect from old generation must not end new collection.
            Assert.True(tiles.TryBeginCollect(tile0, out uint newCollectorGen));
            Assert.NotEqual(oldCollectorGen, newCollectorGen);
            tiles.EndCollect(tile0, oldCollectorGen);
            Assert.Equal(SpillTileState.Collecting, tiles.GetMetadataSnapshot(tile0).State);
            Assert.False(tiles.TryBeginCollect(tile0, out _));
            tiles.EndCollect(tile0, newCollectorGen);
        }

        [Fact]
        public void TileAllocator_BoundedEventualFormula_AccountsEmergencyReserveDeficitAndDistinguishesDeclinedFromImpossible()
        {
            using var streamMem = new StreamMemoryManager("spill_tile_bounded");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();

            // Tight-cap allocator where MaxDiskTiles - EmergencyReserveTiles < requested -> Impossible immediately (Invariant #9).
            using (var tight = new SpillTileAllocator(mem, budget, maxDiskBytes: 10L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 8))
            {
                Assert.Equal(SpillTileReservationOutcome.Impossible, tight.TryReserveTiles(4, useEmergencyReserve: false));
                Assert.Equal(0, tight.TotalTiles);
            }
            using (var cap16 = new SpillTileAllocator(mem, budget, maxDiskBytes: 16L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 4))
            {
                Assert.Equal(SpillTileReservationOutcome.Impossible, cap16.TryReserveTiles(13, useEmergencyReserve: false));
                // Returning emergency reservations only restores the floor, never extra normal capacity.
                Assert.Equal(SpillTileReservationOutcome.Reserved, cap16.TryReserveTiles(12));
                Assert.Equal(SpillTileReservationOutcome.Reserved, cap16.TryReserveTiles(4, useEmergencyReserve: true));
                Assert.Equal(SpillTileReservationOutcome.Impossible, cap16.TryReserveTiles(1, unusedReservedReturnHint: 4));
                cap16.ReleaseReservedTiles(4);
                Assert.Equal(SpillTileReservationOutcome.Impossible, cap16.TryReserveTiles(1));
                cap16.ReleaseReservedTiles(12);
            }

            // 16 tiles total (4 MiB), emergency reserve = 4 tiles -> 12 normal tiles available.
            using var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: 16L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 4);

            Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(12));
            Span<uint> ids = stackalloc uint[12];
            Assert.True(tiles.TryAllocateTiles(12, fromReservation: true, ids));
            for (int i = 0; i < 12; i++)
            {
                tiles.PublishTile(ids[i], SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 10_240);
            }

            // Sound FFD gain for 12 x 10 KiB tiles: upper bound 12 KiB -> 21 tiles/bin -> 1 bin -> gain = 11.
            Assert.Equal(SpillTileReservationOutcome.Declined, tiles.TryReserveTiles(4));
            Assert.Equal(SpillTileReservationOutcome.Impossible, tiles.TryReserveTiles(12));

            Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(4, useEmergencyReserve: true));
            tiles.ReleaseReservedTiles(4);

            // Replace with non-collectable Run tiles.
            for (int i = 0; i < 12; i++)
            {
                tiles.ReleaseLiveBytes(ids[i], 10_240);
            }
            Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(12));
            Assert.True(tiles.TryAllocateTiles(12, fromReservation: true, ids));
            for (int i = 0; i < 12; i++)
            {
                tiles.PublishTile(ids[i], SpillTileKind.RunStart, SpillPlacementClass.Committing, liveBytes: SpillLayout.MaxPackedPayloadBytes);
            }
            Assert.Equal(SpillTileReservationOutcome.Impossible, tiles.TryReserveTiles(1));

            // Pin one Run tile and release it -> 1 definite pending return -> 1 is Declined, 2 is Impossible.
            Assert.True(tiles.TryPinLiveTile(ids[0], out uint runGen));
            tiles.ReleaseExclusiveTile(ids[0]);
            Assert.Equal(1, tiles.PinnedPendingReturnTiles);
            Assert.Equal(SpillTileReservationOutcome.Declined, tiles.TryReserveTiles(1));
            Assert.Equal(SpillTileReservationOutcome.Impossible, tiles.TryReserveTiles(2));

            tiles.UnpinTile(ids[0], runGen);
            Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(1));
            tiles.ReleaseReservedTiles(1);
        }

        [Theory]
        [InlineData(150 * 1024, 5)]
        [InlineData(150 * 1024, 16)]
        [InlineData(240 * 1024, 64)]
        public void TileAllocator_LargeIndivisiblePackedRecords_NeverOverestimateReclaimableGain(int payloadBytes, int tileCount)
        {
            using var streamMem = new StreamMemoryManager("spill_tile_ffd_large");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: (long)tileCount * SpillLayout.TileSizeBytes, emergencyReserveTiles: 0);

            Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(tileCount));
            Span<uint> ids = stackalloc uint[tileCount];
            Assert.True(tiles.TryAllocateTiles(tileCount, fromReservation: true, ids));

            int recordFrame = SpillLayout.ComputeRecordFrameBytes(payloadBytes);
            Assert.True(2 * recordFrame > SpillTileAllocator.MaxPackedTileUsableBytes);
            for (int i = 0; i < tileCount; i++)
            {
                // liveRecordCount = 1 explicitly certifies one indivisible record per tile.
                tiles.PublishTile(ids[i], SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: recordFrame, liveRecordCount: 1);
            }

            // Two > HalfCap indivisible records can never share a tile -> reclaimable gain is 0 -> Impossible (never Declined forever!).
            Assert.Equal(SpillTileReservationOutcome.Impossible, tiles.TryReserveTiles(1));
        }

        [Fact]
        public void TileAllocator_ExactSingleRecordPairingAndMultiRecordFragmentedTiles_NeverReturnFalseImpossible()
        {
            using var streamMem = new StreamMemoryManager("spill_tile_no_false_impossible");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();

            // 1. Two indivisible single-record frames summing to EXACTLY MaxPackedTileUsableBytes (4096 + 258040 == 262136):
            //    4 KiB histogram rounding must not cause false Impossible.
            using (var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: 10L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 8))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(2));
                Span<uint> ids = stackalloc uint[2];
                Assert.True(tiles.TryAllocateTiles(2, fromReservation: true, ids));
                int smallFrame = 4096;
                int largeFrame = SpillTileAllocator.MaxPackedTileUsableBytes - smallFrame;
                tiles.PublishTile(ids[0], SpillTileKind.Packed, SpillPlacementClass.Committing, smallFrame, liveRecordCount: 1);
                tiles.PublishTile(ids[1], SpillTileKind.Packed, SpillPlacementClass.Committing, largeFrame, liveRecordCount: 1);
                Assert.Equal(SpillTileReservationOutcome.Declined, tiles.TryReserveTiles(1));
            }

            // 2. Three tiles each containing fifteen independently movable 10 KiB frames (total 45 frames -> 2 destination tiles):
            //    must return Declined (never Impossible) both when liveRecordCount=15 and when unspecified (0),
            //    and return Impossible only when a synchronized collector scan confirms gain=0.
            Span<uint> multiIds = stackalloc uint[3];
            foreach (int recCount in new[] { 15, 0 })
            {
                using var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: 11L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 8);
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(3));
                Assert.True(tiles.TryAllocateTiles(3, fromReservation: true, multiIds));
                for (int i = 0; i < multiIds.Length; i++)
                {
                    tiles.PublishTile(multiIds[i], SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 15 * 10 * 1024, liveRecordCount: recCount);
                }
                Assert.Equal(SpillTileReservationOutcome.Declined, tiles.TryReserveTiles(1));
                Assert.Equal(SpillTileReservationOutcome.Impossible, tiles.TryReserveTiles(1, collectorReclaimableGainHint: 0));
            }

            // 3. FFD counterexamples (F57): optimal 2-tile packings that FFD packs into 3 tiles must return Declined, not Impossible.
            var ffdCases = new (long MaxTiles, int Reserve, int Request, int[] Frames)[]
            {
                (6, 0, 4, new[] { 100_000, 100_000, 75_000, 75_000, 75_000, 75_000 }),
                (6, 0, 4, new[] { 112_344, 112_344, 74_896, 74_896, 74_896, 74_896 }),
                (14, 8, 4, new[] { 157_278, 131_065, 78_639, 52_426, 52_426, 52_426 })
            };
            Span<uint> sixIds = stackalloc uint[6];
            foreach (var c in ffdCases)
            {
                using var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: c.MaxTiles * SpillLayout.TileSizeBytes, emergencyReserveTiles: c.Reserve);
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(c.Frames.Length));
                Assert.True(tiles.TryAllocateTiles(c.Frames.Length, fromReservation: true, sixIds));
                for (int i = 0; i < c.Frames.Length; i++)
                {
                    tiles.PublishTile(sixIds[i], SpillTileKind.Packed, SpillPlacementClass.Committing, c.Frames[i], liveRecordCount: 1);
                }
                Assert.Equal(SpillTileReservationOutcome.Declined, tiles.TryReserveTiles(c.Request));
                Assert.Equal(SpillTileReservationOutcome.Impossible, tiles.TryReserveTiles(c.Request, collectorReclaimableGainHint: 3));
            }

            // 4. Over-reported releasedRecordCount while live bytes remain must degrade to unknown (0), never fabricate single-record Impossible.
            using (var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: 3L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(3));
                Assert.True(tiles.TryAllocateTiles(3, fromReservation: true, multiIds));
                for (int i = 0; i < multiIds.Length; i++)
                {
                    tiles.PublishTile(multiIds[i], SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 160_000, liveRecordCount: 2);
                    tiles.ReleaseLiveBytes(multiIds[i], bytes: 10_000, releasedRecordCount: 5);
                }
                Assert.Equal(SpillTileReservationOutcome.Declined, tiles.TryReserveTiles(1));
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_RefusalOnLargeSingleRecordStore_IsO1ZeroAllocUnderLock()
        {
            const int tileCount = 65_536; // 16 GiB cap
            using var streamMem = new StreamMemoryManager("spill_tile_o1_refusal");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: (long)tileCount * SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(tileCount));
                var ids = new uint[256];
                int published = 0;
                while (published < tileCount)
                {
                    Assert.True(tiles.TryAllocateTiles(ids.Length, fromReservation: true, ids));
                    for (int i = 0; i < ids.Length; i++, published++)
                    {
                        int frame = published == tileCount - 1 ? 120_000 : 140_000;
                        tiles.PublishTile(ids[i], SpillTileKind.Packed, SpillPlacementClass.Committing, frame, liveRecordCount: 1);
                    }
                }

                // Warm up JIT, then verify refusal path allocates 0 managed bytes and completes in O(1).
                Assert.Equal(SpillTileReservationOutcome.Declined, tiles.TryReserveTiles(1));
                long allocBefore = GC.GetAllocatedBytesForCurrentThread();
                long startTs = Stopwatch.GetTimestamp();
                var outcome = tiles.TryReserveTiles(1);
                TimeSpan elapsed = Stopwatch.GetElapsedTime(startTs);
                long allocBytes = GC.GetAllocatedBytesForCurrentThread() - allocBefore;

                Assert.Equal(SpillTileReservationOutcome.Declined, outcome);
                Assert.Equal(0, allocBytes);
                Assert.True(elapsed.TotalMilliseconds < 500, $"Refusal path took {elapsed.TotalMilliseconds:F1} ms.");
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_StaleGenerationCallsAfterTruncation_AreIgnoredWithoutThrowing()
        {
            using var streamMem = new StreamMemoryManager("spill_tile_stale_truncate");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: -1, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(1));
                Span<uint> ids = stackalloc uint[1];
                Span<uint> gens = stackalloc uint[1];
                Assert.True(tiles.TryAllocateTiles(1, fromReservation: true, ids, gens));

                tiles.AbortReservedTile(ids[0], expectedGeneration: gens[0]);
                Assert.True(tiles.TryTruncateTrailingFreeExtents(1, out _));
                Assert.Equal(0, tiles.TotalTiles);

                Assert.Equal(0u, tiles.PublishTile(ids[0], SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 1024, expectedGeneration: gens[0]));
                tiles.AbortReservedTile(ids[0], expectedGeneration: gens[0]);
                tiles.ReleaseExclusiveTile(ids[0], expectedGeneration: gens[0]);
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_MetadataSaturationFallsBackToReclaimableGain_AndMaxDiskLongMaxDoesNotOverflow()
        {
            using var streamMem = new StreamMemoryManager("spill_tile_meta_fallback");
            var mem = streamMem.CreateOperatorMemoryManager("spill");

            // Exact metadata budget for 1 extent (256 * 16 = 4096 B) -> cannot grow extent 2,
            // but fragmented packed tiles in extent 0 are reclaimable -> must return Declined (not throw)!
            var tightBudget = new SpillMetadataBudget(limitBytes: SpillMetadataBudget.PredictAllocatedBytes(SpillLayout.TilesPerExtent * SpillTileAllocator.TileMetadataSizeBytes));
            using (var tiles = new SpillTileAllocator(mem, tightBudget, maxDiskBytes: -1, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(SpillLayout.TilesPerExtent));
                var ids = new uint[SpillLayout.TilesPerExtent];
                Assert.True(tiles.TryAllocateTiles(SpillLayout.TilesPerExtent, fromReservation: true, ids));
                for (int i = 0; i < ids.Length; i++)
                {
                    tiles.PublishTile(ids[i], SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 8192);
                }

                // Reclaimable gain is > 4 -> Declined instead of throwing SpillCapacityException!
                Assert.Equal(SpillTileReservationOutcome.Declined, tiles.TryReserveTiles(4));
            }
            Assert.Equal(0, tightBudget.TotalBytes);

            // MaxDiskBytes = long.MaxValue must not overflow int maxExtents.
            var unboundedBudget = new SpillMetadataBudget();
            using (var huge = new SpillTileAllocator(mem, unboundedBudget, maxDiskBytes: long.MaxValue, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, huge.TryReserveTiles(1));
                huge.ReleaseReservedTiles(1);
            }
            Assert.Equal(0, unboundedBudget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TileAllocator_RequireContiguous_EmergencyFloorOnDirectAlloc_AndTruncationGuard()
        {
            using var streamMem = new StreamMemoryManager("spill_tile_contig");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: 6L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 2))
            {
                // Direct allocation (fromReservation: false) must respect EmergencyReserveTiles unless useEmergencyReserve is true.
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(4));
                tiles.ReleaseReservedTiles(4); // Extent now allocated with 6 free tiles.
                Span<uint> five = stackalloc uint[5];
                Assert.False(tiles.TryAllocateTiles(5, fromReservation: false, five, useEmergencyReserve: false));
                Assert.True(tiles.TryAllocateTiles(5, fromReservation: false, five, useEmergencyReserve: true));
                for (int i = 0; i < 5; i++) tiles.AbortReservedTile(five[i]);
            }

            using (var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: 6L * SpillLayout.TileSizeBytes, emergencyReserveTiles: 0))
            {
                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(6));
                Span<uint> all = stackalloc uint[6];
                Assert.True(tiles.TryAllocateTiles(6, fromReservation: true, all));
                for (int i = 0; i < 6; i++)
                {
                    tiles.PublishTile(all[i], SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 1024);
                }

                tiles.ReleaseLiveBytes(0, 1024);
                tiles.ReleaseLiveBytes(2, 1024);
                tiles.ReleaseLiveBytes(4, 1024);

                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(3));
                Span<uint> runOut = stackalloc uint[3];
                Assert.False(tiles.TryAllocateTiles(3, fromReservation: true, runOut, requireContiguous: true));
                Assert.Equal(3, tiles.ReservedTiles);

                Assert.True(tiles.TryAllocateTiles(3, fromReservation: true, runOut, requireContiguous: false));
                Assert.Equal(0u, runOut[0]);
                Assert.Equal(2u, runOut[1]);
                Assert.Equal(4u, runOut[2]);

                tiles.AbortReservedTile(0);
                tiles.AbortReservedTile(2);
                tiles.AbortReservedTile(4);
                tiles.ReleaseLiveBytes(1, 1024);
                tiles.ReleaseLiveBytes(3, 1024);
                tiles.ReleaseLiveBytes(5, 1024);

                Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(1));
                Assert.False(tiles.TryTruncateTrailingFreeExtents(1, out _));
                Assert.Equal(6, tiles.TotalTiles);

                tiles.ReleaseReservedTiles(1);
                Assert.True(tiles.TryTruncateTrailingFreeExtents(1, out long newLen));
                Assert.Equal(0L, newLen);
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void ScatterRegistry_CoalescesRunsWithoutWrapAround_GuardsGenerations_HandlesThrowingOnFreeTile_AndZeroesMemory()
        {
            using var streamMem = new StreamMemoryManager("spill_scatter");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var scatter = new SpillScatterRegistry(mem, budget))
            {
                uint[] tileIds = { 10, 11, 12, 20, 21, uint.MaxValue, 0 };
                Assert.True(scatter.TryCreate(tileIds, out uint scatterId, out uint gen1));
                Assert.Equal(1, scatter.ActiveCount);
                Assert.Equal(streamMem.GetAllocatedMemory(), budget.LiveBytes);

                // Wrong generation rejected on TryPin.
                Assert.False(scatter.TryPin(scatterId, gen1 + 1, out _));

                Assert.True(scatter.TryPin(scatterId, gen1, out var pin));
                Assert.Equal(7, pin.TileCount);

                // [uint.MaxValue, 0] must NOT wrap around and coalesce into a single run!
                var runs = new List<(uint Start, int Count)>();
                pin.ForEachContiguousRun((start, count) => runs.Add((start, count)));
                Assert.Equal(new[] { (10u, 3), (20u, 2), (uint.MaxValue, 1), (0u, 1) }, runs);

                // Stale Release with wrong generation is ignored.
                scatter.Release(scatterId, gen1 + 1, _ => Assert.Fail("Stale release must not run"));
                Assert.Equal(1, scatter.ActiveCount);

                // Release while pinned: moves charge from Live to Transient and visits ALL tiles even if one throws.
                var freedTiles = new List<uint>();
                scatter.Release(scatterId, gen1, t =>
                {
                    freedTiles.Add(t);
                    if (t == 10u)
                    {
                        throw new InvalidOperationException("Simulated tile release error");
                    }
                });
                Assert.Empty(freedTiles);
                Assert.Equal(0, scatter.ActiveCount);
                Assert.Equal(1, scatter.RetiredPendingUnpinCount);
                Assert.Equal(0, budget.LiveBytes);
                Assert.Equal(streamMem.GetAllocatedMemory(), budget.TransientBytes);
                Assert.False(scatter.TryPin(scatterId, gen1, out _));

                // Unpin visits ALL 7 tiles despite tile 10 throwing, frees native memory, and rethrows.
                Assert.Throws<InvalidOperationException>(() => pin.Dispose());
                // Second dispose is idempotent no-op.
                pin.Dispose();
                Assert.Equal(tileIds, freedTiles);
                Assert.Equal(0, scatter.RetiredPendingUnpinCount);
                Assert.Equal(0, budget.TotalBytes);
                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }
    }
}
