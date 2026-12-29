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
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [CollectionDefinition("SpillRaceTests", DisableParallelization = true)]
    public sealed class SpillRaceTestsCollection { }

    [Collection("SpillRaceTests")]
    public sealed class SpillRaceTests
    {
        [Fact]
        public async Task BufferedTransport_SyncReadCompletesWhileLargeWriteInFlight_OnWindows()
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                return;
            }

            string dir = Path.Combine(Path.GetTempPath(), $"spill_concurrent_rw_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill.dat");
            try
            {
                using var transport = new BufferedRawFileTransport(filePath, enableOverlappedAsyncReads: true);
                byte[] tile = new byte[SpillLayout.TileSizeBytes];
                new Random(3).NextBytes(tile);
                RawTransferHelper.WriteExact(transport, 0, tile);

                byte[] big = new byte[512 * 1024 * 1024];
                using var writeEntered = new ManualResetEventSlim(false);
                var writer = Task.Factory.StartNew(() =>
                {
                    writeEntered.Set();
                    RawTransferHelper.WriteExact(transport, SpillLayout.TileSizeBytes, big);
                }, TaskCreationOptions.LongRunning);

                Assert.True(writeEntered.Wait(TimeSpan.FromSeconds(10)));
                Assert.True(SpinWait.SpinUntil(() => transport.ActiveOperationsForTests >= 1 || writer.IsCompleted, TimeSpan.FromSeconds(10)));

                byte[] dst = new byte[4096];
                int readsDuringWrite = 0;
                for (int i = 0; i < 1000 && !writer.IsCompleted; i++)
                {
                    RawTransferHelper.ReadExact(transport, 0, dst);
                    if (!writer.IsCompleted)
                    {
                        readsDuringWrite++;
                    }
                }

                await writer.WaitAsync(TimeSpan.FromSeconds(30));
                Assert.Equal(tile.AsSpan(0, 4096).ToArray(), dst);
                Assert.True(readsDuringWrite >= 50, $"Only {readsDuringWrite} 4 KiB sync reads completed during a 512 MiB write.");
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task TreeRegistry_Retire_WhenLastLeaseReleasesBeforeClear_StillInvokesOnRemovedForEveryEntry()
        {
            using var streamMem = new StreamMemoryManager("spill_race_retire_lease");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                var (handleId, inc, table) = registry.Register(SpillPlacementClass.Committing);
                for (long k = 0; k < 8; k++)
                {
                    var e = SpillTableEntry.Create(k, 1, SpillLocationKind.LocalTile, 3, (uint)(k * 64), 64, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in e, out _, out _));
                }

                Assert.True(registry.TryAcquireLease(handleId, inc, out var lease));

                int removed = 0;
                Task retireTask;
                lock (table.SyncRoot)
                {
                    retireTask = Task.Run(() => registry.Retire(handleId, inc, _ => Interlocked.Increment(ref removed)));
                    Assert.True(SpinWait.SpinUntil(() => registry.ActiveTreeCount == 0, TimeSpan.FromSeconds(10)));
                    lease.Dispose();
                }

                await retireTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(8, Volatile.Read(ref removed));
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task TreeRegistry_Reset_WhenDisposeRacesBeforeClear_StillInvokesOnRemovedAndFreesNativeMemory()
        {
            using var streamMem = new StreamMemoryManager("spill_race_reset_dispose");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                var (handleId, inc, table) = registry.Register(SpillPlacementClass.Committing);
                for (long k = 0; k < 4; k++)
                {
                    var e = SpillTableEntry.Create(k, 1, SpillLocationKind.LocalTile, 1, (uint)(k * 32), 32, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                    Assert.True(table.TryUpsert(in e, out _, out _));
                }

                int removed = 0;
                Task<int> resetTask;
                lock (table.SyncRoot)
                {
                    resetTask = Task.Run(() => registry.Reset(handleId, inc, _ => Interlocked.Increment(ref removed)));
                    Assert.True(SpinWait.SpinUntil(() =>
                    {
                        if (registry.TryAcquireLease(handleId, inc, out var probe))
                        {
                            probe.Dispose();
                            return false;
                        }
                        return true;
                    }, TimeSpan.FromSeconds(10)));

                    registry.Dispose();
                }

                await resetTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(4, Volatile.Read(ref removed));
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task ConcurrentLeaseAcquireConditionalMoveAndRetireReset_NeverUseAfterFreeAndLeaksZero()
        {
            using var streamMem = new StreamMemoryManager("spill_registry_concurrent");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var registry = new SpillTreeRegistry(mem, budget))
            {
                const int cycles = 40;
                for (int c = 0; c < cycles; c++)
                {
                    var (handleId, inc, table) = registry.Register(SpillPlacementClass.Committing);
                    for (long k = 0; k < 64; k++)
                    {
                        var e = SpillTableEntry.Create(k, 1, SpillLocationKind.Chunk, 0, (uint)k, 128, SpillRecordClass.Packed, SpillPlacementClass.Committing);
                        Assert.True(table.TryUpsert(in e, out _, out _));
                    }

                    // Two-way rendezvous: worker 0 holds its lease open across mutator's Reset/Retire so overlap is guaranteed.
                    using var leaseHeldGate = new ManualResetEventSlim(false);
                    using var releaseHeldLeaseGate = new ManualResetEventSlim(false);
                    using var start = new ManualResetEventSlim(false);
                    var workers = Enumerable.Range(0, 4).Select(w => Task.Run(() =>
                    {
                        start.Wait();
                        for (int i = 0; i < 100; i++)
                        {
                            if (registry.TryAcquireLease(handleId, inc, out var lease))
                            {
                                using (lease)
                                {
                                    if (w == 0 && i == 0)
                                    {
                                        leaseHeldGate.Set();
                                        Assert.True(releaseHeldLeaseGate.Wait(TimeSpan.FromSeconds(10)));
                                    }
                                    long k = (w * 16 + i) & 63;
                                    if (lease.Table.TryGet(k, out var cur) && cur.LocationKind == SpillLocationKind.Chunk)
                                    {
                                        var moved = SpillTableEntry.Create(k, cur.SpillVersion, SpillLocationKind.LocalTile, 1, (uint)k, cur.Length, SpillRecordClass.Packed, cur.PlacementClass);
                                        lease.Table.TryConditionalMove(k, cur.SpillVersion, cur.LocationKind, cur.Location, cur.Offset, in moved);
                                    }
                                }
                            }
                        }
                    })).ToArray();

                    var mutator = Task.Run(() =>
                    {
                        start.Wait();
                        Assert.True(leaseHeldGate.Wait(TimeSpan.FromSeconds(10)));
                        try
                        {
                            if ((c & 1) == 0)
                            {
                                registry.Reset(handleId, inc);
                            }
                            registry.Retire(handleId, inc);
                        }
                        finally
                        {
                            releaseHeldLeaseGate.Set();
                        }
                    });

                    start.Set();
                    await Task.WhenAll(workers.Append(mutator)).WaitAsync(TimeSpan.FromSeconds(30));
                    Assert.Equal(0, registry.ActiveTreeCount);
                }
            }

            Assert.Equal(0, streamMem.GetAllocatedMemory());
            Assert.Equal(0, budget.TotalBytes);
        }

        [Fact]
        public async Task ConcurrentTilePinCollectAndScatterPinRelease_MaintainInvariantsAndZeroLeaks()
        {
            using var streamMem = new StreamMemoryManager("spill_tile_scatter_race");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var budget = new SpillMetadataBudget();
            using (var tiles = new SpillTileAllocator(mem, budget, maxDiskBytes: -1))
            using (var scatter = new SpillScatterRegistry(mem, budget))
            {
                const int iterations = 200;
                for (int iter = 0; iter < iterations; iter++)
                {
                    Assert.Equal(SpillTileReservationOutcome.Reserved, tiles.TryReserveTiles(5));
                    uint[] allocated = new uint[5];
                    Assert.True(tiles.TryAllocateTiles(5, fromReservation: true, allocated));
                    uint packedTile = allocated[0];
                    uint[] scatterTiles = { allocated[1], allocated[2], allocated[3], allocated[4] };

                    uint packedGen = tiles.PublishTile(packedTile, SpillTileKind.Packed, SpillPlacementClass.Committing, liveBytes: 4096);
                    for (int i = 0; i < scatterTiles.Length; i++)
                    {
                        tiles.PublishTile(scatterTiles[i], SpillTileKind.ScatterPart, SpillPlacementClass.Committing, liveBytes: 4096);
                    }
                    Assert.True(scatter.TryCreate(scatterTiles, out uint scatterId, out uint scatterGen));

                    // Two-way rendezvous: reader 0 holds both tile and scatter pins open across collector mutation so RetiredPendingUnpin always triggers!
                    using var pinnedGate = new ManualResetEventSlim(false);
                    using var releasePinnedGate = new ManualResetEventSlim(false);
                    using var start = new ManualResetEventSlim(false);
                    var readers = Enumerable.Range(0, 3).Select(r => Task.Run(() =>
                    {
                        start.Wait();
                        bool pinnedTile = tiles.TryPinTile(packedTile, packedGen);
                        bool pinnedScatter = scatter.TryPin(scatterId, scatterGen, out var pin);
                        try
                        {
                            if (r == 0)
                            {
                                Assert.True(pinnedTile);
                                Assert.True(pinnedScatter);
                                pinnedGate.Set();
                                Assert.True(releasePinnedGate.Wait(TimeSpan.FromSeconds(10)));
                            }
                            if (pinnedScatter)
                            {
                                int total = 0;
                                pin!.ForEachContiguousRun((_, count) => total += count);
                                Assert.Equal(4, total);
                            }
                        }
                        finally
                        {
                            if (pinnedTile)
                            {
                                tiles.UnpinTile(packedTile, packedGen);
                            }
                            pin?.Dispose();
                        }
                    })).ToArray();

                    var collector = Task.Run(() =>
                    {
                        start.Wait();
                        Assert.True(pinnedGate.Wait(TimeSpan.FromSeconds(10)));
                        try
                        {
                            Assert.True(tiles.TryBeginCollect(packedTile, out uint cGen));
                            Assert.Equal(packedGen, cGen);
                            try
                            {
                                tiles.ReleaseLiveBytes(packedTile, 4096);
                                Assert.Equal(SpillTileState.RetiredPendingUnpin, tiles.GetMetadataSnapshot(packedTile).State);
                            }
                            finally
                            {
                                tiles.EndCollect(packedTile, cGen);
                            }

                            scatter.Release(scatterId, scatterGen, t => tiles.ReleaseExclusiveTile(t));
                            Assert.Equal(1, scatter.RetiredPendingUnpinCount);
                        }
                        finally
                        {
                            releasePinnedGate.Set();
                        }
                    });

                    start.Set();
                    await Task.WhenAll(readers.Append(collector)).WaitAsync(TimeSpan.FromSeconds(30));

                    Assert.Equal(0, tiles.InUseTiles);
                    Assert.Equal(0, tiles.PinnedPendingReturnTiles);
                    Assert.Equal(0, scatter.ActiveCount);
                    Assert.Equal(0, scatter.RetiredPendingUnpinCount);
                }
            }

            Assert.Equal(0, budget.TotalBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }
    }
}
