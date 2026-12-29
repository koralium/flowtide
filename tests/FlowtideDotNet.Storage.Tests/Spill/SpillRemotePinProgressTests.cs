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
using System.Reflection;

namespace FlowtideDotNet.Storage.Tests.Spill;

public sealed class SpillRemotePinProgressTests
{
    [Fact]
    public void ReleaseFromAlreadyCompactableBlob_WakesPinBlockedEmergencyWhenReclaimBecomesSufficient()
    {
        const int MiB = 1024 * 1024;
        using var memory = new StreamMemoryManager("spill_pin_progress");
        using var provider = new MemoryFileProvider();
        var allocator = memory.CreateOperatorMemoryManager("spill");
        using var store = new SpillStore(allocator, new SpillStoreOptions(), spillFilePath: null,
            transportOverride: new InMemoryFaultRawFileTransport(4096));
        var tier = new SpillRemoteTier(store, allocator, new SpillMetadataBudget(), new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 16L * MiB,
            RemoteBlobTargetBytesForTests = 4 * MiB
        }, spillFilePath: null, logger: null, meter: null, streamName: "spill_pin_progress");
        try
        {
            var directory = tier.Directory;
            var slots = new List<(uint Id, uint Generation)>();
            for (int i = 0; i < 3; i++)
            {
                Assert.Equal(RemoteReservationOutcome.Reserved,
                    directory.TryReserveUploadSlot(4 * MiB, isCompaction: false, deletesHealthy: true,
                        compactionHealthy: true, placementClass: 0, out uint id, out uint generation, out _, out _));
                directory.PublishSlot(id, generation, 4 * MiB, 4 * MiB, liveRecords: 4);
                directory.EndPublish(id, generation, out _, out _, out _);
                slots.Add((id, generation));
            }
            var unpinned = slots[0];
            var pinned = slots[1];
            Assert.True(directory.ReleaseRecord(unpinned.Id, unpinned.Generation, MiB / 2, out _, out _));
            Assert.True(directory.ReleaseRecord(pinned.Id, pinned.Generation, 2 * MiB, out _, out _));
            Assert.True(directory.TryPin(pinned.Id, pinned.Generation, out _, out _));

            Assert.Equal(RemoteReservationOutcome.Declined,
                directory.CheckCanReserveOrReclaim(2 * MiB, deletesHealthy: true, compactionHealthy: true, out bool waitingOnPins));
            Assert.True(waitingOnPins);

            tier.RequestEmergencyOffloadAndCheckProgress(1, null, out _, out _);
            var sequenceField = typeof(SpillRemoteTier).GetField("_pinWakeSequence", BindingFlags.NonPublic | BindingFlags.Instance)!;
            long sequenceBefore = (long)sequenceField.GetValue(tier)!;
            typeof(SpillRemoteTier).GetField("_pinBlockedAtSeq", BindingFlags.NonPublic | BindingFlags.Instance)!.SetValue(tier, sequenceBefore);

            tier.ReleaseRecord(unpinned.Id, unpinned.Generation, 3 * MiB / 2);

            Assert.Equal(RemoteReservationOutcome.Declined,
                directory.CheckCanReserveOrReclaim(2 * MiB, deletesHealthy: true, compactionHealthy: true, out waitingOnPins));
            Assert.False(waitingOnPins);
            Assert.True((long)sequenceField.GetValue(tier)! > sequenceBefore,
                "A pending emergency must retry after an unpinned sparse blob can reclaim enough bytes without waiting for the unrelated reader pin.");
        }
        finally
        {
            tier.StopAndDrain();
            tier.DisposeDirectory();
        }
    }

    [Fact]
    public async Task EmergencyWorker_InPassReleaseFromAlreadyCompactableBlobAfterPriorPark_RetriesWithoutReparking()
    {
        using var memory = new StreamMemoryManager("spill_pin_inpass_retry");
        using var provider = new MemoryFileProvider();
        var allocator = memory.CreateOperatorMemoryManager("spill");
        var serializer = new SpillTestPayloadSerializer();
        var transport = new InterceptingRawFileTransport(new InMemoryFaultRawFileTransport(4096));
        int targetBytes = 512 * 1024;
        int recPayloadLen = 64 * 1024 - SpillLayout.RecordHeaderSize;

        // MaxRemoteBytes = 1536 KiB, target = 512 KiB -> ordinaryCeiling = 1024 KiB.
        using (var store = new SpillStore(allocator, new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 3 * targetBytes,
            RemoteBlobTargetBytesForTests = targetBytes,
            DisableProactiveRemoteOffloadForTests = true,
            RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
        }, spillFilePath: null, transportOverride: transport))
        using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        {
            await store.InitializeRemoteAsync();
            var remote = store.RemoteTier!;

            // Blob 0 (512 KiB, 8 x 64 KiB, unpinned) + Blob 1 (256 KiB, 4 x 64 KiB, pinned) -> 768 KiB allocated, 256 KiB headroom.
            for (long k = 1; k <= 8; k++)
            {
                tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, recPayloadLen)), serializer));
            }
            await store.FlushAllAsync();
            Assert.Equal(RemoteWorkPassOutcome.Progressed,
                await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));

            for (long k = 9; k <= 12; k++)
            {
                tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, recPayloadLen)), serializer));
            }
            await store.FlushAllAsync();
            Assert.Equal(RemoteWorkPassOutcome.Progressed,
                await store.RunRemoteOffloadPassAsync(remote, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None));
            Assert.Equal(256 * 1024, remote.Directory.GetRemainingOrdinaryHeadroomBytes());

            // Pin Blob 1 via one of its live entries so Blob 1 stays pinned throughout the entire test.
            Assert.True(tree.Table.TryGet(12, out var blob1Entry));
            Assert.Equal(SpillLocationKind.RemoteBlob, blob1Entry.LocationKind);
            Assert.True(remote.TryPin(blob1Entry.Location, blob1Entry.ChunkGeneration, out _, out _));

            try
            {
                // Blob 0 has 64 KiB dead (< 200 KiB needed); pinned Blob 1 has 192 KiB dead (64 + 192 = 256 >= 200 -> DeclinedWaitingOnPins).
                tree.Free(1);
                tree.Free(9);
                tree.Free(10);
                tree.Free(11);

                // Write a 456 KiB Run (> 256 KiB headroom, needs 200 KiB reclaim; tile-0 <= 256 KiB so offload reads its head).
                var runPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(100, 1, 456 * 1024);
                tree.Write(100, 1, new SerializableObject(new SpillTestPayload(runPayload), serializer));
                await store.FlushAllAsync();

                var parkedOnce = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                remote.OnWorkerWaitingOnPinsForTests = () => parkedOnce.TrySetResult();

                // Pass 1 parks the real worker on _pinBlockedAtSeq = seq1.
                remote.RequestEmergencyOffloadAndCheckProgress(1, null, out _, out _);
                await parkedOnce.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Now arm BeforeReadHook: on Pass 2's read (while _pinBlockedAtSeq must be -1), free key 3 (192 KiB dead, still < 200 KiB),
                // so Pass 2 STILL returns DeclinedWaitingOnPins and only retries Pass 3 if _pinBlockedAtSeq was cleared to -1 before Pass 2.
                // On Pass 3's read, free key 4 (256 KiB dead >= 200 KiB) so Pass 3 compacts and offloads key 100 while Blob 1 stays pinned.
                int postParkReads = 0;
                transport.BeforeReadHook = _ =>
                {
                    int r = Interlocked.Increment(ref postParkReads);
                    if (r == 1)
                    {
                        tree.Free(3);
                    }
                    else if (r == 2)
                    {
                        tree.Free(4);
                    }
                };

                // Free key 2 (128 KiB dead, still < 200 KiB) to wake the parked worker into Pass 2.
                tree.Free(2);

                var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
                while (store.LocalInUseBytes > 0 && DateTime.UtcNow < deadline)
                {
                    await Task.Delay(5);
                }

                Assert.Equal(0L, store.LocalInUseBytes);
                Assert.True(Volatile.Read(ref postParkReads) >= 2);
                Assert.True(tree.Table.TryGet(100, out var moved));
                Assert.Equal(SpillLocationKind.RemoteBlob, moved.LocationKind);
                Assert.Equal(runPayload, (await tree.ReadAsync(100, serializer)).Data);
            }
            finally
            {
                remote.Unpin(blob1Entry.Location, blob1Entry.ChunkGeneration);
            }
        }

        Assert.Equal(0L, memory.GetAllocatedMemory());
    }
}
