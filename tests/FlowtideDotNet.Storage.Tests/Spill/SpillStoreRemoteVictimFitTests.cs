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
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;

namespace FlowtideDotNet.Storage.Tests.Spill;

public sealed class SpillStoreRemoteVictimFitTests
{
    [Fact]
    public async Task HardCapRelief_UnfitRunBeforeFittingPackedVictim_CompletesPendingFlush()
    {
        using var streamMem = new StreamMemoryManager("spill_remote_hardcap_victim_fit");
        var alloc = streamMem.CreateOperatorMemoryManager("spill");
        var serializer = new SpillTestPayloadSerializer();
        using var provider = new MemoryFileProvider();
        var options = new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxLocalDiskBytes = 3 * 1024 * 1024,
            MaxRemoteBytes = 512 * 1024,
            RemoteBlobTargetBytesForTests = 256 * 1024,
            DisableProactiveRemoteOffloadForTests = true,
            RemoteHardCapProgressTimeoutForTests = TimeSpan.FromMinutes(10)
        };

        using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
        using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        using (var staging = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer))
        {
            tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 100 * 1024)), serializer));
            Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
            tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 450 * 1024)), serializer));
            await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
            tree.Write(3, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(3, 1, 120 * 1024)), serializer));
            await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
            staging.Write(4, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(4, 1, 200 * 1024)), serializer));
            await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(4L * SpillLayout.TileSizeBytes, store.LocalInUseBytes);

            tree.Write(5, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(5, 1, 100 * 1024)), serializer));
            await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Null(store.TerminalFailure);
            Assert.True(tree.Table.TryGet(3, out var fitting));
            Assert.Equal(SpillLocationKind.RemoteBlob, fitting.LocationKind);
            Assert.Equal(SpillStoreTestHelpers.MakeKeyStampedPayload(5, 1, 100 * 1024), (await tree.ReadAsync(5, serializer)).Data);
        }
        Assert.Equal(0L, streamMem.GetAllocatedMemory());
    }

    [Fact]
    public async Task EmergencyOffload_UnfitRunBeforeFittingPackedVictim_StillFreesLocalTiles()
    {
        using var streamMem = new StreamMemoryManager("spill_remote_victim_fit");
        var alloc = streamMem.CreateOperatorMemoryManager("spill");
        var serializer = new SpillTestPayloadSerializer();
        using var provider = new MemoryFileProvider();
        var options = new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 512 * 1024,
            RemoteBlobTargetBytesForTests = 256 * 1024,
            DisableProactiveRemoteOffloadForTests = true
        };

        using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
        using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        {
            tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 100 * 1024)), serializer));
            Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

            tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 450 * 1024)), serializer));
            await store.FlushAllAsync();
            tree.Write(3, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(3, 1, 120 * 1024)), serializer));
            await store.FlushAllAsync();
            Assert.True(tree.Table.TryGet(2, out var run));
            Assert.True(tree.Table.TryGet(3, out var packed));
            Assert.Equal(SpillRecordClass.Run, run.RecordClass);
            Assert.Equal(SpillRecordClass.Packed, packed.RecordClass);
            Assert.True(run.Location < packed.Location);

            long before = store.LocalInUseBytes;
            var first = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
            Assert.Equal(RemoteWorkPassOutcome.Progressed, first);
            Assert.True(store.LocalInUseBytes < before);
            Assert.True(tree.Table.TryGet(3, out packed));
            Assert.Equal(SpillLocationKind.RemoteBlob, packed.LocationKind);
        }
        Assert.Equal(0L, streamMem.GetAllocatedMemory());
    }

    [Fact]
    public async Task Offload_SingleRunExceedingBlobTargetButFittingOrdinaryHeadroom_SucceedsWhenRemoteNonEmpty()
    {
        using var streamMem = new StreamMemoryManager("spill_remote_large_run_headroom");
        var alloc = streamMem.CreateOperatorMemoryManager("spill");
        var serializer = new SpillTestPayloadSerializer();
        using var provider = new MemoryFileProvider();
        var options = new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 1024 * 1024,
            RemoteBlobTargetBytesForTests = 256 * 1024,
            DisableProactiveRemoteOffloadForTests = true
        };

        using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
        using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        {
            tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 64 * 1024)), serializer));
            Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

            var largePayload = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 400 * 1024);
            tree.Write(2, 1, new SerializableObject(new SpillTestPayload(largePayload), serializer));
            await store.FlushAllAsync();
            Assert.True(tree.Table.TryGet(2, out var beforeEntry));
            Assert.Equal(SpillRecordClass.Run, beforeEntry.RecordClass);

            var outcome = await store.RunRemoteOffloadPassAsync(
                store.RemoteTier!,
                emergency: true,
                deletesHealthy: true,
                compactionHealthy: true,
                CancellationToken.None);

            Assert.Equal(RemoteWorkPassOutcome.Progressed, outcome);
            Assert.True(tree.Table.TryGet(2, out var afterEntry));
            Assert.Equal(SpillLocationKind.RemoteBlob, afterEntry.LocationKind);
            Assert.Equal(largePayload, (await tree.ReadAsync(2, serializer)).Data);
        }
        Assert.Equal(0L, streamMem.GetAllocatedMemory());
    }

    [Fact]
    public async Task EmergencyOffload_ManyOversizedRunsBeforeFittingPackedVictim_FindsFittingVictimInsteadOfImpossible()
    {
        using var streamMem = new StreamMemoryManager("spill_remote_many_unfit_runs");
        var alloc = streamMem.CreateOperatorMemoryManager("spill");
        var serializer = new SpillTestPayloadSerializer();
        using var provider = new MemoryFileProvider();
        var options = new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 512 * 1024,
            RemoteBlobTargetBytesForTests = 256 * 1024,
            DisableProactiveRemoteOffloadForTests = true
        };

        using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
        using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        {
            for (long k = 1; k <= 8; k++)
            {
                tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 600 * 1024)), serializer));
            }
            await store.FlushAllAsync();

            var smallPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(9, 1, 100 * 1024);
            tree.Write(9, 1, new SerializableObject(new SpillTestPayload(smallPayload), serializer));
            await store.FlushAllAsync();

            var outcome = await store.RunRemoteOffloadPassAsync(
                store.RemoteTier!,
                emergency: true,
                deletesHealthy: true,
                compactionHealthy: true,
                CancellationToken.None);

            Assert.Equal(RemoteWorkPassOutcome.Progressed, outcome);
            Assert.True(tree.Table.TryGet(9, out var packed));
            Assert.Equal(SpillLocationKind.RemoteBlob, packed.LocationKind);
            Assert.Equal(smallPayload, (await tree.ReadAsync(9, serializer)).Data);
        }
        Assert.Equal(0L, streamMem.GetAllocatedMemory());
    }

    [Fact]
    public async Task EmergencyOffload_ManyUnfitEphemeralRunsBeforeFittingCommittingVictim_StillFreesLocalTiles()
    {
        using var streamMem = new StreamMemoryManager("spill_remote_victim_fit_many");
        var alloc = streamMem.CreateOperatorMemoryManager("spill");
        var serializer = new SpillTestPayloadSerializer();
        using var provider = new MemoryFileProvider();
        var options = new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 2 * 1024 * 1024,
            RemoteBlobTargetBytesForTests = 256 * 1024,
            DisableProactiveRemoteOffloadForTests = true
        };

        using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
        using (var filler = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        using (var ephemeral = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        using (var committing = store.CreateTreeHandle(SpillPlacementClass.Committing))
        {
            for (long k = 1; k <= 6; k++)
            {
                filler.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 240 * 1024)), serializer));
            }
            Assert.Equal(6, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, filler));
            long headroom = store.RemoteTier!.Directory.GetRemainingOrdinaryHeadroomBytes();
            Assert.InRange(headroom, SpillLayout.TileSizeBytes + 1, SpillLayout.ComputeRecordFrameBytes(450 * 1024) - 1);

            for (long k = 101; k <= 105; k++)
            {
                ephemeral.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 450 * 1024)), serializer));
            }
            var fittingPayload = SpillStoreTestHelpers.MakeKeyStampedPayload(201, 1, 120 * 1024);
            committing.Write(201, 1, new SerializableObject(new SpillTestPayload(fittingPayload), serializer));
            await store.FlushAllAsync();
            Assert.True(ephemeral.Table.TryGet(101, out var run));
            Assert.Equal(SpillRecordClass.Run, run.RecordClass);
            Assert.True(committing.Table.TryGet(201, out var packed));
            Assert.Equal(SpillRecordClass.Packed, packed.RecordClass);

            long before = store.LocalInUseBytes;
            var outcome = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);

            Assert.Equal(RemoteWorkPassOutcome.Progressed, outcome);
            Assert.True(store.LocalInUseBytes < before);
            Assert.True(committing.Table.TryGet(201, out packed));
            Assert.Equal(SpillLocationKind.RemoteBlob, packed.LocationKind);
            Assert.Equal(fittingPayload, (await committing.ReadAsync(201, serializer)).Data);
        }
        Assert.Equal(0L, streamMem.GetAllocatedMemory());
    }

    [Fact]
    public async Task EmergencyOffload_OnlyOversizedIntoReserveRunWhenRemoteNonEmpty_ReturnsImpossibleInsteadOfNoWork()
    {
        using var streamMem = new StreamMemoryManager("spill_remote_oversized_reserve_impossible");
        var alloc = streamMem.CreateOperatorMemoryManager("spill");
        var serializer = new SpillTestPayloadSerializer();
        using var provider = new MemoryFileProvider();
        var options = new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 1024 * 1024,
            RemoteBlobTargetBytesForTests = 512 * 1024,
            DisableProactiveRemoteOffloadForTests = true
        };

        using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
        using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        {
            tree.Write(1, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 64 * 1024)), serializer));
            Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

            // 600 KiB exceeds ordinaryCeiling (512 KiB) but is <= MaxRemoteBytes (1024 KiB), while remHeadroom (448 KiB) > tile-0 size.
            tree.Write(2, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 600 * 1024)), serializer));
            await store.FlushAllAsync();
            Assert.True(tree.Table.TryGet(2, out var run));
            Assert.Equal(SpillRecordClass.Run, run.RecordClass);

            var outcome = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
            Assert.Equal(RemoteWorkPassOutcome.Impossible, outcome);
        }
        Assert.Equal(0L, streamMem.GetAllocatedMemory());
    }

    [Fact]
    public async Task Offload_RunHeadsExceedingSubTileHeadroom_SkippedAtAllocatorWithoutLocalDiskReads()
    {
        using var streamMem = new StreamMemoryManager("spill_remote_run_head_filter");
        var alloc = streamMem.CreateOperatorMemoryManager("spill");
        var serializer = new SpillTestPayloadSerializer();
        using var provider = new MemoryFileProvider();
        var transport = new InterceptingRawFileTransport(new InMemoryFaultRawFileTransport(4096));
        var options = new SpillStoreOptions
        {
            RemoteStorageProvider = provider,
            MaxRemoteBytes = 1024 * 1024,
            RemoteBlobTargetBytesForTests = 512 * 1024,
            DisableProactiveRemoteOffloadForTests = true
        };

        using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: transport))
        using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
        {
            // Fill remote to 384 KiB of the 512 KiB ordinary ceiling, leaving 128 KiB (< 256 KiB tile-0 Run size).
            for (long k = 1; k <= 3; k++)
            {
                tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 128 * 1024 - SpillLayout.RecordHeaderSize)), serializer));
            }
            Assert.Equal(3, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
            Assert.Equal(128 * 1024, store.RemoteTier!.Directory.GetRemainingOrdinaryHeadroomBytes());

            // Write 4 local 400 KiB Run records whose tile-0 LiveBytes (~256 KiB) already exceed remaining headroom (128 KiB).
            for (long k = 10; k < 14; k++)
            {
                tree.Write(k, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 400 * 1024)), serializer));
            }
            await store.FlushAllAsync();

            int localReads = 0;
            transport.BeforeReadHook = _ => Interlocked.Increment(ref localReads);

            var outcome = await store.RunRemoteOffloadPassAsync(store.RemoteTier!, emergency: true, deletesHealthy: true, compactionHealthy: true, CancellationToken.None);
            Assert.Equal(RemoteWorkPassOutcome.Impossible, outcome);
            Assert.Equal(0, Volatile.Read(ref localReads));
        }
        Assert.Equal(0L, streamMem.GetAllocatedMemory());
    }
}
