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
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [Collection("SpillStoreConcurrencyRace")]
    public sealed class SpillStoreRemoteConcurrencyTests
    {
        private sealed class GatedRemoteProvider : MemoryFileProvider, IReservoirStorageProvider
        {
            public Func<ulong, CancellationToken, Task>? OnWriteAsync { get; set; }
            public Func<ulong, CancellationToken, Task>? OnDeleteAsync { get; set; }
            public Func<ulong, long, int, CancellationToken, ValueTask>? OnRangeReadAsync { get; set; }
            public bool IgnoreCancellationOnWrite { get; set; }
            public bool IgnoreCancellationOnDelete { get; set; }
            public int WriteCompletedCount => Volatile.Read(ref _writeCompletedCount);
            public int DeleteCompletedCount => Volatile.Read(ref _deleteCompletedCount);
            private int _writeCompletedCount;
            private int _deleteCompletedCount;

            public new async Task WriteDataFileAsync(ulong fileId, ulong crc64, int size, bool isBundled, PipeReader data, CancellationToken cancellationToken = default)
            {
                if (OnWriteAsync != null)
                {
                    await OnWriteAsync(fileId, cancellationToken).ConfigureAwait(false);
                }
                var ct = IgnoreCancellationOnWrite ? CancellationToken.None : cancellationToken;
                await base.WriteDataFileAsync(fileId, crc64, size, isBundled, data, ct).ConfigureAwait(false);
                Interlocked.Increment(ref _writeCompletedCount);
            }

            public new async Task DeleteDataFileAsync(ulong fileId, CancellationToken cancellationToken = default)
            {
                if (OnDeleteAsync != null)
                {
                    await OnDeleteAsync(fileId, cancellationToken).ConfigureAwait(false);
                }
                var ct = IgnoreCancellationOnDelete ? CancellationToken.None : cancellationToken;
                await base.DeleteDataFileAsync(fileId, ct).ConfigureAwait(false);
                Interlocked.Increment(ref _deleteCompletedCount);
            }

            public override async ValueTask ReadDataFileRangeAsync(ulong fileId, long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
            {
                if (OnRangeReadAsync != null)
                {
                    await OnRangeReadAsync(fileId, offset, destination.Length, cancellationToken).ConfigureAwait(false);
                }
                await base.ReadDataFileRangeAsync(fileId, offset, destination, cancellationToken).ConfigureAwait(false);
            }
        }

        private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!predicate() && DateTime.UtcNow < deadline)
            {
                await Task.Delay(5);
            }
            Assert.True(predicate(), $"Condition did not become true within {timeout}.");
        }

        [Fact]
        public async Task GatedUpload_RacingOverwriteRemoveResetRetireAndRecovery_RetiresStaleUploadsToDeleting()
        {
            // Part A: Gated upload racing overwrite, remove, and ResetTree keeps only untouched entries on remote.
            using (var streamMem = new StreamMemoryManager("spill_remote_race_upload"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new GatedRemoteProvider();

                var options = new SpillStoreOptions
                {
                    LocalOffloadTargetBytes = 256 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 2 * 1024 * 1024
                };

                using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var treeA = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                using (var treeB = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    var uploadEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseUpload = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int gateFired = 0;
                    store.RemoteTier!.OnBeforeOffloadUploadForTests = async (_, _) =>
                    {
                        if (Interlocked.Exchange(ref gateFired, 1) == 0)
                        {
                            uploadEntered.TrySetResult();
                            await releaseUpload.Task.ConfigureAwait(false);
                        }
                    };

                    var pA1 = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 64 * 1024);
                    var pA2 = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 64 * 1024);
                    var pA3 = SpillStoreTestHelpers.MakeKeyStampedPayload(3, 1, 64 * 1024);
                    var pB1 = SpillStoreTestHelpers.MakeKeyStampedPayload(10, 1, 64 * 1024);
                    var pB2 = SpillStoreTestHelpers.MakeKeyStampedPayload(11, 1, 64 * 1024);

                    treeA.Write(1, 1, new SerializableObject(new SpillTestPayload(pA1), serializer));
                    treeA.Write(2, 1, new SerializableObject(new SpillTestPayload(pA2), serializer));
                    treeA.Write(3, 1, new SerializableObject(new SpillTestPayload(pA3), serializer));
                    treeB.Write(10, 1, new SerializableObject(new SpillTestPayload(pB1), serializer));
                    treeB.Write(11, 1, new SerializableObject(new SpillTestPayload(pB2), serializer));
                    await store.FlushAllAsync();

                    try
                    {
                        await uploadEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                        // Mutate entries while upload is in flight: overwrite key 1, free key 2, leave key 3, reset treeB.
                        var pA1New = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 2, 64 * 1024);
                        treeA.Write(1, 2, new SerializableObject(new SpillTestPayload(pA1New), serializer));
                        treeA.Free(2);
                        treeB.ResetTree();

                        releaseUpload.TrySetResult();

                        await WaitUntilAsync(() => store.RemoteTier.OffloadBlobsTotal > 0, TimeSpan.FromSeconds(5));

                        Assert.Equal(pA1New, (await treeA.ReadAsync(1, serializer)).Data);
                        Assert.False(treeA.ContainsKey(2));
                        Assert.Equal(pA3, (await treeA.ReadAsync(3, serializer)).Data);
                        Assert.False(treeB.ContainsKey(10));
                        Assert.False(treeB.ContainsKey(11));
                    }
                    finally
                    {
                        releaseUpload.TrySetResult();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // Part B: Stale upload canceled by ResetAfterRecovery while delete fails stays charged in Deleting until delete succeeds.
            using (var streamMem = new StreamMemoryManager("spill_remote_stale_upload_deleting"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new GatedRemoteProvider { IgnoreCancellationOnWrite = true };

                var options = new SpillStoreOptions
                {
                    LocalOffloadTargetBytes = 256 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 1024 * 1024
                };

                int failDeletes = 1;
                provider.OnDeleteAsync = (_, _) =>
                {
                    if (Volatile.Read(ref failDeletes) != 0)
                    {
                        return Task.FromException(new IOException("Injected delete outage."));
                    }
                    return Task.CompletedTask;
                };

                using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    var uploadEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseUpload = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int gateFired = 0;
                    provider.OnWriteAsync = async (_, _) =>
                    {
                        if (Interlocked.Exchange(ref gateFired, 1) == 0)
                        {
                            uploadEntered.TrySetResult();
                            await releaseUpload.Task.ConfigureAwait(false);
                        }
                    };

                    for (long k = 1; k <= 6; k++)
                    {
                        tree.Write(k, k, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, k, 64 * 1024)), serializer));
                    }
                    await store.FlushAllAsync();

                    var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.RemoteTier!.OnBeforeDrainWaitForTests = () => drainEntered.TrySetResult();

                    try
                    {
                        await uploadEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                        var recoveryTask = Task.Run(() => store.ResetAfterRecovery());
                        await drainEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.False(recoveryTask.IsCompleted);

                        releaseUpload.TrySetResult();
                        await recoveryTask.WaitAsync(TimeSpan.FromSeconds(10));

                        // Stale upload was retired to Deleting (never published as Live) and stays charged while delete fails.
                        var dir = store.RemoteTier!.Directory;
                        Assert.True(dir.DeletingBytes > 0, "Expected stale upload bytes to remain charged in DeletingBytes while delete fails.");
                        Assert.True(dir.AllocatedBytes >= dir.DeletingBytes);

                        // Unblock deletes -> stale blob is deleted and DeletingBytes drops to 0.
                        Volatile.Write(ref failDeletes, 0);
                        store.RemoteTier.SignalWorker();
                        await WaitUntilAsync(() => dir.DeletingBytes == 0, TimeSpan.FromSeconds(10));
                        Assert.Equal(0L, dir.DeletingBytes);
                    }
                    finally
                    {
                        Volatile.Write(ref failDeletes, 0);
                        releaseUpload.TrySetResult();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task GatedCompaction_RacingOverwriteAndReaderPin_PreservesDataAndWakesOnUnpin()
        {
            // Part A: Gated proactive compaction racing an overwrite preserves the newer value and frees old blobs.
            using (var streamMem = new StreamMemoryManager("spill_remote_compaction_race"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new GatedRemoteProvider();

                // 2 MiB cap, 256 KiB target -> 1.75 MiB ordinary ceiling, 1.5 MiB (75%) proactive compaction threshold.
                var options = new SpillStoreOptions
                {
                    LocalOffloadTargetBytes = 256 * 1024,
                    MaxRemoteBytes = 2L * 1024 * 1024,
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 256 * 1024
                };

                using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    var expected = new Dictionary<long, byte[]>();
                    for (long k = 1; k <= 28; k++)
                    {
                        var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 60 * 1024);
                        expected[k] = p;
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                    }
                    await store.FlushAllAsync();
                    await WaitUntilAsync(() => store.RemoteTier!.Directory.AllocatedBytes >= 1536L * 1024, TimeSpan.FromSeconds(10));

                    var compactionEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseCompaction = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int compactFired = 0;
                    store.RemoteTier!.OnBeforeCompactionUploadForTests = async (_, _) =>
                    {
                        if (Interlocked.Exchange(ref compactFired, 1) == 0)
                        {
                            compactionEntered.TrySetResult();
                            await releaseCompaction.Task.ConfigureAwait(false);
                        }
                    };

                    // Free every odd key plus key 28 so live bytes drop strictly below 50% and trigger proactive compaction.
                    for (long k = 1; k <= 28; k += 2)
                    {
                        tree.Free(k);
                        expected.Remove(k);
                    }
                    tree.Free(28);
                    expected.Remove(28);

                    try
                    {
                        await compactionEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                        // Overwrite key 2 while compaction upload is in flight.
                        var updated2 = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 60 * 1024);
                        expected[2] = updated2;
                        tree.Write(2, 2, new SerializableObject(new SpillTestPayload(updated2), serializer));

                        releaseCompaction.TrySetResult();
                        await WaitUntilAsync(() => store.RemoteTier.DeleteBlobsTotal > 0, TimeSpan.FromSeconds(10));

                        foreach (var (k, data) in expected)
                        {
                            Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                        }
                    }
                    finally
                    {
                        releaseCompaction.TrySetResult();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }

            // Part B: Reader pin holding sparse remote blobs delays emergency compaction without premature MaxRemoteBytes failure and wakes on Unpin.
            using (var streamMem = new StreamMemoryManager("spill_remote_compaction_pin_wake"))
            {
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                using var provider = new GatedRemoteProvider();

                var options = new SpillStoreOptions
                {
                    MaxLocalDiskBytes = 3L * 1024 * 1024, // 12 tiles -> 4 usable (1 MiB)
                    LocalOffloadTargetBytes = 128 * 1024,
                    MaxRemoteBytes = 1024 * 1024, // 768 KiB ordinary ceiling, 256 KiB compaction reserve
                    RemoteStorageProvider = provider,
                    RemoteBlobTargetBytesForTests = 256 * 1024,
                    RemoteHardCapProgressTimeoutForTests = TimeSpan.FromSeconds(15)
                };

                using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
                using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
                {
                    var expected = new Dictionary<long, byte[]>();
                    for (long k = 1; k <= 15; k++)
                    {
                        var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 48 * 1024);
                        expected[k] = p;
                        tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                    }
                    await store.FlushAllAsync();
                    await WaitUntilAsync(() => store.RemoteTier!.Directory.AllocatedBytes >= 15L * 48 * 1024, TimeSpan.FromSeconds(10));

                    // Free 2 of every 5 keys so all remote blobs are ~60% live.
                    for (long k = 1; k <= 15; k++)
                    {
                        if (k % 5 == 1 || k % 5 == 2)
                        {
                            tree.Free(k);
                            expected.Remove(k);
                        }
                    }

                    // Pin every remote blob via gated concurrent range reads (keys 3, 8, 13 span the 3 blobs).
                    var readsEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseReads = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    int enteredCount = 0;
                    var pinnedKeys = new[] { 3L, 8L, 13L };
                    provider.OnRangeReadAsync = async (_, _, _, _) =>
                    {
                        if (Interlocked.Increment(ref enteredCount) == pinnedKeys.Length)
                        {
                            readsEntered.TrySetResult();
                        }
                        await releaseReads.Task.ConfigureAwait(false);
                    };

                    var waitingOnPins = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    store.RemoteTier!.OnWorkerWaitingOnPinsForTests = () => waitingOnPins.TrySetResult();

                    var readTasks = pinnedKeys.Select(k => tree.ReadAsync(k, serializer).AsTask()).ToArray();
                    try
                    {
                        await readsEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                        // Push new writes hitting local disk hard cap while sparse remote blobs are reader-pinned.
                        for (long k = 100; k < 110; k++)
                        {
                            var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, 1, 120 * 1024);
                            expected[k] = p;
                            tree.Write(k, 1, new SerializableObject(new SpillTestPayload(p), serializer));
                        }
                        var flushTask = store.FlushAllAsync();
                        // Wait until the worker actually hits pin-blocked Declined before releasing reader pins.
                        await waitingOnPins.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Null(store.TerminalFailure);

                        // Unpin remote readers -> worker wakes on Unpin, compacts sparse blobs, and flush completes cleanly!
                        releaseReads.TrySetResult();
                        await Task.WhenAll(readTasks).WaitAsync(TimeSpan.FromSeconds(10));
                        await flushTask.WaitAsync(TimeSpan.FromSeconds(10));

                        Assert.Null(store.TerminalFailure);
                        Assert.True(store.RemoteTier!.Directory.AllocatedBytes <= options.MaxRemoteBytes);
                        provider.OnRangeReadAsync = null;
                        foreach (var (k, data) in expected)
                        {
                            Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                        }
                    }
                    finally
                    {
                        releaseReads.TrySetResult();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task LocalCollector_RacingRemoteOffloader_NeverSharesVictimTile()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_collector_race");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            var options = new SpillStoreOptions
            {
                LocalOffloadTargetBytes = 512 * 1024,
                MaxLocalDiskBytes = 4L * 1024 * 1024,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 256 * 1024
            };

            using (var store = new SpillStore(alloc, options, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree))
            {
                var expected = new Dictionary<long, byte[]>();
                for (int round = 0; round < 6; round++)
                {
                    for (int i = 0; i < 40; i++)
                    {
                        long k = (round * 20) + i;
                        var p = SpillStoreTestHelpers.MakeKeyStampedPayload(k, round + 1, 24 * 1024);
                        expected[k] = p;
                        tree.Write(k, round + 1, new SerializableObject(new SpillTestPayload(p), serializer));
                    }
                    await store.FlushAllAsync();
                    // Drive local collector concurrently with remote offloader.
                    store.RunCollectorPass(maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1, maxCandidates: 8, out _);
                }

                foreach (var (k, data) in expected)
                {
                    Assert.Equal(data, (await tree.ReadAsync(k, serializer)).Data);
                }
                Assert.True(store.RemoteTier!.OffloadBlobsTotal > 0);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task Dispose_DuringGatedUploadWithCancellationIgnoringProvider_AwaitsActualCompletion()
        {
            using var streamMem = new StreamMemoryManager("spill_remote_dispose_upload_drain");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new GatedRemoteProvider { IgnoreCancellationOnWrite = true };

            var uploadEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseUpload = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            provider.OnWriteAsync = async (_, _) =>
            {
                uploadEntered.TrySetResult();
                await releaseUpload.Task.ConfigureAwait(false);
            };

            var store = new SpillStore(alloc, new SpillStoreOptions
            {
                LocalOffloadTargetBytes = 256 * 1024,
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 512 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096));
            var tree = store.CreateTreeHandle(SpillPlacementClass.EphemeralTree);

            try
            {
                for (long k = 1; k <= 5; k++)
                {
                    tree.Write(k, k, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(k, k, 64 * 1024)), serializer));
                }
                await store.FlushAllAsync();
                await uploadEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                var drainEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.RemoteTier!.OnBeforeDrainWaitForTests = () => drainEntered.TrySetResult();

                var disposeTask = Task.Run(() =>
                {
                    tree.Dispose();
                    store.Dispose();
                });

                await drainEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.False(disposeTask.IsCompleted);
                Assert.Equal(0, provider.WriteCompletedCount);

                releaseUpload.TrySetResult();
                await disposeTask.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(provider.WriteCompletedCount >= 1);
            }
            finally
            {
                releaseUpload.TrySetResult();
                tree.Dispose();
                store.Dispose();
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }
    }
}
