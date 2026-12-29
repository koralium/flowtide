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
using FlowtideDotNet.Storage.StateManager;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillStoreRemoteEpochTests
    {
        [Fact]
        public void LocalBatchHandlesStayWithinExistingAllocationBudget()
        {
            using var memory = new StreamMemoryManager("spill_local_batch_allocation");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            using (var store = new SpillStore(allocator, new SpillStoreOptions(), spillFilePath: null,
                transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var keys = new long[] { 1, 2 };
                for (int i = 0; i < 128; i++)
                {
                    var dt = tree.StartBatchRead(keys)!.DisposeAsync();
                    Assert.True(dt.IsCompletedSuccessfully);
                }

                const int Iterations = 1024;
                long before = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < Iterations; i++)
                {
                    var dt = tree.StartBatchRead(keys)!.DisposeAsync();
                    Assert.True(dt.IsCompletedSuccessfully);
                }
                long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

                // The existing 64-bit local batch handle requires 160 bytes after pool warmup.
                Assert.InRange(allocated, 0L, 160L * Iterations);
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        private sealed class GatedRangeProvider : MemoryFileProvider
        {
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public override async ValueTask ReadDataFileRangeAsync(ulong fileId, long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
            {
                Entered.TrySetResult();
                await Release.Task.ConfigureAwait(false);
                await base.ReadDataFileRangeAsync(fileId, offset, destination, CancellationToken.None).ConfigureAwait(false);
            }
        }

        [Theory]
        [InlineData("read")]
        [InlineData("tryRead")]
        [InlineData("owned")]
        [InlineData("direct")]
        public async Task SingleRemoteReadRejectsResetIncarnation(string mode)
        {
            using var memory = new StreamMemoryManager("spill_remote_epoch");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new GatedRangeProvider();
            using (var store = new SpillStore(allocator, new SpillStoreOptions { RemoteStorageProvider = provider },
                spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var original = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 128);
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(original), serializer));
                Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                Task pending;
                if (mode == "owned")
                {
                    pending = ReadOwnedAndDisposeAsync();
                }
                else if (mode == "tryRead")
                {
                    Assert.True(tree.TryReadAsync(1, serializer, out var read));
                    pending = read.AsTask();
                }
                else if (mode == "direct")
                {
                    pending = tree.ReadAndFreeDirectAsync(1, serializer).AsTask();
                }
                else
                {
                    pending = tree.ReadAsync(1, serializer).AsTask();
                }

                try
                {
                    await provider.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    tree.ResetTree();
                    var replacement = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 256);
                    tree.Write(1, 1, new SerializableObject(new SpillTestPayload(replacement), serializer));
                    provider.Release.TrySetResult();

                    var error = await Record.ExceptionAsync(() => pending.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Equal(replacement, (await tree.ReadAsync(1, serializer)).Data);
                    Assert.IsType<InvalidOperationException>(error);
                }
                finally
                {
                    provider.Release.TrySetResult();
                    try { await pending.WaitAsync(TimeSpan.FromSeconds(10)); } catch (InvalidOperationException) { }
                }

                async Task ReadOwnedAndDisposeAsync()
                {
                    using var bytes = await tree.ReadOwnedAsync(1, 1);
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task ResetAfterRecovery_ReopensRemoteAdmissionBeforeClearingRecovering()
        {
            using var memory = new StreamMemoryManager("spill_remote_recovery_reopen");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            using (var store = new SpillStore(allocator, new SpillStoreOptions { RemoteStorageProvider = provider },
                spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var payload = SpillStoreTestHelpers.MakeKeyStampedPayload(7, 1, 256);
                tree.Write(7, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                Exception? hookReadError = null;
                ValueTask<SpillTestPayload> hookReadTask = default;
                bool hookReadStarted = false;

                store.OnAfterRecoveryReleasedStoreLockForTests = () =>
                {
                    try
                    {
                        hookReadStarted = tree.TryReadAsync(7, serializer, out hookReadTask);
                    }
                    catch (Exception ex)
                    {
                        hookReadError = ex;
                    }
                };

                store.ResetAfterRecovery();
                store.OnAfterRecoveryReleasedStoreLockForTests = null;

                Assert.Null(hookReadError);
                Assert.True(hookReadStarted);
                var result = await hookReadTask;
                Assert.Equal(payload, result.Data);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        private sealed class ThrowingAfterPinRangeProvider : MemoryFileProvider
        {
            public bool ThrowIoOnRangeRead { get; set; }

            public override ValueTask ReadDataFileRangeAsync(ulong fileId, long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
            {
                if (ThrowIoOnRangeRead)
                {
                    return ValueTask.FromException(new IOException("Post-recovery remote I/O failure."));
                }
                return base.ReadDataFileRangeAsync(fileId, offset, destination, cancellationToken);
            }
        }

        [Fact]
        public async Task SingleRemoteRead_RecoveryBetweenEpochCaptureAndPin_StillReportsTerminalFault()
        {
            using var memory = new StreamMemoryManager("spill_remote_epoch_toctou");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new ThrowingAfterPinRangeProvider();

            using (var store = new SpillStore(allocator, new SpillStoreOptions { RemoteStorageProvider = provider },
                spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var payload = SpillStoreTestHelpers.MakeKeyStampedPayload(11, 1, 256);
                tree.Write(11, 1, new SerializableObject(new SpillTestPayload(payload), serializer));
                Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                int fired = 0;
                store.OnBeforeRemotePinForTests = () =>
                {
                    if (Interlocked.Exchange(ref fired, 1) == 0)
                    {
                        store.ResetAfterRecovery();
                    }
                };
                provider.ThrowIoOnRangeRead = true;

                var ioEx = await Assert.ThrowsAsync<IOException>(() => tree.ReadAsync(11, serializer).AsTask());
                Assert.Same(ioEx, store.TerminalFailure);
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task TryReadAsync_ConcurrentRemoveOrOverwriteBeforePin_ReResolvesCleanly()
        {
            using var memory = new StreamMemoryManager("spill_remote_tryread_reresolve");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            using var provider = new MemoryFileProvider();

            using (var store = new SpillStore(allocator, new SpillStoreOptions { RemoteStorageProvider = provider },
                spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                var p1 = SpillStoreTestHelpers.MakeKeyStampedPayload(1, 1, 256);
                tree.Write(1, 1, new SerializableObject(new SpillTestPayload(p1), serializer));
                Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                var p2 = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 1, 256);
                tree.Write(2, 1, new SerializableObject(new SpillTestPayload(p2), serializer));
                Assert.Equal(1, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));

                // 1. Key removed concurrently before remote resolve -> TryReadAsync returns false cleanly.
                int removed = 0;
                store.OnBeforeStartRemoteReadForTests = () =>
                {
                    if (Interlocked.Exchange(ref removed, 1) == 0)
                    {
                        tree.Free(1);
                    }
                };
                Assert.False(tree.TryReadAsync(1, serializer, out _));

                // 2. Key overwritten locally before remote resolve -> TryReadAsync falls back to local and returns new value.
                var localReplacement = SpillStoreTestHelpers.MakeKeyStampedPayload(2, 2, 300);
                int overwritten = 0;
                store.OnBeforeStartRemoteReadForTests = () =>
                {
                    if (Interlocked.Exchange(ref overwritten, 1) == 0)
                    {
                        tree.Write(2, 2, new SerializableObject(new SpillTestPayload(localReplacement), serializer));
                    }
                };
                Assert.True(tree.TryReadAsync(2, serializer, out var tryTask));
                Assert.Equal(localReplacement, (await tryTask).Data);
                store.OnBeforeStartRemoteReadForTests = null;
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }
    }
}
