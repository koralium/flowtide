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
using FlowtideDotNet.Storage.StateManager.Internal;
using System.Buffers;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillRemoteBatchIncarnationTests
    {
        private sealed class CancellationIgnoringSiblingProvider : MemoryFileProvider
        {
            public bool GateReads { get; set; }
            public readonly TaskCompletionSource SiblingEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource SiblingCanceled = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly TaskCompletionSource SiblingRelease = new(TaskCreationOptions.RunContinuationsAsynchronously);

            public override async ValueTask ReadDataFileRangeAsync(ulong fileId, long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
            {
                if (GateReads && fileId == 1)
                {
                    await SiblingEntered.Task.ConfigureAwait(false);
                }
                if (GateReads && fileId == 2)
                {
                    using var registration = cancellationToken.Register(() => SiblingCanceled.TrySetResult());
                    SiblingEntered.TrySetResult();
                    await SiblingRelease.Task.ConfigureAwait(false);
                }
                await base.ReadDataFileRangeAsync(fileId, offset, destination, CancellationToken.None).ConfigureAwait(false);
            }
        }

        private sealed class GatedSerializer : IStateSerializer<SpillTestPayload>
        {
            private readonly SpillTestPayloadSerializer _inner = new();
            private readonly ManualResetEventSlim _release = new();
            private int _calls;
            public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public void Release() => _release.Set();
            public SpillTestPayload Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                if (Interlocked.Increment(ref _calls) == 1)
                {
                    Entered.TrySetResult();
                    if (!_release.Wait(TimeSpan.FromSeconds(10)))
                    {
                        throw new TimeoutException("The test did not release deserialization.");
                    }
                }
                return _inner.Deserialize(bytes, length);
            }
            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);
            public void Serialize(in IBufferWriter<byte> writer, in SpillTestPayload value) => _inner.Serialize(writer, value);
            public void Serialize(in IBufferWriter<byte> writer, in ICacheObject value) => _inner.Serialize(writer, value);
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter writer, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void ClearTemporaryAllocations() { }
            public void Dispose() => _release.Dispose();
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task BatchRead_RejectsRecoveryBeforeRemainingItemsDeserialize(bool offload)
        {
            using var memory = new StreamMemoryManager("spill_remote_coalesced_recovery");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            using var provider = new MemoryFileProvider();
            using (var store = new SpillStore(allocator, new SpillStoreOptions { RemoteStorageProvider = provider },
                spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096)))
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var reader = new GatedSerializer())
            {
                var writer = new SpillTestPayloadSerializer();
                for (long key = 1; key <= 2; key++)
                {
                    tree.Write(key, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(key, 1, 128)), writer));
                }
                if (offload)
                {
                    Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                }
                var results = new SpillTestPayload?[2];
                var pending = Task.Run(async () => await tree.ReadBatchAsync(new long[] { 1, 2 }, reader, results));
                try
                {
                    await reader.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    tree.ResetTree();
                    store.ResetAfterRecovery();
                    reader.Release();
                    await Assert.ThrowsAsync<InvalidOperationException>(() => pending.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.All(results, Assert.Null);
                }
                finally
                {
                    reader.Release();
                    try { await pending.WaitAsync(TimeSpan.FromSeconds(10)); } catch (InvalidOperationException) { }
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task RemoteBatchFailureCallback_RunsAfterCancellationIgnoringSiblingCompletes()
        {
            using var memory = new StreamMemoryManager("spill_remote_batch_callback_order");
            var allocator = memory.CreateOperatorMemoryManager("spill");
            using var provider = new CancellationIgnoringSiblingProvider();
            var serializer = new SpillTestPayloadSerializer();
            SpillStore? storeReference = null;
            int callbackEntered = 0;
            var store = new SpillStore(allocator, new SpillStoreOptions
            {
                RemoteStorageProvider = provider,
                RemoteBlobTargetBytesForTests = 16 * 1024
            }, spillFilePath: null, transportOverride: new InMemoryFaultRawFileTransport(4096),
                onTerminalFailure: _ =>
                {
                    Interlocked.Exchange(ref callbackEntered, 1);
                    storeReference!.Dispose();
                });
            storeReference = store;
            using (store)
            using (var tree = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                for (long key = 1; key <= 2; key++)
                {
                    int payloadLength = 16 * 1024 - SpillLayout.RecordHeaderSize;
                    tree.Write(key, key, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakeKeyStampedPayload(key, key, payloadLength)), serializer));
                }
                Assert.Equal(2, await SpillStoreRemoteReadTests.OffloadTreeEntriesForTestAsync(store, tree));
                Assert.True(provider.TryGetFileData(1, out var raw));
                var corrupted = (byte[])raw!.Clone();
                corrupted[8] ^= 0xFF;
                provider.SetFileData(1, corrupted);
                provider.GateReads = true;

                var pending = Task.Run(async () => await tree.ReadBatchAsync(new long[] { 1, 2 }, serializer, new SpillTestPayload?[2]));
                try
                {
                    await provider.SiblingCanceled.Task.WaitAsync(TimeSpan.FromSeconds(10));
                    Assert.Equal(0, Volatile.Read(ref callbackEntered));
                    provider.SiblingRelease.TrySetResult();
                    await Assert.ThrowsAsync<InvalidDataException>(() => pending.WaitAsync(TimeSpan.FromSeconds(10)));
                    Assert.Equal(1, Volatile.Read(ref callbackEntered));
                }
                finally
                {
                    provider.SiblingEntered.TrySetResult();
                    provider.SiblingRelease.TrySetResult();
                    try { await pending.WaitAsync(TimeSpan.FromSeconds(10)); } catch (InvalidDataException) { }
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }
    }
}
