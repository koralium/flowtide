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
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    // A plain client's counts, pages of one kind
    public sealed class StateClientFetchCountersTests : IDisposable
    {
        private readonly List<IDisposable> _disposables = new List<IDisposable>();

        public void Dispose()
        {
            for (int i = _disposables.Count - 1; i >= 0; i--)
            {
                _disposables[i].Dispose();
            }
        }

        private sealed class Payload : ICacheObject
        {
            public readonly byte[] Data;
            private int _rentCount = 1;
            private bool _removed;

            public Payload(byte[] data)
            {
                Data = data;
            }

            public int ByteSize => Data.Length;
            public int RentCount => Volatile.Read(ref _rentCount);
            public bool RemovedFromCache { get => _removed; set => _removed = value; }
            public void EnterWriteLock() { }
            public void ExitWriteLock() { }
            public void Return() => Interlocked.Decrement(ref _rentCount);
            public bool TryRent()
            {
                Interlocked.Increment(ref _rentCount);
                return true;
            }
            public bool TryReclaimForEviction()
            {
                _removed = true;
                return true;
            }
        }

        // Runs a callback on each page it reads
        private sealed class PayloadSerializer : IStateSerializer<Payload>
        {
            public Action<Payload>? OnRead { get; set; }
            public void ClearTemporaryAllocations() { }
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void Dispose() { }

            public Payload Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                var data = new byte[length];
                bytes.Slice(0, length).CopyTo(data);
                var page = new Payload(data);
                OnRead?.Invoke(page);
                return page;
            }

            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);

            public void Serialize(in IBufferWriter<byte> bufferWriter, in Payload value)
            {
                var span = bufferWriter.GetSpan(value.Data.Length);
                value.Data.CopyTo(span);
                bufferWriter.Advance(value.Data.Length);
            }

            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(in bufferWriter, (Payload)value);
        }

        private async Task<(StateManagerSync<object> Manager, SyncStateClient<Payload, BPlusTreeMetadata> Client, PayloadSerializer Serializer, PageFetchCounters Counters)> Create(string name)
        {
            var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}" });
            var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 0,
                MinCachePageCount = 0,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}_spill" },
                PersistentStorage = storage
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            _disposables.Add(storage);
            _disposables.Add(manager);
            await manager.InitializeAsync();
            await manager.CacheTable.StopCleanupTask();
            var serializer = new PayloadSerializer();
            var client = (SyncStateClient<Payload, BPlusTreeMetadata>)await manager.CreateClientAsync<Payload, BPlusTreeMetadata>(
                "op", new StateClientOptions<Payload>() { ValueSerializer = serializer }, GlobalMemoryManager.Instance);
            var counters = new PageFetchCounters();
            client.SetFetchCounters(counters, _ => PageFetchCounters.Leaf);
            return (manager, client, serializer, counters);
        }

        private static long NewPage(SyncStateClient<Payload, BPlusTreeMetadata> client, byte mark)
        {
            long key = client.GetNewPageId();
            var data = new byte[64];
            data[0] = mark;
            client.AddOrUpdate(key, new Payload(data));
            return key;
        }

        private static async Task EvictAll(StateManagerSync<object> manager)
        {
            for (int pass = 0; pass < 20 && manager.CacheTable.Count > 0; pass++)
            {
                await manager.CacheTable.ForceCleanup();
            }
            Assert.Equal(0, manager.CacheTable.Count);
        }

        // Read, then publication fails: no fetch counted
        [Theory]
        [InlineData("spill")]
        [InlineData("spillBatch")]
        [InlineData("persistent")]
        public async Task AFetchWhosePageCannotBePublishedIsNotCounted(string path)
        {
            var (manager, client, serializer, counters) = await Create($"fetch_publish_fails_{path}");
            long failing = NewPage(client, 0xAA);
            long other = NewPage(client, 0xBB);
            if (path == "persistent")
            {
                await client.Commit();
                await manager.CheckpointAsync();
            }
            await EvictAll(manager);
            Assert.Equal(path != "persistent", client.HasSpillVersionForTests(failing));
            counters.Reset();

            // A competing page under the same key makes the publication throw
            serializer.OnRead = page =>
            {
                if (page.Data[0] == 0xAA)
                {
                    serializer.OnRead = null;
                    client.AddOrUpdate(failing, new Payload(new byte[64]));
                }
            };

            if (path == "spillBatch")
            {
                var results = new Payload?[2];
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await client.FetchUncachedBatchAsync(new[] { other, failing }, results));
                // The sibling was read and published, the failing page was not, and production cleared caller results on throw.
                Assert.All(results, Assert.Null);
                Assert.Equal(new TreeFetchCounts(0, 1, 0), counters.Read(PageFetchCounters.Leaf));
            }
            else
            {
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await client.GetValue(failing));
                Assert.Equal(new TreeFetchCounts(0, 0, 0), counters.Read(PageFetchCounters.Leaf));
            }
        }

        // Persisted page asked twice: one read, one shared hit
        [Fact]
        public async Task APersistedPageAskedForTwiceInOneBatchIsReadOnce()
        {
            var (manager, client, _, counters) = await Create("fetch_duplicate_persisted");
            long persisted = NewPage(client, 0xAA);
            await client.Commit();
            await manager.CheckpointAsync();
            // A spilled page sends the batch down the spilled path
            NewPage(client, 0xBB);
            await EvictAll(manager);
            Assert.False(client.HasSpillVersionForTests(persisted));
            counters.Reset();

            var results = new Payload?[2];
            await client.FetchUncachedBatchAsync(new[] { persisted, persisted }, results);
            try
            {
                Assert.Same(results[0], results[1]);
                Assert.Equal(new TreeFetchCounts(1, 0, 1), counters.Read(PageFetchCounters.Leaf));
            }
            finally
            {
                results[0]?.Return();
                results[1]?.Return();
            }
        }
    }
}
