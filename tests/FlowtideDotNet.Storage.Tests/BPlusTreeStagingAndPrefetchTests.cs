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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public sealed class BPlusTreeStagingAndPrefetchTests
    {
        [Fact]
        public async Task CachedPersistentOnlyBatchFetchDoesNotAllocateManagedObjects()
        {
            var directory = Path.Combine(Path.GetTempPath(), $"btree_prefetch_{Guid.NewGuid():N}");
            try
            {
                using var persist = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(directory, "p") });
                using var meter = new Meter($"btree_prefetch_{Guid.NewGuid():N}");
                using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
                {
                    PersistentStorage = persist,
                    CachePageCount = 128,
                    MinCachePageCount = 128,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(directory, "t") }
                }, NullLoggerFactory.Instance, meter, "btree_prefetch", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("c");
                var tree = (BPlusTree<long, int, ListKeyContainer<long>, ListValueContainer<int>>)await client.GetOrCreateTree("t",
                    new BPlusTreeOptions<long, int, ListKeyContainer<long>, ListValueContainer<int>>
                    {
                        BucketSize = 8,
                        Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                        KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });
                await tree.Upsert(1, 1);
                var sync = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;
                long root = tree.m_stateClient.Metadata!.Root;
                var keys = new[] { root, root };
                var results = new IBPlusTreeNode?[2];
                Assert.Empty(sync.SpillVersionKeysForTests);
                for (int i = 0; i < 128; i++) FetchAndReturn(sync, keys, results);

                long before = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < 1024; i++) FetchAndReturn(sync, keys, results);
                long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

                Assert.Equal(0L, allocated);
            }
            finally
            {
                if (Directory.Exists(directory)) Directory.Delete(directory, true);
            }
        }

        [Fact]
        public async Task RoutingWarmHintCanBecomeInvalidAfterRootCollapse()
        {
            var directory = Path.Combine(Path.GetTempPath(), $"btree_routing_{Guid.NewGuid():N}");
            try
            {
                var time = new FakeTimeProvider();
                using var persist = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(directory, "p") });
                using var meter = new Meter($"btree_routing_{Guid.NewGuid():N}");
                using var manager = new StateManagerSync<StateManagerMetadata>(new StateManagerOptions
                {
                    PersistentStorage = persist,
                    CachePageCount = 64,
                    MinCachePageCount = 0,
                    TimeProvider = time,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(directory, "t") }
                }, NullLoggerFactory.Instance, meter, "btree_routing", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();
                var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await manager.GetOrCreateClient("c").GetOrCreateTree("t",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        BucketSize = 8,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = 128,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });
                for (int i = 0; i < 40; i++) await tree.Upsert(i, i);
                long oldRoot = tree.m_stateClient.Metadata!.Root;
                Assert.True(tree.m_stateClient.Metadata.Depth > 0);

                // Observe hits, then advance past the 10 s monotonic idle deep-clean window to evict the cached root.
                await manager.CacheTable.ForceCleanup();
                time.Advance(TimeSpan.FromSeconds(10));
                await manager.CacheTable.ForceCleanup();
                Assert.False(tree.TryRouteSingleLevelBatchFromCache(-1,
                    Array.Empty<(long, ReadOnlyMemory<byte>, int, int)>(),
                    new List<(int, long, long, int, int)>(), null,
                    out _, out _, out _, out long missingPageId));
                Assert.Equal(oldRoot, missingPageId);

                // This mutation may run on a drainer after the routing semaphore is released.
                for (int i = 0; i < 40 && tree.m_stateClient.Metadata.Root == oldRoot; i++) await tree.Delete(i);
                Assert.NotEqual(oldRoot, tree.m_stateClient.Metadata.Root);

                // Warming a routing hint must let the caller retry when a concurrent mutation deleted it.
                await tree.WarmRoutingNodeAsync(missingPageId);
            }
            finally
            {
                if (Directory.Exists(directory)) Directory.Delete(directory, true);
            }
        }

        [Theory]
        [InlineData("Cannot add a new value to the cache with the same key")]
        [InlineData("Could not rent value")]
        [InlineData("Failed to read data. 5: Input/output error")]
        public async Task WarmRoutingHintDoesNotHideUnrelatedInvalidOperation(string message)
        {
            var failure = new InvalidOperationException(message);
            var client = new ThrowingStateClient(failure);
            var tree = CreateTree(client);
            var observed = await Assert.ThrowsAsync<InvalidOperationException>(async () => await tree.WarmRoutingNodeAsync(7));
            Assert.Same(failure, observed);
            Assert.Equal(1, client.GetValueCalls);
        }

        [Fact]
        public async Task WarmRoutingHintDoesNotHideObjectDisposed()
        {
            var failure = new ObjectDisposedException("test state client");
            var client = new ThrowingStateClient(failure);
            var tree = CreateTree(client);
            var observed = await Assert.ThrowsAsync<ObjectDisposedException>(async () => await tree.WarmRoutingNodeAsync(7));
            Assert.Same(failure, observed);
            Assert.Equal(1, client.GetValueCalls);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task WarmRoutingHintToleratesMissingPageWithNonzeroDepth(bool segmentMissing)
        {
            Exception failure = segmentMissing
                ? new InvalidOperationException("Segment not found")
                : new FlowtidePersistentStorageException("Page not found");
            var client = new ThrowingStateClient(failure);
            await CreateTree(client).WarmRoutingNodeAsync(7);
            Assert.Equal(1, client.GetValueCalls);
            Assert.Equal(2, client.Metadata!.Depth);
        }

        private static void FetchAndReturn(SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata> client,
            long[] keys, IBPlusTreeNode?[] results)
        {
            var fetch = client.FetchUncachedBatchAsync(keys, results);
            if (!fetch.IsCompletedSuccessfully) throw new InvalidOperationException("Expected cached synchronous fetch.");
            fetch.GetAwaiter().GetResult();
            results[0]!.Return();
            results[1]!.Return();
        }

        private static BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> CreateTree(ThrowingStateClient client)
        {
            return new(client, new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
            {
                BucketSize = 8,
                PageSizeBytes = 128,
                Comparer = new PrimitiveListComparer<long>(),
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
        }

        private sealed class ThrowingStateClient : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>
        {
            private readonly Exception _failure;
            public int GetValueCalls;
            public ThrowingStateClient(Exception failure) => _failure = failure;
            public BPlusTreeMetadata? Metadata { get; set; } = BPlusTreeMetadata.Create(8, 1, 1, 128, new(), new(), 2);
            public ValueTask<IBPlusTreeNode?> GetValue(in long key)
            {
                GetValueCalls++;
                return ValueTask.FromException<IBPlusTreeNode?>(_failure);
            }
            public long GetNewPageId() => throw new NotSupportedException();
            public bool AddOrUpdate(in long key, IBPlusTreeNode value) => throw new NotSupportedException();
            public Task WaitForNotFullAsync() => throw new NotSupportedException();
            public ValueTask Commit() => throw new NotSupportedException();
            public void Delete(in long key) => throw new NotSupportedException();
            public ValueTask Reset(bool clearMetadata) => throw new NotSupportedException();
            public ValueTask<bool> PrepareClearAsync() => throw new NotSupportedException();
            public bool IsStored(long pageId) => throw new NotSupportedException();
            public ValueTask ClearAsync(List<long>? storedPages) => throw new NotSupportedException();
            public int BPlusTreePageSize => 8;
            public int BPlusTreePageSizeBytes => 128;
            public long CacheMisses => 0;
            public int MaxHeldPages => 8;
            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value) => throw new NotSupportedException();
            public Task InitializeSerializerAsync() => throw new NotSupportedException();
        }
    }
}
