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
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public class TreeFetchCountersPathTests : IDisposable
    {
        private readonly List<IDisposable> _storages = new List<IDisposable>();
        public void Dispose()
        {
            foreach (var storage in _storages)
            {
                storage.Dispose();
            }
        }

        private async Task<StateManagerSync<object>> CreateStateManager(string name, TreeDiagnosticsRecorder recorder)
        {
            var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}" });
            _storages.Add(storage);
            var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 0,
                MinCachePageCount = 0,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}_spill" },
                PersistentStorage = storage,
                TreeDiagnostics = recorder
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            // Pages leave the cache only when a test evicts them
            await stateManager.CacheTable.StopCleanupTask();
            return stateManager;
        }

        private sealed class InjectedReadException : Exception { }

        // Reads pages until told to fail
        private sealed class FailingKeySerializer : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> inner = new(new LongSerializer());
            public bool Fail { get; set; }
            public ListKeyContainer<long> CreateEmpty() => inner.CreateEmpty();
            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);
            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);
            public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values) => inner.Serialize(writer, values);
            public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader)
            {
                if (Fail)
                {
                    throw new InjectedReadException();
                }
                return inner.Deserialize(ref reader);
            }
        }

        private static BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>> Options()
        {
            return new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = 8,
                Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance
            };
        }

        private static async Task<IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Tree(StateManagerSync<object> stateManager, int rows, string name = "tree")
        {
            var tree = await stateManager.GetOrCreateClient("node1").GetOrCreateTree(name, new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = 8,
                Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
            for (int i = 0; i < rows; i++)
            {
                await tree.Upsert(i, $"{i}");
            }
            return tree;
        }

        private static IStateClient<IBPlusTreeNode, BPlusTreeMetadata> Client(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            return ((BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree).m_stateClient;
        }

        private static async Task ReadAll(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, int rows)
        {
            for (int i = 0; i < rows; i++)
            {
                var (found, value) = await tree.GetValue(i);
                Assert.True(found);
                Assert.Equal($"{i}", value);
            }
        }

        private static long Total(TreeFetches x)
        {
            return x.DirectHits + x.Leaf.SharedCacheHits + x.Leaf.Reads + x.Internal.SharedCacheHits + x.Internal.Reads + x.Other.SharedCacheHits + x.Other.Reads;
        }

        private static string Describe(TreeFetches x) => $"direct {x.DirectHits} leaf {x.Leaf} internal {x.Internal} other {x.Other}";

        // Evicts every unheld page, the timer stopped first
        private static async Task EvictAll(StateManagerSync<object> stateManager)
        {
            for (int pass = 0; pass < 20 && stateManager.CacheTable.Count > 0; pass++)
            {
                await stateManager.CacheTable.ForceCleanup();
            }
            Assert.Equal(0, stateManager.CacheTable.Count);
        }

        // Exact storage reads once every page is evicted
        [Fact]
        public async Task EachEvictedPageOfACheckpointedTreeIsReadOnce()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_exact", recorder);
            var tree = await Tree(stateManager, 150);
            await tree.Commit();
            await stateManager.CheckpointAsync();
            var census = await recorder.TakeCensusAsync("node1_tree");
            await EvictAll(stateManager);
            recorder.ResetFetches();

            await ReadAll(tree, 150);

            var fetches = Assert.Single(recorder.GetFetches());
            Assert.Equal(census.LeafPages, fetches.Leaf.PersistentReads);
            Assert.Equal(census.InternalPages, fetches.Internal.PersistentReads);
            Assert.Equal(0, fetches.Leaf.SpillReads + fetches.Internal.SpillReads);
            Assert.Equal(150L * census.Levels.Count, Total(fetches));
        }

        // The batch path reads spilled pages on pool threads
        [Fact]
        public async Task SpilledPagesFetchedAsABatchAreCountedOncePerPage()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_batch", recorder);
            var tree = await Tree(stateManager, 300);
            var client = Client(tree);
            var census = await recorder.TakeCensusAsync("node1_tree");
            Assert.True(census.Levels.Count >= 3, census.Levels.Count.ToString());

            // The root's children are internal pages
            var root = (InternalNode<long, string, ListKeyContainer<long>>)(await client.GetValue(client.Metadata!.Root))!;
            var children = root.children.Count;
            var keys = new long[children];
            for (int i = 0; i < children; i++)
            {
                keys[i] = root.children[i];
            }
            root.Return();
            Assert.True(children >= 2, children.ToString());

            await EvictAll(stateManager);
            recorder.ResetFetches();

            var results = new IBPlusTreeNode?[children];
            await client.FetchUncachedBatchAsync(keys, results);
            foreach (var result in results)
            {
                Assert.NotNull(result);
                result!.Return();
            }

            var fetches = Assert.Single(recorder.GetFetches());
            Assert.True(fetches.Internal.SpillReads == children, Describe(fetches));
            Assert.Equal(children, Total(fetches));
        }

        // A fetch that first writes its checkpoint copy counts once
        [Fact]
        public async Task AFetchThatWritesItsCheckpointCopyFirstIsCountedOnce()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_commit_first", recorder);
            var tree = await Tree(stateManager, 150);
            var census = await recorder.TakeCensusAsync("node1_tree");
            // Spilled, so each owed page is copied raw first
            await EvictAll(stateManager);

            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int armed = 1;
            stateManager.PageWriteHookForTests = (name, key) =>
            {
                if (name != "node1_tree" || Interlocked.Exchange(ref armed, 0) == 0)
                {
                    return Task.CompletedTask;
                }
                blocked.TrySetResult();
                return release.Task;
            };
            try
            {
                var commit = tree.Commit();
                await blocked.Task.WaitAsync(TimeSpan.FromSeconds(30));
                recorder.ResetFetches();

                // Every page on this path still owes its checkpoint write
                var (found, value) = await tree.GetValue(75);
                Assert.True(found);
                Assert.Equal("75", value);

                var fetches = Assert.Single(recorder.GetFetches());
                Assert.True(census.Levels.Count == Total(fetches), Describe(fetches));
                // Each was copied raw from its spill, then read back
                Assert.True(census.Levels.Count == fetches.Leaf.PersistentReads + fetches.Internal.PersistentReads, Describe(fetches));
                Assert.Equal(census.Levels.Count, fetches.CheckpointCopyReads);

                release.TrySetResult();
                await commit;
            }
            finally
            {
                release.TrySetResult();
                stateManager.PageWriteHookForTests = null;
            }
        }

        // The same without a checkpoint: read from the spill file
        [Fact]
        public async Task EachEvictedPageOfAnUnwrittenTreeIsReadOnceFromItsSpill()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_exact_spill", recorder);
            var tree = await Tree(stateManager, 150);
            var census = await recorder.TakeCensusAsync("node1_tree");
            await EvictAll(stateManager);
            recorder.ResetFetches();

            await ReadAll(tree, 150);

            var fetches = Assert.Single(recorder.GetFetches());
            Assert.NotEqual(census.LeafPages, census.InternalPages);
            Assert.Equal(census.LeafPages, fetches.Leaf.SpillReads);
            Assert.Equal(census.InternalPages, fetches.Internal.SpillReads);
            Assert.Equal(0, fetches.Leaf.PersistentReads + fetches.Internal.PersistentReads);
            Assert.Equal(0, fetches.CheckpointCopyReads);
            Assert.Equal(150L * census.Levels.Count, Total(fetches));
        }

        [Fact]
        public async Task EachTreeHasItsOwnCounts()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_two", recorder);
            var first = await Tree(stateManager, 60, "first");
            await Tree(stateManager, 60, "second");
            await EvictAll(stateManager);
            recorder.ResetFetches();

            await ReadAll(first, 60);

            var fetches = recorder.GetFetches();
            Assert.Equal(["node1_first", "node1_second"], fetches.Select(x => x.Name));
            Assert.True(fetches[0].Leaf.SpillReads > 0, Describe(fetches[0]));
            Assert.Equal(0, Total(fetches[1]));
        }

        // A page: read, then a shared hit, then a direct hit
        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ACachedOnlyLookupCountsASharedHitByKind(bool leaf)
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager($"fetch_cached_only_{leaf}", recorder);
            var tree = await Tree(stateManager, 150);
            var client = Client(tree);
            long id = leaf ? client.Metadata!.Left : client.Metadata!.Root;
            await EvictAll(stateManager);
            recorder.ResetFetches();

            // Not cached: nothing to hold, nothing counted
            Assert.False(client.TryGetCachedValue(id, out _));
            Assert.Equal(0, Total(Assert.Single(recorder.GetFetches())));

            (await client.GetValue(id))!.Return();
            Assert.True(client.TryGetCachedValue(id, out var shared));
            shared!.Return();
            Assert.True(client.TryGetCachedValue(id, out var direct));
            direct!.Return();

            var fetches = Assert.Single(recorder.GetFetches());
            var mine = leaf ? fetches.Leaf : fetches.Internal;
            var other = leaf ? fetches.Internal : fetches.Leaf;
            Assert.True(mine.SpillReads == 1 && mine.SharedCacheHits == 1, Describe(fetches));
            Assert.Equal(0, other.Reads + other.SharedCacheHits);
            Assert.Equal(1, fetches.DirectHits);
        }

        [Fact]
        public async Task AnEphemeralTreeCountsItsFetches()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_ephemeral", recorder);
            var tree = await stateManager.GetOrCreateClient("node1").GetOrCreateEphemeralTree("tree", Options());
            for (int i = 0; i < 150; i++)
            {
                await tree.Upsert(i, $"{i}");
            }
            var census = await recorder.TakeCensusAsync("node1_tree");
            await EvictAll(stateManager);
            recorder.ResetFetches();

            await ReadAll(tree, 150);

            var fetches = Assert.Single(recorder.GetFetches());
            Assert.Equal(census.LeafPages, fetches.Leaf.SpillReads);
            Assert.Equal(census.InternalPages, fetches.Internal.SpillReads);
            Assert.Equal(150L * census.Levels.Count, Total(fetches));
        }

        // The tree asked for again takes over the counting
        [Fact]
        public async Task ATreeMadeAgainUnderItsNameIsTheOneCounted()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_again", recorder);
            await Tree(stateManager, 60);
            var again = await stateManager.GetOrCreateClient("node1").GetOrCreateTree("tree", Options());
            var census = await recorder.TakeCensusAsync("node1_tree");
            await EvictAll(stateManager);
            recorder.ResetFetches();

            await ReadAll(again, 60);

            var fetches = Assert.Single(recorder.GetFetches());
            Assert.Equal(census.LeafPages, fetches.Leaf.SpillReads);
            Assert.Equal(60L * census.Levels.Count, Total(fetches));
        }

        // Declined while the page owes its write, nothing counted
        [Fact]
        public async Task ACachedOnlyLookupOfAPageOwingItsWriteCountsNothing()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_cached_only_owed", recorder);
            var tree = await Tree(stateManager, 150);
            var client = Client(tree);
            long leaf = client.Metadata!.Left;
            long root = client.Metadata!.Root;
            // Both cached before the commit, nothing evicts them
            Assert.True(client.TryGetCachedValue(leaf, out var held));
            held!.Return();
            Assert.True(client.TryGetCachedValue(root, out held));
            held!.Return();

            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int armed = 1;
            stateManager.PageWriteHookForTests = (name, key) =>
            {
                if (name != "node1_tree" || Interlocked.Exchange(ref armed, 0) == 0)
                {
                    return Task.CompletedTask;
                }
                blocked.TrySetResult();
                return release.Task;
            };
            try
            {
                var commit = tree.Commit();
                await blocked.Task.WaitAsync(TimeSpan.FromSeconds(30));
                recorder.ResetFetches();

                Assert.False(client.TryGetCachedValue(leaf, out _));
                Assert.False(client.TryGetCachedValue(root, out _));
                var owed = Assert.Single(recorder.GetFetches());
                Assert.True(Total(owed) == 0 && owed.CheckpointCopyReads == 0, Describe(owed));

                release.TrySetResult();
                await commit;
            }
            finally
            {
                release.TrySetResult();
                stateManager.PageWriteHookForTests = null;
            }
        }

        // The commit walk copies each spilled page once, no fetch
        [Fact]
        public async Task ACommitOfASpilledTreeCountsOneCopyReadPerPage()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("fetch_commit_copies", recorder);
            var tree = await Tree(stateManager, 150);
            var census = await recorder.TakeCensusAsync("node1_tree");
            await EvictAll(stateManager);
            recorder.ResetFetches();

            await tree.Commit();
            await stateManager.CheckpointAsync();

            var fetches = Assert.Single(recorder.GetFetches());
            Assert.True(census.LeafPages + census.InternalPages == fetches.CheckpointCopyReads, $"{census.LeafPages}+{census.InternalPages} copies {fetches.CheckpointCopyReads}");
            Assert.True(Total(fetches) == 0, Describe(fetches));
        }

        // Single and batch: a read that fails is no fetch
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AFetchWhoseReadFailsIsNotCounted(bool batch)
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager($"fetch_fails_{batch}", recorder);
            var options = Options();
            var serializer = new FailingKeySerializer();
            options.KeySerializer = serializer;
            var tree = await stateManager.GetOrCreateClient("node1").GetOrCreateTree("tree", options);
            for (int i = 0; i < 300; i++)
            {
                await tree.Upsert(i, $"{i}");
            }
            var client = ((BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree).m_stateClient;
            var root = (InternalNode<long, string, ListKeyContainer<long>>)(await client.GetValue(client.Metadata!.Root))!;
            var keys = new long[] { root.children[0], root.children[1] };
            root.Return();
            await EvictAll(stateManager);
            recorder.ResetFetches();
            serializer.Fail = true;

            if (batch)
            {
                await Assert.ThrowsAnyAsync<Exception>(async () => await client.FetchUncachedBatchAsync(keys, new IBPlusTreeNode?[2]));
            }
            else
            {
                await Assert.ThrowsAnyAsync<Exception>(async () => await client.GetValue(keys[0]));
            }

            Assert.Equal(0, Total(Assert.Single(recorder.GetFetches())));
            serializer.Fail = false;
        }
    }
}
