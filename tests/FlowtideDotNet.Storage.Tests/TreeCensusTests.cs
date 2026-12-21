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
using FlowtideDotNet.Storage.Tests.BPlusTreeByteBased;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Diagnostics;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public class TreeCensusTests : IDisposable
    {
        private readonly List<IDisposable> _storages = new List<IDisposable>();

        public void Dispose()
        {
            foreach (var storage in _storages)
            {
                storage.Dispose();
            }
        }

        private sealed class TraversalBudgetExceededException : Exception { }

        private sealed class BoundedKeySerializer : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> inner = new(new LongSerializer());
            public int SerializeCalls { get; private set; }
            public int Limit { get; set; } = 32;
            public ListKeyContainer<long> CreateEmpty() => inner.CreateEmpty();
            public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => inner.Deserialize(ref reader);
            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);
            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);
            public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values)
            {
                if (++SerializeCalls >= Limit)
                {
                    throw new TraversalBudgetExceededException();
                }
                inner.Serialize(writer, values);
            }
        }

        private async Task<StateManagerSync<object>> CreateStateManager(string name, TreeDiagnosticsRecorder? recorder)
        {
            var storage = Storage(name);
            var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TreeDiagnostics = recorder
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await stateManager.InitializeAsync();
            return stateManager;
        }

        // The manager leaves a supplied storage to the test
        private FileCachePersistentStorage Storage(string name)
        {
            var storage = new FileCachePersistentStorage(new FileCacheOptions()
            {
                DirectoryPath = $"./data/temp/{name}"
            });
            _storages.Add(storage);
            return storage;
        }

        private static BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>> CountOptions()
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

        private static async Task<BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> CountTree(StateManagerSync<object> stateManager, int rows, string name = "tree")
        {
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await stateManager.GetOrCreateClient("node1").GetOrCreateTree(name, CountOptions());
            for (int i = 0; i < rows; i++)
            {
                await tree.Upsert(i, $"{i}");
            }
            return tree;
        }

        // Every page of the tree, read by another route
        private static async Task<List<(int depth, bool leaf, int keys, int children, int bytes, int rents)>> Pages<K, V, TKeyContainer, TValueContainer>(BPlusTree<K, V, TKeyContainer, TValueContainer> tree)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            var pages = new List<(int depth, bool leaf, int keys, int children, int bytes, int rents)>();
            var queue = new Queue<(long id, int depth)>();
            queue.Enqueue((tree.m_stateClient.Metadata!.Root, 0));
            while (queue.Count > 0)
            {
                var (id, depth) = queue.Dequeue();
                var node = (BaseNode<K, TKeyContainer>)(await tree.m_stateClient.GetValue(id))!;
                int children = 0;
                if (node is InternalNode<K, V, TKeyContainer> internalNode)
                {
                    children = internalNode.children.Count;
                    for (int i = 0; i < children; i++)
                    {
                        queue.Enqueue((internalNode.children[i], depth + 1));
                    }
                }
                int keys = node.keys.Count;
                int bytes = node.GetByteSize();
                node.Return();
                pages.Add((depth, children == 0, keys, children, bytes, node.RentCount));
            }
            return pages;
        }

        [Fact]
        public async Task ATreeOfOneLeafIsOneLevel()
        {
            using var stateManager = await CreateStateManager("census_one_leaf", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 5);

            var census = await tree.TakeCensusAsync("t", false);

            Assert.Equal(1, census.WalkedDepth);
            Assert.True(census.Balanced);
            var leaves = Assert.Single(census.Levels);
            Assert.Equal(0, leaves.Height);
            Assert.Equal(1, leaves.Pages);
            Assert.Equal(5, leaves.Keys);
            Assert.Equal(0, leaves.Children);
            Assert.Equal(5, census.Rows);
            Assert.Equal(0, census.InternalPages);
            Assert.True(leaves.SerializedBytes > 0);
        }

        [Fact]
        public async Task ATreeSplitOnceIsARootOverTwoLeaves()
        {
            using var stateManager = await CreateStateManager("census_one_split", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 10);

            var census = await tree.TakeCensusAsync("t", false);

            Assert.Equal(2, census.WalkedDepth);
            Assert.Equal(2, census.Levels.Count);
            Assert.Equal(2, census.Levels[0].Pages);
            Assert.Equal(10, census.Levels[0].Keys);
            Assert.Equal(5.0, census.Levels[0].Fanout);
            Assert.Equal(1, census.Levels[1].Height);
            Assert.Equal(1, census.Levels[1].Pages);
            Assert.Equal(1, census.Levels[1].Keys);
            Assert.Equal(2, census.Levels[1].Children);
            Assert.Equal(2.0, census.Levels[1].Fanout);
            Assert.Equal(1, census.InternalPages);
            Assert.Equal(2, census.LeafPages);
        }

        [Theory]
        [InlineData(100)]
        [InlineData(3000)]
        public async Task EveryLevelMatchesAWalkOfThePages(int rows)
        {
            using var stateManager = await CreateStateManager($"census_levels_{rows}", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, rows);

            var census = await tree.TakeCensusAsync("t", false);
            var pages = await Pages(tree);

            int depth = pages.Max(x => x.depth) + 1;
            Assert.True(depth >= 3);
            Assert.Equal(depth, census.WalkedDepth);
            Assert.Equal(depth, census.Levels.Count);
            Assert.True(census.Balanced);
            Assert.False(census.ByteBased);
            Assert.Equal(rows, census.Rows);
            for (int height = 0; height < depth; height++)
            {
                var level = census.Levels[height];
                var expected = pages.Where(x => x.depth == depth - 1 - height).ToList();
                Assert.Equal(height, level.Height);
                Assert.Equal(expected.Count, level.Pages);
                Assert.Equal(expected.Sum(x => (long)x.keys), level.Keys);
                Assert.Equal(expected.Sum(x => (long)x.children), level.Children);
                // Sized by key count: no byte sizes
                Assert.Equal(0, level.LogicalBytes);
                Assert.Equal(0, level.LargestPageBytes);
                Assert.Equal(0, level.SmallestPageBytes);
                Assert.True(level.SerializedBytes > 0);
                if (height > 0)
                {
                    // A level points at every page of the level under it
                    Assert.Equal(census.Levels[height - 1].Pages, level.Children);
                    Assert.Equal(level.Children - level.Pages, level.Keys);
                }
            }
            Assert.Equal(1, census.Levels[depth - 1].Pages);
            Assert.Equal(pages.Count(x => !x.leaf), census.InternalPages);
        }

        [Fact]
        public async Task TheWalkReturnsEveryPageItRents()
        {
            using var stateManager = await CreateStateManager("census_rents", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 500);

            await tree.TakeCensusAsync("t", false);

            // Only the cache holds each page afterwards
            var pages = await Pages(tree);
            Assert.All(pages, x => Assert.Equal(1, x.rents));
        }

        [Fact]
        public async Task TheWalkChangesNothingInTheTree()
        {
            using var stateManager = await CreateStateManager("census_no_change", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 500);
            var before = await Pages(tree);
            var metadata = tree.m_stateClient.Metadata;

            var first = await tree.TakeCensusAsync("t", false);
            var second = await tree.TakeCensusAsync("t", false);

            Assert.Same(metadata, tree.m_stateClient.Metadata);
            Assert.Equal(before, await Pages(tree));
            Assert.Equal(first.Levels.Select(x => (x.Pages, x.Keys, x.Children, x.LogicalBytes, x.SerializedBytes)), second.Levels.Select(x => (x.Pages, x.Keys, x.Children, x.LogicalBytes, x.SerializedBytes)));
            for (int i = 0; i < 500; i++)
            {
                var (found, value) = await tree.GetValue(i);
                Assert.True(found);
                Assert.Equal($"{i}", value);
            }
        }

        [Fact]
        public async Task AByteBasedTreeReportsPagesAgainstItsPageSize()
        {
            using var stateManager = await CreateStateManager("census_bytes", new TreeDiagnosticsRecorder());
            var tree = (BPlusTree<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>)await stateManager.GetOrCreateClient("node1")
                .GetOrCreateTree("tree", new BPlusTreeOptions<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>()
                {
                    BucketSize = 8,
                    Comparer = new ListWithSizeComparer(new LongComparer()),
                    KeySerializer = new ListKeyWithSizeSerializer(17000),
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    UseByteBasedPageSizes = true,
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
            for (int i = 0; i < 400; i++)
            {
                await tree.Upsert(new KeyValuePair<long, long>(i, 1000), $"{i}");
            }

            var census = await tree.TakeCensusAsync("t", false);
            var pages = await Pages(tree);

            Assert.True(census.ByteBased);
            Assert.Equal(tree.m_options.PageSizeBytes!.Value, census.PageSizeBytes);
            Assert.True(census.WalkedDepth >= 2);
            Assert.Equal(400, census.Rows);
            int depth = pages.Max(x => x.depth) + 1;
            for (int height = 0; height < depth; height++)
            {
                var expected = pages.Where(x => x.depth == depth - 1 - height).ToList();
                Assert.Equal(expected.Sum(x => (long)x.bytes), census.Levels[height].LogicalBytes);
                Assert.Equal(expected.Max(x => (long)x.bytes), census.Levels[height].LargestPageBytes);
                Assert.Equal(expected.Min(x => (long)x.bytes), census.Levels[height].SmallestPageBytes);
            }
            Assert.Equal(pages.Where(x => !x.leaf).Sum(x => (long)x.bytes), census.InternalLogicalBytes);
            Assert.Equal(pages.Count(x => x.bytes > census.PageSizeBytes), census.Levels.Sum(x => x.PagesOverPageSize));
            // The last leaf is not under the minimum for its bytes
            long lastId = tree.m_stateClient.Metadata!.Left;
            int lastBytes = 0;
            int lastKeys = 0;
            while (lastId != 0)
            {
                var leaf = (LeafNode<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>)(await tree.m_stateClient.GetValue(lastId))!;
                lastBytes = leaf.GetByteSize();
                lastKeys = leaf.keys.Count;
                lastId = leaf.next;
                leaf.Return();
            }
            int spared = lastBytes <= census.PageSizeBytes / 3 && lastKeys >= 4 ? 1 : 0;
            Assert.Equal(pages.Count(x => x.depth > 0 && (x.bytes <= census.PageSizeBytes / 3 || x.keys < 4)) - spared, census.Levels.Sum(x => x.PagesUnderMinimum));
            double fill = census.Levels[0].Fill(census.PageSizeBytes);
            Assert.InRange(fill, 0.3, 1.0);
        }

        [Fact]
        public async Task ARecorderListsTheTreesOfItsStateManager()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("census_recorder", recorder);
            await CountTree(stateManager, 10, "a");
            await CountTree(stateManager, 3, "b");

            Assert.Equal(new[] { "node1_a", "node1_b" }, recorder.TreeNames);
            var census = await recorder.TakeCensusAsync();

            Assert.Equal(new[] { "node1_a", "node1_b" }, census.Select(x => x.Name));
            Assert.Equal(new long[] { 10, 3 }, census.Select(x => x.Rows));
            Assert.All(census, x => Assert.False(x.Ephemeral));
        }

        [Fact]
        public async Task RecorderDropsRetiredTreesBeforePageIdsAreReused()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("census_restart_ids", recorder);
            var retired = await CountTree(stateManager, 5, "a");
            long retiredRoot = retired.m_stateClient.Metadata!.Root;

            stateManager.Dispose();
            await stateManager.InitializeAsync();
            var current = await CountTree(stateManager, 3, "b");
            Assert.Equal(retiredRoot, current.m_stateClient.Metadata!.Root);

            var census = await recorder.TakeCensusAsync();

            Assert.Equal(new[] { ("node1_b", 3L) }, census.Select(x => (x.Name, x.Rows)));
        }

        [Fact]
        public async Task ReopeningKeepsThePersistedPageSizeInTheCensus()
        {
            using var stateManager = await CreateStateManager("census_reopen_size", null);
            var manager = stateManager.GetOrCreateClient("node1");
            BPlusTreeOptions<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>> Options(int size) => new()
            {
                BucketSize = 8,
                PageSizeBytes = size,
                Comparer = new ListWithSizeComparer(new LongComparer()),
                KeySerializer = new ListKeyWithSizeSerializer(1),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                UseByteBasedPageSizes = true,
                MemoryAllocator = GlobalMemoryManager.Instance
            };
            var original = (BPlusTree<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>)await manager.GetOrCreateTree("tree", Options(32768));
            for (int i = 0; i < 40; i++)
            {
                await original.Upsert(new KeyValuePair<long, long>(i, 1000), $"{i}");
            }
            var before = await original.TakeCensusAsync("t", false);

            var reopened = (BPlusTree<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>)await manager.GetOrCreateTree("tree", Options(65536));
            Assert.Equal(32768, reopened.m_stateClient.Metadata!.PageSizeBytes);
            var after = await reopened.TakeCensusAsync("t", false);

            Assert.Equal(before.PageSizeBytes, after.PageSizeBytes);
            Assert.Equal(before.Levels[0].Fill(before.PageSizeBytes), after.Levels[0].Fill(after.PageSizeBytes));
        }

        [Fact]
        public async Task ACensusRejectsACycleBeforeItsTraversalBudgetIsExhausted()
        {
            using var stateManager = await CreateStateManager("census_cycle_budget", null);
            var serializer = new BoundedKeySerializer();
            var options = CountOptions();
            options.KeySerializer = serializer;
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await stateManager.GetOrCreateClient("node1").GetOrCreateTree("tree", options);
            var client = tree.m_stateClient;
            var root = new InternalNode<long, string, ListKeyContainer<long>>(client.GetNewPageId(), serializer.CreateEmpty(), GlobalMemoryManager.Instance);
            root.children.Add(root.Id);
            client.AddOrUpdate(root.Id, root);
            client.Metadata = client.Metadata!.UpdateRootAndDepth(root.Id, 1);

            var exception = await Record.ExceptionAsync(() => tree.TakeCensusAsync("t", false).AsTask());

            Assert.NotNull(exception);
            Assert.IsNotType<TraversalBudgetExceededException>(exception);
            Assert.Equal(1, root.RentCount);
        }

        [Fact]
        public async Task WrittenBytesAreWhatThePageSerializerWrites()
        {
            using var stateManager = await CreateStateManager("census_written", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 300);
            var serializer = new BPlusTreeSerializer<long, string, ListKeyContainer<long>, ListValueContainer<string>>(tree.m_options.KeySerializer, tree.m_options.ValueSerializer, GlobalMemoryManager.Instance);
            long leafBytes = 0;
            long internalBytes = 0;
            var queue = new Queue<long>();
            queue.Enqueue(tree.m_stateClient.Metadata!.Root);
            while (queue.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(queue.Dequeue()))!;
                var written = new System.Buffers.ArrayBufferWriter<byte>();
                serializer.Serialize(written, node);
                if (node is InternalNode<long, string, ListKeyContainer<long>> internalNode)
                {
                    internalBytes += written.WrittenCount;
                    for (int i = 0; i < internalNode.children.Count; i++)
                    {
                        queue.Enqueue(internalNode.children[i]);
                    }
                }
                else
                {
                    leafBytes += written.WrittenCount;
                }
                node.Return();
            }

            var census = await tree.TakeCensusAsync("t", false);

            Assert.Equal(leafBytes, census.Levels[0].SerializedBytes);
            Assert.Equal(internalBytes, census.Levels.Skip(1).Sum(x => x.SerializedBytes));
        }


        [Fact]
        public async Task OneTreeIsCountedByItsNameAndHandedOutForItsPages()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("census_by_name", recorder);
            var a = await CountTree(stateManager, 10, "a");
            await CountTree(stateManager, 3, "b");

            Assert.Equal(3, (await recorder.TakeCensusAsync("node1_b")).Rows);
            Assert.True(recorder.TryGetTree("node1_a", out var tree));
            Assert.Same(a, tree);
            Assert.False(recorder.TryGetTree("node1_c", out _));
            var missing = await Assert.ThrowsAsync<InvalidOperationException>(() => recorder.TakeCensusAsync("node1_c"));
            Assert.Contains("node1_c", missing.Message);
        }

        [Fact]
        public async Task ACensusByNameHonoursACancelledToken()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("census_by_name_cancel", recorder);
            await CountTree(stateManager, 3, "a");
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();

            // Checked before the name is looked up
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => recorder.TakeCensusAsync("node1_a", cancellation.Token));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => recorder.TakeCensusAsync("node1_missing", cancellation.Token));
        }

        [Fact]
        public async Task ACancelledWalkStopsAndReturnsItsRents()
        {
            using var stateManager = await CreateStateManager("census_cancel", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 500);
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();

            await Assert.ThrowsAsync<OperationCanceledException>(async () => await tree.TakeCensusAsync("t", false, cancellation.Token));

            Assert.All(await Pages(tree), x => Assert.Equal(1, x.rents));
        }

        [Fact]
        public async Task ATreeIsMadeAndCountedWithoutARecorder()
        {
            using var stateManager = await CreateStateManager("census_no_recorder", null);
            var tree = await CountTree(stateManager, 10);

            Assert.Null(stateManager.TreeDiagnostics);
            Assert.Equal(10, (await tree.TakeCensusAsync("t", false)).Rows);
        }

        private static async Task<BPlusTree<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>> SizedTree(StateManagerSync<object> stateManager)
        {
            return (BPlusTree<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>)await stateManager.GetOrCreateClient("node1")
                .GetOrCreateTree("sized", new BPlusTreeOptions<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>()
                {
                    BucketSize = 8,
                    Comparer = new ListWithSizeComparer(new LongComparer()),
                    KeySerializer = new ListKeyWithSizeSerializer(17000),
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    UseByteBasedPageSizes = true,
                    MemoryAllocator = GlobalMemoryManager.Instance
                });
        }

        // A leaf in the cache, one key per byte size
        private static long Leaf(BPlusTree<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>> tree, long firstKey, params long[] sizes)
        {
            var id = tree.m_stateClient.GetNewPageId();
            var keys = new ListKeyContainerWithSize(1);
            var values = new ListValueContainer<string>();
            for (int i = 0; i < sizes.Length; i++)
            {
                keys.Add(new KeyValuePair<long, long>(firstKey + i, sizes[i]));
                values.Insert(i, $"{firstKey + i}");
            }
            tree.m_stateClient.AddOrUpdate(id, new LeafNode<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>(id, keys, values));
            return id;
        }

        // An internal page put in the cache, small separators
        private static InternalNode<KeyValuePair<long, long>, string, ListKeyContainerWithSize> Internal(BPlusTree<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>> tree, long id, params long[] children)
        {
            var node = new InternalNode<KeyValuePair<long, long>, string, ListKeyContainerWithSize>(id, new ListKeyContainerWithSize(1), GlobalMemoryManager.Instance);
            for (int i = 0; i < children.Length; i++)
            {
                node.children.Add(children[i]);
                if (i > 0)
                {
                    node.keys.Add(new KeyValuePair<long, long>(i * 100, 10));
                }
            }
            tree.m_stateClient.AddOrUpdate(id, node);
            return node;
        }


        [Fact]
        public async Task ASmallCacheGivesTheSameCountsAndReturnsEveryRent()
        {
            using var large = await CreateStateManager("census_cache_large", null);
            var expected = await (await CountTree(large, 3000)).TakeCensusAsync("t", false);
            var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 50,
                MinCachePageCount = 0,
                PersistentStorage = Storage("census_cache_small")
            }, NullLoggerFactory.Instance, new Meter("census_cache_small"), "census_cache_small", GlobalMemoryManager.Instance);
            using var _ = stateManager;
            await stateManager.InitializeAsync();
            var tree = await CountTree(stateManager, 3000);
            await stateManager.CheckpointAsync();

            var census = await tree.TakeCensusAsync("t", false);

            Assert.True(tree.CacheMisses > 0);
            Assert.Equal(expected.Levels.Select(x => (x.Pages, x.Keys, x.Children, x.SerializedBytes)), census.Levels.Select(x => (x.Pages, x.Keys, x.Children, x.SerializedBytes)));
            var pages = await Pages(tree);
            Assert.All(pages, x => Assert.InRange(x.rents, 0, 1));
        }

        [Fact]
        public async Task AWalkThatFailsOnAMissingPageReturnsWhatItRented()
        {
            using var stateManager = await CreateStateManager("census_missing_page", null);
            var tree = await SizedTree(stateManager);
            var leaf = Leaf(tree, 0, 100, 100);
            var rootId = tree.m_stateClient.GetNewPageId();
            // The second child was never written
            var root = Internal(tree, rootId, leaf, rootId + 1000);
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(rootId, 1);

            await Assert.ThrowsAnyAsync<Exception>(async () => await tree.TakeCensusAsync("t", false));

            Assert.Equal(1, root.RentCount);
            var leafNode = (BaseNode<KeyValuePair<long, long>, ListKeyContainerWithSize>)(await tree.m_stateClient.GetValue(leaf))!;
            leafNode.Return();
            Assert.Equal(1, leafNode.RentCount);
        }

        [Fact]
        public async Task AByteBasedTreeWalksOneLevelMoreThanItsMetadataDepth()
        {
            using var stateManager = await CreateStateManager("census_metadata_depth", null);
            var tree = await SizedTree(stateManager);
            for (int i = 0; i < 2000; i++)
            {
                await tree.Upsert(new KeyValuePair<long, long>(i, 1000), $"{i}");
            }

            var census = await tree.TakeCensusAsync("t", false);

            Assert.True(census.WalkedDepth >= 3);
            // Metadata counts a single leaf as depth 0
            Assert.Equal(census.MetadataDepth + 1, census.WalkedDepth);
        }

        [Fact]
        public async Task AWalkOfACyclicTreeEndsWithAnError()
        {
            using var stateManager = await CreateStateManager("census_cycle", null);
            var tree = await SizedTree(stateManager);
            var leaf = Leaf(tree, 0, 100, 100);
            var rootId = tree.m_stateClient.GetNewPageId();
            // A damaged root that points back at itself
            var root = Internal(tree, rootId, leaf, rootId);
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(rootId, 1);

            var census = Task.Run(async () => await tree.TakeCensusAsync("t", false));
            // Long enough for a loaded machine, a looping walk never ends
            bool ended = await Task.WhenAny(census, Task.Delay(TimeSpan.FromSeconds(10))) == census;
            // Break the cycle under the page lock
            root.EnterWriteLock();
            try
            {
                root.children.Update(1, leaf);
            }
            finally
            {
                root.ExitWriteLock();
            }
            Exception? error = null;
            try
            {
                await census;
            }
            catch (Exception e)
            {
                error = e;
            }

            Assert.True(ended, "The walk of a cyclic tree did not end");
            Assert.IsType<InvalidOperationException>(error);
        }

        [Fact]
        public async Task PagesUnderMinimumFollowTheTreesMergeRule()
        {
            using var stateManager = await CreateStateManager("census_merge_rule", null);
            var tree = await SizedTree(stateManager);
            int minimum = tree.byteMinSize;
            // Logical bytes are the key sizes less one, values count -1
            var atMinimum = Leaf(tree, 0, 2730, 2731, 2731, minimum - 8191);
            var fewKeys = Leaf(tree, 100, 5000, 5000, 5000);
            var full = Leaf(tree, 200, 2000, 2000, 2000, 2000, 2000, 2000, 2000, 2000);
            // The last leaf is not merged for its bytes
            var last = Leaf(tree, 300, 100, 100, 100, 100, 100);
            var rootId = tree.m_stateClient.GetNewPageId();
            Internal(tree, rootId, atMinimum, fewKeys, full, last);
            var chain = new[] { atMinimum, fewKeys, full, last };
            for (int i = 0; i < chain.Length - 1; i++)
            {
                var page = (LeafNode<KeyValuePair<long, long>, string, ListKeyContainerWithSize, ListValueContainer<string>>)(await tree.m_stateClient.GetValue(chain[i]))!;
                page.next = chain[i + 1];
                page.Return();
            }
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(rootId, 1);

            var census = await tree.TakeCensusAsync("t", false);

            Assert.Equal(minimum, (await Pages(tree)).Single(x => x.leaf && x.keys == 4).bytes);
            // Merged at or under the minimum, or under four keys
            Assert.Equal(2, census.Levels[0].PagesUnderMinimum);
        }

        [Fact]
        public async Task OversizedPagesAreJudgedAtThePageSizeTheTreeSplitsAt()
        {
            using var stateManager = await CreateStateManager("census_metadata_page_size", null);
            var tree = await SizedTree(stateManager);
            var leaf = Leaf(tree, 0, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000, 1000);
            // Restored state keeps the page size it was written with
            var metadata = tree.m_stateClient.Metadata!;
            tree.m_stateClient.Metadata = BPlusTreeMetadata.Create(metadata.BucketLength, leaf, leaf, 16 * 1024, new List<long>(), new List<long>(), 0);

            var census = await tree.TakeCensusAsync("t", false);

            Assert.Equal(16 * 1024, census.PageSizeBytes);
            Assert.Equal(1, census.Levels[0].PagesOverPageSize);
        }
        [Fact]
        public async Task DisposingAndRestartingStateManagerDropsDisposedTreesFromRecorder()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("census_dispose_restart", recorder);
            await CountTree(stateManager, 10, "a");
            await CountTree(stateManager, 5, "b");

            stateManager.Dispose();
            await stateManager.InitializeAsync();
            await CountTree(stateManager, 3, "a");

            Assert.Equal(new[] { "node1_a" }, recorder.TreeNames);
            var census = await recorder.TakeCensusAsync();
            var only = Assert.Single(census);
            Assert.Equal("node1_a", only.Name);
            Assert.Equal(3, only.Rows);
        }

        [Fact]
        public async Task AnInProcessResetDropsTheListedTrees()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("census_inprocess_reset", recorder);
            var ephem = await stateManager.GetOrCreateClient("node1").GetOrCreateEphemeralTree("ephem", CountOptions());
            for (int i = 0; i < 5; i++)
            {
                await ephem.Upsert(i, $"{i}");
            }

            await stateManager.InitializeAsync();

            var census = await recorder.TakeCensusAsync();
            Assert.Empty(census);
        }

        [Fact]
        public async Task AnEphemeralTreeIsListedAsEphemeral()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("census_ephemeral_flag", recorder);
            var ephem = await stateManager.GetOrCreateClient("node1").GetOrCreateEphemeralTree("ephem", CountOptions());
            for (int i = 0; i < 5; i++)
            {
                await ephem.Upsert(i, $"{i}");
            }
            await CountTree(stateManager, 3, "kept");

            var census = await recorder.TakeCensusAsync();

            Assert.Equal(new[] { ("node1_ephem", true, 5L), ("node1_kept", false, 3L) }, census.Select(x => (x.Name, x.Ephemeral, x.Rows)));
        }

        [Fact]
        public async Task AChildlessRootIsCountedAsDamaged()
        {
            using var stateManager = await CreateStateManager("census_empty_internal", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 1);
            var emptyInternalId = tree.m_stateClient.GetNewPageId();
            var emptyInternal = new InternalNode<long, string, ListKeyContainer<long>>(
                emptyInternalId,
                tree.m_options.KeySerializer.CreateEmpty(),
                tree.m_options.MemoryAllocator);
            tree.m_stateClient.AddOrUpdate(emptyInternalId, emptyInternal);
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(emptyInternalId, tree.m_stateClient.Metadata.Depth);

            var census = await tree.TakeCensusAsync("damaged", false);

            Assert.False(census.Balanced);
            Assert.Equal(0, census.Rows);
        }

        [Fact]
        public async Task AnUnbalancedTreeCountsEveryLeafOnceAndNoLeafAsInternal()
        {
            using var stateManager = await CreateStateManager("census_unbalanced_rows", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 1);

            LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>> MakeLeaf(int start, int count)
            {
                var id = tree.m_stateClient.GetNewPageId();
                var keys = tree.m_options.KeySerializer.CreateEmpty();
                var vals = tree.m_options.ValueSerializer.CreateEmpty();
                for (int i = 0; i < count; i++)
                {
                    keys.Insert(i, start + i);
                    vals.Insert(i, $"{start + i}");
                }
                var leaf = new LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>(id, keys, vals);
                tree.m_stateClient.AddOrUpdate(id, leaf);
                return leaf;
            }

            var shallowLeaf = MakeLeaf(0, 5);
            var deepLeaf1 = MakeLeaf(10, 3);
            var deepLeaf2 = MakeLeaf(20, 4);

            var midId = tree.m_stateClient.GetNewPageId();
            var midKeys = tree.m_options.KeySerializer.CreateEmpty();
            midKeys.Insert(0, 12);
            var mid = new InternalNode<long, string, ListKeyContainer<long>>(midId, midKeys, tree.m_options.MemoryAllocator);
            mid.children.Add(deepLeaf1.Id);
            mid.children.Add(deepLeaf2.Id);
            tree.m_stateClient.AddOrUpdate(midId, mid);

            var rootId = tree.m_stateClient.GetNewPageId();
            var rootKeys = tree.m_options.KeySerializer.CreateEmpty();
            rootKeys.Insert(0, 4);
            var root = new InternalNode<long, string, ListKeyContainer<long>>(rootId, rootKeys, tree.m_options.MemoryAllocator);
            root.children.Add(shallowLeaf.Id);
            root.children.Add(midId);
            tree.m_stateClient.AddOrUpdate(rootId, root);

            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(rootId, 2);

            var census = await tree.TakeCensusAsync("unbalanced", false);

            Assert.False(census.Balanced);
            Assert.Equal(12, census.Rows);
            Assert.Equal(3, census.LeafPages);
            Assert.Equal(2, census.InternalPages);
        }

        [Fact]
        public async Task OversizedPagesWithFewKeysFollowTheTreesSplitRule()
        {
            using var stateManager = await CreateStateManager("census_split_rule", null);
            var tree = await SizedTree(stateManager);
            // Bulk inserts keep 16 keys whole, not 17
            var sixteen = Leaf(tree, 0, Enumerable.Repeat(3000L, 16).ToArray());
            var seventeen = Leaf(tree, 100, Enumerable.Repeat(3000L, 17).ToArray());
            var children = new List<long> { sixteen, seventeen };
            for (int i = 0; i < 15; i++)
            {
                children.Add(Leaf(tree, 1000 + i * 100, Enumerable.Repeat(100L, 8).ToArray()));
            }
            // An internal page of 16 large separators is not split
            var rootId = tree.m_stateClient.GetNewPageId();
            var root = new InternalNode<KeyValuePair<long, long>, string, ListKeyContainerWithSize>(rootId, new ListKeyContainerWithSize(1), GlobalMemoryManager.Instance);
            for (int i = 0; i < children.Count; i++)
            {
                root.children.Add(children[i]);
                if (i > 0)
                {
                    root.keys.Add(new KeyValuePair<long, long>(i * 100, 3000));
                }
            }
            tree.m_stateClient.AddOrUpdate(rootId, root);
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(rootId, 1);

            var census = await tree.TakeCensusAsync("t", false);

            Assert.True(census.DepthAgrees);
            Assert.Equal(2, census.Levels[0].PagesOverPageSize);
            Assert.Equal(1, census.Levels[0].PagesOverPageSizeWithFewKeys);
            Assert.Equal(1, census.Levels[1].PagesOverPageSize);
            Assert.Equal(1, census.Levels[1].PagesOverPageSizeWithFewKeys);

            // Metadata that disagrees with the walk is shown
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(rootId, 3);
            Assert.False((await tree.TakeCensusAsync("t", false)).DepthAgrees);
        }

        [Fact]
        public async Task ALeafOfSeventeenKeysIsNotCountedAsFewKeys()
        {
            using var stateManager = await CreateStateManager("census_root_leaf_split_rule", null);
            var tree = await SizedTree(stateManager);
            var sixteen = Leaf(tree, 0, Enumerable.Repeat(3000L, 16).ToArray());
            var seventeen = Leaf(tree, 100, Enumerable.Repeat(3000L, 17).ToArray());

            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(sixteen, 0);
            var atSixteen = await tree.TakeCensusAsync("t", false);
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(seventeen, 0);
            var atSeventeen = await tree.TakeCensusAsync("t", false);

            Assert.Equal((1L, 1L), (atSixteen.Levels[0].PagesOverPageSize, atSixteen.Levels[0].PagesOverPageSizeWithFewKeys));
            Assert.Equal((1L, 0L), (atSeventeen.Levels[0].PagesOverPageSize, atSeventeen.Levels[0].PagesOverPageSizeWithFewKeys));
        }


        [Fact]
        public async Task EveryStopDropsTheTreesNotOnlyTheFirst()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var stateManager = await CreateStateManager("census_second_stop", recorder);
            await CountTree(stateManager, 3, "a");
            stateManager.Dispose();
            await stateManager.InitializeAsync();
            await CountTree(stateManager, 4, "a");

            // The second stop of a restarted stream
            stateManager.Dispose();

            Assert.Empty(recorder.TreeNames);
            Assert.Empty(await recorder.TakeCensusAsync());
        }

        // Runs an action on each page the census serializes
        private sealed class HookedKeySerializer : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> inner = new(new LongSerializer());
            public int Calls { get; private set; }
            public Action? OnSerialize { get; set; }
            public ListKeyContainer<long> CreateEmpty() => inner.CreateEmpty();
            public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => inner.Deserialize(ref reader);
            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => inner.InitializeAsync(context);
            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => inner.CheckpointAsync(context);
            public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values)
            {
                Calls++;
                OnSerialize?.Invoke();
                inner.Serialize(writer, values);
            }
        }

        private static async Task<(BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, HookedKeySerializer serializer)> HookedTree(StateManagerSync<object> stateManager, int rows)
        {
            var serializer = new HookedKeySerializer();
            var options = CountOptions();
            options.KeySerializer = serializer;
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await stateManager.GetOrCreateClient("node1").GetOrCreateTree("hooked", options);
            for (int i = 0; i < rows; i++)
            {
                await tree.Upsert(i, $"{i}");
            }
            return (tree, serializer);
        }

        [Fact]
        public async Task AChildlessInternalPageBesideFullLeavesIsNotBalanced()
        {
            using var stateManager = await CreateStateManager("census_childless_middle", null);
            var tree = await SizedTree(stateManager);
            var left = Leaf(tree, 0, 100, 100);
            var right = Leaf(tree, 100, 100, 100);
            var middleId = tree.m_stateClient.GetNewPageId();
            Internal(tree, middleId, left, right);
            // A damaged internal page with no children
            var emptyId = tree.m_stateClient.GetNewPageId();
            Internal(tree, emptyId);
            var rootId = tree.m_stateClient.GetNewPageId();
            Internal(tree, rootId, emptyId, middleId);
            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(rootId, 2);

            var census = await tree.TakeCensusAsync("t", false);

            Assert.False(census.Balanced);
            Assert.Equal(4, census.Rows);
            Assert.Equal(2, census.LeafPages);
            Assert.Equal(3, census.InternalPages);
        }

        [Fact]
        public async Task AnEmptyRecorderHonoursACancelledToken()
        {
            var recorder = new TreeDiagnosticsRecorder();
            using var cancellation = new CancellationTokenSource();
            cancellation.Cancel();

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => recorder.TakeCensusAsync(cancellation.Token));
        }

        [Fact]
        public async Task AWalkCancelledAfterItsFirstPageReturnsEveryRent()
        {
            using var stateManager = await CreateStateManager("census_cancel_mid_walk", null);
            var (tree, serializer) = await HookedTree(stateManager, 500);
            using var cancellation = new CancellationTokenSource();
            serializer.OnSerialize = cancellation.Cancel;

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () => await tree.TakeCensusAsync("t", false, cancellation.Token));

            Assert.Equal(1, serializer.Calls);
            Assert.All(await Pages(tree), x => Assert.Equal(1, x.rents));
        }

        [Fact]
        public async Task ATreeChangedDuringTheWalkIsAnError()
        {
            using var stateManager = await CreateStateManager("census_changed_mid_walk", null);
            var (tree, serializer) = await HookedTree(stateManager, 500);
            var client = tree.m_stateClient;
            // A write that replaces the metadata while pages are counted
            serializer.OnSerialize = () =>
            {
                serializer.OnSerialize = null;
                client.Metadata = client.Metadata!.UpdateRootAndDepth(client.Metadata.Root, client.Metadata.Depth);
            };

            var error = await Record.ExceptionAsync(async () => await tree.TakeCensusAsync("t", false));

            Assert.IsType<InvalidOperationException>(error);
            Assert.Contains("changed", error!.Message);
            Assert.All(await Pages(tree), x => Assert.Equal(1, x.rents));
        }

        [Fact]
        public async Task ATreeSizedByKeyCountKeepsADepthThatAgreesWithTheWalk()
        {
            using var stateManager = await CreateStateManager("census_count_depth", new TreeDiagnosticsRecorder());
            var tree = await CountTree(stateManager, 500);

            var census = await tree.TakeCensusAsync("t", false);
            Assert.True(census.WalkedDepth >= 3, census.WalkedDepth.ToString());
            Assert.Equal(census.WalkedDepth - 1, census.MetadataDepth);
            Assert.True(census.DepthAgrees);

            // Emptied again, a single leaf at depth 0
            for (int i = 0; i < 500; i++)
            {
                await tree.Delete(i);
            }
            census = await tree.TakeCensusAsync("t", false);
            Assert.Equal(0, census.MetadataDepth);
            Assert.True(census.DepthAgrees);

            tree.m_stateClient.Metadata = tree.m_stateClient.Metadata!.UpdateRootAndDepth(tree.m_stateClient.Metadata.Root, 2);
            Assert.False((await tree.TakeCensusAsync("t", false)).DepthAgrees);
        }

    }
}
