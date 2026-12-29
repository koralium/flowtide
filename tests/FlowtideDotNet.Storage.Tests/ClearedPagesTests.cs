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

using FlowtideDotNet.Storage.AppendTree;
using FlowtideDotNet.Storage.AppendTree.Internal;
using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Queue;
using FlowtideDotNet.Storage.Queue.Internal;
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
    using Tree = IBPlusTree<long, long, ListKeyContainer<long>, ListValueContainer<long>>;
    using TreeNodes = BPlusTree<long, long, ListKeyContainer<long>, ListValueContainer<long>>;

    // A cleared structure's stored pages go at the next checkpoint
    public class ClearedPagesTests : IDisposable
    {
        private readonly MemoryFileProvider _files = new MemoryFileProvider();
        // A closed storage empties the files, so they close last
        private readonly List<ReservoirPersistentStorage> _storages = new List<ReservoirPersistentStorage>();
        private ReservoirPersistentStorage _storage = null!;
        private BackgroundCommitTests.RecordingStorage _recording = null!;
        private StateManagerSync<string>? _manager;

        public void Dispose()
        {
            _manager?.Dispose();
            foreach (var storage in _storages)
            {
                storage.Dispose();
            }
        }

        // Called again: a restart on the same files
        private async Task Open(bool backgroundCommit = true, int cachePageCount = 100000)
        {
            _manager?.Dispose();
            _storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = _files });
            _storages.Add(_storage);
            _recording = new BackgroundCommitTests.RecordingStorage(_storage);
            _manager = new StateManagerSync<string>(new StateManagerOptions()
            {
                CachePageCount = cachePageCount,
                MinCachePageCount = Math.Min(cachePageCount, 100),
                BackgroundCommit = backgroundCommit,
                PersistentStorage = _recording
            }, NullLoggerFactory.Instance, new Meter("cleared_pages"), "cleared_pages", GlobalMemoryManager.Instance);
            await _manager.InitializeAsync();
        }

        private static BPlusTreeOptions<long, long, ListKeyContainer<long>, ListValueContainer<long>> Options(IBPlusTreeKeySerializer<long, ListKeyContainer<long>>? keySerializer = null, IBplusTreeValueSerializer<long, ListValueContainer<long>>? valueSerializer = null)
        {
            return new BPlusTreeOptions<long, long, ListKeyContainer<long>, ListValueContainer<long>>()
            {
                BucketSize = 8,
                Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                KeySerializer = keySerializer ?? new KeyListSerializer<long>(new LongSerializer()),
                ValueSerializer = valueSerializer ?? new ValueListSerializer<long>(new LongSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance
            };
        }

        private ValueTask<Tree> OpenTree(string name = "tree")
        {
            return _manager!.GetOrCreateClient("node").GetOrCreateTree(name, Options());
        }

        private ValueTask<IAppendTree<long, long, ListKeyContainer<long>, ListValueContainer<long>>> OpenAppendTree()
        {
            return _manager!.GetOrCreateClient("node").GetOrCreateAppendTree("append", Options());
        }

        private ValueTask<IFlowtideQueue<long, PrimitiveListValueContainer<long>>> OpenQueue()
        {
            return _manager!.GetOrCreateClient("node").GetOrCreateQueue("queue", new FlowtideQueueOptions<long, PrimitiveListValueContainer<long>>()
            {
                MemoryAllocator = GlobalMemoryManager.Instance,
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                PageSizeBytes = 64
            });
        }

        private static async Task Fill(Tree tree, int from, int to)
        {
            for (int i = from; i < to; i++)
            {
                await tree.Upsert(i, i);
            }
        }

        private async Task Checkpoint(Func<ValueTask> commit)
        {
            await commit();
            await _manager!.CheckpointAsync();
        }

        // The session of the structure opened last
        private BackgroundCommitTests.RecordingSession LastSession => _recording.Sessions[^1];

        private static Action<long> FailOn(int call)
        {
            int calls = 0;
            return _ =>
            {
                if (Interlocked.Increment(ref calls) == call)
                {
                    throw new IOException("Injected failure");
                }
            };
        }

        // Rents on top of the cache's own
        private int HeldRents()
        {
            int held = 0;
            for (long id = 0; id < _manager!.NextPageId; id++)
            {
                if (_manager.TryPeekCacheEntry(id, out var entry))
                {
                    held += entry.Value.RentCount - 1;
                }
            }
            return held;
        }

        // Every stored page but the manager's and the clients' own
        private List<long> StoredPages(params long[] metadataPages)
        {
            return _storage.PageFileLocationsForTests.Keys.Where(id => id != 1 && !metadataPages.Contains(id)).Order().ToList();
        }

        private static Task<List<long>> PagesOf<TMetadata>(IStateClient<IBPlusTreeNode, TMetadata> client, long root)
        {
            return PagesOf<ListKeyContainer<long>, TMetadata>(client, root);
        }

        private static async Task<List<long>> PagesOf<TKeyContainer, TMetadata>(IStateClient<IBPlusTreeNode, TMetadata> client, long root)
            where TKeyContainer : IKeyContainer<long>
        {
            var pages = new List<long>();
            var pending = new Stack<long>();
            pending.Push(root);
            while (pending.Count > 0)
            {
                var id = pending.Pop();
                pages.Add(id);
                var node = (await client.GetValue(id))!;
                if (node is InternalNode<long, long, TKeyContainer> internalNode)
                {
                    for (int i = 0; i < internalNode.children.Count; i++)
                    {
                        pending.Push(internalNode.children[i]);
                    }
                }
                node.Return();
            }
            pages.Sort();
            return pages;
        }

        private static IStateClient<IBPlusTreeNode, AppendTreeMetadata> ClientOf(IAppendTree<long, long, ListKeyContainer<long>, ListValueContainer<long>> tree)
        {
            return ((AppendTree<long, long, ListKeyContainer<long>, ListValueContainer<long>>)tree).m_stateClient;
        }

        private static async Task<List<long>> KeysOf(IAppendTree<long, long, ListKeyContainer<long>, ListValueContainer<long>> tree)
        {
            var keys = new List<long>();
            using var iterator = tree.CreateIterator();
            await iterator.Seek(0);
            await foreach (var row in iterator)
            {
                keys.Add(row.Key);
            }
            return keys;
        }

        private static IEnumerable<long> Rows(int from, int to)
        {
            return Enumerable.Range(from, to - from).Select(i => (long)i);
        }

        private static async Task AssertHolds(Tree tree, int rows)
        {
            for (int i = 0; i < rows; i++)
            {
                Assert.Equal((true, (long)i), await tree.GetValue(i));
            }
            Assert.False((await tree.GetValue(rows)).found);
        }

        private async Task AssertOnlyTheTreeIsStored(Tree tree)
        {
            var client = ((TreeNodes)tree).m_stateClient;
            var pages = await PagesOf(client, client.Metadata!.Root);
            Assert.Equal(pages, StoredPages(((StateClient)client).MetadataId));
            Assert.Equal(pages.Count, _manager!.PageCount);
        }

        [Theory]
        [InlineData(true, 100000)]
        [InlineData(false, 100000)]
        [InlineData(true, 20)]
        public async Task ClearDeletesTheStoredPagesOfATree(bool backgroundCommit, int cachePageCount)
        {
            await Open(backgroundCommit, cachePageCount);
            var tree = await OpenTree();
            await Fill(tree, 0, 3000);
            await Checkpoint(tree.Commit);
            for (int i = 500; i < 2500; i++)
            {
                await tree.Delete(i);
            }
            await Fill(tree, 5000, 7000);

            await tree.Clear();
            await Fill(tree, 0, 100);
            await Checkpoint(tree.Commit);

            await AssertOnlyTheTreeIsStored(tree);
        }

        [Fact]
        public async Task ASecondClearBeforeTheCommitKeepsTheDeletes()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);

            await tree.Clear();
            await Fill(tree, 0, 500);
            await tree.Clear();
            await tree.Clear();
            await Checkpoint(tree.Commit);

            await AssertOnlyTheTreeIsStored(tree);
        }

        [Fact]
        public async Task ClearDropsTheStoredPagesFromTheCache()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);
            var client = ((TreeNodes)tree).m_stateClient;
            var stored = await PagesOf(client, client.Metadata!.Root);
            Assert.All(stored, id => Assert.True(_manager!.TryPeekCacheEntry(id, out _)));

            await tree.Clear();

            Assert.All(stored, id => Assert.False(_manager!.TryPeekCacheEntry(id, out _)));
        }

        [Fact]
        public async Task RepeatedClearsLeaveNothingBehind()
        {
            await Open();
            var tree = await OpenTree();
            for (int round = 0; round < 10; round++)
            {
                await Fill(tree, 0, 300);
                await Checkpoint(tree.Commit);
                await AssertOnlyTheTreeIsStored(tree);
                await tree.Clear();
            }
        }

        // A negative value deletes the row
        private readonly struct SignMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = (i + 1) * 16;
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                if (incomingData >= 0)
                {
                    return GenericWriteOperation.Upsert;
                }
                return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
            }
        }

        [Theory]
        [InlineData(1, true)]
        [InlineData(2, true)]
        [InlineData(3, false)]
        [InlineData(4, false)]
        public async Task RandomWritesAndClearsLeaveOnlyTheTreesPages(int seed, bool backgroundCommit)
        {
            await Open(backgroundCommit, cachePageCount: 60);
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await _manager!.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
            {
                PageSizeBytes = 256,
                UseByteBasedPageSizes = true,
                Comparer = new PrimitiveListComparer<long>(),
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
            var client = tree.m_stateClient;
            var inserter = tree.CreateBulkInserter();
            int checkedClears = 0;
            bool cleared = false;
            var random = new Random(seed);
            for (int step = 0; step < 150; step++)
            {
                switch (random.Next(6))
                {
                    case 0:
                    case 1:
                        var keys = new SortedSet<long>();
                        for (int i = random.Next(1, 400); i > 0; i--)
                        {
                            keys.Add(random.Next(3000));
                        }
                        var values = keys.Select(key => random.Next(2) == 0 ? key : -1).ToArray();
                        await inserter.ApplyBatch(keys.ToArray(), values, values.Length, new SignMutator(), values.Length * 16);
                        break;
                    case 2:
                        for (int i = random.Next(300); i > 0; i--)
                        {
                            await tree.Delete(random.Next(3000));
                        }
                        break;
                    case 3:
                        for (int i = random.Next(300); i > 0; i--)
                        {
                            await tree.Upsert(i, i);
                        }
                        break;
                    case 4:
                        await tree.Clear();
                        cleared = true;
                        break;
                    default:
                        await Checkpoint(tree.Commit);
                        var pages = await PagesOf<PrimitiveListKeyContainer<long>, BPlusTreeMetadata>(client, client.Metadata!.Root);
                        Assert.Equal(pages, StoredPages(((StateClient)client).MetadataId));
                        Assert.Equal(pages.Count, _manager!.PageCount);
                        checkedClears += cleared ? 1 : 0;
                        cleared = false;
                        break;
                }
            }
            Assert.True(checkedClears > 5, $"{checkedClears} clears checked");
        }

        [Fact]
        public async Task ClearAfterARestartDeletesTheRestoredPages()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);

            await Open();
            tree = await OpenTree();
            Assert.Equal((true, 999L), await tree.GetValue(999));
            await tree.Clear();
            await Checkpoint(tree.Commit);

            var client = ((TreeNodes)tree).m_stateClient;
            Assert.Equal(await PagesOf(client, client.Metadata!.Root), StoredPages(((StateClient)client).MetadataId));
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ACrashBeforeTheCheckpointKeepsTheOldTree(bool restart)
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);

            await tree.Clear();
            await tree.Commit();
            await ((StateClient)((TreeNodes)tree).m_stateClient).WaitForCommitAsync();
            if (restart)
            {
                await Open();
            }
            else
            {
                await _manager!.InitializeAsync();
            }
            tree = await OpenTree();
            for (int i = 0; i < 1000; i++)
            {
                Assert.Equal((true, (long)i), await tree.GetValue(i));
            }

            await tree.Clear();
            await Checkpoint(tree.Commit);
            var client = ((TreeNodes)tree).m_stateClient;
            Assert.Equal(await PagesOf(client, client.Metadata!.Root), StoredPages(((StateClient)client).MetadataId));
        }

        [Fact]
        public async Task ARecoveryForgetsTheDeletesOfAnUncommittedClear()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);

            await tree.Clear();
            await _manager!.InitializeAsync();
            tree = await OpenTree();
            await Checkpoint(tree.Commit);

            for (int i = 0; i < 1000; i++)
            {
                Assert.Equal((true, (long)i), await tree.GetValue(i));
            }
            var client = ((TreeNodes)tree).m_stateClient;
            Assert.Equal(await PagesOf(client, client.Metadata!.Root), StoredPages(((StateClient)client).MetadataId));
        }

        [Fact]
        public async Task ClearReadsTheInternalPagesAndNoLeaf()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);
            await Open();
            tree = await OpenTree();
            var nodes = (TreeNodes)tree;
            int internalPages = (await nodes.TakeCensusAsync("tree", false)).Levels.Skip(1).Sum(level => (int)level.Pages);
            await Open();
            tree = await OpenTree();
            var fetches = (ITreeFetchSource)tree;
            fetches.EnableFetchCounters();

            await tree.Clear();
            var first = fetches.GetFetches("tree");
            fetches.ResetFetches();
            await tree.Clear();
            var second = fetches.GetFetches("tree");

            Assert.True(internalPages > 10, $"{internalPages} internal pages");
            Assert.Equal(internalPages, first.Internal.PersistentReads);
            Assert.Equal(new TreeFetchCounts(0, 0, 0), first.Leaf);
            Assert.Equal(new TreeFetchCounts(0, 0, 0), second.Internal);
            Assert.Equal(new TreeFetchCounts(0, 0, 0), second.Leaf);
            Assert.Equal(0, second.DirectHits);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ClearOfATreeThatIsNeverSavedReadsAndDeletesNothing(bool ephemeral)
        {
            await Open();
            var node = _manager!.GetOrCreateClient("node");
            var tree = ephemeral ? await node.GetOrCreateEphemeralTree("scratch", Options()) : await node.GetOrCreateTree("scratch", Options());
            var saved = await OpenTree();
            var fetches = (ITreeFetchSource)tree;
            fetches.EnableFetchCounters();
            int storageCalls = 0;
            foreach (var session in _recording.Sessions)
            {
                session.BeforeRead = session.BeforeDelete = _ => storageCalls++;
            }
            for (int round = 0; round < 3; round++)
            {
                await Fill(tree, 0, 1000);
                if (ephemeral)
                {
                    await tree.Commit();
                }
                await Checkpoint(saved.Commit);
                fetches.ResetFetches();
                storageCalls = 0;

                await tree.Clear();

                Assert.Equal(0, storageCalls);
                var counts = fetches.GetFetches("scratch");
                Assert.Equal(0, counts.DirectHits);
                Assert.Equal(new TreeFetchCounts(0, 0, 0), counts.Internal);
                Assert.Equal(new TreeFetchCounts(0, 0, 0), counts.Leaf);
            }
            var commits = _manager!.PageCommits;
            await tree.Commit();
            await _manager!.CheckpointAsync();
            Assert.Equal(ephemeral ? 0UL : 1UL, _manager!.PageCommits - commits);
        }

        // One page of its own in the tree's metadata, written once
        private sealed class SidePage
        {
            private bool _written;

            public long PageId { get; private set; }

            public byte[]? Restored { get; private set; }

            public async Task InitializeAsync(IBPlusTreeSerializerInitializeContext context)
            {
                if (context.SavedPageIds.Count == 0)
                {
                    PageId = context.GetNewPageId();
                    return;
                }
                PageId = context.SavedPageIds[0];
                Restored = (await context.ReadPage(PageId)).ToArray();
                _written = true;
            }

            public async Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context)
            {
                if (_written)
                {
                    return;
                }
                var memory = context.RequestPageMemory(4);
                memory.Span.Fill(7);
                await context.WritePageMemory(PageId, memory);
                _written = true;
            }
        }

        private sealed class SidePageKeySerializer(SidePage page) : IBPlusTreeKeySerializer<long, ListKeyContainer<long>>
        {
            private readonly KeyListSerializer<long> _inner = new KeyListSerializer<long>(new LongSerializer());

            public ListKeyContainer<long> CreateEmpty() => _inner.CreateEmpty();

            public ListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);

            public void Serialize(in IBufferWriter<byte> writer, in ListKeyContainer<long> values) => _inner.Serialize(writer, values);

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => page.InitializeAsync(context);

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => page.CheckpointAsync(context);
        }

        private sealed class SidePageValueSerializer(SidePage page) : IBplusTreeValueSerializer<long, ListValueContainer<long>>
        {
            private readonly ValueListSerializer<long> _inner = new ValueListSerializer<long>(new LongSerializer());

            public ListValueContainer<long> CreateEmpty() => _inner.CreateEmpty();

            public ListValueContainer<long> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);

            public void Serialize(in IBufferWriter<byte> writer, in ListValueContainer<long> values) => _inner.Serialize(writer, values);

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => page.InitializeAsync(context);

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => page.CheckpointAsync(context);
        }

        private ValueTask<Tree> OpenTree(SidePage keyPage, SidePage valuePage)
        {
            return _manager!.GetOrCreateClient("node").GetOrCreateTree("tree", Options(new SidePageKeySerializer(keyPage), new SidePageValueSerializer(valuePage)));
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task TheSerializersPagesOutliveAClear(bool checkpoint)
        {
            await Open();
            var keyPage = new SidePage();
            var valuePage = new SidePage();
            var tree = await OpenTree(keyPage, valuePage);
            await Fill(tree, 0, 100);
            await Checkpoint(tree.Commit);
            await tree.Clear();
            await tree.Commit();
            await ((StateClient)((TreeNodes)tree).m_stateClient).WaitForCommitAsync();
            if (checkpoint)
            {
                await _manager!.CheckpointAsync();
            }

            await Open();
            var restoredKeyPage = new SidePage();
            var restoredValuePage = new SidePage();
            tree = await OpenTree(restoredKeyPage, restoredValuePage);

            Assert.NotEqual(keyPage.PageId, valuePage.PageId);
            Assert.Equal(keyPage.PageId, restoredKeyPage.PageId);
            Assert.Equal(valuePage.PageId, restoredValuePage.PageId);
            Assert.Equal(new byte[] { 7, 7, 7, 7 }, restoredKeyPage.Restored);
            Assert.Equal(new byte[] { 7, 7, 7, 7 }, restoredValuePage.Restored);
            Assert.Equal(!checkpoint, (await tree.GetValue(42)).found);
            var client = ((TreeNodes)tree).m_stateClient;
            var expected = await PagesOf(client, client.Metadata!.Root);
            expected.Add(keyPage.PageId);
            expected.Add(valuePage.PageId);
            Assert.Equal(expected.Order(), StoredPages(((StateClient)client).MetadataId));
        }

        private static async Task<int> LevelsOf(IStateClient<IBPlusTreeNode, AppendTreeMetadata> client)
        {
            int levels = 1;
            var node = (await client.GetValue(client.Metadata!.Root))!;
            while (node is InternalNode<long, long, ListKeyContainer<long>> internalNode)
            {
                var child = (await client.GetValue(internalNode.children[0]))!;
                node.Return();
                node = child;
                levels++;
            }
            node.Return();
            return levels;
        }

        [Theory]
        [InlineData(0, true, 100000, false)]
        [InlineData(0, false, 100000, false)]
        [InlineData(0, true, 20, false)]
        [InlineData(0, true, 100000, true)]
        [InlineData(400, true, 100000, false)]
        [InlineData(400, true, 20, true)]
        [InlineData(1496, true, 100000, false)]
        [InlineData(1496, false, 100000, true)]
        public async Task ClearDeletesTheStoredPagesOfAnAppendTree(int prunedTo, bool backgroundCommit, int cachePageCount, bool restart)
        {
            await Open(backgroundCommit, cachePageCount);
            var tree = await OpenAppendTree();
            for (long i = 0; i < 1000; i++)
            {
                await tree.Append(i, i);
            }
            await Checkpoint(tree.Commit);
            if (restart)
            {
                await Open(backgroundCommit, cachePageCount);
                tree = await OpenAppendTree();
            }
            for (long i = 1000; i < 1500; i++)
            {
                await tree.Append(i, i);
            }
            var client = ClientOf(tree);
            var levels = await LevelsOf(client);
            if (prunedTo > 0)
            {
                await tree.Prune(prunedTo);
            }
            Assert.Equal(prunedTo > 1000, await LevelsOf(client) < levels);

            await tree.Clear();
            for (long i = 0; i < 100; i++)
            {
                await tree.Append(i, i);
            }
            await Checkpoint(tree.Commit);

            Assert.Equal(Rows(0, 100), await KeysOf(tree));
            var pages = await PagesOf(client, client.Metadata!.Root);
            Assert.Equal(pages, StoredPages(((StateClient)client).MetadataId));
            if (!restart)
            {
                Assert.Equal(pages.Count, _manager!.PageCount);
            }
        }

        [Theory]
        [InlineData(0, 0, 0, 0, true, 100000, false)]
        [InlineData(3, 0, 0, 0, true, 100000, false)]
        [InlineData(500, 0, 0, 0, true, 100000, false)]
        [InlineData(500, 0, 0, 300, true, 100000, false)]
        [InlineData(500, 200, 0, 0, true, 100000, false)]
        [InlineData(500, 200, 0, 300, true, 100000, false)]
        [InlineData(500, 0, 200, 0, true, 100000, false)]
        [InlineData(500, 0, 200, 300, true, 100000, false)]
        [InlineData(500, 0, 499, 0, true, 100000, false)]
        [InlineData(500, 100, 100, 0, false, 100000, false)]
        [InlineData(500, 100, 100, 300, true, 20, false)]
        [InlineData(500, 500, 0, 0, true, 100000, false)]
        [InlineData(500, 0, 0, 0, true, 100000, true)]
        [InlineData(500, 100, 100, 300, true, 20, true)]
        public async Task ClearDeletesTheStoredPagesOfAQueue(int enqueued, int dequeued, int popped, int enqueuedAfter, bool backgroundCommit, int cachePageCount, bool restart)
        {
            await Open(backgroundCommit, cachePageCount);
            var queue = await OpenQueue();
            for (int i = 0; i < enqueued; i++)
            {
                await queue.Enqueue(i);
            }
            await Checkpoint(queue.Commit);
            var client = ((FlowtideQueue<long, PrimitiveListValueContainer<long>>)queue)._stateClient;
            var metadataPage = ((StateClient)client).MetadataId;
            int storedPages = StoredPages(metadataPage).Count;
            if (restart)
            {
                await Open(backgroundCommit, cachePageCount);
                queue = await OpenQueue();
                client = ((FlowtideQueue<long, PrimitiveListValueContainer<long>>)queue)._stateClient;
            }
            for (int i = 0; i < dequeued; i++)
            {
                Assert.Equal(i, await queue.Dequeue());
            }
            for (int i = 0; i < popped; i++)
            {
                Assert.Equal(enqueued - 1 - i, await queue.Pop());
            }
            for (int i = 0; i < enqueuedAfter; i++)
            {
                await queue.Enqueue(i);
            }

            await queue.Clear();
            await queue.Enqueue(1);
            await Checkpoint(queue.Commit);

            Assert.True(enqueued < 500 || storedPages > 10, $"{storedPages} stored pages");
            Assert.Equal(new[] { client.Metadata!.Right }, StoredPages(metadataPage));
            if (!restart)
            {
                Assert.Equal(1, _manager!.PageCount);
            }
            Assert.Equal(1, await queue.Dequeue());
            Assert.Equal(0, queue.Count);
        }

        [Fact]
        public async Task ClearLeavesTheOtherTreesPages()
        {
            await Open();
            var tree = await OpenTree();
            var other = await OpenTree("other");
            for (int i = 0; i < 1000; i++)
            {
                await tree.Upsert(i, i);
                await other.Upsert(i, i);
            }
            await tree.Commit();
            await Checkpoint(other.Commit);

            await tree.Clear();
            await tree.Commit();
            await Checkpoint(other.Commit);

            var client = ((TreeNodes)tree).m_stateClient;
            var otherClient = ((TreeNodes)other).m_stateClient;
            var pages = await PagesOf(client, client.Metadata!.Root);
            pages.AddRange(await PagesOf(otherClient, otherClient.Metadata!.Root));
            Assert.Equal(pages.Order(), StoredPages(((StateClient)client).MetadataId, ((StateClient)otherClient).MetadataId));
            Assert.Equal(pages.Count, _manager!.PageCount);
            await AssertHolds(other, 1000);
        }

        [Fact]
        public async Task AClearWaitsForTheCommitInFlightAndDeletesTheStoredPages()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 2000);
            await Checkpoint(tree.Commit);
            for (int i = 200; i < 1500; i++)
            {
                await tree.Delete(i);
            }
            await Fill(tree, 3000, 4000);

            using (var gate = new BackgroundCommitTests.WalkGate(_manager!))
            {
                await tree.Commit();
                await gate.Blocked.WaitAsync(TimeSpan.FromSeconds(30));
                var clear = tree.Clear().AsTask();
                Assert.False(clear.IsCompleted);
                gate.Release();
                await clear.WaitAsync(TimeSpan.FromSeconds(30));
            }
            await Fill(tree, 0, 50);
            await Checkpoint(tree.Commit);

            await AssertOnlyTheTreeIsStored(tree);
            await AssertHolds(tree, 50);
        }

        [Fact]
        public async Task AClearDuringACommitThatFailsChangesNothing()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 500);
            await Checkpoint(tree.Commit);
            await tree.Upsert(500, 500);
            LastSession.FaultCommit = true;
            var root = ((TreeNodes)tree).m_stateClient.Metadata!.Root;

            using (var gate = new BackgroundCommitTests.WalkGate(_manager!))
            {
                await tree.Commit();
                await gate.Blocked.WaitAsync(TimeSpan.FromSeconds(30));
                var clear = tree.Clear().AsTask();
                Assert.False(clear.IsCompleted);
                gate.Release();
                await Assert.ThrowsAsync<IOException>(() => clear.WaitAsync(TimeSpan.FromSeconds(30)));
            }

            Assert.Equal(root, ((TreeNodes)tree).m_stateClient.Metadata!.Root);
            await AssertHolds(tree, 501);
        }

        [Fact]
        public async Task ClearAfterAFailedCommitThrowsAndChangesNothing()
        {
            await Open();
            var tree = await OpenTree();
            var treeSession = LastSession;
            var append = await OpenAppendTree();
            var appendSession = LastSession;
            var queue = await OpenQueue();
            var queueSession = LastSession;
            for (int i = 0; i < 500; i++)
            {
                await tree.Upsert(i, i);
                await append.Append(i, i);
                await queue.Enqueue(i);
            }
            await tree.Commit();
            await append.Commit();
            await Checkpoint(queue.Commit);
            await tree.Upsert(500, 500);
            await append.Append(500, 500);
            await queue.Enqueue(500);
            treeSession.FaultCommit = appendSession.FaultCommit = queueSession.FaultCommit = true;
            await tree.Commit();
            await append.Commit();
            await queue.Commit();
            var root = ((TreeNodes)tree).m_stateClient.Metadata!.Root;
            var appendRoot = ClientOf(append).Metadata!.Root;

            await Assert.ThrowsAsync<IOException>(() => tree.Clear().AsTask());
            await Assert.ThrowsAsync<IOException>(() => append.Clear().AsTask());
            await Assert.ThrowsAsync<IOException>(() => queue.Clear().AsTask());

            Assert.Equal(root, ((TreeNodes)tree).m_stateClient.Metadata!.Root);
            Assert.Equal(appendRoot, ClientOf(append).Metadata!.Root);
            await AssertHolds(tree, 501);
            Assert.Equal(Rows(0, 501), await KeysOf(append));
            Assert.Equal(501, queue.Count);
            await Assert.ThrowsAnyAsync<Exception>(() => _manager!.CheckpointAsync().AsTask());

            treeSession.FaultCommit = appendSession.FaultCommit = queueSession.FaultCommit = false;
            await _manager!.InitializeAsync();
            tree = await OpenTree();
            append = await OpenAppendTree();
            queue = await OpenQueue();
            await AssertHolds(tree, 500);
            Assert.Equal(Rows(0, 500), await KeysOf(append));
            Assert.Equal(500, queue.Count);

            await tree.Clear();
            await append.Clear();
            await queue.Clear();
            await tree.Commit();
            await append.Commit();
            await Checkpoint(queue.Commit);
            var treeClient = ((TreeNodes)tree).m_stateClient;
            var queueClient = ((FlowtideQueue<long, PrimitiveListValueContainer<long>>)queue)._stateClient;
            var roots = new List<long>() { treeClient.Metadata!.Root, ClientOf(append).Metadata!.Root, queueClient.Metadata!.Right };
            Assert.Equal(roots.Order(), StoredPages(((StateClient)treeClient).MetadataId, ((StateClient)ClientOf(append)).MetadataId, ((StateClient)queueClient).MetadataId));
        }

        [Fact]
        public async Task ClearAfterAFailedInlineCommitThrowsAndChangesNothing()
        {
            await Open(backgroundCommit: false);
            var tree = await OpenTree();
            await Fill(tree, 0, 500);
            await Checkpoint(tree.Commit);
            await tree.Upsert(500, 500);
            LastSession.FaultCommit = true;
            await Assert.ThrowsAsync<IOException>(() => tree.Commit().AsTask());
            var root = ((TreeNodes)tree).m_stateClient.Metadata!.Root;

            await Assert.ThrowsAsync<IOException>(() => tree.Clear().AsTask());

            Assert.Equal(root, ((TreeNodes)tree).m_stateClient.Metadata!.Root);
            await AssertHolds(tree, 501);
        }

        [Fact]
        public async Task ClearAfterAFailedFirstCommitThrowsAndChangesNothing()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 100);
            var client = ((TreeNodes)tree).m_stateClient;
            var root = client.Metadata!.Root;
            LastSession.FaultingKeys.TryAdd(((StateClient)client).MetadataId, 0);
            await Assert.ThrowsAsync<IOException>(() => tree.Commit().AsTask());

            await Assert.ThrowsAsync<IOException>(() => tree.Clear().AsTask());

            Assert.Equal(root, client.Metadata!.Root);
            await AssertHolds(tree, 100);
        }

        [Fact]
        public async Task AStorageFailureStopsEveryClearButAnEphemeralTrees()
        {
            await Open();
            var saved = await OpenTree();
            await Fill(saved, 0, 100);
            await Checkpoint(saved.Commit);
            var neverSaved = await OpenTree("never saved");
            await Fill(neverSaved, 0, 100);
            var ephemeral = await _manager!.GetOrCreateClient("node").GetOrCreateEphemeralTree("ephemeral", Options());
            await Fill(ephemeral, 0, 100);

            _manager.FailStorage(new IOException("Injected failure"));

            await Assert.ThrowsAsync<IOException>(() => saved.Clear().AsTask());
            await Assert.ThrowsAsync<IOException>(() => neverSaved.Clear().AsTask());
            await AssertHolds(saved, 100);
            await AssertHolds(neverSaved, 100);
            await ephemeral.Clear();
            await AssertHolds(ephemeral, 0);
        }

        [Fact]
        public async Task AFailedReadDuringATreesClearChangesNothing()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);
            await Open();
            tree = await OpenTree();
            var client = ((TreeNodes)tree).m_stateClient;
            var root = client.Metadata!.Root;
            Assert.True(client.Metadata.Depth > 2, $"depth {client.Metadata.Depth}");
            var held = HeldRents();

            LastSession.BeforeRead = FailOn(4);
            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(() => tree.Clear().AsTask());

            Assert.Equal(root, client.Metadata!.Root);
            Assert.Equal(held, HeldRents());
            await AssertHolds(tree, 1000);
            await tree.Clear();
            await Checkpoint(tree.Commit);
            Assert.Equal(await PagesOf(client, client.Metadata!.Root), StoredPages(((StateClient)client).MetadataId));
        }

        [Fact]
        public async Task AFailedReadDuringAnAppendTreesClearChangesNothing()
        {
            await Open();
            var tree = await OpenAppendTree();
            for (long i = 0; i < 1000; i++)
            {
                await tree.Append(i, i);
            }
            await Checkpoint(tree.Commit);
            await Open();
            tree = await OpenAppendTree();
            var client = ClientOf(tree);
            var root = client.Metadata!.Root;
            var held = HeldRents();

            LastSession.BeforeRead = FailOn(3);
            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(() => tree.Clear().AsTask());

            Assert.Equal(root, client.Metadata!.Root);
            Assert.Equal(held, HeldRents());
            Assert.Equal(Rows(0, 1000), await KeysOf(tree));
            await tree.Clear();
            await Checkpoint(tree.Commit);
            Assert.Equal(await PagesOf(client, client.Metadata!.Root), StoredPages(((StateClient)client).MetadataId));
        }

        [Fact]
        public async Task AFailedReadDuringAQueuesClearChangesNothing()
        {
            await Open();
            var queue = await OpenQueue();
            for (int i = 0; i < 500; i++)
            {
                await queue.Enqueue(i);
            }
            await Checkpoint(queue.Commit);
            await Open();
            queue = await OpenQueue();
            var client = ((FlowtideQueue<long, PrimitiveListValueContainer<long>>)queue)._stateClient;
            var held = HeldRents();

            LastSession.BeforeRead = FailOn(5);
            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(() => queue.Clear().AsTask());

            Assert.Equal(held, HeldRents());
            Assert.Equal(500, queue.Count);
            for (int i = 0; i < 100; i++)
            {
                Assert.Equal(i, await queue.Dequeue());
                Assert.Equal(499 - i, await queue.Pop());
            }
            await queue.Clear();
            await Checkpoint(queue.Commit);
            Assert.Equal(new[] { client.Metadata!.Right }, StoredPages(((StateClient)client).MetadataId));
        }

        [Fact]
        public async Task AFailedDeleteKeepsTheOldTree()
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);
            await tree.Clear();
            await Fill(tree, 0, 50);
            LastSession.BeforeDelete = FailOn(20);

            await tree.Commit();
            await Assert.ThrowsAnyAsync<Exception>(() => _manager!.CheckpointAsync().AsTask());
            await _manager!.InitializeAsync();

            tree = await OpenTree();
            await AssertHolds(tree, 1000);
            await tree.Clear();
            await Checkpoint(tree.Commit);
            var client = ((TreeNodes)tree).m_stateClient;
            Assert.Equal(await PagesOf(client, client.Metadata!.Root), StoredPages(((StateClient)client).MetadataId));
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task ACheckpointAndARecoveryWaitForTheDeletes(bool recovery)
        {
            await Open();
            var tree = await OpenTree();
            await Fill(tree, 0, 1000);
            await Checkpoint(tree.Commit);
            // An eviction pass must not hold the recovery up first
            await _manager!.CacheTable.StopCleanupTask();
            int stored = StoredPages(((StateClient)((TreeNodes)tree).m_stateClient).MetadataId).Count;
            await tree.Clear();
            await Fill(tree, 0, 50);
            using var release = new ManualResetEventSlim();
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            int deletes = 0;
            LastSession.BeforeDelete = _ =>
            {
                if (Interlocked.Increment(ref deletes) == 20)
                {
                    blocked.SetResult();
                    release.Wait(TimeSpan.FromSeconds(30));
                }
            };
            int deletesBefore = 0;
            _recording.BeforeCheckpointOrInitialize = () => deletesBefore = Volatile.Read(ref deletes);

            await tree.Commit();
            await blocked.Task.WaitAsync(TimeSpan.FromSeconds(30));
            Task next;
            try
            {
                next = recovery ? _manager.InitializeAsync() : _manager.CheckpointAsync().AsTask();
                Assert.False(next.IsCompleted);
                Assert.Equal(0, deletesBefore);
            }
            finally
            {
                release.Set();
            }
            await next.WaitAsync(TimeSpan.FromSeconds(30));

            Assert.True(stored > 20, $"{stored} stored pages");
            Assert.Equal(stored, deletesBefore);
            if (recovery)
            {
                tree = await OpenTree();
                await AssertHolds(tree, 1000);
            }
            else
            {
                await AssertHolds(tree, 50);
                await AssertOnlyTheTreeIsStored(tree);
            }
        }
    }
}
