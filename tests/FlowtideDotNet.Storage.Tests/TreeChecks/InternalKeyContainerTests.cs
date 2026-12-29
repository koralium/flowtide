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
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using PrimitiveTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>>;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // Internal pages get their key containers from the internal operations
    public class InternalKeyContainerTests : IDisposable
    {
        private readonly string _directory = $"./data/temp/internal_keys_{Guid.NewGuid():N}";
        private readonly FileCachePersistentStorage _storage;
        private readonly List<IDisposable> _managers = new List<IDisposable>();

        public InternalKeyContainerTests()
        {
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = _directory });
        }

        public void Dispose()
        {
            foreach (var manager in _managers)
            {
                manager.Dispose();
            }
            _storage.Dispose();
            foreach (var directory in new[] { _directory, _directory + "_spill" })
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // The kind of an internal page's keys, told apart by type
        private sealed class InternalKeys(IMemoryAllocator allocator) : PrimitiveListKeyContainer<long>(allocator)
        {
        }

        private sealed class KindSerializer : IBPlusTreeKeySerializer<long, PrimitiveListKeyContainer<long>>, IBPlusTreeInternalKeySerializer<long, PrimitiveListKeyContainer<long>>
        {
            private readonly PrimitiveListKeyContainerSerializer<long> _inner = new(GlobalMemoryManager.Instance);

            public int Created;
            public int CreatedInternal;
            public int Read;
            public int ReadInternal;
            public int Written;
            public int WrittenInternal;
            public readonly List<(SeparatorMode Mode, object? Comparer, int InternalBefore)> Told = new();

            public PrimitiveListKeyContainer<long> CreateEmpty()
            {
                Created++;
                return _inner.CreateEmpty();
            }

            public PrimitiveListKeyContainer<long> CreateEmptyInternal()
            {
                CreatedInternal++;
                return new InternalKeys(GlobalMemoryManager.Instance);
            }

            public PrimitiveListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader)
            {
                Read++;
                return _inner.Deserialize(ref reader);
            }

            public byte InternalPageType => 3;

            public PrimitiveListKeyContainer<long> DeserializeInternal(ref SequenceReader<byte> reader, byte pageType)
            {
                ReadInternal++;
                using var read = _inner.Deserialize(ref reader);
                var keys = new InternalKeys(GlobalMemoryManager.Instance);
                keys.AddRangeFrom(read, 0, read.Count);
                return keys;
            }

            public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values)
            {
                Assert.IsNotType<InternalKeys>(values);
                Written++;
                _inner.Serialize(in writer, in values);
            }

            public void SerializeInternal(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values, byte pageType)
            {
                Assert.IsType<InternalKeys>(values);
                WrittenInternal++;
                _inner.Serialize(in writer, in values);
            }

            public void UseSeparators(SeparatorMode mode, IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>? comparer)
            {
                Told.Add((mode, comparer, CreatedInternal + ReadInternal));
            }

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => _inner.InitializeAsync(context);
        }

        // The largest value below the right page's first row
        private sealed class GapComparer : PrimitiveListComparer<long>, IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>
        {
            // False for a serializer that has one kind of container
            public bool InternalKind = true;

            public string SeparatorFingerprint => "layout-1";

            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, PrimitiveListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }

            public void InsertSeparator(PrimitiveListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                if (InternalKind)
                {
                    Assert.IsType<InternalKeys>(destination);
                }
                destination.Insert_Internal(destinationIndex, rightMin - 1);
            }

            public void UpdateSeparator(PrimitiveListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
            {
                if (InternalKind)
                {
                    Assert.IsType<InternalKeys>(destination);
                }
                destination.Update(destinationIndex, rightMin - 1);
            }
        }

        // A negative value deletes the row, any other is written
        private struct WriteOrDelete : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 16 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                if (incomingData < 0)
                {
                    return exists ? GenericWriteOperation.Delete : GenericWriteOperation.None;
                }
                return GenericWriteOperation.Upsert;
            }
        }

        private async Task<StateManagerSync<object>> Manager()
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = _directory + "_spill" }
            }, NullLoggerFactory.Instance, new Meter("internal_keys"), "internal_keys", GlobalMemoryManager.Instance);
            _managers.Add(manager);
            await manager.InitializeAsync();
            return manager;
        }

        private static async Task<PrimitiveTree> Open(StateManagerSync<object> manager, KindSerializer serializer, SeparatorMode? mode)
        {
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
            {
                PageSizeBytes = 256,
                UseByteBasedPageSizes = true,
                Comparer = new GapComparer(),
                SeparatorMode = mode,
                KeySerializer = serializer,
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
            return (PrimitiveTree)tree;
        }

        // Internal pages hold internal keys in a separator mode
        private static async Task<(int Internal, int Leaves, int Rows)> Walk(PrimitiveTree tree)
        {
            int internalPages = 0;
            int leaves = 0;
            int rows = 0;
            var pending = new Queue<long>();
            pending.Enqueue(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Dequeue()))!;
                if (node is InternalNode<long, long, PrimitiveListKeyContainer<long>> inner)
                {
                    internalPages++;
                    AssertKind(inner.keys, tree.m_separatorMode != SeparatorMode.FullKeys);
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Enqueue(inner.children[i]);
                    }
                }
                else
                {
                    var leaf = (LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)node;
                    leaves++;
                    rows += leaf.keys.Count;
                    Assert.IsNotType<InternalKeys>(leaf.keys);
                }
                node.Return();
            }
            return (internalPages, leaves, rows);
        }

        private static void AssertKind(PrimitiveListKeyContainer<long> keys, bool isInternal)
        {
            if (isInternal)
            {
                Assert.IsType<InternalKeys>(keys);
            }
            else
            {
                Assert.IsNotType<InternalKeys>(keys);
            }
        }

        // Single writes, deletes and batches, against a model
        private static async Task<SortedDictionary<long, long>> Churn(PrimitiveTree tree, int seed, SortedDictionary<long, long>? model = null)
        {
            model ??= new SortedDictionary<long, long>();
            var random = new Random(seed);
            var inserter = tree.CreateBulkInserter();
            for (int round = 0; round < 60; round++)
            {
                if (round % 3 == 0)
                {
                    var keys = Enumerable.Range(0, 200).Select(_ => random.Next(6000) * 5L).Distinct().ToArray();
                    var values = keys.Select(k => random.Next(100) < (round > 30 ? 60 : 15) ? -1L : k).ToArray();
                    for (int i = 0; i < keys.Length; i++)
                    {
                        if (values[i] < 0)
                        {
                            model.Remove(keys[i]);
                        }
                        else
                        {
                            model[keys[i]] = values[i];
                        }
                    }
                    await inserter.ApplyBatch(keys, values, keys.Length, new WriteOrDelete(), keys.Length * 16);
                }
                else
                {
                    for (int i = 0; i < 200; i++)
                    {
                        long key = random.Next(6000) * 5L;
                        if (random.Next(100) < (round > 30 ? 70 : 20))
                        {
                            await tree.Delete(key);
                            model.Remove(key);
                        }
                        else
                        {
                            // A value that tells this write from an earlier one
                            await tree.Upsert(key, key + round);
                            model[key] = key + round;
                        }
                    }
                }
                if (round % 10 == 9)
                {
                    // Kinds hold while pages split, borrow and merge
                    await Walk(tree);
                }
            }
            return model;
        }

        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task InternalPagesHoldInternalKeysThroughWritesAndAReload(SeparatorMode mode)
        {
            var serializer = new KindSerializer();
            var first = await Manager();
            var tree = await Open(first, serializer, mode);
            // Told once, before any internal page exists
            var told = Assert.Single(serializer.Told);
            Assert.Equal(mode, told.Mode);
            Assert.IsType<GapComparer>(told.Comparer);
            Assert.Equal(0, told.InternalBefore);

            var model = await Churn(tree, 3);
            var walk = await Walk(tree);
            Assert.True(walk.Internal > 1, walk.Internal.ToString());
            Assert.Equal(model.Count, walk.Rows);
            Assert.True(serializer.CreatedInternal > 1);
            await tree.Commit();
            await first.CheckpointAsync();
            Assert.True(serializer.WrittenInternal > 0 && serializer.Written > 0);
            first.Dispose();
            _managers.Remove(first);

            // Read back from storage through the internal operation
            var reloaded = new KindSerializer();
            var again = await Open(await Manager(), reloaded, mode);
            Assert.Single(reloaded.Told);
            walk = await Walk(again);
            Assert.True(walk.Internal > 1);
            Assert.Equal(model.Count, walk.Rows);
            Assert.True(reloaded.ReadInternal >= walk.Internal, $"{reloaded.ReadInternal} {walk.Internal}");
            Assert.Equal(0, reloaded.CreatedInternal);
            model = await Churn(again, 4, model);
            walk = await Walk(again);
            Assert.Equal(model.Count, walk.Rows);
            foreach (var row in model)
            {
                var read = await again.GetValue(row.Key);
                Assert.True(read.found, row.Key.ToString());
                Assert.Equal(row.Value, read.value);
            }
        }

        [Fact]
        public async Task ATreeOfFullKeysIsToldSo()
        {
            var serializer = new KindSerializer();
            var tree = await Open(await Manager(), serializer, null);
            var model = await Churn(tree, 5);
            // Told full keys, with no comparer
            var told = Assert.Single(serializer.Told);
            Assert.Equal(SeparatorMode.FullKeys, told.Mode);
            Assert.Null(told.Comparer);
            // The walk finds plain internal pages
            var walk = await Walk(tree);
            Assert.True(walk.Internal > 1);
            Assert.Equal(model.Count, walk.Rows);
        }

        [Theory]
        [InlineData(true, 9, 40, SeparatorMode.Lengths)]
        [InlineData(true, 40, 9, SeparatorMode.Lengths)]
        [InlineData(false, 9, 40, SeparatorMode.Lengths)]
        [InlineData(false, 40, 9, SeparatorMode.Lengths)]
        [InlineData(true, 9, 40, SeparatorMode.FullKeys)]
        [InlineData(true, 40, 9, SeparatorMode.FullKeys)]
        public async Task AnInternalBorrowKeepsInternalContainerKind(bool byteSized, int leftCount, int rightCount, SeparatorMode mode)
        {
            var serializer = new KindSerializer();
            var tree = await Open(await Manager(), serializer, mode);
            bool isInternal = mode != SeparatorMode.FullKeys;
            using var left = InternalPage(1001, 10, leftCount);
            using var right = InternalPage(1002, 10000, rightCount);
            using var parent = InternalPage(1000, 9000, 1);
            var oldRightChildren = right.children;
            IDisposable? oldRightKeys = null;
            try
            {
                if (byteSized)
                {
                    int index = 0;
                    tree.DistributeBetweenNodesInternalBasedOnBytes(in left, in right, in index, in parent);
                }
                else
                {
                    (_, oldRightKeys) = tree.DistributeBetweenNodesInternal(left, right, parent.keys.Get(0));
                }
                AssertKind(left.keys, isInternal);
                AssertKind(right.keys, isInternal);
            }
            finally
            {
                oldRightKeys?.Dispose();
                oldRightChildren.Dispose();
            }

            InternalNode<long, long, PrimitiveListKeyContainer<long>> InternalPage(long id, long firstKey, int count)
            {
                var page = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(
                    id, isInternal ? serializer.CreateEmptyInternal() : serializer.CreateEmpty(), GlobalMemoryManager.Instance);
                for (int i = 0; i < count; i++)
                {
                    page.keys.Add(firstKey + i * 10);
                    page.children.Add(id * 100 + i);
                }
                page.children.Add(id * 100 + count);
                return page;
            }
        }

        [Fact]
        public async Task AClearedTreeGrowsInternalPagesAgain()
        {
            var serializer = new KindSerializer();
            var tree = await Open(await Manager(), serializer, SeparatorMode.Truncated);
            await Churn(tree, 6);
            await tree.Clear();
            Assert.Equal(0, tree.m_stateClient.Metadata!.Depth);
            var model = await Churn(tree, 7);
            var walk = await Walk(tree);
            Assert.True(walk.Internal > 1);
            Assert.Equal(model.Count, walk.Rows);
            Assert.Single(serializer.Told);
        }

        // An internal page made by hand from internal keys
        private static InternalNode<long, long, PrimitiveListKeyContainer<long>> InternalPage(KindSerializer serializer, long id, long firstKey, int keys, long firstChild)
        {
            var page = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(id, serializer.CreateEmptyInternal(), GlobalMemoryManager.Instance);
            for (int i = 0; i < keys; i++)
            {
                page.keys.Add(firstKey + i * 10);
                page.children.Add(firstChild + i);
            }
            page.children.Add(firstChild + keys);
            return page;
        }

        // Both pages of a borrow keep internal keys
        [Theory]
        [InlineData(9, 40)]
        [InlineData(40, 9)]
        public async Task AnInternalBorrowKeepsInternalKeysOnBothPages(int leftKeys, int rightKeys)
        {
            var serializer = new KindSerializer();
            var tree = await Open(await Manager(), serializer, SeparatorMode.Truncated);
            var left = InternalPage(serializer, 1001, 10, leftKeys, 5000);
            var right = InternalPage(serializer, 1002, 10000, rightKeys, 6000);
            var parent = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(1000, serializer.CreateEmptyInternal(), GlobalMemoryManager.Instance);
            parent.keys.Add(9000);
            parent.children.Add(1001);
            parent.children.Add(1002);

            int index = 0;
            tree.DistributeBetweenNodesInternalBasedOnBytes(in left, in right, in index, in parent);

            Assert.IsType<InternalKeys>(left.keys);
            Assert.IsType<InternalKeys>(parent.keys);
            Assert.IsType<InternalKeys>(right.keys);
        }

        // Deleting a run from the right makes a parent borrow
        [Fact]
        public async Task InternalPagesKeepInternalKeysThroughDeletesThatBorrow()
        {
            var serializer = new KindSerializer();
            var first = await Manager();
            var tree = await Open(first, serializer, SeparatorMode.Truncated);
            var random = new Random(11);
            var model = new SortedSet<long>();
            foreach (var key in Enumerable.Range(0, 4000).OrderBy(_ => random.Next()))
            {
                await tree.Upsert(key, key);
                model.Add(key);
            }
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);
            // Checked after each delete, a later merge may drop the page
            for (long key = 3999; key >= 1000; key--)
            {
                await tree.Delete(key);
                model.Remove(key);
                var walk = await Walk(tree);
                Assert.Equal(model.Count, walk.Rows);
            }
            await tree.Commit();
            await first.CheckpointAsync();
        }

        // Internal keys only once told a mode
        private sealed class ModeSerializer : IBPlusTreeKeySerializer<long, PrimitiveListKeyContainer<long>>, IBPlusTreeInternalKeySerializer<long, PrimitiveListKeyContainer<long>>
        {
            public void SerializeInternal(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values, byte pageType) => _inner.Serialize(in writer, in values);

            private readonly PrimitiveListKeyContainerSerializer<long> _inner = new(GlobalMemoryManager.Instance);

            public SeparatorMode? Told;

            public PrimitiveListKeyContainer<long> CreateEmpty() => _inner.CreateEmpty();

            public PrimitiveListKeyContainer<long> CreateEmptyInternal() => Told == null ? _inner.CreateEmpty() : new InternalKeys(GlobalMemoryManager.Instance);

            public PrimitiveListKeyContainer<long> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);

            public byte InternalPageType => 3;

            public PrimitiveListKeyContainer<long> DeserializeInternal(ref SequenceReader<byte> reader, byte pageType)
            {
                var read = _inner.Deserialize(ref reader);
                if (Told == null)
                {
                    return read;
                }
                var keys = new InternalKeys(GlobalMemoryManager.Instance);
                keys.AddRangeFrom(read, 0, read.Count);
                read.Dispose();
                return keys;
            }

            public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListKeyContainer<long> values) => _inner.Serialize(in writer, in values);

            public void UseSeparators(SeparatorMode mode, IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>? comparer)
            {
                // Full keys: internal pages are plain again
                Told = mode == SeparatorMode.FullKeys ? null : mode;
            }

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => _inner.InitializeAsync(context);
        }

        private static StateManagerSync<object> ReservoirManager(ReservoirPersistentStorage storage, string directory, Meter meter) => new(
            new StateManagerOptions
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "internal_keys_restart", GlobalMemoryManager.Instance);

        private static async Task<PrimitiveTree> OpenWith(StateManagerSync<object> manager, IBPlusTreeKeySerializer<long, PrimitiveListKeyContainer<long>> serializer, SeparatorMode? mode)
        {
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
            {
                PageSizeBytes = 256,
                UseByteBasedPageSizes = true,
                Comparer = new GapComparer() { InternalKind = false },
                SeparatorMode = mode,
                KeySerializer = serializer,
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
            return (PrimitiveTree)tree;
        }

        // A restart at an unmarked checkpoint runs as full keys
        [Fact]
        public async Task PagesReadAfterARestartAtAnUnmarkedCheckpointFollowTheTreesMode()
        {
            string directory = $"./data/temp/internal_keys_restart_{Guid.NewGuid():N}";
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("internal_keys_restart");
            try
            {
                using (var first = ReservoirManager(storage, directory, meter))
                {
                    await first.InitializeAsync();
                    var tree = await OpenWith(first, new ModeSerializer(), SeparatorMode.FullKeys);
                    for (long i = 0; i < 2000; i++)
                    {
                        await tree.Upsert(i * 5, i);
                    }
                    await tree.Commit();
                    await first.CheckpointAsync();
                    Assert.True(tree.m_stateClient.Metadata!.Depth >= 1);
                }
                using (var marking = ReservoirManager(storage, directory, meter))
                {
                    await marking.InitializeAsync();
                    var tree = await OpenWith(marking, new ModeSerializer(), SeparatorMode.Truncated);
                    await tree.Upsert(3, 3);
                    await tree.Commit();
                    await marking.CheckpointAsync();
                    Assert.NotNull(tree.m_stateClient.Metadata!.SeparatorFingerprint);
                }
                using var manager = ReservoirManager(storage, directory, meter);
                await manager.InitializeAsync();
                var before = await OpenWith(manager, new ModeSerializer(), null);
                Assert.Equal(SeparatorMode.Lengths, before.m_separatorMode);

                // The stream restarts at the older checkpoint, operators reopen
                await manager.InitializeAsync(checkpointVersion: 1);
                var serializer = new ModeSerializer();
                var after = await OpenWith(manager, serializer, null);
                Assert.Equal(SeparatorMode.FullKeys, after.m_separatorMode);
                Assert.Null(serializer.Told);

                // A full-key tree's internal pages are read as full keys
                var pending = new Queue<long>();
                pending.Enqueue(after.m_stateClient.Metadata!.Root);
                int internalPages = 0;
                while (pending.Count > 0)
                {
                    var node = (await after.m_stateClient.GetValue(pending.Dequeue()))!;
                    if (node is InternalNode<long, long, PrimitiveListKeyContainer<long>> inner)
                    {
                        internalPages++;
                        Assert.IsNotType<InternalKeys>(inner.keys);
                        for (int i = 0; i < inner.children.Count; i++)
                        {
                            pending.Enqueue(inner.children[i]);
                        }
                    }
                    node.Return();
                }
                Assert.True(internalPages > 0);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // After a restart one told serializer makes and reads pages
        [Fact]
        public async Task OneToldSerializerMakesAndReadsInternalPagesAfterARestart()
        {
            string directory = $"./data/temp/internal_keys_reopen_{Guid.NewGuid():N}";
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("internal_keys_reopen");
            try
            {
                using var manager = ReservoirManager(storage, directory, meter);
                await manager.InitializeAsync();
                var first = new KindSerializer();
                var tree = await OpenWith(manager, first, SeparatorMode.Truncated);
                for (long i = 0; i < 2000; i++)
                {
                    await tree.Upsert(i * 5, i);
                }
                await tree.Commit();
                await manager.CheckpointAsync();

                // The stream restarts at its last checkpoint, operators reopen
                await manager.InitializeAsync();
                var firstRead = first.ReadInternal;
                var firstMade = first.CreatedInternal;
                var firstTold = first.Told.Count;
                var second = new KindSerializer();
                var again = await OpenWith(manager, second, SeparatorMode.Truncated);
                for (long i = 2000; i < 3000; i++)
                {
                    await again.Upsert(i * 5, i);
                }
                var walk = await Walk(again);
                Assert.True(walk.Internal > 0);

                bool firstUsed = first.ReadInternal > firstRead || first.CreatedInternal > firstMade;
                bool secondUsed = second.ReadInternal > 0 || second.CreatedInternal > 0;
                // One serializer makes and reads the internal pages
                Assert.False(firstUsed && secondUsed, $"first read {first.ReadInternal - firstRead}, made {first.CreatedInternal - firstMade}; second read {second.ReadInternal}, made {second.CreatedInternal}");
                // And this open told it
                Assert.True(firstUsed ? first.Told.Count > firstTold : second.Told.Count > 0);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // A census after a restart writes internal pages like the client
        [Fact]
        public async Task ACensusAfterARestartWritesInternalPagesWithTheToldSerializer()
        {
            string directory = $"./data/temp/internal_keys_census_{Guid.NewGuid():N}";
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("internal_keys_census");
            try
            {
                using var manager = ReservoirManager(storage, directory, meter);
                await manager.InitializeAsync();
                var first = new KindSerializer();
                var tree = await OpenWith(manager, first, SeparatorMode.Truncated);
                for (long i = 0; i < 2000; i++)
                {
                    await tree.Upsert(i * 5, i);
                }
                await tree.Commit();
                await manager.CheckpointAsync();

                // The stream restarts, operators reopen, diagnostics hold the new handle
                await manager.InitializeAsync();
                var second = new KindSerializer();
                var again = await OpenWith(manager, second, SeparatorMode.Truncated);
                var census = await again.TakeCensusAsync("tree", false);
                Assert.True(census.MetadataDepth >= 1);
                // Only a told serializer writes internal pages
                Assert.True(second.WrittenInternal == 0 || second.Told.Count > 0, $"second wrote {second.WrittenInternal} internal pages, told {second.Told.Count} times");
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // A serializer with the three older operations is used as before
        [Fact]
        public async Task ASerializerWithoutInternalOperationsServesBothKinds()
        {
            var manager = await Manager();
            var tree = (PrimitiveTree)await manager.GetOrCreateClient("node").GetOrCreateTree("plain", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
            {
                PageSizeBytes = 256,
                UseByteBasedPageSizes = true,
                Comparer = new GapComparer() { InternalKind = false },
                SeparatorMode = SeparatorMode.Truncated,
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
            for (long i = 0; i < 2000; i++)
            {
                await tree.Upsert(i * 5, i);
            }
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 1);
            await tree.Commit();
            await manager.CheckpointAsync();
        }

        private static InternalNode<long, long, PrimitiveListKeyContainer<long>> MakeInternalPage(PrimitiveTree tree, long id, long firstKey, int count, long firstChild)
        {
            var page = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(id, tree.NewInternalKeys(), GlobalMemoryManager.Instance);
            for (int i = 0; i < count; i++)
            {
                page.keys.Add(firstKey + i * 5);
                page.children.Add(firstChild + i);
            }
            page.children.Add(firstChild + count);
            return page;
        }

        [Theory]
        [InlineData(9, 40)]
        [InlineData(40, 9)]
        public async Task AnInternalBorrowKeepsInternalKeysInByteBasedTrees(int leftKeys, int rightKeys)
        {
            var serializer = new KindSerializer();
            var tree = await Open(await Manager(), serializer, SeparatorMode.Truncated);
            using var left = MakeInternalPage(tree, 1001, 10, leftKeys, 5000);
            using var right = MakeInternalPage(tree, 1002, 10000, rightKeys, 6000);
            using var parent = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(1000, tree.NewInternalKeys(), GlobalMemoryManager.Instance);
            parent.keys.Add(9000);
            parent.children.Add(1001);
            parent.children.Add(1002);

            int index = 0;
            tree.DistributeBetweenNodesInternalBasedOnBytes(in left, in right, in index, in parent);

            Assert.IsType<InternalKeys>(left.keys);
            Assert.IsType<InternalKeys>(right.keys);
            Assert.IsType<InternalKeys>(parent.keys);
        }

        [Theory]
        [InlineData(5, 20)]
        [InlineData(20, 5)]
        public async Task AnInternalBorrowKeepsPlainKeysInCountBasedTrees(int leftKeys, int rightKeys)
        {
            var serializer = new KindSerializer();
            var manager = await Manager();
            var tree = (PrimitiveTree)await manager.GetOrCreateClient("node").GetOrCreateTree("count_borrow", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
            {
                BucketSize = 16,
                UseByteBasedPageSizes = false,
                Comparer = new PrimitiveListComparer<long>(),
                KeySerializer = serializer,
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UsePreviousPointers = true
            });
            using var left = MakeInternalPage(tree, 1001, 10, leftKeys, 5000);
            using var right = MakeInternalPage(tree, 1002, 10000, rightKeys, 6000);

            var (_, disposable) = tree.DistributeBetweenNodesInternal(left, right, 9000);
            disposable.Dispose();

            Assert.IsNotType<InternalKeys>(left.keys);
            Assert.IsNotType<InternalKeys>(right.keys);
        }

        [Fact]
        public async Task CountBasedGrowthAndReloadKeepPlainContainers()
        {
            var first = await Manager();
            var written = new KindSerializer();
            var tree = await OpenCount(first, written);
            for (long key = 0; key < 800; key++)
            {
                await tree.Upsert(key, key + 17);
            }
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);
            Assert.True((await Walk(tree)).Internal > 1);
            await tree.Commit();
            await first.CheckpointAsync();
            first.Dispose();
            _managers.Remove(first);

            var read = new KindSerializer();
            var again = await OpenCount(await Manager(), read);
            var walk = await Walk(again);
            Assert.True(walk.Internal > 1);
            Assert.Equal(800, walk.Rows);
            // Read plainly: the internal operation was not asked
            Assert.Equal(0, read.ReadInternal);
            for (long key = 0; key < 800; key++)
            {
                var row = await again.GetValue(key);
                Assert.True(row.found);
                Assert.Equal(key + 17, row.value);
            }

            static async Task<PrimitiveTree> OpenCount(StateManagerSync<object> manager, KindSerializer serializer)
            {
                return (PrimitiveTree)await manager.GetOrCreateClient("node").GetOrCreateTree("count_growth",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        BucketSize = 8,
                        UseByteBasedPageSizes = false,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = serializer,
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UsePreviousPointers = true
                    });
            }
        }

        private sealed class OtherLayoutComparer : PrimitiveListComparer<long>, IBPlusTreeSeparatorComparer<long, PrimitiveListKeyContainer<long>>
        {
            public string SeparatorFingerprint => "other-layout";
            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, PrimitiveListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }
            public void InsertSeparator(PrimitiveListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
                => destination.Insert_Internal(destinationIndex, rightMin - 1);
            public void UpdateSeparator(PrimitiveListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin)
                => destination.Update(destinationIndex, rightMin - 1);
        }

        [Fact]
        public async Task RetryAfterFailedOpenConfiguresTheSerializerThatReadsPages()
        {
            var firstSerializer = new KindSerializer();
            var first = await Manager();
            var tree = await Open(first, firstSerializer, SeparatorMode.Truncated);
            await Churn(tree, 11);
            await tree.Commit();
            await first.CheckpointAsync();
            first.Dispose();
            _managers.Remove(first);

            var second = await Manager();
            var badSerializer = new KindSerializer();
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            {
                await second.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
                {
                    PageSizeBytes = 256,
                    UseByteBasedPageSizes = true,
                    Comparer = new OtherLayoutComparer(),
                    SeparatorMode = SeparatorMode.Truncated,
                    KeySerializer = badSerializer,
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UsePreviousPointers = true
                });
            });

            var goodSerializer = new KindSerializer();
            var reopened = await Open(second, goodSerializer, SeparatorMode.Truncated);
            var walk = await Walk(reopened);
            Assert.True(walk.Internal > 1);
            // The serializer that read internal pages was told first
            if (badSerializer.ReadInternal > 0)
            {
                var told = Assert.Single(badSerializer.Told);
                Assert.Equal(0, told.InternalBefore);
            }
            else
            {
                Assert.True(goodSerializer.ReadInternal >= walk.Internal);
                var told = Assert.Single(goodSerializer.Told);
                Assert.Equal(0, told.InternalBefore);
            }
        }

        [Fact]
        public async Task AppendTreeInternalPagesMatchSerializerContract()
        {
            var serializer = new KindSerializer();
            var manager = await Manager();
            var tree = await manager.GetOrCreateClient("node").GetOrCreateAppendTree("append", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>()
            {
                BucketSize = 8,
                Comparer = new PrimitiveListComparer<long>(),
                KeySerializer = serializer,
                ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
            for (long i = 0; i < 200; i++)
            {
                await tree.Append(i, i);
            }
            await tree.Commit();
            await manager.CheckpointAsync();
        }
    }
}
