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

using FlowtideDotNet.Storage.Exceptions;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tests.TreeChecks;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    using TreeNodes = BPlusTree<long, long, ListKeyContainer<long>, ListValueContainer<long>>;

    public class LastKeyTests : IDisposable
    {
        private readonly MemoryFileProvider _files = new MemoryFileProvider();
        // A closed storage empties the files, so they close last
        private readonly List<BackgroundCommitTests.RecordingStorage> _storages = new List<BackgroundCommitTests.RecordingStorage>();
        private StateManagerSync<object>? _manager;

        public void Dispose()
        {
            _manager?.Dispose();
            foreach (var storage in _storages)
            {
                storage.Dispose();
            }
        }

        // Separators that are no key of the tree
        private sealed class GapComparer() : BPlusTreeListComparer<long>(Comparer<long>.Default), IBPlusTreeSeparatorComparer<long, ListKeyContainer<long>>
        {
            public string SeparatorFingerprint => "gap";

            public bool TryValidateSeparatorSearch(IBplusTreeComparer<long, ListKeyContainer<long>> searchComparer, SeparatorSearchPath path, out string reason)
            {
                reason = "";
                return true;
            }

            public void InsertSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Insert_Internal(destinationIndex, rightMin - 1);

            public void UpdateSeparator(ListKeyContainer<long> destination, int destinationIndex, in long leftMax, in long rightMin) => destination.Update(destinationIndex, rightMin - 1);
        }

        // Called again: a restart on the same files
        private async Task<TreeNodes> Open(bool truncated)
        {
            _manager?.Dispose();
            _storages.Add(new BackgroundCommitTests.RecordingStorage(new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = _files })));
            _manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000,
                PersistentStorage = _storages[^1]
            }, NullLoggerFactory.Instance, new Meter("last_key"), "last_key", GlobalMemoryManager.Instance);
            await _manager.InitializeAsync();
            return (TreeNodes)await _manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<long, long, ListKeyContainer<long>, ListValueContainer<long>>()
            {
                BucketSize = 8,
                PageSizeBytes = 512,
                UseByteBasedPageSizes = truncated,
                Comparer = truncated ? new GapComparer() : new BPlusTreeListComparer<long>(Comparer<long>.Default),
                SeparatorMode = truncated ? SeparatorMode.Truncated : SeparatorMode.FullKeys,
                KeySerializer = new TreeCheckFixture.SizedLongKeySerializer(),
                ValueSerializer = new ValueListSerializer<long>(new LongSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
        }

        private static async Task<long?> LastKey(TreeNodes tree)
        {
            using var keys = await tree.GetLastKeyAsync();
            Assert.InRange(keys.Count, 0, 1);
            return keys.Count == 0 ? null : keys.Get(0);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task TheLastKeyFollowsInsertsAndDeletes(bool truncated)
        {
            var tree = await Open(truncated);
            Assert.Null(await LastKey(tree));
            var random = new Random(17);
            var rows = new SortedSet<long>();
            int maxDepth = 0;
            for (int i = 0; i < 3000; i++)
            {
                long key = random.Next(2000) * 10L;
                if (i < 1500 || random.Next(4) == 0)
                {
                    await tree.Upsert(key, key);
                    rows.Add(key);
                }
                else if (rows.Count > 0)
                {
                    await tree.Delete(rows.Max);
                    rows.Remove(rows.Max);
                }
                Assert.Equal(rows.Count == 0 ? null : rows.Max, await LastKey(tree));
                maxDepth = Math.Max(maxDepth, tree.m_stateClient.Metadata!.Depth);
            }
            Assert.True(maxDepth >= 2, $"depth {maxDepth}");
            foreach (var key in rows.Reverse().ToList())
            {
                Assert.Equal(key, await LastKey(tree));
                await tree.Delete(key);
            }
            Assert.Null(await LastKey(tree));
        }

        [Theory]
        [InlineData(1)]
        [InlineData(5)]
        [InlineData(60)]
        [InlineData(int.MaxValue)]
        public async Task EmptyLastLeavesAreSkipped(int emptyLeaves)
        {
            var tree = await Open(false);
            for (long i = 0; i < 500; i++)
            {
                await tree.Upsert(i, i);
            }
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 3, $"depth {tree.m_stateClient.Metadata.Depth}");
            var leaves = new List<long>();
            long next = tree.m_stateClient.Metadata.Left;
            while (next != 0)
            {
                leaves.Add(next);
                var leaf = (LeafNode<long, long, ListKeyContainer<long>, ListValueContainer<long>>)(await tree.m_stateClient.GetValue(next))!;
                next = leaf.next;
                leaf.Return();
            }
            long? expected = 499;
            foreach (var id in leaves.AsEnumerable().Reverse().Take(emptyLeaves))
            {
                var leaf = (LeafNode<long, long, ListKeyContainer<long>, ListValueContainer<long>>)(await tree.m_stateClient.GetValue(id))!;
                expected = leaf.keys.Get(0) == 0 ? null : leaf.keys.Get(0) - 1;
                leaf.EnterWriteLock();
                leaf.keys.RemoveRange(0, leaf.keys.Count);
                leaf.values.RemoveRange(0, leaf.values.Count);
                leaf.ExitWriteLock();
                tree.m_stateClient.AddOrUpdate(id, leaf);
                leaf.Return();
            }

            Assert.Equal(expected, await LastKey(tree));
        }

        private async Task<TreeNodes> OpenAfterARestart(bool truncated)
        {
            var tree = await Open(truncated);
            for (long i = 0; i < 500; i++)
            {
                await tree.Upsert(i * 10, i);
            }
            await tree.Commit();
            await _manager!.CheckpointAsync();
            return await Open(truncated);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task TheLastKeyIsReadAfterARestart(bool truncated)
        {
            var tree = await OpenAfterARestart(truncated);

            Assert.Equal(4990, await LastKey(tree));
        }

        [Fact]
        public async Task AFailedReadOfTheLastKeyHoldsNoPage()
        {
            var tree = await OpenAfterARestart(false);
            int reads = 0;
            _storages[^1].Sessions[^1].BeforeRead = _ =>
            {
                if (++reads == 3)
                {
                    throw new IOException("Injected failure");
                }
            };

            await Assert.ThrowsAsync<FlowtidePersistentStorageException>(() => tree.GetLastKeyAsync().AsTask());

            for (long id = 0; id < _manager!.NextPageId; id++)
            {
                if (_manager.TryPeekCacheEntry(id, out var entry))
                {
                    Assert.Equal(1, entry.Value.RentCount);
                }
            }
            Assert.Equal(4990, await LastKey(tree));
        }

        [Fact]
        public async Task ReadingTheLastKeyHoldsNoPage()
        {
            var tree = await Open(false);
            for (long i = 0; i < 500; i++)
            {
                await tree.Upsert(i, i);
            }
            var rents = new Dictionary<long, int>();
            for (long id = 0; id < _manager!.NextPageId; id++)
            {
                if (_manager.TryPeekCacheEntry(id, out var entry))
                {
                    rents[id] = entry.Value.RentCount;
                }
            }

            Assert.Equal(499, await LastKey(tree));

            foreach (var (id, count) in rents)
            {
                Assert.True(_manager.TryPeekCacheEntry(id, out var entry));
                Assert.Equal(count, entry.Value.RentCount);
            }
        }
    }
}
