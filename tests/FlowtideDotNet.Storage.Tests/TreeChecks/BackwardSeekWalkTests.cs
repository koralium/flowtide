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

using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    // The backward seek's walk to an earlier leaf, and its rents
    public class BackwardSeekWalkTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose()
        {
            _fixture.Dispose();
        }

        private static BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> Typed(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            return (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
        }

        private static async Task<List<long>> LeafIds(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            var typed = Typed(tree);
            var ids = new List<long>();
            long id = typed.m_stateClient.Metadata!.Left;
            while (id != 0)
            {
                var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await typed.m_stateClient.GetValue(id))!;
                ids.Add(id);
                id = leaf.next;
                leaf.Return();
            }
            return ids;
        }

        // Rents per leaf, without the one this takes
        private static async Task<List<int>> Rents(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, List<long> ids)
        {
            var typed = Typed(tree);
            var rents = new List<int>();
            foreach (var id in ids)
            {
                var leaf = (await typed.m_stateClient.GetValue(id))!;
                rents.Add(((LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)leaf).RentCount - 1);
                leaf.Return();
            }
            return rents;
        }

        private static async Task<List<long>> FirstRows(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, List<long> ids)
        {
            var typed = Typed(tree);
            var firsts = new List<long>();
            foreach (var id in ids)
            {
                var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await typed.m_stateClient.GetValue(id))!;
                firsts.Add(leaf.keys.Count > 0 ? leaf.keys.Get(0) : long.MinValue);
                leaf.Return();
            }
            return firsts;
        }

        // Every row of one leaf removed, its links kept
        private static async Task<List<long>> EmptyLeaf(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, long id)
        {
            var typed = Typed(tree);
            var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await typed.m_stateClient.GetValue(id))!;
            var removed = new List<long>();
            for (int i = 0; i < leaf.keys.Count; i++)
            {
                removed.Add(leaf.keys.Get(i));
            }
            leaf.keys.RemoveRange(0, leaf.keys.Count);
            leaf.values.RemoveRange(0, leaf.values.Count);
            typed.m_stateClient.AddOrUpdate(leaf.Id, leaf);
            leaf.Return();
            return removed;
        }

        private static async Task<List<long>> ReadAll(IBPlusTreeIterator<long, string, ListKeyContainer<long>, ListValueContainer<string>> iterator)
        {
            var read = new List<long>();
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    read.Add(row.Key);
                }
            }
            return read;
        }

        private static long? AtOrBelow(SortedSet<long> model, long probe)
        {
            var view = model.GetViewBetween(long.MinValue, probe);
            return view.Count > 0 ? view.Max : null;
        }

        // Hits, misses and walks all give back what they took
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task EveryBackwardSeekGivesBackItsRents(bool byteSized)
        {
            var tree = await _fixture.LongTree($"walk_rents_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var ids = await LeafIds(tree);
            var before = await Rents(tree, ids);

            using (var reused = tree.CreateBackwardIterator())
            {
                for (long probe = -5; probe <= 3005; probe++)
                {
                    using var fresh = tree.CreateBackwardIterator();
                    await fresh.Seek(probe);
                    var read = await ReadAll(fresh);
                    Assert.True(model.GetViewBetween(long.MinValue, probe).Reverse().SequenceEqual(read), $"probe {probe}");
                    await reused.Seek(probe);
                }
            }
            Assert.Equal(before, await Rents(tree, ids));
        }

        // An empty leaf on the way is passed over
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABackwardSeekWalksPastAnEmptyLeaf(bool byteSized)
        {
            var tree = await _fixture.LongTree($"walk_empty_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var ids = await LeafIds(tree);
            Assert.True(ids.Count > 5, ids.Count.ToString());
            var firsts = await FirstRows(tree, ids);
            foreach (var row in await EmptyLeaf(tree, ids[3]))
            {
                model.Remove(row);
            }
            var before = await Rents(tree, ids);

            // Into the empty leaf, and below the first row of the next one
            foreach (long probe in new long[] { firsts[3], firsts[3] + 1, firsts[4] - 1 })
            {
                Assert.DoesNotContain(probe, model);
                using var iterator = tree.CreateBackwardIterator();
                await iterator.Seek(probe);
                var read = await ReadAll(iterator);
                Assert.Equal(AtOrBelow(model, probe), read.Count > 0 ? read[0] : null);
                Assert.True(model.GetViewBetween(long.MinValue, probe).Reverse().SequenceEqual(read), $"probe {probe}");
            }
            Assert.Equal(before, await Rents(tree, ids));
        }

        // An empty leftmost leaf leaves nothing to read
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABackwardSeekBelowAnEmptyLeftmostLeafHasNothing(bool byteSized)
        {
            var tree = await _fixture.LongTree($"walk_empty_left_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var ids = await LeafIds(tree);
            var firsts = await FirstRows(tree, ids);
            foreach (var row in await EmptyLeaf(tree, ids[0]))
            {
                model.Remove(row);
            }
            var before = await Rents(tree, ids);

            using var iterator = tree.CreateBackwardIterator();
            await iterator.Seek(firsts[1] - 1);
            Assert.Empty(await ReadAll(iterator));
            await iterator.Seek(firsts[0]);
            Assert.Empty(await ReadAll(iterator));
            await iterator.Seek(firsts[1]);
            Assert.Equal(model.GetViewBetween(long.MinValue, firsts[1]).Reverse(), await ReadAll(iterator));
            iterator.Dispose();
            Assert.Equal(before, await Rents(tree, ids));
        }

        // Fetches of one page fail, now or later, or come later
        private sealed class FetchFaults : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>
        {
            private readonly IStateClient<IBPlusTreeNode, BPlusTreeMetadata> _inner;
            private readonly TaskCompletionSource _fetchRelease = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public long FailNow = -1;
            public long FailLater = -1;
            public long Later = -1;
            public bool DeferredFetchStarted { get; private set; }

            public FetchFaults(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner) => _inner = inner;

            public void ReleaseFetch() => _fetchRelease.TrySetResult();

            public BPlusTreeMetadata? Metadata { get => _inner.Metadata; set => _inner.Metadata = value; }
            public int BPlusTreePageSize => _inner.BPlusTreePageSize;
            public int BPlusTreePageSizeBytes => _inner.BPlusTreePageSizeBytes;
            public int MaxHeldPages => _inner.MaxHeldPages;
            public long CacheMisses => _inner.CacheMisses;
            public Task InitializeSerializerAsync() => _inner.InitializeSerializerAsync();
            public bool AddOrUpdate(in long key, IBPlusTreeNode value) => _inner.AddOrUpdate(in key, value);
            public ValueTask Commit() => _inner.Commit();
            public void Delete(in long key) => _inner.Delete(in key);
            public long GetNewPageId() => _inner.GetNewPageId();
            public ValueTask Reset(bool clearMetadata) => _inner.Reset(clearMetadata);
            public ValueTask<bool> PrepareClearAsync() => _inner.PrepareClearAsync();
            public bool IsStored(long pageId) => _inner.IsStored(pageId);
            public ValueTask ClearAsync(List<long>? storedPages) => _inner.ClearAsync(storedPages);
            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value) => _inner.TryGetCachedValue(in key, out value);
            public Task WaitForNotFullAsync() => _inner.WaitForNotFullAsync();

            public ValueTask<IBPlusTreeNode?> GetValue(in long key)
            {
                if (key == FailNow)
                {
                    return ValueTask.FromException<IBPlusTreeNode?>(new InvalidOperationException($"fetch of {key} failed"));
                }
                if (key == FailLater)
                {
                    DeferredFetchStarted = true;
                    return FailAfterRelease(key);
                }
                if (key == Later)
                {
                    DeferredFetchStarted = true;
                    return AfterRelease(key);
                }
                return _inner.GetValue(in key);
            }

            private async ValueTask<IBPlusTreeNode?> FailAfterRelease(long key)
            {
                await _fetchRelease.Task;
                throw new InvalidOperationException($"fetch of {key} failed");
            }

            private async ValueTask<IBPlusTreeNode?> AfterRelease(long key)
            {
                await _fetchRelease.Task;
                return await _inner.GetValue(key);
            }
        }

        private static BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> Over(IBPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, FetchFaults faults)
        {
            return new BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>(faults, Typed(tree).m_options);
        }

        // A walk to a leaf that comes later starts at its last row
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABackwardSeekWalksToAnEarlierLeafFetchedLater(bool byteSized)
        {
            var tree = await _fixture.LongTree($"walk_later_{byteSized}", byteSized);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var ids = await LeafIds(tree);
            var firsts = await FirstRows(tree, ids);
            var before = await Rents(tree, ids);
            var faults = new FetchFaults(Typed(tree).m_stateClient) { Later = ids[1] };

            using var iterator = Over(tree, faults).CreateBackwardIterator();
            long probe = firsts[2] - 1;
            var seek = iterator.Seek(probe);
            try
            {
                Assert.True(faults.DeferredFetchStarted);
                Assert.False(seek.IsCompleted);
            }
            finally
            {
                faults.ReleaseFetch();
                await seek;
            }
            Assert.Equal(model.GetViewBetween(long.MinValue, probe).Reverse(), await ReadAll(iterator));
            iterator.Dispose();
            Assert.Equal(before, await Rents(tree, ids));
        }

        // Empty leaves fetched later are passed over too
        [Theory]
        [InlineData(2, 2)]
        [InlineData(2, 3)]
        [InlineData(0, 0)]
        [InlineData(0, 1)]
        public async Task ABackwardSeekWalksPastEmptyLeavesFetchedLater(int firstEmpty, int later)
        {
            var tree = await _fixture.LongTree($"walk_empty_later_{firstEmpty}_{later}", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var ids = await LeafIds(tree);
            Assert.True(ids.Count > 5, ids.Count.ToString());
            var firsts = await FirstRows(tree, ids);
            foreach (var id in new[] { ids[firstEmpty], ids[firstEmpty + 1] })
            {
                foreach (var row in await EmptyLeaf(tree, id))
                {
                    model.Remove(row);
                }
            }
            var before = await Rents(tree, ids);
            var faults = new FetchFaults(Typed(tree).m_stateClient) { Later = ids[later] };

            using var iterator = Over(tree, faults).CreateBackwardIterator();
            long probe = firsts[firstEmpty + 2] - 1;
            var seek = iterator.Seek(probe);
            try
            {
                Assert.True(faults.DeferredFetchStarted);
                Assert.False(seek.IsCompleted);
            }
            finally
            {
                faults.ReleaseFetch();
                await seek;
            }
            Assert.Equal(model.GetViewBetween(long.MinValue, probe).Reverse(), await ReadAll(iterator));
            iterator.Dispose();
            Assert.Equal(before, await Rents(tree, ids));
        }

        // A walk whose fetch fails holds nothing, and seeks again
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ABackwardSeekWhoseWalkFailsHoldsNoLeaf(bool later)
        {
            var tree = await _fixture.LongTree($"walk_fails_{later}", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var ids = await LeafIds(tree);
            var firsts = await FirstRows(tree, ids);
            var before = await Rents(tree, ids);
            var faults = new FetchFaults(Typed(tree).m_stateClient);
            if (later)
            {
                faults.FailLater = ids[1];
            }
            else
            {
                faults.FailNow = ids[1];
            }

            using var iterator = Over(tree, faults).CreateBackwardIterator();
            await iterator.Seek(firsts[3]);
            if (later)
            {
                var seek = iterator.Seek(firsts[2] - 1);
                try
                {
                    Assert.True(faults.DeferredFetchStarted);
                    Assert.False(seek.IsCompleted);
                }
                finally
                {
                    faults.ReleaseFetch();
                    await Assert.ThrowsAsync<InvalidOperationException>(async () => await seek);
                }
            }
            else
            {
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await iterator.Seek(firsts[2] - 1));
            }
            Assert.Equal(before, await Rents(tree, ids));
            faults.FailNow = -1;
            faults.FailLater = -1;
            await iterator.Seek(firsts[2] - 1);
            Assert.Equal(model.GetViewBetween(long.MinValue, firsts[2] - 1).Reverse(), await ReadAll(iterator));
            iterator.Dispose();
            Assert.Equal(before, await Rents(tree, ids));
        }

        // A failed step to the next page gives its leaf back once
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AReadWhoseNextFetchFailsGivesItsLeafBackOnce(bool backward)
        {
            var tree = await _fixture.LongTree($"step_fails_{backward}", byteSized: true);
            await StaleSeparatorTree.Fill(tree, 300, 10);
            var ids = await LeafIds(tree);
            var firsts = await FirstRows(tree, ids);
            var faults = new FetchFaults(Typed(tree).m_stateClient) { FailNow = backward ? ids[1] : ids[3] };

            // Held here too, so a second give back shows in its count
            var held = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await Typed(tree).m_stateClient.GetValue(ids[2]))!;
            int rents = held.RentCount;

            var iterator = backward ? Over(tree, faults).CreateBackwardIterator() : Over(tree, faults).CreateIterator();
            await iterator.Seek(firsts[2]);
            var enumerator = iterator.GetAsyncEnumerator();
            Assert.True(await enumerator.MoveNextAsync());
            Assert.Equal(rents + 1, held.RentCount);
            await Assert.ThrowsAsync<InvalidOperationException>(async () => await enumerator.MoveNextAsync());
            iterator.Dispose();
            Assert.Equal(rents, held.RentCount);
            held.Return();
        }

        // The clone holds the seek's leaf, not where the source got to
        [Fact]
        public async Task ACloneAfterItsSourceReadOnHoldsTheSeeksLeaf()
        {
            var tree = await _fixture.LongTree("walk_clone_after_read", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var ids = await LeafIds(tree);
            var firsts = await FirstRows(tree, ids);
            var before = await Rents(tree, ids);

            var source = tree.CreateBackwardIterator();
            await source.Seek(firsts[3]);
            Assert.Equal(model.GetViewBetween(long.MinValue, firsts[3]).Reverse(), await ReadAll(source));
            var clone = tree.CreateBackwardIterator();
            source.CloneSeekResultTo(clone);
            source.Dispose();
            Assert.Equal(model.GetViewBetween(long.MinValue, firsts[3]).Reverse(), await ReadAll(clone));
            clone.Dispose();
            Assert.Equal(before, await Rents(tree, ids));
        }
    }
}
