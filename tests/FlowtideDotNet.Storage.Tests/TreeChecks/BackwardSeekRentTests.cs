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

using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    public class BackwardSeekRentTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose() => _fixture.Dispose();

        private static async Task<long?> First(IBPlusTreeIterator<long, string, ListKeyContainer<long>, ListValueContainer<string>> iterator)
        {
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    return row.Key;
                }
            }
            return null;
        }

        private static async Task<int> LeafRents(BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, long leafId)
        {
            var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await tree.m_stateClient.GetValue(leafId))!;
            int rents = leaf.RentCount - 1;
            leaf.Return();
            return rents;
        }

        // Counts from the moment it is armed
        private sealed class ThrowOnLeafFindIndexComparer : IBplusTreeComparer<long, ListKeyContainer<long>>
        {
            private readonly LongGroupComparer _inner = new(1);
            private int _calls;
            private int throwOnCall = -1;

            public void Arm(int call)
            {
                _calls = 0;
                throwOnCall = call;
            }

            public bool SeekNextPageForValue => false;
            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
            public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
            public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

            public int FindIndex(in long key, in ListKeyContainer<long> keyContainer)
            {
                if (++_calls == throwOnCall)
                {
                    throw new InvalidOperationException("Simulated leaf FindIndex failure");
                }
                return _inner.FindIndex(in key, in keyContainer);
            }
        }

        // Only the tree's own comparer: refused, nothing changed
        [Fact]
        public async Task ABackwardSeekWithAGroupComparerIsRefused()
        {
            var tree = await _fixture.LongTree("backward_rent_backward_group", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 900, 1);
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            int before = await LeafRents(typed, typed.m_stateClient.Metadata!.Left);

            using (var iterator = tree.CreateBackwardIterator())
            {
                await iterator.Seek(model.Min);
                await Assert.ThrowsAsync<NotSupportedException>(async () => await iterator.Seek(25, new LongGroupComparer(10)));
                await Assert.ThrowsAsync<NotSupportedException>(async () => await iterator.Seek(25, new LongAtLeastComparer()));
                // Another instance of an exact comparer too
                await Assert.ThrowsAsync<NotSupportedException>(async () => await iterator.Seek(25, new LongGroupComparer(1)));
                // The seek before it still stands
                Assert.Equal(model.Min, await First(iterator));
            }
            Assert.Equal(before, await LeafRents(typed, typed.m_stateClient.Metadata!.Left));
        }

        [Fact]
        public async Task ACloneOfADisposedBackwardIteratorDoesNotResurrectItsLeaf()
        {
            var tree = await _fixture.LongTree("backward_rent_clone_disposed", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            long leftId = typed.m_stateClient.Metadata!.Left;

            int before = await LeafRents(typed, leftId);
            var iterator = tree.CreateBackwardIterator();
            await iterator.Seek(model.Min);
            iterator.Dispose();
            Assert.Equal(before, await LeafRents(typed, leftId));

            using var clone = tree.CreateBackwardIterator();
            iterator.CloneSeekResultTo(clone);
            Assert.Equal(before, await LeafRents(typed, leftId));
            Assert.Null(await First(clone));
        }

        [Fact]
        public async Task AThrowingComparerInBackwardSeekDoesNotLeakLeafRent()
        {
            // The tree's own comparer: a backward seek takes no other
            var comparer = new ThrowOnLeafFindIndexComparer();
            var tree = await _fixture.LongTree("backward_rent_throw_findindex", byteSized: true, comparer: comparer);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            long leftId = typed.m_stateClient.Metadata!.Left;
            int depth = typed.m_stateClient.Metadata!.Depth;

            int before = await LeafRents(typed, leftId);
            using (var iterator = tree.CreateBackwardIterator())
            {
                // One call per internal level, then the leaf's
                comparer.Arm(depth + 1);
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await iterator.Seek(model.Min));
                comparer.Arm(-1);
            }
            Assert.Equal(before, await LeafRents(typed, leftId));
        }

        [Fact]
        public async Task ABackwardSeekFirstOnAnEmptyTreeYieldsNothing()
        {
            var tree = await _fixture.LongTree("backward_rent_seekfirst_empty", byteSized: true);
            using var iterator = tree.CreateBackwardIterator();
            await iterator.SeekFirst();
            Assert.Null(await First(iterator));
        }

        [Fact]
        public async Task ABackwardIteratorNeedsATreeWithPreviousPointers()
        {
            var manager = await _fixture.PrimitiveTree("backward_rent_previous", 256);
            // The fixture's trees keep previous pointers
            using var allowed = manager.CreateBackwardIterator();

            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await _fixture.LongTree("backward_rent_no_previous", byteSized: true);
            var without = new BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>(typed.m_stateClient, new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>()
            {
                BucketSize = typed.m_options.BucketSize,
                PageSizeBytes = typed.m_options.PageSizeBytes,
                Comparer = typed.m_options.Comparer,
                KeySerializer = typed.m_options.KeySerializer,
                ValueSerializer = typed.m_options.ValueSerializer,
                UseByteBasedPageSizes = true,
                MemoryAllocator = typed.m_options.MemoryAllocator,
                UsePreviousPointers = false
            });
            Assert.Throws<InvalidOperationException>(() => without.CreateBackwardIterator());
        }

    }
}
