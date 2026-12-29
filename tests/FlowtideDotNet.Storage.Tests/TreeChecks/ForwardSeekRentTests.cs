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
    // The forward seek's rents where the backward one was fixed
    public class ForwardSeekRentTests : IDisposable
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

        private sealed class ThrowOnCallComparer(int throwOnCall) : IBplusTreeComparer<long, ListKeyContainer<long>>
        {
            private readonly LongGroupComparer _inner = new(1);
            private int _calls;

            public bool SeekNextPageForValue => false;
            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
            public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
            public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

            public int FindIndex(in long key, in ListKeyContainer<long> keyContainer)
            {
                if (++_calls == throwOnCall)
                {
                    throw new InvalidOperationException("leaf FindIndex failed");
                }
                return _inner.FindIndex(in key, in keyContainer);
            }
        }

        [Fact]
        public async Task AThrowingComparerInForwardSeekDoesNotLeakLeafRent()
        {
            var tree = await _fixture.LongTree("forward_rent_throw_findindex", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            long leftId = typed.m_stateClient.Metadata!.Left;
            int depth = typed.m_stateClient.Metadata!.Depth;

            int before = await LeafRents(typed, leftId);
            // One call per internal level, then the leaf's
            var comparer = new ThrowOnCallComparer(depth + 1);
            using (var iterator = tree.CreateIterator())
            {
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await iterator.Seek(model.Min, comparer));
            }
            Assert.Equal(before, await LeafRents(typed, leftId));
        }

        // Past the last row: the clone holds nothing, its old leaf given back
        [Fact]
        public async Task ACloneOfAForwardSeekPastTheLastRowHoldsNothing()
        {
            var tree = await _fixture.LongTree("forward_rent_clone_past_end", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            long leftId = typed.m_stateClient.Metadata!.Left;

            int before = await LeafRents(typed, leftId);
            using var source = tree.CreateIterator();
            await source.Seek(model.Max + 1);
            Assert.Null(await First(source));
            using var clone = tree.CreateIterator();
            await clone.Seek(model.Min);
            Assert.Equal(before + 1, await LeafRents(typed, leftId));

            source.CloneSeekResultTo(clone);
            Assert.Equal(before, await LeafRents(typed, leftId));
            Assert.Null(await First(clone));
        }

        [Fact]
        public async Task ACloneOfADisposedForwardIteratorHoldsNothing()
        {
            var tree = await _fixture.LongTree("forward_rent_clone_disposed", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 10);
            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            long leftId = typed.m_stateClient.Metadata!.Left;

            int before = await LeafRents(typed, leftId);
            var iterator = tree.CreateIterator();
            await iterator.Seek(model.Min);
            iterator.Dispose();
            Assert.Equal(before, await LeafRents(typed, leftId));

            using var clone = tree.CreateIterator();
            iterator.CloneSeekResultTo(clone);
            Assert.Equal(before, await LeafRents(typed, leftId));
            Assert.Null(await First(clone));
        }

        // It has no seek result: the clone holds nothing
        [Fact]
        public async Task ACloneOfAForwardIteratorThatNeverSoughtHoldsNothing()
        {
            var tree = await _fixture.LongTree("forward_rent_never_sought", byteSized: true);
            using var source = tree.CreateIterator();
            using var clone = tree.CreateIterator();
            source.CloneSeekResultTo(clone);
            Assert.Null(await First(clone));
        }
    }
}
