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
using FlowtideDotNet.Storage.Comparers;

namespace FlowtideDotNet.Storage.Tests.TreeChecks
{
    public class BackwardSeekComparerTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new();

        public void Dispose() => _fixture.Dispose();

        private sealed class RightmostGroupComparer : IBplusTreeComparer<long, ListKeyContainer<long>>
        {
            private readonly LongGroupComparer _inner = new(10);

            public bool SeekNextPageForValue => false;
            public bool SeekPreviousPageForValue => true;
            public int CompareTo(in long x, in long y) => _inner.CompareTo(in x, in y);
            public int CompareTo(in long key, in ListKeyContainer<long> keyContainer, in int index) => _inner.CompareTo(in key, in keyContainer, in index);
            public FindBoundriesResult FindBoundries(in long key, in ListKeyContainer<long> keyContainer, int startIndex, int endIndex) => _inner.FindBoundries(in key, in keyContainer, startIndex, endIndex);

            public int FindIndex(in long key, in ListKeyContainer<long> keyContainer)
            {
                var bounds = FindBoundries(key, keyContainer, 0, keyContainer.Count - 1);
                return bounds.upperBounds < 0 ? bounds.upperBounds : bounds.upperBounds + 1;
            }
        }

        [Fact]
        public async Task ABackwardSeekWithARightRoutingGroupComparerIsRefused()
        {
            var tree = await _fixture.LongTree("backward_comparer_right_group", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 1);
            using var iterator = tree.CreateBackwardIterator();

            await Assert.ThrowsAsync<NotSupportedException>(async () =>
            {
                await iterator.Seek(model.Max, new RightmostGroupComparer());
                await foreach (var page in iterator)
                {
                    // A missed refusal must not hide an invalid index
                    foreach (var row in page)
                    {
                        break;
                    }
                }
            });
        }

        [Fact]
        public async Task ABackwardSeekWithTheTreesExactComparerExplicitlyFindsTheKey()
        {
            var tree = await _fixture.LongTree("backward_comparer_exact_comparer", byteSized: true);
            var model = await StaleSeparatorTree.Fill(tree, 300, 1);
            // A key the fill left in the tree
            long key = model.First(x => x >= 25);
            using var iterator = tree.CreateBackwardIterator();

            var typed = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
            await iterator.Seek(key);
            await iterator.Seek(key, typed.m_keyComparer);
            await foreach (var page in iterator)
            {
                foreach (var row in page)
                {
                    Assert.Equal(key, row.Key);
                    return;
                }
            }
            Assert.Fail("The exact key must be found.");
        }

    }
}
