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
    // The checker itself: each kind of damage is reported
    public class BPlusTreeInvariantCheckerTests : IDisposable
    {
        private readonly TreeCheckFixture _fixture = new TreeCheckFixture();

        public void Dispose()
        {
            _fixture.Dispose();
        }

        private async Task<BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Tree(string name, bool byteSized = true)
        {
            var tree = await _fixture.LongTree(name, byteSized);
            for (long i = 0; i < 400; i++)
            {
                await tree.Upsert(i * 10, $"{i * 10}");
            }
            (await BPlusTreeInvariantChecker.CheckAsync(tree)).AssertSound();
            return (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)tree;
        }

        private static async Task<LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>> Leaf(BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, int number)
        {
            long id = tree.m_stateClient.Metadata!.Left;
            while (true)
            {
                var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await tree.m_stateClient.GetValue(id))!;
                if (number-- == 0)
                {
                    return leaf;
                }
                id = leaf.next;
                leaf.Return();
            }
        }

        private static async Task<InternalNode<long, string, ListKeyContainer<long>>> Root(BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree)
        {
            return (InternalNode<long, string, ListKeyContainer<long>>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
        }

        private static async Task Reports(BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, string text)
        {
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            Assert.Contains(report.Violations, x => x.Contains(text));
        }

        [Fact]
        public async Task ASoundTreeHasNoViolationAndEveryRow()
        {
            var tree = await Tree("checker_sound");
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            Assert.Empty(report.Violations);
            Assert.Empty(report.SizeViolations);
            Assert.Equal(Enumerable.Range(0, 400).Select(x => x * 10L), report.Rows.Select(x => x.Key));
            Assert.True(report.Depth >= 2 && report.InternalPages > 1 && report.LeafPages > 10);
            // The walk gives back every page it rents
            var leaf = await Leaf(tree, 0);
            Assert.Equal(2, leaf.RentCount);
            leaf.Return();
            var root = await Root(tree);
            Assert.Equal(2, root.RentCount);
            root.Return();
        }

        [Fact]
        public async Task KeysOutOfOrderInALeafAreReported()
        {
            var tree = await Tree("checker_leaf_order");
            var leaf = await Leaf(tree, 2);
            long first = leaf.keys.Get(0);
            leaf.keys.Update(0, leaf.keys.Get(1));
            leaf.keys.Update(1, first);
            leaf.Return();
            await Reports(tree, "is not above key");
        }

        [Fact]
        public async Task EqualKeysInALeafAreReported()
        {
            var tree = await Tree("checker_leaf_equal");
            var leaf = await Leaf(tree, 2);
            leaf.keys.Update(1, leaf.keys.Get(0));
            leaf.Return();
            await Reports(tree, "is not above key");
        }

        [Fact]
        public async Task ARowAboveTheSeparatorToItsRightIsReported()
        {
            var tree = await Tree("checker_above");
            var leaf = await Leaf(tree, 2);
            // In order in its leaf, past the next leaf's rows
            leaf.keys.Update(leaf.keys.Count - 1, leaf.keys.Get(leaf.keys.Count - 1) + 5);
            leaf.Return();
            await Reports(tree, "is above the separator to its right");
        }

        [Fact]
        public async Task ARowNotAboveTheSeparatorToItsLeftIsReported()
        {
            var tree = await Tree("checker_below");
            var leaf = await Leaf(tree, 2);
            leaf.keys.Update(0, leaf.keys.Get(0) - 10);
            leaf.Return();
            await Reports(tree, "is not above the separator to its left");
        }

        [Fact]
        public async Task ABrokenLinkBetweenLeavesIsReported()
        {
            var tree = await Tree("checker_next");
            var leaf = await Leaf(tree, 2);
            leaf.next = 0;
            leaf.Return();
            await Reports(tree, "points on to 0");

            tree = await Tree("checker_previous");
            leaf = await Leaf(tree, 2);
            leaf.previous = 0;
            leaf.Return();
            await Reports(tree, "points back to 0");
        }

        [Fact]
        public async Task ASeparatorOutOfOrderIsReported()
        {
            var tree = await Tree("checker_separator");
            var root = await Root(tree);
            long rootId = root.Id;
            try
            {
                Assert.True(root.keys.Count >= 2);
                root.keys.Update(1, root.keys.Get(0));
            }
            finally
            {
                root.Return();
            }
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            Assert.Contains(report.Violations, text => text.StartsWith($"internal page {rootId}: key 1 ") && text.Contains("is not above key 0"));
        }

        [Fact]
        public async Task AMissingChildIsReported()
        {
            var tree = await Tree("checker_children");
            var root = await Root(tree);
            root.children.RemoveAt(root.children.Count - 1);
            root.Return();
            await Reports(tree, "separators and");
        }

        [Fact]
        public async Task APageReachedTwiceIsReported()
        {
            var tree = await Tree("checker_twice");
            var root = await Root(tree);
            root.children[1] = root.children[0];
            root.Return();
            await Reports(tree, "is reached twice");
        }

        [Fact]
        public async Task AWrongDepthOrLeftmostLeafInTheMetadataIsReported()
        {
            var tree = await Tree("checker_metadata");
            var metadata = tree.m_stateClient.Metadata!;
            tree.m_stateClient.Metadata = metadata.UpdateRootAndDepth(metadata.Root, metadata.Depth + 1);
            await Reports(tree, "the metadata says depth");
        }

        // The leaf reached by always taking one end
        private static async Task<LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>> EndLeaf(BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>> tree, long id, bool last)
        {
            while (true)
            {
                var node = (await tree.m_stateClient.GetValue(id))!;
                if (node is LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>> leaf)
                {
                    return leaf;
                }
                var inner = (InternalNode<long, string, ListKeyContainer<long>>)node;
                id = last ? inner.children[inner.children.Count - 1] : inner.children[0];
                inner.Return();
            }
        }

        [Fact]
        public async Task ARowAboveTheSeparatorOfAnAncestorIsReported()
        {
            var tree = await Tree("checker_ancestor_above");
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);
            var root = await Root(tree);
            long separator = root.keys.Get(0);
            // Last row under the first child, past the root's separator
            var leaf = await EndLeaf(tree, root.children[0], last: true);
            root.Return();
            leaf.keys.Update(leaf.keys.Count - 1, separator + 1);
            leaf.Return();
            await Reports(tree, "is above the separator to its right");
        }

        [Fact]
        public async Task ARowNotAboveTheSeparatorOfAnAncestorIsReported()
        {
            var tree = await Tree("checker_ancestor_below");
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);
            var root = await Root(tree);
            long separator = root.keys.Get(0);
            // First row under the second child, at the root's separator
            var leaf = await EndLeaf(tree, root.children[1], last: false);
            root.Return();
            leaf.keys.Update(0, separator);
            leaf.Return();
            await Reports(tree, "is not above the separator to its left");
        }

        [Fact]
        public async Task ALeafHungAboveTheOthersIsReportedByItsDepth()
        {
            var tree = await Tree("checker_leaf_depth");
            Assert.True(tree.m_stateClient.Metadata!.Depth >= 2);
            var root = await Root(tree);
            // The last subtree swapped for its first leaf
            var leaf = await EndLeaf(tree, root.children[root.children.Count - 1], last: false);
            root.children[root.children.Count - 1] = leaf.Id;
            leaf.Return();
            root.Return();
            await Reports(tree, "is at depth");
        }

        [Fact]
        public async Task AWrongLeftmostLeafInTheMetadataIsReported()
        {
            var tree = await Tree("checker_metadata_left");
            var second = await Leaf(tree, 1);
            var metadata = tree.m_stateClient.Metadata!;
            tree.m_stateClient.Metadata = new BPlusTreeMetadata(metadata.BucketLength, metadata.Root, second.Id, metadata.PageSizeBytes, metadata.KeyMetadataPages, metadata.ValueMetadataPages, metadata.Depth);
            second.Return();
            await Reports(tree, "the metadata's leftmost leaf");
        }

        [Fact]
        public async Task AnEmptyLeafIsReported()
        {
            var tree = await Tree("checker_empty_leaf");
            var leaf = await Leaf(tree, 2);
            leaf.keys.RemoveRange(0, leaf.keys.Count);
            leaf.values.RemoveRange(0, leaf.values.Count);
            leaf.Return();
            await Reports(tree, "is empty and not the root");
        }

        [Fact]
        public async Task AnEmptyLeafDirectlyUnderTheRootIsReported()
        {
            var tree = (BPlusTree<long, string, ListKeyContainer<long>, ListValueContainer<string>>)await _fixture.LongTree("checker_empty_leaf_depth_one", byteSized: false);
            for (long i = 0; i < 30; i++)
            {
                await tree.Upsert(i * 10, $"{i * 10}");
            }
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            report.AssertSound();
            Assert.Equal(1, report.Depth);
            // A leaf one level down, emptied
            var leaf = await Leaf(tree, 1);
            leaf.keys.RemoveRange(0, leaf.keys.Count);
            leaf.values.RemoveRange(0, leaf.values.Count);
            leaf.Return();
            await Reports(tree, "is empty and not the root");
        }

        [Fact]
        public async Task AnInternalPageWithNoSeparatorIsReported()
        {
            var tree = await Tree("checker_no_separator");
            var root = await Root(tree);
            // One child kept and no separator
            root.keys.RemoveRange(0, root.keys.Count);
            root.children.RemoveRange(1, root.children.Count - 1);
            root.Return();
            await Reports(tree, "has no separator");
        }

        [Fact]
        public async Task AMissingPageIsReported()
        {
            var tree = await Tree("checker_missing_page");
            var root = await Root(tree);
            root.children[0] = 987654321;
            root.Return();
            await Reports(tree, "is missing");
        }

        [Fact]
        public async Task AnInternalPageOverItsBytesIsRecordedApartPastSixteenSeparators()
        {
            var tree = await Tree("checker_size_bytes");
            var root = await Root(tree);
            // Sixteen 32-byte separators overflow the page, still exempt
            while (root.keys.Count < 16)
            {
                root.keys.Add(root.keys.Get(root.keys.Count - 1) + 1);
                root.children.Add(root.children[root.children.Count - 1]);
            }
            Assert.True(root.GetByteSize() > 512);
            Assert.Empty((await BPlusTreeInvariantChecker.CheckAsync(tree)).SizeViolations);
            root.keys.Add(root.keys.Get(root.keys.Count - 1) + 1);
            root.children.Add(root.children[root.children.Count - 1]);
            root.Return();
            Assert.NotEmpty((await BPlusTreeInvariantChecker.CheckAsync(tree)).SizeViolations);
        }

        [Fact]
        public async Task AnInternalPageOverItsSizeIsRecordedApart()
        {
            var tree = await Tree("checker_size", byteSized: false);
            var root = await Root(tree);
            // Nine separators where the bucket holds eight
            while (root.keys.Count <= 8)
            {
                root.keys.Add(root.keys.Get(root.keys.Count - 1) + 1);
                root.children.Add(root.children[root.children.Count - 1]);
            }
            root.Return();
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            Assert.NotEmpty(report.SizeViolations);
        }

        [Fact]
        public async Task ALeafWithMoreValuesThanKeysIsReported()
        {
            var tree = await Tree("checker_values");
            var leaf = await Leaf(tree, 0);
            leaf.values.Insert(leaf.values.Count, "orphan");
            leaf.Return();
            await Reports(tree, "keys and");
        }

        [Fact]
        public async Task APageUnderAnotherIdIsReported()
        {
            var tree = await Tree("checker_id");
            var root = await Root(tree);
            long first = root.children[0];
            // A new page naming the first child, under a spare id
            long spare = tree.m_stateClient.GetNewPageId();
            var impostor = new LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>(first, new ListKeyContainer<long>(), new ListValueContainer<string>());
            tree.m_stateClient.AddOrUpdate(spare, impostor);
            root.children[0] = spare;
            root.Return();
            await Reports(tree, $"page {spare} says its id is {first}");
        }

        [Fact]
        public async Task ACountSizedInternalPageAtItsBucketLimitIsRecorded()
        {
            var tree = await Tree("checker_rent_exact_bucket", byteSized: false);
            var root = (InternalNode<long, string, ListKeyContainer<long>>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
            long rootId = root.Id;
            try
            {
                Assert.True(root.keys.Count < 8);
                while (root.keys.Count < 8)
                {
                    root.keys.Add(root.keys.Get(root.keys.Count - 1) + 1);
                    root.children.Add(root.children[root.children.Count - 1]);
                }
            }
            finally
            {
                root.Return();
            }
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            Assert.Contains(report.SizeViolations, text => text == $"internal page {rootId}: 8 separators, bucket size 8");
        }

        [Fact]
        public async Task ALeafWithFewerValuesThanKeysIsReportedWithoutThrowing()
        {
            var tree = await Tree("checker_rent_fewer_values");
            var leaf = (LeafNode<long, string, ListKeyContainer<long>, ListValueContainer<string>>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Left))!;
            long leafId = leaf.Id;
            int keyCount = leaf.keys.Count;
            try
            {
                leaf.values.RemoveRange(leaf.values.Count - 1, 1);
            }
            finally
            {
                leaf.Return();
            }
            var report = await BPlusTreeInvariantChecker.CheckAsync(tree);
            Assert.Contains(report.Violations, text => text == $"leaf {leafId} has {keyCount} keys and {keyCount - 1} values");
            Assert.Equal(399, report.Rows.Count);
        }
    }
}
