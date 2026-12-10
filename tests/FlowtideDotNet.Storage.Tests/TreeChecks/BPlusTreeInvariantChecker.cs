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
    // What a walk of every page of a tree found
    internal sealed class TreeCheckReport<K, V>
    {
        // Broken structure: a tree with one is damaged
        public List<string> Violations { get; } = new List<string>();

        // Pages over their size, known until sizing is repaired
        public List<string> SizeViolations { get; } = new List<string>();

        // Every row in leaf order
        public List<KeyValuePair<K, V>> Rows { get; } = new List<KeyValuePair<K, V>>();

        public int Depth { get; set; }

        public int LeafPages { get; set; }

        public int InternalPages { get; set; }

        // The most separators any internal page holds
        public int LargestInternalPageKeys { get; set; }

        public void AssertSound()
        {
            Assert.True(Violations.Count == 0, string.Join("\n", Violations.Take(20)));
        }
    }

    // Walks every page; a separator is inclusive left, may be stale
    internal static class BPlusTreeInvariantChecker
    {
        private sealed class Walk<K, V, TKeyContainer, TValueContainer>
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            public required BPlusTree<K, V, TKeyContainer, TValueContainer> Tree;
            public required TreeCheckReport<K, V> Report;
            public readonly List<(long Id, long Next, long Previous, int Depth)> Leaves = new List<(long, long, long, int)>();
            public readonly HashSet<long> Seen = new HashSet<long>();

            private int Compare(K x, K y) => Tree.m_keyComparer.CompareTo(x, y);

            private void Keys(BaseNode<K, TKeyContainer> node, string what, bool hasLower, K? lower, bool hasUpper, K? upper)
            {
                for (int i = 0; i < node.keys.Count; i++)
                {
                    var key = node.keys.Get(i);
                    if (i > 0 && Compare(node.keys.Get(i - 1), key) >= 0)
                    {
                        Report.Violations.Add($"{what} {node.Id}: key {i} ({key}) is not above key {i - 1} ({node.keys.Get(i - 1)})");
                    }
                    if (hasLower && Compare(key, lower!) <= 0)
                    {
                        Report.Violations.Add($"{what} {node.Id}: key {i} ({key}) is not above the separator to its left ({lower})");
                    }
                    if (hasUpper && Compare(key, upper!) > 0)
                    {
                        Report.Violations.Add($"{what} {node.Id}: key {i} ({key}) is above the separator to its right ({upper})");
                    }
                }
            }

            public async Task Visit(long id, int depth, bool hasLower, K? lower, bool hasUpper, K? upper)
            {
                if (!Seen.Add(id))
                {
                    Report.Violations.Add($"page {id} is reached twice");
                    return;
                }
                IBPlusTreeNode? node;
                try
                {
                    node = await Tree.m_stateClient.GetValue(id);
                }
                catch (FlowtideDotNet.Storage.Exceptions.FlowtidePersistentStorageException e)
                {
                    // A page that cannot be read is damage, not a crash
                    Report.Violations.Add($"page {id} is missing: {e.Message}");
                    return;
                }
                if (node == null)
                {
                    Report.Violations.Add($"page {id} is missing");
                    return;
                }
                var separators = new List<K>();
                var children = new List<long>();
                try
                {
                    if (node.Id != id)
                    {
                        Report.Violations.Add($"page {id} says its id is {node.Id}");
                    }
                    if (node is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
                    {
                        Report.LeafPages++;
                        Leaves.Add((id, leaf.next, leaf.previous, depth));
                        Keys(leaf, "leaf", hasLower, lower, hasUpper, upper);
                        if (leaf.keys.Count == 0 && depth > 0)
                        {
                            Report.Violations.Add($"leaf {id} is empty and not the root");
                        }
                        if (leaf.keys.Count != leaf.values.Count)
                        {
                            Report.Violations.Add($"leaf {id} has {leaf.keys.Count} keys and {leaf.values.Count} values");
                        }
                        for (int i = 0; i < Math.Min(leaf.keys.Count, leaf.values.Count); i++)
                        {
                            Report.Rows.Add(new KeyValuePair<K, V>(leaf.keys.Get(i), leaf.values.Get(i)));
                        }
                        return;
                    }
                    if (node is not InternalNode<K, V, TKeyContainer> inner)
                    {
                        Report.Violations.Add($"page {id} is neither a leaf nor an internal page");
                        return;
                    }
                    Report.InternalPages++;
                    Keys(inner, "internal page", hasLower, lower, hasUpper, upper);
                    if (inner.keys.Count == 0)
                    {
                        Report.Violations.Add($"internal page {id} has no separator");
                    }
                    if (inner.children.Count != inner.keys.Count + 1)
                    {
                        Report.Violations.Add($"internal page {id} has {inner.keys.Count} separators and {inner.children.Count} children");
                    }
                    Size(inner);
                    Report.LargestInternalPageKeys = Math.Max(Report.LargestInternalPageKeys, inner.keys.Count);
                    // Copied out: keys pointing into the page need its rent
                    for (int i = 0; i < inner.keys.Count; i++)
                    {
                        separators.Add(inner.keys.Get(i));
                    }
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        children.Add(inner.children[i]);
                    }
                }
                finally
                {
                    node.Return();
                }
                for (int i = 0; i < children.Count; i++)
                {
                    bool childLower = i > 0 ? i - 1 < separators.Count : hasLower;
                    bool childUpper = i < separators.Count || hasUpper;
                    await Visit(children[i], depth + 1,
                        childLower, i > 0 && i - 1 < separators.Count ? separators[i - 1] : lower,
                        childUpper, i < separators.Count ? separators[i] : upper);
                }
            }

            // A full internal page fits, or holds at most 16 separators
            private void Size(InternalNode<K, V, TKeyContainer> inner)
            {
                // A tree is made with both set
                int pageSize = Tree.m_options.PageSizeBytes ?? int.MaxValue;
                int bucketSize = Tree.m_options.BucketSize ?? int.MaxValue;
                if (Tree.m_options.UseByteBasedPageSizes)
                {
                    int bytes = inner.GetByteSize();
                    if (bytes > pageSize && inner.keys.Count > 16)
                    {
                        Report.SizeViolations.Add($"internal page {inner.Id}: {bytes} bytes in {inner.keys.Count} separators, page size {pageSize}");
                    }
                }
                // Such a tree splits a page that reaches its bucket size
                else if (inner.keys.Count >= bucketSize)
                {
                    Report.SizeViolations.Add($"internal page {inner.Id}: {inner.keys.Count} separators, bucket size {bucketSize}");
                }
            }
        }

        public static async Task<TreeCheckReport<K, V>> CheckAsync<K, V, TKeyContainer, TValueContainer>(IBPlusTree<K, V, TKeyContainer, TValueContainer> tree)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            var checkedTree = (BPlusTree<K, V, TKeyContainer, TValueContainer>)tree;
            var report = new TreeCheckReport<K, V>();
            var walk = new Walk<K, V, TKeyContainer, TValueContainer>() { Tree = checkedTree, Report = report };
            var metadata = checkedTree.m_stateClient.Metadata!;
            await walk.Visit(metadata.Root, 0, false, default, false, default);

            var leaves = walk.Leaves;
            report.Depth = leaves.Count > 0 ? leaves[0].Depth : 0;
            for (int i = 0; i < leaves.Count; i++)
            {
                if (leaves[i].Depth != report.Depth)
                {
                    report.Violations.Add($"leaf {leaves[i].Id} is at depth {leaves[i].Depth}, the first leaf at {report.Depth}");
                }
                long next = i + 1 < leaves.Count ? leaves[i + 1].Id : 0;
                if (leaves[i].Next != next)
                {
                    report.Violations.Add($"leaf {leaves[i].Id} points on to {leaves[i].Next}, the next leaf is {next}");
                }
                long previous = i > 0 ? leaves[i - 1].Id : 0;
                if (checkedTree.m_usePreviousPointer && leaves[i].Previous != previous)
                {
                    report.Violations.Add($"leaf {leaves[i].Id} points back to {leaves[i].Previous}, the leaf before is {previous}");
                }
            }
            // A tree sized by key count does not keep its depth
            if (checkedTree.m_options.UseByteBasedPageSizes && metadata.Depth != report.Depth)
            {
                report.Violations.Add($"the metadata says depth {metadata.Depth}, the leaves are at {report.Depth}");
            }
            if (leaves.Count > 0 && metadata.Left != leaves[0].Id)
            {
                report.Violations.Add($"the metadata's leftmost leaf is {metadata.Left}, the walk's is {leaves[0].Id}");
            }
            return report;
        }
    }
}
