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

using FlowtideDotNet.Storage.Tree.Diagnostics;
using System.Buffers;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal partial class BPlusTree<K, V, TKeyContainer, TValueContainer> : ITreeCensusSource
    {
        // Counts what a serializer writes and keeps none of it
        private sealed class CountingBufferWriter : IBufferWriter<byte>
        {
            private byte[] _buffer = new byte[4096];

            public long Written { get; private set; }

            public void Advance(int count)
            {
                Written += count;
            }

            public Memory<byte> GetMemory(int sizeHint = 0)
            {
                Grow(sizeHint);
                return _buffer;
            }

            public Span<byte> GetSpan(int sizeHint = 0)
            {
                Grow(sizeHint);
                return _buffer;
            }

            private void Grow(int sizeHint)
            {
                if (sizeHint > _buffer.Length)
                {
                    _buffer = new byte[Math.Max(sizeHint, _buffer.Length * 2)];
                }
            }
        }

        // One level's counts while walking
        private sealed class CensusCounts
        {
            public long Pages;
            public long Keys;
            public long Children;
            public long LogicalBytes;
            public long SerializedBytes;
            public long Largest;
            public long Smallest = long.MaxValue;
            public long OverPageSize;
            public long OverPageSizeFewKeys;
            public long UnderMinimum;
        }

        // No sound tree is this deep
        private const int CensusMaxDepth = 64;

        /// <summary>
        /// Counts the tree's pages per level.
        /// No other thread may read or write the tree meanwhile.
        /// </summary>
        public async ValueTask<TreeCensus> TakeCensusAsync(string name, bool ephemeral, CancellationToken cancellationToken = default)
        {
            var metadata = m_stateClient.Metadata;
            if (metadata == null)
            {
                throw new InvalidOperationException($"Tree '{name}' has no metadata, it was reset or never initialized.");
            }
            // The size the tree splits at, kept with its checkpoint
            int pageSizeBytes = metadata.PageSizeBytes;
            // Sized with the serializer the pages are read with
            var serializer = new BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer>(m_pageKeySerializer, m_options.ValueSerializer, m_options.MemoryAllocator);
            serializer.UseInternalOperations(m_separatorMode != SeparatorMode.FullKeys);
            var writer = new CountingBufferWriter();
            var leaves = new CensusCounts();
            var internals = new List<CensusCounts>();
            var path = new long[CensusMaxDepth];
            int shallowestLeaf = int.MaxValue;
            int deepestLeaf = -1;
            bool childless = false;

            // Depth first: one node's children per level are pending
            var pending = new Stack<(long id, int depth)>();
            pending.Push((metadata.Root, 0));
            while (pending.Count > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var (id, depth) = pending.Pop();
                if (depth >= CensusMaxDepth)
                {
                    throw new InvalidOperationException($"Tree '{name}' is deeper than {CensusMaxDepth} levels at page {id}.");
                }
                // The pages above this one are its ancestors
                for (int i = 0; i < depth; i++)
                {
                    if (path[i] == id)
                    {
                        throw new InvalidOperationException($"Page {id} of tree '{name}' is its own ancestor.");
                    }
                }
                path[depth] = id;
                // A missing page throws from the state client
                var node = (await m_stateClient.GetValue(id))!;
                try
                {
                    // The lock eviction takes: the page is not written meanwhile
                    node.EnterWriteLock();
                    try
                    {
                        CensusCounts counts;
                        long logical;
                        int keys;
                        bool fewKeys;
                        if (node is InternalNode<K, V, TKeyContainer> internalNode)
                        {
                            while (internals.Count <= depth)
                            {
                                internals.Add(new CensusCounts());
                            }
                            counts = internals[depth];
                            // A tree sized by key count has no byte sizes
                            logical = m_isByteBased ? internalNode.GetByteSize() : 0;
                            keys = internalNode.keys.Count;
                            fewKeys = keys <= minPageSizeBeforeSplit;
                            counts.Children += internalNode.children.Count;
                            childless |= internalNode.children.Count == 0;
                            for (int i = internalNode.children.Count - 1; i >= 0; i--)
                            {
                                pending.Push((internalNode.children[i], depth + 1));
                            }
                        }
                        else if (node is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
                        {
                            counts = leaves;
                            logical = m_isByteBased ? leaf.GetByteSize() : 0;
                            keys = leaf.keys.Count;
                            // The bulk path keeps a leaf of this many keys whole
                            fewKeys = keys <= minPageSizeBeforeSplit;
                            shallowestLeaf = Math.Min(shallowestLeaf, depth);
                            deepestLeaf = Math.Max(deepestLeaf, depth);
                        }
                        else
                        {
                            throw new InvalidOperationException($"Page {id} of tree '{name}' is a {node.GetType().Name}.");
                        }
                        long before = writer.Written;
                        serializer.Serialize(writer, node);
                        counts.Pages++;
                        counts.Keys += keys;
                        counts.LogicalBytes += logical;
                        counts.SerializedBytes += writer.Written - before;
                        counts.Largest = Math.Max(counts.Largest, logical);
                        counts.Smallest = Math.Min(counts.Smallest, logical);
                        if (m_isByteBased)
                        {
                            if (logical > pageSizeBytes)
                            {
                                counts.OverPageSize++;
                                if (fewKeys)
                                {
                                    counts.OverPageSizeFewKeys++;
                                }
                            }
                            // The rule a write merges a page by
                            if (depth > 0 && ((logical <= byteMinSize && (!m_inOrderSplits || node is not LeafNode<K, V, TKeyContainer, TValueContainer> { next: 0 })) || keys < minPageSize))
                            {
                                counts.UnderMinimum++;
                            }
                        }
                    }
                    finally
                    {
                        node.ExitWriteLock();
                    }
                }
                finally
                {
                    node.Return();
                }
            }
            if (!ReferenceEquals(metadata, m_stateClient.Metadata))
            {
                throw new InvalidOperationException($"Tree '{name}' changed while its pages were counted.");
            }

            // Leaves first, then the internal levels from the lowest up
            var levels = new TreeCensusLevel[internals.Count + 1];
            levels[0] = Level(0, leaves);
            for (int depth = 0; depth < internals.Count; depth++)
            {
                levels[internals.Count - depth] = Level(internals.Count - depth, internals[depth]);
            }
            bool balanced = !childless && deepestLeaf >= 0 && shallowestLeaf == deepestLeaf && deepestLeaf == internals.Count;
            return new TreeCensus(name, ephemeral, m_isByteBased, pageSizeBytes, metadata.Depth, levels.Length, balanced, levels);
        }

        private static TreeCensusLevel Level(int height, CensusCounts counts)
        {
            return new TreeCensusLevel(height)
            {
                Pages = counts.Pages,
                Keys = counts.Keys,
                Children = counts.Children,
                LogicalBytes = counts.LogicalBytes,
                SerializedBytes = counts.SerializedBytes,
                LargestPageBytes = counts.Largest,
                SmallestPageBytes = counts.Pages == 0 ? 0 : counts.Smallest,
                PagesOverPageSize = counts.OverPageSize,
                PagesOverPageSizeWithFewKeys = counts.OverPageSizeFewKeys,
                PagesUnderMinimum = counts.UnderMinimum
            };
        }
    }
}
