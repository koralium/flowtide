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
using System.Buffers;
using System.Diagnostics;
using System.Numerics;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal partial class BPlusTree<K, V, TKeyContainer, TValueContainer>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        public ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> LeftLeaf()
        {
            Debug.Assert(m_stateClient.Metadata != null);

            var getFirstTask = m_stateClient.GetValue(m_stateClient.Metadata.Left);

            if (!getFirstTask.IsCompleted)
            {
                return LeftLeaf_Slow(getFirstTask);
            }
            return ValueTask.FromResult((getFirstTask.Result as LeafNode<K, V, TKeyContainer, TValueContainer>)!);
        }

        private async ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> LeftLeaf_Slow(ValueTask<IBPlusTreeNode?> getNodeTask)
        {
            var node = await getNodeTask;
            return (node as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
        }


        public ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> SearchRoot(in K key, in IBplusTreeComparer<K, TKeyContainer> searchComparer)
        {
            Debug.Assert(m_stateClient.Metadata != null);

            var rootTask = m_stateClient.GetValue(m_stateClient.Metadata.Root);

            if (!rootTask.IsCompletedSuccessfully)
            {
                return SearchRoot_Slow(key, rootTask, searchComparer);
            }
            return SearchLeafNodeForRead_AfterTask(key, rootTask.Result!, searchComparer);
        }

        private async ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> SearchRoot_Slow(K key, ValueTask<IBPlusTreeNode?> task, IBplusTreeComparer<K, TKeyContainer> searchComparer)
        {
            var root = await task;
            return await SearchLeafNodeForRead_AfterTask(key, root!, searchComparer);
        }

        private ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> SearchLeafNodeForRead_AfterTask(in K key, in IBPlusTreeNode node, in IBplusTreeComparer<K, TKeyContainer> searchComparer)
        {
            if (node is LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
            {
                return new ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>>(leaf);
            }
            else if (node is InternalNode<K, V, TKeyContainer> parentNode)
            {
                return SearchLeafNodeForReadInternal(key, parentNode, searchComparer);
            }
            throw new NotImplementedException();
        }

        private ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> SearchLeafNodeForReadInternal(K key, InternalNode<K, V, TKeyContainer> node, IBplusTreeComparer<K, TKeyContainer> searchComparer)
        {
            var index = searchComparer.FindIndex(key, node.keys);
            if (index < 0)
            {
                index = ~index;
            }
            var child = node.children[index];
            node.Return();
            var childNodeTask = m_stateClient.GetValue(child);

            if (!childNodeTask.IsCompletedSuccessfully)
            {
                return SearchLeafNodeForReadInternal_Slow(key, childNodeTask, searchComparer);
            }
            return SearchLeafNodeForRead_AfterTask(key, childNodeTask.Result!, searchComparer);
        }

        private async ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> SearchLeafNodeForReadInternal_Slow(K key, ValueTask<IBPlusTreeNode?> task, IBplusTreeComparer<K, TKeyContainer> searchComparer)
        {
            var childNode = await task;
            return await SearchLeafNodeForRead_AfterTask(key, childNode!, searchComparer);
        }

        public readonly struct LeafBatchMapping
        {
            public readonly long LeafId;
            public readonly int Offset;
            public readonly int Length;
            public readonly long ParentId;

            public LeafBatchMapping(long leafId, int offset, int length, long parentId)
            {
                LeafId = leafId;
                Offset = offset;
                Length = length;
                ParentId = parentId;
            }
        }

        // Every key goes on past its leaf's end
        internal ValueTask RouteBatchRootAsync(
            K[] keys,
            int batchLength,
            int[] sortedIndices,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            List<LeafBatchMapping> mappings,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer)
        {
            return RouteBatchRootAsync<AllMatches>(keys, batchLength, sortedIndices, searchComparer, mappings, lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer, null, null);
        }

        internal async ValueTask RouteBatchRootAsync<TMatches>(
            K[] keys, 
            int batchLength,
            int[] sortedIndices, 
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            List<LeafBatchMapping> mappings,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer,
            IBPlusTreeSearchEnd<TKeyContainer>? searchEnd,
            int[]? leavesAfter)
            where TMatches : struct, IBulkSearchMatches
        {
            Debug.Assert(m_stateClient.Metadata != null);

            int depth = m_stateClient.Metadata.Depth;

            int safeArenaSize = depth == 0 ? 0 : depth * batchLength;
            var workspace = depth > 0 ? ArrayPool<(long, int, int)>.Shared.Rent(safeArenaSize) : null;

            try
            {
                if (depth == 0)
                {
                    // If depth 0 it is just a leaf as root
                    mappings.Add(new LeafBatchMapping(m_stateClient.Metadata.Root, 0, batchLength, -1));
                }
                else
                {
                    var rootTask = m_stateClient.GetValue(m_stateClient.Metadata.Root);
                    var root = (rootTask.IsCompletedSuccessfully ? rootTask.Result : await rootTask)
                                as InternalNode<K, V, TKeyContainer>;

                    await RouteBatchInternalAsync<TMatches>(
                        keys, sortedIndices, 0, batchLength,
                        root!, depth, searchComparer, mappings, workspace!, 0, lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer, searchEnd, leavesAfter);
                }
            }
            finally
            {
                if (workspace != null)
                {
                    ArrayPool<(long, int, int)>.Shared.Return(workspace);
                }
            }
        }

        private void FindBoundries(
            K[] keys,
            int[] sortedIndices,
            int offset,
            int length,
            InternalNode<K, V, TKeyContainer> node,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer
            )
        {
            
            var sortedIndicesSpan = sortedIndices.AsSpan(offset, length);
            var lowerBoundsSpan = lowerBoundsBuffer.AsSpan(offset, length);
            var upperBoundsSpan = upperBoundsBuffer.AsSpan(offset, length);
            var lookupBufferSpan = lookupBuffer.AsSpan(offset, length);
            searchComparer.FindBoundriesBulk(keys, sortedIndicesSpan, node.keys, lowerBoundsSpan, upperBoundsSpan, lookupBufferSpan);
        }

        // The last child that can hold rows of a searched key
        private static int LastChild(InternalNode<K, V, TKeyContainer> node, int lower, int upper, IBPlusTreeSearchEnd<TKeyContainer> searchEnd)
        {
            if (lower < 0)
            {
                // The key sorts before the separator there
                return ~lower;
            }
            return upper >= lower && searchEnd.EndsAtSeparator(in node.keys, upper) ? upper : upper + 1;
        }

        // For each key: how many leaves after its first can hold it
        private static void CountLeavesAfter(
            InternalNode<K, V, TKeyContainer> node,
            int[] sortedIndices,
            int offset,
            int end,
            int[] lowerBounds,
            int[] upperBounds,
            IBPlusTreeSearchEnd<TKeyContainer> searchEnd,
            int[] leavesAfter)
        {
            int lastChild = node.keys.Count;
            for (int i = offset; i < end; i++)
            {
                int lower = lowerBounds[i];
                int first = lower < 0 ? ~lower : lower;
                int last = LastChild(node, lower, upperBounds[i], searchEnd);
                // This page has no separator after its last child
                leavesAfter[sortedIndices[i]] = last >= lastChild ? int.MaxValue : last - first;
            }
        }

        private async ValueTask RouteBatchInternalAsync<TMatches>(
            K[] keys,
            int[] sortedIndices,
            int offset,
            int length,
            InternalNode<K, V, TKeyContainer> node,
            int currentDepth,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            List<LeafBatchMapping> mappings,
            (long pointer, int offset, int length)[] workspace,
            int workspaceStartIndex,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer,
            IBPlusTreeSearchEnd<TKeyContainer>? searchEnd,
            int[]? leavesAfter
            )
            where TMatches : struct, IBulkSearchMatches
        {
            int sliceCount = 0;
            int currentOffset = offset;
            int end = offset + length;

            FindBoundries(keys, sortedIndices, offset, length, node, searchComparer, lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer);
            if (TMatches.StopsAtSeparator && currentDepth == 1)
            {
                CountLeavesAfter(node, sortedIndices, offset, end, lowerBoundsBuffer, upperBoundsBuffer, searchEnd!, leavesAfter!);
            }
            while (currentOffset < end)
            {
                int targetChildIndex = lowerBoundsBuffer[currentOffset];
                if (targetChildIndex < 0) targetChildIndex = ~targetChildIndex;

                int itemsForThisChild;

                if (targetChildIndex == node.keys.Count)
                {
                    itemsForThisChild = end - currentOffset;
                }
                else
                {
                    // Normal look-ahead for non-last children
                    itemsForThisChild = 1;
                    while (currentOffset + itemsForThisChild < end)
                    {
                        int nextChildIndex = lowerBoundsBuffer[currentOffset + itemsForThisChild];
                        if (nextChildIndex < 0) nextChildIndex = ~nextChildIndex;

                        if (nextChildIndex == targetChildIndex) itemsForThisChild++;
                        else break;
                    }
                }

                workspace[workspaceStartIndex + sliceCount] =
                    (node.children[targetChildIndex], currentOffset, itemsForThisChild);

                sliceCount++;
                currentOffset += itemsForThisChild;
            }

            node.Return();

            for (int i = 0; i < sliceCount; i++)
            {
                var slice = workspace[workspaceStartIndex + i];

                if (currentDepth == 1)
                {
                    // At leaf id
                    mappings.Add(new LeafBatchMapping(slice.pointer, slice.offset, slice.length, node.Id));
                }
                else
                {
                    var childNodeTask = m_stateClient.GetValue(slice.pointer);
                    var rawChildNode = childNodeTask.IsCompletedSuccessfully
                        ? childNodeTask.Result!
                        : (await childNodeTask)!;

                    var internalChild = (InternalNode<K, V, TKeyContainer>)rawChildNode;

                    await RouteBatchInternalAsync<TMatches>(
                        keys, sortedIndices, slice.offset, slice.length,
                        internalChild, currentDepth - 1, searchComparer,
                        mappings, workspace, workspaceStartIndex + sliceCount,
                        lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer, searchEnd, leavesAfter);
                }
            }
        }

        internal ValueTask RouteBatchWithVisitPlanRootAsync(
            K[] keys,
            int batchLength,
            int[] sortedIndices,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            List<LeafBatchMapping> mappings,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer,
            List<long> leafVisitPlan,
            List<int>? mappingPlanIndices = null)
        {
            return RouteBatchWithVisitPlanRootAsync<AllMatches>(keys, batchLength, sortedIndices, searchComparer, mappings, lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer, leafVisitPlan, mappingPlanIndices, null, null);
        }

        internal async ValueTask RouteBatchWithVisitPlanRootAsync<TMatches>(
            K[] keys,
            int batchLength,
            int[] sortedIndices,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            List<LeafBatchMapping> mappings,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer,
            List<long> leafVisitPlan,
            List<int>? mappingPlanIndices,
            IBPlusTreeSearchEnd<TKeyContainer>? searchEnd,
            int[]? leavesAfter)
            where TMatches : struct, IBulkSearchMatches
        {
            Debug.Assert(m_stateClient.Metadata != null);

            int depth = m_stateClient.Metadata.Depth;

            int safeArenaSize = depth == 0 ? 0 : depth * batchLength;
            var workspace = depth > 0 ? ArrayPool<(long, int, int)>.Shared.Rent(safeArenaSize) : null;

            try
            {
                if (depth == 0)
                {
                    mappings.Add(new LeafBatchMapping(m_stateClient.Metadata.Root, 0, batchLength, -1));
                }
                else
                {
                    var rootTask = m_stateClient.GetValue(m_stateClient.Metadata.Root);
                    var rawRoot = rootTask.IsCompletedSuccessfully ? rootTask.Result : await rootTask;
                    if (rawRoot is not InternalNode<K, V, TKeyContainer> root)
                    {
                        rawRoot?.Return();
                        throw new InvalidOperationException("Expected an internal root node when routing a multi-level tree.");
                    }

                    await RouteBatchWithVisitPlanInternalAsync<TMatches>(
                        keys, sortedIndices, 0, batchLength,
                        root, depth, searchComparer, mappings, workspace!, 0,
                        lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer, leafVisitPlan, mappingPlanIndices, searchEnd, leavesAfter);
                }
            }
            finally
            {
                if (workspace != null)
                {
                    ArrayPool<(long, int, int)>.Shared.Return(workspace);
                }
            }
        }

        private async ValueTask RouteBatchWithVisitPlanInternalAsync<TMatches>(
            K[] keys,
            int[] sortedIndices,
            int offset,
            int length,
            InternalNode<K, V, TKeyContainer> node,
            int currentDepth,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            List<LeafBatchMapping> mappings,
            (long pointer, int offset, int length)[] workspace,
            int workspaceStartIndex,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer,
            List<long> leafVisitPlan,
            List<int>? mappingPlanIndices,
            IBPlusTreeSearchEnd<TKeyContainer>? searchEnd,
            int[]? leavesAfter)
            where TMatches : struct, IBulkSearchMatches
        {
            int sliceCount = 0;
            int currentOffset = offset;
            int end = offset + length;
            int lastAddedChildIdx = -1;
            long nodeId = node.Id;

            try
            {
                FindBoundries(keys, sortedIndices, offset, length, node, searchComparer, lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer);
                if (TMatches.StopsAtSeparator && currentDepth == 1)
                {
                    CountLeavesAfter(node, sortedIndices, offset, end, lowerBoundsBuffer, upperBoundsBuffer, searchEnd!, leavesAfter!);
                }
                while (currentOffset < end)
                {
                    int targetChildIndex = lowerBoundsBuffer[currentOffset];
                    if (targetChildIndex < 0) targetChildIndex = ~targetChildIndex;

                    int itemsForThisChild;

                    if (targetChildIndex == node.keys.Count)
                    {
                        itemsForThisChild = end - currentOffset;
                    }
                    else
                    {
                        itemsForThisChild = 1;
                        while (currentOffset + itemsForThisChild < end)
                        {
                            int nextChildIndex = lowerBoundsBuffer[currentOffset + itemsForThisChild];
                            if (nextChildIndex < 0) nextChildIndex = ~nextChildIndex;

                            if (nextChildIndex == targetChildIndex) itemsForThisChild++;
                            else break;
                        }
                    }

                    if (currentDepth == 1)
                    {
                        // Record each leaf in [targetChildIndex .. max(upperBounds + 1)] for continuation prefetch.
                        int maxLastChild = targetChildIndex;
                        int maxChildIdx = node.children.Count - 1;
                        for (int k = 0; k < itemsForThisChild; k++)
                        {
                            int lowK = lowerBoundsBuffer[currentOffset + k];
                            if (lowK >= 0)
                            {
                                int upK = upperBoundsBuffer[currentOffset + k];
                                if (upK >= lowK)
                                {
                                    int last = upK + 1;
                                    if (TMatches.StopsAtSeparator)
                                    {
                                        // Counted above; the most means past this page
                                        int after = leavesAfter![sortedIndices[currentOffset + k]];
                                        last = after == int.MaxValue ? maxChildIdx : lowK + after;
                                    }
                                    if (last > maxChildIdx) last = maxChildIdx;
                                    if (last > maxLastChild) maxLastChild = last;
                                }
                            }
                        }

                        int mappingPlanIdx;
                        if (targetChildIndex > lastAddedChildIdx)
                        {
                            long firstChildId = node.children[targetChildIndex];
                            mappingPlanIdx = (leafVisitPlan.Count > 0 && leafVisitPlan[leafVisitPlan.Count - 1] == firstChildId)
                                ? leafVisitPlan.Count - 1
                                : leafVisitPlan.Count;
                        }
                        else
                        {
                            mappingPlanIdx = leafVisitPlan.Count - (lastAddedChildIdx - targetChildIndex) - 1;
                        }

                        int startChild = targetChildIndex > lastAddedChildIdx ? targetChildIndex : lastAddedChildIdx + 1;
                        for (int c = startChild; c <= maxLastChild; c++)
                        {
                            long childId = node.children[c];
                            if (leafVisitPlan.Count == 0 || leafVisitPlan[leafVisitPlan.Count - 1] != childId)
                            {
                                leafVisitPlan.Add(childId);
                            }
                        }
                        if (maxLastChild > lastAddedChildIdx)
                        {
                            lastAddedChildIdx = maxLastChild;
                        }

                        Debug.Assert(mappingPlanIdx >= 0 && mappingPlanIdx < leafVisitPlan.Count && leafVisitPlan[mappingPlanIdx] == node.children[targetChildIndex]);
                        mappingPlanIndices?.Add(mappingPlanIdx);
                    }

                    workspace[workspaceStartIndex + sliceCount] =
                        (node.children[targetChildIndex], currentOffset, itemsForThisChild);

                    sliceCount++;
                    currentOffset += itemsForThisChild;
                }
            }
            finally
            {
                node.Return();
            }

            for (int i = 0; i < sliceCount; i++)
            {
                var slice = workspace[workspaceStartIndex + i];

                if (currentDepth == 1)
                {
                    mappings.Add(new LeafBatchMapping(slice.pointer, slice.offset, slice.length, nodeId));
                }
                else
                {
                    var childNodeTask = m_stateClient.GetValue(slice.pointer);
                    var rawChildNode = childNodeTask.IsCompletedSuccessfully
                        ? childNodeTask.Result
                        : await childNodeTask;

                    if (rawChildNode is not InternalNode<K, V, TKeyContainer> internalChild)
                    {
                        rawChildNode?.Return();
                        throw new InvalidOperationException("Expected an internal child node while routing above leaf level.");
                    }

                    await RouteBatchWithVisitPlanInternalAsync<TMatches>(
                        keys, sortedIndices, slice.offset, slice.length,
                        internalChild, currentDepth - 1, searchComparer,
                        mappings, workspace, workspaceStartIndex + sliceCount,
                        lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer, leafVisitPlan, mappingPlanIndices, searchEnd, leavesAfter);
                }
            }
        }

        internal async ValueTask RouteSortedBatchRootAsync(
            K[] keys,
            int batchLength,
            int[] sortedIndices,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            List<LeafBatchMapping> mappings,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer)
        {
            Debug.Assert(m_stateClient.Metadata != null);

            int depth = m_stateClient.Metadata.Depth;

            int safeArenaSize = depth == 0 ? 0 : depth * batchLength;
            var workspace = depth > 0 ? ArrayPool<(long, int, int)>.Shared.Rent(safeArenaSize) : null;

            try
            {
                if (depth == 0)
                {
                    mappings.Add(new LeafBatchMapping(m_stateClient.Metadata.Root, 0, batchLength, -1));
                }
                else
                {
                    var rootTask = m_stateClient.GetValue(m_stateClient.Metadata.Root);
                    var root = (rootTask.IsCompletedSuccessfully ? rootTask.Result : await rootTask)
                                as InternalNode<K, V, TKeyContainer>;

                    await RouteSortedBatchInternalAsync(
                        keys, sortedIndices, 0, batchLength,
                        root!, depth, searchComparer, mappings, workspace!, 0, lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer);
                }
            }
            finally
            {
                if (workspace != null)
                {
                    ArrayPool<(long, int, int)>.Shared.Return(workspace);
                }
            }
        }

        private static int TryRouteSortedSlice(
            K[] keys,
            int[] sortedIndices,
            int offset,
            int length,
            InternalNode<K, V, TKeyContainer> node,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            (long pointer, int offset, int length)[] workspace,
            int workspaceStartIndex)
        {
            int nodeKeyCount = node.keys.Count;
            if (length < 16 || nodeKeyCount == 0)
            {
                return -1;
            }

            int end = offset + length;
            int firstIdx = searchComparer.FindBoundries(in keys[sortedIndices[offset]], in node.keys, 0, nodeKeyCount - 1).lowerBounds;
            if (firstIdx < 0) firstIdx = ~firstIdx;

            int lastIdx;
            if (firstIdx == nodeKeyCount)
            {
                lastIdx = nodeKeyCount;
            }
            else
            {
                lastIdx = searchComparer.FindBoundries(in keys[sortedIndices[end - 1]], in node.keys, firstIdx, nodeKeyCount - 1).lowerBounds;
                if (lastIdx < 0) lastIdx = ~lastIdx;
            }

            if (firstIdx == lastIdx)
            {
                workspace[workspaceStartIndex] = (node.children[firstIdx], offset, length);
                return 1;
            }

            int childSpan = lastIdx - firstIdx;
            int logLen = BitOperations.Log2((uint)length) + 1;
            if (childSpan <= 0 || (long)childSpan * logLen * 8 >= length)
            {
                return -1;
            }

            // Dense sorted range: binary-search each separator boundary in the sorted keys.
            int sliceCount = 0;
            int pos = offset;
            for (int c = firstIdx; c < lastIdx && pos < end; c++)
            {
                if (c > firstIdx)
                {
                    int posLb = searchComparer.FindBoundries(in keys[sortedIndices[pos]], in node.keys, c, c).lowerBounds;
                    if (posLb < 0 && ~posLb > c)
                    {
                        continue;
                    }
                }

                int lo = pos + 1;
                int hi = end;
                while (lo < hi)
                {
                    int mid = lo + ((hi - lo) >> 1);
                    int midLb = searchComparer.FindBoundries(in keys[sortedIndices[mid]], in node.keys, c, c).lowerBounds;
                    if (midLb < 0 && ~midLb > c)
                    {
                        hi = mid;
                    }
                    else
                    {
                        lo = mid + 1;
                    }
                }
                workspace[workspaceStartIndex + sliceCount] = (node.children[c], pos, lo - pos);
                sliceCount++;
                pos = lo;
            }
            if (pos < end)
            {
                workspace[workspaceStartIndex + sliceCount] = (node.children[lastIdx], pos, end - pos);
                sliceCount++;
            }
            return sliceCount;
        }

        private async ValueTask RouteSortedBatchInternalAsync(
            K[] keys,
            int[] sortedIndices,
            int offset,
            int length,
            InternalNode<K, V, TKeyContainer> node,
            int currentDepth,
            IBplusTreeComparer<K, TKeyContainer> searchComparer,
            List<LeafBatchMapping> mappings,
            (long pointer, int offset, int length)[] workspace,
            int workspaceStartIndex,
            int[] lowerBoundsBuffer,
            int[] upperBoundsBuffer,
            int[] lookupBuffer)
        {
            int sliceCount = TryRouteSortedSlice(keys, sortedIndices, offset, length, node, searchComparer, workspace, workspaceStartIndex);
            if (sliceCount < 0)
            {
                sliceCount = 0;
                int currentOffset = offset;
                int end = offset + length;
                int nodeKeyCount = node.keys.Count;

                FindBoundries(keys, sortedIndices, offset, length, node, searchComparer, lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer);
                while (currentOffset < end)
                {
                    int targetChildIndex = lowerBoundsBuffer[currentOffset];
                    if (targetChildIndex < 0) targetChildIndex = ~targetChildIndex;

                    int itemsForThisChild;

                    if (targetChildIndex == nodeKeyCount)
                    {
                        itemsForThisChild = end - currentOffset;
                    }
                    else
                    {
                        itemsForThisChild = 1;
                        while (currentOffset + itemsForThisChild < end)
                        {
                            int nextChildIndex = lowerBoundsBuffer[currentOffset + itemsForThisChild];
                            if (nextChildIndex < 0) nextChildIndex = ~nextChildIndex;

                            if (nextChildIndex == targetChildIndex) itemsForThisChild++;
                            else break;
                        }
                    }

                    workspace[workspaceStartIndex + sliceCount] =
                        (node.children[targetChildIndex], currentOffset, itemsForThisChild);

                    sliceCount++;
                    currentOffset += itemsForThisChild;
                }
            }

            node.Return();

            for (int i = 0; i < sliceCount; i++)
            {
                var slice = workspace[workspaceStartIndex + i];

                if (currentDepth == 1)
                {
                    mappings.Add(new LeafBatchMapping(slice.pointer, slice.offset, slice.length, node.Id));
                }
                else
                {
                    var childNodeTask = m_stateClient.GetValue(slice.pointer);
                    var rawChildNode = childNodeTask.IsCompletedSuccessfully
                        ? childNodeTask.Result!
                        : (await childNodeTask)!;

                    var internalChild = (InternalNode<K, V, TKeyContainer>)rawChildNode;

                    await RouteSortedBatchInternalAsync(
                        keys, sortedIndices, slice.offset, slice.length,
                        internalChild, currentDepth - 1, searchComparer,
                        mappings, workspace, workspaceStartIndex + sliceCount,
                        lowerBoundsBuffer, upperBoundsBuffer, lookupBuffer);
                }
            }
        }

        public async ValueTask<(long NodeId, int Depth, int ChildCount)> RouteSingleLevelBatchAsync(
            long nodeId,
            ReadOnlyMemory<(K BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
            List<long>? orderedChildren = null)
        {
            outputSlices.Clear();
            orderedChildren?.Clear();
            Debug.Assert(m_stateClient.Metadata != null);
            int depth;
            if (nodeId < 0)
            {
                nodeId = m_stateClient.Metadata.Root;
                depth = m_stateClient.Metadata.Depth;
                if (depth == 0)
                {
                    return (nodeId, 0, 0);
                }
            }
            else
            {
                depth = -1;
            }

            var rawNodeTask = m_stateClient.GetValue(nodeId);
            var rawNode = rawNodeTask.IsCompletedSuccessfully ? rawNodeTask.Result : await rawNodeTask;
            if (rawNode is not InternalNode<K, V, TKeyContainer> node)
            {
                rawNode?.Return();
                return (nodeId, 0, 0);
            }

            int childCount = node.children.Count;
            if (depth == 1 || inputSlices.Length == 0)
            {
                node.Return();
                return (nodeId, depth, childCount);
            }

            try
            {
                if (orderedChildren != null)
                {
                    for (int c = 0; c < childCount; c++)
                    {
                        orderedChildren.Add(node.children[c]);
                    }
                }
                RouteSingleLevelBatchSync(node, inputSlices.Span, outputSlices);
            }
            finally
            {
                node.Return();
            }

            return (nodeId, depth, childCount);
        }

        public bool TryRouteSingleLevelBatchFromCache(
            long nodeId,
            ReadOnlySpan<(K BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> inputSlices,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices,
            List<long>? orderedChildren,
            out long resolvedNodeId,
            out int depth,
            out int childCount,
            out long missingPageId)
        {
            outputSlices.Clear();
            orderedChildren?.Clear();
            Debug.Assert(m_stateClient.Metadata != null);
            if (nodeId < 0)
            {
                nodeId = m_stateClient.Metadata.Root;
                depth = m_stateClient.Metadata.Depth;
                if (depth == 0)
                {
                    resolvedNodeId = nodeId;
                    childCount = 0;
                    missingPageId = -1;
                    return true;
                }
            }
            else
            {
                depth = -1;
            }

            resolvedNodeId = nodeId;
            if (!m_stateClient.TryGetCachedValue(nodeId, out var rawNode))
            {
                childCount = 0;
                missingPageId = nodeId;
                return false;
            }

            if (rawNode is not InternalNode<K, V, TKeyContainer> node)
            {
                rawNode?.Return();
                depth = 0;
                childCount = 0;
                missingPageId = -1;
                return true;
            }

            childCount = node.children.Count;
            missingPageId = -1;
            if (depth == 1 || inputSlices.Length == 0)
            {
                node.Return();
                return true;
            }

            try
            {
                if (orderedChildren != null)
                {
                    for (int c = 0; c < childCount; c++)
                    {
                        orderedChildren.Add(node.children[c]);
                    }
                }
                RouteSingleLevelBatchSync(node, inputSlices, outputSlices);
            }
            finally
            {
                node.Return();
            }

            return true;
        }

        public bool IsRoutingNodeCached(long pageId)
        {
            if (pageId < 0)
            {
                var metadata = m_stateClient.Metadata;
                Interlocked.MemoryBarrier();
                if (metadata == null || metadata.Depth == 0)
                {
                    return true;
                }
                pageId = metadata.Root;
            }
            if (m_stateClient.TryGetCachedValue(pageId, out var rawNode))
            {
                rawNode?.Return();
                return true;
            }
            return false;
        }

        public async ValueTask WarmRoutingNodeAsync(long pageId)
        {
            var metadata = m_stateClient.Metadata;
            Interlocked.MemoryBarrier();
            if (metadata == null || metadata.Depth == 0)
            {
                return;
            }
            if (pageId < 0)
            {
                pageId = metadata.Root;
            }
            try
            {
                await m_stateClient.TryWarmPageAsync(pageId);
            }
            catch (FlowtidePersistentStorageException)
            {
                // Advisory routing warm hint: page may no longer exist in persistent storage after a merge or collapse.
            }
            catch (InvalidOperationException ex) when (ex.Message.Contains("Segment not found", StringComparison.Ordinal))
            {
                // Advisory routing warm hint: temporary spill page was freed or removed before read.
            }
        }

        private void RouteSingleLevelBatchSync(
            InternalNode<K, V, TKeyContainer> node,
            ReadOnlySpan<(K BatchRepKey, ReadOnlyMemory<byte> SortedIndicesBytes, int Offset, int Length)> slicesSpan,
            List<(int InputIndex, long ChildId, long PrevChildId, int RelOffset, int Length)> outputSlices)
        {
            int maxLen = 0;
            for (int s = 0; s < slicesSpan.Length; s++)
            {
                if (slicesSpan[s].Length > maxLen)
                {
                    maxLen = slicesSpan[s].Length;
                }
            }
            if (maxLen == 0)
            {
                return;
            }

            int keyCount = node.keys.Count;
            if (keyCount == 0)
            {
                if (node.children.Count > 0)
                {
                    long onlyChild = node.children[0];
                    for (int s = 0; s < slicesSpan.Length; s++)
                    {
                        if (slicesSpan[s].Length > 0)
                        {
                            outputSlices.Add((s, onlyChild, -1, 0, slicesSpan[s].Length));
                        }
                    }
                }
                return;
            }

            var allocator = m_options.MemoryAllocator;
            int bytesNeeded = checked(maxLen * sizeof(int));
            FlowtideDotNet.Storage.Memory.FlowtideMemory lowerBoundsMem = default;
            FlowtideDotNet.Storage.Memory.FlowtideMemory upperBoundsMem = default;
            FlowtideDotNet.Storage.Memory.FlowtideMemory lookupBufferMem = default;
            var batchComparer = m_keyComparer as IBatchKeyBoundaryComparer<K, TKeyContainer>;
            try
            {
                lowerBoundsMem = allocator.AllocateMemory(bytesNeeded);
                upperBoundsMem = allocator.AllocateMemory(bytesNeeded);
                lookupBufferMem = allocator.AllocateMemory(bytesNeeded);
                var lowerBounds = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(lowerBoundsMem.Span);
                var upperBounds = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(upperBoundsMem.Span);
                var lookupBuffer = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(lookupBufferMem.Span);

                for (int s = 0; s < slicesSpan.Length; s++)
                {
                    var (repKey, sortedIndicesBytes, offset, length) = slicesSpan[s];
                    if (length == 0)
                    {
                        continue;
                    }

                    var sortedIndices = System.Runtime.InteropServices.MemoryMarshal.Cast<byte, int>(sortedIndicesBytes.Span);
                    if (batchComparer != null)
                    {
                        batchComparer.FindBoundriesForSingleBatch(
                            in repKey,
                            sortedIndices.Slice(offset, length),
                            in node.keys,
                            lowerBounds.Slice(0, length),
                            upperBounds.Slice(0, length),
                            lookupBuffer.Slice(0, length));
                    }
                    else
                    {
                        throw new NotSupportedException($"Comparer {m_keyComparer.GetType().Name} does not implement IBatchKeyBoundaryComparer.");
                    }

                    int i = 0;
                    while (i < length)
                    {
                        int targetChildIndex = lowerBounds[i];
                        if (targetChildIndex < 0)
                        {
                            targetChildIndex = ~targetChildIndex;
                        }

                        int runLen;
                        if (targetChildIndex == keyCount)
                        {
                            runLen = length - i;
                        }
                        else
                        {
                            runLen = 1;
                            while (i + runLen < length)
                            {
                                int nextChildIndex = lowerBounds[i + runLen];
                                if (nextChildIndex < 0)
                                {
                                    nextChildIndex = ~nextChildIndex;
                                }
                                if (nextChildIndex == targetChildIndex)
                                {
                                    runLen++;
                                }
                                else
                                {
                                    break;
                                }
                            }
                        }

                        long prevChildId = targetChildIndex > 0 ? node.children[targetChildIndex - 1] : -1;
                        outputSlices.Add((s, node.children[targetChildIndex], prevChildId, i, runLen));
                        i += runLen;
                    }
                }
            }
            finally
            {
                if (!lowerBoundsMem.IsNull) allocator.Free(ref lowerBoundsMem);
                if (!upperBoundsMem.IsNull) allocator.Free(ref upperBoundsMem);
                if (!lookupBufferMem.IsNull) allocator.Free(ref lookupBufferMem);
            }
        }

        public long StoreBufferPageDirect(TKeyContainer keys, TValueContainer values)
        {
            long pageId;
            try
            {
                pageId = m_stateClient.AllocateTempPageId();
            }
            catch
            {
                keys.Dispose();
                values.Dispose();
                throw;
            }
            var leaf = new LeafNode<K, V, TKeyContainer, TValueContainer>(pageId, keys, values);
            try
            {
                m_stateClient.WriteDirectToTempFileCache(pageId, leaf);
                return pageId;
            }
            finally
            {
                leaf.Dispose();
            }
        }

        public async ValueTask<BPlusTreeBufferPage<K, V, TKeyContainer, TValueContainer>> ReadAndFreeBufferPageDirectAsync(long pageId)
        {
            var rawNode = await m_stateClient.ReadAndFreeFromTempFileCacheAsync(pageId);
            var leaf = (LeafNode<K, V, TKeyContainer, TValueContainer>)rawNode!;
            return new BPlusTreeBufferPage<K, V, TKeyContainer, TValueContainer>(
                leaf,
                leaf.keys,
                leaf.values);
        }

        public bool SupportsBatchBufferPageRead => m_stateClient.SupportsBatchDirectRead;

        public async ValueTask ReadAndFreeBufferPagesDirectBatchAsync(
            ReadOnlyMemory<long> pageIds,
            BPlusTreeBufferPage<K, V, TKeyContainer, TValueContainer>?[] results,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(results);
            int n = pageIds.Length;
            if (results.Length < n)
            {
                throw new ArgumentException("Results array is smaller than pageIds length.", nameof(results));
            }
            if (n == 0)
            {
                return;
            }
            Array.Clear(results, 0, n);
            var rawNodes = ArrayPool<IBPlusTreeNode?>.Shared.Rent(n);
            Array.Clear(rawNodes, 0, n);
            try
            {
                await m_stateClient.ReadAndFreeBatchFromTempFileCacheAsync(pageIds, rawNodes, cancellationToken).ConfigureAwait(false);
                for (int i = 0; i < n; i++)
                {
                    var leaf = (LeafNode<K, V, TKeyContainer, TValueContainer>)rawNodes[i]!;
                    rawNodes[i] = null;
                    results[i] = new BPlusTreeBufferPage<K, V, TKeyContainer, TValueContainer>(
                        leaf,
                        leaf.keys,
                        leaf.values);
                }
            }
            catch
            {
                for (int i = 0; i < n; i++)
                {
                    if (rawNodes[i] != null)
                    {
                        rawNodes[i]!.Return();
                        rawNodes[i] = null;
                    }
                    if (results[i].HasValue)
                    {
                        results[i]!.Value.Dispose();
                        results[i] = null;
                    }
                }
                throw;
            }
            finally
            {
                Array.Clear(rawNodes, 0, n);
                ArrayPool<IBPlusTreeNode?>.Shared.Return(rawNodes);
            }
        }

        public void FreeBufferPageDirect(long pageId)
        {
            m_stateClient.FreeFromTempFileCache(pageId);
        }

        public void ClearBufferTempAllocations()
        {
            m_stateClient.ClearTempFileCacheAllocations();
        }
    }
}
