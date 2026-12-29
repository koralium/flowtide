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

using FlowtideDotNet.Storage.DataStructures;
using System.Diagnostics;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    /// <summary>
    ///  Contains the code for generic write when it splits and merges based on byte size.
    /// </summary>
    /// <typeparam name="K"></typeparam>
    /// <typeparam name="V"></typeparam>
    /// <typeparam name="TKeyContainer"></typeparam>
    /// <typeparam name="TValueContainer"></typeparam>
    internal partial class BPlusTree<K, V, TKeyContainer, TValueContainer>
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        // These constants exist only to have a minimum size so there will be a sufficent fanout.
        // This must be atleast 2x larger than minpagesize
        internal const int minPageSizeBeforeSplit = 16;
        internal const int minPageSize = 4;
        internal const int minPageSizeAfterSplit = 8;

        public ValueTask<GenericWriteOperation> GenericWriteByteBased(ref readonly K key, ref readonly V? value, ref readonly GenericWriteFunction<V> function)
        {
            return GenericWriteRootByteBased(in key, in value, in function);
        }

        /// <summary>
        /// Does a read modify write which takes a function that is called.
        /// </summary>
        /// <param name="key"></param>
        /// <param name="value"></param>
        /// <param name="function"></param>
        /// <returns></returns>
        private ValueTask<GenericWriteOperation> GenericWriteRootByteBased(
            ref readonly K key,
            ref readonly V? value,
            ref readonly GenericWriteFunction<V> function)
        {
            Debug.Assert(m_stateClient.Metadata != null);

            var rootNodeTask = m_stateClient.GetValue(m_stateClient.Metadata.Root);

            if (!rootNodeTask.IsCompletedSuccessfully)
            {
                return GenericWriteRoot_SlowGetRootByteBased(key, value, function, rootNodeTask);
            }
            var rootNode = rootNodeTask.Result;
            return GenericWriteRoot_AfterGetRootByteBased(in rootNode, in key, in value, in function);
        }

        private async ValueTask<GenericWriteOperation> GenericWriteRoot_SlowGetRootByteBased(
            K key,
            V? value,
            GenericWriteFunction<V> function,
            ValueTask<IBPlusTreeNode?> getRootNodeTask)
        {
            var rootNode = await getRootNodeTask.ConfigureAwait(false);
            Debug.Assert(rootNode != null, nameof(rootNode));
            return await GenericWriteRoot_AfterGetRootByteBased(in rootNode, in key, in value, in function).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWriteRoot_AfterGetRootByteBased(
            ref readonly IBPlusTreeNode? rootNode,
            ref readonly K key,
            ref readonly V? value,
            ref readonly GenericWriteFunction<V> function)
        {
            Debug.Assert(m_stateClient.Metadata != null);

            if (rootNode is LeafNode<K, V, TKeyContainer, TValueContainer> leafNode)
            {
                var result = GenericWrite_Leaf(in leafNode, in key, in value, in function);

                var byteSize = leafNode.GetByteSize();
                // No need to check for merging at root leaf, only check for split
                if (byteSize > m_stateClient.Metadata.PageSizeBytes && leafNode.keys.Count > minPageSizeBeforeSplit)
                {
                    var nextId = m_stateClient.GetNewPageId();
                    var emptyKeys = NewInternalKeys();
                    var newParentNode = new InternalNode<K, V, TKeyContainer>(nextId, emptyKeys, m_options.MemoryAllocator);

                    // No lock required
                    newParentNode.children.InsertAt(0, leafNode.Id);
                    PublishMetadata(m_stateClient.Metadata.UpdateRootAndDepth(nextId, m_stateClient.Metadata.Depth + 1));
                    LeafNode<K, V, TKeyContainer, TValueContainer> newNode;

                    newNode = SplitLeafNodeBasedOnBytes(in newParentNode, 0, in leafNode, in byteSize, IsAppend(in result, in key, leafNode));

                    var isFull = false;
                    isFull |= m_stateClient.AddOrUpdate(newParentNode.Id, newParentNode);
                    isFull |= m_stateClient.AddOrUpdate(leafNode.Id, leafNode);
                    isFull |= m_stateClient.AddOrUpdate(newNode.Id, newNode);

                    if (m_usePreviousPointer && newNode.next != 0)
                    {
                        return UpdateRightPrevious(result, newNode, isFull, false);
                    }
                    if (isFull)
                    {
                        rootNode.Return();
                        return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
                    }
                }
                else
                {
                    // Only update node if there is a change
                    if (result != GenericWriteOperation.None)
                    {
                        var isFull = m_stateClient.AddOrUpdate(leafNode.Id, leafNode);

                        if (isFull)
                        {
                            rootNode.Return();
                            return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
                        }
                    }
                }
                rootNode.Return();
                return ValueTask.FromResult(result);
            }
            else if (rootNode is InternalNode<K, V, TKeyContainer> internalNode)
            {
                var resultTask = GenericWrite_InternalByteBased(in internalNode, in key, in value, in function);
                if (!resultTask.IsCompletedSuccessfully)
                {
                    return GenericWriteRoot_SlowInternalByteBased(resultTask, internalNode);
                }
                var result = resultTask.Result;
                return GenericWriteRoot_AfterInternalByteBased(in result, in internalNode);
            }
            throw new NotImplementedException();
        }

        private ValueTask<GenericWriteOperation> GenericWrite_InternalByteBased(
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly K key,
            ref readonly V? value,
            ref readonly GenericWriteFunction<V> function
            )
        {
            var index = m_keyComparer.FindIndex(in key, in parentNode.keys);

            if (index < 0)
            {
                index = ~index;
            }
            var childId = parentNode.children[index];
            var getChildTask = m_stateClient.GetValue(childId);

            if (!getChildTask.IsCompletedSuccessfully)
            {
                return GenericWrite_Internal_SlowGetNodeByteBased(index, getChildTask, parentNode, key, value, function);
            }
            var child = getChildTask.Result;
            return GenericWrite_Internal_AfterGetNodeByteBased(in index, in child, in parentNode, in key, in value, in function);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_SlowGetNodeByteBased(
            int index,
            ValueTask<IBPlusTreeNode?> getChildTask,
            InternalNode<K, V, TKeyContainer> parentNode,
            K key,
            V? value,
            GenericWriteFunction<V> function
            )
        {
            var child = await getChildTask.ConfigureAwait(false);
            return await GenericWrite_Internal_AfterGetNodeByteBased(in index, in child, in parentNode, in key, in value, in function).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNodeByteBased(
            in int index,
            in IBPlusTreeNode? child,
            in InternalNode<K, V, TKeyContainer> parentNode,
            in K key,
            in V? value,
            in GenericWriteFunction<V> function
            )
        {
            Debug.Assert(m_stateClient.Metadata != null);

            if (child is LeafNode<K, V, TKeyContainer, TValueContainer> leafNode)
            {
                var result = GenericWrite_Leaf(in leafNode, in key, in value, in function);

                var byteSize = leafNode.GetByteSize();
                // Check if split is required
                if (byteSize > m_stateClient.Metadata.PageSizeBytes && leafNode.keys.Count >= minPageSizeBeforeSplit)
                {
                    LeafNode<K, V, TKeyContainer, TValueContainer> newNode;

                    newNode = SplitLeafNodeBasedOnBytes(in parentNode, in index, in leafNode, in byteSize, IsAppend(in result, in key, leafNode));

                    // Save all the nodes that was changed
                    var isFull = false;
                    isFull |= m_stateClient.AddOrUpdate(newNode.Id, newNode);
                    isFull |= m_stateClient.AddOrUpdate(leafNode.Id, leafNode);
                    isFull |= m_stateClient.AddOrUpdate(parentNode.Id, parentNode);

                    if (m_usePreviousPointer && newNode.next != 0)
                    {
                        leafNode.Return();
                        return UpdateRightPrevious(result, newNode, isFull, false);
                    }

                    if (isFull)
                    {
                        leafNode.Return();
                        return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
                    }
                }
                // Check if the node is too small
                else if (IsLeafTooSmall(leafNode, byteSize))
                {
                    if (index == parentNode.keys.Count)
                    {
                        // Merge with left neighbor
                        var leftNeighborId = parentNode.children[index - 1];
                        var getLeftNodeTask = m_stateClient.GetValue(leftNeighborId);
                        if (!getLeftNodeTask.IsCompletedSuccessfully)
                        {
                            return GenericWrite_Internal_AfterGetNode_LeafNodeTooSmall_SlowGetLeftByteBased(getLeftNodeTask, leafNode, parentNode, index, result);
                        }
                        var leftNode = (getLeftNodeTask.Result as LeafNode<K, V, TKeyContainer, TValueContainer>)!;

                        return GenericWrite_Internal_AfterGetNode_LeafNodeTooSmall_AfterGetLeftByteBased(in leftNode, in leafNode, in parentNode, in index, in result);
                    }
                    else
                    {
                        // Merge with right neighbor
                        var rightNeighborId = parentNode.children[index + 1];
                        var getRightNodeTask = m_stateClient.GetValue(rightNeighborId);
                        if (!getRightNodeTask.IsCompletedSuccessfully)
                        {
                            return GenericWrite_Internal_AfterGetNode_NodeTooSmall_SlowGetRightByteBased(getRightNodeTask, leafNode, parentNode, index, result);
                        }
                        var rightNode = (getRightNodeTask.Result as LeafNode<K, V, TKeyContainer, TValueContainer>)!;

                        return GenericWrite_Internal_AfterGetNode_NodeTooSmall_AfterGetRightByteBased(in rightNode, in leafNode, in parentNode, in index, in result);
                    }
                }
                else if (result != GenericWriteOperation.None)
                {
                    // A call that changed nothing marks no page modified
                    var isFull = m_stateClient.AddOrUpdate(leafNode.Id, leafNode);

                    if (isFull)
                    {
                        leafNode.Return();
                        return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
                    }
                }
                leafNode.Return();
                return ValueTask.FromResult(result);
            }
            else if (child is InternalNode<K, V, TKeyContainer> internalNode)
            {
                var rmwTask = GenericWrite_InternalByteBased(in internalNode, in key, in value, in function);
                if (!rmwTask.IsCompletedSuccessfully)
                {
                    return GenericWrite_Internal_AfterGetNode_SlowCallInternalByteBased(rmwTask, internalNode, parentNode, index);
                }
                var result = rmwTask.Result;
                return GenericWrite_Internal_AfterGetNode_AfterCallInternalByteBased(in internalNode, in parentNode, in index, in result);
            }
            throw new NotImplementedException();
        }

        private async ValueTask<GenericWriteOperation> GenericWriteRoot_SlowInternalByteBased(
            ValueTask<GenericWriteOperation> resultTask,
            InternalNode<K, V, TKeyContainer> internalNode
            )
        {
            var result = await resultTask.ConfigureAwait(false);
            return await GenericWriteRoot_AfterInternalByteBased(in result, in internalNode).ConfigureAwait(false);
        }

        private async ValueTask<GenericWriteOperation> GenericWriteRoot_Split_SlowWaitUpperByteBased(
            IBPlusTreeUpperLevelGuard guard,
            ValueTask guardTask,
            InternalNode<K, V, TKeyContainer> internalNode,
            int byteSize,
            GenericWriteOperation result)
        {
            try
            {
                await guardTask.ConfigureAwait(false);
            }
            catch
            {
                internalNode.Return();
                throw;
            }
            return await GenericWriteRoot_SplitWithGuardByteBased(guard, in result, in internalNode, in byteSize).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWriteRoot_SplitWithGuardByteBased(
            IBPlusTreeUpperLevelGuard? guard,
            ref readonly GenericWriteOperation result,
            ref readonly InternalNode<K, V, TKeyContainer> internalNode,
            ref readonly int byteSize)
        {
            bool isFull;
            try
            {
                var nextId = m_stateClient.GetNewPageId();
                var emptyKeys = NewInternalKeys();
                var newParentNode = new InternalNode<K, V, TKeyContainer>(nextId, emptyKeys, m_options.MemoryAllocator);
                // No lock requireds
                newParentNode.children.InsertAt(0, internalNode.Id);
                PublishMetadata(m_stateClient.Metadata!.UpdateRootAndDepth(nextId, m_stateClient.Metadata.Depth + 1));

                var newNode = SplitInternalNodeBasedOnBytes(in newParentNode, 0, in internalNode, in byteSize);

                isFull = false;
                isFull |= m_stateClient.AddOrUpdate(newNode.Id, newNode);
                isFull |= m_stateClient.AddOrUpdate(newParentNode.Id, newParentNode);
                isFull |= m_stateClient.AddOrUpdate(internalNode.Id, internalNode);
            }
            finally
            {
                guard?.ExitUpperWrite();
            }

            internalNode.Return();
            if (isFull)
            {
                return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
            }
            return ValueTask.FromResult(result);
        }

        private async ValueTask<GenericWriteOperation> GenericWriteRoot_Shrink_SlowWaitUpperByteBased(
            IBPlusTreeUpperLevelGuard guard,
            ValueTask guardTask,
            InternalNode<K, V, TKeyContainer> internalNode,
            GenericWriteOperation result)
        {
            try
            {
                await guardTask.ConfigureAwait(false);
            }
            catch
            {
                internalNode.Return();
                throw;
            }
            return await GenericWriteRoot_ShrinkWithGuardByteBased(guard, in result, in internalNode).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWriteRoot_ShrinkWithGuardByteBased(
            IBPlusTreeUpperLevelGuard? guard,
            ref readonly GenericWriteOperation result,
            ref readonly InternalNode<K, V, TKeyContainer> internalNode)
        {
            try
            {
                PublishMetadata(m_stateClient.Metadata!.UpdateRootAndDepth(internalNode.children[0], m_stateClient.Metadata.Depth - 1));
                m_stateClient.Delete(internalNode.Id);
            }
            finally
            {
                guard?.ExitUpperWrite();
                // Delete drops the cache rent, this drops the fetch rent.
                internalNode.Return();
            }
            return ValueTask.FromResult(result);
        }

        private ValueTask<GenericWriteOperation> GenericWriteRoot_AfterInternalByteBased(
            ref readonly GenericWriteOperation result,
            ref readonly InternalNode<K, V, TKeyContainer> internalNode
            )
        {
            Debug.Assert(m_stateClient.Metadata != null);
            var byteSize = internalNode.GetByteSize();
            if (byteSize > m_stateClient.Metadata.PageSizeBytes && internalNode.keys.Count > minPageSizeBeforeSplit)
            {
                var guard = Volatile.Read(ref _upperLevelGuard);
                if (guard != null)
                {
                    var guardTask = guard.EnterUpperWriteAsync();
                    if (!guardTask.IsCompletedSuccessfully)
                    {
                        return GenericWriteRoot_Split_SlowWaitUpperByteBased(guard, guardTask, internalNode, byteSize, result);
                    }
                }
                return GenericWriteRoot_SplitWithGuardByteBased(guard, in result, in internalNode, in byteSize);
            }
            if (internalNode.children.Count == 1)
            {
                var guard = Volatile.Read(ref _upperLevelGuard);
                if (guard != null)
                {
                    var guardTask = guard.EnterUpperWriteAsync();
                    if (!guardTask.IsCompletedSuccessfully)
                    {
                        return GenericWriteRoot_Shrink_SlowWaitUpperByteBased(guard, guardTask, internalNode, result);
                    }
                }
                return GenericWriteRoot_ShrinkWithGuardByteBased(guard, in result, in internalNode);
            }
            internalNode.Return();
            return ValueTask.FromResult(result);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_SlowCallInternalByteBased(
            ValueTask<GenericWriteOperation> internalTask,
            InternalNode<K, V, TKeyContainer> internalNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int index
            )
        {
            var result = await internalTask.ConfigureAwait(false);
            return await GenericWrite_Internal_AfterGetNode_AfterCallInternalByteBased(in internalNode, in parentNode, in index, in result).ConfigureAwait(false);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_Split_SlowWaitUpperByteBased(
            IBPlusTreeUpperLevelGuard guard,
            ValueTask guardTask,
            InternalNode<K, V, TKeyContainer> internalNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int index,
            int byteSize,
            GenericWriteOperation result)
        {
            try
            {
                await guardTask.ConfigureAwait(false);
            }
            catch
            {
                internalNode.Return();
                throw;
            }
            return await GenericWrite_Internal_SplitWithGuardByteBased(guard, in internalNode, in parentNode, in index, in byteSize, in result).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_SplitWithGuardByteBased(
            IBPlusTreeUpperLevelGuard? guard,
            ref readonly InternalNode<K, V, TKeyContainer> internalNode,
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly int index,
            ref readonly int byteSize,
            ref readonly GenericWriteOperation result)
        {
            bool isFull;
            try
            {
                var newNode = SplitInternalNodeBasedOnBytes(in parentNode, in index, in internalNode, in byteSize);

                isFull = false;
                isFull |= m_stateClient.AddOrUpdate(newNode.Id, newNode);
                isFull |= m_stateClient.AddOrUpdate(parentNode.Id, parentNode);
                isFull |= m_stateClient.AddOrUpdate(internalNode.Id, internalNode);
            }
            finally
            {
                guard?.ExitUpperWrite();
            }

            internalNode.Return();
            if (isFull)
            {
                return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
            }
            return ValueTask.FromResult(result);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternalByteBased(
            ref readonly InternalNode<K, V, TKeyContainer> internalNode,
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly int index,
            ref readonly GenericWriteOperation result
            )
        {
            Debug.Assert(m_stateClient.Metadata != null);
            // Check if split is required
            var byteSize = internalNode.GetByteSize();
            if (byteSize > m_stateClient.Metadata.PageSizeBytes && internalNode.keys.Count > minPageSizeBeforeSplit)
            {
                var guard = Volatile.Read(ref _upperLevelGuard);
                if (guard != null)
                {
                    var guardTask = guard.EnterUpperWriteAsync();
                    if (!guardTask.IsCompletedSuccessfully)
                    {
                        return GenericWrite_Internal_Split_SlowWaitUpperByteBased(guard, guardTask, internalNode, parentNode, index, byteSize, result);
                    }
                }
                return GenericWrite_Internal_SplitWithGuardByteBased(guard, in internalNode, in parentNode, in index, in byteSize, in result);
            }
            // Check if the node is too small. No upper write guard is held here, so sibling I/O never stalls routing readers.
            if (byteSize <= byteMinSize || internalNode.keys.Count < minPageSize)
            {
                if (index == parentNode.keys.Count)
                {
                    var leftNeighborId = parentNode.children[index - 1];
                    var getLeftNodeTask = m_stateClient.GetValue(leftNeighborId);
                    if (!getLeftNodeTask.IsCompletedSuccessfully)
                    {
                        return GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_SlowGetLeftByteBased(getLeftNodeTask, internalNode, parentNode, index, result);
                    }
                    var leftNode = (getLeftNodeTask.Result as InternalNode<K, V, TKeyContainer>)!;
                    return GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetLeftByteBased(in leftNode, in internalNode, in parentNode, in index, in result);
                }
                else
                {
                    var rightNeighborId = parentNode.children[index + 1];
                    var getRightNodeTask = m_stateClient.GetValue(rightNeighborId);
                    if (!getRightNodeTask.IsCompletedSuccessfully)
                    {
                        return GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_SlowGetRightByteBased(getRightNodeTask, internalNode, parentNode, index, result);
                    }
                    var rightNode = (getRightNodeTask.Result as InternalNode<K, V, TKeyContainer>)!;

                    return GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetRightByteBased(in rightNode, in internalNode, in parentNode, in index, in result);
                }
            }
            internalNode.Return();
            return ValueTask.FromResult(result);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_SlowGetLeftByteBased(
            ValueTask<IBPlusTreeNode?> getLeftNodeTask,
            InternalNode<K, V, TKeyContainer> internalNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int index,
            GenericWriteOperation result
            )
        {
            var leftNode = (await getLeftNodeTask.ConfigureAwait(false) as InternalNode<K, V, TKeyContainer>)!;
            return await GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetLeftByteBased(in leftNode, in internalNode, in parentNode, in index, in result).ConfigureAwait(false);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetLeftByteBased_SlowWaitUpper(
            IBPlusTreeUpperLevelGuard guard,
            ValueTask guardTask,
            InternalNode<K, V, TKeyContainer> leftNode,
            InternalNode<K, V, TKeyContainer> internalNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int index,
            GenericWriteOperation result)
        {
            try
            {
                await guardTask.ConfigureAwait(false);
            }
            catch
            {
                leftNode.Return();
                internalNode.Return();
                throw;
            }
            return await GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetLeftWithGuardByteBased(guard, in leftNode, in internalNode, in parentNode, in index, in result).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetLeftByteBased(
            ref readonly InternalNode<K, V, TKeyContainer> leftNode,
            ref readonly InternalNode<K, V, TKeyContainer> internalNode,
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly int index,
            ref readonly GenericWriteOperation result
            )
        {
            Debug.Assert(m_stateClient.Metadata != null);
            var guard = Volatile.Read(ref _upperLevelGuard);
            if (guard != null)
            {
                var guardTask = guard.EnterUpperWriteAsync();
                if (!guardTask.IsCompletedSuccessfully)
                {
                    return GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetLeftByteBased_SlowWaitUpper(guard, guardTask, leftNode, internalNode, parentNode, index, result);
                }
            }
            return GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetLeftWithGuardByteBased(guard, in leftNode, in internalNode, in parentNode, in index, in result);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetLeftWithGuardByteBased(
            IBPlusTreeUpperLevelGuard? guard,
            ref readonly InternalNode<K, V, TKeyContainer> leftNode,
            ref readonly InternalNode<K, V, TKeyContainer> internalNode,
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly int index,
            ref readonly GenericWriteOperation result
            )
        {
            bool isFull;
            try
            {
                isFull = RebalanceInternalNodes(leftNode, internalNode, parentNode, index - 1, neighbour: leftNode);
            }
            finally
            {
                guard?.ExitUpperWrite();
            }

            leftNode.Return();
            internalNode.Return();
            if (isFull)
            {
                return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
            }
            return ValueTask.FromResult(result);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_SlowGetRightByteBased(
            ValueTask<IBPlusTreeNode?> getRightNodeTask,
            InternalNode<K, V, TKeyContainer> internalNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int index,
            GenericWriteOperation result
            )
        {
            var rightNode = (await getRightNodeTask.ConfigureAwait(false) as InternalNode<K, V, TKeyContainer>)!;
            return await GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetRightByteBased(in rightNode, in internalNode, in parentNode, in index, in result).ConfigureAwait(false);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetRightByteBased_SlowWaitUpper(
            IBPlusTreeUpperLevelGuard guard,
            ValueTask guardTask,
            InternalNode<K, V, TKeyContainer> rightNode,
            InternalNode<K, V, TKeyContainer> internalNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int index,
            GenericWriteOperation result)
        {
            try
            {
                await guardTask.ConfigureAwait(false);
            }
            catch
            {
                rightNode.Return();
                internalNode.Return();
                throw;
            }
            return await GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetRightWithGuardByteBased(guard, in rightNode, in internalNode, in parentNode, in index, in result).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetRightByteBased(
            ref readonly InternalNode<K, V, TKeyContainer> rightNode,
            ref readonly InternalNode<K, V, TKeyContainer> internalNode,
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly int index,
            ref readonly GenericWriteOperation result
            )
        {
            Debug.Assert(m_stateClient.Metadata != null);
            var guard = Volatile.Read(ref _upperLevelGuard);
            if (guard != null)
            {
                var guardTask = guard.EnterUpperWriteAsync();
                if (!guardTask.IsCompletedSuccessfully)
                {
                    return GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetRightByteBased_SlowWaitUpper(guard, guardTask, rightNode, internalNode, parentNode, index, result);
                }
            }
            return GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetRightWithGuardByteBased(guard, in rightNode, in internalNode, in parentNode, in index, in result);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_AfterCallInternal_InternalTooSmall_AfterGetRightWithGuardByteBased(
            IBPlusTreeUpperLevelGuard? guard,
            ref readonly InternalNode<K, V, TKeyContainer> rightNode,
            ref readonly InternalNode<K, V, TKeyContainer> internalNode,
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly int index,
            ref readonly GenericWriteOperation result
            )
        {
            bool isFull;
            try
            {
                isFull = RebalanceInternalNodes(internalNode, rightNode, parentNode, index, neighbour: rightNode);
            }
            finally
            {
                guard?.ExitUpperWrite();
            }

            rightNode.Return();
            internalNode.Return();
            if (isFull)
            {
                return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
            }
            return ValueTask.FromResult(result);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_LeafNodeTooSmall_SlowGetLeftByteBased(
            ValueTask<IBPlusTreeNode?> getLeftNodeTask,
            LeafNode<K, V, TKeyContainer, TValueContainer> leafNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int index,
            GenericWriteOperation result
            )
        {
            var leftNode = (await getLeftNodeTask.ConfigureAwait(false) as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            return await GenericWrite_Internal_AfterGetNode_LeafNodeTooSmall_AfterGetLeftByteBased(in leftNode, in leafNode, in parentNode, in index, in result).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_LeafNodeTooSmall_AfterGetLeftByteBased(
            ref readonly LeafNode<K, V, TKeyContainer, TValueContainer> leftNode,
            ref readonly LeafNode<K, V, TKeyContainer, TValueContainer> leafNode,
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly int index,
            ref readonly GenericWriteOperation result
            )
        {
            Debug.Assert(m_stateClient.Metadata != null);

            var leftSize = leftNode.GetByteSize();
            var rightSize = leafNode.GetByteSize();
            // Check if the left node has more than half the allowed size and also more keys than the minimum allowed,
            // then adopt instead of merge, otherwise, move these into the other node
            if (
                // Size is at least half the size of the page or the combined size is larger than the allowed size
                // Also number of elements is larger than the minimum allowed size
                (leftSize >= m_stateClient.Metadata.PageSizeBytes / 2 || (leftSize + rightSize) > m_stateClient.Metadata.PageSizeBytes) &&
                ((leftNode.keys.Count + leafNode.keys.Count) > minPageSizeBeforeSplit))
            {
                SplitBetweenNodesByteBased(in leftNode, in leafNode);
                var newSplitKey = leftNode.keys.Get(leftNode.keys.Count - 1);

                // Since this is the most right node, the key will always be on the left
                parentNode.EnterWriteLock();
                UpdateBoundary(ref parentNode.keys, index - 1, in newSplitKey, leafNode.keys, 0);
                parentNode.ExitWriteLock();

                // Save all changes
                var isFull = false;
                isFull |= m_stateClient.AddOrUpdate(leafNode.Id, leafNode);
                isFull |= m_stateClient.AddOrUpdate(leftNode.Id, leftNode);
                isFull |= m_stateClient.AddOrUpdate(parentNode.Id, parentNode);

                leafNode.Return();
                leftNode.Return();
                if (isFull)
                {
                    return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
                }
            }
            else
            {
                MergeLeafNodesIntoLeft(in leftNode, in leafNode);

                parentNode.EnterWriteLock();
                parentNode.keys.RemoveAt(index - 1);
                parentNode.children.RemoveAt(index);
                parentNode.ExitWriteLock();

                // Save all changes
                m_stateClient.Delete(leafNode.Id);
                var isFull = false;
                isFull |= m_stateClient.AddOrUpdate(parentNode.Id, parentNode);
                isFull |= m_stateClient.AddOrUpdate(leftNode.Id, leftNode);

                // Delete drops the cache's rent, this releases the one taken when the node was
                // fetched. Without it the merged away leaf never reaches zero and its containers
                // are never disposed. The mirrored merge into right does the same for rightNode.
                if (m_usePreviousPointer && leftNode.next != 0)
                {
                    leafNode.Return();
                    return UpdateRightPrevious(result, leftNode, isFull, true);
                }

                leafNode.Return();
                leftNode.Return();

                if (isFull)
                {
                    return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
                }
            }
            return ValueTask.FromResult(result);
        }

        private async ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_NodeTooSmall_SlowGetRightByteBased(
            ValueTask<IBPlusTreeNode?> getRightNodeTask,
            LeafNode<K, V, TKeyContainer, TValueContainer> leafNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int index,
            GenericWriteOperation result
            )
        {
            var rightNode = (await getRightNodeTask.ConfigureAwait(false) as LeafNode<K, V, TKeyContainer, TValueContainer>)!;
            return await GenericWrite_Internal_AfterGetNode_NodeTooSmall_AfterGetRightByteBased(in rightNode, in leafNode, in parentNode, in index, in result).ConfigureAwait(false);
        }

        private ValueTask<GenericWriteOperation> GenericWrite_Internal_AfterGetNode_NodeTooSmall_AfterGetRightByteBased(
            ref readonly LeafNode<K, V, TKeyContainer, TValueContainer> rightNode,
            ref readonly LeafNode<K, V, TKeyContainer, TValueContainer> leafNode,
            ref readonly InternalNode<K, V, TKeyContainer> parentNode,
            ref readonly int index,
            ref readonly GenericWriteOperation result
            )
        {
            Debug.Assert(m_stateClient.Metadata != null);
            var rightNodeSize = rightNode.GetByteSize();
            var leftSize = leafNode.GetByteSize();
            if (
                ((rightNodeSize >= m_stateClient.Metadata.PageSizeBytes / 2) || (leftSize + rightNodeSize) > m_stateClient.Metadata.PageSizeBytes) &&
                ((rightNode.keys.Count + leafNode.keys.Count) > minPageSizeBeforeSplit))
            {
                SplitBetweenNodesByteBased(in leafNode, in rightNode);
                var newSplitKey = leafNode.keys.Get(leafNode.keys.Count - 1);

                parentNode.EnterWriteLock();
                UpdateBoundary(ref parentNode.keys, index, in newSplitKey, rightNode.keys, 0);
                parentNode.ExitWriteLock();

                // Save all changes
                var isFull = false;
                isFull |= m_stateClient.AddOrUpdate(leafNode.Id, leafNode);
                isFull |= m_stateClient.AddOrUpdate(rightNode.Id, rightNode);
                isFull |= m_stateClient.AddOrUpdate(parentNode.Id, parentNode);

                if (isFull)
                {
                    rightNode.Return();
                    leafNode.Return();
                    return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
                }
            }
            else
            {
                MergeLeafNodesIntoLeft(in leafNode, in rightNode);

                parentNode.EnterWriteLock();
                parentNode.keys.RemoveAt(index);
                parentNode.children.RemoveAt(index + 1);
                parentNode.ExitWriteLock();

                m_stateClient.Delete(rightNode.Id);
                var isFull = false;
                isFull |= m_stateClient.AddOrUpdate(parentNode.Id, parentNode);
                isFull |= m_stateClient.AddOrUpdate(leafNode.Id, leafNode);

                if (m_usePreviousPointer && leafNode.next != 0)
                {
                    rightNode.Return();
                    return UpdateRightPrevious(result, leafNode, isFull, true);
                }

                if (isFull)
                {
                    rightNode.Return();
                    leafNode.Return();
                    return GenericWrite_SlowUpsert(result, m_stateClient.WaitForNotFullAsync());
                }
            }
            rightNode.Return();
            leafNode.Return();
            return ValueTask.FromResult(result);
        }

        private async ValueTask<GenericWriteOperation> UpdateRightPrevious(
            GenericWriteOperation result, 
            LeafNode<K, V, TKeyContainer, TValueContainer> leafNode,
            bool isFull,
            bool returnLeaf)
        {
            var nextNodeObj = await m_stateClient.GetValue(leafNode.next);
            if (nextNodeObj is LeafNode<K, V, TKeyContainer, TValueContainer> nextNode)
            {
                nextNode.EnterWriteLock();
                nextNode.previous = leafNode.Id;
                nextNode.ExitWriteLock();
                isFull |= m_stateClient.AddOrUpdate(nextNode.Id, nextNode);
                if (returnLeaf)
                {
                    leafNode.Return();
                }
                nextNode.Return();
                if (isFull)
                {
                    await m_stateClient.WaitForNotFullAsync();
                }
                return result;
            }
            throw new NotImplementedException();
        }

        /// <summary>
        /// Find a split point where the left side is close to the bytes to find
        /// </summary>
        /// <param name="node"></param>
        /// <param name="bytesToFind"></param>
        /// <returns></returns>
        private int BinarySearchFindLeftSize<T>(ref readonly T node, ref readonly int bytesToFind)
            where T : BaseNode<K, TKeyContainer>
        {
            int start = 0;
            int end = node.keys.Count - 1;

            while (end > start)
            {
                var mid = (start + end + 1) / 2;
                var newSize = node.GetByteSize(0, mid);

                // Check if left size is at most 30% bigger or smaller than half size if so, break
                if (newSize >= bytesToFind * 0.7 && newSize <= bytesToFind * 1.3)
                {
                    start = mid;
                    break;
                }

                if (newSize < bytesToFind)
                {
                    start = mid + 1;
                }
                else
                {
                    end = mid - 1;
                }
            }
            return start;
        }

        /// <summary>
        /// Merges an underfull internal page, or moves keys to it.
        /// Returns true when the cache is full.
        /// </summary>
        internal bool RebalanceInternalNodes(
            InternalNode<K, V, TKeyContainer> leftNode,
            InternalNode<K, V, TKeyContainer> rightNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int parentIndex,
            InternalNode<K, V, TKeyContainer> neighbour)
        {
            var leftSize = leftNode.GetByteSize();
            var rightSize = rightNode.GetByteSize();
            if (leftNode.IsBalancedWith(rightNode, leftSize, rightSize))
            {
                return false;
            }

            var pageSize = m_stateClient.Metadata!.PageSizeBytes;
            var mergedCount = leftNode.keys.Count + rightNode.keys.Count + 1;

            bool isFull = false;
            bool mergeRefused = false;
            if (mergedCount <= minPageSizeBeforeSplit || MergeMayFit(leftNode, rightNode, parentNode, parentIndex, neighbour))
            {
                // Measured, not summed: one moved key can widen every other
                var mergedKeys = NewInternalKeys();
                AddRangeOfBoth(ref mergedKeys, leftNode, rightNode, parentNode, parentIndex, 0, mergedCount);
                if (mergedCount <= minPageSizeBeforeSplit || InternalPageSize(mergedKeys) <= pageSize)
                {
                    leftNode.EnterWriteLock();
                    leftNode.keys.Dispose();
                    leftNode.keys = mergedKeys;
                    leftNode.children.AddRangeFrom(rightNode.children, 0, rightNode.children.Count);
                    leftNode.ExitWriteLock();

                    parentNode.EnterWriteLock();
                    parentNode.keys.RemoveAt(parentIndex);
                    parentNode.children.RemoveAt(parentIndex + 1);
                    parentNode.ExitWriteLock();

                    m_stateClient.Delete(rightNode.Id);
                    isFull |= m_stateClient.AddOrUpdate(parentNode.Id, parentNode);
                    isFull |= m_stateClient.AddOrUpdate(leftNode.Id, leftNode);
                    return isFull;
                }
                mergedKeys.Dispose();
                mergeRefused = true;
            }

            if (DistributeBetweenNodesInternalBasedOnBytes(in leftNode, in rightNode, in parentIndex, in parentNode))
            {
                if (!mergeRefused && MergeMayFit(leftNode, rightNode, parentNode, parentIndex, neighbour))
                {
                    // The move made a merge possible: the next write tries it
                    leftNode.ForgetBalance();
                }
                isFull |= m_stateClient.AddOrUpdate(leftNode.Id, leftNode);
                isFull |= m_stateClient.AddOrUpdate(rightNode.Id, rightNode);
                isFull |= m_stateClient.AddOrUpdate(parentNode.Id, parentNode);
            }
            return isFull;
        }

        // By the sum of both and their separator
        private bool MergeMayFit(
            InternalNode<K, V, TKeyContainer> leftNode,
            InternalNode<K, V, TKeyContainer> rightNode,
            InternalNode<K, V, TKeyContainer> parentNode,
            int parentIndex,
            InternalNode<K, V, TKeyContainer> neighbour)
        {
            var pageSize = m_stateClient.Metadata!.PageSizeBytes;
            var mergedSize = leftNode.GetByteSize() + rightNode.GetByteSize() + parentNode.keys.GetByteSize(parentIndex, parentIndex);
            return neighbour.GetByteSize() < pageSize / 2 && mergedSize <= pageSize;
        }

        private static int InternalPageSize(TKeyContainer keys)
        {
            return keys.GetByteSize() + (keys.Count + 1) * sizeof(long);
        }

        // Copies from both pages as one, the separator between
        private static void AddRangeOfBoth(
            ref TKeyContainer destination,
            InternalNode<K, V, TKeyContainer> leftNode,
            InternalNode<K, V, TKeyContainer> rightNode,
            InternalNode<K, V, TKeyContainer> parent,
            int parentIndex,
            int start,
            int count)
        {
            int end = start + count;
            int separator = leftNode.keys.Count;
            if (start < separator)
            {
                AddSeparatorRangeFrom(ref destination, leftNode.keys, start, Math.Min(end, separator) - start);
            }
            if (start <= separator && end > separator)
            {
                AddSeparatorFrom(ref destination, parent.keys, parentIndex);
            }
            if (end > separator + 1)
            {
                int from = Math.Max(start - separator - 1, 0);
                AddSeparatorRangeFrom(ref destination, rightNode.keys, from, end - separator - 1 - from);
            }
        }

        /// <summary>
        /// Shares the bytes evenly between the two internal pages.
        /// False: both stay, a page would be too large.
        /// </summary>
        internal bool DistributeBetweenNodesInternalBasedOnBytes(
            ref readonly InternalNode<K, V, TKeyContainer> leftNode,
            ref readonly InternalNode<K, V, TKeyContainer> rightNode,
            ref readonly int parentIndex,
            ref readonly InternalNode<K, V, TKeyContainer> parent)
        {
            var leftSize = leftNode.GetByteSize();
            var rightSize = rightNode.GetByteSize();
            var halfByteSize = (leftSize + rightSize) / 2;
            var leftCount = leftNode.keys.Count;
            var rightCount = rightNode.keys.Count;

            // The number of keys the left page ends with
            int keep;
            if ((leftSize < halfByteSize && rightCount > minPageSizeAfterSplit) || leftCount < minPageSizeAfterSplit)
            {
                var bytesToMove = halfByteSize - leftSize;
                keep = leftCount + Math.Max(BinarySearchFindLeftSize(in rightNode, in bytesToMove), 1);
            }
            else
            {
                var bytesToKeep = halfByteSize;
                keep = BinarySearchFindLeftSize(in leftNode, in bytesToKeep);
            }
            // One key goes up, eight stay on each side
            var total = leftCount + rightCount;
            var fewest = Math.Min(minPageSizeAfterSplit, total / 2);
            keep = Math.Clamp(keep, fewest, total - fewest);

            if (keep == leftCount || !MoveBetweenInternalNodes(leftNode, rightNode, parent, parentIndex, keep, mustFit: true))
            {
                if (keep == leftCount || (leftCount >= minPageSize && rightCount >= minPageSize))
                {
                    leftNode.SetBalancedWith(rightNode, leftSize, rightSize);
                    return false;
                }
                // Too few keys to stay: that page gets eight
                keep = leftCount < rightCount ? fewest : total - fewest;
                MoveBetweenInternalNodes(leftNode, rightNode, parent, parentIndex, keep, mustFit: false);
            }
            return true;
        }

        // Both are built anew: a lost key takes its width along
        private bool MoveBetweenInternalNodes(
            InternalNode<K, V, TKeyContainer> leftNode,
            InternalNode<K, V, TKeyContainer> rightNode,
            InternalNode<K, V, TKeyContainer> parent,
            int parentIndex,
            int keep,
            bool mustFit)
        {
            var leftCount = leftNode.keys.Count;
            var rightKeep = leftCount + rightNode.keys.Count - keep;
            var leftKeys = NewInternalKeys();
            AddRangeOfBoth(ref leftKeys, leftNode, rightNode, parent, parentIndex, 0, keep);
            var rightKeys = NewInternalKeys();
            AddRangeOfBoth(ref rightKeys, leftNode, rightNode, parent, parentIndex, keep + 1, rightKeep);

            var pageSize = m_stateClient.Metadata!.PageSizeBytes;
            if (mustFit &&
                ((keep > minPageSizeBeforeSplit && InternalPageSize(leftKeys) > pageSize) ||
                (rightKeep > minPageSizeBeforeSplit && InternalPageSize(rightKeys) > pageSize)))
            {
                leftKeys.Dispose();
                rightKeys.Dispose();
                return false;
            }

            leftNode.EnterWriteLock();
            rightNode.EnterWriteLock();

            parent.EnterWriteLock();
            if (keep < leftCount)
            {
                UpdateSeparatorFrom(ref parent.keys, parentIndex, leftNode.keys, keep);
            }
            else
            {
                UpdateSeparatorFrom(ref parent.keys, parentIndex, rightNode.keys, keep - leftCount - 1);
            }
            parent.ExitWriteLock();

            var rightChildren = new PrimitiveList<long>(m_options.MemoryAllocator);
            if (keep < leftCount)
            {
                rightChildren.AddRangeFrom(leftNode.children, keep + 1, leftCount - keep);
                rightChildren.AddRangeFrom(rightNode.children, 0, rightNode.children.Count);
                leftNode.children.RemoveRange(keep + 1, leftCount - keep);
            }
            else
            {
                leftNode.children.AddRangeFrom(rightNode.children, 0, keep - leftCount);
                rightChildren.AddRangeFrom(rightNode.children, keep - leftCount, rightKeep + 1);
            }

            leftNode.keys.Dispose();
            leftNode.keys = leftKeys;
            rightNode.keys.Dispose();
            rightNode.keys = rightKeys;
            rightNode.children.Dispose();
            rightNode.children = rightChildren;
            leftNode.SetBalancedWith(rightNode, leftNode.GetByteSize(), rightNode.GetByteSize());

            rightNode.ExitWriteLock();
            leftNode.ExitWriteLock();
            return true;
        }

        // What a leaf keeps when the rows after it go to a new last leaf.
        // The rest is room for a few late rows.
        internal int AppendFillBytes => m_stateClient.Metadata!.PageSizeBytes - m_stateClient.Metadata.PageSizeBytes / 16;

        // The most rows from the start that take no more than these bytes
        private static int FindFillCut(LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int bytes)
        {
            int fits = 0;
            int low = 1;
            int high = leaf.keys.Count;
            while (low <= high)
            {
                int middle = (low + high) / 2;
                if (leaf.GetByteSize(0, middle - 1) <= bytes)
                {
                    fits = middle;
                    low = middle + 1;
                }
                else
                {
                    high = middle - 1;
                }
            }
            return fits;
        }

        // True when the write put its row last in the tree
        private bool IsAppend(in GenericWriteOperation result, in K key, LeafNode<K, V, TKeyContainer, TValueContainer> leaf)
        {
            return result == GenericWriteOperation.Upsert && leaf.next == 0 && m_inOrderSplits &&
                m_keyComparer.FindIndex(in key, in leaf.keys) == leaf.keys.Count - 1;
        }

        // The last leaf may be small, rows that come in order fill it
        internal bool IsLeafTooSmall(LeafNode<K, V, TKeyContainer, TValueContainer> leaf, int byteSize)
        {
            return (byteSize <= byteMinSize && (leaf.next != 0 || !m_inOrderSplits)) || leaf.keys.Count < minPageSize;
        }

        private LeafNode<K, V, TKeyContainer, TValueContainer> SplitLeafNodeBasedOnBytes(
            ref readonly InternalNode<K, V, TKeyContainer> parent,
            in int index,
            ref readonly LeafNode<K, V, TKeyContainer, TValueContainer> child,
            ref readonly int leafSize,
            bool appended)
        {
            Debug.Assert(m_stateClient.Metadata != null);

            // Check that both parent and child write locks are collected
            var newNodeId = m_stateClient.GetNewPageId();

            // Rows that come in order never fill the left leaf again
            int halfSize = leafSize / 2;
            int start = appended ? FindFillCut(child, AppendFillBytes) : BinarySearchFindLeftSize(in child, in halfSize);
            if (appended && (start >= child.keys.Count || child.GetByteSize(start, child.keys.Count - 1) > m_stateClient.Metadata.PageSizeBytes))
            {
                // What is left would not fit the new leaf: split in half
                start = BinarySearchFindLeftSize(in child, in halfSize);
                appended = false;
            }

            // Make sure that no page is smaller than the min page size
            if (start < minPageSizeAfterSplit)
            {
                start = minPageSizeAfterSplit;
            }
            if (start > child.keys.Count - minPageSizeAfterSplit)
            {
                start = child.keys.Count - minPageSizeAfterSplit;
            }
            if (m_cutComparer != null)
            {
                // An appended cut keeps its room for late rows
                start = AdjustLeafCut(child, null, start, 1, child.keys.Count - 1, appended ? AppendFillBytes : m_stateClient.Metadata.PageSizeBytes);
            }

            var emptyKeys = m_options.KeySerializer.CreateEmpty();
            var emptyValues = m_options.ValueSerializer.CreateEmpty();
            var newNode = new LeafNode<K, V, TKeyContainer, TValueContainer>(newNodeId, emptyKeys, emptyValues);
            newNode.EnterWriteLock();

            // Set the next id on the new node to the now left childs next id.
            newNode.next = child.next;

            if (m_usePreviousPointer)
            {
                newNode.previous = child.Id;
            }
            

            // Copy half of the values on the right to the new node
            newNode.keys.AddRangeFrom(child.keys, start, child.keys.Count - start);
            newNode.values.AddRangeFrom(child.values, start, child.values.Count - start);
            newNode.ExitWriteLock();

            child.EnterWriteLock();
            // Clear the values from the child, this is so the values and keys can be garbage collected
            child.keys.RemoveRange(start, child.keys.Count - start);
            child.values.RemoveRange(start, child.values.Count - start);

            // Set the next pointer on the child for iteration
            child.next = newNodeId;
            child.ExitWriteLock();

            var splitKey = child.keys.Get(child.keys.Count - 1);
            // Add the children to the parent node
            parent.EnterWriteLock();

            InsertBoundary(ref parent.keys, index, in splitKey, newNode.keys, 0);

            parent.children.InsertAt(index + 1, newNodeId);
            parent.ExitWriteLock();

            // TODO: Remove when comfortable
            Debug.Assert(newNode.keys.Count >= minPageSizeAfterSplit && child.keys.Count >= minPageSizeAfterSplit, "Split did not work as expected");


            return newNode;
        }

        private InternalNode<K, V, TKeyContainer> SplitInternalNodeBasedOnBytes(
            ref readonly InternalNode<K, V, TKeyContainer> parent,
            in int index,
            ref readonly InternalNode<K, V, TKeyContainer> child,
            ref readonly int totalBytes)
        {
            Debug.Assert(m_stateClient.Metadata != null);

            int halfSize = totalBytes / 2;
            int start = BinarySearchFindLeftSize(in child, in halfSize);

            // Before this method it has already been checked that node count >= minPageSize*2
            if (start <= minPageSizeAfterSplit)
            {
                start = minPageSizeAfterSplit + 1;
            }
            if (start > child.keys.Count - minPageSizeAfterSplit)
            {
                start = child.keys.Count - minPageSizeAfterSplit;
            }

            var newNodeId = m_stateClient.GetNewPageId();
            var emptyKeys = NewInternalKeys();
            var newNode = new InternalNode<K, V, TKeyContainer>(newNodeId, emptyKeys, m_options.MemoryAllocator);

            var childKeyCount = child.keys.Count;
            AddSeparatorRangeFrom(ref newNode.keys, child.keys, start, childKeyCount - start);
            newNode.children.AddRangeFrom(child.children, start, (childKeyCount - start) + 1);

            parent.EnterWriteLock();
            InsertSeparatorFrom(ref parent.keys, index, child.keys, start - 1);
            parent.children.InsertAt(index + 1, newNodeId);
            parent.ExitWriteLock();

            child.EnterWriteLock();
            child.keys.RemoveRange(start - 1, (childKeyCount - start) + 1);
            child.children.RemoveRange(start, (childKeyCount - start) + 1);
            child.ExitWriteLock();

            // TODO: Remove when comfortable
            Debug.Assert(newNode.keys.Count >= minPageSizeAfterSplit && child.keys.Count >= minPageSizeAfterSplit, "Split did not work as expected");

            return newNode;
        }

        /// <summary>
        /// Tries to move elements between two leaf nodes to keep them balanced.
        /// It first tries to move based on byte sized, if that is not possible (total count is less than min allowed count) it will move based on key count.
        /// </summary>
        /// <param name="leftNode"></param>
        /// <param name="rightNode"></param>
        internal void SplitBetweenNodesByteBased(ref readonly LeafNode<K, V, TKeyContainer, TValueContainer> leftNode, ref readonly LeafNode<K, V, TKeyContainer, TValueContainer> rightNode)
        {
            leftNode.EnterWriteLock();
            rightNode.EnterWriteLock();
            try
            {
                var leftSize = leftNode.GetByteSize();
                var rightSize = rightNode.GetByteSize();
                var totalSize = leftSize + rightSize;
                var totalCount = leftNode.keys.Count + rightNode.keys.Count;

                var halfCount = (totalCount + 1) / 2;
                var halfSize = totalSize / 2;

                // Left side is smaller and right node has enough keys to move values into left
                if (leftSize < halfSize && rightNode.keys.Count >= minPageSizeBeforeSplit)
                {
                    var bytesToFind = rightSize - halfSize;
                    var rightSideIndex = BinarySearchFindLeftSize(in rightNode, in bytesToFind);

                    if ((rightNode.keys.Count - rightSideIndex) < minPageSizeAfterSplit)
                    {
                        // The page would be smaller than the allowed min size, set it to the min size.
                        rightSideIndex = rightNode.keys.Count - minPageSizeAfterSplit;
                    }
                    if ((leftNode.keys.Count + rightSideIndex) < minPageSizeAfterSplit)
                    {
                        // Move more elements from right so left side has at least minPageSize
                        rightSideIndex = minPageSizeAfterSplit - leftNode.keys.Count;
                    }

                    var remainder = rightSideIndex;
                    if (m_cutComparer != null && remainder > 0)
                    {
                        // Never more rows than by bytes: they may widen the left
                        var leftCount = leftNode.keys.Count;
                        remainder = AdjustLeafCut(leftNode, rightNode, leftCount + remainder, leftCount + 1, leftCount + remainder, m_stateClient.Metadata!.PageSizeBytes) - leftCount;
                    }

                    var rightNodeSize = rightNode.keys.Count - remainder;
                    var rightKeys = m_options.KeySerializer.CreateEmpty();
                    TValueContainer rightValues = default!;
                    bool rightValuesCreated = false;
                    try
                    {
                        rightValues = m_options.ValueSerializer.CreateEmpty();
                        rightValuesCreated = true;
                        rightKeys.AddRangeFrom(rightNode.keys, remainder, rightNodeSize);
                        rightValues.AddRangeFrom(rightNode.values, remainder, rightNodeSize);
                        leftNode.keys.AddRangeFrom(rightNode.keys, 0, remainder);
                        leftNode.values.AddRangeFrom(rightNode.values, 0, remainder);
                    }
                    catch
                    {
                        rightKeys.Dispose();
                        if (rightValuesCreated)
                        {
                            rightValues.Dispose();
                        }
                        throw;
                    }

                    // Dispose previous keys and values
                    rightNode.keys.Dispose();
                    rightNode.values.Dispose();

                    rightNode.keys = rightKeys;
                    rightNode.values = rightValues;
                }
                // Right side is smaller and left node has enough keys to move values into right
                else if (rightSize < halfSize && leftNode.keys.Count >= minPageSizeBeforeSplit)
                {
                    // The rows the left keeps: half of both
                    var leftSideIndex = BinarySearchFindLeftSize(in leftNode, in halfSize);

                    var numberOfElementsToCopy = leftNode.keys.Count - leftSideIndex;
                    if (rightNode.keys.Count + numberOfElementsToCopy < minPageSizeAfterSplit)
                    {
                        // The page would be smaller than the allowed min size, set it to the min size.
                        numberOfElementsToCopy = minPageSizeAfterSplit - rightNode.keys.Count;
                    }
                    if ((leftNode.keys.Count - numberOfElementsToCopy) < minPageSizeAfterSplit)
                    {
                        // left side is already checked to be larger than minPageSizeBeforeSplit
                        numberOfElementsToCopy = leftNode.keys.Count - minPageSizeAfterSplit;
                    }

                    var remainder = numberOfElementsToCopy;
                    if (m_cutComparer != null && remainder > 0)
                    {
                        // Never more rows than by bytes: they may widen on the right
                        var leftCount = leftNode.keys.Count;
                        remainder = leftCount - AdjustLeafCut(leftNode, rightNode, leftCount - remainder, leftCount - remainder, leftCount - 1, m_stateClient.Metadata!.PageSizeBytes);
                    }

                    var rightKeys = m_options.KeySerializer.CreateEmpty();
                    TValueContainer rightValues = default!;
                    bool rightValuesCreated = false;
                    try
                    {
                        rightValues = m_options.ValueSerializer.CreateEmpty();
                        rightValuesCreated = true;
                        // Copy values from left to right at the beginning
                        rightKeys.AddRangeFrom(leftNode.keys, leftNode.keys.Count - remainder, remainder);
                        rightKeys.AddRangeFrom(rightNode.keys, 0, rightNode.keys.Count);
                        rightValues.AddRangeFrom(leftNode.values, leftNode.keys.Count - remainder, remainder);
                        rightValues.AddRangeFrom(rightNode.values, 0, rightNode.values.Count);
                    }
                    catch
                    {
                        rightKeys.Dispose();
                        if (rightValuesCreated)
                        {
                            rightValues.Dispose();
                        }
                        throw;
                    }

                    leftNode.keys.RemoveRange(leftNode.keys.Count - remainder, remainder);
                    leftNode.values.RemoveRange(leftNode.values.Count - remainder, remainder);

                    // Dispose previous keys and values
                    rightNode.keys.Dispose();
                    rightNode.values.Dispose();

                    rightNode.keys = rightKeys;
                    rightNode.values = rightValues;
                }
                // Fallback if it was not possible to move elements based on byte size
                else
                {
                    if (leftNode.keys.Count < halfCount)
                    {
                        var remainder = halfCount - leftNode.keys.Count;
                        var rightNodeSize = rightNode.keys.Count - remainder;
                        var rightKeys = m_options.KeySerializer.CreateEmpty();
                        TValueContainer rightValues = default!;
                        bool rightValuesCreated = false;
                        try
                        {
                            rightValues = m_options.ValueSerializer.CreateEmpty();
                            rightValuesCreated = true;
                            rightKeys.AddRangeFrom(rightNode.keys, remainder, rightNodeSize);
                            rightValues.AddRangeFrom(rightNode.values, remainder, rightNodeSize);
                            leftNode.keys.AddRangeFrom(rightNode.keys, 0, remainder);
                            leftNode.values.AddRangeFrom(rightNode.values, 0, remainder);
                        }
                        catch
                        {
                            rightKeys.Dispose();
                            if (rightValuesCreated)
                            {
                                rightValues.Dispose();
                            }
                            throw;
                        }

                        // Dispose previous keys and values
                        rightNode.keys.Dispose();
                        rightNode.values.Dispose();

                        rightNode.keys = rightKeys;
                        rightNode.values = rightValues;
                    }
                    // Left has more values
                    else
                    {
                        var remainder = halfCount - rightNode.keys.Count;

                        var rightKeys = m_options.KeySerializer.CreateEmpty();
                        TValueContainer rightValues = default!;
                        bool rightValuesCreated = false;
                        try
                        {
                            rightValues = m_options.ValueSerializer.CreateEmpty();
                            rightValuesCreated = true;
                            // Copy values from left to right at the beginning
                            rightKeys.AddRangeFrom(leftNode.keys, leftNode.keys.Count - remainder, remainder);
                            rightKeys.AddRangeFrom(rightNode.keys, 0, rightNode.keys.Count);
                            rightValues.AddRangeFrom(leftNode.values, leftNode.keys.Count - remainder, remainder);
                            rightValues.AddRangeFrom(rightNode.values, 0, rightNode.values.Count);
                        }
                        catch
                        {
                            rightKeys.Dispose();
                            if (rightValuesCreated)
                            {
                                rightValues.Dispose();
                            }
                            throw;
                        }

                        leftNode.keys.RemoveRange(leftNode.keys.Count - remainder, remainder);
                        leftNode.values.RemoveRange(leftNode.values.Count - remainder, remainder);

                        // Dispose previous keys and values
                        rightNode.keys.Dispose();
                        rightNode.values.Dispose();

                        rightNode.keys = rightKeys;
                        rightNode.values = rightValues;
                    }
                }
            }
            finally
            {
                rightNode.ExitWriteLock();
                leftNode.ExitWriteLock();
            }

            // TODO: Remove when comfortable
            Debug.Assert(leftNode.keys.Count >= minPageSize && rightNode.keys.Count >= minPageSize, "Split did not work as expected");
        }
    }
}
