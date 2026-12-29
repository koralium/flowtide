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
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;

namespace FlowtideDotNet.Storage.Tree.Internal
{
    internal partial class BPlusTree<K, V, TKeyContainer, TValueContainer>
        : IBPlusTree<K, V, TKeyContainer, TValueContainer>,
          IBPlusTreeKeyRouter<K>,
          IBPlusTreeStaging<K, V, TKeyContainer, TValueContainer>,
          IBPlusTreeUpperLevelGuardHost
        where TKeyContainer : IKeyContainer<K>
        where TValueContainer : IValueContainer<V>
    {
        internal readonly IStateClient<IBPlusTreeNode, BPlusTreeMetadata> m_stateClient;
        internal readonly BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> m_options;
        internal IBplusTreeComparer<K, TKeyContainer> m_keyComparer;
        // The key serializer the state's pages are read with
        internal readonly IBPlusTreeKeySerializer<K, TKeyContainer> m_pageKeySerializer;
        // Null: the serializer has no internal operations to tell
        private readonly IBPlusTreeInternalKeySerializer<K, TKeyContainer>? m_internalKeySerializer;
        // Makes internal pages' keys; the page serializer itself without them
        private IBPlusTreeKeySerializer<K, TKeyContainer> m_internalKeyFactory;
        // The state's page serializer; null without a state manager
        private readonly BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer>? m_pageSerializer;
        internal int minSize;
        private bool m_isByteBased;
        internal int byteMinSize;
        internal readonly bool m_usePreviousPointer;
        // The tree's own: options are the caller's and may be shared
        internal readonly bool m_inOrderSplits;
        private IBPlusTreeUpperLevelGuard? _upperLevelGuard;

        public BPlusTree(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> stateClient, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options, SeparatorMode? managerSeparatorMode = null, IBPlusTreeKeySerializer<K, TKeyContainer>? pageKeySerializer = null, BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer>? pageSerializer = null, bool managerInOrderSplits = true)
        {
            Debug.Assert(options.BucketSize.HasValue);
            Debug.Assert(options.PageSizeBytes.HasValue);
            this.m_stateClient = stateClient;
            this.m_options = options;
            minSize = options.BucketSize.Value / 3;
            this.m_keyComparer = options.Comparer;
            m_pageKeySerializer = pageKeySerializer ?? options.KeySerializer;
            m_internalKeySerializer = m_pageKeySerializer as IBPlusTreeInternalKeySerializer<K, TKeyContainer>;
            m_internalKeyFactory = m_pageKeySerializer;
            m_pageSerializer = pageSerializer;
            m_requestedSeparatorMode = SeparatorModes.Requested(options, managerSeparatorMode, SeparatorModes.ProcessDefault);
            m_separatorsUnsupported = SeparatorModes.Unsupported(options);
            m_isByteBased = options.UseByteBasedPageSizes;
            byteMinSize = (options.PageSizeBytes.Value) / 3;
            m_usePreviousPointer = options.UsePreviousPointers;
            m_inOrderSplits = options.InOrderSplits && managerInOrderSplits;
        }

        public long CacheMisses => m_stateClient.CacheMisses;

        public IBPlusTreeUpperLevelGuard? UpperLevelGuard
        {
            get => Volatile.Read(ref _upperLevelGuard);
            set => Volatile.Write(ref _upperLevelGuard, value);
        }

        public int RoutingDepth
        {
            get
            {
                var metadata = m_stateClient.Metadata;
                if (Volatile.Read(ref _upperLevelGuard) != null)
                {
                    Interlocked.MemoryBarrier();
                }
                return metadata?.Depth ?? 0;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void PublishMetadata(BPlusTreeMetadata next)
        {
            if (Volatile.Read(ref _upperLevelGuard) != null)
            {
                Interlocked.MemoryBarrier();
            }
            m_stateClient.Metadata = next;
        }

        // An empty key container for an internal page
        internal TKeyContainer NewInternalKeys()
        {
            return m_internalKeyFactory.CreateEmpty();
        }

        public bool SupportsConcurrentRouting =>
            m_keyComparer is IBatchKeyBoundaryComparer<K, TKeyContainer> comparer && comparer.SupportsConcurrentRouting;

        private void ApplySizeLimits(BPlusTreeMetadata metadata)
        {
            if (metadata.BucketLength > 0)
            {
                minSize = metadata.BucketLength / 3;
            }
            if (metadata.PageSizeBytes > 0)
            {
                byteMinSize = metadata.PageSizeBytes / 3;
            }
        }

        public Task InitializeAsync()
        {
            Debug.Assert(m_options.BucketSize.HasValue);
            Debug.Assert(m_options.PageSizeBytes.HasValue);
            if (m_stateClient.Metadata == null)
            {
                // A refused open takes no page and builds no root
                ResolveSeparators(null);
                var rootId = m_stateClient.GetNewPageId();

                var emptyKeyContainer = m_options.KeySerializer.CreateEmpty();
                var emptyValueContainer = m_options.ValueSerializer.CreateEmpty();
                var root = new LeafNode<K, V, TKeyContainer, TValueContainer>(rootId, emptyKeyContainer, emptyValueContainer);
                var newMetadata = BPlusTreeMetadata.Create(m_options.BucketSize.Value, rootId, rootId, m_options.PageSizeBytes.Value, new List<long>(), new List<long>(), 0, m_separatorFingerprint);
                m_stateClient.Metadata = newMetadata;
                ApplySizeLimits(newMetadata);
                m_stateClient.AddOrUpdate(rootId, root);
            }
            else
            {
                ApplySizeLimits(m_stateClient.Metadata);
                ResolveSeparators(m_stateClient.Metadata.SeparatorFingerprint);
                // Full keys stay valid under a mode asked later
                RecordSeparatorLayout();
            }
            return Task.CompletedTask;
        }

        public async Task<string> Print()
        {
            Debug.Assert(m_stateClient.Metadata != null);
            var root = (BaseNode<K, TKeyContainer>)(await m_stateClient.GetValue(m_stateClient.Metadata.Root))!;
            try
            {
                var builder = new StringBuilder();
                builder.AppendLine("digraph g {");
                builder.AppendLine("splines=line");
                builder.AppendLine("node [shape = none,height=.1];");
                await root.Print(builder, async (id) => (BaseNode<K, TKeyContainer>)(await m_stateClient.GetValue(id))!);
                builder.AppendLine("}");
                return builder.ToString();
            }
            finally
            {
                root.Return();
            }
        }

        public ValueTask Upsert(in K key, in V value)
        {
            var writeTask = GenericWrite(in key, in value, (input, current, found) =>
            {
                return (input, GenericWriteOperation.Upsert);
            });

            if (!writeTask.IsCompletedSuccessfully)
            {
                return Upsert_Slow(writeTask);
            }
            return ValueTask.CompletedTask;
        }

        private async ValueTask Upsert_Slow(ValueTask<GenericWriteOperation> writeOperation)
        {
            await writeOperation;
        }

        public ValueTask Commit()
        {
            // Pages written since a restore need the layout recorded
            RecordSeparatorLayout();
            return m_stateClient.Commit();
        }

        public ValueTask Delete(in K key)
        {
            var deleteTask = GenericWrite(in key, default, (input, current, found) =>
            {
                if (found)
                {
                    return (default, GenericWriteOperation.Delete);
                }
                return (default, GenericWriteOperation.None);
            });

            if (!deleteTask.IsCompletedSuccessfully)
            {
                return Delete_Slow(deleteTask);
            }
            return ValueTask.CompletedTask;
        }

        private async ValueTask Delete_Slow(ValueTask<GenericWriteOperation> writeOperation)
        {
            await writeOperation;
        }

        public ValueTask<TResult> ReadValue<TState, TResult>(in K key, TState state, Func<TState, bool, V?, TResult> reader)
        {
            var leafTask = SearchRoot(key, m_keyComparer);
            if (leafTask.IsCompletedSuccessfully)
            {
                var leaf = leafTask.Result;
                try
                {
                    var index = m_keyComparer.FindIndex(in key, in leaf.keys);
                    if (index < 0)
                    {
                        return ValueTask.FromResult(reader(state, false, default));
                    }
                    return ValueTask.FromResult(reader(state, true, leaf.values.Get(index)));
                }
                finally
                {
                    leaf.Return();
                }
            }
            return ReadValue_Slow(leafTask, key, state, reader);
        }

        private async ValueTask<TResult> ReadValue_Slow<TState, TResult>(
            ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> leafTask,
            K key,
            TState state,
            Func<TState, bool, V?, TResult> reader)
        {
            var leaf = await leafTask;
            try
            {
                var index = m_keyComparer.FindIndex(in key, in leaf.keys);
                if (index < 0)
                {
                    return reader(state, false, default);
                }
                return reader(state, true, leaf.values.Get(index));
            }
            finally
            {
                leaf.Return();
            }
        }

        public ValueTask<TResult> ReadValue<TResult>(in K key, Func<bool, V?, TResult> reader)
        {
            return ReadValue(in key, reader, static (r, found, value) => r(found, value));
        }

        public ValueTask<TResult> ReadKey<TState, TResult>(in K key, TState state, Func<TState, bool, K?, TResult> reader)
        {
            var leafTask = SearchRoot(key, m_keyComparer);
            if (leafTask.IsCompletedSuccessfully)
            {
                var leaf = leafTask.Result;
                try
                {
                    var index = m_keyComparer.FindIndex(in key, in leaf.keys);
                    if (index < 0)
                    {
                        return ValueTask.FromResult(reader(state, false, default));
                    }
                    return ValueTask.FromResult(reader(state, true, leaf.keys.Get(index)));
                }
                finally
                {
                    leaf.Return();
                }
            }
            return ReadKey_Slow(leafTask, key, state, reader);
        }

        private async ValueTask<TResult> ReadKey_Slow<TState, TResult>(
            ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>> leafTask,
            K key,
            TState state,
            Func<TState, bool, K?, TResult> reader)
        {
            var leaf = await leafTask;
            try
            {
                var index = m_keyComparer.FindIndex(in key, in leaf.keys);
                if (index < 0)
                {
                    return reader(state, false, default);
                }
                return reader(state, true, leaf.keys.Get(index));
            }
            finally
            {
                leaf.Return();
            }
        }

        public ValueTask<TResult> ReadKey<TResult>(in K key, Func<bool, K?, TResult> reader)
        {
            return ReadKey(in key, reader, static (r, found, k) => r(found, k));
        }

        public IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer> CreateIterator()
        {
            return new BPlusTreeIterator<K, V, TKeyContainer, TValueContainer>(this);
        }

        public IBPlusTreeIterator<K, V, TKeyContainer, TValueContainer> CreateBackwardIterator()
        {
            if (!m_usePreviousPointer)
            {
                // Without them it would stop at its first leaf
                throw new InvalidOperationException("A backward iterator needs a tree made with UsePreviousPointers.");
            }
            return new BPlusTreeBackwardIterator<K, V, TKeyContainer, TValueContainer>(this);
        }

        public ValueTask<GenericWriteOperation> RMWNoResult(in K key, in V? value, in GenericWriteFunction<V> function)
        {
            return GenericWrite(in key, in value, in function);
        }

        public ValueTask<(GenericWriteOperation operation, V? result)> RMW(in K key, in V? value, in GenericWriteFunction<V> function)
        {
            return RMW_Slow(key, value, function);
        }

        private sealed class RMWContainer
        {
            public V? Value { get; set; }
        }

        private async ValueTask<(GenericWriteOperation operation, V? result)> RMW_Slow(K key, V? value, GenericWriteFunction<V> function)
        {
            var func = function;
            var container = new RMWContainer();
            var operation = await GenericWrite(in key, value, (input, current, found) =>
            {
                var (result, op) = func(input, current, found);
                container.Value = result;
                return (result, op);
            });

            return (operation, container.Value);
        }

        public async ValueTask Clear()
        {
            Debug.Assert(m_options.BucketSize.HasValue);
            Debug.Assert(m_options.PageSizeBytes.HasValue);
            var guard = Volatile.Read(ref _upperLevelGuard);
            if (guard != null)
            {
                await guard.EnterUpperWriteAsync().ConfigureAwait(false);
            }
            try
            {
                // A failed commit throws here, before the tree changes
                var hasStoredPages = await m_stateClient.PrepareClearAsync();
                var metadata = m_stateClient.Metadata;
                List<long>? storedPages = null;
                if (hasStoredPages && metadata != null)
                {
                    storedPages = new List<long>();
                    await StoredPageWalk.CollectAsync<K, V, TKeyContainer, BPlusTreeMetadata>(m_stateClient, metadata.Root, metadata.Depth, storedPages);
                }
                // Clear the current state from the state storage
                await m_stateClient.ClearAsync(storedPages);

                // Create a new root leaf
                var rootId = m_stateClient.GetNewPageId();
                var emptyKeys = m_options.KeySerializer.CreateEmpty();
                var emptyValues = m_options.ValueSerializer.CreateEmpty();
                var root = new LeafNode<K, V, TKeyContainer, TValueContainer>(rootId, emptyKeys, emptyValues);
                // The serializers live on, and so do their pages
                var keyMetadataPages = metadata?.KeyMetadataPages ?? new List<long>();
                var valueMetadataPages = metadata?.ValueMetadataPages ?? new List<long>();
                var nextMetadata = BPlusTreeMetadata.Create(m_options.BucketSize.Value, rootId, rootId, m_options.PageSizeBytes.Value, keyMetadataPages, valueMetadataPages, 0, m_separatorFingerprint);
                PublishMetadata(nextMetadata);
                ApplySizeLimits(nextMetadata);
                m_stateClient.AddOrUpdate(rootId, root);
            }
            finally
            {
                guard?.ExitUpperWrite();
            }
        }

        public async ValueTask<TKeyContainer> GetLastKeyAsync()
        {
            Debug.Assert(m_stateClient.Metadata != null);
            // Not passed on, a struct container would be copied
            var lastKey = m_options.KeySerializer.CreateEmpty();
            LeafNode<K, V, TKeyContainer, TValueContainer>? leaf = null;
            try
            {
                leaf = await RentLastLeafWithRows(m_stateClient.Metadata.Root);
                if (leaf != null)
                {
                    lastKey.AddRangeFrom(leaf.keys, leaf.keys.Count - 1, 1);
                }
                return lastKey;
            }
            catch
            {
                lastKey.Dispose();
                throw;
            }
            finally
            {
                leaf?.Return();
            }
        }

        // Null when there is no row at or below the page
        private async ValueTask<LeafNode<K, V, TKeyContainer, TValueContainer>?> RentLastLeafWithRows(long pageId)
        {
            var node = (await m_stateClient.GetValue(pageId))!;
            if (node is LeafNode<K, V, TKeyContainer, TValueContainer> leaf && leaf.keys.Count > 0)
            {
                return leaf;
            }
            try
            {
                if (node is InternalNode<K, V, TKeyContainer> internalNode)
                {
                    for (int i = internalNode.children.Count - 1; i >= 0; i--)
                    {
                        var lastLeaf = await RentLastLeafWithRows(internalNode.children[i]);
                        if (lastLeaf != null)
                        {
                            return lastLeaf;
                        }
                    }
                }
                return null;
            }
            finally
            {
                node.Return();
            }
        }

        public IBplusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer> CreateBulkSearcher<TComparer>(TComparer comparer)
            where TComparer : IBplusTreeComparer<K, TKeyContainer>
        {
            ArgumentNullException.ThrowIfNull(comparer);
            if (m_separatorMode != SeparatorMode.FullKeys)
            {
                ValidateSeparatorSearch(comparer, SeparatorSearchPath.BulkBoundary);
            }
            if (StopsAtSeparator(comparer))
            {
                return new BPlusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer, AllMatchesToSeparator>(this, comparer);
            }
            return new BPlusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer, AllMatches>(this, comparer);
        }

        public IBplusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer> CreateFirstMatchBulkSearcher<TComparer>(TComparer comparer)
            where TComparer : IBplusTreeComparer<K, TKeyContainer>
        {
            ArgumentNullException.ThrowIfNull(comparer);
            if (!comparer.SeekNextPageForValue || comparer.SeekPreviousPageForValue)
            {
                // A first row may start the next leaf, never the previous
                throw new ArgumentException("A first-match search needs a comparer that seeks the next page and not the previous.", nameof(comparer));
            }
            if (m_separatorMode != SeparatorMode.FullKeys)
            {
                ValidateSeparatorSearch(comparer, SeparatorSearchPath.BulkBoundary);
            }
            if (StopsAtSeparator(comparer))
            {
                return new BPlusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer, FirstMatchToSeparator>(this, comparer);
            }
            return new BPlusTreeBulkSearch<K, V, TKeyContainer, TValueContainer, TComparer, FirstMatch>(this, comparer);
        }

        public IBPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer> CreateBulkInserter()
        {
            return new BPlusTreeBulkInserter<K, V, TKeyContainer, TValueContainer>(this);
        }
    }
}
