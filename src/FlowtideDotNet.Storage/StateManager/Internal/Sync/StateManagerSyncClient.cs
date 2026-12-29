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

using FlowtideDotNet.Storage.AppendTree.Internal;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Queue;
using FlowtideDotNet.Storage.Queue.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using System.Diagnostics;

namespace FlowtideDotNet.Storage.StateManager.Internal.Sync
{
    internal class StateManagerSyncClient : IStateManagerClient, IStreamMergeMemoryBudget
    {
        private readonly string m_name;
        private readonly StateManagerSync stateManager;
        private readonly TagList tagList;

        internal StateManagerSyncClient(string name, StateManagerSync stateManager, TagList tagList)
        {
            this.m_name = name;
            this.stateManager = stateManager;
            this.tagList = tagList;
        }

        public IStateManagerClient GetChildManager(string name)
        {
            return new StateManagerSyncClient($"{m_name}_{name}", stateManager, tagList);
        }

        public long MergeMemoryBudgetBytes => stateManager.MergeMemoryBudgetBytes;
        public long MergeMemoryInUseBytes => stateManager.MergeMemoryInUseBytes;
        public bool TryAcquireMergeMemory(long bytes) => stateManager.TryAcquireMergeMemory(bytes);
        public void ReleaseMergeMemory(long bytes) => stateManager.ReleaseMergeMemory(bytes);

        public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
            => CreateTreeAsync(name, options, ephemeral: false);

        public ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateEphemeralTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
            => CreateTreeAsync(name, options, ephemeral: true);

        private async ValueTask<IBPlusTree<K, V, TKeyContainer, TValueContainer>> CreateTreeAsync<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options, bool ephemeral)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            // Refused before a state client is made for it
            var managerSeparatorMode = stateManager.SeparatorModeOverride;
            var requested = SeparatorModes.Requested(options, managerSeparatorMode, SeparatorModes.ProcessDefault);
            var open = stateManager.FindStateClient($"{m_name}_{name}");
            if (open != null)
            {
                // Refused before the live handles' serializer is initialized again
                SeparatorModes.CheckBound(open, requested, requested == SeparatorMode.FullKeys ? null : (options.Comparer as IBPlusTreeSeparatorComparer<K, TKeyContainer>)?.SeparatorFingerprint);
            }
            object? reservation = null;
            if (open == null && options.KeySerializer is IBPlusTreeInternalKeySerializer<K, TKeyContainer>)
            {
                // It holds one tree's mode: refused before it is kept
                reservation = stateManager.ReserveInternalKeySerializer($"{m_name}_{name}", options.KeySerializer);
            }
            IStateClient<IBPlusTreeNode, BPlusTreeMetadata> stateClient;
            try
            {
                var serializer = new BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer>(options.KeySerializer, options.ValueSerializer, options.MemoryAllocator);
                stateClient = await CreateStateClient<IBPlusTreeNode, BPlusTreeMetadata>(name, serializer, options.MemoryAllocator, ephemeral, options.UseOverlappedFileCacheReads);
            }
            catch
            {
                // Kept only when a registered state reads with it
                EndReservation<K, V, TKeyContainer, TValueContainer, BPlusTreeMetadata>(reservation, name, options.KeySerializer);
                throw;
            }
            EndReservation<K, V, TKeyContainer, TValueContainer, BPlusTreeMetadata>(reservation, name, options.KeySerializer);
            // A state opened again keeps its page serializer
            var pageSerializer = PageSerializer<K, V, TKeyContainer, TValueContainer>(stateClient);
            var pageKeySerializer = pageSerializer?.KeySerializer ?? options.KeySerializer;

            if (options.BucketSize == null)
            {
                options.BucketSize = stateClient.BPlusTreePageSize;
            }
            if (options.PageSizeBytes == null)
            {
                options.PageSizeBytes = stateClient.BPlusTreePageSizeBytes;
            }

            var tree = new BPlusTree<K, V, TKeyContainer, TValueContainer>(stateClient, options, managerSeparatorMode, pageKeySerializer, pageSerializer, stateManager.InOrderLeafSplits);
            await tree.InitializeAsync();
            // Only a state manager given a recorder lists its trees
            stateManager.TreeDiagnostics?.Register($"{m_name}_{name}", tree, ephemeral);
            return tree;
        }

        public async ValueTask<IAppendTree<K, V, TKeyContainer, TValueContainer>> GetOrCreateAppendTree<K, V, TKeyContainer, TValueContainer>(string name, BPlusTreeOptions<K, V, TKeyContainer, TValueContainer> options)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            if (options.SeparatorMode.HasValue && SeparatorModes.Defined(options.SeparatorMode.Value) != SeparatorMode.FullKeys)
            {
                throw new NotSupportedException("An append tree stores full keys only.");
            }
            var internalKeys = options.KeySerializer as IBPlusTreeInternalKeySerializer<K, TKeyContainer>;
            object? reservation = null;
            if (internalKeys != null && stateManager.FindStateClient($"{m_name}_{name}") == null)
            {
                // Not one that another tree tells its mode
                reservation = stateManager.ReserveInternalKeySerializer($"{m_name}_{name}", options.KeySerializer);
            }
            IStateClient<IBPlusTreeNode, AppendTreeMetadata> stateClient;
            try
            {
                stateClient = await CreateStateClient<IBPlusTreeNode, AppendTreeMetadata>(name, new BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer>(options.KeySerializer, options.ValueSerializer, options.MemoryAllocator), options.MemoryAllocator);
            }
            catch
            {
                EndReservation<K, V, TKeyContainer, TValueContainer, AppendTreeMetadata>(reservation, name, options.KeySerializer);
                throw;
            }
            if (EndReservation<K, V, TKeyContainer, TValueContainer, AppendTreeMetadata>(reservation, name, options.KeySerializer) && internalKeys!.InternalPageType != 3)
            {
                // No live tree holds it: an earlier owner's mode is dropped
                internalKeys.UseSeparators(SeparatorMode.FullKeys, null);
            }

            if (options.BucketSize == null)
            {
                options.BucketSize = stateClient.BPlusTreePageSize;
            }

            var tree = new AppendTree<K, V, TKeyContainer, TValueContainer>(stateClient, options);
            await tree.InitializeAsync();
            return tree;
        }


        // Ends an open's hold; true when the state keeps it
        private bool EndReservation<K, V, TKeyContainer, TValueContainer, TMetadata>(object? reservation, string name, object keySerializer)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
            where TMetadata : class, IStorageMetadata
        {
            if (reservation == null)
            {
                return false;
            }
            bool kept = false;
            if (stateManager.FindStateClient($"{m_name}_{name}") is SyncStateClient<IBPlusTreeNode, TMetadata> registered)
            {
                var pages = registered.PageSerializer;
                if (pages is CompressedStateSerializer<IBPlusTreeNode> compressed)
                {
                    pages = compressed.Inner;
                }
                // A state made with another serializer does not keep this one
                kept = pages is BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer> own && ReferenceEquals(own.KeySerializer, keySerializer);
            }
            stateManager.EndInternalKeySerializerOpen(reservation, keySerializer, kept);
            return kept;
        }

        // The client's own page serializer, under its compression wrapper
        private static BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer>? PageSerializer<K, V, TKeyContainer, TValueContainer>(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> stateClient)
            where TKeyContainer : IKeyContainer<K>
            where TValueContainer : IValueContainer<V>
        {
            var pages = (stateClient as SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)?.PageSerializer;
            if (pages is CompressedStateSerializer<IBPlusTreeNode> compressed)
            {
                pages = compressed.Inner;
            }
            return pages as BPlusTreeSerializer<K, V, TKeyContainer, TValueContainer>;
        }

        private async ValueTask<IStateClient<V, TMetadata>> CreateStateClient<V, TMetadata>(string name, IStateSerializer<V> serializer, IMemoryAllocator memoryAllocator, bool ephemeral = false, bool useOverlappedFileCacheReads = false)
            where V : ICacheObject
            where TMetadata : class, IStorageMetadata
        {
            var combinedName = $"{m_name}_{name}";

            CompressedStateSerializer<V>? compressedSerializer = null;
            // A client already made keeps its own serializer
            if (!stateManager.HasStateClient(combinedName) && stateManager.SerializeOptions.CompressionType == CompressionType.Zstd && stateManager.SerializeOptions.CompressionMethod == CompressionMethod.Page)
            {
                compressedSerializer = new CompressedStateSerializer<V>(
                    serializer,
                    stateManager.SerializeOptions.CompressionLevel.HasValue ? stateManager.SerializeOptions.CompressionLevel.Value : 3,
                    memoryAllocator,
                    stateManager.CodecWorkspacePool,
                    stateManager.SpillStoreOptions.MaxRecordBytes);
                serializer = compressedSerializer;
            }

            IStateClient<V, TMetadata> stateClient;
            try
            {
                stateClient = await stateManager.CreateClientAsync<V, TMetadata>(combinedName, new StateClientOptions<V>()
                {
                    ValueSerializer = serializer,
                    TagList = tagList,
                    UseOverlappedFileCacheReads = useOverlappedFileCacheReads
                }, memoryAllocator, ephemeral);
            }
            catch
            {
                // Rejected before a client owned it, its compressor is pinned until disposed
                compressedSerializer?.Dispose();
                throw;
            }
            await stateClient.InitializeSerializerAsync();
            return stateClient;
        }

        internal ImmutablePageClient<V> GetOrCreateImmutablePageClient<V>(string name, ImmutablePageClientOptions<V> options, IMemoryAllocator memoryAllocator)
            where V : class, ICacheObject
        {
            return GetOrCreateImmutablePageClient(name, options, memoryAllocator, out _);
        }

        // Removes a just created client whose owner did not open
        internal void RemoveImmutablePageClient<V>(string name, ImmutablePageClient<V> pageClient)
            where V : class, ICacheObject
        {
            stateManager.RemoveImmutablePageClient($"{m_name}_{name}", pageClient);
        }

        internal ImmutablePageClient<V> GetOrCreateImmutablePageClient<V>(string name, ImmutablePageClientOptions<V> options, IMemoryAllocator memoryAllocator, out bool created)
            where V : class, ICacheObject
        {
            var combinedName = $"{m_name}_{name}";
            var pageOptions = options;
            if (stateManager.SerializeOptions.CompressionType == CompressionType.Zstd && stateManager.SerializeOptions.CompressionMethod == CompressionMethod.Page)
            {
                int level = stateManager.SerializeOptions.CompressionLevel.HasValue ? stateManager.SerializeOptions.CompressionLevel.Value : 3;
                var factory = options.SerializerFactory;
                var codecPool = stateManager.CodecWorkspacePool;
                var maxRecordBytes = stateManager.SpillStoreOptions.MaxRecordBytes;
                pageOptions = new ImmutablePageClientOptions<V>(() => new CompressedStateSerializer<V>(factory(), level, memoryAllocator, codecPool, maxRecordBytes))
                {
                    WriteQueueCapacity = options.WriteQueueCapacity,
                    WindowSize = options.WindowSize
                };
            }
            return stateManager.CreateImmutablePageClient(combinedName, pageOptions, out created);
        }

        public ValueTask<IObjectState<T>> GetOrCreateObjectStateAsync<T>(string name)
        {
            var combinedName = $"{m_name}_{name}";

            return stateManager.CreateObjectStateAsync<T>(combinedName);
        }

        public bool StateExists(string name)
        {
            return stateManager.StateExists($"{m_name}_{name}");
        }

        public async ValueTask<IFlowtideQueue<V, TValueContainer>> GetOrCreateQueue<V, TValueContainer>(string name, FlowtideQueueOptions<V, TValueContainer> options) where TValueContainer : IValueContainer<V>
        {
            var stateClient = await CreateStateClient<IBPlusTreeNode, FlowtideQueueMetadata>(name, new FlowtideQueueSerializer<V, TValueContainer>(options.ValueSerializer), options.MemoryAllocator);
            if (options.PageSizeBytes == null)
            {
                options.PageSizeBytes = stateClient.BPlusTreePageSizeBytes;
            }
            var queue = new FlowtideQueue<V, TValueContainer>(stateClient, options);
            await queue.InitializeAsync();
            return queue;
        }
    }
}
