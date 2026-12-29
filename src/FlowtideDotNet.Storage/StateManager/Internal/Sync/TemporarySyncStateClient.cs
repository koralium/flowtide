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

namespace FlowtideDotNet.Storage.StateManager.Internal.Sync
{
    internal class TemporarySyncStateClient<V, TMetadata> : StateClient, IStateClient<V, TMetadata>, ICacheEvictHandler
        where V : ICacheObject
        where TMetadata : class, IStorageMetadata
    {
        private StateClientMetadata<TMetadata> metadata;
        private readonly SyncStateClient<V, TMetadata> baseClient;

        public TemporarySyncStateClient(
            StateClientMetadata<TMetadata> metadata,
            IStateClient<V, TMetadata> baseClient)
        {
            this.metadata = metadata;
            this.baseClient = (baseClient as SyncStateClient<V, TMetadata>)!;
        }
        public TMetadata? Metadata
        {
            get
            {
                return metadata.Metadata;
            }
            set
            {
                metadata.Metadata = value;
            }
        }

        public int BPlusTreePageSize => baseClient.BPlusTreePageSize;

        public int BPlusTreePageSizeBytes => baseClient.BPlusTreePageSizeBytes;

        public long CacheMisses => baseClient.CacheMisses;

        public override long MetadataId => baseClient.MetadataId;

        public bool AddOrUpdate(in long key, V value)
        {
            return baseClient.AddOrUpdate(key, value);
        }

        public ValueTask Commit()
        {
            // Temporary state is never persisted. With no commits the inherited PauseCommitsAsync
            // no-op is correct, forwarding it would double-acquire the base client's lock.
            return ValueTask.CompletedTask;
        }

        public void Delete(in long key)
        {
            ((IStateClient<V, TMetadata>)baseClient).Delete(key);
        }

        public override void Dispose()
        {
            baseClient.Dispose();
        }

        public long GetNewPageId()
        {
            return baseClient.GetNewPageId();
        }

        public ValueTask<V?> GetValue(in long key)
        {
            return baseClient.GetValue(key);
        }

        public override ValueTask Reset(bool clearMetadata)
        {
            return baseClient.Reset(clearMetadata);
        }

        // Never stored, so there is nothing to join or delete
        public ValueTask<bool> PrepareClearAsync() => ValueTask.FromResult(false);

        public bool IsStored(long pageId) => false;

        public ValueTask ClearAsync(List<long>? storedPages) => baseClient.Reset(true);

        public Task WaitForNotFullAsync()
        {
            // Rented right leaves can fill the cache, waiting frees nothing.
            return Task.CompletedTask;
        }

        public long AllocateTempPageId() => baseClient.AllocateTempPageId();
        public void WriteDirectToTempFileCache(in long key, V value) => baseClient.WriteDirectToTempFileCache(key, value);
        public ValueTask<V> ReadAndFreeFromTempFileCacheAsync(long key) => baseClient.ReadAndFreeFromTempFileCacheAsync(key);
        public bool SupportsBatchDirectRead => baseClient.SupportsBatchDirectRead;
        public ValueTask ReadAndFreeBatchFromTempFileCacheAsync(ReadOnlyMemory<long> keys, V?[] results, CancellationToken cancellationToken = default)
            => baseClient.ReadAndFreeBatchFromTempFileCacheAsync(keys, results, cancellationToken);
        public void FreeFromTempFileCache(in long key) => baseClient.FreeFromTempFileCache(key);
        public void ClearTempFileCacheAllocations() => baseClient.ClearTempFileCacheAllocations();
        public bool HasSpilledPages => baseClient.HasSpilledPages;
        public ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, V?[] results) => baseClient.FetchUncachedBatchAsync(keys, results);
        public IStateBatchPrefetchHandle<V>? StartPrefetchUncachedBatch(ReadOnlyMemory<long> keys) => baseClient.StartPrefetchUncachedBatch(keys);

        public int MaxHeldPages => baseClient.MaxHeldPages;

        public bool TryGetCachedValue(in long key, out V? value)
        {
            return baseClient.TryGetCachedValue(key, out value);
        }

        public Task<int> Evict(List<(S3FifoCacheEntry, long)> valuesToEvict, bool isCleanup)
        {
            return baseClient.Evict(valuesToEvict, isCleanup);
        }

        public Task InitializeSerializerAsync()
        {
            return baseClient.InitializeSerializerAsync();
        }
    }
}
