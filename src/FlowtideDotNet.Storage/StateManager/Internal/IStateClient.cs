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

namespace FlowtideDotNet.Storage.StateManager.Internal
{
    /// <summary>
    /// Handle for an overlapped batch prefetch of uncached state pages.
    /// </summary>
    internal interface IStateBatchPrefetchHandle<V> : IAsyncDisposable
    {
        ValueTask CompleteAsync(V?[] results);
    }

    internal interface IStateClient<V, TMetadata>
    {
        TMetadata? Metadata { get; set; }
        long GetNewPageId();
        bool AddOrUpdate(in long key, V value);
        Task WaitForNotFullAsync();
        ValueTask<V?> GetValue(in long key);
        /// <summary>
        /// Captures this client's changes for the next checkpoint. With background commits,
        /// returns after metadata and externally rented pages are captured; remaining pages
        /// are written by the worker or by a fetch before the page is returned for editing.
        /// Only one generation may be in flight. Durability requires the manager's checkpoint.
        /// </summary>
        ValueTask Commit();
        void Delete(in long key);
        ValueTask Reset(bool clearMetadata);

        // Joins the commit in flight, throws before any change if it failed
        // True when pages of the tree may be stored
        ValueTask<bool> PrepareClearAsync();

        // True when the storage may hold the page
        bool IsStored(long pageId);

        // Drops every page, the next commit deletes the stored ones given
        ValueTask ClearAsync(List<long>? storedPages);

        int BPlusTreePageSize { get; }
        int BPlusTreePageSizeBytes { get; }

        long CacheMisses { get; }

        // Fetches answered by the client's own table
        long DirectHits => 0;

        // Counts fetches by page kind, for diagnostics only
        void SetFetchCounters(Tree.Diagnostics.PageFetchCounters counters, Func<V, int> kindOf) { }

        /// <summary>
        /// How many pages the caller may hold rented at once. A held page is never evicted, so
        /// the cache caps this at what it can spare.
        /// </summary>
        int MaxHeldPages { get; }

        /// <summary>
        /// Rents the page only when it is already cached, without reading from storage.
        /// A page that is not cached cannot be evicted, so there is nothing to hold and the
        /// caller fetches it on the normal path when it reaches it.
        /// </summary>
        bool TryGetCachedValue(in long key, out V? value);

        Task InitializeSerializerAsync();

        long AllocateTempPageId() => GetNewPageId();
        void WriteDirectToTempFileCache(in long key, V value) => throw new NotSupportedException();
        ValueTask<V> ReadAndFreeFromTempFileCacheAsync(long key) => throw new NotSupportedException();
        bool SupportsBatchDirectRead => false;
        async ValueTask ReadAndFreeBatchFromTempFileCacheAsync(ReadOnlyMemory<long> keys, V?[] results, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(results);
            int count = keys.Length;
            if (results.Length < count)
            {
                throw new ArgumentException("Results array is smaller than keys length.", nameof(results));
            }
            Array.Clear(results, 0, count);
            try
            {
                for (int i = 0; i < count; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    results[i] = await ReadAndFreeFromTempFileCacheAsync(keys.Span[i]).ConfigureAwait(false);
                }
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    if (results[i] is ICacheObject obj)
                    {
                        obj.Return();
                    }
                    results[i] = default;
                }
                throw;
            }
        }
        void FreeFromTempFileCache(in long key) => throw new NotSupportedException();
        void ClearTempFileCacheAllocations() { }
        bool HasSpilledPages => false;

        ValueTask TryWarmPageAsync(long key) => TryWarmPageDefaultAsync(key);

        private async ValueTask TryWarmPageDefaultAsync(long key)
        {
            var value = await GetValue(key);
            if (value is ICacheObject obj)
            {
                obj.Return();
            }
        }

        ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, V?[] results)
            => FetchUncachedBatchDefaultAsync(keys, results);

        IStateBatchPrefetchHandle<V>? StartPrefetchUncachedBatch(ReadOnlyMemory<long> keys) => null;

        private async ValueTask FetchUncachedBatchDefaultAsync(ReadOnlyMemory<long> keys, V?[] results)
        {
            ArgumentNullException.ThrowIfNull(results);
            int count = keys.Length;
            if (results.Length < count)
            {
                throw new ArgumentException("Results array is smaller than keys length.", nameof(results));
            }
            if (count == 0)
            {
                return;
            }
            Array.Clear(results, 0, count);
            try
            {
                for (int i = 0; i < count; i++)
                {
                    results[i] = await GetValue(keys.Span[i]);
                }
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    if (results[i] is ICacheObject obj)
                    {
                        obj.Return();
                    }
                    results[i] = default;
                }
                throw;
            }
        }
    }
}
