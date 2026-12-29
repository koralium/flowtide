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

using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.StateManager.Internal;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Owned copy of spilled page bytes returned to commit writers with no store pins or chunk references.
    /// </summary>
    internal readonly struct OwnedSpillBytes : IDisposable
    {
        private readonly IDisposable? _owner;

        public ReadOnlyMemory<byte> Memory { get; }
        public int Length => Memory.Length;
        public bool IsValid { get; }

        public OwnedSpillBytes(ReadOnlyMemory<byte> memory, IDisposable? owner = null)
        {
            Memory = memory;
            _owner = owner;
            IsValid = true;
        }

        public void Dispose()
        {
            _owner?.Dispose();
        }
    }

    /// <summary>
    /// Storage-ordered commit walk scope over a commit generation's keys.
    /// </summary>
    internal interface ISpillCommitWalk : IDisposable
    {
        ReadOnlyMemory<long> OrderedKeys { get; }
        bool NeedsPrepare => false;
        ValueTask PrepareAsync(int nextIndex, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        bool TryTakePrefetchedOwned(long key, long expectedVersion, out OwnedSpillBytes bytes)
        {
            bytes = default;
            return false;
        }
        bool IsRemoteUncached(long key, long expectedVersion) => false;
        ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion);
    }

    /// <summary>
    /// Internal test diagnostics exposed by both legacy <see cref="FileCacheSpillTree"/> and the spill store handle.
    /// </summary>
    internal interface ISpillTreeDiagnostics
    {
        bool HasSpilledPages { get; }
        List<long> SpillVersionKeysForTests { get; }
        bool HasSpillVersionForTests(long key);
        IFileCache? FileCacheForTests { get; }
        bool UsesOverlappedReadsForTests => false;
    }

    /// <summary>
    /// Handle for an in-flight kernel-async batch read from the spill store.
    /// </summary>
    internal interface ISpillBatchReadHandle : IAsyncDisposable
    {
        ValueTask CompleteAsync<T>(IStateSerializer<T> serializer, T?[] results, bool allowMissing = false) where T : ICacheObject;
    }

    /// <summary>
    /// Per-tree temporary spill interface separating state clients from the underlying spill backend.
    /// </summary>
    internal interface ISpillTree : ISpillTreeDiagnostics, IDisposable
    {
        bool ContainsKey(long key);
        bool TryGetVersion(long key, out long version);
        bool HasVersion(long key, long version);
        void Write(long key, long version, SerializableObject value);
        ValueTask<T> ReadAsync<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject;
        bool TryReadAsync<T>(long key, IStateSerializer<T> serializer, out ValueTask<T> readTask) where T : ICacheObject;
        bool SupportsBatchRead => false;
        bool IsRemoteEnabled => false;
        bool HasRemoteSpilledBlobs => false;
        ISpillBatchReadHandle? StartBatchRead(ReadOnlyMemory<long> keys, CancellationToken cancellationToken = default) => null;
        async ValueTask ReadBatchAsync<T>(ReadOnlyMemory<long> keys, IStateSerializer<T> serializer, T?[] results, CancellationToken cancellationToken = default, bool allowMissing = false) where T : ICacheObject
        {
            ArgumentNullException.ThrowIfNull(serializer);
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
                    if (allowMissing)
                    {
                        if (TryReadAsync(keys.Span[i], serializer, out var readTask))
                        {
                            results[i] = await readTask.ConfigureAwait(false);
                        }
                    }
                    else
                    {
                        results[i] = await ReadAsync(keys.Span[i], serializer).ConfigureAwait(false);
                    }
                }
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    if (results[i] != null)
                    {
                        results[i]!.Return();
                        results[i] = default;
                    }
                }
                throw;
            }
        }
        ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion);
        async ValueTask<int> ReadOwnedBatchAsync(
            ReadOnlyMemory<long> keys,
            ReadOnlyMemory<long> expectedVersions,
            OwnedSpillBytes[] results,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(results);
            int count = keys.Length;
            if (expectedVersions.Length < count || results.Length < count)
            {
                throw new ArgumentException("Expected versions and results arrays must be at least keys.Length.");
            }
            Array.Clear(results, 0, count);
            int read = 0;
            try
            {
                for (int i = 0; i < count; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    long key = keys.Span[i];
                    long expectedVer = expectedVersions.Span[i];
                    if (!TryGetVersion(key, out long actualVer) || actualVer != expectedVer)
                    {
                        continue;
                    }
                    OwnedSpillBytes owned;
                    try
                    {
                        owned = await ReadOwnedAsync(key, expectedVer).ConfigureAwait(false);
                    }
                    catch (InvalidOperationException) when (!HasVersion(key, expectedVer))
                    {
                        continue;
                    }
                    results[i] = owned;
                    read++;
                }
                return read;
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    results[i].Dispose();
                    results[i] = default;
                }
                throw;
            }
        }
        void ReleaseCurrent(long key);
        void Free(long key);
        void Free(long key, long writtenVersion);
        ISpillCommitWalk BeginCommitWalk(ReadOnlyMemory<long> keys, Func<long, long>? getExpectedSpillVersion = null);

        // Direct B-epsilon staging buffer page path (bypasses S3-FIFO / m_modified)
        void WriteDirect(long key, SerializableObject value);
        ValueTask<T> ReadAndFreeDirectAsync<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject;
        /// <summary>
        /// Reads and removes a batch of direct staging buffer pages. All keys in <paramref name="keys"/> must be unique.
        /// </summary>
        async ValueTask ReadAndFreeDirectBatchAsync<T>(ReadOnlyMemory<long> keys, IStateSerializer<T> serializer, T?[] results, CancellationToken cancellationToken = default) where T : ICacheObject
        {
            ArgumentNullException.ThrowIfNull(serializer);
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
                    results[i] = await ReadAndFreeDirectAsync(keys.Span[i], serializer).ConfigureAwait(false);
                }
            }
            catch
            {
                for (int i = 0; i < count; i++)
                {
                    if (results[i] != null)
                    {
                        results[i]!.Return();
                        results[i] = default;
                    }
                }
                throw;
            }
        }
        void FreeDirect(long key);

        // Lifecycle
        void ResetTree();
        void OnEvictionPassEnded(bool wroteAny);
        void ClearTemporaryAllocations();
    }
}
