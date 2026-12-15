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
    /// Per-tree <see cref="ISpillTree"/> handle backed by the stream-wide <see cref="SpillStore"/>.
    /// Owns its <c>(HandleId, RegistrationEpoch, SpillTable)</c> identity and routes both regular evicted pages
    /// and direct B-epsilon staging buffer pages through the unified spill engine.
    /// </summary>
    internal sealed class SpillTreeHandle : ISpillTree
    {
        private sealed class SimpleSpillCommitWalk : ISpillCommitWalk
        {
            private readonly SpillTreeHandle _handle;

            public SimpleSpillCommitWalk(SpillTreeHandle handle, ReadOnlyMemory<long> keys)
            {
                _handle = handle;
                OrderedKeys = keys;
            }

            public ReadOnlyMemory<long> OrderedKeys { get; }

            public ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion)
                => _handle.ReadOwnedAsync(key, expectedVersion);

            public void Dispose()
            {
            }
        }

        private readonly SpillStore _store;
        private readonly SpillPlacementClass _placementClass;
        private int _currentIncarnation;
        private int _resetting;
        private long _regularSpillCount;
        private long _directVersionCounter;
        private int _disposed;

        internal SpillTreeHandle(
            SpillStore store,
            int handleId,
            int registrationEpoch,
            SpillTable table,
            SpillPlacementClass placementClass)
        {
            _store = store;
            HandleId = handleId;
            RegistrationEpoch = registrationEpoch;
            _currentIncarnation = registrationEpoch;
            Table = table;
            _placementClass = placementClass;
        }

        internal int HandleId { get; }
        internal int RegistrationEpoch { get; }
        internal int CurrentIncarnation => Volatile.Read(ref _currentIncarnation);
        internal bool IsResetting => Volatile.Read(ref _resetting) != 0;
        internal bool IsDisposed => Volatile.Read(ref _disposed) != 0;
        internal SpillTable Table { get; }
        internal SpillStore Store => _store;

        internal void OnRegularEntryAdded_UnderTableLock()
        {
            Volatile.Write(ref _regularSpillCount, _regularSpillCount + 1);
        }

        internal void OnRegularEntryRemoved_UnderTableLock()
        {
            long next = _regularSpillCount - 1;
            Volatile.Write(ref _regularSpillCount, next > 0 ? next : 0);
        }

        public bool HasSpilledPages => Volatile.Read(ref _regularSpillCount) > 0;

        public List<long> SpillVersionKeysForTests
        {
            get
            {
                var keys = new List<long>();
                Table.ForEachEntry(e =>
                {
                    if (e.PlacementClass != SpillPlacementClass.StagingBuffer)
                    {
                        keys.Add(e.PageId);
                    }
                });
                return keys;
            }
        }

        public bool HasSpillVersionForTests(long key)
            => Table.TryGet(key, out var e) && e.PlacementClass != SpillPlacementClass.StagingBuffer;

        public IFileCache? FileCacheForTests => null;

        public bool UsesOverlappedReadsForTests => _store.Transport.SupportsOverlappedAsyncReads;

        public bool ContainsKey(long key) => Table.TryGet(key, out _);

        public bool TryGetVersion(long key, out long version)
        {
            if (Table.TryGet(key, out var entry))
            {
                version = entry.SpillVersion;
                return true;
            }
            version = 0;
            return false;
        }

        public bool HasVersion(long key, long version)
        {
            return Table.TryGet(key, out var entry) && entry.SpillVersion == version;
        }

        public void Write(long key, long version, SerializableObject value)
        {
            ThrowIfDisposed();
            _store.Write(this, key, version, value, _placementClass, declinable: CodecWorkspacePool.IsInDeclinableScope);
        }

        public ValueTask<T> ReadAsync<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject
        {
            ThrowIfDisposed();
            return _store.Read(this, key, serializer, removeAfterRead: false);
        }

        public bool TryReadAsync<T>(long key, IStateSerializer<T> serializer, out ValueTask<T> readTask) where T : ICacheObject
        {
            ThrowIfDisposed();
            return _store.TryRead(this, key, serializer, removeAfterRead: false, out readTask);
        }

        public bool SupportsBatchRead => true;

        public ISpillBatchReadHandle? StartBatchRead(ReadOnlyMemory<long> keys, CancellationToken cancellationToken = default)
        {
            ThrowIfDisposed();
            return _store.StartBatchRead(this, keys, cancellationToken);
        }

        public ValueTask ReadBatchAsync<T>(ReadOnlyMemory<long> keys, IStateSerializer<T> serializer, T?[] results, CancellationToken cancellationToken = default, bool allowMissing = false) where T : ICacheObject
        {
            ThrowIfDisposed();
            return _store.ReadBatchAsync(this, keys, serializer, results, cancellationToken, removeAfterRead: false, allowMissing: allowMissing);
        }

        public ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion)
        {
            ThrowIfDisposed();
            return _store.ReadOwnedAsync(this, key, expectedVersion, checkVersion: true);
        }

        public void ReleaseCurrent(long key)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }
            // Fast O(1) lock-safe path callable under SyncStateClient.m_lock (touches only table + leaf locks).
            _store.RemoveEntry(this, key);
        }

        public void Free(long key)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }
            _store.RemoveEntry(this, key);
        }

        public void Free(long key, long writtenVersion)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }
            _store.RemoveEntryIfVersionAtMost(this, key, writtenVersion);
        }

        public ISpillCommitWalk BeginCommitWalk(ReadOnlyMemory<long> keys)
        {
            ThrowIfDisposed();
            return new SimpleSpillCommitWalk(this, keys);
        }

        public void WriteDirect(long key, SerializableObject value)
        {
            ThrowIfDisposed();
            long directVersion = Interlocked.Increment(ref _directVersionCounter);
            _store.Write(this, key, directVersion, value, SpillPlacementClass.StagingBuffer, declinable: false);
        }

        public ValueTask<T> ReadAndFreeDirectAsync<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject
        {
            ThrowIfDisposed();
            return _store.Read(this, key, serializer, removeAfterRead: true);
        }

        public ValueTask ReadAndFreeDirectBatchAsync<T>(ReadOnlyMemory<long> keys, IStateSerializer<T> serializer, T?[] results, CancellationToken cancellationToken = default) where T : ICacheObject
        {
            ThrowIfDisposed();
            return _store.ReadBatchAsync(this, keys, serializer, results, cancellationToken, removeAfterRead: true, allowMissing: false);
        }

        public void FreeDirect(long key)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }
            _store.RemoveEntry(this, key);
        }

        public void ResetTree()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }
            // Mark resetting under Table.SyncRoot BEFORE clearing so concurrent writes never install stale-incarnation entries.
            // Reject concurrent overlapping ResetTree calls BEFORE entering finally so only the owning thread clears _resetting (F40).
            lock (Table.SyncRoot)
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    return;
                }
                if (Volatile.Read(ref _resetting) != 0)
                {
                    throw new InvalidOperationException($"Spill tree handle {HandleId} is already resetting.");
                }
                Volatile.Write(ref _resetting, 1);
            }

            bool completed = false;
            int nextInc = CurrentIncarnation;
            try
            {
                nextInc = _store.ResetTree(this);
                completed = true;
            }
            finally
            {
                lock (Table.SyncRoot)
                {
                    if (completed)
                    {
                        Volatile.Write(ref _currentIncarnation, nextInc);
                        Volatile.Write(ref _regularSpillCount, 0);
                    }
                    else
                    {
                        // Recompute exact regular count on partial-clear exception so HasSpilledPages never drifts (F40).
                        long remainingRegular = 0;
                        Table.ForEachEntry(e =>
                        {
                            if (e.PlacementClass != SpillPlacementClass.StagingBuffer)
                            {
                                remainingRegular++;
                            }
                        });
                        Volatile.Write(ref _regularSpillCount, remainingRegular);
                    }
                    Volatile.Write(ref _resetting, 0);
                }
            }
        }

        public void OnEvictionPassEnded(bool wroteAny)
        {
            if (wroteAny && Volatile.Read(ref _disposed) == 0)
            {
                _store.OnEvictionPassEnded();
            }
        }

        public void ClearTemporaryAllocations()
        {
            // Stream-wide pools are managed centrally by SpillStore.IdleDeepClean().
        }

        private void ThrowIfDisposed()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(SpillTreeHandle));
            }
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }
            lock (Table.SyncRoot)
            {
                Volatile.Write(ref _regularSpillCount, 0);
            }
            _store.RetireTree(this);
        }
    }
}
