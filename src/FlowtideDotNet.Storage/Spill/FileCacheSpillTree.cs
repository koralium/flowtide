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
using System.Collections.Concurrent;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Adapter wrapping any IFileCache behind ISpillTree while owning per-tree spill version tracking.
    /// </summary>
    internal sealed class FileCacheSpillTree : ISpillTree
    {
        private sealed class FileCacheCommitWalk : ISpillCommitWalk
        {
            private readonly FileCacheSpillTree _tree;

            public FileCacheCommitWalk(FileCacheSpillTree tree, ReadOnlyMemory<long> keys)
            {
                _tree = tree;
                OrderedKeys = keys;
            }

            public ReadOnlyMemory<long> OrderedKeys { get; }

            public ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion)
                => _tree.ReadOwnedAsync(key, expectedVersion);

            public void Dispose()
            {
            }
        }

        private readonly IFileCache _fileCache;
        private readonly FileCache.FileCache? _overlappedFileCache;
        private readonly object _sync = new object();
        private readonly object _drainLock = new object();
        private readonly object _directKeysLock = new object();
        private readonly HashSet<long> _inFlightKeys = new HashSet<long>();
        private readonly HashSet<long> _directKeys = new HashSet<long>();
        private readonly ConcurrentDictionary<long, long> _versions = new ConcurrentDictionary<long, long>();
        private readonly ConcurrentQueue<(long Key, long ReleasedVersion)> _deferredFrees = new ConcurrentQueue<(long, long)>();
        private (long Key, long ReleasedVersion)? _pendingDeferredFree;
        private int _hasPendingDeferredFree;
        private bool _resetting;
        private int _waiters;
        private int _spillCount;

        internal Action<long>? InFlightWaitHookForTests { get; set; }

        public FileCacheSpillTree(IFileCache fileCache, FileCache.FileCache? overlappedFileCache = null)
        {
            _fileCache = fileCache;
            _overlappedFileCache = overlappedFileCache;
        }

        public bool HasSpilledPages => Volatile.Read(ref _spillCount) > 0;

        public List<long> SpillVersionKeysForTests => new List<long>(_versions.Keys);

        public bool HasSpillVersionForTests(long key) => _versions.ContainsKey(key);

        public IFileCache? FileCacheForTests => _fileCache;

        public bool UsesOverlappedReadsForTests => _overlappedFileCache != null;

        public bool ContainsKey(long key) => _versions.ContainsKey(key);

        public bool TryGetVersion(long key, out long version) => _versions.TryGetValue(key, out version);

        public bool HasVersion(long key, long version)
        {
            return _versions.TryGetValue(key, out var stored) && stored == version;
        }

        public void Write(long key, long version, SerializableObject value)
        {
            bool hadPrevious;
            long previousVersion;
            lock (_sync)
            {
                while (_resetting || !_inFlightKeys.Add(key))
                {
                    WaitInFlight_Locked(key);
                }
                try
                {
                    hadPrevious = _versions.TryGetValue(key, out previousVersion);
                    // Record version before write so any surviving entry points at live data.
                    SetVersion(key, version);
                }
                catch
                {
                    ReleaseInFlight_Locked(key);
                    throw;
                }
            }

            try
            {
                _fileCache.Write(key, value);
            }
            catch
            {
                lock (_sync)
                {
                    if (hadPrevious)
                    {
                        SetVersion(key, previousVersion);
                    }
                    else
                    {
                        TryRemoveVersion(key, version);
                    }
                    ReleaseInFlight_Locked(key);
                }
                throw;
            }

            lock (_sync)
            {
                ReleaseInFlight_Locked(key);
            }
        }

        public ValueTask<T> ReadAsync<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject
        {
            return _fileCache.Read(key, serializer);
        }

        public bool TryReadAsync<T>(long key, IStateSerializer<T> serializer, out ValueTask<T> readTask) where T : ICacheObject
        {
            if (_fileCache is FileCache.FileCache concreteCache)
            {
                return concreteCache.TryRead(key, serializer, out readTask);
            }
            if (!_versions.ContainsKey(key))
            {
                readTask = default;
                return false;
            }
            readTask = _fileCache.Read(key, serializer);
            return true;
        }

        public ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion)
        {
            if (!_versions.TryGetValue(key, out var storedVersion))
            {
                throw new InvalidOperationException($"Spill entry not found for key '{key}' (expected version {expectedVersion}).");
            }
            if (storedVersion != expectedVersion)
            {
                throw new InvalidOperationException($"Spill version mismatch for key '{key}': expected {expectedVersion}, stored {storedVersion}.");
            }

            var readTask = _fileCache.Read(key);
            if (readTask.IsCompletedSuccessfully)
            {
                return new ValueTask<OwnedSpillBytes>(new OwnedSpillBytes(readTask.Result));
            }
            return AwaitReadOwnedAsync(readTask);
        }

        private static async ValueTask<OwnedSpillBytes> AwaitReadOwnedAsync(ValueTask<ReadOnlyMemory<byte>> readTask)
        {
            var bytes = await readTask.ConfigureAwait(false);
            return new OwnedSpillBytes(bytes);
        }

        public void ReleaseCurrent(long key)
        {
            // Never acquire _fileCache lock inline under SyncStateClient.m_lock (Flush may hold it across fsync).
            if (Volatile.Read(ref _spillCount) == 0)
            {
                return;
            }
            if (_versions.TryRemove(key, out var releasedVersion))
            {
                Interlocked.Decrement(ref _spillCount);
                _deferredFrees.Enqueue((key, releasedVersion));
            }
        }

        public void Free(long key)
        {
            lock (_sync)
            {
                while (_resetting || !_inFlightKeys.Add(key))
                {
                    WaitInFlight_Locked(key);
                }
            }
            bool freed = false;
            try
            {
                _fileCache.Free(key);
                freed = true;
            }
            finally
            {
                lock (_sync)
                {
                    if (freed)
                    {
                        RemoveVersion(key);
                    }
                    ReleaseInFlight_Locked(key);
                }
            }
        }

        public void Free(long key, long writtenVersion)
        {
            lock (_sync)
            {
                while (_resetting || !_inFlightKeys.Add(key))
                {
                    WaitInFlight_Locked(key);
                }
                if (_versions.TryGetValue(key, out var storedVersion) && storedVersion > writtenVersion)
                {
                    ReleaseInFlight_Locked(key);
                    return;
                }
            }
            bool freed = false;
            try
            {
                // Preserve legacy IFileCache.Free call when no newer version is tracked.
                _fileCache.Free(key);
                freed = true;
            }
            finally
            {
                lock (_sync)
                {
                    if (freed && _versions.TryGetValue(key, out var storedVersion) && storedVersion <= writtenVersion)
                    {
                        TryRemoveVersion(key, storedVersion);
                    }
                    ReleaseInFlight_Locked(key);
                }
            }
        }

        public ISpillCommitWalk BeginCommitWalk(ReadOnlyMemory<long> keys, Func<long, long>? getExpectedSpillVersion = null)
        {
            return new FileCacheCommitWalk(this, keys);
        }

        public void WriteDirect(long key, SerializableObject value)
        {
            bool added;
            lock (_directKeysLock)
            {
                added = _directKeys.Add(key);
            }
            try
            {
                _fileCache.Write(key, value);
            }
            catch
            {
                if (added)
                {
                    lock (_directKeysLock)
                    {
                        _directKeys.Remove(key);
                    }
                }
                throw;
            }
        }

        public async ValueTask<T> ReadAndFreeDirectAsync<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject
        {
            T value = default!;
            bool hasValue = false;
            try
            {
                value = _overlappedFileCache != null
                    ? await _overlappedFileCache.ReadOverlappedAsync<T>(key, serializer)
                    : await _fileCache.Read(key, serializer);
                hasValue = true;
            }
            finally
            {
                try
                {
                    _fileCache.Free(key);
                    lock (_directKeysLock)
                    {
                        _directKeys.Remove(key);
                    }
                }
                catch
                {
                    if (hasValue && value is IDisposable disposable)
                    {
                        disposable.Dispose();
                    }
                    throw;
                }
            }
            return value;
        }

        public void FreeDirect(long key)
        {
            _fileCache.Free(key);
            lock (_directKeysLock)
            {
                _directKeys.Remove(key);
            }
        }

        public void ResetTree()
        {
            lock (_drainLock)
            {
                lock (_sync)
                {
                    while (_resetting || _inFlightKeys.Count > 0)
                    {
                        WaitInFlight_Locked(-1);
                    }
                    _resetting = true;
                }
                try
                {
                    List<long> keys;
                    lock (_directKeysLock)
                    {
                        keys = new List<long>(_versions.Count + _directKeys.Count);
                        foreach (var k in _directKeys)
                        {
                            keys.Add(k);
                        }
                    }
                    foreach (var k in _versions.Keys)
                    {
                        keys.Add(k);
                    }
                    var deferredList = new List<(long Key, long ReleasedVersion)>();
                    var pending = _pendingDeferredFree;
                    _pendingDeferredFree = null;
                    Volatile.Write(ref _hasPendingDeferredFree, 0);
                    if (pending.HasValue)
                    {
                        keys.Add(pending.Value.Key);
                        deferredList.Add(pending.Value);
                    }
                    while (_deferredFrees.TryDequeue(out var deferred))
                    {
                        keys.Add(deferred.Key);
                        deferredList.Add(deferred);
                    }
                    try
                    {
                        _fileCache.FreeAll(keys);
                    }
                    catch
                    {
                        foreach (var deferred in deferredList)
                        {
                            _deferredFrees.Enqueue(deferred);
                        }
                        throw;
                    }
                    lock (_directKeysLock)
                    {
                        _directKeys.Clear();
                    }
                    _versions.Clear();
                    Volatile.Write(ref _spillCount, 0);
                }
                finally
                {
                    lock (_sync)
                    {
                        _resetting = false;
                        if (_waiters > 0)
                        {
                            Monitor.PulseAll(_sync);
                        }
                    }
                }
            }
        }

        public void OnEvictionPassEnded(bool wroteAny)
        {
            DrainDeferredFrees();
            if (wroteAny)
            {
                _fileCache.Flush();
            }
        }

        public void ClearTemporaryAllocations()
        {
            DrainDeferredFrees();
            _fileCache.ClearTemporaryAllocations();
        }

        public void Dispose()
        {
            _fileCache.Dispose();
        }

        private void DrainDeferredFrees()
        {
            if (Volatile.Read(ref _hasPendingDeferredFree) == 0 && _deferredFrees.IsEmpty)
            {
                return;
            }
            lock (_drainLock)
            {
                // Drain with TryDequeue only (never TryPeek, which permanently prevents ConcurrentQueue segment reuse).
                while (true)
                {
                    (long Key, long ReleasedVersion) item;
                    if (_pendingDeferredFree.HasValue)
                    {
                        item = _pendingDeferredFree.Value;
                        _pendingDeferredFree = null;
                        Volatile.Write(ref _hasPendingDeferredFree, 0);
                    }
                    else if (!_deferredFrees.TryDequeue(out item))
                    {
                        break;
                    }

                    bool shouldFree;
                    lock (_sync)
                    {
                        while (_resetting || !_inFlightKeys.Add(item.Key))
                        {
                            WaitInFlight_Locked(item.Key);
                        }
                        shouldFree = !_versions.TryGetValue(item.Key, out var current) || current <= item.ReleasedVersion;
                        if (!shouldFree)
                        {
                            ReleaseInFlight_Locked(item.Key);
                        }
                    }

                    if (shouldFree)
                    {
                        bool freed = false;
                        try
                        {
                            _fileCache.Free(item.Key);
                            freed = true;
                        }
                        catch
                        {
                            _pendingDeferredFree = item;
                            Volatile.Write(ref _hasPendingDeferredFree, 1);
                            throw;
                        }
                        finally
                        {
                            lock (_sync)
                            {
                                if (freed && _versions.TryGetValue(item.Key, out var current) && current <= item.ReleasedVersion)
                                {
                                    TryRemoveVersion(item.Key, current);
                                }
                                ReleaseInFlight_Locked(item.Key);
                            }
                        }
                    }
                }
            }
        }

        private void WaitInFlight_Locked(long key)
        {
            _waiters++;
            try
            {
                InFlightWaitHookForTests?.Invoke(key);
                Monitor.Wait(_sync);
            }
            finally
            {
                _waiters--;
            }
        }

        private void ReleaseInFlight_Locked(long key)
        {
            _inFlightKeys.Remove(key);
            if (_waiters > 0)
            {
                Monitor.PulseAll(_sync);
            }
        }

        private void SetVersion(long key, long version)
        {
            while (true)
            {
                if (_versions.TryAdd(key, version))
                {
                    Interlocked.Increment(ref _spillCount);
                    return;
                }
                if (_versions.TryGetValue(key, out var existing) &&
                    _versions.TryUpdate(key, version, existing))
                {
                    return;
                }
            }
        }

        private void RemoveVersion(long key)
        {
            if (_versions.TryRemove(key, out _))
            {
                Interlocked.Decrement(ref _spillCount);
            }
        }

        private void TryRemoveVersion(long key, long version)
        {
            if (_versions.TryRemove(new KeyValuePair<long, long>(key, version)))
            {
                Interlocked.Decrement(ref _spillCount);
            }
        }
    }
}
