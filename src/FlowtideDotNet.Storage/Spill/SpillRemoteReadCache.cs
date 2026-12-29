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

using Microsoft.Win32.SafeHandles;
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Bounded LRU local-disk read-through cache for immutable remote spill blobs.
    /// </summary>
    internal sealed class SpillRemoteReadCache : IDisposable
    {
        private const int MaxDirectRangeDownloadBytes = 8 * 1024 * 1024;
        private const int DefaultDegradedBackoffMs = 30_000;

        private sealed class CacheEntry
        {
            public readonly ulong FileId;
            public readonly int SizeBytes;
            public SafeFileHandle? Handle;
            public LinkedListNode<CacheEntry>? LruNode;
            public int Pins;
            public bool Evicted;

            public CacheEntry(ulong fileId, int sizeBytes, SafeFileHandle handle)
            {
                FileId = fileId;
                SizeBytes = sizeBytes;
                Handle = handle;
            }
        }

        private readonly string _cacheDir;
        private readonly long _maxBytes;
        private readonly SpillBufferPool? _scratchPool;
        private readonly object _lock = new();
        private readonly Dictionary<ulong, CacheEntry> _entries = new();
        private readonly LinkedList<CacheEntry> _lru = new();
        private readonly Dictionary<ulong, Task<CacheEntry?>> _inFlight = new();

        private long _currentBytes;
        private long _reservedBytes;
        private long _pendingCloseBytes;
        private long _hitsTotal;
        private long _missesTotal;
        private long _generation;
        private long _degradedUntilTickMs;
        private bool _disposed;

        public long MaxBytes => _maxBytes;
        public long CurrentBytes => Volatile.Read(ref _currentBytes);
        public long HitsTotal => Volatile.Read(ref _hitsTotal);
        public long MissesTotal => Volatile.Read(ref _missesTotal);
        internal string CacheDirectoryForTests => _cacheDir;
        internal int DegradedBackoffMsForTests { get; set; } = DefaultDegradedBackoffMs;
        internal void ClearDegradedBackoffForTests() => Volatile.Write(ref _degradedUntilTickMs, 0);
        internal Action<ulong>? OnBeforeLocalWriteForTests { get; set; }
        internal Action<ulong>? OnBeforeJoinWaitForTests { get; set; }
        internal Action<ulong>? OnAfterInvalidateForTests { get; set; }
        internal Action? OnBeforeCloseEvictedHandlesForTests { get; set; }

        public static string GetCacheDirectoryPrefix(string spillStreamName)
            => $"remote_read_cache_{spillStreamName}_";

        public static string GetCacheDirectoryPath(string localSpillDirectory, string spillStreamName, string runId)
            => Path.Combine(localSpillDirectory, $"{GetCacheDirectoryPrefix(spillStreamName)}{runId}");

        public SpillRemoteReadCache(string localSpillDirectory, string spillStreamName, string runId, long maxBytes, SpillBufferPool? scratchPool)
        {
            _cacheDir = GetCacheDirectoryPath(localSpillDirectory, spillStreamName, runId);
            _maxBytes = maxBytes;
            _scratchPool = scratchPool;
        }

        public bool TryReadHit(ulong fileId, long offset, Memory<byte> destination)
        {
            if (offset < 0 || destination.Length < 0)
            {
                return false;
            }
            CacheEntry? entry;
            lock (_lock)
            {
                if (_disposed || !_entries.TryGetValue(fileId, out entry) || entry.Evicted || entry.Handle == null || offset > entry.SizeBytes - destination.Length)
                {
                    return false;
                }
                entry.Pins++;
                if (entry.LruNode != null)
                {
                    _lru.Remove(entry.LruNode);
                    _lru.AddFirst(entry.LruNode);
                }
            }

            try
            {
                ReadExactFromEntry(entry, offset, destination.Span);
                Interlocked.Increment(ref _hitsTotal);
                return true;
            }
            catch (IOException)
            {
                MarkLocalDiskDegraded();
                Invalidate(fileId);
                return false;
            }
            finally
            {
                Unpin(entry);
            }
        }

        public bool TryReadTargetsHit(
            ulong fileId,
            SpillRemoteTier.WholeBlobTargetRange[] sortedTargets,
            int targetCount,
            Memory<byte> destinationBuffer)
        {
            if (targetCount <= 0)
            {
                return true;
            }
            CacheEntry? entry;
            lock (_lock)
            {
                if (_disposed || !_entries.TryGetValue(fileId, out entry) || entry.Evicted || entry.Handle == null)
                {
                    return false;
                }
                for (int i = 0; i < targetCount; i++)
                {
                    var t = sortedTargets[i];
                    if (t.BlobOffset < 0 || t.Length < 0 || t.BlobOffset > entry.SizeBytes - t.Length)
                    {
                        return false;
                    }
                }
                entry.Pins++;
                if (entry.LruNode != null)
                {
                    _lru.Remove(entry.LruNode);
                    _lru.AddFirst(entry.LruNode);
                }
            }

            try
            {
                var destSpan = destinationBuffer.Span;
                for (int i = 0; i < targetCount; i++)
                {
                    var t = sortedTargets[i];
                    ReadExactFromEntry(entry, t.BlobOffset, destSpan.Slice(t.DestOffset, t.Length));
                }
                Interlocked.Increment(ref _hitsTotal);
                return true;
            }
            catch (IOException)
            {
                MarkLocalDiskDegraded();
                Invalidate(fileId);
                return false;
            }
            finally
            {
                Unpin(entry);
            }
        }

        public async ValueTask<(bool Served, bool DownloadedViaStream)> TryDownloadAndReadAsync(
            ulong fileId,
            int blobTotalBytes,
            long offset,
            Memory<byte> destination,
            Func<ulong, long, Memory<byte>, CancellationToken, ValueTask>? rangeReadAsync,
            Func<ulong, int, CancellationToken, Task<PipeReader>> openBlobPipeAsync,
            Func<PipeReader, CancellationToken, ValueTask<ReadResult>> readPipeNextAsync,
            Func<PipeReader, ValueTask> completePipeQuietlyAsync,
            CancellationToken cancellationToken,
            Action? onStreamFailure = null)
        {
            if (_maxBytes <= 0 ||
                blobTotalBytes <= 0 ||
                blobTotalBytes > _maxBytes ||
                offset < 0 ||
                destination.Length < 0 ||
                offset > blobTotalBytes - destination.Length)
            {
                return (false, false);
            }

            long degradedUntil = Volatile.Read(ref _degradedUntilTickMs);
            if (degradedUntil > 0 && Environment.TickCount64 < degradedUntil)
            {
                return (false, false);
            }

            Task<CacheEntry?>? joinTask = null;
            TaskCompletionSource<CacheEntry?>? ownTcs = null;
            CacheEntry? hitEntry = null;
            long capturedGen = 0;

            lock (_lock)
            {
                if (_disposed)
                {
                    return (false, false);
                }
                if (_entries.TryGetValue(fileId, out var existing) && !existing.Evicted && existing.Handle != null)
                {
                    existing.Pins++;
                    if (existing.LruNode != null)
                    {
                        _lru.Remove(existing.LruNode);
                        _lru.AddFirst(existing.LruNode);
                    }
                    hitEntry = existing;
                }
                else
                {
                    capturedGen = _generation;
                    if (!_inFlight.TryGetValue(fileId, out joinTask))
                    {
                        ownTcs = new TaskCompletionSource<CacheEntry?>(TaskCreationOptions.RunContinuationsAsynchronously);
                        _inFlight[fileId] = ownTcs.Task;
                    }
                }
            }

            if (hitEntry != null)
            {
                try
                {
                    ReadExactFromEntry(hitEntry, offset, destination.Span);
                    Interlocked.Increment(ref _hitsTotal);
                    return (true, false);
                }
                catch (IOException)
                {
                    MarkLocalDiskDegraded();
                    Invalidate(fileId);
                    return (false, false);
                }
                finally
                {
                    Unpin(hitEntry);
                }
            }

            if (joinTask != null)
            {
                OnBeforeJoinWaitForTests?.Invoke(fileId);
                CacheEntry? joined = await joinTask.WaitAsync(cancellationToken).ConfigureAwait(false);
                if (joined == null)
                {
                    return (false, false);
                }
                if (TryReadHit(fileId, offset, destination))
                {
                    return (true, false);
                }
                return (false, false);
            }

            Interlocked.Increment(ref _missesTotal);

            SafeFileHandle? handle = null;
            SpillPooledBuffer downloadBuf = default;
            bool hasDownloadBuf = false;
            bool hasDiskReservation = false;

            try
            {
                if (rangeReadAsync != null && blobTotalBytes <= MaxDirectRangeDownloadBytes)
                {
                    // Rent strictly within rounded scratch headroom so cache population never starves declinable eviction writes or evicts entries on scratch pressure.
                    if (_scratchPool == null)
                    {
                        CompleteLeader(fileId, ownTcs!, null);
                        return (false, false);
                    }
                    int rentBytes = _scratchPool.GetRentBytes(blobTotalBytes);
                    if ((_scratchPool.BudgetBytes > 0 && _scratchPool.InUseBytes + rentBytes > (_scratchPool.BudgetBytes * 3L) / 4L) ||
                        !_scratchPool.TryRent(blobTotalBytes, allowOutOfBudget: false, out downloadBuf))
                    {
                        CompleteLeader(fileId, ownTcs!, null);
                        return (false, false);
                    }
                    hasDownloadBuf = true;
                    // Re-verify post-rent headroom in case concurrent cache leaders crossed the watermark together.
                    if (_scratchPool.BudgetBytes > 0 && _scratchPool.InUseBytes > (_scratchPool.BudgetBytes * 3L) / 4L)
                    {
                        CompleteLeader(fileId, ownTcs!, null);
                        return (false, false);
                    }

                    // Reserve disk capacity before downloading so pinned/closing caches fall back to small range reads without wasted transfer.
                    if (!TryReserveDiskBudget(blobTotalBytes))
                    {
                        CompleteLeader(fileId, ownTcs!, null);
                        return (false, false);
                    }
                    hasDiskReservation = true;

                    await rangeReadAsync(fileId, 0, downloadBuf.Memory.Slice(0, blobTotalBytes), cancellationToken).ConfigureAwait(false);

                    // Serve the caller directly from RAM before persisting the cache file.
                    downloadBuf.Memory.Slice((int)offset, destination.Length).CopyTo(destination);

                    try
                    {
                        OnBeforeLocalWriteForTests?.Invoke(fileId);
                        handle = OpenCacheFile(capturedGen, fileId, blobTotalBytes);
                        WriteExactToHandle(handle, downloadBuf.Span.Slice(0, blobTotalBytes), 0);
                    }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                    {
                        MarkLocalDiskDegraded();
                        handle?.Dispose();
                        handle = null;
                        CompleteLeader(fileId, ownTcs!, null);
                        return (true, false);
                    }
                }
                else
                {
                    if (!TryReserveDiskBudget(blobTotalBytes))
                    {
                        CompleteLeader(fileId, ownTcs!, null);
                        return (false, false);
                    }
                    hasDiskReservation = true;

                    try
                    {
                        OnBeforeLocalWriteForTests?.Invoke(fileId);
                        handle = OpenCacheFile(capturedGen, fileId, blobTotalBytes);
                    }
                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                    {
                        MarkLocalDiskDegraded();
                        handle?.Dispose();
                        handle = null;
                        CompleteLeader(fileId, ownTcs!, null);
                        return (false, false);
                    }

                    var reader = await openBlobPipeAsync(fileId, blobTotalBytes, cancellationToken).ConfigureAwait(false);
                    long writePos = 0;
                    try
                    {
                        while (true)
                        {
                            ReadResult res = await readPipeNextAsync(reader, cancellationToken).ConfigureAwait(false);
                            if (res.IsCanceled)
                            {
                                reader.AdvanceTo(res.Buffer.End);
                                if (cancellationToken.IsCancellationRequested)
                                {
                                    throw new OperationCanceledException(cancellationToken);
                                }
                                onStreamFailure?.Invoke();
                                throw new IOException($"Remote provider canceled whole-blob stream read for file {fileId} without cancellation being requested.");
                            }
                            var seq = res.Buffer;
                            foreach (var seg in seq)
                            {
                                if (!seg.IsEmpty)
                                {
                                    if (seg.Length > blobTotalBytes - writePos)
                                    {
                                        reader.AdvanceTo(seq.End);
                                        onStreamFailure?.Invoke();
                                        throw new InvalidDataException($"Remote blob {fileId} exceeded declared size {blobTotalBytes} bytes.");
                                    }
                                    try
                                    {
                                        WriteExactToHandle(handle, seg.Span, writePos);
                                    }
                                    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                                    {
                                        MarkLocalDiskDegraded();
                                        CompleteLeader(fileId, ownTcs!, null);
                                        return (false, false);
                                    }
                                    writePos += seg.Length;
                                }
                            }
                            reader.AdvanceTo(seq.End);
                            if (res.IsCompleted)
                            {
                                break;
                            }
                        }
                    }
                    finally
                    {
                        await completePipeQuietlyAsync(reader).ConfigureAwait(false);
                    }

                    if (writePos < blobTotalBytes)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        onStreamFailure?.Invoke();
                        throw new EndOfStreamException($"Remote blob {fileId} truncated at {writePos} bytes (expected {blobTotalBytes}).");
                    }
                }

                CacheEntry? installed = null;
                var entry = new CacheEntry(fileId, blobTotalBytes, handle!);

                lock (_lock)
                {
                    if (_inFlight.TryGetValue(fileId, out var cur) && ReferenceEquals(cur, ownTcs!.Task))
                    {
                        _inFlight.Remove(fileId);
                    }
                    if (_disposed || _generation != capturedGen || _entries.ContainsKey(fileId))
                    {
                        entry.Evicted = true;
                        entry.Handle = null;
                    }
                    else
                    {
                        // Convert the pre-acquired disk reservation into installed cache bytes atomically.
                        _reservedBytes -= blobTotalBytes;
                        hasDiskReservation = false;
                        entry.LruNode = _lru.AddFirst(entry);
                        entry.Pins = hasDownloadBuf ? 0 : 1;
                        _entries[fileId] = entry;
                        _currentBytes += blobTotalBytes;
                        installed = entry;
                        handle = null;
                    }
                }

                if (hasDownloadBuf)
                {
                    ownTcs!.TrySetResult(installed);
                    return (true, false);
                }

                if (installed != null)
                {
                    ownTcs!.TrySetResult(installed);
                    try
                    {
                        ReadExactFromEntry(installed, offset, destination.Span);
                        return (true, true);
                    }
                    catch (IOException)
                    {
                        MarkLocalDiskDegraded();
                        Invalidate(fileId);
                        return (false, true);
                    }
                    finally
                    {
                        Unpin(installed);
                    }
                }

                ownTcs!.TrySetResult(null);
                try
                {
                    ReadExactFromHandle(handle!, offset, destination.Span);
                    return (true, true);
                }
                catch (IOException)
                {
                    MarkLocalDiskDegraded();
                    return (false, true);
                }
            }
            catch
            {
                // Always resolve single-flight waiters with null so joiners retry under their own token without unobserved exceptions.
                CompleteLeader(fileId, ownTcs!, null);
                throw;
            }
            finally
            {
                if (hasDownloadBuf)
                {
                    downloadBuf.Dispose();
                }
                handle?.Dispose();
                if (hasDiskReservation)
                {
                    ReleaseDiskReservation(blobTotalBytes);
                }
            }
        }

        private bool TryReserveDiskBudget(int neededBytes)
        {
            const int MaxAttempts = 3;
            for (int attempt = 0; attempt < MaxAttempts; attempt++)
            {
                List<(SafeFileHandle Handle, int SizeBytes)>? toClose = null;
                lock (_lock)
                {
                    if (_disposed)
                    {
                        return false;
                    }
                    long used = _currentBytes + _reservedBytes + _pendingCloseBytes;
                    if (used + neededBytes <= _maxBytes)
                    {
                        _reservedBytes += neededBytes;
                        return true;
                    }
                    if (attempt == MaxAttempts - 1)
                    {
                        return false;
                    }

                    long deficit = (used + neededBytes) - _maxBytes;
                    long evictable = 0;
                    for (var scan = _lru.Last; scan != null && evictable < deficit; scan = scan.Previous)
                    {
                        if (scan.Value.Pins == 0)
                        {
                            evictable += scan.Value.SizeBytes;
                        }
                    }
                    if (evictable < deficit)
                    {
                        return false;
                    }

                    // Keep evicted entries charged in _pendingCloseBytes until their DeleteOnClose handles physically close.
                    EvictUnpinnedForBytes_Locked(deficit, ref toClose);
                }

                CloseHandlesAndReleasePendingBytes(toClose, invokeEvictHook: true);
            }
            return false;
        }

        private void ReleaseDiskReservation(int bytes)
        {
            lock (_lock)
            {
                _reservedBytes = Math.Max(0, _reservedBytes - bytes);
            }
        }

        private void MarkLocalDiskDegraded()
        {
            int backoff = DegradedBackoffMsForTests;
            if (backoff > 0)
            {
                Volatile.Write(ref _degradedUntilTickMs, Environment.TickCount64 + backoff);
            }
        }

        private void CompleteLeader(ulong fileId, TaskCompletionSource<CacheEntry?> ownTcs, CacheEntry? entry)
        {
            lock (_lock)
            {
                if (_inFlight.TryGetValue(fileId, out var cur) && ReferenceEquals(cur, ownTcs.Task))
                {
                    _inFlight.Remove(fileId);
                }
            }
            ownTcs.TrySetResult(entry);
        }

        private SafeFileHandle OpenCacheFile(long gen, ulong fileId, int preallocBytes)
        {
            Directory.CreateDirectory(_cacheDir);
            string filePath = Path.Combine(_cacheDir, $"rc_{gen}_{fileId:D20}_{Guid.NewGuid():N}.bin");
            try
            {
                return OpenCacheFileCore(filePath, preallocBytes);
            }
            catch (DirectoryNotFoundException)
            {
                Directory.CreateDirectory(_cacheDir);
                return OpenCacheFileCore(filePath, preallocBytes);
            }
        }

        private static SafeFileHandle OpenCacheFileCore(string filePath, int preallocBytes)
        {
            return File.OpenHandle(
                filePath,
                FileMode.CreateNew,
                FileAccess.ReadWrite,
                FileShare.Read | FileShare.Delete,
                FileOptions.RandomAccess | FileOptions.DeleteOnClose,
                preallocationSize: preallocBytes);
        }

        public void Invalidate(ulong fileId)
        {
            SafeFileHandle? toClose = null;
            int closedSize = 0;
            lock (_lock)
            {
                if (_entries.Remove(fileId, out var entry))
                {
                    if (entry.LruNode != null)
                    {
                        _lru.Remove(entry.LruNode);
                        entry.LruNode = null;
                    }
                    _currentBytes = Math.Max(0, _currentBytes - entry.SizeBytes);
                    _pendingCloseBytes += entry.SizeBytes;
                    entry.Evicted = true;
                    if (entry.Pins == 0)
                    {
                        toClose = entry.Handle;
                        entry.Handle = null;
                        closedSize = entry.SizeBytes;
                    }
                }
            }
            if (toClose != null)
            {
                try { toClose.Dispose(); } catch { }
                lock (_lock)
                {
                    _pendingCloseBytes = Math.Max(0, _pendingCloseBytes - closedSize);
                }
            }
            OnAfterInvalidateForTests?.Invoke(fileId);
        }

        public void Clear()
        {
            List<(SafeFileHandle Handle, int SizeBytes)>? toClose = null;
            lock (_lock)
            {
                _generation++;
                foreach (var entry in _entries.Values)
                {
                    entry.LruNode = null;
                    entry.Evicted = true;
                    _pendingCloseBytes += entry.SizeBytes;
                    if (entry.Pins == 0 && entry.Handle != null)
                    {
                        toClose ??= new List<(SafeFileHandle, int)>();
                        toClose.Add((entry.Handle, entry.SizeBytes));
                        entry.Handle = null;
                    }
                }
                _entries.Clear();
                _lru.Clear();
                _currentBytes = 0;
            }
            CloseHandlesAndReleasePendingBytes(toClose, invokeEvictHook: false);
        }

        public void Dispose()
        {
            List<(SafeFileHandle Handle, int SizeBytes)>? toClose = null;
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                _generation++;
                foreach (var entry in _entries.Values)
                {
                    entry.LruNode = null;
                    entry.Evicted = true;
                    _pendingCloseBytes += entry.SizeBytes;
                    if (entry.Pins == 0 && entry.Handle != null)
                    {
                        toClose ??= new List<(SafeFileHandle, int)>();
                        toClose.Add((entry.Handle, entry.SizeBytes));
                        entry.Handle = null;
                    }
                }
                _entries.Clear();
                _lru.Clear();
                _currentBytes = 0;
            }
            CloseHandlesAndReleasePendingBytes(toClose, invokeEvictHook: false);
            TryDeleteCacheDirectoryQuietly(_cacheDir);
        }

        internal static void TryDeleteCacheDirectoryQuietly(string cacheDir)
        {
            try
            {
                if (Directory.Exists(cacheDir))
                {
                    Directory.Delete(cacheDir, recursive: true);
                }
            }
            catch
            {
            }
        }

        private void EvictUnpinnedForBytes_Locked(long deficitBytes, ref List<(SafeFileHandle Handle, int SizeBytes)>? toClose)
        {
            long reclaimed = 0;
            var node = _lru.Last;
            while (node != null && reclaimed < deficitBytes)
            {
                var prev = node.Previous;
                var entry = node.Value;
                if (entry.Pins == 0)
                {
                    _lru.Remove(node);
                    entry.LruNode = null;
                    _entries.Remove(entry.FileId);
                    _currentBytes = Math.Max(0, _currentBytes - entry.SizeBytes);
                    _pendingCloseBytes += entry.SizeBytes;
                    entry.Evicted = true;
                    reclaimed += entry.SizeBytes;
                    if (entry.Handle != null)
                    {
                        toClose ??= new List<(SafeFileHandle, int)>();
                        toClose.Add((entry.Handle, entry.SizeBytes));
                        entry.Handle = null;
                    }
                }
                node = prev;
            }
        }

        private void Unpin(CacheEntry entry)
        {
            SafeFileHandle? toClose = null;
            int retiredBytesToRelease = 0;
            lock (_lock)
            {
                entry.Pins--;
                if (entry.Pins == 0 && entry.Evicted && entry.Handle != null)
                {
                    toClose = entry.Handle;
                    entry.Handle = null;
                    retiredBytesToRelease = entry.SizeBytes;
                }
            }
            if (toClose != null)
            {
                try { toClose.Dispose(); } catch { }
            }
            if (retiredBytesToRelease > 0)
            {
                lock (_lock)
                {
                    _pendingCloseBytes = Math.Max(0, _pendingCloseBytes - retiredBytesToRelease);
                }
            }
        }

        private void CloseHandlesAndReleasePendingBytes(List<(SafeFileHandle Handle, int SizeBytes)>? handles, bool invokeEvictHook)
        {
            if (handles == null || handles.Count == 0)
            {
                return;
            }
            if (invokeEvictHook)
            {
                OnBeforeCloseEvictedHandlesForTests?.Invoke();
            }
            long closedBytes = 0;
            for (int i = 0; i < handles.Count; i++)
            {
                try
                {
                    handles[i].Handle.Dispose();
                }
                catch
                {
                }
                closedBytes += handles[i].SizeBytes;
            }
            if (closedBytes > 0)
            {
                lock (_lock)
                {
                    _pendingCloseBytes = Math.Max(0, _pendingCloseBytes - closedBytes);
                }
            }
        }

        private static void ReadExactFromEntry(CacheEntry entry, long offset, Span<byte> destination)
        {
            var handle = entry.Handle ?? throw new ObjectDisposedException(nameof(SpillRemoteReadCache));
            ReadExactFromHandle(handle, offset, destination);
        }

        private static void ReadExactFromHandle(SafeFileHandle handle, long offset, Span<byte> destination)
        {
            int total = 0;
            while (total < destination.Length)
            {
                int read = RandomAccess.Read(handle, destination.Slice(total), offset + total);
                if (read == 0)
                {
                    throw new EndOfStreamException($"Unexpected EOF reading cached remote blob at offset {offset + total}.");
                }
                total += read;
            }
        }

        private static void WriteExactToHandle(SafeFileHandle handle, ReadOnlySpan<byte> data, long offset)
        {
            RandomAccess.Write(handle, data, offset);
        }
    }
}
