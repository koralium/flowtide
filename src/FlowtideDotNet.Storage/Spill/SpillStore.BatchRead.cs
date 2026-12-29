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
using System.Buffers;
using System.Runtime.ExceptionServices;

namespace FlowtideDotNet.Storage.Spill
{
    internal sealed partial class SpillStore
    {
        private const int MaxBatchInFlightDiskReads = 32;
        private const int MaxNonOverlappedBatchWorkers = 8;
        private const int MaxConcurrentRemoteReads = 8;
        private const int RemoteCoalesceMaxGapBytes = 64 * 1024;
        private const int RemoteCoalesceMaxSpanBytes = 1024 * 1024;

        private long _commitPrefetchReservedBytes;

        private long CommitPrefetchByteLimit => _scratchPool.BudgetBytes > 0
            ? Math.Min(8L * 1024 * 1024, _scratchPool.BudgetBytes / 4L)
            : 4L * 1024 * 1024;

        private long GetAvailableCommitPrefetchBytes()
        {
            long byLimit = Math.Max(0L, CommitPrefetchByteLimit - Volatile.Read(ref _commitPrefetchReservedBytes));
            if (_scratchPool.BudgetBytes > 0)
            {
                // Keep at least half of ScratchBytes free for declinable eviction writes.
                long scratchHeadroom = Math.Max(0L, (_scratchPool.BudgetBytes / 2L) - _scratchPool.InUseBytes);
                return Math.Min(byLimit, scratchHeadroom);
            }
            return byLimit;
        }

        private bool TryReserveCommitPrefetchBytes(long bytes)
        {
            if (bytes <= 0)
            {
                return true;
            }
            long limit = CommitPrefetchByteLimit;
            while (true)
            {
                long cur = Volatile.Read(ref _commitPrefetchReservedBytes);
                if (cur + bytes > limit)
                {
                    return false;
                }
                if (Interlocked.CompareExchange(ref _commitPrefetchReservedBytes, cur + bytes, cur) == cur)
                {
                    return true;
                }
            }
        }

        private void ReleaseCommitPrefetchBytes(long bytes)
        {
            if (bytes > 0)
            {
                Interlocked.Add(ref _commitPrefetchReservedBytes, -bytes);
            }
        }

        internal Action<int>? OnBeforeBatchDiskSubmitForTests { get; set; }
        internal Action? OnBeforeDetachedBatchDrainWaitForTests { get; set; }

        private void RegisterDetachedBatchDrain()
        {
            lock (_detachedDrainLock)
            {
                _activeDetachedBatchDrains++;
            }
        }

        private void UnregisterDetachedBatchDrain()
        {
            lock (_detachedDrainLock)
            {
                _activeDetachedBatchDrains--;
                if (_activeDetachedBatchDrains == 0)
                {
                    Monitor.PulseAll(_detachedDrainLock);
                }
            }
        }

        private void WaitForDetachedBatchDrains()
        {
            lock (_detachedDrainLock)
            {
                while (_activeDetachedBatchDrains > 0)
                {
                    OnBeforeDetachedBatchDrainWaitForTests?.Invoke();
                    Monitor.Wait(_detachedDrainLock);
                }
            }
        }

        private static bool IsTerminalStorageException(Exception ex)
            => ex is IOException or InvalidDataException or UnauthorizedAccessException;

        private static void ValidateUniqueKeysForRemoveAfterRead(ReadOnlySpan<long> keys)
        {
            int n = keys.Length;
            if (n <= 1)
            {
                return;
            }
            if (n <= 16)
            {
                for (int i = 0; i < n; i++)
                {
                    long k = keys[i];
                    for (int j = i + 1; j < n; j++)
                    {
                        if (keys[j] == k)
                        {
                            throw new ArgumentException("Duplicate keys are not allowed when removeAfterRead is true.", nameof(keys));
                        }
                    }
                }
                return;
            }

            var sorted = ArrayPool<long>.Shared.Rent(n);
            try
            {
                keys.CopyTo(sorted);
                Array.Sort(sorted, 0, n);
                for (int i = 1; i < n; i++)
                {
                    if (sorted[i] == sorted[i - 1])
                    {
                        throw new ArgumentException("Duplicate keys are not allowed when removeAfterRead is true.", nameof(keys));
                    }
                }
            }
            finally
            {
                ArrayPool<long>.Shared.Return(sorted);
            }
        }

        private sealed class PendingPackedDiskReadOffsetComparer : IComparer<PendingPackedDiskRead>
        {
            public static readonly PendingPackedDiskReadOffsetComparer Instance = new();

            public int Compare(PendingPackedDiskRead x, PendingPackedDiskRead y)
                => x.ReadStart.CompareTo(y.ReadStart);
        }

        private struct PendingPackedDiskRead
        {
            public int Slot;
            public long Key;
            public SpillTableEntry Entry;
            public uint TileGen;
            public long ReadStart;
            public int ReadLen;
            public int HeadSkip;
            public SpillPooledBuffer Buffer;
            public bool HasBuffer;
            public bool Pinned;
            public Task? IoTask;
            public Exception? WorkerError;
        }

        private struct PendingChunkRead
        {
            public int Slot;
            public long Key;
            public SpillTableEntry Entry;
            public SpillChunk Chunk;
            public uint ChunkGen;
            public bool Pinned;
        }

        private sealed class PendingRemoteReadComparer : IComparer<PendingRemoteRead>
        {
            public static readonly PendingRemoteReadComparer Instance = new();

            public int Compare(PendingRemoteRead x, PendingRemoteRead y)
            {
                int cmp = x.Entry.Location.CompareTo(y.Entry.Location);
                if (cmp != 0) return cmp;
                cmp = x.Entry.ChunkGeneration.CompareTo(y.Entry.ChunkGeneration);
                if (cmp != 0) return cmp;
                cmp = x.Entry.Offset.CompareTo(y.Entry.Offset);
                return cmp != 0 ? cmp : x.Entry.Length.CompareTo(y.Entry.Length);
            }
        }

        private struct PendingRemoteRead
        {
            public int Slot;
            public long Key;
            public SpillTableEntry Entry;
            public ulong FileId;
            public int BlobTotalBytes;
            public int PinState;
        }

        private struct RemoteReadGroup
        {
            public int StartIndex;
            public int EndIndex;
            public ulong FileId;
            public int BlobTotalBytes;
            public long RangeStart;
            public int RangeLength;
            public bool IsWholeBlobFallback;
            public int[]? ItemBufferOffsets;
            public SpillRemoteTier.WholeBlobTargetRange[]? FallbackTargets;
            public int FallbackTargetCount;
            public SpillPooledBuffer Buffer;
            public bool HasBuffer;
            public Task? IoTask;
        }

        private async ValueTask CompleteBatchFallbackRemoteAsync<T, TEpochGuard>(
            SpillTreeHandle handle,
            long key,
            IStateSerializer<T> serializer,
            T?[] results,
            int slot,
            bool removeAfterRead,
            bool allowMissing,
            TEpochGuard epochGuard,
            CancellationToken cancellationToken)
            where T : ICacheObject
            where TEpochGuard : struct, ISpillReadEpochGuard
        {
            if (allowMissing)
            {
                var (found, remoteVal) = await TryReadRemoteAsync<T, TEpochGuard>(handle, key, serializer, removeAfterRead, epochGuard, cancellationToken).ConfigureAwait(false);
                if (found)
                {
                    results[slot] = remoteVal;
                }
            }
            else
            {
                results[slot] = await ReadRemoteAsync<T, TEpochGuard>(handle, key, serializer, removeAfterRead, epochGuard, cancellationToken).ConfigureAwait(false);
            }
        }

        private sealed class EmptyBatchReadHandle : ISpillBatchReadHandle
        {
            private int _disposed;

            public ValueTask CompleteAsync<T>(IStateSerializer<T> serializer, T?[] results, bool allowMissing = false) where T : ICacheObject
            {
                if (Interlocked.Exchange(ref _disposed, 1) != 0)
                {
                    throw new ObjectDisposedException(nameof(SpillBatchReadOperation));
                }
                ArgumentNullException.ThrowIfNull(serializer);
                ArgumentNullException.ThrowIfNull(results);
                return ValueTask.CompletedTask;
            }

            public ValueTask DisposeAsync()
            {
                Interlocked.Exchange(ref _disposed, 1);
                return ValueTask.CompletedTask;
            }
        }

        private sealed class SpillBatchReadOperation : ISpillBatchReadHandle
        {
            private const int StateOpen = 0;
            private const int StateCompleting = 1;
            private const int StateCleaning = 2;
            private const int StateDisposed = 3;

            private readonly SpillStore _store;
            private readonly SpillTreeHandle _handle;
            private readonly int _handleId;
            private readonly int _handleIncarnation;
            private readonly IRawFileTransport _transport;
            private readonly long _readEpoch;
            private readonly int _keyCount;
            private readonly bool _removeAfterRead;
            private readonly bool _useOverlapped;
            private readonly CancellationToken _cancellationToken;
            private long[]? _keys;
            private PendingPackedDiskRead[]? _diskReads;
            private PendingChunkRead[]? _chunkReads;
            private int[]? _fallbackSlots;
            private int _diskCount;
            private int _nextDiskToSubmit;
            private int _chunkCount;
            private int _fallbackCount;
            private int _workerNextIdx;
            private int _workerCancel;
            private Task[]? _workerTasks;
            private int _windowStart;
            private int _windowEnd;
            private int _state;
            private TaskCompletionSource? _cleanupTcs;

            public SpillBatchReadOperation(
                SpillStore store,
                SpillTreeHandle handle,
                int handleIncarnation,
                IRawFileTransport transport,
                long readEpoch,
                int keyCount,
                long[] keys,
                PendingPackedDiskRead[] diskReads,
                int diskCount,
                PendingChunkRead[] chunkReads,
                int chunkCount,
                int[] fallbackSlots,
                int fallbackCount,
                bool removeAfterRead,
                CancellationToken cancellationToken)
            {
                _store = store;
                _handle = handle;
                _handleId = handle.HandleId;
                _handleIncarnation = handleIncarnation;
                _transport = transport;
                _readEpoch = readEpoch;
                _keyCount = keyCount;
                _keys = keys;
                _diskReads = diskReads;
                _diskCount = diskCount;
                _chunkReads = chunkReads;
                _chunkCount = chunkCount;
                _fallbackSlots = fallbackSlots;
                _fallbackCount = fallbackCount;
                _removeAfterRead = removeAfterRead;
                _useOverlapped = transport.SupportsOverlappedAsyncReads;
                _cancellationToken = cancellationToken;
            }

            private void ThrowIfStaleOrFaulted()
            {
                _store.ThrowIfDisposedOrFaulted();
                if (_handle.IsDisposed)
                {
                    throw new ObjectDisposedException(nameof(SpillTreeHandle));
                }
                if (Volatile.Read(ref _store._recoveryEpoch) != _readEpoch ||
                    _handle.CurrentIncarnation != _handleIncarnation)
                {
                    throw new InvalidOperationException("Spill store recovered or tree was reset during batch read.");
                }
            }

            private void ReportTerminalStorageFaultIfAny(Exception? ex)
            {
                if (ex == null)
                {
                    return;
                }
                if (ex is AggregateException agg)
                {
                    foreach (var inner in agg.Flatten().InnerExceptions)
                    {
                        if (IsTerminalStorageException(inner))
                        {
                            _store.TriggerTerminalFailure(inner, _readEpoch);
                            return;
                        }
                    }
                    return;
                }
                if (IsTerminalStorageException(ex))
                {
                    _store.TriggerTerminalFailure(ex, _readEpoch);
                }
            }

            public void SubmitInitialWindow()
            {
                ThrowIfStaleOrFaulted();
                if (_diskCount == 0)
                {
                    return;
                }

                int initialSubmit = Math.Min(_diskCount, MaxBatchInFlightDiskReads);
                if (_useOverlapped)
                {
                    for (int i = 0; i < initialSubmit; i++)
                    {
                        RentDiskReadBuffer(_diskReads!, i);
                    }
                    for (int i = 0; i < initialSubmit; i++)
                    {
                        SubmitOverlappedDiskRead(_diskReads!, i);
                        _nextDiskToSubmit = i + 1;
                    }
                }
                else
                {
                    LaunchNonOverlappedWindow(0, initialSubmit);
                }
            }

            private void RentDiskReadBuffer(PendingPackedDiskRead[] diskReads, int idx)
            {
                int readLen = diskReads[idx].ReadLen;
                if (!_store._scratchPool.TryRent(readLen, allowOutOfBudget: true, out var readBuf))
                {
                    throw new InvalidOperationException($"Unable to allocate read buffer of {readLen} bytes.");
                }
                diskReads[idx].Buffer = readBuf;
                diskReads[idx].HasBuffer = true;
            }

            private void SubmitOverlappedDiskRead(PendingPackedDiskRead[] diskReads, int idx)
            {
                _store.OnBeforeBatchDiskSubmitForTests?.Invoke(idx);
                int readLen = diskReads[idx].ReadLen;
                var vt = RawTransferHelper.ReadExactAsync(_transport, diskReads[idx].ReadStart, diskReads[idx].Buffer.Memory.Slice(0, readLen), _cancellationToken);
                if (!vt.IsCompletedSuccessfully)
                {
                    diskReads[idx].IoTask = vt.AsTask();
                }
            }

            private void SubmitNextSlidingDiskRead(PendingPackedDiskRead[] diskReads, int idx)
            {
                _cancellationToken.ThrowIfCancellationRequested();
                ThrowIfStaleOrFaulted();
                RentDiskReadBuffer(diskReads, idx);
                SubmitOverlappedDiskRead(diskReads, idx);
            }

            private void LaunchNonOverlappedWindow(int start, int end)
            {
                _cancellationToken.ThrowIfCancellationRequested();
                ThrowIfStaleOrFaulted();

                var diskReads = _diskReads!;
                for (int i = start; i < end; i++)
                {
                    RentDiskReadBuffer(diskReads, i);
                }

                _windowStart = start;
                _windowEnd = end;
                Volatile.Write(ref _workerNextIdx, start);
                Volatile.Write(ref _workerCancel, 0);

                int workerCount = Math.Min(MaxNonOverlappedBatchWorkers, end - start);
                var tasks = new Task[workerCount];
                _workerTasks = tasks;
                for (int w = 0; w < workerCount; w++)
                {
                    tasks[w] = Task.Run(() => RunNonOverlappedWorker(end));
                }
            }

            private void RunNonOverlappedWorker(int end)
            {
                var diskReads = _diskReads!;
                while (true)
                {
                    int idx = Interlocked.Increment(ref _workerNextIdx) - 1;
                    if (idx >= end)
                    {
                        return;
                    }
                    if (_cancellationToken.IsCancellationRequested)
                    {
                        diskReads[idx].WorkerError = new OperationCanceledException(_cancellationToken);
                        Volatile.Write(ref _workerCancel, 1);
                        return;
                    }
                    if (Volatile.Read(ref _workerCancel) != 0)
                    {
                        return;
                    }
                    try
                    {
                        ref var d = ref diskReads[idx];
                        RawTransferHelper.ReadExact(_transport, d.ReadStart, d.Buffer.Span.Slice(0, d.ReadLen));
                    }
                    catch (Exception ex)
                    {
                        diskReads[idx].WorkerError = ex;
                        Volatile.Write(ref _workerCancel, 1);
                        return;
                    }
                }
            }

            private void DeserializeAndRemoveDiskRead<T>(
                PendingPackedDiskRead[] diskReads,
                int idx,
                IStateSerializer<T> serializer,
                T?[] results) where T : ICacheObject
            {
                var d = diskReads[idx];
                if (d.Pinned)
                {
                    diskReads[idx].Pinned = false;
                    _store._tileAllocator.UnpinTile(d.Entry.Location, d.TileGen);
                }

                int payloadLen = (int)d.Entry.Length;
                var hdr = SpillRecordHeader.ReadFrom(d.Buffer.Span.Slice(d.HeadSkip, SpillLayout.RecordHeaderSize));
                if (hdr.HandleId != _handleId || hdr.PageId != d.Key || hdr.SpillVersion != d.Entry.SpillVersion || hdr.PayloadLength != payloadLen)
                {
                    var corruptEx = new InvalidDataException(
                        $"Corrupt Packed spill record header at tile {d.Entry.Location}+{d.Entry.Offset}: expected (h={_handleId}, k={d.Key}, v={d.Entry.SpillVersion}, len={payloadLen}), got (h={hdr.HandleId}, k={hdr.PageId}, v={hdr.SpillVersion}, len={hdr.PayloadLength}).");
                    _store.TriggerTerminalFailure(corruptEx, _readEpoch);
                    throw corruptEx;
                }

                int payloadOffset = d.HeadSkip + SpillLayout.RecordHeaderSize;
                try
                {
                    if (payloadLen == 0)
                    {
                        results[d.Slot] = serializer.Deserialize(ReadOnlySequence<byte>.Empty, 0);
                    }
                    else
                    {
                        results[d.Slot] = serializer.Deserialize(new ReadOnlySequence<byte>(d.Buffer.Memory.Slice(payloadOffset, payloadLen)), payloadLen);
                    }
                }
                finally
                {
                    diskReads[idx].HasBuffer = false;
                    var buf = d.Buffer;
                    diskReads[idx].Buffer = default;
                    buf.Dispose();
                    if (_removeAfterRead)
                    {
                        _store.RemoveEntryIfVersionMatches(_handle, d.Key, d.Entry.SpillVersion, new BatchReadEpochGuard(_readEpoch, _handleIncarnation));
                    }
                }
            }

            public ValueTask CompleteAsync<T>(IStateSerializer<T> serializer, T?[] results, bool allowMissing = false) where T : ICacheObject
                => CompleteCoreAsync(serializer, results, allowMissing, clearResults: true);

            internal async ValueTask CompleteCoreAsync<T>(IStateSerializer<T> serializer, T?[] results, bool allowMissing, bool clearResults) where T : ICacheObject
            {
                if (Interlocked.CompareExchange(ref _state, StateCompleting, StateOpen) != StateOpen)
                {
                    throw new ObjectDisposedException(nameof(SpillBatchReadOperation));
                }

                bool resultsCleared = false;
                try
                {
                    ArgumentNullException.ThrowIfNull(serializer);
                    ArgumentNullException.ThrowIfNull(results);
                    if (results.Length < _keyCount)
                    {
                        throw new ArgumentException("Results array is smaller than keys length.", nameof(results));
                    }

                    if (clearResults)
                    {
                        Array.Clear(results, 0, _keyCount);
                        resultsCleared = true;
                    }

                    ThrowIfStaleOrFaulted();
                    _cancellationToken.ThrowIfCancellationRequested();

                    var chunkReads = _chunkReads!;
                    var diskReads = _diskReads!;
                    var fallbackSlots = _fallbackSlots!;
                    var keys = _keys!;

                    // Phase B2: Zero-copy chunk hits.
                    for (int i = 0; i < _chunkCount; i++)
                    {
                        ThrowIfStaleOrFaulted();
                        _cancellationToken.ThrowIfCancellationRequested();
                        var c = chunkReads[i];
                        bool headerVerified = false;
                        try
                        {
                            try
                            {
                                ValidateChunkHeader(c.Chunk, _handleId, c.Key, in c.Entry);
                                headerVerified = true;
                            }
                            catch (InvalidDataException ex)
                            {
                                _store.TriggerTerminalFailure(ex, _readEpoch);
                                throw;
                            }

                            int payloadLen = (int)c.Entry.Length;
                            if (payloadLen == 0)
                            {
                                results[c.Slot] = serializer.Deserialize(ReadOnlySequence<byte>.Empty, 0);
                            }
                            else
                            {
                                int srcOffset = (int)c.Entry.Offset + SpillLayout.RecordHeaderSize;
                                var payloadMem = c.Chunk.Buffer.Memory.Slice(srcOffset, payloadLen);
                                results[c.Slot] = serializer.Deserialize(new ReadOnlySequence<byte>(payloadMem), payloadLen);
                            }
                        }
                        finally
                        {
                            chunkReads[i].Pinned = false;
                            _store.UnpinChunk(c.Chunk, c.ChunkGen);
                            if (_removeAfterRead && headerVerified)
                            {
                                _store.RemoveEntryIfVersionMatches(_handle, c.Key, c.Entry.SpillVersion, new BatchReadEpochGuard(_readEpoch, _handleIncarnation));
                            }
                        }
                    }

                    // Phase B3: Disk reads.
                    if (_diskCount > 0)
                    {
                        if (_useOverlapped)
                        {
                            if (_nextDiskToSubmit >= _diskCount)
                            {
                                for (int pass = 0; pass < 2; pass++)
                                {
                                    for (int i = 0; i < _diskCount; i++)
                                    {
                                        if (!diskReads[i].HasBuffer)
                                        {
                                            continue;
                                        }
                                        if (pass == 0 && diskReads[i].IoTask != null)
                                        {
                                            continue;
                                        }
                                        ThrowIfStaleOrFaulted();
                                        _cancellationToken.ThrowIfCancellationRequested();
                                        if (diskReads[i].IoTask != null)
                                        {
                                            var ioTask = diskReads[i].IoTask!;
                                            diskReads[i].IoTask = null;
                                            try
                                            {
                                                await ioTask.ConfigureAwait(false);
                                            }
                                            catch (Exception ex) when (IsTerminalStorageException(ex))
                                            {
                                                _store.TriggerTerminalFailure(ex, _readEpoch);
                                                throw;
                                            }
                                            ThrowIfStaleOrFaulted();
                                            _cancellationToken.ThrowIfCancellationRequested();
                                        }

                                        DeserializeAndRemoveDiskRead(diskReads, i, serializer, results);
                                    }
                                }
                            }
                            else
                            {
                                for (int i = 0; i < _diskCount; i++)
                                {
                                    ThrowIfStaleOrFaulted();
                                    _cancellationToken.ThrowIfCancellationRequested();
                                    if (diskReads[i].IoTask != null)
                                    {
                                        var ioTask = diskReads[i].IoTask!;
                                        diskReads[i].IoTask = null;
                                        try
                                        {
                                            await ioTask.ConfigureAwait(false);
                                        }
                                        catch (Exception ex) when (IsTerminalStorageException(ex))
                                        {
                                            _store.TriggerTerminalFailure(ex, _readEpoch);
                                            throw;
                                        }
                                        ThrowIfStaleOrFaulted();
                                        _cancellationToken.ThrowIfCancellationRequested();
                                    }

                                    DeserializeAndRemoveDiskRead(diskReads, i, serializer, results);

                                    if (_nextDiskToSubmit < _diskCount)
                                    {
                                        int nextIdx = _nextDiskToSubmit++;
                                        SubmitNextSlidingDiskRead(diskReads, nextIdx);
                                    }
                                }
                            }
                        }
                        else
                        {
                            while (true)
                            {
                                var tasks = _workerTasks;
                                _workerTasks = null;
                                if (tasks != null)
                                {
                                    await Task.WhenAll(tasks).ConfigureAwait(false);
                                }

                                int start = _windowStart;
                                int end = _windowEnd;
                                Exception? firstError = null;
                                Exception? firstTerminalError = null;
                                for (int i = start; i < end; i++)
                                {
                                    var err = diskReads[i].WorkerError;
                                    if (err != null)
                                    {
                                        diskReads[i].WorkerError = null;
                                        firstError ??= err;
                                        if (firstTerminalError == null && IsTerminalStorageException(err))
                                        {
                                            firstTerminalError = err;
                                        }
                                    }
                                }
                                if (firstTerminalError != null)
                                {
                                    _store.TriggerTerminalFailure(firstTerminalError, _readEpoch);
                                    ExceptionDispatchInfo.Capture(firstTerminalError).Throw();
                                }
                                if (firstError != null)
                                {
                                    ExceptionDispatchInfo.Capture(firstError).Throw();
                                }

                                for (int i = start; i < end; i++)
                                {
                                    ThrowIfStaleOrFaulted();
                                    _cancellationToken.ThrowIfCancellationRequested();
                                    DeserializeAndRemoveDiskRead(diskReads, i, serializer, results);
                                }

                                if (end >= _diskCount)
                                {
                                    break;
                                }
                                int nextEnd = Math.Min(_diskCount, end + MaxBatchInFlightDiskReads);
                                LaunchNonOverlappedWindow(end, nextEnd);
                            }
                        }
                    }

                    // Phase B4: Fallback for Run, Scatter, pin-retry, or newly-remote entries.
                    for (int i = 0; i < _fallbackCount; i++)
                    {
                        ThrowIfStaleOrFaulted();
                        _cancellationToken.ThrowIfCancellationRequested();
                        int slot = fallbackSlots[i];
                        var outcome = _store.TryReadAndDeserialize<T, BatchReadEpochGuard>(_handle, keys[slot], serializer, _removeAfterRead, out var val, new BatchReadEpochGuard(_readEpoch, _handleIncarnation));
                        if (outcome == ReadAttemptOutcome.Completed)
                        {
                            results[slot] = val;
                            ThrowIfStaleOrFaulted();
                        }
                        else if (outcome == ReadAttemptOutcome.RemotePending)
                        {
                            await CompleteFallbackFromIndexAsync(i, serializer, results, allowMissing).ConfigureAwait(false);
                            break;
                        }
                        else if (!allowMissing)
                        {
                            throw new InvalidOperationException($"Spill entry not found for key '{keys[slot]}' (handle={_handleId}).");
                        }
                    }
                }
                catch
                {
                    if (resultsCleared)
                    {
                        for (int i = 0; i < _keyCount; i++)
                        {
                            var val = results[i];
                            if (val != null)
                            {
                                results[i] = default;
                                val.Return();
                            }
                        }
                    }
                    throw;
                }
                finally
                {
                    Volatile.Write(ref _workerCancel, 1);
                    Volatile.Write(ref _state, StateCleaning);
                    try
                    {
                        await DrainInFlightAndDisposeCoreAsync().ConfigureAwait(false);
                    }
                    finally
                    {
                        MarkDisposed();
                    }
                }
            }

            public bool AbandonOnStartFailure()
            {
                if (!BeginAbandonForCaller())
                {
                    return false;
                }
                _ = DrainInFlightAndCleanupDetachedAsync();
                return true;
            }

            internal bool BeginAbandonForCaller()
            {
                if (Interlocked.CompareExchange(ref _state, StateCleaning, StateOpen) != StateOpen)
                {
                    return false;
                }
                Volatile.Write(ref _workerCancel, 1);

                ReleaseChunksSync();
                bool hasIncompleteIo = ReleaseCompletedDiskSlotsAndCheckInFlight();
                if (!hasIncompleteIo)
                {
                    ReturnPooledArraysSync();
                    MarkDisposed();
                    return false;
                }
                return true;
            }

            internal async ValueTask DrainAbandonedFromWrapperAsync()
            {
                try
                {
                    await DrainInFlightAndDisposeCoreAsync().ConfigureAwait(false);
                }
                finally
                {
                    MarkDisposed();
                }
            }

            private void ReleaseChunksSync()
            {
                var chunkReads = _chunkReads;
                if (chunkReads == null)
                {
                    return;
                }
                for (int i = 0; i < _chunkCount; i++)
                {
                    if (chunkReads[i].Pinned)
                    {
                        chunkReads[i].Pinned = false;
                        _store.UnpinChunk(chunkReads[i].Chunk, chunkReads[i].ChunkGen);
                    }
                }
                Array.Clear(chunkReads, 0, _chunkCount);
                ArrayPool<PendingChunkRead>.Shared.Return(chunkReads);
                _chunkReads = null;
                _chunkCount = 0;
            }

            private bool ReleaseCompletedDiskSlotsAndCheckInFlight()
            {
                bool hasIncomplete = false;
                var workerTasks = _workerTasks;
                if (workerTasks != null)
                {
                    for (int w = 0; w < workerTasks.Length; w++)
                    {
                        if (workerTasks[w] != null && !workerTasks[w].IsCompleted)
                        {
                            hasIncomplete = true;
                            break;
                        }
                    }
                    if (!hasIncomplete)
                    {
                        for (int w = 0; w < workerTasks.Length; w++)
                        {
                            if (workerTasks[w] != null && workerTasks[w].IsFaulted)
                            {
                                ReportTerminalStorageFaultIfAny(workerTasks[w].Exception);
                            }
                        }
                        _workerTasks = null;
                    }
                }

                var diskReads = _diskReads;
                if (diskReads != null && !hasIncomplete)
                {
                    for (int i = 0; i < _diskCount; i++)
                    {
                        var workerErr = diskReads[i].WorkerError;
                        if (workerErr != null)
                        {
                            diskReads[i].WorkerError = null;
                            ReportTerminalStorageFaultIfAny(workerErr);
                        }
                        var ioTask = diskReads[i].IoTask;
                        if (ioTask != null && !ioTask.IsCompleted)
                        {
                            hasIncomplete = true;
                            continue;
                        }
                        if (ioTask != null)
                        {
                            if (ioTask.IsFaulted)
                            {
                                ReportTerminalStorageFaultIfAny(ioTask.Exception);
                            }
                            diskReads[i].IoTask = null;
                        }
                        if (diskReads[i].HasBuffer)
                        {
                            diskReads[i].HasBuffer = false;
                            var buf = diskReads[i].Buffer;
                            diskReads[i].Buffer = default;
                            buf.Dispose();
                        }
                        if (diskReads[i].Pinned)
                        {
                            diskReads[i].Pinned = false;
                            _store._tileAllocator.UnpinTile(diskReads[i].Entry.Location, diskReads[i].TileGen);
                        }
                    }
                }
                return hasIncomplete;
            }

            private void ReturnPooledArraysSync()
            {
                if (_diskReads != null)
                {
                    Array.Clear(_diskReads, 0, _diskCount);
                    ArrayPool<PendingPackedDiskRead>.Shared.Return(_diskReads);
                    _diskReads = null;
                }
                if (_fallbackSlots != null)
                {
                    ArrayPool<int>.Shared.Return(_fallbackSlots);
                    _fallbackSlots = null;
                }
                if (_keys != null)
                {
                    ArrayPool<long>.Shared.Return(_keys);
                    _keys = null;
                }
            }

            private async Task DrainInFlightAndCleanupDetachedAsync()
            {
                try
                {
                    await DrainInFlightAndDisposeCoreAsync().ConfigureAwait(false);
                }
                catch
                {
                    // Detached start-failure cleanup suppresses secondary exceptions.
                }
                finally
                {
                    MarkDisposed();
                    _store.UnregisterDetachedBatchDrain();
                }
            }

            private async ValueTask CompleteFallbackFromIndexAsync<T>(int startIndex, IStateSerializer<T> serializer, T?[] results, bool allowMissing) where T : ICacheObject
            {
                var fallbackSlots = _fallbackSlots!;
                var keys = _keys!;
                var epochGuard = new BatchReadEpochGuard(_readEpoch, _handleIncarnation);
                for (int i = startIndex; i < _fallbackCount; i++)
                {
                    ThrowIfStaleOrFaulted();
                    _cancellationToken.ThrowIfCancellationRequested();
                    int slot = fallbackSlots[i];
                    T? val = default;
                    var outcome = i == startIndex
                        ? ReadAttemptOutcome.RemotePending
                        : _store.TryReadAndDeserialize<T, BatchReadEpochGuard>(_handle, keys[slot], serializer, _removeAfterRead, out val, epochGuard);
                    if (outcome == ReadAttemptOutcome.Completed)
                    {
                        results[slot] = val;
                        ThrowIfStaleOrFaulted();
                    }
                    else if (outcome == ReadAttemptOutcome.RemotePending)
                    {
                        await _store.CompleteBatchFallbackRemoteAsync<T, BatchReadEpochGuard>(_handle, keys[slot], serializer, results, slot, _removeAfterRead, allowMissing, epochGuard, _cancellationToken).ConfigureAwait(false);
                        ThrowIfStaleOrFaulted();
                    }
                    else if (!allowMissing)
                    {
                        throw new InvalidOperationException($"Spill entry not found for key '{keys[slot]}' (handle={_handleId}).");
                    }
                }
            }

            public ValueTask DisposeAsync()
            {
                int prev = Interlocked.CompareExchange(ref _state, StateCleaning, StateOpen);
                if (prev == StateOpen)
                {
                    Volatile.Write(ref _workerCancel, 1);
                    if (_workerTasks == null && _diskCount == 0)
                    {
                        try
                        {
                            ReleaseChunksSync();
                            ReturnPooledArraysSync();
                        }
                        finally
                        {
                            MarkDisposed();
                        }
                        return ValueTask.CompletedTask;
                    }
                    return DisposeOwnedAsync();
                }
                if (prev == StateDisposed)
                {
                    return ValueTask.CompletedTask;
                }
                return WaitForCleanupAsync();
            }

            private async ValueTask DisposeOwnedAsync()
            {
                try
                {
                    await DrainInFlightAndDisposeCoreAsync().ConfigureAwait(false);
                }
                finally
                {
                    MarkDisposed();
                }
            }

            private ValueTask WaitForCleanupAsync()
            {
                var tcs = Volatile.Read(ref _cleanupTcs);
                if (tcs == null)
                {
                    var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    tcs = Interlocked.CompareExchange(ref _cleanupTcs, created, null) ?? created;
                }
                if (Volatile.Read(ref _state) == StateDisposed)
                {
                    tcs.TrySetResult();
                    return ValueTask.CompletedTask;
                }
                return new ValueTask(tcs.Task);
            }

            private void MarkDisposed()
            {
                Interlocked.Exchange(ref _state, StateDisposed);
                Volatile.Read(ref _cleanupTcs)?.TrySetResult();
            }

            private async ValueTask DrainInFlightAndDisposeCoreAsync()
            {
                var workerTasks = _workerTasks;
                _workerTasks = null;
                if (workerTasks != null)
                {
                    for (int w = 0; w < workerTasks.Length; w++)
                    {
                        if (workerTasks[w] != null)
                        {
                            try
                            {
                                await workerTasks[w].ConfigureAwait(false);
                            }
                            catch (Exception ex)
                            {
                                ReportTerminalStorageFaultIfAny(ex);
                            }
                        }
                    }
                }

                var diskReads = _diskReads;
                if (diskReads != null)
                {
                    for (int i = 0; i < _diskCount; i++)
                    {
                        var workerErr = diskReads[i].WorkerError;
                        if (workerErr != null)
                        {
                            diskReads[i].WorkerError = null;
                            ReportTerminalStorageFaultIfAny(workerErr);
                        }
                        var ioTask = diskReads[i].IoTask;
                        if (ioTask != null)
                        {
                            diskReads[i].IoTask = null;
                            try
                            {
                                await ioTask.ConfigureAwait(false);
                            }
                            catch (Exception ex)
                            {
                                ReportTerminalStorageFaultIfAny(ex);
                            }
                        }
                        if (diskReads[i].HasBuffer)
                        {
                            diskReads[i].HasBuffer = false;
                            var buf = diskReads[i].Buffer;
                            diskReads[i].Buffer = default;
                            buf.Dispose();
                        }
                        if (diskReads[i].Pinned)
                        {
                            diskReads[i].Pinned = false;
                            _store._tileAllocator.UnpinTile(diskReads[i].Entry.Location, diskReads[i].TileGen);
                        }
                    }
                }

                ReleaseChunksSync();
                ReturnPooledArraysSync();
            }
        }

        private sealed class SpillRemoteBatchReadOperation : ISpillBatchReadHandle
        {
            private const int StateOpen = 0;
            private const int StateCompleting = 1;
            private const int StateCleaning = 2;
            private const int StateDisposed = 3;

            private readonly SpillStore _store;
            private readonly SpillTreeHandle _handle;
            private readonly int _handleId;
            private readonly int _handleIncarnation;
            private readonly long _readEpoch;
            private readonly int _keyCount;
            private readonly bool _removeAfterRead;
            private readonly bool _bypassReadCache;
            private readonly CancellationToken _cancellationToken;
            private readonly SpillBatchReadOperation? _localOp;
            private PendingRemoteRead[]? _remoteReads;
            private RemoteReadGroup[]? _remoteGroups;
            private CancellationTokenSource? _remoteCancelCts;
            private readonly int _remoteCount;
            private readonly int _remoteGroupCount;
            private int _nextRemoteGroupToSubmit;
            private int _state;
            private TaskCompletionSource? _cleanupTcs;
            private Exception? _deferredTerminalFailure;
            private Exception? _firstRemoteError;

            public SpillRemoteBatchReadOperation(
                SpillStore store,
                SpillTreeHandle handle,
                int handleIncarnation,
                long readEpoch,
                int keyCount,
                SpillBatchReadOperation? localOp,
                PendingRemoteRead[] remoteReads,
                int remoteCount,
                RemoteReadGroup[] remoteGroups,
                int remoteGroupCount,
                bool removeAfterRead,
                CancellationToken cancellationToken,
                bool bypassReadCache = false)
            {
                _store = store;
                _handle = handle;
                _handleId = handle.HandleId;
                _handleIncarnation = handleIncarnation;
                _readEpoch = readEpoch;
                _keyCount = keyCount;
                _localOp = localOp;
                _remoteReads = remoteReads;
                _remoteCount = remoteCount;
                _remoteGroups = remoteGroups;
                _remoteGroupCount = remoteGroupCount;
                _remoteCancelCts = new CancellationTokenSource();
                _removeAfterRead = removeAfterRead;
                _bypassReadCache = removeAfterRead || bypassReadCache;
                _cancellationToken = cancellationToken;
            }

            private void ThrowIfStaleOrFaulted()
            {
                _store.ThrowIfDisposedOrFaulted();
                if (_handle.IsDisposed)
                {
                    throw new ObjectDisposedException(nameof(SpillTreeHandle));
                }
                if (Volatile.Read(ref _store._recoveryEpoch) != _readEpoch ||
                    _handle.CurrentIncarnation != _handleIncarnation)
                {
                    throw new InvalidOperationException("Spill store recovered or tree was reset during batch read.");
                }
            }

            private void RecordDeferredTerminalFailure(Exception? ex)
            {
                if (ex == null)
                {
                    return;
                }
                if (ex is AggregateException agg)
                {
                    foreach (var inner in agg.Flatten().InnerExceptions)
                    {
                        if (IsTerminalStorageException(inner))
                        {
                            Interlocked.CompareExchange(ref _deferredTerminalFailure, inner, null);
                            return;
                        }
                    }
                    return;
                }
                if (IsTerminalStorageException(ex))
                {
                    Interlocked.CompareExchange(ref _deferredTerminalFailure, ex, null);
                }
            }

            public void FlushDeferredTerminalFailure()
            {
                var ex = Interlocked.Exchange(ref _deferredTerminalFailure, null);
                if (ex != null)
                {
                    _store.TriggerTerminalFailure(ex, _readEpoch);
                }
            }

            public void SubmitInitialWindow()
            {
                ThrowIfStaleOrFaulted();

                int initialRemote = Math.Min(_remoteGroupCount, MaxConcurrentRemoteReads);
                for (int g = 0; g < initialRemote; g++)
                {
                    SubmitRemoteGroup(g);
                    _nextRemoteGroupToSubmit = g + 1;
                }

                _localOp?.SubmitInitialWindow();
            }

            private void SubmitRemoteGroup(int groupIdx)
            {
                _cancellationToken.ThrowIfCancellationRequested();
                ThrowIfStaleOrFaulted();

                var remote = _store._remoteTier ?? throw new InvalidOperationException("Remote spill tier is not configured.");
                ref var group = ref _remoteGroups![groupIdx];
                if (!_store._scratchPool.TryRent(group.RangeLength, allowOutOfBudget: true, out var readBuf))
                {
                    throw new InvalidOperationException($"Unable to allocate remote batch read buffer of {group.RangeLength} bytes.");
                }

                var admission = remote.TryEnterRemoteOp(out CancellationToken opToken);
                if (admission != RemoteOpAdmission.Admitted)
                {
                    readBuf.Dispose();
                    if (admission == RemoteOpAdmission.Disposed)
                    {
                        throw new ObjectDisposedException(nameof(SpillStore));
                    }
                    throw new InvalidOperationException("Spill store is recovering.");
                }

                if (Volatile.Read(ref _store._recoveryEpoch) != _readEpoch ||
                    Volatile.Read(ref _store._recovering) != 0 ||
                    _handle.CurrentIncarnation != _handleIncarnation ||
                    _handle.IsResetting ||
                    _handle.IsDisposed ||
                    Volatile.Read(ref _store._disposed) != 0)
                {
                    remote.ExitRemoteOp();
                    readBuf.Dispose();
                    ThrowIfStaleOrFaulted();
                    throw new InvalidOperationException("Spill store recovered or tree was reset during batch read.");
                }

                group.Buffer = readBuf;
                group.HasBuffer = true;
                group.IoTask = ExecuteRemoteGroupAsync(remote, groupIdx, opToken);
            }

            private async Task ExecuteRemoteGroupAsync(SpillRemoteTier remote, int groupIdx, CancellationToken opToken)
            {
                try
                {
                    await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

                    var group = _remoteGroups![groupIdx];
                    var cancelToken = _remoteCancelCts!.Token;
                    using var linked = _cancellationToken.CanBeCanceled
                        ? CancellationTokenSource.CreateLinkedTokenSource(opToken, cancelToken, _cancellationToken)
                        : CancellationTokenSource.CreateLinkedTokenSource(opToken, cancelToken);
                    var ct = linked.Token;
                    ct.ThrowIfCancellationRequested();

                    if (!group.IsWholeBlobFallback)
                    {
                        await remote.ReadRangeAsync(
                            group.FileId,
                            group.BlobTotalBytes,
                            group.RangeStart,
                            group.Buffer.Memory.Slice(0, group.RangeLength),
                            ct,
                            bypassReadCache: _bypassReadCache).ConfigureAwait(false);
                    }
                    else
                    {
                        await remote.ReadRangesViaWholeBlobStreamAsync(
                            group.FileId,
                            group.BlobTotalBytes,
                            group.FallbackTargets!,
                            group.FallbackTargetCount,
                            group.Buffer.Memory.Slice(0, group.RangeLength),
                            ct).ConfigureAwait(false);
                    }
                }
                catch (Exception ex)
                {
                    RecordDeferredTerminalFailure(ex);
                    bool secondaryCancel = ex is OperationCanceledException &&
                        !_cancellationToken.IsCancellationRequested &&
                        (_remoteCancelCts?.IsCancellationRequested ?? false);
                    if (!secondaryCancel)
                    {
                        Interlocked.CompareExchange(ref _firstRemoteError, ex, null);
                        CancelRemotePrefetchQuietly();
                    }
                    throw;
                }
                finally
                {
                    try
                    {
                        UnpinRemoteGroup(remote, groupIdx);
                    }
                    finally
                    {
                        remote.ExitRemoteOp();
                    }
                }
            }

            private void UnpinRemoteGroup(SpillRemoteTier remote, int groupIdx)
            {
                var groups = _remoteGroups;
                var reads = _remoteReads;
                if (groups == null || reads == null)
                {
                    return;
                }
                int start = groups[groupIdx].StartIndex;
                int end = groups[groupIdx].EndIndex;
                for (int i = start; i < end; i++)
                {
                    if (Interlocked.Exchange(ref reads[i].PinState, 0) == 1)
                    {
                        remote.Unpin(reads[i].Entry.Location, reads[i].Entry.ChunkGeneration);
                    }
                }
            }

            private void DeserializeAndRemoveRemoteGroup<T>(
                int groupIdx,
                IStateSerializer<T> serializer,
                T?[] results) where T : ICacheObject
            {
                var reads = _remoteReads!;
                ref var group = ref _remoteGroups![groupIdx];
                var epochGuard = new BatchReadEpochGuard(_readEpoch, _handleIncarnation);
                int start = group.StartIndex;
                int end = group.EndIndex;

                try
                {
                    for (int i = start; i < end; i++)
                    {
                        ThrowIfStaleOrFaulted();
                        _cancellationToken.ThrowIfCancellationRequested();
                        var r = reads[i];
                        int payloadLen = (int)r.Entry.Length;
                        int frameOffset = group.IsWholeBlobFallback
                            ? group.ItemBufferOffsets![i - start]
                            : (int)((long)r.Entry.Offset - group.RangeStart);

                        bool headerVerified = false;
                        try
                        {
                            try
                            {
                                ValidateRemoteRecordHeader(group.Buffer.Span.Slice(frameOffset), _handleId, r.Key, in r.Entry, r.FileId);
                                headerVerified = true;
                            }
                            catch (InvalidDataException ex)
                            {
                                RecordDeferredTerminalFailure(ex);
                                throw;
                            }

                            if (payloadLen == 0)
                            {
                                results[r.Slot] = serializer.Deserialize(ReadOnlySequence<byte>.Empty, 0);
                            }
                            else
                            {
                                var payloadMem = group.Buffer.Memory.Slice(frameOffset + SpillLayout.RecordHeaderSize, payloadLen);
                                results[r.Slot] = serializer.Deserialize(new ReadOnlySequence<byte>(payloadMem), payloadLen);
                            }
                        }
                        finally
                        {
                            if (_removeAfterRead && headerVerified)
                            {
                                _store.RemoveEntryIfVersionMatches(_handle, r.Key, r.Entry.SpillVersion, epochGuard);
                            }
                        }
                    }
                }
                finally
                {
                    if (group.HasBuffer)
                    {
                        group.HasBuffer = false;
                        var buf = group.Buffer;
                        group.Buffer = default;
                        buf.Dispose();
                    }
                }
            }

            private int MaterializeOwnedRemoteGroup(int groupIdx, OwnedSpillBytes[] results)
            {
                var reads = _remoteReads!;
                ref var group = ref _remoteGroups![groupIdx];
                int start = group.StartIndex;
                int end = group.EndIndex;
                int nonEmpty = 0;

                try
                {
                    for (int i = start; i < end; i++)
                    {
                        ThrowIfStaleOrFaulted();
                        _cancellationToken.ThrowIfCancellationRequested();
                        var r = reads[i];
                        int payloadLen = (int)r.Entry.Length;
                        int frameOffset = group.IsWholeBlobFallback
                            ? group.ItemBufferOffsets![i - start]
                            : (int)((long)r.Entry.Offset - group.RangeStart);
                        int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                        try
                        {
                            ValidateRemoteRecordHeader(group.Buffer.Span.Slice(frameOffset, frameBytes), _handleId, r.Key, in r.Entry, r.FileId);
                        }
                        catch (InvalidDataException ex)
                        {
                            RecordDeferredTerminalFailure(ex);
                            throw;
                        }
                        if (payloadLen > 0)
                        {
                            nonEmpty++;
                        }
                    }

                    SharedRemoteGroupOwner? sharedOwner = nonEmpty > 0
                        ? new SharedRemoteGroupOwner(group.Buffer, nonEmpty)
                        : null;
                    if (sharedOwner != null)
                    {
                        group.HasBuffer = false;
                    }

                    for (int i = start; i < end; i++)
                    {
                        var r = reads[i];
                        int payloadLen = (int)r.Entry.Length;
                        if (payloadLen == 0)
                        {
                            results[r.Slot] = new OwnedSpillBytes(ReadOnlyMemory<byte>.Empty);
                        }
                        else
                        {
                            int frameOffset = group.IsWholeBlobFallback
                                ? group.ItemBufferOffsets![i - start]
                                : (int)((long)r.Entry.Offset - group.RangeStart);
                            results[r.Slot] = new OwnedSpillBytes(
                                group.Buffer.Memory.Slice(frameOffset + SpillLayout.RecordHeaderSize, payloadLen),
                                sharedOwner);
                        }
                    }

                    return end - start;
                }
                finally
                {
                    if (group.HasBuffer)
                    {
                        group.HasBuffer = false;
                        var buf = group.Buffer;
                        group.Buffer = default;
                        buf.Dispose();
                    }
                }
            }

            public async ValueTask<int> CompleteOwnedAsync(OwnedSpillBytes[] results, Func<int>? readLocalSlots)
            {
                if (Interlocked.CompareExchange(ref _state, StateCompleting, StateOpen) != StateOpen)
                {
                    throw new ObjectDisposedException(nameof(SpillRemoteBatchReadOperation));
                }

                int populated = 0;
                Exception? caught = null;
                try
                {
                    ThrowIfStaleOrFaulted();
                    _cancellationToken.ThrowIfCancellationRequested();

                    if (readLocalSlots != null)
                    {
                        populated += readLocalSlots();
                    }

                    var remoteGroups = _remoteGroups!;
                    for (int g = 0; g < _remoteGroupCount; g++)
                    {
                        ThrowIfStaleOrFaulted();
                        _cancellationToken.ThrowIfCancellationRequested();
                        var ioTask = remoteGroups[g].IoTask;
                        if (ioTask != null)
                        {
                            remoteGroups[g].IoTask = null;
                            try
                            {
                                await ioTask.ConfigureAwait(false);
                            }
                            catch (Exception ex) when (IsTerminalStorageException(ex))
                            {
                                RecordDeferredTerminalFailure(ex);
                                throw;
                            }
                            ThrowIfStaleOrFaulted();
                            _cancellationToken.ThrowIfCancellationRequested();
                        }

                        populated += MaterializeOwnedRemoteGroup(g, results);

                        if (_nextRemoteGroupToSubmit < _remoteGroupCount)
                        {
                            int nextGroup = _nextRemoteGroupToSubmit++;
                            SubmitRemoteGroup(nextGroup);
                        }
                    }

                    ThrowIfStaleOrFaulted();
                    return populated;
                }
                catch (Exception ex)
                {
                    caught = ex;
                    for (int i = 0; i < _keyCount; i++)
                    {
                        results[i].Dispose();
                        results[i] = default;
                    }
                    throw;
                }
                finally
                {
                    CancelRemotePrefetchQuietly();
                    Volatile.Write(ref _state, StateCleaning);
                    try
                    {
                        await DrainInFlightAndDisposeCoreAsync(localWasAbandoned: false).ConfigureAwait(false);
                    }
                    finally
                    {
                        MarkDisposed();
                    }
                    FlushDeferredTerminalFailure();
                    RethrowPrimaryRemoteErrorIfSecondaryCancel(caught);
                }
            }

            private void RethrowPrimaryRemoteErrorIfSecondaryCancel(Exception? caught)
            {
                if (caught is OperationCanceledException && !_cancellationToken.IsCancellationRequested)
                {
                    var primary = Volatile.Read(ref _firstRemoteError);
                    if (primary != null && !ReferenceEquals(primary, caught))
                    {
                        ExceptionDispatchInfo.Capture(primary).Throw();
                    }
                }
            }

            public async ValueTask CompleteAsync<T>(IStateSerializer<T> serializer, T?[] results, bool allowMissing = false) where T : ICacheObject
            {
                if (Interlocked.CompareExchange(ref _state, StateCompleting, StateOpen) != StateOpen)
                {
                    throw new ObjectDisposedException(nameof(SpillRemoteBatchReadOperation));
                }

                bool resultsCleared = false;
                Exception? caught = null;
                try
                {
                    ArgumentNullException.ThrowIfNull(serializer);
                    ArgumentNullException.ThrowIfNull(results);
                    if (results.Length < _keyCount)
                    {
                        throw new ArgumentException("Results array is smaller than keys length.", nameof(results));
                    }

                    Array.Clear(results, 0, _keyCount);
                    resultsCleared = true;

                    ThrowIfStaleOrFaulted();
                    _cancellationToken.ThrowIfCancellationRequested();

                    // Complete local chunk/disk/fallback reads first so local chunk and tile pins release while remote I/O is in flight.
                    if (_localOp != null)
                    {
                        await _localOp.CompleteCoreAsync(serializer, results, allowMissing, clearResults: false).ConfigureAwait(false);
                    }

                    // Phase B2.5: Sliding-window remote groups.
                    var remoteGroups = _remoteGroups!;
                    for (int g = 0; g < _remoteGroupCount; g++)
                    {
                        ThrowIfStaleOrFaulted();
                        _cancellationToken.ThrowIfCancellationRequested();
                        var ioTask = remoteGroups[g].IoTask;
                        if (ioTask != null)
                        {
                            remoteGroups[g].IoTask = null;
                            try
                            {
                                await ioTask.ConfigureAwait(false);
                            }
                            catch (Exception ex) when (IsTerminalStorageException(ex))
                            {
                                RecordDeferredTerminalFailure(ex);
                                throw;
                            }
                            ThrowIfStaleOrFaulted();
                            _cancellationToken.ThrowIfCancellationRequested();
                        }

                        DeserializeAndRemoveRemoteGroup(g, serializer, results);

                        if (_nextRemoteGroupToSubmit < _remoteGroupCount)
                        {
                            int nextGroup = _nextRemoteGroupToSubmit++;
                            SubmitRemoteGroup(nextGroup);
                        }
                    }
                }
                catch (Exception ex)
                {
                    caught = ex;
                    if (resultsCleared)
                    {
                        for (int i = 0; i < _keyCount; i++)
                        {
                            var val = results[i];
                            if (val != null)
                            {
                                results[i] = default;
                                val.Return();
                            }
                        }
                    }
                    throw;
                }
                finally
                {
                    CancelRemotePrefetchQuietly();
                    Volatile.Write(ref _state, StateCleaning);
                    try
                    {
                        await DrainInFlightAndDisposeCoreAsync(localWasAbandoned: false).ConfigureAwait(false);
                    }
                    finally
                    {
                        MarkDisposed();
                    }
                    FlushDeferredTerminalFailure();
                    RethrowPrimaryRemoteErrorIfSecondaryCancel(caught);
                }
            }

            public bool AbandonOnStartFailure(Exception? startFailure = null)
            {
                RecordDeferredTerminalFailure(startFailure);
                if (Interlocked.CompareExchange(ref _state, StateCleaning, StateOpen) != StateOpen)
                {
                    return false;
                }
                CancelRemotePrefetchQuietly();

                bool hasIncompleteRemote = ReleaseCompletedRemoteSlotsAndCheckInFlight();
                bool hasIncompleteLocal = _localOp != null && _localOp.BeginAbandonForCaller();
                if (!hasIncompleteRemote && !hasIncompleteLocal)
                {
                    ReturnRemoteArraysSync();
                    MarkDisposed();
                    return false;
                }

                _ = DrainInFlightAndCleanupDetachedAsync(hasIncompleteLocal);
                return true;
            }

            private void CancelRemotePrefetchQuietly()
            {
                var cts = _remoteCancelCts;
                if (cts == null)
                {
                    return;
                }
                try
                {
                    cts.Cancel();
                }
                catch
                {
                    // Best-effort remote prefetch cancellation.
                }
            }

            private bool ReleaseCompletedRemoteSlotsAndCheckInFlight()
            {
                bool hasIncomplete = false;
                var groups = _remoteGroups;
                var remote = _store._remoteTier;
                if (groups != null)
                {
                    for (int g = 0; g < _remoteGroupCount; g++)
                    {
                        var ioTask = groups[g].IoTask;
                        if (ioTask != null && !ioTask.IsCompleted)
                        {
                            hasIncomplete = true;
                            continue;
                        }
                        if (ioTask != null)
                        {
                            if (ioTask.IsFaulted)
                            {
                                RecordDeferredTerminalFailure(ioTask.Exception);
                            }
                            groups[g].IoTask = null;
                        }
                        if (groups[g].HasBuffer)
                        {
                            groups[g].HasBuffer = false;
                            var buf = groups[g].Buffer;
                            groups[g].Buffer = default;
                            buf.Dispose();
                        }
                        if (remote != null)
                        {
                            UnpinRemoteGroup(remote, g);
                        }
                    }
                }
                return hasIncomplete;
            }

            private void ReturnRemoteArraysSync()
            {
                if (_remoteReads != null)
                {
                    if (_store._remoteTier != null)
                    {
                        for (int i = 0; i < _remoteCount; i++)
                        {
                            if (Interlocked.Exchange(ref _remoteReads[i].PinState, 0) == 1)
                            {
                                _store._remoteTier.Unpin(_remoteReads[i].Entry.Location, _remoteReads[i].Entry.ChunkGeneration);
                            }
                        }
                    }
                    Array.Clear(_remoteReads, 0, _remoteCount);
                    ArrayPool<PendingRemoteRead>.Shared.Return(_remoteReads);
                    _remoteReads = null;
                }
                if (_remoteGroups != null)
                {
                    Array.Clear(_remoteGroups, 0, _remoteGroupCount);
                    ArrayPool<RemoteReadGroup>.Shared.Return(_remoteGroups);
                    _remoteGroups = null;
                }
                _remoteCancelCts?.Dispose();
                _remoteCancelCts = null;
            }

            private async Task DrainInFlightAndCleanupDetachedAsync(bool localWasAbandoned)
            {
                try
                {
                    await DrainInFlightAndDisposeCoreAsync(localWasAbandoned).ConfigureAwait(false);
                }
                catch
                {
                    // Detached start-failure cleanup suppresses secondary exceptions.
                }
                finally
                {
                    MarkDisposed();
                    _store.UnregisterDetachedBatchDrain();
                    FlushDeferredTerminalFailure();
                }
            }

            public ValueTask DisposeAsync()
            {
                int prev = Interlocked.CompareExchange(ref _state, StateCleaning, StateOpen);
                if (prev == StateOpen)
                {
                    CancelRemotePrefetchQuietly();
                    return DisposeOwnedAsync();
                }
                if (prev == StateDisposed)
                {
                    return ValueTask.CompletedTask;
                }
                return WaitForCleanupAsync();
            }

            private async ValueTask DisposeOwnedAsync()
            {
                try
                {
                    await DrainInFlightAndDisposeCoreAsync(localWasAbandoned: false).ConfigureAwait(false);
                }
                finally
                {
                    MarkDisposed();
                    FlushDeferredTerminalFailure();
                }
            }

            private ValueTask WaitForCleanupAsync()
            {
                var tcs = Volatile.Read(ref _cleanupTcs);
                if (tcs == null)
                {
                    var created = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    tcs = Interlocked.CompareExchange(ref _cleanupTcs, created, null) ?? created;
                }
                if (Volatile.Read(ref _state) == StateDisposed)
                {
                    tcs.TrySetResult();
                    return ValueTask.CompletedTask;
                }
                return new ValueTask(tcs.Task);
            }

            private void MarkDisposed()
            {
                Interlocked.Exchange(ref _state, StateDisposed);
                Volatile.Read(ref _cleanupTcs)?.TrySetResult();
            }

            private async ValueTask DrainInFlightAndDisposeCoreAsync(bool localWasAbandoned)
            {
                var remoteGroups = _remoteGroups;
                var remote = _store._remoteTier;
                if (remoteGroups != null)
                {
                    for (int g = 0; g < _remoteGroupCount; g++)
                    {
                        var ioTask = remoteGroups[g].IoTask;
                        if (ioTask != null)
                        {
                            remoteGroups[g].IoTask = null;
                            try
                            {
                                await ioTask.ConfigureAwait(false);
                            }
                            catch (Exception ex)
                            {
                                RecordDeferredTerminalFailure(ex);
                            }
                        }
                        if (remoteGroups[g].HasBuffer)
                        {
                            remoteGroups[g].HasBuffer = false;
                            var buf = remoteGroups[g].Buffer;
                            remoteGroups[g].Buffer = default;
                            buf.Dispose();
                        }
                        if (remote != null)
                        {
                            UnpinRemoteGroup(remote, g);
                        }
                    }
                }

                if (_localOp != null)
                {
                    if (localWasAbandoned)
                    {
                        await _localOp.DrainAbandonedFromWrapperAsync().ConfigureAwait(false);
                    }
                    else
                    {
                        await _localOp.DisposeAsync().ConfigureAwait(false);
                    }
                }

                ReturnRemoteArraysSync();
            }
        }

        internal ISpillBatchReadHandle StartBatchRead(
            SpillTreeHandle handle,
            ReadOnlyMemory<long> keys,
            CancellationToken cancellationToken = default,
            bool removeAfterRead = false)
        {
            ThrowIfDisposedOrFaulted();
            cancellationToken.ThrowIfCancellationRequested();

            int n = keys.Length;
            if (n == 0)
            {
                return new EmptyBatchReadHandle();
            }

            if (removeAfterRead)
            {
                ValidateUniqueKeysForRemoveAfterRead(keys.Span);
            }

            var keyCopy = ArrayPool<long>.Shared.Rent(n);
            var diskReads = ArrayPool<PendingPackedDiskRead>.Shared.Rent(n);
            var chunkReads = ArrayPool<PendingChunkRead>.Shared.Rent(n);
            var fallbackSlots = ArrayPool<int>.Shared.Rent(n);
            PendingRemoteRead[]? remoteReads = null;
            RemoteReadGroup[]? remoteGroups = null;
            int diskCount = 0;
            int chunkCount = 0;
            int remoteCount = 0;
            int remoteGroupCount = 0;
            int fallbackCount = 0;
            bool handoffSucceeded = false;

            long readEpoch;
            int handleIncarnation;
            IRawFileTransport transport;
            SpillBatchReadOperation? localOp = null;
            SpillRemoteBatchReadOperation? remoteOp = null;
            try
            {
                keys.Span.CopyTo(keyCopy);

                lock (handle.Table.SyncRoot)
                {
                    ThrowIfDisposedOrFaulted();
                    if (handle.IsDisposed)
                    {
                        throw new ObjectDisposedException(nameof(SpillTreeHandle));
                    }
                    if (handle.IsResetting)
                    {
                        throw new InvalidOperationException("Spill tree handle is resetting.");
                    }

                    readEpoch = Volatile.Read(ref _recoveryEpoch);
                    if (Volatile.Read(ref _recovering) != 0)
                    {
                        throw new InvalidOperationException("Spill store is recovering.");
                    }
                    transport = Volatile.Read(ref _transport);
                    if (Volatile.Read(ref _recovering) != 0 || Volatile.Read(ref _recoveryEpoch) != readEpoch)
                    {
                        throw new InvalidOperationException("Spill store recovered during batch read snapshot.");
                    }
                    handleIncarnation = handle.CurrentIncarnation;
                    int align = transport.RequiresAlignedTransfers ? transport.Alignment : 1;

                    for (int i = 0; i < n; i++)
                    {
                        long key = keyCopy[i];
                        if (!handle.Table.TryGet_Locked(key, out var entry))
                        {
                            fallbackSlots[fallbackCount++] = i;
                            continue;
                        }

                        if (entry.LocationKind == SpillLocationKind.Chunk && entry.RecordClass == SpillRecordClass.Packed)
                        {
                            if (TryPinChunkRaw(entry.Location, entry.ChunkGeneration, out var chunk, out uint chunkGen))
                            {
                                chunkReads[chunkCount++] = new PendingChunkRead
                                {
                                    Slot = i,
                                    Key = key,
                                    Entry = entry,
                                    Chunk = chunk,
                                    ChunkGen = chunkGen,
                                    Pinned = true
                                };
                            }
                            else
                            {
                                fallbackSlots[fallbackCount++] = i;
                            }
                        }
                        else if (entry.LocationKind == SpillLocationKind.LocalTile && entry.RecordClass == SpillRecordClass.Packed)
                        {
                            if (_tileAllocator.TryPinLiveTile(entry.Location, out uint tileGen))
                            {
                                int payloadLen = (int)entry.Length;
                                int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                                long tileBase = SpillLayout.TileOffset(entry.Location);
                                long rawStart = tileBase + entry.Offset;
                                long readStart = align > 1 ? RawTransferHelper.AlignDown(rawStart, align) : rawStart;
                                int headSkip = (int)(rawStart - readStart);
                                int readLen = align > 1 ? RawTransferHelper.AlignUpInt(headSkip + frameBytes, align) : frameBytes;
                                int maxInTile = (int)(tileBase + SpillLayout.TileSizeBytes - readStart);
                                if (readLen > maxInTile)
                                {
                                    readLen = maxInTile;
                                }

                                diskReads[diskCount++] = new PendingPackedDiskRead
                                {
                                    Slot = i,
                                    Key = key,
                                    Entry = entry,
                                    TileGen = tileGen,
                                    ReadStart = readStart,
                                    ReadLen = readLen,
                                    HeadSkip = headSkip,
                                    Pinned = true
                                };
                            }
                            else
                            {
                                fallbackSlots[fallbackCount++] = i;
                            }
                        }
                        else if (entry.LocationKind == SpillLocationKind.RemoteBlob && _remoteTier != null)
                        {
                            remoteReads ??= ArrayPool<PendingRemoteRead>.Shared.Rent(n);
                            if (_remoteTier.TryPin(entry.Location, entry.ChunkGeneration, out ulong fileId, out int blobTotalBytes))
                            {
                                remoteReads[remoteCount++] = new PendingRemoteRead
                                {
                                    Slot = i,
                                    Key = key,
                                    Entry = entry,
                                    FileId = fileId,
                                    BlobTotalBytes = blobTotalBytes,
                                    PinState = 1
                                };
                            }
                            else
                            {
                                fallbackSlots[fallbackCount++] = i;
                            }
                        }
                        else
                        {
                            fallbackSlots[fallbackCount++] = i;
                        }
                    }
                }

                // Phase B1: Sort disk reads by file offset for a single monotonic LBA sweep.
                if (diskCount <= 32)
                {
                    for (int i = 1; i < diskCount; i++)
                    {
                        var cur = diskReads[i];
                        int j = i - 1;
                        while (j >= 0 && diskReads[j].ReadStart > cur.ReadStart)
                        {
                            diskReads[j + 1] = diskReads[j];
                            j--;
                        }
                        diskReads[j + 1] = cur;
                    }
                }
                else
                {
                    Array.Sort(diskReads, 0, diskCount, PendingPackedDiskReadOffsetComparer.Instance);
                }

                if (remoteCount == 0)
                {
                    localOp = new SpillBatchReadOperation(
                        this,
                        handle,
                        handleIncarnation,
                        transport,
                        readEpoch,
                        n,
                        keyCopy,
                        diskReads,
                        diskCount,
                        chunkReads,
                        chunkCount,
                        fallbackSlots,
                        fallbackCount,
                        removeAfterRead,
                        cancellationToken);
                    handoffSucceeded = true;
                }
                else
                {
                    Array.Sort(remoteReads!, 0, remoteCount, PendingRemoteReadComparer.Instance);
                    BuildRemoteReadGroups(remoteReads!, remoteCount, _remoteTier!.SupportsRangeReads, out remoteGroups, out remoteGroupCount);

                    bool hasLocalWork = diskCount > 0 || chunkCount > 0 || fallbackCount > 0;
                    if (hasLocalWork)
                    {
                        localOp = new SpillBatchReadOperation(
                            this,
                            handle,
                            handleIncarnation,
                            transport,
                            readEpoch,
                            n,
                            keyCopy,
                            diskReads,
                            diskCount,
                            chunkReads,
                            chunkCount,
                            fallbackSlots,
                            fallbackCount,
                            removeAfterRead,
                            cancellationToken);
                    }

                    remoteOp = new SpillRemoteBatchReadOperation(
                        this,
                        handle,
                        handleIncarnation,
                        readEpoch,
                        n,
                        localOp,
                        remoteReads!,
                        remoteCount,
                        remoteGroups,
                        remoteGroupCount,
                        removeAfterRead,
                        cancellationToken);
                    handoffSucceeded = true;

                    if (!hasLocalWork)
                    {
                        ArrayPool<PendingPackedDiskRead>.Shared.Return(diskReads);
                        ArrayPool<PendingChunkRead>.Shared.Return(chunkReads);
                        ArrayPool<int>.Shared.Return(fallbackSlots);
                        ArrayPool<long>.Shared.Return(keyCopy);
                    }
                }
            }
            finally
            {
                if (!handoffSucceeded)
                {
                    if (remoteReads != null)
                    {
                        for (int i = 0; i < remoteCount; i++)
                        {
                            if (Interlocked.Exchange(ref remoteReads[i].PinState, 0) == 1)
                            {
                                _remoteTier?.Unpin(remoteReads[i].Entry.Location, remoteReads[i].Entry.ChunkGeneration);
                            }
                        }
                        Array.Clear(remoteReads, 0, remoteCount);
                        ArrayPool<PendingRemoteRead>.Shared.Return(remoteReads);
                    }
                    if (remoteGroups != null)
                    {
                        Array.Clear(remoteGroups, 0, remoteGroupCount);
                        ArrayPool<RemoteReadGroup>.Shared.Return(remoteGroups);
                    }
                    for (int i = 0; i < diskCount; i++)
                    {
                        if (diskReads[i].Pinned)
                        {
                            _tileAllocator.UnpinTile(diskReads[i].Entry.Location, diskReads[i].TileGen);
                        }
                    }
                    for (int i = 0; i < chunkCount; i++)
                    {
                        if (chunkReads[i].Pinned)
                        {
                            UnpinChunk(chunkReads[i].Chunk, chunkReads[i].ChunkGen);
                        }
                    }
                    Array.Clear(diskReads, 0, diskCount);
                    Array.Clear(chunkReads, 0, chunkCount);
                    ArrayPool<PendingPackedDiskRead>.Shared.Return(diskReads);
                    ArrayPool<PendingChunkRead>.Shared.Return(chunkReads);
                    ArrayPool<int>.Shared.Return(fallbackSlots);
                    ArrayPool<long>.Shared.Return(keyCopy);
                }
            }

            bool transferredDrainRegistration = false;
            bool startFailed = false;
            Exception? deferredLocalStartFailure = null;
            RegisterDetachedBatchDrain();
            try
            {
                if (remoteOp != null)
                {
                    remoteOp.SubmitInitialWindow();
                    return remoteOp;
                }
                localOp!.SubmitInitialWindow();
                return localOp;
            }
            catch (Exception ex)
            {
                startFailed = true;
                if (remoteOp != null)
                {
                    transferredDrainRegistration = remoteOp.AbandonOnStartFailure(ex);
                }
                else
                {
                    if (IsTerminalStorageException(ex))
                    {
                        deferredLocalStartFailure = ex;
                    }
                    transferredDrainRegistration = localOp!.AbandonOnStartFailure();
                }
                throw;
            }
            finally
            {
                if (!transferredDrainRegistration)
                {
                    UnregisterDetachedBatchDrain();
                    if (startFailed && remoteOp != null)
                    {
                        remoteOp.FlushDeferredTerminalFailure();
                    }
                    else if (deferredLocalStartFailure != null)
                    {
                        TriggerTerminalFailure(deferredLocalStartFailure, readEpoch);
                    }
                }
                else if (deferredLocalStartFailure != null)
                {
                    TriggerTerminalFailure(deferredLocalStartFailure, readEpoch);
                }
            }
        }

        private static void BuildRemoteReadGroups(
            PendingRemoteRead[] sortedReads,
            int remoteCount,
            bool supportsRangeReads,
            out RemoteReadGroup[] groups,
            out int groupCount,
            int maxSpanBytes = RemoteCoalesceMaxSpanBytes)
        {
            var rented = ArrayPool<RemoteReadGroup>.Shared.Rent(remoteCount);
            int count = 0;
            int idx = 0;
            try
            {
                while (idx < remoteCount)
                {
                    int start = idx;
                    uint slotId = sortedReads[start].Entry.Location;
                    uint gen = sortedReads[start].Entry.ChunkGeneration;
                    ulong fileId = sortedReads[start].FileId;
                    int blobTotalBytes = sortedReads[start].BlobTotalBytes;

                    if (supportsRangeReads)
                    {
                        long rangeStart = sortedReads[start].Entry.Offset;
                        long rangeEnd = rangeStart + SpillLayout.ComputeRecordFrameBytes((int)sortedReads[start].Entry.Length);
                        idx++;

                        while (idx < remoteCount
                            && sortedReads[idx].Entry.Location == slotId
                            && sortedReads[idx].Entry.ChunkGeneration == gen)
                        {
                            long itemStart = sortedReads[idx].Entry.Offset;
                            long itemEnd = itemStart + SpillLayout.ComputeRecordFrameBytes((int)sortedReads[idx].Entry.Length);
                            long gap = itemStart - rangeEnd;
                            long mergedEnd = Math.Max(rangeEnd, itemEnd);
                            long mergedSpan = mergedEnd - rangeStart;
                            if (gap <= RemoteCoalesceMaxGapBytes && mergedSpan <= maxSpanBytes)
                            {
                                rangeEnd = mergedEnd;
                                idx++;
                            }
                            else
                            {
                                break;
                            }
                        }

                        rented[count++] = new RemoteReadGroup
                        {
                            StartIndex = start,
                            EndIndex = idx,
                            FileId = fileId,
                            BlobTotalBytes = blobTotalBytes,
                            RangeStart = rangeStart,
                            RangeLength = checked((int)(rangeEnd - rangeStart)),
                            IsWholeBlobFallback = false
                        };
                    }
                    else
                    {
                        idx++;
                        while (idx < remoteCount
                            && sortedReads[idx].Entry.Location == slotId
                            && sortedReads[idx].Entry.ChunkGeneration == gen)
                        {
                            idx++;
                        }

                        int itemCount = idx - start;
                        var itemOffsets = new int[itemCount];
                        var targets = new SpillRemoteTier.WholeBlobTargetRange[itemCount];
                        int targetCount = 0;
                        int bufCursor = 0;

                        for (int k = 0; k < itemCount; k++)
                        {
                            var r = sortedReads[start + k];
                            long off = r.Entry.Offset;
                            int frameBytes = SpillLayout.ComputeRecordFrameBytes((int)r.Entry.Length);
                            if (targetCount > 0
                                && targets[targetCount - 1].BlobOffset == off
                                && targets[targetCount - 1].Length == frameBytes)
                            {
                                itemOffsets[k] = targets[targetCount - 1].DestOffset;
                            }
                            else
                            {
                                itemOffsets[k] = bufCursor;
                                targets[targetCount++] = new SpillRemoteTier.WholeBlobTargetRange(off, frameBytes, bufCursor);
                                bufCursor = checked(bufCursor + frameBytes);
                            }
                        }

                        rented[count++] = new RemoteReadGroup
                        {
                            StartIndex = start,
                            EndIndex = idx,
                            FileId = fileId,
                            BlobTotalBytes = blobTotalBytes,
                            RangeStart = 0,
                            RangeLength = bufCursor,
                            IsWholeBlobFallback = true,
                            ItemBufferOffsets = itemOffsets,
                            FallbackTargets = targets,
                            FallbackTargetCount = targetCount
                        };
                    }
                }

                groups = rented;
                groupCount = count;
            }
            catch
            {
                Array.Clear(rented, 0, count);
                ArrayPool<RemoteReadGroup>.Shared.Return(rented);
                throw;
            }
        }

        internal async ValueTask ReadBatchAsync<T>(
            SpillTreeHandle handle,
            ReadOnlyMemory<long> keys,
            IStateSerializer<T> serializer,
            T?[] results,
            CancellationToken cancellationToken = default,
            bool removeAfterRead = false,
            bool allowMissing = false) where T : ICacheObject
        {
            ArgumentNullException.ThrowIfNull(serializer);
            ArgumentNullException.ThrowIfNull(results);
            ThrowIfDisposedOrFaulted();

            int n = keys.Length;
            if (results.Length < n)
            {
                throw new ArgumentException("Results array is smaller than keys length.", nameof(results));
            }
            if (n == 0)
            {
                return;
            }
            if (n == 1)
            {
                cancellationToken.ThrowIfCancellationRequested();
                results[0] = default;
                long singleKey = keys.Span[0];
                var outcome = TryReadAndDeserialize(handle, singleKey, serializer, removeAfterRead, out var val);
                if (outcome == ReadAttemptOutcome.Completed)
                {
                    results[0] = val;
                    return;
                }
                if (outcome == ReadAttemptOutcome.RemotePending)
                {
                    await CompleteBatchFallbackRemoteAsync<T, NoReadEpochGuard>(handle, singleKey, serializer, results, 0, removeAfterRead, allowMissing, default, cancellationToken).ConfigureAwait(false);
                    return;
                }
                if (!allowMissing)
                {
                    throw new InvalidOperationException($"Spill entry not found for key '{singleKey}' (handle={handle.HandleId}).");
                }
                return;
            }

            var op = StartBatchRead(handle, keys, cancellationToken, removeAfterRead);
            await op.CompleteAsync(serializer, results, allowMissing).ConfigureAwait(false);
        }

        private sealed class SharedRemoteGroupOwner : IDisposable
        {
            private SpillPooledBuffer _buffer;
            private int _refCount;

            public SharedRemoteGroupOwner(SpillPooledBuffer buffer, int initialRefs)
            {
                _buffer = buffer;
                _refCount = initialRefs;
            }

            public void Dispose()
            {
                if (Interlocked.Decrement(ref _refCount) == 0)
                {
                    _buffer.Dispose();
                }
            }
        }

        private void PrepareOwnedBatchSnapshot(
            SpillTreeHandle handle,
            SpillRemoteTier remote,
            ReadOnlyMemory<long> keys,
            ReadOnlyMemory<long> expectedVersions,
            out long readEpoch,
            out int handleIncarnation,
            out PendingRemoteRead[]? remoteReads,
            out int remoteCount,
            out int[]? localSlots,
            out int localSlotCount)
        {
            int n = keys.Length;
            remoteReads = null;
            remoteCount = 0;
            localSlots = null;
            localSlotCount = 0;
            bool succeeded = false;
            try
            {
                lock (handle.Table.SyncRoot)
                {
                    ThrowIfDisposedOrFaulted();
                    if (handle.IsDisposed)
                    {
                        throw new ObjectDisposedException(nameof(SpillTreeHandle));
                    }
                    if (handle.IsResetting || Volatile.Read(ref _recovering) != 0)
                    {
                        throw new InvalidOperationException("Spill store is recovering or tree is resetting.");
                    }
                    readEpoch = Volatile.Read(ref _recoveryEpoch);
                    handleIncarnation = handle.CurrentIncarnation;

                    var keySpan = keys.Span;
                    var verSpan = expectedVersions.Span;
                    for (int i = 0; i < n; i++)
                    {
                        long key = keySpan[i];
                        if (!handle.Table.TryGet_Locked(key, out var entry) || entry.SpillVersion != verSpan[i])
                        {
                            continue;
                        }
                        if (entry.LocationKind == SpillLocationKind.RemoteBlob)
                        {
                            if (remote.TryPin(entry.Location, entry.ChunkGeneration, out ulong fileId, out int blobTotalBytes))
                            {
                                remoteReads ??= ArrayPool<PendingRemoteRead>.Shared.Rent(n);
                                remoteReads[remoteCount++] = new PendingRemoteRead
                                {
                                    Slot = i,
                                    Key = key,
                                    Entry = entry,
                                    FileId = fileId,
                                    BlobTotalBytes = blobTotalBytes,
                                    PinState = 1
                                };
                            }
                        }
                        else
                        {
                            localSlots ??= ArrayPool<int>.Shared.Rent(n);
                            localSlots[localSlotCount++] = i;
                        }
                    }
                }
                succeeded = true;
            }
            finally
            {
                if (!succeeded)
                {
                    if (remoteReads != null)
                    {
                        for (int i = 0; i < remoteCount; i++)
                        {
                            if (Interlocked.Exchange(ref remoteReads[i].PinState, 0) == 1)
                            {
                                remote.Unpin(remoteReads[i].Entry.Location, remoteReads[i].Entry.ChunkGeneration);
                            }
                        }
                        Array.Clear(remoteReads, 0, remoteCount);
                        ArrayPool<PendingRemoteRead>.Shared.Return(remoteReads);
                    }
                    if (localSlots != null)
                    {
                        ArrayPool<int>.Shared.Return(localSlots);
                    }
                }
            }
        }

        private int ReadLocalOwnedSlotsSync(
            SpillTreeHandle handle,
            ReadOnlyMemory<long> keys,
            ReadOnlyMemory<long> expectedVersions,
            int[]? localSlots,
            int localSlotCount,
            OwnedSpillBytes[] results,
            long readEpoch,
            int handleIncarnation,
            bool checkEpoch,
            CancellationToken cancellationToken)
        {
            var keySpan = keys.Span;
            var verSpan = expectedVersions.Span;
            int count = localSlots != null ? localSlotCount : keys.Length;
            int populated = 0;
            for (int idx = 0; idx < count; idx++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                ThrowIfDisposedOrFaulted();
                if (handle.IsDisposed)
                {
                    throw new ObjectDisposedException(nameof(SpillTreeHandle));
                }
                if (checkEpoch &&
                    (handle.IsResetting ||
                     Volatile.Read(ref _recovering) != 0 ||
                     Volatile.Read(ref _recoveryEpoch) != readEpoch ||
                     handle.CurrentIncarnation != handleIncarnation))
                {
                    throw new InvalidOperationException("Spill store recovered or tree was reset during owned batch read.");
                }
                int slot = localSlots != null ? localSlots[idx] : idx;
                var outcome = TryReadRecordOwnedSync(
                    handle,
                    keySpan[slot],
                    verSpan[slot],
                    checkVersion: true,
                    removeAfterRead: false,
                    out var owned,
                    throwOnVersionMismatch: false);
                if (outcome == ReadAttemptOutcome.Completed)
                {
                    results[slot] = owned;
                    populated++;
                }
            }
            return populated;
        }

        private SpillRemoteBatchReadOperation StartOwnedRemoteBatchOperation(
            SpillTreeHandle handle,
            int handleIncarnation,
            long readEpoch,
            int keyCount,
            PendingRemoteRead[] remoteReads,
            int remoteCount,
            CancellationToken cancellationToken,
            int maxRemoteSpanBytes = RemoteCoalesceMaxSpanBytes)
        {
            Array.Sort(remoteReads, 0, remoteCount, PendingRemoteReadComparer.Instance);
            RemoteReadGroup[]? remoteGroups = null;
            int remoteGroupCount = 0;
            SpillRemoteBatchReadOperation? remoteOp = null;
            bool handoffSucceeded = false;

            try
            {
                BuildRemoteReadGroups(remoteReads, remoteCount, _remoteTier!.SupportsRangeReads, out remoteGroups, out remoteGroupCount, maxRemoteSpanBytes);
                remoteOp = new SpillRemoteBatchReadOperation(
                    this,
                    handle,
                    handleIncarnation,
                    readEpoch,
                    keyCount,
                    localOp: null,
                    remoteReads,
                    remoteCount,
                    remoteGroups,
                    remoteGroupCount,
                    removeAfterRead: false,
                    cancellationToken,
                    bypassReadCache: true);
                handoffSucceeded = true;
            }
            finally
            {
                if (!handoffSucceeded)
                {
                    if (remoteGroups != null)
                    {
                        Array.Clear(remoteGroups, 0, remoteGroupCount);
                        ArrayPool<RemoteReadGroup>.Shared.Return(remoteGroups);
                    }
                    for (int i = 0; i < remoteCount; i++)
                    {
                        if (Interlocked.Exchange(ref remoteReads[i].PinState, 0) == 1)
                        {
                            _remoteTier?.Unpin(remoteReads[i].Entry.Location, remoteReads[i].Entry.ChunkGeneration);
                        }
                    }
                    Array.Clear(remoteReads, 0, remoteCount);
                    ArrayPool<PendingRemoteRead>.Shared.Return(remoteReads);
                }
            }

            bool transferredDrainRegistration = false;
            bool startFailed = false;
            RegisterDetachedBatchDrain();
            try
            {
                remoteOp.SubmitInitialWindow();
                return remoteOp;
            }
            catch (Exception ex)
            {
                startFailed = true;
                transferredDrainRegistration = remoteOp.AbandonOnStartFailure(ex);
                throw;
            }
            finally
            {
                if (!transferredDrainRegistration)
                {
                    UnregisterDetachedBatchDrain();
                    if (startFailed)
                    {
                        remoteOp.FlushDeferredTerminalFailure();
                    }
                }
            }
        }

        internal async ValueTask<int> ReadOwnedBatchAsync(
            SpillTreeHandle handle,
            ReadOnlyMemory<long> keys,
            ReadOnlyMemory<long> expectedVersions,
            OwnedSpillBytes[] results,
            CancellationToken cancellationToken = default,
            int maxRemoteSpanBytes = RemoteCoalesceMaxSpanBytes)
        {
            ArgumentNullException.ThrowIfNull(results);
            ThrowIfDisposedOrFaulted();

            int n = keys.Length;
            if (n == 0)
            {
                return 0;
            }
            if (expectedVersions.Length < n || results.Length < n)
            {
                throw new ArgumentException("Expected versions and results arrays must be at least keys.Length.");
            }
            Array.Clear(results, 0, n);

            var remote = _remoteTier;
            if (remote == null)
            {
                try
                {
                    return ReadLocalOwnedSlotsSync(handle, keys, expectedVersions, localSlots: null, localSlotCount: n, results, readEpoch: 0, handleIncarnation: 0, checkEpoch: false, cancellationToken);
                }
                catch
                {
                    for (int i = 0; i < n; i++)
                    {
                        results[i].Dispose();
                        results[i] = default;
                    }
                    throw;
                }
            }

            PrepareOwnedBatchSnapshot(
                handle,
                remote,
                keys,
                expectedVersions,
                out long readEpoch,
                out int handleIncarnation,
                out var remoteReads,
                out int remoteCount,
                out var localSlots,
                out int localSlotCount);

            try
            {
                if (remoteCount == 0)
                {
                    try
                    {
                        return ReadLocalOwnedSlotsSync(handle, keys, expectedVersions, localSlots, localSlotCount, results, readEpoch, handleIncarnation, checkEpoch: true, cancellationToken);
                    }
                    catch
                    {
                        for (int i = 0; i < n; i++)
                        {
                            results[i].Dispose();
                            results[i] = default;
                        }
                        throw;
                    }
                }

                var remoteOp = StartOwnedRemoteBatchOperation(handle, handleIncarnation, readEpoch, n, remoteReads!, remoteCount, cancellationToken, maxRemoteSpanBytes);
                return await remoteOp.CompleteOwnedAsync(
                    results,
                    localSlotCount > 0
                        ? () => ReadLocalOwnedSlotsSync(handle, keys, expectedVersions, localSlots, localSlotCount, results, readEpoch, handleIncarnation, checkEpoch: true, cancellationToken)
                        : null).ConfigureAwait(false);
            }
            finally
            {
                if (localSlots != null)
                {
                    ArrayPool<int>.Shared.Return(localSlots);
                }
            }
        }

        private readonly struct RemoteCommitOrderKey : IComparable<RemoteCommitOrderKey>
        {
            public readonly long Key;
            public readonly uint Location;
            public readonly uint Generation;
            public readonly uint Offset;

            public RemoteCommitOrderKey(long key, uint location, uint generation, uint offset)
            {
                Key = key;
                Location = location;
                Generation = generation;
                Offset = offset;
            }

            public int CompareTo(RemoteCommitOrderKey other)
            {
                int cmp = Location.CompareTo(other.Location);
                if (cmp != 0) return cmp;
                cmp = Generation.CompareTo(other.Generation);
                if (cmp != 0) return cmp;
                return Offset.CompareTo(other.Offset);
            }
        }

        private sealed class DirectSpillCommitWalk : ISpillCommitWalk
        {
            private readonly SpillTreeHandle _handle;

            public DirectSpillCommitWalk(SpillTreeHandle handle, ReadOnlyMemory<long> keys)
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

        private readonly struct PrefetchCandidate : IComparable<PrefetchCandidate>
        {
            public readonly long Key;
            public readonly long ExpectedVersion;
            public readonly uint Location;
            public readonly uint ChunkGeneration;
            public readonly uint Offset;
            public readonly int FrameBytes;
            public readonly int WalkIndex;

            public PrefetchCandidate(
                long key,
                long expectedVersion,
                uint location,
                uint chunkGeneration,
                uint offset,
                int frameBytes,
                int walkIndex)
            {
                Key = key;
                ExpectedVersion = expectedVersion;
                Location = location;
                ChunkGeneration = chunkGeneration;
                Offset = offset;
                FrameBytes = frameBytes;
                WalkIndex = walkIndex;
            }

            public int CompareTo(PrefetchCandidate other)
            {
                int cmp = Location.CompareTo(other.Location);
                if (cmp != 0) return cmp;
                cmp = ChunkGeneration.CompareTo(other.ChunkGeneration);
                if (cmp != 0) return cmp;
                return Offset.CompareTo(other.Offset);
            }
        }

        private static long ComputeSortedRemoteGroupPoolBytes(
            ReadOnlySpan<PrefetchCandidate> sorted,
            bool supportsRangeReads,
            int maxSpanBytes,
            SpillBufferPool scratchPool)
        {
            long total = 0;
            int idx = 0;
            int count = sorted.Length;
            while (idx < count)
            {
                uint slotId = sorted[idx].Location;
                uint gen = sorted[idx].ChunkGeneration;
                if (supportsRangeReads)
                {
                    long rangeStart = sorted[idx].Offset;
                    long rangeEnd = rangeStart + sorted[idx].FrameBytes;
                    idx++;
                    while (idx < count && sorted[idx].Location == slotId && sorted[idx].ChunkGeneration == gen)
                    {
                        long itemStart = sorted[idx].Offset;
                        long itemEnd = itemStart + sorted[idx].FrameBytes;
                        long gap = itemStart - rangeEnd;
                        long mergedEnd = Math.Max(rangeEnd, itemEnd);
                        long mergedSpan = mergedEnd - rangeStart;
                        if (gap <= RemoteCoalesceMaxGapBytes && mergedSpan <= maxSpanBytes)
                        {
                            rangeEnd = mergedEnd;
                            idx++;
                        }
                        else
                        {
                            break;
                        }
                    }
                    total += scratchPool.GetRentBytes(checked((int)(rangeEnd - rangeStart)));
                }
                else
                {
                    int bufCursor = sorted[idx].FrameBytes;
                    uint prevOff = sorted[idx].Offset;
                    int prevLen = sorted[idx].FrameBytes;
                    idx++;
                    while (idx < count && sorted[idx].Location == slotId && sorted[idx].ChunkGeneration == gen)
                    {
                        uint off = sorted[idx].Offset;
                        int len = sorted[idx].FrameBytes;
                        if (off != prevOff || len != prevLen)
                        {
                            bufCursor = checked(bufCursor + len);
                            prevOff = off;
                            prevLen = len;
                        }
                        idx++;
                    }
                    total += scratchPool.GetRentBytes(bufCursor);
                }
            }
            return total;
        }

        private sealed class RemotePrefetchCommitWalk : ISpillCommitWalk
        {
            private const int PrefetchWindowKeys = 128;
            private const long MaxPrefetchWindowBytes = 4L * 1024 * 1024;

            private readonly SpillStore _store;
            private readonly SpillTreeHandle _handle;
            private readonly long[]? _pooledOrderedKeys;
            private readonly ReadOnlyMemory<long> _orderedKeys;
            private readonly int _keyCount;
            private readonly int _remoteStartIndex;
            private readonly Func<long, long>? _getExpectedSpillVersion;
            private readonly Dictionary<long, (long Version, long ReservedBytes, OwnedSpillBytes Bytes)> _prefetched = new();
            private long _heldReservedBytes;
            private int _windowStartIndex;
            private int _windowEndIndex;
            private bool _hadUnfetchedLocalInWindow;
            private bool _disposed;

            public RemotePrefetchCommitWalk(
                SpillStore store,
                SpillTreeHandle handle,
                long[]? pooledOrderedKeys,
                ReadOnlyMemory<long> orderedKeys,
                int remoteStartIndex,
                Func<long, long>? getExpectedSpillVersion)
            {
                _store = store;
                _handle = handle;
                _pooledOrderedKeys = pooledOrderedKeys;
                _orderedKeys = orderedKeys;
                _keyCount = orderedKeys.Length;
                _remoteStartIndex = remoteStartIndex;
                _getExpectedSpillVersion = getExpectedSpillVersion;
                _windowStartIndex = remoteStartIndex;
                _windowEndIndex = remoteStartIndex;
            }

            public ReadOnlyMemory<long> OrderedKeys => _orderedKeys;
            public bool NeedsPrepare => true;

            public bool TryTakePrefetchedOwned(long key, long expectedVersion, out OwnedSpillBytes bytes)
            {
                if (_prefetched.Remove(key, out var item))
                {
                    ReleaseHeldBytes(item.ReservedBytes);
                    if (_prefetched.Count == 0 && _heldReservedBytes > 0)
                    {
                        ReleaseHeldBytes(_heldReservedBytes);
                    }
                    if (item.Version == expectedVersion)
                    {
                        bytes = item.Bytes;
                        return true;
                    }
                    item.Bytes.Dispose();
                }
                bytes = default;
                return false;
            }

            public bool IsRemoteUncached(long key, long expectedVersion)
            {
                var remote = _store._remoteTier;
                if (_disposed || remote == null || remote.Directory.ActiveBlobCount == 0)
                {
                    return false;
                }
                lock (_handle.Table.SyncRoot)
                {
                    if (_handle.IsDisposed || _handle.IsResetting)
                    {
                        return false;
                    }
                    if (!_handle.Table.TryGet_Locked(key, out var entry) ||
                        entry.LocationKind != SpillLocationKind.RemoteBlob ||
                        entry.SpillVersion != expectedVersion)
                    {
                        return false;
                    }
                }
                _hadUnfetchedLocalInWindow = true;
                return true;
            }

            public ValueTask PrepareAsync(int nextIndex, CancellationToken cancellationToken = default)
            {
                var remote = _store._remoteTier;
                if (_disposed || remote == null || nextIndex < 0 || nextIndex >= _keyCount || remote.Directory.ActiveBlobCount == 0)
                {
                    return ValueTask.CompletedTask;
                }

                long key = _orderedKeys.Span[nextIndex];
                if (_prefetched.ContainsKey(key))
                {
                    return ValueTask.CompletedTask;
                }

                if (nextIndex >= _windowStartIndex && nextIndex < _windowEndIndex)
                {
                    if (!_hadUnfetchedLocalInWindow || !IsKeyCurrentlyRemote(key))
                    {
                        return ValueTask.CompletedTask;
                    }
                    return PrefetchWindowAsync(nextIndex, preserveExistingWindow: true, cancellationToken);
                }

                if (nextIndex < _remoteStartIndex)
                {
                    if (!IsKeyCurrentlyRemote(key))
                    {
                        return ValueTask.CompletedTask;
                    }
                    return PrefetchWindowAsync(nextIndex, preserveExistingWindow: false, cancellationToken);
                }

                return PrefetchWindowAsync(nextIndex, preserveExistingWindow: false, cancellationToken);
            }

            private bool IsKeyCurrentlyRemote(long key)
            {
                long expectedVer = -1;
                if (_getExpectedSpillVersion != null)
                {
                    expectedVer = _getExpectedSpillVersion(key);
                    if (expectedVer <= 0)
                    {
                        return false;
                    }
                }
                lock (_handle.Table.SyncRoot)
                {
                    if (_handle.IsDisposed || _handle.IsResetting)
                    {
                        return false;
                    }
                    return _handle.Table.TryGet_Locked(key, out var entry) &&
                        entry.LocationKind == SpillLocationKind.RemoteBlob &&
                        (expectedVer <= 0 || entry.SpillVersion == expectedVer);
                }
            }

            private bool TryGetSingleRemoteKeyAtStartSync(int startIndex, out long key, out long version)
            {
                key = _orderedKeys.Span[startIndex];
                version = 0;
                if (_prefetched.ContainsKey(key))
                {
                    return false;
                }
                long expectedVer = -1;
                if (_getExpectedSpillVersion != null)
                {
                    expectedVer = _getExpectedSpillVersion(key);
                    if (expectedVer <= 0)
                    {
                        return false;
                    }
                }
                lock (_handle.Table.SyncRoot)
                {
                    if (_handle.IsDisposed || _handle.IsResetting)
                    {
                        return false;
                    }
                    if (_handle.Table.TryGet_Locked(key, out var entry) &&
                        entry.LocationKind == SpillLocationKind.RemoteBlob &&
                        (expectedVer <= 0 || entry.SpillVersion == expectedVer))
                    {
                        version = expectedVer > 0 ? expectedVer : entry.SpillVersion;
                        return true;
                    }
                }
                return false;
            }

            private int CollectPrefetchWindowSync(
                int startIndex,
                int maxCount,
                bool preserveExistingWindow,
                long[] reqKeys,
                long[] reqVers,
                out int coveredEndIndex,
                out bool hadUnfetchedLocal,
                out long estimatedPoolBytes,
                out int maxSpanBytes)
            {
                long perWalkRemaining = Math.Max(0L, MaxPrefetchWindowBytes - _heldReservedBytes);
                long windowByteCap = Math.Min(perWalkRemaining, _store.GetAvailableCommitPrefetchBytes());
                var keySpan = _orderedKeys.Span;
                hadUnfetchedLocal = false;
                estimatedPoolBytes = 0;
                maxSpanBytes = (int)Math.Min(RemoteCoalesceMaxSpanBytes, Math.Max(4096L, windowByteCap));

                if (windowByteCap <= 0)
                {
                    coveredEndIndex = startIndex;
                    hadUnfetchedLocal = true;
                    return 0;
                }

                // Query expected commit versions outside handle.Table.SyncRoot so caller locks never nest inside SpillTable.
                int queryCount = 0;
                int[]? queryWalkIndices = null;
                PrefetchCandidate[]? candidates = null;
                PrefetchCandidate[]? sortedScratch = null;
                try
                {
                    if (_getExpectedSpillVersion != null)
                    {
                        queryWalkIndices = ArrayPool<int>.Shared.Rent(maxCount);
                        for (int i = 0; i < maxCount; i++)
                        {
                            long k = keySpan[startIndex + i];
                            if (preserveExistingWindow && _prefetched.ContainsKey(k))
                            {
                                continue;
                            }
                            long expectedVer = _getExpectedSpillVersion(k);
                            if (expectedVer > 0)
                            {
                                reqKeys[queryCount] = k;
                                reqVers[queryCount] = expectedVer;
                                queryWalkIndices[queryCount] = startIndex + i;
                                queryCount++;
                            }
                            else
                            {
                                // In-RAM or already-handled pending keys may still evict and offload before their turn.
                                hadUnfetchedLocal = true;
                            }
                        }
                        if (queryCount == 0)
                        {
                            coveredEndIndex = startIndex + maxCount;
                            return 0;
                        }
                    }

                    candidates = ArrayPool<PrefetchCandidate>.Shared.Rent(maxCount);
                    int candCount = 0;
                    bool isSorted = true;
                    bool supportsRangeReads = _store._remoteTier?.SupportsRangeReads ?? true;

                    lock (_handle.Table.SyncRoot)
                    {
                        if (_handle.IsDisposed || _handle.IsResetting)
                        {
                            coveredEndIndex = startIndex + maxCount;
                            return 0;
                        }
                        if (_getExpectedSpillVersion != null)
                        {
                            for (int i = 0; i < queryCount; i++)
                            {
                                long k = reqKeys[i];
                                long expectedVer = reqVers[i];
                                if (_handle.Table.TryGet_Locked(k, out var entry) && entry.SpillVersion == expectedVer)
                                {
                                    if (entry.LocationKind == SpillLocationKind.RemoteBlob)
                                    {
                                        int frameBytes = SpillLayout.ComputeRecordFrameBytes((int)entry.Length);
                                        var cand = new PrefetchCandidate(k, expectedVer, entry.Location, entry.ChunkGeneration, entry.Offset, frameBytes, queryWalkIndices![i]);
                                        if (candCount > 0 && isSorted && candidates[candCount - 1].CompareTo(cand) > 0)
                                        {
                                            isSorted = false;
                                        }
                                        candidates[candCount++] = cand;
                                    }
                                    else
                                    {
                                        hadUnfetchedLocal = true;
                                    }
                                }
                                else
                                {
                                    hadUnfetchedLocal = true;
                                }
                            }
                        }
                        else
                        {
                            for (int i = 0; i < maxCount; i++)
                            {
                                long k = keySpan[startIndex + i];
                                if (preserveExistingWindow && _prefetched.ContainsKey(k))
                                {
                                    continue;
                                }
                                if (_handle.Table.TryGet_Locked(k, out var entry))
                                {
                                    if (entry.LocationKind == SpillLocationKind.RemoteBlob)
                                    {
                                        int frameBytes = SpillLayout.ComputeRecordFrameBytes((int)entry.Length);
                                        var cand = new PrefetchCandidate(k, entry.SpillVersion, entry.Location, entry.ChunkGeneration, entry.Offset, frameBytes, startIndex + i);
                                        if (candCount > 0 && isSorted && candidates[candCount - 1].CompareTo(cand) > 0)
                                        {
                                            isSorted = false;
                                        }
                                        candidates[candCount++] = cand;
                                    }
                                    else
                                    {
                                        hadUnfetchedLocal = true;
                                    }
                                }
                                else
                                {
                                    hadUnfetchedLocal = true;
                                }
                            }
                        }
                    }

                    if (candCount == 0)
                    {
                        coveredEndIndex = startIndex + maxCount;
                        return 0;
                    }

                    int selectedCount = 0;
                    long selectedBytes = 0;
                    var scratchPool = _store._scratchPool;

                    if (isSorted)
                    {
                        // Fast O(n) path when candidates are already in (Location, Generation, Offset) order.
                        long fullBytes = ComputeSortedRemoteGroupPoolBytes(candidates.AsSpan(0, candCount), supportsRangeReads, maxSpanBytes, scratchPool);
                        if (fullBytes <= windowByteCap)
                        {
                            selectedCount = candCount;
                            selectedBytes = fullBytes;
                        }
                        else
                        {
                            for (int p = 1; p <= candCount; p++)
                            {
                                long bytes = ComputeSortedRemoteGroupPoolBytes(candidates.AsSpan(0, p), supportsRangeReads, maxSpanBytes, scratchPool);
                                if (bytes > windowByteCap)
                                {
                                    break;
                                }
                                selectedCount = p;
                                selectedBytes = bytes;
                            }
                        }
                    }
                    else
                    {
                        // Unsorted local-prefix window: sort prefixes in the exact order BuildRemoteReadGroups will rent them.
                        sortedScratch = ArrayPool<PrefetchCandidate>.Shared.Rent(candCount);
                        Array.Copy(candidates, sortedScratch, candCount);
                        Array.Sort(sortedScratch, 0, candCount);
                        long fullBytes = ComputeSortedRemoteGroupPoolBytes(sortedScratch.AsSpan(0, candCount), supportsRangeReads, maxSpanBytes, scratchPool);
                        if (fullBytes <= windowByteCap)
                        {
                            selectedCount = candCount;
                            selectedBytes = fullBytes;
                        }
                        else
                        {
                            int sortedLen = 0;
                            for (int p = 0; p < candCount; p++)
                            {
                                var next = candidates[p];
                                int insertPos = sortedLen;
                                while (insertPos > 0 && sortedScratch[insertPos - 1].CompareTo(next) > 0)
                                {
                                    sortedScratch[insertPos] = sortedScratch[insertPos - 1];
                                    insertPos--;
                                }
                                sortedScratch[insertPos] = next;
                                sortedLen++;

                                long bytes = ComputeSortedRemoteGroupPoolBytes(sortedScratch.AsSpan(0, sortedLen), supportsRangeReads, maxSpanBytes, scratchPool);
                                if (bytes > windowByteCap)
                                {
                                    break;
                                }
                                selectedCount = p + 1;
                                selectedBytes = bytes;
                            }
                        }
                    }

                    if (selectedCount < candCount)
                    {
                        coveredEndIndex = candidates[selectedCount].WalkIndex;
                        if (selectedCount == 0)
                        {
                            hadUnfetchedLocal = true;
                        }
                    }
                    else
                    {
                        coveredEndIndex = startIndex + maxCount;
                    }

                    for (int i = 0; i < selectedCount; i++)
                    {
                        reqKeys[i] = candidates[i].Key;
                        reqVers[i] = candidates[i].ExpectedVersion;
                    }
                    estimatedPoolBytes = selectedBytes;
                    return selectedCount;
                }
                finally
                {
                    if (queryWalkIndices != null) ArrayPool<int>.Shared.Return(queryWalkIndices);
                    if (candidates != null) ArrayPool<PrefetchCandidate>.Shared.Return(candidates);
                    if (sortedScratch != null) ArrayPool<PrefetchCandidate>.Shared.Return(sortedScratch);
                }
            }

            private async ValueTask PrefetchWindowAsync(int startIndex, bool preserveExistingWindow, CancellationToken cancellationToken)
            {
                if (!preserveExistingWindow)
                {
                    ClearPrefetched();
                }

                int maxCount = Math.Min(PrefetchWindowKeys, _keyCount - startIndex);
                var reqKeys = ArrayPool<long>.Shared.Rent(maxCount);
                var reqVers = ArrayPool<long>.Shared.Rent(maxCount);
                var reqBytes = ArrayPool<OwnedSpillBytes>.Shared.Rent(maxCount);
                Array.Clear(reqBytes, 0, maxCount);
                long batchReservedBytes = 0;

                try
                {
                    int reqCount = CollectPrefetchWindowSync(
                        startIndex,
                        maxCount,
                        preserveExistingWindow,
                        reqKeys,
                        reqVers,
                        out int coveredEndIndex,
                        out bool hadUnfetchedLocal,
                        out long estimatedPoolBytes,
                        out int maxSpanBytes);

                    bool reserved = reqCount > 0 && _store.TryReserveCommitPrefetchBytes(estimatedPoolBytes);
                    if (reserved)
                    {
                        batchReservedBytes = estimatedPoolBytes;
                    }
                    else
                    {
                        // When prefetch quota or scratch headroom is exhausted, fetch only the current key outside m_commitEvictLock.
                        if (TryGetSingleRemoteKeyAtStartSync(startIndex, out long singleKey, out long singleVer))
                        {
                            reqKeys[0] = singleKey;
                            reqVers[0] = singleVer;
                            await _store.ReadOwnedBatchAsync(
                                _handle,
                                reqKeys.AsMemory(0, 1),
                                reqVers.AsMemory(0, 1),
                                reqBytes,
                                cancellationToken).ConfigureAwait(false);
                            if (_disposed)
                            {
                                return;
                            }
                            if (reqBytes[0].IsValid)
                            {
                                if (_prefetched.TryGetValue(singleKey, out var old))
                                {
                                    ReleaseHeldBytes(old.ReservedBytes);
                                    old.Bytes.Dispose();
                                }
                                _prefetched[singleKey] = (singleVer, 0L, reqBytes[0]);
                                reqBytes[0] = default;
                            }
                            if (!preserveExistingWindow)
                            {
                                _windowStartIndex = startIndex;
                                _windowEndIndex = startIndex + 1;
                                _hadUnfetchedLocalInWindow = true;
                            }
                            else
                            {
                                _hadUnfetchedLocalInWindow = true;
                            }
                            return;
                        }

                        if (!preserveExistingWindow)
                        {
                            _windowStartIndex = startIndex;
                            _windowEndIndex = coveredEndIndex;
                            _hadUnfetchedLocalInWindow = hadUnfetchedLocal;
                        }
                        else
                        {
                            _hadUnfetchedLocalInWindow |= hadUnfetchedLocal;
                        }
                        return;
                    }

                    await _store.ReadOwnedBatchAsync(
                        _handle,
                        reqKeys.AsMemory(0, reqCount),
                        reqVers.AsMemory(0, reqCount),
                        reqBytes,
                        cancellationToken,
                        maxRemoteSpanBytes: maxSpanBytes).ConfigureAwait(false);

                    if (_disposed)
                    {
                        return;
                    }

                    int installedCount = 0;
                    for (int i = 0; i < reqCount; i++)
                    {
                        if (reqBytes[i].IsValid)
                        {
                            installedCount++;
                        }
                    }

                    if (installedCount > 0)
                    {
                        long perEntry = batchReservedBytes / installedCount;
                        long remainder = batchReservedBytes - (perEntry * installedCount);
                        int seen = 0;
                        for (int i = 0; i < reqCount; i++)
                        {
                            if (reqBytes[i].IsValid)
                            {
                                seen++;
                                long entryShare = seen == installedCount ? perEntry + remainder : perEntry;
                                long k = reqKeys[i];
                                if (_prefetched.TryGetValue(k, out var old))
                                {
                                    ReleaseHeldBytes(old.ReservedBytes);
                                    old.Bytes.Dispose();
                                }
                                _prefetched[k] = (reqVers[i], entryShare, reqBytes[i]);
                                reqBytes[i] = default;
                            }
                        }
                        _heldReservedBytes += batchReservedBytes;
                        batchReservedBytes = 0;
                    }

                    if (!preserveExistingWindow)
                    {
                        _windowStartIndex = startIndex;
                        _windowEndIndex = coveredEndIndex;
                        _hadUnfetchedLocalInWindow = hadUnfetchedLocal;
                    }
                    else
                    {
                        int prevEnd = _windowEndIndex;
                        _windowEndIndex = Math.Max(prevEnd, coveredEndIndex);
                        _hadUnfetchedLocalInWindow = hadUnfetchedLocal || coveredEndIndex < prevEnd;
                    }
                }
                finally
                {
                    if (batchReservedBytes > 0)
                    {
                        _store.ReleaseCommitPrefetchBytes(batchReservedBytes);
                    }
                    for (int i = 0; i < maxCount; i++)
                    {
                        reqBytes[i].Dispose();
                        reqBytes[i] = default;
                    }
                    ArrayPool<long>.Shared.Return(reqKeys);
                    ArrayPool<long>.Shared.Return(reqVers);
                    ArrayPool<OwnedSpillBytes>.Shared.Return(reqBytes);
                }
            }

            public ValueTask<OwnedSpillBytes> ReadOwnedAsync(long key, long expectedVersion)
            {
                if (TryTakePrefetchedOwned(key, expectedVersion, out var prefetched))
                {
                    return ValueTask.FromResult(prefetched);
                }
                return _handle.ReadOwnedAsync(key, expectedVersion);
            }

            private void ReleaseHeldBytes(long bytes)
            {
                if (bytes > 0)
                {
                    long toRelease = Math.Min(bytes, _heldReservedBytes);
                    if (toRelease > 0)
                    {
                        _heldReservedBytes -= toRelease;
                        _store.ReleaseCommitPrefetchBytes(toRelease);
                    }
                }
            }

            private void ClearPrefetched()
            {
                foreach (var kv in _prefetched)
                {
                    kv.Value.Bytes.Dispose();
                }
                _prefetched.Clear();
                if (_heldReservedBytes > 0)
                {
                    _store.ReleaseCommitPrefetchBytes(_heldReservedBytes);
                    _heldReservedBytes = 0;
                }
            }

            public void Dispose()
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                ClearPrefetched();
                if (_pooledOrderedKeys != null)
                {
                    ArrayPool<long>.Shared.Return(_pooledOrderedKeys);
                }
            }
        }

        internal ISpillCommitWalk CreateCommitWalk(SpillTreeHandle handle, ReadOnlyMemory<long> keys, Func<long, long>? getExpectedSpillVersion = null)
        {
            var remote = _remoteTier;
            if (remote == null)
            {
                return new DirectSpillCommitWalk(handle, keys);
            }
            if (keys.Length < 2 || remote.Directory.ActiveBlobCount == 0)
            {
                // Zero-copy walk that still coalesces outside the commit lock if pages offload to remote mid-walk.
                return new RemotePrefetchCommitWalk(this, handle, pooledOrderedKeys: null, keys, remoteStartIndex: keys.Length, getExpectedSpillVersion);
            }

            int n = keys.Length;
            long[] ordered = ArrayPool<long>.Shared.Rent(n);
            RemoteCommitOrderKey[]? remoteOrder = null;
            int localIdx = 0;
            int remoteCount = 0;
            bool handedOff = false;

            try
            {
                var span = keys.Span;
                const int TableLockChunkKeys = 256;
                for (int chunkStart = 0; chunkStart < n; chunkStart += TableLockChunkKeys)
                {
                    int chunkEnd = Math.Min(n, chunkStart + TableLockChunkKeys);
                    lock (handle.Table.SyncRoot)
                    {
                        for (int i = chunkStart; i < chunkEnd; i++)
                        {
                            long k = span[i];
                            if (handle.Table.TryGet_Locked(k, out var entry) && entry.LocationKind == SpillLocationKind.RemoteBlob)
                            {
                                remoteOrder ??= ArrayPool<RemoteCommitOrderKey>.Shared.Rent(n);
                                remoteOrder[remoteCount++] = new RemoteCommitOrderKey(k, entry.Location, entry.ChunkGeneration, entry.Offset);
                            }
                            else
                            {
                                ordered[localIdx++] = k;
                            }
                        }
                    }
                }

                if (remoteCount == 0)
                {
                    return new RemotePrefetchCommitWalk(this, handle, pooledOrderedKeys: null, keys, remoteStartIndex: keys.Length, getExpectedSpillVersion);
                }

                Array.Sort(remoteOrder!, 0, remoteCount);
                for (int i = 0; i < remoteCount; i++)
                {
                    ordered[localIdx + i] = remoteOrder![i].Key;
                }

                handedOff = true;
                return new RemotePrefetchCommitWalk(this, handle, ordered, ordered.AsMemory(0, n), localIdx, getExpectedSpillVersion);
            }
            finally
            {
                if (remoteOrder != null)
                {
                    ArrayPool<RemoteCommitOrderKey>.Shared.Return(remoteOrder);
                }
                if (!handedOff)
                {
                    ArrayPool<long>.Shared.Return(ordered);
                }
            }
        }
    }
}
