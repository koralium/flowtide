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
                    // Rent all initial scratch buffers before submitting I/O so an OOM leaves 0 in-flight reads.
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
                    // Clear pin flag before unpinning so cleanup never double-unpins on exception.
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

            public async ValueTask CompleteAsync<T>(IStateSerializer<T> serializer, T?[] results, bool allowMissing = false) where T : ICacheObject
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

                    Array.Clear(results, 0, _keyCount);
                    resultsCleared = true;

                    ThrowIfStaleOrFaulted();
                    _cancellationToken.ThrowIfCancellationRequested();

                    var chunkReads = _chunkReads!;
                    var diskReads = _diskReads!;
                    var fallbackSlots = _fallbackSlots!;
                    var keys = _keys!;

                    // Phase B2: While disk reads finish in kernel I/O or workers, deserialize zero-copy chunk hits.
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

                    // Phase B3: Drain disk reads.
                    if (_diskCount > 0)
                    {
                        if (_useOverlapped)
                        {
                            if (_nextDiskToSubmit >= _diskCount)
                            {
                                // Small batch (<= MaxBatchInFlightDiskReads): process sync completions first, then await async.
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
                                // Large batch (> MaxBatchInFlightDiskReads): sliding window keeps QD=32 in LBA order.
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
                            // Non-overlapped concurrent fallback: drain window by window across bounded worker tasks.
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

                    // Phase B4: Fallback for Run/Scatter/pin-retry entries.
                    var epochGuard = new BatchReadEpochGuard(_readEpoch, _handleIncarnation);
                    for (int i = 0; i < _fallbackCount; i++)
                    {
                        ThrowIfStaleOrFaulted();
                        _cancellationToken.ThrowIfCancellationRequested();
                        int slot = fallbackSlots[i];
                        if (allowMissing)
                        {
                            if (_store.TryReadAndDeserialize<T, BatchReadEpochGuard>(_handle, keys[slot], serializer, _removeAfterRead, out var val, epochGuard))
                            {
                                results[slot] = val;
                                ThrowIfStaleOrFaulted();
                            }
                        }
                        else
                        {
                            results[slot] = _store.ReadSyncWithEpochGuard(_handle, keys[slot], serializer, removeAfterRead: _removeAfterRead, epochGuard);
                            ThrowIfStaleOrFaulted();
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
                if (Interlocked.CompareExchange(ref _state, StateCleaning, StateOpen) != StateOpen)
                {
                    return false;
                }
                Volatile.Write(ref _workerCancel, 1);

                // Release chunks and non-in-flight disk slots immediately; defer only genuinely in-flight I/O.
                ReleaseChunksSync();
                bool hasIncompleteIo = ReleaseCompletedDiskSlotsAndCheckInFlight();
                if (!hasIncompleteIo)
                {
                    ReturnPooledArraysSync();
                    MarkDisposed();
                    return false;
                }

                // Transfer the caller's already-registered detached drain slot to the async drain task.
                _ = DrainInFlightAndCleanupDetachedAsync();
                return true;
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

            public ValueTask DisposeAsync()
            {
                int prev = Interlocked.CompareExchange(ref _state, StateCleaning, StateOpen);
                if (prev == StateOpen)
                {
                    Volatile.Write(ref _workerCancel, 1);
                    return DisposeOwnedAsync();
                }
                if (prev == StateDisposed)
                {
                    return ValueTask.CompletedTask;
                }
                // Another caller (CompleteAsync or an earlier DisposeAsync) owns cleanup; wait for completion.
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
                    // Observe every in-flight async I/O and worker error before disposing scratch buffers or unpinning tiles.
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
            int diskCount = 0;
            int chunkCount = 0;
            int fallbackCount = 0;
            bool handoffSucceeded = false;

            long readEpoch;
            int handleIncarnation;
            IRawFileTransport transport;
            SpillBatchReadOperation op;
            try
            {
                keys.Span.CopyTo(keyCopy);

                // Phase A: Resolve and pin all N entries under a single table lock, capturing a consistent
                // (readEpoch, transport, handleIncarnation) tuple atomic with ResetAfterRecovery and ResetTree.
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

                // Construct the operation BEFORE submitting any I/O so start failures observe in-flight DMA safely.
                op = new SpillBatchReadOperation(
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
            finally
            {
                if (!handoffSucceeded)
                {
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
            RegisterDetachedBatchDrain();
            try
            {
                op.SubmitInitialWindow();
                return op;
            }
            catch (Exception ex)
            {
                if (IsTerminalStorageException(ex))
                {
                    TriggerTerminalFailure(ex, readEpoch);
                }
                transferredDrainRegistration = op.AbandonOnStartFailure();
                throw;
            }
            finally
            {
                if (!transferredDrainRegistration)
                {
                    UnregisterDetachedBatchDrain();
                }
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
                if (allowMissing)
                {
                    if (TryReadAndDeserialize(handle, keys.Span[0], serializer, removeAfterRead, out var val))
                    {
                        results[0] = val;
                    }
                }
                else
                {
                    results[0] = ReadSync(handle, keys.Span[0], serializer, removeAfterRead);
                }
                return;
            }

            var op = StartBatchRead(handle, keys, cancellationToken, removeAfterRead);
            await op.CompleteAsync(serializer, results, allowMissing).ConfigureAwait(false);
        }
    }
}
