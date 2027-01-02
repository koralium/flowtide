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

using System.Buffers;
using System.Diagnostics;

namespace FlowtideDotNet.Storage.Spill
{
    internal sealed partial class SpillStore
    {
        private const int MaxOverlappedFlushChunks = 8;

        private enum PendingFlushMode : byte
        {
            None = 0,
            Packed = 1,
            Run = 2,
            ScatterFallback = 3
        }

        private enum ChunkStartOutcome : byte
        {
            CompletedInline = 0,
            StartedAsync = 1,
            DeferredCapacity = 2
        }

        private sealed class PendingChunkFlush
        {
            public SpillChunk? Chunk;
            public long FlushEpoch;
            public PendingFlushMode Mode;
            public bool ScatterPublished;
            public int TileCount;
            public readonly uint[] TileIds = new uint[SpillLayout.TilesPerChunk];
            public readonly uint[] TileGens = new uint[SpillLayout.TilesPerChunk];
            public readonly Task?[] RunTasks = new Task?[SpillLayout.TilesPerChunk];
            public SpillTreeLease? RunLease;
            public Task? WriteTask;
            public bool TilesAllocated;

            public void Reset()
            {
                Chunk = null;
                FlushEpoch = 0;
                Mode = PendingFlushMode.None;
                ScatterPublished = false;
                TileCount = 0;
                Debug.Assert(Array.TrueForAll(RunTasks, static t => t == null));
                RunLease = null;
                WriteTask = null;
                TilesAllocated = false;
            }
        }

        private struct TreeLeaseCache
        {
            private SpillTreeLease? _single;
            private int _singleHandleId;
            private int _singleIncarnation;
            private bool _hasSingle;
            private Dictionary<(int HandleId, int Incarnation), SpillTreeLease?>? _multi;

            public SpillTreeLease? GetOrAcquire(SpillTreeRegistry registry, int handleId, int incarnation)
            {
                if (_multi != null)
                {
                    var key = (handleId, incarnation);
                    if (_multi.TryGetValue(key, out var existing))
                    {
                        return existing;
                    }
                    registry.TryAcquireLease(handleId, incarnation, out var acquired);
                    _multi[key] = acquired;
                    return acquired;
                }

                if (_hasSingle)
                {
                    if (_singleHandleId == handleId && _singleIncarnation == incarnation)
                    {
                        return _single;
                    }
                    _multi = new Dictionary<(int, int), SpillTreeLease?>(4);
                    _multi[(_singleHandleId, _singleIncarnation)] = _single;
                    _single = null;
                    _hasSingle = false;
                    registry.TryAcquireLease(handleId, incarnation, out var acquired);
                    _multi[(handleId, incarnation)] = acquired;
                    return acquired;
                }

                registry.TryAcquireLease(handleId, incarnation, out _single);
                _singleHandleId = handleId;
                _singleIncarnation = incarnation;
                _hasSingle = true;
                return _single;
            }

            public void Dispose()
            {
                _single?.Dispose();
                _single = null;
                _hasSingle = false;
                if (_multi != null)
                {
                    foreach (var kvp in _multi)
                    {
                        kvp.Value?.Dispose();
                    }
                    _multi.Clear();
                    _multi = null;
                }
            }
        }

        private async Task FlusherLoopAsync()
        {
            var token = _shutdownCts.Token;
            bool drainingToLowWater = false;
            bool deferLiveUntilDrain = false;
            var deadBatch = new List<SpillChunk>(8);
            int maxInFlight = (int)Math.Clamp(_chunkPool.BudgetBytes / (4L * SpillLayout.ChunkSizeBytes), 1, MaxOverlappedFlushChunks);
            var inFlight = new List<PendingChunkFlush>(maxInFlight);
            var freeSlots = new Stack<PendingChunkFlush>(maxInFlight);
            for (int i = 0; i < maxInFlight; i++)
            {
                freeSlots.Push(new PendingChunkFlush());
            }

            // Pre-allocate caller-side Task[] arrays (lengths 2..maxInFlight+1) to avoid per-wake caller array allocations.
            var waitArrays = new Task[maxInFlight + 2][];
            for (int len = 2; len < waitArrays.Length; len++)
            {
                waitArrays[len] = new Task[len];
            }

            Task? pendingSignalWait = null;

            try
            {
                while (!token.IsCancellationRequested)
                {
                    long iterationEpoch = Volatile.Read(ref _recoveryEpoch);
                    try
                    {
                        // 1. Drain any already-completed async chunk flushes immediately (zero wait overhead).
                        bool completedAny = DrainCompletedFlushes(inFlight, freeSlots, token);
                        if (completedAny || inFlight.Count == 0)
                        {
                            deferLiveUntilDrain = false;
                        }

                        // 2. Reclaim dead sealed chunks first (0 disk I/O), and pop up to available slots of live chunks.
                        bool forceAll = Volatile.Read(ref _forceFlushAll) != 0;
                        long inUseBytes = _flushHighWaterBytes > 0 ? _chunkPool.InUseBytes : 0;

                        if (_flushHighWaterBytes > 0 && inUseBytes >= _flushHighWaterBytes)
                        {
                            drainingToLowWater = true;
                        }
                        else if (drainingToLowWater && inUseBytes <= _flushLowWaterBytes)
                        {
                            drainingToLowWater = false;
                        }

                        bool shouldFlushLive = forceAll || _flushHighWaterBytes == 0 || drainingToLowWater;
                        int effectiveMax = OnBeforeFlushChunkForTests != null ? 1 : maxInFlight;
                        deadBatch.Clear();
                        SpillChunk? nextLive = null;
                        bool queueEmpty = false;
                        long flushEpoch = 0;
                        bool recoveringSnapshot = false;
                        List<TaskCompletionSource>? idleWaiters = null;
                        Exception? idleFailure = null;
                        bool idleDisposed = false;

                        lock (_storeLock)
                        {
                            flushEpoch = _recoveryEpoch;
                            iterationEpoch = flushEpoch;
                            recoveringSnapshot = Volatile.Read(ref _recovering) != 0;

                            if (!recoveringSnapshot)
                            {
                                for (int i = _flushQueue.Count - 1; i >= 0; i--)
                                {
                                    var candidate = _flushQueue[i];
                                    if (Volatile.Read(ref candidate.ActiveWriters) == 0 && Volatile.Read(ref candidate.LiveBytes) <= 0)
                                    {
                                        _flushQueue.RemoveAt(i);
                                        candidate.State = SpillChunkState.Retired;
                                        deadBatch.Add(candidate);
                                    }
                                }
                            }

                            if (deadBatch.Count > 0)
                            {
                                _flushingCount += deadBatch.Count;
                            }
                            else if (_flushQueue.Count == 0)
                            {
                                queueEmpty = true;
                                drainingToLowWater = false;
                                if (inFlight.Count == 0)
                                {
                                    if (forceAll)
                                    {
                                        Volatile.Write(ref _forceFlushAll, 0);
                                    }
                                    if (_flushingCount == 0 && _flushIdleWaiters != null && _flushIdleWaiters.Count > 0)
                                    {
                                        // Capture waiters atomically in the same lock acquisition where queueEmpty is observed
                                        // and _forceFlushAll is cleared, preventing FlushAllAsync hangs if another thread
                                        // seals a live chunk below high-water immediately afterwards (F6).
                                        idleWaiters = _flushIdleWaiters;
                                        _flushIdleWaiters = null;
                                        idleFailure = Volatile.Read(ref _terminalFailure);
                                        idleDisposed = Volatile.Read(ref _disposed) != 0;
                                    }
                                }
                            }
                            else if (shouldFlushLive && !recoveringSnapshot && !deferLiveUntilDrain && inFlight.Count < effectiveMax)
                            {
                                nextLive = _flushQueue[0];
                                _flushQueue.RemoveAt(0);
                                nextLive.State = SpillChunkState.Flushing;
                                _flushingCount++;
                            }
                        }

                        if (deadBatch.Count > 0)
                        {
                            if (ReclaimDeadBatch(deadBatch, flushEpoch, token))
                            {
                                break;
                            }
                            continue;
                        }

                        if (nextLive != null)
                        {
                            bool startedAsync = false;
                            bool deferredHandled = false;
                            bool canceled = false;
                            PendingChunkFlush? slot = null;
                            try
                            {
                                if (Volatile.Read(ref _terminalFailure) != null ||
                                    Volatile.Read(ref _recoveryEpoch) != flushEpoch ||
                                    Volatile.Read(ref _recovering) != 0)
                                {
                                    nextLive.State = SpillChunkState.Retired;
                                    RetireChunk(nextLive);
                                }
                                else
                                {
                                    slot = freeSlots.Pop();
                                    var startResult = await TryStartChunkFlushAsync(
                                        nextLive,
                                        flushEpoch,
                                        slot,
                                        hasInFlightWrites: inFlight.Count > 0,
                                        token).ConfigureAwait(false);

                                    if (startResult.Outcome == ChunkStartOutcome.StartedAsync)
                                    {
                                        inFlight.Add(slot);
                                        slot = null;
                                        startedAsync = true;
                                    }
                                    else if (startResult.Outcome == ChunkStartOutcome.DeferredCapacity)
                                    {
                                        slot.Reset();
                                        freeSlots.Push(slot);
                                        slot = null;
                                        deferLiveUntilDrain = true;

                                        bool retireDeferred = false;
                                        lock (_storeLock)
                                        {
                                            if (_recoveryEpoch == flushEpoch &&
                                                Volatile.Read(ref _recovering) == 0 &&
                                                Volatile.Read(ref _disposed) == 0 &&
                                                Volatile.Read(ref _terminalFailure) == null)
                                            {
                                                nextLive.State = SpillChunkState.Sealed;
                                                _flushQueue.Insert(0, nextLive);
                                            }
                                            else
                                            {
                                                retireDeferred = true;
                                            }
                                            DecrementFlushingCount_Locked();
                                        }
                                        deferredHandled = true;
                                        if (retireDeferred)
                                        {
                                            nextLive.State = SpillChunkState.Retired;
                                            RetireChunk(nextLive);
                                        }
                                        OnDeferredCapacityForTests?.Invoke();
                                    }
                                    else
                                    {
                                        slot.Reset();
                                        freeSlots.Push(slot);
                                        slot = null;
                                        if (startResult.FlushedLive && Volatile.Read(ref _terminalFailure) == null && Volatile.Read(ref _recovering) == 0)
                                        {
                                            // Notify collector/remote BEFORE DecrementFlushingCount_Locked so IdleDeepClean
                                            // cannot observe _flushingCount == 0 and park before OnLocalTilesChanged runs.
                                            TryTriggerBackgroundCollectionSafe(flushEpoch);
                                            _remoteTier?.OnLocalTilesChanged();
                                        }
                                    }
                                }
                            }
                            catch (OperationCanceledException) when (token.IsCancellationRequested)
                            {
                                canceled = true;
                                if (slot != null)
                                {
                                    slot.Reset();
                                    freeSlots.Push(slot);
                                    slot = null;
                                }
                                nextLive.State = SpillChunkState.Retired;
                                RetireChunk(nextLive);
                            }
                            catch (Exception ex)
                            {
                                if (slot != null)
                                {
                                    slot.Reset();
                                    freeSlots.Push(slot);
                                    slot = null;
                                }
                                if (Volatile.Read(ref _recoveryEpoch) == flushEpoch && Volatile.Read(ref _recovering) == 0)
                                {
                                    TriggerTerminalFailure(ex, flushEpoch);
                                }
                                nextLive.State = SpillChunkState.Retired;
                                RetireChunk(nextLive);
                            }
                            finally
                            {
                                if (!startedAsync && !deferredHandled)
                                {
                                    bool flushingNowZero;
                                    lock (_storeLock)
                                    {
                                        flushingNowZero = DecrementFlushingCount_Locked();
                                    }
                                    if (flushingNowZero)
                                    {
                                        OnAfterFlushingCountZeroForTests?.Invoke();
                                    }
                                }
                            }

                            if (canceled)
                            {
                                break;
                            }
                            continue;
                        }

                        if (completedAny && inFlight.Count > 0)
                        {
                            // A slot just freed while other writes remain in flight; loop immediately to drain any newly
                            // completed writes or submit newly queued chunks before awaiting. (Never skip Step 4 when
                            // inFlight.Count == 0, because idleWaiters may have been atomically captured in Step 2.)
                            continue;
                        }

                        // 3. If writes are in flight, wait for ANY one to complete — and if capacity remains to overlap
                        //    additional chunks, also wake on _flusherSignal so newly sealed chunks join the window immediately.
                        if (inFlight.Count > 0)
                        {
                            bool canAcceptMore = !recoveringSnapshot &&
                                !deferLiveUntilDrain &&
                                inFlight.Count < effectiveMax &&
                                Volatile.Read(ref _terminalFailure) == null;

                            if (canAcceptMore)
                            {
                                Volatile.Write(ref _flusherSignalPending, 0);
                                if (HasWakeableQueueWork(drainingToLowWater))
                                {
                                    continue;
                                }
                                pendingSignalWait ??= _flusherSignal.WaitAsync(token);
                                int totalCount = inFlight.Count + 1;
                                var tasks = waitArrays[totalCount];
                                for (int i = 0; i < inFlight.Count; i++)
                                {
                                    tasks[i] = inFlight[i].WriteTask!;
                                }
                                tasks[inFlight.Count] = pendingSignalWait;
                                try
                                {
                                    await Task.WhenAny(tasks).ConfigureAwait(false);
                                }
                                catch
                                {
                                    // Individual faults/cancellations are observed below and in DrainCompletedFlushes.
                                }
                                finally
                                {
                                    Array.Clear(tasks, 0, totalCount);
                                }

                                if (pendingSignalWait.IsCompleted)
                                {
                                    bool signalCanceled = pendingSignalWait.IsCanceled;
                                    try
                                    {
                                        await pendingSignalWait.ConfigureAwait(false);
                                    }
                                    catch (OperationCanceledException) when (token.IsCancellationRequested)
                                    {
                                        signalCanceled = true;
                                    }
                                    catch
                                    {
                                        // Ignore spurious signal-wait failures and re-check loop state
                                    }
                                    pendingSignalWait = null;
                                    if (signalCanceled && token.IsCancellationRequested)
                                    {
                                        break;
                                    }
                                }
                                continue;
                            }

                            if (inFlight.Count == 1)
                            {
                                try
                                {
                                    await inFlight[0].WriteTask!.ConfigureAwait(false);
                                }
                                catch
                                {
                                    // Observed in DrainCompletedFlushes.
                                }
                            }
                            else
                            {
                                int count = inFlight.Count;
                                var tasks = waitArrays[count];
                                for (int i = 0; i < count; i++)
                                {
                                    tasks[i] = inFlight[i].WriteTask!;
                                }
                                try
                                {
                                    await Task.WhenAny(tasks).ConfigureAwait(false);
                                }
                                catch
                                {
                                    // Individual task faults are observed in DrainCompletedFlushes.
                                }
                                finally
                                {
                                    Array.Clear(tasks, 0, count);
                                }
                            }
                            continue;
                        }

                        // 4. Completely idle: notify flush waiters and wait asynchronously on signal.
                        if (queueEmpty)
                        {
                            OnAfterFlushQueueEmptyBeforeNotifyForTests?.Invoke();
                            if (idleWaiters != null)
                            {
                                CompleteFlushIdleWaiters(idleWaiters, idleFailure, idleDisposed);
                            }
                            NotifyFlushIdleWaiters();
                        }

                        Volatile.Write(ref _flusherSignalPending, 0);
                        if (HasWakeableQueueWork(drainingToLowWater))
                        {
                            continue;
                        }

                        try
                        {
                            Task waitTask = pendingSignalWait ?? _flusherSignal.WaitAsync(token);
                            pendingSignalWait = null;
                            await waitTask.ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                    }
                    catch (OperationCanceledException) when (token.IsCancellationRequested)
                    {
                        break;
                    }
                    catch (Exception ex)
                    {
                        // Keep the async flusher loop alive across unexpected faults so ResetAfterRecovery can always resume.
                        if (Volatile.Read(ref _recoveryEpoch) == iterationEpoch && Volatile.Read(ref _recovering) == 0)
                        {
                            TriggerTerminalFailure(ex, iterationEpoch);
                        }
                    }
                }
            }
            finally
            {
                // Always await every in-flight kernel write FIRST before returning so Dispose() never frees
                // a chunk buffer or transport handle underneath an active IOCP DMA transfer.
                for (int i = 0; i < inFlight.Count; i++)
                {
                    var slot = inFlight[i];
                    try
                    {
                        if (slot.WriteTask != null)
                        {
                            await slot.WriteTask.ConfigureAwait(false);
                        }
                    }
                    catch
                    {
                        // Observed in CompletePendingChunkFlush.
                    }
                    long slotEpoch = slot.FlushEpoch;
                    try
                    {
                        CompletePendingChunkFlush(slot, token, notifyAfterFlush: false);
                    }
                    catch (Exception ex)
                    {
                        if (Volatile.Read(ref _recoveryEpoch) == slotEpoch && Volatile.Read(ref _recovering) == 0)
                        {
                            TriggerTerminalFailure(ex, slotEpoch);
                        }
                    }
                    finally
                    {
                        slot.Reset();
                    }
                }
                inFlight.Clear();

                // Observe any pending signal wait only when shutdown canceled it or it already completed.
                if (pendingSignalWait != null && (token.IsCancellationRequested || pendingSignalWait.IsCompleted))
                {
                    try
                    {
                        await pendingSignalWait.ConfigureAwait(false);
                    }
                    catch
                    {
                        // Observe shutdown cancellation or disposal of pending signal wait
                    }
                    pendingSignalWait = null;
                }

                NotifyFlushIdleWaiters();
            }
        }

        internal bool HasWakeableQueueWork(bool drainingToLowWater)
        {
            bool forceNow = Volatile.Read(ref _forceFlushAll) != 0;
            long inUseNow = _flushHighWaterBytes > 0 ? _chunkPool.InUseBytes : 0;
            lock (_storeLock)
            {
                if (Volatile.Read(ref _recovering) != 0 || _flushQueue.Count == 0)
                {
                    return false;
                }
                if (forceNow || _flushHighWaterBytes == 0 || drainingToLowWater || inUseNow >= _flushHighWaterBytes)
                {
                    return true;
                }
                for (int i = 0; i < _flushQueue.Count; i++)
                {
                    var candidate = _flushQueue[i];
                    if (Volatile.Read(ref candidate.ActiveWriters) == 0 && Volatile.Read(ref candidate.LiveBytes) <= 0)
                    {
                        return true;
                    }
                }
                return false;
            }
        }

        private bool ReclaimDeadBatch(List<SpillChunk> deadBatch, long flushEpoch, CancellationToken token)
        {
            int deadCount = deadBatch.Count;
            int retired = 0;
            bool canceled = false;
            try
            {
                for (int i = 0; i < deadCount; i++)
                {
                    var dead = deadBatch[i];
                    OnBeforeFlushChunkForTests?.Invoke(dead);
                    Interlocked.Increment(ref _skippedDeadChunksTotal);
                    RetireChunk(dead);
                    retired = i + 1;
                }
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                canceled = true;
            }
            catch (Exception ex)
            {
                TriggerTerminalFailure(ex, flushEpoch);
            }
            finally
            {
                for (int i = retired; i < deadCount; i++)
                {
                    RetireChunk(deadBatch[i]);
                }
                deadBatch.Clear();
                lock (_storeLock)
                {
                    DecrementFlushingCount_Locked(deadCount);
                }
            }
            return canceled;
        }

        private bool PrepareChunkForFlush(SpillChunk chunk, long flushEpoch, CancellationToken ct)
        {
            while (Volatile.Read(ref chunk.ActiveWriters) > 0)
            {
                ct.ThrowIfCancellationRequested();
                if (Volatile.Read(ref _recoveryEpoch) != flushEpoch || Volatile.Read(ref _recovering) != 0)
                {
                    chunk.State = SpillChunkState.Retired;
                    RetireChunk(chunk);
                    return false;
                }
                Thread.Yield();
            }

            OnBeforeFlushChunkForTests?.Invoke(chunk);

            if (Volatile.Read(ref _recoveryEpoch) != flushEpoch ||
                Volatile.Read(ref _recovering) != 0 ||
                Volatile.Read(ref _terminalFailure) != null)
            {
                chunk.State = SpillChunkState.Retired;
                RetireChunk(chunk);
                return false;
            }

            long liveBytes = Volatile.Read(ref chunk.LiveBytes);
            if (liveBytes <= 0)
            {
                Interlocked.Increment(ref _skippedDeadChunksTotal);
                chunk.State = SpillChunkState.Retired;
                RetireChunk(chunk);
                return false;
            }

            return true;
        }

        private void TryTriggerBackgroundCollectionSafe(long expectedEpoch)
        {
            try
            {
                MaybeTriggerBackgroundCollection();
            }
            catch (OperationCanceledException) when (_shutdownCts.IsCancellationRequested)
            {
            }
            catch (Exception ex)
            {
                if (Volatile.Read(ref _recoveryEpoch) == expectedEpoch && Volatile.Read(ref _recovering) == 0)
                {
                    TriggerTerminalFailure(ex, expectedEpoch);
                }
            }
        }

        private bool TryReserveTilesWhileInFlight(int tileCount)
        {
            try
            {
                return _tileAllocator.TryReserveTiles(
                    tileCount,
                    useEmergencyReserve: false,
                    unusedReservedReturnHint: GetPendingTransientTileHint()) == SpillTileReservationOutcome.Reserved;
            }
            catch (SpillCapacityException)
            {
                // In-flight chunks still hold unpublished Reserved tiles (which may return or become compactable
                // upon drain); defer instead of declaring premature MaxLocalDiskBytes/MetadataBytes exhaustion.
                return false;
            }
        }

        private bool CanPublishForEpoch(long flushEpoch)
            => Volatile.Read(ref _recoveryEpoch) == flushEpoch &&
               Volatile.Read(ref _recovering) == 0 &&
               Volatile.Read(ref _disposed) == 0 &&
               Volatile.Read(ref _terminalFailure) == null;

        private void AbortReservedTileWithHook(uint tileId, uint tileGen)
        {
            OnBeforeAbortReservedTileForTests?.Invoke(tileId);
            _tileAllocator.AbortReservedTile(tileId, tileGen);
        }

        private readonly record struct ChunkStartResult(ChunkStartOutcome Outcome, bool FlushedLive);

        private bool DrainCompletedFlushes(List<PendingChunkFlush> inFlight, Stack<PendingChunkFlush> freeSlots, CancellationToken token)
        {
            bool completedAny = false;
            for (int i = inFlight.Count - 1; i >= 0; i--)
            {
                var slot = inFlight[i];
                if (slot.WriteTask != null && slot.WriteTask.IsCompleted)
                {
                    inFlight.RemoveAt(i);
                    long slotEpoch = slot.FlushEpoch;
                    try
                    {
                        CompletePendingChunkFlush(slot, token, notifyAfterFlush: true);
                    }
                    catch (Exception ex)
                    {
                        if (Volatile.Read(ref _recoveryEpoch) == slotEpoch && Volatile.Read(ref _recovering) == 0)
                        {
                            TriggerTerminalFailure(ex, slotEpoch);
                        }
                    }
                    finally
                    {
                        slot.Reset();
                        freeSlots.Push(slot);
                    }
                    completedAny = true;
                }
            }
            return completedAny;
        }

        private ValueTask<ChunkStartResult> TryStartChunkFlushAsync(
            SpillChunk chunk,
            long flushEpoch,
            PendingChunkFlush slot,
            bool hasInFlightWrites,
            CancellationToken ct)
        {
            if (!PrepareChunkForFlush(chunk, flushEpoch, ct))
            {
                return ValueTask.FromResult(new ChunkStartResult(ChunkStartOutcome.CompletedInline, FlushedLive: false));
            }

            if (chunk.RecordClass == SpillRecordClass.Packed)
            {
                return TryStartPackedChunkFlushAsync(chunk, flushEpoch, slot, hasInFlightWrites, ct);
            }
            return TryStartRunChunkFlushAsync(chunk, flushEpoch, slot, hasInFlightWrites, ct);
        }

        private async ValueTask<ChunkStartResult> TryStartPackedChunkFlushAsync(
            SpillChunk chunk,
            long flushEpoch,
            PendingChunkFlush slot,
            bool hasInFlightWrites,
            CancellationToken ct)
        {
            int tileCount = chunk.UsedTileCount;
            Debug.Assert(tileCount >= 1 && tileCount <= SpillLayout.TilesPerChunk);

            if (hasInFlightWrites)
            {
                // Avoid blocking or declaring false capacity exhaustion while in-flight chunks hold unpublished Reserved tiles.
                if (!TryReserveTilesWhileInFlight(tileCount))
                {
                    return new ChunkStartResult(ChunkStartOutcome.DeferredCapacity, FlushedLive: false);
                }
            }
            else
            {
                var outcome = await ReserveTilesForBackgroundFlushAsync(tileCount, ct).ConfigureAwait(false);
                if (outcome != SpillTileReservationOutcome.Reserved)
                {
                    throw new SpillCapacityException(
                        "MaxLocalDiskBytes",
                        (long)tileCount * SpillLayout.TileSizeBytes,
                        _tileAllocator.MaxDiskBytes);
                }
            }

            if (!_tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, slot.TileIds.AsSpan(0, tileCount), slot.TileGens.AsSpan(0, tileCount), requireContiguous: false, preferredPlacementClass: (int)chunk.PlacementClass))
            {
                _tileAllocator.ReleaseReservedTiles(tileCount);
                throw new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes);
            }

            bool tilesOwnedLocally = true;
            try
            {
                chunk.WritePackedTileHeaders();
                uint maxTile = slot.TileIds[0];
                bool allContiguous = true;
                for (int t = 1; t < tileCount; t++)
                {
                    if (slot.TileIds[t] > maxTile) maxTile = slot.TileIds[t];
                    if (slot.TileIds[t] != slot.TileIds[0] + (uint)t) allContiguous = false;
                }
                EnsureFileLengthForTile(maxTile);

                var transport = Volatile.Read(ref _transport);
                ValueTask writeVt = allContiguous
                    ? RawTransferHelper.WriteExactAsync(
                        transport,
                        SpillLayout.TileOffset(slot.TileIds[0]),
                        chunk.Buffer.Memory.Slice(0, tileCount * SpillLayout.TileSizeBytes),
                        ct)
                    : WritePackedTileRunsAsync(transport, chunk.Buffer.Memory, slot.TileIds, tileCount, slot.RunTasks, ct);

                if (writeVt.IsCompletedSuccessfully)
                {
                    writeVt.GetAwaiter().GetResult();
                    bool flushedLive = false;
                    if (CanPublishForEpoch(flushEpoch))
                    {
                        tilesOwnedLocally = false;
                        PublishPackedTilesAndMoveEntries(chunk, slot.TileIds.AsSpan(0, tileCount), slot.TileGens.AsSpan(0, tileCount), tileCount);
                        Interlocked.Increment(ref _flushedChunksTotal);
                        flushedLive = true;
                    }
                    chunk.State = SpillChunkState.Retired;
                    RetireChunk(chunk);
                    return new ChunkStartResult(ChunkStartOutcome.CompletedInline, FlushedLive: flushedLive);
                }

                slot.Chunk = chunk;
                slot.FlushEpoch = flushEpoch;
                slot.Mode = PendingFlushMode.Packed;
                slot.ScatterPublished = false;
                slot.TileCount = tileCount;
                slot.WriteTask = writeVt.AsTask();
                slot.TilesAllocated = true;
                tilesOwnedLocally = false;
                return new ChunkStartResult(ChunkStartOutcome.StartedAsync, FlushedLive: false);
            }
            finally
            {
                if (tilesOwnedLocally)
                {
                    for (int t = 0; t < tileCount; t++)
                    {
                        AbortReservedTileWithHook(slot.TileIds[t], slot.TileGens[t]);
                    }
                }
            }
        }

        internal static async ValueTask WritePackedTileRunsAsync(
            IRawFileTransport transport,
            ReadOnlyMemory<byte> chunkMem,
            uint[] tileIds,
            int tileCount,
            Task?[] runTasksScratch,
            CancellationToken ct)
        {
            int pendingCount = 0;
            Exception? firstError = null;
            try
            {
                int tIdx = 0;
                while (tIdx < tileCount)
                {
                    int runLen = 1;
                    while (tIdx + runLen < tileCount && tileIds[tIdx + runLen] == tileIds[tIdx] + (uint)runLen)
                    {
                        runLen++;
                    }
                    int runStart = tIdx;
                    tIdx += runLen;
                    var srcMem = chunkMem.Slice(runStart * SpillLayout.TileSizeBytes, runLen * SpillLayout.TileSizeBytes);
                    try
                    {
                        ValueTask vt = RawTransferHelper.WriteExactAsync(transport, SpillLayout.TileOffset(tileIds[runStart]), srcMem, ct);
                        if (vt.IsCompleted)
                        {
                            vt.GetAwaiter().GetResult();
                        }
                        else
                        {
                            runTasksScratch[pendingCount++] = vt.AsTask();
                        }
                    }
                    catch (Exception ex)
                    {
                        firstError ??= ex;
                        break;
                    }
                }
            }
            finally
            {
                // Always await every submitted overlapped write before returning so chunk memory is never retired during active DMA.
                for (int i = 0; i < pendingCount; i++)
                {
                    var task = runTasksScratch[i]!;
                    runTasksScratch[i] = null;
                    try
                    {
                        await task.ConfigureAwait(false);
                    }
                    catch (Exception ex)
                    {
                        firstError ??= ex;
                    }
                }
            }

            if (firstError != null)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(firstError).Throw();
            }
        }

        private async ValueTask<ChunkStartResult> TryStartRunChunkFlushAsync(
            SpillChunk chunk,
            long flushEpoch,
            PendingChunkFlush slot,
            bool hasInFlightWrites,
            CancellationToken ct)
        {
            int tileCount = chunk.UsedTileCount;
            Debug.Assert(tileCount >= 2 && tileCount <= SpillLayout.TilesPerChunk);

            if (!_treeRegistry.TryAcquireLease(chunk.RunHandleId, chunk.RunIncarnation, out var lease) || lease == null)
            {
                Interlocked.Increment(ref _skippedDeadChunksTotal);
                chunk.State = SpillChunkState.Retired;
                RetireChunk(chunk);
                return new ChunkStartResult(ChunkStartOutcome.CompletedInline, FlushedLive: false);
            }

            bool leaseOwnedLocally = true;
            bool tilesOwnedLocally = false;
            try
            {
                if (!lease.Table.TryGet(chunk.RunPageId, out var current) ||
                    current.SpillVersion != chunk.RunSpillVersion ||
                    current.LocationKind != SpillLocationKind.Chunk ||
                    current.Location != chunk.ChunkId ||
                    current.ChunkGeneration != chunk.Generation)
                {
                    Interlocked.Increment(ref _skippedDeadChunksTotal);
                    chunk.State = SpillChunkState.Retired;
                    RetireChunk(chunk);
                    return new ChunkStartResult(ChunkStartOutcome.CompletedInline, FlushedLive: false);
                }

                if (hasInFlightWrites)
                {
                    if (!TryReserveTilesWhileInFlight(tileCount))
                    {
                        return new ChunkStartResult(ChunkStartOutcome.DeferredCapacity, FlushedLive: false);
                    }
                }
                else
                {
                    var outcome = await ReserveTilesForBackgroundFlushAsync(tileCount, ct).ConfigureAwait(false);
                    if (outcome != SpillTileReservationOutcome.Reserved)
                    {
                        throw new SpillCapacityException(
                            "MaxLocalDiskBytes",
                            (long)tileCount * SpillLayout.TileSizeBytes,
                            _tileAllocator.MaxDiskBytes,
                            chunk.RunPageId);
                    }
                }

                bool isContiguous = _tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, slot.TileIds.AsSpan(0, tileCount), slot.TileGens.AsSpan(0, tileCount), requireContiguous: true, preferredPlacementClass: (int)chunk.PlacementClass);
                if (!isContiguous)
                {
                    if (!_tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, slot.TileIds.AsSpan(0, tileCount), slot.TileGens.AsSpan(0, tileCount), requireContiguous: false, preferredPlacementClass: (int)chunk.PlacementClass))
                    {
                        _tileAllocator.ReleaseReservedTiles(tileCount);
                        throw new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes, chunk.RunPageId);
                    }

                    // Fragmented disk fallback: convert Run seamlessly into Scatter asynchronously on this slot.
                    slot.Chunk = chunk;
                    slot.FlushEpoch = flushEpoch;
                    slot.Mode = PendingFlushMode.ScatterFallback;
                    slot.ScatterPublished = false;
                    slot.TileCount = tileCount;
                    slot.RunLease = null;
                    slot.TilesAllocated = false;
                    leaseOwnedLocally = false;
                    slot.WriteTask = FlushRunChunkAsScatterAsync(chunk, lease, slot, tileCount, flushEpoch, ct);
                    return new ChunkStartResult(ChunkStartOutcome.StartedAsync, FlushedLive: false);
                }
                tilesOwnedLocally = true;

                EnsureFileLengthForTile(slot.TileIds[tileCount - 1]);
                var transport = Volatile.Read(ref _transport);
                var writeVt = RawTransferHelper.WriteExactAsync(
                    transport,
                    SpillLayout.TileOffset(slot.TileIds[0]),
                    chunk.Buffer.Memory.Slice(0, tileCount * SpillLayout.TileSizeBytes),
                    ct);

                if (writeVt.IsCompletedSuccessfully)
                {
                    writeVt.GetAwaiter().GetResult();
                    bool flushedLive = false;
                    if (CanPublishForEpoch(flushEpoch))
                    {
                        tilesOwnedLocally = false;
                        PublishRunTilesAndMoveEntry(chunk, lease, slot.TileIds.AsSpan(0, tileCount), slot.TileGens.AsSpan(0, tileCount), tileCount);
                        Interlocked.Increment(ref _flushedChunksTotal);
                        flushedLive = true;
                    }
                    chunk.State = SpillChunkState.Retired;
                    RetireChunk(chunk);
                    return new ChunkStartResult(ChunkStartOutcome.CompletedInline, FlushedLive: flushedLive);
                }

                slot.Chunk = chunk;
                slot.FlushEpoch = flushEpoch;
                slot.Mode = PendingFlushMode.Run;
                slot.ScatterPublished = false;
                slot.TileCount = tileCount;
                slot.RunLease = lease;
                slot.WriteTask = writeVt.AsTask();
                slot.TilesAllocated = true;
                tilesOwnedLocally = false;
                leaseOwnedLocally = false;
                return new ChunkStartResult(ChunkStartOutcome.StartedAsync, FlushedLive: false);
            }
            finally
            {
                try
                {
                    if (tilesOwnedLocally)
                    {
                        for (int t = 0; t < tileCount; t++)
                        {
                            AbortReservedTileWithHook(slot.TileIds[t], slot.TileGens[t]);
                        }
                    }
                }
                finally
                {
                    if (leaseOwnedLocally)
                    {
                        lease.Dispose();
                    }
                }
            }
        }

        private async Task FlushRunChunkAsScatterAsync(
            SpillChunk chunk,
            SpillTreeLease lease,
            PendingChunkFlush slot,
            int tileCount,
            long flushEpoch,
            CancellationToken ct)
        {
            uint scatterId = 0;
            uint scatterGen = 0;
            bool scatterCreated = false;
            int publishedCount = 0;
            bool moved = false;
            try
            {
                while (true)
                {
                    if (_scatterRegistry.TryCreate(slot.TileIds.AsSpan(0, tileCount), out scatterId, out scatterGen, chunk.RunPageId))
                    {
                        scatterCreated = true;
                        break;
                    }
                    ct.ThrowIfCancellationRequested();
                    if (Volatile.Read(ref _recoveryEpoch) != flushEpoch || Volatile.Read(ref _recovering) != 0)
                    {
                        return;
                    }
                    ThrowIfDisposedOrFaultedOrRecovering();
                    await Task.Delay(5, ct).ConfigureAwait(false);
                }

                uint maxTile = slot.TileIds[0];
                for (int t = 1; t < tileCount; t++)
                {
                    if (slot.TileIds[t] > maxTile) maxTile = slot.TileIds[t];
                }
                EnsureFileLengthForTile(maxTile);

                if (!_scratchPool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: true, out var tileScratch))
                {
                    throw new SpillCapacityException("ScratchBytes", SpillLayout.TileSizeBytes, _scratchPool.BudgetBytes, chunk.RunPageId);
                }
                try
                {
                    var transport = Volatile.Read(ref _transport);
                    int remaining = chunk.RunPayloadLength;
                    for (int t = 0; t < tileCount; t++)
                    {
                        int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remaining);
                        FormatScatterPartTile(chunk, tileScratch.Span, t, tileCount, partLen);
                        await RawTransferHelper.WriteExactAsync(
                            transport,
                            SpillLayout.TileOffset(slot.TileIds[t]),
                            tileScratch.Memory.Slice(0, SpillLayout.TileSizeBytes),
                            ct).ConfigureAwait(false);
                        remaining -= partLen;
                    }
                }
                finally
                {
                    tileScratch.Dispose();
                }

                if (!CanPublishForEpoch(flushEpoch))
                {
                    return;
                }

                int rem2 = chunk.RunPayloadLength;
                for (int t = 0; t < tileCount; t++)
                {
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, rem2);
                    _tileAllocator.PublishTile(slot.TileIds[t], SpillTileKind.ScatterPart, chunk.PlacementClass, SpillLayout.ComputeRecordFrameBytes(partLen), slot.TileGens[t], 1, isScatterHead: t == 0);
                    publishedCount++;
                    rem2 -= partLen;
                }

                var newEntry = SpillTableEntry.Create(
                    chunk.RunPageId,
                    chunk.RunSpillVersion,
                    SpillLocationKind.Scatter,
                    scatterId,
                    scatterGen,
                    (uint)chunk.RunPayloadLength,
                    SpillRecordClass.Scatter,
                    chunk.PlacementClass);

                moved = lease.Table.TryConditionalMove(
                    chunk.RunPageId,
                    chunk.RunSpillVersion,
                    SpillLocationKind.Chunk,
                    chunk.ChunkId,
                    expectedOffset: 0,
                    in newEntry,
                    expectedChunkGeneration: chunk.Generation);

                if (moved)
                {
                    scatterCreated = false;
                }
                else
                {
                    _scatterRegistry.Release(scatterId, scatterGen, tid => _tileAllocator.ReleaseExclusiveTile(tid));
                    scatterCreated = false;
                }

                Interlocked.Increment(ref _scatterFallbackRunsTotal);
                Interlocked.Increment(ref _flushedChunksTotal);
                slot.ScatterPublished = true;
            }
            finally
            {
                try
                {
                    if (!slot.ScatterPublished)
                    {
                        CleanupUnpublishedScatter(slot.TileIds.AsSpan(0, tileCount), slot.TileGens.AsSpan(0, tileCount), scatterCreated, scatterId, scatterGen, publishedCount, moved);
                    }
                }
                finally
                {
                    lease.Dispose();
                }
            }
        }

        private static void FormatScatterPartTile(SpillChunk chunk, Span<byte> scratchSpan, int tileIndex, int tileCount, int partLen)
        {
            int usedBytes = SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize + partLen;
            var dstTile = scratchSpan.Slice(0, SpillLayout.TileSizeBytes);
            new SpillTileHeader(SpillTileKind.ScatterPart, chunk.PlacementClass, 1, usedBytes).WriteTo(dstTile);
            new SpillPartHeader(chunk.RunHandleId, chunk.RunIncarnation, chunk.RunPageId, chunk.RunSpillVersion, partLen, (ushort)tileIndex, (ushort)tileCount)
                .WriteTo(dstTile.Slice(SpillLayout.TileHeaderSize));
            chunk.Buffer.Span.Slice(tileIndex * SpillLayout.TileSizeBytes + SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize, partLen)
                .CopyTo(dstTile.Slice(SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize, partLen));
            if (usedBytes < SpillLayout.TileSizeBytes)
            {
                dstTile.Slice(usedBytes).Clear();
            }
        }

        private void CleanupUnpublishedScatter(
            ReadOnlySpan<uint> ids,
            ReadOnlySpan<uint> gens,
            bool scatterCreated,
            uint scatterId,
            uint scatterGen,
            int publishedCount,
            bool moved,
            bool releaseTilesViaScatterRegistry = true)
        {
            int tileCount = ids.Length;
            if (scatterCreated && !moved)
            {
                if (releaseTilesViaScatterRegistry && publishedCount == tileCount)
                {
                    _scatterRegistry.Release(scatterId, scatterGen, tid => _tileAllocator.ReleaseExclusiveTile(tid));
                }
                else
                {
                    _scatterRegistry.Release(scatterId, scatterGen, onFreeTile: null);
                    for (int t = 0; t < publishedCount; t++)
                    {
                        _tileAllocator.ReleaseExclusiveTile(ids[t], gens[t]);
                    }
                    for (int t = publishedCount; t < tileCount; t++)
                    {
                        AbortReservedTileWithHook(ids[t], gens[t]);
                    }
                }
            }
            else if (!scatterCreated && !moved)
            {
                for (int t = 0; t < publishedCount; t++)
                {
                    _tileAllocator.ReleaseExclusiveTile(ids[t], gens[t]);
                }
                for (int t = publishedCount; t < tileCount; t++)
                {
                    AbortReservedTileWithHook(ids[t], gens[t]);
                }
            }
        }

        private void CompletePendingChunkFlush(PendingChunkFlush slot, CancellationToken token, bool notifyAfterFlush)
        {
            var chunk = slot.Chunk!;
            var writeTask = slot.WriteTask!;
            bool flushedLive = false;
            bool epochValid = Volatile.Read(ref _recoveryEpoch) == slot.FlushEpoch && Volatile.Read(ref _recovering) == 0;
            try
            {
                if (writeTask.IsFaulted)
                {
                    Exception ex = writeTask.Exception!.InnerExceptions.Count == 1
                        ? writeTask.Exception.InnerExceptions[0]
                        : writeTask.Exception;
                    if (epochValid && !(ex is OperationCanceledException && token.IsCancellationRequested))
                    {
                        TriggerTerminalFailure(ex, slot.FlushEpoch);
                    }
                }
                else if (writeTask.IsCanceled)
                {
                    if (epochValid && !token.IsCancellationRequested)
                    {
                        TriggerTerminalFailure(new OperationCanceledException("Spill chunk write was unexpectedly canceled."), slot.FlushEpoch);
                    }
                }
                else if (slot.Mode == PendingFlushMode.ScatterFallback)
                {
                    flushedLive = slot.ScatterPublished;
                }
                else if (CanPublishForEpoch(slot.FlushEpoch))
                {
                    var ids = slot.TileIds.AsSpan(0, slot.TileCount);
                    var gens = slot.TileGens.AsSpan(0, slot.TileCount);
                    slot.TilesAllocated = false;
                    if (slot.Mode == PendingFlushMode.Packed)
                    {
                        PublishPackedTilesAndMoveEntries(chunk, ids, gens, slot.TileCount);
                    }
                    else
                    {
                        PublishRunTilesAndMoveEntry(chunk, slot.RunLease!, ids, gens, slot.TileCount);
                    }
                    Interlocked.Increment(ref _flushedChunksTotal);
                    flushedLive = true;
                }
            }
            catch (Exception ex)
            {
                if (Volatile.Read(ref _recoveryEpoch) == slot.FlushEpoch && Volatile.Read(ref _recovering) == 0)
                {
                    TriggerTerminalFailure(ex, slot.FlushEpoch);
                }
            }
            finally
            {
                try
                {
                    if (slot.TilesAllocated)
                    {
                        slot.TilesAllocated = false;
                        for (int t = 0; t < slot.TileCount; t++)
                        {
                            AbortReservedTileWithHook(slot.TileIds[t], slot.TileGens[t]);
                        }
                    }
                }
                finally
                {
                    try
                    {
                        slot.RunLease?.Dispose();
                        slot.RunLease = null;
                    }
                    finally
                    {
                        try
                        {
                            chunk.State = SpillChunkState.Retired;
                            RetireChunk(chunk);
                            if (notifyAfterFlush && flushedLive && Volatile.Read(ref _terminalFailure) == null && Volatile.Read(ref _recovering) == 0)
                            {
                                // Notify collector/remote BEFORE DecrementFlushingCount_Locked so IdleDeepClean
                                // cannot observe _flushingCount == 0 and park before OnLocalTilesChanged runs.
                                TryTriggerBackgroundCollectionSafe(slot.FlushEpoch);
                                _remoteTier?.OnLocalTilesChanged();
                            }
                        }
                        finally
                        {
                            bool flushingNowZero;
                            lock (_storeLock)
                            {
                                flushingNowZero = DecrementFlushingCount_Locked();
                            }
                            if (flushingNowZero)
                            {
                                OnAfterFlushingCountZeroForTests?.Invoke();
                            }
                        }
                    }
                }
            }
        }

        private void PublishPackedTilesAndMoveEntries(SpillChunk chunk, ReadOnlySpan<uint> ids, ReadOnlySpan<uint> gens, int tileCount)
        {
            int publishedCount = 0;
            Span<int> remainingBytes = stackalloc int[SpillLayout.TilesPerChunk];
            Span<int> remainingRecs = stackalloc int[SpillLayout.TilesPerChunk];
            try
            {
                // Publish each written tile as Live BEFORE moving table entries so concurrent readers never see a
                // Reserved tile and concurrent RemoveEntry/overwrite calls always account LiveBytes accurately.
                for (int t = 0; t < tileCount; t++)
                {
                    int candBytes = Math.Max(0, chunk.TileUsedBytes[t] - SpillLayout.TileHeaderSize);
                    int candRecs = chunk.TileRecordCounts[t];
                    remainingBytes[t] = candBytes;
                    remainingRecs[t] = candRecs;
                    _tileAllocator.PublishTile(ids[t], SpillTileKind.Packed, chunk.PlacementClass, candBytes, gens[t], candRecs);
                    publishedCount++;
                }

                // Walk records in each tile and conditionally move Chunk -> LocalTile; release any record that was
                // already overwritten/deleted/retired or tombstoned so tile LiveBytes reflects exact surviving records.
                var chunkSpan = chunk.Buffer.Span;
                var leases = new TreeLeaseCache();
                try
                {
                    for (int t = 0; t < tileCount; t++)
                    {
                        int tileUsed = chunk.TileUsedBytes[t];
                        if (tileUsed <= SpillLayout.TileHeaderSize)
                        {
                            if (remainingBytes[t] > 0)
                            {
                                _tileAllocator.ReleaseLiveBytes(ids[t], remainingBytes[t], remainingRecs[t]);
                                remainingBytes[t] = 0;
                                remainingRecs[t] = 0;
                            }
                            continue;
                        }
                        int tileBase = t * SpillLayout.TileSizeBytes;
                        int offsetInTile = SpillLayout.TileHeaderSize;

                        while (offsetInTile + SpillLayout.RecordHeaderSize <= tileUsed)
                        {
                            var hdr = SpillRecordHeader.ReadFrom(chunkSpan.Slice(tileBase + offsetInTile, SpillLayout.RecordHeaderSize));
                            int frameBytes = SpillLayout.ComputeRecordFrameBytes(hdr.PayloadLength);
                            if (frameBytes <= 0 || offsetInTile + frameBytes > tileUsed)
                            {
                                break;
                            }

                            if (hdr.HandleId >= 0)
                            {
                                var lease = leases.GetOrAcquire(_treeRegistry, hdr.HandleId, hdr.Incarnation);
                                bool moved = false;
                                if (lease != null)
                                {
                                    int chunkOffset = tileBase + offsetInTile;
                                    var newEntry = SpillTableEntry.Create(
                                        hdr.PageId,
                                        hdr.SpillVersion,
                                        SpillLocationKind.LocalTile,
                                        ids[t],
                                        (uint)offsetInTile,
                                        (uint)hdr.PayloadLength,
                                        SpillRecordClass.Packed,
                                        hdr.PlacementClass);

                                    moved = lease.Table.TryConditionalMove(
                                        hdr.PageId,
                                        hdr.SpillVersion,
                                        SpillLocationKind.Chunk,
                                        chunk.ChunkId,
                                        (uint)chunkOffset,
                                        in newEntry,
                                        expectedChunkGeneration: chunk.Generation);
                                }

                                if (!moved)
                                {
                                    _tileAllocator.ReleaseLiveBytes(ids[t], frameBytes, releasedRecordCount: 1);
                                }
                            }
                            else
                            {
                                // Tombstoned slot from an aborted/declined Packed write: release its credited bytes & count (F4 / F28).
                                _tileAllocator.ReleaseLiveBytes(ids[t], frameBytes, releasedRecordCount: 1);
                            }

                            remainingBytes[t] = Math.Max(0, remainingBytes[t] - frameBytes);
                            remainingRecs[t] = Math.Max(0, remainingRecs[t] - 1);
                            offsetInTile += frameBytes;
                        }

                        if (remainingBytes[t] > 0)
                        {
                            _tileAllocator.ReleaseLiveBytes(ids[t], remainingBytes[t], remainingRecs[t]);
                            remainingBytes[t] = 0;
                            remainingRecs[t] = 0;
                        }
                    }
                }
                finally
                {
                    leases.Dispose();
                }
            }
            catch
            {
                for (int t = 0; t < publishedCount; t++)
                {
                    if (remainingBytes[t] > 0)
                    {
                        _tileAllocator.ReleaseLiveBytes(ids[t], remainingBytes[t], remainingRecs[t]);
                    }
                }
                for (int t = publishedCount; t < tileCount; t++)
                {
                    _tileAllocator.AbortReservedTile(ids[t], gens[t]);
                }
                throw;
            }
        }

        private void PublishRunTilesAndMoveEntry(SpillChunk chunk, SpillTreeLease lease, ReadOnlySpan<uint> ids, ReadOnlySpan<uint> gens, int tileCount)
        {
            int publishedCount = 0;
            bool moved = false;
            try
            {
                // Publish tiles as Live BEFORE moving the table entry so concurrent readers never observe a Reserved run.
                int remaining = chunk.RunPayloadLength;
                for (int t = 0; t < tileCount; t++)
                {
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remaining);
                    int liveBytes = SpillLayout.ComputeRecordFrameBytes(partLen);
                    var kind = t == 0 ? SpillTileKind.RunStart : SpillTileKind.Continuation;
                    _tileAllocator.PublishTile(ids[t], kind, chunk.PlacementClass, liveBytes, gens[t], 1);
                    publishedCount++;
                    remaining -= partLen;
                }

                var newEntry = SpillTableEntry.Create(
                    chunk.RunPageId,
                    chunk.RunSpillVersion,
                    SpillLocationKind.LocalTile,
                    ids[0],
                    offset: 0,
                    (uint)chunk.RunPayloadLength,
                    SpillRecordClass.Run,
                    chunk.PlacementClass);

                moved = lease.Table.TryConditionalMove(
                    chunk.RunPageId,
                    chunk.RunSpillVersion,
                    SpillLocationKind.Chunk,
                    chunk.ChunkId,
                    expectedOffset: 0,
                    in newEntry,
                    expectedChunkGeneration: chunk.Generation);

                if (!moved)
                {
                    for (int t = 0; t < tileCount; t++)
                    {
                        _tileAllocator.ReleaseExclusiveTile(ids[t], gens[t]);
                    }
                }
            }
            catch
            {
                if (!moved)
                {
                    for (int t = 0; t < publishedCount; t++)
                    {
                        _tileAllocator.ReleaseExclusiveTile(ids[t], gens[t]);
                    }
                    for (int t = publishedCount; t < tileCount; t++)
                    {
                        _tileAllocator.AbortReservedTile(ids[t], gens[t]);
                    }
                }
                throw;
            }
        }

        private void FlusherLoop()
        {
            var token = _shutdownCts.Token;
            bool drainingToLowWater = false;
            var deadBatch = new List<SpillChunk>(8);
            while (!token.IsCancellationRequested)
            {
                SpillChunk? chunk = null;
                bool queueEmpty = false;
                long flushEpoch = 0;
                List<TaskCompletionSource>? idleWaiters = null;
                Exception? idleFailure = null;
                bool idleDisposed = false;
                bool forceAll = Volatile.Read(ref _forceFlushAll) != 0;
                long inUseBytes = _flushHighWaterBytes > 0 ? _chunkPool.InUseBytes : 0;

                if (_flushHighWaterBytes > 0 && inUseBytes >= _flushHighWaterBytes)
                {
                    drainingToLowWater = true;
                }
                else if (drainingToLowWater && inUseBytes <= _flushLowWaterBytes)
                {
                    drainingToLowWater = false;
                }

                bool shouldFlushLive = forceAll || _flushHighWaterBytes == 0 || drainingToLowWater;
                deadBatch.Clear();

                lock (_storeLock)
                {
                    flushEpoch = _recoveryEpoch;
                    bool recovering = Volatile.Read(ref _recovering) != 0;

                    // Always reclaim any dead sealed chunks anywhere in the queue first (0 disk I/O),
                    // so short-lived StagingBuffer chunks recycle without pinning or triggering live flushes.
                    if (!recovering)
                    {
                        for (int i = _flushQueue.Count - 1; i >= 0; i--)
                        {
                            var candidate = _flushQueue[i];
                            if (Volatile.Read(ref candidate.ActiveWriters) == 0 && Volatile.Read(ref candidate.LiveBytes) <= 0)
                            {
                                _flushQueue.RemoveAt(i);
                                candidate.State = SpillChunkState.Retired;
                                deadBatch.Add(candidate);
                            }
                        }
                    }

                    if (deadBatch.Count > 0)
                    {
                        _flushingCount += deadBatch.Count;
                    }
                    else
                    {
                        if (_flushQueue.Count == 0)
                        {
                            queueEmpty = true;
                            drainingToLowWater = false;
                            if (forceAll)
                            {
                                Volatile.Write(ref _forceFlushAll, 0);
                            }
                            if (_flushingCount == 0 && _flushIdleWaiters != null && _flushIdleWaiters.Count > 0)
                            {
                                // Capture waiters atomically in the same lock acquisition where queueEmpty is observed
                                // and _forceFlushAll is cleared, preventing FlushAllAsync hangs if another thread
                                // seals a live chunk below high-water immediately afterwards (F6).
                                idleWaiters = _flushIdleWaiters;
                                _flushIdleWaiters = null;
                                idleFailure = Volatile.Read(ref _terminalFailure);
                                idleDisposed = Volatile.Read(ref _disposed) != 0;
                            }
                        }
                        else if (shouldFlushLive && !recovering)
                        {
                            chunk = _flushQueue[0];
                            _flushQueue.RemoveAt(0);
                            chunk.State = SpillChunkState.Flushing;
                            _flushingCount++;
                        }
                    }
                }

                if (deadBatch.Count > 0)
                {
                    if (ReclaimDeadBatch(deadBatch, flushEpoch, token))
                    {
                        break;
                    }
                    // Re-evaluate high-water after freeing dead chunks before flushing any live chunk.
                    continue;
                }

                if (chunk == null)
                {
                    if (queueEmpty)
                    {
                        OnAfterFlushQueueEmptyBeforeNotifyForTests?.Invoke();
                        if (idleWaiters != null)
                        {
                            CompleteFlushIdleWaiters(idleWaiters, idleFailure, idleDisposed);
                        }
                        NotifyFlushIdleWaiters();
                    }
                    Volatile.Write(ref _flusherSignalPending, 0);

                    // Re-check wake condition after clearing pending flag so no wake signal is lost.
                    if (HasWakeableQueueWork(drainingToLowWater))
                    {
                        continue;
                    }

                    try
                    {
                        _flusherSignal.Wait(token);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                    continue;
                }

                try
                {
                    if (Volatile.Read(ref _terminalFailure) != null ||
                        Volatile.Read(ref _recoveryEpoch) != flushEpoch ||
                        Volatile.Read(ref _recovering) != 0)
                    {
                        RetireChunk(chunk);
                    }
                    else
                    {
                        FlushSingleChunk(chunk, flushEpoch, token);
                    }
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    RetireChunk(chunk);
                    break;
                }
                catch (Exception ex)
                {
                    // Enter terminal failure BEFORE retiring chunk so no new chunk can be registered
                    // while failed-chunk entries remain in tables, and tag with flushEpoch so stale
                    // old-epoch errors cannot re-poison a recovered epoch (F2 / F7).
                    TriggerTerminalFailure(ex, flushEpoch);
                    RetireChunk(chunk);
                }
                finally
                {
                    bool flushingNowZero;
                    lock (_storeLock)
                    {
                        flushingNowZero = DecrementFlushingCount_Locked();
                    }
                    if (flushingNowZero)
                    {
                        OnAfterFlushingCountZeroForTests?.Invoke();
                    }
                }
            }

            NotifyFlushIdleWaiters();
        }

        private void FlushSingleChunk(SpillChunk chunk, long flushEpoch, CancellationToken ct)
        {
            if (!PrepareChunkForFlush(chunk, flushEpoch, ct))
            {
                return;
            }

            bool flushed;
            if (chunk.RecordClass == SpillRecordClass.Packed)
            {
                flushed = FlushPackedChunk(chunk, flushEpoch, ct);
            }
            else
            {
                flushed = FlushRunChunk(chunk, flushEpoch, ct);
            }

            if (flushed)
            {
                Interlocked.Increment(ref _flushedChunksTotal);
            }
            chunk.State = SpillChunkState.Retired;
            RetireChunk(chunk);

            if (flushed)
            {
                // Opportunistic local collection when sealed packed tiles exceed 35% dead bytes across multiple extents.
                MaybeTriggerBackgroundCollection();
                _remoteTier?.OnLocalTilesChanged();
            }
        }

        private bool FlushPackedChunk(SpillChunk chunk, long flushEpoch, CancellationToken ct)
        {
            chunk.WritePackedTileHeaders();
            int tileCount = chunk.UsedTileCount;
            Debug.Assert(tileCount >= 1 && tileCount <= SpillLayout.TilesPerChunk);

            var outcome = ReserveTilesForBackgroundFlush(tileCount, ct);
            if (outcome != SpillTileReservationOutcome.Reserved)
            {
                throw new SpillCapacityException(
                    "MaxLocalDiskBytes",
                    (long)tileCount * SpillLayout.TileSizeBytes,
                    _tileAllocator.MaxDiskBytes);
            }

            Span<uint> tileIds = stackalloc uint[SpillLayout.TilesPerChunk];
            Span<uint> tileGens = stackalloc uint[SpillLayout.TilesPerChunk];
            var ids = tileIds.Slice(0, tileCount);
            var gens = tileGens.Slice(0, tileCount);

            if (!_tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, ids, gens, requireContiguous: false, preferredPlacementClass: (int)chunk.PlacementClass))
            {
                _tileAllocator.ReleaseReservedTiles(tileCount);
                throw new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes);
            }

            bool tilesOwnedLocally = true;
            try
            {
                uint maxTile = ids[0];
                for (int t = 1; t < tileCount; t++)
                {
                    if (ids[t] > maxTile) maxTile = ids[t];
                }
                EnsureFileLengthForTile(maxTile);

                // Write contiguous tile runs in single exact transfers (4 contiguous tiles = 1 × 1 MiB write).
                var transport = Volatile.Read(ref _transport);
                var chunkSpan = chunk.Buffer.Span;
                int tIdx = 0;
                while (tIdx < tileCount)
                {
                    int runLen = 1;
                    while (tIdx + runLen < tileCount && ids[tIdx + runLen] == ids[tIdx] + (uint)runLen)
                    {
                        runLen++;
                    }
                    var srcSpan = chunkSpan.Slice(tIdx * SpillLayout.TileSizeBytes, runLen * SpillLayout.TileSizeBytes);
                    RawTransferHelper.WriteExact(transport, SpillLayout.TileOffset(ids[tIdx]), srcSpan);
                    tIdx += runLen;
                }

                if (!CanPublishForEpoch(flushEpoch))
                {
                    return false;
                }

                tilesOwnedLocally = false;
                PublishPackedTilesAndMoveEntries(chunk, ids, gens, tileCount);
                return true;
            }
            finally
            {
                if (tilesOwnedLocally)
                {
                    for (int t = 0; t < tileCount; t++)
                    {
                        AbortReservedTileWithHook(ids[t], gens[t]);
                    }
                }
            }
        }

        private bool FlushRunChunk(SpillChunk chunk, long flushEpoch, CancellationToken ct)
        {
            int tileCount = chunk.UsedTileCount;
            Debug.Assert(tileCount >= 2 && tileCount <= SpillLayout.TilesPerChunk);

            // Verify record is still live in its tree before allocating disk tiles.
            if (!_treeRegistry.TryAcquireLease(chunk.RunHandleId, chunk.RunIncarnation, out var lease))
            {
                Interlocked.Increment(ref _skippedDeadChunksTotal);
                return false;
            }

            using (lease)
            {
                if (!lease.Table.TryGet(chunk.RunPageId, out var current) ||
                    current.SpillVersion != chunk.RunSpillVersion ||
                    current.LocationKind != SpillLocationKind.Chunk ||
                    current.Location != chunk.ChunkId ||
                    current.ChunkGeneration != chunk.Generation)
                {
                    Interlocked.Increment(ref _skippedDeadChunksTotal);
                    return false;
                }

                var outcome = ReserveTilesForBackgroundFlush(tileCount, ct);
                if (outcome != SpillTileReservationOutcome.Reserved)
                {
                    throw new SpillCapacityException(
                        "MaxLocalDiskBytes",
                        (long)tileCount * SpillLayout.TileSizeBytes,
                        _tileAllocator.MaxDiskBytes,
                        chunk.RunPageId);
                }

                Span<uint> tileIds = stackalloc uint[SpillLayout.TilesPerChunk];
                Span<uint> tileGens = stackalloc uint[SpillLayout.TilesPerChunk];
                var ids = tileIds.Slice(0, tileCount);
                var gens = tileGens.Slice(0, tileCount);

                bool isContiguous = _tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, ids, gens, requireContiguous: true, preferredPlacementClass: (int)chunk.PlacementClass);
                if (!isContiguous)
                {
                    // Fragmented disk fallback: convert Run seamlessly into Scatter across non-contiguous tiles!
                    if (!_tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, ids, gens, requireContiguous: false, preferredPlacementClass: (int)chunk.PlacementClass))
                    {
                        _tileAllocator.ReleaseReservedTiles(tileCount);
                        throw new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes, chunk.RunPageId);
                    }
                    if (!FlushRunChunkAsScatter(chunk, lease, ids, gens, flushEpoch, ct))
                    {
                        return false;
                    }
                    Interlocked.Increment(ref _scatterFallbackRunsTotal);
                    return true;
                }

                bool tilesOwnedLocally = true;
                try
                {
                    EnsureFileLengthForTile(ids[tileCount - 1]);
                    var chunkSpan = chunk.Buffer.Span.Slice(0, tileCount * SpillLayout.TileSizeBytes);
                    RawTransferHelper.WriteExact(Volatile.Read(ref _transport), SpillLayout.TileOffset(ids[0]), chunkSpan);

                    if (!CanPublishForEpoch(flushEpoch))
                    {
                        return false;
                    }

                    tilesOwnedLocally = false;
                    PublishRunTilesAndMoveEntry(chunk, lease, ids, gens, tileCount);
                    return true;
                }
                finally
                {
                    if (tilesOwnedLocally)
                    {
                        for (int t = 0; t < tileCount; t++)
                        {
                            AbortReservedTileWithHook(ids[t], gens[t]);
                        }
                    }
                }
            }
        }

        private bool FlushRunChunkAsScatter(SpillChunk chunk, SpillTreeLease lease, ReadOnlySpan<uint> ids, ReadOnlySpan<uint> gens, long flushEpoch, CancellationToken ct)
        {
            int tileCount = ids.Length;
            uint scatterId = 0;
            uint scatterGen = 0;
            bool scatterCreated = false;
            int publishedCount = 0;
            bool moved = false;
            bool published = false;
            try
            {
                while (true)
                {
                    if (_scatterRegistry.TryCreate(ids, out scatterId, out scatterGen, chunk.RunPageId))
                    {
                        scatterCreated = true;
                        break;
                    }
                    ct.ThrowIfCancellationRequested();
                    if (Volatile.Read(ref _recoveryEpoch) != flushEpoch || Volatile.Read(ref _recovering) != 0)
                    {
                        return false;
                    }
                    ThrowIfDisposedOrFaultedOrRecovering();
                    // TryCreate returned false strictly because TransientBytes temporarily blocked metadata admission;
                    // yield and retry until transient holdings clear (or genuine permanent SpillCapacityException throws) (F9).
                    Thread.Sleep(5);
                }

                uint maxTile = ids[0];
                for (int t = 1; t < tileCount; t++)
                {
                    if (ids[t] > maxTile) maxTile = ids[t];
                }
                EnsureFileLengthForTile(maxTile);

                // Rewrite each tile's 8 B TileHeader + 32 B PartHeader as ScatterPart in a scratch copy so pinned chunk readers stay untouched.
                if (!_scratchPool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: true, out var tileScratch))
                {
                    throw new SpillCapacityException("ScratchBytes", SpillLayout.TileSizeBytes, _scratchPool.BudgetBytes, chunk.RunPageId);
                }
                try
                {
                    var transport = Volatile.Read(ref _transport);
                    int remaining = chunk.RunPayloadLength;
                    for (int t = 0; t < tileCount; t++)
                    {
                        int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remaining);
                        FormatScatterPartTile(chunk, tileScratch.Span, t, tileCount, partLen);
                        RawTransferHelper.WriteExact(transport, SpillLayout.TileOffset(ids[t]), tileScratch.Span.Slice(0, SpillLayout.TileSizeBytes));
                        remaining -= partLen;
                    }
                }
                finally
                {
                    tileScratch.Dispose();
                }

                if (!CanPublishForEpoch(flushEpoch))
                {
                    return false;
                }

                // Publish tiles as ScatterPart, then conditionally move Chunk -> Scatter.
                int rem2 = chunk.RunPayloadLength;
                for (int t = 0; t < tileCount; t++)
                {
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, rem2);
                    _tileAllocator.PublishTile(ids[t], SpillTileKind.ScatterPart, chunk.PlacementClass, SpillLayout.ComputeRecordFrameBytes(partLen), gens[t], 1, isScatterHead: t == 0);
                    publishedCount++;
                    rem2 -= partLen;
                }

                var newEntry = SpillTableEntry.Create(
                    chunk.RunPageId,
                    chunk.RunSpillVersion,
                    SpillLocationKind.Scatter,
                    scatterId,
                    scatterGen,
                    (uint)chunk.RunPayloadLength,
                    SpillRecordClass.Scatter,
                    chunk.PlacementClass);

                moved = lease.Table.TryConditionalMove(
                    chunk.RunPageId,
                    chunk.RunSpillVersion,
                    SpillLocationKind.Chunk,
                    chunk.ChunkId,
                    expectedOffset: 0,
                    in newEntry,
                    expectedChunkGeneration: chunk.Generation);

                if (moved)
                {
                    scatterCreated = false; // Owned by table entry now.
                }
                else
                {
                    _scatterRegistry.Release(scatterId, scatterGen, tid => _tileAllocator.ReleaseExclusiveTile(tid));
                    scatterCreated = false;
                }
                published = true;
                return true;
            }
            finally
            {
                if (!published)
                {
                    CleanupUnpublishedScatter(ids, gens, scatterCreated, scatterId, scatterGen, publishedCount, moved);
                }
            }
        }

        private int GetPendingTransientTileHint()
        {
            // ActiveEmergencyCollectorTiles is tracked atomically inside SpillTileAllocator._lock (F48);
            // pass only retired-pending-unpin Scatter tiles here to avoid double-counting.
            long pending = _scatterRegistry.RetiredPendingUnpinTiles;
            return pending <= 0 ? 0 : (int)Math.Min(int.MaxValue, pending);
        }

        private SpillTileReservationOutcome ReserveTilesForBackgroundFlush(int tileCount, CancellationToken ct)
        {
            return ReserveTilesWithFairCollectionAndWait(tileCount, useEmergencyReserve: false, ct);
        }

        private ValueTask<SpillTileReservationOutcome> ReserveTilesForBackgroundFlushAsync(int tileCount, CancellationToken ct)
        {
            return ReserveTilesWithFairCollectionAndWaitAsync(tileCount, useEmergencyReserve: false, ct);
        }

        private bool DecrementFlushingCount_Locked(int count = 1)
        {
            // Advance completion sequence before decrementing _flushingCount so readers checking
            // _flushingCount then _flushCompletionSequence never miss a flush that drained mid-attempt.
            Interlocked.Increment(ref _flushCompletionSequence);
            int remaining = _flushingCount - count;
            Volatile.Write(ref _flushingCount, remaining);
            if (remaining == 0)
            {
                Monitor.PulseAll(_storeLock);
                return true;
            }
            return false;
        }

        private SpillTileReservationOutcome TryReserveTilesWithFlushTracking(
            int tileCount,
            bool useEmergencyReserve,
            bool trackBackgroundFlushes,
            bool acquireCollectorLock,
            long collectorReclaimableGainHint,
            out bool backgroundFlushesActive,
            out bool backgroundFlushCompletedDuringCall,
            long overrideFlushSeqBefore = -1)
        {
            long flushSeqBefore = overrideFlushSeqBefore >= 0
                ? overrideFlushSeqBefore
                : (trackBackgroundFlushes ? Volatile.Read(ref _flushCompletionSequence) : 0);
            try
            {
                SpillTileReservationOutcome outcome;
                if (acquireCollectorLock)
                {
                    lock (_collectorLock)
                    {
                        outcome = _tileAllocator.TryReserveTiles(
                            tileCount,
                            useEmergencyReserve: useEmergencyReserve,
                            unusedReservedReturnHint: GetPendingTransientTileHint(),
                            collectorReclaimableGainHint: collectorReclaimableGainHint);
                    }
                }
                else
                {
                    outcome = _tileAllocator.TryReserveTiles(
                        tileCount,
                        useEmergencyReserve: useEmergencyReserve,
                        unusedReservedReturnHint: GetPendingTransientTileHint(),
                        collectorReclaimableGainHint: collectorReclaimableGainHint);
                }

                if (outcome == SpillTileReservationOutcome.Reserved || !trackBackgroundFlushes)
                {
                    backgroundFlushesActive = false;
                    backgroundFlushCompletedDuringCall = false;
                    return outcome;
                }

                OnAfterForegroundScatterReservationAttemptForTests?.Invoke(outcome);
                backgroundFlushesActive = Volatile.Read(ref _flushingCount) > 0;
                backgroundFlushCompletedDuringCall = Volatile.Read(ref _flushCompletionSequence) != flushSeqBefore;
                return outcome;
            }
            catch (SpillCapacityException) when (trackBackgroundFlushes)
            {
                OnAfterForegroundScatterReservationCapacityExceptionForTests?.Invoke();
                backgroundFlushesActive = Volatile.Read(ref _flushingCount) > 0;
                backgroundFlushCompletedDuringCall = Volatile.Read(ref _flushCompletionSequence) != flushSeqBefore;
                if (backgroundFlushesActive || backgroundFlushCompletedDuringCall)
                {
                    return SpillTileReservationOutcome.Impossible;
                }
                throw;
            }
        }

        private SpillTileReservationOutcome ReserveTilesWithCollection(int tileCount, bool declinable, bool useEmergencyReserve)
        {
            while (true)
            {
                var outcome = TryReserveTilesWithFlushTracking(
                    tileCount,
                    useEmergencyReserve: useEmergencyReserve,
                    trackBackgroundFlushes: true,
                    acquireCollectorLock: false,
                    collectorReclaimableGainHint: -1,
                    out bool backgroundFlushesActive,
                    out bool backgroundFlushCompletedDuringCall);

                if (outcome == SpillTileReservationOutcome.Reserved)
                {
                    return outcome;
                }

                // Retry immediately if a background flush finished mid-attempt and may have returned Reserved tiles.
                if (!backgroundFlushesActive && backgroundFlushCompletedDuringCall)
                {
                    ThrowIfDisposedOrFaultedOrRecovering();
                    continue;
                }

                if (outcome == SpillTileReservationOutcome.Impossible && backgroundFlushesActive)
                {
                    outcome = SpillTileReservationOutcome.Declined;
                }
                else if (outcome == SpillTileReservationOutcome.Impossible &&
                    !backgroundFlushesActive &&
                    _remoteTier != null)
                {
                    if (TryRequestRemoteHardCapRelief(tileCount, out bool remoteFailed, out var remoteCapEx))
                    {
                        outcome = SpillTileReservationOutcome.Declined;
                    }
                    else if (remoteFailed && remoteCapEx != null)
                    {
                        throw remoteCapEx;
                    }
                }
                if (declinable || outcome == SpillTileReservationOutcome.Impossible)
                {
                    return outcome;
                }

                // Non-declinable scatter write: sweep collector fairly and wait out transient pins/metadata/in-flight flushes.
                return ReserveTilesWithFairCollectionAndWaitCore(tileCount, useEmergencyReserve, _shutdownCts.Token, waitForBackgroundFlushes: true);
            }
        }

        private SpillTileReservationOutcome ReserveTilesWithFairCollectionAndWait(int tileCount, bool useEmergencyReserve, CancellationToken ct)
        {
            return ReserveTilesWithFairCollectionAndWaitCore(tileCount, useEmergencyReserve, ct, waitForBackgroundFlushes: false);
        }

        private SpillTileReservationOutcome ReserveTilesWithFairCollectionAndWaitCore(
            int tileCount,
            bool useEmergencyReserve,
            CancellationToken ct,
            bool waitForBackgroundFlushes)
        {
            int sweepClass = 0;
            int consecutiveZeroGainPasses = 0;
            int classesSweptWithZeroGain = 0;
            long sweepStartFlushSeq = waitForBackgroundFlushes
                ? Volatile.Read(ref _flushCompletionSequence)
                : 0;
            while (true)
            {
                if (waitForBackgroundFlushes)
                {
                    ThrowIfDisposedOrFaultedOrRecovering();
                    ct.ThrowIfCancellationRequested();
                }
                else
                {
                    ct.ThrowIfCancellationRequested();
                    ThrowIfDisposedOrFaultedOrRecovering();
                }

                if (TryReserveTilesOrCollectStep(
                    tileCount,
                    useEmergencyReserve,
                    waitForBackgroundFlushes,
                    ref sweepClass,
                    ref consecutiveZeroGainPasses,
                    ref classesSweptWithZeroGain,
                    ref sweepStartFlushSeq,
                    out var outcome,
                    out bool shouldSleep))
                {
                    return outcome;
                }
                if (shouldSleep)
                {
                    Thread.Sleep(5);
                }
            }
        }

        private async ValueTask<SpillTileReservationOutcome> ReserveTilesWithFairCollectionAndWaitAsync(int tileCount, bool useEmergencyReserve, CancellationToken ct)
        {
            int sweepClass = 0;
            int consecutiveZeroGainPasses = 0;
            int classesSweptWithZeroGain = 0;
            long sweepStartFlushSeq = 0;
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ThrowIfDisposedOrFaultedOrRecovering();

                if (TryReserveTilesOrCollectStep(
                    tileCount,
                    useEmergencyReserve,
                    waitForBackgroundFlushes: false,
                    ref sweepClass,
                    ref consecutiveZeroGainPasses,
                    ref classesSweptWithZeroGain,
                    ref sweepStartFlushSeq,
                    out var outcome,
                    out bool shouldSleep))
                {
                    return outcome;
                }
                if (shouldSleep)
                {
                    await Task.Delay(5, ct).ConfigureAwait(false);
                }
            }
        }

        private bool TryRequestRemoteHardCapRelief(int tileCount, out bool remotePermanentlyFailed, out SpillCapacityException? remoteFailureException)
        {
            remotePermanentlyFailed = false;
            remoteFailureException = null;
            var remote = _remoteTier;
            if (remote == null)
            {
                return false;
            }
            long maxDiskTiles = _tileAllocator.MaxDiskTiles;
            if (maxDiskTiles > 0 && tileCount > maxDiskTiles - _tileAllocator.EmergencyReserveTiles)
            {
                // Single record exceeds empty usable local disk; fall through to MaxLocalDiskBytes immediately.
                return false;
            }
            return remote.RequestEmergencyOffloadAndCheckProgress(tileCount, pageKey: null, out remotePermanentlyFailed, out remoteFailureException);
        }

        private bool TryReserveTilesOrCollectStep(
            int tileCount,
            bool useEmergencyReserve,
            bool waitForBackgroundFlushes,
            ref int sweepClass,
            ref int consecutiveZeroGainPasses,
            ref int classesSweptWithZeroGain,
            ref long sweepStartFlushSeq,
            out SpillTileReservationOutcome outcome,
            out bool shouldSleep)
        {
            shouldSleep = false;
            outcome = TryReserveTilesWithFlushTracking(
                tileCount,
                useEmergencyReserve: useEmergencyReserve,
                trackBackgroundFlushes: waitForBackgroundFlushes,
                acquireCollectorLock: false,
                collectorReclaimableGainHint: -1,
                out bool flushesActiveStep1,
                out bool flushCompletedStep1);

            if (outcome == SpillTileReservationOutcome.Reserved)
            {
                _remoteTier?.ClearEmergencyRequestIfResolved();
                return true;
            }
            if (waitForBackgroundFlushes && !flushesActiveStep1 && flushCompletedStep1)
            {
                sweepClass = 0;
                consecutiveZeroGainPasses = 0;
                classesSweptWithZeroGain = 0;
                return false;
            }
            if (outcome == SpillTileReservationOutcome.Impossible)
            {
                if (flushesActiveStep1)
                {
                    sweepClass = 0;
                    consecutiveZeroGainPasses = 0;
                    classesSweptWithZeroGain = 0;
                    OnForegroundScatterWaitingForFlushesForTests?.Invoke();
                    shouldSleep = true;
                    return false;
                }
                if (TryRequestRemoteHardCapRelief(tileCount, out bool remoteFailed1, out var remoteCapEx1))
                {
                    sweepClass = 0;
                    consecutiveZeroGainPasses = 0;
                    classesSweptWithZeroGain = 0;
                    shouldSleep = true;
                    return false;
                }
                if (remoteFailed1 && remoteCapEx1 != null)
                {
                    throw remoteCapEx1;
                }
                return true;
            }

            if (waitForBackgroundFlushes && classesSweptWithZeroGain == 0 && consecutiveZeroGainPasses == 0)
            {
                // Anchor the full-sweep completion sequence before inspecting or skipping any placement class.
                sweepStartFlushSeq = Volatile.Read(ref _flushCompletionSequence);
            }

            // Sweep each SpillPlacementClass independently so non-compactable tiles in one class cannot
            // separate compatible donors and sinks in another class across bounded 32-tile windows (F27).
            while (classesSweptWithZeroGain < PlacementClassCount &&
                   _tileAllocator.GetLivePackedTilesForClass((SpillPlacementClass)sweepClass) == 0)
            {
                sweepClass = (sweepClass + 1) % PlacementClassCount;
                consecutiveZeroGainPasses = 0;
                classesSweptWithZeroGain++;
            }

            if (classesSweptWithZeroGain < PlacementClassCount)
            {
                bool useRollingCursor = consecutiveZeroGainPasses > 0;
                int reclaimed = RunCollectorPass(
                    maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes - 1,
                    maxCandidates: 32,
                    out bool hadMoreCandidates,
                    tryLockOnly: false,
                    maxExtentsToScan: 0,
                    advanceCursorOnOverflow: useRollingCursor,
                    filterPlacementClass: sweepClass);

                if (reclaimed > 0)
                {
                    consecutiveZeroGainPasses = 0;
                    classesSweptWithZeroGain = 0;
                    return false;
                }

                consecutiveZeroGainPasses++;
                long classTiles = _tileAllocator.GetLivePackedTilesForClass((SpillPlacementClass)sweepClass);
                long maxSweepPasses = Math.Max(1L, (classTiles + 15L) / 16L) + 2L;
                if (hadMoreCandidates && consecutiveZeroGainPasses < maxSweepPasses)
                {
                    return false;
                }

                sweepClass = (sweepClass + 1) % PlacementClassCount;
                consecutiveZeroGainPasses = 0;
                classesSweptWithZeroGain++;
                if (classesSweptWithZeroGain < PlacementClassCount)
                {
                    return false;
                }
            }

            bool backgroundFlushesPending = waitForBackgroundFlushes && Volatile.Read(ref _flushingCount) > 0;
            bool hasTransientPending =
                _tileAllocator.PinnedPendingReturnTiles > 0 ||
                _scatterRegistry.RetiredPendingUnpinTiles > 0 ||
                _metadataBudget.TransientBytes > 0 ||
                _tileAllocator.ActiveEmergencyCollectorTiles > 0 ||
                backgroundFlushesPending ||
                (_remoteTier != null && _remoteTier.IsHealthyAndProgressingForHardCap);

            if (hasTransientPending)
            {
                if (backgroundFlushesPending)
                {
                    sweepClass = 0;
                    OnForegroundScatterWaitingForFlushesForTests?.Invoke();
                }
                consecutiveZeroGainPasses = 0;
                classesSweptWithZeroGain = 0;
                shouldSleep = true;
                return false;
            }

            outcome = TryReserveTilesWithFlushTracking(
                tileCount,
                useEmergencyReserve: useEmergencyReserve,
                trackBackgroundFlushes: waitForBackgroundFlushes,
                acquireCollectorLock: true,
                collectorReclaimableGainHint: 0,
                out bool flushesActiveStep2,
                out bool flushCompletedStep2,
                overrideFlushSeqBefore: waitForBackgroundFlushes ? sweepStartFlushSeq : -1);

            if (outcome == SpillTileReservationOutcome.Reserved)
            {
                _remoteTier?.ClearEmergencyRequestIfResolved();
                return true;
            }
            if (waitForBackgroundFlushes && !flushesActiveStep2 && flushCompletedStep2)
            {
                sweepClass = 0;
                consecutiveZeroGainPasses = 0;
                classesSweptWithZeroGain = 0;
                return false;
            }
            if (outcome == SpillTileReservationOutcome.Impossible)
            {
                if (flushesActiveStep2)
                {
                    sweepClass = 0;
                    consecutiveZeroGainPasses = 0;
                    classesSweptWithZeroGain = 0;
                    OnForegroundScatterWaitingForFlushesForTests?.Invoke();
                    shouldSleep = true;
                    return false;
                }
                if (TryRequestRemoteHardCapRelief(tileCount, out bool remoteFailed2, out var remoteCapEx2))
                {
                    sweepClass = 0;
                    consecutiveZeroGainPasses = 0;
                    classesSweptWithZeroGain = 0;
                    shouldSleep = true;
                    return false;
                }
                if (remoteFailed2 && remoteCapEx2 != null)
                {
                    throw remoteCapEx2;
                }
                return true;
            }

            consecutiveZeroGainPasses = 0;
            classesSweptWithZeroGain = 0;
            bool flushesPendingAfterStep2 = waitForBackgroundFlushes && Volatile.Read(ref _flushingCount) > 0;
            if (_tileAllocator.PinnedPendingReturnTiles > 0 ||
                _scatterRegistry.RetiredPendingUnpinTiles > 0 ||
                _metadataBudget.TransientBytes > 0 ||
                _tileAllocator.ActiveEmergencyCollectorTiles > 0 ||
                flushesPendingAfterStep2 ||
                (_remoteTier != null && _remoteTier.IsHealthyAndProgressingForHardCap))
            {
                if (flushesPendingAfterStep2)
                {
                    sweepClass = 0;
                    OnForegroundScatterWaitingForFlushesForTests?.Invoke();
                }
                shouldSleep = true;
            }
            return false;
        }

        /// <summary>
        /// Seals all open chunks and waits until every queued chunk has finished flushing to disk.
        /// </summary>
        internal Task FlushAllAsync(CancellationToken ct = default)
        {
            TaskCompletionSource? tcs = null;
            List<TaskCompletionSource>? completedWaiters = null;
            lock (_storeLock)
            {
                ThrowIfDisposedOrFaulted_Locked();
                Volatile.Write(ref _forceFlushAll, 1);
                for (int c = 0; c < PlacementClassCount; c++)
                {
                    SealOpenChunk_Locked(c);
                }
                if (_flushQueue.Count == 0 && _flushingCount == 0)
                {
                    Volatile.Write(ref _forceFlushAll, 0);
                    if (_flushIdleWaiters != null && _flushIdleWaiters.Count > 0)
                    {
                        // Drain any pre-existing idle waiters atomically before clearing _forceFlushAll
                        // so an earlier FlushAllAsync caller cannot be stranded if a new chunk seals below high-water.
                        completedWaiters = _flushIdleWaiters;
                        _flushIdleWaiters = null;
                    }
                }
                else
                {
                    tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    (_flushIdleWaiters ??= new List<TaskCompletionSource>()).Add(tcs);
                }
            }

            if (completedWaiters != null)
            {
                CompleteFlushIdleWaiters(completedWaiters, failure: null, disposed: false);
            }
            if (tcs == null)
            {
                return Task.CompletedTask;
            }

            SignalFlusher();
            if (ct.CanBeCanceled)
            {
                return tcs.Task.WaitAsync(ct);
            }
            return tcs.Task;
        }

        private void NotifyFlushIdleWaiters(Exception? explicitFailure = null)
        {
            List<TaskCompletionSource>? waiters = null;
            Exception? failure = explicitFailure ?? Volatile.Read(ref _terminalFailure);
            bool disposed = Volatile.Read(ref _disposed) != 0;
            lock (_storeLock)
            {
                if (_flushIdleWaiters == null || _flushIdleWaiters.Count == 0)
                {
                    return;
                }
                if (!disposed && failure == null && (_flushQueue.Count > 0 || _flushingCount > 0))
                {
                    return;
                }
                waiters = _flushIdleWaiters;
                _flushIdleWaiters = null;
            }

            CompleteFlushIdleWaiters(waiters, failure, disposed);
        }

        private static void CompleteFlushIdleWaiters(List<TaskCompletionSource> waiters, Exception? failure, bool disposed)
        {
            for (int i = 0; i < waiters.Count; i++)
            {
                if (failure != null)
                {
                    waiters[i].TrySetException(failure);
                }
                else if (disposed)
                {
                    waiters[i].TrySetCanceled();
                }
                else
                {
                    waiters[i].TrySetResult();
                }
            }
        }
    }
}
