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
                            _flushingCount -= deadCount;
                            if (_flushingCount == 0)
                            {
                                Monitor.PulseAll(_storeLock);
                            }
                        }
                    }
                    if (canceled)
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
                    bool wakeNow = false;
                    bool forceNow = Volatile.Read(ref _forceFlushAll) != 0;
                    long inUseNow = _flushHighWaterBytes > 0 ? _chunkPool.InUseBytes : 0;
                    lock (_storeLock)
                    {
                        if (Volatile.Read(ref _recovering) == 0 && _flushQueue.Count > 0)
                        {
                            if (forceNow || _flushHighWaterBytes == 0 || inUseNow >= _flushHighWaterBytes)
                            {
                                wakeNow = true;
                            }
                            else
                            {
                                for (int i = 0; i < _flushQueue.Count; i++)
                                {
                                    var candidate = _flushQueue[i];
                                    if (Volatile.Read(ref candidate.ActiveWriters) == 0 && Volatile.Read(ref candidate.LiveBytes) <= 0)
                                    {
                                        wakeNow = true;
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    if (wakeNow)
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
                    lock (_storeLock)
                    {
                        _flushingCount--;
                        if (_flushingCount == 0)
                        {
                            Monitor.PulseAll(_storeLock);
                        }
                    }
                }
            }

            NotifyFlushIdleWaiters();
        }

        private void FlushSingleChunk(SpillChunk chunk, long flushEpoch, CancellationToken ct)
        {
            // Wait for any in-progress memcpy+table-install writers on this chunk (microseconds).
            while (Volatile.Read(ref chunk.ActiveWriters) > 0)
            {
                ct.ThrowIfCancellationRequested();
                if (Volatile.Read(ref _recoveryEpoch) != flushEpoch || Volatile.Read(ref _recovering) != 0)
                {
                    chunk.State = SpillChunkState.Retired;
                    RetireChunk(chunk);
                    return;
                }
                Thread.Yield();
            }

            OnBeforeFlushChunkForTests?.Invoke(chunk);

            if (Volatile.Read(ref _recoveryEpoch) != flushEpoch || Volatile.Read(ref _recovering) != 0 || Volatile.Read(ref _terminalFailure) != null)
            {
                chunk.State = SpillChunkState.Retired;
                RetireChunk(chunk);
                return;
            }

            // Fast path: if all records in the chunk were already freed/overwritten/reset, skip disk I/O.
            long liveBytes = Volatile.Read(ref chunk.LiveBytes);
            if (liveBytes <= 0)
            {
                Interlocked.Increment(ref _skippedDeadChunksTotal);
                chunk.State = SpillChunkState.Retired;
                RetireChunk(chunk);
                return;
            }

            bool flushed;
            if (chunk.RecordClass == SpillRecordClass.Packed)
            {
                FlushPackedChunk(chunk, ct);
                flushed = true;
            }
            else
            {
                flushed = FlushRunChunk(chunk, ct);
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
            }
        }

        private void FlushPackedChunk(SpillChunk chunk, CancellationToken ct)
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

            if (!_tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, ids, gens, requireContiguous: false))
            {
                _tileAllocator.ReleaseReservedTiles(tileCount);
                throw new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes);
            }

            int publishedCount = 0;
            Span<int> remainingBytes = stackalloc int[SpillLayout.TilesPerChunk];
            Span<int> remainingRecs = stackalloc int[SpillLayout.TilesPerChunk];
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

        private bool FlushRunChunk(SpillChunk chunk, CancellationToken ct)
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

                bool isContiguous = _tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, ids, gens, requireContiguous: true);
                if (!isContiguous)
                {
                    // Fragmented disk fallback: convert Run seamlessly into Scatter across non-contiguous tiles!
                    if (!_tileAllocator.TryAllocateTiles(tileCount, fromReservation: true, ids, gens, requireContiguous: false))
                    {
                        _tileAllocator.ReleaseReservedTiles(tileCount);
                        throw new SpillCapacityException("MaxLocalDiskBytes", (long)tileCount * SpillLayout.TileSizeBytes, _tileAllocator.MaxDiskBytes, chunk.RunPageId);
                    }
                    FlushRunChunkAsScatter(chunk, lease, ids, gens, ct);
                    Interlocked.Increment(ref _scatterFallbackRunsTotal);
                    return true;
                }

                int publishedCount = 0;
                bool moved = false;
                try
                {
                    EnsureFileLengthForTile(ids[tileCount - 1]);
                    var chunkSpan = chunk.Buffer.Span.Slice(0, tileCount * SpillLayout.TileSizeBytes);
                    RawTransferHelper.WriteExact(Volatile.Read(ref _transport), SpillLayout.TileOffset(ids[0]), chunkSpan);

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
                    return true;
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
        }

        private void FlushRunChunkAsScatter(SpillChunk chunk, SpillTreeLease lease, ReadOnlySpan<uint> ids, ReadOnlySpan<uint> gens, CancellationToken ct)
        {
            int tileCount = ids.Length;
            uint scatterId = 0;
            uint scatterGen = 0;
            bool scatterCreated = false;
            int publishedCount = 0;
            bool moved = false;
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
                    var chunkSpan = chunk.Buffer.Span;
                    int remaining = chunk.RunPayloadLength;
                    for (int t = 0; t < tileCount; t++)
                    {
                        int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remaining);
                        int usedBytes = SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize + partLen;
                        var dstTile = tileScratch.Span.Slice(0, SpillLayout.TileSizeBytes);
                        new SpillTileHeader(SpillTileKind.ScatterPart, chunk.PlacementClass, 1, usedBytes).WriteTo(dstTile);
                        new SpillPartHeader(chunk.RunHandleId, chunk.RunIncarnation, chunk.RunPageId, chunk.RunSpillVersion, partLen, (ushort)t, (ushort)tileCount)
                            .WriteTo(dstTile.Slice(SpillLayout.TileHeaderSize));
                        chunkSpan.Slice(t * SpillLayout.TileSizeBytes + SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize, partLen)
                            .CopyTo(dstTile.Slice(SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize, partLen));
                        if (usedBytes < SpillLayout.TileSizeBytes)
                        {
                            dstTile.Slice(usedBytes).Clear();
                        }
                        RawTransferHelper.WriteExact(transport, SpillLayout.TileOffset(ids[t]), dstTile);
                        remaining -= partLen;
                    }
                }
                finally
                {
                    tileScratch.Dispose();
                }

                // Publish tiles as ScatterPart, then conditionally move Chunk -> Scatter.
                int rem2 = chunk.RunPayloadLength;
                for (int t = 0; t < tileCount; t++)
                {
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, rem2);
                    _tileAllocator.PublishTile(ids[t], SpillTileKind.ScatterPart, chunk.PlacementClass, SpillLayout.ComputeRecordFrameBytes(partLen), gens[t], 1);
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
            }
            catch
            {
                if (scatterCreated && !moved)
                {
                    if (publishedCount == tileCount)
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
                            _tileAllocator.AbortReservedTile(ids[t], gens[t]);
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
                        _tileAllocator.AbortReservedTile(ids[t], gens[t]);
                    }
                }
                throw;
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

        private SpillTileReservationOutcome ReserveTilesWithCollection(int tileCount, bool declinable, bool useEmergencyReserve)
        {
            var outcome = _tileAllocator.TryReserveTiles(
                tileCount,
                useEmergencyReserve: useEmergencyReserve,
                unusedReservedReturnHint: GetPendingTransientTileHint());
            if (outcome != SpillTileReservationOutcome.Declined || declinable)
            {
                return outcome;
            }

            // Non-declinable scatter write: sweep collector fairly and wait out transient pins/metadata.
            return ReserveTilesWithFairCollectionAndWait(tileCount, useEmergencyReserve, _shutdownCts.Token);
        }

        private SpillTileReservationOutcome ReserveTilesWithFairCollectionAndWait(int tileCount, bool useEmergencyReserve, CancellationToken ct)
        {
            int sweepClass = 0;
            int consecutiveZeroGainPasses = 0;
            int classesSweptWithZeroGain = 0;
            while (true)
            {
                ct.ThrowIfCancellationRequested();
                ThrowIfDisposedOrFaultedOrRecovering();

                var outcome = _tileAllocator.TryReserveTiles(
                    tileCount,
                    useEmergencyReserve: useEmergencyReserve,
                    unusedReservedReturnHint: GetPendingTransientTileHint());
                if (outcome == SpillTileReservationOutcome.Reserved || outcome == SpillTileReservationOutcome.Impossible)
                {
                    return outcome;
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
                    // Pass 0 per class uses sparsest-first selection (advanceCursorOnOverflow: false) so widely
                    // separated sparse tiles immediately compact; subsequent zero-gain passes use per-class rolling cursor.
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
                        continue;
                    }

                    consecutiveZeroGainPasses++;
                    long classTiles = _tileAllocator.GetLivePackedTilesForClass((SpillPlacementClass)sweepClass);
                    // Minimum guaranteed rolling stride is maxCandidates / 2 = 16 tiles per pass under mixed
                    // overflow + indivisible tail-eviction, so size maxSweepPasses against stride 16 (F56).
                    long maxSweepPasses = Math.Max(1L, (classTiles + 15L) / 16L) + 2L;
                    if (hadMoreCandidates && consecutiveZeroGainPasses < maxSweepPasses)
                    {
                        // More eligible candidate tiles remain in this placement class outside this 32-tile window;
                        // sweep them before moving on or declaring impossibility (F9 / F27).
                        continue;
                    }

                    sweepClass = (sweepClass + 1) % PlacementClassCount;
                    consecutiveZeroGainPasses = 0;
                    classesSweptWithZeroGain++;
                    if (classesSweptWithZeroGain < PlacementClassCount)
                    {
                        continue;
                    }
                }

                bool hasTransientPending =
                    _tileAllocator.PinnedPendingReturnTiles > 0 ||
                    _scatterRegistry.RetiredPendingUnpinTiles > 0 ||
                    _metadataBudget.TransientBytes > 0 ||
                    _tileAllocator.ActiveEmergencyCollectorTiles > 0;

                if (hasTransientPending)
                {
                    // Transient reader pins, scatter returns, collector reservations, or metadata growth are in flight; yield and retry.
                    consecutiveZeroGainPasses = 0;
                    classesSweptWithZeroGain = 0;
                    Thread.Sleep(5);
                    continue;
                }

                // Synchronize the final collectorReclaimableGainHint: 0 impossibility check with _collectorLock
                // so a concurrent background/idle collector temporarily holding emergency reserve tiles cannot
                // cause a false Impossible (F48).
                lock (_collectorLock)
                {
                    outcome = _tileAllocator.TryReserveTiles(
                        tileCount,
                        useEmergencyReserve: useEmergencyReserve,
                        collectorReclaimableGainHint: 0,
                        unusedReservedReturnHint: GetPendingTransientTileHint());
                }
                if (outcome == SpillTileReservationOutcome.Reserved || outcome == SpillTileReservationOutcome.Impossible)
                {
                    return outcome;
                }

                // TryReserveTiles(..., collectorReclaimableGainHint: 0) returned Declined strictly because
                // transient work made the request eventually satisfiable. Never fall through to Impossible
                // if that transient work completes between releasing _collectorLock and re-checking (F51).
                consecutiveZeroGainPasses = 0;
                classesSweptWithZeroGain = 0;
                if (_tileAllocator.PinnedPendingReturnTiles > 0 ||
                    _scatterRegistry.RetiredPendingUnpinTiles > 0 ||
                    _metadataBudget.TransientBytes > 0 ||
                    _tileAllocator.ActiveEmergencyCollectorTiles > 0)
                {
                    Thread.Sleep(5);
                }
            }
        }

        /// <summary>
        /// Seals all open chunks and waits until every queued chunk has finished flushing to disk.
        /// </summary>
        internal Task FlushAllAsync(CancellationToken ct = default)
        {
            TaskCompletionSource? tcs = null;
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
                    return Task.CompletedTask;
                }
                tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                (_flushIdleWaiters ??= new List<TaskCompletionSource>()).Add(tcs);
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
