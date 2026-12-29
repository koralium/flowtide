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
using System.IO.Pipelines;

namespace FlowtideDotNet.Storage.Spill
{
    internal enum RemoteWorkPassOutcome : byte
    {
        Progressed = 0,
        NoWork = 1,
        DeclinedActionable = 2,
        DeclinedWaitingOnPins = 3,
        DeclinedTransient = 4,
        Impossible = 5,
        Failed = 6,
        StaleEpoch = 7
    }

    internal sealed partial class SpillStore
    {
        private static readonly SpillPlacementClass[] s_emergencyOffloadClasses =
            { SpillPlacementClass.EphemeralTree, SpillPlacementClass.Committing, SpillPlacementClass.StagingBuffer };
        private static readonly SpillPlacementClass[] s_softOffloadClasses =
            { SpillPlacementClass.EphemeralTree, SpillPlacementClass.Committing };

        private readonly struct PlannedLocalOffloadRecord
        {
            public readonly int HandleId;
            public readonly int Incarnation;
            public readonly long PageId;
            public readonly long SpillVersion;
            public readonly SpillLocationKind OldLocationKind;
            public readonly uint OldLocation;
            public readonly uint OldOffset;
            public readonly uint PayloadLength;
            public readonly SpillRecordClass RecordClass;
            public readonly SpillPlacementClass PlacementClass;
            public readonly int RemoteOffset;
            public readonly int FrameBytes;

            public PlannedLocalOffloadRecord(
                int handleId,
                int incarnation,
                long pageId,
                long spillVersion,
                SpillLocationKind oldLocationKind,
                uint oldLocation,
                uint oldOffset,
                uint payloadLength,
                SpillRecordClass recordClass,
                SpillPlacementClass placementClass,
                int remoteOffset,
                int frameBytes)
            {
                HandleId = handleId;
                Incarnation = incarnation;
                PageId = pageId;
                SpillVersion = spillVersion;
                OldLocationKind = oldLocationKind;
                OldLocation = oldLocation;
                OldOffset = oldOffset;
                PayloadLength = payloadLength;
                RecordClass = recordClass;
                PlacementClass = placementClass;
                RemoteOffset = remoteOffset;
                FrameBytes = frameBytes;
            }
        }

        private readonly struct PlannedCompactionRecord
        {
            public readonly int HandleId;
            public readonly int Incarnation;
            public readonly long PageId;
            public readonly long SpillVersion;
            public readonly uint OldSlotId;
            public readonly uint OldGeneration;
            public readonly uint OldOffset;
            public readonly uint PayloadLength;
            public readonly SpillRecordClass RecordClass;
            public readonly SpillPlacementClass PlacementClass;
            public readonly int NewOffset;
            public readonly int FrameBytes;

            public PlannedCompactionRecord(
                int handleId,
                int incarnation,
                long pageId,
                long spillVersion,
                uint oldSlotId,
                uint oldGeneration,
                uint oldOffset,
                uint payloadLength,
                SpillRecordClass recordClass,
                SpillPlacementClass placementClass,
                int newOffset,
                int frameBytes)
            {
                HandleId = handleId;
                Incarnation = incarnation;
                PageId = pageId;
                SpillVersion = spillVersion;
                OldSlotId = oldSlotId;
                OldGeneration = oldGeneration;
                OldOffset = oldOffset;
                PayloadLength = payloadLength;
                RecordClass = recordClass;
                PlacementClass = placementClass;
                NewOffset = newOffset;
                FrameBytes = frameBytes;
            }
        }

        internal async ValueTask<RemoteWorkPassOutcome> RunRemoteOffloadPassAsync(
            SpillRemoteTier remote,
            bool emergency,
            bool deletesHealthy,
            bool compactionHealthy,
            CancellationToken workerCt)
        {
            long offloadEpoch = Volatile.Read(ref _recoveryEpoch);
            if (!CanPublishForEpoch(offloadEpoch) || Volatile.Read(ref _disposed) != 0 || remote.HasPendingDeadJournals())
            {
                return RemoteWorkPassOutcome.StaleEpoch;
            }

            if (remote.TryEnterRemoteOp(out CancellationToken opToken) != RemoteOpAdmission.Admitted)
            {
                return RemoteWorkPassOutcome.StaleEpoch;
            }

            var victims = new List<SpillOffloadVictim>(16);
            var packedEnded = new List<bool>(16);
            var runPins = new List<(uint TileIndex, uint Generation)>(16);
            var scatterHeadPinned = new List<bool>(16);
            var scatterPins = new List<SpillScatterPin>(4);
            var planned = new List<PlannedLocalOffloadRecord>(64);
            SpillPooledBuffer uploadBuf = default;
            Exception? terminalLocalStorageError = null;

            try
            {
                if (!CanPublishForEpoch(offloadEpoch))
                {
                    return RemoteWorkPassOutcome.StaleEpoch;
                }

                // Avoid scanning or reading local tiles when remote debt or headroom already blocks ordinary uploads.
                var quickAdmission = remote.Directory.CheckQuickOffloadAdmission(deletesHealthy, compactionHealthy, out bool quickWaitingOnPins);
                if (quickAdmission == RemoteReservationOutcome.Declined)
                {
                    return quickWaitingOnPins ? RemoteWorkPassOutcome.DeclinedWaitingOnPins : RemoteWorkPassOutcome.DeclinedActionable;
                }
                if (quickAdmission == RemoteReservationOutcome.Impossible)
                {
                    return LocalInUseBytes > 0 ? RemoteWorkPassOutcome.Impossible : RemoteWorkPassOutcome.NoWork;
                }

                long maxRemoteBytes = remote.Directory.MaxRemoteBytes;
                remote.Directory.GetOffloadBudgetSnapshot(out bool remoteEmpty, out long remHeadroom);
                int packTargetBytes = remote.Directory.RemoteBlobTargetBytes;
                if (maxRemoteBytes > 0 && remHeadroom > 0 && remHeadroom < packTargetBytes)
                {
                    packTargetBytes = (int)remHeadroom;
                }

                // Match SpillRemoteBlobDirectory admission: a single indivisible record may exceed RemoteBlobTargetBytes
                // up to remaining ordinary headroom when remote is non-empty, or up to MaxRemoteBytes when remote is empty.
                long maxSingleVictimBytes = maxRemoteBytes < 0
                    ? long.MaxValue
                    : (remoteEmpty ? maxRemoteBytes : remHeadroom);
                int allocatorFilterMaxBytes = maxSingleVictimBytes < int.MaxValue ? (int)maxSingleVictimBytes : -1;
                int maxTiles = Math.Clamp((packTargetBytes / SpillLayout.TileSizeBytes) + 2, 4, 64);

                const int extentsPerSlice = 16;
                var classes = emergency ? s_emergencyOffloadClasses : s_softOffloadClasses;
                int passCount = emergency ? 1 : 3;

                int packedBytes = 0;
                byte primaryPlacementClass = 0;
                int totalEmptiedEmptyVictims = 0;
                int minSkippedReclaimableBytes = int.MaxValue;
                bool skippedExceedsMaxCap = false;
                bool anyMarkedSecondChance = false;
                bool foundBatch = false;

                for (int pass = 0; pass < passCount && !foundBatch; pass++)
                {
                    if (pass > 0 && !anyMarkedSecondChance)
                    {
                        break;
                    }
                    anyMarkedSecondChance = false;

                    for (int ci = 0; ci < classes.Length && !foundBatch; ci++)
                    {
                        var targetClass = classes[ci];
                        long cursor = remote.GetOffloadCursorTile(targetClass);
                        long observedTotalTiles = _tileAllocator.TotalTiles;
                        long tilesRemaining = observedTotalTiles;

                        while (tilesRemaining > 0)
                        {
                            if (!CanPublishForEpoch(offloadEpoch) || workerCt.IsCancellationRequested || opToken.IsCancellationRequested)
                            {
                                return RemoteWorkPassOutcome.StaleEpoch;
                            }

                            victims.Clear();
                            packedEnded.Clear();
                            scatterHeadPinned.Clear();

                            int selected = _tileAllocator.TrySelectOffloadVictimsSlice(
                                targetClass,
                                emergency,
                                secondChancePass: pass,
                                maxTiles,
                                packTargetBytes,
                                maxSingleVictimLiveBytes: allocatorFilterMaxBytes,
                                maxExtentsToScan: extentsPerSlice,
                                ref cursor,
                                ref tilesRemaining,
                                ref observedTotalTiles,
                                victims,
                                out int sliceMinSkippedTileBytes,
                                out bool sliceMarkedSecondChance);

                            if (sliceMarkedSecondChance)
                            {
                                anyMarkedSecondChance = true;
                            }

                            if (sliceMinSkippedTileBytes < int.MaxValue)
                            {
                                if (maxRemoteBytes > 0 && sliceMinSkippedTileBytes > maxRemoteBytes)
                                {
                                    skippedExceedsMaxCap = true;
                                }
                                else if (sliceMinSkippedTileBytes < minSkippedReclaimableBytes)
                                {
                                    minSkippedReclaimableBytes = sliceMinSkippedTileBytes;
                                }
                            }

                            if (selected == 0)
                            {
                                continue;
                            }

                            for (int i = 0; i < victims.Count; i++)
                            {
                                packedEnded.Add(victims[i].Kind != SpillTileKind.Packed);
                                scatterHeadPinned.Add(victims[i].Kind == SpillTileKind.ScatterPart);
                                if (victims[i].Kind == SpillTileKind.RunStart)
                                {
                                    runPins.Add((victims[i].TileIndex, victims[i].Generation));
                                }
                            }

                            int sliceEmptied;
                            int sliceMinSkipped;
                            bool sliceSkippedMaxCap;
                            try
                            {
                                packedBytes = ScanAndPackOffloadVictims(
                                    victims,
                                    packedEnded,
                                    runPins,
                                    scatterHeadPinned,
                                    scatterPins,
                                    packTargetBytes,
                                    maxRemoteBytes,
                                    maxSingleVictimBytes,
                                    planned,
                                    out uploadBuf,
                                    out primaryPlacementClass,
                                    out sliceEmptied,
                                    out sliceMinSkipped,
                                    out sliceSkippedMaxCap);
                            }
                            catch (Exception ex) when (ex is IOException or InvalidDataException or UnauthorizedAccessException)
                            {
                                terminalLocalStorageError = ex;
                                return RemoteWorkPassOutcome.Failed;
                            }

                            totalEmptiedEmptyVictims += sliceEmptied;
                            if (sliceMinSkipped < minSkippedReclaimableBytes)
                            {
                                minSkippedReclaimableBytes = sliceMinSkipped;
                            }
                            if (sliceSkippedMaxCap)
                            {
                                skippedExceedsMaxCap = true;
                            }

                            if (packedBytes > 0 && planned.Count > 0)
                            {
                                foundBatch = true;
                                break;
                            }

                            ReleaseOffloadSourcePins(victims, packedEnded, runPins, scatterHeadPinned, scatterPins, out int emptiedInSlice);
                            totalEmptiedEmptyVictims += emptiedInSlice;
                            if (uploadBuf.IsValid)
                            {
                                uploadBuf.Dispose();
                                uploadBuf = default;
                            }
                            planned.Clear();
                        }

                        remote.SetOffloadCursorTile(targetClass, cursor);
                    }
                }

                if (packedBytes == 0 || planned.Count == 0)
                {
                    if (totalEmptiedEmptyVictims > 0)
                    {
                        remote.RecordLocalTilesFreed(totalEmptiedEmptyVictims);
                        return RemoteWorkPassOutcome.Progressed;
                    }
                    if (minSkippedReclaimableBytes < int.MaxValue)
                    {
                        var reclaimCheck = remote.Directory.CheckCanReserveOrReclaim(
                            minSkippedReclaimableBytes,
                            deletesHealthy,
                            compactionHealthy,
                            out bool reclaimPinWait);
                        if (reclaimCheck == RemoteReservationOutcome.Declined)
                        {
                            return reclaimPinWait ? RemoteWorkPassOutcome.DeclinedWaitingOnPins : RemoteWorkPassOutcome.DeclinedActionable;
                        }
                        if (reclaimCheck == RemoteReservationOutcome.Reserved)
                        {
                            return RemoteWorkPassOutcome.DeclinedTransient;
                        }
                        return emergency ? RemoteWorkPassOutcome.Impossible : RemoteWorkPassOutcome.NoWork;
                    }
                    if (skippedExceedsMaxCap && emergency)
                    {
                        return RemoteWorkPassOutcome.Impossible;
                    }
                    return RemoteWorkPassOutcome.NoWork;
                }

                if (!CanPublishForEpoch(offloadEpoch))
                {
                    return RemoteWorkPassOutcome.StaleEpoch;
                }

                var reservation = remote.Directory.TryReserveUploadSlot(
                    packedBytes,
                    isCompaction: false,
                    deletesHealthy: deletesHealthy,
                    compactionHealthy: compactionHealthy,
                    placementClass: primaryPlacementClass,
                    out uint slotId,
                    out uint slotGen,
                    out ulong fileId,
                    out bool waitingOnPinsOnly);

                if (reservation == RemoteReservationOutcome.Impossible)
                {
                    return RemoteWorkPassOutcome.Impossible;
                }
                if (reservation == RemoteReservationOutcome.Declined)
                {
                    if (waitingOnPinsOnly)
                    {
                        return RemoteWorkPassOutcome.DeclinedWaitingOnPins;
                    }
                    // Distinguish transient metadata refusal when capacity actually fits.
                    long currentRemHeadroom = remote.Directory.GetRemainingOrdinaryHeadroomBytes();
                    if (remote.Directory.DeletingBytes < remote.Directory.MaxDeletionDebtBytes &&
                        (remote.Directory.MaxRemoteBytes < 0 || packedBytes <= currentRemHeadroom))
                    {
                        return RemoteWorkPassOutcome.DeclinedTransient;
                    }
                    return RemoteWorkPassOutcome.DeclinedActionable;
                }

                using var linked = CancellationTokenSource.CreateLinkedTokenSource(opToken, workerCt);
                var ct = linked.Token;

                bool uploaded = false;
                bool uploadCanceled = false;
                bool journalReady = false;
                try
                {
                    try
                    {
                        remote.EnsureOwnJournalCreated();
                        remote.RecordPendingFileIdBeforeUpload(fileId);
                        journalReady = true;
                    }
                    catch (ObjectDisposedException)
                    {
                        uploadCanceled = true;
                    }
                    catch (Exception ex)
                    {
                        remote.RecordLocalJournalFailure(isCompaction: false, ex);
                    }

                    if (journalReady)
                    {
                        if (remote.OnBeforeOffloadUploadForTests != null)
                        {
                            await remote.OnBeforeOffloadUploadForTests(fileId, ct).ConfigureAwait(false);
                        }
                        await remote.UploadBlobAsync(fileId, uploadBuf.Memory.Slice(0, packedBytes), ct).ConfigureAwait(false);
                        uploaded = true;
                    }
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    uploadCanceled = true;
                }
                catch (Exception ex)
                {
                    remote.RecordUploadFailure(ex);
                }
                finally
                {
                    if (uploadBuf.IsValid)
                    {
                        uploadBuf.Dispose();
                        uploadBuf = default;
                    }
                }

                if (!uploaded || !CanPublishForEpoch(offloadEpoch))
                {
                    if (!journalReady)
                    {
                        remote.AbortUploadingSlot(slotId, slotGen);
                    }
                    else
                    {
                        remote.RetireUploadingSlotToDeleting(slotId, slotGen);
                    }
                    return uploadCanceled || !CanPublishForEpoch(offloadEpoch)
                        ? RemoteWorkPassOutcome.StaleEpoch
                        : RemoteWorkPassOutcome.Failed;
                }

                remote.Directory.PublishSlot(slotId, slotGen, packedBytes, packedBytes, planned.Count);
                int movedCount;
                try
                {
                    movedCount = PublishOffloadedRecords(remote, offloadEpoch, slotId, slotGen, planned);
                }
                finally
                {
                    ReleaseOffloadSourcePins(victims, packedEnded, runPins, scatterHeadPinned, scatterPins, out int emptiedLocal);
                    remote.EndPublish(slotId, slotGen);
                    if (emptiedLocal > 0)
                    {
                        remote.RecordLocalTilesFreed(emptiedLocal);
                    }
                }

                remote.RecordUploadSuccess(packedBytes, movedCount > 0);
                return RemoteWorkPassOutcome.Progressed;
            }
            finally
            {
                if (uploadBuf.IsValid)
                {
                    uploadBuf.Dispose();
                }
                ReleaseOffloadSourcePins(victims, packedEnded, runPins, scatterHeadPinned, scatterPins, out int emptiedInFinally);
                if (emptiedInFinally > 0)
                {
                    remote.RecordLocalTilesFreed(emptiedInFinally);
                }
                remote.ExitRemoteOp();
                if (terminalLocalStorageError != null)
                {
                    TriggerTerminalFailure(terminalLocalStorageError, offloadEpoch, dispatchCallbackAsync: true);
                }
            }
        }

        private int ScanAndPackOffloadVictims(
            List<SpillOffloadVictim> victims,
            List<bool> packedEnded,
            List<(uint TileIndex, uint Generation)> runPins,
            List<bool> scatterHeadPinned,
            List<SpillScatterPin> scatterPins,
            int packTargetBytes,
            long maxRemoteBytes,
            long maxSingleVictimBytes,
            List<PlannedLocalOffloadRecord> planned,
            out SpillPooledBuffer uploadBuf,
            out byte primaryPlacementClass,
            out int emptiedEmptyVictims,
            out int minSkippedReclaimableBytes,
            out bool skippedExceedsMaxCap)
        {
            uploadBuf = default;
            primaryPlacementClass = (byte)victims[0].PlacementClass;
            emptiedEmptyVictims = 0;
            minSkippedReclaimableBytes = int.MaxValue;
            skippedExceedsMaxCap = false;

            int writePos = 0;
            var transport = Volatile.Read(ref _transport);
            SpillPooledBuffer tileReadBuf = default;
            var leases = new TreeLeaseCache();

            try
            {
                for (int v = 0; v < victims.Count; v++)
                {
                    var victim = victims[v];

                    // Stop adding new victims once we have already reached packTargetBytes; release remaining victim pins early.
                    if (planned.Count > 0 && writePos >= packTargetBytes)
                    {
                        ReleaseUnscannedVictimPin(victim, v, packedEnded, runPins, scatterHeadPinned);
                        continue;
                    }

                    if (victim.Kind == SpillTileKind.Packed)
                    {
                        if (!tileReadBuf.IsValid)
                        {
                            if (!_scratchPool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: true, out tileReadBuf))
                            {
                                break;
                            }
                        }

                        var tileSpan = tileReadBuf.Span.Slice(0, SpillLayout.TileSizeBytes);
                        RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(victim.TileIndex), tileSpan);
                        var tileHdr = SpillTileHeader.ReadFrom(tileSpan);
                        if (tileHdr.Kind != SpillTileKind.Packed || tileHdr.UsedBytes < SpillLayout.TileHeaderSize || tileHdr.UsedBytes > SpillLayout.TileSizeBytes)
                        {
                            throw new InvalidDataException($"Corrupt packed tile header on offload-pinned tile {victim.TileIndex}: kind={tileHdr.Kind}, usedBytes={tileHdr.UsedBytes}.");
                        }

                        int survivorsInTile = 0;
                        int tileTotalLiveFrameBytes = 0;
                        int tileRecordStart = planned.Count;
                        int tileWriteStart = writePos;
                        int offsetInTile = SpillLayout.TileHeaderSize;
                        int tileUsed = tileHdr.UsedBytes;
                        bool overflowedBatch = false;

                        while (offsetInTile + SpillLayout.RecordHeaderSize <= tileUsed)
                        {
                            var recHdr = SpillRecordHeader.ReadFrom(tileSpan.Slice(offsetInTile, SpillLayout.RecordHeaderSize));
                            if (recHdr.PayloadLength < 0 || recHdr.PayloadLength > SpillLayout.MaxPackedPayloadBytes)
                            {
                                throw new InvalidDataException($"Corrupt payload length {recHdr.PayloadLength} on offload-pinned packed tile {victim.TileIndex} at offset {offsetInTile}.");
                            }
                            int frameBytes = SpillLayout.ComputeRecordFrameBytes(recHdr.PayloadLength);
                            if (frameBytes <= 0 || offsetInTile + frameBytes > tileUsed)
                            {
                                break;
                            }

                            if (recHdr.HandleId >= 0)
                            {
                                var lease = leases.GetOrAcquire(_treeRegistry, recHdr.HandleId, recHdr.Incarnation);
                                if (lease != null &&
                                    lease.Table.TryGet(recHdr.PageId, out var cur) &&
                                    cur.SpillVersion == recHdr.SpillVersion &&
                                    cur.LocationKind == SpillLocationKind.LocalTile &&
                                    cur.Location == victim.TileIndex &&
                                    cur.Offset == (uint)offsetInTile)
                                {
                                    tileTotalLiveFrameBytes += frameBytes;
                                    if (overflowedBatch)
                                    {
                                        offsetInTile += frameBytes;
                                        continue;
                                    }
                                    bool exceedsCurrentLimit = tileRecordStart > 0
                                        ? (writePos + frameBytes > packTargetBytes)
                                        : (maxRemoteBytes > 0 && tileTotalLiveFrameBytes > maxSingleVictimBytes);
                                    if (exceedsCurrentLimit)
                                    {
                                        overflowedBatch = true;
                                        offsetInTile += frameBytes;
                                        continue;
                                    }

                                    int minBufCap = Math.Max(packTargetBytes, tileRecordStart == 0 ? tileUsed : frameBytes);
                                    if (!EnsureUploadBuffer(ref uploadBuf, minBufCap, writePos + frameBytes))
                                    {
                                        overflowedBatch = true;
                                        offsetInTile += frameBytes;
                                        continue;
                                    }

                                    var remoteHdr = new SpillRecordHeader(
                                        recHdr.HandleId,
                                        recHdr.Incarnation,
                                        recHdr.PageId,
                                        recHdr.SpillVersion,
                                        recHdr.PayloadLength,
                                        tileCount: 0,
                                        flags: SpillRecordHeader.PackFlags(cur.RecordClass, cur.PlacementClass));
                                    remoteHdr.WriteTo(uploadBuf.Span.Slice(writePos, SpillLayout.RecordHeaderSize));
                                    if (recHdr.PayloadLength > 0)
                                    {
                                        tileSpan.Slice(offsetInTile + SpillLayout.RecordHeaderSize, recHdr.PayloadLength)
                                            .CopyTo(uploadBuf.Span.Slice(writePos + SpillLayout.RecordHeaderSize, recHdr.PayloadLength));
                                    }

                                    if (planned.Count == 0)
                                    {
                                        primaryPlacementClass = (byte)cur.PlacementClass;
                                    }
                                    planned.Add(new PlannedLocalOffloadRecord(
                                        recHdr.HandleId,
                                        recHdr.Incarnation,
                                        recHdr.PageId,
                                        recHdr.SpillVersion,
                                        SpillLocationKind.LocalTile,
                                        victim.TileIndex,
                                        (uint)offsetInTile,
                                        cur.Length,
                                        cur.RecordClass,
                                        cur.PlacementClass,
                                        writePos,
                                        frameBytes));
                                    writePos += frameBytes;
                                    survivorsInTile++;
                                }
                            }

                            offsetInTile += frameBytes;
                        }

                        if (overflowedBatch)
                        {
                            // Keep whole-victim atomicity: roll back partial records from this tile and release its pin now.
                            planned.RemoveRange(tileRecordStart, planned.Count - tileRecordStart);
                            writePos = tileWriteStart;
                            packedEnded[v] = true;
                            _tileAllocator.EndCollectAndCheckEmptied(victim.TileIndex, victim.Generation);
                            if (tileRecordStart == 0 && tileTotalLiveFrameBytes > 0)
                            {
                                if (maxRemoteBytes > 0 && tileTotalLiveFrameBytes > maxRemoteBytes)
                                {
                                    skippedExceedsMaxCap = true;
                                }
                                else if (tileTotalLiveFrameBytes < minSkippedReclaimableBytes)
                                {
                                    minSkippedReclaimableBytes = tileTotalLiveFrameBytes;
                                }
                            }
                            continue;
                        }

                        if (survivorsInTile == 0)
                        {
                            packedEnded[v] = true;
                            if (_tileAllocator.EndCollectAndCheckEmptied(victim.TileIndex, victim.Generation))
                            {
                                emptiedEmptyVictims++;
                            }
                        }
                    }
                    else if (victim.Kind == SpillTileKind.RunStart)
                    {
                        if (!tileReadBuf.IsValid && !_scratchPool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: true, out tileReadBuf))
                        {
                            break;
                        }

                        int headReadLen = Math.Min(SpillLayout.TileSizeBytes, Math.Max(4096, transport.RequiresAlignedTransfers ? transport.Alignment : 4096));
                        var headSpan = tileReadBuf.Span.Slice(0, headReadLen);
                        RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(victim.TileIndex), headSpan);
                        var tileHdr = SpillTileHeader.ReadFrom(headSpan);
                        if (tileHdr.Kind != SpillTileKind.RunStart)
                        {
                            UnpinRunTileFromList(runPins, victim.TileIndex, victim.Generation);
                            continue;
                        }

                        var recHdr = SpillRecordHeader.ReadFrom(headSpan.Slice(SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                        if (recHdr.HandleId < 0 || recHdr.TileCount < 2)
                        {
                            UnpinRunTileFromList(runPins, victim.TileIndex, victim.Generation);
                            continue;
                        }

                        var lease = leases.GetOrAcquire(_treeRegistry, recHdr.HandleId, recHdr.Incarnation);
                        if (lease == null)
                        {
                            UnpinRunTileFromList(runPins, victim.TileIndex, victim.Generation);
                            continue;
                        }

                        SpillTableEntry cur = default;
                        int payloadLen = 0;
                        int frameBytes = 0;
                        int runTileCount = 0;
                        int pinnedBefore = runPins.Count;
                        bool matchedAndPinned = false;
                        bool skippedByFit = false;

                        // Validate entry and pin all continuation tiles atomically under Table.SyncRoot to prevent ABA reuse.
                        lock (lease.Table.SyncRoot)
                        {
                            if (lease.Table.TryGet_Locked(recHdr.PageId, out cur) &&
                                cur.SpillVersion == recHdr.SpillVersion &&
                                cur.LocationKind == SpillLocationKind.LocalTile &&
                                cur.RecordClass == SpillRecordClass.Run &&
                                cur.Location == victim.TileIndex)
                            {
                                payloadLen = (int)cur.Length;
                                frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                                bool unfitRecord = (maxRemoteBytes > 0 && frameBytes > maxRemoteBytes)
                                    || (planned.Count > 0 ? (writePos + frameBytes > packTargetBytes) : (maxRemoteBytes > 0 && frameBytes > maxSingleVictimBytes));
                                if (unfitRecord)
                                {
                                    skippedByFit = true;
                                }
                                else
                                {
                                    runTileCount = SpillLayout.ComputeTileCount(payloadLen);
                                    bool allContPinned = true;
                                    for (int t = 1; t < runTileCount; t++)
                                    {
                                        if (!_tileAllocator.TryPinLiveTile(victim.TileIndex + (uint)t, out uint contGen))
                                        {
                                            allContPinned = false;
                                            break;
                                        }
                                        runPins.Add((victim.TileIndex + (uint)t, contGen));
                                    }
                                    if (allContPinned)
                                    {
                                        matchedAndPinned = true;
                                    }
                                    else
                                    {
                                        for (int p = runPins.Count - 1; p >= pinnedBefore; p--)
                                        {
                                            _tileAllocator.UnpinTile(runPins[p].TileIndex, runPins[p].Generation);
                                            runPins.RemoveAt(p);
                                        }
                                    }
                                }
                            }
                        }

                        if (!matchedAndPinned)
                        {
                            UnpinRunTileFromList(runPins, victim.TileIndex, victim.Generation);
                            if (skippedByFit && planned.Count == 0)
                            {
                                if (maxRemoteBytes > 0 && frameBytes > maxRemoteBytes)
                                {
                                    skippedExceedsMaxCap = true;
                                }
                                else if (frameBytes < minSkippedReclaimableBytes)
                                {
                                    minSkippedReclaimableBytes = frameBytes;
                                }
                            }
                            continue;
                        }

                        if (!EnsureUploadBuffer(ref uploadBuf, Math.Max(packTargetBytes, frameBytes), writePos + frameBytes))
                        {
                            for (int p = runPins.Count - 1; p >= pinnedBefore; p--)
                            {
                                _tileAllocator.UnpinTile(runPins[p].TileIndex, runPins[p].Generation);
                                runPins.RemoveAt(p);
                            }
                            UnpinRunTileFromList(runPins, victim.TileIndex, victim.Generation);
                            break;
                        }

                        using (var runPayloadBuf = ReadRunTilesIntoScratch(recHdr.HandleId, recHdr.PageId, in cur, runTileCount))
                        {
                            var remoteHdr = new SpillRecordHeader(
                                recHdr.HandleId,
                                recHdr.Incarnation,
                                recHdr.PageId,
                                recHdr.SpillVersion,
                                payloadLen,
                                tileCount: 0,
                                flags: SpillRecordHeader.PackFlags(cur.RecordClass, cur.PlacementClass));
                            remoteHdr.WriteTo(uploadBuf.Span.Slice(writePos, SpillLayout.RecordHeaderSize));
                            if (payloadLen > 0)
                            {
                                runPayloadBuf.Span.Slice(0, payloadLen)
                                    .CopyTo(uploadBuf.Span.Slice(writePos + SpillLayout.RecordHeaderSize, payloadLen));
                            }
                        }

                        if (planned.Count == 0)
                        {
                            primaryPlacementClass = (byte)cur.PlacementClass;
                        }
                        planned.Add(new PlannedLocalOffloadRecord(
                            recHdr.HandleId,
                            recHdr.Incarnation,
                            recHdr.PageId,
                            recHdr.SpillVersion,
                            SpillLocationKind.LocalTile,
                            victim.TileIndex,
                            cur.Offset,
                            cur.Length,
                            cur.RecordClass,
                            cur.PlacementClass,
                            writePos,
                            frameBytes));
                        writePos += frameBytes;
                    }
                    else if (victim.Kind == SpillTileKind.ScatterPart)
                    {
                        if (!tileReadBuf.IsValid && !_scratchPool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: true, out tileReadBuf))
                        {
                            break;
                        }

                        int headReadLen = Math.Min(SpillLayout.TileSizeBytes, Math.Max(4096, transport.RequiresAlignedTransfers ? transport.Alignment : 4096));
                        var headSpan = tileReadBuf.Span.Slice(0, headReadLen);
                        RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(victim.TileIndex), headSpan);
                        var tileHdr = SpillTileHeader.ReadFrom(headSpan);
                        if (tileHdr.Kind != SpillTileKind.ScatterPart)
                        {
                            scatterHeadPinned[v] = false;
                            _tileAllocator.UnpinTile(victim.TileIndex, victim.Generation);
                            continue;
                        }

                        var partHdr = SpillPartHeader.ReadFrom(headSpan.Slice(SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                        if (partHdr.PartIndex != 0 || partHdr.HandleId < 0)
                        {
                            scatterHeadPinned[v] = false;
                            _tileAllocator.UnpinTile(victim.TileIndex, victim.Generation);
                            continue;
                        }

                        var lease = leases.GetOrAcquire(_treeRegistry, partHdr.HandleId, partHdr.Incarnation);
                        if (lease == null ||
                            !lease.Table.TryGet(partHdr.PageId, out var cur) ||
                            cur.SpillVersion != partHdr.SpillVersion ||
                            cur.LocationKind != SpillLocationKind.Scatter)
                        {
                            scatterHeadPinned[v] = false;
                            _tileAllocator.UnpinTile(victim.TileIndex, victim.Generation);
                            continue;
                        }

                        int payloadLen = (int)cur.Length;
                        int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                        bool unfitScatter = (maxRemoteBytes > 0 && frameBytes > maxRemoteBytes)
                            || (planned.Count > 0 ? (writePos + frameBytes > packTargetBytes) : (maxRemoteBytes > 0 && frameBytes > maxSingleVictimBytes));
                        if (unfitScatter)
                        {
                            scatterHeadPinned[v] = false;
                            _tileAllocator.UnpinTile(victim.TileIndex, victim.Generation);
                            if (planned.Count == 0)
                            {
                                if (maxRemoteBytes > 0 && frameBytes > maxRemoteBytes)
                                {
                                    skippedExceedsMaxCap = true;
                                }
                                else if (frameBytes < minSkippedReclaimableBytes)
                                {
                                    minSkippedReclaimableBytes = frameBytes;
                                }
                            }
                            continue;
                        }

                        if (!_scatterRegistry.TryPin(cur.Location, cur.Offset, out var scatterPin))
                        {
                            scatterHeadPinned[v] = false;
                            _tileAllocator.UnpinTile(victim.TileIndex, victim.Generation);
                            continue;
                        }

                        // Verify Tiles[0] matches the selected scatter-head tile, then immediately drop tile 0's pin.
                        bool headMatches = scatterPin.TileCount > 0 && scatterPin.Tiles[0] == victim.TileIndex;
                        scatterHeadPinned[v] = false;
                        _tileAllocator.UnpinTile(victim.TileIndex, victim.Generation);

                        if (!headMatches)
                        {
                            scatterPin.Dispose();
                            continue;
                        }

                        if (!EnsureUploadBuffer(ref uploadBuf, Math.Max(packTargetBytes, frameBytes), writePos + frameBytes))
                        {
                            scatterPin.Dispose();
                            break;
                        }

                        scatterPins.Add(scatterPin);
                        using (var scatterPayloadBuf = ReadScatterIntoScratch(scatterPin, partHdr.HandleId, partHdr.PageId, in cur))
                        {
                            var remoteHdr = new SpillRecordHeader(
                                partHdr.HandleId,
                                partHdr.Incarnation,
                                partHdr.PageId,
                                partHdr.SpillVersion,
                                payloadLen,
                                tileCount: 0,
                                flags: SpillRecordHeader.PackFlags(cur.RecordClass, cur.PlacementClass));
                            remoteHdr.WriteTo(uploadBuf.Span.Slice(writePos, SpillLayout.RecordHeaderSize));
                            if (payloadLen > 0)
                            {
                                scatterPayloadBuf.Span.Slice(0, payloadLen)
                                    .CopyTo(uploadBuf.Span.Slice(writePos + SpillLayout.RecordHeaderSize, payloadLen));
                            }
                        }

                        if (planned.Count == 0)
                        {
                            primaryPlacementClass = (byte)cur.PlacementClass;
                        }
                        planned.Add(new PlannedLocalOffloadRecord(
                            partHdr.HandleId,
                            partHdr.Incarnation,
                            partHdr.PageId,
                            partHdr.SpillVersion,
                            SpillLocationKind.Scatter,
                            cur.Location,
                            cur.Offset,
                            cur.Length,
                            cur.RecordClass,
                            cur.PlacementClass,
                            writePos,
                            frameBytes));
                        writePos += frameBytes;
                    }
                }
            }
            finally
            {
                leases.Dispose();
                if (tileReadBuf.IsValid)
                {
                    tileReadBuf.Dispose();
                }
            }

            return writePos;
        }

        private bool EnsureUploadBuffer(ref SpillPooledBuffer uploadBuf, int targetCapacity, int requiredBytes)
        {
            if (uploadBuf.IsValid && uploadBuf.Memory.Length >= requiredBytes)
            {
                return true;
            }
            if (uploadBuf.IsValid)
            {
                return false;
            }
            int size = Math.Max(targetCapacity, requiredBytes);
            return _scratchPool.TryRent(size, allowOutOfBudget: true, out uploadBuf);
        }

        private void ReleaseUnscannedVictimPin(
            in SpillOffloadVictim victim,
            int index,
            List<bool> packedEnded,
            List<(uint TileIndex, uint Generation)> runPins,
            List<bool> scatterHeadPinned)
        {
            if (victim.Kind == SpillTileKind.Packed && !packedEnded[index])
            {
                packedEnded[index] = true;
                _tileAllocator.EndCollectAndCheckEmptied(victim.TileIndex, victim.Generation);
            }
            else if (victim.Kind == SpillTileKind.RunStart)
            {
                UnpinRunTileFromList(runPins, victim.TileIndex, victim.Generation);
            }
            else if (victim.Kind == SpillTileKind.ScatterPart && scatterHeadPinned[index])
            {
                scatterHeadPinned[index] = false;
                _tileAllocator.UnpinTile(victim.TileIndex, victim.Generation);
            }
        }

        private void UnpinRunTileFromList(List<(uint TileIndex, uint Generation)> runPins, uint tileIndex, uint gen)
        {
            for (int i = runPins.Count - 1; i >= 0; i--)
            {
                if (runPins[i].TileIndex == tileIndex && runPins[i].Generation == gen)
                {
                    runPins.RemoveAt(i);
                    _tileAllocator.UnpinTile(tileIndex, gen);
                    return;
                }
            }
        }

        private int PublishOffloadedRecords(
            SpillRemoteTier remote,
            long offloadEpoch,
            uint slotId,
            uint slotGen,
            List<PlannedLocalOffloadRecord> planned)
        {
            int moved = 0;
            var leases = new TreeLeaseCache();
            try
            {
                for (int i = 0; i < planned.Count; i++)
                {
                    var rec = planned[i];
                    var lease = CanPublishForEpoch(offloadEpoch)
                        ? leases.GetOrAcquire(_treeRegistry, rec.HandleId, rec.Incarnation)
                        : null;

                    bool didMove = false;
                    if (lease != null)
                    {
                        var remoteEntry = SpillTableEntry.Create(
                            rec.PageId,
                            rec.SpillVersion,
                            SpillLocationKind.RemoteBlob,
                            slotId,
                            (uint)rec.RemoteOffset,
                            rec.PayloadLength,
                            rec.RecordClass,
                            rec.PlacementClass,
                            chunkGeneration: slotGen);

                        lock (lease.Table.SyncRoot)
                        {
                            if (CanPublishForEpoch(offloadEpoch))
                            {
                                didMove = lease.Table.TryConditionalMove_Locked(
                                    rec.PageId,
                                    rec.SpillVersion,
                                    rec.OldLocationKind,
                                    rec.OldLocation,
                                    rec.OldOffset,
                                    in remoteEntry,
                                    expectedChunkGeneration: 0);
                            }
                        }
                    }

                    if (didMove)
                    {
                        var oldEntry = SpillTableEntry.Create(
                            rec.PageId,
                            rec.SpillVersion,
                            rec.OldLocationKind,
                            rec.OldLocation,
                            rec.OldOffset,
                            rec.PayloadLength,
                            rec.RecordClass,
                            rec.PlacementClass,
                            chunkGeneration: 0);
                        ReleaseStorageForEntry(in oldEntry);
                        moved++;
                    }
                    else
                    {
                        remote.ReleaseRecord(slotId, slotGen, rec.FrameBytes);
                    }
                }
            }
            finally
            {
                leases.Dispose();
            }
            return moved;
        }

        private void ReleaseOffloadSourcePins(
            List<SpillOffloadVictim> victims,
            List<bool> packedEnded,
            List<(uint TileIndex, uint Generation)> runPins,
            List<bool> scatterHeadPinned,
            List<SpillScatterPin> scatterPins,
            out int emptiedTiles)
        {
            emptiedTiles = 0;
            long inUseBefore = _tileAllocator.InUseTiles;

            for (int i = 0; i < victims.Count; i++)
            {
                if (victims[i].Kind == SpillTileKind.Packed && i < packedEnded.Count && !packedEnded[i])
                {
                    packedEnded[i] = true;
                    _tileAllocator.EndCollectAndCheckEmptied(victims[i].TileIndex, victims[i].Generation);
                }
                else if (victims[i].Kind == SpillTileKind.ScatterPart && i < scatterHeadPinned.Count && scatterHeadPinned[i])
                {
                    scatterHeadPinned[i] = false;
                    _tileAllocator.UnpinTile(victims[i].TileIndex, victims[i].Generation);
                }
            }

            for (int i = runPins.Count - 1; i >= 0; i--)
            {
                var rp = runPins[i];
                runPins.RemoveAt(i);
                _tileAllocator.UnpinTile(rp.TileIndex, rp.Generation);
            }

            for (int i = scatterPins.Count - 1; i >= 0; i--)
            {
                var sp = scatterPins[i];
                scatterPins.RemoveAt(i);
                sp.Dispose();
            }

            long inUseAfter = _tileAllocator.InUseTiles;
            if (inUseBefore > inUseAfter)
            {
                emptiedTiles = (int)Math.Min(int.MaxValue, inUseBefore - inUseAfter);
            }
        }

        internal async ValueTask<RemoteWorkPassOutcome> RunRemoteCompactionPassAsync(
            SpillRemoteTier remote,
            bool emergency,
            bool deletesHealthy,
            CancellationToken workerCt)
        {
            long compactEpoch = Volatile.Read(ref _recoveryEpoch);
            if (!CanPublishForEpoch(compactEpoch) || Volatile.Read(ref _disposed) != 0)
            {
                return RemoteWorkPassOutcome.StaleEpoch;
            }

            if (remote.TryEnterRemoteOp(out CancellationToken opToken) != RemoteOpAdmission.Admitted)
            {
                return RemoteWorkPassOutcome.StaleEpoch;
            }

            var candidates = new List<RemoteCompactionCandidate>(8);
            var survivors = new List<PlannedCompactionRecord>(64);
            SpillPooledBuffer uploadBuf = default;
            Exception? terminalCompactionError = null;

            try
            {
                if (!CanPublishForEpoch(compactEpoch))
                {
                    return RemoteWorkPassOutcome.StaleEpoch;
                }

                long headroom = remote.Directory.GetRemainingCompactionHeadroomBytes();
                int maxOutputBytes = (int)Math.Min((long)remote.Directory.RemoteBlobTargetBytes, headroom);
                if (maxOutputBytes < SpillLayout.RecordHeaderSize)
                {
                    return RemoteWorkPassOutcome.NoWork;
                }

                int selected = remote.Directory.SelectAndPinCompactionCandidates(emergency, maxOutputBytes, candidates);
                if (selected == 0)
                {
                    return RemoteWorkPassOutcome.NoWork;
                }

                if (!_scratchPool.TryRent(maxOutputBytes, allowOutOfBudget: true, out uploadBuf))
                {
                    return RemoteWorkPassOutcome.DeclinedTransient;
                }

                using var linked = CancellationTokenSource.CreateLinkedTokenSource(opToken, workerCt);
                var ct = linked.Token;

                int writePos = 0;
                byte primaryPlacement = candidates[0].PlacementClass;

                for (int c = 0; c < candidates.Count; c++)
                {
                    var cand = candidates[c];
                    try
                    {
                        writePos = await StreamCompactionCandidateAsync(
                            remote,
                            cand,
                            uploadBuf.Memory.Slice(0, maxOutputBytes),
                            writePos,
                            survivors,
                            ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        return RemoteWorkPassOutcome.StaleEpoch;
                    }
                    catch (InvalidDataException ex)
                    {
                        remote.RecordCompactionFailure(ex);
                        terminalCompactionError = ex;
                        return RemoteWorkPassOutcome.Failed;
                    }
                    catch (Exception ex)
                    {
                        remote.RecordCompactionFailure(ex);
                        return RemoteWorkPassOutcome.Failed;
                    }
                }

                if (survivors.Count == 0 || writePos == 0)
                {
                    // Return Progressed only if unpinning actually retired at least one candidate to Deleting.
                    bool retiredAny = UnpinCompactionCandidates(remote, candidates);
                    if (retiredAny)
                    {
                        remote.RecordCompactionRetireOnlyProgress();
                        return RemoteWorkPassOutcome.Progressed;
                    }
                    return RemoteWorkPassOutcome.NoWork;
                }

                if (!CanPublishForEpoch(compactEpoch))
                {
                    return RemoteWorkPassOutcome.StaleEpoch;
                }

                var reservation = remote.Directory.TryReserveUploadSlot(
                    writePos,
                    isCompaction: true,
                    deletesHealthy: deletesHealthy,
                    compactionHealthy: true,
                    placementClass: primaryPlacement,
                    out uint outSlotId,
                    out uint outSlotGen,
                    out ulong outFileId,
                    out bool waitingOnPinsOnly);

                if (reservation == RemoteReservationOutcome.Impossible)
                {
                    return RemoteWorkPassOutcome.Impossible;
                }
                if (reservation == RemoteReservationOutcome.Declined)
                {
                    return waitingOnPinsOnly ? RemoteWorkPassOutcome.DeclinedWaitingOnPins : RemoteWorkPassOutcome.DeclinedActionable;
                }

                bool uploaded = false;
                bool uploadCanceled = false;
                bool journalReady = false;
                try
                {
                    try
                    {
                        remote.EnsureOwnJournalCreated();
                        remote.RecordPendingFileIdBeforeUpload(outFileId);
                        journalReady = true;
                    }
                    catch (ObjectDisposedException)
                    {
                        uploadCanceled = true;
                    }
                    catch (Exception ex)
                    {
                        remote.RecordLocalJournalFailure(isCompaction: true, ex);
                    }

                    if (journalReady)
                    {
                        if (remote.OnBeforeCompactionUploadForTests != null)
                        {
                            await remote.OnBeforeCompactionUploadForTests(outFileId, ct).ConfigureAwait(false);
                        }
                        await remote.UploadBlobAsync(outFileId, uploadBuf.Memory.Slice(0, writePos), ct).ConfigureAwait(false);
                        uploaded = true;
                    }
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    uploadCanceled = true;
                }
                catch (Exception ex)
                {
                    remote.RecordCompactionFailure(ex);
                }
                finally
                {
                    if (uploadBuf.IsValid)
                    {
                        uploadBuf.Dispose();
                        uploadBuf = default;
                    }
                }

                if (!uploaded || !CanPublishForEpoch(compactEpoch))
                {
                    if (!journalReady)
                    {
                        remote.AbortUploadingSlot(outSlotId, outSlotGen);
                    }
                    else
                    {
                        remote.RetireUploadingSlotToDeleting(outSlotId, outSlotGen);
                    }
                    return uploadCanceled || !CanPublishForEpoch(compactEpoch)
                        ? RemoteWorkPassOutcome.StaleEpoch
                        : RemoteWorkPassOutcome.Failed;
                }

                remote.Directory.PublishSlot(outSlotId, outSlotGen, writePos, writePos, survivors.Count);
                try
                {
                    PublishCompactedRecords(remote, compactEpoch, outSlotId, outSlotGen, survivors);
                }
                finally
                {
                    UnpinCompactionCandidates(remote, candidates);
                    remote.EndPublish(outSlotId, outSlotGen);
                }

                remote.RecordCompactionSuccess(writePos);
                return RemoteWorkPassOutcome.Progressed;
            }
            finally
            {
                if (uploadBuf.IsValid)
                {
                    uploadBuf.Dispose();
                }
                UnpinCompactionCandidates(remote, candidates);
                remote.ExitRemoteOp();
                if (terminalCompactionError != null)
                {
                    TriggerTerminalFailure(terminalCompactionError, compactEpoch, dispatchCallbackAsync: true);
                }
            }
        }

        private async ValueTask<int> StreamCompactionCandidateAsync(
            SpillRemoteTier remote,
            RemoteCompactionCandidate cand,
            Memory<byte> destBuffer,
            int writePos,
            List<PlannedCompactionRecord> survivors,
            CancellationToken ct)
        {
            var reader = await remote.OpenDataFilePipeAsync(cand.FileId, cand.TotalBytes, ct).ConfigureAwait(false);
            var headerBuf = new byte[SpillLayout.RecordHeaderSize];
            long streamPos = 0;

            try
            {
                while (streamPos < cand.TotalBytes)
                {
                    int hdrRead = await ReadExactOrEofFromPipeAsync(remote, reader, headerBuf, ct).ConfigureAwait(false);
                    if (hdrRead < SpillLayout.RecordHeaderSize)
                    {
                        throw new EndOfStreamException($"Truncated record header at offset {streamPos}/{cand.TotalBytes} in remote compaction blob {cand.FileId} (received {hdrRead} bytes).");
                    }

                    var hdr = ParseRecordHeader(headerBuf);
                    int payloadLen = hdr.PayloadLength;
                    if (payloadLen < 0 || payloadLen > cand.TotalBytes - SpillLayout.RecordHeaderSize)
                    {
                        throw new InvalidDataException($"Corrupt payload length {payloadLen} at offset {streamPos} in remote compaction blob {cand.FileId}.");
                    }
                    int frameBytes = SpillLayout.ComputeRecordFrameBytes(payloadLen);
                    if (streamPos + frameBytes > cand.TotalBytes)
                    {
                        throw new InvalidDataException($"Corrupt frame length {payloadLen} at offset {streamPos} in remote compaction blob {cand.FileId}.");
                    }

                    long frameOffset = streamPos;
                    streamPos += frameBytes;

                    bool isLive = TryCheckRemoteRecordLive(hdr, cand.SlotId, cand.Generation, (uint)frameOffset, out var curEntry);
                    if (isLive && writePos + frameBytes <= destBuffer.Length)
                    {
                        CopyBytesToMemory(headerBuf, destBuffer.Slice(writePos, SpillLayout.RecordHeaderSize));
                        if (payloadLen > 0)
                        {
                            int payloadRead = await ReadExactOrEofFromPipeAsync(remote, reader, destBuffer.Slice(writePos + SpillLayout.RecordHeaderSize, payloadLen), ct).ConfigureAwait(false);
                            if (payloadRead < payloadLen)
                            {
                                throw new EndOfStreamException($"Truncated payload at offset {frameOffset} in remote compaction blob {cand.FileId}.");
                            }
                        }

                        survivors.Add(new PlannedCompactionRecord(
                            hdr.HandleId,
                            hdr.Incarnation,
                            hdr.PageId,
                            hdr.SpillVersion,
                            cand.SlotId,
                            cand.Generation,
                            (uint)frameOffset,
                            curEntry.Length,
                            curEntry.RecordClass,
                            curEntry.PlacementClass,
                            writePos,
                            frameBytes));
                        writePos += frameBytes;
                    }
                    else if (payloadLen > 0)
                    {
                        long skipped = await SkipBytesFromPipeAsync(remote, reader, payloadLen, ct).ConfigureAwait(false);
                        if (skipped < payloadLen)
                        {
                            throw new EndOfStreamException($"Truncated skipped payload at offset {frameOffset} in remote compaction blob {cand.FileId}.");
                        }
                    }
                }
            }
            finally
            {
                await SpillRemoteTier.CompletePipeQuietlyAsync(reader).ConfigureAwait(false);
            }

            return writePos;
        }

        private bool TryCheckRemoteRecordLive(
            in SpillRecordHeader hdr,
            uint slotId,
            uint slotGen,
            uint offset,
            out SpillTableEntry entry)
        {
            entry = default;
            if (hdr.HandleId < 0 || !_treeRegistry.TryAcquireLease(hdr.HandleId, hdr.Incarnation, out var lease))
            {
                return false;
            }
            using (lease)
            {
                return lease.Table.TryGet(hdr.PageId, out entry) &&
                    entry.SpillVersion == hdr.SpillVersion &&
                    entry.LocationKind == SpillLocationKind.RemoteBlob &&
                    entry.Location == slotId &&
                    entry.ChunkGeneration == slotGen &&
                    entry.Offset == offset;
            }
        }

        private void PublishCompactedRecords(
            SpillRemoteTier remote,
            long compactEpoch,
            uint outSlotId,
            uint outSlotGen,
            List<PlannedCompactionRecord> survivors)
        {
            var leases = new TreeLeaseCache();
            try
            {
                for (int i = 0; i < survivors.Count; i++)
                {
                    var rec = survivors[i];
                    var lease = CanPublishForEpoch(compactEpoch)
                        ? leases.GetOrAcquire(_treeRegistry, rec.HandleId, rec.Incarnation)
                        : null;

                    bool didMove = false;
                    if (lease != null)
                    {
                        var newEntry = SpillTableEntry.Create(
                            rec.PageId,
                            rec.SpillVersion,
                            SpillLocationKind.RemoteBlob,
                            outSlotId,
                            (uint)rec.NewOffset,
                            rec.PayloadLength,
                            rec.RecordClass,
                            rec.PlacementClass,
                            chunkGeneration: outSlotGen);

                        lock (lease.Table.SyncRoot)
                        {
                            if (CanPublishForEpoch(compactEpoch))
                            {
                                didMove = lease.Table.TryConditionalMove_Locked(
                                    rec.PageId,
                                    rec.SpillVersion,
                                    SpillLocationKind.RemoteBlob,
                                    rec.OldSlotId,
                                    rec.OldOffset,
                                    in newEntry,
                                    expectedChunkGeneration: rec.OldGeneration);
                            }
                        }
                    }

                    if (didMove)
                    {
                        remote.ReleaseRecord(rec.OldSlotId, rec.OldGeneration, rec.FrameBytes);
                    }
                    else
                    {
                        remote.ReleaseRecord(outSlotId, outSlotGen, rec.FrameBytes);
                    }
                }
            }
            finally
            {
                leases.Dispose();
            }
        }

        private static bool UnpinCompactionCandidates(SpillRemoteTier remote, List<RemoteCompactionCandidate> candidates)
        {
            bool retiredAny = false;
            for (int i = candidates.Count - 1; i >= 0; i--)
            {
                var c = candidates[i];
                candidates.RemoveAt(i);
                if (remote.Unpin(c.SlotId, c.Generation, signalWorkerOnSparseLive: false))
                {
                    retiredAny = true;
                }
            }
            return retiredAny;
        }

        private static SpillRecordHeader ParseRecordHeader(byte[] headerBuf) => SpillRecordHeader.ReadFrom(headerBuf);

        private static void CopyBytesToMemory(byte[] source, Memory<byte> destination) => source.AsSpan().CopyTo(destination.Span);

        private static int CopyPrefixFromSequence(ReadOnlySequence<byte> seq, Memory<byte> destination, int offset, int remaining, out SequencePosition consumed)
        {
            int take = (int)Math.Min(seq.Length, remaining);
            var slice = seq.Slice(0, take);
            slice.CopyTo(destination.Span.Slice(offset, take));
            consumed = slice.End;
            return take;
        }

        private static async ValueTask<int> ReadExactOrEofFromPipeAsync(SpillRemoteTier remote, PipeReader reader, Memory<byte> destination, CancellationToken ct)
        {
            int copied = 0;
            int needed = destination.Length;
            while (copied < needed)
            {
                ReadResult result = await remote.ReadPipeNextAsync(reader, ct).ConfigureAwait(false);
                if (result.IsCanceled)
                {
                    reader.AdvanceTo(result.Buffer.End);
                    if (ct.IsCancellationRequested)
                    {
                        throw new OperationCanceledException(ct);
                    }
                    throw new IOException("Remote provider canceled compaction stream without cancellation being requested.");
                }

                ReadOnlySequence<byte> seq = result.Buffer;
                if (!seq.IsEmpty)
                {
                    int taken = CopyPrefixFromSequence(seq, destination, copied, needed - copied, out var consumed);
                    copied += taken;
                    reader.AdvanceTo(consumed);
                }
                else
                {
                    reader.AdvanceTo(seq.End);
                }

                if (copied >= needed || result.IsCompleted)
                {
                    break;
                }
            }
            return copied;
        }

        private static async ValueTask<long> SkipBytesFromPipeAsync(SpillRemoteTier remote, PipeReader reader, long bytesToSkip, CancellationToken ct)
        {
            long skipped = 0;
            while (skipped < bytesToSkip)
            {
                ReadResult result = await remote.ReadPipeNextAsync(reader, ct).ConfigureAwait(false);
                if (result.IsCanceled)
                {
                    reader.AdvanceTo(result.Buffer.End);
                    if (ct.IsCancellationRequested)
                    {
                        throw new OperationCanceledException(ct);
                    }
                    throw new IOException("Remote provider canceled compaction stream without cancellation being requested.");
                }

                ReadOnlySequence<byte> seq = result.Buffer;
                if (!seq.IsEmpty)
                {
                    long take = Math.Min(seq.Length, bytesToSkip - skipped);
                    skipped += take;
                    reader.AdvanceTo(seq.GetPosition(take));
                }
                else
                {
                    reader.AdvanceTo(seq.End);
                }

                if (skipped >= bytesToSkip || result.IsCompleted)
                {
                    break;
                }
            }
            return skipped;
        }
    }
}
