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

using Microsoft.Extensions.Logging;
using System.Buffers;
using System.Diagnostics;

namespace FlowtideDotNet.Storage.Spill
{
    internal sealed partial class SpillStore
    {
        private const int DefaultCollectMaxLivePercent = 65; // Reclaim tiles with >= 35% dead bytes (explicit / disk-pressure / idle)
        private const int OpportunisticCollectMaxLivePercent = 50; // Unbounded opportunistic pass targets >= 50% dead bytes (<= 2x write amp)
        private const int MinPackedTilesForBackgroundCollect = 32;
        private const int BackgroundCollectChunkInterval = 16; // At most 1 opportunistic pass per 16 flushed chunks (16 MiB)
        private const int BackgroundCollectMaxExtentsPerPass = 8; // O(1) bounded extent window (512 MiB) per pass

        private readonly struct SurvivorRecordRef
        {
            public readonly int HandleId;
            public readonly int Incarnation;
            public readonly long PageId;
            public readonly long SpillVersion;
            public readonly uint OldTileIndex;
            public readonly uint OldOffsetInTile;
            public readonly int DestTileSlot;
            public readonly int DestOffsetInTile;
            public readonly int PayloadLength;
            public readonly int FrameBytes;
            public readonly SpillPlacementClass PlacementClass;

            public SurvivorRecordRef(
                int handleId,
                int incarnation,
                long pageId,
                long spillVersion,
                uint oldTileIndex,
                uint oldOffsetInTile,
                int destTileSlot,
                int destOffsetInTile,
                int payloadLength,
                int frameBytes,
                SpillPlacementClass placementClass)
            {
                HandleId = handleId;
                Incarnation = incarnation;
                PageId = pageId;
                SpillVersion = spillVersion;
                OldTileIndex = oldTileIndex;
                OldOffsetInTile = oldOffsetInTile;
                DestTileSlot = destTileSlot;
                DestOffsetInTile = destOffsetInTile;
                PayloadLength = payloadLength;
                FrameBytes = frameBytes;
                PlacementClass = placementClass;
            }
        }

        private long _lastBackgroundCollectFlushedCount;

        private void MaybeTriggerBackgroundCollection()
        {
            long livePackedTiles = _tileAllocator.LivePackedTiles;
            if (livePackedTiles < MinPackedTilesForBackgroundCollect)
            {
                return;
            }

            long maxDiskTiles = _tileAllocator.MaxDiskTiles;
            bool diskTight = maxDiskTiles > 0 && (_tileAllocator.InUseTiles * 100 >= maxDiskTiles * 75);
            long flushed = Volatile.Read(ref _flushedChunksTotal);

            // Never starve chunk flushing under write-back ring pressure unless local disk budget is tight.
            if (!diskTight)
            {
                if (flushed - Volatile.Read(ref _lastBackgroundCollectFlushedCount) < BackgroundCollectChunkInterval)
                {
                    return;
                }
                if (_flushHighWaterBytes > 0 && _chunkPool.InUseBytes >= _flushHighWaterBytes)
                {
                    return;
                }
            }
            Volatile.Write(ref _lastBackgroundCollectFlushedCount, flushed);

            int maxLivePercent = diskTight ? DefaultCollectMaxLivePercent : OpportunisticCollectMaxLivePercent;
            long capacityBytes = livePackedTiles * SpillTileAllocator.MaxPackedTileUsableBytes;
            long liveBytes = _tileAllocator.LivePackedBytes;
            if (liveBytes * 100 >= capacityBytes * maxLivePercent)
            {
                return;
            }

            int threshold = (SpillTileAllocator.MaxPackedTileUsableBytes * maxLivePercent) / 100;
            RunCollectorPass(threshold, maxCandidates: 16, tryLockOnly: true, maxExtentsToScan: BackgroundCollectMaxExtentsPerPass);
        }

        private const int MaxIdleCollectPasses = 2;
        private const int MaxIdleTailEvacuationPasses = 4;
        private const int MaxIdleTailCopyTilesPerTick = 64; // 16 MiB destination write cap per idle tick

        /// <summary>
        /// Runs one deterministic local packed-tile collector pass. Selects up to <paramref name="maxCandidates"/>
        /// fragmented Live Packed tiles (with live bytes &lt;= <paramref name="maxLiveBytesInclusive"/>), packs
        /// surviving records into fresh destination tiles using the emergency reserve so collection always makes
        /// forward progress, atomically moves live entries, and releases reclaimed victim tiles.
        /// Returns the number of net tiles freed (emptied victims minus surviving destination tiles).
        /// </summary>
        internal int RunCollectorPass(int maxLiveBytesInclusive = -1, int maxCandidates = 32, bool tryLockOnly = false, int maxExtentsToScan = 0)
        {
            return RunCollectorPass(maxLiveBytesInclusive, maxCandidates, out _, tryLockOnly, maxExtentsToScan, advanceCursorOnOverflow: false);
        }

        internal int RunCollectorPass(
            int maxLiveBytesInclusive,
            int maxCandidates,
            out bool hadMoreCandidates,
            bool tryLockOnly = false,
            int maxExtentsToScan = 0,
            bool advanceCursorOnOverflow = false,
            int filterPlacementClass = -1)
        {
            return RunCollectorPass(
                maxLiveBytesInclusive,
                maxCandidates,
                out hadMoreCandidates,
                out _,
                tryLockOnly,
                maxExtentsToScan,
                advanceCursorOnOverflow,
                filterPlacementClass);
        }

        internal int RunCollectorPass(
            int maxLiveBytesInclusive,
            int maxCandidates,
            out bool hadMoreCandidates,
            out bool lockContended,
            bool tryLockOnly = false,
            int maxExtentsToScan = 0,
            bool advanceCursorOnOverflow = false,
            int filterPlacementClass = -1)
        {
            hadMoreCandidates = false;
            lockContended = false;
            if (Volatile.Read(ref _disposed) != 0 || Volatile.Read(ref _terminalFailure) != null || Volatile.Read(ref _recovering) != 0)
            {
                return 0;
            }

            int threshold = maxLiveBytesInclusive > 0
                ? maxLiveBytesInclusive
                : (SpillTileAllocator.MaxPackedTileUsableBytes * DefaultCollectMaxLivePercent) / 100;

            long collectEpoch = Volatile.Read(ref _recoveryEpoch);
            Exception? terminalIoError = null;
            bool lockTaken = false;
            try
            {
                if (tryLockOnly)
                {
                    Monitor.TryEnter(_collectorLock, ref lockTaken);
                    if (!lockTaken)
                    {
                        lockContended = true;
                        return 0;
                    }
                }
                else
                {
                    Monitor.Enter(_collectorLock, ref lockTaken);
                }

                // Read _recoveryEpoch BEFORE checking _recovering with a full barrier (reverse of ResetAfterRecovery's
                // write order: _recovering=1 then Increment(_recoveryEpoch)) so an old-epoch pass can never capture
                // the new epoch E+1 while operating on epoch E (F45).
                collectEpoch = Volatile.Read(ref _recoveryEpoch);
                Interlocked.MemoryBarrier();
                if (Volatile.Read(ref _disposed) != 0 || Volatile.Read(ref _terminalFailure) != null || Volatile.Read(ref _recovering) != 0)
                {
                    return 0;
                }

                return RunCollectorPass_Locked(threshold, maxCandidates, maxExtentsToScan, advanceCursorOnOverflow, filterPlacementClass, out hadMoreCandidates);
            }
            catch (Exception ex) when (ex is IOException || ex is InvalidDataException || ex is UnauthorizedAccessException)
            {
                terminalIoError = ex;
                throw;
            }
            finally
            {
                if (lockTaken)
                {
                    Monitor.Exit(_collectorLock);
                }
                if (terminalIoError != null)
                {
                    TriggerTerminalFailure(terminalIoError, collectEpoch);
                }
            }
        }

        private int RunCollectorPass_Locked(
            int maxLiveBytesInclusive,
            int maxCandidates,
            int maxExtentsToScan,
            bool advanceCursorOnOverflow,
            int filterPlacementClass,
            out bool hadMoreCandidates)
        {
            var victims = new List<(uint TileIndex, uint Generation, int LiveBytes, SpillPlacementClass PlacementClass)>(maxCandidates);
            int victimCount = _tileAllocator.TryBeginCollectFragmentedPackedTiles(
                maxLiveBytesInclusive,
                maxCandidates,
                victims,
                out hadMoreCandidates,
                maxExtentsToScan,
                advanceCursorOnOverflow,
                filterPlacementClass);
            if (victimCount == 0)
            {
                return 0;
            }

            Span<bool> victimEnded = victimCount <= 64 ? stackalloc bool[victimCount] : new bool[victimCount];
            int victimsEmptied = 0;
            int destTilesRetained = 0;
            int compactedVictims = 0;

            SpillPooledBuffer readBuf = default;
            SpillPooledBuffer survivorBuf = default;
            try
            {
                if (!_scratchPool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: true, out readBuf))
                {
                    return 0;
                }
                if (!_scratchPool.TryRent(SpillLayout.ChunkSizeBytes, allowOutOfBudget: true, out survivorBuf))
                {
                    return 0;
                }

                // Group victims by placement class so survivor tiles remain homogeneous by class.
                int startCls = filterPlacementClass >= 0 ? filterPlacementClass : 0;
                int endCls = filterPlacementClass >= 0 ? filterPlacementClass + 1 : PlacementClassCount;
                for (int cls = startCls; cls < endCls; cls++)
                {
                    var placementClass = (SpillPlacementClass)cls;
                    CollectClassVictims(
                        victims,
                        placementClass,
                        readBuf.Span,
                        survivorBuf.Span,
                        victimEnded,
                        ref victimsEmptied,
                        ref destTilesRetained,
                        ref compactedVictims);
                }
            }
            finally
            {
                for (int i = 0; i < victims.Count; i++)
                {
                    if (!victimEnded[i])
                    {
                        victimEnded[i] = true;
                        if (_tileAllocator.EndCollectAndCheckEmptied(victims[i].TileIndex, victims[i].Generation))
                        {
                            victimsEmptied++;
                            compactedVictims++;
                        }
                    }
                }
                if (survivorBuf.IsValid) survivorBuf.Dispose();
                if (readBuf.IsValid) readBuf.Dispose();
                if (compactedVictims > 0)
                {
                    Interlocked.Add(ref _collectedTilesTotal, compactedVictims);
                }
            }

            return Math.Max(0, victimsEmptied - destTilesRetained);
        }

        private struct PlannedSurvivor
        {
            public int VictimIndex;
            public int HandleId;
            public int Incarnation;
            public long PageId;
            public long SpillVersion;
            public uint OldTileIndex;
            public uint OldOffsetInTile;
            public int PayloadLength;
            public int FrameBytes;
            public int AssignedBin;
            public int OffsetInBin;
        }

        private int ScanPackedTileSurvivors(
            IRawFileTransport transport,
            uint tileIndex,
            int victimIndex,
            Span<byte> readTileSpan,
            ref TreeLeaseCache leases,
            List<PlannedSurvivor> planned,
            out int liveBytesForVictim)
        {
            RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(tileIndex), readTileSpan.Slice(0, SpillLayout.TileSizeBytes));
            var tileHdr = SpillTileHeader.ReadFrom(readTileSpan);
            if (tileHdr.Kind != SpillTileKind.Packed || tileHdr.UsedBytes < SpillLayout.TileHeaderSize || tileHdr.UsedBytes > SpillLayout.TileSizeBytes)
            {
                throw new InvalidDataException($"Corrupt packed tile header on collector-pinned tile {tileIndex}: kind={tileHdr.Kind}, usedBytes={tileHdr.UsedBytes}.");
            }

            int survivorsAdded = 0;
            int liveBytes = 0;
            int offsetInTile = SpillLayout.TileHeaderSize;
            int tileUsed = tileHdr.UsedBytes;
            while (offsetInTile + SpillLayout.RecordHeaderSize <= tileUsed)
            {
                var recHdr = SpillRecordHeader.ReadFrom(readTileSpan.Slice(offsetInTile, SpillLayout.RecordHeaderSize));
                int frameBytes = SpillLayout.ComputeRecordFrameBytes(recHdr.PayloadLength);
                if (frameBytes <= 0 || offsetInTile + frameBytes > tileUsed)
                {
                    break;
                }

                if (recHdr.HandleId >= 0)
                {
                    var lease = leases.GetOrAcquire(_treeRegistry, recHdr.HandleId, recHdr.Incarnation);
                    if (lease != null &&
                        lease.Table.TryGet(recHdr.PageId, out var curEntry) &&
                        curEntry.SpillVersion == recHdr.SpillVersion &&
                        curEntry.LocationKind == SpillLocationKind.LocalTile &&
                        curEntry.Location == tileIndex &&
                        curEntry.Offset == (uint)offsetInTile)
                    {
                        planned.Add(new PlannedSurvivor
                        {
                            VictimIndex = victimIndex,
                            HandleId = recHdr.HandleId,
                            Incarnation = recHdr.Incarnation,
                            PageId = recHdr.PageId,
                            SpillVersion = recHdr.SpillVersion,
                            OldTileIndex = tileIndex,
                            OldOffsetInTile = (uint)offsetInTile,
                            PayloadLength = recHdr.PayloadLength,
                            FrameBytes = frameBytes,
                            AssignedBin = -1
                        });
                        survivorsAdded++;
                        liveBytes += frameBytes;
                    }
                }

                offsetInTile += frameBytes;
            }

            OnAfterCollectReadBeforeMoveForTests?.Invoke(tileIndex);
            liveBytesForVictim = liveBytes;
            return survivorsAdded;
        }

        private static void MaterializeSurvivorBatch(
            IRawFileTransport transport,
            List<PlannedSurvivor> planned,
            int stepStart,
            int batchLen,
            SpillPlacementClass placementClass,
            Span<byte> readTileSpan,
            Span<byte> survivorSpan,
            List<PlannedSurvivor> batchItems,
            List<SurvivorRecordRef> batchSurvivors)
        {
            int stepEnd = stepStart + batchLen;
            batchItems.Clear();
            for (int i = 0; i < planned.Count; i++)
            {
                int b = planned[i].AssignedBin;
                if (b >= stepStart && b < stepEnd)
                {
                    batchItems.Add(planned[i]);
                }
            }

            // Group batch records by VictimIndex so each referenced victim tile is read at most once per batch.
            batchItems.Sort(static (a, b) =>
            {
                int cmp = a.VictimIndex.CompareTo(b.VictimIndex);
                return cmp != 0 ? cmp : a.OldOffsetInTile.CompareTo(b.OldOffsetInTile);
            });

            batchSurvivors.Clear();
            int loadedVictim = -1;
            for (int i = 0; i < batchItems.Count; i++)
            {
                var item = batchItems[i];
                if (item.VictimIndex != loadedVictim)
                {
                    RawTransferHelper.ReadExact(
                        transport,
                        SpillLayout.TileOffset(item.OldTileIndex),
                        readTileSpan.Slice(0, SpillLayout.TileSizeBytes));
                    loadedVictim = item.VictimIndex;
                }
                int destSlot = item.AssignedBin - stepStart;
                int destOffsetInBuf = destSlot * SpillLayout.TileSizeBytes + item.OffsetInBin;
                readTileSpan.Slice((int)item.OldOffsetInTile, item.FrameBytes)
                    .CopyTo(survivorSpan.Slice(destOffsetInBuf, item.FrameBytes));
                batchSurvivors.Add(new SurvivorRecordRef(
                    item.HandleId,
                    item.Incarnation,
                    item.PageId,
                    item.SpillVersion,
                    item.OldTileIndex,
                    item.OldOffsetInTile,
                    destSlot,
                    item.OffsetInBin,
                    item.PayloadLength,
                    item.FrameBytes,
                    placementClass));
            }
        }

        private void CollectClassVictims(
            List<(uint TileIndex, uint Generation, int LiveBytes, SpillPlacementClass PlacementClass)> victims,
            SpillPlacementClass placementClass,
            Span<byte> readTileSpan,
            Span<byte> survivorSpan,
            Span<bool> victimEnded,
            ref int victimsEmptied,
            ref int destTilesRetained,
            ref int compactedVictims)
        {
            int victimCount = victims.Count;
            var planned = new List<PlannedSurvivor>(64);
            Span<int> victimRecCount = victimCount <= 64 ? stackalloc int[victimCount] : new int[victimCount];
            Span<int> victimLiveBytes = victimCount <= 64 ? stackalloc int[victimCount] : new int[victimCount];
            Span<bool> victimActive = victimCount <= 64 ? stackalloc bool[victimCount] : new bool[victimCount];
            int nonEmptyClassVictims = 0;

            var transport = Volatile.Read(ref _transport);
            var leases = new TreeLeaseCache();
            try
            {
                // Phase 1: Scan all victims of this placement class to discover surviving live records (0 disk writes).
                for (int v = 0; v < victimCount; v++)
                {
                    var victim = victims[v];
                    if (victim.PlacementClass != placementClass)
                    {
                        continue;
                    }

                    int survivorsAddedForVictim = ScanPackedTileSurvivors(
                        transport,
                        victim.TileIndex,
                        v,
                        readTileSpan,
                        ref leases,
                        planned,
                        out int liveBytesForVictim);

                    victimRecCount[v] = survivorsAddedForVictim;
                    victimLiveBytes[v] = liveBytesForVictim;
                    if (survivorsAddedForVictim == 0)
                    {
                        // Victim had no surviving live records; end-collect immediately to free its tile right away.
                        if (!victimEnded[v])
                        {
                            victimEnded[v] = true;
                            if (_tileAllocator.EndCollectAndCheckEmptied(victim.TileIndex, victim.Generation))
                            {
                                victimsEmptied++;
                                compactedVictims++;
                            }
                        }
                    }
                    else
                    {
                        victimActive[v] = true;
                        nonEmptyClassVictims++;
                    }
                }
            }
            finally
            {
                leases.Dispose();
            }

            if (planned.Count == 0 || nonEmptyClassVictims < 2)
            {
                return;
            }

            long emergencyReserve = _tileAllocator.EmergencyReserveTiles;
            long maxDiskTiles = _tileAllocator.MaxDiskTiles;
            long growableTiles = maxDiskTiles < 0
                ? SpillLayout.TilesPerChunk * 8L
                : Math.Max(0L, maxDiskTiles - _tileAllocator.TotalTiles);
            // Bound Phase 2's reserve budget strictly to the collector-exclusive EmergencyReserveTiles when configured
            // (including growable reserve capacity since non-emergency admission always enforces reserveFloor) (F57 / F61).
            long availReserve = emergencyReserve > 0
                ? Math.Min(_tileAllocator.FreeTiles + growableTiles, emergencyReserve)
                : (_tileAllocator.FreeTiles + growableTiles);
            if (availReserve <= 0)
            {
                return;
            }

            // Phase 2: First-Fit Decreasing (FFD) bin packing with greedy victim-completing Phase 3 bin ordering
            // and peak-reserve subset capping so collection never exhausts EmergencyReserveTiles mid-pass (F27 / F50).
            planned.Sort(static (a, b) =>
            {
                int cmp = b.FrameBytes.CompareTo(a.FrameBytes);
                if (cmp != 0) return cmp;
                cmp = a.VictimIndex.CompareTo(b.VictimIndex);
                if (cmp != 0) return cmp;
                return a.OldOffsetInTile.CompareTo(b.OldOffsetInTile);
            });

            var binUsed = new List<int>(nonEmptyClassVictims);
            var binRecs = new List<ushort>(nonEmptyClassVictims);
            var binVictims = new List<List<int>>(nonEmptyClassVictims);
            var orderedBins = new List<int>(nonEmptyClassVictims);
            Span<int> remBinsPerVictim = victimCount <= 64 ? stackalloc int[victimCount] : new int[victimCount];
            Span<int> initialRemBinsPerVictim = victimCount <= 64 ? stackalloc int[victimCount] : new int[victimCount];
            Span<bool> binSkipped = nonEmptyClassVictims <= 64 ? stackalloc bool[nonEmptyClassVictims] : new bool[nonEmptyClassVictims];
            Span<bool> binScheduled = nonEmptyClassVictims <= 64 ? stackalloc bool[nonEmptyClassVictims] : new bool[nonEmptyClassVictims];

            int activeVictimCount = nonEmptyClassVictims;
            bool planFound = false;

            while (activeVictimCount >= 2)
            {
                binUsed.Clear();
                binRecs.Clear();
                for (int b = 0; b < binVictims.Count; b++)
                {
                    binVictims[b].Clear();
                }

                for (int i = 0; i < planned.Count; i++)
                {
                    var item = planned[i];
                    if (!victimActive[item.VictimIndex])
                    {
                        item.AssignedBin = -1;
                        planned[i] = item;
                        continue;
                    }

                    int placedBin = -1;
                    for (int b = 0; b < binUsed.Count; b++)
                    {
                        if (binUsed[b] + item.FrameBytes <= SpillLayout.TileSizeBytes && binRecs[b] < ushort.MaxValue)
                        {
                            placedBin = b;
                            break;
                        }
                    }
                    if (placedBin < 0)
                    {
                        placedBin = binUsed.Count;
                        binUsed.Add(SpillLayout.TileHeaderSize);
                        binRecs.Add(0);
                        if (placedBin >= binVictims.Count)
                        {
                            binVictims.Add(new List<int>(4));
                        }
                    }
                    item.AssignedBin = placedBin;
                    item.OffsetInBin = binUsed[placedBin];
                    binUsed[placedBin] += item.FrameBytes;
                    binRecs[placedBin]++;
                    planned[i] = item;

                    var vList = binVictims[placedBin];
                    if (!vList.Contains(item.VictimIndex))
                    {
                        vList.Add(item.VictimIndex);
                    }
                }

                int totalBins = binUsed.Count;
                if (totalBins >= activeVictimCount)
                {
                    // Zero net tile reduction achievable for this subset: skip all disk writes to avoid
                    // wasted write amplification and rolling-cursor relocation drift (F48).
                    break;
                }

                remBinsPerVictim.Clear();
                for (int b = 0; b < totalBins; b++)
                {
                    var vList = binVictims[b];
                    for (int k = 0; k < vList.Count; k++)
                    {
                        remBinsPerVictim[vList[k]]++;
                    }
                }

                // Skip identity 1-victim bystander bins (1 victim -> 1 bin with 0 compaction) to cut I/O without reducing net gain.
                int activeBinCount = 0;
                for (int b = 0; b < totalBins; b++)
                {
                    var vList = binVictims[b];
                    if (vList.Count == 1 && remBinsPerVictim[vList[0]] == 1)
                    {
                        binSkipped[b] = true;
                        remBinsPerVictim[vList[0]] = 0;
                    }
                    else
                    {
                        binSkipped[b] = false;
                        binScheduled[b] = false;
                        activeBinCount++;
                    }
                }

                if (activeBinCount == 0)
                {
                    break;
                }

                remBinsPerVictim.CopyTo(initialRemBinsPerVictim);

                // Greedily order bins to complete victims earliest (maximizing immediate frees, then 1-away unlocks)
                // and simulate collector-exclusive reserve step-by-step, capping simAvail at availReserve after each step
                // so concurrent non-emergency flushes stealing mid-plan surplus can never exhaust EmergencyReserveTiles (F50 / F62).
                orderedBins.Clear();
                long simAvail = availReserve;
                bool fitsReserve = true;
                for (int step = 0; step < activeBinCount; step++)
                {
                    int bestBin = -1;
                    int bestCompletes = -1;
                    int bestUnlocks = -1;
                    int bestTouched = -1;
                    for (int b = 0; b < totalBins; b++)
                    {
                        if (binSkipped[b] || binScheduled[b])
                        {
                            continue;
                        }
                        var vList = binVictims[b];
                        int completes = 0;
                        int unlocks = 0;
                        int touched = vList.Count;
                        for (int k = 0; k < touched; k++)
                        {
                            int rem = remBinsPerVictim[vList[k]];
                            if (rem == 1) completes++;
                            else if (rem == 2) unlocks++;
                        }
                        if (completes > bestCompletes ||
                            (completes == bestCompletes && (unlocks > bestUnlocks ||
                            (unlocks == bestUnlocks && touched > bestTouched))))
                        {
                            bestBin = b;
                            bestCompletes = completes;
                            bestUnlocks = unlocks;
                            bestTouched = touched;
                        }
                    }

                    if (bestBin < 0 || simAvail <= 0)
                    {
                        fitsReserve = false;
                        break;
                    }
                    binScheduled[bestBin] = true;
                    orderedBins.Add(bestBin);
                    simAvail--;

                    int stepEmptied = 0;
                    var chosenVictims = binVictims[bestBin];
                    for (int k = 0; k < chosenVictims.Count; k++)
                    {
                        int vi = chosenVictims[k];
                        if (--remBinsPerVictim[vi] == 0)
                        {
                            stepEmptied++;
                        }
                    }
                    simAvail = Math.Min(availReserve, simAvail + stepEmptied);
                }

                if (fitsReserve && orderedBins.Count == activeBinCount)
                {
                    planFound = true;
                    break;
                }

                // Collector-exclusive reserve exceeded: drop the densest multi-bin victim (highest victimLiveBytes
                // among active victims with initialRemBinsPerVictim >= 2, tie-breaking by fanout) so neither 1-bin
                // sparse tiles (F58) nor small-record sparse donors scattered across gaps (F63) are dropped first.
                int dropVictim = -1;
                bool dropIsMultiBin = false;
                long dropLive = -1;
                int dropFanout = -1;
                for (int v = 0; v < victimCount; v++)
                {
                    if (!victimActive[v])
                    {
                        continue;
                    }
                    int fanout = initialRemBinsPerVictim[v];
                    bool isMultiBin = fanout >= 2;
                    long lv = victimLiveBytes[v];
                    if (dropVictim < 0 ||
                        (isMultiBin && !dropIsMultiBin) ||
                        (isMultiBin == dropIsMultiBin && (lv > dropLive || (lv == dropLive && fanout >= dropFanout))))
                    {
                        dropVictim = v;
                        dropIsMultiBin = isMultiBin;
                        dropLive = lv;
                        dropFanout = fanout;
                    }
                }
                if (dropVictim < 0)
                {
                    break;
                }
                victimActive[dropVictim] = false;
                activeVictimCount--;
            }

            if (!planFound)
            {
                return;
            }

            int scheduledBinCount = orderedBins.Count;
            Span<int> oldBinToStep = binUsed.Count <= 64 ? stackalloc int[binUsed.Count] : new int[binUsed.Count];
            oldBinToStep.Fill(-1);
            Span<int> scheduledBinUsed = scheduledBinCount <= 64 ? stackalloc int[scheduledBinCount] : new int[scheduledBinCount];
            Span<ushort> scheduledBinRecs = scheduledBinCount <= 64 ? stackalloc ushort[scheduledBinCount] : new ushort[scheduledBinCount];
            for (int step = 0; step < scheduledBinCount; step++)
            {
                int oldBin = orderedBins[step];
                oldBinToStep[oldBin] = step;
                scheduledBinUsed[step] = binUsed[oldBin];
                scheduledBinRecs[step] = binRecs[oldBin];
            }

            Span<int> remainingSurvivorsPerVictim = victimCount <= 64 ? stackalloc int[victimCount] : new int[victimCount];
            int writeIdx = 0;
            for (int i = 0; i < planned.Count; i++)
            {
                var item = planned[i];
                if (item.AssignedBin >= 0 && item.AssignedBin < oldBinToStep.Length)
                {
                    int step = oldBinToStep[item.AssignedBin];
                    if (step >= 0)
                    {
                        item.AssignedBin = step;
                        planned[writeIdx++] = item;
                        remainingSurvivorsPerVictim[item.VictimIndex]++;
                    }
                }
            }
            if (writeIdx < planned.Count)
            {
                planned.RemoveRange(writeIdx, planned.Count - writeIdx);
            }
            if (planned.Count == 0)
            {
                return;
            }

            // Phase 3: Reserve destination tiles FIRST (F52), track active collector reservations (F48),
            // materialize & flush scheduled bins in bounded <= 4-tile (1 MiB) batches, and release each
            // emptied victim immediately before decrementing active reservation count (F50).
            var batchItems = new List<PlannedSurvivor>(64);
            var batchSurvivors = new List<SurvivorRecordRef>(64);
            Span<int> destTileUsed = stackalloc int[SpillLayout.TilesPerChunk];
            Span<ushort> destTileRecs = stackalloc ushort[SpillLayout.TilesPerChunk];
            Span<uint> destTileIds = stackalloc uint[SpillLayout.TilesPerChunk];
            Span<uint> destTileGens = stackalloc uint[SpillLayout.TilesPerChunk];

            int stepStart = 0;
            while (stepStart < scheduledBinCount)
            {
                bool allocated = false;
                int batchLen = 0;
                while (true)
                {
                    long growableNow = maxDiskTiles < 0
                        ? SpillLayout.TilesPerChunk
                        : Math.Max(0L, maxDiskTiles - _tileAllocator.TotalTiles);
                    long freeNow = _tileAllocator.FreeTiles + growableNow;
                    int maxBatch = Math.Min(SpillLayout.TilesPerChunk, scheduledBinCount - stepStart);
                    batchLen = freeNow > 0 ? Math.Min(maxBatch, (int)Math.Min(int.MaxValue, freeNow)) : maxBatch;
                    while (batchLen >= 1)
                    {
                        if (_tileAllocator.TryReserveAndAllocateCollectorTiles(
                            batchLen,
                            destTileIds.Slice(0, batchLen),
                            destTileGens.Slice(0, batchLen),
                            preferredPlacementClass: (int)placementClass))
                        {
                            allocated = true;
                            break;
                        }
                        batchLen--;
                    }

                    if (allocated)
                    {
                        break;
                    }

                    // If earlier batches of this plan emptied reader-pinned victims into RetiredPendingUnpin,
                    // wait briefly for those pins to clear instead of abandoning an in-progress plan (F57).
                    if (stepStart > 0 &&
                        _tileAllocator.PinnedPendingReturnTiles > 0 &&
                        Volatile.Read(ref _disposed) == 0 &&
                        Volatile.Read(ref _terminalFailure) == null &&
                        Volatile.Read(ref _recovering) == 0)
                    {
                        Thread.Sleep(5);
                        continue;
                    }
                    return;
                }

                var ids = destTileIds.Slice(0, batchLen);
                var gens = destTileGens.Slice(0, batchLen);
                bool ownershipTransferredToFlush = false;
                try
                {
                    MaterializeSurvivorBatch(
                        transport,
                        planned,
                        stepStart,
                        batchLen,
                        placementClass,
                        readTileSpan,
                        survivorSpan,
                        batchItems,
                        batchSurvivors);

                    for (int t = 0; t < batchLen; t++)
                    {
                        destTileUsed[t] = scheduledBinUsed[stepStart + t];
                        destTileRecs[t] = scheduledBinRecs[stepStart + t];
                    }

                    ownershipTransferredToFlush = true;
                    int retained = WritePreAllocatedSurvivorBatch(
                        survivorSpan,
                        batchLen,
                        ids,
                        gens,
                        destTileUsed,
                        destTileRecs,
                        batchSurvivors,
                        placementClass);

                    destTilesRetained += retained;
                    for (int i = 0; i < batchItems.Count; i++)
                    {
                        int vi = batchItems[i].VictimIndex;
                        if (--remainingSurvivorsPerVictim[vi] == 0 && !victimEnded[vi])
                        {
                            victimEnded[vi] = true;
                            compactedVictims++;
                            if (_tileAllocator.EndCollectAndCheckEmptied(victims[vi].TileIndex, victims[vi].Generation))
                            {
                                victimsEmptied++;
                            }
                        }
                    }
                    stepStart += batchLen;
                }
                catch
                {
                    if (!ownershipTransferredToFlush)
                    {
                        for (int t = 0; t < batchLen; t++)
                        {
                            _tileAllocator.AbortReservedTile(ids[t], gens[t]);
                        }
                    }
                    throw;
                }
                finally
                {
                    _tileAllocator.EndCollectorBatchReservation(batchLen);
                }
            }
        }

        private int WritePreAllocatedSurvivorBatch(
            Span<byte> survivorSpan,
            int destTileCount,
            ReadOnlySpan<uint> ids,
            ReadOnlySpan<uint> gens,
            ReadOnlySpan<int> destTileUsed,
            ReadOnlySpan<ushort> destTileRecs,
            List<SurvivorRecordRef> survivors,
            SpillPlacementClass placementClass)
        {
            Debug.Assert(destTileCount >= 1 && destTileCount <= SpillLayout.TilesPerChunk);

            int publishedCount = 0;
            Span<int> remainingBytesPerDest = stackalloc int[SpillLayout.TilesPerChunk];
            Span<int> remainingRecsPerDest = stackalloc int[SpillLayout.TilesPerChunk];
            Span<bool> destHasMovedRecord = stackalloc bool[SpillLayout.TilesPerChunk];
            try
            {
                // Finalize tile headers & zero trailing bytes.
                for (int t = 0; t < destTileCount; t++)
                {
                    var tileSpan = survivorSpan.Slice(t * SpillLayout.TileSizeBytes, SpillLayout.TileSizeBytes);
                    new SpillTileHeader(SpillTileKind.Packed, placementClass, destTileRecs[t], destTileUsed[t]).WriteTo(tileSpan);
                    if (destTileUsed[t] < SpillLayout.TileSizeBytes)
                    {
                        tileSpan.Slice(destTileUsed[t]).Clear();
                    }
                }

                uint maxTile = ids[0];
                for (int t = 1; t < destTileCount; t++)
                {
                    if (ids[t] > maxTile) maxTile = ids[t];
                }
                EnsureFileLengthForTile(maxTile);

                OnBeforeCollectTileWriteForTests?.Invoke(ids[0]);

                // Write coalesced contiguous runs of destination tiles.
                var transport = Volatile.Read(ref _transport);
                int idx = 0;
                while (idx < destTileCount)
                {
                    int runLen = 1;
                    while (idx + runLen < destTileCount && ids[idx + runLen] == ids[idx] + (uint)runLen)
                    {
                        runLen++;
                    }
                    RawTransferHelper.WriteExact(
                        transport,
                        SpillLayout.TileOffset(ids[idx]),
                        survivorSpan.Slice(idx * SpillLayout.TileSizeBytes, runLen * SpillLayout.TileSizeBytes));
                    idx += runLen;
                }

                // Publish destination tiles as Live BEFORE relocating table entries so concurrent readers never observe
                // Reserved tiles and concurrent deletes/overwrites always decrement destination LiveBytes accurately.
                for (int i = 0; i < survivors.Count; i++)
                {
                    var s = survivors[i];
                    remainingBytesPerDest[s.DestTileSlot] += s.FrameBytes;
                    remainingRecsPerDest[s.DestTileSlot]++;
                }
                for (int t = 0; t < destTileCount; t++)
                {
                    _tileAllocator.PublishTile(ids[t], SpillTileKind.Packed, placementClass, remainingBytesPerDest[t], gens[t], remainingRecsPerDest[t]);
                    publishedCount++;
                }

                // Atomically relocate each surviving entry from OldTile -> DestTile under its tree lease.
                var leases = new TreeLeaseCache();
                try
                {
                    for (int i = 0; i < survivors.Count; i++)
                    {
                        var s = survivors[i];
                        var lease = leases.GetOrAcquire(_treeRegistry, s.HandleId, s.Incarnation);
                        uint destTile = ids[s.DestTileSlot];
                        bool moved = false;
                        if (lease != null)
                        {
                            var newEntry = SpillTableEntry.Create(
                                s.PageId,
                                s.SpillVersion,
                                SpillLocationKind.LocalTile,
                                destTile,
                                (uint)s.DestOffsetInTile,
                                (uint)s.PayloadLength,
                                SpillRecordClass.Packed,
                                s.PlacementClass);

                            moved = lease.Table.TryConditionalMove(
                                s.PageId,
                                s.SpillVersion,
                                SpillLocationKind.LocalTile,
                                s.OldTileIndex,
                                s.OldOffsetInTile,
                                in newEntry);
                        }

                        if (moved)
                        {
                            destHasMovedRecord[s.DestTileSlot] = true;
                            _tileAllocator.ReleaseLiveBytes(s.OldTileIndex, s.FrameBytes, releasedRecordCount: 1);
                        }
                        else
                        {
                            _tileAllocator.ReleaseLiveBytes(destTile, s.FrameBytes, releasedRecordCount: 1);
                        }

                        remainingBytesPerDest[s.DestTileSlot] = Math.Max(0, remainingBytesPerDest[s.DestTileSlot] - s.FrameBytes);
                        remainingRecsPerDest[s.DestTileSlot] = Math.Max(0, remainingRecsPerDest[s.DestTileSlot] - 1);
                    }
                }
                finally
                {
                    leases.Dispose();
                }

                int retained = 0;
                for (int t = 0; t < destTileCount; t++)
                {
                    if (destHasMovedRecord[t])
                    {
                        retained++;
                    }
                }
                return retained;
            }
            catch
            {
                for (int t = 0; t < publishedCount; t++)
                {
                    if (remainingBytesPerDest[t] > 0)
                    {
                        _tileAllocator.ReleaseLiveBytes(ids[t], remainingBytesPerDest[t], remainingRecsPerDest[t]);
                    }
                }
                for (int t = publishedCount; t < destTileCount; t++)
                {
                    _tileAllocator.AbortReservedTile(ids[t], gens[t]);
                }
                throw;
            }
        }

        private int RunTailEvacuationPass(int maxCandidates, bool tryLockOnly, ref int remainingCopyTiles, out int evacuatedExtent, out bool lockContended, out bool skippedByCopyBudget)
        {
            evacuatedExtent = -1;
            lockContended = false;
            skippedByCopyBudget = false;
            if (remainingCopyTiles <= 0 || Volatile.Read(ref _disposed) != 0 || Volatile.Read(ref _terminalFailure) != null || Volatile.Read(ref _recovering) != 0)
            {
                return 0;
            }

            long collectEpoch = Volatile.Read(ref _recoveryEpoch);
            Exception? terminalIoError = null;
            bool lockTaken = false;
            try
            {
                if (tryLockOnly)
                {
                    Monitor.TryEnter(_collectorLock, ref lockTaken);
                    if (!lockTaken)
                    {
                        lockContended = true;
                        return 0;
                    }
                }
                else
                {
                    Monitor.Enter(_collectorLock, ref lockTaken);
                }

                collectEpoch = Volatile.Read(ref _recoveryEpoch);
                Interlocked.MemoryBarrier();
                if (Volatile.Read(ref _disposed) != 0 || Volatile.Read(ref _terminalFailure) != null || Volatile.Read(ref _recovering) != 0)
                {
                    return 0;
                }

                return RunTailEvacuationPass_Locked(maxCandidates, collectEpoch, ref remainingCopyTiles, out evacuatedExtent, out skippedByCopyBudget);
            }
            catch (Exception ex) when (ex is IOException || ex is InvalidDataException || ex is UnauthorizedAccessException)
            {
                terminalIoError = ex;
                throw;
            }
            finally
            {
                if (lockTaken)
                {
                    Monitor.Exit(_collectorLock);
                }
                if (terminalIoError != null)
                {
                    TriggerTerminalFailure(terminalIoError, collectEpoch);
                }
            }
        }

        private int RunTailEvacuationPass_Locked(int maxCandidates, long collectEpoch, ref int remainingCopyTiles, out int evacuatedExtent, out bool skippedByCopyBudget)
        {
            evacuatedExtent = -1;
            skippedByCopyBudget = false;
            var victims = new List<SpillOffloadVictim>(maxCandidates);
            int victimCount = _tileAllocator.TryBeginEvacuateTailExtentTiles(maxCandidates, out int sourceExtent, victims);
            if (victimCount == 0)
            {
                return 0;
            }

            Span<bool> victimPinned = victimCount <= 64 ? stackalloc bool[victimCount] : new bool[victimCount];
            victimPinned.Fill(true);
            int evacuatedTiles = 0;

            SpillPooledBuffer readBuf = default;
            SpillPooledBuffer survivorBuf = default;
            try
            {
                if (sourceExtent <= 0 || !_scratchPool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: true, out readBuf))
                {
                    return 0;
                }

                evacuatedExtent = sourceExtent;
                bool hasPacked = false;
                for (int i = 0; i < victimCount; i++)
                {
                    if (victims[i].Kind == SpillTileKind.Packed)
                    {
                        hasPacked = true;
                        break;
                    }
                }

                if (hasPacked && remainingCopyTiles > 0)
                {
                    if (_scratchPool.TryRent(SpillLayout.ChunkSizeBytes, allowOutOfBudget: true, out survivorBuf))
                    {
                        for (int cls = 0; cls < PlacementClassCount; cls++)
                        {
                            if (!CanPublishForEpoch(collectEpoch) || remainingCopyTiles <= 0)
                            {
                                break;
                            }
                            EvacuatePackedTailVictims(
                                victims,
                                sourceExtent,
                                (SpillPlacementClass)cls,
                                collectEpoch,
                                readBuf.Span,
                                survivorBuf.Span,
                                victimPinned,
                                ref evacuatedTiles,
                                ref remainingCopyTiles);
                        }
                    }
                }

                for (int i = 0; i < victimCount; i++)
                {
                    if (remainingCopyTiles <= 0 || !CanPublishForEpoch(collectEpoch))
                    {
                        break;
                    }
                    if (!victimPinned[i])
                    {
                        continue;
                    }

                    var kind = victims[i].Kind;
                    if (kind == SpillTileKind.RunStart || kind == SpillTileKind.Continuation)
                    {
                        EvacuateRunTailVictim(victims, i, sourceExtent, collectEpoch, readBuf.Span, victimPinned, ref evacuatedTiles, ref remainingCopyTiles, ref skippedByCopyBudget);
                    }
                    else if (kind == SpillTileKind.ScatterPart)
                    {
                        EvacuateScatterTailVictim(victims, i, sourceExtent, collectEpoch, readBuf.Span, victimPinned, ref evacuatedTiles, ref remainingCopyTiles);
                    }
                }
            }
            finally
            {
                for (int i = 0; i < victimCount; i++)
                {
                    if (!victimPinned[i])
                    {
                        continue;
                    }
                    victimPinned[i] = false;
                    if (victims[i].Kind == SpillTileKind.Packed)
                    {
                        if (_tileAllocator.EndCollectAndCheckEmptied(victims[i].TileIndex, victims[i].Generation))
                        {
                            evacuatedTiles++;
                        }
                    }
                    else
                    {
                        _tileAllocator.UnpinTile(victims[i].TileIndex, victims[i].Generation);
                    }
                }
                if (survivorBuf.IsValid) survivorBuf.Dispose();
                if (readBuf.IsValid) readBuf.Dispose();
                if (evacuatedTiles > 0)
                {
                    Interlocked.Add(ref _collectedTilesTotal, evacuatedTiles);
                }
            }

            return evacuatedTiles;
        }

        private void EvacuatePackedTailVictims(
            List<SpillOffloadVictim> victims,
            int sourceExtent,
            SpillPlacementClass placementClass,
            long collectEpoch,
            Span<byte> readTileSpan,
            Span<byte> survivorSpan,
            Span<bool> victimPinned,
            ref int evacuatedTiles,
            ref int remainingCopyTiles)
        {
            int victimCount = victims.Count;
            var planned = new List<PlannedSurvivor>(64);
            Span<int> remainingSurvivorsPerVictim = victimCount <= 64 ? stackalloc int[victimCount] : new int[victimCount];
            int activePackedVictims = 0;

            var transport = Volatile.Read(ref _transport);
            var leases = new TreeLeaseCache();
            try
            {
                for (int v = 0; v < victimCount; v++)
                {
                    var victim = victims[v];
                    if (!victimPinned[v] || victim.Kind != SpillTileKind.Packed || victim.PlacementClass != placementClass)
                    {
                        continue;
                    }

                    int survivorsAddedForVictim = ScanPackedTileSurvivors(
                        transport,
                        victim.TileIndex,
                        v,
                        readTileSpan,
                        ref leases,
                        planned,
                        out _);

                    if (survivorsAddedForVictim == 0)
                    {
                        victimPinned[v] = false;
                        if (_tileAllocator.EndCollectAndCheckEmptied(victim.TileIndex, victim.Generation))
                        {
                            evacuatedTiles++;
                        }
                    }
                    else
                    {
                        remainingSurvivorsPerVictim[v] = survivorsAddedForVictim;
                        activePackedVictims++;
                    }
                }
            }
            finally
            {
                leases.Dispose();
            }

            if (planned.Count == 0 || activePackedVictims == 0)
            {
                return;
            }

            planned.Sort(static (a, b) =>
            {
                int cmp = b.FrameBytes.CompareTo(a.FrameBytes);
                if (cmp != 0) return cmp;
                cmp = a.VictimIndex.CompareTo(b.VictimIndex);
                if (cmp != 0) return cmp;
                return a.OldOffsetInTile.CompareTo(b.OldOffsetInTile);
            });

            var binUsed = new List<int>(activePackedVictims);
            var binRecs = new List<ushort>(activePackedVictims);
            for (int i = 0; i < planned.Count; i++)
            {
                var item = planned[i];
                int placedBin = -1;
                for (int b = 0; b < binUsed.Count; b++)
                {
                    if (binUsed[b] + item.FrameBytes <= SpillLayout.TileSizeBytes && binRecs[b] < ushort.MaxValue)
                    {
                        placedBin = b;
                        break;
                    }
                }
                if (placedBin < 0)
                {
                    placedBin = binUsed.Count;
                    binUsed.Add(SpillLayout.TileHeaderSize);
                    binRecs.Add(0);
                }
                item.AssignedBin = placedBin;
                item.OffsetInBin = binUsed[placedBin];
                binUsed[placedBin] += item.FrameBytes;
                binRecs[placedBin]++;
                planned[i] = item;
            }

            // Never allow FFD repacking to increase tile count and block reserve-boundary truncation.
            if (binUsed.Count > activePackedVictims)
            {
                binUsed.Clear();
                binRecs.Clear();
                Span<int> victimToBin = victimCount <= 64 ? stackalloc int[victimCount] : new int[victimCount];
                victimToBin.Fill(-1);
                planned.Sort(static (a, b) =>
                {
                    int cmp = a.VictimIndex.CompareTo(b.VictimIndex);
                    return cmp != 0 ? cmp : a.OldOffsetInTile.CompareTo(b.OldOffsetInTile);
                });
                for (int i = 0; i < planned.Count; i++)
                {
                    var item = planned[i];
                    int b = victimToBin[item.VictimIndex];
                    if (b < 0)
                    {
                        b = binUsed.Count;
                        victimToBin[item.VictimIndex] = b;
                        binUsed.Add(SpillLayout.TileHeaderSize);
                        binRecs.Add(0);
                    }
                    item.AssignedBin = b;
                    item.OffsetInBin = binUsed[b];
                    binUsed[b] += item.FrameBytes;
                    binRecs[b]++;
                    planned[i] = item;
                }
            }

            var batchItems = new List<PlannedSurvivor>(64);
            var batchSurvivors = new List<SurvivorRecordRef>(64);
            Span<int> destTileUsed = stackalloc int[SpillLayout.TilesPerChunk];
            Span<ushort> destTileRecs = stackalloc ushort[SpillLayout.TilesPerChunk];
            Span<uint> destTileIds = stackalloc uint[SpillLayout.TilesPerChunk];
            Span<uint> destTileGens = stackalloc uint[SpillLayout.TilesPerChunk];

            int totalBins = binUsed.Count;
            int stepStart = 0;
            while (stepStart < totalBins && remainingCopyTiles > 0)
            {
                if (!CanPublishForEpoch(collectEpoch))
                {
                    return;
                }
                int maxBatch = Math.Min(Math.Min(SpillLayout.TilesPerChunk, totalBins - stepStart), remainingCopyTiles);
                int batchLen = maxBatch;
                bool allocated = false;
                while (batchLen >= 1)
                {
                    if (_tileAllocator.TryReserveAndAllocateLowestExtentTiles(
                        batchLen,
                        maxExclusiveExtent: sourceExtent,
                        destTileIds.Slice(0, batchLen),
                        destTileGens.Slice(0, batchLen),
                        requireContiguous: false,
                        preferredPlacementClass: (int)placementClass))
                    {
                        allocated = true;
                        break;
                    }
                    batchLen--;
                }
                if (!allocated)
                {
                    return;
                }

                var ids = destTileIds.Slice(0, batchLen);
                var gens = destTileGens.Slice(0, batchLen);
                bool ownershipTransferredToFlush = false;
                try
                {
                    MaterializeSurvivorBatch(
                        transport,
                        planned,
                        stepStart,
                        batchLen,
                        placementClass,
                        readTileSpan,
                        survivorSpan,
                        batchItems,
                        batchSurvivors);

                    for (int t = 0; t < batchLen; t++)
                    {
                        destTileUsed[t] = binUsed[stepStart + t];
                        destTileRecs[t] = binRecs[stepStart + t];
                    }

                    if (!CanPublishForEpoch(collectEpoch))
                    {
                        return;
                    }

                    ownershipTransferredToFlush = true;
                    WritePreAllocatedSurvivorBatch(
                        survivorSpan,
                        batchLen,
                        ids,
                        gens,
                        destTileUsed,
                        destTileRecs,
                        batchSurvivors,
                        placementClass);

                    remainingCopyTiles = Math.Max(0, remainingCopyTiles - batchLen);
                    for (int i = 0; i < batchItems.Count; i++)
                    {
                        int vi = batchItems[i].VictimIndex;
                        if (--remainingSurvivorsPerVictim[vi] == 0 && victimPinned[vi])
                        {
                            victimPinned[vi] = false;
                            if (_tileAllocator.EndCollectAndCheckEmptied(victims[vi].TileIndex, victims[vi].Generation))
                            {
                                evacuatedTiles++;
                            }
                        }
                    }

                    stepStart += batchLen;
                }
                finally
                {
                    try
                    {
                        if (!ownershipTransferredToFlush)
                        {
                            for (int t = 0; t < batchLen; t++)
                            {
                                _tileAllocator.AbortReservedTile(ids[t], gens[t]);
                            }
                        }
                    }
                    finally
                    {
                        _tileAllocator.EndCollectorBatchReservation(batchLen);
                    }
                }
            }
        }

        private void EvacuateRunTailVictim(
            List<SpillOffloadVictim> victims,
            int victimIndex,
            int sourceExtent,
            long collectEpoch,
            Span<byte> readTileSpan,
            Span<bool> victimPinned,
            ref int evacuatedTiles,
            ref int remainingCopyTiles,
            ref bool skippedByCopyBudget)
        {
            var victim = victims[victimIndex];
            var transport = Volatile.Read(ref _transport);
            int headReadLen = Math.Min(SpillLayout.TileSizeBytes, Math.Max(4096, transport.RequiresAlignedTransfers ? transport.Alignment : 4096));
            var headSpan = readTileSpan.Slice(0, headReadLen);
            RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(victim.TileIndex), headSpan);
            var tileHdr = SpillTileHeader.ReadFrom(headSpan);

            int handleId;
            int incarnation;
            long pageId;
            long spillVersion;
            int expectedTileCount;
            uint oldStartTile;

            if (victim.Kind == SpillTileKind.RunStart)
            {
                if (tileHdr.Kind != SpillTileKind.RunStart)
                {
                    return;
                }
                var recHdr = SpillRecordHeader.ReadFrom(headSpan.Slice(SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                if (recHdr.HandleId < 0 || recHdr.TileCount < 2)
                {
                    return;
                }
                handleId = recHdr.HandleId;
                incarnation = recHdr.Incarnation;
                pageId = recHdr.PageId;
                spillVersion = recHdr.SpillVersion;
                expectedTileCount = recHdr.TileCount;
                oldStartTile = victim.TileIndex;
            }
            else
            {
                if (tileHdr.Kind != SpillTileKind.Continuation)
                {
                    return;
                }
                var partHdr = SpillPartHeader.ReadFrom(headSpan.Slice(SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                if (partHdr.HandleId < 0 || partHdr.PartIndex < 1 || partHdr.PartCount < 2 || partHdr.PartIndex >= partHdr.PartCount)
                {
                    return;
                }
                long startLong = (long)victim.TileIndex - partHdr.PartIndex;
                if (startLong < 0)
                {
                    return;
                }
                handleId = partHdr.HandleId;
                incarnation = partHdr.Incarnation;
                pageId = partHdr.PageId;
                spillVersion = partHdr.SpillVersion;
                expectedTileCount = partHdr.PartCount;
                oldStartTile = (uint)startLong;
            }

            if (expectedTileCount > remainingCopyTiles)
            {
                // Report pending maintenance only when a fresh tick's full copy budget can fit this Run,
                // so a Run skipped after partial budget consumption is retried without spinning forever on oversized Runs.
                if (expectedTileCount <= MaxIdleTailCopyTilesPerTick)
                {
                    skippedByCopyBudget = true;
                }
                return;
            }

            if (!_treeRegistry.TryAcquireLease(handleId, incarnation, out var lease) || lease == null)
            {
                return;
            }

            uint[]? runGens = null;
            int pinnedCount = 0;
            uint[]? destIds = null;
            uint[]? destGens = null;
            bool reserved = false;
            bool convertToScatter = false;
            bool scatterCreated = false;
            uint newScatterId = 0;
            uint newScatterGen = 0;
            int publishedCount = 0;
            bool moved = false;
            int tileCount = 0;
            try
            {
                SpillTableEntry cur;
                lock (lease.Table.SyncRoot)
                {
                    if (!lease.Table.TryGet_Locked(pageId, out cur) ||
                        cur.SpillVersion != spillVersion ||
                        cur.LocationKind != SpillLocationKind.LocalTile ||
                        cur.RecordClass != SpillRecordClass.Run ||
                        cur.Location != oldStartTile)
                    {
                        return;
                    }

                    tileCount = SpillLayout.ComputeTileCount((int)cur.Length);
                    if (tileCount != expectedTileCount || tileCount < 2 || tileCount > remainingCopyTiles)
                    {
                        return;
                    }

                    runGens = ArrayPool<uint>.Shared.Rent(tileCount);
                    for (int t = 0; t < tileCount; t++)
                    {
                        if (!_tileAllocator.TryPinLiveTilePreservingClock(oldStartTile + (uint)t, out runGens[t]))
                        {
                            return;
                        }
                        pinnedCount++;
                    }
                }

                destIds = ArrayPool<uint>.Shared.Rent(tileCount);
                destGens = ArrayPool<uint>.Shared.Rent(tileCount);
                if (_tileAllocator.TryReserveAndAllocateLowestExtentTiles(
                    tileCount,
                    maxExclusiveExtent: sourceExtent,
                    destIds.AsSpan(0, tileCount),
                    destGens.AsSpan(0, tileCount),
                    requireContiguous: true,
                    preferredPlacementClass: (int)cur.PlacementClass))
                {
                    reserved = true;
                }
                else if (_tileAllocator.TryReserveAndAllocateLowestExtentTiles(
                    tileCount,
                    maxExclusiveExtent: sourceExtent,
                    destIds.AsSpan(0, tileCount),
                    destGens.AsSpan(0, tileCount),
                    requireContiguous: false,
                    preferredPlacementClass: (int)cur.PlacementClass))
                {
                    // Fall back to Scatter when lower free space is fragmented without a contiguous run.
                    reserved = true;
                    convertToScatter = true;
                    try
                    {
                        if (!_scatterRegistry.TryCreate(destIds.AsSpan(0, tileCount), out newScatterId, out newScatterGen, pageId))
                        {
                            return;
                        }
                        scatterCreated = true;
                    }
                    catch (SpillCapacityException)
                    {
                        return;
                    }
                }
                else
                {
                    return;
                }

                uint maxDestTile = destIds[0];
                for (int t = 1; t < tileCount; t++)
                {
                    if (destIds[t] > maxDestTile) maxDestTile = destIds[t];
                }
                EnsureFileLengthForTile(maxDestTile);

                int remainingForCopy = (int)cur.Length;
                for (int t = 0; t < tileCount; t++)
                {
                    if (!CanPublishForEpoch(collectEpoch))
                    {
                        return;
                    }
                    RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(oldStartTile + (uint)t), readTileSpan.Slice(0, SpillLayout.TileSizeBytes));
                    var copiedHdr = SpillTileHeader.ReadFrom(readTileSpan);
                    var expectedKind = t == 0 ? SpillTileKind.RunStart : SpillTileKind.Continuation;
                    if (copiedHdr.Kind != expectedKind)
                    {
                        throw new InvalidDataException($"Corrupt Run tile {oldStartTile + (uint)t}: expected {expectedKind}, got {copiedHdr.Kind}.");
                    }
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remainingForCopy);
                    remainingForCopy -= partLen;
                    if (convertToScatter)
                    {
                        if (t == 0)
                        {
                            var oldRecHdr = SpillRecordHeader.ReadFrom(readTileSpan.Slice(SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                            if (oldRecHdr.HandleId != handleId || oldRecHdr.Incarnation != incarnation ||
                                oldRecHdr.PageId != pageId || oldRecHdr.SpillVersion != spillVersion ||
                                oldRecHdr.PayloadLength != (int)cur.Length || oldRecHdr.TileCount != tileCount)
                            {
                                throw new InvalidDataException($"Corrupt Run start header on tile {oldStartTile}: page={oldRecHdr.PageId}, expected={pageId}.");
                            }
                        }
                        else
                        {
                            var oldPartHdr = SpillPartHeader.ReadFrom(readTileSpan.Slice(SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
                            if (oldPartHdr.HandleId != handleId || oldPartHdr.Incarnation != incarnation ||
                                oldPartHdr.PageId != pageId || oldPartHdr.SpillVersion != spillVersion ||
                                oldPartHdr.PartIndex != t || oldPartHdr.PartCount != tileCount ||
                                oldPartHdr.PartPayloadLength != partLen)
                            {
                                throw new InvalidDataException($"Corrupt Run continuation header on tile {oldStartTile + (uint)t}: part={oldPartHdr.PartIndex}, expected={t}.");
                            }
                        }
                        int usedBytes = SpillLayout.TileHeaderSize + SpillLayout.RecordHeaderSize + partLen;
                        new SpillTileHeader(SpillTileKind.ScatterPart, cur.PlacementClass, 1, usedBytes).WriteTo(readTileSpan);
                        new SpillPartHeader(handleId, incarnation, pageId, spillVersion, partLen, (ushort)t, (ushort)tileCount)
                            .WriteTo(readTileSpan.Slice(SpillLayout.TileHeaderSize));
                        if (usedBytes < SpillLayout.TileSizeBytes)
                        {
                            readTileSpan.Slice(usedBytes).Clear();
                        }
                    }
                    RawTransferHelper.WriteExact(transport, SpillLayout.TileOffset(destIds[t]), readTileSpan.Slice(0, SpillLayout.TileSizeBytes));
                    remainingCopyTiles = Math.Max(0, remainingCopyTiles - 1);
                }

                if (!CanPublishForEpoch(collectEpoch))
                {
                    return;
                }

                int remaining = (int)cur.Length;
                for (int t = 0; t < tileCount; t++)
                {
                    int partLen = Math.Min(SpillLayout.MaxPackedPayloadBytes, remaining);
                    int liveBytes = SpillLayout.ComputeRecordFrameBytes(partLen);
                    if (convertToScatter)
                    {
                        _tileAllocator.PublishTile(destIds[t], SpillTileKind.ScatterPart, cur.PlacementClass, liveBytes, destGens[t], 1, isScatterHead: t == 0);
                    }
                    else
                    {
                        var kind = t == 0 ? SpillTileKind.RunStart : SpillTileKind.Continuation;
                        _tileAllocator.PublishTile(destIds[t], kind, cur.PlacementClass, liveBytes, destGens[t], 1);
                    }
                    publishedCount++;
                    remaining -= partLen;
                }
                _tileAllocator.CopyTileClock(oldStartTile, destIds[0]);

                SpillTableEntry newEntry = convertToScatter
                    ? SpillTableEntry.Create(
                        pageId,
                        spillVersion,
                        SpillLocationKind.Scatter,
                        newScatterId,
                        newScatterGen,
                        cur.Length,
                        SpillRecordClass.Scatter,
                        cur.PlacementClass)
                    : SpillTableEntry.Create(
                        pageId,
                        spillVersion,
                        SpillLocationKind.LocalTile,
                        destIds[0],
                        offset: 0,
                        cur.Length,
                        SpillRecordClass.Run,
                        cur.PlacementClass);

                moved = lease.Table.TryConditionalMove(
                    pageId,
                    spillVersion,
                    SpillLocationKind.LocalTile,
                    oldStartTile,
                    expectedOffset: 0,
                    in newEntry,
                    expectedChunkGeneration: 0);

                if (moved)
                {
                    if (convertToScatter)
                    {
                        Interlocked.Increment(ref _scatterFallbackRunsTotal);
                    }
                    for (int t = 0; t < tileCount; t++)
                    {
                        _tileAllocator.ReleaseExclusiveTile(oldStartTile + (uint)t, runGens![t]);
                    }
                    for (int t = 0; t < pinnedCount; t++)
                    {
                        _tileAllocator.UnpinTile(oldStartTile + (uint)t, runGens![t]);
                    }
                    pinnedCount = 0;

                    uint oldEndExclusive = oldStartTile + (uint)tileCount;
                    for (int j = 0; j < victims.Count; j++)
                    {
                        if (victimPinned[j] && victims[j].TileIndex >= oldStartTile && victims[j].TileIndex < oldEndExclusive)
                        {
                            victimPinned[j] = false;
                            _tileAllocator.UnpinTile(victims[j].TileIndex, victims[j].Generation);
                            evacuatedTiles++;
                        }
                    }
                }
            }
            finally
            {
                try
                {
                    if (reserved && !moved)
                    {
                        if (convertToScatter)
                        {
                            CleanupUnpublishedScatter(
                                destIds.AsSpan(0, tileCount),
                                destGens.AsSpan(0, tileCount),
                                scatterCreated,
                                newScatterId,
                                newScatterGen,
                                publishedCount,
                                moved: false);
                        }
                        else
                        {
                            for (int t = 0; t < publishedCount; t++)
                            {
                                _tileAllocator.ReleaseExclusiveTile(destIds![t], destGens![t]);
                            }
                            for (int t = publishedCount; t < tileCount; t++)
                            {
                                AbortReservedTileWithHook(destIds![t], destGens![t]);
                            }
                        }
                    }
                }
                finally
                {
                    if (reserved)
                    {
                        _tileAllocator.EndCollectorBatchReservation(tileCount);
                    }
                    for (int t = 0; t < pinnedCount; t++)
                    {
                        _tileAllocator.UnpinTile(oldStartTile + (uint)t, runGens![t]);
                    }
                    if (runGens != null) ArrayPool<uint>.Shared.Return(runGens);
                    if (destIds != null) ArrayPool<uint>.Shared.Return(destIds);
                    if (destGens != null) ArrayPool<uint>.Shared.Return(destGens);
                    lease.Dispose();
                }
            }
        }

        private void EvacuateScatterTailVictim(
            List<SpillOffloadVictim> victims,
            int victimIndex,
            int sourceExtent,
            long collectEpoch,
            Span<byte> readTileSpan,
            Span<bool> victimPinned,
            ref int evacuatedTiles,
            ref int remainingCopyTiles)
        {
            var victim = victims[victimIndex];
            var transport = Volatile.Read(ref _transport);
            int headReadLen = Math.Min(SpillLayout.TileSizeBytes, Math.Max(4096, transport.RequiresAlignedTransfers ? transport.Alignment : 4096));
            var headSpan = readTileSpan.Slice(0, headReadLen);
            RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(victim.TileIndex), headSpan);
            var tileHdr = SpillTileHeader.ReadFrom(headSpan);
            if (tileHdr.Kind != SpillTileKind.ScatterPart)
            {
                return;
            }
            var partHdr = SpillPartHeader.ReadFrom(headSpan.Slice(SpillLayout.TileHeaderSize, SpillLayout.RecordHeaderSize));
            if (partHdr.HandleId < 0 || partHdr.PartCount < 2)
            {
                return;
            }

            if (!_treeRegistry.TryAcquireLease(partHdr.HandleId, partHdr.Incarnation, out var lease) || lease == null)
            {
                return;
            }

            SpillScatterPin? oldPin = null;
            uint[]? destIds = null;
            uint[]? destGens = null;
            uint[]? newFullTiles = null;
            int[]? relocatePartIndices = null;
            uint[]? retainedTiles = null;
            uint[]? retainedGens = null;
            int retainedPinnedCount = 0;
            bool retainedPinsOwnedLocally = true;
            bool reserved = false;
            bool scatterCreated = false;
            uint newScatterId = 0;
            uint newScatterGen = 0;
            int publishedCount = 0;
            bool moved = false;
            int batchHighCount = 0;
            int retainedCount = 0;
            try
            {
                SpillTableEntry cur;
                lock (lease.Table.SyncRoot)
                {
                    if (!lease.Table.TryGet_Locked(partHdr.PageId, out cur) ||
                        cur.SpillVersion != partHdr.SpillVersion ||
                        cur.LocationKind != SpillLocationKind.Scatter)
                    {
                        return;
                    }

                    if (!_scatterRegistry.TryPin(cur.Location, cur.Offset, out oldPin) || oldPin == null)
                    {
                        return;
                    }
                }

                var oldTiles = oldPin.Tiles;
                int tileCount = oldTiles.Length;
                if (tileCount < 2)
                {
                    return;
                }

                uint sourceMinTile = (uint)(sourceExtent * SpillLayout.TilesPerExtent);
                int totalHighParts = 0;
                bool containsVictim = false;
                for (int t = 0; t < tileCount; t++)
                {
                    uint tid = oldTiles[t];
                    if (tid == victim.TileIndex)
                    {
                        containsVictim = true;
                    }
                    if (tid >= sourceMinTile)
                    {
                        totalHighParts++;
                    }
                }
                if (!containsVictim || totalHighParts == 0 || remainingCopyTiles <= 0)
                {
                    return;
                }

                // Relocate only high-extent parts (bounded by per-tick copy budget) so spanning scatters fit and stay bounded.
                batchHighCount = Math.Min(totalHighParts, remainingCopyTiles);
                retainedCount = tileCount - batchHighCount;

                relocatePartIndices = ArrayPool<int>.Shared.Rent(batchHighCount);
                if (retainedCount > 0)
                {
                    retainedTiles = new uint[retainedCount];
                    retainedGens = new uint[retainedCount];
                }

                int hiIdx = 0;
                int retIdx = 0;
                for (int t = 0; t < tileCount; t++)
                {
                    uint tid = oldTiles[t];
                    if (tid >= sourceMinTile && hiIdx < batchHighCount)
                    {
                        relocatePartIndices[hiIdx++] = t;
                    }
                    else if (retainedTiles != null)
                    {
                        retainedTiles[retIdx++] = tid;
                    }
                }

                destIds = ArrayPool<uint>.Shared.Rent(batchHighCount);
                destGens = ArrayPool<uint>.Shared.Rent(batchHighCount);
                if (!_tileAllocator.TryReserveAndAllocateLowestExtentTiles(
                    batchHighCount,
                    maxExclusiveExtent: sourceExtent,
                    destIds.AsSpan(0, batchHighCount),
                    destGens.AsSpan(0, batchHighCount),
                    requireContiguous: false,
                    preferredPlacementClass: (int)cur.PlacementClass))
                {
                    return;
                }
                reserved = true;

                // Protect shared retained tiles across both descriptor lifetimes if the replacement descriptor is freed early.
                if (retainedCount > 0)
                {
                    for (int r = 0; r < retainedCount; r++)
                    {
                        if (!_tileAllocator.TryPinLiveTilePreservingClock(retainedTiles![r], out retainedGens![r]))
                        {
                            return;
                        }
                        retainedPinnedCount++;
                    }
                }

                newFullTiles = ArrayPool<uint>.Shared.Rent(tileCount);
                oldTiles.CopyTo(newFullTiles.AsSpan(0, tileCount));
                for (int h = 0; h < batchHighCount; h++)
                {
                    newFullTiles[relocatePartIndices[h]] = destIds[h];
                }

                try
                {
                    if (!_scatterRegistry.TryCreate(newFullTiles.AsSpan(0, tileCount), out newScatterId, out newScatterGen, cur.PageId))
                    {
                        return;
                    }
                    scatterCreated = true;
                }
                catch (SpillCapacityException)
                {
                    return;
                }

                uint maxDestTile = destIds[0];
                for (int h = 1; h < batchHighCount; h++)
                {
                    if (destIds[h] > maxDestTile) maxDestTile = destIds[h];
                }
                EnsureFileLengthForTile(maxDestTile);

                for (int h = 0; h < batchHighCount; h++)
                {
                    if (!CanPublishForEpoch(collectEpoch))
                    {
                        return;
                    }
                    uint srcTile = oldTiles[relocatePartIndices[h]];
                    RawTransferHelper.ReadExact(transport, SpillLayout.TileOffset(srcTile), readTileSpan.Slice(0, SpillLayout.TileSizeBytes));
                    var copiedHdr = SpillTileHeader.ReadFrom(readTileSpan);
                    if (copiedHdr.Kind != SpillTileKind.ScatterPart)
                    {
                        throw new InvalidDataException($"Corrupt Scatter tile {srcTile}: got {copiedHdr.Kind}.");
                    }
                    RawTransferHelper.WriteExact(transport, SpillLayout.TileOffset(destIds[h]), readTileSpan.Slice(0, SpillLayout.TileSizeBytes));
                    remainingCopyTiles = Math.Max(0, remainingCopyTiles - 1);
                }

                if (!CanPublishForEpoch(collectEpoch))
                {
                    return;
                }

                for (int h = 0; h < batchHighCount; h++)
                {
                    int partIdx = relocatePartIndices[h];
                    long partOffset = (long)partIdx * SpillLayout.MaxPackedPayloadBytes;
                    int partLen = (int)Math.Min(SpillLayout.MaxPackedPayloadBytes, (long)cur.Length - partOffset);
                    if (partLen <= 0)
                    {
                        throw new InvalidDataException($"Invalid Scatter part length {partLen} for part {partIdx} of length {cur.Length}.");
                    }
                    int liveBytes = SpillLayout.ComputeRecordFrameBytes(partLen);
                    _tileAllocator.PublishTile(destIds[h], SpillTileKind.ScatterPart, cur.PlacementClass, liveBytes, destGens[h], 1, isScatterHead: partIdx == 0);
                    publishedCount++;
                    if (partIdx == 0)
                    {
                        _tileAllocator.CopyTileClock(oldTiles[0], destIds[h]);
                    }
                }

                var newEntry = SpillTableEntry.Create(
                    cur.PageId,
                    cur.SpillVersion,
                    SpillLocationKind.Scatter,
                    newScatterId,
                    newScatterGen,
                    cur.Length,
                    SpillRecordClass.Scatter,
                    cur.PlacementClass);

                moved = lease.Table.TryConditionalMove(
                    cur.PageId,
                    cur.SpillVersion,
                    SpillLocationKind.Scatter,
                    cur.Location,
                    cur.Offset,
                    in newEntry,
                    expectedChunkGeneration: 0);

                if (moved)
                {
                    evacuatedTiles += batchHighCount;
                    Span<bool> coveredVictims = victims.Count <= 64 ? stackalloc bool[victims.Count] : new bool[victims.Count];
                    for (int j = 0; j < victims.Count; j++)
                    {
                        if (!victimPinned[j] || victims[j].Kind != SpillTileKind.ScatterPart)
                        {
                            continue;
                        }
                        uint vTid = victims[j].TileIndex;
                        for (int h = 0; h < batchHighCount; h++)
                        {
                            if (oldTiles[relocatePartIndices[h]] == vTid)
                            {
                                coveredVictims[j] = true;
                                break;
                            }
                        }
                    }

                    if (retainedCount == 0)
                    {
                        _scatterRegistry.Release(cur.Location, cur.Offset, tid => _tileAllocator.ReleaseExclusiveTile(tid));
                    }
                    else
                    {
                        uint[] cbRetainedTiles = retainedTiles!;
                        uint[] cbRetainedGens = retainedGens!;
                        if (retainedCount > 1)
                        {
                            Array.Sort(cbRetainedTiles, cbRetainedGens);
                        }
                        var allocator = _tileAllocator;
                        retainedPinsOwnedLocally = false;
                        _scatterRegistry.Release(cur.Location, cur.Offset, tid =>
                        {
                            int idx = Array.BinarySearch(cbRetainedTiles, tid);
                            if (idx >= 0)
                            {
                                allocator.UnpinTile(tid, cbRetainedGens[idx]);
                            }
                            else
                            {
                                allocator.ReleaseExclusiveTile(tid);
                            }
                        });
                    }
                    oldPin.Dispose();
                    oldPin = null;

                    for (int j = 0; j < victims.Count; j++)
                    {
                        if (coveredVictims[j] && victimPinned[j])
                        {
                            victimPinned[j] = false;
                            _tileAllocator.UnpinTile(victims[j].TileIndex, victims[j].Generation);
                        }
                    }
                }
            }
            finally
            {
                try
                {
                    if (reserved && !moved)
                    {
                        CleanupUnpublishedScatter(
                            destIds.AsSpan(0, batchHighCount),
                            destGens.AsSpan(0, batchHighCount),
                            scatterCreated,
                            newScatterId,
                            newScatterGen,
                            publishedCount,
                            moved: false,
                            releaseTilesViaScatterRegistry: retainedCount == 0);
                    }
                }
                finally
                {
                    if (retainedPinsOwnedLocally && retainedPinnedCount > 0)
                    {
                        for (int r = 0; r < retainedPinnedCount; r++)
                        {
                            _tileAllocator.UnpinTile(retainedTiles![r], retainedGens![r]);
                        }
                    }
                    if (reserved)
                    {
                        _tileAllocator.EndCollectorBatchReservation(batchHighCount);
                    }
                    oldPin?.Dispose();
                    if (newFullTiles != null) ArrayPool<uint>.Shared.Return(newFullTiles);
                    if (relocatePartIndices != null) ArrayPool<int>.Shared.Return(relocatePartIndices);
                    if (destIds != null) ArrayPool<uint>.Shared.Return(destIds);
                    if (destGens != null) ArrayPool<uint>.Shared.Return(destGens);
                    lease.Dispose();
                }
            }
        }

        /// <summary>
        /// Trims idle native buffers, runs bounded collector and tail-evacuation passes, truncates trailing free extents,
        /// and signals idle remote compaction. Returns <see langword="true"/> when follow-up idle maintenance remains
        /// (such as chunks still flushing whose returned buffers will need trimming, collector or tail-evacuation work
        /// that hit its per-tick budget, remaining trailing free extents, or active remote-tier idle compaction).
        /// </summary>
        internal bool IdleDeepClean()
        {
            if (Volatile.Read(ref _disposed) != 0 || Volatile.Read(ref _terminalFailure) != null)
            {
                return false;
            }
            if (Volatile.Read(ref _recovering) != 0)
            {
                // Transient recovery in progress: request another idle turn once recovery completes.
                return true;
            }

            long idleEpoch = Volatile.Read(ref _recoveryEpoch);
            bool hasMoreWork = false;
            try
            {
                try
                {
                    if (SealAnyOpenChunksAndWakeFlusher(forceFlushAll: true))
                    {
                        hasMoreWork = true;
                    }

                    int threshold = (SpillTileAllocator.MaxPackedTileUsableBytes * DefaultCollectMaxLivePercent) / 100;
                    for (int pass = 0; pass < MaxIdleCollectPasses; pass++)
                    {
                        long livePackedTiles = _tileAllocator.LivePackedTiles;
                        if (livePackedTiles < 2)
                        {
                            break;
                        }
                        long capacityBytes = livePackedTiles * SpillTileAllocator.MaxPackedTileUsableBytes;
                        if (_tileAllocator.LivePackedBytes * 100 >= capacityBytes * DefaultCollectMaxLivePercent)
                        {
                            break;
                        }
                        int freed = RunCollectorPass(threshold, maxCandidates: 32, out bool hadMore, out bool collectorContended, tryLockOnly: true, maxExtentsToScan: 0);
                        if (collectorContended)
                        {
                            hasMoreWork = true;
                            break;
                        }
                        if (freed <= 0 || !hadMore)
                        {
                            break;
                        }
                        if (pass == MaxIdleCollectPasses - 1)
                        {
                            hasMoreWork = true;
                        }
                    }

                    // Evacuate high-extent live tiles down into lower extents within a bounded copy budget.
                    int remainingTailCopyTiles = MaxIdleTailCopyTilesPerTick;
                    for (int pass = 0; pass < MaxIdleTailEvacuationPasses && remainingTailCopyTiles > 0; pass++)
                    {
                        int moved = RunTailEvacuationPass(maxCandidates: 32, tryLockOnly: true, ref remainingTailCopyTiles, out int evacuatedExtent, out bool tailContended, out bool tailSkippedByCopyBudget);
                        if (tailContended)
                        {
                            hasMoreWork = true;
                            break;
                        }
                        if (evacuatedExtent > 0)
                        {
                            _tileAllocator.ResetAllocationCursorsBelowExtent(evacuatedExtent);
                        }
                        if (tailSkippedByCopyBudget || remainingTailCopyTiles <= 0)
                        {
                            hasMoreWork = true;
                        }
                        if (moved <= 0)
                        {
                            break;
                        }
                        if (pass == MaxIdleTailEvacuationPasses - 1)
                        {
                            hasMoreWork = true;
                        }
                    }

                    if (_tileAllocator.GetTrailingFreeExtentCount() > 0)
                    {
                        Exception? truncateError = null;
                        bool blockedByTransientReserve = false;
                        lock (_fileLengthLock)
                        {
                            // Read _recoveryEpoch BEFORE checking _recovering with a full barrier (F45).
                            long truncateEpoch = Volatile.Read(ref _recoveryEpoch);
                            Interlocked.MemoryBarrier();
                            if (Volatile.Read(ref _disposed) == 0 &&
                                Volatile.Read(ref _terminalFailure) == null &&
                                Volatile.Read(ref _recovering) == 0)
                            {
                                idleEpoch = truncateEpoch;
                                // Drop _knownFileLength to 0 with a full fence BEFORE shrinking _tileAllocator so
                                // any concurrent EnsureFileLengthForTile misses the unlocked fast path and serializes
                                // on _fileLengthLock until _transport.SetLength completes (F1 / F26).
                                long prevLength = Interlocked.Exchange(ref _knownFileLength, 0);
                                long restoredLength = prevLength;
                                try
                                {
                                    if (_tileAllocator.TryTruncateTrailingFreeExtents(int.MaxValue, out long newFileLength, out blockedByTransientReserve))
                                    {
                                        if (newFileLength < prevLength)
                                        {
                                            Volatile.Read(ref _transport).SetLength(newFileLength);
                                            restoredLength = newFileLength;
                                        }
                                    }
                                }
                                catch (ObjectDisposedException)
                                {
                                    restoredLength = 0;
                                }
                                catch (Exception ex)
                                {
                                    restoredLength = 0;
                                    truncateError = ex;
                                }
                                finally
                                {
                                    Volatile.Write(ref _knownFileLength, restoredLength);
                                }
                            }
                        }

                        if (truncateError != null)
                        {
                            TriggerTerminalFailure(truncateError, idleEpoch);
                            _logger?.LogWarning(truncateError, "SpillStore IdleDeepClean truncation failed.");
                        }
                        else if (blockedByTransientReserve)
                        {
                            hasMoreWork = true;
                        }
                    }

                    // A retired tile or Scatter record pinned by an active reader can keep a trailing extent
                    // non-free (GetTrailingFreeExtentCount() == 0) until unpinned; keep idle cleanup pending.
                    if (_tileAllocator.PinnedPendingReturnTiles > 0 || _scatterRegistry.RetiredPendingUnpinTiles > 0)
                    {
                        hasMoreWork = true;
                    }

                    // Query remote tier BEFORE the final pool trim so any concurrent remote work either
                    // reports pending/in-flight here OR has already returned its scratch buffer before TrimAllIdle.
                    if (_remoteTier?.OnIdleDeepClean() == true)
                    {
                        hasMoreWork = true;
                    }
                }
                finally
                {
                    if (Volatile.Read(ref _disposed) == 0)
                    {
                        // Always trim pools AFTER collector/tail-evacuation/remote checks (even on exceptions)
                        // so native scratch buffers (~1.25 MiB) are not left pooled before S3FifoTableSync parks.
                        _chunkPool.TrimAllIdle();
                        _scratchPool.TrimAllIdle();
                    }
                }

                if (_chunkPool.RetainedIdleBytes > 0 || _scratchPool.RetainedIdleBytes > 0)
                {
                    hasMoreWork = true;
                }
                if (!hasMoreWork)
                {
                    _remoteTier?.MarkIdleParked();
                    // Re-check after setting _idleParked (full barrier) so a remote pass returning
                    // scratch buffers between TrimAllIdle and MarkIdleParked cannot park untrimmed.
                    if (_chunkPool.RetainedIdleBytes > 0 || _scratchPool.RetainedIdleBytes > 0)
                    {
                        _remoteTier?.ClearIdleParked();
                        hasMoreWork = true;
                    }
                }
                return hasMoreWork;
            }
            catch (ObjectDisposedException)
            {
                // Expected when SpillStore is disposed concurrently with IdleDeepClean
                return false;
            }
            catch (Exception ex)
            {
                if (ex is IOException || ex is InvalidDataException || ex is UnauthorizedAccessException)
                {
                    TriggerTerminalFailure(ex, idleEpoch);
                }
                _logger?.LogWarning(ex, "SpillStore IdleDeepClean failed.");
                return false;
            }
        }

        internal void TrimScratchPoolIdle()
        {
            if (Volatile.Read(ref _disposed) == 0)
            {
                _scratchPool.TrimAllIdle();
            }
        }
    }
}
