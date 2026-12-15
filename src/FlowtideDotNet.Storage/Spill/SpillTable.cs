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

using FlowtideDotNet.Storage.Memory;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// 32-byte unmanaged spill index entry (~42.7 native bytes/page at 0.75 peak load, ~61 B/page average across extendible split waves; zero managed objects per page).
    /// </summary>
    [StructLayout(LayoutKind.Sequential, Size = 32)]
    internal struct SpillTableEntry
    {
        private const uint LocationKindMask = 0x3u;
        private const uint RecordClassShift = 2;
        private const uint RecordClassMask = 0x3u;
        private const uint PlacementClassShift = 4;
        private const uint PlacementClassMask = 0x3u;
        private const uint OccupiedBit = 1u << 6;
        internal const int ChunkGenerationShift = 7;
        internal const uint ChunkGenerationMask = 0x01FF_FFFFu;

        public long PageId;
        public long SpillVersion;
        public uint Location;
        public uint Offset;
        public uint Length;
        public uint Flags;

        public readonly bool IsOccupied => (Flags & OccupiedBit) != 0;
        public readonly SpillLocationKind LocationKind => (SpillLocationKind)(Flags & LocationKindMask);
        public readonly SpillRecordClass RecordClass => (SpillRecordClass)((Flags >> (int)RecordClassShift) & RecordClassMask);
        public readonly SpillPlacementClass PlacementClass => (SpillPlacementClass)((Flags >> (int)PlacementClassShift) & PlacementClassMask);
        public readonly uint ChunkGeneration => (Flags >> ChunkGenerationShift) & ChunkGenerationMask;

        public static SpillTableEntry Create(
            long pageId,
            long spillVersion,
            SpillLocationKind locationKind,
            uint location,
            uint offset,
            uint length,
            SpillRecordClass recordClass,
            SpillPlacementClass placementClass,
            uint chunkGeneration = 0)
        {
            uint flags = OccupiedBit
                | ((uint)locationKind & LocationKindMask)
                | (((uint)recordClass & RecordClassMask) << (int)RecordClassShift)
                | (((uint)placementClass & PlacementClassMask) << (int)PlacementClassShift)
                | ((chunkGeneration & ChunkGenerationMask) << ChunkGenerationShift);
            return new SpillTableEntry
            {
                PageId = pageId,
                SpillVersion = spillVersion,
                Location = location,
                Offset = offset,
                Length = length,
                Flags = flags
            };
        }
    }

    /// <summary>
    /// Per-tree native extendible hash table over 64 KiB native segments (starting at 4 KiB and doubling to 64 KiB
    /// before the first split), using linear probing with backward-shift deletion (no tombstones, no whole-table rehash).
    /// All native allocations are charged to <see cref="IMemoryAllocator"/> and <see cref="SpillMetadataBudget"/>.
    /// </summary>
    internal sealed unsafe class SpillTable : IDisposable
    {
        public const int EntrySizeBytes = 32;
        public const int InitialSegmentSlots = 128;   // 4 KiB
        public const int MaxSegmentSlots = 2048;      // 64 KiB
        public const int MaxGlobalDepth = 24;

        private struct SegmentDescriptor
        {
            public FlowtideMemory Memory;
            public int SlotCount;
            public int Count;
            public int LocalDepth;
            public int AllocatedBytes;
        }

        private readonly IMemoryAllocator _allocator;
        private readonly SpillMetadataBudget _budget;
        private readonly object _lock = new object();

        // Native directory storing 32-bit segment ids into _segments (one descriptor per 64 KiB segment, ~1 per 1536 pages).
        private FlowtideMemory _directoryMemory;
        private int _directoryAllocatedBytes;
        private int _globalDepth;
        private int _directoryLength;

        private SegmentDescriptor[] _segments = Array.Empty<SegmentDescriptor>();
        private int _segmentCount;
        private long _entryCount;
        private long _totalNativeBytes;
        private int _callbackDepth;
        private bool _disposed;

        public SpillTable(IMemoryAllocator allocator, SpillMetadataBudget budget)
        {
            Debug.Assert(sizeof(SpillTableEntry) == EntrySizeBytes);
            _allocator = allocator;
            _budget = budget;
        }

        /// <summary>
        /// Innermost lock for this table; used by callers that must atomically look up an entry and take a pin.
        /// </summary>
        internal object SyncRoot => _lock;

        public long Count
        {
            get { lock (_lock) return _entryCount; }
        }

        public int GlobalDepth
        {
            get { lock (_lock) return _globalDepth; }
        }

        public int SegmentCount
        {
            get { lock (_lock) return _segmentCount; }
        }

        public long AllocatedNativeBytes
        {
            get { lock (_lock) return _totalNativeBytes; }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ulong Mix64(long pageId)
        {
            ulong z = unchecked((ulong)pageId) + 0x9E3779B97F4A7C15UL;
            z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9UL;
            z = (z ^ (z >> 27)) * 0x94D049BB133111EBUL;
            return z ^ (z >> 31);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int GetDirectoryIndex(ulong hash)
        {
            if (_globalDepth == 0)
            {
                return 0;
            }
            return (int)(hash >> (64 - _globalDepth));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int GetSlotIndex(ulong hash, int mask)
        {
            return (int)(hash & (uint)mask);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int GetSegmentIdAt(int dirIndex)
        {
            int* dir = (int*)_directoryMemory.Pointer;
            return dir[dirIndex];
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void SetSegmentIdAt(int dirIndex, int segmentId)
        {
            int* dir = (int*)_directoryMemory.Pointer;
            dir[dirIndex] = segmentId;
        }

        public bool TryGet(long pageId, out SpillTableEntry entry)
        {
            lock (_lock)
            {
                return TryGet_Locked(pageId, out entry);
            }
        }

        internal bool TryGet_Locked(long pageId, out SpillTableEntry entry)
        {
            Debug.Assert(Monitor.IsEntered(_lock));
            if (_entryCount == 0 || _disposed)
            {
                entry = default;
                return false;
            }

            ulong hash = Mix64(pageId);
            int segId = GetSegmentIdAt(GetDirectoryIndex(hash));
            ref var seg = ref _segments[segId];
            var entries = (SpillTableEntry*)seg.Memory.Pointer;
            int mask = seg.SlotCount - 1;
            int idx = GetSlotIndex(hash, mask);

            for (int probe = 0; probe < seg.SlotCount; probe++)
            {
                ref var cur = ref entries[idx];
                if (!cur.IsOccupied)
                {
                    entry = default;
                    return false;
                }
                if (cur.PageId == pageId)
                {
                    entry = cur;
                    return true;
                }
                idx = (idx + 1) & mask;
            }

            entry = default;
            return false;
        }

        /// <summary>
        /// Inserts or updates an entry. Returns <c>false</c> if metadata admission was temporarily declined;
        /// throws <see cref="SpillCapacityException"/> if metadata budget is permanently saturated.
        /// Updating an existing key never allocates.
        /// </summary>
        public bool TryUpsert(in SpillTableEntry entry, out bool replaced, out SpillTableEntry previous)
        {
            lock (_lock)
            {
                return TryUpsert_Locked(in entry, out replaced, out previous);
            }
        }

        internal bool TryUpsert_Locked(in SpillTableEntry entry, out bool replaced, out SpillTableEntry previous)
        {
            Debug.Assert(Monitor.IsEntered(_lock));
            ThrowIfReentering_Locked();
            if (_disposed)
            {
                throw new ObjectDisposedException(nameof(SpillTable));
            }
            if (!entry.IsOccupied)
            {
                throw new ArgumentException("SpillTableEntry must have Occupied flag set.", nameof(entry));
            }

            replaced = false;
            previous = default;

            if (_directoryLength == 0)
            {
                if (!TryInitializeFirstSegment_Locked(entry.PageId))
                {
                    return false;
                }
            }

            ulong hash = Mix64(entry.PageId);
            while (true)
            {
                int dirIdx = GetDirectoryIndex(hash);
                int segId = GetSegmentIdAt(dirIdx);
                ref var seg = ref _segments[segId];
                var entries = (SpillTableEntry*)seg.Memory.Pointer;
                int mask = seg.SlotCount - 1;
                int idx = GetSlotIndex(hash, mask);

                int freeSlot = -1;
                for (int probe = 0; probe < seg.SlotCount; probe++)
                {
                    ref var cur = ref entries[idx];
                    if (!cur.IsOccupied)
                    {
                        freeSlot = idx;
                        break;
                    }
                    if (cur.PageId == entry.PageId)
                    {
                        previous = cur;
                        cur = entry;
                        replaced = true;
                        return true;
                    }
                    idx = (idx + 1) & mask;
                }

                // New key: enforce 0.75 max load factor before inserting.
                int maxEntries = (seg.SlotCount * 3) >> 2;
                if (freeSlot >= 0 && seg.Count < maxEntries)
                {
                    entries[freeSlot] = entry;
                    seg.Count++;
                    _entryCount++;
                    return true;
                }

                // Need to grow (single segment < 64 KiB) or split (64 KiB segment).
                if (seg.SlotCount < MaxSegmentSlots)
                {
                    Debug.Assert(_globalDepth == 0 && _segmentCount == 1);
                    if (!TryGrowSingleSegment_Locked(segId, entry.PageId))
                    {
                        return false;
                    }
                }
                else
                {
                    if (!TrySplitSegment_Locked(segId, entry.PageId))
                    {
                        return false;
                    }
                }
            }
        }

        /// <summary>
        /// Atomically moves an entry to a new location only if it still names the exact expected
        /// (version, locationKind, location, offset). Never allocates.
        /// </summary>
        public bool TryConditionalMove(
            long pageId,
            long expectedVersion,
            SpillLocationKind expectedKind,
            uint expectedLocation,
            uint expectedOffset,
            in SpillTableEntry newEntry,
            uint expectedChunkGeneration = 0)
        {
            lock (_lock)
            {
                return TryConditionalMove_Locked(pageId, expectedVersion, expectedKind, expectedLocation, expectedOffset, in newEntry, expectedChunkGeneration);
            }
        }

        internal bool TryConditionalMove_Locked(
            long pageId,
            long expectedVersion,
            SpillLocationKind expectedKind,
            uint expectedLocation,
            uint expectedOffset,
            in SpillTableEntry newEntry,
            uint expectedChunkGeneration = 0)
        {
            Debug.Assert(Monitor.IsEntered(_lock));
            ThrowIfReentering_Locked();
            if (_entryCount == 0 || _disposed)
            {
                return false;
            }
            if (newEntry.PageId != pageId || !newEntry.IsOccupied)
            {
                throw new ArgumentException("Conditional move target must keep the same PageId and Occupied flag.", nameof(newEntry));
            }

            ulong hash = Mix64(pageId);
            int segId = GetSegmentIdAt(GetDirectoryIndex(hash));
            ref var seg = ref _segments[segId];
            var entries = (SpillTableEntry*)seg.Memory.Pointer;
            int mask = seg.SlotCount - 1;
            int idx = GetSlotIndex(hash, mask);

            for (int probe = 0; probe < seg.SlotCount; probe++)
            {
                ref var cur = ref entries[idx];
                if (!cur.IsOccupied)
                {
                    return false;
                }
                if (cur.PageId == pageId)
                {
                    if (cur.SpillVersion == expectedVersion &&
                        cur.LocationKind == expectedKind &&
                        cur.Location == expectedLocation &&
                        cur.Offset == expectedOffset &&
                        (expectedChunkGeneration == 0 || cur.ChunkGeneration == expectedChunkGeneration))
                    {
                        cur = newEntry;
                        return true;
                    }
                    return false;
                }
                idx = (idx + 1) & mask;
            }
            return false;
        }

        public bool TryRemove(long pageId, out SpillTableEntry removed)
        {
            lock (_lock)
            {
                return TryRemove_Locked(pageId, checkVersion: false, expectedVersion: 0, out removed);
            }
        }

        public bool TryRemoveVersion(long pageId, long expectedVersion, out SpillTableEntry removed)
        {
            lock (_lock)
            {
                return TryRemove_Locked(pageId, checkVersion: true, expectedVersion: expectedVersion, out removed);
            }
        }

        internal bool TryRemove_Locked(long pageId, bool checkVersion, long expectedVersion, out SpillTableEntry removed)
        {
            Debug.Assert(Monitor.IsEntered(_lock));
            ThrowIfReentering_Locked();
            if (_entryCount == 0 || _disposed)
            {
                removed = default;
                return false;
            }

            ulong hash = Mix64(pageId);
            int segId = GetSegmentIdAt(GetDirectoryIndex(hash));
            ref var seg = ref _segments[segId];
            var entries = (SpillTableEntry*)seg.Memory.Pointer;
            int mask = seg.SlotCount - 1;
            int idx = GetSlotIndex(hash, mask);

            for (int probe = 0; probe < seg.SlotCount; probe++)
            {
                ref var cur = ref entries[idx];
                if (!cur.IsOccupied)
                {
                    removed = default;
                    return false;
                }
                if (cur.PageId == pageId)
                {
                    if (checkVersion && cur.SpillVersion != expectedVersion)
                    {
                        removed = default;
                        return false;
                    }
                    removed = cur;
                    BackwardShiftDelete(entries, mask, idx);
                    seg.Count--;
                    _entryCount--;
                    return true;
                }
                idx = (idx + 1) & mask;
            }

            removed = default;
            return false;
        }

        /// <summary>
        /// Linear-probing backward-shift deletion: leaves zero tombstones and preserves search invariants across wrap-around.
        /// </summary>
        private static void BackwardShiftDelete(SpillTableEntry* entries, int mask, int hole)
        {
            int curr = (hole + 1) & mask;
            while (entries[curr].IsOccupied)
            {
                int natural = GetSlotIndex(Mix64(entries[curr].PageId), mask);
                int distCurr = (curr - natural) & mask;
                int distHole = (hole - natural) & mask;
                if (distHole < distCurr)
                {
                    entries[hole] = entries[curr];
                    hole = curr;
                }
                curr = (curr + 1) & mask;
            }
            entries[hole] = default;
        }

        public void ForEachEntry(Action<SpillTableEntry> visitor)
        {
            lock (_lock)
            {
                if (_entryCount == 0 || _disposed)
                {
                    return;
                }
                _callbackDepth++;
                try
                {
                    for (int s = 0; s < _segmentCount; s++)
                    {
                        ref var seg = ref _segments[s];
                        if (seg.Count == 0 || seg.Memory.IsNull)
                        {
                            continue;
                        }
                        var entries = (SpillTableEntry*)seg.Memory.Pointer;
                        for (int i = 0; i < seg.SlotCount; i++)
                        {
                            if (entries[i].IsOccupied)
                            {
                                visitor(entries[i]);
                            }
                        }
                    }
                }
                finally
                {
                    _callbackDepth--;
                }
            }
        }

        /// <summary>
        /// Clears all entries (optionally invoking <paramref name="onRemoved"/> for each live entry).
        /// Uses backward-shift deletion per completed entry so a mid-iteration callback exception preserves
        /// linear-probing invariants for all surviving entries without losing or double-notifying entries.
        /// When <paramref name="continueOnError"/> is true, attempts every entry even if a callback throws and
        /// rethrows the first exception after clearing. Keeps segment 0 when <paramref name="releaseNativeMemory"/>
        /// is false (for fast tree reset), or releases all native memory if true.
        /// </summary>
        public void Clear(Action<SpillTableEntry>? onRemoved = null, bool releaseNativeMemory = false, bool continueOnError = false)
        {
            lock (_lock)
            {
                ThrowIfReentering_Locked();
                if (_disposed)
                {
                    return;
                }
                Exception? firstException = null;
                if (_entryCount > 0)
                {
                    if (onRemoved != null)
                    {
                        _callbackDepth++;
                        try
                        {
                            for (int s = 0; s < _segmentCount; s++)
                            {
                                ref var seg = ref _segments[s];
                                if (seg.Count == 0 || seg.Memory.IsNull)
                                {
                                    continue;
                                }
                                var entries = (SpillTableEntry*)seg.Memory.Pointer;
                                int mask = seg.SlotCount - 1;
                                int i = 0;
                                while (i < seg.SlotCount)
                                {
                                    if (!entries[i].IsOccupied)
                                    {
                                        i++;
                                        continue;
                                    }

                                    SpillTableEntry item = entries[i];
                                    if (continueOnError)
                                    {
                                        try
                                        {
                                            onRemoved(item);
                                        }
                                        catch (Exception ex)
                                        {
                                            firstException ??= ex;
                                        }
                                    }
                                    else
                                    {
                                        onRemoved(item);
                                    }

                                    // Preserve linear-probing chains after every removal so a throwing callback
                                    // never strands surviving keys behind an empty hole.
                                    BackwardShiftDelete(entries, mask, i);
                                    seg.Count--;
                                    _entryCount--;
                                }
                            }
                        }
                        finally
                        {
                            _callbackDepth--;
                        }
                    }
                    else
                    {
                        for (int s = 0; s < _segmentCount; s++)
                        {
                            ref var seg = ref _segments[s];
                            if (seg.Count == 0 || seg.Memory.IsNull)
                            {
                                continue;
                            }
                            seg.Memory.Span.Clear();
                            seg.Count = 0;
                        }
                        _entryCount = 0;
                    }
                }

                if (releaseNativeMemory)
                {
                    FreeAllNative_Locked();
                }
                else if (_segmentCount > 1)
                {
                    // Shrink back to a single clean segment on reset so large split tables don't pin metadata forever.
                    try
                    {
                        FreeExtraSegmentsOnReset_Locked();
                    }
                    catch (Exception shrinkEx) when (firstException != null)
                    {
                        throw new AggregateException(firstException, shrinkEx);
                    }
                }

                if (firstException != null)
                {
                    ExceptionDispatchInfo.Capture(firstException).Throw();
                }
            }
        }

        public void Dispose()
        {
            lock (_lock)
            {
                ThrowIfReentering_Locked();
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                _entryCount = 0;
                FreeAllNative_Locked();
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ThrowIfReentering_Locked()
        {
            if (_callbackDepth > 0)
            {
                throw new InvalidOperationException("Cannot mutate or dispose SpillTable reentrantly from a table iteration or Clear callback.");
            }
        }

        private bool TryInitializeFirstSegment_Locked(long pageKey)
        {
            int segReq = InitialSegmentSlots * EntrySizeBytes; // 4096 B
            int dirReq = sizeof(int); // 1 directory entry
            int segPred = SpillMetadataBudget.PredictAllocatedBytes(segReq);
            int dirPred = SpillMetadataBudget.PredictAllocatedBytes(dirReq);
            int totalPred = checked(segPred + dirPred);

            // Allocate managed descriptor array before reserving native memory so OOM cannot leak native allocations.
            var initialSegments = new SegmentDescriptor[4];

            if (!_budget.TryReserveLive(totalPred, pageKey))
            {
                return false;
            }

            FlowtideMemory segMem = default;
            FlowtideMemory dirMem = default;
            try
            {
                segMem = _allocator.AllocateMemory(segReq);
                segMem.Span.Clear();
                dirMem = _allocator.AllocateMemory(dirReq);
                *(int*)dirMem.Pointer = 0;
            }
            catch
            {
                if (!segMem.IsNull) _allocator.Free(ref segMem);
                if (!dirMem.IsNull) _allocator.Free(ref dirMem);
                _budget.ReleaseLive(totalPred);
                throw;
            }

            int actualSegBytes = segMem.Length;
            int actualDirBytes = dirMem.Length;
            int actualTotal = checked(actualSegBytes + actualDirBytes);
            _budget.ReconcileLive(totalPred, actualTotal);

            _segments = initialSegments;
            _segments[0] = new SegmentDescriptor
            {
                Memory = segMem,
                SlotCount = InitialSegmentSlots,
                Count = 0,
                LocalDepth = 0,
                AllocatedBytes = actualSegBytes
            };
            _segmentCount = 1;
            _directoryMemory = dirMem;
            _directoryAllocatedBytes = actualDirBytes;
            _directoryLength = 1;
            _globalDepth = 0;
            _totalNativeBytes = actualTotal;
            return true;
        }

        private bool TryGrowSingleSegment_Locked(int segId, long pageKey)
        {
            ref var seg = ref _segments[segId];
            int newSlotCount = Math.Min(MaxSegmentSlots, seg.SlotCount * 2);
            int newReq = newSlotCount * EntrySizeBytes;
            int newPred = SpillMetadataBudget.PredictAllocatedBytes(newReq);
            int oldBytes = seg.AllocatedBytes;

            // Charge old + new simultaneously during growth (Invariant #8).
            if (!_budget.TryReserveTransient(newPred, pageKey))
            {
                return false;
            }

            FlowtideMemory newMem = default;
            try
            {
                newMem = _allocator.AllocateMemory(newReq);
                newMem.Span.Clear();
            }
            catch
            {
                _budget.ReleaseTransient(newPred);
                throw;
            }

            int actualNewBytes = newMem.Length;
            _budget.ReconcileTransient(newPred, actualNewBytes);

            var oldEntries = (SpillTableEntry*)seg.Memory.Pointer;
            var newEntries = (SpillTableEntry*)newMem.Pointer;
            int newMask = newSlotCount - 1;
            int moved = 0;

            for (int i = 0; i < seg.SlotCount; i++)
            {
                if (oldEntries[i].IsOccupied)
                {
                    InsertUnchecked(newEntries, newMask, in oldEntries[i]);
                    moved++;
                }
            }
            Debug.Assert(moved == seg.Count);

            _allocator.Free(ref seg.Memory);
            _budget.MoveTransientToLive(actualNewBytes);
            _budget.ReleaseLive(oldBytes);

            seg.Memory = newMem;
            seg.SlotCount = newSlotCount;
            seg.AllocatedBytes = actualNewBytes;
            _totalNativeBytes += actualNewBytes - oldBytes;
            return true;
        }

        private bool TrySplitSegment_Locked(int segId, long pageKey)
        {
            ref var oldSeg = ref _segments[segId];
            int newLocalDepth = oldSeg.LocalDepth + 1;
            if (newLocalDepth > MaxGlobalDepth)
            {
                throw new SpillCapacityException("MetadataBytes", MaxSegmentSlots * EntrySizeBytes, _budget.LimitBytes, pageKey,
                    $"SpillTable exceeded maximum extendible depth ({MaxGlobalDepth}).");
            }

            // Ensure managed descriptor capacity BEFORE reserving/allocating native memory (no OOM native leak).
            if (_segmentCount == _segments.Length)
            {
                Array.Resize(ref _segments, _segments.Length * 2);
            }

            bool needDoubleDir = newLocalDepth > _globalDepth;
            int newSegReq = MaxSegmentSlots * EntrySizeBytes;
            int newDirLen = needDoubleDir ? _directoryLength * 2 : _directoryLength;
            int newDirReq = needDoubleDir ? newDirLen * sizeof(int) : 0;
            int newSegPred = SpillMetadataBudget.PredictAllocatedBytes(newSegReq);
            int newDirPred = needDoubleDir ? SpillMetadataBudget.PredictAllocatedBytes(newDirReq) : 0;
            long reserveBytes = (long)newSegPred + newDirPred;

            // Reserve new segment + optional new directory (charging old + new simultaneously).
            if (!_budget.TryReserveTransient(reserveBytes, pageKey))
            {
                return false;
            }

            FlowtideMemory newSegMem = default;
            FlowtideMemory newDirMem = default;
            try
            {
                newSegMem = _allocator.AllocateMemory(newSegReq);
                newSegMem.Span.Clear();
                if (needDoubleDir)
                {
                    newDirMem = _allocator.AllocateMemory(newDirReq);
                }
            }
            catch
            {
                if (!newSegMem.IsNull) _allocator.Free(ref newSegMem);
                if (!newDirMem.IsNull) _allocator.Free(ref newDirMem);
                _budget.ReleaseTransient(reserveBytes);
                throw;
            }

            int actualSegBytes = newSegMem.Length;
            int actualDirBytes = needDoubleDir ? newDirMem.Length : 0;
            long actualTotal = (long)actualSegBytes + actualDirBytes;
            _budget.ReconcileTransient(reserveBytes, actualTotal);

            int newSegId = _segmentCount++;
            _segments[newSegId] = new SegmentDescriptor
            {
                Memory = newSegMem,
                SlotCount = MaxSegmentSlots,
                Count = 0,
                LocalDepth = newLocalDepth,
                AllocatedBytes = actualSegBytes
            };

            int oldDirBytes = _directoryAllocatedBytes;
            if (needDoubleDir)
            {
                int* oldDir = (int*)_directoryMemory.Pointer;
                int* newDir = (int*)newDirMem.Pointer;
                for (int i = 0; i < _directoryLength; i++)
                {
                    int target = oldDir[i];
                    newDir[i * 2] = target;
                    newDir[i * 2 + 1] = target;
                }
                _allocator.Free(ref _directoryMemory);
                _directoryMemory = newDirMem;
                _directoryAllocatedBytes = actualDirBytes;
                _directoryLength = newDirLen;
                _globalDepth = newLocalDepth;
            }

            _budget.MoveTransientToLive(actualTotal);
            if (needDoubleDir)
            {
                _budget.ReleaseLive(oldDirBytes);
                _totalNativeBytes += actualDirBytes - oldDirBytes;
            }
            _totalNativeBytes += actualSegBytes;

            // Update directory entries pointing at segId: half with bit == 1 point to newSegId.
            int* dirPtr = (int*)_directoryMemory.Pointer;
            int splitBitShift = _globalDepth - newLocalDepth;
            for (int i = 0; i < _directoryLength; i++)
            {
                if (dirPtr[i] == segId && (((i >> splitBitShift) & 1) != 0))
                {
                    dirPtr[i] = newSegId;
                }
            }

            // Re-partition entries in segId between segId (bit == 0) and newSegId (bit == 1).
            ref var leftSeg = ref _segments[segId];
            ref var rightSeg = ref _segments[newSegId];
            leftSeg.LocalDepth = newLocalDepth;

            var leftEntries = (SpillTableEntry*)leftSeg.Memory.Pointer;
            var rightEntries = (SpillTableEntry*)rightSeg.Memory.Pointer;
            int mask = MaxSegmentSlots - 1;
            int hashBitPos = 64 - newLocalDepth;

            // Collect and clear left segment via temporary move? We can partition in-place without extra memory
            // by using backward-shift delete for every entry whose split bit == 1!
            int rightCount = 0;
            int leftCount = 0;
            int iSlot = 0;
            while (iSlot < MaxSegmentSlots)
            {
                if (!leftEntries[iSlot].IsOccupied)
                {
                    iSlot++;
                    continue;
                }
                ulong h = Mix64(leftEntries[iSlot].PageId);
                if (((h >> hashBitPos) & 1UL) != 0)
                {
                    SpillTableEntry moved = leftEntries[iSlot];
                    InsertUnchecked(rightEntries, mask, in moved);
                    rightCount++;
                    BackwardShiftDelete(leftEntries, mask, iSlot);
                    // Re-check iSlot because BackwardShiftDelete may have shifted another entry into iSlot!
                    continue;
                }
                iSlot++;
            }

            // Re-verify leftCount accurately (handles any wrapped shifts cleanly).
            for (int i = 0; i < MaxSegmentSlots; i++)
            {
                if (leftEntries[i].IsOccupied)
                {
                    leftCount++;
                }
            }
            Debug.Assert(leftCount + rightCount == leftSeg.Count);
            leftSeg.Count = leftCount;
            rightSeg.Count = rightCount;
            return true;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static void InsertUnchecked(SpillTableEntry* entries, int mask, in SpillTableEntry entry)
        {
            int idx = GetSlotIndex(Mix64(entry.PageId), mask);
            while (entries[idx].IsOccupied)
            {
                idx = (idx + 1) & mask;
            }
            entries[idx] = entry;
        }

        private void FreeExtraSegmentsOnReset_Locked()
        {
            // Reserve transient bytes for the replacement 1-entry directory BEFORE allocating so simultaneous
            // old+new native storage is always charged to SpillMetadataBudget (Invariant #8 / F58).
            // If metadata budget cannot transiently afford the replacement, reuse the existing directory buffer in place.
            FlowtideMemory newDir = default;
            int newDirActualBytes = 0;
            bool replaceDir = false;
            if (_directoryLength > 1)
            {
                int newDirPred = SpillMetadataBudget.PredictAllocatedBytes(sizeof(int));
                bool reserved = false;
                try
                {
                    reserved = _budget.TryReserveTransient(newDirPred);
                }
                catch (SpillCapacityException)
                {
                    reserved = false;
                }

                if (reserved)
                {
                    try
                    {
                        newDir = _allocator.AllocateMemory(sizeof(int));
                        *(int*)newDir.Pointer = 0;
                    }
                    catch
                    {
                        if (!newDir.IsNull) _allocator.Free(ref newDir);
                        _budget.ReleaseTransient(newDirPred);
                        throw;
                    }
                    newDirActualBytes = newDir.Length;
                    _budget.ReconcileTransient(newDirPred, newDirActualBytes);
                    replaceDir = true;
                }
            }

            long freedSegBytes = 0;
            for (int s = 1; s < _segmentCount; s++)
            {
                if (!_segments[s].Memory.IsNull)
                {
                    _allocator.Free(ref _segments[s].Memory);
                    freedSegBytes += _segments[s].AllocatedBytes;
                }
                _segments[s] = default;
            }
            _segments[0].LocalDepth = 0;
            _segments[0].Count = 0;
            _segmentCount = 1;

            if (replaceDir)
            {
                int oldDirBytes = _directoryAllocatedBytes;
                _allocator.Free(ref _directoryMemory);
                _directoryMemory = newDir;
                _directoryAllocatedBytes = newDirActualBytes;
                _directoryLength = 1;
                _globalDepth = 0;

                _budget.MoveTransientToLive(newDirActualBytes);
                long releaseLive = freedSegBytes + oldDirBytes;
                if (releaseLive > 0)
                {
                    _budget.ReleaseLive(releaseLive);
                }
                _totalNativeBytes += newDirActualBytes - releaseLive;
            }
            else
            {
                if (!_directoryMemory.IsNull)
                {
                    *(int*)_directoryMemory.Pointer = 0;
                    _directoryLength = 1;
                    _globalDepth = 0;
                }
                if (freedSegBytes > 0)
                {
                    _budget.ReleaseLive(freedSegBytes);
                    _totalNativeBytes -= freedSegBytes;
                }
            }
        }

        private void FreeAllNative_Locked()
        {
            long freedBytes = 0;
            for (int s = 0; s < _segmentCount; s++)
            {
                if (!_segments[s].Memory.IsNull)
                {
                    _allocator.Free(ref _segments[s].Memory);
                    freedBytes += _segments[s].AllocatedBytes;
                }
                _segments[s] = default;
            }
            _segmentCount = 0;
            _segments = Array.Empty<SegmentDescriptor>();

            if (!_directoryMemory.IsNull)
            {
                _allocator.Free(ref _directoryMemory);
                freedBytes += _directoryAllocatedBytes;
                _directoryAllocatedBytes = 0;
                _directoryLength = 0;
                _globalDepth = 0;
            }

            if (freedBytes > 0)
            {
                _budget.ReleaseLive(freedBytes);
            }
            _totalNativeBytes = 0;
        }
    }
}
