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
using System.Buffers;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    internal enum RemoteBlobSlotState : byte
    {
        Free = 0,
        Uploading = 1,
        Live = 2,
        RetiredPendingUnpin = 3,
        Deleting = 4
    }

    internal enum RemoteReservationOutcome : byte
    {
        Reserved = 0,
        Declined = 1,
        Impossible = 2
    }

    /// <summary>
    /// 32-byte unmanaged slot tracking one immutable remote spill blob.
    /// </summary>
    [StructLayout(LayoutKind.Sequential, Size = 32)]
    internal struct RemoteBlobSlot
    {
        public ulong FileId;
        public int TotalBytes;
        public int LiveBytes;
        public int LiveRecords;
        public int PinCount;
        public uint Generation;
        public RemoteBlobSlotState State;
        public byte PlacementClass;
        public ushort Reserved;
    }

    internal readonly struct RemoteCompactionCandidate
    {
        public readonly uint SlotId;
        public readonly uint Generation;
        public readonly ulong FileId;
        public readonly int TotalBytes;
        public readonly int LiveBytes;
        public readonly byte PlacementClass;

        public RemoteCompactionCandidate(uint slotId, uint generation, ulong fileId, int totalBytes, int liveBytes, byte placementClass)
        {
            SlotId = slotId;
            Generation = generation;
            FileId = fileId;
            TotalBytes = totalBytes;
            LiveBytes = liveBytes;
            PlacementClass = placementClass;
        }
    }

    /// <summary>
    /// Native recycled-slot directory and capacity accounting engine for Tier-2 remote spill blobs.
    /// </summary>
    internal sealed unsafe class SpillRemoteBlobDirectory : IDisposable
    {
        public const int SlotSizeBytes = 32;
        public const int SlotsPerExtent = 128; // 4 KiB native extent
        public const int ExtentSizeBytes = SlotSizeBytes * SlotsPerExtent;

        private enum ExtentGrowOutcome : byte
        {
            Grown = 0,
            TransientBudgetRefused = 1,
            PermanentBudgetExhausted = 2
        }

        private readonly struct SimCandidate
        {
            public readonly int TotalBytes;
            public readonly int LiveBytes;
            public readonly bool IsPinned;

            public SimCandidate(int totalBytes, int liveBytes, bool isPinned)
            {
                TotalBytes = totalBytes;
                LiveBytes = liveBytes;
                IsPinned = isPinned;
            }
        }

        private sealed class SimCandidateSparsityComparer : IComparer<SimCandidate>
        {
            public static readonly SimCandidateSparsityComparer Instance = new();

            public int Compare(SimCandidate a, SimCandidate b)
            {
                long lhs = (long)a.LiveBytes * b.TotalBytes;
                long rhs = (long)b.LiveBytes * a.TotalBytes;
                int cmp = lhs.CompareTo(rhs);
                return cmp != 0 ? cmp : b.TotalBytes.CompareTo(a.TotalBytes);
            }
        }

        private sealed class CompactionCandidateSparsityComparer : IComparer<RemoteCompactionCandidate>
        {
            public static readonly CompactionCandidateSparsityComparer Instance = new();

            public int Compare(RemoteCompactionCandidate a, RemoteCompactionCandidate b)
            {
                long lhs = (long)a.LiveBytes * b.TotalBytes;
                long rhs = (long)b.LiveBytes * a.TotalBytes;
                int cmp = lhs.CompareTo(rhs);
                return cmp != 0 ? cmp : b.TotalBytes.CompareTo(a.TotalBytes);
            }
        }

        private readonly IMemoryAllocator _allocator;
        private readonly SpillMetadataBudget _metadataBudget;
        private readonly object _lock = new object();

        private readonly List<FlowtideMemory> _extents = new List<FlowtideMemory>();
        private readonly List<int> _extentAllocatedBytes = new List<int>();
        private readonly Stack<uint> _freeSlots = new Stack<uint>();

        private ulong _nextFileId = 1;
        private long _allocatedBytes;
        private long _inFlightUploadBytes;
        private long _deletingBytes;
        private long _retiredPendingUnpinBytes;
        private long _liveBytes;
        private long _activeBlobCount;
        private long _nativeMetadataBytes;
        private int _totalSlots;
        private bool _disposed;

        internal Action? OnBeforeExtentAccountingAddForTests { get; set; }

        public SpillRemoteBlobDirectory(
            IMemoryAllocator allocator,
            SpillMetadataBudget metadataBudget,
            long maxRemoteBytes,
            int remoteBlobTargetBytes,
            long maxDeletionDebtBytes = -1)
        {
            Debug.Assert(sizeof(RemoteBlobSlot) == SlotSizeBytes);
            if (maxRemoteBytes == 0 || maxRemoteBytes < -1)
            {
                throw new ArgumentOutOfRangeException(nameof(maxRemoteBytes), maxRemoteBytes, "MaxRemoteBytes must be -1 (unbounded) or positive.");
            }
            if (remoteBlobTargetBytes <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(remoteBlobTargetBytes), remoteBlobTargetBytes, "RemoteBlobTargetBytes must be positive.");
            }

            _allocator = allocator;
            _metadataBudget = metadataBudget;
            MaxRemoteBytes = maxRemoteBytes;
            RemoteBlobTargetBytes = remoteBlobTargetBytes;
            CompactionReserveBytes = (maxRemoteBytes > 0 && maxRemoteBytes >= 2L * remoteBlobTargetBytes)
                ? remoteBlobTargetBytes
                : 0L;
            MaxDeletionDebtBytes = maxDeletionDebtBytes > 0
                ? maxDeletionDebtBytes
                : (maxRemoteBytes > 0
                    ? Math.Max((long)remoteBlobTargetBytes, maxRemoteBytes / 2L)
                    : Math.Max(64L * 1024 * 1024, 16L * remoteBlobTargetBytes));
        }

        public long MaxRemoteBytes { get; }
        public int RemoteBlobTargetBytes { get; }
        public long CompactionReserveBytes { get; }
        public long MaxDeletionDebtBytes { get; }

        public long AllocatedBytes { get { lock (_lock) return _allocatedBytes; } }
        public long InFlightUploadBytes { get { lock (_lock) return _inFlightUploadBytes; } }
        public long DeletingBytes { get { lock (_lock) return _deletingBytes; } }
        public long RetiredPendingUnpinBytes { get { lock (_lock) return _retiredPendingUnpinBytes; } }
        public long LiveBytes { get { lock (_lock) return _liveBytes; } }
        public long ActiveBlobCount => Volatile.Read(ref _activeBlobCount);
        public long NativeMetadataBytes { get { lock (_lock) return _nativeMetadataBytes; } }
        public ulong NextFileId { get { lock (_lock) return _nextFileId; } }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint NextGeneration(uint generation)
        {
            uint next = (generation + 1u) & SpillTableEntry.ChunkGenerationMask;
            return next == 0u ? 1u : next;
        }

        public void ApplyFileIdFloor(ulong minExclusiveFileId)
        {
            lock (_lock)
            {
                if (minExclusiveFileId >= _nextFileId)
                {
                    _nextFileId = checked(minExclusiveFileId + 1UL);
                }
            }
        }

        public RemoteReservationOutcome TryReserveUploadSlot(
            int blobBytes,
            bool isCompaction,
            bool deletesHealthy,
            bool compactionHealthy,
            byte placementClass,
            out uint slotId,
            out uint generation,
            out ulong fileId,
            out bool waitingOnPinsOnly)
        {
            return TryReserveUploadSlotCore(
                blobBytes,
                isCompaction,
                deletesHealthy,
                compactionHealthy,
                placementClass,
                reserveOnFit: true,
                out slotId,
                out generation,
                out fileId,
                out waitingOnPinsOnly);
        }

        public RemoteReservationOutcome CheckCanReserveOrReclaim(
            int blobBytes,
            bool deletesHealthy,
            bool compactionHealthy,
            out bool waitingOnPinsOnly)
        {
            return TryReserveUploadSlotCore(
                blobBytes,
                isCompaction: false,
                deletesHealthy,
                compactionHealthy,
                placementClass: 0,
                reserveOnFit: false,
                out _,
                out _,
                out _,
                out waitingOnPinsOnly);
        }

        private RemoteReservationOutcome TryReserveUploadSlotCore(
            int blobBytes,
            bool isCompaction,
            bool deletesHealthy,
            bool compactionHealthy,
            byte placementClass,
            bool reserveOnFit,
            out uint slotId,
            out uint generation,
            out ulong fileId,
            out bool waitingOnPinsOnly)
        {
            if (blobBytes <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(blobBytes), blobBytes, "Blob size must be positive.");
            }

            slotId = 0;
            generation = 0;
            fileId = 0;
            waitingOnPinsOnly = false;

            SimCandidate[]? sparseSnapshot = null;
            int sparseCount = 0;
            long snapAllocated = 0;
            long snapInFlight = 0;
            long snapDeleting = 0;
            long effectiveCeiling = 0;

            lock (_lock)
            {
                if (_disposed)
                {
                    return RemoteReservationOutcome.Impossible;
                }

                // Rule 1: request exceeds total remote cap.
                if (MaxRemoteBytes > 0 && blobBytes > MaxRemoteBytes)
                {
                    return RemoteReservationOutcome.Impossible;
                }

                // Rule 2: enforce bounded deletion debt on both proactive and emergency ordinary offloads.
                if (!isCompaction && _deletingBytes >= MaxDeletionDebtBytes)
                {
                    if (!deletesHealthy)
                    {
                        return RemoteReservationOutcome.Impossible;
                    }
                    waitingOnPinsOnly = _deletingBytes == _retiredPendingUnpinBytes;
                    return RemoteReservationOutcome.Declined;
                }

                bool oversizedIntoReserve = false;
                if (MaxRemoteBytes < 0)
                {
                    effectiveCeiling = long.MaxValue;
                }
                else if (isCompaction)
                {
                    effectiveCeiling = MaxRemoteBytes;
                }
                else
                {
                    long normalCeiling = MaxRemoteBytes - CompactionReserveBytes;
                    if (blobBytes > RemoteBlobTargetBytes && blobBytes > normalCeiling)
                    {
                        oversizedIntoReserve = true;
                        effectiveCeiling = MaxRemoteBytes;
                    }
                    else
                    {
                        effectiveCeiling = normalCeiling;
                    }
                }

                // Rule 3: check immediate fit.
                bool fits = MaxRemoteBytes < 0
                    || (oversizedIntoReserve
                        ? (_allocatedBytes == 0 && _inFlightUploadBytes == 0)
                        : (_allocatedBytes + _inFlightUploadBytes + blobBytes <= effectiveCeiling));

                if (fits)
                {
                    if (!reserveOnFit)
                    {
                        return RemoteReservationOutcome.Reserved;
                    }
                    if (_freeSlots.Count == 0)
                    {
                        var growOutcome = TryGrowExtent_Locked();
                        if (growOutcome == ExtentGrowOutcome.TransientBudgetRefused)
                        {
                            return RemoteReservationOutcome.Declined;
                        }
                        if (growOutcome == ExtentGrowOutcome.PermanentBudgetExhausted)
                        {
                            if (_deletingBytes > 0 && deletesHealthy)
                            {
                                waitingOnPinsOnly = _deletingBytes == _retiredPendingUnpinBytes;
                                return RemoteReservationOutcome.Declined;
                            }
                            return RemoteReservationOutcome.Impossible;
                        }
                    }

                    uint id = _freeSlots.Pop();
                    ref var slot = ref GetSlotRef_Locked(id);
                    ulong nextId = checked(_nextFileId++);
                    slot.FileId = nextId;
                    slot.TotalBytes = blobBytes;
                    slot.LiveBytes = 0;
                    slot.LiveRecords = 0;
                    slot.PinCount = 1;
                    slot.State = RemoteBlobSlotState.Uploading;
                    slot.PlacementClass = placementClass;
                    _inFlightUploadBytes = checked(_inFlightUploadBytes + blobBytes);
                    Volatile.Write(ref _activeBlobCount, _activeBlobCount + 1);

                    slotId = id;
                    generation = slot.Generation;
                    fileId = nextId;
                    return RemoteReservationOutcome.Reserved;
                }

                // Oversized single record requiring an empty remote tier can wait only for in-flight or deleting drain.
                if (oversizedIntoReserve)
                {
                    if (_inFlightUploadBytes > 0)
                    {
                        return RemoteReservationOutcome.Declined;
                    }
                    if (_deletingBytes > 0 && deletesHealthy && _allocatedBytes == _deletingBytes)
                    {
                        waitingOnPinsOnly = _deletingBytes == _retiredPendingUnpinBytes;
                        return RemoteReservationOutcome.Declined;
                    }
                    return RemoteReservationOutcome.Impossible;
                }

                // Rule 4(a): another upload or compaction is in flight.
                if (_inFlightUploadBytes > 0)
                {
                    return RemoteReservationOutcome.Declined;
                }

                // Rule 4(b) actionable deletes: drain queued deletes before compacting or waiting on pins.
                if (_deletingBytes > _retiredPendingUnpinBytes && deletesHealthy)
                {
                    return RemoteReservationOutcome.Declined;
                }

                // Rules 4(c)/(d) require healthy deletes because compaction only frees space once retired blobs delete.
                if (isCompaction || !compactionHealthy || !deletesHealthy)
                {
                    if (_deletingBytes > 0 && deletesHealthy && (_allocatedBytes - _deletingBytes) + blobBytes <= effectiveCeiling)
                    {
                        waitingOnPinsOnly = true;
                        return RemoteReservationOutcome.Declined;
                    }
                    return RemoteReservationOutcome.Impossible;
                }

                // Copy sparse Live slots into a pooled buffer so multi-step simulation runs outside _lock.
                if (_totalSlots > 0)
                {
                    int liveSparseCount = 0;
                    for (int i = 0; i < _totalSlots; i++)
                    {
                        ref var slot = ref GetSlotRef_Locked((uint)i);
                        if (slot.State == RemoteBlobSlotState.Live && slot.LiveRecords > 0 && slot.LiveBytes < slot.TotalBytes)
                        {
                            liveSparseCount++;
                        }
                    }

                    if (liveSparseCount > 0)
                    {
                        sparseSnapshot = ArrayPool<SimCandidate>.Shared.Rent(liveSparseCount);
                        for (int i = 0; i < _totalSlots; i++)
                        {
                            ref var slot = ref GetSlotRef_Locked((uint)i);
                            if (slot.State == RemoteBlobSlotState.Live && slot.LiveRecords > 0 && slot.LiveBytes < slot.TotalBytes)
                            {
                                sparseSnapshot[sparseCount++] = new SimCandidate(slot.TotalBytes, slot.LiveBytes, slot.PinCount > 0);
                            }
                        }
                    }
                }

                snapAllocated = _allocatedBytes;
                snapInFlight = _inFlightUploadBytes;
                snapDeleting = _deletingBytes;
            }

            if (sparseSnapshot == null)
            {
                if (snapDeleting > 0 && (snapAllocated - snapDeleting) + blobBytes <= effectiveCeiling)
                {
                    waitingOnPinsOnly = true;
                    return RemoteReservationOutcome.Declined;
                }
                return RemoteReservationOutcome.Impossible;
            }

            try
            {
                Array.Sort(sparseSnapshot, 0, sparseCount, SimCandidateSparsityComparer.Instance);

                // Rule 4(c): unpinned sparse blobs alone can reclaim enough bytes to fit blobBytes without waiting on pins.
                if (CanCompactionFreeEnoughForRequest(sparseSnapshot, sparseCount, blobBytes, effectiveCeiling, snapAllocated, snapInFlight, deletingBytes: 0, includePinned: false))
                {
                    return RemoteReservationOutcome.Declined;
                }

                // Rule 4(b) pin-blocked deletes suffice on their own once unpinned.
                if (snapDeleting > 0 && (snapAllocated - snapDeleting) + blobBytes <= effectiveCeiling)
                {
                    waitingOnPinsOnly = true;
                    return RemoteReservationOutcome.Declined;
                }

                // Rule 4(d): reader-pinned sparse blobs (plus pin-blocked deletes) allow compaction to fit once unpinned.
                if (CanCompactionFreeEnoughForRequest(sparseSnapshot, sparseCount, blobBytes, effectiveCeiling, snapAllocated, snapInFlight, snapDeleting, includePinned: true))
                {
                    waitingOnPinsOnly = true;
                    return RemoteReservationOutcome.Declined;
                }

                return RemoteReservationOutcome.Impossible;
            }
            finally
            {
                ArrayPool<SimCandidate>.Shared.Return(sparseSnapshot);
            }
        }

        public void PublishSlot(uint slotId, uint expectedGeneration, int totalBytes, int liveBytes, int liveRecords)
        {
            if (totalBytes <= 0 || liveBytes < 0 || liveBytes > totalBytes || liveRecords < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(totalBytes));
            }

            lock (_lock)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                ref var slot = ref GetSlotRef_Locked(slotId);
                if (slot.State != RemoteBlobSlotState.Uploading || slot.Generation != expectedGeneration)
                {
                    throw new InvalidOperationException($"Cannot publish slot {slotId} (state={slot.State}, gen={slot.Generation}, expected={expectedGeneration}).");
                }
                if (totalBytes > slot.TotalBytes)
                {
                    throw new ArgumentOutOfRangeException(nameof(totalBytes), totalBytes, $"Published size {totalBytes} exceeds reserved size {slot.TotalBytes}.");
                }

                _inFlightUploadBytes -= slot.TotalBytes;
                slot.TotalBytes = totalBytes;
                slot.LiveBytes = liveBytes;
                slot.LiveRecords = liveRecords;
                _allocatedBytes = checked(_allocatedBytes + totalBytes);
                if (liveRecords > 0)
                {
                    slot.State = RemoteBlobSlotState.Live;
                    _liveBytes = checked(_liveBytes + liveBytes);
                }
                else
                {
                    slot.State = RemoteBlobSlotState.RetiredPendingUnpin;
                    _deletingBytes = checked(_deletingBytes + totalBytes);
                    _retiredPendingUnpinBytes = checked(_retiredPendingUnpinBytes + totalBytes);
                }
            }
        }

        public bool RetireUploadingSlotToDeleting(uint slotId, uint expectedGeneration, out ulong fileId)
        {
            lock (_lock)
            {
                if (_disposed || slotId >= (uint)_totalSlots)
                {
                    fileId = 0;
                    return false;
                }
                ref var slot = ref GetSlotRef_Locked(slotId);
                if (slot.State != RemoteBlobSlotState.Uploading || slot.Generation != expectedGeneration)
                {
                    fileId = 0;
                    return false;
                }

                int bytes = slot.TotalBytes;
                _inFlightUploadBytes -= bytes;
                _allocatedBytes = checked(_allocatedBytes + bytes);
                _deletingBytes = checked(_deletingBytes + bytes);
                slot.LiveBytes = 0;
                slot.LiveRecords = 0;
                slot.PinCount = 0;
                slot.State = RemoteBlobSlotState.Deleting;
                fileId = slot.FileId;
                return true;
            }
        }

        public bool AbortUploadingSlot(uint slotId, uint expectedGeneration)
        {
            lock (_lock)
            {
                if (_disposed || slotId >= (uint)_totalSlots)
                {
                    return false;
                }
                ref var slot = ref GetSlotRef_Locked(slotId);
                if (slot.State != RemoteBlobSlotState.Uploading || slot.Generation != expectedGeneration)
                {
                    return false;
                }

                _inFlightUploadBytes -= slot.TotalBytes;
                Volatile.Write(ref _activeBlobCount, _activeBlobCount - 1);

                slot.FileId = 0;
                slot.TotalBytes = 0;
                slot.LiveBytes = 0;
                slot.LiveRecords = 0;
                slot.PinCount = 0;
                slot.PlacementClass = 0;
                slot.State = RemoteBlobSlotState.Free;
                slot.Generation = NextGeneration(slot.Generation);
                _freeSlots.Push(slotId);
                return true;
            }
        }

        public void EndPublish(uint slotId, uint expectedGeneration, out bool enqueueDelete, out ulong fileId, out bool wokePinnedWaiters)
        {
            Unpin(slotId, expectedGeneration, out enqueueDelete, out fileId, out wokePinnedWaiters);
        }

        public bool TryPin(uint slotId, uint expectedGeneration, out ulong fileId, out int totalBytes)
        {
            lock (_lock)
            {
                if (_disposed || slotId >= (uint)_totalSlots)
                {
                    fileId = 0;
                    totalBytes = 0;
                    return false;
                }
                ref var slot = ref GetSlotRef_Locked(slotId);
                if (slot.State != RemoteBlobSlotState.Live || slot.Generation != expectedGeneration)
                {
                    fileId = 0;
                    totalBytes = 0;
                    return false;
                }
                slot.PinCount = checked(slot.PinCount + 1);
                fileId = slot.FileId;
                totalBytes = slot.TotalBytes;
                return true;
            }
        }

        public void Unpin(uint slotId, uint expectedGeneration, out bool enqueueDelete, out ulong fileId, out bool wokePinnedWaiters)
        {
            enqueueDelete = false;
            fileId = 0;
            wokePinnedWaiters = false;

            lock (_lock)
            {
                if (_disposed || slotId >= (uint)_totalSlots)
                {
                    return;
                }
                ref var slot = ref GetSlotRef_Locked(slotId);
                if (slot.Generation != expectedGeneration || slot.PinCount <= 0)
                {
                    return;
                }

                slot.PinCount--;
                if (slot.PinCount != 0)
                {
                    return;
                }

                if (slot.State == RemoteBlobSlotState.RetiredPendingUnpin)
                {
                    _retiredPendingUnpinBytes -= slot.TotalBytes;
                    slot.State = RemoteBlobSlotState.Deleting;
                    enqueueDelete = true;
                    fileId = slot.FileId;
                    wokePinnedWaiters = true;
                }
                else if (slot.State == RemoteBlobSlotState.Live && slot.LiveBytes < slot.TotalBytes)
                {
                    wokePinnedWaiters = true;
                }
            }
        }

        public bool ReleaseRecord(uint slotId, uint expectedGeneration, int frameBytes, out bool enqueueDelete, out ulong fileId)
        {
            return ReleaseRecord(slotId, expectedGeneration, frameBytes, out enqueueDelete, out fileId, out _);
        }

        public bool ReleaseRecord(uint slotId, uint expectedGeneration, int frameBytes, out bool enqueueDelete, out ulong fileId, out bool unpinnedSparseLive)
        {
            enqueueDelete = false;
            fileId = 0;
            unpinnedSparseLive = false;

            lock (_lock)
            {
                if (_disposed || slotId >= (uint)_totalSlots)
                {
                    return false;
                }
                ref var slot = ref GetSlotRef_Locked(slotId);
                if (slot.Generation != expectedGeneration || slot.State != RemoteBlobSlotState.Live)
                {
                    return false;
                }

                int delta = frameBytes > slot.LiveBytes ? slot.LiveBytes : frameBytes;
                slot.LiveBytes -= delta;
                _liveBytes -= delta;
                if (slot.LiveRecords > 0)
                {
                    slot.LiveRecords--;
                }

                if (slot.LiveRecords == 0)
                {
                    Debug.Assert(slot.LiveBytes == 0, $"Slot {slotId} retired with {slot.LiveBytes} residual live bytes.");
                    if (slot.LiveBytes > 0)
                    {
                        _liveBytes -= slot.LiveBytes;
                        slot.LiveBytes = 0;
                    }

                    _deletingBytes = checked(_deletingBytes + slot.TotalBytes);
                    if (slot.PinCount == 0)
                    {
                        slot.State = RemoteBlobSlotState.Deleting;
                        enqueueDelete = true;
                        fileId = slot.FileId;
                    }
                    else
                    {
                        slot.State = RemoteBlobSlotState.RetiredPendingUnpin;
                        _retiredPendingUnpinBytes = checked(_retiredPendingUnpinBytes + slot.TotalBytes);
                    }
                }
                else if (slot.PinCount == 0 && slot.LiveBytes < slot.TotalBytes)
                {
                    unpinnedSparseLive = true;
                }
                return true;
            }
        }

        public bool CompleteDelete(uint slotId, uint expectedGeneration)
        {
            lock (_lock)
            {
                if (_disposed || slotId >= (uint)_totalSlots)
                {
                    return false;
                }
                ref var slot = ref GetSlotRef_Locked(slotId);
                if (slot.State != RemoteBlobSlotState.Deleting || slot.Generation != expectedGeneration)
                {
                    return false;
                }

                int bytes = slot.TotalBytes;
                _allocatedBytes -= bytes;
                _deletingBytes -= bytes;
                Volatile.Write(ref _activeBlobCount, _activeBlobCount - 1);

                slot.FileId = 0;
                slot.TotalBytes = 0;
                slot.LiveBytes = 0;
                slot.LiveRecords = 0;
                slot.PinCount = 0;
                slot.PlacementClass = 0;
                slot.State = RemoteBlobSlotState.Free;
                slot.Generation = NextGeneration(slot.Generation);
                _freeSlots.Push(slotId);
                return true;
            }
        }

        public bool IsCompletelyEmpty
        {
            get
            {
                lock (_lock)
                {
                    return !_disposed && _allocatedBytes == 0 && _inFlightUploadBytes == 0;
                }
            }
        }

        public long OrdinaryCeilingBytes => MaxRemoteBytes > 0 ? MaxRemoteBytes - CompactionReserveBytes : long.MaxValue;

        public void GetOffloadBudgetSnapshot(out bool isCompletelyEmpty, out long remainingOrdinaryHeadroomBytes)
        {
            lock (_lock)
            {
                if (_disposed)
                {
                    isCompletelyEmpty = false;
                    remainingOrdinaryHeadroomBytes = 0;
                    return;
                }
                isCompletelyEmpty = _allocatedBytes == 0 && _inFlightUploadBytes == 0;
                if (MaxRemoteBytes < 0)
                {
                    remainingOrdinaryHeadroomBytes = long.MaxValue;
                    return;
                }
                long ceiling = MaxRemoteBytes - CompactionReserveBytes;
                long remaining = ceiling - _allocatedBytes - _inFlightUploadBytes;
                remainingOrdinaryHeadroomBytes = remaining > 0 ? remaining : 0;
            }
        }

        public long GetRemainingOrdinaryHeadroomBytes()
        {
            lock (_lock)
            {
                if (_disposed || MaxRemoteBytes < 0)
                {
                    return long.MaxValue;
                }
                long ceiling = MaxRemoteBytes - CompactionReserveBytes;
                long remaining = ceiling - _allocatedBytes - _inFlightUploadBytes;
                return remaining > 0 ? remaining : 0;
            }
        }

        public RemoteReservationOutcome CheckQuickOffloadAdmission(
            bool deletesHealthy,
            bool compactionHealthy,
            out bool waitingOnPinsOnly)
        {
            waitingOnPinsOnly = false;
            lock (_lock)
            {
                if (_disposed)
                {
                    return RemoteReservationOutcome.Impossible;
                }

                if (_deletingBytes >= MaxDeletionDebtBytes)
                {
                    if (!deletesHealthy)
                    {
                        return RemoteReservationOutcome.Impossible;
                    }
                    waitingOnPinsOnly = _deletingBytes == _retiredPendingUnpinBytes;
                    return RemoteReservationOutcome.Declined;
                }

                if (MaxRemoteBytes < 0)
                {
                    return RemoteReservationOutcome.Reserved;
                }

                long ceiling = MaxRemoteBytes - CompactionReserveBytes;
                long remHeadroom = ceiling - _allocatedBytes - _inFlightUploadBytes;
                if (remHeadroom > 0)
                {
                    return RemoteReservationOutcome.Reserved;
                }

                if (_inFlightUploadBytes > 0)
                {
                    return RemoteReservationOutcome.Declined;
                }
                long compHeadroom = MaxRemoteBytes - _allocatedBytes - _inFlightUploadBytes;
                if (_deletingBytes > 0 && deletesHealthy)
                {
                    bool allDeletingPinned = _deletingBytes == _retiredPendingUnpinBytes;
                    if (!allDeletingPinned)
                    {
                        return RemoteReservationOutcome.Declined;
                    }
                    // Deleting bytes are pin-blocked: only treat compaction as actionable if headroom fits an unpinned sparse blob now.
                    if (compactionHealthy && HasActionableCompactableSparseBlob_Locked(compHeadroom))
                    {
                        return RemoteReservationOutcome.Declined;
                    }
                    waitingOnPinsOnly = true;
                    return RemoteReservationOutcome.Declined;
                }
                if (compactionHealthy && deletesHealthy && compHeadroom > 0)
                {
                    bool anyUnpinned = false;
                    bool anyPinned = false;
                    for (int i = 0; i < _totalSlots; i++)
                    {
                        ref var slot = ref GetSlotRef_Locked((uint)i);
                        if (slot.State == RemoteBlobSlotState.Live &&
                            slot.LiveRecords > 0 &&
                            slot.LiveBytes < slot.TotalBytes &&
                            slot.LiveBytes <= compHeadroom)
                        {
                            if (slot.PinCount == 0)
                            {
                                anyUnpinned = true;
                                break;
                            }
                            anyPinned = true;
                        }
                    }
                    if (anyUnpinned)
                    {
                        return RemoteReservationOutcome.Declined;
                    }
                    if (anyPinned)
                    {
                        waitingOnPinsOnly = true;
                        return RemoteReservationOutcome.Declined;
                    }
                }
                return RemoteReservationOutcome.Impossible;
            }
        }

        private bool HasActionableCompactableSparseBlob_Locked(long compactionHeadroomBytes)
        {
            if (compactionHeadroomBytes <= 0)
            {
                return false;
            }
            for (int i = 0; i < _totalSlots; i++)
            {
                ref var slot = ref GetSlotRef_Locked((uint)i);
                if (slot.State == RemoteBlobSlotState.Live &&
                    slot.PinCount == 0 &&
                    slot.LiveRecords > 0 &&
                    slot.LiveBytes < slot.TotalBytes &&
                    slot.LiveBytes <= compactionHeadroomBytes)
                {
                    return true;
                }
            }
            return false;
        }

        public long GetRemainingCompactionHeadroomBytes()
        {
            lock (_lock)
            {
                if (_disposed || MaxRemoteBytes < 0)
                {
                    return long.MaxValue;
                }
                long remaining = MaxRemoteBytes - _allocatedBytes - _inFlightUploadBytes;
                return remaining > 0 ? remaining : 0;
            }
        }

        public bool ShouldTriggerProactiveCompaction()
        {
            lock (_lock)
            {
                if (_disposed || _activeBlobCount == 0)
                {
                    return false;
                }
                long liveAllocated = _allocatedBytes - _deletingBytes;
                if (liveAllocated <= 0)
                {
                    return false;
                }
                if (MaxRemoteBytes > 0)
                {
                    long threshold = MaxRemoteBytes - (MaxRemoteBytes / 4L);
                    return liveAllocated >= threshold && _liveBytes < (liveAllocated / 2L);
                }
                long minTrigger = 4L * RemoteBlobTargetBytes;
                return liveAllocated >= minTrigger && liveAllocated > (2L * _liveBytes);
            }
        }

        public bool ShouldTriggerIdleCompaction()
        {
            lock (_lock)
            {
                return ShouldTriggerIdleCompaction_Locked();
            }
        }

        public long GetCompactionMaxOutputBytes()
        {
            lock (_lock)
            {
                if (_disposed)
                {
                    return 0;
                }
                return ComputeCompactionMaxOutputBytes_Locked();
            }
        }

        private long ComputeCompactionMaxOutputBytes_Locked()
        {
            long headroom = MaxRemoteBytes < 0
                ? long.MaxValue
                : Math.Max(0, MaxRemoteBytes - _allocatedBytes - _inFlightUploadBytes);
            return Math.Min((long)RemoteBlobTargetBytes, headroom);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool IsCompactionCandidate_Locked(ref RemoteBlobSlot slot, bool emergency, long maxOutputBytes)
        {
            if (slot.State != RemoteBlobSlotState.Live ||
                slot.PinCount != 0 ||
                slot.LiveRecords <= 0 ||
                slot.LiveBytes > maxOutputBytes)
            {
                return false;
            }
            return emergency ? slot.LiveBytes < slot.TotalBytes : slot.LiveBytes <= slot.TotalBytes / 2;
        }

        /// <summary>
        /// Returns true only when idle compaction is triggered AND a slot can be allocated AND either pending/in-flight
        /// deletes can free headroom or at least one eligible unpinned sparse blob fits within the current compaction
        /// output budget. Prevents idle polling loops from spinning forever on uncompactable remote blobs.
        /// </summary>
        public bool HasActionableIdleCompaction(bool hasPendingDeletesOrScan)
        {
            lock (_lock)
            {
                if (!ShouldTriggerIdleCompaction_Locked())
                {
                    return false;
                }
                if (hasPendingDeletesOrScan || _deletingBytes > 0)
                {
                    return true;
                }
                if (_freeSlots.Count == 0 &&
                    !_metadataBudget.CanFitLive(SpillMetadataBudget.PredictAllocatedBytes(ExtentSizeBytes)))
                {
                    return false;
                }
                long maxOutputBytes = ComputeCompactionMaxOutputBytes_Locked();
                if (maxOutputBytes < SpillLayout.RecordHeaderSize)
                {
                    return false;
                }
                for (int i = 0; i < _totalSlots; i++)
                {
                    ref var slot = ref GetSlotRef_Locked((uint)i);
                    if (IsCompactionCandidate_Locked(ref slot, emergency: false, maxOutputBytes))
                    {
                        return true;
                    }
                }
                return false;
            }
        }

        private bool ShouldTriggerIdleCompaction_Locked()
        {
            if (_disposed || _activeBlobCount == 0 || _totalSlots == 0)
            {
                return false;
            }
            long liveAllocated = _allocatedBytes - _deletingBytes;
            if (liveAllocated <= 0 || liveAllocated <= (2L * _liveBytes))
            {
                return false;
            }

            int sparseUnpinnedCount = 0;
            long sparseDeadBytes = 0;
            for (int i = 0; i < _totalSlots; i++)
            {
                ref var slot = ref GetSlotRef_Locked((uint)i);
                if (slot.State == RemoteBlobSlotState.Live &&
                    slot.PinCount == 0 &&
                    slot.LiveRecords > 0 &&
                    slot.LiveBytes <= slot.TotalBytes / 2)
                {
                    sparseUnpinnedCount++;
                    sparseDeadBytes += slot.TotalBytes - slot.LiveBytes;
                    if (sparseUnpinnedCount >= 2 || sparseDeadBytes >= SpillLayout.TileSizeBytes)
                    {
                        return true;
                    }
                }
            }
            return false;
        }

        public void SnapshotTrackedBlobsForDispose(List<(uint SlotId, uint Generation, ulong FileId)> output)
        {
            output.Clear();
            lock (_lock)
            {
                if (_disposed || _totalSlots == 0)
                {
                    return;
                }
                for (int i = 0; i < _totalSlots; i++)
                {
                    ref var slot = ref GetSlotRef_Locked((uint)i);
                    if (slot.State != RemoteBlobSlotState.Free && slot.FileId != 0)
                    {
                        output.Add(((uint)i, slot.Generation, slot.FileId));
                    }
                }
            }
        }

        public void SnapshotDeletingSlots(List<(uint SlotId, uint Generation, ulong FileId)> output)
        {
            output.Clear();
            lock (_lock)
            {
                if (_disposed || _totalSlots == 0)
                {
                    return;
                }
                for (int i = 0; i < _totalSlots; i++)
                {
                    ref var slot = ref GetSlotRef_Locked((uint)i);
                    if (slot.State == RemoteBlobSlotState.Deleting && slot.FileId != 0)
                    {
                        output.Add(((uint)i, slot.Generation, slot.FileId));
                    }
                }
            }
        }

        public int SelectAndPinCompactionCandidates(
            bool emergency,
            long maxOutputBytes,
            List<RemoteCompactionCandidate> output)
        {
            output.Clear();
            if (maxOutputBytes <= 0)
            {
                return 0;
            }

            RemoteCompactionCandidate[]? poolBuf = null;
            int eligibleCount = 0;
            try
            {
                lock (_lock)
                {
                    if (_disposed || _totalSlots == 0)
                    {
                        return 0;
                    }

                    for (int i = 0; i < _totalSlots; i++)
                    {
                        ref var slot = ref GetSlotRef_Locked((uint)i);
                        if (IsCompactionCandidate_Locked(ref slot, emergency, maxOutputBytes))
                        {
                            eligibleCount++;
                        }
                    }

                    if (eligibleCount == 0)
                    {
                        return 0;
                    }

                    poolBuf = ArrayPool<RemoteCompactionCandidate>.Shared.Rent(eligibleCount);
                    int idx = 0;
                    for (int i = 0; i < _totalSlots; i++)
                    {
                        ref var slot = ref GetSlotRef_Locked((uint)i);
                        if (IsCompactionCandidate_Locked(ref slot, emergency, maxOutputBytes))
                        {
                            poolBuf[idx++] = new RemoteCompactionCandidate((uint)i, slot.Generation, slot.FileId, slot.TotalBytes, slot.LiveBytes, slot.PlacementClass);
                        }
                    }
                    eligibleCount = idx;
                }

                // Sort outside _lock, then re-verify and pin selected candidates under _lock.
                Array.Sort(poolBuf, 0, eligibleCount, CompactionCandidateSparsityComparer.Instance);

                lock (_lock)
                {
                    if (_disposed)
                    {
                        return 0;
                    }

                    long packedLive = 0;
                    long packedTotal = 0;
                    for (int i = 0; i < eligibleCount; i++)
                    {
                        var cand = poolBuf[i];
                        if (cand.SlotId >= (uint)_totalSlots)
                        {
                            continue;
                        }
                        ref var slot = ref GetSlotRef_Locked(cand.SlotId);
                        if (slot.State != RemoteBlobSlotState.Live || slot.Generation != cand.Generation || slot.PinCount != 0 || slot.LiveRecords <= 0)
                        {
                            continue;
                        }
                        if (emergency ? slot.LiveBytes >= slot.TotalBytes : slot.LiveBytes > slot.TotalBytes / 2)
                        {
                            continue;
                        }
                        if (packedLive + slot.LiveBytes > maxOutputBytes)
                        {
                            continue;
                        }
                        packedLive += slot.LiveBytes;
                        packedTotal += slot.TotalBytes;
                        output.Add(new RemoteCompactionCandidate(cand.SlotId, slot.Generation, slot.FileId, slot.TotalBytes, slot.LiveBytes, slot.PlacementClass));
                    }

                    if (output.Count == 0 || packedTotal <= packedLive)
                    {
                        output.Clear();
                        return 0;
                    }

                    for (int i = 0; i < output.Count; i++)
                    {
                        ref var slot = ref GetSlotRef_Locked(output[i].SlotId);
                        slot.PinCount = checked(slot.PinCount + 1);
                    }
                    return output.Count;
                }
            }
            finally
            {
                if (poolBuf != null)
                {
                    ArrayPool<RemoteCompactionCandidate>.Shared.Return(poolBuf);
                }
            }
        }

        private bool CanCompactionFreeEnoughForRequest(
            SimCandidate[] sortedCandidates,
            int candidateCount,
            int blobBytes,
            long effectiveCeiling,
            long allocatedBytes,
            long inFlightUploadBytes,
            long deletingBytes,
            bool includePinned)
        {
            long initialHeadroom = MaxRemoteBytes - (allocatedBytes - deletingBytes) - inFlightUploadBytes;
            long neededReclaim = (allocatedBytes + inFlightUploadBytes - deletingBytes) + blobBytes - effectiveCeiling;

            var used = ArrayPool<bool>.Shared.Rent(candidateCount);
            Array.Clear(used, 0, candidateCount);
            try
            {
                int firstUnused = 0;
                long reclaimedSoFar = 0;
                while (firstUnused < candidateCount)
                {
                    long stepCap = Math.Min((long)RemoteBlobTargetBytes, initialHeadroom + reclaimedSoFar);
                    if (stepCap <= 0)
                    {
                        break;
                    }

                    long stepLive = 0;
                    long stepTotal = 0;
                    int minRemainingLive = int.MaxValue;
                    for (int i = firstUnused; i < candidateCount; i++)
                    {
                        if (used[i])
                        {
                            continue;
                        }
                        var cand = sortedCandidates[i];
                        if (!includePinned && cand.IsPinned)
                        {
                            continue;
                        }
                        long remainingStepCap = stepCap - stepLive;
                        if (cand.LiveBytes <= remainingStepCap)
                        {
                            used[i] = true;
                            stepLive += cand.LiveBytes;
                            stepTotal += cand.TotalBytes;
                            if (stepCap - stepLive == 0)
                            {
                                break;
                            }
                        }
                        else if (cand.LiveBytes < minRemainingLive)
                        {
                            minRemainingLive = cand.LiveBytes;
                        }
                    }

                    while (firstUnused < candidateCount && (used[firstUnused] || (!includePinned && sortedCandidates[firstUnused].IsPinned)))
                    {
                        firstUnused++;
                    }

                    long stepReclaimed = stepTotal - stepLive;
                    if (stepReclaimed <= 0)
                    {
                        break;
                    }

                    reclaimedSoFar += stepReclaimed;
                    if (reclaimedSoFar >= neededReclaim)
                    {
                        return true;
                    }
                    if (firstUnused >= candidateCount || minRemainingLive == int.MaxValue && stepLive == 0)
                    {
                        break;
                    }
                }

                return reclaimedSoFar > 0 && reclaimedSoFar >= neededReclaim;
            }
            finally
            {
                ArrayPool<bool>.Shared.Return(used);
            }
        }

        private ExtentGrowOutcome TryGrowExtent_Locked()
        {
            int nextTotalSlots = checked(_totalSlots + SlotsPerExtent);
            int predBytes = SpillMetadataBudget.PredictAllocatedBytes(ExtentSizeBytes);

            bool reserved;
            try
            {
                reserved = _metadataBudget.TryReserveLive(predBytes);
            }
            catch (SpillCapacityException)
            {
                return ExtentGrowOutcome.PermanentBudgetExhausted;
            }

            if (!reserved)
            {
                return ExtentGrowOutcome.TransientBudgetRefused;
            }

            FlowtideMemory mem = default;
            int actualBytes = predBytes;
            bool reconciled = false;
            bool addedExtent = false;
            try
            {
                // Pre-size all managed collections before allocating or publishing native memory.
                _extents.EnsureCapacity(_extents.Count + 1);
                _extentAllocatedBytes.EnsureCapacity(_extentAllocatedBytes.Count + 1);
                _freeSlots.EnsureCapacity(nextTotalSlots);

                mem = _allocator.AllocateMemory(ExtentSizeBytes);
                actualBytes = mem.Length;
                _metadataBudget.ReconcileLive(predBytes, actualBytes);
                reconciled = true;
                new Span<byte>(mem.Pointer, ExtentSizeBytes).Clear();

                var slotsPtr = (RemoteBlobSlot*)mem.Pointer;
                for (int i = 0; i < SlotsPerExtent; i++)
                {
                    slotsPtr[i].Generation = 1;
                    slotsPtr[i].State = RemoteBlobSlotState.Free;
                }

                _extents.Add(mem);
                addedExtent = true;
                OnBeforeExtentAccountingAddForTests?.Invoke();
                _extentAllocatedBytes.Add(actualBytes);

                // Commit native ownership before pushing new slot ids to _freeSlots.
                long nextNativeMetadataBytes = checked(_nativeMetadataBytes + actualBytes);
                mem = default;
                addedExtent = false;
                _nativeMetadataBytes = nextNativeMetadataBytes;
                for (int i = SlotsPerExtent - 1; i >= 0; i--)
                {
                    _freeSlots.Push((uint)(_totalSlots + i));
                }
                _totalSlots = nextTotalSlots;
                return ExtentGrowOutcome.Grown;
            }
            catch
            {
                if (addedExtent)
                {
                    _extents.RemoveAt(_extents.Count - 1);
                }
                if (!mem.IsNull)
                {
                    _allocator.Free(ref mem);
                }
                _metadataBudget.ReleaseLive(reconciled ? actualBytes : predBytes);
                throw;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private ref RemoteBlobSlot GetSlotRef_Locked(uint slotId)
        {
            if (slotId >= (uint)_totalSlots)
            {
                throw new ArgumentOutOfRangeException(nameof(slotId), slotId, $"Remote slot id out of range (total={_totalSlots}).");
            }
            int ext = (int)(slotId / SlotsPerExtent);
            int idx = (int)(slotId % SlotsPerExtent);
            return ref ((RemoteBlobSlot*)_extents[ext].Pointer)[idx];
        }

        public void Dispose()
        {
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                for (int i = 0; i < _extents.Count; i++)
                {
                    var mem = _extents[i];
                    if (!mem.IsNull)
                    {
                        _allocator.Free(ref mem);
                    }
                    _metadataBudget.ReleaseLive(_extentAllocatedBytes[i]);
                }
                _extents.Clear();
                _extentAllocatedBytes.Clear();
                _freeSlots.Clear();
                _nativeMetadataBytes = 0;
                _totalSlots = 0;
                _allocatedBytes = 0;
                _inFlightUploadBytes = 0;
                _deletingBytes = 0;
                _retiredPendingUnpinBytes = 0;
                _liveBytes = 0;
                Volatile.Write(ref _activeBlobCount, 0);
            }
        }
    }
}
