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
using System.Numerics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    internal enum SpillTileReservationOutcome : byte
    {
        Reserved = 0,
        Declined = 1,
        Impossible = 2
    }

    /// <summary>
    /// 16-byte unmanaged per-tile metadata matching the plan layout:
    /// state, kind, placement class, flags, live record frame bytes, pin count, live record count, and monotonic reuse generation.
    /// </summary>
    [StructLayout(LayoutKind.Sequential, Size = 16)]
    internal struct SpillTileMetadata
    {
        public SpillTileState State;
        public SpillTileKind Kind;
        public SpillPlacementClass PlacementClass;
        public byte Flags;
        public int LiveBytes;
        public ushort PinCount;
        public ushort LiveRecordCount;
        public uint Generation;
    }

    /// <summary>
    /// Native physical tile allocator and accounting engine for 256 KiB tiles grown in 64 MiB (256-tile) extents.
    /// Enforces Invariants #3 (pin/generation safety across reuse and truncation), #8 (metadata budget),
    /// and #9 (physical tile counters and sound eventual-capacity admission without infinite requeue).
    /// </summary>
    internal sealed unsafe class SpillTileAllocator : IDisposable
    {
        public const int TileMetadataSizeBytes = 16;

        /// <summary>
        /// Maximum live record frame bytes (sum of payload + 32 B record header) a single Packed tile can hold.
        /// </summary>
        public const int MaxPackedTileUsableBytes = SpillLayout.TileSizeBytes - SpillLayout.TileHeaderSize; // 262,136 B

        private const int HalfPackedTileUsableBytes = MaxPackedTileUsableBytes / 2; // 131,068 B
        private const int PlacementClasses = 3;
        private const byte FlagCollectorPinned = 1;
        private const byte PinWordStateTruncated = 5;
        private const byte PinWordStateDisposed = 6;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static long PackPinWord(uint generation, ushort pinCount, byte state)
            => (long)((ulong)generation | ((ulong)pinCount << 32) | ((ulong)state << 48));

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint UnpackGeneration(long word) => (uint)(ulong)word;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static ushort UnpackPinCount(long word) => (ushort)(((ulong)word >> 32) & 0xFFFFUL);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static byte UnpackState(long word) => (byte)(((ulong)word >> 48) & 0xFFUL);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static uint NextGeneration(uint generation)
        {
            uint next = unchecked(generation + 1);
            return next == 0 ? 1u : next;
        }

        private readonly IMemoryAllocator _allocator;
        private readonly SpillMetadataBudget _metadataBudget;
        private readonly object _lock = new object();

        // Extents of up to 256 SpillTileMetadata structs (256 * 16 = 4096 B per extent) + 256-bit free bitmap (4 ulongs).
        // Per-extent managed atomic pin/state/generation words enable 100% lock-free, UAF-safe TryPin/Unpin across
        // concurrent reads, collection, trailing-extent truncation, and disposal.
        private readonly List<FlowtideMemory> _extentMetadata = new List<FlowtideMemory>();
        private readonly List<int> _extentAllocatedBytes = new List<int>();
        private readonly List<int> _extentTileCounts = new List<int>();
        private readonly List<int> _extentFreeCounts = new List<int>();
        private readonly List<int> _extentLivePackedTiles = new List<int>();
        private readonly List<long> _extentLivePackedBytes = new List<long>();
        private readonly List<ulong[]> _extentFreeBitmaps = new List<ulong[]>();
        private readonly List<long[]> _extentPinWords = new List<long[]>();
        private long[]?[] _extentPinSnapshot = Array.Empty<long[]?>();

        private long _totalTiles;
        private long _freeTiles;
        private long _reservedTiles;
        private long _inUseTiles;
        private long _pinnedPendingReturnTiles;
        private int _activeEmergencyCollectorTiles;
        private long _livePackedTiles;
        private readonly long[] _livePackedTilesByClass = new long[PlacementClasses];
        private long _livePackedBytes;
        private long _indivisibleLargePackedTiles;
        private uint _generationFloor = 1;
        private int _nextAllocExtent;
        private int _collectCursorExtent;
        private long _emergencyCollectCursorTile;
        private readonly long[] _emergencyCollectCursorByClass = new long[PlacementClasses];
        private bool _disposed;

        public SpillTileAllocator(
            IMemoryAllocator allocator,
            SpillMetadataBudget metadataBudget,
            long maxDiskBytes = -1,
            int emergencyReserveTiles = SpillLayout.DefaultEmergencyReserveTiles)
        {
            Debug.Assert(sizeof(SpillTileMetadata) == TileMetadataSizeBytes);
            if (maxDiskBytes == 0 || maxDiskBytes < -1)
            {
                throw new ArgumentOutOfRangeException(nameof(maxDiskBytes), maxDiskBytes, "MaxDiskBytes must be -1 (unbounded) or positive.");
            }
            if (emergencyReserveTiles < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(emergencyReserveTiles));
            }
            _allocator = allocator;
            _metadataBudget = metadataBudget;
            MaxDiskBytes = maxDiskBytes;
            MaxDiskTiles = maxDiskBytes > 0 ? maxDiskBytes / SpillLayout.TileSizeBytes : -1;
            EmergencyReserveTiles = emergencyReserveTiles;
        }

        public long MaxDiskBytes { get; }
        public long MaxDiskTiles { get; }
        public int EmergencyReserveTiles { get; }

        public long TotalTiles { get { lock (_lock) return _totalTiles; } }
        public long FreeTiles { get { lock (_lock) return _freeTiles; } }
        public long ReservedTiles { get { lock (_lock) return _reservedTiles; } }
        public long InUseTiles { get { lock (_lock) return _inUseTiles; } }
        public long PinnedPendingReturnTiles { get { lock (_lock) return _pinnedPendingReturnTiles; } }
        internal int ActiveEmergencyCollectorTiles { get { lock (_lock) return _activeEmergencyCollectorTiles; } }
        public long LivePackedTiles { get { lock (_lock) return _livePackedTiles; } }
        internal long GetLivePackedTilesForClass(SpillPlacementClass placementClass)
        {
            int c = (int)placementClass;
            if ((uint)c >= PlacementClasses)
            {
                return 0;
            }
            lock (_lock)
            {
                return _livePackedTilesByClass[c];
            }
        }
        public long LivePackedBytes { get { lock (_lock) return _livePackedBytes; } }

        public long NativeMetadataBytes
        {
            get
            {
                lock (_lock)
                {
                    long total = 0;
                    for (int i = 0; i < _extentAllocatedBytes.Count; i++)
                    {
                        total += _extentAllocatedBytes[i];
                    }
                    return total;
                }
            }
        }

        /// <summary>
        /// Non-waiting physical tile reservation (Invariant #1 and #9).
        /// Computes exact eventual physical capacity (including emergency-reserve deficit and sound bin-packing gain)
        /// and returns Reserved, Declined (temporary — collection or unpins can free space), or Impossible (permanent saturation).
        /// </summary>
        public SpillTileReservationOutcome TryReserveTiles(
            int count,
            bool useEmergencyReserve = false,
            long unusedReservedReturnHint = 0,
            long collectorReclaimableGainHint = -1)
        {
            if (count <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(count));
            }

            lock (_lock)
            {
                if (_disposed)
                {
                    throw new ObjectDisposedException(nameof(SpillTileAllocator));
                }

                long reserveFloor = useEmergencyReserve ? 0 : EmergencyReserveTiles;

                // Fast path: already enough free tiles in allocated extents above the reserve floor.
                if (_freeTiles - reserveFloor >= count)
                {
                    _freeTiles -= count;
                    _reservedTiles += count;
                    return SpillTileReservationOutcome.Reserved;
                }

                // Try growing extents if unbounded or within MaxDiskTiles.
                long maxGrowableTiles = MaxDiskTiles < 0
                    ? long.MaxValue
                    : Math.Max(0, MaxDiskTiles - _totalTiles);
                long shortage = (long)count - (_freeTiles - reserveFloor);
                SpillCapacityException? metadataCapacityFailure = null;
                bool growthTemporarilyDeclined = false;

                if (shortage > 0 && shortage <= maxGrowableTiles)
                {
                    long extentsNeededLong = (shortage + SpillLayout.TilesPerExtent - 1) / SpillLayout.TilesPerExtent;
                    if (MaxDiskTiles > 0)
                    {
                        long remainingCap = MaxDiskTiles - _totalTiles;
                        long maxExtentsLong = (remainingCap + SpillLayout.TilesPerExtent - 1) / SpillLayout.TilesPerExtent;
                        extentsNeededLong = Math.Min(extentsNeededLong, maxExtentsLong);
                    }

                    if (extentsNeededLong <= int.MaxValue)
                    {
                        try
                        {
                            if (TryGrowExtents_Locked((int)extentsNeededLong))
                            {
                                if (_freeTiles - reserveFloor >= count)
                                {
                                    _freeTiles -= count;
                                    _reservedTiles += count;
                                    return SpillTileReservationOutcome.Reserved;
                                }
                            }
                            else
                            {
                                growthTemporarilyDeclined = true;
                            }
                        }
                        catch (SpillCapacityException ex)
                        {
                            // Metadata ceiling prevented adding new extents; still check if existing packed tiles can be reclaimed.
                            metadataCapacityFailure = ex;
                        }
                    }
                }

                if (growthTemporarilyDeclined)
                {
                    return SpillTileReservationOutcome.Declined;
                }

                // Apply exact eventual-capacity formula (subtracting reserveFloor ONCE from combined eventual physical tiles).
                long remainingUnallocated = metadataCapacityFailure != null
                    ? 0
                    : (MaxDiskTiles > 0 ? Math.Max(0, MaxDiskTiles - _totalTiles) : 0);
                long definitePendingReturns = _pinnedPendingReturnTiles + _activeEmergencyCollectorTiles + Math.Max(0, unusedReservedReturnHint);
                long baseEventual = _freeTiles + remainingUnallocated + definitePendingReturns - reserveFloor;
                long neededGain = count - baseEventual;

                bool canSatisfy;
                if (neededGain <= 0)
                {
                    canSatisfy = true;
                }
                else if (collectorReclaimableGainHint >= 0)
                {
                    canSatisfy = collectorReclaimableGainHint >= neededGain;
                }
                else
                {
                    // Mathematically proven O(1) upper bound on reclaimable gain under any record layout:
                    // (a) live packed bytes require at least ceil(livePackedBytes / MaxPackedTileUsableBytes) destination tiles, and
                    // (b) proven single-record > HalfCap tiles can never share a destination tile with each other.
                    // Return Impossible only when even this upper bound < neededGain; otherwise return Declined so the caller
                    // invokes collection and passes a synchronized collectorReclaimableGainHint (F57/F59/F63/F66).
                    long minByByteSum = _livePackedBytes > 0
                        ? (_livePackedBytes + MaxPackedTileUsableBytes - 1) / MaxPackedTileUsableBytes
                        : 0;
                    long minPossibleTiles = Math.Max(minByByteSum, _indivisibleLargePackedTiles);
                    long maxPossibleGain = Math.Max(0, _livePackedTiles - minPossibleTiles);
                    canSatisfy = maxPossibleGain >= neededGain;
                }

                if (canSatisfy)
                {
                    return SpillTileReservationOutcome.Declined;
                }

                if (metadataCapacityFailure != null)
                {
                    throw metadataCapacityFailure;
                }
                return SpillTileReservationOutcome.Impossible;
            }
        }

        public void ReleaseReservedTiles(int count)
        {
            if (count <= 0)
            {
                return;
            }
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                if (count > _reservedTiles)
                {
                    throw new InvalidOperationException($"Released {count} reserved tiles with only {_reservedTiles} reserved.");
                }
                _reservedTiles -= count;
                _freeTiles += count;
            }
        }

        /// <summary>
        /// Materializes specific physical tile indices, preferring contiguous free runs via per-extent bitmaps.
        /// When <paramref name="requireContiguous"/> is true, returns false without consuming tiles if no contiguous
        /// run of length <paramref name="count"/> exists so the caller can fall back cleanly.
        /// </summary>
        public bool TryAllocateTiles(
            int count,
            bool fromReservation,
            Span<uint> tileIndicesOut,
            bool requireContiguous = false,
            bool useEmergencyReserve = false)
        {
            return TryAllocateTiles(count, fromReservation, tileIndicesOut, Span<uint>.Empty, requireContiguous, useEmergencyReserve);
        }

        /// <summary>
        /// Materializes specific physical tile indices and their current generations so subsequent
        /// <see cref="PublishTile"/> / <see cref="AbortReservedTile"/> / <see cref="ReleaseExclusiveTile"/> calls
        /// can guard against delayed completions on reused tiles.
        /// </summary>
        public bool TryAllocateTiles(
            int count,
            bool fromReservation,
            Span<uint> tileIndicesOut,
            Span<uint> tileGenerationsOut,
            bool requireContiguous = false,
            bool useEmergencyReserve = false)
        {
            if (count <= 0 || tileIndicesOut.Length < count)
            {
                throw new ArgumentOutOfRangeException(nameof(count));
            }
            if (!tileGenerationsOut.IsEmpty && tileGenerationsOut.Length < count)
            {
                throw new ArgumentOutOfRangeException(nameof(tileGenerationsOut));
            }

            lock (_lock)
            {
                if (_disposed)
                {
                    return false;
                }
                if (fromReservation)
                {
                    if (_reservedTiles < count)
                    {
                        return false;
                    }
                }
                else
                {
                    long floor = useEmergencyReserve ? 0 : EmergencyReserveTiles;
                    if (_freeTiles - floor < count)
                    {
                        return false;
                    }
                }

                if (!TryAllocateTiles_Locked(count, tileIndicesOut, tileGenerationsOut, requireContiguous))
                {
                    return false;
                }

                if (fromReservation)
                {
                    _reservedTiles -= count;
                }
                else
                {
                    _freeTiles -= count;
                }
                _inUseTiles += count;
                return true;
            }
        }

        private bool TryAllocateTiles_Locked(
            int count,
            Span<uint> tileIndicesOut,
            Span<uint> tileGenerationsOut,
            bool requireContiguous)
        {
            // First pass: search for a single contiguous free run of length >= count using extent bitmaps.
            int found = TryFindContiguousFreeRun_Locked(count, tileIndicesOut);
            if (found < count)
            {
                if (requireContiguous)
                {
                    return false;
                }
                found = GatherFreeTilesViaBitmaps_Locked(count, tileIndicesOut);
            }

            if (found < count)
            {
                return false;
            }

            for (int i = 0; i < count; i++)
            {
                uint tid = tileIndicesOut[i];
                int ext = (int)(tid / SpillLayout.TilesPerExtent);
                int slot = (int)(tid % SpillLayout.TilesPerExtent);
                ref var meta = ref ((SpillTileMetadata*)_extentMetadata[ext].Pointer)[slot];
                if (meta.State != SpillTileState.Free)
                {
                    throw new InvalidOperationException($"Bitmap selected non-free tile {tid} (state={meta.State}).");
                }
                meta.State = SpillTileState.Reserved;
                meta.Kind = SpillTileKind.Empty;
                meta.Flags = 0;
                meta.LiveBytes = 0;
                meta.PinCount = 0;
                meta.LiveRecordCount = 0;
                Volatile.Write(ref _extentPinWords[ext][slot], PackPinWord(meta.Generation, 0, (byte)SpillTileState.Reserved));
                ClearFreeBit_Locked(ext, slot);
                _extentFreeCounts[ext]--;
                if (!tileGenerationsOut.IsEmpty)
                {
                    tileGenerationsOut[i] = meta.Generation;
                }
            }
            return true;
        }

        /// <summary>
        /// Atomically reserves and allocates emergency destination tiles for the packed-tile collector and records
        /// them in <see cref="ActiveEmergencyCollectorTiles"/> under a single <c>_lock</c> acquisition so concurrent
        /// admission can never observe a depressed free count with a stale zero collector hint (F48).
        /// Callers must pair every successful call with <see cref="EndCollectorBatchReservation"/> after releasing
        /// emptied victims (or aborting on failure).
        /// </summary>
        internal bool TryReserveAndAllocateCollectorTiles(
            int count,
            Span<uint> tileIndicesOut,
            Span<uint> tileGenerationsOut)
        {
            if (count <= 0 || tileIndicesOut.Length < count || tileGenerationsOut.Length < count)
            {
                throw new ArgumentOutOfRangeException(nameof(count));
            }

            lock (_lock)
            {
                if (_disposed)
                {
                    return false;
                }

                if (_freeTiles < count)
                {
                    long maxGrowableTiles = MaxDiskTiles < 0
                        ? long.MaxValue
                        : Math.Max(0, MaxDiskTiles - _totalTiles);
                    long shortage = (long)count - _freeTiles;
                    if (shortage > maxGrowableTiles)
                    {
                        return false;
                    }
                    long extentsNeededLong = (shortage + SpillLayout.TilesPerExtent - 1) / SpillLayout.TilesPerExtent;
                    if (MaxDiskTiles > 0)
                    {
                        long remainingCap = MaxDiskTiles - _totalTiles;
                        long maxExtentsLong = (remainingCap + SpillLayout.TilesPerExtent - 1) / SpillLayout.TilesPerExtent;
                        extentsNeededLong = Math.Min(extentsNeededLong, maxExtentsLong);
                    }
                    if (extentsNeededLong > int.MaxValue)
                    {
                        return false;
                    }
                    try
                    {
                        if (!TryGrowExtents_Locked((int)extentsNeededLong) || _freeTiles < count)
                        {
                            return false;
                        }
                    }
                    catch (SpillCapacityException)
                    {
                        return false;
                    }
                }

                if (!TryAllocateTiles_Locked(count, tileIndicesOut, tileGenerationsOut, requireContiguous: false))
                {
                    return false;
                }

                _freeTiles -= count;
                _inUseTiles += count;
                _activeEmergencyCollectorTiles += count;
                return true;
            }
        }

        internal void EndCollectorBatchReservation(int count)
        {
            if (count <= 0)
            {
                return;
            }
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                _activeEmergencyCollectorTiles = Math.Max(0, _activeEmergencyCollectorTiles - count);
            }
        }

        /// <summary>
        /// Publishes a written tile with the exact live record frame bytes credited by successful table moves.
        /// Pass <paramref name="liveRecordCount"/> = 1 when a packed tile holds a single indivisible record so the
        /// allocator can prove permanent saturation without a collector scan; pass &gt; 1 (or 0 when unknown) for
        /// multi-record tiles whose records can split across destination tiles.
        /// When <paramref name="expectedGeneration"/> is non-zero, stale or post-truncation completions are ignored.
        /// </summary>
        public uint PublishTile(
            uint tileIndex,
            SpillTileKind kind,
            SpillPlacementClass placementClass,
            int liveBytes,
            uint expectedGeneration = 0,
            int liveRecordCount = 0)
        {
            if (liveBytes < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(liveBytes));
            }
            if (liveRecordCount < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(liveRecordCount));
            }
            if (kind == SpillTileKind.Packed && liveBytes > MaxPackedTileUsableBytes)
            {
                throw new ArgumentOutOfRangeException(nameof(liveBytes), liveBytes, $"Packed tile live bytes cannot exceed {MaxPackedTileUsableBytes}.");
            }
            lock (_lock)
            {
                if (_disposed)
                {
                    if (expectedGeneration != 0)
                    {
                        return 0;
                    }
                    throw new ObjectDisposedException(nameof(SpillTileAllocator));
                }
                if (expectedGeneration != 0 && tileIndex >= _totalTiles)
                {
                    return 0;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (expectedGeneration != 0 && meta.Generation != expectedGeneration)
                {
                    return 0;
                }
                if (meta.State != SpillTileState.Reserved)
                {
                    throw new InvalidOperationException($"Cannot publish tile {tileIndex} in state {meta.State}; expected Reserved.");
                }
                meta.Kind = kind;
                meta.PlacementClass = placementClass;
                meta.LiveBytes = liveBytes;
                meta.LiveRecordCount = (ushort)Math.Min(liveRecordCount, ushort.MaxValue);

                if (liveBytes == 0)
                {
                    meta.LiveRecordCount = 0;
                    FreeTile_Locked(tileIndex, ref meta, pinWordAlreadyFreed: false);
                    return meta.Generation;
                }

                meta.State = SpillTileState.Live;
                int pubExt = (int)(tileIndex / SpillLayout.TilesPerExtent);
                int pubSlot = (int)(tileIndex % SpillLayout.TilesPerExtent);
                Volatile.Write(ref _extentPinWords[pubExt][pubSlot], PackPinWord(meta.Generation, 0, (byte)SpillTileState.Live));
                if (kind == SpillTileKind.Packed)
                {
                    _livePackedTiles++;
                    int pubClass = (int)placementClass;
                    if ((uint)pubClass < PlacementClasses)
                    {
                        _livePackedTilesByClass[pubClass]++;
                    }
                    _livePackedBytes += liveBytes;
                    _extentLivePackedTiles[pubExt]++;
                    _extentLivePackedBytes[pubExt] += liveBytes;
                    if (meta.LiveRecordCount == 1 && liveBytes > HalfPackedTileUsableBytes)
                    {
                        _indivisibleLargePackedTiles++;
                    }
                }
                return meta.Generation;
            }
        }

        /// <summary>
        /// Releases a previously allocated (Reserved) tile whose write failed or was skipped before publish.
        /// When <paramref name="expectedGeneration"/> is non-zero, ignores delayed aborts on reused or truncated tiles.
        /// </summary>
        public void AbortReservedTile(uint tileIndex, uint expectedGeneration = 0)
        {
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                if (expectedGeneration != 0 && tileIndex >= _totalTiles)
                {
                    return;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (expectedGeneration != 0 && meta.Generation != expectedGeneration)
                {
                    return;
                }
                if (meta.State != SpillTileState.Reserved)
                {
                    throw new InvalidOperationException($"Cannot abort tile {tileIndex} in state {meta.State}; expected Reserved.");
                }
                FreeTile_Locked(tileIndex, ref meta);
            }
        }

        /// <summary>
        /// Decrements live record frame bytes on a Live or Collecting tile when a record is freed, moved, or reset.
        /// Transitions to Free (bumping Generation) when LiveBytes == 0 and PinCount == 0,
        /// or to RetiredPendingUnpin when PinCount &gt; 0 (including an active collector pin).
        /// </summary>
        public void ReleaseLiveBytes(uint tileIndex, int bytes, int releasedRecordCount = 0)
        {
            if (bytes <= 0)
            {
                return;
            }
            if (releasedRecordCount < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(releasedRecordCount));
            }
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (meta.State != SpillTileState.Live && meta.State != SpillTileState.Collecting)
                {
                    return;
                }

                int oldLive = meta.LiveBytes;
                ushort oldRecs = meta.LiveRecordCount;
                int delta = Math.Min(oldLive, bytes);
                int newLive = oldLive - delta;
                ushort newRecs = oldRecs;
                if (newLive == 0)
                {
                    newRecs = 0;
                }
                else if (releasedRecordCount > 0 && oldRecs > 0 && oldRecs < ushort.MaxValue)
                {
                    // Sticky saturation at ushort.MaxValue; degrade over-reported release to unknown (0) rather than claiming single-record.
                    newRecs = releasedRecordCount >= oldRecs ? (ushort)0 : (ushort)(oldRecs - releasedRecordCount);
                }

                meta.LiveBytes = newLive;
                meta.LiveRecordCount = newRecs;

                if (meta.Kind == SpillTileKind.Packed && delta > 0)
                {
                    int relExt = (int)(tileIndex / SpillLayout.TilesPerExtent);
                    _livePackedBytes = Math.Max(0, _livePackedBytes - delta);
                    _extentLivePackedBytes[relExt] = Math.Max(0, _extentLivePackedBytes[relExt] - delta);
                    if (oldRecs == 1 && oldLive > HalfPackedTileUsableBytes)
                    {
                        _indivisibleLargePackedTiles = Math.Max(0, _indivisibleLargePackedTiles - 1);
                    }

                    if (newLive > 0)
                    {
                        if (newRecs == 1 && newLive > HalfPackedTileUsableBytes)
                        {
                            _indivisibleLargePackedTiles++;
                        }
                    }
                    else
                    {
                        _livePackedTiles = Math.Max(0, _livePackedTiles - 1);
                        int relClass = (int)meta.PlacementClass;
                        if ((uint)relClass < PlacementClasses)
                        {
                            _livePackedTilesByClass[relClass] = Math.Max(0, _livePackedTilesByClass[relClass] - 1);
                        }
                        _extentLivePackedTiles[relExt] = Math.Max(0, _extentLivePackedTiles[relExt] - 1);
                    }
                }

                if (newLive == 0)
                {
                    RetireOrFreeTile_Locked(tileIndex, ref meta);
                }
            }
        }

        /// <summary>
        /// Frees a whole exclusive tile (Run or Scatter part) when its owning record is released.
        /// When <paramref name="expectedGeneration"/> is non-zero, ignores stale releases on reused or truncated tiles.
        /// </summary>
        public void ReleaseExclusiveTile(uint tileIndex, uint expectedGeneration = 0)
        {
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                if (expectedGeneration != 0 && tileIndex >= _totalTiles)
                {
                    return;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (expectedGeneration != 0 && meta.Generation != expectedGeneration)
                {
                    return;
                }
                if (meta.State == SpillTileState.Free || meta.State == SpillTileState.RetiredPendingUnpin)
                {
                    return;
                }
                if (meta.Kind == SpillTileKind.Packed)
                {
                    throw new InvalidOperationException($"Tile {tileIndex} is Packed; use ReleaseLiveBytes instead of ReleaseExclusiveTile.");
                }
                meta.LiveBytes = 0;
                meta.LiveRecordCount = 0;
                RetireOrFreeTile_Locked(tileIndex, ref meta);
            }
        }

        /// <summary>
        /// Marks a Live packed tile as Collecting and acquires a collector pin so concurrent live-byte releases
        /// cannot free and reuse the tile while the collector is reading it. Reader pins do not block collection.
        /// Callers must pair a successful call with <see cref="EndCollect"/>.
        /// </summary>
        public bool TryBeginCollect(uint tileIndex, out uint generation)
        {
            lock (_lock)
            {
                if (_disposed || tileIndex >= _totalTiles)
                {
                    generation = 0;
                    return false;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (meta.State != SpillTileState.Live || meta.Kind != SpillTileKind.Packed)
                {
                    generation = 0;
                    return false;
                }
                int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
                int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
                var words = _extentPinWords[ext];
                while (true)
                {
                    long current = Volatile.Read(ref words[slot]);
                    ushort pins = UnpackPinCount(current);
                    if (pins == ushort.MaxValue)
                    {
                        throw new OverflowException($"Tile {tileIndex} exceeded maximum concurrent pin count.");
                    }
                    uint gen = UnpackGeneration(current);
                    long updated = PackPinWord(gen, (ushort)(pins + 1), (byte)SpillTileState.Collecting);
                    if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                    {
                        meta.State = SpillTileState.Collecting;
                        meta.Flags |= FlagCollectorPinned;
                        generation = gen;
                        return true;
                    }
                }
            }
        }

        /// <summary>
        /// Ends a collection attempt on a tile and releases the collector pin acquired by <see cref="TryBeginCollect"/>.
        /// Idempotent and generation-checked so delayed completions after reuse or truncation are safely ignored.
        /// </summary>
        public void EndCollect(uint tileIndex, uint expectedGeneration)
        {
            EndCollectAndCheckEmptied(tileIndex, expectedGeneration);
        }

        internal bool EndCollectAndCheckEmptied(uint tileIndex, uint expectedGeneration)
        {
            lock (_lock)
            {
                if (_disposed || tileIndex >= _totalTiles)
                {
                    return false;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (meta.Generation != expectedGeneration || (meta.Flags & FlagCollectorPinned) == 0)
                {
                    return false;
                }
                meta.Flags &= unchecked((byte)~FlagCollectorPinned);
                int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
                int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
                var words = _extentPinWords[ext];
                while (true)
                {
                    long current = Volatile.Read(ref words[slot]);
                    uint gen = UnpackGeneration(current);
                    ushort pins = UnpackPinCount(current);
                    byte state = UnpackState(current);
                    if (pins == 0)
                    {
                        throw new InvalidOperationException($"Tile {tileIndex} collector pin underflow.");
                    }
                    ushort nextPins = (ushort)(pins - 1);

                    if (state == (byte)SpillTileState.RetiredPendingUnpin)
                    {
                        if (nextPins == 0)
                        {
                            long freedWord = PackPinWord(NextGeneration(gen), 0, (byte)SpillTileState.Free);
                            if (Interlocked.CompareExchange(ref words[slot], freedWord, current) == current)
                            {
                                _pinnedPendingReturnTiles = Math.Max(0, _pinnedPendingReturnTiles - 1);
                                FreeTile_Locked(tileIndex, ref meta, pinWordAlreadyFreed: true);
                                return true;
                            }
                        }
                        else
                        {
                            long updated = PackPinWord(gen, nextPins, (byte)SpillTileState.RetiredPendingUnpin);
                            if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                            {
                                return true;
                            }
                        }
                    }
                    else if (state == (byte)SpillTileState.Collecting)
                    {
                        if (meta.LiveBytes > 0)
                        {
                            long updated = PackPinWord(gen, nextPins, (byte)SpillTileState.Live);
                            if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                            {
                                meta.State = SpillTileState.Live;
                                return false;
                            }
                        }
                        else if (nextPins == 0)
                        {
                            long freedWord = PackPinWord(NextGeneration(gen), 0, (byte)SpillTileState.Free);
                            if (Interlocked.CompareExchange(ref words[slot], freedWord, current) == current)
                            {
                                FreeTile_Locked(tileIndex, ref meta, pinWordAlreadyFreed: true);
                                return true;
                            }
                        }
                        else
                        {
                            long updated = PackPinWord(gen, nextPins, (byte)SpillTileState.RetiredPendingUnpin);
                            if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                            {
                                meta.State = SpillTileState.RetiredPendingUnpin;
                                _pinnedPendingReturnTiles++;
                                return true;
                            }
                        }
                    }
                    else
                    {
                        return false;
                    }
                }
            }
        }

        /// <summary>
        /// Takes a short read pin on a Live or Collecting tile if its generation matches (Invariant #3).
        /// Lock-free atomic CAS path; returns <c>false</c> if the tile has been retired, truncated, or reused.
        /// </summary>
        public bool TryPinTile(uint tileIndex, uint expectedGeneration)
        {
            var snapshot = Volatile.Read(ref _extentPinSnapshot);
            int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
            if ((uint)ext >= (uint)snapshot.Length)
            {
                return false;
            }
            var words = snapshot[ext];
            if (words == null)
            {
                return false;
            }
            int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
            if ((uint)slot >= (uint)words.Length)
            {
                return false;
            }

            while (true)
            {
                long current = Volatile.Read(ref words[slot]);
                if (UnpackGeneration(current) != expectedGeneration)
                {
                    return false;
                }
                byte state = UnpackState(current);
                if (state != (byte)SpillTileState.Live && state != (byte)SpillTileState.Collecting)
                {
                    return false;
                }
                ushort pins = UnpackPinCount(current);
                if (pins == ushort.MaxValue)
                {
                    throw new OverflowException($"Tile {tileIndex} exceeded maximum concurrent pin count.");
                }
                long updated = PackPinWord(expectedGeneration, (ushort)(pins + 1), state);
                if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                {
                    return true;
                }
            }
        }

        /// <summary>
        /// Takes a lock-free read pin on a Live or Collecting tile and returns its current generation.
        /// Intended to be called while holding the tree's table lock after reading the tile index from the table.
        /// </summary>
        public bool TryPinLiveTile(uint tileIndex, out uint generation)
        {
            var snapshot = Volatile.Read(ref _extentPinSnapshot);
            int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
            if ((uint)ext >= (uint)snapshot.Length)
            {
                generation = 0;
                return false;
            }
            var words = snapshot[ext];
            if (words == null)
            {
                generation = 0;
                return false;
            }
            int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
            if ((uint)slot >= (uint)words.Length)
            {
                generation = 0;
                return false;
            }

            while (true)
            {
                long current = Volatile.Read(ref words[slot]);
                byte state = UnpackState(current);
                if (state != (byte)SpillTileState.Live && state != (byte)SpillTileState.Collecting)
                {
                    generation = 0;
                    return false;
                }
                ushort pins = UnpackPinCount(current);
                if (pins == ushort.MaxValue)
                {
                    throw new OverflowException($"Tile {tileIndex} exceeded maximum concurrent pin count.");
                }
                uint gen = UnpackGeneration(current);
                long updated = PackPinWord(gen, (ushort)(pins + 1), state);
                if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                {
                    generation = gen;
                    return true;
                }
            }
        }

        /// <summary>
        /// Releases a read pin validated by (tileIndex, expectedGeneration) (Invariant #3).
        /// Lock-free on the common path; acquires <c>_lock</c> only when dropping the final pin on a
        /// <see cref="SpillTileState.RetiredPendingUnpin"/> tile to bump Generation and return it to Free.
        /// </summary>
        public void UnpinTile(uint tileIndex, uint expectedGeneration)
        {
            var snapshot = Volatile.Read(ref _extentPinSnapshot);
            int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
            if ((uint)ext >= (uint)snapshot.Length)
            {
                return;
            }
            var words = snapshot[ext];
            if (words == null)
            {
                return;
            }
            int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
            if ((uint)slot >= (uint)words.Length)
            {
                return;
            }

            while (true)
            {
                long current = Volatile.Read(ref words[slot]);
                byte state = UnpackState(current);
                if (state == PinWordStateDisposed || state == PinWordStateTruncated)
                {
                    return;
                }
                uint gen = UnpackGeneration(current);
                if (gen != expectedGeneration)
                {
                    throw new InvalidOperationException(
                        $"Tile {tileIndex} unpin generation mismatch: expected {expectedGeneration}, actual {gen}.");
                }
                ushort pins = UnpackPinCount(current);
                if (pins == 0)
                {
                    throw new InvalidOperationException($"Tile {tileIndex} unpin underflow (PinCount=0).");
                }
                if (pins > 1 || state != (byte)SpillTileState.RetiredPendingUnpin)
                {
                    long updated = PackPinWord(gen, (ushort)(pins - 1), state);
                    if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                    {
                        return;
                    }
                    continue;
                }
                // Rare slow path: dropping the final pin on a RetiredPendingUnpin tile.
                break;
            }

            lock (_lock)
            {
                if (_disposed || tileIndex >= _totalTiles)
                {
                    return;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                var lockedWords = _extentPinWords[ext];
                while (true)
                {
                    long current = Volatile.Read(ref lockedWords[slot]);
                    byte state = UnpackState(current);
                    if (state == PinWordStateDisposed || state == PinWordStateTruncated)
                    {
                        return;
                    }
                    uint gen = UnpackGeneration(current);
                    if (gen != expectedGeneration)
                    {
                        throw new InvalidOperationException(
                            $"Tile {tileIndex} unpin generation mismatch: expected {expectedGeneration}, actual {gen}.");
                    }
                    ushort pins = UnpackPinCount(current);
                    if (pins == 0)
                    {
                        throw new InvalidOperationException($"Tile {tileIndex} unpin underflow (PinCount=0).");
                    }
                    ushort nextPins = (ushort)(pins - 1);
                    if (nextPins == 0 && state == (byte)SpillTileState.RetiredPendingUnpin)
                    {
                        long freedWord = PackPinWord(NextGeneration(gen), 0, (byte)SpillTileState.Free);
                        if (Interlocked.CompareExchange(ref lockedWords[slot], freedWord, current) == current)
                        {
                            _pinnedPendingReturnTiles = Math.Max(0, _pinnedPendingReturnTiles - 1);
                            FreeTile_Locked(tileIndex, ref meta, pinWordAlreadyFreed: true);
                            return;
                        }
                    }
                    else
                    {
                        long updated = PackPinWord(gen, nextPins, state);
                        if (Interlocked.CompareExchange(ref lockedWords[slot], updated, current) == current)
                        {
                            return;
                        }
                    }
                }
            }
        }

        public SpillTileMetadata GetMetadataSnapshot(uint tileIndex)
        {
            lock (_lock)
            {
                var snap = GetTileRef_Locked(tileIndex);
                int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
                int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
                snap.PinCount = UnpackPinCount(Volatile.Read(ref _extentPinWords[ext][slot]));
                return snap;
            }
        }

        /// <summary>
        /// Collects up to <paramref name="maxCandidates"/> Live Packed tiles whose live bytes are at or below
        /// <paramref name="maxLiveBytesInclusive"/>, ordered sparsest-first, and atomically transitions them to
        /// <see cref="SpillTileState.Collecting"/> (holding a collector pin on each).
        /// Callers must pair every returned tile with <see cref="EndCollect"/>.
        /// </summary>
        public int TryBeginCollectFragmentedPackedTiles(
            int maxLiveBytesInclusive,
            int maxCandidates,
            List<(uint TileIndex, uint Generation, int LiveBytes, SpillPlacementClass PlacementClass)> selectedOut,
            int maxExtentsToScan = 0)
        {
            return TryBeginCollectFragmentedPackedTiles(
                maxLiveBytesInclusive,
                maxCandidates,
                selectedOut,
                out _,
                maxExtentsToScan,
                advanceCursorOnOverflow: false);
        }

        internal int TryBeginCollectFragmentedPackedTiles(
            int maxLiveBytesInclusive,
            int maxCandidates,
            List<(uint TileIndex, uint Generation, int LiveBytes, SpillPlacementClass PlacementClass)> selectedOut,
            out bool hadMoreCandidates,
            int maxExtentsToScan = 0,
            bool advanceCursorOnOverflow = false,
            int filterPlacementClass = -1)
        {
            hadMoreCandidates = false;
            if (maxCandidates <= 0)
            {
                return 0;
            }
            if (filterPlacementClass >= 0 && (uint)filterPlacementClass >= PlacementClasses)
            {
                return 0;
            }
            selectedOut.Clear();
            lock (_lock)
            {
                int extentCount = _extentMetadata.Count;
                if (_disposed || _livePackedTiles == 0 || extentCount == 0 || _totalTiles == 0)
                {
                    return 0;
                }
                if (filterPlacementClass >= 0 && _livePackedTilesByClass[filterPlacementClass] == 0)
                {
                    return 0;
                }

                bool bounded = maxExtentsToScan > 0 && maxExtentsToScan < extentCount;
                int startExtent = bounded ? (_collectCursorExtent % extentCount) : 0;
                long rawCursor = filterPlacementClass >= 0
                    ? _emergencyCollectCursorByClass[filterPlacementClass]
                    : _emergencyCollectCursorTile;
                long cursorTile = (!bounded && advanceCursorOnOverflow && _totalTiles > 0)
                    ? (rawCursor % _totalTiles)
                    : 0;
                int nonEmptyScanned = 0;
                int stepsVisited = 0;

                // Prioritize divisible tiles (can combine with each other) ahead of single-record > HalfCap indivisible tiles.
                // Track indivisible > HalfCap candidates per SpillPlacementClass so pairing always matches classes (F27).
                List<(uint TileIndex, uint Generation, int LiveBytes, SpillPlacementClass PlacementClass)>?[]? indivisibleByClass = null;
                int totalDivisibleSeen = 0;
                int skippedBeforeCursor = 0;
                uint lastPickedDivisibleTid = 0;

                void ConsiderTile(uint tid, ref SpillTileMetadata meta, int live, bool beforeCursor)
                {
                    if (filterPlacementClass >= 0 && (int)meta.PlacementClass != filterPlacementClass)
                    {
                        return;
                    }
                    bool isIndivisibleLarge = meta.LiveRecordCount == 1 && live > HalfPackedTileUsableBytes;
                    if (isIndivisibleLarge)
                    {
                        int cls = (int)meta.PlacementClass;
                        if ((uint)cls >= PlacementClasses)
                        {
                            return;
                        }
                        indivisibleByClass ??= new List<(uint, uint, int, SpillPlacementClass)>?[PlacementClasses];
                        var list = indivisibleByClass[cls];
                        if (list == null)
                        {
                            list = new List<(uint, uint, int, SpillPlacementClass)>(Math.Min(maxCandidates, 8));
                            indivisibleByClass[cls] = list;
                        }
                        if (list.Count < maxCandidates)
                        {
                            list.Add((tid, meta.Generation, live, meta.PlacementClass));
                        }
                        else
                        {
                            int fullestIdx = 0;
                            int fullestLive = list[0].LiveBytes;
                            for (int i = 1; i < list.Count; i++)
                            {
                                if (list[i].LiveBytes > fullestLive)
                                {
                                    fullestLive = list[i].LiveBytes;
                                    fullestIdx = i;
                                }
                            }
                            if (live < fullestLive)
                            {
                                list[fullestIdx] = (tid, meta.Generation, live, meta.PlacementClass);
                            }
                        }
                        return;
                    }

                    totalDivisibleSeen++;
                    if (beforeCursor)
                    {
                        skippedBeforeCursor++;
                        return;
                    }

                    if (selectedOut.Count < maxCandidates)
                    {
                        selectedOut.Add((tid, meta.Generation, live, meta.PlacementClass));
                        lastPickedDivisibleTid = tid;
                    }
                    else if (!advanceCursorOnOverflow)
                    {
                        int fullestIdx = 0;
                        int fullestLive = selectedOut[0].LiveBytes;
                        for (int i = 1; i < selectedOut.Count; i++)
                        {
                            if (selectedOut[i].LiveBytes > fullestLive)
                            {
                                fullestLive = selectedOut[i].LiveBytes;
                                fullestIdx = i;
                            }
                        }
                        if (live < fullestLive)
                        {
                            selectedOut[fullestIdx] = (tid, meta.Generation, live, meta.PlacementClass);
                        }
                    }
                }

                // Scan extents (bounded rolling cursor for background collection; full scan or rolling tile cursor for emergency passes).
                for (int step = 0; step < extentCount; step++)
                {
                    int e = bounded ? (startExtent + step) % extentCount : step;
                    stepsVisited = step + 1;

                    if (_extentLivePackedTiles[e] == 0)
                    {
                        continue;
                    }
                    int extTiles = _extentTileCounts[e];
                    if (_extentFreeCounts[e] == extTiles)
                    {
                        continue;
                    }

                    var ptr = (SpillTileMetadata*)_extentMetadata[e].Pointer;
                    uint baseIdx = (uint)(e * SpillLayout.TilesPerExtent);
                    for (int s = 0; s < extTiles; s++)
                    {
                        ref var meta = ref ptr[s];
                        if (meta.State != SpillTileState.Live || meta.Kind != SpillTileKind.Packed)
                        {
                            continue;
                        }
                        if (filterPlacementClass >= 0 && (int)meta.PlacementClass != filterPlacementClass)
                        {
                            continue;
                        }
                        int live = meta.LiveBytes;
                        if (live <= 0 || live > maxLiveBytesInclusive)
                        {
                            continue;
                        }
                        uint tid = baseIdx + (uint)s;
                        ConsiderTile(tid, ref meta, live, beforeCursor: cursorTile > 0 && tid < (uint)cursorTile);
                    }

                    nonEmptyScanned++;
                    if (bounded && nonEmptyScanned >= maxExtentsToScan)
                    {
                        break;
                    }
                }

                // Wrap around into [0..cursorTile) whenever fewer than maxCandidates divisible tiles were found
                // at or after cursorTile and eligible divisible tiles were skipped before cursorTile (F27).
                if (selectedOut.Count < maxCandidates && skippedBeforeCursor > 0)
                {
                    for (int e = 0; e < extentCount && selectedOut.Count < maxCandidates; e++)
                    {
                        uint baseIdx = (uint)(e * SpillLayout.TilesPerExtent);
                        if (baseIdx >= (uint)cursorTile) break;
                        if (_extentLivePackedTiles[e] == 0) continue;
                        int extTiles = _extentTileCounts[e];
                        if (_extentFreeCounts[e] == extTiles) continue;
                        var ptr = (SpillTileMetadata*)_extentMetadata[e].Pointer;
                        for (int s = 0; s < extTiles && selectedOut.Count < maxCandidates; s++)
                        {
                            uint tid = baseIdx + (uint)s;
                            if (tid >= (uint)cursorTile) break;
                            ref var meta = ref ptr[s];
                            if (meta.State != SpillTileState.Live || meta.Kind != SpillTileKind.Packed) continue;
                            if (filterPlacementClass >= 0 && (int)meta.PlacementClass != filterPlacementClass) continue;
                            int live = meta.LiveBytes;
                            if (live <= 0 || live > maxLiveBytesInclusive) continue;
                            if (meta.LiveRecordCount == 1 && live > HalfPackedTileUsableBytes) continue;
                            selectedOut.Add((tid, meta.Generation, live, meta.PlacementClass));
                            lastPickedDivisibleTid = tid;
                        }
                    }
                }

                if (bounded)
                {
                    _collectCursorExtent = (startExtent + stepsVisited) % extentCount;
                }

                if (selectedOut.Count == 0)
                {
                    hadMoreCandidates = bounded && stepsVisited < extentCount;
                    return 0;
                }

                int preReplaceDivisibleCount = selectedOut.Count;
                int divisibleSelectedCount = preReplaceDivisibleCount;

                // On sparsest-first passes (advanceCursorOnOverflow == false), sort ascending by LiveBytes so the
                // fullest tail tiles are evicted first. On rolling cursor passes (advanceCursorOnOverflow == true),
                // preserve circular cursor order so tiles prioritized at the front of the window stay unevictable (F55).
                if (!advanceCursorOnOverflow)
                {
                    selectedOut.Sort(static (a, b) => a.LiveBytes.CompareTo(b.LiveBytes));
                }

                // Pair divisible tiles (both <= HalfCap and multi-record > HalfCap donors) with same-class indivisible
                // > HalfCap tiles using the pigeonhole per-record bound (LiveBytes / LiveRecordCount) and donor record
                // capacity so multi-record donors can fill holes across multiple indivisible tiles (F27 / F55 / F60).
                uint minEvictedDivisibleTid = uint.MaxValue;
                long minEvictedCircularDist = long.MaxValue;
                if (indivisibleByClass != null)
                {
                    int initialCount = selectedOut.Count;
                    Span<int> initialRecCounts = initialCount <= 64 ? stackalloc int[initialCount] : new int[initialCount];
                    Span<int> initialPigeonhole = initialCount <= 64 ? stackalloc int[initialCount] : new int[initialCount];
                    Span<int> minPossibleRecByClass = stackalloc int[PlacementClasses];
                    Span<int> pigeonholeMinRecByClass = stackalloc int[PlacementClasses];
                    Span<int> donorSlotsByClass = stackalloc int[PlacementClasses];
                    Span<int> addedByClass = stackalloc int[PlacementClasses];
                    Span<int> maxAddedIndLiveByClass = stackalloc int[PlacementClasses];
                    for (int c = 0; c < PlacementClasses; c++)
                    {
                        minPossibleRecByClass[c] = int.MaxValue;
                        pigeonholeMinRecByClass[c] = int.MaxValue;
                    }

                    for (int i = 0; i < initialCount; i++)
                    {
                        var item = selectedOut[i];
                        ref var meta = ref GetTileRef_Locked(item.TileIndex);
                        int recCount = Math.Max(1, (int)meta.LiveRecordCount);
                        int pigeonhole = item.LiveBytes / recCount;
                        int minPossible = recCount == 1 ? item.LiveBytes : SpillLayout.RecordHeaderSize;
                        initialRecCounts[i] = recCount;
                        initialPigeonhole[i] = pigeonhole;

                        int c = (int)item.PlacementClass;
                        if ((uint)c < PlacementClasses)
                        {
                            long sum = (long)donorSlotsByClass[c] + recCount;
                            donorSlotsByClass[c] = sum > maxCandidates ? maxCandidates : (int)sum;
                            if (minPossible < minPossibleRecByClass[c])
                            {
                                minPossibleRecByClass[c] = minPossible;
                            }
                            if (pigeonhole < pigeonholeMinRecByClass[c])
                            {
                                pigeonholeMinRecByClass[c] = pigeonhole;
                            }
                        }
                    }

                    Span<bool> replacedSlot = initialCount <= 64 ? stackalloc bool[initialCount] : new bool[initialCount];
                    // On rolling passes, protect the front half [0..minKeepDivisible-1] starting at cursorTile from
                    // indivisible eviction so cursor-prioritized tiles can never starve and stride is >= maxCandidates/2.
                    int minKeepDivisible = advanceCursorOnOverflow
                        ? Math.Min(initialCount, Math.Max(1, maxCandidates / 2))
                        : 0;

                    int CountCompatibleSlots(
                        int targetClass,
                        int indLive,
                        int excludeIdx,
                        bool useMinPossible,
                        ReadOnlySpan<int> recCounts,
                        ReadOnlySpan<int> pigeonholes,
                        ReadOnlySpan<bool> replaced)
                    {
                        int slots = 0;
                        for (int k = 0; k < initialCount; k++)
                        {
                            if (k == excludeIdx || replaced[k] || (int)selectedOut[k].PlacementClass != targetClass)
                            {
                                continue;
                            }
                            int bound = useMinPossible
                                ? (recCounts[k] == 1 ? selectedOut[k].LiveBytes : SpillLayout.RecordHeaderSize)
                                : pigeonholes[k];
                            if (bound + indLive <= MaxPackedTileUsableBytes)
                            {
                                long next = (long)slots + recCounts[k];
                                slots = next > maxCandidates ? maxCandidates : (int)next;
                            }
                        }
                        return slots;
                    }

                    for (int c = 0; c < PlacementClasses; c++)
                    {
                        var indList = indivisibleByClass[c];
                        if (indList == null || indList.Count == 0 || donorSlotsByClass[c] == 0)
                        {
                            continue;
                        }
                        indList.Sort(static (a, b) => a.LiveBytes.CompareTo(b.LiveBytes));
                        int scanTailIdx = initialCount - 1;
                        for (int i = 0; i < indList.Count && addedByClass[c] < donorSlotsByClass[c]; i++)
                        {
                            int indLive = indList[i].LiveBytes;
                            if (selectedOut.Count < maxCandidates)
                            {
                                if (minPossibleRecByClass[c] + indLive > MaxPackedTileUsableBytes)
                                {
                                    break;
                                }
                                int compatFreeSlots = CountCompatibleSlots(c, indLive, excludeIdx: -1, useMinPossible: true, initialRecCounts, initialPigeonhole, replacedSlot);
                                if (addedByClass[c] >= compatFreeSlots)
                                {
                                    break;
                                }
                                selectedOut.Add(indList[i]);
                                addedByClass[c]++;
                                if (indLive > maxAddedIndLiveByClass[c])
                                {
                                    maxAddedIndLiveByClass[c] = indLive;
                                }
                            }
                            else
                            {
                                if (pigeonholeMinRecByClass[c] + indLive > MaxPackedTileUsableBytes)
                                {
                                    break;
                                }
                                int compatPigeonholeSlots = CountCompatibleSlots(c, indLive, excludeIdx: -1, useMinPossible: false, initialRecCounts, initialPigeonhole, replacedSlot);
                                if (addedByClass[c] >= compatPigeonholeSlots)
                                {
                                    break;
                                }
                                // Replace an unreplaced (> HalfCap) divisible tile from the tail without ever evicting
                                // <= HalfCap tiles, cursor-protected front-half tiles, or any class's compatible donor slots.
                                int victimReplaceIdx = -1;
                                while (scanTailIdx >= minKeepDivisible)
                                {
                                    if (replacedSlot[scanTailIdx])
                                    {
                                        scanTailIdx--;
                                        continue;
                                    }
                                    if (selectedOut[scanTailIdx].LiveBytes <= HalfPackedTileUsableBytes)
                                    {
                                        if (!advanceCursorOnOverflow)
                                        {
                                            break;
                                        }
                                        scanTailIdx--;
                                        continue;
                                    }
                                    int evictClass = (int)selectedOut[scanTailIdx].PlacementClass;
                                    bool safeToEvict = true;
                                    if ((uint)evictClass < PlacementClasses)
                                    {
                                        if (evictClass == c)
                                        {
                                            int compatAfter = CountCompatibleSlots(c, indLive, excludeIdx: scanTailIdx, useMinPossible: false, initialRecCounts, initialPigeonhole, replacedSlot);
                                            if (compatAfter < addedByClass[c] + 1)
                                            {
                                                safeToEvict = false;
                                            }
                                        }
                                        else if (addedByClass[evictClass] > 0)
                                        {
                                            int compatEvictClass = CountCompatibleSlots(evictClass, maxAddedIndLiveByClass[evictClass], excludeIdx: scanTailIdx, useMinPossible: false, initialRecCounts, initialPigeonhole, replacedSlot);
                                            if (compatEvictClass < addedByClass[evictClass])
                                            {
                                                safeToEvict = false;
                                            }
                                        }
                                    }
                                    if (!safeToEvict)
                                    {
                                        scanTailIdx--;
                                        continue;
                                    }
                                    victimReplaceIdx = scanTailIdx--;
                                    break;
                                }

                                if (victimReplaceIdx < 0)
                                {
                                    break;
                                }

                                uint evictedTid = selectedOut[victimReplaceIdx].TileIndex;
                                int evictedClass = (int)selectedOut[victimReplaceIdx].PlacementClass;
                                long evictedDist = evictedTid >= cursorTile
                                    ? (evictedTid - cursorTile)
                                    : (evictedTid + _totalTiles - cursorTile);
                                if (evictedDist < minEvictedCircularDist)
                                {
                                    minEvictedCircularDist = evictedDist;
                                    minEvictedDivisibleTid = evictedTid;
                                }
                                selectedOut[victimReplaceIdx] = indList[i];
                                replacedSlot[victimReplaceIdx] = true;
                                divisibleSelectedCount--;
                                addedByClass[c]++;
                                if (indLive > maxAddedIndLiveByClass[c])
                                {
                                    maxAddedIndLiveByClass[c] = indLive;
                                }
                                if ((uint)evictedClass < PlacementClasses)
                                {
                                    int recomputedSlots = 0;
                                    int recomputedPigeonhole = int.MaxValue;
                                    for (int k = 0; k < initialCount; k++)
                                    {
                                        if (replacedSlot[k] || (int)selectedOut[k].PlacementClass != evictedClass)
                                        {
                                            continue;
                                        }
                                        long nextSlots = (long)recomputedSlots + initialRecCounts[k];
                                        recomputedSlots = nextSlots > maxCandidates ? maxCandidates : (int)nextSlots;
                                        if (initialPigeonhole[k] < recomputedPigeonhole)
                                        {
                                            recomputedPigeonhole = initialPigeonhole[k];
                                        }
                                    }
                                    donorSlotsByClass[evictedClass] = recomputedSlots;
                                    pigeonholeMinRecByClass[evictedClass] = recomputedPigeonhole;
                                }
                            }
                        }
                    }
                }

                // Update rolling emergency cursor AFTER indivisible tail replacement so evicted tail tiles
                // are visited cleanly on the next circular pass while guaranteeing forward progress (F27 / F53).
                if (!bounded)
                {
                    long nextCursor = rawCursor;
                    if (advanceCursorOnOverflow)
                    {
                        if (totalDivisibleSeen > divisibleSelectedCount)
                        {
                            long lastPickedDist = lastPickedDivisibleTid >= cursorTile
                                ? (lastPickedDivisibleTid - cursorTile)
                                : (lastPickedDivisibleTid + _totalTiles - cursorTile);
                            if (preReplaceDivisibleCount < totalDivisibleSeen)
                            {
                                // On mixed overflow + tail eviction, start at minEvictedDivisibleTid when it still
                                // advances the cursor by at least half a window; otherwise advance past lastPicked.
                                if (minEvictedDivisibleTid != uint.MaxValue &&
                                    minEvictedCircularDist >= Math.Max(1, maxCandidates / 2) &&
                                    minEvictedCircularDist <= lastPickedDist)
                                {
                                    nextCursor = minEvictedDivisibleTid % _totalTiles;
                                }
                                else
                                {
                                    nextCursor = (lastPickedDivisibleTid + 1L) % _totalTiles;
                                }
                            }
                            else if (minEvictedDivisibleTid != uint.MaxValue)
                            {
                                nextCursor = (minEvictedDivisibleTid != cursorTile
                                    ? minEvictedDivisibleTid
                                    : (minEvictedDivisibleTid + 1L)) % _totalTiles;
                            }
                            else
                            {
                                nextCursor = (lastPickedDivisibleTid + 1L) % _totalTiles;
                            }
                        }
                        else
                        {
                            nextCursor = 0;
                        }
                    }
                    else if (minEvictedDivisibleTid != uint.MaxValue && totalDivisibleSeen > divisibleSelectedCount)
                    {
                        nextCursor = minEvictedDivisibleTid % _totalTiles;
                    }

                    if (filterPlacementClass >= 0)
                    {
                        _emergencyCollectCursorByClass[filterPlacementClass] = nextCursor;
                    }
                    else
                    {
                        _emergencyCollectCursorTile = nextCursor;
                    }
                }

                hadMoreCandidates = (bounded && stepsVisited < extentCount) || totalDivisibleSeen > divisibleSelectedCount;

                // Transition all selected tiles to Collecting with a collector pin while still under _lock.
                int acquired = 0;
                for (int i = 0; i < selectedOut.Count; i++)
                {
                    var item = selectedOut[i];
                    ref var meta = ref GetTileRef_Locked(item.TileIndex);
                    int ext = (int)(item.TileIndex / SpillLayout.TilesPerExtent);
                    int slot = (int)(item.TileIndex % SpillLayout.TilesPerExtent);
                    var words = _extentPinWords[ext];
                    bool pinned = false;
                    while (true)
                    {
                        long current = Volatile.Read(ref words[slot]);
                        ushort pins = UnpackPinCount(current);
                        if (pins == ushort.MaxValue)
                        {
                            break;
                        }
                        uint gen = UnpackGeneration(current);
                        long updated = PackPinWord(gen, (ushort)(pins + 1), (byte)SpillTileState.Collecting);
                        if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                        {
                            meta.State = SpillTileState.Collecting;
                            meta.Flags |= FlagCollectorPinned;
                            selectedOut[acquired++] = (item.TileIndex, gen, meta.LiveBytes, meta.PlacementClass);
                            pinned = true;
                            break;
                        }
                    }
                    if (!pinned)
                    {
                        continue;
                    }
                }
                if (acquired < selectedOut.Count)
                {
                    selectedOut.RemoveRange(acquired, selectedOut.Count - acquired);
                }
                return acquired;
            }
        }

        public int GetTrailingFreeExtentCount()
        {
            lock (_lock)
            {
                int trailing = 0;
                for (int e = _extentMetadata.Count - 1; e >= 0; e--)
                {
                    if (_extentFreeCounts[e] == _extentTileCounts[e])
                    {
                        trailing++;
                    }
                    else
                    {
                        break;
                    }
                }
                return trailing;
            }
        }

        /// <summary>
        /// Truncates up to <paramref name="maxExtentsToTrim"/> completely free trailing extents (leaving enough free tiles
        /// for existing reservations + emergency reserve) and advances the monotonic generation floor so regrown tiles
        /// never reissue a pre-truncation (tileIndex, generation) identity.
        /// </summary>
        public bool TryTruncateTrailingFreeExtents(int maxExtentsToTrim, out long newFileLengthBytes)
        {
            lock (_lock)
            {
                int trimmed = 0;
                while (trimmed < maxExtentsToTrim && _extentMetadata.Count > 0)
                {
                    int lastIdx = _extentMetadata.Count - 1;
                    int extTiles = _extentTileCounts[lastIdx];
                    if (_extentFreeCounts[lastIdx] != extTiles)
                    {
                        break;
                    }
                    // Never drop free tiles below zero or below emergency reserve while live tiles, reservations,
                    // or active collector batches exist (still truncating all the way to 0 bytes when empty) (F61).
                    if (_freeTiles < extTiles ||
                        ((_reservedTiles > 0 || _activeEmergencyCollectorTiles > 0 || _inUseTiles > 0) &&
                         _freeTiles - extTiles < EmergencyReserveTiles))
                    {
                        break;
                    }

                    var mem = _extentMetadata[lastIdx];
                    var ptr = (SpillTileMetadata*)mem.Pointer;
                    uint maxGen = _generationFloor;
                    for (int i = 0; i < extTiles; i++)
                    {
                        if (ptr[i].Generation > maxGen)
                        {
                            maxGen = ptr[i].Generation;
                        }
                    }
                    uint nextFloor = unchecked(maxGen + 1);
                    if (nextFloor == 0)
                    {
                        nextFloor = 1;
                    }
                    _generationFloor = nextFloor;

                    var truncatedWords = _extentPinWords[lastIdx];
                    for (int i = 0; i < truncatedWords.Length; i++)
                    {
                        Interlocked.Exchange(ref truncatedWords[i], PackPinWord(0, 0, PinWordStateTruncated));
                    }

                    int allocBytes = _extentAllocatedBytes[lastIdx];
                    _extentMetadata.RemoveAt(lastIdx);
                    _extentAllocatedBytes.RemoveAt(lastIdx);
                    _extentTileCounts.RemoveAt(lastIdx);
                    _extentFreeCounts.RemoveAt(lastIdx);
                    _extentLivePackedTiles.RemoveAt(lastIdx);
                    _extentLivePackedBytes.RemoveAt(lastIdx);
                    _extentFreeBitmaps.RemoveAt(lastIdx);
                    _extentPinWords.RemoveAt(lastIdx);
                    PublishPinSnapshot_Locked();

                    _allocator.Free(ref mem);
                    _metadataBudget.ReleaseLive(allocBytes);
                    _totalTiles -= extTiles;
                    _freeTiles -= extTiles;
                    if (_nextAllocExtent >= _extentMetadata.Count)
                    {
                        _nextAllocExtent = 0;
                    }
                    if (_collectCursorExtent >= _extentMetadata.Count)
                    {
                        _collectCursorExtent = 0;
                    }
                    if (_emergencyCollectCursorTile >= _totalTiles)
                    {
                        _emergencyCollectCursorTile = 0;
                    }
                    for (int c = 0; c < PlacementClasses; c++)
                    {
                        if (_emergencyCollectCursorByClass[c] >= _totalTiles)
                        {
                            _emergencyCollectCursorByClass[c] = 0;
                        }
                    }
                    trimmed++;
                }

                newFileLengthBytes = _totalTiles * SpillLayout.TileSizeBytes;
                return trimmed > 0;
            }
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
                for (int i = 0; i < _extentPinWords.Count; i++)
                {
                    var words = _extentPinWords[i];
                    for (int s = 0; s < words.Length; s++)
                    {
                        Interlocked.Exchange(ref words[s], PackPinWord(0, 0, PinWordStateDisposed));
                    }
                }
                _extentPinWords.Clear();
                Volatile.Write(ref _extentPinSnapshot, Array.Empty<long[]?>());

                long freedBytes = 0;
                for (int i = 0; i < _extentMetadata.Count; i++)
                {
                    var mem = _extentMetadata[i];
                    if (!mem.IsNull)
                    {
                        _allocator.Free(ref mem);
                    }
                    freedBytes += _extentAllocatedBytes[i];
                }
                _extentMetadata.Clear();
                _extentAllocatedBytes.Clear();
                _extentTileCounts.Clear();
                _extentFreeCounts.Clear();
                _extentLivePackedTiles.Clear();
                _extentLivePackedBytes.Clear();
                _extentFreeBitmaps.Clear();
                if (freedBytes > 0)
                {
                    _metadataBudget.ReleaseLive(freedBytes);
                }
                _totalTiles = 0;
                _freeTiles = 0;
                _reservedTiles = 0;
                _inUseTiles = 0;
                _pinnedPendingReturnTiles = 0;
                _activeEmergencyCollectorTiles = 0;
                _livePackedTiles = 0;
                Array.Clear(_livePackedTilesByClass, 0, _livePackedTilesByClass.Length);
                Array.Clear(_emergencyCollectCursorByClass, 0, _emergencyCollectCursorByClass.Length);
                _livePackedBytes = 0;
                _indivisibleLargePackedTiles = 0;
                _nextAllocExtent = 0;
            }
        }

        private bool TryGrowExtents_Locked(int extentsToAdd)
        {
            if (extentsToAdd <= 0)
            {
                return true;
            }

            // Ensure managed list capacity before reserving/allocating native metadata (F44).
            int targetCount = _extentMetadata.Count + extentsToAdd;
            _extentMetadata.EnsureCapacity(targetCount);
            _extentAllocatedBytes.EnsureCapacity(targetCount);
            _extentTileCounts.EnsureCapacity(targetCount);
            _extentFreeCounts.EnsureCapacity(targetCount);
            _extentLivePackedTiles.EnsureCapacity(targetCount);
            _extentLivePackedBytes.EnsureCapacity(targetCount);
            _extentFreeBitmaps.EnsureCapacity(targetCount);
            _extentPinWords.EnsureCapacity(targetCount);

            for (int k = 0; k < extentsToAdd; k++)
            {
                int tilesInExtent = SpillLayout.TilesPerExtent;
                if (MaxDiskTiles > 0)
                {
                    long remaining = MaxDiskTiles - _totalTiles;
                    if (remaining <= 0)
                    {
                        break;
                    }
                    tilesInExtent = (int)Math.Min(SpillLayout.TilesPerExtent, remaining);
                }

                // Allocate managed bitmap, pin-word array, and snapshot array before reserving native memory so OOM cannot leak native allocations.
                var bitmap = CreateFullFreeBitmap(tilesInExtent);
                var pinWords = new long[tilesInExtent];
                uint initialGen = _generationFloor;
                long initialPinWord = PackPinWord(initialGen, 0, (byte)SpillTileState.Free);
                Array.Fill(pinWords, initialPinWord);
                var nextSnapshot = new long[]?[_extentPinWords.Count + 1];

                int reqBytes = tilesInExtent * TileMetadataSizeBytes;
                int predBytes = SpillMetadataBudget.PredictAllocatedBytes(reqBytes);
                if (!_metadataBudget.TryReserveLive(predBytes))
                {
                    return false;
                }

                FlowtideMemory mem = default;
                try
                {
                    mem = _allocator.AllocateMemory(reqBytes);
                    mem.Span.Clear();
                    var ptr = (SpillTileMetadata*)mem.Pointer;
                    for (int i = 0; i < tilesInExtent; i++)
                    {
                        ptr[i].Generation = initialGen;
                    }
                }
                catch
                {
                    if (!mem.IsNull) _allocator.Free(ref mem);
                    _metadataBudget.ReleaseLive(predBytes);
                    throw;
                }

                int actualBytes = mem.Length;
                _metadataBudget.ReconcileLive(predBytes, actualBytes);

                _extentMetadata.Add(mem);
                _extentAllocatedBytes.Add(actualBytes);
                _extentTileCounts.Add(tilesInExtent);
                _extentFreeCounts.Add(tilesInExtent);
                _extentLivePackedTiles.Add(0);
                _extentLivePackedBytes.Add(0);
                _extentFreeBitmaps.Add(bitmap);
                _extentPinWords.Add(pinWords);
                for (int e = 0; e < _extentPinWords.Count; e++)
                {
                    nextSnapshot[e] = _extentPinWords[e];
                }
                Volatile.Write(ref _extentPinSnapshot, nextSnapshot);
                _totalTiles += tilesInExtent;
                _freeTiles += tilesInExtent;
            }
            return true;
        }

        private static ulong[] CreateFullFreeBitmap(int tilesInExtent)
        {
            var words = new ulong[4];
            int remaining = tilesInExtent;
            for (int w = 0; w < 4 && remaining > 0; w++)
            {
                if (remaining >= 64)
                {
                    words[w] = ulong.MaxValue;
                    remaining -= 64;
                }
                else
                {
                    words[w] = (1UL << remaining) - 1UL;
                    remaining = 0;
                }
            }
            return words;
        }

        private void ClearFreeBit_Locked(int ext, int slot)
        {
            _extentFreeBitmaps[ext][slot >> 6] &= ~(1UL << (slot & 63));
        }

        private void SetFreeBit_Locked(int ext, int slot)
        {
            _extentFreeBitmaps[ext][slot >> 6] |= 1UL << (slot & 63);
        }

        private int TryFindContiguousFreeRun_Locked(int count, Span<uint> output)
        {
            int extentCount = _extentMetadata.Count;
            if (extentCount == 0)
            {
                return 0;
            }

            // Fast path for single-tile allocation: next-fit cursor + TrailingZeroCount in O(1) amortized.
            if (count == 1)
            {
                int startExt = _nextAllocExtent < extentCount ? _nextAllocExtent : 0;
                for (int step = 0; step < extentCount; step++)
                {
                    int e = (startExt + step) % extentCount;
                    if (_extentFreeCounts[e] == 0)
                    {
                        continue;
                    }
                    var words = _extentFreeBitmaps[e];
                    for (int w = 0; w < 4; w++)
                    {
                        ulong bits = words[w];
                        if (bits != 0)
                        {
                            int bit = BitOperations.TrailingZeroCount(bits);
                            output[0] = (uint)(e * SpillLayout.TilesPerExtent + (w << 6) + bit);
                            _nextAllocExtent = e;
                            return 1;
                        }
                    }
                }
                return 0;
            }

            // Multi-tile contiguous run search starting at _nextAllocExtent (O(1) amortized; can span extent boundaries except wrap).
            int startExtentMulti = _nextAllocExtent < extentCount ? _nextAllocExtent : 0;
            int runLen = 0;
            uint runStart = 0;
            for (int step = 0; step < extentCount; step++)
            {
                int e = startExtentMulti + step;
                if (e >= extentCount)
                {
                    e -= extentCount;
                    if (e == 0)
                    {
                        // Never bridge a contiguous run across the end-to-start wrap boundary.
                        runLen = 0;
                    }
                }
                int extTiles = _extentTileCounts[e];
                if (_extentFreeCounts[e] == 0)
                {
                    runLen = 0;
                    continue;
                }
                if (_extentFreeCounts[e] == extTiles)
                {
                    // Whole extent is free — jump in O(1) without scanning individual bits!
                    if (runLen == 0)
                    {
                        runStart = (uint)(e * SpillLayout.TilesPerExtent);
                    }
                    runLen += extTiles;
                    if (runLen >= count)
                    {
                        for (int j = 0; j < count; j++)
                        {
                            output[j] = runStart + (uint)j;
                        }
                        _nextAllocExtent = e;
                        return count;
                    }
                    continue;
                }

                var words = _extentFreeBitmaps[e];
                uint baseIdx = (uint)(e * SpillLayout.TilesPerExtent);
                int wordCount = (extTiles + 63) >> 6;
                for (int w = 0; w < wordCount; w++)
                {
                    int bitsInWord = Math.Min(64, extTiles - (w << 6));
                    ulong word = words[w];
                    if (word == 0)
                    {
                        runLen = 0;
                        continue;
                    }
                    if (bitsInWord == 64 && word == ulong.MaxValue)
                    {
                        if (runLen == 0)
                        {
                            runStart = baseIdx + (uint)(w << 6);
                        }
                        runLen += 64;
                        if (runLen >= count)
                        {
                            for (int j = 0; j < count; j++)
                            {
                                output[j] = runStart + (uint)j;
                            }
                            _nextAllocExtent = e;
                            return count;
                        }
                        continue;
                    }

                    int wordBase = w << 6;
                    for (int b = 0; b < bitsInWord; b++)
                    {
                        if (((word >> b) & 1UL) != 0)
                        {
                            if (runLen == 0)
                            {
                                runStart = baseIdx + (uint)(wordBase + b);
                            }
                            runLen++;
                            if (runLen == count)
                            {
                                for (int j = 0; j < count; j++)
                                {
                                    output[j] = runStart + (uint)j;
                                }
                                _nextAllocExtent = e;
                                return count;
                            }
                        }
                        else
                        {
                            runLen = 0;
                        }
                    }
                }
            }

            // Bridge a trailing free run at the end of (startExtentMulti - 1) forward into startExtentMulti+.
            if (runLen > 0 && startExtentMulti > 0)
            {
                for (int ext = startExtentMulti; ext < extentCount && runLen < count; ext++)
                {
                    if (_extentFreeCounts[ext] == 0)
                    {
                        break;
                    }
                    int extTiles = _extentTileCounts[ext];
                    int needed = Math.Min(count - runLen, extTiles);
                    var words = _extentFreeBitmaps[ext];
                    bool hitUsed = false;
                    for (int idx = 0; idx < needed; idx++)
                    {
                        if (((words[idx >> 6] >> (idx & 63)) & 1UL) == 0)
                        {
                            hitUsed = true;
                            break;
                        }
                        runLen++;
                        if (runLen == count)
                        {
                            for (int j = 0; j < count; j++)
                            {
                                output[j] = runStart + (uint)j;
                            }
                            _nextAllocExtent = ext;
                            return count;
                        }
                    }
                    if (hitUsed)
                    {
                        break;
                    }
                }
            }
            return 0;
        }

        private int GatherFreeTilesViaBitmaps_Locked(int count, Span<uint> output)
        {
            int extentCount = _extentMetadata.Count;
            if (extentCount == 0)
            {
                return 0;
            }
            int startExtent = _nextAllocExtent < extentCount ? _nextAllocExtent : 0;
            int found = 0;
            for (int step = 0; step < extentCount && found < count; step++)
            {
                int e = (startExtent + step) % extentCount;
                if (_extentFreeCounts[e] == 0)
                {
                    continue;
                }
                var words = _extentFreeBitmaps[e];
                uint baseIdx = (uint)(e * SpillLayout.TilesPerExtent);
                for (int w = 0; w < 4 && found < count; w++)
                {
                    ulong bits = words[w];
                    uint wordBase = baseIdx + (uint)(w << 6);
                    while (bits != 0 && found < count)
                    {
                        int bit = BitOperations.TrailingZeroCount(bits);
                        output[found++] = wordBase + (uint)bit;
                        bits &= bits - 1;
                    }
                }
                _nextAllocExtent = e;
            }
            return found;
        }

        private void PublishPinSnapshot_Locked()
        {
            int count = _extentPinWords.Count;
            if (count == 0)
            {
                Volatile.Write(ref _extentPinSnapshot, Array.Empty<long[]?>());
                return;
            }
            var next = new long[]?[count];
            for (int i = 0; i < count; i++)
            {
                next[i] = _extentPinWords[i];
            }
            Volatile.Write(ref _extentPinSnapshot, next);
        }

        private void RetireOrFreeTile_Locked(uint tileIndex, ref SpillTileMetadata meta)
        {
            int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
            int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
            var words = _extentPinWords[ext];
            while (true)
            {
                long current = Volatile.Read(ref words[slot]);
                uint gen = UnpackGeneration(current);
                ushort pins = UnpackPinCount(current);
                if (pins == 0)
                {
                    long freedWord = PackPinWord(NextGeneration(gen), 0, (byte)SpillTileState.Free);
                    if (Interlocked.CompareExchange(ref words[slot], freedWord, current) == current)
                    {
                        FreeTile_Locked(tileIndex, ref meta, pinWordAlreadyFreed: true);
                        return;
                    }
                }
                else
                {
                    long retiredWord = PackPinWord(gen, pins, (byte)SpillTileState.RetiredPendingUnpin);
                    if (Interlocked.CompareExchange(ref words[slot], retiredWord, current) == current)
                    {
                        meta.State = SpillTileState.RetiredPendingUnpin;
                        _pinnedPendingReturnTiles++;
                        return;
                    }
                }
            }
        }

        private void FreeTile_Locked(uint tileIndex, ref SpillTileMetadata meta, bool pinWordAlreadyFreed = false)
        {
            int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
            int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
            meta.State = SpillTileState.Free;
            meta.Kind = SpillTileKind.Empty;
            meta.Flags = 0;
            meta.LiveBytes = 0;
            meta.PinCount = 0;
            meta.LiveRecordCount = 0;
            meta.Generation = NextGeneration(meta.Generation);
            if (!pinWordAlreadyFreed)
            {
                Volatile.Write(ref _extentPinWords[ext][slot], PackPinWord(meta.Generation, 0, (byte)SpillTileState.Free));
            }
            SetFreeBit_Locked(ext, slot);
            _extentFreeCounts[ext]++;
            _inUseTiles = Math.Max(0, _inUseTiles - 1);
            _freeTiles++;
        }

        private ref SpillTileMetadata GetTileRef_Locked(uint tileIndex)
        {
            if (tileIndex >= _totalTiles)
            {
                throw new ArgumentOutOfRangeException(nameof(tileIndex), tileIndex, $"Tile index out of range (total={_totalTiles}).");
            }
            int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
            int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
            return ref ((SpillTileMetadata*)_extentMetadata[ext].Pointer)[slot];
        }
    }
}
