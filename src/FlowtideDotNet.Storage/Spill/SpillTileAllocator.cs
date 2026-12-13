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
        private const byte FlagCollectorPinned = 1;

        private readonly IMemoryAllocator _allocator;
        private readonly SpillMetadataBudget _metadataBudget;
        private readonly object _lock = new object();

        // Extents of up to 256 SpillTileMetadata structs (256 * 16 = 4096 B per extent) + 256-bit free bitmap (4 ulongs).
        private readonly List<FlowtideMemory> _extentMetadata = new List<FlowtideMemory>();
        private readonly List<int> _extentAllocatedBytes = new List<int>();
        private readonly List<int> _extentTileCounts = new List<int>();
        private readonly List<int> _extentFreeCounts = new List<int>();
        private readonly List<ulong[]> _extentFreeBitmaps = new List<ulong[]>();

        private long _totalTiles;
        private long _freeTiles;
        private long _reservedTiles;
        private long _inUseTiles;
        private long _pinnedPendingReturnTiles;
        private long _livePackedTiles;
        private long _livePackedBytes;
        private long _indivisibleLargePackedTiles;
        private uint _generationFloor = 1;
        private int _nextAllocExtent;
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
        public long LivePackedTiles { get { lock (_lock) return _livePackedTiles; } }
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
                long definitePendingReturns = _pinnedPendingReturnTiles + Math.Max(0, unusedReservedReturnHint);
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
                    ClearFreeBit_Locked(ext, slot);
                    _extentFreeCounts[ext]--;
                    if (!tileGenerationsOut.IsEmpty)
                    {
                        tileGenerationsOut[i] = meta.Generation;
                    }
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
                    if (meta.PinCount == 0)
                    {
                        FreeTile_Locked(tileIndex, ref meta);
                    }
                    else
                    {
                        meta.State = SpillTileState.RetiredPendingUnpin;
                        _pinnedPendingReturnTiles++;
                    }
                    return meta.Generation;
                }

                meta.State = SpillTileState.Live;
                if (kind == SpillTileKind.Packed)
                {
                    _livePackedTiles++;
                    _livePackedBytes += liveBytes;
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
                    _livePackedBytes = Math.Max(0, _livePackedBytes - delta);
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
                    }
                }

                if (newLive == 0)
                {
                    if (meta.PinCount == 0)
                    {
                        FreeTile_Locked(tileIndex, ref meta);
                    }
                    else
                    {
                        meta.State = SpillTileState.RetiredPendingUnpin;
                        _pinnedPendingReturnTiles++;
                    }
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
                if (meta.PinCount == 0)
                {
                    FreeTile_Locked(tileIndex, ref meta);
                }
                else
                {
                    meta.State = SpillTileState.RetiredPendingUnpin;
                    _pinnedPendingReturnTiles++;
                }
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
                if (meta.PinCount == ushort.MaxValue)
                {
                    throw new OverflowException($"Tile {tileIndex} exceeded maximum concurrent pin count.");
                }
                meta.State = SpillTileState.Collecting;
                meta.Flags |= FlagCollectorPinned;
                meta.PinCount++;
                generation = meta.Generation;
                return true;
            }
        }

        /// <summary>
        /// Ends a collection attempt on a tile and releases the collector pin acquired by <see cref="TryBeginCollect"/>.
        /// Idempotent and generation-checked so delayed completions after reuse or truncation are safely ignored.
        /// </summary>
        public void EndCollect(uint tileIndex, uint expectedGeneration)
        {
            lock (_lock)
            {
                if (_disposed || tileIndex >= _totalTiles)
                {
                    return;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (meta.Generation != expectedGeneration || (meta.Flags & FlagCollectorPinned) == 0)
                {
                    return;
                }
                meta.Flags &= unchecked((byte)~FlagCollectorPinned);
                if (meta.PinCount <= 0)
                {
                    throw new InvalidOperationException($"Tile {tileIndex} collector pin underflow.");
                }
                meta.PinCount--;

                if (meta.State == SpillTileState.RetiredPendingUnpin)
                {
                    if (meta.PinCount == 0)
                    {
                        _pinnedPendingReturnTiles = Math.Max(0, _pinnedPendingReturnTiles - 1);
                        FreeTile_Locked(tileIndex, ref meta);
                    }
                }
                else if (meta.State == SpillTileState.Collecting)
                {
                    if (meta.LiveBytes > 0)
                    {
                        meta.State = SpillTileState.Live;
                    }
                    else if (meta.PinCount == 0)
                    {
                        FreeTile_Locked(tileIndex, ref meta);
                    }
                    else
                    {
                        meta.State = SpillTileState.RetiredPendingUnpin;
                        _pinnedPendingReturnTiles++;
                    }
                }
            }
        }

        /// <summary>
        /// Takes a short read pin on a Live or Collecting tile if its generation matches (Invariant #3).
        /// Returns <c>false</c> if the tile has been retired or reused so the caller repeats its table lookup.
        /// </summary>
        public bool TryPinTile(uint tileIndex, uint expectedGeneration)
        {
            lock (_lock)
            {
                if (_disposed || tileIndex >= _totalTiles)
                {
                    return false;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (meta.Generation != expectedGeneration)
                {
                    return false;
                }
                if (meta.State != SpillTileState.Live && meta.State != SpillTileState.Collecting)
                {
                    return false;
                }
                if (meta.PinCount == ushort.MaxValue)
                {
                    throw new OverflowException($"Tile {tileIndex} exceeded maximum concurrent pin count.");
                }
                meta.PinCount++;
                return true;
            }
        }

        /// <summary>
        /// Takes a pin on a Live or Collecting tile and returns its current generation.
        /// Intended to be called while holding the tree's table lock after reading the tile index from the table.
        /// </summary>
        public bool TryPinLiveTile(uint tileIndex, out uint generation)
        {
            lock (_lock)
            {
                if (_disposed || tileIndex >= _totalTiles)
                {
                    generation = 0;
                    return false;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (meta.State != SpillTileState.Live && meta.State != SpillTileState.Collecting)
                {
                    generation = 0;
                    return false;
                }
                if (meta.PinCount == ushort.MaxValue)
                {
                    throw new OverflowException($"Tile {tileIndex} exceeded maximum concurrent pin count.");
                }
                meta.PinCount++;
                generation = meta.Generation;
                return true;
            }
        }

        /// <summary>
        /// Releases a read pin validated by (tileIndex, expectedGeneration) (Invariant #3).
        /// When the last pin drops on a RetiredPendingUnpin tile, bumps Generation and returns it to Free.
        /// </summary>
        public void UnpinTile(uint tileIndex, uint expectedGeneration)
        {
            lock (_lock)
            {
                if (_disposed || tileIndex >= _totalTiles)
                {
                    return;
                }
                ref var meta = ref GetTileRef_Locked(tileIndex);
                if (meta.Generation != expectedGeneration)
                {
                    throw new InvalidOperationException(
                        $"Tile {tileIndex} unpin generation mismatch: expected {expectedGeneration}, actual {meta.Generation}.");
                }
                if (meta.PinCount <= 0)
                {
                    throw new InvalidOperationException($"Tile {tileIndex} unpin underflow (PinCount={meta.PinCount}).");
                }
                meta.PinCount--;
                if (meta.PinCount == 0 && meta.State == SpillTileState.RetiredPendingUnpin)
                {
                    _pinnedPendingReturnTiles = Math.Max(0, _pinnedPendingReturnTiles - 1);
                    FreeTile_Locked(tileIndex, ref meta);
                }
            }
        }

        public SpillTileMetadata GetMetadataSnapshot(uint tileIndex)
        {
            lock (_lock)
            {
                return GetTileRef_Locked(tileIndex);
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
                    // Never drop free tiles below zero or below emergency reserve while reservations are active.
                    if (_freeTiles < extTiles || (_reservedTiles > 0 && _freeTiles - extTiles < EmergencyReserveTiles))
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

                    int allocBytes = _extentAllocatedBytes[lastIdx];
                    _extentMetadata.RemoveAt(lastIdx);
                    _extentAllocatedBytes.RemoveAt(lastIdx);
                    _extentTileCounts.RemoveAt(lastIdx);
                    _extentFreeCounts.RemoveAt(lastIdx);
                    _extentFreeBitmaps.RemoveAt(lastIdx);

                    _allocator.Free(ref mem);
                    _metadataBudget.ReleaseLive(allocBytes);
                    _totalTiles -= extTiles;
                    _freeTiles -= extTiles;
                    if (_nextAllocExtent >= _extentMetadata.Count)
                    {
                        _nextAllocExtent = 0;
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
                _livePackedTiles = 0;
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
            _extentFreeBitmaps.EnsureCapacity(targetCount);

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

                // Allocate managed bitmap before reserving native memory so OOM cannot leak native allocations.
                var bitmap = CreateFullFreeBitmap(tilesInExtent);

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
                    uint gen = _generationFloor;
                    for (int i = 0; i < tilesInExtent; i++)
                    {
                        ptr[i].Generation = gen;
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
                _extentFreeBitmaps.Add(bitmap);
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

            // Multi-tile contiguous run search using 64-bit word bitmaps (can span extent boundaries).
            int runLen = 0;
            uint runStart = 0;
            for (int e = 0; e < extentCount; e++)
            {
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
            return 0;
        }

        private int GatherFreeTilesViaBitmaps_Locked(int count, Span<uint> output)
        {
            int found = 0;
            for (int e = 0; e < _extentMetadata.Count && found < count; e++)
            {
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
            }
            return found;
        }

        private void FreeTile_Locked(uint tileIndex, ref SpillTileMetadata meta)
        {
            int ext = (int)(tileIndex / SpillLayout.TilesPerExtent);
            int slot = (int)(tileIndex % SpillLayout.TilesPerExtent);
            meta.State = SpillTileState.Free;
            meta.Kind = SpillTileKind.Empty;
            meta.Flags = 0;
            meta.LiveBytes = 0;
            meta.PinCount = 0;
            meta.LiveRecordCount = 0;
            meta.Generation = unchecked(meta.Generation + 1);
            if (meta.Generation == 0)
            {
                meta.Generation = 1;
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
