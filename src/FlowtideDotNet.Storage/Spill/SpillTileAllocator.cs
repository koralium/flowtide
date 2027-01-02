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

    internal readonly struct SpillOffloadVictim
    {
        public readonly uint TileIndex;
        public readonly uint Generation;
        public readonly SpillTileKind Kind;
        public readonly SpillPlacementClass PlacementClass;
        public readonly int LiveBytes;

        public SpillOffloadVictim(uint tileIndex, uint generation, SpillTileKind kind, SpillPlacementClass placementClass, int liveBytes)
        {
            TileIndex = tileIndex;
            Generation = generation;
            Kind = kind;
            PlacementClass = placementClass;
            LiveBytes = liveBytes;
        }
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
        private const int AffinityNoneBucket = PlacementClasses;
        private const byte AffinityNone = 0xFF;
        private const byte FlagCollectorPinned = 1;
        private const byte FlagOffloadSecondChance = 2;
        private const byte FlagScatterHead = 4;
        private const byte PinWordStateTruncated = 5;
        private const byte PinWordStateDisposed = 6;
        private const int PinWordClockShift = 56;
        private const long PinWordClockMask = 3L << PinWordClockShift;
        private const long PinWordClockMax = 3L << PinWordClockShift;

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
        private readonly List<byte> _extentAffinity = new List<byte>();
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
        private readonly long[] _freeTilesByAffinity = new long[PlacementClasses + 1];
        private readonly int[] _preferredRunMissMinCount = new int[PlacementClasses];
        private long _livePackedBytes;
        private long _indivisibleLargePackedTiles;
        private uint _generationFloor = 1;
        private int _nextAllocExtent;
        private readonly int[] _nextAllocExtentByClass = new int[PlacementClasses];
        private int _nextBorrowExtent;
        private int _lastAllocationExtentProbes;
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
            Array.Fill(_preferredRunMissMinCount, int.MaxValue);
        }

        public long MaxDiskBytes { get; }
        public long MaxDiskTiles { get; }
        public int EmergencyReserveTiles { get; }

        public long TotalTiles { get { lock (_lock) return _totalTiles; } }
        public long FreeTiles { get { lock (_lock) return _freeTiles; } }
        public long ReservedTiles { get { lock (_lock) return _reservedTiles; } }
        public long InUseTiles => Volatile.Read(ref _inUseTiles);
        public long PinnedPendingReturnTiles { get { lock (_lock) return _pinnedPendingReturnTiles; } }
        internal int ActiveEmergencyCollectorTiles { get { lock (_lock) return _activeEmergencyCollectorTiles; } }
        public long LivePackedTiles { get { lock (_lock) return _livePackedTiles; } }
        internal int LastAllocationExtentProbesForTests { get { lock (_lock) return _lastAllocationExtentProbes; } }
        internal int NextAllocExtentForTests { get { lock (_lock) return _nextAllocExtent; } }
        internal int GetNextAllocExtentForClassForTests(SpillPlacementClass placementClass)
        {
            lock (_lock)
            {
                return _nextAllocExtentByClass[(int)placementClass];
            }
        }
        internal void VerifyAffinityBucketsForTests()
        {
            lock (_lock)
            {
                Span<long> expected = stackalloc long[PlacementClasses + 1];
                long total = 0;
                for (int e = 0; e < _extentMetadata.Count; e++)
                {
                    var words = _extentFreeBitmaps[e];
                    int bits = BitOperations.PopCount(words[0])
                        + BitOperations.PopCount(words[1])
                        + BitOperations.PopCount(words[2])
                        + BitOperations.PopCount(words[3]);
                    if (bits != _extentFreeCounts[e])
                    {
                        throw new InvalidOperationException($"Extent {e} free count {_extentFreeCounts[e]} != bitmap popcount {bits}.");
                    }
                    byte aff = _extentAffinity[e];
                    int bucket = aff == AffinityNone ? AffinityNoneBucket : aff;
                    expected[bucket] += bits;
                    total += bits;
                }
                for (int b = 0; b < expected.Length; b++)
                {
                    if (expected[b] != _freeTilesByAffinity[b])
                    {
                        throw new InvalidOperationException($"Affinity bucket {b} tracked {_freeTilesByAffinity[b]} != bitmap popcount {expected[b]}.");
                    }
                }
                if (total != _freeTiles + _reservedTiles)
                {
                    throw new InvalidOperationException($"Total free bitmap bits {total} != FreeTiles({_freeTiles}) + ReservedTiles({_reservedTiles}).");
                }
            }
        }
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
            bool useEmergencyReserve = false,
            int preferredPlacementClass = -1)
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

                if (!TryAllocateTiles_Locked(count, tileIndicesOut, tileGenerationsOut, requireContiguous, preferredPlacementClass))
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
                Volatile.Write(ref _inUseTiles, _inUseTiles + count);
                return true;
            }
        }

        private bool TryAllocateTiles_Locked(
            int count,
            Span<uint> tileIndicesOut,
            Span<uint> tileGenerationsOut,
            bool requireContiguous,
            int preferredPlacementClass = -1)
        {
            int prefCls = (uint)preferredPlacementClass < PlacementClasses ? preferredPlacementClass : -1;
            int totalProbes = 0;

            // Pass 1: search for a contiguous free run in own-class or unassigned extents (soft placement affinity).
            int found = 0;
            if (prefCls >= 0 &&
                (_freeTilesByAffinity[prefCls] + _freeTilesByAffinity[AffinityNoneBucket]) >= count &&
                count < _preferredRunMissMinCount[prefCls])
            {
                found = TryFindContiguousFreeRun_Locked(count, tileIndicesOut, prefCls, restrictToPreferred: true, out int pass1Probes);
                totalProbes += pass1Probes;
                if (found < count)
                {
                    _preferredRunMissMinCount[prefCls] = count;
                }
            }
            // Pass 2: fallback to any extent for a contiguous free run so soft affinity never sacrifices contiguity.
            if (found < count)
            {
                found = TryFindContiguousFreeRun_Locked(count, tileIndicesOut, prefCls, restrictToPreferred: false, out int pass2Probes);
                totalProbes += pass2Probes;
            }
            _lastAllocationExtentProbes = totalProbes;
            if (found < count)
            {
                if (requireContiguous)
                {
                    return false;
                }
                found = GatherFreeTilesViaBitmaps_Locked(count, tileIndicesOut, prefCls);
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
                int remFree = _extentFreeCounts[ext] - 1;
                _extentFreeCounts[ext] = remFree;
                byte curAff = _extentAffinity[ext];
                if (prefCls >= 0 && curAff == AffinityNone)
                {
                    // Claim unassigned extent for prefCls and migrate its remaining free tiles between affinity buckets.
                    _freeTilesByAffinity[AffinityNoneBucket] -= remFree + 1;
                    _freeTilesByAffinity[prefCls] += remFree;
                    _extentAffinity[ext] = (byte)prefCls;
                }
                else
                {
                    int bucket = curAff == AffinityNone ? AffinityNoneBucket : curAff;
                    _freeTilesByAffinity[bucket]--;
                }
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
            Span<uint> tileGenerationsOut,
            int preferredPlacementClass = -1)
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

                if (!TryAllocateTiles_Locked(count, tileIndicesOut, tileGenerationsOut, requireContiguous: false, preferredPlacementClass))
                {
                    return false;
                }

                _freeTiles -= count;
                Volatile.Write(ref _inUseTiles, _inUseTiles + count);
                _activeEmergencyCollectorTiles += count;
                return true;
            }
        }

        /// <summary>Reserves and allocates free tiles strictly below an extent ceiling while preserving emergency reserve.</summary>
        internal bool TryReserveAndAllocateLowestExtentTiles(
            int count,
            int maxExclusiveExtent,
            Span<uint> tileIndicesOut,
            Span<uint> tileGenerationsOut,
            bool requireContiguous,
            int preferredPlacementClass = -1)
        {
            if (count <= 0 || tileIndicesOut.Length < count || tileGenerationsOut.Length < count)
            {
                throw new ArgumentOutOfRangeException(nameof(count));
            }

            lock (_lock)
            {
                if (_disposed || maxExclusiveExtent <= 0 || _extentMetadata.Count == 0 || _freeTiles - count < EmergencyReserveTiles)
                {
                    return false;
                }

                int limitExtents = Math.Min(maxExclusiveExtent, _extentMetadata.Count);
                int found = requireContiguous
                    ? TryFindLowestContiguousFreeRun_Locked(count, limitExtents, tileIndicesOut)
                    : GatherLowestFreeTiles_Locked(count, limitExtents, tileIndicesOut);

                if (found < count)
                {
                    return false;
                }

                int prefCls = (uint)preferredPlacementClass < PlacementClasses ? preferredPlacementClass : -1;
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
                    int remFree = _extentFreeCounts[ext] - 1;
                    _extentFreeCounts[ext] = remFree;
                    byte curAff = _extentAffinity[ext];
                    if (prefCls >= 0 && curAff == AffinityNone)
                    {
                        _freeTilesByAffinity[AffinityNoneBucket] -= remFree + 1;
                        _freeTilesByAffinity[prefCls] += remFree;
                        _extentAffinity[ext] = (byte)prefCls;
                    }
                    else
                    {
                        int bucket = curAff == AffinityNone ? AffinityNoneBucket : curAff;
                        _freeTilesByAffinity[bucket]--;
                    }
                    if (!tileGenerationsOut.IsEmpty)
                    {
                        tileGenerationsOut[i] = meta.Generation;
                    }
                }
                _freeTiles -= count;
                Volatile.Write(ref _inUseTiles, _inUseTiles + count);
                _activeEmergencyCollectorTiles += count;
                return true;
            }
        }

        /// <summary>Moves next-fit allocation cursors below a tail extent so new writes avoid refilling evacuated slots.</summary>
        internal void ResetAllocationCursorsBelowExtent(int maxExclusiveExtent)
        {
            if (maxExclusiveExtent <= 0)
            {
                return;
            }
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                if (_nextAllocExtent >= maxExclusiveExtent)
                {
                    _nextAllocExtent = 0;
                }
                if (_nextBorrowExtent >= maxExclusiveExtent)
                {
                    _nextBorrowExtent = 0;
                }
                for (int c = 0; c < PlacementClasses; c++)
                {
                    if (_nextAllocExtentByClass[c] >= maxExclusiveExtent)
                    {
                        _nextAllocExtentByClass[c] = 0;
                    }
                }
            }
        }

        private static bool TryPinLiveTileWord_Locked(long[] words, int slot, SpillTileState nextState, out uint generation)
        {
            while (true)
            {
                long current = Volatile.Read(ref words[slot]);
                if (UnpackState(current) != (byte)SpillTileState.Live)
                {
                    generation = 0;
                    return false;
                }
                ushort pins = UnpackPinCount(current);
                if (pins == ushort.MaxValue)
                {
                    generation = 0;
                    return false;
                }
                uint gen = UnpackGeneration(current);
                long updated = PackPinWord(gen, (ushort)(pins + 1), (byte)nextState) | (current & PinWordClockMask);
                if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                {
                    generation = gen;
                    return true;
                }
            }
        }

        /// <summary>Pins live tiles in the highest occupied extent above the reserve-preserving minimum extent floor.</summary>
        internal int TryBeginEvacuateTailExtentTiles(
            int maxCandidates,
            out int sourceExtent,
            List<SpillOffloadVictim> victimsOut)
        {
            victimsOut.Clear();
            sourceExtent = -1;
            if (maxCandidates <= 0)
            {
                return 0;
            }

            lock (_lock)
            {
                int extentCount = _extentMetadata.Count;
                if (_disposed || _inUseTiles <= 0 || extentCount < 2)
                {
                    return 0;
                }

                long minTilesNeeded = _inUseTiles + _reservedTiles + EmergencyReserveTiles;
                long minExtentsLong = (minTilesNeeded + SpillLayout.TilesPerExtent - 1) / SpillLayout.TilesPerExtent;
                int minExtents = minExtentsLong < 1 ? 1 : (int)Math.Min(int.MaxValue, minExtentsLong);
                if (minExtents >= extentCount)
                {
                    return 0;
                }

                int highExt = -1;
                for (int e = extentCount - 1; e >= minExtents; e--)
                {
                    if (_extentFreeCounts[e] < _extentTileCounts[e])
                    {
                        highExt = e;
                        break;
                    }
                }
                if (highExt < minExtents)
                {
                    return 0;
                }

                long lowFreeTiles = 0;
                for (int e = 0; e < highExt; e++)
                {
                    lowFreeTiles += _extentFreeCounts[e];
                }
                if (lowFreeTiles <= 0)
                {
                    return 0;
                }

                int extTiles = _extentTileCounts[highExt];
                var ptr = (SpillTileMetadata*)_extentMetadata[highExt].Pointer;
                var words = _extentPinWords[highExt];
                uint baseIdx = (uint)(highExt * SpillLayout.TilesPerExtent);

                for (int s = 0; s < extTiles && victimsOut.Count < maxCandidates; s++)
                {
                    ref var meta = ref ptr[s];
                    if (meta.State != SpillTileState.Live)
                    {
                        continue;
                    }

                    var kind = meta.Kind;
                    if (kind != SpillTileKind.Packed &&
                        kind != SpillTileKind.RunStart &&
                        kind != SpillTileKind.Continuation &&
                        kind != SpillTileKind.ScatterPart)
                    {
                        continue;
                    }

                    SpillTileState targetState = kind == SpillTileKind.Packed ? SpillTileState.Collecting : SpillTileState.Live;
                    if (TryPinLiveTileWord_Locked(words, s, targetState, out uint pinnedGen))
                    {
                        if (kind == SpillTileKind.Packed)
                        {
                            meta.State = SpillTileState.Collecting;
                            meta.Flags |= FlagCollectorPinned;
                        }
                        victimsOut.Add(new SpillOffloadVictim(baseIdx + (uint)s, pinnedGen, kind, meta.PlacementClass, meta.LiveBytes));
                    }
                }

                if (victimsOut.Count == 0)
                {
                    return 0;
                }

                sourceExtent = highExt;
                return victimsOut.Count;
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
            int liveRecordCount = 0,
            bool isScatterHead = false)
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
                meta.Flags = isScatterHead ? FlagScatterHead : (byte)0;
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
                    long updated = PackPinWord(gen, (ushort)(pins + 1), (byte)SpillTileState.Collecting) | (current & PinWordClockMask);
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
                            long updated = PackPinWord(gen, nextPins, (byte)SpillTileState.Live) | (current & PinWordClockMask);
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
        /// Refreshes the lock-free 2-bit CLOCK recency bits on a live tile without acquiring a pin.
        /// </summary>
        public void TouchTileClock(uint tileIndex)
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
                if ((current & PinWordClockMask) == PinWordClockMax)
                {
                    return;
                }
                byte state = UnpackState(current);
                if (state != (byte)SpillTileState.Live && state != (byte)SpillTileState.Collecting)
                {
                    return;
                }
                long updated = current | PinWordClockMax;
                if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                {
                    return;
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
                long updated = PackPinWord(expectedGeneration, (ushort)(pins + 1), state) | PinWordClockMax;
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
                long updated = PackPinWord(gen, (ushort)(pins + 1), state) | PinWordClockMax;
                if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                {
                    generation = gen;
                    return true;
                }
            }
        }

        /// <summary>Takes a lock-free read pin on a Live or Collecting tile without modifying its CLOCK bits.</summary>
        internal bool TryPinLiveTilePreservingClock(uint tileIndex, out uint generation)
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
                long updated = PackPinWord(gen, (ushort)(pins + 1), state) | (current & PinWordClockMask);
                if (Interlocked.CompareExchange(ref words[slot], updated, current) == current)
                {
                    generation = gen;
                    return true;
                }
            }
        }

        /// <summary>Copies the 2-bit CLOCK recency value from a source tile to a live destination tile.</summary>
        internal void CopyTileClock(uint sourceTileIndex, uint destTileIndex)
        {
            var snapshot = Volatile.Read(ref _extentPinSnapshot);
            int srcExt = (int)(sourceTileIndex / SpillLayout.TilesPerExtent);
            int dstExt = (int)(destTileIndex / SpillLayout.TilesPerExtent);
            if ((uint)srcExt >= (uint)snapshot.Length || (uint)dstExt >= (uint)snapshot.Length)
            {
                return;
            }
            var srcWords = snapshot[srcExt];
            var dstWords = snapshot[dstExt];
            if (srcWords == null || dstWords == null)
            {
                return;
            }
            int srcSlot = (int)(sourceTileIndex % SpillLayout.TilesPerExtent);
            int dstSlot = (int)(destTileIndex % SpillLayout.TilesPerExtent);
            if ((uint)srcSlot >= (uint)srcWords.Length || (uint)dstSlot >= (uint)dstWords.Length)
            {
                return;
            }

            long clockBits = Volatile.Read(ref srcWords[srcSlot]) & PinWordClockMask;
            if (clockBits == 0)
            {
                return;
            }

            while (true)
            {
                long current = Volatile.Read(ref dstWords[dstSlot]);
                byte state = UnpackState(current);
                if (state != (byte)SpillTileState.Live && state != (byte)SpillTileState.Collecting)
                {
                    return;
                }
                long updated = (current & ~PinWordClockMask) | Math.Max(current & PinWordClockMask, clockBits);
                if (updated == current || Interlocked.CompareExchange(ref dstWords[dstSlot], updated, current) == current)
                {
                    return;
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
                    long updated = PackPinWord(gen, (ushort)(pins - 1), state) | (current & PinWordClockMask);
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
                        long updated = PackPinWord(gen, nextPins, state) | (current & PinWordClockMask);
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
                        long updated = PackPinWord(gen, (ushort)(pins + 1), (byte)SpillTileState.Collecting) | (current & PinWordClockMask);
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

        /// <summary>
        /// Scans a bounded slice of tiles for a single placement class, advancing <paramref name="cursorTile"/>
        /// and decrementing <paramref name="tilesRemaining"/> by exact visited slots so callers can traverse
        /// the entire tile ring across bounded lock acquisitions without premature exits or class starvation.
        /// </summary>
        public int TrySelectOffloadVictimsSlice(
            SpillPlacementClass targetClass,
            bool emergency,
            int secondChancePass,
            int maxTiles,
            int maxLiveBytesBudget,
            int maxSingleVictimLiveBytes,
            int maxExtentsToScan,
            ref long cursorTile,
            ref long tilesRemaining,
            ref long observedTotalTiles,
            List<SpillOffloadVictim> output,
            out int minSkippedLiveBytes,
            out bool markedSecondChance)
        {
            output.Clear();
            minSkippedLiveBytes = int.MaxValue;
            markedSecondChance = false;
            if (maxTiles <= 0 || tilesRemaining <= 0)
            {
                tilesRemaining = 0;
                return 0;
            }

            lock (_lock)
            {
                int extentCount = _extentMetadata.Count;
                if (_disposed || _totalTiles == 0 || extentCount == 0)
                {
                    tilesRemaining = 0;
                    return 0;
                }

                long total = _totalTiles;
                if (observedTotalTiles > 0 && total > observedTotalTiles)
                {
                    tilesRemaining += total - observedTotalTiles;
                }
                observedTotalTiles = total;
                if (cursorTile < 0 || cursorTile >= total)
                {
                    cursorTile = 0;
                }
                if (tilesRemaining > total)
                {
                    tilesRemaining = total;
                }

                int extentsBudget = maxExtentsToScan <= 0 ? extentCount : maxExtentsToScan;
                int extentsVisited = 0;
                int accumulatedBytes = 0;
                bool stoppedEarlyByBudget = false;

                while (tilesRemaining > 0 && extentsVisited < extentsBudget && output.Count < maxTiles && !stoppedEarlyByBudget)
                {
                    int ext = (int)(cursorTile / SpillLayout.TilesPerExtent);
                    int slotStart = (int)(cursorTile % SpillLayout.TilesPerExtent);
                    int extTiles = _extentTileCounts[ext];
                    int availableInExt = extTiles - slotStart;
                    int toScanInExt = (int)Math.Min(availableInExt, tilesRemaining);

                    if (_extentFreeCounts[ext] >= extTiles)
                    {
                        cursorTile = (cursorTile + toScanInExt) % total;
                        tilesRemaining -= toScanInExt;
                        extentsVisited++;
                        continue;
                    }

                    int slotEnd = slotStart + toScanInExt;
                    var words = _extentPinWords[ext];
                    SpillTileMetadata* extMetaPtr = (SpillTileMetadata*)_extentMetadata[ext].Pointer;

                    int slot = slotStart;
                    for (; slot < slotEnd && output.Count < maxTiles; slot++)
                    {
                        ref var meta = ref extMetaPtr[slot];
                        if (meta.State != SpillTileState.Live || meta.PlacementClass != targetClass || meta.LiveBytes <= 0)
                        {
                            continue;
                        }

                        var kind = meta.Kind;
                        if (kind != SpillTileKind.Packed &&
                            kind != SpillTileKind.RunStart &&
                            !(kind == SpillTileKind.ScatterPart && (meta.Flags & FlagScatterHead) != 0))
                        {
                            continue;
                        }

                        // meta.LiveBytes is exact for Packed tiles and a sound lower bound for RunStart/ScatterPart heads.
                        if (maxSingleVictimLiveBytes >= 0 && meta.LiveBytes > maxSingleVictimLiveBytes)
                        {
                            if (meta.LiveBytes < minSkippedLiveBytes)
                            {
                                minSkippedLiveBytes = meta.LiveBytes;
                            }
                            continue;
                        }

                        if (!emergency)
                        {
                            if (secondChancePass == 0)
                            {
                                long pinWord = Volatile.Read(ref words[slot]);
                                long clock = (pinWord & PinWordClockMask) >> PinWordClockShift;
                                if (clock > 0)
                                {
                                    while (clock > 0 && UnpackState(pinWord) == (byte)SpillTileState.Live)
                                    {
                                        long decremented = (pinWord & ~PinWordClockMask) | ((clock - 1) << PinWordClockShift);
                                        long prev = Interlocked.CompareExchange(ref words[slot], decremented, pinWord);
                                        if (prev == pinWord)
                                        {
                                            break;
                                        }
                                        pinWord = prev;
                                        clock = (pinWord & PinWordClockMask) >> PinWordClockShift;
                                    }
                                    meta.Flags &= unchecked((byte)~FlagOffloadSecondChance);
                                    markedSecondChance = true;
                                    continue;
                                }
                                if ((meta.Flags & FlagOffloadSecondChance) == 0)
                                {
                                    meta.Flags |= FlagOffloadSecondChance;
                                    markedSecondChance = true;
                                    continue;
                                }
                            }
                            else if (secondChancePass == 1)
                            {
                                long pinWord = Volatile.Read(ref words[slot]);
                                if ((pinWord & PinWordClockMask) != 0)
                                {
                                    markedSecondChance = true;
                                    continue;
                                }
                            }
                        }

                        SpillTileState offloadTargetState = kind == SpillTileKind.Packed ? SpillTileState.Collecting : SpillTileState.Live;
                        if (!TryPinLiveTileWord_Locked(words, slot, offloadTargetState, out uint pinnedGen))
                        {
                            continue;
                        }
                        if (kind == SpillTileKind.Packed)
                        {
                            meta.State = SpillTileState.Collecting;
                            meta.Flags |= FlagCollectorPinned;
                        }

                        long tileIdxLong = ((long)ext * SpillLayout.TilesPerExtent) + slot;
                        output.Add(new SpillOffloadVictim((uint)tileIdxLong, pinnedGen, kind, meta.PlacementClass, meta.LiveBytes));
                        accumulatedBytes += meta.LiveBytes;
                        if (maxLiveBytesBudget > 0 && accumulatedBytes >= maxLiveBytesBudget)
                        {
                            slot++;
                            stoppedEarlyByBudget = true;
                            break;
                        }
                    }

                    int visitedInExt = slot - slotStart;
                    cursorTile = (cursorTile + visitedInExt) % total;
                    tilesRemaining -= visitedInExt;
                    extentsVisited++;
                }

                return output.Count;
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
            return TryTruncateTrailingFreeExtents(maxExtentsToTrim, out newFileLengthBytes, out _);
        }

        public bool TryTruncateTrailingFreeExtents(int maxExtentsToTrim, out long newFileLengthBytes, out bool blockedByTransientState)
        {
            blockedByTransientState = false;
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
                        // Only report pending work when transient reservations, active collector batches, or
                        // pinned retired tiles blocked truncation; a steady-state emergency-reserve extent
                        // cannot be truncated while live tiles exist.
                        if (_reservedTiles > 0 || _activeEmergencyCollectorTiles > 0 || _pinnedPendingReturnTiles > 0)
                        {
                            blockedByTransientState = true;
                        }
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
                    byte lastAff = _extentAffinity[lastIdx];
                    int lastBucket = lastAff == AffinityNone ? AffinityNoneBucket : lastAff;
                    _freeTilesByAffinity[lastBucket] -= extTiles;
                    Debug.Assert(_freeTilesByAffinity[lastBucket] >= 0);
                    _extentMetadata.RemoveAt(lastIdx);
                    _extentAllocatedBytes.RemoveAt(lastIdx);
                    _extentTileCounts.RemoveAt(lastIdx);
                    _extentFreeCounts.RemoveAt(lastIdx);
                    _extentAffinity.RemoveAt(lastIdx);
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
                    if (_nextBorrowExtent >= _extentMetadata.Count)
                    {
                        _nextBorrowExtent = 0;
                    }
                    for (int c = 0; c < PlacementClasses; c++)
                    {
                        if (_nextAllocExtentByClass[c] >= _extentMetadata.Count)
                        {
                            _nextAllocExtentByClass[c] = 0;
                        }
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
                _extentAffinity.Clear();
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
                Volatile.Write(ref _inUseTiles, 0);
                _pinnedPendingReturnTiles = 0;
                _activeEmergencyCollectorTiles = 0;
                _livePackedTiles = 0;
                Array.Clear(_livePackedTilesByClass, 0, _livePackedTilesByClass.Length);
                Array.Clear(_freeTilesByAffinity, 0, _freeTilesByAffinity.Length);
                Array.Fill(_preferredRunMissMinCount, int.MaxValue);
                Array.Clear(_emergencyCollectCursorByClass, 0, _emergencyCollectCursorByClass.Length);
                Array.Clear(_nextAllocExtentByClass, 0, _nextAllocExtentByClass.Length);
                _livePackedBytes = 0;
                _indivisibleLargePackedTiles = 0;
                _nextAllocExtent = 0;
                _nextBorrowExtent = 0;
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
            _extentAffinity.EnsureCapacity(targetCount);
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
                _extentAffinity.Add(AffinityNone);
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
                _freeTilesByAffinity[AffinityNoneBucket] += tilesInExtent;
                Array.Fill(_preferredRunMissMinCount, int.MaxValue);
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

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static bool TryFindRunInWord(ulong word, int count, out int bitPos)
        {
            ulong m;
            if (count == 4)
            {
                m = word & (word >> 1);
                m &= m >> 2;
            }
            else if (count == 2)
            {
                m = word & (word >> 1);
            }
            else if (count == 3)
            {
                m = word & (word >> 1) & (word >> 2);
            }
            else
            {
                m = word;
                int rem = count - 1;
                int shift = 1;
                while (rem > 0)
                {
                    int step = Math.Min(shift, rem);
                    m &= m >> step;
                    if (m == 0)
                    {
                        bitPos = 0;
                        return false;
                    }
                    rem -= step;
                    shift += step;
                }
            }
            if (m != 0)
            {
                bitPos = BitOperations.TrailingZeroCount(m);
                return true;
            }
            bitPos = 0;
            return false;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool IsExtentPreferred_Locked(int extentIndex, int preferredClass)
        {
            byte aff = _extentAffinity[extentIndex];
            return aff == (byte)preferredClass || aff == AffinityNone;
        }

        private int TryFindContiguousFreeRun_Locked(int count, Span<uint> output, int preferredClass, bool restrictToPreferred, out int probedExtents)
        {
            int extentCount = _extentMetadata.Count;
            if (extentCount == 0)
            {
                probedExtents = 0;
                return 0;
            }

            ref int cursor = ref (preferredClass >= 0
                ? ref (restrictToPreferred ? ref _nextAllocExtentByClass[preferredClass] : ref _nextBorrowExtent)
                : ref _nextAllocExtent);
            int startExtent = cursor < extentCount ? cursor : 0;

            // Fast path for single-tile allocation: next-fit cursor + TrailingZeroCount in O(1) amortized.
            if (count == 1)
            {
                for (int step = 0; step < extentCount; step++)
                {
                    int e = startExtent + step;
                    if (e >= extentCount) e -= extentCount;
                    if (_extentFreeCounts[e] == 0)
                    {
                        continue;
                    }
                    if (restrictToPreferred && !IsExtentPreferred_Locked(e, preferredClass))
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
                            cursor = e;
                            probedExtents = step + 1;
                            return 1;
                        }
                    }
                }
                probedExtents = extentCount;
                return 0;
            }

            // Multi-tile contiguous run search using O(1) SWAR per 64-bit bitmap word; can span extent boundaries except wrap.
            int runLen = 0;
            uint runStart = 0;
            for (int step = 0; step < extentCount; step++)
            {
                int e = startExtent + step;
                if (e >= extentCount)
                {
                    e -= extentCount;
                    if (e == 0)
                    {
                        // Never bridge a contiguous run across the end-to-start wrap boundary.
                        runLen = 0;
                    }
                }
                int freeInExt = _extentFreeCounts[e];
                if (freeInExt == 0)
                {
                    runLen = 0;
                    continue;
                }
                if (restrictToPreferred && !IsExtentPreferred_Locked(e, preferredClass))
                {
                    runLen = 0;
                    continue;
                }
                int extTiles = _extentTileCounts[e];
                if (freeInExt == extTiles)
                {
                    // Whole extent is free — jump in O(1) without scanning individual bits.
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
                        cursor = e;
                        probedExtents = step + 1;
                        return count;
                    }
                    continue;
                }

                var words = _extentFreeBitmaps[e];
                if (runLen == 0 && freeInExt < count)
                {
                    // Partial final extent has no successor and < count free tiles cannot satisfy the run.
                    if (extTiles < SpillLayout.TilesPerExtent)
                    {
                        continue;
                    }
                    // Only the trailing suffix of a full extent can bridge forward into the next extent.
                    int tailOnes = BitOperations.LeadingZeroCount(~words[3]);
                    if (tailOnes == 0)
                    {
                        continue;
                    }
                    if (tailOnes == 64)
                    {
                        for (int w = 2; w >= 0; w--)
                        {
                            int wordTail = BitOperations.LeadingZeroCount(~words[w]);
                            tailOnes += wordTail;
                            if (wordTail < 64)
                            {
                                break;
                            }
                        }
                    }
                    runLen = tailOnes;
                    runStart = (uint)(e * SpillLayout.TilesPerExtent + (SpillLayout.TilesPerExtent - tailOnes));
                    continue;
                }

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
                            cursor = e;
                            probedExtents = step + 1;
                            return count;
                        }
                        continue;
                    }

                    // 1. Check whether leading 1-bits at bit 0 complete an incoming cross-word / cross-extent run.
                    if (runLen > 0)
                    {
                        int leadingOnes = BitOperations.TrailingZeroCount(~word);
                        if (runLen + leadingOnes >= count)
                        {
                            for (int j = 0; j < count; j++)
                            {
                                output[j] = runStart + (uint)j;
                            }
                            cursor = e;
                            probedExtents = step + 1;
                            return count;
                        }
                        if (leadingOnes == bitsInWord)
                        {
                            // Partial word was entirely 1s; keep carrying runLen (only possible at end of final extent).
                            runLen += bitsInWord;
                            continue;
                        }
                        runLen = 0;
                    }

                    // 2. Check for an internal run of length `count` inside this 64-bit word using O(log2(count)) SWAR.
                    if (count <= bitsInWord && TryFindRunInWord(word, count, out int foundBit))
                    {
                        runStart = baseIdx + (uint)((w << 6) + foundBit);
                        for (int j = 0; j < count; j++)
                        {
                            output[j] = runStart + (uint)j;
                        }
                        cursor = e;
                        probedExtents = step + 1;
                        return count;
                    }

                    // 3. Carry trailing 1-bits at bit 63 into the next word (or next extent).
                    if (bitsInWord == 64)
                    {
                        int trailingOnes = BitOperations.LeadingZeroCount(~word);
                        if (trailingOnes > 0)
                        {
                            runLen = trailingOnes;
                            runStart = baseIdx + (uint)((w << 6) + (64 - trailingOnes));
                        }
                    }
                }
            }

            // Bridge a trailing free run at the end of (startExtent - 1) forward into startExtent+.
            int bridgeProbes = 0;
            if (runLen > 0 && startExtent > 0)
            {
                for (int ext = startExtent; ext < extentCount && runLen < count; ext++)
                {
                    bridgeProbes++;
                    if (_extentFreeCounts[ext] == 0)
                    {
                        break;
                    }
                    if (restrictToPreferred && !IsExtentPreferred_Locked(ext, preferredClass))
                    {
                        break;
                    }
                    int extTiles = _extentTileCounts[ext];
                    int wordCount = (extTiles + 63) >> 6;
                    var words = _extentFreeBitmaps[ext];
                    bool hitUsed = false;
                    for (int w = 0; w < wordCount && runLen < count; w++)
                    {
                        int bitsInWord = Math.Min(64, extTiles - (w << 6));
                        ulong word = words[w];
                        int leadingOnes = BitOperations.TrailingZeroCount(~word);
                        if (leadingOnes > bitsInWord) leadingOnes = bitsInWord;
                        runLen += leadingOnes;
                        if (runLen >= count)
                        {
                            for (int j = 0; j < count; j++)
                            {
                                output[j] = runStart + (uint)j;
                            }
                            cursor = ext;
                            probedExtents = extentCount + bridgeProbes;
                            return count;
                        }
                        if (leadingOnes < bitsInWord)
                        {
                            hitUsed = true;
                            break;
                        }
                    }
                    if (hitUsed)
                    {
                        break;
                    }
                }
            }
            probedExtents = extentCount + bridgeProbes;
            return 0;
        }

        private int GatherFreeTilesViaBitmaps_Locked(int count, Span<uint> output, int preferredClass)
        {
            int extentCount = _extentMetadata.Count;
            if (extentCount == 0)
            {
                return 0;
            }

            int found = 0;
            if (preferredClass >= 0)
            {
                // Phase 1: gather from own-class or unassigned extents first when any eligible free tiles exist.
                if ((_freeTilesByAffinity[preferredClass] + _freeTilesByAffinity[AffinityNoneBucket]) > 0)
                {
                    int startOwn = _nextAllocExtentByClass[preferredClass] < extentCount ? _nextAllocExtentByClass[preferredClass] : 0;
                    for (int step = 0; step < extentCount && found < count; step++)
                    {
                        int e = startOwn + step;
                        if (e >= extentCount) e -= extentCount;
                        if (_extentFreeCounts[e] == 0 || !IsExtentPreferred_Locked(e, preferredClass))
                        {
                            continue;
                        }
                        found = GatherTilesFromExtent_Locked(e, count, found, output);
                        _nextAllocExtentByClass[preferredClass] = e;
                    }
                    if (found >= count)
                    {
                        return found;
                    }
                }

                // Phase 2: borrow remaining tiles from other-class extents using a concentrated borrow cursor so
                // borrowed tiles pack into one extent at a time rather than chessboard-fragmenting all extents.
                int startBorrow = _nextBorrowExtent < extentCount ? _nextBorrowExtent : 0;
                for (int step = 0; step < extentCount && found < count; step++)
                {
                    int e = startBorrow + step;
                    if (e >= extentCount) e -= extentCount;
                    if (_extentFreeCounts[e] == 0 || IsExtentPreferred_Locked(e, preferredClass))
                    {
                        continue;
                    }
                    found = GatherTilesFromExtent_Locked(e, count, found, output);
                    _nextBorrowExtent = e;
                }
                return found;
            }

            int startExtent = _nextAllocExtent < extentCount ? _nextAllocExtent : 0;
            for (int step = 0; step < extentCount && found < count; step++)
            {
                int e = startExtent + step;
                if (e >= extentCount) e -= extentCount;
                if (_extentFreeCounts[e] == 0)
                {
                    continue;
                }
                found = GatherTilesFromExtent_Locked(e, count, found, output);
                _nextAllocExtent = e;
            }
            return found;
        }

        private int GatherLowestFreeTiles_Locked(int count, int limitExtents, Span<uint> output)
        {
            int found = 0;
            for (int e = 0; e < limitExtents && found < count; e++)
            {
                if (_extentFreeCounts[e] == 0)
                {
                    continue;
                }
                found = GatherTilesFromExtent_Locked(e, count, found, output);
            }
            return found;
        }

        private int TryFindLowestContiguousFreeRun_Locked(int count, int limitExtents, Span<uint> output)
        {
            if (count == 1)
            {
                return GatherLowestFreeTiles_Locked(1, limitExtents, output);
            }

            int runLen = 0;
            uint runStart = 0;
            for (int e = 0; e < limitExtents; e++)
            {
                int freeInExt = _extentFreeCounts[e];
                if (freeInExt == 0)
                {
                    runLen = 0;
                    continue;
                }
                int extTiles = _extentTileCounts[e];
                if (freeInExt == extTiles)
                {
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
                        return count;
                    }
                    continue;
                }

                uint baseIdx = (uint)(e * SpillLayout.TilesPerExtent);
                int wordCount = (extTiles + 63) >> 6;
                var words = _extentFreeBitmaps[e];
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
                            return count;
                        }
                        continue;
                    }

                    if (runLen > 0)
                    {
                        int leadingOnes = BitOperations.TrailingZeroCount(~word);
                        if (leadingOnes > bitsInWord) leadingOnes = bitsInWord;
                        if (runLen + leadingOnes >= count)
                        {
                            for (int j = 0; j < count; j++)
                            {
                                output[j] = runStart + (uint)j;
                            }
                            return count;
                        }
                        if (leadingOnes == bitsInWord)
                        {
                            runLen += bitsInWord;
                            continue;
                        }
                        runLen = 0;
                    }

                    if (count <= bitsInWord && TryFindRunInWord(word, count, out int foundBit))
                    {
                        runStart = baseIdx + (uint)((w << 6) + foundBit);
                        for (int j = 0; j < count; j++)
                        {
                            output[j] = runStart + (uint)j;
                        }
                        return count;
                    }

                    if (bitsInWord == 64)
                    {
                        int trailingOnes = BitOperations.LeadingZeroCount(~word);
                        if (trailingOnes > 0)
                        {
                            runLen = trailingOnes;
                            runStart = baseIdx + (uint)((w << 6) + (64 - trailingOnes));
                        }
                    }
                }
            }

            return 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private int GatherTilesFromExtent_Locked(int extentIndex, int targetCount, int found, Span<uint> output)
        {
            var words = _extentFreeBitmaps[extentIndex];
            uint baseIdx = (uint)(extentIndex * SpillLayout.TilesPerExtent);
            for (int w = 0; w < 4 && found < targetCount; w++)
            {
                ulong bits = words[w];
                uint wordBase = baseIdx + (uint)(w << 6);
                while (bits != 0 && found < targetCount)
                {
                    int bit = BitOperations.TrailingZeroCount(bits);
                    output[found++] = wordBase + (uint)bit;
                    bits &= bits - 1;
                }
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
            int nextFree = _extentFreeCounts[ext] + 1;
            _extentFreeCounts[ext] = nextFree;
            byte curAff = _extentAffinity[ext];
            if (nextFree == _extentTileCounts[ext])
            {
                if (curAff != AffinityNone)
                {
                    // Return the extent to unassigned and migrate its free tiles back to the unassigned bucket.
                    _freeTilesByAffinity[curAff] -= nextFree - 1;
                    _freeTilesByAffinity[AffinityNoneBucket] += nextFree;
                    _extentAffinity[ext] = AffinityNone;
                }
                else
                {
                    _freeTilesByAffinity[AffinityNoneBucket]++;
                }
                Array.Fill(_preferredRunMissMinCount, int.MaxValue);
            }
            else if (curAff == AffinityNone)
            {
                _freeTilesByAffinity[AffinityNoneBucket]++;
                Array.Fill(_preferredRunMissMinCount, int.MaxValue);
            }
            else
            {
                _freeTilesByAffinity[curAff]++;
                int cachedMiss = _preferredRunMissMinCount[curAff];
                if (cachedMiss != int.MaxValue && CanFreedSlotReachRunLength_Locked(ext, slot, curAff, cachedMiss))
                {
                    _preferredRunMissMinCount[curAff] = int.MaxValue;
                }
            }
            Volatile.Write(ref _inUseTiles, Math.Max(0, _inUseTiles - 1));
            _freeTiles++;
        }

        private bool CanFreedSlotReachRunLength_Locked(int ext, int slot, int preferredClass, int minRunLen)
        {
            if (minRunLen <= 1)
            {
                return true;
            }
            var words = _extentFreeBitmaps[ext];
            int extTiles = _extentTileCounts[ext];
            int w = slot >> 6;
            int b = slot & 63;
            ulong word = words[w];

            // Count contiguous free bits strictly below `slot` inside this extent.
            int below = b > 0 ? BitOperations.LeadingZeroCount(~(word << (64 - b))) : 0;
            if (below == b)
            {
                for (int pw = w - 1; pw >= 0; pw--)
                {
                    int prevTail = BitOperations.LeadingZeroCount(~words[pw]);
                    below += prevTail;
                    if (prevTail < 64)
                    {
                        break;
                    }
                }
                if (below == slot &&
                    ext > 0 &&
                    IsExtentPreferred_Locked(ext - 1, preferredClass) &&
                    (_extentFreeBitmaps[ext - 1][3] & (1UL << 63)) != 0)
                {
                    return true;
                }
            }

            // Count contiguous free bits strictly above `slot` inside this extent.
            int above = b < 63 ? BitOperations.TrailingZeroCount(~(word >> (b + 1))) : 0;
            if (above == 63 - b)
            {
                int wordCount = (extTiles + 63) >> 6;
                for (int nw = w + 1; nw < wordCount; nw++)
                {
                    int nextLead = BitOperations.TrailingZeroCount(~words[nw]);
                    above += nextLead;
                    if (nextLead < 64)
                    {
                        break;
                    }
                }
            }

            if (slot + 1 + above == SpillLayout.TilesPerExtent &&
                ext + 1 < _extentMetadata.Count &&
                IsExtentPreferred_Locked(ext + 1, preferredClass) &&
                (_extentFreeBitmaps[ext + 1][0] & 1UL) != 0)
            {
                return true;
            }

            return below + 1 + above >= minRunLen;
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
