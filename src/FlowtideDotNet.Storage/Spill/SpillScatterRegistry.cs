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
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Scoped read pin over a scatter record's native tile-index list.
    /// Reference-type single-dispose handle prevents double-dispose underflow even when copied.
    /// </summary>
    internal sealed unsafe class SpillScatterPin : IDisposable
    {
        private readonly SpillScatterRegistry _registry;
        private readonly uint _scatterId;
        private readonly uint _generation;
        private uint* _tilesPtr;
        private int _tileCount;
        private int _disposed;

        internal SpillScatterPin(SpillScatterRegistry registry, uint scatterId, uint generation, uint* tilesPtr, int tileCount)
        {
            _registry = registry;
            _scatterId = scatterId;
            _generation = generation;
            _tilesPtr = tilesPtr;
            _tileCount = tileCount;
        }

        public uint ScatterId => _scatterId;
        public uint Generation => _generation;
        public int TileCount => Volatile.Read(ref _disposed) == 0 ? _tileCount : 0;

        public ReadOnlySpan<uint> Tiles
        {
            get
            {
                if (Volatile.Read(ref _disposed) != 0)
                {
                    throw new ObjectDisposedException(nameof(SpillScatterPin));
                }
                return new ReadOnlySpan<uint>(_tilesPtr, _tileCount);
            }
        }

        /// <summary>
        /// Coalesces adjacent tile indices into contiguous (startTile, tileCount) runs so scatter reads
        /// issue one transfer per contiguous run instead of one per tile.
        /// </summary>
        public void ForEachContiguousRun(Action<uint, int> onRun)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                throw new ObjectDisposedException(nameof(SpillScatterPin));
            }
            if (_tileCount == 0)
            {
                return;
            }
            uint start = _tilesPtr[0];
            int len = 1;
            for (int i = 1; i < _tileCount; i++)
            {
                uint next = _tilesPtr[i];
                if ((ulong)next == (ulong)start + (ulong)(uint)len)
                {
                    len++;
                }
                else
                {
                    onRun(start, len);
                    start = next;
                    len = 1;
                }
            }
            onRun(start, len);
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }
            _tilesPtr = null;
            _tileCount = 0;
            _registry.Unpin(_scatterId, _generation);
        }
    }

    /// <summary>
    /// Registry of native tile-index lists for Scatter records (&gt; 1,048,416 B up to MaxRecordBytes).
    /// Each tile index occupies 4 native bytes (rounded by the allocator and charged to <see cref="SpillMetadataBudget"/>
    /// before any disk write) and is freed when released and unpinned.
    /// </summary>
    internal sealed unsafe class SpillScatterRegistry : IDisposable
    {
        private struct ScatterSlot
        {
            public FlowtideMemory Memory;
            public int TileCount;
            public int AllocatedBytes;
            public int PinCount;
            public uint Generation;
            public bool Active;
            public bool Retired;
            public bool PendingTileReturn;
            public Action<uint>? OnFreeTile;
        }

        private readonly IMemoryAllocator _allocator;
        private readonly SpillMetadataBudget _budget;
        private readonly object _lock = new object();
        private ScatterSlot[] _slots = Array.Empty<ScatterSlot>();
        private int _slotCount;
        private readonly Stack<uint> _freeSlots = new Stack<uint>();
        private long _activeCount;
        private long _retiredPendingUnpinCount;
        private long _retiredPendingUnpinTiles;
        private bool _disposed;

        public SpillScatterRegistry(IMemoryAllocator allocator, SpillMetadataBudget budget)
        {
            _allocator = allocator;
            _budget = budget;
        }

        public long ActiveCount { get { lock (_lock) return _activeCount; } }
        public long RetiredPendingUnpinCount { get { lock (_lock) return _retiredPendingUnpinCount; } }
        public long RetiredPendingUnpinTiles => Volatile.Read(ref _retiredPendingUnpinTiles);

        /// <summary>
        /// Allocates and populates a native tile-index list for a scatter record, reserving allocator-rounded metadata budget first.
        /// Returns <c>false</c> on temporary metadata decline; throws <see cref="SpillCapacityException"/> on permanent saturation.
        /// </summary>
        public bool TryCreate(ReadOnlySpan<uint> tileIndices, out uint scatterId, out uint generation, long? pageKey = null)
        {
            if (tileIndices.IsEmpty)
            {
                throw new ArgumentException("Scatter tile list cannot be empty.", nameof(tileIndices));
            }

            int reqBytes = checked(tileIndices.Length * sizeof(uint));
            int predBytes = SpillMetadataBudget.PredictAllocatedBytes(reqBytes);
            if (!_budget.TryReserveLive(predBytes, pageKey))
            {
                scatterId = 0;
                generation = 0;
                return false;
            }

            FlowtideMemory mem = default;
            int actualBytes = predBytes;
            bool reconciled = false;
            try
            {
                mem = _allocator.AllocateMemory(reqBytes);
                actualBytes = mem.Length;
                _budget.ReconcileLive(predBytes, actualBytes);
                reconciled = true;
                tileIndices.CopyTo(new Span<uint>(mem.Pointer, tileIndices.Length));

                lock (_lock)
                {
                    if (_disposed)
                    {
                        throw new ObjectDisposedException(nameof(SpillScatterRegistry));
                    }

                    uint id;
                    if (_freeSlots.Count > 0)
                    {
                        id = _freeSlots.Pop();
                        _slots[id].Generation = NextGeneration(_slots[id].Generation);
                    }
                    else
                    {
                        // Pre-size free-slot stack before committing slot so Release/Unpin Push never allocates (F44).
                        _freeSlots.EnsureCapacity(_slotCount + 1);
                        if (_slotCount == _slots.Length)
                        {
                            Array.Resize(ref _slots, _slots.Length == 0 ? 16 : _slots.Length * 2);
                        }
                        id = (uint)_slotCount++;
                        _slots[id].Generation = 1;
                    }

                    ref var slot = ref _slots[id];
                    slot.Memory = mem;
                    slot.TileCount = tileIndices.Length;
                    slot.AllocatedBytes = actualBytes;
                    slot.PinCount = 0;
                    slot.Active = true;
                    slot.Retired = false;
                    slot.OnFreeTile = null;
                    _activeCount++;
                    scatterId = id;
                    generation = slot.Generation;
                    mem = default; // Ownership transferred to slot.
                    return true;
                }
            }
            catch
            {
                if (!mem.IsNull)
                {
                    _allocator.Free(ref mem);
                }
                _budget.ReleaseLive(reconciled ? actualBytes : predBytes);
                throw;
            }
        }

        public bool TryPin(uint scatterId, uint expectedGeneration, [NotNullWhen(true)] out SpillScatterPin? pin)
        {
            lock (_lock)
            {
                if (_disposed || scatterId >= (uint)_slotCount)
                {
                    pin = null;
                    return false;
                }
                ref var slot = ref _slots[scatterId];
                if (!slot.Active || slot.Retired || slot.Memory.IsNull || slot.Generation != expectedGeneration)
                {
                    pin = null;
                    return false;
                }
                // Allocate managed pin token BEFORE incrementing PinCount so OOM cannot strand the count (F44).
                var acquired = new SpillScatterPin(this, scatterId, slot.Generation, (uint*)slot.Memory.Pointer, slot.TileCount);
                slot.PinCount++;
                pin = acquired;
                return true;
            }
        }

        internal void Unpin(uint scatterId, uint expectedGeneration)
        {
            FlowtideMemory memToFree = default;
            int bytesToRelease = 0;
            Action<uint>? onFreeTile = null;
            int tileCount = 0;
            bool hadPendingTileReturn = false;

            lock (_lock)
            {
                if (scatterId >= (uint)_slotCount)
                {
                    throw new ArgumentOutOfRangeException(nameof(scatterId));
                }
                ref var slot = ref _slots[scatterId];
                if (slot.Generation != expectedGeneration)
                {
                    throw new InvalidOperationException(
                        $"Scatter slot {scatterId} unpin generation mismatch: expected {expectedGeneration}, actual {slot.Generation}.");
                }
                if (slot.PinCount <= 0)
                {
                    throw new InvalidOperationException($"Scatter slot {scatterId} unpin underflow.");
                }
                slot.PinCount--;
                if (slot.PinCount == 0 && slot.Retired && slot.Active)
                {
                    memToFree = slot.Memory;
                    bytesToRelease = slot.AllocatedBytes;
                    onFreeTile = slot.OnFreeTile;
                    tileCount = slot.TileCount;
                    hadPendingTileReturn = slot.PendingTileReturn;

                    slot.Memory = default;
                    slot.TileCount = 0;
                    slot.AllocatedBytes = 0;
                    slot.Active = false;
                    slot.Retired = false;
                    slot.PendingTileReturn = false;
                    slot.OnFreeTile = null;
                    _retiredPendingUnpinCount = Math.Max(0, _retiredPendingUnpinCount - 1);
                    if (!_disposed)
                    {
                        _freeSlots.Push(scatterId);
                    }
                }
            }

            if (!memToFree.IsNull)
            {
                try
                {
                    FreeScatterMemory(ref memToFree, tileCount, bytesToRelease, isTransient: true, onFreeTile);
                }
                finally
                {
                    // Decrement AFTER onFreeTile frees tiles into _tileAllocator so TryReserveTiles never sees a gap.
                    if (hadPendingTileReturn && tileCount > 0)
                    {
                        Interlocked.Add(ref _retiredPendingUnpinTiles, -tileCount);
                    }
                }
            }
        }

        /// <summary>
        /// Releases a scatter record identified by (<paramref name="scatterId"/>, <paramref name="expectedGeneration"/>).
        /// If unpinned, invokes <paramref name="onFreeTile"/> for every tile and frees native memory immediately;
        /// if pinned, reclassifies its metadata charge from Live to Transient and defers tile + memory release until unpin.
        /// </summary>
        public void Release(uint scatterId, uint expectedGeneration, Action<uint>? onFreeTile = null)
        {
            FlowtideMemory memToFree = default;
            int bytesToRelease = 0;
            int tileCount = 0;
            bool hasPendingTileReturn = false;

            lock (_lock)
            {
                if (scatterId >= (uint)_slotCount)
                {
                    return;
                }
                ref var slot = ref _slots[scatterId];
                if (!slot.Active || slot.Retired || slot.Generation != expectedGeneration)
                {
                    return;
                }
                slot.Retired = true;
                _activeCount = Math.Max(0, _activeCount - 1);

                if (slot.PinCount == 0)
                {
                    memToFree = slot.Memory;
                    bytesToRelease = slot.AllocatedBytes;
                    tileCount = slot.TileCount;

                    slot.Memory = default;
                    slot.TileCount = 0;
                    slot.AllocatedBytes = 0;
                    slot.Active = false;
                    slot.Retired = false;
                    slot.OnFreeTile = null;
                    if (!_disposed)
                    {
                        _freeSlots.Push(scatterId);
                    }
                    // Keep both tile return count and transient metadata visible until callbacks finish (F43).
                    if (onFreeTile != null && tileCount > 0)
                    {
                        Interlocked.Add(ref _retiredPendingUnpinTiles, tileCount);
                        hasPendingTileReturn = true;
                    }
                    _budget.MoveLiveToTransient(bytesToRelease);
                }
                else
                {
                    slot.OnFreeTile = onFreeTile;
                    _retiredPendingUnpinCount++;
                    if (onFreeTile != null && slot.TileCount > 0)
                    {
                        slot.PendingTileReturn = true;
                        Interlocked.Add(ref _retiredPendingUnpinTiles, slot.TileCount);
                    }
                    _budget.MoveLiveToTransient(slot.AllocatedBytes);
                }
            }

            if (!memToFree.IsNull)
            {
                try
                {
                    FreeScatterMemory(ref memToFree, tileCount, bytesToRelease, isTransient: true, onFreeTile);
                }
                finally
                {
                    // Decrement AFTER onFreeTile returns all tiles to _tileAllocator so concurrent admission sees zero gap.
                    if (hasPendingTileReturn && tileCount > 0)
                    {
                        Interlocked.Add(ref _retiredPendingUnpinTiles, -tileCount);
                    }
                }
            }
        }

        public void Dispose()
        {
            // Zero-allocation disposal: mark all active slots retiring and clear stored callbacks, then free unpinned native lists.
            lock (_lock)
            {
                if (_disposed)
                {
                    return;
                }
                _disposed = true;
                for (int i = 0; i < _slotCount; i++)
                {
                    ref var slot = ref _slots[i];
                    if (slot.Active && !slot.Memory.IsNull)
                    {
                        slot.OnFreeTile = null;
                        if (slot.PendingTileReturn && slot.TileCount > 0)
                        {
                            slot.PendingTileReturn = false;
                            Interlocked.Add(ref _retiredPendingUnpinTiles, -slot.TileCount);
                        }
                        if (!slot.Retired && slot.PinCount > 0)
                        {
                            slot.Retired = true;
                            _budget.MoveLiveToTransient(slot.AllocatedBytes);
                            _retiredPendingUnpinCount++;
                        }
                    }
                }
                _activeCount = 0;
                _freeSlots.Clear();
            }

            int scanIdx = 0;
            while (true)
            {
                FlowtideMemory mem = default;
                int bytes = 0;
                bool wasRetired = false;
                lock (_lock)
                {
                    while (scanIdx < _slotCount)
                    {
                        ref var slot = ref _slots[scanIdx++];
                        if (slot.Active && !slot.Memory.IsNull && slot.PinCount == 0)
                        {
                            mem = slot.Memory;
                            bytes = slot.AllocatedBytes;
                            wasRetired = slot.Retired;
                            slot.Memory = default;
                            slot.TileCount = 0;
                            slot.AllocatedBytes = 0;
                            slot.Active = false;
                            slot.Retired = false;
                            slot.OnFreeTile = null;
                            break;
                        }
                    }
                }
                if (mem.IsNull)
                {
                    break;
                }
                _allocator.Free(ref mem);
                if (wasRetired)
                {
                    _budget.ReleaseTransient(bytes);
                }
                else
                {
                    _budget.ReleaseLive(bytes);
                }
            }
        }

        private void FreeScatterMemory(ref FlowtideMemory memToFree, int tileCount, int bytesToRelease, bool isTransient, Action<uint>? onFreeTile)
        {
            Exception? firstException = null;
            try
            {
                if (onFreeTile != null)
                {
                    var ptr = (uint*)memToFree.Pointer;
                    for (int i = 0; i < tileCount; i++)
                    {
                        try
                        {
                            onFreeTile(ptr[i]);
                        }
                        catch (Exception ex)
                        {
                            firstException ??= ex;
                        }
                    }
                }
            }
            finally
            {
                _allocator.Free(ref memToFree);
                if (isTransient)
                {
                    _budget.ReleaseTransient(bytesToRelease);
                }
                else
                {
                    _budget.ReleaseLive(bytesToRelease);
                }
            }

            if (firstException != null)
            {
                ExceptionDispatchInfo.Capture(firstException).Throw();
            }
        }

        private static uint NextGeneration(uint current)
        {
            uint next = unchecked(current + 1);
            return next == 0 ? 1 : next;
        }
    }
}
