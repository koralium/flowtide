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

using System.Diagnostics;

namespace FlowtideDotNet.Storage.Spill
{
    internal enum SpillChunkState : byte
    {
        Open = 0,
        Sealed = 1,
        Flushing = 2,
        Retired = 3
    }

    /// <summary>
    /// Scoped read pin over an in-memory <see cref="SpillChunk"/>. Single-dispose reference handle
    /// prevents double-unpin underflow even if copied.
    /// </summary>
    internal sealed class SpillChunkPin : IDisposable
    {
        private readonly SpillStore _store;
        private readonly SpillChunk _chunk;
        private readonly uint _generation;
        private int _disposed;

        internal SpillChunkPin(SpillStore store, SpillChunk chunk, uint generation)
        {
            _store = store;
            _chunk = chunk;
            _generation = generation;
        }

        public SpillChunk Chunk => Volatile.Read(ref _disposed) == 0 ? _chunk : throw new ObjectDisposedException(nameof(SpillChunkPin));

        public ReadOnlyMemory<byte> BufferMemory => Chunk.Buffer.Memory;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }
            _store.UnpinChunk(_chunk, _generation);
        }
    }

    /// <summary>
    /// In-memory aligned write chunk holding either up to 4 × 256 KiB Packed tiles (1 MiB) or a single
    /// 2–4 tile Run record. Chunks stay readable under short <see cref="SpillChunkPin"/> handles until the
    /// flusher transitions live records to disk and all readers unpin.
    /// </summary>
    internal sealed class SpillChunk
    {
        public readonly uint ChunkId;
        public readonly uint Generation;
        public readonly SpillPlacementClass PlacementClass;
        public readonly SpillRecordClass RecordClass;
        public readonly int MaxTiles;

        private SpillPooledBuffer _buffer;
        private bool _bufferDisposed;

        // Guarded by SpillStore._storeLock (open/seal/writer tracking), read lock-free via Volatile.
        private int _state;
        public SpillChunkState State
        {
            get => (SpillChunkState)Volatile.Read(ref _state);
            set => Volatile.Write(ref _state, (int)value);
        }
        public int ActiveTileIndex;
        public int ActiveTileUsedBytes;
        public ushort ActiveTileRecordCount;
        public int ActiveWriters;

        // Per-tile finalized counts (up to 4 tiles per chunk).
        public readonly int[] TileUsedBytes = new int[SpillLayout.TilesPerChunk];
        public readonly ushort[] TileRecordCounts = new ushort[SpillLayout.TilesPerChunk];
        public int UsedTileCount;

        // Packed atomic reader pin count & retired flag: bit 31 = RetiredForDisposal, bits 0..30 = PinCount.
        private const int RetiredBit = unchecked((int)0x8000_0000);
        private const int PinCountMask = 0x7FFF_FFFF;
        private int _pinState;

        // Atomic live-byte / live-record tracking for dead-chunk fast-skip without taking _chunkPinLock.
        public long LiveBytes;
        public int LiveRecords;

        public bool IsRetiredForDisposal => (Volatile.Read(ref _pinState) & RetiredBit) != 0;

        public bool TryAcquirePin()
        {
            while (true)
            {
                int current = Volatile.Read(ref _pinState);
                if ((current & RetiredBit) != 0)
                {
                    return false;
                }
                int pins = current & PinCountMask;
                if (pins == PinCountMask)
                {
                    throw new OverflowException($"Chunk {ChunkId} exceeded maximum concurrent pin count.");
                }
                if (Interlocked.CompareExchange(ref _pinState, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        /// <summary>
        /// Releases a reader pin. Returns <c>true</c> if this unpin dropped PinCount to 0 on an already-retired chunk
        /// so the caller takes ownership of slot release and native buffer disposal.
        /// </summary>
        public bool ReleasePin()
        {
            while (true)
            {
                int current = Volatile.Read(ref _pinState);
                int pins = current & PinCountMask;
                if (pins == 0)
                {
                    throw new InvalidOperationException($"Chunk {ChunkId} pin count underflow.");
                }
                int next = (current & RetiredBit) | (pins - 1);
                if (Interlocked.CompareExchange(ref _pinState, next, current) == current)
                {
                    return next == RetiredBit;
                }
            }
        }

        /// <summary>
        /// Marks the chunk retired (idempotent). Returns <c>true</c> if this caller transitioned Retired from 0 to 1
        /// while PinCount was 0, meaning this caller owns slot release and native buffer disposal.
        /// </summary>
        public bool MarkRetired()
        {
            while (true)
            {
                int current = Volatile.Read(ref _pinState);
                if ((current & RetiredBit) != 0)
                {
                    return false;
                }
                int next = current | RetiredBit;
                if (Interlocked.CompareExchange(ref _pinState, next, current) == current)
                {
                    return (current & PinCountMask) == 0;
                }
            }
        }

        // For Run chunks: exact payload metadata (only 1 record per Run chunk).
        public int RunHandleId;
        public int RunIncarnation;
        public long RunPageId;
        public long RunSpillVersion;
        public int RunPayloadLength;

        public SpillChunk(
            uint chunkId,
            uint generation,
            SpillPooledBuffer buffer,
            SpillPlacementClass placementClass,
            SpillRecordClass recordClass,
            int maxTiles)
        {
            Debug.Assert(maxTiles >= 1 && maxTiles <= SpillLayout.TilesPerChunk);
            ChunkId = chunkId;
            Generation = generation;
            _buffer = buffer;
            PlacementClass = placementClass;
            RecordClass = recordClass;
            MaxTiles = maxTiles;
            State = SpillChunkState.Open;
            ActiveTileIndex = 0;
            ActiveTileUsedBytes = SpillLayout.TileHeaderSize;
            ActiveTileRecordCount = 0;
            UsedTileCount = 1;
        }

        public SpillPooledBuffer Buffer => _buffer;

        public bool HasBuffer => !_bufferDisposed && _buffer.IsValid;

        /// <summary>
        /// Reserves space for a Packed record frame (<c>RecordHeaderSize + payloadLength</c>) inside this open chunk.
        /// Must be called under <c>SpillStore._storeLock</c>. Returns <c>false</c> when the chunk cannot fit the frame.
        /// </summary>
        public bool TryReservePackedSlot_UnderStoreLock(int frameBytes, out int chunkOffset, out int tileIndex)
        {
            Debug.Assert(State == SpillChunkState.Open && RecordClass == SpillRecordClass.Packed);
            Debug.Assert(frameBytes >= SpillLayout.RecordHeaderSize && frameBytes <= SpillTileAllocator.MaxPackedTileUsableBytes);

            int targetTile = ActiveTileIndex;
            int targetUsed = ActiveTileUsedBytes;
            bool advancingTile = targetUsed + frameBytes > SpillLayout.TileSizeBytes || ActiveTileRecordCount == ushort.MaxValue;
            if (advancingTile)
            {
                targetTile = ActiveTileIndex + 1;
                if (targetTile >= MaxTiles)
                {
                    chunkOffset = 0;
                    tileIndex = -1;
                    return false;
                }
                targetUsed = SpillLayout.TileHeaderSize;
            }

            // Hold a _pinState pin for the entire writer lifetime so MarkRetired/RetireChunk can never
            // dispose or recycle the native buffer while ActiveWriters > 0 (prevents UAF on fault/cancel/dispose).
            if (!TryAcquirePin())
            {
                chunkOffset = 0;
                tileIndex = -1;
                return false;
            }

            if (advancingTile)
            {
                TileUsedBytes[ActiveTileIndex] = ActiveTileUsedBytes;
                TileRecordCounts[ActiveTileIndex] = ActiveTileRecordCount;
                ActiveTileIndex = targetTile;
                ActiveTileUsedBytes = SpillLayout.TileHeaderSize;
                ActiveTileRecordCount = 0;
                UsedTileCount = targetTile + 1;
            }

            tileIndex = ActiveTileIndex;
            chunkOffset = tileIndex * SpillLayout.TileSizeBytes + ActiveTileUsedBytes;
            ActiveTileUsedBytes += frameBytes;
            ActiveTileRecordCount++;
            TileUsedBytes[tileIndex] = ActiveTileUsedBytes;
            TileRecordCounts[tileIndex] = ActiveTileRecordCount;
            Interlocked.Increment(ref ActiveWriters);
            return true;
        }

        /// <summary>
        /// Writes finalized <see cref="SpillTileHeader"/>s for all used Packed tiles before sealing/flushing.
        /// </summary>
        public void WritePackedTileHeaders()
        {
            Debug.Assert(RecordClass == SpillRecordClass.Packed);
            var span = _buffer.Span;
            int tiles = UsedTileCount;
            for (int t = 0; t < tiles; t++)
            {
                int used = TileUsedBytes[t];
                ushort recs = TileRecordCounts[t];
                var tileSpan = span.Slice(t * SpillLayout.TileSizeBytes, SpillLayout.TileSizeBytes);
                var hdr = new SpillTileHeader(SpillTileKind.Packed, PlacementClass, recs, used);
                hdr.WriteTo(tileSpan);
                // Zero trailing unused tail inside the tile for clean O_DIRECT aligned writes and deterministic inspection.
                if (used < SpillLayout.TileSizeBytes)
                {
                    tileSpan.Slice(used).Clear();
                }
            }
        }

        /// <summary>
        /// Releases the pooled native buffer once the chunk is retired and all pins/writers have exited.
        /// </summary>
        public void DisposeBufferOnce()
        {
            if (_bufferDisposed)
            {
                return;
            }
            _bufferDisposed = true;
            if (_buffer.IsValid)
            {
                _buffer.Dispose();
                _buffer = default;
            }
        }
    }
}
