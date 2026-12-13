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

using System.Buffers.Binary;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    internal enum SpillPlacementClass : byte
    {
        Committing = 0,
        EphemeralTree = 1,
        StagingBuffer = 2
    }

    internal enum SpillRecordClass : byte
    {
        Packed = 0,
        Run = 1,
        Scatter = 2
    }

    internal enum SpillLocationKind : byte
    {
        Chunk = 0,
        LocalTile = 1,
        Scatter = 2,
        RemoteBlob = 3
    }

    internal enum SpillTileKind : byte
    {
        Empty = 0,
        Packed = 1,
        RunStart = 2,
        Continuation = 3,
        ScatterPart = 4
    }

    internal enum SpillTileState : byte
    {
        Free = 0,
        Reserved = 1,
        Live = 2,
        Collecting = 3,
        RetiredPendingUnpin = 4
    }

    [StructLayout(LayoutKind.Sequential, Pack = 1)]
    internal readonly struct SpillTileHeader
    {
        public readonly SpillTileKind Kind;
        public readonly byte PlacementClass;
        public readonly ushort RecordCount;
        public readonly int UsedBytes;

        public SpillTileHeader(SpillTileKind kind, SpillPlacementClass placementClass, ushort recordCount, int usedBytes)
        {
            Kind = kind;
            PlacementClass = (byte)placementClass;
            RecordCount = recordCount;
            UsedBytes = usedBytes;
        }

        public void WriteTo(Span<byte> destination)
        {
            if (destination.Length < SpillLayout.TileHeaderSize)
            {
                throw new ArgumentException($"Destination span must be at least {SpillLayout.TileHeaderSize} bytes.", nameof(destination));
            }
            destination[0] = (byte)Kind;
            destination[1] = PlacementClass;
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(2, 2), RecordCount);
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(4, 4), UsedBytes);
        }

        public static SpillTileHeader ReadFrom(ReadOnlySpan<byte> source)
        {
            if (source.Length < SpillLayout.TileHeaderSize)
            {
                throw new ArgumentException($"Source span must be at least {SpillLayout.TileHeaderSize} bytes.", nameof(source));
            }
            var kind = (SpillTileKind)source[0];
            var placement = (SpillPlacementClass)source[1];
            ushort recordCount = BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(2, 2));
            int usedBytes = BinaryPrimitives.ReadInt32LittleEndian(source.Slice(4, 4));
            return new SpillTileHeader(kind, placement, recordCount, usedBytes);
        }
    }

    [StructLayout(LayoutKind.Sequential, Pack = 1)]
    internal readonly struct SpillRecordHeader
    {
        public readonly int HandleId;
        public readonly int Incarnation;
        public readonly long PageId;
        public readonly long SpillVersion;
        public readonly int PayloadLength;
        public readonly ushort TileCount;
        public readonly ushort Flags;

        public SpillRecordHeader(
            int handleId,
            int incarnation,
            long pageId,
            long spillVersion,
            int payloadLength,
            ushort tileCount,
            ushort flags)
        {
            HandleId = handleId;
            Incarnation = incarnation;
            PageId = pageId;
            SpillVersion = spillVersion;
            PayloadLength = payloadLength;
            TileCount = tileCount;
            Flags = flags;
        }

        public SpillRecordClass RecordClass => (SpillRecordClass)(Flags & 0x3);
        public SpillPlacementClass PlacementClass => (SpillPlacementClass)((Flags >> 2) & 0x3);

        public static ushort PackFlags(SpillRecordClass recordClass, SpillPlacementClass placementClass)
        {
            return (ushort)(((int)recordClass & 0x3) | (((int)placementClass & 0x3) << 2));
        }

        public void WriteTo(Span<byte> destination)
        {
            if (destination.Length < SpillLayout.RecordHeaderSize)
            {
                throw new ArgumentException($"Destination span must be at least {SpillLayout.RecordHeaderSize} bytes.", nameof(destination));
            }
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(0, 4), HandleId);
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(4, 4), Incarnation);
            BinaryPrimitives.WriteInt64LittleEndian(destination.Slice(8, 8), PageId);
            BinaryPrimitives.WriteInt64LittleEndian(destination.Slice(16, 8), SpillVersion);
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(24, 4), PayloadLength);
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(28, 2), TileCount);
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(30, 2), Flags);
        }

        public static SpillRecordHeader ReadFrom(ReadOnlySpan<byte> source)
        {
            if (source.Length < SpillLayout.RecordHeaderSize)
            {
                throw new ArgumentException($"Source span must be at least {SpillLayout.RecordHeaderSize} bytes.", nameof(source));
            }
            return new SpillRecordHeader(
                handleId: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(0, 4)),
                incarnation: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(4, 4)),
                pageId: BinaryPrimitives.ReadInt64LittleEndian(source.Slice(8, 8)),
                spillVersion: BinaryPrimitives.ReadInt64LittleEndian(source.Slice(16, 8)),
                payloadLength: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(24, 4)),
                tileCount: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(28, 2)),
                flags: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(30, 2)));
        }
    }

    [StructLayout(LayoutKind.Sequential, Pack = 1)]
    internal readonly struct SpillPartHeader
    {
        public readonly int HandleId;
        public readonly int Incarnation;
        public readonly long PageId;
        public readonly long SpillVersion;
        public readonly int PartPayloadLength;
        public readonly ushort PartIndex;
        public readonly ushort PartCount;

        public SpillPartHeader(
            int handleId,
            int incarnation,
            long pageId,
            long spillVersion,
            int partPayloadLength,
            ushort partIndex,
            ushort partCount)
        {
            HandleId = handleId;
            Incarnation = incarnation;
            PageId = pageId;
            SpillVersion = spillVersion;
            PartPayloadLength = partPayloadLength;
            PartIndex = partIndex;
            PartCount = partCount;
        }

        public void WriteTo(Span<byte> destination)
        {
            if (destination.Length < SpillLayout.RecordHeaderSize)
            {
                throw new ArgumentException($"Destination span must be at least {SpillLayout.RecordHeaderSize} bytes.", nameof(destination));
            }
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(0, 4), HandleId);
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(4, 4), Incarnation);
            BinaryPrimitives.WriteInt64LittleEndian(destination.Slice(8, 8), PageId);
            BinaryPrimitives.WriteInt64LittleEndian(destination.Slice(16, 8), SpillVersion);
            BinaryPrimitives.WriteInt32LittleEndian(destination.Slice(24, 4), PartPayloadLength);
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(28, 2), PartIndex);
            BinaryPrimitives.WriteUInt16LittleEndian(destination.Slice(30, 2), PartCount);
        }

        public static SpillPartHeader ReadFrom(ReadOnlySpan<byte> source)
        {
            if (source.Length < SpillLayout.RecordHeaderSize)
            {
                throw new ArgumentException($"Source span must be at least {SpillLayout.RecordHeaderSize} bytes.", nameof(source));
            }
            return new SpillPartHeader(
                handleId: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(0, 4)),
                incarnation: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(4, 4)),
                pageId: BinaryPrimitives.ReadInt64LittleEndian(source.Slice(8, 8)),
                spillVersion: BinaryPrimitives.ReadInt64LittleEndian(source.Slice(16, 8)),
                partPayloadLength: BinaryPrimitives.ReadInt32LittleEndian(source.Slice(24, 4)),
                partIndex: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(28, 2)),
                partCount: BinaryPrimitives.ReadUInt16LittleEndian(source.Slice(30, 2)));
        }
    }

    internal static class SpillLayout
    {
        public const int TileSizeBytes = 256 * 1024; // 262,144
        public const int TilesPerChunk = 4;
        public const int ChunkSizeBytes = TileSizeBytes * TilesPerChunk; // 1,048,576 (1 MiB)
        public const int TilesPerExtent = 256;
        public const long ExtentSizeBytes = (long)TileSizeBytes * TilesPerExtent; // 64 MiB

        public const int TileHeaderSize = 8;
        public const int RecordHeaderSize = 32;

        /// <summary>
        /// Maximum payload bytes for a Packed record (fits in a single 256 KiB tile after 8 B tile header + 32 B record header).
        /// </summary>
        public const int MaxPackedPayloadBytes = TileSizeBytes - TileHeaderSize - RecordHeaderSize; // 262,104

        /// <summary>
        /// Maximum payload bytes for a Run record (spans up to 4 whole tiles, each carrying 262,104 payload bytes).
        /// </summary>
        public const int MaxRunPayloadBytes = TilesPerChunk * MaxPackedPayloadBytes; // 1,048,416

        /// <summary>
        /// Default emergency reserve in tiles: 4 tiles for the survivor chunk plus 4 tiles for one extra flush.
        /// </summary>
        public const int DefaultEmergencyReserveTiles = TilesPerChunk * 2;

        public static SpillRecordClass ClassifyRecord(int payloadLength, long maxRecordBytes = SpillStoreOptions.DefaultMaxRecordBytes, long? pageKey = null)
        {
            if (payloadLength < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(payloadLength), payloadLength, "Record payload length cannot be negative.");
            }
            if (payloadLength > maxRecordBytes)
            {
                throw new SpillCapacityException("MaxRecordBytes", payloadLength, maxRecordBytes, pageKey);
            }
            if (payloadLength <= MaxPackedPayloadBytes)
            {
                return SpillRecordClass.Packed;
            }
            if (payloadLength <= MaxRunPayloadBytes)
            {
                return SpillRecordClass.Run;
            }
            return SpillRecordClass.Scatter;
        }

        public static int ComputeTileCount(int payloadLength)
        {
            if (payloadLength < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(payloadLength), payloadLength, "Record payload length cannot be negative.");
            }
            if (payloadLength <= MaxPackedPayloadBytes)
            {
                return 1;
            }
            return (int)(((long)payloadLength + MaxPackedPayloadBytes - 1) / MaxPackedPayloadBytes);
        }

        public static int ComputeRecordFrameBytes(int payloadLength)
        {
            if (payloadLength < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(payloadLength), payloadLength, "Record payload length cannot be negative.");
            }
            return checked(RecordHeaderSize + payloadLength);
        }

        public static long TileOffset(uint tileIndex)
        {
            return (long)tileIndex * TileSizeBytes;
        }
    }
}
