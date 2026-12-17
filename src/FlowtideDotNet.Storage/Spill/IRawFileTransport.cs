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
using System.Numerics;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Low-level raw positional file transport for the spill store.
    /// Implementations must pin their OS handle for the full duration of every transfer so
    /// <see cref="BeginRetire"/> / <see cref="Dispose"/> never close a descriptor underneath an in-flight call.
    /// </summary>
    internal interface IRawFileTransport : IDisposable
    {
        int Alignment { get; }
        long Length { get; }
        bool RequiresAlignedTransfers { get; }
        bool SupportsOverlappedAsyncReads { get; }
        bool SupportsOverlappedAsyncWrites { get; }
        bool IsRetired { get; }

        int ReadAt(long offset, Span<byte> destination);
        int WriteAt(long offset, ReadOnlySpan<byte> source);
        ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default);
        ValueTask<int> WriteAtAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default);
        void SetLength(long length);

        /// <summary>
        /// Acquires a transfer-scoped handle reference so multi-retry exact transfers cannot be retired mid-record.
        /// </summary>
        void EnterTransfer();

        /// <summary>
        /// Releases a transfer-scoped handle reference acquired via <see cref="EnterTransfer"/>.
        /// </summary>
        void ExitTransfer();

        /// <summary>
        /// Positional read using an already-admitted <see cref="EnterTransfer"/> reference so retries finish even after <see cref="BeginRetire"/>.
        /// </summary>
        int ReadAtInTransfer(long offset, Span<byte> destination);

        /// <summary>
        /// Positional write using an already-admitted <see cref="EnterTransfer"/> reference so retries finish even after <see cref="BeginRetire"/>.
        /// </summary>
        int WriteAtInTransfer(long offset, ReadOnlySpan<byte> source);

        /// <summary>
        /// Async positional read using an already-admitted <see cref="EnterTransfer"/> reference so retries finish even after <see cref="BeginRetire"/>.
        /// </summary>
        ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default);

        /// <summary>
        /// Async positional write using an already-admitted <see cref="EnterTransfer"/> reference so retries finish even after <see cref="BeginRetire"/>.
        /// </summary>
        ValueTask<int> WriteAtAsyncInTransfer(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default);

        /// <summary>
        /// Marks the transport as retiring. New calls fail with <see cref="ObjectDisposedException"/>,
        /// while in-flight calls finish and the last one out closes the underlying OS handle.
        /// </summary>
        void BeginRetire();
    }

    internal static class RawTransferHelper
    {
        public const int MaxNoProgressRetries = 8;
        public static long AlignDown(long value, int alignment)
        {
            ValidateAlignment(alignment);
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value));
            }
            long mask = alignment - 1L;
            return value & ~mask;
        }

        public static long AlignUp(long value, int alignment)
        {
            ValidateAlignment(alignment);
            if (value < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value));
            }
            long mask = alignment - 1L;
            return checked((value + mask) & ~mask);
        }

        public static int AlignUpInt(int value, int alignment)
        {
            long aligned = AlignUp(value, alignment);
            if (aligned > int.MaxValue)
            {
                throw new OverflowException($"Aligned size {aligned} exceeds Int32.MaxValue.");
            }
            return (int)aligned;
        }

        public static void ValidateAlignment(int alignment)
        {
            if (alignment <= 0 || !BitOperations.IsPow2((uint)alignment))
            {
                throw new ArgumentOutOfRangeException(nameof(alignment), alignment, "Alignment must be a positive power of two.");
            }
        }

        public static void ReadExact(IRawFileTransport transport, long offset, Span<byte> destination)
        {
            if (offset < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(offset));
            }
            if (destination.IsEmpty)
            {
                return;
            }
            _ = checked(offset + destination.Length);
            bool aligned = transport.RequiresAlignedTransfers;
            int alignment = transport.Alignment;

            transport.EnterTransfer();
            try
            {
                int total = 0;
                int noProgressRetries = 0;
                while (total < destination.Length)
                {
                    int remaining = destination.Length - total;
                    long currentOffset = checked(offset + total);
                    int read = transport.ReadAtInTransfer(currentOffset, destination.Slice(total));
                    if (read == 0)
                    {
                        throw new EndOfStreamException(
                            $"Unexpected end of spill file at offset {currentOffset} while reading {destination.Length} bytes (read {total} bytes).");
                    }
                    if (read < 0 || read > remaining)
                    {
                        throw new IOException(
                            $"Invalid transport read count {read} (remaining {remaining}) at offset {currentOffset}.");
                    }
                    if (read == remaining)
                    {
                        total += read;
                        break;
                    }
                    if (aligned)
                    {
                        int alignedStep = (int)AlignDown(read, alignment);
                        if (alignedStep > 0)
                        {
                            total += alignedStep;
                            noProgressRetries = 0;
                        }
                        else if (++noProgressRetries > MaxNoProgressRetries)
                        {
                            throw new IOException(
                                $"Aligned read made no aligned progress after {MaxNoProgressRetries} retries at offset {currentOffset} (last short read {read} B, alignment {alignment} B).");
                        }
                    }
                    else
                    {
                        total += read;
                    }
                }
            }
            finally
            {
                transport.ExitTransfer();
            }
        }

        public static void WriteExact(IRawFileTransport transport, long offset, ReadOnlySpan<byte> source)
        {
            if (offset < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(offset));
            }
            if (source.IsEmpty)
            {
                return;
            }
            _ = checked(offset + source.Length);
            bool aligned = transport.RequiresAlignedTransfers;
            int alignment = transport.Alignment;

            transport.EnterTransfer();
            try
            {
                int total = 0;
                int noProgressRetries = 0;
                while (total < source.Length)
                {
                    int remaining = source.Length - total;
                    long currentOffset = checked(offset + total);
                    int written = transport.WriteAtInTransfer(currentOffset, source.Slice(total));
                    if (written == 0)
                    {
                        throw new IOException(
                            $"Short zero-byte write to spill file at offset {currentOffset} while writing {source.Length} bytes (wrote {total} bytes).");
                    }
                    if (written < 0 || written > remaining)
                    {
                        throw new IOException(
                            $"Invalid transport write count {written} (remaining {remaining}) at offset {currentOffset}.");
                    }
                    if (written == remaining)
                    {
                        total += written;
                        break;
                    }
                    if (aligned)
                    {
                        int alignedStep = (int)AlignDown(written, alignment);
                        if (alignedStep > 0)
                        {
                            total += alignedStep;
                            noProgressRetries = 0;
                        }
                        else if (++noProgressRetries > MaxNoProgressRetries)
                        {
                            throw new IOException(
                                $"Aligned write made no aligned progress after {MaxNoProgressRetries} retries at offset {currentOffset} (last short write {written} B, alignment {alignment} B).");
                        }
                    }
                    else
                    {
                        total += written;
                    }
                }
            }
            finally
            {
                transport.ExitTransfer();
            }
        }

        public static async ValueTask ReadExactAsync(
            IRawFileTransport transport,
            long offset,
            Memory<byte> destination,
            CancellationToken cancellationToken = default)
        {
            if (offset < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(offset));
            }
            if (destination.IsEmpty)
            {
                return;
            }
            _ = checked(offset + destination.Length);
            bool aligned = transport.RequiresAlignedTransfers;
            int alignment = transport.Alignment;

            transport.EnterTransfer();
            try
            {
                int total = 0;
                int noProgressRetries = 0;
                while (total < destination.Length)
                {
                    int remaining = destination.Length - total;
                    long currentOffset = checked(offset + total);
                    int read = await transport.ReadAtAsyncInTransfer(currentOffset, destination.Slice(total), cancellationToken).ConfigureAwait(false);
                    if (read == 0)
                    {
                        throw new EndOfStreamException(
                            $"Unexpected end of spill file at offset {currentOffset} while reading {destination.Length} bytes (read {total} bytes).");
                    }
                    if (read < 0 || read > remaining)
                    {
                        throw new IOException(
                            $"Invalid transport async read count {read} (remaining {remaining}) at offset {currentOffset}.");
                    }
                    if (read == remaining)
                    {
                        total += read;
                        break;
                    }
                    if (aligned)
                    {
                        int alignedStep = (int)AlignDown(read, alignment);
                        if (alignedStep > 0)
                        {
                            total += alignedStep;
                            noProgressRetries = 0;
                        }
                        else if (++noProgressRetries > MaxNoProgressRetries)
                        {
                            throw new IOException(
                                $"Aligned async read made no aligned progress after {MaxNoProgressRetries} retries at offset {currentOffset} (last short read {read} B, alignment {alignment} B).");
                        }
                    }
                    else
                    {
                        total += read;
                    }
                }
            }
            finally
            {
                transport.ExitTransfer();
            }
        }

        public static async ValueTask WriteExactAsync(
            IRawFileTransport transport,
            long offset,
            ReadOnlyMemory<byte> source,
            CancellationToken cancellationToken = default)
        {
            if (offset < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(offset));
            }
            if (source.IsEmpty)
            {
                return;
            }
            _ = checked(offset + source.Length);
            bool aligned = transport.RequiresAlignedTransfers;
            int alignment = transport.Alignment;

            transport.EnterTransfer();
            try
            {
                int total = 0;
                int noProgressRetries = 0;
                while (total < source.Length)
                {
                    int remaining = source.Length - total;
                    long currentOffset = checked(offset + total);
                    int written = await transport.WriteAtAsyncInTransfer(currentOffset, source.Slice(total), cancellationToken).ConfigureAwait(false);
                    if (written == 0)
                    {
                        throw new IOException(
                            $"Short zero-byte async write to spill file at offset {currentOffset} while writing {source.Length} bytes (wrote {total} bytes).");
                    }
                    if (written < 0 || written > remaining)
                    {
                        throw new IOException(
                            $"Invalid transport async write count {written} (remaining {remaining}) at offset {currentOffset}.");
                    }
                    if (written == remaining)
                    {
                        total += written;
                        break;
                    }
                    if (aligned)
                    {
                        int alignedStep = (int)AlignDown(written, alignment);
                        if (alignedStep > 0)
                        {
                            total += alignedStep;
                            noProgressRetries = 0;
                        }
                        else if (++noProgressRetries > MaxNoProgressRetries)
                        {
                            throw new IOException(
                                $"Aligned async write made no aligned progress after {MaxNoProgressRetries} retries at offset {currentOffset} (last short write {written} B, alignment {alignment} B).");
                        }
                    }
                    else
                    {
                        total += written;
                    }
                }
            }
            finally
            {
                transport.ExitTransfer();
            }
        }
    }

    internal static class RawFileTransportFactory
    {
        internal const string DisableWindowsDirectIoSwitchName = "Flowtide.DisableWindowsDirectIo";

        [ThreadStatic]
        private static string? t_disableWindowsDirectIoSwitchNameOverrideForTests;

        internal static string? DisableWindowsDirectIoSwitchNameOverrideForTests
        {
            get => t_disableWindowsDirectIoSwitchNameOverrideForTests;
            set => t_disableWindowsDirectIoSwitchNameOverrideForTests = value;
        }

        public static IRawFileTransport Create(
            string filePath,
            bool enableOverlappedAsyncReads = true,
            bool preferDirectIoOnLinux = true,
            bool preferDirectIoOnWindows = true,
            ILogger? logger = null)
        {
            var dir = Path.GetDirectoryName(filePath);
            if (!string.IsNullOrEmpty(dir))
            {
                Directory.CreateDirectory(dir);
            }

            if (preferDirectIoOnLinux && RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                if (UnixDirectRawFileTransport.TryCreateOrFallback(filePath, out var linuxTransport, enableOverlappedAsyncReads, logger))
                {
                    return linuxTransport;
                }
            }

            string switchName = t_disableWindowsDirectIoSwitchNameOverrideForTests ?? DisableWindowsDirectIoSwitchName;
            bool allowWindowsDirect = preferDirectIoOnWindows &&
                !(AppContext.TryGetSwitch(switchName, out bool disableWinDirect) && disableWinDirect);
            if (allowWindowsDirect && RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                return BufferedRawFileTransport.CreateWindowsDirectOrBuffered(filePath, enableOverlappedAsyncReads, logger: logger);
            }

            return new BufferedRawFileTransport(filePath, enableOverlappedAsyncReads, logger: logger);
        }
    }
}
