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

using Microsoft.Win32.SafeHandles;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Positional buffered file transport for Windows, macOS, and Linux filesystems without O_DIRECT support.
    /// Opens with <see cref="FileOptions.Asynchronous"/> on Windows so synchronous and asynchronous reads execute
    /// concurrently with in-flight flusher writes instead of serializing on a synchronous OS file object.
    /// </summary>
    internal sealed class BufferedRawFileTransport : IRawFileTransport
    {
        private const int RetiringBit = unchecked((int)0x8000_0000);
        private const int ActiveMask = 0x7FFF_FFFF;

        private readonly string _filePath;
        private readonly SafeFileHandle _handle;
        private readonly bool _deleteOnClose;
        private readonly bool _unlinkedOnOpen;
        private readonly bool _supportsOverlapped;
        private int _ioState;
        private int _handlesClosed;

        public BufferedRawFileTransport(string filePath, bool enableOverlappedAsyncReads = true, int alignment = 4096)
        {
            RawTransferHelper.ValidateAlignment(alignment);
            if (alignment > SpillLayout.TileSizeBytes || (SpillLayout.TileSizeBytes % alignment) != 0)
            {
                throw new ArgumentOutOfRangeException(nameof(alignment), alignment, "Alignment must divide TileSizeBytes.");
            }

            _filePath = filePath;
            Alignment = alignment;

            bool isWindows = RuntimeInformation.IsOSPlatform(OSPlatform.Windows);
            _supportsOverlapped = enableOverlappedAsyncReads && isWindows;
            // On Windows, DeleteOnClose keeps the file removed on last handle close without leaking orphans.
            _deleteOnClose = isWindows;
            var options = FileOptions.RandomAccess
                | (_supportsOverlapped ? FileOptions.Asynchronous : FileOptions.None)
                | (_deleteOnClose ? FileOptions.DeleteOnClose : FileOptions.None);

            _handle = File.OpenHandle(filePath, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options);
            if (!_deleteOnClose)
            {
                // Unlink immediately on POSIX so an abrupt crash leaves no orphan spill file and a reused path never truncates this inode.
                try
                {
                    File.Delete(filePath);
                    _unlinkedOnOpen = true;
                }
                catch
                {
                    _unlinkedOnOpen = false;
                }
            }
        }

        /// <summary>
        /// Adopts an already-exclusively-opened POSIX file handle (for example, when Linux O_DIRECT probing falls back
        /// to buffered I/O without recreating the pathname). Takes ownership of <paramref name="preopenedHandle"/>.
        /// </summary>
        internal BufferedRawFileTransport(string filePath, SafeFileHandle preopenedHandle, bool unlinkedOnOpen, int alignment = 4096)
        {
            RawTransferHelper.ValidateAlignment(alignment);
            if (alignment > SpillLayout.TileSizeBytes || (SpillLayout.TileSizeBytes % alignment) != 0)
            {
                throw new ArgumentOutOfRangeException(nameof(alignment), alignment, "Alignment must divide TileSizeBytes.");
            }
            if (preopenedHandle == null || preopenedHandle.IsInvalid)
            {
                throw new ArgumentException("Pre-opened file handle must be valid.", nameof(preopenedHandle));
            }

            _filePath = filePath;
            Alignment = alignment;
            _supportsOverlapped = false;
            _deleteOnClose = false;
            _unlinkedOnOpen = unlinkedOnOpen;
            _handle = preopenedHandle;
        }

        public int Alignment { get; }

        public bool RequiresAlignedTransfers => false;

        public bool SupportsOverlappedAsyncReads => _supportsOverlapped;

        public bool IsRetired => (Volatile.Read(ref _ioState) & RetiringBit) != 0;

        internal int ActiveOperationsForTests => Volatile.Read(ref _ioState) & ActiveMask;

        internal bool IsClosedForTests => Volatile.Read(ref _handlesClosed) != 0;

        public long Length
        {
            get
            {
                EnterIo();
                try
                {
                    return RandomAccess.GetLength(_handle);
                }
                finally
                {
                    ExitIo();
                }
            }
        }

        public int ReadAt(long offset, Span<byte> destination)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            EnterIo();
            try
            {
                return RandomAccess.Read(_handle, destination, offset);
            }
            finally
            {
                ExitIo();
            }
        }

        public int WriteAt(long offset, ReadOnlySpan<byte> source)
        {
            if (source.IsEmpty)
            {
                return 0;
            }
            EnterIo();
            try
            {
                RandomAccess.Write(_handle, source, offset);
                return source.Length;
            }
            finally
            {
                ExitIo();
            }
        }

        public async ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            EnterIo();
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                return await RandomAccess.ReadAsync(_handle, destination, offset, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                ExitIo();
            }
        }

        public void SetLength(long length)
        {
            if (length < 0)
            {
                throw new ArgumentOutOfRangeException(nameof(length));
            }
            EnterIo();
            try
            {
                RandomAccess.SetLength(_handle, length);
            }
            finally
            {
                ExitIo();
            }
        }

        public void EnterTransfer() => EnterIo();

        public void ExitTransfer() => ExitIo();

        public int ReadAtInTransfer(long offset, Span<byte> destination)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            AssertInTransfer();
            return RandomAccess.Read(_handle, destination, offset);
        }

        public int WriteAtInTransfer(long offset, ReadOnlySpan<byte> source)
        {
            if (source.IsEmpty)
            {
                return 0;
            }
            AssertInTransfer();
            RandomAccess.Write(_handle, source, offset);
            return source.Length;
        }

        public async ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            AssertInTransfer();
            cancellationToken.ThrowIfCancellationRequested();
            return await RandomAccess.ReadAsync(_handle, destination, offset, cancellationToken).ConfigureAwait(false);
        }

        private void AssertInTransfer()
        {
            if ((Volatile.Read(ref _ioState) & ActiveMask) == 0 || Volatile.Read(ref _handlesClosed) != 0)
            {
                throw new InvalidOperationException("In-transfer I/O called without an active EnterTransfer reference.");
            }
        }

        public void BeginRetire()
        {
            while (true)
            {
                int current = Volatile.Read(ref _ioState);
                if ((current & RetiringBit) != 0)
                {
                    return;
                }
                int updated = current | RetiringBit;
                if (Interlocked.CompareExchange(ref _ioState, updated, current) == current)
                {
                    if ((current & ActiveMask) == 0)
                    {
                        CloseHandlesOnce();
                    }
                    return;
                }
            }
        }

        public void Dispose()
        {
            BeginRetire();
        }

        private void EnterIo()
        {
            while (true)
            {
                int current = Volatile.Read(ref _ioState);
                if ((current & RetiringBit) != 0)
                {
                    throw new ObjectDisposedException(nameof(BufferedRawFileTransport));
                }
                int active = current & ActiveMask;
                if (active == ActiveMask)
                {
                    throw new OverflowException("Too many concurrent raw file transport operations.");
                }
                if (Interlocked.CompareExchange(ref _ioState, current + 1, current) == current)
                {
                    return;
                }
            }
        }

        private void ExitIo()
        {
            int after = Interlocked.Decrement(ref _ioState);
            if (after == RetiringBit)
            {
                CloseHandlesOnce();
            }
        }

        private void CloseHandlesOnce()
        {
            if (Interlocked.Exchange(ref _handlesClosed, 1) != 0)
            {
                return;
            }
            try
            {
                _handle.Dispose();
            }
            finally
            {
                if (!_deleteOnClose && !_unlinkedOnOpen)
                {
                    try
                    {
                        if (File.Exists(_filePath))
                        {
                            File.Delete(_filePath);
                        }
                    }
                    catch
                    {
                        // Best-effort cleanup of temp spill file on POSIX.
                    }
                }
            }
        }
    }
}
