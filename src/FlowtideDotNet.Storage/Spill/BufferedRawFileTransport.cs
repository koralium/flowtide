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
using Microsoft.Win32.SafeHandles;
using System.Buffers;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>Positional buffered or Windows direct-I/O file transport with overlapped async support on Windows.</summary>
    internal sealed class BufferedRawFileTransport : IRawFileTransport
    {
        private const int RetiringBit = unchecked((int)0x8000_0000);
        private const int ActiveMask = 0x7FFF_FFFF;
        private const FileOptions FileFlagNoBuffering = (FileOptions)0x20000000;
        private const int HResultErrorAccessDenied = unchecked((int)0x80070005);
        private const int HResultErrorSharingViolation = unchecked((int)0x80070020);
        private const int HResultErrorHandleDiskFull = unchecked((int)0x80070027);
        private const int HResultErrorFileExists = unchecked((int)0x80070050);
        private const int HResultErrorDiskFull = unchecked((int)0x80070070);
        private const int HResultErrorAlreadyExists = unchecked((int)0x800700B7);

        [ThreadStatic]
        private static Func<string, int, Exception?>? t_openDirectIoHookForTests;

        [ThreadStatic]
        private static Action<BufferedRawFileTransport>? t_probeDirectIoHookForTests;

        [ThreadStatic]
        private static Func<string, int, Exception?>? t_fallbackOpenHookForTests;

        /// <summary>Optional thread-local test seam simulating pre-open Windows direct-I/O rejection.</summary>
        internal static Func<string, int, Exception?>? OpenDirectIoHookForTests
        {
            get => t_openDirectIoHookForTests;
            set => t_openDirectIoHookForTests = value;
        }

        /// <summary>Optional thread-local test seam invoked after direct open inside the alignment probe.</summary>
        internal static Action<BufferedRawFileTransport>? ProbeDirectIoHookForTests
        {
            get => t_probeDirectIoHookForTests;
            set => t_probeDirectIoHookForTests = value;
        }

        /// <summary>Optional thread-local test seam simulating transient post-open fallback open failures.</summary>
        internal static Func<string, int, Exception?>? FallbackOpenHookForTests
        {
            get => t_fallbackOpenHookForTests;
            set => t_fallbackOpenHookForTests = value;
        }

        private readonly string _filePath;
        private readonly SafeFileHandle _handle;
        private readonly bool _deleteOnClose;
        private readonly bool _unlinkedOnOpen;
        private readonly bool _supportsOverlapped;
        private readonly bool _requiresAlignedTransfers;
        private readonly ILinuxAsyncIoBackend? _linuxAsyncBackend;
        private bool _backendHandleRefAdded;
        private int _ioState;
        private int _handlesClosed;

        public BufferedRawFileTransport(string filePath, bool enableOverlappedAsyncReads = true, int alignment = 4096, bool directIo = false, ILogger? logger = null)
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
            bool noBuffering = isWindows && directIo;
            _requiresAlignedTransfers = noBuffering;
            var options = FileOptions.RandomAccess
                | (_supportsOverlapped ? FileOptions.Asynchronous : FileOptions.None)
                | (_deleteOnClose ? FileOptions.DeleteOnClose : FileOptions.None)
                | (noBuffering ? FileFlagNoBuffering : FileOptions.None);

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
            if (enableOverlappedAsyncReads && RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                bool addedRef = false;
                try
                {
                    _handle.DangerousAddRef(ref addedRef);
                    _linuxAsyncBackend = LinuxAsyncIoFactory.Create((int)_handle.DangerousGetHandle(), filePath, isDirectIo: false, logger);
                    if (_linuxAsyncBackend != null)
                    {
                        _backendHandleRefAdded = addedRef;
                        addedRef = false;
                    }
                }
                catch
                {
                    if (addedRef)
                    {
                        addedRef = false;
                        _handle.DangerousRelease();
                    }
                    _handle.Dispose();
                    if (!_deleteOnClose && !_unlinkedOnOpen)
                    {
                        try
                        {
                            if (File.Exists(_filePath))
                            {
                                File.Delete(_filePath);
                            }
                        }
                        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
                        {
                            // Best-effort cleanup of temp spill file on POSIX.
                        }
                    }
                    throw;
                }
                finally
                {
                    if (addedRef)
                    {
                        _handle.DangerousRelease();
                    }
                }
            }
        }

        /// <summary>
        /// Adopts an already-exclusively-opened POSIX file handle (for example, when Linux O_DIRECT probing falls back
        /// to buffered I/O without recreating the pathname). Takes ownership of <paramref name="preopenedHandle"/>.
        /// </summary>
        internal BufferedRawFileTransport(
            string filePath,
            SafeFileHandle preopenedHandle,
            bool unlinkedOnOpen,
            int alignment = 4096,
            bool enableOverlappedAsyncReads = true,
            ILogger? logger = null)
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
            _requiresAlignedTransfers = false;
            _deleteOnClose = false;
            _unlinkedOnOpen = unlinkedOnOpen;
            _handle = preopenedHandle;
            if (enableOverlappedAsyncReads && RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                bool addedRef = false;
                try
                {
                    _handle.DangerousAddRef(ref addedRef);
                    _linuxAsyncBackend = LinuxAsyncIoFactory.Create((int)_handle.DangerousGetHandle(), filePath, isDirectIo: false, logger);
                    if (_linuxAsyncBackend != null)
                    {
                        _backendHandleRefAdded = addedRef;
                        addedRef = false;
                    }
                }
                finally
                {
                    if (addedRef)
                    {
                        _handle.DangerousRelease();
                    }
                }
            }
        }

        /// <summary>Opens a Windows direct-I/O transport with an aligned probe, falling back cleanly to buffered I/O.</summary>
        internal static BufferedRawFileTransport CreateWindowsDirectOrBuffered(
            string filePath,
            bool enableOverlappedAsyncReads = true,
            int alignment = 4096,
            ILogger? logger = null)
        {
            bool directOpened = false;
            if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                BufferedRawFileTransport? direct = null;
                try
                {
                    var hook = OpenDirectIoHookForTests;
                    if (hook != null)
                    {
                        var injected = hook(filePath, alignment);
                        if (injected != null)
                        {
                            throw injected;
                        }
                    }

                    direct = new BufferedRawFileTransport(filePath, enableOverlappedAsyncReads, alignment, directIo: true);
                    directOpened = true;
                    direct.ProbeDirectIoSupport();
                    return direct;
                }
                catch (Exception ex) when (IsWindowsDirectFallbackException(ex))
                {
                    direct?.Dispose();
                    logger?.LogWarning(ex, "Windows FILE_FLAG_NO_BUFFERING unavailable for spill file '{Path}'; falling back to buffered overlapped I/O.", filePath);
                }
                catch
                {
                    direct?.Dispose();
                    throw;
                }
            }

            if (!directOpened)
            {
                return new BufferedRawFileTransport(filePath, enableOverlappedAsyncReads, alignment, directIo: false);
            }

            // After closing a DeleteOnClose handle, a Windows filter driver can briefly leave the path delete-pending.
            ReadOnlySpan<int> retryDelaysMs = stackalloc int[] { 5, 10, 20, 40, 80, 100, 100, 100 };
            for (int attempt = 0; ; attempt++)
            {
                try
                {
                    var fallbackHook = FallbackOpenHookForTests;
                    if (fallbackHook != null)
                    {
                        var injected = fallbackHook(filePath, attempt);
                        if (injected != null)
                        {
                            throw injected;
                        }
                    }
                    return new BufferedRawFileTransport(filePath, enableOverlappedAsyncReads, alignment, directIo: false);
                }
                catch (Exception ex) when (attempt < retryDelaysMs.Length && IsTransientDeletePendingException(ex))
                {
                    Thread.Sleep(retryDelaysMs[attempt]);
                }
            }
        }

        private static bool IsWindowsDirectFallbackException(Exception ex)
        {
            if (ex is IOException ioEx)
            {
                if (ioEx.HResult == HResultErrorFileExists ||
                    ioEx.HResult == HResultErrorAlreadyExists ||
                    ioEx.HResult == HResultErrorDiskFull ||
                    ioEx.HResult == HResultErrorHandleDiskFull)
                {
                    return false;
                }
                return true;
            }
            return ex is UnauthorizedAccessException or ArgumentException or NotSupportedException;
        }

        private static bool IsTransientDeletePendingException(Exception ex)
        {
            if (ex is UnauthorizedAccessException)
            {
                return true;
            }
            if (ex is IOException ioEx)
            {
                return ioEx.HResult == HResultErrorAccessDenied || ioEx.HResult == HResultErrorSharingViolation;
            }
            return false;
        }

        private unsafe void ProbeDirectIoSupport()
        {
            ProbeDirectIoHookForTests?.Invoke(this);
            void* probePtr = NativeMemory.AlignedAlloc((nuint)Alignment, (nuint)Alignment);
            try
            {
                NativeMemory.Clear(probePtr, (nuint)Alignment);
                var probeSpan = new Span<byte>(probePtr, Alignment);
                WriteAt(0, probeSpan);
                int read = ReadAt(0, probeSpan);
                if (read != Alignment)
                {
                    throw new IOException($"Direct I/O alignment probe read {read} bytes instead of {Alignment}.");
                }
                SetLength(0);
            }
            finally
            {
                NativeMemory.AlignedFree(probePtr);
            }
        }

        public int Alignment { get; }

        public bool RequiresAlignedTransfers => _requiresAlignedTransfers;

        public bool SupportsOverlappedAsyncReads => _supportsOverlapped || _linuxAsyncBackend != null;

        public bool SupportsOverlappedAsyncWrites => _supportsOverlapped || _linuxAsyncBackend != null;

        internal LinuxAsyncIoBackendKind LinuxAsyncBackendKind => _linuxAsyncBackend?.Kind ?? LinuxAsyncIoBackendKind.None;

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
            if (_requiresAlignedTransfers)
            {
                ValidateDirectTransfer(offset, destination.Length);
                ValidateSpanAlignment(destination);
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
            if (_requiresAlignedTransfers)
            {
                ValidateDirectTransfer(offset, source.Length);
                ValidateSpanAlignment(source);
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

        public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            if (destination.IsEmpty)
            {
                return ValueTask.FromResult(0);
            }
            try
            {
                if (_requiresAlignedTransfers)
                {
                    ValidateDirectTransfer(offset, destination.Length);
                    ValidateMemoryAlignment(destination);
                }
                EnterIo();
            }
            catch (Exception ex)
            {
                return ValueTask.FromException<int>(ex);
            }

            if (_linuxAsyncBackend != null)
            {
                return ReadAtLinuxCoreAsync(offset, destination, cancellationToken);
            }
            return ReadAtRandomAccessCoreAsync(offset, destination, cancellationToken);
        }

        private async ValueTask<int> ReadAtRandomAccessCoreAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken)
        {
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

        private async ValueTask<int> ReadAtLinuxCoreAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken)
        {
            try
            {
                if (offset < 0)
                {
                    throw new ArgumentOutOfRangeException(nameof(offset));
                }
                cancellationToken.ThrowIfCancellationRequested();
                MemoryHandle pin = destination.Pin();
                return await _linuxAsyncBackend!.ReadAtAsync(offset, pin, destination.Length, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                ExitIo();
            }
        }

        public ValueTask<int> WriteAtAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
        {
            if (source.IsEmpty)
            {
                return ValueTask.FromResult(0);
            }
            try
            {
                if (_requiresAlignedTransfers)
                {
                    ValidateDirectTransfer(offset, source.Length);
                    ValidateMemoryAlignment(source);
                }
                EnterIo();
            }
            catch (Exception ex)
            {
                return ValueTask.FromException<int>(ex);
            }

            if (_linuxAsyncBackend != null)
            {
                return WriteAtLinuxCoreAsync(offset, source, cancellationToken);
            }
            return WriteAtRandomAccessCoreAsync(offset, source, cancellationToken);
        }

        private async ValueTask<int> WriteAtRandomAccessCoreAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken)
        {
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                await RandomAccess.WriteAsync(_handle, source, offset, cancellationToken).ConfigureAwait(false);
                return source.Length;
            }
            finally
            {
                ExitIo();
            }
        }

        private async ValueTask<int> WriteAtLinuxCoreAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken)
        {
            try
            {
                if (offset < 0)
                {
                    throw new ArgumentOutOfRangeException(nameof(offset));
                }
                cancellationToken.ThrowIfCancellationRequested();
                MemoryHandle pin = source.Pin();
                return await _linuxAsyncBackend!.WriteAtAsync(offset, pin, source.Length, cancellationToken).ConfigureAwait(false);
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
            if (_requiresAlignedTransfers && (length & (Alignment - 1L)) != 0)
            {
                throw new ArgumentOutOfRangeException(nameof(length), length, $"Direct I/O length must be non-negative and aligned to {Alignment} bytes.");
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
            if (_requiresAlignedTransfers)
            {
                ValidateDirectTransfer(offset, destination.Length);
                ValidateSpanAlignment(destination);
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
            if (_requiresAlignedTransfers)
            {
                ValidateDirectTransfer(offset, source.Length);
                ValidateSpanAlignment(source);
            }
            AssertInTransfer();
            RandomAccess.Write(_handle, source, offset);
            return source.Length;
        }

        public ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            if (destination.IsEmpty)
            {
                return ValueTask.FromResult(0);
            }
            try
            {
                if (_requiresAlignedTransfers)
                {
                    ValidateDirectTransfer(offset, destination.Length);
                    ValidateMemoryAlignment(destination);
                }
                AssertInTransfer();
                if (cancellationToken.IsCancellationRequested)
                {
                    return ValueTask.FromCanceled<int>(cancellationToken);
                }
                if (_linuxAsyncBackend != null)
                {
                    if (offset < 0)
                    {
                        throw new ArgumentOutOfRangeException(nameof(offset));
                    }
                    MemoryHandle pin = destination.Pin();
                    return _linuxAsyncBackend.ReadAtAsync(offset, pin, destination.Length, cancellationToken);
                }
                return RandomAccess.ReadAsync(_handle, destination, offset, cancellationToken);
            }
            catch (Exception ex)
            {
                return ValueTask.FromException<int>(ex);
            }
        }

        public ValueTask<int> WriteAtAsyncInTransfer(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
        {
            if (source.IsEmpty)
            {
                return ValueTask.FromResult(0);
            }
            try
            {
                if (_requiresAlignedTransfers)
                {
                    ValidateDirectTransfer(offset, source.Length);
                    ValidateMemoryAlignment(source);
                }
                AssertInTransfer();
                if (cancellationToken.IsCancellationRequested)
                {
                    return ValueTask.FromCanceled<int>(cancellationToken);
                }
                if (_linuxAsyncBackend != null)
                {
                    if (offset < 0)
                    {
                        throw new ArgumentOutOfRangeException(nameof(offset));
                    }
                    MemoryHandle pin = source.Pin();
                    return _linuxAsyncBackend.WriteAtAsync(offset, pin, source.Length, cancellationToken);
                }
                ValueTask writeTask = RandomAccess.WriteAsync(_handle, source, offset, cancellationToken);
                if (writeTask.IsCompletedSuccessfully)
                {
                    writeTask.GetAwaiter().GetResult();
                    return ValueTask.FromResult(source.Length);
                }
                return AwaitWriteLengthAsync(writeTask, source.Length);
            }
            catch (Exception ex)
            {
                return ValueTask.FromException<int>(ex);
            }
        }

        private static async ValueTask<int> AwaitWriteLengthAsync(ValueTask writeTask, int length)
        {
            await writeTask.ConfigureAwait(false);
            return length;
        }

        private void ValidateDirectTransfer(long offset, int length)
        {
            long mask = Alignment - 1L;
            if (offset < 0 || (offset & mask) != 0)
            {
                throw new ArgumentException($"Direct I/O offset {offset} must be non-negative and aligned to {Alignment} bytes.", nameof(offset));
            }
            if (length < 0 || (length & (Alignment - 1)) != 0)
            {
                throw new ArgumentException($"Direct I/O transfer length {length} must be aligned to {Alignment} bytes.", nameof(length));
            }
        }

        private void ValidateMemoryAlignment(ReadOnlyMemory<byte> memory)
        {
            ValidateSpanAlignment(memory.Span);
        }

        private unsafe void ValidateSpanAlignment(ReadOnlySpan<byte> span)
        {
            fixed (byte* ptr = span)
            {
                nuint mask = (nuint)(Alignment - 1);
                if (((nuint)ptr & mask) != 0)
                {
                    throw new ArgumentException($"Direct I/O buffer address 0x{((nuint)ptr):X} must be aligned to {Alignment} bytes.");
                }
            }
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
                _linuxAsyncBackend?.Dispose();
            }
            finally
            {
                if (_backendHandleRefAdded)
                {
                    _backendHandleRefAdded = false;
                    _handle.DangerousRelease();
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
}
