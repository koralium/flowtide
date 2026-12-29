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
using System.Buffers.Binary;
using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Numerics;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>
    /// Linux O_DIRECT raw positional transport with STATX_DIOALIGN discovery, EINTR retry,
    /// alignment validation, and reference-counted handle retirement.
    /// </summary>
    internal sealed class UnixDirectRawFileTransport : IRawFileTransport
    {
        private const int O_RDWR = 0x0002;
        private const int O_CREAT = 0x0040;
        private const int O_EXCL = 0x0080;
        private const int O_CLOEXEC = 0x80000;
        private const int F_GETFL = 3;
        private const int F_SETFL = 4;
        private const uint S_IRUSR = 0x100;
        private const uint S_IWUSR = 0x80;
        private const int _SC_PAGESIZE = 30;
        private const int AT_EMPTY_PATH = 0x1000;
        private const uint STATX_DIOALIGN = 0x0000_2000u;
        private const int StatxBufferBytes = 256;
        private const int StatxOffsetMask = 0;
        private const int StatxOffsetDioMemAlign = 152;
        private const int StatxOffsetDioOffsetAlign = 156;
        private const int SEEK_END = 2;

        private const int RetiringBit = unchecked((int)0x8000_0000);
        private const int ActiveMask = 0x7FFF_FFFF;

        static UnixDirectRawFileTransport()
        {
            LinuxNativeIo.EnsureLibcResolverRegistered();
        }

        private readonly string _filePath;
        private readonly int _fd;
        private readonly bool _unlinkedOnOpen;
        private readonly ILinuxAsyncIoBackend? _asyncBackend;
        private int _ioState;
        private int _fdClosed;

        private UnixDirectRawFileTransport(string filePath, int fd, int alignment, bool unlinkedOnOpen, ILinuxAsyncIoBackend? asyncBackend)
        {
            _filePath = filePath;
            _fd = fd;
            Alignment = alignment;
            _unlinkedOnOpen = unlinkedOnOpen;
            _asyncBackend = asyncBackend;
        }

        public int Alignment { get; }

        public bool RequiresAlignedTransfers => true;

        public bool SupportsOverlappedAsyncReads => _asyncBackend != null;

        public bool SupportsOverlappedAsyncWrites => _asyncBackend != null;

        internal LinuxAsyncIoBackendKind AsyncBackendKind => _asyncBackend?.Kind ?? LinuxAsyncIoBackendKind.None;

        public bool IsRetired => (Volatile.Read(ref _ioState) & RetiringBit) != 0;

        internal bool IsClosedForTests => Volatile.Read(ref _fdClosed) != 0;

        public long Length
        {
            get
            {
                EnterIo();
                try
                {
                    long len = lseek(_fd, 0, SEEK_END);
                    if (len < 0)
                    {
                        ThrowErrno("lseek");
                    }
                    return len;
                }
                finally
                {
                    ExitIo();
                }
            }
        }

        internal static bool IsSupportedLinuxArchitecture(bool is64BitProcess, Architecture architecture, out int oDirectFlag)
        {
            if (!is64BitProcess)
            {
                oDirectFlag = 0;
                return false;
            }
            if (architecture == Architecture.X64)
            {
                oDirectFlag = 0x4000;
                return true;
            }
            if (architecture == Architecture.Arm64)
            {
                oDirectFlag = 0x10000;
                return true;
            }
            oDirectFlag = 0;
            return false;
        }

        internal static int ResolveDirectAlignment(bool statxSucceeded, uint statxMask, uint dioMemAlign, uint dioOffsetAlign, long sysconfPageSize)
        {
            if (statxSucceeded && (statxMask & STATX_DIOALIGN) != 0)
            {
                if (dioMemAlign == 0 || dioOffsetAlign == 0)
                {
                    return 0;
                }
                uint required = Math.Max(dioMemAlign, dioOffsetAlign);
                if (required > SpillLayout.TileSizeBytes || !BitOperations.IsPow2(required))
                {
                    return 0;
                }
                return (int)required;
            }

            if (sysconfPageSize <= 0 || sysconfPageSize > SpillLayout.TileSizeBytes || !BitOperations.IsPow2((ulong)sysconfPageSize))
            {
                return 0;
            }
            return (int)Math.Max(4096L, sysconfPageSize);
        }

        internal delegate int EnableDirectIoTestDelegate(int fd, int targetFlags, out int errno);

        [ThreadStatic]
        private static EnableDirectIoTestDelegate? t_enableDirectIoHookForTests;

        [ThreadStatic]
        private static Func<int, int, long, long, int>? t_fallocateHookForTests;

        /// <summary>Optional thread-local test seam for simulating O_DIRECT rejection (e.g., EINVAL on pre-6.6 tmpfs).</summary>
        internal static EnableDirectIoTestDelegate? EnableDirectIoHookForTests
        {
            get => t_enableDirectIoHookForTests;
            set => t_enableDirectIoHookForTests = value;
        }

        /// <summary>Optional thread-local test seam returning 0 or a positive errno to simulate fallocate outcomes.</summary>
        internal static Func<int, int, long, long, int>? FallocateHookForTests
        {
            get => t_fallocateHookForTests;
            set => t_fallocateHookForTests = value;
        }

        public static bool TryCreate(
            string filePath,
            [NotNullWhen(true)] out UnixDirectRawFileTransport? transport,
            bool enableOverlappedAsyncReads = true,
            ILogger? logger = null)
        {
            if (TryCreateInternal(filePath, allowBufferedFallback: false, enableOverlappedAsyncReads, logger, out var created) &&
                created is UnixDirectRawFileTransport direct)
            {
                transport = direct;
                return true;
            }
            transport = null;
            return false;
        }

        /// <summary>
        /// Creates the spill file exclusively once on Linux, unlinks it immediately, and enables O_DIRECT via fcntl(F_SETFL).
        /// If the filesystem rejects O_DIRECT (EINVAL/EOPNOTSUPP) or reports invalid alignment, adopts the same exclusively-owned
        /// file descriptor directly into <see cref="BufferedRawFileTransport"/> without reopening the pathname (F54/F62/F68).
        /// </summary>
        internal static bool TryCreateOrFallback(
            string filePath,
            [NotNullWhen(true)] out IRawFileTransport? transport,
            bool enableOverlappedAsyncReads = true,
            ILogger? logger = null)
        {
            return TryCreateInternal(filePath, allowBufferedFallback: true, enableOverlappedAsyncReads, logger, out transport);
        }

        private static bool TryCreateInternal(
            string filePath,
            bool allowBufferedFallback,
            bool enableOverlappedAsyncReads,
            ILogger? logger,
            [NotNullWhen(true)] out IRawFileTransport? transport)
        {
            transport = null;
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                return false;
            }
            if (!IsSupportedLinuxArchitecture(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out int oDirectFlag))
            {
                return false;
            }

            // Create the file exclusively once WITHOUT O_DIRECT so an O_DIRECT rejection never leaves behind an unowned pathname
            // and pre-existing files always fail immediately with EEXIST without being truncated or unlinked.
            int baseFlags = O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC;
            int fd;
            try
            {
                while (true)
                {
                    fd = open(filePath, baseFlags, S_IRUSR | S_IWUSR);
                    if (fd >= 0)
                    {
                        break;
                    }
                    int errno = Marshal.GetLastWin32Error();
                    if (errno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    throw new IOException($"Failed to open spill file '{filePath}' (errno={errno}): {new Win32Exception(errno).Message}", errno);
                }
            }
            catch (DllNotFoundException)
            {
                return false;
            }

            // Unlink immediately on open so a crash or O_DIRECT probe rejection never leaves an orphan file on disk.
            bool unlinkedOnOpen = TryUnlink(filePath);
            ILinuxAsyncIoBackend? asyncBackend = null;
            try
            {
                int curFlags = fcntl(fd, F_GETFL, 0);
                if (curFlags < 0)
                {
                    int getErrno = Marshal.GetLastWin32Error();
                    throw new IOException($"Linux fcntl(F_GETFL) failed on '{filePath}' (errno={getErrno}): {new Win32Exception(getErrno).Message}", getErrno);
                }

                int setRc;
                int setErrno = 0;
                var hook = EnableDirectIoHookForTests;
                if (hook != null)
                {
                    setRc = hook(fd, curFlags | oDirectFlag, out setErrno);
                }
                else
                {
                    setRc = fcntl(fd, F_SETFL, curFlags | oDirectFlag);
                    if (setRc < 0)
                    {
                        setErrno = Marshal.GetLastWin32Error();
                    }
                }

                if (setRc == 0)
                {
                    int alignment = DiscoverDirectAlignment(fd);
                    if (alignment > 0 && alignment <= SpillLayout.TileSizeBytes && BitOperations.IsPow2((uint)alignment))
                    {
                        asyncBackend = enableOverlappedAsyncReads
                            ? LinuxAsyncIoFactory.Create(fd, filePath, isDirectIo: true, logger)
                            : null;
                        transport = new UnixDirectRawFileTransport(filePath, fd, alignment, unlinkedOnOpen, asyncBackend);
                        fd = -1;
                        asyncBackend = null;
                        return true;
                    }

                    // O_DIRECT accepted but reported alignment is unsupported/invalid: restore buffered flags and adopt fd.
                    if (allowBufferedFallback && fcntl(fd, F_SETFL, curFlags) == 0)
                    {
                        transport = AdoptAsBuffered(filePath, ref fd, unlinkedOnOpen, enableOverlappedAsyncReads, logger);
                        return true;
                    }

                    _ = LinuxNativeIo.close(fd);
                    fd = -1;
                    if (!unlinkedOnOpen)
                    {
                        TryUnlink(filePath);
                    }
                    return false;
                }

                if (setErrno == LinuxNativeIo.EINVAL || setErrno == LinuxNativeIo.EOPNOTSUPP)
                {
                    if (allowBufferedFallback)
                    {
                        transport = AdoptAsBuffered(filePath, ref fd, unlinkedOnOpen, enableOverlappedAsyncReads, logger);
                        return true;
                    }

                    _ = LinuxNativeIo.close(fd);
                    fd = -1;
                    if (!unlinkedOnOpen)
                    {
                        TryUnlink(filePath);
                    }
                    return false;
                }

                throw new IOException($"Linux fcntl(F_SETFL, O_DIRECT) failed on '{filePath}' (errno={setErrno}): {new Win32Exception(setErrno).Message}", setErrno);
            }
            catch
            {
                asyncBackend?.Dispose();
                if (fd >= 0)
                {
                    _ = LinuxNativeIo.close(fd);
                }
                if (!unlinkedOnOpen)
                {
                    TryUnlink(filePath);
                }
                throw;
            }
        }

        private static BufferedRawFileTransport AdoptAsBuffered(
            string filePath,
            ref int fd,
            bool unlinkedOnOpen,
            bool enableOverlappedAsyncReads,
            ILogger? logger)
        {
            var handle = new SafeFileHandle((nint)fd, ownsHandle: true);
            fd = -1; // SafeFileHandle now owns fd.
            try
            {
                return new BufferedRawFileTransport(filePath, handle, unlinkedOnOpen, enableOverlappedAsyncReads: enableOverlappedAsyncReads, logger: logger);
            }
            catch
            {
                handle.Dispose();
                throw;
            }
        }

        private static unsafe int DiscoverDirectAlignment(int fd)
        {
            bool statxSucceeded = false;
            uint mask = 0;
            uint memAlign = 0;
            uint offAlign = 0;
            try
            {
                Span<byte> statxBuf = stackalloc byte[StatxBufferBytes];
                statxBuf.Clear();
                fixed (byte* pBuf = statxBuf)
                {
                    int rc = statx(fd, string.Empty, AT_EMPTY_PATH, STATX_DIOALIGN, (IntPtr)pBuf);
                    if (rc == 0)
                    {
                        statxSucceeded = true;
                        mask = BinaryPrimitives.ReadUInt32LittleEndian(statxBuf.Slice(StatxOffsetMask, 4));
                        if ((mask & STATX_DIOALIGN) != 0)
                        {
                            memAlign = BinaryPrimitives.ReadUInt32LittleEndian(statxBuf.Slice(StatxOffsetDioMemAlign, 4));
                            offAlign = BinaryPrimitives.ReadUInt32LittleEndian(statxBuf.Slice(StatxOffsetDioOffsetAlign, 4));
                            return ResolveDirectAlignment(true, mask, memAlign, offAlign, 0);
                        }
                    }
                }
            }
            catch (EntryPointNotFoundException)
            {
                // Older glibc without statx wrapper; fall back to page size.
            }

            long pageSize = sysconf(_SC_PAGESIZE);
            return ResolveDirectAlignment(statxSucceeded, mask, memAlign, offAlign, pageSize);
        }

        public unsafe int ReadAt(long offset, Span<byte> destination)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            ValidateDirectTransfer(offset, destination.Length);
            EnterIo();
            try
            {
                fixed (byte* ptr = destination)
                {
                    ValidateBufferAlignment(ptr);
                    while (true)
                    {
                        nint rc = LinuxNativeIo.pread(_fd, (IntPtr)ptr, destination.Length, offset);
                        if (rc >= 0)
                        {
                            return (int)rc;
                        }
                        int errno = Marshal.GetLastWin32Error();
                        if (errno == LinuxNativeIo.EINTR)
                        {
                            continue;
                        }
                        ThrowErrno("pread", errno);
                    }
                }
            }
            finally
            {
                ExitIo();
            }
        }

        public unsafe int WriteAt(long offset, ReadOnlySpan<byte> source)
        {
            if (source.IsEmpty)
            {
                return 0;
            }
            ValidateDirectTransfer(offset, source.Length);
            EnterIo();
            try
            {
                fixed (byte* ptr = source)
                {
                    ValidateBufferAlignment(ptr);
                    while (true)
                    {
                        nint rc = LinuxNativeIo.pwrite(_fd, (IntPtr)ptr, source.Length, offset);
                        if (rc >= 0)
                        {
                            return (int)rc;
                        }
                        int errno = Marshal.GetLastWin32Error();
                        if (errno == LinuxNativeIo.EINTR)
                        {
                            continue;
                        }
                        ThrowErrno("pwrite", errno);
                    }
                }
            }
            finally
            {
                ExitIo();
            }
        }

        public async ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                cancellationToken.ThrowIfCancellationRequested();
            }
            if (destination.IsEmpty)
            {
                return 0;
            }
            if (_asyncBackend == null)
            {
                return ReadAt(offset, destination.Span);
            }
            ValidateDirectTransfer(offset, destination.Length);
            EnterIo();
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                MemoryHandle pin = PinAndValidateAlignment(destination);
                return await _asyncBackend.ReadAtAsync(offset, pin, destination.Length, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                ExitIo();
            }
        }

        public async ValueTask<int> WriteAtAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                cancellationToken.ThrowIfCancellationRequested();
            }
            if (source.IsEmpty)
            {
                return 0;
            }
            if (_asyncBackend == null)
            {
                return WriteAt(offset, source.Span);
            }
            ValidateDirectTransfer(offset, source.Length);
            EnterIo();
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                MemoryHandle pin = PinAndValidateAlignment(source);
                return await _asyncBackend.WriteAtAsync(offset, pin, source.Length, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                ExitIo();
            }
        }

        public void SetLength(long length)
        {
            if (length < 0 || (length & (Alignment - 1L)) != 0)
            {
                throw new ArgumentOutOfRangeException(nameof(length), length, $"Direct I/O length must be non-negative and aligned to {Alignment} bytes.");
            }
            EnterIo();
            try
            {
                long currentLen = lseek(_fd, 0, SEEK_END);
                if (currentLen >= 0 && length > currentLen && TryFallocateGrowth(currentLen, length - currentLen))
                {
                    return;
                }
                while (true)
                {
                    int rc = ftruncate(_fd, length);
                    if (rc == 0)
                    {
                        return;
                    }
                    int errno = Marshal.GetLastWin32Error();
                    if (errno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    ThrowErrno("ftruncate", errno);
                }
            }
            finally
            {
                ExitIo();
            }
        }

        private bool TryFallocateGrowth(long offset, long deltaBytes)
        {
            var hook = t_fallocateHookForTests;
            try
            {
                while (true)
                {
                    int errno;
                    if (hook != null)
                    {
                        errno = hook(_fd, 0, offset, deltaBytes);
                        if (errno == 0)
                        {
                            return true;
                        }
                    }
                    else
                    {
                        int rc = LinuxNativeIo.fallocate(_fd, 0, offset, deltaBytes);
                        if (rc == 0)
                        {
                            return true;
                        }
                        errno = Marshal.GetLastWin32Error();
                    }
                    if (errno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    // Fall back to sparse ftruncate on unsupported filesystems, seccomp EPERM, or speculative-step ENOSPC/EDQUOT.
                    if (errno == LinuxNativeIo.EOPNOTSUPP ||
                        errno == LinuxNativeIo.ENOSYS ||
                        errno == LinuxNativeIo.EINVAL ||
                        errno == LinuxNativeIo.EPERM ||
                        errno == LinuxNativeIo.ENOSPC ||
                        errno == LinuxNativeIo.EDQUOT)
                    {
                        return false;
                    }
                    ThrowErrno("fallocate", errno);
                }
            }
            catch (EntryPointNotFoundException)
            {
                return false;
            }
        }

        public void EnterTransfer() => EnterIo();

        public void ExitTransfer() => ExitIo();

        public unsafe int ReadAtInTransfer(long offset, Span<byte> destination)
        {
            if (destination.IsEmpty)
            {
                return 0;
            }
            ValidateDirectTransfer(offset, destination.Length);
            AssertInTransfer();
            fixed (byte* ptr = destination)
            {
                ValidateBufferAlignment(ptr);
                while (true)
                {
                    nint rc = LinuxNativeIo.pread(_fd, (IntPtr)ptr, destination.Length, offset);
                    if (rc >= 0)
                    {
                        return (int)rc;
                    }
                    int errno = Marshal.GetLastWin32Error();
                    if (errno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    ThrowErrno("pread", errno);
                }
            }
        }

        public unsafe int WriteAtInTransfer(long offset, ReadOnlySpan<byte> source)
        {
            if (source.IsEmpty)
            {
                return 0;
            }
            ValidateDirectTransfer(offset, source.Length);
            AssertInTransfer();
            fixed (byte* ptr = source)
            {
                ValidateBufferAlignment(ptr);
                while (true)
                {
                    nint rc = LinuxNativeIo.pwrite(_fd, (IntPtr)ptr, source.Length, offset);
                    if (rc >= 0)
                    {
                        return (int)rc;
                    }
                    int errno = Marshal.GetLastWin32Error();
                    if (errno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    ThrowErrno("pwrite", errno);
                }
            }
        }

        public ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return ValueTask.FromCanceled<int>(cancellationToken);
            }
            if (destination.IsEmpty)
            {
                return ValueTask.FromResult(0);
            }
            if (_asyncBackend == null)
            {
                try
                {
                    return ValueTask.FromResult(ReadAtInTransfer(offset, destination.Span));
                }
                catch (Exception ex)
                {
                    return ValueTask.FromException<int>(ex);
                }
            }
            try
            {
                ValidateDirectTransfer(offset, destination.Length);
                AssertInTransfer();
                MemoryHandle pin = PinAndValidateAlignment(destination);
                return _asyncBackend.ReadAtAsync(offset, pin, destination.Length, cancellationToken);
            }
            catch (Exception ex)
            {
                return ValueTask.FromException<int>(ex);
            }
        }

        public ValueTask<int> WriteAtAsyncInTransfer(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                return ValueTask.FromCanceled<int>(cancellationToken);
            }
            if (source.IsEmpty)
            {
                return ValueTask.FromResult(0);
            }
            if (_asyncBackend == null)
            {
                try
                {
                    return ValueTask.FromResult(WriteAtInTransfer(offset, source.Span));
                }
                catch (Exception ex)
                {
                    return ValueTask.FromException<int>(ex);
                }
            }
            try
            {
                ValidateDirectTransfer(offset, source.Length);
                AssertInTransfer();
                MemoryHandle pin = PinAndValidateAlignment(source);
                return _asyncBackend.WriteAtAsync(offset, pin, source.Length, cancellationToken);
            }
            catch (Exception ex)
            {
                return ValueTask.FromException<int>(ex);
            }
        }

        private void AssertInTransfer()
        {
            if ((Volatile.Read(ref _ioState) & ActiveMask) == 0 || Volatile.Read(ref _fdClosed) != 0)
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
                        CloseOnce();
                    }
                    return;
                }
            }
        }

        public void Dispose()
        {
            BeginRetire();
        }

        private void ValidateDirectTransfer(long offset, int length)
        {
            long mask = Alignment - 1L;
            if (offset < 0 || (offset & mask) != 0)
            {
                throw new ArgumentException($"O_DIRECT offset {offset} is not aligned to {Alignment} bytes.", nameof(offset));
            }
            if ((length & (Alignment - 1)) != 0)
            {
                throw new ArgumentException($"O_DIRECT transfer length {length} is not aligned to {Alignment} bytes.", nameof(length));
            }
        }

        private unsafe MemoryHandle PinAndValidateAlignment(ReadOnlyMemory<byte> memory)
        {
            MemoryHandle pin = memory.Pin();
            try
            {
                ValidateBufferAlignment((byte*)pin.Pointer);
                return pin;
            }
            catch
            {
                pin.Dispose();
                throw;
            }
        }

        private unsafe void ValidateBufferAlignment(byte* ptr)
        {
            if ((((nuint)ptr) & (nuint)(Alignment - 1)) != 0)
            {
                throw new ArgumentException($"O_DIRECT buffer address 0x{(nuint)ptr:X} is not aligned to {Alignment} bytes.");
            }
        }

        private void EnterIo()
        {
            while (true)
            {
                int current = Volatile.Read(ref _ioState);
                if ((current & RetiringBit) != 0)
                {
                    throw new ObjectDisposedException(nameof(UnixDirectRawFileTransport));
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
                CloseOnce();
            }
        }

        private void CloseOnce()
        {
            if (Interlocked.Exchange(ref _fdClosed, 1) != 0)
            {
                return;
            }
            try
            {
                _asyncBackend?.Dispose();
            }
            finally
            {
                try
                {
                    _ = LinuxNativeIo.close(_fd);
                }
                finally
                {
                    if (!_unlinkedOnOpen)
                    {
                        TryUnlink(_filePath);
                    }
                }
            }
        }

        private static bool TryUnlink(string path)
        {
            try
            {
                if (File.Exists(path))
                {
                    File.Delete(path);
                    return true;
                }
                return false;
            }
            catch
            {
                // Best-effort temp file cleanup.
                return false;
            }
        }

        [DoesNotReturn]
        private void ThrowErrno(string syscall, int? errnoOverride = null)
        {
            int errno = errnoOverride ?? Marshal.GetLastWin32Error();
            throw new IOException($"Linux {syscall} failed on '{_filePath}' (errno={errno}): {new Win32Exception(errno).Message}", errno);
        }

        [DllImport(LinuxNativeIo.LibcName, SetLastError = true)]
        private static extern int open([MarshalAs(UnmanagedType.LPStr)] string pathname, int flags, uint mode);

        [DllImport(LinuxNativeIo.LibcName, SetLastError = true)]
        private static extern int fcntl(int fd, int cmd, nint arg);

        [DllImport(LinuxNativeIo.LibcName, SetLastError = true)]
        private static extern int ftruncate(int fd, long length);

        [DllImport(LinuxNativeIo.LibcName, SetLastError = true)]
        private static extern long lseek(int fd, long offset, int whence);

        [DllImport(LinuxNativeIo.LibcName, SetLastError = true)]
        private static extern long sysconf(int name);

        [DllImport(LinuxNativeIo.LibcName, SetLastError = true)]
        private static extern int statx(int dirfd, [MarshalAs(UnmanagedType.LPStr)] string pathname, int flags, uint mask, IntPtr statxbuf);
    }
}
