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

using System.Reflection;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>Linux architecture-specific syscall numbers for io_uring and kernel AIO.</summary>
    internal readonly struct LinuxAsyncSyscallNumbers
    {
        public readonly nint IoSetup;
        public readonly nint IoDestroy;
        public readonly nint IoSubmit;
        public readonly nint IoGetevents;
        public readonly nint IoUringSetup;
        public readonly nint IoUringEnter;

        public LinuxAsyncSyscallNumbers(
            nint ioSetup,
            nint ioDestroy,
            nint ioSubmit,
            nint ioGetevents,
            nint ioUringSetup,
            nint ioUringEnter)
        {
            IoSetup = ioSetup;
            IoDestroy = ioDestroy;
            IoSubmit = ioSubmit;
            IoGetevents = ioGetevents;
            IoUringSetup = ioUringSetup;
            IoUringEnter = ioUringEnter;
        }
    }

    /// <summary>Direct libc P/Invokes and Linux UAPI ABI structs for zero-dependency io_uring and kernel AIO.</summary>
    internal static unsafe class LinuxNativeIo
    {
        internal const string LibcName = "flowtide_libc";

        internal const int EPERM = 1;
        internal const int EINTR = 4;
        internal const int EIO = 5;
        internal const int EBADF = 9;
        internal const int EAGAIN = 11;
        internal const int ENOMEM = 12;
        internal const int EBUSY = 16;
        internal const int EINVAL = 22;
        internal const int ENOSPC = 28;
        internal const int ENOSYS = 38;
        internal const int EOPNOTSUPP = 95;
        internal const int EDQUOT = 122;
        internal const int ECANCELED = 125;

        internal const int PROT_READ = 1;
        internal const int PROT_WRITE = 2;
        internal const int MAP_SHARED = 0x01;
        internal const int MAP_POPULATE = 0x08000;
        internal static readonly IntPtr MapFailed = (IntPtr)(-1);

        internal const int EFD_NONBLOCK = 0x800;
        internal const int EFD_CLOEXEC = 0x80000;
        internal const short POLLIN = 0x0001;
        internal const short POLLERR = 0x0008;
        internal const short POLLHUP = 0x0010;
        internal const short POLLNVAL = 0x0020;

        internal const long IORING_OFF_SQ_RING = 0L;
        internal const long IORING_OFF_CQ_RING = 0x8000000L;
        internal const long IORING_OFF_SQES = 0x10000000L;

        internal const uint IORING_FEAT_SINGLE_MMAP = 1u << 0;
        internal const uint IORING_ENTER_GETEVENTS = 1u << 0;

        internal const byte IORING_OP_NOP = 0;
        internal const byte IORING_OP_READV = 1;
        internal const byte IORING_OP_WRITEV = 2;
        internal const byte IORING_OP_POLL_ADD = 6;

        internal const ushort IOCB_CMD_PREAD = 0;
        internal const ushort IOCB_CMD_PWRITE = 1;
        internal const uint IOCB_FLAG_RESFD = 1u << 0;

        private static readonly object s_resolverLock = new();
        private static int s_resolverRegistered;

        static LinuxNativeIo()
        {
            EnsureLibcResolverRegistered();
        }

        internal static void EnsureLibcResolverRegistered()
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                return;
            }
            if (Volatile.Read(ref s_resolverRegistered) != 0)
            {
                return;
            }
            lock (s_resolverLock)
            {
                if (Volatile.Read(ref s_resolverRegistered) != 0)
                {
                    return;
                }
                try
                {
                    NativeLibrary.SetDllImportResolver(typeof(LinuxNativeIo).Assembly, ResolveLibc);
                }
                catch (InvalidOperationException)
                {
                    // Another resolver is already registered for this assembly.
                }
                // Publish readiness only after SetDllImportResolver completes so concurrent threads never bypass it.
                Volatile.Write(ref s_resolverRegistered, 1);
            }
        }

        private static IntPtr ResolveLibc(string libraryName, Assembly assembly, DllImportSearchPath? searchPath)
        {
            if (!string.Equals(libraryName, LibcName, StringComparison.Ordinal))
            {
                return IntPtr.Zero;
            }
            if (NativeLibrary.TryLoad("libc.so.6", assembly, searchPath, out IntPtr handle))
            {
                return handle;
            }
            if (NativeLibrary.TryLoad("libc.musl-x86_64.so.1", assembly, searchPath, out handle))
            {
                return handle;
            }
            if (NativeLibrary.TryLoad("libc.musl-aarch64.so.1", assembly, searchPath, out handle))
            {
                return handle;
            }
            if (NativeLibrary.TryLoad("libc", assembly, searchPath, out handle))
            {
                return handle;
            }
            return NativeLibrary.GetMainProgramHandle();
        }

        /// <summary>Returns the Linux syscall table for supported little-endian 64-bit architectures (x64 and arm64).</summary>
        internal static bool TryGetAsyncSyscalls(bool is64BitProcess, Architecture architecture, out LinuxAsyncSyscallNumbers syscalls)
        {
            if (!is64BitProcess || !BitConverter.IsLittleEndian)
            {
                syscalls = default;
                return false;
            }
            if (architecture == Architecture.X64)
            {
                syscalls = new LinuxAsyncSyscallNumbers(
                    ioSetup: 206,
                    ioDestroy: 207,
                    ioSubmit: 209,
                    ioGetevents: 208,
                    ioUringSetup: 425,
                    ioUringEnter: 426);
                return true;
            }
            if (architecture == Architecture.Arm64)
            {
                syscalls = new LinuxAsyncSyscallNumbers(
                    ioSetup: 0,
                    ioDestroy: 1,
                    ioSubmit: 2,
                    ioGetevents: 4,
                    ioUringSetup: 425,
                    ioUringEnter: 426);
                return true;
            }
            syscalls = default;
            return false;
        }

        internal static void DrainEventFd(int fd)
        {
            ulong val = 0;
            while (true)
            {
                nint rc = read(fd, (IntPtr)(&val), sizeof(ulong));
                if (rc >= 0)
                {
                    // Non-semaphore eventfd atomically resets its counter to zero on a single 8-byte read.
                    return;
                }
                int errno = Marshal.GetLastWin32Error();
                if (errno == EINTR)
                {
                    continue;
                }
                // EAGAIN means the non-blocking eventfd counter is already zero.
                return;
            }
        }

        internal static void SignalEventFd(int fd)
        {
            ulong one = 1;
            while (true)
            {
                nint rc = write(fd, (IntPtr)(&one), sizeof(ulong));
                if (rc >= 0)
                {
                    return;
                }
                int errno = Marshal.GetLastWin32Error();
                if (errno == EINTR)
                {
                    continue;
                }
                // EAGAIN means the eventfd counter is already saturated and readable.
                return;
            }
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct IoSqRingOffsets
        {
            public uint Head;
            public uint Tail;
            public uint RingMask;
            public uint RingEntries;
            public uint Flags;
            public uint Dropped;
            public uint Array;
            public uint Resv1;
            public ulong UserAddr;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct IoCqRingOffsets
        {
            public uint Head;
            public uint Tail;
            public uint RingMask;
            public uint RingEntries;
            public uint Overflow;
            public uint Cqes;
            public uint Flags;
            public uint Resv1;
            public ulong UserAddr;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct IoUringParams
        {
            public uint SqEntries;
            public uint CqEntries;
            public uint Flags;
            public uint SqThreadCpu;
            public uint SqThreadIdle;
            public uint Features;
            public uint WqFd;
            public uint Resv0;
            public uint Resv1;
            public uint Resv2;
            public IoSqRingOffsets SqOff;
            public IoCqRingOffsets CqOff;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct IoUringSqe
        {
            public byte Opcode;
            public byte Flags;
            public ushort IoPrio;
            public int Fd;
            public ulong Off;
            public ulong Addr;
            public uint Len;
            public uint OpFlags;
            public ulong UserData;
            public ushort BufIndex;
            public ushort Personality;
            public int SpliceFdIn;
            public ulong Pad2_0;
            public ulong Pad2_1;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct IoUringCqe
        {
            public ulong UserData;
            public int Res;
            public uint Flags;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct IoVec
        {
            public nint Base;
            public nuint Len;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct LinuxIocb
        {
            public ulong AioData;
            public uint AioKey;
            public uint AioReserved1;
            public ushort AioLioOpcode;
            public short AioReqPrio;
            public uint AioFildes;
            public ulong AioBuf;
            public ulong AioNbytes;
            public long AioOffset;
            public ulong AioReserved2;
            public uint AioFlags;
            public uint AioResfd;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct LinuxIoEvent
        {
            public ulong Data;
            public ulong Obj;
            public long Res;
            public long Res2;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct LinuxTimespec
        {
            public long TvSec;
            public long TvNsec;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct LinuxPollFd
        {
            public int Fd;
            public short Events;
            public short Revents;
        }

        // Fixed-arity integer-only syscall wrappers rely on glibc asm and GCC-built musl x64/arm64 ABI conventions.
        [DllImport(LibcName, EntryPoint = "syscall", SetLastError = true)]
        internal static extern nint Syscall1(nint number, nint arg1);

        [DllImport(LibcName, EntryPoint = "syscall", SetLastError = true)]
        internal static extern nint Syscall2(nint number, nint arg1, nint arg2);

        [DllImport(LibcName, EntryPoint = "syscall", SetLastError = true)]
        internal static extern nint Syscall3(nint number, nint arg1, nint arg2, nint arg3);

        [DllImport(LibcName, EntryPoint = "syscall", SetLastError = true)]
        internal static extern nint Syscall5(nint number, nint arg1, nint arg2, nint arg3, nint arg4, nint arg5);

        [DllImport(LibcName, EntryPoint = "syscall", SetLastError = true)]
        internal static extern nint Syscall6(nint number, nint arg1, nint arg2, nint arg3, nint arg4, nint arg5, nint arg6);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern IntPtr mmap(IntPtr addr, nuint length, int prot, int flags, int fd, long offset);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern int munmap(IntPtr addr, nuint length);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern int eventfd(uint initval, int flags);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern int poll(LinuxPollFd* fds, nuint nfds, int timeoutMs);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern nint read(int fd, IntPtr buf, nint count);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern nint write(int fd, IntPtr buf, nint count);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern int close(int fd);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern nint pread(int fd, IntPtr buffer, nint count, long offset);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern nint pwrite(int fd, IntPtr buffer, nint count, long offset);

        [DllImport(LibcName, SetLastError = true)]
        internal static extern int fallocate(int fd, int mode, long offset, long len);
    }
}
