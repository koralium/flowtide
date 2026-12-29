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
using System.Buffers;
using System.ComponentModel;
using System.Runtime.InteropServices;
using System.Threading.Tasks.Sources;

namespace FlowtideDotNet.Storage.Spill
{
    internal enum LinuxAsyncIoBackendKind
    {
        None = 0,
        IoUring = 1,
        KernelAio = 2,
        BoundedThreadPool = 3
    }

    /// <summary>Linux positional async I/O backend that takes ownership of a caller-pinned buffer until kernel I/O completes.</summary>
    internal interface ILinuxAsyncIoBackend : IDisposable
    {
        LinuxAsyncIoBackendKind Kind { get; }
        ValueTask<int> ReadAtAsync(long offset, MemoryHandle pin, int length, CancellationToken cancellationToken);
        ValueTask<int> WriteAtAsync(long offset, MemoryHandle pin, int length, CancellationToken cancellationToken);
    }

    /// <summary>Pooled IValueTaskSource tracking a single pinned kernel-async positional I/O operation with zero steady-state heap allocation.</summary>
    internal sealed unsafe class LinuxPendingIoOp : IValueTaskSource<int>
    {
        private ManualResetValueTaskSourceCore<int> _core;
        private MemoryHandle _pin;
        private int _pinDisposed;
        private Action<LinuxPendingIoOp>? _returnToPool;

        public bool IsWrite;
        public long Offset;
        public int Length;
        public byte* Pointer;
        public CancellationToken CancellationToken;

        public LinuxPendingIoOp()
        {
            _core.RunContinuationsAsynchronously = true;
        }

        public short Initialize(
            bool isWrite,
            long offset,
            MemoryHandle pin,
            int length,
            CancellationToken cancellationToken,
            Action<LinuxPendingIoOp>? returnToPool)
        {
            IsWrite = isWrite;
            Offset = offset;
            Length = length;
            _pin = pin;
            _pinDisposed = 0;
            Pointer = (byte*)pin.Pointer;
            CancellationToken = cancellationToken;
            _returnToPool = returnToPool;
            return _core.Version;
        }

        internal bool IsCompletedForTests => _core.GetStatus(_core.Version) != ValueTaskSourceStatus.Pending;

        public void DisposePinOnce()
        {
            if (Interlocked.Exchange(ref _pinDisposed, 1) == 0)
            {
                _pin.Dispose();
            }
        }

        public void CompleteResult(int bytesTransferred)
        {
            _core.SetResult(bytesTransferred);
        }

        public void CompleteException(Exception exception)
        {
            _core.SetException(exception);
        }

        public void CompleteCanceled(CancellationToken cancellationToken)
        {
            _core.SetException(new OperationCanceledException(cancellationToken));
        }

        int IValueTaskSource<int>.GetResult(short token)
        {
            // Validate token and completed state before try/finally so invalid/stale tokens never mutate or re-pool live ops.
            if (_core.GetStatus(token) == ValueTaskSourceStatus.Pending)
            {
                throw new InvalidOperationException("Cannot retrieve result while I/O operation is still pending.");
            }
            try
            {
                return _core.GetResult(token);
            }
            finally
            {
                var returnAction = _returnToPool;
                _returnToPool = null;
                Pointer = null;
                CancellationToken = default;
                _core.Reset();
                returnAction?.Invoke(this);
            }
        }

        ValueTaskSourceStatus IValueTaskSource<int>.GetStatus(short token) => _core.GetStatus(token);

        void IValueTaskSource<int>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags)
            => _core.OnCompleted(continuation, state, token, flags);
    }

    /// <summary>3-tier Linux async I/O factory: io_uring -> Linux kernel AIO (O_DIRECT) -> bounded concurrent pread/pwrite.</summary>
    internal static class LinuxAsyncIoFactory
    {
        internal const string DisableLinuxAsyncIoSwitchName = "Flowtide.DisableLinuxAsyncIo";
        internal const string DisableLinuxIoUringSwitchName = "Flowtide.DisableLinuxIoUring";
        internal const string DisableLinuxKernelAioSwitchName = "Flowtide.DisableLinuxKernelAio";

        private static int s_loggedIoUringFallback;
        private static int s_loggedKernelAioFallback;

        [ThreadStatic]
        private static Func<int>? t_probeIoUringHookForTests;

        [ThreadStatic]
        private static Func<int>? t_probeKernelAioHookForTests;

        [ThreadStatic]
        private static bool? t_disableAsyncIoOverrideForTests;

        [ThreadStatic]
        private static bool? t_disableIoUringOverrideForTests;

        [ThreadStatic]
        private static bool? t_disableKernelAioOverrideForTests;

        [ThreadStatic]
        private static bool? t_is64BitProcessOverrideForTests;

        [ThreadStatic]
        private static string? t_switchNameSuffixForTests;

        /// <summary>Optional thread-local test hook returning a non-zero errno to simulate io_uring_setup rejection (e.g., EPERM).</summary>
        internal static Func<int>? ProbeIoUringHookForTests
        {
            get => t_probeIoUringHookForTests;
            set => t_probeIoUringHookForTests = value;
        }

        /// <summary>Optional thread-local test hook returning a non-zero errno to simulate io_setup rejection (e.g., EPERM/EAGAIN).</summary>
        internal static Func<int>? ProbeKernelAioHookForTests
        {
            get => t_probeKernelAioHookForTests;
            set => t_probeKernelAioHookForTests = value;
        }

        internal static bool? DisableAsyncIoOverrideForTests
        {
            get => t_disableAsyncIoOverrideForTests;
            set => t_disableAsyncIoOverrideForTests = value;
        }

        internal static bool? DisableIoUringOverrideForTests
        {
            get => t_disableIoUringOverrideForTests;
            set => t_disableIoUringOverrideForTests = value;
        }

        internal static bool? DisableKernelAioOverrideForTests
        {
            get => t_disableKernelAioOverrideForTests;
            set => t_disableKernelAioOverrideForTests = value;
        }

        internal static bool? Is64BitProcessOverrideForTests
        {
            get => t_is64BitProcessOverrideForTests;
            set => t_is64BitProcessOverrideForTests = value;
        }

        internal static string? SwitchNameSuffixForTests
        {
            get => t_switchNameSuffixForTests;
            set => t_switchNameSuffixForTests = value;
        }

        internal static bool IsSupported64BitLinuxProcess(bool is64BitProcess, bool isLittleEndian)
        {
            return is64BitProcess && isLittleEndian;
        }

        internal static bool IsLinuxAsyncIoDisabled
        {
            get
            {
                string suffix = t_switchNameSuffixForTests ?? string.Empty;
                return t_disableAsyncIoOverrideForTests ??
                    (AppContext.TryGetSwitch(DisableLinuxAsyncIoSwitchName + suffix, out bool swAll) && swAll);
            }
        }

        public static ILinuxAsyncIoBackend? Create(int fd, string filePath, bool isDirectIo, ILogger? logger = null)
        {
            bool is64Bit = t_is64BitProcessOverrideForTests ?? Environment.Is64BitProcess;
            if (!IsSupported64BitLinuxProcess(is64Bit, BitConverter.IsLittleEndian))
            {
                // Preserve proven .NET RandomAccess path on 32-bit/big-endian Linux where glibc pread/pwrite off_t differs.
                return null;
            }

            string suffix = t_switchNameSuffixForTests ?? string.Empty;
            if (IsLinuxAsyncIoDisabled)
            {
                return null;
            }

            LinuxNativeIo.EnsureLibcResolverRegistered();

            bool disableIoUring = t_disableIoUringOverrideForTests ??
                (AppContext.TryGetSwitch(DisableLinuxIoUringSwitchName + suffix, out bool swUring) && swUring);
            bool disableKernelAio = t_disableKernelAioOverrideForTests ??
                (AppContext.TryGetSwitch(DisableLinuxKernelAioSwitchName + suffix, out bool swAio) && swAio);

            if (LinuxNativeIo.TryGetAsyncSyscalls(is64Bit, RuntimeInformation.ProcessArchitecture, out var syscalls))
            {
                if (!disableIoUring)
                {
                    if (LinuxIoUringAsyncBackend.TryCreate(fd, filePath, syscalls, out var uringBackend, out int uringErrno))
                    {
                        try
                        {
                            logger?.LogDebug("Linux SpillStore transport for '{Path}' using Tier-1 io_uring async I/O (directIo={DirectIo}).", filePath, isDirectIo);
                        }
                        catch
                        {
                            uringBackend.Dispose();
                            throw;
                        }
                        return uringBackend;
                    }
                    if (logger != null)
                    {
                        string nextTier = isDirectIo && !disableKernelAio ? "Linux kernel AIO" : "bounded concurrent pread/pwrite";
                        if (Interlocked.Exchange(ref s_loggedIoUringFallback, 1) == 0)
                        {
                            logger.LogWarning(
                                "Linux io_uring unavailable for spill file '{Path}' (errno={Errno}); falling back to {NextTier}.",
                                filePath,
                                uringErrno,
                                nextTier);
                        }
                        else
                        {
                            logger.LogDebug(
                                "Linux io_uring unavailable for spill file '{Path}' (errno={Errno}); falling back to {NextTier}.",
                                filePath,
                                uringErrno,
                                nextTier);
                        }
                    }
                }

                if (isDirectIo && !disableKernelAio)
                {
                    if (LinuxKernelAioAsyncBackend.TryCreate(fd, filePath, syscalls, out var aioBackend, out int aioErrno))
                    {
                        try
                        {
                            logger?.LogDebug("Linux SpillStore transport for '{Path}' using Tier-2 kernel AIO async I/O.", filePath);
                        }
                        catch
                        {
                            aioBackend.Dispose();
                            throw;
                        }
                        return aioBackend;
                    }
                    if (logger != null)
                    {
                        if (Interlocked.Exchange(ref s_loggedKernelAioFallback, 1) == 0)
                        {
                            logger.LogWarning(
                                "Linux kernel AIO unavailable for spill file '{Path}' (errno={Errno}); falling back to bounded concurrent pread/pwrite.",
                                filePath,
                                aioErrno);
                        }
                        else
                        {
                            logger.LogDebug(
                                "Linux kernel AIO unavailable for spill file '{Path}' (errno={Errno}); falling back to bounded concurrent pread/pwrite.",
                                filePath,
                                aioErrno);
                        }
                    }
                }
            }

            var fallbackBackend = new LinuxBoundedThreadPoolAsyncBackend(fd, filePath);
            try
            {
                logger?.LogDebug("Linux SpillStore transport for '{Path}' using Tier-3 bounded concurrent pread/pwrite async fallback (directIo={DirectIo}).", filePath, isDirectIo);
            }
            catch
            {
                fallbackBackend.Dispose();
                throw;
            }
            return fallbackBackend;
        }
    }

    /// <summary>Tier-3 fallback executing positional pread/pwrite over a bounded concurrency semaphore on the ThreadPool.</summary>
    internal sealed class LinuxBoundedThreadPoolAsyncBackend : ILinuxAsyncIoBackend
    {
        private const int DisposedBit = unchecked((int)0x8000_0000);
        private const int ActiveMask = 0x7FFF_FFFF;

        private readonly int _fd;
        private readonly string _filePath;
        private readonly SemaphoreSlim _concurrencyGate;
        private readonly CancellationTokenSource _disposeCts = new();
        private readonly ManualResetEventSlim _drainedEvent = new(initialState: false);
        private int _state;

        /// <summary>Optional test hook replacing the positional syscall to deterministically test Dispose draining and concurrency.</summary>
        internal Func<int, bool, long, IntPtr, int, int>? ExecutePositionalHookForTests { get; set; }

        public LinuxBoundedThreadPoolAsyncBackend(int fd, string filePath, int maxConcurrency = 0)
        {
            _fd = fd;
            _filePath = filePath;
            int degree = maxConcurrency > 0 ? maxConcurrency : Math.Clamp(Environment.ProcessorCount, 8, 16);
            _concurrencyGate = new SemaphoreSlim(degree, degree);
        }

        public LinuxAsyncIoBackendKind Kind => LinuxAsyncIoBackendKind.BoundedThreadPool;

        private bool IsDisposed => (Volatile.Read(ref _state) & DisposedBit) != 0;

        public ValueTask<int> ReadAtAsync(long offset, MemoryHandle pin, int length, CancellationToken cancellationToken)
        {
            return ExecuteAsync(isWrite: false, offset, pin, length, cancellationToken);
        }

        public ValueTask<int> WriteAtAsync(long offset, MemoryHandle pin, int length, CancellationToken cancellationToken)
        {
            return ExecuteAsync(isWrite: true, offset, pin, length, cancellationToken);
        }

        private ValueTask<int> ExecuteAsync(bool isWrite, long offset, MemoryHandle pin, int length, CancellationToken cancellationToken)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                pin.Dispose();
                return ValueTask.FromCanceled<int>(cancellationToken);
            }
            if (!TryEnterActiveOp())
            {
                pin.Dispose();
                return ValueTask.FromException<int>(new ObjectDisposedException(nameof(LinuxBoundedThreadPoolAsyncBackend)));
            }

            return new ValueTask<int>(RunBoundedAsync(isWrite, offset, pin, length, cancellationToken));
        }

        private bool TryEnterActiveOp()
        {
            while (true)
            {
                int current = Volatile.Read(ref _state);
                if ((current & DisposedBit) != 0)
                {
                    return false;
                }
                if (Interlocked.CompareExchange(ref _state, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        private void ExitActiveOp()
        {
            int after = Interlocked.Decrement(ref _state);
            if (after == DisposedBit)
            {
                _drainedEvent.Set();
            }
        }

        private async Task<int> RunBoundedAsync(bool isWrite, long offset, MemoryHandle pin, int length, CancellationToken cancellationToken)
        {
            bool acquired = false;
            try
            {
                if (cancellationToken.CanBeCanceled)
                {
                    using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
                    try
                    {
                        await _concurrencyGate.WaitAsync(linkedCts.Token).ConfigureAwait(false);
                        acquired = true;
                    }
                    catch (OperationCanceledException) when (IsDisposed && !cancellationToken.IsCancellationRequested)
                    {
                        throw new ObjectDisposedException(nameof(LinuxBoundedThreadPoolAsyncBackend));
                    }
                }
                else
                {
                    try
                    {
                        await _concurrencyGate.WaitAsync(_disposeCts.Token).ConfigureAwait(false);
                        acquired = true;
                    }
                    catch (OperationCanceledException) when (IsDisposed)
                    {
                        throw new ObjectDisposedException(nameof(LinuxBoundedThreadPoolAsyncBackend));
                    }
                }

                if (IsDisposed)
                {
                    throw new ObjectDisposedException(nameof(LinuxBoundedThreadPoolAsyncBackend));
                }
                cancellationToken.ThrowIfCancellationRequested();

                var workItem = new PositionalWorkItem(this, isWrite, offset, pin, length, cancellationToken);
                return await Task.Factory.StartNew(
                    static state => ((PositionalWorkItem)state!).Run(),
                    workItem,
                    CancellationToken.None,
                    TaskCreationOptions.DenyChildAttach,
                    TaskScheduler.Default).ConfigureAwait(false);
            }
            finally
            {
                if (acquired)
                {
                    _concurrencyGate.Release();
                }
                pin.Dispose();
                ExitActiveOp();
            }
        }

        private unsafe int ExecutePositional(bool isWrite, long offset, void* pointer, int length, CancellationToken cancellationToken)
        {
            if (IsDisposed)
            {
                throw new ObjectDisposedException(nameof(LinuxBoundedThreadPoolAsyncBackend));
            }
            cancellationToken.ThrowIfCancellationRequested();

            var hook = ExecutePositionalHookForTests;
            if (hook != null)
            {
                return hook(_fd, isWrite, offset, (IntPtr)pointer, length);
            }

            while (true)
            {
                if (IsDisposed)
                {
                    throw new ObjectDisposedException(nameof(LinuxBoundedThreadPoolAsyncBackend));
                }
                nint rc = isWrite
                    ? LinuxNativeIo.pwrite(_fd, (IntPtr)pointer, length, offset)
                    : LinuxNativeIo.pread(_fd, (IntPtr)pointer, length, offset);
                if (rc >= 0)
                {
                    return (int)rc;
                }
                int errno = Marshal.GetLastWin32Error();
                if (errno == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                string call = isWrite ? "pwrite" : "pread";
                throw new IOException($"Linux {call} failed on '{_filePath}' (errno={errno}): {new Win32Exception(errno).Message}", errno);
            }
        }

        public void Dispose()
        {
            int prev;
            while (true)
            {
                prev = Volatile.Read(ref _state);
                if ((prev & DisposedBit) != 0)
                {
                    return;
                }
                if (Interlocked.CompareExchange(ref _state, prev | DisposedBit, prev) == prev)
                {
                    break;
                }
            }

            _disposeCts.Cancel();
            if ((prev & ActiveMask) != 0)
            {
                _drainedEvent.Wait();
            }

            _concurrencyGate.Dispose();
            _disposeCts.Dispose();
            _drainedEvent.Dispose();
        }

        private sealed unsafe class PositionalWorkItem
        {
            private readonly LinuxBoundedThreadPoolAsyncBackend _owner;
            private readonly bool _isWrite;
            private readonly long _offset;
            private readonly void* _pointer;
            private readonly int _length;
            private readonly CancellationToken _cancellationToken;

            public PositionalWorkItem(
                LinuxBoundedThreadPoolAsyncBackend owner,
                bool isWrite,
                long offset,
                MemoryHandle pin,
                int length,
                CancellationToken cancellationToken)
            {
                _owner = owner;
                _isWrite = isWrite;
                _offset = offset;
                _pointer = pin.Pointer;
                _length = length;
                _cancellationToken = cancellationToken;
            }

            public int Run()
            {
                return _owner.ExecutePositional(_isWrite, _offset, _pointer, _length, _cancellationToken);
            }
        }
    }
}
