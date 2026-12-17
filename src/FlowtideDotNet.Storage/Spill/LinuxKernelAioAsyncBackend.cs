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

using Microsoft.Extensions.ObjectPool;
using System.Buffers;
using System.Collections.Concurrent;
using System.ComponentModel;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>Tier-2 Linux kernel AIO backend (io_setup/io_submit/io_getevents) for O_DIRECT when io_uring is blocked by seccomp.</summary>
    internal sealed unsafe class LinuxKernelAioAsyncBackend : ILinuxAsyncIoBackend
    {
        private const int MaxInFlight = 128;
        private const int MaxPooledOps = 128;
        private const int EnqueueShutdownBit = unchecked((int)0x8000_0000);
        private const int EnqueueActiveMask = 0x7FFF_FFFF;

        [ThreadStatic]
        private static Func<string, int>? t_probeSyscallHookForTests;

        /// <summary>Optional thread-local test hook returning a non-zero errno for "io_destroy", "io_submit", "io_getevents", or "poll" during TryCreate.</summary>
        internal static Func<string, int>? ProbeSyscallHookForTests
        {
            get => t_probeSyscallHookForTests;
            set => t_probeSyscallHookForTests = value;
        }

        private readonly int _fd;
        private readonly string _filePath;
        private LinuxAsyncSyscallNumbers _syscalls;
        private readonly nuint _aioCtx;
        private readonly int _wakeFd;
        private readonly int _aioEventFd;

        private readonly LinuxNativeIo.LinuxIocb* _iocbs;
        private readonly LinuxNativeIo.LinuxIocb** _submitPtrs;
        private readonly LinuxNativeIo.LinuxIoEvent* _events;
        private readonly LinuxPendingIoOp?[] _inFlight;
        private readonly uint[] _inFlightGen;
        private readonly int[] _freeSlots;
        private int _freeCount;
        private uint _nextGen;

        private readonly ConcurrentQueue<LinuxPendingIoOp> _submitQueue = new();
        private readonly DefaultObjectPool<LinuxPendingIoOp> _opPool = new(new DefaultPooledObjectPolicy<LinuxPendingIoOp>(), MaxPooledOps);
        private readonly Action<LinuxPendingIoOp> _returnOpAction;
        private readonly Thread _reactorThread;
        private int _reactorSleeping;
        private int _wakePending;
        private int _enqueueState;
        private int _shutdownRequested;
        private int _aioCtxDestroyState;
        private int _disposed;
        private Exception? _fatalError;
        private bool _hasUnquiescedInFlight;
        private int _inFlightCountForTests;

        /// <summary>Optional test hook invoked on the reactor thread right before blocking poll().</summary>
        internal Action? OnBeforePollWaitForTests { get; set; }

        /// <summary>Optional test hook replacing poll() inside ReactorLoop for deterministic permanent-poll-error tests.</summary>
        internal Func<int>? PollOverrideHookForTests { get; set; }

        /// <summary>Optional test gate deferring io_getevents reaping to hold a submitted wave in flight deterministically.</summary>
        internal Func<bool>? HoldReapGateForTests { get; set; }

        /// <summary>Optional test hook capping batch submit count (> 0) or injecting -errno (< 0) for partial/retry/isolation tests.</summary>
        internal Func<int, nint>? SubmitOverrideHookForTests { get; set; }

        /// <summary>Optional test hook returning 0 for real completion or positive errno (e.g. EINTR/EAGAIN) to test retry.</summary>
        internal Func<long, int>? CompletionErrnoOverrideHookForTests { get; set; }

        internal int InFlightCountForTests => Volatile.Read(ref _inFlightCountForTests);

        internal int QueuedCountForTests => _submitQueue.Count;

        internal int MaxInFlightForTests => MaxInFlight;

        internal void SignalWakeForTests() => LinuxNativeIo.SignalEventFd(_wakeFd);

        private LinuxKernelAioAsyncBackend(
            int fd,
            string filePath,
            LinuxAsyncSyscallNumbers syscalls,
            nuint aioCtx,
            int wakeFd,
            int aioEventFd,
            LinuxNativeIo.LinuxIocb* iocbs,
            LinuxNativeIo.LinuxIocb** submitPtrs,
            LinuxNativeIo.LinuxIoEvent* events)
        {
            _fd = fd;
            _filePath = filePath;
            _syscalls = syscalls;
            _aioCtx = aioCtx;
            _wakeFd = wakeFd;
            _aioEventFd = aioEventFd;
            _iocbs = iocbs;
            _submitPtrs = submitPtrs;
            _events = events;
            _returnOpAction = ReturnOpToPool;

            _inFlight = new LinuxPendingIoOp?[MaxInFlight];
            _inFlightGen = new uint[MaxInFlight];
            _freeSlots = new int[MaxInFlight];
            for (int i = 0; i < MaxInFlight; i++)
            {
                _freeSlots[i] = MaxInFlight - 1 - i;
            }
            _freeCount = MaxInFlight;

            _reactorThread = new Thread(ReactorLoop)
            {
                IsBackground = true,
                Name = "Flowtide-Spill-KernelAio"
            };
        }

        public LinuxAsyncIoBackendKind Kind => LinuxAsyncIoBackendKind.KernelAio;

        public static bool TryCreate(
            int fd,
            string filePath,
            LinuxAsyncSyscallNumbers syscalls,
            [NotNullWhen(true)] out LinuxKernelAioAsyncBackend? backend,
            out int failureErrno)
        {
            backend = null;
            failureErrno = 0;

            var hook = LinuxAsyncIoFactory.ProbeKernelAioHookForTests;
            if (hook != null)
            {
                int injectedErrno = hook();
                if (injectedErrno != 0)
                {
                    failureErrno = injectedErrno;
                    return false;
                }
            }

            nuint ctx = 0;
            bool ctxCreated = false;
            int wakeFd = -1;
            int aioEventFd = -1;
            LinuxNativeIo.LinuxIocb* iocbs = null;
            LinuxNativeIo.LinuxIocb** submitPtrs = null;
            LinuxNativeIo.LinuxIoEvent* events = null;

            try
            {
                // Probe io_destroy availability BEFORE creating a real context so a blocked teardown syscall never leaks one.
                var syscallHook = ProbeSyscallHookForTests;
                if (syscallHook != null)
                {
                    int injectedDestroy = syscallHook("io_destroy");
                    if (injectedDestroy != 0)
                    {
                        failureErrno = injectedDestroy;
                        return false;
                    }
                }
                while (true)
                {
                    nint destroyProbeRc = LinuxNativeIo.Syscall1(syscalls.IoDestroy, 0);
                    if (destroyProbeRc == 0)
                    {
                        // No real kernel returns 0 for io_destroy(0); a 0 return indicates a no-op seccomp or interceptor.
                        failureErrno = LinuxNativeIo.EPERM;
                        return false;
                    }
                    int probeErrno = Marshal.GetLastWin32Error();
                    if (probeErrno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    if (probeErrno == LinuxNativeIo.EINVAL)
                    {
                        break;
                    }
                    failureErrno = probeErrno;
                    return false;
                }

                while (true)
                {
                    nint rc = LinuxNativeIo.Syscall2(syscalls.IoSetup, MaxInFlight, (nint)(&ctx));
                    if (rc == 0)
                    {
                        ctxCreated = true;
                        break;
                    }
                    int errno = Marshal.GetLastWin32Error();
                    if (errno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    failureErrno = errno;
                    return false;
                }

                wakeFd = LinuxNativeIo.eventfd(0, LinuxNativeIo.EFD_CLOEXEC | LinuxNativeIo.EFD_NONBLOCK);
                if (wakeFd < 0)
                {
                    failureErrno = Marshal.GetLastWin32Error();
                    return false;
                }

                aioEventFd = LinuxNativeIo.eventfd(0, LinuxNativeIo.EFD_CLOEXEC | LinuxNativeIo.EFD_NONBLOCK);
                if (aioEventFd < 0)
                {
                    failureErrno = Marshal.GetLastWin32Error();
                    return false;
                }

                iocbs = (LinuxNativeIo.LinuxIocb*)NativeMemory.AlignedAlloc((nuint)(MaxInFlight * sizeof(LinuxNativeIo.LinuxIocb)), 64);
                submitPtrs = (LinuxNativeIo.LinuxIocb**)NativeMemory.AlignedAlloc((nuint)(MaxInFlight * sizeof(IntPtr)), 64);
                events = (LinuxNativeIo.LinuxIoEvent*)NativeMemory.AlignedAlloc((nuint)(MaxInFlight * sizeof(LinuxNativeIo.LinuxIoEvent)), 64);

                // Verify io_submit, io_getevents, and poll are permitted by seccomp before selecting Tier 2.
                if (!ProbeKernelAioSyscalls(ctx, wakeFd, syscalls, events, out failureErrno))
                {
                    return false;
                }

                var candidate = new LinuxKernelAioAsyncBackend(
                    fd,
                    filePath,
                    syscalls,
                    ctx,
                    wakeFd,
                    aioEventFd,
                    iocbs,
                    submitPtrs,
                    events);
                candidate._reactorThread.UnsafeStart();

                backend = candidate;
                // Ownership transferred to backend.
                ctxCreated = false;
                wakeFd = -1;
                aioEventFd = -1;
                iocbs = null;
                submitPtrs = null;
                events = null;
                return true;
            }
            catch (DllNotFoundException)
            {
                failureErrno = LinuxNativeIo.ENOSYS;
                return false;
            }
            catch (EntryPointNotFoundException)
            {
                failureErrno = LinuxNativeIo.ENOSYS;
                return false;
            }
            catch (OutOfMemoryException)
            {
                failureErrno = LinuxNativeIo.ENOMEM;
                return false;
            }
            catch (ThreadStartException)
            {
                failureErrno = LinuxNativeIo.ENOMEM;
                return false;
            }
            finally
            {
                if (events != null)
                {
                    NativeMemory.AlignedFree(events);
                }
                if (submitPtrs != null)
                {
                    NativeMemory.AlignedFree(submitPtrs);
                }
                if (iocbs != null)
                {
                    NativeMemory.AlignedFree(iocbs);
                }
                if (ctxCreated)
                {
                    _ = LinuxNativeIo.Syscall1(syscalls.IoDestroy, (nint)ctx);
                }
                if (aioEventFd >= 0)
                {
                    _ = LinuxNativeIo.close(aioEventFd);
                }
                if (wakeFd >= 0)
                {
                    _ = LinuxNativeIo.close(wakeFd);
                }
            }
        }

        private static bool ProbeKernelAioSyscalls(
            nuint ctx,
            int wakeFd,
            LinuxAsyncSyscallNumbers syscalls,
            LinuxNativeIo.LinuxIoEvent* events,
            out int failureErrno)
        {
            failureErrno = 0;
            var syscallHook = ProbeSyscallHookForTests;

            if (syscallHook != null)
            {
                int injected = syscallHook("io_submit");
                if (injected != 0)
                {
                    failureErrno = injected;
                    return false;
                }
            }
            while (true)
            {
                nint rc = LinuxNativeIo.Syscall3(syscalls.IoSubmit, (nint)ctx, 0, 0);
                if (rc >= 0)
                {
                    break;
                }
                int errno = Marshal.GetLastWin32Error();
                if (errno == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                failureErrno = errno;
                return false;
            }

            if (syscallHook != null)
            {
                int injected = syscallHook("io_getevents");
                if (injected != 0)
                {
                    failureErrno = injected;
                    return false;
                }
            }
            LinuxNativeIo.LinuxTimespec zeroTimeout = default;
            while (true)
            {
                nint rc = LinuxNativeIo.Syscall5(syscalls.IoGetevents, (nint)ctx, 0, 1, (nint)events, (nint)(&zeroTimeout));
                if (rc >= 0)
                {
                    break;
                }
                int errno = Marshal.GetLastWin32Error();
                if (errno == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                failureErrno = errno;
                return false;
            }

            if (syscallHook != null)
            {
                int injected = syscallHook("poll");
                if (injected != 0)
                {
                    failureErrno = injected;
                    return false;
                }
            }
            LinuxNativeIo.LinuxPollFd probePfd = default;
            probePfd.Fd = wakeFd;
            probePfd.Events = LinuxNativeIo.POLLIN;
            while (true)
            {
                int rc = LinuxNativeIo.poll(&probePfd, 1, 0);
                if (rc >= 0)
                {
                    break;
                }
                int errno = Marshal.GetLastWin32Error();
                if (errno == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                failureErrno = errno;
                return false;
            }

            return true;
        }

        public ValueTask<int> ReadAtAsync(long offset, MemoryHandle pin, int length, CancellationToken cancellationToken)
        {
            return EnqueueOp(isWrite: false, offset, pin, length, cancellationToken);
        }

        public ValueTask<int> WriteAtAsync(long offset, MemoryHandle pin, int length, CancellationToken cancellationToken)
        {
            return EnqueueOp(isWrite: true, offset, pin, length, cancellationToken);
        }

        private ValueTask<int> EnqueueOp(bool isWrite, long offset, MemoryHandle pin, int length, CancellationToken cancellationToken)
        {
            if (cancellationToken.IsCancellationRequested)
            {
                pin.Dispose();
                return ValueTask.FromCanceled<int>(cancellationToken);
            }
            if (!TryEnterEnqueue())
            {
                pin.Dispose();
                var err = Volatile.Read(ref _fatalError) ?? new ObjectDisposedException(nameof(LinuxKernelAioAsyncBackend));
                return ValueTask.FromException<int>(err);
            }

            bool pinTransferred = false;
            try
            {
                var op = RentOp();
                short token = op.Initialize(isWrite, offset, pin, length, cancellationToken, _returnOpAction);
                pinTransferred = true;
                try
                {
                    _submitQueue.Enqueue(op);
                }
                catch
                {
                    op.DisposePinOnce();
                    throw;
                }
                Interlocked.MemoryBarrier();
                if (Volatile.Read(ref _reactorSleeping) != 0 && Interlocked.Exchange(ref _wakePending, 1) == 0)
                {
                    LinuxNativeIo.SignalEventFd(_wakeFd);
                }
                return new ValueTask<int>(op, token);
            }
            catch
            {
                if (!pinTransferred)
                {
                    pin.Dispose();
                }
                throw;
            }
            finally
            {
                Interlocked.Decrement(ref _enqueueState);
            }
        }

        internal LinuxPendingIoOp RentOp() => _opPool.Get();

        private void ReturnOpToPool(LinuxPendingIoOp op) => _opPool.Return(op);

        private bool TryEnterEnqueue()
        {
            while (true)
            {
                int current = Volatile.Read(ref _enqueueState);
                if ((current & EnqueueShutdownBit) != 0)
                {
                    return false;
                }
                if (Interlocked.CompareExchange(ref _enqueueState, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        private void CloseEnqueueGateAndWait(Exception? fatalError)
        {
            if (fatalError != null)
            {
                Interlocked.CompareExchange(ref _fatalError, fatalError, null);
            }
            while (true)
            {
                int current = Volatile.Read(ref _enqueueState);
                if ((current & EnqueueShutdownBit) != 0)
                {
                    break;
                }
                if (Interlocked.CompareExchange(ref _enqueueState, current | EnqueueShutdownBit, current) == current)
                {
                    break;
                }
            }
            var sw = default(SpinWait);
            while ((Volatile.Read(ref _enqueueState) & EnqueueActiveMask) != 0)
            {
                sw.SpinOnce();
            }
        }

        private void ReactorLoop()
        {
            var deferredQueue = new Queue<LinuxPendingIoOp>();
            var batchSlots = new int[MaxInFlight];
            LinuxNativeIo.LinuxPollFd* pollFds = stackalloc LinuxNativeIo.LinuxPollFd[2];
            pollFds[0].Fd = _wakeFd;
            pollFds[0].Events = LinuxNativeIo.POLLIN;
            pollFds[1].Fd = _aioEventFd;
            pollFds[1].Events = LinuxNativeIo.POLLIN;

            int inFlightCount = 0;

            while (true)
            {
                // 1. Drain completions first so freed slots are immediately available for queued work.
                int reaped = ReapCompletions(deferredQueue, ref inFlightCount, out int reapFatalErrno);
                if (reapFatalErrno != 0)
                {
                    FailAllOpsOnFatalAioError(deferredQueue, "io_getevents", reapFatalErrno, ref inFlightCount);
                    break;
                }

                // 2. Batch-prepare pending operations into free IOCB slots and submit with a single io_submit.
                int batchCount = 0;
                while (_freeCount > 0 && batchCount < MaxInFlight)
                {
                    LinuxPendingIoOp? op;
                    if (deferredQueue.Count > 0)
                    {
                        op = deferredQueue.Dequeue();
                    }
                    else if (!_submitQueue.TryDequeue(out op))
                    {
                        break;
                    }

                    if (op.CancellationToken.IsCancellationRequested)
                    {
                        op.DisposePinOnce();
                        op.CompleteCanceled(op.CancellationToken);
                        continue;
                    }

                    int slotIdx = _freeSlots[--_freeCount];
                    uint gen = ++_nextGen;
                    _inFlight[slotIdx] = op;
                    _inFlightGen[slotIdx] = gen;
                    PrepareIocb(slotIdx, gen, op);
                    batchSlots[batchCount] = slotIdx;
                    _submitPtrs[batchCount] = _iocbs + slotIdx;
                    batchCount++;
                }

                bool submitStalledOnFull = false;
                if (batchCount > 0)
                {
                    SubmitBatch(batchSlots, batchCount, deferredQueue, ref inFlightCount, out submitStalledOnFull);
                }

                // 3. Reap any completions that finished synchronously during io_submit.
                reaped += ReapCompletions(deferredQueue, ref inFlightCount, out reapFatalErrno);
                if (reapFatalErrno != 0)
                {
                    FailAllOpsOnFatalAioError(deferredQueue, "io_getevents", reapFatalErrno, ref inFlightCount);
                    break;
                }

                if (Volatile.Read(ref _shutdownRequested) != 0 &&
                    inFlightCount == 0 &&
                    deferredQueue.Count == 0 &&
                    _submitQueue.IsEmpty)
                {
                    break;
                }

                bool canSubmitMoreNow = !submitStalledOnFull && _freeCount > 0 && (deferredQueue.Count > 0 || !_submitQueue.IsEmpty);
                if (reaped > 0 || canSubmitMoreNow)
                {
                    continue;
                }

                // 4. Sleep on [wakeFd] when idle or [wakeFd, aioEventFd] when in-flight using lost-wakeup-free protocol.
                Volatile.Write(ref _wakePending, 0);
                Volatile.Write(ref _reactorSleeping, 1);
                Interlocked.MemoryBarrier();

                bool wokeEarly =
                    (!submitStalledOnFull && _freeCount > 0 && (!_submitQueue.IsEmpty || deferredQueue.Count > 0)) ||
                    (Volatile.Read(ref _shutdownRequested) != 0 && inFlightCount == 0 && _submitQueue.IsEmpty && deferredQueue.Count == 0);
                if (wokeEarly)
                {
                    Volatile.Write(ref _reactorSleeping, 0);
                    continue;
                }

                pollFds[0].Revents = 0;
                pollFds[1].Revents = 0;
                // Watch _aioEventFd only while IOCBs are in flight so a stale eventfd count can never spin an idle reactor.
                nuint nfds = inFlightCount > 0 ? (nuint)2 : (nuint)1;
                int pollTimeoutMs = submitStalledOnFull && inFlightCount == 0 ? 1 : -1;
                OnBeforePollWaitForTests?.Invoke();

                int pollRc;
                int pollErrno = 0;
                var pollOverride = PollOverrideHookForTests;
                if (pollOverride != null)
                {
                    pollErrno = pollOverride();
                    pollRc = pollErrno == 0 ? 0 : -1;
                }
                else
                {
                    pollRc = LinuxNativeIo.poll(pollFds, nfds, pollTimeoutMs);
                    if (pollRc < 0)
                    {
                        pollErrno = Marshal.GetLastWin32Error();
                    }
                }
                Volatile.Write(ref _reactorSleeping, 0);

                if (pollRc < 0)
                {
                    if (pollErrno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    FailAllOpsOnFatalAioError(deferredQueue, "poll", pollErrno, ref inFlightCount);
                    break;
                }

                if (pollRc > 0)
                {
                    const short fatalMask = LinuxNativeIo.POLLERR | LinuxNativeIo.POLLHUP | LinuxNativeIo.POLLNVAL;
                    if ((pollFds[0].Revents & fatalMask) != 0 ||
                        (nfds > 1 && (pollFds[1].Revents & fatalMask) != 0))
                    {
                        FailAllOpsOnFatalAioError(deferredQueue, "poll", LinuxNativeIo.EBADF, ref inFlightCount);
                        break;
                    }
                    if ((pollFds[0].Revents & LinuxNativeIo.POLLIN) != 0)
                    {
                        LinuxNativeIo.DrainEventFd(_wakeFd);
                    }
                }
            }
        }

        private void PrepareIocb(int slotIdx, uint gen, LinuxPendingIoOp op)
        {
            ref var iocb = ref _iocbs[slotIdx];
            iocb = default;
            iocb.AioData = EncodeUserData(slotIdx, gen);
            iocb.AioLioOpcode = op.IsWrite ? LinuxNativeIo.IOCB_CMD_PWRITE : LinuxNativeIo.IOCB_CMD_PREAD;
            iocb.AioFildes = (uint)_fd;
            iocb.AioBuf = (ulong)op.Pointer;
            iocb.AioNbytes = (ulong)op.Length;
            iocb.AioOffset = op.Offset;
            iocb.AioFlags = LinuxNativeIo.IOCB_FLAG_RESFD;
            iocb.AioResfd = (uint)_aioEventFd;
        }

        private void SubmitBatch(
            int[] batchSlots,
            int batchCount,
            Queue<LinuxPendingIoOp> deferredQueue,
            ref int inFlightCount,
            out bool stalledOnFull)
        {
            stalledOnFull = false;
            int offset = 0;
            while (offset < batchCount)
            {
                int remaining = batchCount - offset;
                bool failedSingle = false;
                nint rc;
                int submitErrno = 0;
                while (true)
                {
                    int submitCount = remaining;
                    nint decision = SubmitOverrideHookForTests?.Invoke(remaining) ?? 0;
                    if (decision < 0)
                    {
                        rc = -1;
                        submitErrno = (int)(-decision);
                    }
                    else
                    {
                        if (decision > 0 && decision < submitCount)
                        {
                            submitCount = (int)decision;
                        }
                        rc = LinuxNativeIo.Syscall3(_syscalls.IoSubmit, (nint)_aioCtx, submitCount, (nint)(_submitPtrs + offset));
                        if (rc < 0)
                        {
                            submitErrno = Marshal.GetLastWin32Error();
                        }
                    }

                    if (rc >= 0)
                    {
                        break;
                    }
                    if (submitErrno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    if (submitErrno == LinuxNativeIo.EAGAIN)
                    {
                        stalledOnFull = true;
                        RequeueUnsubmitted(batchSlots, offset, batchCount, deferredQueue);
                        return;
                    }

                    // Isolate a single failing op when submitting a multi-op batch so sibling ops are not needlessly failed.
                    if (remaining > 1)
                    {
                        SubmitOneByOne(batchSlots, offset, batchCount, deferredQueue, ref inFlightCount, out stalledOnFull);
                        return;
                    }

                    FailUnsubmittedSlot(batchSlots[offset], submitErrno);
                    offset++;
                    failedSingle = true;
                    break;
                }

                if (failedSingle)
                {
                    continue;
                }
                if (rc == 0)
                {
                    stalledOnFull = true;
                    RequeueUnsubmitted(batchSlots, offset, batchCount, deferredQueue);
                    return;
                }

                int submitted = (int)rc;
                inFlightCount += submitted;
                Volatile.Write(ref _inFlightCountForTests, inFlightCount);
                offset += submitted;
                if (submitted < remaining)
                {
                    stalledOnFull = true;
                    RequeueUnsubmitted(batchSlots, offset, batchCount, deferredQueue);
                    return;
                }
            }
        }

        private void SubmitOneByOne(
            int[] batchSlots,
            int start,
            int end,
            Queue<LinuxPendingIoOp> deferredQueue,
            ref int inFlightCount,
            out bool stalledOnFull)
        {
            stalledOnFull = false;
            for (int i = start; i < end; i++)
            {
                while (true)
                {
                    nint rc;
                    int submitErrno = 0;
                    nint decision = SubmitOverrideHookForTests?.Invoke(1) ?? 0;
                    if (decision < 0)
                    {
                        rc = -1;
                        submitErrno = (int)(-decision);
                    }
                    else
                    {
                        rc = LinuxNativeIo.Syscall3(_syscalls.IoSubmit, (nint)_aioCtx, 1, (nint)(_submitPtrs + i));
                        if (rc < 0)
                        {
                            submitErrno = Marshal.GetLastWin32Error();
                        }
                    }

                    if (rc == 1)
                    {
                        inFlightCount++;
                        Volatile.Write(ref _inFlightCountForTests, inFlightCount);
                        break;
                    }
                    if (rc == 0)
                    {
                        stalledOnFull = true;
                        RequeueUnsubmitted(batchSlots, i, end, deferredQueue);
                        return;
                    }
                    if (submitErrno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    if (submitErrno == LinuxNativeIo.EAGAIN)
                    {
                        stalledOnFull = true;
                        RequeueUnsubmitted(batchSlots, i, end, deferredQueue);
                        return;
                    }
                    FailUnsubmittedSlot(batchSlots[i], submitErrno);
                    break;
                }
            }
        }

        private void RequeueUnsubmitted(int[] batchSlots, int start, int end, Queue<LinuxPendingIoOp> deferredQueue)
        {
            for (int i = start; i < end; i++)
            {
                int slotIdx = batchSlots[i];
                var op = _inFlight[slotIdx];
                _inFlight[slotIdx] = null;
                _freeSlots[_freeCount++] = slotIdx;
                if (op != null)
                {
                    deferredQueue.Enqueue(op);
                }
            }
        }

        private void FailUnsubmittedSlot(int slotIdx, int errno)
        {
            var op = _inFlight[slotIdx];
            _inFlight[slotIdx] = null;
            _freeSlots[_freeCount++] = slotIdx;
            if (op == null)
            {
                return;
            }
            op.DisposePinOnce();
            string opName = op.IsWrite ? "pwrite" : "pread";
            op.CompleteException(new IOException(
                $"Linux kernel AIO io_submit({opName}) failed on '{_filePath}' (errno={errno}): {new Win32Exception(errno).Message}",
                errno));
        }

        private int ReapCompletions(Queue<LinuxPendingIoOp> deferredQueue, ref int inFlightCount, out int fatalErrno)
        {
            fatalErrno = 0;
            if (inFlightCount == 0)
            {
                return 0;
            }

            // Drain aioEventFd BEFORE io_getevents so any completion arriving afterward keeps aioEventFd readable for poll().
            LinuxNativeIo.DrainEventFd(_aioEventFd);

            var holdGate = HoldReapGateForTests;
            if (holdGate != null && holdGate())
            {
                return 0;
            }

            int totalReaped = 0;
            LinuxNativeIo.LinuxTimespec zeroTimeout = default;
            while (inFlightCount > 0)
            {
                nint got = LinuxNativeIo.Syscall5(
                    _syscalls.IoGetevents,
                    (nint)_aioCtx,
                    0,
                    MaxInFlight,
                    (nint)_events,
                    (nint)(&zeroTimeout));
                if (got < 0)
                {
                    int errno = Marshal.GetLastWin32Error();
                    if (errno == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    fatalErrno = errno;
                    break;
                }
                if (got == 0)
                {
                    break;
                }

                int count = (int)got;
                totalReaped += count;
                for (int i = 0; i < count; i++)
                {
                    var ev = _events[i];
                    int slotIdx = (int)(ev.Data & 0xFFFFu);
                    uint gen = (uint)(ev.Data >> 16);
                    if ((uint)slotIdx >= MaxInFlight)
                    {
                        continue;
                    }
                    var op = _inFlight[slotIdx];
                    if (op == null || _inFlightGen[slotIdx] != gen)
                    {
                        continue;
                    }

                    _inFlight[slotIdx] = null;
                    _freeSlots[_freeCount++] = slotIdx;
                    inFlightCount--;
                    Volatile.Write(ref _inFlightCountForTests, inFlightCount);

                    long evRes = ev.Res;
                    var errOverride = CompletionErrnoOverrideHookForTests;
                    if (errOverride != null)
                    {
                        int injected = errOverride(evRes);
                        if (injected != 0)
                        {
                            evRes = -injected;
                        }
                    }

                    if (evRes >= 0)
                    {
                        op.DisposePinOnce();
                        op.CompleteResult((int)evRes);
                    }
                    else
                    {
                        int errno = (int)(-evRes);
                        if (errno == LinuxNativeIo.EINTR || errno == LinuxNativeIo.EAGAIN)
                        {
                            // Keep buffer pinned until the retried operation completes in the kernel.
                            deferredQueue.Enqueue(op);
                        }
                        else if (errno == LinuxNativeIo.ECANCELED)
                        {
                            op.DisposePinOnce();
                            op.CompleteCanceled(op.CancellationToken);
                        }
                        else
                        {
                            op.DisposePinOnce();
                            string opName = op.IsWrite ? "pwrite" : "pread";
                            op.CompleteException(new IOException(
                                $"Linux kernel AIO {opName} failed on '{_filePath}' (errno={errno}): {new Win32Exception(errno).Message}",
                                errno));
                        }
                    }
                }
            }

            return totalReaped;
        }

        private bool TryDestroyAioContextOnce()
        {
            if (_aioCtx == 0)
            {
                return false;
            }
            int state = Volatile.Read(ref _aioCtxDestroyState);
            if (state == 1)
            {
                return true;
            }
            if (state == 2)
            {
                return false;
            }
            if (Interlocked.CompareExchange(ref _aioCtxDestroyState, -1, 0) != 0)
            {
                return Volatile.Read(ref _aioCtxDestroyState) == 1;
            }
            while (true)
            {
                nint rc = LinuxNativeIo.Syscall1(_syscalls.IoDestroy, (nint)_aioCtx);
                if (rc == 0)
                {
                    Volatile.Write(ref _aioCtxDestroyState, 1);
                    return true;
                }
                int errno = Marshal.GetLastWin32Error();
                if (errno == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                Volatile.Write(ref _aioCtxDestroyState, 2);
                return false;
            }
        }

        private void FailAllOpsOnFatalAioError(Queue<LinuxPendingIoOp> deferredQueue, string sourceCall, int errno, ref int inFlightCount)
        {
            var err = new IOException(
                $"Linux kernel AIO {sourceCall} failed on '{_filePath}' (errno={errno}): {new Win32Exception(errno).Message}",
                errno);

            // Close admission before draining so no concurrent or subsequent EnqueueOp can hang on a dead reactor.
            CloseEnqueueGateAndWait(err);

            while (deferredQueue.Count > 0)
            {
                var op = deferredQueue.Dequeue();
                op.DisposePinOnce();
                op.CompleteException(err);
            }
            while (_submitQueue.TryDequeue(out var op))
            {
                op.DisposePinOnce();
                op.CompleteException(err);
            }

            if (inFlightCount == 0)
            {
                return;
            }

            // Synchronously quiesce all in-flight kernel DMA via io_destroy BEFORE completing awaiters or releasing buffers.
            if (TryDestroyAioContextOnce())
            {
                for (int i = 0; i < _inFlight.Length; i++)
                {
                    var op = _inFlight[i];
                    if (op != null)
                    {
                        _inFlight[i] = null;
                        inFlightCount--;
                        Volatile.Write(ref _inFlightCountForTests, inFlightCount);
                        op.DisposePinOnce();
                        op.CompleteException(err);
                    }
                }
            }
            else
            {
                // Quiescence could not be confirmed; keep in-flight buffers and native arrays intact rather than risking DMA UAF.
                _hasUnquiescedInFlight = true;
            }
        }

        private static ulong EncodeUserData(int slotIdx, uint gen)
        {
            return ((ulong)gen << 16) | (uint)slotIdx;
        }

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            CloseEnqueueGateAndWait(fatalError: null);

            Volatile.Write(ref _shutdownRequested, 1);
            Interlocked.MemoryBarrier();
            LinuxNativeIo.SignalEventFd(_wakeFd);
            _reactorThread.Join();

            var disposeErr = Volatile.Read(ref _fatalError) ?? new ObjectDisposedException(nameof(LinuxKernelAioAsyncBackend));
            while (_submitQueue.TryDequeue(out var straggler))
            {
                straggler.DisposePinOnce();
                straggler.CompleteException(disposeErr);
            }

            _ = TryDestroyAioContextOnce();
            if (!_hasUnquiescedInFlight)
            {
                NativeMemory.AlignedFree(_events);
                NativeMemory.AlignedFree(_submitPtrs);
                NativeMemory.AlignedFree(_iocbs);
            }
            _ = LinuxNativeIo.close(_aioEventFd);
            _ = LinuxNativeIo.close(_wakeFd);
        }
    }
}
