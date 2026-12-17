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
using System.Numerics;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Spill
{
    /// <summary>Tier-1 Linux io_uring async backend using a single reactor thread with single-syscall submission batching.</summary>
    internal sealed unsafe class LinuxIoUringAsyncBackend : ILinuxAsyncIoBackend
    {
        private const uint RequestedRingEntries = 128;
        private const int MaxPooledOps = 128;
        private const ulong WakePollUserData = ulong.MaxValue;
        private const ulong ProbeNopUserData = ulong.MaxValue - 1;
        private const int EnqueueShutdownBit = unchecked((int)0x8000_0000);
        private const int EnqueueActiveMask = 0x7FFF_FFFF;

        private readonly int _fd;
        private readonly string _filePath;
        private LinuxAsyncSyscallNumbers _syscalls;

        private int _ringFd = -1;
        private int _wakeFd = -1;
        private IntPtr _sqRingPtr = LinuxNativeIo.MapFailed;
        private nuint _sqRingSize;
        private IntPtr _cqRingPtr = LinuxNativeIo.MapFailed;
        private nuint _cqRingSize;
        private bool _singleMmap;
        private IntPtr _sqesPtr = LinuxNativeIo.MapFailed;
        private nuint _sqesSize;

        private uint* _sqHead;
        private uint* _sqTail;
        private uint _sqMask;
        private uint _sqEntries;
        private uint* _sqArray;
        private LinuxNativeIo.IoUringSqe* _sqes;

        private uint* _cqHead;
        private uint* _cqTail;
        private uint _cqMask;
        private LinuxNativeIo.IoUringCqe* _cqes;

        private int _maxInFlight;
        private LinuxNativeIo.IoVec* _iovecs;
        private LinuxPendingIoOp?[] _inFlight = Array.Empty<LinuxPendingIoOp?>();
        private uint[] _inFlightGen = Array.Empty<uint>();
        private uint[] _inFlightSqSeq = Array.Empty<uint>();
        private int[] _freeSlots = Array.Empty<int>();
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
        private int _disposed;
        private Exception? _fatalError;
        private bool _hasUnquiescedInFlight;
        private int _inFlightCountForTests;
        private uint _initSqHeadForTests;

        /// <summary>Optional test hook invoked on the reactor thread right before a blocking io_uring_enter wait.</summary>
        internal Action? OnBeforeEnterWaitForTests { get; set; }

        /// <summary>Optional test hook returning 0 for real io_uring_enter or a positive errno to simulate enter errors.</summary>
        internal Func<uint, uint, uint, int>? EnterErrnoHookForTests { get; set; }

        /// <summary>Optional test hook returning 0 to use real CQE result or a positive errno (e.g. EINTR/EAGAIN) to test retry.</summary>
        internal Func<int, int>? CompletionErrnoOverrideHookForTests { get; set; }

        internal int InFlightCountForTests => Volatile.Read(ref _inFlightCountForTests);

        internal int QueuedCountForTests => _submitQueue.Count;

        internal int MaxInFlightForTests => _maxInFlight;

        internal uint InitSqHeadForTests => Volatile.Read(ref _initSqHeadForTests);

        internal uint SqHeadForTests
        {
            get
            {
                uint* sqHeadPtr = _sqHead;
                return sqHeadPtr != null ? Volatile.Read(ref *sqHeadPtr) : 0;
            }
        }

        internal bool HasKernelConsumedUserOpForTests
        {
            get
            {
                uint* sqHeadPtr = _sqHead;
                if (sqHeadPtr == null || _inFlight == null)
                {
                    return false;
                }
                for (int i = 0; i < _inFlight.Length; i++)
                {
                    var op = Volatile.Read(ref _inFlight[i]);
                    if (op != null)
                    {
                        uint sqSeq = _inFlightSqSeq[i];
                        uint sqHead = Volatile.Read(ref *sqHeadPtr);
                        if (ReferenceEquals(Volatile.Read(ref _inFlight[i]), op) &&
                            unchecked((int)(sqSeq - sqHead)) < 0)
                        {
                            return true;
                        }
                    }
                }
                return false;
            }
        }

        private LinuxIoUringAsyncBackend(int fd, string filePath, LinuxAsyncSyscallNumbers syscalls)
        {
            _fd = fd;
            _filePath = filePath;
            _syscalls = syscalls;
            _returnOpAction = ReturnOpToPool;
            _reactorThread = new Thread(ReactorThreadMain)
            {
                IsBackground = true,
                Name = "Flowtide-Spill-IoUring"
            };
        }

        public LinuxAsyncIoBackendKind Kind => LinuxAsyncIoBackendKind.IoUring;

        public static bool TryCreate(
            int fd,
            string filePath,
            LinuxAsyncSyscallNumbers syscalls,
            [NotNullWhen(true)] out LinuxIoUringAsyncBackend? backend,
            out int failureErrno)
        {
            backend = null;
            failureErrno = 0;

            var hook = LinuxAsyncIoFactory.ProbeIoUringHookForTests;
            if (hook != null)
            {
                int injectedErrno = hook();
                if (injectedErrno != 0)
                {
                    failureErrno = injectedErrno;
                    return false;
                }
            }

            // Perform io_uring_setup and initial probe on the reactor thread so kernel 5.10/5.11 task refs exit with it.
            var candidate = new LinuxIoUringAsyncBackend(fd, filePath, syscalls);
            var initTcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
            try
            {
                candidate._reactorThread.UnsafeStart(initTcs);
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

            int initErrno = initTcs.Task.GetAwaiter().GetResult();
            if (initErrno != 0)
            {
                candidate._reactorThread.Join();
                failureErrno = initErrno;
                return false;
            }

            backend = candidate;
            return true;
        }

        private void ReactorThreadMain(object? state)
        {
            var initTcs = (TaskCompletionSource<int>)state!;
            bool initialized = false;
            try
            {
                if (!InitializeRingOnReactorThread(out int failureErrno))
                {
                    initTcs.TrySetResult(failureErrno != 0 ? failureErrno : LinuxNativeIo.EINVAL);
                    return;
                }
                initialized = true;
                initTcs.TrySetResult(0);
            }
            catch (Exception)
            {
                initTcs.TrySetResult(LinuxNativeIo.ENOMEM);
                return;
            }

            if (initialized)
            {
                try
                {
                    ReactorLoop();
                }
                finally
                {
                    CleanupRingOnReactorThread();
                }
            }
        }

        private bool InitializeRingOnReactorThread(out int failureErrno)
        {
            failureErrno = 0;
            int ringFd = -1;
            int wakeFd = -1;
            IntPtr sqRingPtr = LinuxNativeIo.MapFailed;
            IntPtr cqRingPtr = LinuxNativeIo.MapFailed;
            IntPtr sqesPtr = LinuxNativeIo.MapFailed;
            nuint sqRingSize = 0;
            nuint cqRingSize = 0;
            nuint sqesSize = 0;
            bool singleMmap = false;
            LinuxNativeIo.IoVec* iovecs = null;

            try
            {
                LinuxNativeIo.IoUringParams p = default;
                nint setupRc;
                while (true)
                {
                    setupRc = LinuxNativeIo.Syscall2(_syscalls.IoUringSetup, (nint)RequestedRingEntries, (nint)(&p));
                    if (setupRc >= 0)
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

                ringFd = (int)setupRc;
                if (p.SqEntries < 4 || p.CqEntries < 4 || !BitOperations.IsPow2(p.SqEntries) || !BitOperations.IsPow2(p.CqEntries))
                {
                    failureErrno = LinuxNativeIo.EINVAL;
                    return false;
                }

                sqRingSize = checked((nuint)p.SqOff.Array + (nuint)p.SqEntries * sizeof(uint));
                cqRingSize = checked((nuint)p.CqOff.Cqes + (nuint)p.CqEntries * (nuint)sizeof(LinuxNativeIo.IoUringCqe));
                singleMmap = (p.Features & LinuxNativeIo.IORING_FEAT_SINGLE_MMAP) != 0;
                if (singleMmap)
                {
                    if (cqRingSize > sqRingSize)
                    {
                        sqRingSize = cqRingSize;
                    }
                    cqRingSize = sqRingSize;
                }

                int mmapFlags = LinuxNativeIo.MAP_SHARED | LinuxNativeIo.MAP_POPULATE;
                sqRingPtr = LinuxNativeIo.mmap(IntPtr.Zero, sqRingSize, LinuxNativeIo.PROT_READ | LinuxNativeIo.PROT_WRITE, mmapFlags, ringFd, LinuxNativeIo.IORING_OFF_SQ_RING);
                if (sqRingPtr == LinuxNativeIo.MapFailed)
                {
                    failureErrno = Marshal.GetLastWin32Error();
                    return false;
                }

                if (singleMmap)
                {
                    cqRingPtr = sqRingPtr;
                }
                else
                {
                    cqRingPtr = LinuxNativeIo.mmap(IntPtr.Zero, cqRingSize, LinuxNativeIo.PROT_READ | LinuxNativeIo.PROT_WRITE, mmapFlags, ringFd, LinuxNativeIo.IORING_OFF_CQ_RING);
                    if (cqRingPtr == LinuxNativeIo.MapFailed)
                    {
                        failureErrno = Marshal.GetLastWin32Error();
                        return false;
                    }
                }

                sqesSize = checked((nuint)p.SqEntries * (nuint)sizeof(LinuxNativeIo.IoUringSqe));
                sqesPtr = LinuxNativeIo.mmap(IntPtr.Zero, sqesSize, LinuxNativeIo.PROT_READ | LinuxNativeIo.PROT_WRITE, mmapFlags, ringFd, LinuxNativeIo.IORING_OFF_SQES);
                if (sqesPtr == LinuxNativeIo.MapFailed)
                {
                    failureErrno = Marshal.GetLastWin32Error();
                    return false;
                }

                wakeFd = LinuxNativeIo.eventfd(0, LinuxNativeIo.EFD_CLOEXEC | LinuxNativeIo.EFD_NONBLOCK);
                if (wakeFd < 0)
                {
                    failureErrno = Marshal.GetLastWin32Error();
                    return false;
                }

                // Verify io_uring_enter (NOP) and IORING_OP_POLL_ADD on wakeFd are permitted before publishing Tier 1.
                if (!ProbeNopAndPollAdd(ringFd, wakeFd, _syscalls, sqRingPtr, cqRingPtr, sqesPtr, in p, out failureErrno))
                {
                    return false;
                }

                int maxInFlight = (int)Math.Min(p.SqEntries - 1, RequestedRingEntries - 1);
                iovecs = (LinuxNativeIo.IoVec*)NativeMemory.AlignedAlloc((nuint)(maxInFlight * sizeof(LinuxNativeIo.IoVec)), 64);

                byte* sqBase = (byte*)sqRingPtr;
                byte* cqBase = (byte*)cqRingPtr;
                _ringFd = ringFd;
                _wakeFd = wakeFd;
                _sqRingPtr = sqRingPtr;
                _sqRingSize = sqRingSize;
                _cqRingPtr = cqRingPtr;
                _cqRingSize = cqRingSize;
                _singleMmap = singleMmap;
                _sqesPtr = sqesPtr;
                _sqesSize = sqesSize;

                _sqHead = (uint*)(sqBase + p.SqOff.Head);
                _sqTail = (uint*)(sqBase + p.SqOff.Tail);
                _sqMask = *(uint*)(sqBase + p.SqOff.RingMask);
                _sqEntries = *(uint*)(sqBase + p.SqOff.RingEntries);
                _sqArray = (uint*)(sqBase + p.SqOff.Array);
                _sqes = (LinuxNativeIo.IoUringSqe*)sqesPtr;

                _cqHead = (uint*)(cqBase + p.CqOff.Head);
                _cqTail = (uint*)(cqBase + p.CqOff.Tail);
                _cqMask = *(uint*)(cqBase + p.CqOff.RingMask);
                _cqes = (LinuxNativeIo.IoUringCqe*)(cqBase + p.CqOff.Cqes);
                Volatile.Write(ref _initSqHeadForTests, Volatile.Read(ref *_sqHead));

                _maxInFlight = maxInFlight;
                _iovecs = iovecs;
                _inFlight = new LinuxPendingIoOp?[maxInFlight];
                _inFlightGen = new uint[maxInFlight];
                _inFlightSqSeq = new uint[maxInFlight];
                _freeSlots = new int[maxInFlight];
                for (int i = 0; i < maxInFlight; i++)
                {
                    _freeSlots[i] = maxInFlight - 1 - i;
                }
                _freeCount = maxInFlight;

                ringFd = -1;
                wakeFd = -1;
                sqRingPtr = LinuxNativeIo.MapFailed;
                cqRingPtr = LinuxNativeIo.MapFailed;
                sqesPtr = LinuxNativeIo.MapFailed;
                iovecs = null;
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
            finally
            {
                if (iovecs != null)
                {
                    NativeMemory.AlignedFree(iovecs);
                }
                if (sqesPtr != LinuxNativeIo.MapFailed)
                {
                    _ = LinuxNativeIo.munmap(sqesPtr, sqesSize);
                }
                if (!singleMmap && cqRingPtr != LinuxNativeIo.MapFailed)
                {
                    _ = LinuxNativeIo.munmap(cqRingPtr, cqRingSize);
                }
                if (sqRingPtr != LinuxNativeIo.MapFailed)
                {
                    _ = LinuxNativeIo.munmap(sqRingPtr, sqRingSize);
                }
                if (ringFd >= 0)
                {
                    _ = LinuxNativeIo.close(ringFd);
                }
                if (wakeFd >= 0)
                {
                    _ = LinuxNativeIo.close(wakeFd);
                }
            }
        }

        private static bool ProbeNopAndPollAdd(
            int ringFd,
            int wakeFd,
            LinuxAsyncSyscallNumbers syscalls,
            IntPtr sqRingPtr,
            IntPtr cqRingPtr,
            IntPtr sqesPtr,
            in LinuxNativeIo.IoUringParams p,
            out int failureErrno)
        {
            failureErrno = 0;
            byte* sqBase = (byte*)sqRingPtr;
            byte* cqBase = (byte*)cqRingPtr;
            uint* sqTailPtr = (uint*)(sqBase + p.SqOff.Tail);
            uint sqMask = *(uint*)(sqBase + p.SqOff.RingMask);
            uint* sqArray = (uint*)(sqBase + p.SqOff.Array);
            var sqes = (LinuxNativeIo.IoUringSqe*)sqesPtr;

            uint* cqHeadPtr = (uint*)(cqBase + p.CqOff.Head);
            uint* cqTailPtr = (uint*)(cqBase + p.CqOff.Tail);
            uint cqMask = *(uint*)(cqBase + p.CqOff.RingMask);
            var cqes = (LinuxNativeIo.IoUringCqe*)(cqBase + p.CqOff.Cqes);

            // 1. Probe IORING_OP_NOP.
            uint tail = *sqTailPtr;
            uint sqIdx = tail & sqMask;
            sqes[sqIdx] = default;
            sqes[sqIdx].Opcode = LinuxNativeIo.IORING_OP_NOP;
            sqes[sqIdx].UserData = ProbeNopUserData;
            sqArray[sqIdx] = sqIdx;
            Volatile.Write(ref *sqTailPtr, ++tail);

            if (!SubmitAndWaitSingleProbeCqe(ringFd, syscalls, cqHeadPtr, cqTailPtr, cqMask, cqes, ProbeNopUserData, out int nopRes, out failureErrno))
            {
                return false;
            }
            if (nopRes != 0)
            {
                failureErrno = nopRes < 0 ? -nopRes : LinuxNativeIo.EINVAL;
                return false;
            }

            // 2. Probe IORING_OP_POLL_ADD against a pre-signaled wakeFd so blocked POLL_ADD degrades cleanly to Tier 2/3.
            LinuxNativeIo.SignalEventFd(wakeFd);
            sqIdx = tail & sqMask;
            sqes[sqIdx] = default;
            sqes[sqIdx].Opcode = LinuxNativeIo.IORING_OP_POLL_ADD;
            sqes[sqIdx].Fd = wakeFd;
            sqes[sqIdx].OpFlags = (uint)LinuxNativeIo.POLLIN;
            sqes[sqIdx].UserData = WakePollUserData;
            sqArray[sqIdx] = sqIdx;
            Volatile.Write(ref *sqTailPtr, ++tail);

            bool pollOk = SubmitAndWaitSingleProbeCqe(ringFd, syscalls, cqHeadPtr, cqTailPtr, cqMask, cqes, WakePollUserData, out int pollRes, out failureErrno);
            LinuxNativeIo.DrainEventFd(wakeFd);
            if (!pollOk)
            {
                return false;
            }
            if (pollRes < 0)
            {
                failureErrno = -pollRes;
                return false;
            }
            return true;
        }

        private static bool SubmitAndWaitSingleProbeCqe(
            int ringFd,
            LinuxAsyncSyscallNumbers syscalls,
            uint* cqHeadPtr,
            uint* cqTailPtr,
            uint cqMask,
            LinuxNativeIo.IoUringCqe* cqes,
            ulong expectedUserData,
            out int cqeRes,
            out int failureErrno)
        {
            cqeRes = 0;
            failureErrno = 0;
            uint remainingToSubmit = 1;
            while (*cqHeadPtr == Volatile.Read(ref *cqTailPtr))
            {
                nint rc = LinuxNativeIo.Syscall6(
                    syscalls.IoUringEnter,
                    ringFd,
                    (nint)remainingToSubmit,
                    1,
                    (nint)LinuxNativeIo.IORING_ENTER_GETEVENTS,
                    IntPtr.Zero,
                    0);
                if (rc >= 0)
                {
                    uint consumed = (uint)rc;
                    remainingToSubmit = consumed >= remainingToSubmit ? 0 : remainingToSubmit - consumed;
                    continue;
                }
                int errno = Marshal.GetLastWin32Error();
                if (errno == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                failureErrno = errno;
                return false;
            }

            uint cqHead = *cqHeadPtr;
            var cqe = cqes[cqHead & cqMask];
            Volatile.Write(ref *cqHeadPtr, cqHead + 1);
            if (cqe.UserData != expectedUserData)
            {
                failureErrno = LinuxNativeIo.EINVAL;
                return false;
            }
            cqeRes = cqe.Res;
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
                var err = Volatile.Read(ref _fatalError) ?? new ObjectDisposedException(nameof(LinuxIoUringAsyncBackend));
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
            var retryQueue = new Queue<LinuxPendingIoOp>();
            uint sqTail = *_sqTail;
            uint unsubmitted = 0;
            bool wakePollArmed = false;
            int inFlightCount = 0;

            while (true)
            {
                uint sqHead = Volatile.Read(ref *_sqHead);
                uint sqSpace = _sqEntries - (sqTail - sqHead);

                // Arm wake eventfd POLL_ADD first so the dedicated reserved SQE is never starved.
                if (!wakePollArmed && sqSpace > 0)
                {
                    LinuxNativeIo.DrainEventFd(_wakeFd);
                    uint sqIdx = sqTail & _sqMask;
                    ref var sqe = ref _sqes[sqIdx];
                    sqe = default;
                    sqe.Opcode = LinuxNativeIo.IORING_OP_POLL_ADD;
                    sqe.Fd = _wakeFd;
                    sqe.OpFlags = (uint)LinuxNativeIo.POLLIN;
                    sqe.UserData = WakePollUserData;
                    _sqArray[sqIdx] = sqIdx;
                    sqTail++;
                    unsubmitted++;
                    sqSpace--;
                    wakePollArmed = true;
                }

                // Reserve 1 SQE if wakePollArmed is false so we can re-arm it once space clears.
                uint userSqBudget = wakePollArmed ? sqSpace : (sqSpace > 0 ? sqSpace - 1 : 0);
                while (_freeCount > 0 && userSqBudget > 0)
                {
                    LinuxPendingIoOp? op;
                    if (retryQueue.Count > 0)
                    {
                        op = retryQueue.Dequeue();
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
                    _inFlightGen[slotIdx] = gen;
                    _inFlightSqSeq[slotIdx] = sqTail;
                    Volatile.Write(ref _inFlight[slotIdx], op);
                    inFlightCount++;
                    Volatile.Write(ref _inFlightCountForTests, inFlightCount);

                    _iovecs[slotIdx].Base = (nint)op.Pointer;
                    _iovecs[slotIdx].Len = (nuint)op.Length;

                    uint sqIdx = sqTail & _sqMask;
                    ref var sqe = ref _sqes[sqIdx];
                    sqe = default;
                    sqe.Opcode = op.IsWrite ? LinuxNativeIo.IORING_OP_WRITEV : LinuxNativeIo.IORING_OP_READV;
                    sqe.Fd = _fd;
                    sqe.Off = (ulong)op.Offset;
                    sqe.Addr = (ulong)(_iovecs + slotIdx);
                    sqe.Len = 1;
                    sqe.UserData = EncodeUserData(slotIdx, gen);
                    _sqArray[sqIdx] = sqIdx;

                    sqTail++;
                    unsubmitted++;
                    userSqBudget--;
                }

                if (unsubmitted > 0)
                {
                    Volatile.Write(ref *_sqTail, sqTail);
                }

                bool hasReadyCqes = *_cqHead != Volatile.Read(ref *_cqTail);
                if (unsubmitted == 0 && !hasReadyCqes &&
                    Volatile.Read(ref _shutdownRequested) != 0 &&
                    inFlightCount == 0 &&
                    retryQueue.Count == 0 &&
                    _submitQueue.IsEmpty)
                {
                    break;
                }

                bool canSubmitMoreNow = _freeCount > 0 && (retryQueue.Count > 0 || !_submitQueue.IsEmpty);
                bool needWait = !hasReadyCqes && !canSubmitMoreNow;

                if (needWait)
                {
                    Volatile.Write(ref _wakePending, 0);
                    Volatile.Write(ref _reactorSleeping, 1);
                    Interlocked.MemoryBarrier();

                    bool wokeEarly =
                        (_freeCount > 0 && (!_submitQueue.IsEmpty || retryQueue.Count > 0)) ||
                        (Volatile.Read(ref _shutdownRequested) != 0 && inFlightCount == 0 && _submitQueue.IsEmpty && retryQueue.Count == 0);
                    if (wokeEarly)
                    {
                        Volatile.Write(ref _reactorSleeping, 0);
                        if (unsubmitted == 0)
                        {
                            continue;
                        }
                        needWait = false;
                    }
                }

                bool transientEnterBackoff = false;
                if (unsubmitted > 0 || needWait)
                {
                    if (needWait)
                    {
                        OnBeforeEnterWaitForTests?.Invoke();
                    }
                    uint minComplete = needWait ? 1u : 0u;
                    uint enterFlags = needWait ? LinuxNativeIo.IORING_ENTER_GETEVENTS : 0u;
                    nint rc = InvokeIoUringEnter(unsubmitted, minComplete, enterFlags, out int enterErrno);
                    Volatile.Write(ref _reactorSleeping, 0);

                    if (rc >= 0)
                    {
                        uint consumed = (uint)rc;
                        unsubmitted = consumed >= unsubmitted ? 0 : unsubmitted - consumed;
                    }
                    else
                    {
                        if (enterErrno == LinuxNativeIo.EBUSY || enterErrno == LinuxNativeIo.EAGAIN)
                        {
                            transientEnterBackoff = true;
                        }
                        else if (enterErrno != LinuxNativeIo.EINTR)
                        {
                            FailAllOpsOnFatalRingError(retryQueue, "io_uring_enter", enterErrno, ref inFlightCount);
                            break;
                        }
                    }
                }

                int reaped = DrainCompletions(retryQueue, ref wakePollArmed, ref inFlightCount, fatalDrainError: null, out int wakePollFatalErrno);
                if (wakePollFatalErrno != 0)
                {
                    FailAllOpsOnFatalRingError(retryQueue, "poll_add", wakePollFatalErrno, ref inFlightCount);
                    break;
                }

                if (transientEnterBackoff && reaped == 0)
                {
                    // Block for a CQE only when at least one user SQE has actually been consumed by the kernel.
                    if (HasKernelConsumedUserOp(Volatile.Read(ref *_sqHead)))
                    {
                        nint waitRc = InvokeIoUringEnter(0u, 1u, LinuxNativeIo.IORING_ENTER_GETEVENTS, out int waitErrno);
                        if (waitRc < 0)
                        {
                            if (waitErrno != LinuxNativeIo.EINTR && waitErrno != LinuxNativeIo.EBUSY && waitErrno != LinuxNativeIo.EAGAIN)
                            {
                                FailAllOpsOnFatalRingError(retryQueue, "io_uring_enter", waitErrno, ref inFlightCount);
                                break;
                            }
                        }
                        DrainCompletions(retryQueue, ref wakePollArmed, ref inFlightCount, fatalDrainError: null, out wakePollFatalErrno);
                        if (wakePollFatalErrno != 0)
                        {
                            FailAllOpsOnFatalRingError(retryQueue, "poll_add", wakePollFatalErrno, ref inFlightCount);
                            break;
                        }
                    }
                    else
                    {
                        Thread.Sleep(1);
                    }
                }
            }
        }

        private nint InvokeIoUringEnter(uint toSubmit, uint minComplete, uint flags, out int enterErrno)
        {
            int injected = EnterErrnoHookForTests?.Invoke(toSubmit, minComplete, flags) ?? 0;
            if (injected != 0)
            {
                enterErrno = injected;
                return -1;
            }
            nint rc = LinuxNativeIo.Syscall6(
                _syscalls.IoUringEnter,
                _ringFd,
                (nint)toSubmit,
                (nint)minComplete,
                (nint)flags,
                IntPtr.Zero,
                0);
            enterErrno = rc < 0 ? Marshal.GetLastWin32Error() : 0;
            return rc;
        }

        private bool HasKernelConsumedUserOp(uint sqHead)
        {
            for (int i = 0; i < _inFlight.Length; i++)
            {
                if (_inFlight[i] != null && unchecked((int)(_inFlightSqSeq[i] - sqHead)) < 0)
                {
                    return true;
                }
            }
            return false;
        }

        private int DrainCompletions(
            Queue<LinuxPendingIoOp> retryQueue,
            ref bool wakePollArmed,
            ref int inFlightCount,
            Exception? fatalDrainError,
            out int wakePollFatalErrno)
        {
            wakePollFatalErrno = 0;
            if (_cqHead == null || _cqTail == null || _cqes == null)
            {
                return 0;
            }

            uint cqHead = *_cqHead;
            uint cqTail = Volatile.Read(ref *_cqTail);
            if (cqHead == cqTail)
            {
                return 0;
            }

            int reaped = 0;
            while (cqHead != cqTail)
            {
                var cqe = _cqes[cqHead & _cqMask];
                cqHead++;
                reaped++;

                if (cqe.UserData == WakePollUserData)
                {
                    wakePollArmed = false;
                    if (cqe.Res < 0 && -cqe.Res != LinuxNativeIo.ECANCELED)
                    {
                        wakePollFatalErrno = -cqe.Res;
                    }
                    continue;
                }

                int slotIdx = (int)(cqe.UserData & 0xFFFFu);
                uint gen = (uint)(cqe.UserData >> 16);
                if ((uint)slotIdx >= (uint)_maxInFlight)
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

                int cqeRes = cqe.Res;
                var errOverride = CompletionErrnoOverrideHookForTests;
                if (errOverride != null && fatalDrainError == null)
                {
                    int injected = errOverride(cqeRes);
                    if (injected != 0)
                    {
                        cqeRes = -injected;
                    }
                }

                if (cqeRes >= 0)
                {
                    op.DisposePinOnce();
                    op.CompleteResult(cqeRes);
                }
                else
                {
                    int errno = -cqeRes;
                    if (errno == LinuxNativeIo.EINTR || errno == LinuxNativeIo.EAGAIN)
                    {
                        if (fatalDrainError != null)
                        {
                            // CQE confirms kernel is done with the buffer, and ring is fatally torn down so cannot retry.
                            op.DisposePinOnce();
                            op.CompleteException(fatalDrainError);
                        }
                        else
                        {
                            // Keep buffer pinned until the retried operation completes in the kernel.
                            retryQueue.Enqueue(op);
                        }
                    }
                    else if (errno == LinuxNativeIo.ECANCELED)
                    {
                        op.DisposePinOnce();
                        op.CompleteCanceled(op.CancellationToken);
                    }
                    else
                    {
                        op.DisposePinOnce();
                        string opName = op.IsWrite ? "writev" : "readv";
                        op.CompleteException(new IOException(
                            $"Linux io_uring {opName} failed on '{_filePath}' (errno={errno}): {new Win32Exception(errno).Message}",
                            errno));
                    }
                }
            }

            Volatile.Write(ref *_cqHead, cqHead);
            return reaped;
        }

        private void FailAllOpsOnFatalRingError(Queue<LinuxPendingIoOp> retryQueue, string sourceCall, int errno, ref int inFlightCount)
        {
            var err = new IOException(
                $"Linux io_uring {sourceCall} failed on '{_filePath}' (errno={errno}): {new Win32Exception(errno).Message}",
                errno);

            // Close admission before draining so no concurrent or subsequent EnqueueOp can hang on a dead reactor.
            CloseEnqueueGateAndWait(err);

            while (retryQueue.Count > 0)
            {
                var op = retryQueue.Dequeue();
                op.DisposePinOnce();
                op.CompleteException(err);
            }
            while (_submitQueue.TryDequeue(out var op))
            {
                op.DisposePinOnce();
                op.CompleteException(err);
            }

            bool unusedWakeArmed = false;
            DrainCompletions(retryQueue, ref unusedWakeArmed, ref inFlightCount, err, out _);

            // Fail only SQEs that were never consumed by the kernel (sqSeq >= sqHead); never release consumed DMA buffers early.
            if (_sqHead != null && _inFlightSqSeq.Length == _inFlight.Length)
            {
                uint sqHead = Volatile.Read(ref *_sqHead);
                for (int i = 0; i < _inFlight.Length; i++)
                {
                    var op = _inFlight[i];
                    if (op != null && unchecked((int)(_inFlightSqSeq[i] - sqHead)) >= 0)
                    {
                        _inFlight[i] = null;
                        if (_freeCount < _freeSlots.Length)
                        {
                            _freeSlots[_freeCount++] = i;
                        }
                        inFlightCount--;
                        Volatile.Write(ref _inFlightCountForTests, inFlightCount);
                        op.DisposePinOnce();
                        op.CompleteException(err);
                    }
                }
            }

            // Reap any already-consumed kernel SQEs via poll(_ringFd) + CQ mmap without releasing buffers prematurely.
            if (inFlightCount > 0 && _ringFd >= 0 && _sqHead != null && _cqHead != null)
            {
                LinuxNativeIo.LinuxPollFd pfd = default;
                pfd.Fd = _ringFd;
                pfd.Events = LinuxNativeIo.POLLIN;
                while (inFlightCount > 0)
                {
                    DrainCompletions(retryQueue, ref unusedWakeArmed, ref inFlightCount, err, out _);
                    if (inFlightCount == 0)
                    {
                        break;
                    }
                    pfd.Revents = 0;
                    int pollRc = LinuxNativeIo.poll(&pfd, 1, -1);
                    if (pollRc < 0)
                    {
                        int pollErrno = Marshal.GetLastWin32Error();
                        if (pollErrno == LinuxNativeIo.EINTR)
                        {
                            continue;
                        }
                        break;
                    }
                    if ((pfd.Revents & (LinuxNativeIo.POLLERR | LinuxNativeIo.POLLHUP | LinuxNativeIo.POLLNVAL)) != 0)
                    {
                        break;
                    }
                }
            }

            if (inFlightCount > 0)
            {
                // Kernel quiescence could not be confirmed; keep buffers and iovecs intact rather than risking DMA UAF.
                _hasUnquiescedInFlight = true;
            }
        }

        private void CleanupRingOnReactorThread()
        {
            _sqHead = null;
            _sqTail = null;
            _sqArray = null;
            _sqes = null;
            _cqHead = null;
            _cqTail = null;
            _cqes = null;

            if (_sqesPtr != LinuxNativeIo.MapFailed)
            {
                _ = LinuxNativeIo.munmap(_sqesPtr, _sqesSize);
                _sqesPtr = LinuxNativeIo.MapFailed;
            }
            if (!_singleMmap && _cqRingPtr != LinuxNativeIo.MapFailed)
            {
                _ = LinuxNativeIo.munmap(_cqRingPtr, _cqRingSize);
                _cqRingPtr = LinuxNativeIo.MapFailed;
            }
            if (_sqRingPtr != LinuxNativeIo.MapFailed)
            {
                _ = LinuxNativeIo.munmap(_sqRingPtr, _sqRingSize);
                _sqRingPtr = LinuxNativeIo.MapFailed;
            }
            if (_ringFd >= 0)
            {
                _ = LinuxNativeIo.close(_ringFd);
                _ringFd = -1;
            }
            if (_iovecs != null && !_hasUnquiescedInFlight)
            {
                NativeMemory.AlignedFree(_iovecs);
                _iovecs = null;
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
            if (_wakeFd >= 0)
            {
                LinuxNativeIo.SignalEventFd(_wakeFd);
            }
            _reactorThread.Join();

            var disposeErr = Volatile.Read(ref _fatalError) ?? new ObjectDisposedException(nameof(LinuxIoUringAsyncBackend));
            while (_submitQueue.TryDequeue(out var straggler))
            {
                straggler.DisposePinOnce();
                straggler.CompleteException(disposeErr);
            }

            if (_wakeFd >= 0)
            {
                _ = LinuxNativeIo.close(_wakeFd);
                _wakeFd = -1;
            }
        }
    }
}
