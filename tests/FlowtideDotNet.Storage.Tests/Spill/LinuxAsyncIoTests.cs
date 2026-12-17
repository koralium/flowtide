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

using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging;
using System.Buffers;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Tasks.Sources;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [Collection("LinuxAsyncIoReactorSerial")]
    public sealed class LinuxAsyncIoTests
    {
        [Fact]
        public unsafe void LinuxNativeIo_StructSizesAndOffsetsMatchKernelUapi()
        {
            Assert.Equal(40, sizeof(LinuxNativeIo.IoSqRingOffsets));
            Assert.Equal(40, sizeof(LinuxNativeIo.IoCqRingOffsets));
            Assert.Equal(120, sizeof(LinuxNativeIo.IoUringParams));
            Assert.Equal(64, sizeof(LinuxNativeIo.IoUringSqe));
            Assert.Equal(16, sizeof(LinuxNativeIo.IoUringCqe));
            Assert.Equal(IntPtr.Size * 2, sizeof(LinuxNativeIo.IoVec));
            Assert.Equal(64, sizeof(LinuxNativeIo.LinuxIocb));
            Assert.Equal(32, sizeof(LinuxNativeIo.LinuxIoEvent));
            Assert.Equal(16, sizeof(LinuxNativeIo.LinuxTimespec));
            Assert.Equal(8, sizeof(LinuxNativeIo.LinuxPollFd));

            Assert.Equal(40, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringParams>(nameof(LinuxNativeIo.IoUringParams.SqOff)));
            Assert.Equal(80, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringParams>(nameof(LinuxNativeIo.IoUringParams.CqOff)));

            Assert.Equal(0, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringSqe>(nameof(LinuxNativeIo.IoUringSqe.Opcode)));
            Assert.Equal(4, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringSqe>(nameof(LinuxNativeIo.IoUringSqe.Fd)));
            Assert.Equal(8, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringSqe>(nameof(LinuxNativeIo.IoUringSqe.Off)));
            Assert.Equal(16, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringSqe>(nameof(LinuxNativeIo.IoUringSqe.Addr)));
            Assert.Equal(24, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringSqe>(nameof(LinuxNativeIo.IoUringSqe.Len)));
            Assert.Equal(28, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringSqe>(nameof(LinuxNativeIo.IoUringSqe.OpFlags)));
            Assert.Equal(32, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringSqe>(nameof(LinuxNativeIo.IoUringSqe.UserData)));

            Assert.Equal(0, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringCqe>(nameof(LinuxNativeIo.IoUringCqe.UserData)));
            Assert.Equal(8, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringCqe>(nameof(LinuxNativeIo.IoUringCqe.Res)));
            Assert.Equal(12, (int)Marshal.OffsetOf<LinuxNativeIo.IoUringCqe>(nameof(LinuxNativeIo.IoUringCqe.Flags)));

            Assert.Equal(0, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIocb>(nameof(LinuxNativeIo.LinuxIocb.AioData)));
            Assert.Equal(16, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIocb>(nameof(LinuxNativeIo.LinuxIocb.AioLioOpcode)));
            Assert.Equal(20, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIocb>(nameof(LinuxNativeIo.LinuxIocb.AioFildes)));
            Assert.Equal(24, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIocb>(nameof(LinuxNativeIo.LinuxIocb.AioBuf)));
            Assert.Equal(32, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIocb>(nameof(LinuxNativeIo.LinuxIocb.AioNbytes)));
            Assert.Equal(40, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIocb>(nameof(LinuxNativeIo.LinuxIocb.AioOffset)));
            Assert.Equal(56, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIocb>(nameof(LinuxNativeIo.LinuxIocb.AioFlags)));
            Assert.Equal(60, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIocb>(nameof(LinuxNativeIo.LinuxIocb.AioResfd)));

            Assert.Equal(0, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIoEvent>(nameof(LinuxNativeIo.LinuxIoEvent.Data)));
            Assert.Equal(16, (int)Marshal.OffsetOf<LinuxNativeIo.LinuxIoEvent>(nameof(LinuxNativeIo.LinuxIoEvent.Res)));
        }

        [Fact]
        public void LinuxNativeIo_TryGetAsyncSyscalls_MapsX64AndArm64AndRejectsUnsupported()
        {
            Assert.True(LinuxNativeIo.TryGetAsyncSyscalls(is64BitProcess: true, Architecture.X64, out var x64));
            Assert.Equal((nint)206, x64.IoSetup);
            Assert.Equal((nint)207, x64.IoDestroy);
            Assert.Equal((nint)208, x64.IoGetevents);
            Assert.Equal((nint)209, x64.IoSubmit);
            Assert.Equal((nint)425, x64.IoUringSetup);
            Assert.Equal((nint)426, x64.IoUringEnter);

            Assert.True(LinuxNativeIo.TryGetAsyncSyscalls(is64BitProcess: true, Architecture.Arm64, out var arm64));
            Assert.Equal((nint)0, arm64.IoSetup);
            Assert.Equal((nint)1, arm64.IoDestroy);
            Assert.Equal((nint)2, arm64.IoSubmit);
            Assert.Equal((nint)4, arm64.IoGetevents);
            Assert.Equal((nint)425, arm64.IoUringSetup);
            Assert.Equal((nint)426, arm64.IoUringEnter);

            Assert.False(LinuxNativeIo.TryGetAsyncSyscalls(is64BitProcess: false, Architecture.X64, out _));
            Assert.False(LinuxNativeIo.TryGetAsyncSyscalls(is64BitProcess: false, Architecture.X86, out _));
            Assert.False(LinuxNativeIo.TryGetAsyncSyscalls(is64BitProcess: false, Architecture.Arm, out _));
            Assert.False(LinuxNativeIo.TryGetAsyncSyscalls(is64BitProcess: true, Architecture.S390x, out _));
        }

        [Fact]
        public void LinuxAsyncIoFactory_Unsupported32BitOrBigEndianProcess_ReturnsNull()
        {
            Assert.False(LinuxAsyncIoFactory.IsSupported64BitLinuxProcess(is64BitProcess: false, isLittleEndian: true));
            Assert.False(LinuxAsyncIoFactory.IsSupported64BitLinuxProcess(is64BitProcess: true, isLittleEndian: false));
            Assert.True(LinuxAsyncIoFactory.IsSupported64BitLinuxProcess(is64BitProcess: true, isLittleEndian: true));

            LinuxAsyncIoFactory.Is64BitProcessOverrideForTests = false;
            try
            {
                using var backend = LinuxAsyncIoFactory.Create(-1, "arm32.dat", isDirectIo: false);
                Assert.Null(backend);
            }
            finally
            {
                LinuxAsyncIoFactory.Is64BitProcessOverrideForTests = null;
            }
        }

        [Fact]
        public async Task LinuxBoundedThreadPoolAsyncBackend_DisposeWithBlockedWorkerAndQueuedWaiter_UnblocksQueuedReleasesPinsAndWaitsForActive()
        {
            using var workerEntered = new ManualResetEventSlim(false);
            using var releaseWorker = new ManualResetEventSlim(false);
            using var backend = new LinuxBoundedThreadPoolAsyncBackend(-1, "tier3-dispose.dat", maxConcurrency: 1);
            backend.ExecutePositionalHookForTests = (_, _, _, _, length) =>
            {
                workerEntered.Set();
                releaseWorker.Wait();
                return length;
            };

            using var mem1 = new PinCountingMemoryManager(64);
            using var mem2 = new PinCountingMemoryManager(64);

            Task<int> op1 = backend.ReadAtAsync(0, mem1.Memory.Pin(), 64, CancellationToken.None).AsTask();
            Task<int>? op2 = null;
            Task? disposeTask = null;
            try
            {
                Assert.True(workerEntered.Wait(TimeSpan.FromSeconds(5)));

                // Op 2 queues on the 1-permit SemaphoreSlim while Op 1 is blocked inside the worker.
                op2 = backend.ReadAtAsync(0, mem2.Memory.Pin(), 64, CancellationToken.None).AsTask();
                Assert.False(op2.IsCompleted);

                disposeTask = Task.Run(() => backend.Dispose());

                // Queued Op 2 must fault promptly with ObjectDisposedException and release its pin even while Op 1 is still blocked.
                Task op2Done = await Task.WhenAny(op2, Task.Delay(TimeSpan.FromSeconds(5)));
                Assert.Same(op2, op2Done);
                await Assert.ThrowsAsync<ObjectDisposedException>(() => op2);
                Assert.Equal(0, mem2.ActivePins);

                // Dispose must not return while active worker Op 1 is still executing.
                Assert.False(disposeTask.IsCompleted);
            }
            finally
            {
                releaseWorker.Set();
            }

            int n1 = await op1.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(64, n1);
            await disposeTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, mem1.ActivePins);
            Assert.Equal(0, mem2.ActivePins);
        }

        [Fact]
        public void LinuxPendingIoOp_StaleTokenAndPendingGetResult_DoNotMutateOrRePoolLiveOp()
        {
            int returnedToPool = 0;
            var op = new LinuxPendingIoOp();
            IValueTaskSource<int> source = op;

            short token1 = op.Initialize(isWrite: false, offset: 0, new MemoryHandle(), length: 1, CancellationToken.None, _ => returnedToPool++);
            // Calling GetResult while Pending must throw without resetting or pooling.
            Assert.Throws<InvalidOperationException>(() => ConsumeSourceResult(source, token1));
            Assert.Equal(0, returnedToPool);
            Assert.Equal(ValueTaskSourceStatus.Pending, source.GetStatus(token1));

            op.CompleteResult(7);
            Assert.Equal(7, ConsumeSourceResult(source, token1));
            Assert.Equal(1, returnedToPool);

            // Re-rented by a second caller and in flight.
            short token2 = op.Initialize(isWrite: false, offset: 0, new MemoryHandle(), length: 1, CancellationToken.None, _ => returnedToPool++);
            Assert.Equal(ValueTaskSourceStatus.Pending, source.GetStatus(token2));

            // Stale token from first caller must throw without corrupting or re-pooling op 2.
            Assert.Throws<InvalidOperationException>(() => ConsumeSourceResult(source, token1));
            Assert.Equal(1, returnedToPool);
            Assert.Equal(ValueTaskSourceStatus.Pending, source.GetStatus(token2));

            op.CompleteResult(9);
            Assert.Equal(9, ConsumeSourceResult(source, token2));
            Assert.Equal(2, returnedToPool);
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public unsafe void LinuxOpPool_WarmedCycle_AllocatesZeroBytesFor10000Ops(bool ioUring)
        {
            Type backendType = ioUring ? typeof(LinuxIoUringAsyncBackend) : typeof(LinuxKernelAioAsyncBackend);
            ILinuxAsyncIoBackend backend = ioUring
                ? (ILinuxAsyncIoBackend)typeof(LinuxIoUringAsyncBackend)
                    .GetConstructor(BindingFlags.Instance | BindingFlags.NonPublic, null, new[] { typeof(int), typeof(string), typeof(LinuxAsyncSyscallNumbers) }, null)!
                    .Invoke(new object[] { -1, "op-pool-test", default(LinuxAsyncSyscallNumbers) })
                : (ILinuxAsyncIoBackend)typeof(LinuxKernelAioAsyncBackend)
                    .GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic)[0]
                    .Invoke(new object?[]
                    {
                        -1,
                        "op-pool-test",
                        default(LinuxAsyncSyscallNumbers),
                        (nuint)0,
                        -1,
                        -1,
                        Pointer.Box(null, typeof(LinuxNativeIo.LinuxIocb*)),
                        Pointer.Box(null, typeof(LinuxNativeIo.LinuxIocb**)),
                        Pointer.Box(null, typeof(LinuxNativeIo.LinuxIoEvent*))
                    });

            var rentMethod = backendType.GetMethod("RentOp", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var returnAction = (Action<LinuxPendingIoOp>)backendType
                .GetField("_returnOpAction", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(backend)!;
            var rentDirect = (Func<LinuxPendingIoOp>)Delegate.CreateDelegate(typeof(Func<LinuxPendingIoOp>), backend, rentMethod);

            // Exercise batch QD=64 (both _fastItem and ConcurrentQueue paths) using the real production _opPool field initializer.
            const int batchDepth = 64;
            var ops = new LinuxPendingIoOp[batchDepth];
            var tokens = new short[batchDepth];

            // Warm both the pool (64 ops + queue segment) and Tiered-JIT before measuring steady-state allocations.
            RunOpPoolBatchCycle(rentDirect, returnAction, ops, tokens, rounds: 4);

            long before = GC.GetAllocatedBytesForCurrentThread();
            RunOpPoolBatchCycle(rentDirect, returnAction, ops, tokens, rounds: 160);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            Assert.Equal(0L, allocated);
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void RunOpPoolBatchCycle(
            Func<LinuxPendingIoOp> rentDirect,
            Action<LinuxPendingIoOp> returnAction,
            LinuxPendingIoOp[] ops,
            short[] tokens,
            int rounds)
        {
            for (int r = 0; r < rounds; r++)
            {
                for (int i = 0; i < ops.Length; i++)
                {
                    var op = rentDirect();
                    ops[i] = op;
                    tokens[i] = op.Initialize(false, 0, new MemoryHandle(), 64, CancellationToken.None, returnAction);
                }
                for (int i = 0; i < ops.Length; i++)
                {
                    ops[i].CompleteResult(64);
                }
                for (int i = 0; i < ops.Length; i++)
                {
                    int n = ConsumeSourceResult(ops[i], tokens[i]);
                    if (n != 64)
                    {
                        throw new InvalidOperationException();
                    }
                    ops[i] = null!;
                }
            }
        }

        private static int ConsumeSourceResult(IValueTaskSource<int> source, short token) => source.GetResult(token);

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task LinuxAsyncBackends_FatalReactorError_RejectsSubsequentOperationsAndPreservesUnquiescedInFlightBuffers(bool ioUring)
        {
            Type backendType = ioUring ? typeof(LinuxIoUringAsyncBackend) : typeof(LinuxKernelAioAsyncBackend);
            var backend = CreateUninitializedBackendState(backendType, out var inFlight);
            var op = new LinuxPendingIoOp();
            op.Initialize(isWrite: false, offset: 0, new MemoryHandle(), length: 1, CancellationToken.None, returnToPool: null);
            inFlight[0] = op;

            string fatalMethod = ioUring ? "FailAllOpsOnFatalRingError" : "FailAllOpsOnFatalAioError";
            backendType.GetMethod(fatalMethod, BindingFlags.Instance | BindingFlags.NonPublic)!
                .Invoke(backend, new object[] { new Queue<LinuxPendingIoOp>(), "injected", LinuxNativeIo.EPERM, 1 });

            // Unquiesced in-flight DMA op must NOT be completed early before kernel quiescence is confirmed.
            Assert.False(op.IsCompletedForTests, "An unquiesced in-flight DMA buffer was completed before kernel quiescence.");

            // Admission must be closed synchronously so subsequent operations fail immediately with IOException.
            ValueTask<int> next = backend.ReadAtAsync(0, new MemoryHandle(), 1, CancellationToken.None);
            Assert.True(next.IsCompleted, "The fatal reactor still admitted operations into a queue with no consumer.");
            await Assert.ThrowsAsync<IOException>(async () => await next);
        }

        [Fact]
        public void BufferedRawFileTransport_WindowsAsyncWriteStateMachines_DoNotCarryLinuxGenericAwaiter()
        {
            Type transportType = typeof(BufferedRawFileTransport);
            MethodInfo readInTransfer = transportType.GetMethod(nameof(BufferedRawFileTransport.ReadAtAsyncInTransfer))!;
            MethodInfo writeInTransfer = transportType.GetMethod(nameof(BufferedRawFileTransport.WriteAtAsyncInTransfer))!;
            Assert.Null(readInTransfer.GetCustomAttribute<AsyncStateMachineAttribute>());
            Assert.Null(writeInTransfer.GetCustomAttribute<AsyncStateMachineAttribute>());

            MethodInfo winWriteCore = transportType.GetMethod("WriteAtRandomAccessCoreAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var stateMachineAttr = winWriteCore.GetCustomAttribute<AsyncStateMachineAttribute>();
            Assert.NotNull(stateMachineAttr);
            FieldInfo[] fields = stateMachineAttr!.StateMachineType.GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);
            Assert.DoesNotContain(fields, f => f.FieldType == typeof(ConfiguredValueTaskAwaitable<int>.ConfiguredValueTaskAwaiter));
            Assert.Contains(fields, f => f.FieldType == typeof(ConfiguredValueTaskAwaitable.ConfiguredValueTaskAwaiter));
        }

        [Fact]
        public void LinuxAsyncIoFactory_ThrowingSuccessLogger_ReachesEachTierAndDisposesConstructedBackend()
        {
            var throwingLogger = new SuccessMessageThrowingLogger();

            // Cross-platform Tier-3 path: confirm null logger does not consume fallback flags and throwing logger throws on Tier-3 success log.
            LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
            LinuxAsyncIoFactory.ProbeKernelAioHookForTests = () => LinuxNativeIo.EPERM;
            try
            {
                using (LinuxAsyncIoFactory.Create(-1, "prime-tier3.dat", isDirectIo: true, logger: null))
                {
                }
                Assert.Throws<InvalidOperationException>(() =>
                    LinuxAsyncIoFactory.Create(-1, "throwing-log-tier3.dat", isDirectIo: true, throwingLogger));
                Assert.Contains("Tier-3", throwingLogger.LastThrownMessage);
            }
            finally
            {
                ClearTierHooks();
            }

            if (!IsSupportedLinuxHost())
            {
                return;
            }

            // Verify BufferedRawFileTransport constructor propagates the original logger exception instead of double-release ObjectDisposedException.
            string dir = CreateTempDir("buf_throw_log");
            try
            {
                string filePath = Path.Combine(dir, "spill.dat");
                LinuxAsyncIoFactory.DisableIoUringOverrideForTests = true;
                try
                {
                    var ex = Record.Exception(() => new BufferedRawFileTransport(filePath, enableOverlappedAsyncReads: true, logger: throwingLogger));
                    Assert.NotNull(ex);
                    Assert.IsNotType<ObjectDisposedException>(ex);
                    Assert.IsType<InvalidOperationException>(ex);
                    Assert.Equal(SuccessMessageThrowingLogger.ThrownMessage, ex.Message);
                    Assert.False(File.Exists(filePath));
                }
                finally
                {
                    ClearTierHooks();
                }
            }
            finally
            {
                DeleteTempDir(dir);
            }

            // Verify Tier-1 and Tier-2 success logs actually throw after backend creation (not bypassed by fallback Debug logs).
            if (StrictLinuxAcceptanceMode || RawHostSupportsIoUring())
            {
                Assert.Throws<InvalidOperationException>(() =>
                    LinuxAsyncIoFactory.Create(-1, "throwing-log-t1.dat", isDirectIo: true, throwingLogger));
                Assert.Contains("Tier-1", throwingLogger.LastThrownMessage);
            }
            if (StrictLinuxAcceptanceMode || RawHostSupportsKernelAio())
            {
                LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                try
                {
                    Assert.Throws<InvalidOperationException>(() =>
                        LinuxAsyncIoFactory.Create(-1, "throwing-log-t2.dat", isDirectIo: true, throwingLogger));
                    Assert.Contains("Tier-2", throwingLogger.LastThrownMessage);
                }
                finally
                {
                    ClearTierHooks();
                }
            }
        }

        [Fact]
        public async Task LinuxDirectTransport_Tier1IoUring_ConcurrentSlotOverflowAndEdgeCases()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            string dir = CreateTempDir("tier1_uring");
            try
            {
                string filePath = Path.Combine(dir, "spill.dat");
                using var transport = RawFileTransportFactory.Create(filePath);
                if (ShouldRequireDirectIoOnTemp())
                {
                    Assert.IsType<UnixDirectRawFileTransport>(transport);
                }
                if (transport is not UnixDirectRawFileTransport direct)
                {
                    return;
                }

                Assert.True(direct.SupportsOverlappedAsyncReads);
                Assert.True(direct.SupportsOverlappedAsyncWrites);

                bool rawIoUringSupported = RawHostSupportsIoUring();
                if (StrictLinuxAcceptanceMode || rawIoUringSupported)
                {
                    Assert.Equal(LinuxAsyncIoBackendKind.IoUring, direct.AsyncBackendKind);
                }

                await ExerciseDirectTransportAsync(direct, concurrentOps: 160);
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task LinuxDirectTransport_Tier2KernelAio_ForcedViaIoUringEperm_ConcurrentSlotOverflow()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            string dir = CreateTempDir("tier2_aio");
            try
            {
                string filePath = Path.Combine(dir, "spill.dat");
                IRawFileTransport created;
                LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                try
                {
                    created = RawFileTransportFactory.Create(filePath);
                }
                finally
                {
                    ClearTierHooks();
                }

                using (created)
                {
                    if (ShouldRequireDirectIoOnTemp())
                    {
                        Assert.IsType<UnixDirectRawFileTransport>(created);
                    }
                    if (created is not UnixDirectRawFileTransport direct)
                    {
                        return;
                    }

                    Assert.True(direct.SupportsOverlappedAsyncReads);
                    Assert.True(direct.SupportsOverlappedAsyncWrites);
                    Assert.NotEqual(LinuxAsyncIoBackendKind.IoUring, direct.AsyncBackendKind);

                    bool rawAioSupported = RawHostSupportsKernelAio();
                    if (StrictLinuxAcceptanceMode || rawAioSupported)
                    {
                        Assert.Equal(LinuxAsyncIoBackendKind.KernelAio, direct.AsyncBackendKind);
                    }

                    await ExerciseDirectTransportAsync(direct, concurrentOps: 160);
                }
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task LinuxDirectTransport_Tier3BoundedThreadPool_ForcedViaBothEperm_ConcurrentRoundTrip()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            string dir = CreateTempDir("tier3_tp");
            try
            {
                string filePath = Path.Combine(dir, "spill.dat");
                IRawFileTransport created;
                LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                LinuxAsyncIoFactory.ProbeKernelAioHookForTests = () => LinuxNativeIo.EPERM;
                try
                {
                    created = RawFileTransportFactory.Create(filePath);
                }
                finally
                {
                    ClearTierHooks();
                }

                using (created)
                {
                    if (ShouldRequireDirectIoOnTemp())
                    {
                        Assert.IsType<UnixDirectRawFileTransport>(created);
                    }
                    if (created is not UnixDirectRawFileTransport direct)
                    {
                        return;
                    }

                    Assert.True(direct.SupportsOverlappedAsyncReads);
                    Assert.True(direct.SupportsOverlappedAsyncWrites);
                    Assert.Equal(LinuxAsyncIoBackendKind.BoundedThreadPool, direct.AsyncBackendKind);

                    await ExerciseDirectTransportAsync(direct, concurrentOps: 64);
                }
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task LinuxBufferedFallback_UsesIoUringOrBoundedThreadPool_NeverKernelAio_AndSupportsUnalignedAsync()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            string dir = CreateTempDir("linux_buf");
            try
            {
                string bufPath1 = Path.Combine(dir, "buf1.dat");
                IRawFileTransport t1;
                UnixDirectRawFileTransport.EnableDirectIoHookForTests = (int _, int _, out int errno) =>
                {
                    errno = LinuxNativeIo.EINVAL;
                    return -1;
                };
                try
                {
                    t1 = RawFileTransportFactory.Create(bufPath1);
                }
                finally
                {
                    UnixDirectRawFileTransport.EnableDirectIoHookForTests = null;
                }

                using (t1)
                {
                    var buffered = Assert.IsType<BufferedRawFileTransport>(t1);
                    Assert.False(buffered.RequiresAlignedTransfers);
                    Assert.True(buffered.SupportsOverlappedAsyncReads);
                    Assert.True(buffered.SupportsOverlappedAsyncWrites);
                    Assert.NotEqual(LinuxAsyncIoBackendKind.KernelAio, buffered.LinuxAsyncBackendKind);
                    if (StrictLinuxAcceptanceMode || RawHostSupportsIoUring())
                    {
                        Assert.Equal(LinuxAsyncIoBackendKind.IoUring, buffered.LinuxAsyncBackendKind);
                    }

                    await ExerciseUnalignedBufferedAsync(buffered, opCount: 140);
                }

                string bufPath2 = Path.Combine(dir, "buf2.dat");
                IRawFileTransport t2;
                UnixDirectRawFileTransport.EnableDirectIoHookForTests = (int _, int _, out int errno) =>
                {
                    errno = LinuxNativeIo.EINVAL;
                    return -1;
                };
                LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                try
                {
                    t2 = RawFileTransportFactory.Create(bufPath2);
                }
                finally
                {
                    UnixDirectRawFileTransport.EnableDirectIoHookForTests = null;
                    ClearTierHooks();
                }

                using (t2)
                {
                    var buffered = Assert.IsType<BufferedRawFileTransport>(t2);
                    Assert.True(buffered.SupportsOverlappedAsyncReads);
                    Assert.True(buffered.SupportsOverlappedAsyncWrites);
                    Assert.Equal(LinuxAsyncIoBackendKind.BoundedThreadPool, buffered.LinuxAsyncBackendKind);

                    await ExerciseUnalignedBufferedAsync(buffered, opCount: 48);
                }
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task LinuxKillSwitchesAndRealAppContextSwitches_SelectExpectedTier()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            string dir = CreateTempDir("kill_switches");
            string suffix = $".Test_{Guid.NewGuid():N}";
            try
            {
                // 1. Real AppContext.SetSwitch("Flowtide.DisableLinuxIoUring" + suffix, true) -> KernelAio on O_DIRECT.
                AppContext.SetSwitch(LinuxAsyncIoFactory.DisableLinuxIoUringSwitchName + suffix, true);
                LinuxAsyncIoFactory.SwitchNameSuffixForTests = suffix;
                IRawFileTransport t1;
                try
                {
                    t1 = RawFileTransportFactory.Create(Path.Combine(dir, "no_uring.dat"));
                }
                finally
                {
                    LinuxAsyncIoFactory.SwitchNameSuffixForTests = null;
                }
                using (t1)
                {
                    if (t1 is UnixDirectRawFileTransport d1)
                    {
                        Assert.NotEqual(LinuxAsyncIoBackendKind.IoUring, d1.AsyncBackendKind);
                        if (StrictLinuxAcceptanceMode || RawHostSupportsKernelAio())
                        {
                            Assert.Equal(LinuxAsyncIoBackendKind.KernelAio, d1.AsyncBackendKind);
                        }
                    }
                }

                // 2. Real AppContext.SetSwitch for both io_uring and kernel AIO -> BoundedThreadPool.
                AppContext.SetSwitch(LinuxAsyncIoFactory.DisableLinuxKernelAioSwitchName + suffix, true);
                LinuxAsyncIoFactory.SwitchNameSuffixForTests = suffix;
                IRawFileTransport t2;
                try
                {
                    t2 = RawFileTransportFactory.Create(Path.Combine(dir, "no_both.dat"));
                }
                finally
                {
                    LinuxAsyncIoFactory.SwitchNameSuffixForTests = null;
                }
                using (t2)
                {
                    if (t2 is UnixDirectRawFileTransport d2)
                    {
                        Assert.Equal(LinuxAsyncIoBackendKind.BoundedThreadPool, d2.AsyncBackendKind);
                    }
                }

                // 3. Real AppContext.SetSwitch("Flowtide.DisableLinuxAsyncIo" + suffix, true) -> restores pre-change sync path.
                AppContext.SetSwitch(LinuxAsyncIoFactory.DisableLinuxAsyncIoSwitchName + suffix, true);
                LinuxAsyncIoFactory.SwitchNameSuffixForTests = suffix;
                IRawFileTransport t3;
                try
                {
                    t3 = RawFileTransportFactory.Create(Path.Combine(dir, "no_async.dat"));
                }
                finally
                {
                    LinuxAsyncIoFactory.SwitchNameSuffixForTests = null;
                }
                using (t3)
                {
                    Assert.False(t3.SupportsOverlappedAsyncReads);
                    Assert.False(t3.SupportsOverlappedAsyncWrites);
                    if (t3 is UnixDirectRawFileTransport d3)
                    {
                        Assert.Equal(LinuxAsyncIoBackendKind.None, d3.AsyncBackendKind);
                    }
                    else if (t3 is BufferedRawFileTransport b3)
                    {
                        Assert.Equal(LinuxAsyncIoBackendKind.None, b3.LinuxAsyncBackendKind);
                    }
                }

                // 4. Explicit enableOverlappedAsyncReads: false -> None + sync fallback round-trip works.
                using (var t4 = RawFileTransportFactory.Create(Path.Combine(dir, "sync_only.dat"), enableOverlappedAsyncReads: false))
                {
                    Assert.False(t4.SupportsOverlappedAsyncReads);
                    Assert.False(t4.SupportsOverlappedAsyncWrites);

                    using var streamMem = new StreamMemoryManager("linux_sync_only");
                    var mem = streamMem.CreateOperatorMemoryManager("spill");
                    int opBytes = Math.Max(4096, t4.Alignment * 2);
                    using (var pool = new SpillBufferPool(mem, budgetBytes: 2 * 1024 * 1024, alignment: t4.Alignment))
                    {
                        Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out var writeBuf));
                        Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out var readBuf));
                        using (writeBuf)
                        using (readBuf)
                        {
                            var writeMem = writeBuf.Memory.Slice(0, opBytes);
                            var readMem = readBuf.Memory.Slice(0, opBytes);
                            new Random(99).NextBytes(writeMem.Span);
                            t4.SetLength(opBytes);
                            Assert.Equal(opBytes, await t4.WriteAtAsync(0, writeMem));
                            Assert.Equal(opBytes, await t4.ReadAtAsync(0, readMem));
                            Assert.True(writeMem.Span.SequenceEqual(readMem.Span));
                        }
                    }
                    Assert.Equal(0, streamMem.GetAllocatedMemory());
                }
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public void LinuxDirectTransport_FallocateFallbackOnUnsupportedAndDiskFull_AndPropagatesEio()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            string dir = CreateTempDir("fallocate_fallback");
            try
            {
                using var transport = RawFileTransportFactory.Create(Path.Combine(dir, "spill.dat"));
                if (ShouldRequireDirectIoOnTemp())
                {
                    Assert.IsType<UnixDirectRawFileTransport>(transport);
                }
                if (transport is not UnixDirectRawFileTransport direct)
                {
                    return;
                }

                int step = Math.Max(4096, direct.Alignment * 2);
                int[] fallbackErrnos =
                {
                    LinuxNativeIo.EOPNOTSUPP,
                    LinuxNativeIo.ENOSYS,
                    LinuxNativeIo.EINVAL,
                    LinuxNativeIo.EPERM,
                    LinuxNativeIo.ENOSPC,
                    LinuxNativeIo.EDQUOT
                };

                long size = 0;
                foreach (int err in fallbackErrnos)
                {
                    size += step;
                    UnixDirectRawFileTransport.FallocateHookForTests = (_, _, _, _) => err;
                    try
                    {
                        direct.SetLength(size);
                    }
                    finally
                    {
                        UnixDirectRawFileTransport.FallocateHookForTests = null;
                    }
                    Assert.Equal(size, direct.Length);
                }

                // Hardware I/O failure (EIO) must still propagate as IOException rather than silently falling back.
                UnixDirectRawFileTransport.FallocateHookForTests = (_, _, _, _) => LinuxNativeIo.EIO;
                try
                {
                    Assert.Throws<IOException>(() => direct.SetLength(size + step));
                }
                finally
                {
                    UnixDirectRawFileTransport.FallocateHookForTests = null;
                }
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task LinuxKernelAio_BlockedRequiredSyscalls_FallBackToTier3_AndPermanentPollErrorTerminates()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            string dir = CreateTempDir("aio_probe_and_poll");
            try
            {
                // 1. Each blocked required syscall (io_destroy, io_submit, io_getevents, poll) must cleanly degrade to Tier 3.
                foreach (string blocked in new[] { "io_destroy", "io_submit", "io_getevents", "poll" })
                {
                    IRawFileTransport created;
                    LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                    LinuxKernelAioAsyncBackend.ProbeSyscallHookForTests = name =>
                        string.Equals(name, blocked, StringComparison.Ordinal) ? LinuxNativeIo.EPERM : 0;
                    try
                    {
                        created = RawFileTransportFactory.Create(Path.Combine(dir, $"blocked_{blocked}.dat"));
                    }
                    finally
                    {
                        ClearTierHooks();
                        LinuxKernelAioAsyncBackend.ProbeSyscallHookForTests = null;
                    }
                    using (created)
                    {
                        if (created is UnixDirectRawFileTransport direct)
                        {
                            Assert.Equal(LinuxAsyncIoBackendKind.BoundedThreadPool, direct.AsyncBackendKind);
                        }
                    }
                }

                // 2. Permanent poll() error on a live KernelAio reactor must terminate cleanly (no spin) and fail ops fast.
                if (!LinuxNativeIo.TryGetAsyncSyscalls(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out var syscalls))
                {
                    return;
                }
                if (!RawHostSupportsKernelAio())
                {
                    Assert.False(StrictLinuxAcceptanceMode, "Kernel AIO is required in strict acceptance mode.");
                    return;
                }

                Assert.True(LinuxKernelAioAsyncBackend.TryCreate(-1, "poll-fatal.dat", syscalls, out var backend, out _));
                using (backend)
                {
                    var sleepingField = typeof(LinuxKernelAioAsyncBackend).GetField("_reactorSleeping", BindingFlags.Instance | BindingFlags.NonPublic)!;
                    var reactorThread = (Thread)typeof(LinuxKernelAioAsyncBackend).GetField("_reactorThread", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(backend)!;
                    SpinWaitUntil(() => (int)sleepingField.GetValue(backend)! != 0, TimeSpan.FromSeconds(5),
                        "Kernel AIO reactor never reached initial poll sleep.");

                    backend.PollOverrideHookForTests = () => LinuxNativeIo.EPERM;
                    int wakeFd = (int)typeof(LinuxKernelAioAsyncBackend)
                        .GetField("_wakeFd", BindingFlags.Instance | BindingFlags.NonPublic)!
                        .GetValue(backend)!;
                    LinuxNativeIo.SignalEventFd(wakeFd);

                    // Reactor must terminate cleanly on permanent poll() EPERM rather than spinning.
                    Assert.True(reactorThread.Join(TimeSpan.FromSeconds(5)), "Kernel AIO reactor did not exit on permanent poll() EPERM.");

                    using var mem = new PinCountingMemoryManager(64);
                    ValueTask<int> vt = backend.ReadAtAsync(0, mem.Memory.Pin(), 64, CancellationToken.None);
                    Assert.True(vt.IsCompleted, "Subsequent op must fail synchronously after fatal poll() exit.");
                    await Assert.ThrowsAsync<IOException>(async () => await vt);
                    Assert.Equal(0, mem.ActivePins);
                }
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task LinuxIoUring_PipeFd_DeterministicInFlightCancelSlotOverflowAndFatalDmaDrain()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }
            if (!RawHostSupportsIoUring())
            {
                Assert.False(StrictLinuxAcceptanceMode, "io_uring is required in strict acceptance mode.");
                return;
            }
            Assert.True(LinuxNativeIo.TryGetAsyncSyscalls(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out var syscalls));

            // Part A: Deterministic in-flight cancellation + full 127-slot saturation + queued cancellation.
            CreatePipe(out int readFd1, out int writeFd1);
            try
            {
                Assert.True(LinuxIoUringAsyncBackend.TryCreate(readFd1, "pipe-a", syscalls, out var backend, out _));
                using (backend)
                {
                    int maxSlots = backend.MaxInFlightForTests;
                    var managers = new PinCountingMemoryManager[maxSlots + 2];
                    var tasks = new Task<int>[maxSlots + 2];
                    using var inFlightCts = new CancellationTokenSource();
                    using var queuedCts = new CancellationTokenSource();
                    try
                    {
                        // Park a full wave of maxSlots reads in the kernel on the empty pipe.
                        for (int i = 0; i < maxSlots; i++)
                        {
                            managers[i] = new PinCountingMemoryManager(1);
                            var ct = i == 0 ? inFlightCts.Token : CancellationToken.None;
                            tasks[i] = backend.ReadAtAsync(0, managers[i].Memory.Pin(), 1, ct).AsTask();
                        }

                        SpinWaitUntil(() => backend.InFlightCountForTests == maxSlots, TimeSpan.FromSeconds(5),
                            $"Expected {maxSlots} ops parked in flight, observed {backend.InFlightCountForTests}.");

                        // Cancel already-submitted Op 0: must remain incomplete and keep its buffer pinned until kernel completes.
                        inFlightCts.Cancel();
                        await Task.Delay(50);
                        Assert.False(tasks[0].IsCompleted, "In-flight io_uring read completed before kernel CQE.");
                        Assert.Equal(1, managers[0].ActivePins);

                        // Enqueue 2 excess ops beyond the 127-slot ring limit: they must stay queued while slots are full.
                        managers[maxSlots] = new PinCountingMemoryManager(1);
                        managers[maxSlots + 1] = new PinCountingMemoryManager(1);
                        tasks[maxSlots] = backend.ReadAtAsync(0, managers[maxSlots].Memory.Pin(), 1, queuedCts.Token).AsTask();
                        tasks[maxSlots + 1] = backend.ReadAtAsync(0, managers[maxSlots + 1].Memory.Pin(), 1, CancellationToken.None).AsTask();

                        Assert.Equal(maxSlots, backend.InFlightCountForTests);
                        Assert.Equal(2, backend.QueuedCountForTests);
                        Assert.False(tasks[maxSlots].IsCompleted);
                        Assert.False(tasks[maxSlots + 1].IsCompleted);

                        // Cancel the first queued op before it is submitted; it must cancel cleanly once a slot opens.
                        queuedCts.Cancel();

                        // Write maxSlots + 1 bytes to complete all maxSlots parked ops plus the non-canceled queued op.
                        byte[] payload = new byte[maxSlots + 1];
                        for (int i = 0; i < payload.Length; i++)
                        {
                            payload[i] = (byte)(i + 1);
                        }
                        WritePipeBytes(writeFd1, payload);

                        for (int i = 0; i < maxSlots; i++)
                        {
                            int n = await tasks[i].WaitAsync(TimeSpan.FromSeconds(5));
                            Assert.Equal(1, n);
                            Assert.Equal(0, managers[i].ActivePins);
                        }

                        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => tasks[maxSlots].WaitAsync(TimeSpan.FromSeconds(5)));
                        Assert.Equal(0, managers[maxSlots].ActivePins);

                        int nLast = await tasks[maxSlots + 1].WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(1, nLast);
                        Assert.Equal(0, managers[maxSlots + 1].ActivePins);
                    }
                    finally
                    {
                        // Drain all started tasks before disposing any memory managers.
                        CloseFdSafe(ref writeFd1);
                        for (int i = 0; i < tasks.Length; i++)
                        {
                            if (tasks[i] != null)
                            {
                                try { await tasks[i]; } catch { /* Drain on cleanup. */ }
                            }
                            ((IDisposable?)managers[i])?.Dispose();
                        }
                    }
                }
            }
            finally
            {
                CloseFdSafe(ref writeFd1);
                CloseFdSafe(ref readFd1);
            }

            // Part B: Real fatal io_uring_enter error while an already-submitted pipe read is parked in the kernel.
            CreatePipe(out int readFd2, out int writeFd2);
            try
            {
                Assert.True(LinuxIoUringAsyncBackend.TryCreate(readFd2, "pipe-fatal", syscalls, out var backend, out _));
                using (backend)
                using (var parkedMem = new PinCountingMemoryManager(4))
                using (var unsubmittedMem = new PinCountingMemoryManager(4))
                using (var postFatalMem = new PinCountingMemoryManager(4))
                {
                    Task<int> parkedTask = backend.ReadAtAsync(0, parkedMem.Memory.Pin(), 4, CancellationToken.None).AsTask();
                    // Wait until the kernel has actually consumed this specific user SQE (immune to initial wake POLL_ADD SQE).
                    SpinWaitUntil(() => backend.HasKernelConsumedUserOpForTests,
                        TimeSpan.FromSeconds(5),
                        "Expected parked pipe read SQE to be consumed by kernel io_uring_enter.");

                    // Break io_uring_enter so submitting a second op hits fatal ENOSYS while Op 1 is still in the kernel.
                    var broken = new LinuxAsyncSyscallNumbers(
                        syscalls.IoSetup, syscalls.IoDestroy, syscalls.IoSubmit, syscalls.IoGetevents, syscalls.IoUringSetup,
                        ioUringEnter: 100_000);
                    typeof(LinuxIoUringAsyncBackend)
                        .GetField("_syscalls", BindingFlags.Instance | BindingFlags.NonPublic)!
                        .SetValue(backend, broken);

                    Task<int> unsubmittedTask = backend.ReadAtAsync(0, unsubmittedMem.Memory.Pin(), 4, CancellationToken.None).AsTask();
                    try
                    {
                        // Never-consumed Op 2 fails immediately with IOException and releases its pin.
                        await Assert.ThrowsAsync<IOException>(() => unsubmittedTask.WaitAsync(TimeSpan.FromSeconds(5)));
                        Assert.Equal(0, unsubmittedMem.ActivePins);

                        // Subsequent Op 3 fails synchronously because admission is permanently closed.
                        ValueTask<int> postFatal = backend.ReadAtAsync(0, postFatalMem.Memory.Pin(), 4, CancellationToken.None);
                        Assert.True(postFatal.IsCompleted);
                        await Assert.ThrowsAsync<IOException>(async () => await postFatal);
                        Assert.Equal(0, postFatalMem.ActivePins);

                        // Already-consumed Op 1 MUST stay pending and pinned until kernel DMA finishes!
                        await Task.Delay(50);
                        Assert.False(parkedTask.IsCompleted, "Kernel-consumed op was faulted before DMA quiescence.");
                        Assert.Equal(1, parkedMem.ActivePins);

                        // Unblock kernel DMA by writing to the pipe: poll(_ringFd) + CQ mmap completes Op 1 safely.
                        byte[] expected = { 0xDE, 0xAD, 0xBE, 0xEF };
                        WritePipeBytes(writeFd2, expected);

                        int got = await parkedTask.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(4, got);
                        Assert.Equal(0, parkedMem.ActivePins);
                        Assert.Equal(expected, parkedMem.Buffer);
                    }
                    finally
                    {
                        CloseFdSafe(ref writeFd2);
                        try { await parkedTask; } catch { /* Drain on cleanup. */ }
                        try { await unsubmittedTask; } catch { /* Drain on cleanup. */ }
                    }
                }
            }
            finally
            {
                CloseFdSafe(ref writeFd2);
                CloseFdSafe(ref readFd2);
            }
        }

        [Fact]
        public async Task LinuxIoUring_TransientEnterEagainAtIdleToBusy_AndCqeRetries_CompleteCleanly()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }
            if (!RawHostSupportsIoUring())
            {
                Assert.False(StrictLinuxAcceptanceMode, "io_uring is required in strict acceptance mode.");
                return;
            }

            string dir = CreateTempDir("uring_eagain_retry");
            try
            {
                using var transport = RawFileTransportFactory.Create(Path.Combine(dir, "spill.dat"));
                if (ShouldRequireDirectIoOnTemp())
                {
                    Assert.IsType<UnixDirectRawFileTransport>(transport);
                }
                if (transport is not UnixDirectRawFileTransport direct)
                {
                    return;
                }
                Assert.Equal(LinuxAsyncIoBackendKind.IoUring, direct.AsyncBackendKind);

                var backend = (LinuxIoUringAsyncBackend)typeof(UnixDirectRawFileTransport)
                    .GetField("_asyncBackend", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .GetValue(direct)!;

                int opBytes = Math.Max(4096, direct.Alignment * 2);
                direct.SetLength(opBytes);

                using var streamMem = new StreamMemoryManager("uring_eagain_retry");
                var mem = streamMem.CreateOperatorMemoryManager("spill");
                using (var pool = new SpillBufferPool(mem, budgetBytes: 1024 * 1024, alignment: direct.Alignment))
                {
                    Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out var writeBuf));
                    Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out var readBuf));
                    Task<int>? writeTask = null;
                    Task<int>? readTask = null;
                    try
                    {
                        var writeMem = writeBuf.Memory.Slice(0, opBytes);
                        var readMem = readBuf.Memory.Slice(0, opBytes);
                        new Random(4242).NextBytes(writeMem.Span);

                        // Wait until the initial startup POLL_ADD has been consumed and reactor is idle-sleeping.
                        var sleepField = typeof(LinuxIoUringAsyncBackend).GetField("_reactorSleeping", BindingFlags.Instance | BindingFlags.NonPublic)!;
                        SpinWaitUntil(() => (int)sleepField.GetValue(backend)! != 0 &&
                                            unchecked((int)(backend.SqHeadForTests - backend.InitSqHeadForTests)) >= 1,
                            TimeSpan.FromSeconds(5),
                            "io_uring reactor never reached idle sleep after initial POLL_ADD.");

                        int injectedEnterEagain = 0;
                        uint injectedToSubmit = 0;
                        backend.EnterErrnoHookForTests = (toSubmit, _, _) =>
                        {
                            if (toSubmit > 0 && Interlocked.CompareExchange(ref injectedEnterEagain, 1, 0) == 0)
                            {
                                Volatile.Write(ref injectedToSubmit, toSubmit);
                                return LinuxNativeIo.EAGAIN;
                            }
                            return 0;
                        };

                        writeTask = direct.WriteAtAsync(0, writeMem).AsTask();
                        int written = await writeTask.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(opBytes, written);
                        Assert.Equal(1, Volatile.Read(ref injectedEnterEagain));
                        Assert.True(Volatile.Read(ref injectedToSubmit) >= 2,
                            $"Expected idle-to-busy submit to include wake POLL_ADD + user op (toSubmit={injectedToSubmit}).");
                        backend.EnterErrnoHookForTests = null;

                        // Inject -EINTR once then -EAGAIN once on read completion; must keep buffer pinned and retry to exact bytes.
                        int retryStage = 0;
                        backend.CompletionErrnoOverrideHookForTests = _ =>
                        {
                            int s = Interlocked.Increment(ref retryStage);
                            if (s == 1) return LinuxNativeIo.EINTR;
                            if (s == 2) return LinuxNativeIo.EAGAIN;
                            return 0;
                        };

                        readTask = direct.ReadAtAsync(0, readMem).AsTask();
                        int read = await readTask.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(opBytes, read);
                        Assert.True(Volatile.Read(ref retryStage) >= 3);
                        Assert.True(writeMem.Span.SequenceEqual(readMem.Span));
                        backend.CompletionErrnoOverrideHookForTests = null;
                    }
                    finally
                    {
                        backend.EnterErrnoHookForTests = null;
                        backend.CompletionErrnoOverrideHookForTests = null;
                        if (writeTask != null)
                        {
                            try { await writeTask; } catch { /* Drain before releasing native buffer. */ }
                        }
                        if (readTask != null)
                        {
                            try { await readTask; } catch { /* Drain before releasing native buffer. */ }
                        }
                        writeBuf.Dispose();
                        readBuf.Dispose();
                    }
                }
                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task LinuxIoUring_TransientEnterEagainWithKernelConsumedOp_BlocksForCqeAndHandlesFatalWaitError()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }
            if (!RawHostSupportsIoUring())
            {
                Assert.False(StrictLinuxAcceptanceMode, "io_uring is required in strict acceptance mode.");
                return;
            }
            Assert.True(LinuxNativeIo.TryGetAsyncSyscalls(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out var syscalls));

            // Part 1: EAGAIN while a user pipe read is already kernel-consumed enters blocking enter(0,1,GETEVENTS) and drains cleanly.
            CreatePipe(out int readFd1, out int writeFd1);
            try
            {
                Assert.True(LinuxIoUringAsyncBackend.TryCreate(readFd1, "uring-consumed-backoff", syscalls, out var backend, out _));
                using (backend)
                using (var op1Mem = new PinCountingMemoryManager(1))
                using (var op2Mem = new PinCountingMemoryManager(1))
                {
                    Task<int>? op1Task = null;
                    Task<int>? op2Task = null;
                    try
                    {
                        op1Task = backend.ReadAtAsync(0, op1Mem.Memory.Pin(), 1, CancellationToken.None).AsTask();
                        SpinWaitUntil(() => backend.HasKernelConsumedUserOpForTests, TimeSpan.FromSeconds(5),
                            "Expected Op 1 pipe read to be kernel-consumed.");

                        int injectedSubmitEagain = 0;
                        int blockingBackoffWaits = 0;
                        backend.EnterErrnoHookForTests = (toSubmit, minComplete, flags) =>
                        {
                            if (toSubmit > 0 && Interlocked.CompareExchange(ref injectedSubmitEagain, 1, 0) == 0)
                            {
                                return LinuxNativeIo.EAGAIN;
                            }
                            if (toSubmit == 0 && minComplete == 1 && (flags & LinuxNativeIo.IORING_ENTER_GETEVENTS) != 0)
                            {
                                Interlocked.Increment(ref blockingBackoffWaits);
                            }
                            return 0;
                        };

                        op2Task = backend.ReadAtAsync(0, op2Mem.Memory.Pin(), 1, CancellationToken.None).AsTask();
                        SpinWaitUntil(() => Volatile.Read(ref blockingBackoffWaits) >= 1, TimeSpan.FromSeconds(5),
                            "Expected transient EAGAIN with kernel-consumed op to enter blocking enter(0,1,GETEVENTS) backoff wait.");

                        WritePipeBytes(writeFd1, new byte[] { 0x41, 0x42 });
                        int n1 = await op1Task.WaitAsync(TimeSpan.FromSeconds(5));
                        int n2 = await op2Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(1, n1);
                        Assert.Equal(1, n2);
                        Assert.Equal(1, Volatile.Read(ref injectedSubmitEagain));
                        Assert.Equal(0, op1Mem.ActivePins);
                        Assert.Equal(0, op2Mem.ActivePins);
                    }
                    finally
                    {
                        backend.EnterErrnoHookForTests = null;
                        CloseFdSafe(ref writeFd1);
                        if (op1Task != null) { try { await op1Task; } catch { /* Drain before pin manager disposal. */ } }
                        if (op2Task != null) { try { await op2Task; } catch { /* Drain before pin manager disposal. */ } }
                    }
                }
                // After Dispose(), unmapped ring pointers must be cleared so test accessors return safely.
                Assert.Equal(0u, backend.SqHeadForTests);
                Assert.False(backend.HasKernelConsumedUserOpForTests);
            }
            finally
            {
                CloseFdSafe(ref writeFd1);
                CloseFdSafe(ref readFd1);
            }

            // Part 2: Fatal errno from the blocking enter(0,1,GETEVENTS) backoff wait must preserve kernel-consumed Op 1 until DMA finishes.
            CreatePipe(out int readFd2, out int writeFd2);
            try
            {
                Assert.True(LinuxIoUringAsyncBackend.TryCreate(readFd2, "uring-consumed-backoff-fatal", syscalls, out var backend, out _));
                using (backend)
                using (var op1Mem = new PinCountingMemoryManager(1))
                using (var op2Mem = new PinCountingMemoryManager(1))
                using (var op3Mem = new PinCountingMemoryManager(1))
                {
                    Task<int>? op1Task = null;
                    Task<int>? op2Task = null;
                    try
                    {
                        op1Task = backend.ReadAtAsync(0, op1Mem.Memory.Pin(), 1, CancellationToken.None).AsTask();
                        SpinWaitUntil(() => backend.HasKernelConsumedUserOpForTests, TimeSpan.FromSeconds(5),
                            "Expected Op 1 pipe read to be kernel-consumed.");

                        int injectedSubmitEagain = 0;
                        int injectedFatalWait = 0;
                        backend.EnterErrnoHookForTests = (toSubmit, minComplete, flags) =>
                        {
                            if (toSubmit > 0 && Interlocked.CompareExchange(ref injectedSubmitEagain, 1, 0) == 0)
                            {
                                return LinuxNativeIo.EAGAIN;
                            }
                            if (toSubmit == 0 && minComplete == 1 && (flags & LinuxNativeIo.IORING_ENTER_GETEVENTS) != 0 &&
                                Interlocked.CompareExchange(ref injectedFatalWait, 1, 0) == 0)
                            {
                                return LinuxNativeIo.EPERM;
                            }
                            return 0;
                        };

                        op2Task = backend.ReadAtAsync(0, op2Mem.Memory.Pin(), 1, CancellationToken.None).AsTask();
                        await Assert.ThrowsAsync<IOException>(() => op2Task.WaitAsync(TimeSpan.FromSeconds(5)));
                        Assert.Equal(1, Volatile.Read(ref injectedFatalWait));
                        Assert.Equal(0, op2Mem.ActivePins);

                        ValueTask<int> postFatal = backend.ReadAtAsync(0, op3Mem.Memory.Pin(), 1, CancellationToken.None);
                        Assert.True(postFatal.IsCompleted);
                        await Assert.ThrowsAsync<IOException>(async () => await postFatal);
                        Assert.Equal(0, op3Mem.ActivePins);

                        await Task.Delay(50);
                        Assert.False(op1Task.IsCompleted, "Kernel-consumed op was faulted before DMA quiescence.");
                        Assert.Equal(1, op1Mem.ActivePins);

                        WritePipeBytes(writeFd2, new byte[] { 0x5A });
                        int got = await op1Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(1, got);
                        Assert.Equal(0x5A, op1Mem.Buffer[0]);
                        Assert.Equal(0, op1Mem.ActivePins);
                    }
                    finally
                    {
                        backend.EnterErrnoHookForTests = null;
                        CloseFdSafe(ref writeFd2);
                        if (op1Task != null) { try { await op1Task; } catch { /* Drain before pin manager disposal. */ } }
                        if (op2Task != null) { try { await op2Task; } catch { /* Drain before pin manager disposal. */ } }
                    }
                }
            }
            finally
            {
                CloseFdSafe(ref writeFd2);
                CloseFdSafe(ref readFd2);
            }
        }

        [Fact]
        public async Task LinuxKernelAio_PartialSubmitEagainIsolationAndCompletionRetries_PreserveAllSiblingOps()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }
            if (!RawHostSupportsKernelAio())
            {
                Assert.False(StrictLinuxAcceptanceMode, "Kernel AIO is required in strict acceptance mode.");
                return;
            }

            string dir = CreateTempDir("aio_retry_partial");
            try
            {
                IRawFileTransport created;
                LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                try
                {
                    created = RawFileTransportFactory.Create(Path.Combine(dir, "spill.dat"));
                }
                finally
                {
                    ClearTierHooks();
                }

                using (created)
                {
                    if (ShouldRequireDirectIoOnTemp())
                    {
                        Assert.IsType<UnixDirectRawFileTransport>(created);
                    }
                    if (created is not UnixDirectRawFileTransport direct)
                    {
                        return;
                    }
                    Assert.Equal(LinuxAsyncIoBackendKind.KernelAio, direct.AsyncBackendKind);

                    var backend = (LinuxKernelAioAsyncBackend)typeof(UnixDirectRawFileTransport)
                        .GetField("_asyncBackend", BindingFlags.Instance | BindingFlags.NonPublic)!
                        .GetValue(direct)!;

                    int opBytes = Math.Max(4096, direct.Alignment * 2);
                    const int count = 8;
                    direct.SetLength((long)opBytes * count);

                    using var streamMem = new StreamMemoryManager("aio_retry_partial");
                    var mem = streamMem.CreateOperatorMemoryManager("spill");
                    using (var pool = new SpillBufferPool(mem, budgetBytes: 4 * 1024 * 1024, alignment: direct.Alignment))
                    {
                        var writeBufs = new SpillPooledBuffer[count];
                        var readBufs = new SpillPooledBuffer[count];
                        Task<int>[]? writeTasks = null;
                        Task<int>[]? isoTasks = null;
                        Task<int>? retryReadTask = null;
                        TaskCompletionSource? releaseFirstSubmit = null;
                        try
                        {
                            for (int i = 0; i < count; i++)
                            {
                                Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out writeBufs[i]));
                                Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out readBufs[i]));
                                new Random(8100 + i).NextBytes(writeBufs[i].Memory.Slice(0, opBytes).Span);
                            }

                            // 1. Partial submit + EAGAIN stall on batch write: stall until all 8 writes form one batch, then accept half.
                            int submitCalls = 0;
                            int partialSubmits = 0;
                            backend.SubmitOverrideHookForTests = remaining =>
                            {
                                int call = Interlocked.Increment(ref submitCalls);
                                if (call == 1 || (remaining < count && Volatile.Read(ref partialSubmits) == 0))
                                {
                                    return -LinuxNativeIo.EAGAIN;
                                }
                                if (remaining == count && Interlocked.CompareExchange(ref partialSubmits, 1, 0) == 0)
                                {
                                    return count / 2;
                                }
                                return 0;
                            };

                            writeTasks = new Task<int>[count];
                            for (int i = 0; i < count; i++)
                            {
                                writeTasks[i] = direct.WriteAtAsync((long)i * opBytes, writeBufs[i].Memory.Slice(0, opBytes)).AsTask();
                            }
                            int[] written = await Task.WhenAll(writeTasks).WaitAsync(TimeSpan.FromSeconds(10));
                            for (int i = 0; i < count; i++)
                            {
                                Assert.Equal(opBytes, written[i]);
                            }
                            Assert.True(Volatile.Read(ref submitCalls) >= 3);
                            Assert.Equal(1, Volatile.Read(ref partialSubmits));
                            backend.SubmitOverrideHookForTests = null;

                            // 2. SubmitOneByOne error isolation: park reactor on op #0 so ops #1..#7 form a multi-op batch, then fail batch + op #1.
                            int isoStage = 0;
                            int isoHookCalls = 0;
                            var firstSubmitParked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            releaseFirstSubmit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                            var releaseGate = releaseFirstSubmit;
                            backend.SubmitOverrideHookForTests = remaining =>
                            {
                                if (Interlocked.Increment(ref isoHookCalls) == 1)
                                {
                                    firstSubmitParked.TrySetResult();
                                    releaseGate.Task.Wait(TimeSpan.FromSeconds(10));
                                    return 0;
                                }
                                if (remaining > 1 && Interlocked.CompareExchange(ref isoStage, 1, 0) == 0)
                                {
                                    return -LinuxNativeIo.EIO;
                                }
                                if (remaining == 1 && Interlocked.CompareExchange(ref isoStage, 2, 1) == 1)
                                {
                                    return -LinuxNativeIo.EIO;
                                }
                                return 0;
                            };

                            isoTasks = new Task<int>[count];
                            try
                            {
                                isoTasks[0] = direct.ReadAtAsync(0, readBufs[0].Memory.Slice(0, opBytes)).AsTask();
                                await firstSubmitParked.Task.WaitAsync(TimeSpan.FromSeconds(5));
                                for (int i = 1; i < count; i++)
                                {
                                    isoTasks[i] = direct.ReadAtAsync((long)i * opBytes, readBufs[i].Memory.Slice(0, opBytes)).AsTask();
                                }
                                SpinWaitUntil(() => backend.QueuedCountForTests == count - 1, TimeSpan.FromSeconds(5),
                                    "Expected ops #1..#7 queued behind the parked first submit.");
                            }
                            finally
                            {
                                releaseFirstSubmit.TrySetResult();
                            }

                            await Assert.ThrowsAsync<IOException>(() => isoTasks[1].WaitAsync(TimeSpan.FromSeconds(10)));
                            for (int i = 0; i < count; i++)
                            {
                                if (i == 1)
                                {
                                    continue;
                                }
                                int n = await isoTasks[i].WaitAsync(TimeSpan.FromSeconds(10));
                                Assert.Equal(opBytes, n);
                                Assert.True(writeBufs[i].Memory.Slice(0, opBytes).Span.SequenceEqual(readBufs[i].Memory.Slice(0, opBytes).Span));
                            }
                            Assert.Equal(2, Volatile.Read(ref isoStage));
                            backend.SubmitOverrideHookForTests = null;

                            // 3. Completion -EINTR and -EAGAIN retries on Kernel AIO read.
                            int retryStage = 0;
                            backend.CompletionErrnoOverrideHookForTests = _ =>
                            {
                                int s = Interlocked.Increment(ref retryStage);
                                if (s == 1) return LinuxNativeIo.EINTR;
                                if (s == 2) return LinuxNativeIo.EAGAIN;
                                return 0;
                            };

                            retryReadTask = direct.ReadAtAsync(0, readBufs[0].Memory.Slice(0, opBytes)).AsTask();
                            int retriedRead = await retryReadTask.WaitAsync(TimeSpan.FromSeconds(10));
                            Assert.Equal(opBytes, retriedRead);
                            Assert.True(Volatile.Read(ref retryStage) >= 3);
                            Assert.True(writeBufs[0].Memory.Slice(0, opBytes).Span.SequenceEqual(readBufs[0].Memory.Slice(0, opBytes).Span));
                            backend.CompletionErrnoOverrideHookForTests = null;
                        }
                        finally
                        {
                            releaseFirstSubmit?.TrySetResult();
                            backend.SubmitOverrideHookForTests = null;
                            backend.CompletionErrnoOverrideHookForTests = null;
                            if (writeTasks != null)
                            {
                                for (int i = 0; i < writeTasks.Length; i++)
                                {
                                    if (writeTasks[i] != null)
                                    {
                                        try { await writeTasks[i]; } catch { /* Drain before releasing native buffers. */ }
                                    }
                                }
                            }
                            if (isoTasks != null)
                            {
                                for (int i = 0; i < isoTasks.Length; i++)
                                {
                                    if (isoTasks[i] != null)
                                    {
                                        try { await isoTasks[i]; } catch { /* Drain before releasing native buffers. */ }
                                    }
                                }
                            }
                            if (retryReadTask != null)
                            {
                                try { await retryReadTask; } catch { /* Drain before releasing native buffers. */ }
                            }
                            for (int i = 0; i < count; i++)
                            {
                                writeBufs[i].Dispose();
                                readBufs[i].Dispose();
                            }
                        }
                    }
                    Assert.Equal(0, streamMem.GetAllocatedMemory());
                }
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Fact]
        public async Task LinuxNativeIo_ConcurrentTransportCreation_StartupResolverSafe()
        {
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            string dir = CreateTempDir("concurrent_init");
            try
            {
                const int threads = 8;
                using var barrier = new Barrier(threads);
                var tasks = Enumerable.Range(0, threads).Select(i => Task.Run(() =>
                {
                    barrier.SignalAndWait();
                    using var transport = RawFileTransportFactory.Create(Path.Combine(dir, $"t_{i}.dat"));
                    if (!LinuxAsyncIoFactory.IsLinuxAsyncIoDisabled)
                    {
                        Assert.True(transport.SupportsOverlappedAsyncReads);
                        Assert.True(transport.SupportsOverlappedAsyncWrites);
                    }
                    transport.SetLength(transport.Alignment);
                    Assert.Equal(transport.Alignment, transport.Length);
                })).ToArray();

                await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(15));
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Theory]
        [InlineData((int)LinuxAsyncIoBackendKind.IoUring)]
        [InlineData((int)LinuxAsyncIoBackendKind.KernelAio)]
        [InlineData((int)LinuxAsyncIoBackendKind.BoundedThreadPool)]
        public async Task LinuxSpillStore_EndToEndOverlappedFlusherAndBatchReads_AcrossAllThreeTiers(int targetTierValue)
        {
            var targetTier = (LinuxAsyncIoBackendKind)targetTierValue;
            if (!IsSupportedLinuxHost())
            {
                return;
            }

            if (targetTier == LinuxAsyncIoBackendKind.IoUring && !RawHostSupportsIoUring())
            {
                Assert.False(StrictLinuxAcceptanceMode, "Tier-1 IoUring is required in strict acceptance mode.");
                return;
            }
            if (targetTier == LinuxAsyncIoBackendKind.KernelAio && !RawHostSupportsKernelAio())
            {
                Assert.False(StrictLinuxAcceptanceMode, "Tier-2 KernelAio is required in strict acceptance mode.");
                return;
            }

            string dir = CreateTempDir($"spill_e2e_{targetTier}");
            try
            {
                using var streamMem = new StreamMemoryManager($"linux_e2e_{targetTier}");
                var alloc = streamMem.CreateOperatorMemoryManager("spill");
                var serializer = new SpillTestPayloadSerializer();
                var opts = new SpillStoreOptions { BufferBytes = 8L * 1024 * 1024 };
                string filePath = Path.Combine(dir, "spillstore.dat");

                SpillStore store;
                ConfigureTierHooks(targetTier);
                try
                {
                    store = new SpillStore(alloc, opts, spillFilePath: filePath);
                }
                finally
                {
                    ClearTierHooks();
                }

                const int pageCount = 64;
                using (store)
                {
                    AssertSelectedTier(store.Transport, targetTier);

                    using var handle = store.CreateTreeHandle(SpillPlacementClass.StagingBuffer);
                    var expected = new byte[pageCount][];
                    var keys = new long[pageCount];
                    for (int i = 0; i < pageCount; i++)
                    {
                        keys[i] = 10_000 + i;
                        int size = 8 * 1024 + (i % 7) * 19_000;
                        expected[i] = SpillStoreTestHelpers.MakePattern(size, (byte)(i * 3 + 11));
                        handle.WriteDirect(keys[i], new SerializableObject(new SpillTestPayload(expected[i]), serializer));
                    }

                    await store.FlushAllAsync().WaitAsync(TimeSpan.FromSeconds(15));

                    var results = new SpillTestPayload?[pageCount];
                    await handle.ReadAndFreeDirectBatchAsync(keys, serializer, results).AsTask().WaitAsync(TimeSpan.FromSeconds(15));
                    for (int i = 0; i < pageCount; i++)
                    {
                        Assert.NotNull(results[i]);
                        Assert.Equal(expected[i], results[i]!.Data);
                    }
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        [Theory]
        [InlineData((int)LinuxAsyncIoBackendKind.IoUring)]
        [InlineData((int)LinuxAsyncIoBackendKind.KernelAio)]
        [InlineData((int)LinuxAsyncIoBackendKind.BoundedThreadPool)]
        public async Task LinuxAsyncBackends_RapidLifecycleAndCancellation_NoHangOrLeak(int targetTierValue)
        {
            var targetTier = (LinuxAsyncIoBackendKind)targetTierValue;
            if (!IsSupportedLinuxHost())
            {
                return;
            }
            if (targetTier == LinuxAsyncIoBackendKind.IoUring && !RawHostSupportsIoUring())
            {
                Assert.False(StrictLinuxAcceptanceMode, "Tier-1 IoUring is required in strict acceptance mode.");
                return;
            }
            if (targetTier == LinuxAsyncIoBackendKind.KernelAio && !RawHostSupportsKernelAio())
            {
                Assert.False(StrictLinuxAcceptanceMode, "Tier-2 KernelAio is required in strict acceptance mode.");
                return;
            }

            string dir = CreateTempDir($"stress_{targetTier}");
            try
            {
                using var streamMem = new StreamMemoryManager($"linux_stress_{targetTier}");
                var mem = streamMem.CreateOperatorMemoryManager("spill");

                for (int iter = 0; iter < 12; iter++)
                {
                    string filePath = Path.Combine(dir, $"iter_{iter}.dat");
                    IRawFileTransport transport;
                    ConfigureTierHooks(targetTier);
                    try
                    {
                        transport = RawFileTransportFactory.Create(filePath);
                    }
                    finally
                    {
                        ClearTierHooks();
                    }

                    AssertSelectedTier(transport, targetTier);

                    using (var pool = new SpillBufferPool(mem, budgetBytes: 4 * 1024 * 1024, alignment: transport.Alignment))
                    {
                        int chunkBytes = Math.Max(4096, transport.Alignment * 2);
                        const int ops = 16;
                        transport.SetLength((long)chunkBytes * ops);
                        var bufs = new SpillPooledBuffer[ops];
                        var writeTasks = new Task<int>[ops];
                        using var cts = new CancellationTokenSource();
                        try
                        {
                            for (int i = 0; i < ops; i++)
                            {
                                Assert.True(pool.TryRent(chunkBytes, allowOutOfBudget: false, out bufs[i]));
                                var slice = bufs[i].Memory.Slice(0, chunkBytes);
                                slice.Span.Fill((byte)(iter + i + 1));
                                writeTasks[i] = transport.WriteAtAsync((long)i * chunkBytes, slice, cts.Token).AsTask();
                                if (i == ops / 2)
                                {
                                    cts.Cancel();
                                }
                            }

                            for (int i = 0; i < ops; i++)
                            {
                                if (i > ops / 2)
                                {
                                    // Ops started after cts.Cancel() must always observe pre-submission cancellation.
                                    await Assert.ThrowsAnyAsync<OperationCanceledException>(() => writeTasks[i]);
                                }
                                else
                                {
                                    try
                                    {
                                        int written = await writeTasks[i];
                                        Assert.Equal(chunkBytes, written);
                                    }
                                    catch (OperationCanceledException)
                                    {
                                        // Pre-submission cancellation before reactor dequeue is valid for ops <= ops/2.
                                    }
                                }
                            }
                        }
                        finally
                        {
                            // Always drain all started tasks and dispose transport BEFORE freeing native pooled buffers.
                            for (int i = 0; i < ops; i++)
                            {
                                if (writeTasks[i] != null)
                                {
                                    try { await writeTasks[i]; } catch { /* Drain before buffer disposal. */ }
                                }
                            }
                            transport.Dispose();
                            for (int i = 0; i < ops; i++)
                            {
                                bufs[i].Dispose();
                            }
                        }
                    }
                }

                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                DeleteTempDir(dir);
            }
        }

        private static async Task ExerciseDirectTransportAsync(UnixDirectRawFileTransport direct, int concurrentOps)
        {
            int alignment = direct.Alignment;
            int opBytes = Math.Max(4096, alignment * 2);
            long totalBytes = (long)opBytes * concurrentOps;

            direct.SetLength(totalBytes);
            Assert.Equal(totalBytes, direct.Length);

            using var streamMem = new StreamMemoryManager("linux_direct_exercise");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            using (var pool = new SpillBufferPool(mem, budgetBytes: (long)opBytes * concurrentOps * 4L, alignment: alignment))
            {
                var writeBufs = new SpillPooledBuffer[concurrentOps];
                var readBufs = new SpillPooledBuffer[concurrentOps];
                var activeTasks = new List<Task>(concurrentOps * 2);
                try
                {
                    for (int i = 0; i < concurrentOps; i++)
                    {
                        Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out writeBufs[i]));
                        Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out readBufs[i]));
                        new Random(1000 + i).NextBytes(writeBufs[i].Memory.Slice(0, opBytes).Span);
                    }

                    var writeTasks = new Task<int>[concurrentOps];
                    for (int i = 0; i < concurrentOps; i++)
                    {
                        writeTasks[i] = direct.WriteAtAsync((long)i * opBytes, writeBufs[i].Memory.Slice(0, opBytes)).AsTask();
                        activeTasks.Add(writeTasks[i]);
                    }
                    int[] writtenCounts = await Task.WhenAll(writeTasks);
                    for (int i = 0; i < concurrentOps; i++)
                    {
                        Assert.Equal(opBytes, writtenCounts[i]);
                    }

                    var readTasks = new Task<int>[concurrentOps];
                    for (int i = 0; i < concurrentOps; i++)
                    {
                        readTasks[i] = direct.ReadAtAsync((long)i * opBytes, readBufs[i].Memory.Slice(0, opBytes)).AsTask();
                        activeTasks.Add(readTasks[i]);
                    }
                    int[] readCounts = await Task.WhenAll(readTasks);
                    for (int i = 0; i < concurrentOps; i++)
                    {
                        Assert.Equal(opBytes, readCounts[i]);
                        Assert.True(writeBufs[i].Memory.Slice(0, opBytes).Span.SequenceEqual(readBufs[i].Memory.Slice(0, opBytes).Span));
                    }

                    int inTransferOps = Math.Min(32, concurrentOps);
                    direct.EnterTransfer();
                    try
                    {
                        var wt = new Task<int>[inTransferOps];
                        for (int i = 0; i < inTransferOps; i++)
                        {
                            new Random(5000 + i).NextBytes(writeBufs[i].Memory.Slice(0, opBytes).Span);
                            wt[i] = direct.WriteAtAsyncInTransfer((long)i * opBytes, writeBufs[i].Memory.Slice(0, opBytes)).AsTask();
                            activeTasks.Add(wt[i]);
                        }
                        await Task.WhenAll(wt);

                        var rt = new Task<int>[inTransferOps];
                        for (int i = 0; i < inTransferOps; i++)
                        {
                            rt[i] = direct.ReadAtAsyncInTransfer((long)i * opBytes, readBufs[i].Memory.Slice(0, opBytes)).AsTask();
                            activeTasks.Add(rt[i]);
                        }
                        await Task.WhenAll(rt);
                        for (int i = 0; i < inTransferOps; i++)
                        {
                            Assert.True(writeBufs[i].Memory.Slice(0, opBytes).Span.SequenceEqual(readBufs[i].Memory.Slice(0, opBytes).Span));
                        }
                    }
                    finally
                    {
                        direct.ExitTransfer();
                    }

                    await Assert.ThrowsAsync<ArgumentException>(async () => await direct.WriteAtAsync(1, writeBufs[0].Memory.Slice(0, opBytes)));
                    await Assert.ThrowsAsync<ArgumentException>(async () => await direct.ReadAtAsync(1, readBufs[0].Memory.Slice(0, opBytes)));
                    await Assert.ThrowsAsync<ArgumentException>(async () => await direct.WriteAtAsync(0, writeBufs[0].Memory.Slice(0, alignment + 1)));
                    await Assert.ThrowsAsync<ArgumentException>(async () => await direct.ReadAtAsync(0, readBufs[0].Memory.Slice(0, alignment + 1)));
                    await Assert.ThrowsAsync<ArgumentException>(async () => await direct.WriteAtAsync(0, writeBufs[0].Memory.Slice(1, alignment)));
                    await Assert.ThrowsAsync<ArgumentException>(async () => await direct.ReadAtAsync(0, readBufs[0].Memory.Slice(1, alignment)));

                    using var cts = new CancellationTokenSource();
                    cts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                        await direct.ReadAtAsync(0, readBufs[0].Memory.Slice(0, opBytes), cts.Token));
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                        await direct.WriteAtAsync(0, writeBufs[0].Memory.Slice(0, opBytes), cts.Token));

                    direct.SetLength(opBytes);
                    Assert.Equal(opBytes, direct.Length);

                    // Deferred BeginRetire keeps descriptor and backend alive until ExitTransfer finishes in-transfer async I/O.
                    direct.EnterTransfer();
                    try
                    {
                        direct.BeginRetire();
                        Assert.True(direct.IsRetired);
                        Assert.False(direct.IsClosedForTests);
                        await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                            await direct.ReadAtAsync(0, readBufs[0].Memory.Slice(0, opBytes)));
                        Task<int> inRetireRead = direct.ReadAtAsyncInTransfer(0, readBufs[0].Memory.Slice(0, opBytes)).AsTask();
                        activeTasks.Add(inRetireRead);
                        int n = await inRetireRead;
                        Assert.Equal(opBytes, n);
                        Assert.True(writeBufs[0].Memory.Slice(0, opBytes).Span.SequenceEqual(readBufs[0].Memory.Slice(0, opBytes).Span));
                    }
                    finally
                    {
                        direct.ExitTransfer();
                    }
                    Assert.True(direct.IsClosedForTests);
                }
                finally
                {
                    // Drain every started native operation before returning or freeing pooled native buffers.
                    for (int i = 0; i < activeTasks.Count; i++)
                    {
                        try { await activeTasks[i]; } catch { /* Drain before buffer release. */ }
                    }
                    for (int i = 0; i < concurrentOps; i++)
                    {
                        writeBufs[i].Dispose();
                        readBufs[i].Dispose();
                    }
                }
            }

            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        private static async Task ExerciseUnalignedBufferedAsync(BufferedRawFileTransport buffered, int opCount)
        {
            const int stride = 137;
            const int baseOffset = 13;
            buffered.SetLength(baseOffset + (long)opCount * stride);

            var expected = new byte[opCount][];
            var writeTasks = new Task<int>[opCount];
            for (int i = 0; i < opCount; i++)
            {
                expected[i] = new byte[stride];
                new Random(7000 + i).NextBytes(expected[i]);
                writeTasks[i] = buffered.WriteAtAsync(baseOffset + (long)i * stride, expected[i]).AsTask();
            }
            int[] written = await Task.WhenAll(writeTasks);
            for (int i = 0; i < opCount; i++)
            {
                Assert.Equal(stride, written[i]);
            }

            var actual = new byte[opCount][];
            var readTasks = new Task<int>[opCount];
            for (int i = 0; i < opCount; i++)
            {
                actual[i] = new byte[stride];
                readTasks[i] = buffered.ReadAtAsync(baseOffset + (long)i * stride, actual[i]).AsTask();
            }
            int[] read = await Task.WhenAll(readTasks);
            for (int i = 0; i < opCount; i++)
            {
                Assert.Equal(stride, read[i]);
                Assert.Equal(expected[i], actual[i]);
            }
        }

        private static void AssertSelectedTier(IRawFileTransport transport, LinuxAsyncIoBackendKind targetTier)
        {
            Assert.True(transport.SupportsOverlappedAsyncReads);
            Assert.True(transport.SupportsOverlappedAsyncWrites);

            if (ShouldRequireDirectIoOnTemp())
            {
                var direct = Assert.IsType<UnixDirectRawFileTransport>(transport);
                Assert.Equal(targetTier, direct.AsyncBackendKind);
            }
            else if (transport is UnixDirectRawFileTransport direct)
            {
                Assert.Equal(targetTier, direct.AsyncBackendKind);
            }
            else if (transport is BufferedRawFileTransport buffered)
            {
                LinuxAsyncIoBackendKind expectedForBuffered = targetTier == LinuxAsyncIoBackendKind.KernelAio
                    ? LinuxAsyncIoBackendKind.BoundedThreadPool
                    : targetTier;
                Assert.Equal(expectedForBuffered, buffered.LinuxAsyncBackendKind);
            }
        }

        private static ILinuxAsyncIoBackend CreateUninitializedBackendState(Type backendType, out LinuxPendingIoOp?[] inFlight)
        {
            var backend = (ILinuxAsyncIoBackend)RuntimeHelpers.GetUninitializedObject(backendType);
            inFlight = new LinuxPendingIoOp?[1];
            SetField("_filePath", "fatal-state-test");
            SetField("_submitQueue", new ConcurrentQueue<LinuxPendingIoOp>());
            var opPool = new Microsoft.Extensions.ObjectPool.DefaultObjectPool<LinuxPendingIoOp>(
                new Microsoft.Extensions.ObjectPool.DefaultPooledObjectPolicy<LinuxPendingIoOp>(), 128);
            SetField("_opPool", opPool);
            var returnMethod = backendType.GetMethod("ReturnOpToPool", BindingFlags.Instance | BindingFlags.NonPublic)!;
            SetField("_returnOpAction", Delegate.CreateDelegate(typeof(Action<LinuxPendingIoOp>), backend, returnMethod));
            SetField("_inFlight", inFlight);
            if (backendType == typeof(LinuxIoUringAsyncBackend))
            {
                SetField("_ringFd", -1);
                SetField("_wakeFd", -1);
                SetField("_inFlightSqSeq", new uint[1]);
                SetField("_freeSlots", new int[1]);
            }
            return backend;

            void SetField(string name, object value)
            {
                backendType.GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(backend, value);
            }
        }

        private static void ConfigureTierHooks(LinuxAsyncIoBackendKind tier)
        {
            ClearTierHooks();
            switch (tier)
            {
                case LinuxAsyncIoBackendKind.IoUring:
                    break;
                case LinuxAsyncIoBackendKind.KernelAio:
                    LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                    break;
                case LinuxAsyncIoBackendKind.BoundedThreadPool:
                    LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                    LinuxAsyncIoFactory.ProbeKernelAioHookForTests = () => LinuxNativeIo.EPERM;
                    break;
            }
        }

        private static void ClearTierHooks()
        {
            LinuxAsyncIoFactory.ProbeIoUringHookForTests = null;
            LinuxAsyncIoFactory.ProbeKernelAioHookForTests = null;
            LinuxAsyncIoFactory.DisableAsyncIoOverrideForTests = null;
            LinuxAsyncIoFactory.DisableIoUringOverrideForTests = null;
            LinuxAsyncIoFactory.DisableKernelAioOverrideForTests = null;
            LinuxAsyncIoFactory.Is64BitProcessOverrideForTests = null;
            LinuxAsyncIoFactory.SwitchNameSuffixForTests = null;
        }

        private static bool StrictLinuxAcceptanceMode =>
            string.Equals(Environment.GetEnvironmentVariable("FLOWTIDE_REQUIRE_LINUX_ASYNC"), "1", StringComparison.Ordinal);

        private static bool ShouldRequireDirectIoOnTemp() =>
            StrictLinuxAcceptanceMode || !RawTransferTests.IsLinuxTmpfsMount(Path.GetTempPath());

        private static bool IsSupportedLinuxHost()
        {
            return RuntimeInformation.IsOSPlatform(OSPlatform.Linux) &&
                LinuxNativeIo.TryGetAsyncSyscalls(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out _);
        }

        // Independent full-surface syscall probes (never calling production TryCreate) so broken TryCreate cannot silently pass tests.
        internal static unsafe bool RawHostSupportsIoUring()
        {
            if (!LinuxNativeIo.TryGetAsyncSyscalls(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out var syscalls))
            {
                return false;
            }
            LinuxNativeIo.EnsureLibcResolverRegistered();
            LinuxNativeIo.IoUringParams p = default;
            nint fd;
            while (true)
            {
                fd = LinuxNativeIo.Syscall2(syscalls.IoUringSetup, 8, (nint)(&p));
                if (fd >= 0)
                {
                    break;
                }
                if (Marshal.GetLastWin32Error() == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                return false;
            }
            int ringFd = (int)fd;
            int wakeFd = -1;
            IntPtr sqPtr = LinuxNativeIo.MapFailed;
            IntPtr cqPtr = LinuxNativeIo.MapFailed;
            IntPtr sqesPtr = LinuxNativeIo.MapFailed;
            nuint sqSize = 0;
            nuint cqSize = 0;
            nuint sqesSize = 0;
            bool singleMmap = (p.Features & LinuxNativeIo.IORING_FEAT_SINGLE_MMAP) != 0;
            try
            {
                // Verify mmap (including separate CQ ring when SINGLE_MMAP is absent), eventfd, NOP CQE, and POLL_ADD CQE.
                sqSize = (nuint)p.SqOff.Array + (nuint)p.SqEntries * sizeof(uint);
                cqSize = (nuint)p.CqOff.Cqes + (nuint)p.CqEntries * (nuint)sizeof(LinuxNativeIo.IoUringCqe);
                if (singleMmap && cqSize > sqSize)
                {
                    sqSize = cqSize;
                }
                sqPtr = LinuxNativeIo.mmap(IntPtr.Zero, sqSize, LinuxNativeIo.PROT_READ | LinuxNativeIo.PROT_WRITE,
                    LinuxNativeIo.MAP_SHARED | LinuxNativeIo.MAP_POPULATE, ringFd, LinuxNativeIo.IORING_OFF_SQ_RING);
                if (sqPtr == LinuxNativeIo.MapFailed)
                {
                    return false;
                }
                if (singleMmap)
                {
                    cqPtr = sqPtr;
                }
                else
                {
                    cqPtr = LinuxNativeIo.mmap(IntPtr.Zero, cqSize, LinuxNativeIo.PROT_READ | LinuxNativeIo.PROT_WRITE,
                        LinuxNativeIo.MAP_SHARED | LinuxNativeIo.MAP_POPULATE, ringFd, LinuxNativeIo.IORING_OFF_CQ_RING);
                    if (cqPtr == LinuxNativeIo.MapFailed)
                    {
                        return false;
                    }
                }
                sqesSize = (nuint)p.SqEntries * (nuint)sizeof(LinuxNativeIo.IoUringSqe);
                sqesPtr = LinuxNativeIo.mmap(IntPtr.Zero, sqesSize, LinuxNativeIo.PROT_READ | LinuxNativeIo.PROT_WRITE,
                    LinuxNativeIo.MAP_SHARED | LinuxNativeIo.MAP_POPULATE, ringFd, LinuxNativeIo.IORING_OFF_SQES);
                if (sqesPtr == LinuxNativeIo.MapFailed)
                {
                    return false;
                }
                wakeFd = LinuxNativeIo.eventfd(0, LinuxNativeIo.EFD_CLOEXEC | LinuxNativeIo.EFD_NONBLOCK);
                if (wakeFd < 0)
                {
                    return false;
                }

                byte* sqBase = (byte*)sqPtr;
                byte* cqBase = (byte*)cqPtr;
                uint* sqTail = (uint*)(sqBase + p.SqOff.Tail);
                uint sqMask = *(uint*)(sqBase + p.SqOff.RingMask);
                uint* sqArray = (uint*)(sqBase + p.SqOff.Array);
                var sqes = (LinuxNativeIo.IoUringSqe*)sqesPtr;
                uint* cqHead = (uint*)(cqBase + p.CqOff.Head);
                uint* cqTail = (uint*)(cqBase + p.CqOff.Tail);
                uint cqMask = *(uint*)(cqBase + p.CqOff.RingMask);
                var cqes = (LinuxNativeIo.IoUringCqe*)(cqBase + p.CqOff.Cqes);

                // 1. Probe IORING_OP_NOP and verify CQE Res == 0.
                uint tail = *sqTail;
                uint idx = tail & sqMask;
                sqes[idx] = default;
                sqes[idx].Opcode = LinuxNativeIo.IORING_OP_NOP;
                sqes[idx].UserData = 1;
                sqArray[idx] = idx;
                Volatile.Write(ref *sqTail, ++tail);
                if (!RawProbeSubmitAndWaitCqe(ringFd, syscalls.IoUringEnter, cqHead, cqTail, cqMask, cqes, 1, out int nopRes) || nopRes != 0)
                {
                    return false;
                }

                // 2. Signal wakeFd, probe IORING_OP_POLL_ADD, and verify CQE Res >= 0.
                LinuxNativeIo.SignalEventFd(wakeFd);
                idx = tail & sqMask;
                sqes[idx] = default;
                sqes[idx].Opcode = LinuxNativeIo.IORING_OP_POLL_ADD;
                sqes[idx].Fd = wakeFd;
                sqes[idx].OpFlags = (uint)LinuxNativeIo.POLLIN;
                sqes[idx].UserData = 2;
                sqArray[idx] = idx;
                Volatile.Write(ref *sqTail, ++tail);
                return RawProbeSubmitAndWaitCqe(ringFd, syscalls.IoUringEnter, cqHead, cqTail, cqMask, cqes, 2, out int pollRes) && pollRes >= 0;
            }
            finally
            {
                if (sqesPtr != LinuxNativeIo.MapFailed) _ = LinuxNativeIo.munmap(sqesPtr, sqesSize);
                if (!singleMmap && cqPtr != LinuxNativeIo.MapFailed) _ = LinuxNativeIo.munmap(cqPtr, cqSize);
                if (sqPtr != LinuxNativeIo.MapFailed) _ = LinuxNativeIo.munmap(sqPtr, sqSize);
                if (wakeFd >= 0) _ = LinuxNativeIo.close(wakeFd);
                _ = LinuxNativeIo.close(ringFd);
            }
        }

        private static unsafe bool RawProbeSubmitAndWaitCqe(
            int ringFd,
            nint ioUringEnterSyscall,
            uint* cqHead,
            uint* cqTail,
            uint cqMask,
            LinuxNativeIo.IoUringCqe* cqes,
            ulong expectedUserData,
            out int cqeRes)
        {
            cqeRes = 0;
            uint toSubmit = 1;
            while (true)
            {
                nint rc = LinuxNativeIo.Syscall6(ioUringEnterSyscall, ringFd, (nint)toSubmit, 1, (nint)LinuxNativeIo.IORING_ENTER_GETEVENTS, IntPtr.Zero, 0);
                if (rc >= 0)
                {
                    if ((uint)rc >= toSubmit)
                    {
                        toSubmit = 0;
                    }
                    uint head = *cqHead;
                    uint tail = Volatile.Read(ref *cqTail);
                    if (head != tail)
                    {
                        var cqe = cqes[head & cqMask];
                        Volatile.Write(ref *cqHead, head + 1);
                        cqeRes = cqe.Res;
                        return cqe.UserData == expectedUserData;
                    }
                    continue;
                }
                if (Marshal.GetLastWin32Error() == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                return false;
            }
        }

        internal static unsafe bool RawHostSupportsKernelAio()
        {
            if (!LinuxNativeIo.TryGetAsyncSyscalls(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out var syscalls))
            {
                return false;
            }
            LinuxNativeIo.EnsureLibcResolverRegistered();

            // Probe io_destroy(0) -> EINVAL (never 0) before allocating a real context.
            while (true)
            {
                nint destroyProbe = LinuxNativeIo.Syscall1(syscalls.IoDestroy, 0);
                if (destroyProbe == 0)
                {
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
                return false;
            }

            nuint ctx = 0;
            while (true)
            {
                nint rc = LinuxNativeIo.Syscall2(syscalls.IoSetup, 8, (nint)(&ctx));
                if (rc == 0)
                {
                    break;
                }
                if (Marshal.GetLastWin32Error() == LinuxNativeIo.EINTR)
                {
                    continue;
                }
                return false;
            }

            int wakeFd = -1;
            try
            {
                while (true)
                {
                    if (LinuxNativeIo.Syscall3(syscalls.IoSubmit, (nint)ctx, 0, 0) >= 0)
                    {
                        break;
                    }
                    if (Marshal.GetLastWin32Error() == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    return false;
                }
                LinuxNativeIo.LinuxIoEvent ev = default;
                LinuxNativeIo.LinuxTimespec zero = default;
                while (true)
                {
                    if (LinuxNativeIo.Syscall5(syscalls.IoGetevents, (nint)ctx, 0, 1, (nint)(&ev), (nint)(&zero)) >= 0)
                    {
                        break;
                    }
                    if (Marshal.GetLastWin32Error() == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    return false;
                }
                wakeFd = LinuxNativeIo.eventfd(0, LinuxNativeIo.EFD_CLOEXEC | LinuxNativeIo.EFD_NONBLOCK);
                if (wakeFd < 0)
                {
                    return false;
                }
                LinuxNativeIo.LinuxPollFd pfd = default;
                pfd.Fd = wakeFd;
                pfd.Events = LinuxNativeIo.POLLIN;
                while (true)
                {
                    if (LinuxNativeIo.poll(&pfd, 1, 0) >= 0)
                    {
                        return true;
                    }
                    if (Marshal.GetLastWin32Error() == LinuxNativeIo.EINTR)
                    {
                        continue;
                    }
                    return false;
                }
            }
            finally
            {
                if (wakeFd >= 0) _ = LinuxNativeIo.close(wakeFd);
                while (LinuxNativeIo.Syscall1(syscalls.IoDestroy, (nint)ctx) < 0 &&
                       Marshal.GetLastWin32Error() == LinuxNativeIo.EINTR)
                {
                }
            }
        }

        private static unsafe void CreatePipe(out int readFd, out int writeFd)
        {
            LinuxNativeIo.EnsureLibcResolverRegistered();
            nint pipe2Syscall = RuntimeInformation.ProcessArchitecture == Architecture.Arm64 ? 59 : 293;
            int* fds = stackalloc int[2];
            nint rc = LinuxNativeIo.Syscall2(pipe2Syscall, (nint)fds, 0);
            Assert.Equal((nint)0, rc);
            readFd = fds[0];
            writeFd = fds[1];
        }

        private static unsafe void WritePipeBytes(int writeFd, byte[] data)
        {
            fixed (byte* ptr = data)
            {
                int written = 0;
                while (written < data.Length)
                {
                    nint rc = LinuxNativeIo.write(writeFd, (IntPtr)(ptr + written), data.Length - written);
                    Assert.True(rc > 0);
                    written += (int)rc;
                }
            }
        }

        private static void CloseFdSafe(ref int fd)
        {
            if (fd >= 0)
            {
                _ = LinuxNativeIo.close(fd);
                fd = -1;
            }
        }

        private static void SpinWaitUntil(Func<bool> condition, TimeSpan timeout, string message)
        {
            var sw = Stopwatch.StartNew();
            var spin = default(SpinWait);
            while (!condition())
            {
                Assert.True(sw.Elapsed < timeout, message);
                spin.SpinOnce();
            }
        }

        private static string CreateTempDir(string prefix)
        {
            string dir = Path.Combine(Path.GetTempPath(), $"spill_{prefix}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            return dir;
        }

        private static void DeleteTempDir(string dir)
        {
            try
            {
                if (Directory.Exists(dir))
                {
                    Directory.Delete(dir, recursive: true);
                }
            }
            catch
            {
                // Best-effort temp test directory cleanup.
            }
        }

        private sealed class PinCountingMemoryManager : MemoryManager<byte>
        {
            public readonly byte[] Buffer;
            private int _activePins;

            public PinCountingMemoryManager(int length)
            {
                Buffer = GC.AllocateArray<byte>(length, pinned: true);
            }

            public int ActivePins => Volatile.Read(ref _activePins);

            public override Span<byte> GetSpan() => Buffer;

            public override unsafe MemoryHandle Pin(int elementIndex = 0)
            {
                Interlocked.Increment(ref _activePins);
                byte* ptr = (byte*)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(Buffer));
                return new MemoryHandle(ptr + elementIndex, default, this);
            }

            public override void Unpin()
            {
                Interlocked.Decrement(ref _activePins);
            }

            protected override void Dispose(bool disposing)
            {
            }
        }

        internal sealed class SuccessMessageThrowingLogger : ILogger
        {
            public const string ThrownMessage = "Simulated success logging failure.";

            public string LastThrownMessage { get; private set; } = string.Empty;

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel == LogLevel.Debug)
                {
                    string message = formatter(state, exception);
                    if (message.Contains("using Tier-", StringComparison.Ordinal))
                    {
                        LastThrownMessage = message;
                        throw new InvalidOperationException(ThrownMessage);
                    }
                }
            }
        }
    }
}
