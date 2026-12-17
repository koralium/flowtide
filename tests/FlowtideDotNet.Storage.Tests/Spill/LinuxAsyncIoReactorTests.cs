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
using System.Buffers;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [CollectionDefinition("LinuxAsyncIoReactorSerial", DisableParallelization = true)]
    public sealed class LinuxAsyncIoReactorSerialCollection { }

    [Collection("LinuxAsyncIoReactorSerial")]
    public sealed class LinuxAsyncIoReactorTests
    {
        private const string ReactorCommPrefix = "Flowtide-Spill-";

        [Fact]
        public void KernelAio_StaleCompletionEventFdCountWithNothingInFlight_ReactorStaysIdle()
        {
            if (!TryGetLinuxSyscalls(out var syscalls))
            {
                return;
            }

            var tidsBefore = ListReactorTids();
            if (!LinuxKernelAioAsyncBackend.TryCreate(-1, "idle-spin", syscalls, out var backend, out _))
            {
                Assert.False(StrictLinuxAcceptanceMode, "Kernel AIO is required in strict acceptance mode.");
                return;
            }

            using (backend)
            {
                int tid = WaitForNewReactorTid(tidsBefore);
                WaitForReactorSleeping(backend);

                // Simulates aio_complete's eventfd_signal landing after io_getevents reaped the last in-flight op.
                int aioEventFd = (int)GetField(backend, "_aioEventFd");
                LinuxNativeIo.SignalEventFd(aioEventFd);

                AssertLowCpuOverWindow(tid, 500, maxTicks: 10, maxProcessMs: 150, "idle kernel AIO reactor");
            }
        }

        [Fact]
        public void IoUring_IdleReactor_StaysBlockedWithZeroSpin()
        {
            if (!TryGetLinuxSyscalls(out var syscalls))
            {
                return;
            }

            var tidsBefore = ListReactorTids();
            if (!LinuxIoUringAsyncBackend.TryCreate(-1, "uring-idle", syscalls, out var backend, out _))
            {
                Assert.False(StrictLinuxAcceptanceMode, "io_uring is required in strict acceptance mode.");
                return;
            }

            using (backend)
            {
                int tid = WaitForNewReactorTid(tidsBefore);
                Assert.True(tid > 0, "Expected to observe io_uring reactor TID in /proc/self/task.");
                WaitForReactorSleeping(backend);

                AssertLowCpuOverWindow(tid, 300, maxTicks: 5, maxProcessMs: 100, "idle io_uring reactor");
            }
        }

        [Fact]
        public async Task IoUring_FullSlotsWithQueuedOverflow_BlocksWithoutBusySpin()
        {
            if (!TryGetLinuxSyscalls(out var syscalls))
            {
                return;
            }
            if (!LinuxAsyncIoTests.RawHostSupportsIoUring())
            {
                Assert.False(StrictLinuxAcceptanceMode, "io_uring is required in strict acceptance mode.");
                return;
            }

            CreatePipe(out int readFd, out int writeFd);
            try
            {
                var tidsBefore = ListReactorTids();
                Assert.True(LinuxIoUringAsyncBackend.TryCreate(readFd, "uring-full-nospin", syscalls, out var backend, out _));
                using (backend)
                {
                    int tid = WaitForNewReactorTid(tidsBefore);
                    Assert.True(tid > 0, "Expected to observe io_uring reactor TID in /proc/self/task.");

                    int maxSlots = backend.MaxInFlightForTests;
                    const int overflow = 8;
                    int total = maxSlots + overflow;
                    var buffers = new byte[total][];
                    var tasks = new Task<int>[total];
                    try
                    {
                        for (int i = 0; i < total; i++)
                        {
                            buffers[i] = GC.AllocateArray<byte>(1, pinned: true);
                            tasks[i] = backend.ReadAtAsync(0, PinPinnedArray(buffers[i]), 1, CancellationToken.None).AsTask();
                        }

                        // Wait until all 127 slots are consumed in the kernel, 8 overflow ops are queued, and reactor sleeps.
                        SpinWaitUntil(() => backend.InFlightCountForTests == maxSlots &&
                                            backend.QueuedCountForTests == overflow &&
                                            (int)GetField(backend, "_reactorSleeping") != 0,
                            TimeSpan.FromSeconds(5),
                            $"Expected full {maxSlots} slots + {overflow} queued sleeping reactor.");

                        AssertLowCpuOverWindow(tid, 300, maxTicks: 5, maxProcessMs: 100, "full-slot io_uring reactor");

                        // Unblock all reads via pipe and verify clean completion.
                        byte[] payload = new byte[total];
                        for (int i = 0; i < total; i++)
                        {
                            payload[i] = (byte)(i + 1);
                        }
                        WritePipeBytes(writeFd, payload);
                        int[] counts = await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(5));
                        for (int i = 0; i < total; i++)
                        {
                            Assert.Equal(1, counts[i]);
                        }
                    }
                    finally
                    {
                        CloseFdSafe(ref writeFd);
                        for (int i = 0; i < tasks.Length; i++)
                        {
                            if (tasks[i] != null)
                            {
                                try { await tasks[i]; } catch { /* Drain on cleanup. */ }
                            }
                        }
                        GC.KeepAlive(buffers);
                    }
                }
            }
            finally
            {
                CloseFdSafe(ref writeFd);
                CloseFdSafe(ref readFd);
            }
        }

        [Fact]
        public async Task KernelAio_HeldFullWave128SlotsWithOverflowCancelRetireAndZeroSpin()
        {
            if (!TryGetLinuxSyscalls(out _))
            {
                return;
            }
            if (!LinuxAsyncIoTests.RawHostSupportsKernelAio())
            {
                Assert.False(StrictLinuxAcceptanceMode, "Kernel AIO is required in strict acceptance mode.");
                return;
            }

            string dir = Path.Combine(Path.GetTempPath(), $"spill_aio_fullwave_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                var tidsBefore = ListReactorTids();
                IRawFileTransport created;
                LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                try
                {
                    created = RawFileTransportFactory.Create(Path.Combine(dir, "spill.dat"));
                }
                finally
                {
                    LinuxAsyncIoFactory.ProbeIoUringHookForTests = null;
                }

                using (created)
                {
                    if (!RawTransferTests.IsLinuxTmpfsMount(Path.GetTempPath()) || StrictLinuxAcceptanceMode)
                    {
                        Assert.IsType<UnixDirectRawFileTransport>(created);
                    }
                    if (created is not UnixDirectRawFileTransport direct)
                    {
                        return;
                    }
                    Assert.Equal(LinuxAsyncIoBackendKind.KernelAio, direct.AsyncBackendKind);

                    int tid = WaitForNewReactorTid(tidsBefore);
                    Assert.True(tid > 0, "Expected to observe Kernel AIO reactor TID in /proc/self/task.");

                    var backend = (LinuxKernelAioAsyncBackend)GetField(direct, "_asyncBackend");
                    int maxSlots = backend.MaxInFlightForTests;
                    const int overflow = 10;
                    int total = maxSlots + overflow;
                    int opBytes = Math.Max(4096, direct.Alignment * 2);
                    direct.SetLength((long)opBytes * total);

                    using var streamMem = new StreamMemoryManager("aio_full_wave");
                    var mem = streamMem.CreateOperatorMemoryManager("spill");
                    using (var pool = new SpillBufferPool(mem, budgetBytes: (long)opBytes * total * 4L, alignment: direct.Alignment))
                    {
                        var writeBufs = new SpillPooledBuffer[total];
                        var readBufs = new SpillPooledBuffer[total];
                        var tasks = new Task<int>[total];
                        using var queuedCts = new CancellationTokenSource();
                        try
                        {
                            for (int i = 0; i < total; i++)
                            {
                                Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out writeBufs[i]));
                                Assert.True(pool.TryRent(opBytes, allowOutOfBudget: false, out readBufs[i]));
                                new Random(9000 + i).NextBytes(writeBufs[i].Memory.Slice(0, opBytes).Span);
                            }

                            // Hold reaping so all 128 IOCB slots stay occupied after real kernel submission while 10 overflow ops queue.
                            int holdReap = 1;
                            backend.HoldReapGateForTests = () => Volatile.Read(ref holdReap) != 0;

                            // Acquire an outer transfer reference so BeginRetire during the held wave exercises deferred retirement.
                            direct.EnterTransfer();
                            bool inTransfer = true;
                            Task<int>? activeReadTask = null;
                            try
                            {
                                for (int i = 0; i < total; i++)
                                {
                                    var ct = i == maxSlots ? queuedCts.Token : CancellationToken.None;
                                    tasks[i] = direct.WriteAtAsyncInTransfer((long)i * opBytes, writeBufs[i].Memory.Slice(0, opBytes), ct).AsTask();
                                }

                                SpinWaitUntil(() => backend.InFlightCountForTests == maxSlots &&
                                                    backend.QueuedCountForTests == overflow &&
                                                    (int)GetField(backend, "_reactorSleeping") != 0,
                                    TimeSpan.FromSeconds(5),
                                    $"Expected full {maxSlots} AIO slots + {overflow} queued sleeping reactor (inFlight={backend.InFlightCountForTests}, queued={backend.QueuedCountForTests}).");

                                // All 128 submitted ops and all 10 queued ops must still be pending while held.
                                Assert.False(tasks[0].IsCompleted);
                                Assert.False(tasks[maxSlots].IsCompleted);
                                Assert.False(tasks[total - 1].IsCompleted);

                                // Reactor must block at ~0 CPU while all 128 slots are full and 10 overflow ops are queued.
                                AssertLowCpuOverWindow(tid, 300, maxTicks: 5, maxProcessMs: 100, "full-slot kernel AIO reactor");

                                // Cancel the first overflow op while queued and trigger BeginRetire while the 128-op wave is held.
                                queuedCts.Cancel();
                                direct.BeginRetire();
                                Assert.True(direct.IsRetired);
                                Assert.False(direct.IsClosedForTests);
                                await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                                    await direct.ReadAtAsync(0, readBufs[0].Memory.Slice(0, opBytes)));

                                // Release reap gate and wake reactor: all 128 + 9 non-canceled overflow ops must finish byte-exact.
                                Volatile.Write(ref holdReap, 0);
                                backend.HoldReapGateForTests = null;
                                backend.SignalWakeForTests();

                                for (int i = 0; i < total; i++)
                                {
                                    if (i == maxSlots)
                                    {
                                        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => tasks[i].WaitAsync(TimeSpan.FromSeconds(10)));
                                    }
                                    else
                                    {
                                        int written = await tasks[i].WaitAsync(TimeSpan.FromSeconds(10));
                                        Assert.Equal(opBytes, written);
                                    }
                                }

                                // Read back inside the still-active transfer ref to confirm byte-exact writes across all non-canceled slots.
                                for (int i = 0; i < total; i++)
                                {
                                    if (i == maxSlots)
                                    {
                                        continue;
                                    }
                                    activeReadTask = direct.ReadAtAsyncInTransfer((long)i * opBytes, readBufs[i].Memory.Slice(0, opBytes)).AsTask();
                                    int read = await activeReadTask.WaitAsync(TimeSpan.FromSeconds(5));
                                    activeReadTask = null;
                                    Assert.Equal(opBytes, read);
                                    Assert.True(writeBufs[i].Memory.Slice(0, opBytes).Span.SequenceEqual(readBufs[i].Memory.Slice(0, opBytes).Span));
                                }
                            }
                            finally
                            {
                                Volatile.Write(ref holdReap, 0);
                                backend.HoldReapGateForTests = null;
                                backend.SignalWakeForTests();
                                if (activeReadTask != null)
                                {
                                    try { await activeReadTask; } catch { /* Drain read before ExitTransfer and buffer disposal. */ }
                                }
                                for (int i = 0; i < total; i++)
                                {
                                    if (tasks[i] != null)
                                    {
                                        try { await tasks[i]; } catch { /* Drain before ExitTransfer and buffer disposal. */ }
                                    }
                                }
                                if (inTransfer)
                                {
                                    direct.ExitTransfer();
                                }
                            }

                            Assert.True(direct.IsClosedForTests);
                        }
                        finally
                        {
                            for (int i = 0; i < total; i++)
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
                try { Directory.Delete(dir, recursive: true); } catch { /* Best-effort temp cleanup. */ }
            }
        }

        [Fact]
        public void LinuxAsyncIoFactory_ThrowingSuccessLogger_ZeroLeakedReactorsAndFds()
        {
            if (!TryGetLinuxSyscalls(out _))
            {
                return;
            }

            var throwingLogger = new LinuxAsyncIoTests.SuccessMessageThrowingLogger();
            bool testIoUring = StrictLinuxAcceptanceMode || LinuxAsyncIoTests.RawHostSupportsIoUring();
            bool testKernelAio = StrictLinuxAcceptanceMode || LinuxAsyncIoTests.RawHostSupportsKernelAio();

            // Warm up one-time runtime/libc/thread startup fds before taking the process-wide baseline.
            RunThrowingLoggerCreateCycle(throwingLogger, testIoUring, testKernelAio);

            var baselineReactorTids = ListReactorTids();
            int baselineFds = Directory.GetFiles("/proc/self/fd").Length;

            for (int i = 0; i < 10; i++)
            {
                RunThrowingLoggerCreateCycle(throwingLogger, testIoUring, testKernelAio);
            }

            var afterReactorTids = ListReactorTids();
            int afterFds = Directory.GetFiles("/proc/self/fd").Length;
            Assert.Equal(baselineReactorTids.Count, afterReactorTids.Count);
            Assert.True(afterFds <= baselineFds + 1, $"Leaked file descriptors on throwing success logger (before={baselineFds}, after={afterFds}).");
        }

        private static void RunThrowingLoggerCreateCycle(
            LinuxAsyncIoTests.SuccessMessageThrowingLogger throwingLogger,
            bool testIoUring,
            bool testKernelAio)
        {
            if (testIoUring)
            {
                Assert.Throws<InvalidOperationException>(() =>
                    LinuxAsyncIoFactory.Create(-1, "leak-check-t1.dat", isDirectIo: true, throwingLogger));
                Assert.Contains("Tier-1", throwingLogger.LastThrownMessage);
            }

            if (testKernelAio)
            {
                LinuxAsyncIoFactory.ProbeIoUringHookForTests = () => LinuxNativeIo.EPERM;
                try
                {
                    Assert.Throws<InvalidOperationException>(() =>
                        LinuxAsyncIoFactory.Create(-1, "leak-check-t2.dat", isDirectIo: true, throwingLogger));
                    Assert.Contains("Tier-2", throwingLogger.LastThrownMessage);
                }
                finally
                {
                    LinuxAsyncIoFactory.ProbeIoUringHookForTests = null;
                }
            }
        }

        [Fact]
        public async Task IoUring_AfterFatalEnterError_LaterOpsCompleteInsteadOfHanging()
        {
            if (!TryGetLinuxSyscalls(out var syscalls))
            {
                return;
            }
            if (!LinuxIoUringAsyncBackend.TryCreate(-1, "fatal-enter", syscalls, out var backend, out _))
            {
                Assert.False(StrictLinuxAcceptanceMode, "io_uring is required in strict acceptance mode.");
                return;
            }

            nint buffer = AllocAligned(4096);
            try
            {
                WaitForReactorSleeping(backend);

                // Invalid io_uring_enter number makes the next submit fail with ENOSYS, driving FailAllOpsOnFatalRingError.
                var broken = new LinuxAsyncSyscallNumbers(
                    syscalls.IoSetup,
                    syscalls.IoDestroy,
                    syscalls.IoSubmit,
                    syscalls.IoGetevents,
                    syscalls.IoUringSetup,
                    ioUringEnter: 100_000);
                typeof(LinuxIoUringAsyncBackend)
                    .GetField("_syscalls", BindingFlags.Instance | BindingFlags.NonPublic)!
                    .SetValue(backend, broken);

                var first = backend.ReadAtAsync(0, PinOf(buffer), 4096, CancellationToken.None).AsTask();
                var firstDone = await Task.WhenAny(first, Task.Delay(TimeSpan.FromSeconds(5)));
                Assert.Same(first, firstDone);
                await Assert.ThrowsAsync<IOException>(() => first);

                var second = backend.ReadAtAsync(0, PinOf(buffer), 4096, CancellationToken.None).AsTask();
                var secondDone = await Task.WhenAny(second, Task.Delay(TimeSpan.FromSeconds(2)));
                Assert.True(ReferenceEquals(second, secondDone),
                    "Op enqueued after the reactor exited on a fatal io_uring_enter error never completed.");
                await Assert.ThrowsAsync<IOException>(() => second);
            }
            finally
            {
                backend.Dispose();
                FreeAligned(buffer);
            }
        }

        private static void AssertLowCpuOverWindow(int tid, int windowMs, long maxTicks, double maxProcessMs, string label)
        {
            long ticksBefore = ReadCpuTicks(tid);
            TimeSpan procBefore = Process.GetCurrentProcess().TotalProcessorTime;
            Thread.Sleep(windowMs);
            long ticksAfter = ReadCpuTicks(tid);
            TimeSpan procAfter = Process.GetCurrentProcess().TotalProcessorTime;

            if (tid > 0)
            {
                Assert.True(ticksAfter - ticksBefore <= maxTicks,
                    $"{label} burned {ticksAfter - ticksBefore} clock ticks in {windowMs} ms.");
            }
            else
            {
                Assert.True((procAfter - procBefore).TotalMilliseconds < maxProcessMs,
                    $"Process burned {(procAfter - procBefore).TotalMilliseconds} ms CPU in {windowMs} ms with {label}.");
            }
        }

        private static bool StrictLinuxAcceptanceMode =>
            string.Equals(Environment.GetEnvironmentVariable("FLOWTIDE_REQUIRE_LINUX_ASYNC"), "1", StringComparison.Ordinal);

        private static bool TryGetLinuxSyscalls(out LinuxAsyncSyscallNumbers syscalls)
        {
            syscalls = default;
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                return false;
            }
            if (!LinuxNativeIo.TryGetAsyncSyscalls(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out syscalls))
            {
                return false;
            }
            LinuxNativeIo.EnsureLibcResolverRegistered();
            return true;
        }

        private static object GetField(object target, string name)
        {
            return target.GetType().GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(target)!;
        }

        private static void WaitForReactorSleeping(object backend)
        {
            var deadline = Stopwatch.StartNew();
            while ((int)GetField(backend, "_reactorSleeping") == 0)
            {
                Assert.True(deadline.Elapsed < TimeSpan.FromSeconds(5), "Reactor never reached its sleep point.");
                Thread.Yield();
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

        private static HashSet<int> ListReactorTids()
        {
            var tids = new HashSet<int>();
            foreach (var dir in Directory.GetDirectories("/proc/self/task"))
            {
                try
                {
                    string comm = File.ReadAllText(Path.Combine(dir, "comm")).Trim();
                    if (comm.StartsWith(ReactorCommPrefix, StringComparison.Ordinal) &&
                        int.TryParse(Path.GetFileName(dir), out int tid))
                    {
                        tids.Add(tid);
                    }
                }
                catch (IOException)
                {
                    // Task exited while listing.
                }
            }
            return tids;
        }

        private static int WaitForNewReactorTid(HashSet<int> before)
        {
            var deadline = Stopwatch.StartNew();
            while (deadline.Elapsed < TimeSpan.FromSeconds(2))
            {
                foreach (int tid in ListReactorTids())
                {
                    if (!before.Contains(tid))
                    {
                        return tid;
                    }
                }
                Thread.Yield();
            }
            return -1;
        }

        private static long ReadCpuTicks(int tid)
        {
            if (tid <= 0)
            {
                return 0;
            }
            string stat = File.ReadAllText($"/proc/self/task/{tid}/stat");
            string[] fields = stat.Substring(stat.LastIndexOf(')') + 2).Split(' ');
            return long.Parse(fields[11]) + long.Parse(fields[12]);
        }

        private static unsafe void CreatePipe(out int readFd, out int writeFd)
        {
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

        private static unsafe MemoryHandle PinPinnedArray(byte[] pinnedArray)
        {
            return new MemoryHandle(Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(pinnedArray)));
        }

        private static unsafe nint AllocAligned(int bytes)
        {
            return (nint)NativeMemory.AlignedAlloc((nuint)bytes, 4096);
        }

        private static unsafe void FreeAligned(nint ptr)
        {
            NativeMemory.AlignedFree((void*)ptr);
        }

        private static unsafe MemoryHandle PinOf(nint ptr)
        {
            return new MemoryHandle((void*)ptr);
        }
    }
}
