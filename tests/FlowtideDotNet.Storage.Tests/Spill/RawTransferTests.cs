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
using Microsoft.Extensions.Logging;
using System.Buffers;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    [Collection("LinuxAsyncIoReactorSerial")]
    public sealed class RawTransferTests
    {
        [Fact]
        public void AlignmentHelpers_RoundDownAndUpCorrectly()
        {
            Assert.Equal(0L, RawTransferHelper.AlignDown(0, 4096));
            Assert.Equal(0L, RawTransferHelper.AlignDown(4095, 4096));
            Assert.Equal(4096L, RawTransferHelper.AlignDown(4096, 4096));
            Assert.Equal(4096L, RawTransferHelper.AlignDown(8191, 4096));

            Assert.Equal(0L, RawTransferHelper.AlignUp(0, 4096));
            Assert.Equal(4096L, RawTransferHelper.AlignUp(1, 4096));
            Assert.Equal(4096L, RawTransferHelper.AlignUp(4096, 4096));
            Assert.Equal(8192L, RawTransferHelper.AlignUp(4097, 4096));

            Assert.Throws<ArgumentOutOfRangeException>(() => RawTransferHelper.ValidateAlignment(0));
            Assert.Throws<ArgumentOutOfRangeException>(() => RawTransferHelper.ValidateAlignment(3000));
        }

        [Fact]
        public void ExactTransfer_RetriesShortReadsAndWritesToCompletion()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096)
            {
                MaxBytesPerTransfer = 17
            };

            byte[] payload = new byte[1024];
            new Random(42).NextBytes(payload);

            RawTransferHelper.WriteExact(transport, 128, payload);
            Assert.True(transport.WriteCalls > 1);
            Assert.Equal(1024, transport.WriteBytes);

            byte[] readBack = new byte[1024];
            RawTransferHelper.ReadExact(transport, 128, readBack);
            Assert.True(transport.ReadCalls > 1);
            Assert.Equal(payload, readBack);
        }

        [Fact]
        public async Task ReadExactAsync_RetriesShortTransfersAndDetectsEof()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096)
            {
                MaxBytesPerTransfer = 250
            };

            byte[] payload = new byte[1000];
            new Random(7).NextBytes(payload);
            RawTransferHelper.WriteExact(transport, 0, payload);

            byte[] readBack = new byte[1000];
            await RawTransferHelper.ReadExactAsync(transport, 0, readBack);
            Assert.Equal(payload, readBack);

            byte[] pastEof = new byte[1200];
            await Assert.ThrowsAsync<EndOfStreamException>(async () =>
                await RawTransferHelper.ReadExactAsync(transport, 0, pastEof));
        }

        [Fact]
        public void WriteExact_ThrowsIOExceptionOnZeroByteWrite()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096)
            {
                SimulateZeroWrite = true
            };

            Assert.Throws<IOException>(() => RawTransferHelper.WriteExact(transport, 0, new byte[64]));
        }

        [Fact]
        public void EnforcedAlignment_RejectsUnalignedOffsetOrLength()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            byte[] aligned = new byte[4096];

            Assert.Throws<ArgumentException>(() => RawTransferHelper.WriteExact(transport, 512, aligned));
            Assert.Throws<ArgumentException>(() => RawTransferHelper.WriteExact(transport, 0, new byte[512]));

            RawTransferHelper.WriteExact(transport, 0, aligned);
            byte[] dst = new byte[4096];
            RawTransferHelper.ReadExact(transport, 0, dst);
            Assert.Equal(aligned, dst);
        }

        [Fact]
        public void WriteExact_ShortUnalignedTransferOnAlignedTransport_ContinuesFromAlignedBoundary()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)
            {
                MaxBytesPerTransfer = 6144
            };

            byte[] payload = new byte[16384];
            new Random(5).NextBytes(payload);
            RawTransferHelper.WriteExact(transport, 0, payload);

            transport.MaxBytesPerTransfer = 0;
            byte[] readBack = new byte[16384];
            RawTransferHelper.ReadExact(transport, 0, readBack);
            Assert.Equal(payload, readBack);
            Assert.Equal(0, transport.ActiveOperations);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void ExactTransfer_SubAlignmentPositiveShortCompletion_RetriesFromAlignedBoundary(bool reading)
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            byte[] payload = new byte[8192];
            new Random(710).NextBytes(payload);
            if (reading)
            {
                RawTransferHelper.WriteExact(transport, 0, payload);
            }

            int calls = 0;
            transport.MaxBytesPerTransfer = 512;
            Action<long, int> permitFullSecondTransfer = (_, _) =>
            {
                if (++calls == 2)
                {
                    transport.MaxBytesPerTransfer = 0;
                }
            };

            byte[] readBack = new byte[payload.Length];
            if (reading)
            {
                transport.BeforeReadHook = permitFullSecondTransfer;
                RawTransferHelper.ReadExact(transport, 0, readBack);
            }
            else
            {
                transport.BeforeWriteHook = permitFullSecondTransfer;
                RawTransferHelper.WriteExact(transport, 0, payload);
                RawTransferHelper.ReadExact(transport, 0, readBack);
            }

            Assert.Equal(payload, readBack);
            Assert.Equal(0, transport.ActiveOperations);
        }

        [Fact]
        public async Task ReadExactAsync_SubAlignmentPositiveShortCompletion_RetriesFromAlignedBoundary()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            byte[] payload = new byte[8192];
            new Random(711).NextBytes(payload);
            RawTransferHelper.WriteExact(transport, 0, payload);

            int calls = 0;
            transport.MaxBytesPerTransfer = 512;
            transport.BeforeReadHook = (_, _) =>
            {
                if (++calls == 2)
                {
                    transport.MaxBytesPerTransfer = 0;
                }
            };

            byte[] readBack = new byte[payload.Length];
            await RawTransferHelper.ReadExactAsync(transport, 0, readBack);

            Assert.Equal(payload, readBack);
            Assert.Equal(0, transport.ActiveOperations);
        }

        [Fact]
        public void ExactTransfer_RepeatedSubAlignmentNoProgress_ThrowsIOExceptionInsteadOfArgumentException()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)
            {
                MaxBytesPerTransfer = 512
            };
            byte[] payload = new byte[8192];
            Assert.Throws<IOException>(() => RawTransferHelper.WriteExact(transport, 0, payload));
            Assert.Equal(0, transport.ActiveOperations);
        }

        [Fact]
        public void ExactTransfer_OffsetOverflow_ThrowsOverflowException()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096);
            Assert.Throws<OverflowException>(() => RawTransferHelper.ReadExact(transport, long.MaxValue - 16, new byte[64]));
            Assert.Throws<OverflowException>(() => RawTransferHelper.WriteExact(transport, long.MaxValue - 16, new byte[64]));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public void ExactTransfer_RetireAfterFirstCompletion_CompletesAlreadyAcquiredTransferThenCloses(bool reading)
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096);
            byte[] payload = new byte[8192];
            new Random(19).NextBytes(payload);
            RawTransferHelper.WriteExact(transport, 0, payload);

            transport.MaxBytesPerTransfer = 4096;
            int calls = 0;
            Action<long, int> retireOnFirstStep = (_, _) =>
            {
                if (++calls == 1)
                {
                    transport.BeginRetire();
                    Assert.False(transport.IsClosed);
                }
            };

            byte[] dst = new byte[payload.Length];
            if (reading)
            {
                transport.BeforeReadHook = retireOnFirstStep;
                RawTransferHelper.ReadExact(transport, 0, dst);
                Assert.Equal(payload, dst);
            }
            else
            {
                transport.BeforeWriteHook = retireOnFirstStep;
                RawTransferHelper.WriteExact(transport, 0, payload);
            }

            Assert.Equal(2, calls);
            Assert.Equal(0, transport.ActiveOperations);
            Assert.True(transport.IsClosed);
            Assert.Throws<ObjectDisposedException>(() => transport.ReadAt(0, dst));
        }

        [Fact]
        public async Task ReadExactAsync_RetireAfterFirstCompletion_CompletesAlreadyAcquiredTransferThenCloses()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096);
            byte[] payload = new byte[8192];
            new Random(21).NextBytes(payload);
            RawTransferHelper.WriteExact(transport, 0, payload);

            transport.MaxBytesPerTransfer = 4096;
            int calls = 0;
            transport.BeforeAsyncReadHook = (_, _, _) =>
            {
                if (++calls == 1)
                {
                    transport.BeginRetire();
                }
                return ValueTask.CompletedTask;
            };

            byte[] dst = new byte[payload.Length];
            await RawTransferHelper.ReadExactAsync(transport, 0, dst);

            Assert.Equal(payload, dst);
            Assert.Equal(2, calls);
            Assert.Equal(0, transport.ActiveOperations);
            Assert.True(transport.IsClosed);
        }

        [Fact]
        public void BufferedExactRead_RetireBetweenCompletions_CompletesAlreadyAcquiredTransfer()
        {
            string dir = Path.Combine(Path.GetTempPath(), $"spill_buf_retire_retry_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill.dat");
            try
            {
                using var real = new BufferedRawFileTransport(filePath);
                byte[] payload = new byte[8192];
                new Random(29).NextBytes(payload);
                RawTransferHelper.WriteExact(real, 0, payload);

                using var wrapped = new RetireAfterShortReadTransport(real);
                byte[] dst = new byte[payload.Length];
                RawTransferHelper.ReadExact(wrapped, 0, dst);

                Assert.Equal(payload, dst);
                Assert.True(real.IsClosedForTests);
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        [Fact]
        public void BufferedExactWrite_RetireBetweenCompletions_CompletesAlreadyAcquiredTransfer()
        {
            string dir = Path.Combine(Path.GetTempPath(), $"spill_buf_write_retire_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill.dat");
            try
            {
                using var real = new BufferedRawFileTransport(filePath);
                byte[] payload = new byte[8192];
                new Random(33).NextBytes(payload);

                using var wrapped = new RetireAfterShortWriteTransport(real);
                RawTransferHelper.WriteExact(wrapped, 0, payload);
                Assert.True(real.IsClosedForTests);
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task BufferedAsyncRead_RetireWhileRealReadIsPinning_CompletesBeforeClose()
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows) &&
                !(RuntimeInformation.IsOSPlatform(OSPlatform.Linux) &&
                  LinuxAsyncIoFactory.IsSupported64BitLinuxProcess(Environment.Is64BitProcess, BitConverter.IsLittleEndian)))
            {
                return;
            }

            string dir = Path.Combine(Path.GetTempPath(), $"spill_buf_pin_retire_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill.dat");
            try
            {
                using var real = new BufferedRawFileTransport(filePath);
                if (!real.SupportsOverlappedAsyncReads)
                {
                    return;
                }
                byte[] payload = new byte[8192];
                new Random(31).NextBytes(payload);
                RawTransferHelper.WriteExact(real, 0, payload);

                using var memory = new PinGatedMemoryManager(payload.Length);
                var read = Task.Run(async () => await real.ReadAtAsync(0, memory.Memory));
                try
                {
                    await memory.PinEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    real.BeginRetire();
                    Assert.False(real.IsClosedForTests);
                    Assert.True(real.ActiveOperationsForTests > 0);
                }
                finally
                {
                    memory.ReleasePin.Set();
                }

                Assert.Equal(payload.Length, await read.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.Equal(payload, memory.CopyData());
                Assert.True(real.IsClosedForTests);
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        [Fact]
        public void InMemoryTransport_TruncateThenSparseWrite_ZeroFillsTruncatedGap()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);
            byte[] original = new byte[4096];
            Array.Fill(original, (byte)0x7b);
            RawTransferHelper.WriteExact(transport, 0, original);

            transport.SetLength(0);
            RawTransferHelper.WriteExact(transport, 4096, new byte[4096]);

            byte[] readBack = new byte[8192];
            RawTransferHelper.ReadExact(transport, 0, readBack);
            Assert.Equal(new byte[8192], readBack);
        }

        [Fact]
        public async Task BeginRetire_WaitsForInFlightOperationBeforeClosingAndRejectsNewCalls()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096);
            byte[] payload = new byte[4096];
            new Random(99).NextBytes(payload);
            RawTransferHelper.WriteExact(transport, 0, payload);

            var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.BeforeAsyncReadHook = async (_, _, _) =>
            {
                readEntered.TrySetResult();
                await releaseRead.Task.ConfigureAwait(false);
            };

            byte[] dst = new byte[4096];
            var inFlight = RawTransferHelper.ReadExactAsync(transport, 0, dst).AsTask();
            await readEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

            transport.BeginRetire();
            Assert.True(transport.IsRetired);
            Assert.False(transport.IsClosed);
            Assert.True(transport.ActiveOperations >= 1);

            Assert.Throws<ObjectDisposedException>(() => transport.ReadAt(0, new byte[64]));

            releaseRead.TrySetResult();
            await inFlight.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(payload, dst);
            Assert.Equal(0, transport.ActiveOperations);
            Assert.True(transport.IsClosed);
        }

        [Fact]
        public async Task BufferedRawFileTransport_RoundTripsSyncAndAsyncReads_SupportsCancellationAndRetire()
        {
            string dir = Path.Combine(Path.GetTempPath(), $"spill_raw_buf_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill.dat");
            try
            {
                byte[] tile = new byte[SpillLayout.TileSizeBytes];
                new Random(1234).NextBytes(tile);

                using (var transport = new BufferedRawFileTransport(filePath, enableOverlappedAsyncReads: true))
                {
                    if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows) ||
                        (RuntimeInformation.IsOSPlatform(OSPlatform.Linux) &&
                         LinuxAsyncIoFactory.IsSupported64BitLinuxProcess(Environment.Is64BitProcess, BitConverter.IsLittleEndian) &&
                         !LinuxAsyncIoFactory.IsLinuxAsyncIoDisabled))
                    {
                        Assert.True(transport.SupportsOverlappedAsyncReads);
                        Assert.True(transport.SupportsOverlappedAsyncWrites);
                    }
                    transport.SetLength(SpillLayout.TileSizeBytes * 2L);
                    RawTransferHelper.WriteExact(transport, SpillLayout.TileSizeBytes, tile);

                    byte[] syncBuf = new byte[SpillLayout.TileSizeBytes];
                    RawTransferHelper.ReadExact(transport, SpillLayout.TileSizeBytes, syncBuf);
                    Assert.Equal(tile, syncBuf);

                    var tasks = Enumerable.Range(0, 4).Select(async _ =>
                    {
                        byte[] asyncBuf = new byte[SpillLayout.TileSizeBytes];
                        await RawTransferHelper.ReadExactAsync(transport, SpillLayout.TileSizeBytes, asyncBuf);
                        Assert.Equal(tile, asyncBuf);
                    }).ToArray();
                    await Task.WhenAll(tasks);

                    // Pre-cancelled ReadAtAsync throws OperationCanceledException without leaking ActiveOperations.
                    using var cts = new CancellationTokenSource();
                    cts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                        await transport.ReadAtAsync(0, new byte[4096], cts.Token));
                    Assert.Equal(0, transport.ActiveOperationsForTests);

                    // Real BeginRetire while a transfer reference is active defers closing until ExitTransfer.
                    transport.EnterTransfer();
                    transport.BeginRetire();
                    Assert.True(transport.IsRetired);
                    Assert.False(transport.IsClosedForTests);
                    Assert.Throws<ObjectDisposedException>(() => transport.ReadAt(0, new byte[64]));
                    transport.ExitTransfer();
                    Assert.True(transport.IsClosedForTests);
                    Assert.Equal(0, transport.ActiveOperationsForTests);
                }

                Assert.False(File.Exists(filePath));
            }
            finally
            {
                if (Directory.Exists(dir))
                {
                    try { Directory.Delete(dir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public void UnixDirectHelpers_ValidateArchitectureAllowlistAndStatxDioAlignRules()
        {
            Assert.True(UnixDirectRawFileTransport.IsSupportedLinuxArchitecture(true, Architecture.X64, out int x64Flag));
            Assert.Equal(0x4000, x64Flag);

            Assert.True(UnixDirectRawFileTransport.IsSupportedLinuxArchitecture(true, Architecture.Arm64, out int arm64Flag));
            Assert.Equal(0x10000, arm64Flag);

            Assert.False(UnixDirectRawFileTransport.IsSupportedLinuxArchitecture(false, Architecture.Arm, out _));
            Assert.False(UnixDirectRawFileTransport.IsSupportedLinuxArchitecture(false, Architecture.X86, out _));
            Assert.False(UnixDirectRawFileTransport.IsSupportedLinuxArchitecture(true, Architecture.S390x, out _));

            const uint STATX_DIOALIGN = 0x2000u;
            // Explicit STATX_DIOALIGN = 0 means O_DIRECT unsupported -> MUST return 0 (never mask with 4096).
            Assert.Equal(0, UnixDirectRawFileTransport.ResolveDirectAlignment(true, STATX_DIOALIGN, 0, 0, 4096));
            Assert.Equal(0, UnixDirectRawFileTransport.ResolveDirectAlignment(true, STATX_DIOALIGN, 4096, 0, 4096));
            // Oversized (> TileSizeBytes) or non-power-of-two STATX_DIOALIGN -> MUST return 0.
            Assert.Equal(0, UnixDirectRawFileTransport.ResolveDirectAlignment(true, STATX_DIOALIGN, 524288, 524288, 4096));
            Assert.Equal(0, UnixDirectRawFileTransport.ResolveDirectAlignment(true, STATX_DIOALIGN, 3000, 3000, 4096));
            // Valid STATX_DIOALIGN returns max(memAlign, offAlign).
            Assert.Equal(4096, UnixDirectRawFileTransport.ResolveDirectAlignment(true, STATX_DIOALIGN, 512, 4096, 4096));
            Assert.Equal(512, UnixDirectRawFileTransport.ResolveDirectAlignment(true, STATX_DIOALIGN, 512, 512, 4096));
            // Fallback when statx unavailable uses sysconf page size (min 4096), or 0 if invalid.
            Assert.Equal(4096, UnixDirectRawFileTransport.ResolveDirectAlignment(false, 0, 0, 0, 4096));
            Assert.Equal(65536, UnixDirectRawFileTransport.ResolveDirectAlignment(false, 0, 0, 0, 65536));
            Assert.Equal(0, UnixDirectRawFileTransport.ResolveDirectAlignment(false, 0, 0, 0, -1));
            Assert.Equal(0, UnixDirectRawFileTransport.ResolveDirectAlignment(false, 0, 0, 0, 524288));
        }

        [Fact]
        public async Task RawFileTransportFactory_CreatesWorkingTransportAndValidatesAlignmentOnLinux()
        {
            string dir = Path.Combine(Path.GetTempPath(), $"spill_raw_factory_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill_factory.dat");
            try
            {
                using var streamMem = new StreamMemoryManager("raw_factory");
                var mem = streamMem.CreateOperatorMemoryManager("spill");
                using (var transport = RawFileTransportFactory.Create(filePath))
                using (var pool = new SpillBufferPool(mem, budgetBytes: 4 * 1024 * 1024, alignment: transport.Alignment))
                {
                    if (RuntimeInformation.IsOSPlatform(OSPlatform.Linux) &&
                        UnixDirectRawFileTransport.IsSupportedLinuxArchitecture(Environment.Is64BitProcess, RuntimeInformation.ProcessArchitecture, out _) &&
                        !IsLinuxTmpfsMount(Path.GetTempPath()))
                    {
                        // On Linux filesystems that support O_DIRECT (such as ext4/xfs in CI and WSL2), factory must pick UnixDirectRawFileTransport.
                        Assert.IsType<UnixDirectRawFileTransport>(transport);
                    }

                    Assert.True(pool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: false, out var writeBuf));
                    Assert.True(pool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: false, out var readBuf));
                    using (writeBuf)
                    using (readBuf)
                    {
                        if (transport is UnixDirectRawFileTransport)
                        {
                            Assert.True(transport.RequiresAlignedTransfers);
                            Assert.True(transport.SupportsOverlappedAsyncReads);
                            Assert.True(transport.SupportsOverlappedAsyncWrites);
                            Assert.True(transport.Alignment >= 512 && transport.Alignment <= SpillLayout.TileSizeBytes);
                            Assert.Throws<ArgumentOutOfRangeException>(() => transport.SetLength(transport.Alignment + 1));
                            Assert.Throws<ArgumentException>(() => transport.WriteAt(1, writeBuf.Span));
                            Assert.Throws<ArgumentException>(() => transport.WriteAt(0, writeBuf.Span.Slice(0, transport.Alignment + 1)));
                            Assert.Throws<ArgumentException>(() => transport.ReadAt(1, readBuf.Span));
                            Assert.Throws<ArgumentException>(() => transport.ReadAt(0, readBuf.Span.Slice(0, transport.Alignment + 1)));
                            // Unaligned buffer address (offset +1 into aligned buffer) rejected before syscall.
                            Assert.Throws<ArgumentException>(() => transport.WriteAt(0, writeBuf.Span.Slice(1, transport.Alignment)));
                            Assert.Throws<ArgumentException>(() => transport.ReadAt(0, readBuf.Span.Slice(1, transport.Alignment)));
                        }

                        new Random(314).NextBytes(writeBuf.Span);
                        transport.SetLength(SpillLayout.TileSizeBytes);
                        RawTransferHelper.WriteExact(transport, 0, writeBuf.Span);
                        RawTransferHelper.ReadExact(transport, 0, readBuf.Span);
                        Assert.True(writeBuf.Span.SequenceEqual(readBuf.Span));

                        // Also exercise WriteAtAsync and WriteAtAsyncInTransfer (via WriteExactAsync) on the active OS transport.
                        new Random(315).NextBytes(writeBuf.Span);
                        int asyncWritten = await transport.WriteAtAsync(0, writeBuf.Memory);
                        Assert.Equal(writeBuf.Memory.Length, asyncWritten);
                        await RawTransferHelper.ReadExactAsync(transport, 0, readBuf.Memory);
                        Assert.True(writeBuf.Span.SequenceEqual(readBuf.Span));

                        new Random(316).NextBytes(writeBuf.Span);
                        await RawTransferHelper.WriteExactAsync(transport, 0, writeBuf.Memory);
                        await RawTransferHelper.ReadExactAsync(transport, 0, readBuf.Memory);
                        Assert.True(writeBuf.Span.SequenceEqual(readBuf.Span));
                    }

                    // Deferred retirement holds handle open while transfer ref is held on real transport,
                    // and already-admitted InTransfer reads/writes complete cleanly after BeginRetire.
                    using (var retirePool = new SpillBufferPool(mem, budgetBytes: 4 * 1024 * 1024, alignment: transport.Alignment))
                    {
                        Assert.True(retirePool.TryRent(transport.Alignment * 2, allowOutOfBudget: false, out var inTransferBuf));
                        using (inTransferBuf)
                        {
                            transport.EnterTransfer();
                            try
                            {
                                transport.BeginRetire();
                                Assert.True(transport.IsRetired);
                                Assert.Throws<ObjectDisposedException>(() => transport.ReadAt(0, inTransferBuf.Span));
                                int n = transport.ReadAtInTransfer(0, inTransferBuf.Span);
                                Assert.Equal(inTransferBuf.Span.Length, n);
                            }
                            finally
                            {
                                transport.ExitTransfer();
                            }
                        }
                    }
                }
                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }
            finally
            {
                if (Directory.Exists(dir))
                {
                    try { Directory.Delete(dir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task RawFileTransportFactory_OnLinuxODirectRejection_LeavesNoFileAndFallsBackToBufferedWithoutTruncatingExisting()
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Linux))
            {
                return;
            }

            // 1. Real /dev/shm tmpfs probe + factory fallback (covers Linux kernels < 6.6 where tmpfs rejects O_DIRECT with EINVAL).
            if (Directory.Exists("/dev/shm"))
            {
                string shmDir = Path.Combine("/dev/shm", $"spill_shm_fallback_{Guid.NewGuid():N}");
                Directory.CreateDirectory(shmDir);
                string shmPath = Path.Combine(shmDir, "spill.dat");
                try
                {
                    if (UnixDirectRawFileTransport.TryCreate(shmPath, out var shmDirect))
                    {
                        shmDirect.Dispose();
                    }
                    else
                    {
                        Assert.False(File.Exists(shmPath), "Failed O_DIRECT probe must not leave a file behind.");
                    }

                    using var shmTransport = RawFileTransportFactory.Create(shmPath);
                    shmTransport.SetLength(SpillLayout.TileSizeBytes);
                    Assert.Equal(SpillLayout.TileSizeBytes, shmTransport.Length);
                }
                finally
                {
                    try { Directory.Delete(shmDir, recursive: true); } catch { }
                }
            }

            // 2. Deterministic EINVAL fallback check on any Linux kernel (including 6.6+ where tmpfs supports O_DIRECT):
            //    verify TryCreate leaves no file behind, Factory adopts the single exclusive fd into BufferedRawFileTransport,
            //    and pre-existing files throw IOException without being truncated or unlinked.
            string dir = Path.Combine(Path.GetTempPath(), $"spill_linux_einval_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                string probePath = Path.Combine(dir, "probe.dat");
                string fallbackPath = Path.Combine(dir, "fallback.dat");
                string existingPath = Path.Combine(dir, "existing.dat");
                byte[] sentinel = { 1, 2, 3, 4, 5, 6, 7, 8 };
                File.WriteAllBytes(existingPath, sentinel);

                IRawFileTransport fallback;
                UnixDirectRawFileTransport.EnableDirectIoHookForTests = (int _, int _, out int errno) =>
                {
                    errno = 22; // EINVAL
                    return -1;
                };
                try
                {
                    Assert.False(UnixDirectRawFileTransport.TryCreate(probePath, out _));
                    Assert.False(File.Exists(probePath), "Failed TryCreate must leave no file behind.");

                    fallback = RawFileTransportFactory.Create(fallbackPath);

                    // Pre-existing file must fail with IOException and keep its exact contents intact.
                    Assert.Throws<IOException>(() => RawFileTransportFactory.Create(existingPath));
                    Assert.True(File.Exists(existingPath));
                    Assert.Equal(sentinel, File.ReadAllBytes(existingPath));
                }
                finally
                {
                    UnixDirectRawFileTransport.EnableDirectIoHookForTests = null;
                }

                using (fallback)
                {
                    Assert.IsType<BufferedRawFileTransport>(fallback);
                    Assert.False(File.Exists(fallbackPath), "Adopted buffered transport must be unlinked on open.");

                    byte[] payload = new byte[8192];
                    new Random(42).NextBytes(payload);
                    RawTransferHelper.WriteExact(fallback, 0, payload);
                    byte[] syncRead = new byte[payload.Length];
                    RawTransferHelper.ReadExact(fallback, 0, syncRead);
                    Assert.Equal(payload, syncRead);
                    byte[] asyncRead = new byte[payload.Length];
                    await RawTransferHelper.ReadExactAsync(fallback, 0, asyncRead);
                    Assert.Equal(payload, asyncRead);
                }
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task FaultInjection_ReleasesActiveOperationCountOnWriteAndReadExceptions()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096);
            byte[] payload = new byte[4096];
            new Random(55).NextBytes(payload);
            RawTransferHelper.WriteExact(transport, 0, payload);

            transport.BeforeWriteHook = (_, _) => throw new IOException("Simulated ENOSPC");
            Assert.Throws<IOException>(() => RawTransferHelper.WriteExact(transport, 4096, payload));
            Assert.Equal(0, transport.ActiveOperations);
            transport.BeforeWriteHook = null;

            transport.BeforeReadHook = (_, _) => throw new IOException("Simulated EIO");
            Assert.Throws<IOException>(() => RawTransferHelper.ReadExact(transport, 0, new byte[4096]));
            Assert.Equal(0, transport.ActiveOperations);
            transport.BeforeReadHook = null;

            transport.BeforeAsyncReadHook = (_, _, _) => throw new IOException("Simulated async EIO");
            await Assert.ThrowsAsync<IOException>(async () =>
                await RawTransferHelper.ReadExactAsync(transport, 0, new byte[4096]));
            Assert.Equal(0, transport.ActiveOperations);
            transport.BeforeAsyncReadHook = null;

            byte[] verify = new byte[4096];
            RawTransferHelper.ReadExact(transport, 0, verify);
            Assert.Equal(payload, verify);
        }

        [Fact]
        public async Task WriteExactAsync_RetriesShortTransfersAndRejectsZeroByteWrite()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096)
            {
                MaxBytesPerTransfer = 250
            };

            byte[] payload = new byte[1000];
            new Random(88).NextBytes(payload);
            await RawTransferHelper.WriteExactAsync(transport, 128, payload);
            Assert.True(transport.WriteCalls >= 4);
            Assert.Equal(payload.Length, transport.WriteBytes);
            Assert.Equal(0, transport.ActiveOperations);

            byte[] readBack = new byte[1000];
            await RawTransferHelper.ReadExactAsync(transport, 128, readBack);
            Assert.Equal(payload, readBack);

            transport.SimulateZeroWrite = true;
            await Assert.ThrowsAsync<IOException>(async () =>
                await RawTransferHelper.WriteExactAsync(transport, 0, new byte[64]));
            Assert.Equal(0, transport.ActiveOperations);
        }

        [Fact]
        public async Task WriteExactAsync_AlignedShortWrite_ContinuesFromAlignedBoundaryAndFailsOnNoProgress()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true)
            {
                MaxBytesPerTransfer = 6144
            };

            byte[] payload = new byte[16384];
            new Random(89).NextBytes(payload);
            await RawTransferHelper.WriteExactAsync(transport, 0, payload);
            Assert.Equal(0, transport.ActiveOperations);

            transport.MaxBytesPerTransfer = 0;
            byte[] readBack = new byte[payload.Length];
            await RawTransferHelper.ReadExactAsync(transport, 0, readBack);
            Assert.Equal(payload, readBack);

            int calls = 0;
            transport.MaxBytesPerTransfer = 512;
            transport.BeforeAsyncWriteHook = (_, _, _) =>
            {
                if (++calls == 2)
                {
                    transport.MaxBytesPerTransfer = 0;
                }
                return ValueTask.CompletedTask;
            };
            await RawTransferHelper.WriteExactAsync(transport, 0, payload);
            Assert.Equal(0, transport.ActiveOperations);

            transport.BeforeAsyncWriteHook = null;
            transport.MaxBytesPerTransfer = 512;
            await Assert.ThrowsAsync<IOException>(async () =>
                await RawTransferHelper.WriteExactAsync(transport, 0, new byte[8192]));
            Assert.Equal(0, transport.ActiveOperations);
        }

        [Fact]
        public async Task WriteExactAsync_RetireAfterFirstCompletion_CompletesAlreadyAcquiredTransferThenCloses()
        {
            using (var transport = new InMemoryFaultRawFileTransport(alignment: 4096))
            {
                byte[] payload = new byte[8192];
                new Random(91).NextBytes(payload);

                transport.MaxBytesPerTransfer = 4096;
                int calls = 0;
                transport.BeforeAsyncWriteHook = (_, _, _) =>
                {
                    if (++calls == 1)
                    {
                        transport.BeginRetire();
                        Assert.False(transport.IsClosed);
                    }
                    return ValueTask.CompletedTask;
                };

                await RawTransferHelper.WriteExactAsync(transport, 0, payload);
                Assert.Equal(2, calls);
                Assert.Equal(0, transport.ActiveOperations);
                Assert.True(transport.IsClosed);
            }

            string dir = Path.Combine(Path.GetTempPath(), $"spill_buf_async_write_retire_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill.dat");
            try
            {
                using var real = new BufferedRawFileTransport(filePath);
                byte[] payload = new byte[8192];
                new Random(92).NextBytes(payload);

                using var wrapped = new RetireAfterShortWriteTransport(real);
                await RawTransferHelper.WriteExactAsync(wrapped, 0, payload);
                Assert.True(real.IsClosedForTests);
                Assert.Equal(0, real.ActiveOperationsForTests);
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task WriteExactAsync_MidRetryCancellationWithRetire_ClosesTransportWithZeroActiveOps()
        {
            using var transport = new InMemoryFaultRawFileTransport(alignment: 4096)
            {
                MaxBytesPerTransfer = 4096
            };
            using var cts = new CancellationTokenSource();
            int calls = 0;
            transport.BeforeAsyncWriteHook = (_, _, ct) =>
            {
                int seq = Interlocked.Increment(ref calls);
                if (seq == 1)
                {
                    transport.BeginRetire();
                    Assert.False(transport.IsClosed);
                }
                else if (seq == 2)
                {
                    cts.Cancel();
                    ct.ThrowIfCancellationRequested();
                }
                return ValueTask.CompletedTask;
            };

            await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                await RawTransferHelper.WriteExactAsync(transport, 0, new byte[8192], cts.Token));
            Assert.Equal(2, calls);
            Assert.Equal(0, transport.ActiveOperations);
            Assert.True(transport.IsClosed);
        }

        [Theory]
        [InlineData(-1)]
        [InlineData(9000)]
        public async Task WriteExactAsync_InvalidWriteReturnCount_ThrowsIOExceptionAndReleasesTransfer(int invalidCount)
        {
            using var transport = new CorruptCountWriteTransport(invalidCount);
            await Assert.ThrowsAsync<IOException>(async () =>
                await RawTransferHelper.WriteExactAsync(transport, 0, new byte[4096]));
            Assert.Equal(0, transport.ActiveTransfers);
        }

        [Fact]
        public async Task BufferedRawFileTransport_WriteAtAsync_RoundTripsSupportsCancellationAndRetire()
        {
            string dir = Path.Combine(Path.GetTempPath(), $"spill_raw_buf_wasync_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            string filePath = Path.Combine(dir, "spill.dat");
            try
            {
                byte[] tile = new byte[SpillLayout.TileSizeBytes];
                new Random(1235).NextBytes(tile);

                using (var transport = new BufferedRawFileTransport(filePath, enableOverlappedAsyncReads: true))
                {
                    if (RuntimeInformation.IsOSPlatform(OSPlatform.Windows) ||
                        (RuntimeInformation.IsOSPlatform(OSPlatform.Linux) &&
                         LinuxAsyncIoFactory.IsSupported64BitLinuxProcess(Environment.Is64BitProcess, BitConverter.IsLittleEndian) &&
                         !LinuxAsyncIoFactory.IsLinuxAsyncIoDisabled))
                    {
                        Assert.True(transport.SupportsOverlappedAsyncWrites);
                    }

                    transport.SetLength(SpillLayout.TileSizeBytes * 2L);
                    await RawTransferHelper.WriteExactAsync(transport, SpillLayout.TileSizeBytes, tile);

                    byte[] readBack = new byte[SpillLayout.TileSizeBytes];
                    await RawTransferHelper.ReadExactAsync(transport, SpillLayout.TileSizeBytes, readBack);
                    Assert.Equal(tile, readBack);

                    using var cts = new CancellationTokenSource();
                    cts.Cancel();
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                        await transport.WriteAtAsync(0, new byte[4096], cts.Token));
                    Assert.Equal(0, transport.ActiveOperationsForTests);

                    transport.BeginRetire();
                    Assert.True(transport.IsRetired);
                    Assert.True(transport.IsClosedForTests);
                    await Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                        await transport.WriteAtAsync(0, new byte[4096]));
                }

                Assert.False(File.Exists(filePath));
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        [Fact]
        public async Task WindowsDirectIo_FactoryCreatesOverlappedTransport_AndValidatesAllAlignmentPathsWhenDirect()
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                return;
            }

            string dir = Path.Combine(Path.GetTempPath(), $"spill_win_direct_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                using var streamMem = new StreamMemoryManager("win_direct");
                var mem = streamMem.CreateOperatorMemoryManager("spill");

                string directPath = Path.Combine(dir, "direct.dat");
                using (var transport = RawFileTransportFactory.Create(directPath))
                using (var pool = new SpillBufferPool(mem, budgetBytes: 4 * 1024 * 1024, alignment: transport.Alignment))
                {
                    Assert.IsType<BufferedRawFileTransport>(transport);
                    Assert.True(transport.SupportsOverlappedAsyncReads);
                    Assert.True(transport.SupportsOverlappedAsyncWrites);
                    Assert.Equal(0L, transport.Length);

                    Assert.True(pool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: false, out var writeBuf));
                    Assert.True(pool.TryRent(SpillLayout.TileSizeBytes, allowOutOfBudget: false, out var readBuf));
                    using (writeBuf)
                    using (readBuf)
                    {
                        if (transport.RequiresAlignedTransfers)
                        {
                            // Sync & SetLength alignment enforcement
                            Assert.Throws<ArgumentOutOfRangeException>(() => transport.SetLength(transport.Alignment + 1));
                            Assert.Throws<ArgumentException>(() => transport.WriteAt(1, writeBuf.Span));
                            Assert.Throws<ArgumentException>(() => transport.WriteAt(0, writeBuf.Span.Slice(0, transport.Alignment + 1)));
                            Assert.Throws<ArgumentException>(() => transport.WriteAt(0, writeBuf.Span.Slice(1, transport.Alignment)));
                            Assert.Throws<ArgumentException>(() => transport.ReadAt(1, readBuf.Span));
                            Assert.Throws<ArgumentException>(() => transport.ReadAt(0, readBuf.Span.Slice(0, transport.Alignment + 1)));
                            Assert.Throws<ArgumentException>(() => transport.ReadAt(0, readBuf.Span.Slice(1, transport.Alignment)));

                            // Async alignment enforcement (offset, length, and buffer pointer)
                            await Assert.ThrowsAsync<ArgumentException>(async () => await transport.WriteAtAsync(1, writeBuf.Memory));
                            await Assert.ThrowsAsync<ArgumentException>(async () => await transport.WriteAtAsync(0, writeBuf.Memory.Slice(0, transport.Alignment + 1)));
                            await Assert.ThrowsAsync<ArgumentException>(async () => await transport.WriteAtAsync(0, writeBuf.Memory.Slice(1, transport.Alignment)));
                            await Assert.ThrowsAsync<ArgumentException>(async () => await transport.ReadAtAsync(1, readBuf.Memory));
                            await Assert.ThrowsAsync<ArgumentException>(async () => await transport.ReadAtAsync(0, readBuf.Memory.Slice(0, transport.Alignment + 1)));
                            await Assert.ThrowsAsync<ArgumentException>(async () => await transport.ReadAtAsync(0, readBuf.Memory.Slice(1, transport.Alignment)));

                            // InTransfer sync & async alignment enforcement
                            transport.EnterTransfer();
                            try
                            {
                                Assert.Throws<ArgumentException>(() => transport.WriteAtInTransfer(1, writeBuf.Span));
                                Assert.Throws<ArgumentException>(() => transport.WriteAtInTransfer(0, writeBuf.Span.Slice(0, transport.Alignment + 1)));
                                Assert.Throws<ArgumentException>(() => transport.WriteAtInTransfer(0, writeBuf.Span.Slice(1, transport.Alignment)));
                                Assert.Throws<ArgumentException>(() => transport.ReadAtInTransfer(1, readBuf.Span));
                                Assert.Throws<ArgumentException>(() => transport.ReadAtInTransfer(0, readBuf.Span.Slice(0, transport.Alignment + 1)));
                                Assert.Throws<ArgumentException>(() => transport.ReadAtInTransfer(0, readBuf.Span.Slice(1, transport.Alignment)));
                                await Assert.ThrowsAsync<ArgumentException>(async () => await transport.WriteAtAsyncInTransfer(1, writeBuf.Memory));
                                await Assert.ThrowsAsync<ArgumentException>(async () => await transport.WriteAtAsyncInTransfer(0, writeBuf.Memory.Slice(0, transport.Alignment + 1)));
                                await Assert.ThrowsAsync<ArgumentException>(async () => await transport.WriteAtAsyncInTransfer(0, writeBuf.Memory.Slice(1, transport.Alignment)));
                                await Assert.ThrowsAsync<ArgumentException>(async () => await transport.ReadAtAsyncInTransfer(1, readBuf.Memory));
                                await Assert.ThrowsAsync<ArgumentException>(async () => await transport.ReadAtAsyncInTransfer(0, readBuf.Memory.Slice(0, transport.Alignment + 1)));
                                await Assert.ThrowsAsync<ArgumentException>(async () => await transport.ReadAtAsyncInTransfer(0, readBuf.Memory.Slice(1, transport.Alignment)));
                            }
                            finally
                            {
                                transport.ExitTransfer();
                            }
                        }

                        new Random(315).NextBytes(writeBuf.Span);
                        transport.SetLength(SpillLayout.TileSizeBytes);
                        await RawTransferHelper.WriteExactAsync(transport, 0, writeBuf.Memory);
                        await RawTransferHelper.ReadExactAsync(transport, 0, readBuf.Memory);
                        Assert.True(writeBuf.Span.SequenceEqual(readBuf.Span));
                    }
                }
                Assert.False(File.Exists(directPath), "Windows DeleteOnClose spill file must be deleted on dispose.");
                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        private static bool TryProbeVolumeSupportsWindowsDirectIo(string dir)
        {
            string probePath = Path.Combine(dir, $"direct_probe_{Guid.NewGuid():N}.dat");
            try
            {
                using var direct = new BufferedRawFileTransport(probePath, enableOverlappedAsyncReads: true, alignment: 4096, directIo: true);
                return direct.RequiresAlignedTransfers;
            }
            catch
            {
                return false;
            }
            finally
            {
                try { if (File.Exists(probePath)) File.Delete(probePath); } catch { }
            }
        }

        [Fact]
        public async Task WindowsDirectIo_PreExistingFileAndFallbackPaths_PreserveSentinelsCloseHandlesAndRespectKillSwitch()
        {
            if (!RuntimeInformation.IsOSPlatform(OSPlatform.Windows))
            {
                return;
            }

            string dir = Path.Combine(Path.GetTempPath(), $"spill_win_fallback_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                // 1. Real pre-existing file rejection WITHOUT any test hook: ERROR_FILE_EXISTS must not fall back or clobber sentinel.
                string existingPath = Path.Combine(dir, "existing_real.dat");
                byte[] sentinel = { 10, 20, 30, 40, 50, 60, 70, 80 };
                File.WriteAllBytes(existingPath, sentinel);
                Assert.Throws<IOException>(() => RawFileTransportFactory.Create(existingPath));
                Assert.Equal(sentinel, File.ReadAllBytes(existingPath));

                // Post-open probe sub-tests require the test volume to accept FILE_FLAG_NO_BUFFERING on initial open;
                // volumes that legitimately reject unbuffered handles fall back pre-probe and must not fail this fixture.
                bool volumeSupportsDirectIo = TryProbeVolumeSupportsWindowsDirectIo(dir);
                if (volumeSupportsDirectIo)
                {
                    // 2. Post-open probe failure: direct handle opens, ProbeDirectIoSupport fails, direct handle is closed,
                    //    warning is logged, buffered overlapped transport opens on same path, and no orphan remains on dispose.
                    string postOpenFallbackPath = Path.Combine(dir, "post_open_fallback.dat");
                    BufferedRawFileTransport? capturedDirect = null;
                    var logger = new RecordingWarningLogger();
                    IRawFileTransport postOpenFallback;
                    BufferedRawFileTransport.ProbeDirectIoHookForTests = direct =>
                    {
                        capturedDirect = direct;
                        throw new IOException("Simulated post-open alignment probe rejection");
                    };
                    try
                    {
                        postOpenFallback = RawFileTransportFactory.Create(postOpenFallbackPath, logger: logger);
                    }
                    finally
                    {
                        BufferedRawFileTransport.ProbeDirectIoHookForTests = null;
                    }

                    Assert.NotNull(capturedDirect);
                    Assert.True(capturedDirect!.RequiresAlignedTransfers);
                    Assert.True(capturedDirect.IsClosedForTests, "Failed direct handle must be closed before buffered fallback.");
                    Assert.True(logger.WarningCount >= 1, "Direct-I/O fallback must emit a warning log when logger is supplied.");

                    using (postOpenFallback)
                    {
                        Assert.IsType<BufferedRawFileTransport>(postOpenFallback);
                        Assert.False(postOpenFallback.RequiresAlignedTransfers);
                        Assert.True(postOpenFallback.SupportsOverlappedAsyncReads);
                        Assert.True(postOpenFallback.SupportsOverlappedAsyncWrites);

                        byte[] payload = new byte[1234];
                        new Random(316).NextBytes(payload);
                        await RawTransferHelper.WriteExactAsync(postOpenFallback, 77, payload);
                        byte[] dst = new byte[payload.Length];
                        await RawTransferHelper.ReadExactAsync(postOpenFallback, 77, dst);
                        Assert.Equal(payload, dst);
                    }
                    Assert.False(File.Exists(postOpenFallbackPath));

                    // 3. Deterministic post-open STATUS_DELETE_PENDING retry: simulates ERROR_ACCESS_DENIED (attempt 0)
                    //    and ERROR_SHARING_VIOLATION (attempt 1) before succeeding on attempt 2, plus non-transient escape.
                    string deletePendingPath = Path.Combine(dir, "delete_pending_fallback.dat");
                    BufferedRawFileTransport? retryCapturedDirect = null;
                    int fallbackAttempts = 0;
                    IRawFileTransport retryFallback;
                    BufferedRawFileTransport.ProbeDirectIoHookForTests = direct =>
                    {
                        retryCapturedDirect = direct;
                        throw new IOException("Simulated probe rejection triggering post-open fallback retry");
                    };
                    BufferedRawFileTransport.FallbackOpenHookForTests = (_, attempt) =>
                    {
                        fallbackAttempts++;
                        if (attempt == 0)
                        {
                            return new UnauthorizedAccessException("Simulated STATUS_DELETE_PENDING (ERROR_ACCESS_DENIED)");
                        }
                        if (attempt == 1)
                        {
                            return new IOException("Simulated transient sharing violation", unchecked((int)0x80070020));
                        }
                        return null;
                    };
                    try
                    {
                        retryFallback = RawFileTransportFactory.Create(deletePendingPath);
                    }
                    finally
                    {
                        BufferedRawFileTransport.ProbeDirectIoHookForTests = null;
                        BufferedRawFileTransport.FallbackOpenHookForTests = null;
                    }
                    Assert.NotNull(retryCapturedDirect);
                    Assert.True(retryCapturedDirect!.IsClosedForTests);
                    Assert.Equal(3, fallbackAttempts);
                    using (retryFallback)
                    {
                        Assert.False(retryFallback.RequiresAlignedTransfers);
                        Assert.True(retryFallback.SupportsOverlappedAsyncWrites);
                    }
                    Assert.False(File.Exists(deletePendingPath));

                    // Non-transient fallback error (ERROR_FILE_EXISTS) must fail immediately on attempt 0 without retrying.
                    string nonTransientPath = Path.Combine(dir, "non_transient_fallback.dat");
                    int nonTransientAttempts = 0;
                    BufferedRawFileTransport.ProbeDirectIoHookForTests = _ => throw new IOException("Simulated probe rejection");
                    BufferedRawFileTransport.FallbackOpenHookForTests = (_, _) =>
                    {
                        nonTransientAttempts++;
                        return new IOException("Simulated file already exists", unchecked((int)0x80070050));
                    };
                    try
                    {
                        var ex = Assert.Throws<IOException>(() => RawFileTransportFactory.Create(nonTransientPath));
                        Assert.Equal(unchecked((int)0x80070050), ex.HResult);
                    }
                    finally
                    {
                        BufferedRawFileTransport.ProbeDirectIoHookForTests = null;
                        BufferedRawFileTransport.FallbackOpenHookForTests = null;
                    }
                    Assert.Equal(1, nonTransientAttempts);
                    Assert.False(File.Exists(nonTransientPath));

                    // 4. ERROR_DISK_FULL (0x80070070) during probe must NOT silently fall back to buffered I/O.
                    string diskFullPath = Path.Combine(dir, "disk_full.dat");
                    BufferedRawFileTransport? diskFullDirect = null;
                    BufferedRawFileTransport.ProbeDirectIoHookForTests = direct =>
                    {
                        diskFullDirect = direct;
                        throw new IOException("Simulated disk full", unchecked((int)0x80070070));
                    };
                    try
                    {
                        var ex = Assert.Throws<IOException>(() => RawFileTransportFactory.Create(diskFullPath));
                        Assert.Equal(unchecked((int)0x80070070), ex.HResult);
                    }
                    finally
                    {
                        BufferedRawFileTransport.ProbeDirectIoHookForTests = null;
                    }
                    Assert.NotNull(diskFullDirect);
                    Assert.True(diskFullDirect!.IsClosedForTests);
                    Assert.False(File.Exists(diskFullPath));
                }

                // 5. Pre-open OpenDirectIoHookForTests fallback + isolated AppContext kill switch (no process-wide race).
                string preOpenPath = Path.Combine(dir, "pre_open_fallback.dat");
                BufferedRawFileTransport.OpenDirectIoHookForTests = (_, _) => new IOException("Simulated pre-open rejection");
                try
                {
                    using var preOpenFallback = RawFileTransportFactory.Create(preOpenPath);
                    Assert.False(preOpenFallback.RequiresAlignedTransfers);
                    Assert.True(preOpenFallback.SupportsOverlappedAsyncWrites);
                }
                finally
                {
                    BufferedRawFileTransport.OpenDirectIoHookForTests = null;
                }
                Assert.False(File.Exists(preOpenPath));

                Assert.Equal("Flowtide.DisableWindowsDirectIo", RawFileTransportFactory.DisableWindowsDirectIoSwitchName);
                string uniqueSwitch = $"Flowtide.DisableWindowsDirectIo.Test.{Guid.NewGuid():N}";
                string killSwitchPath = Path.Combine(dir, "kill_switch.dat");
                bool probeInvoked = false;
                AppContext.SetSwitch(uniqueSwitch, true);
                RawFileTransportFactory.DisableWindowsDirectIoSwitchNameOverrideForTests = uniqueSwitch;
                BufferedRawFileTransport.ProbeDirectIoHookForTests = _ => probeInvoked = true;
                try
                {
                    using var buffered = RawFileTransportFactory.Create(killSwitchPath);
                    Assert.False(probeInvoked);
                    Assert.False(buffered.RequiresAlignedTransfers);
                    Assert.True(buffered.SupportsOverlappedAsyncWrites);
                }
                finally
                {
                    BufferedRawFileTransport.ProbeDirectIoHookForTests = null;
                    RawFileTransportFactory.DisableWindowsDirectIoSwitchNameOverrideForTests = null;
                    AppContext.SetSwitch(uniqueSwitch, false);
                }
                Assert.False(File.Exists(killSwitchPath));
            }
            finally
            {
                try { Directory.Delete(dir, recursive: true); } catch { }
            }
        }

        internal static bool IsLinuxTmpfsMount(string path)
        {
            try
            {
                string full = Path.GetFullPath(path).TrimEnd('/');
                if (string.IsNullOrEmpty(full)) full = "/";
                string bestMount = string.Empty;
                string bestFs = string.Empty;
                foreach (string line in File.ReadLines("/proc/self/mounts"))
                {
                    var parts = line.Split(' ');
                    if (parts.Length < 3) continue;
                    string mount = parts[1];
                    if ((full == mount || full.StartsWith(mount == "/" ? "/" : mount + "/", StringComparison.Ordinal)) &&
                        mount.Length >= bestMount.Length)
                    {
                        bestMount = mount;
                        bestFs = parts[2];
                    }
                }
                return string.Equals(bestFs, "tmpfs", StringComparison.Ordinal);
            }
            catch
            {
                return false;
            }
        }

        private sealed class PinGatedMemoryManager(int length) : MemoryManager<byte>
        {
            private readonly byte[] _buffer = GC.AllocateArray<byte>(length, pinned: true);
            private int _gated;
            public readonly TaskCompletionSource PinEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            public readonly ManualResetEventSlim ReleasePin = new(false);

            private void WaitAtGateOnce()
            {
                if (Interlocked.Exchange(ref _gated, 1) == 0)
                {
                    PinEntered.TrySetResult();
                    ReleasePin.Wait();
                }
            }

            public byte[] CopyData() => _buffer.ToArray();

            public override Span<byte> GetSpan() => _buffer;

            public override unsafe MemoryHandle Pin(int elementIndex = 0)
            {
                WaitAtGateOnce();
                return new MemoryHandle((byte*)Unsafe.AsPointer(ref _buffer[elementIndex]), pinnable: this);
            }
            public override void Unpin() { }
            protected override void Dispose(bool disposing) => ReleasePin.Dispose();
        }

        private sealed class RetireAfterShortReadTransport(BufferedRawFileTransport inner) : IRawFileTransport
        {
            private int _calls;
            public int Alignment => inner.Alignment;
            public long Length => inner.Length;
            public bool RequiresAlignedTransfers => inner.RequiresAlignedTransfers;
            public bool SupportsOverlappedAsyncReads => inner.SupportsOverlappedAsyncReads;
            public bool SupportsOverlappedAsyncWrites => inner.SupportsOverlappedAsyncWrites;
            public bool IsRetired => inner.IsRetired;
            public int ReadAt(long offset, Span<byte> destination) => inner.ReadAt(offset, destination);
            public int WriteAt(long offset, ReadOnlySpan<byte> source) => inner.WriteAt(offset, source);
            public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default) => inner.ReadAtAsync(offset, destination, cancellationToken);
            public ValueTask<int> WriteAtAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default) => inner.WriteAtAsync(offset, source, cancellationToken);
            public void SetLength(long length) => inner.SetLength(length);
            public void EnterTransfer() => inner.EnterTransfer();
            public void ExitTransfer() => inner.ExitTransfer();
            public int ReadAtInTransfer(long offset, Span<byte> destination)
            {
                if (++_calls == 1)
                {
                    int count = inner.ReadAtInTransfer(offset, destination[..4096]);
                    inner.BeginRetire();
                    return count;
                }
                return inner.ReadAtInTransfer(offset, destination);
            }
            public int WriteAtInTransfer(long offset, ReadOnlySpan<byte> source) => inner.WriteAtInTransfer(offset, source);
            public ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default) => inner.ReadAtAsyncInTransfer(offset, destination, cancellationToken);
            public ValueTask<int> WriteAtAsyncInTransfer(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default) => inner.WriteAtAsyncInTransfer(offset, source, cancellationToken);
            public void BeginRetire() => inner.BeginRetire();
            public void Dispose() => inner.Dispose();
        }

        private sealed class RetireAfterShortWriteTransport(BufferedRawFileTransport inner) : IRawFileTransport
        {
            private int _calls;
            public int Alignment => inner.Alignment;
            public long Length => inner.Length;
            public bool RequiresAlignedTransfers => inner.RequiresAlignedTransfers;
            public bool SupportsOverlappedAsyncReads => inner.SupportsOverlappedAsyncReads;
            public bool SupportsOverlappedAsyncWrites => inner.SupportsOverlappedAsyncWrites;
            public bool IsRetired => inner.IsRetired;
            public int ReadAt(long offset, Span<byte> destination) => inner.ReadAt(offset, destination);
            public int WriteAt(long offset, ReadOnlySpan<byte> source) => inner.WriteAt(offset, source);
            public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default) => inner.ReadAtAsync(offset, destination, cancellationToken);
            public ValueTask<int> WriteAtAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default) => inner.WriteAtAsync(offset, source, cancellationToken);
            public void SetLength(long length) => inner.SetLength(length);
            public void EnterTransfer() => inner.EnterTransfer();
            public void ExitTransfer() => inner.ExitTransfer();
            public int ReadAtInTransfer(long offset, Span<byte> destination) => inner.ReadAtInTransfer(offset, destination);
            public int WriteAtInTransfer(long offset, ReadOnlySpan<byte> source)
            {
                if (++_calls == 1)
                {
                    int count = inner.WriteAtInTransfer(offset, source[..4096]);
                    inner.BeginRetire();
                    return count;
                }
                return inner.WriteAtInTransfer(offset, source);
            }
            public ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default) => inner.ReadAtAsyncInTransfer(offset, destination, cancellationToken);
            public async ValueTask<int> WriteAtAsyncInTransfer(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default)
            {
                if (++_calls == 1)
                {
                    int count = await inner.WriteAtAsyncInTransfer(offset, source[..4096], cancellationToken).ConfigureAwait(false);
                    inner.BeginRetire();
                    return count;
                }
                return await inner.WriteAtAsyncInTransfer(offset, source, cancellationToken).ConfigureAwait(false);
            }
            public void BeginRetire() => inner.BeginRetire();
            public void Dispose() => inner.Dispose();
        }

        private sealed class CorruptCountWriteTransport(int returnCount) : IRawFileTransport
        {
            private int _activeTransfers;
            public int ActiveTransfers => Volatile.Read(ref _activeTransfers);
            public int Alignment => 4096;
            public long Length => 0;
            public bool RequiresAlignedTransfers => false;
            public bool SupportsOverlappedAsyncReads => true;
            public bool SupportsOverlappedAsyncWrites => true;
            public bool IsRetired => false;
            public int ReadAt(long offset, Span<byte> destination) => 0;
            public int WriteAt(long offset, ReadOnlySpan<byte> source) => returnCount;
            public ValueTask<int> ReadAtAsync(long offset, Memory<byte> destination, CancellationToken cancellationToken = default) => ValueTask.FromResult(0);
            public ValueTask<int> WriteAtAsync(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default) => ValueTask.FromResult(returnCount);
            public void SetLength(long length) { }
            public void EnterTransfer() => Interlocked.Increment(ref _activeTransfers);
            public void ExitTransfer() => Interlocked.Decrement(ref _activeTransfers);
            public int ReadAtInTransfer(long offset, Span<byte> destination) => 0;
            public int WriteAtInTransfer(long offset, ReadOnlySpan<byte> source) => returnCount;
            public ValueTask<int> ReadAtAsyncInTransfer(long offset, Memory<byte> destination, CancellationToken cancellationToken = default) => ValueTask.FromResult(0);
            public ValueTask<int> WriteAtAsyncInTransfer(long offset, ReadOnlyMemory<byte> source, CancellationToken cancellationToken = default) => ValueTask.FromResult(returnCount);
            public void BeginRetire() { }
            public void Dispose() { }
        }

        private sealed class RecordingWarningLogger : ILogger
        {
            private int _warningCount;
            public int WarningCount => Volatile.Read(ref _warningCount);
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (logLevel >= LogLevel.Warning)
                {
                    Interlocked.Increment(ref _warningCount);
                }
            }
        }
    }
}
