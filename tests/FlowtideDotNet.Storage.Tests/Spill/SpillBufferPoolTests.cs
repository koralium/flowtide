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
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed unsafe class SpillBufferPoolTests
    {
        [Fact]
        public void TryRent_ReusesSizeClasses_RespectsAlignment_AndAllocatesZeroManagedBytesWhenWarmed()
        {
            using var streamMem = new StreamMemoryManager("spill_pool_reuse");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            using (var pool = new SpillBufferPool(mem, budgetBytes: 2 * 1024 * 1024, alignment: 4096))
            {
                Assert.True(pool.TryRent(100, allowOutOfBudget: false, out var b1));
                Assert.True(b1.IsValid);
                Assert.Equal(4096, b1.Capacity);
                Assert.False(b1.IsOutOfBudget);

                fixed (byte* ptr = b1.Span)
                {
                    Assert.Equal((nuint)0, ((nuint)ptr) & 4095u);
                }

                Assert.Equal(streamMem.GetAllocatedMemory(), pool.InUseBytes);
                Assert.Equal(0, pool.RetainedIdleBytes);

                // Struct copy double-dispose is idempotent and cannot corrupt pool accounting.
                var copy = b1;
                b1.Dispose();
                copy.Dispose();
                Assert.Throws<ObjectDisposedException>(() => _ = b1.Memory);
                Assert.Equal(0, pool.InUseBytes);
                Assert.Equal(streamMem.GetAllocatedMemory(), pool.RetainedIdleBytes);

                // Warm one reuse cycle, then verify repeated rent/dispose allocates zero managed bytes and zero extra native memory.
                Assert.True(pool.TryRent(2000, allowOutOfBudget: false, out var warm));
                warm.Dispose();

                long nativeBefore = streamMem.GetAllocatedMemory();
                long managedBefore = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < 64; i++)
                {
                    bool ok = pool.TryRent(2000, allowOutOfBudget: false, out var b);
                    if (!ok) throw new InvalidOperationException("Unexpected decline");
                    b.Dispose();
                }
                long managedDelta = GC.GetAllocatedBytesForCurrentThread() - managedBefore;
                Assert.Equal(0, managedDelta);
                Assert.Equal(nativeBefore, streamMem.GetAllocatedMemory());
            }

            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TryRent_PressureTrimsIdleBuffersBeforeDeclining_AndSkipsFutileTrimWhenDoomed()
        {
            using var streamMem = new StreamMemoryManager("spill_pool_pressure");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            using (var pool = new SpillBufferPool(mem, budgetBytes: 256 * 1024, alignment: 4096))
            {
                var held = new List<SpillPooledBuffer>();
                for (int i = 0; i < 4; i++)
                {
                    Assert.True(pool.TryRent(64 * 1024, allowOutOfBudget: false, out var b));
                    held.Add(b);
                }
                Assert.False(pool.TryRent(4096, allowOutOfBudget: false, out var denied));
                Assert.False(denied.IsValid);

                // Return 1 buffer (64 KiB idle, 192 KiB in use). A 128 KiB declinable request CANNOT fit even after trimming ->
                // must decline WITHOUT trimming the 64 KiB idle buffer!
                held[3].Dispose();
                held.RemoveAt(3);
                Assert.Equal(64 * 1024, pool.RetainedIdleBytes);
                Assert.False(pool.TryRent(128 * 1024, allowOutOfBudget: false, out _));
                Assert.Equal(64 * 1024, pool.RetainedIdleBytes);

                foreach (var b in held) b.Dispose();
                Assert.Equal(0, pool.InUseBytes);
                Assert.Equal(256 * 1024, pool.RetainedIdleBytes);

                // Requesting a 256 KiB buffer trims idle 64 KiB buffers and succeeds.
                Assert.True(pool.TryRent(256 * 1024, allowOutOfBudget: false, out var big));
                Assert.True(big.IsValid);
                Assert.Equal(256 * 1024, pool.InUseBytes);
                Assert.Equal(0, pool.RetainedIdleBytes);
                big.Dispose();
            }

            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TryRent_AccountsActualAllocatorRoundedNativeBytesForOversizedBuffers()
        {
            using var streamMem = new StreamMemoryManager("spill_pool_actual_bytes");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            const int requestedBytes = 1024 * 1024 + 1;
            int predictedNativeBytes = SpillMetadataBudget.PredictAllocatedBytes(requestedBytes, alignment: 1);

            // When budget equals raw requested bytes < allocator-rounded bytes, declinable rent must decline rather than exceed budget.
            if (predictedNativeBytes > requestedBytes)
            {
                using var tightPool = new SpillBufferPool(mem, budgetBytes: requestedBytes, alignment: 1);
                Assert.False(tightPool.TryRent(requestedBytes, allowOutOfBudget: false, out _));
                Assert.Equal(0, streamMem.GetAllocatedMemory());
            }

            // When budget fits allocator-rounded size, pool.InUseBytes matches StreamMemoryManager exact bytes.
            using (var pool = new SpillBufferPool(mem, budgetBytes: predictedNativeBytes, alignment: 1))
            {
                Assert.True(pool.TryRent(requestedBytes, allowOutOfBudget: false, out var buffer));
                using (buffer)
                {
                    Assert.Equal(streamMem.GetAllocatedMemory(), pool.InUseBytes);
                    Assert.True(streamMem.GetAllocatedMemory() <= pool.BudgetBytes);
                }
            }
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void TryRent_AllowOutOfBudget_AllocatesAndTracksMetricsOnlyAfterSuccess()
        {
            using var streamMem = new StreamMemoryManager("spill_pool_oob");
            var failingAlloc = new FailingBufferAllocator(streamMem.CreateOperatorMemoryManager("spill"));
            using (var pool = new SpillBufferPool(failingAlloc, budgetBytes: 64 * 1024, alignment: 4096))
            {
                Assert.True(pool.TryRent(64 * 1024, allowOutOfBudget: false, out var b1));
                Assert.False(pool.TryRent(64 * 1024, allowOutOfBudget: false, out _));

                // Allocator throw on out-of-budget rent must NOT increment metrics or leak counters.
                failingAlloc.FailNextAllocate = true;
                Assert.Throws<InvalidOperationException>(() => pool.TryRent(128 * 1024, allowOutOfBudget: true, out _));
                Assert.Equal(0, pool.OutOfBudgetInUseBytes);
                Assert.Equal(0, pool.OutOfBudgetAllocationsCount);
                Assert.Equal(0, pool.OutOfBudgetPeakBytes);

                // Successful out-of-budget rent records exact metrics.
                Assert.True(pool.TryRent(128 * 1024, allowOutOfBudget: true, out var oob));
                Assert.True(oob.IsValid);
                Assert.True(oob.IsOutOfBudget);
                Assert.Equal(128 * 1024, pool.OutOfBudgetInUseBytes);
                Assert.Equal(1, pool.OutOfBudgetAllocationsCount);
                Assert.Equal(128 * 1024, pool.OutOfBudgetPeakBytes);

                oob.Dispose();
                Assert.Equal(0, pool.OutOfBudgetInUseBytes);
                Assert.Equal(128 * 1024, pool.OutOfBudgetPeakBytes);
                b1.Dispose();
            }

            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void BufferDispose_AfterPoolDisposal_IsIdempotentAndLeaksZeroNativeMemory()
        {
            using var streamMem = new StreamMemoryManager("spill_pool_late_return");
            var mem = streamMem.CreateOperatorMemoryManager("spill");
            var pool = new SpillBufferPool(mem, budgetBytes: 1024 * 1024, alignment: 4096);
            Assert.True(pool.TryRent(32 * 1024, allowOutOfBudget: false, out var leaked));
            Assert.True(leaked.IsValid);

            pool.Dispose();
            Assert.False(pool.TryRent(4096, allowOutOfBudget: true, out _));

            leaked.Dispose();
            leaked.Dispose();

            Assert.Equal(0, pool.InUseBytes);
            Assert.Equal(0, pool.RetainedIdleBytes);
            Assert.Equal(0, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public void DisposedBufferPool_IsCollectibleAndEmitsNoObservationsWhileCallerOwnedMeterRemainsAlive()
        {
            using var memory = new StreamMemoryManager("spill_pool_meter_lifetime");
            using var meter = new Meter("spill_pool_shared_test_meter");

            long observedAllocs = 0;
            long observedInUse = 0;
            int observations = 0;
            string? observedStreamTag = null;
            using var listener = new MeterListener();
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter, meter))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
            {
                observations++;
                foreach (var tag in tags)
                {
                    if (tag.Key == "stream")
                    {
                        observedStreamTag = tag.Value as string;
                    }
                }
                if (instrument.Name == "flowtide_spill_buffer_pool_out_of_budget_allocations")
                {
                    observedAllocs = measurement;
                }
                else if (instrument.Name == "flowtide_spill_buffer_pool_out_of_budget_in_use_bytes")
                {
                    observedInUse = measurement;
                }
            });
            listener.Start();

            // Verify live pool emits tagged out-of-budget metrics while active, then emits nothing and is GC-collectible after Dispose.
            var weakControl = CreateAndDisposePool(memory.CreateOperatorMemoryManager("spill"), meter: null, streamName: null, listener, out _, out _, out _);
            var weakPool = CreateAndDisposePool(
                memory.CreateOperatorMemoryManager("spill"),
                meter,
                streamName: "orders_stream",
                listener,
                out long activeAllocs,
                out long activeInUse,
                out string? activeStream);

            Assert.Equal(1, activeAllocs);
            Assert.Equal(8192, activeInUse);
            Assert.Equal("orders_stream", activeStream);

            // After Dispose, scraping the live shared meter must emit zero stale observations.
            observations = 0;
            observedAllocs = -1;
            observedInUse = -1;
            observedStreamTag = null;
            listener.RecordObservableInstruments();
            Assert.Equal(0, observations);

            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            bool poolAlive = weakPool.IsAlive;
            GC.KeepAlive(meter);
            Assert.False(weakControl.IsAlive, "The positive control without metrics must be collectible.");
            Assert.False(poolAlive, "Caller-owned Meter must not root a disposed SpillBufferPool.");
            Assert.Equal(0, memory.GetAllocatedMemory());
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static WeakReference CreateAndDisposePool(
            IMemoryAllocator allocator,
            Meter? meter,
            string? streamName,
            MeterListener listener,
            out long activeAllocs,
            out long activeInUse,
            out string? activeStream)
        {
            long allocs = 0;
            long inUse = 0;
            string? stream = null;
            using (var pool = new SpillBufferPool(allocator, budgetBytes: 4096, alignment: 4096, meter: meter, streamName: streamName))
            {
                if (meter != null)
                {
                    Assert.True(pool.TryRent(4096, allowOutOfBudget: false, out var inBudget));
                    Assert.True(pool.TryRent(8192, allowOutOfBudget: true, out var oob));
                    using var probe = new MeterListener();
                    probe.InstrumentPublished = (inst, l) =>
                    {
                        if (ReferenceEquals(inst.Meter, meter)) l.EnableMeasurementEvents(inst);
                    };
                    probe.SetMeasurementEventCallback<long>((inst, val, tags, _) =>
                    {
                        foreach (var t in tags)
                        {
                            if (t.Key == "stream") stream = t.Value as string;
                        }
                        if (inst.Name == "flowtide_spill_buffer_pool_out_of_budget_allocations") allocs = val;
                        else if (inst.Name == "flowtide_spill_buffer_pool_out_of_budget_in_use_bytes") inUse = val;
                    });
                    probe.Start();
                    probe.RecordObservableInstruments();
                    oob.Dispose();
                    inBudget.Dispose();
                }
                activeAllocs = allocs;
                activeInUse = inUse;
                activeStream = stream;
                return new WeakReference(pool);
            }
        }

        private sealed class FailingBufferAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            public bool FailNextAllocate { get; set; }

            public FailingBufferAllocator(IMemoryAllocator inner) => _inner = inner;

            public IMemoryOwner<byte> Allocate(int size, int alignment)
            {
                if (FailNextAllocate)
                {
                    FailNextAllocate = false;
                    throw new InvalidOperationException("Injected allocate failure.");
                }
                return _inner.Allocate(size, alignment);
            }

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);
        }
    }
}
