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

using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Storage.DataStructures;
using FlowtideDotNet.Storage.Memory;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonLifecycleAndOwnershipTests
    {
        [Fact]
        public void GatherAllocationFailureReleasesTheInProgressColumn()
        {
            var sourceAllocator = GlobalMemoryManager.Instance;
            var key = Column.Create(sourceAllocator);
            var payload = Column.Create(sourceAllocator);
            key.Add(new Int64Value(1));
            payload.Add(new StringValue(new string('x', 10_000)));
            var weights = new PrimitiveList<int>(sourceAllocator, 1);
            weights.Add(1);
            var iterations = new PrimitiveList<uint>(sourceAllocator, 1);
            iterations.Add(0);
            var batch = new EventBatchWeighted(weights, iterations, new EventBatchData(new IColumn[] { key, payload }));
            batch.Rent(1);
            var indices = new PrimitiveList<int>(sourceAllocator, 1);
            indices.Add(0);
            var foldedWeights = new PrimitiveList<int>(sourceAllocator, 1);
            foldedWeights.Add(1);
            using var incoming = new BEpsilonIncomingBatch(batch, batch.EventBatchData, indices, foldedWeights, 1, 10_016);
            var allocator = new FailLargeGrowthAllocator(sourceAllocator, "Injected gather allocation failure.");

            using (var merger = new BEpsilonPageMerger(
                null, new List<BEpsilonMemSlice> { new(incoming, 0, 1) }, 2, 0, new[] { 1 }, false, allocator))
            {
                Assert.Throws<IOException>(() => merger.ReadNextChunk(1, false, null));
                Assert.True(allocator.FailureInjected);
            }

            // The string's offset buffer must be released without requiring a finalizer.
            Assert.Equal(0L, allocator.OutstandingBytes);
        }

        [Fact]
        public async Task BEpsilonTreeStage_SparseOffsetViews_SignalFlushForRetainedNativeMemory()
        {
            using var meter = new Meter($"bepsilon_ownership_{Guid.NewGuid():N}");
            var streamMemory = new StreamMemoryManager($"bepsilon_ownership_{Guid.NewGuid():N}");
            var allocator = new OperatorMemoryManager("ownership", "op1", meter, streamMemory);
            const long rootFlushBytes = 64 * 1024;
            var stage = new BEpsilonTreeStage(
                client: null!,
                allocator,
                new List<int> { 0 },
                columnCount: 1,
                namePrefix: "sparse_offsets",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes,
                l1FlushBytes: rootFlushBytes,
                globalMaxBufferedBytes: rootFlushBytes * 2,
                bufferPageTargetBytes: 16 * 1024,
                scheduler: TaskScheduler.Default);

            try
            {
                // Each selected row retains its own 256 KB backing column.
                for (int batchIndex = 0; batchIndex < 16; batchIndex++)
                {
                    var inner = Column.Create(allocator);
                    for (int row = 0; row < 32 * 1024; row++)
                    {
                        inner.Add(new Int64Value(1L << 40));
                    }
                    var offsets = new PrimitiveList<int>(allocator);
                    offsets.Add(0);
                    var weights = new PrimitiveList<int>(allocator);
                    weights.Add(batchIndex % 2 == 0 ? 1 : -1);
                    var iterations = new PrimitiveList<uint>(allocator);
                    iterations.Add(0);
                    var batch = new EventBatchWeighted(
                        weights,
                        iterations,
                        new EventBatchData(new IColumn[] { new ColumnWithOffset(inner, offsets) }));
                    batch.Rent(1);
                    try
                    {
                        long copiedBytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count)
                            + batch.Count * (long)sizeof(int);
                        stage.AddBatch(batch, copiedBytes);
                    }
                    finally
                    {
                        batch.Return();
                    }
                }

                long retainedBytes = streamMemory.GetAllocatedMemory();
                Assert.True(
                    retainedBytes <= rootFlushBytes || stage.ShouldFlushRoot,
                    $"Staging retains {retainedBytes} native bytes against a {rootFlushBytes}-byte root limit, "
                    + $"but reports only {stage.LiveRawBytes} live bytes and does not request a flush.");
            }
            finally
            {
                await stage.DisposeAsync();
                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task SmallSparseBackingViewsStayWithinTheRootMemoryBudget()
        {
            using var meter = new Meter($"bepsilon_small_views_{Guid.NewGuid():N}");
            var streamMemory = new StreamMemoryManager($"bepsilon_small_views_{Guid.NewGuid():N}");
            var allocator = new OperatorMemoryManager("ownership", "op1", meter, streamMemory);
            const long rootFlushBytes = 64 * 1024;
            var stage = new BEpsilonTreeStage(null!, allocator, new List<int> { 0 }, 1,
                "small_sparse_views", false, false, rootFlushBytes, rootFlushBytes,
                2 * rootFlushBytes, 16 * 1024, TaskScheduler.Default);
            try
            {
                for (int batchIndex = 0; batchIndex < 1000; batchIndex++)
                {
                    var inner = Column.Create(allocator);
                    for (int i = 0; i < 256; i++) inner.Add(new Int64Value(1L << 40));
                    var offsets = new PrimitiveList<int>(allocator);
                    offsets.Add(0);
                    var weights = new PrimitiveList<int>(allocator);
                    weights.Add(1);
                    var iterations = new PrimitiveList<uint>(allocator);
                    iterations.Add(0);
                    var batch = new EventBatchWeighted(weights, iterations,
                        new EventBatchData(new IColumn[] { new ColumnWithOffset(inner, offsets) }));
                    batch.Rent(1);
                    try
                    {
                        var selectedBytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count)
                            + batch.Count * (long)sizeof(int);
                        stage.AddBatch(batch, selectedBytes);
                    }
                    finally { batch.Return(); }
                }

                Assert.True(streamMemory.GetAllocatedMemory() <= 4 * rootFlushBytes || stage.ShouldFlushRoot,
                    $"Retained {streamMemory.GetAllocatedMemory()} native bytes but only reported {stage.LiveRawBytes} bytes against {rootFlushBytes} root budget.");
            }
            finally
            {
                await stage.DisposeAsync();
                Assert.Equal(0L, streamMemory.GetAllocatedMemory());
            }
        }

        [Fact]
        public async Task FailedSparseCompactionReturnsFoldedIndexAndWeightBuffers()
        {
            var sourceAllocator = GlobalMemoryManager.Instance;
            var payload = Column.Create(sourceAllocator);
            for (int i = 0; i < 32; i++)
            {
                payload.Add(new StringValue(new string('x', 10_000)));
            }
            var offsets = new PrimitiveList<int>(sourceAllocator);
            offsets.Add(0);
            var weights = new PrimitiveList<int>(sourceAllocator);
            weights.Add(1);
            var iterations = new PrimitiveList<uint>(sourceAllocator);
            iterations.Add(0);
            var batch = new EventBatchWeighted(weights, iterations,
                new EventBatchData(new IColumn[] { new ColumnWithOffset(payload, offsets) }));
            batch.Rent(1);
            var allocator = new FailLargeGrowthAllocator(sourceAllocator, "Injected sparse compaction allocation failure.");
            var stage = new BEpsilonTreeStage(null!, allocator, new List<int> { 0 }, 1,
                "sparse_failure", false, false, 64 * 1024, 64 * 1024, 1024 * 1024,
                16 * 1024, TaskScheduler.Default);

            try
            {
                Assert.Throws<IOException>(() => stage.AddBatch(batch, 10_016));
                Assert.True(allocator.FailureInjected);
            }
            finally
            {
                batch.Return();
                await stage.DisposeAsync();
            }

            Assert.Equal(0L, allocator.OutstandingBytes);
        }

        [Fact]
        public async Task RejectedProducerSchedulingCompletesTheOutputChannel()
        {
            var scheduler = new RejectScheduler();
            var coordinator = new StagedTreeCoordinator(
                new[] { new StagedTreeInputSpec(new List<int> { 0 }, 1, "rejected_scheduler") },
                new StagedTreeDefaults(), scheduler, PassThrough, (_, _, _) => Task.CompletedTask);
            var stage = new BEpsilonTreeStage(null!, GlobalMemoryManager.Instance, new List<int> { 0 },
                1, "rejected_scheduler", false, false, 1, 1, 1024, 1024, scheduler);
            var output = Channel.CreateUnbounded<StreamEventBatch>();
            using var l1Lock = new SemaphoreSlim(1, 1);
            var drain = typeof(StagedTreeCoordinator).GetMethod("DrainBEpsilonAsync", BindingFlags.NonPublic | BindingFlags.Instance)!;
            var task = (Task)drain.Invoke(coordinator,
                new object[] { 0, stage, output.Writer, l1Lock, CancellationToken.None, CancellationToken.None })!;

            await Assert.ThrowsAsync<TaskSchedulerException>(() => task);
            // FinishStagedDrain and AbandonStagedDrainsAsync wait for channel completion before observing this fault.
            Assert.True(output.Reader.Completion.IsCompleted, "A faulted drainer must close its output channel.");
        }

        private static async IAsyncEnumerable<StreamEventBatch> PassThrough(
            int targetId, StreamEventBatch batch, long time)
        {
            await Task.CompletedTask;
            yield return batch;
        }

        private sealed class RejectScheduler : TaskScheduler
        {
            protected override IEnumerable<Task>? GetScheduledTasks() => Array.Empty<Task>();
            protected override void QueueTask(Task task) => throw new InvalidOperationException("Injected scheduler rejection");
            protected override bool TryExecuteTaskInline(Task task, bool taskWasPreviouslyQueued) => false;
        }

        private sealed class FailLargeGrowthAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private readonly string _message;
            private long _outstandingBytes;

            public FailLargeGrowthAllocator(IMemoryAllocator inner, string message)
            {
                _inner = inner;
                _message = message;
            }

            public bool FailureInjected { get; private set; }
            public long OutstandingBytes => Volatile.Read(ref _outstandingBytes);
            public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);

            public FlowtideMemory AllocateMemory(int size)
            {
                var memory = _inner.AllocateMemory(size);
                Interlocked.Add(ref _outstandingBytes, memory.Length);
                return memory;
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                if (size >= 8192)
                {
                    FailureInjected = true;
                    throw new IOException(_message);
                }
                int previousLength = memory.Length;
                _inner.Realloc(ref memory, size);
                Interlocked.Add(ref _outstandingBytes, memory.Length - previousLength);
            }

            public void Free(ref FlowtideMemory memory)
            {
                int previousLength = memory.Length;
                _inner.Free(ref memory);
                Interlocked.Add(ref _outstandingBytes, -previousLength);
            }
        }
    }
}
