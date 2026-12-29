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

namespace FlowtideDotNet.Core.Tests.Operators
{
    public sealed class BEpsilonIngestCompactionTests
    {
        [Fact]
        public async Task SparseViewCompactionFailureReleasesFoldedScratch()
        {
            var sourceAllocator = GlobalMemoryManager.Instance;
            var allocator = new FailLargeGrowthAllocator(sourceAllocator);
            var stage = new BEpsilonTreeStage(
                client: null!,
                allocator,
                new List<int> { 0 },
                columnCount: 2,
                namePrefix: "compaction_failure",
                keepZeroWeightTombstones: false,
                alignChunksToKeyOrder: false,
                rootFlushBytes: 64L * 1024 * 1024,
                l1FlushBytes: 1024 * 1024,
                globalMaxBufferedBytes: 128L * 1024 * 1024,
                bufferPageTargetBytes: 16 * 1024,
                scheduler: TaskScheduler.Default);

            // A 1-row view over 3 wide rows, so ingest compacts it and the string gather grows past the failure size
            var key = Column.Create(sourceAllocator);
            var payload = Column.Create(sourceAllocator);
            for (int i = 0; i < 3; i++)
            {
                key.Add(new Int64Value(i));
                payload.Add(new StringValue(new string('x', 10_000)));
            }
            var offsets = new PrimitiveList<int>(sourceAllocator, 1);
            offsets.Add(0);
            var weights = new PrimitiveList<int>(sourceAllocator, 1);
            weights.Add(1);
            var iterations = new PrimitiveList<uint>(sourceAllocator, 1);
            iterations.Add(0);
            var batch = new EventBatchWeighted(weights, iterations,
                new EventBatchData(new IColumn[] { new ColumnWithOffset(key, offsets), new ColumnWithOffset(payload, offsets) }));
            batch.Rent(1);
            try
            {
                long copiedBytes = StagedTree.GetCopiedBatchByteSizeForCoordinator(batch.EventBatchData, batch.Count)
                    + batch.Count * (long)sizeof(int);
                Assert.Throws<IOException>(() => stage.AddBatch(batch, copiedBytes));
                Assert.True(allocator.FailureInjected);
            }
            finally
            {
                batch.Return();
                await stage.DisposeAsync();
            }

            // The folded index and weight lists must be released without a finalizer
            Assert.Equal(0L, allocator.OutstandingBytes);
        }

        private sealed class FailLargeGrowthAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private long _outstandingBytes;

            public FailLargeGrowthAllocator(IMemoryAllocator inner) => _inner = inner;
            public bool FailureInjected { get; private set; }
            public long OutstandingBytes => Volatile.Read(ref _outstandingBytes);
            public IMemoryOwner<byte> Allocate(int size, int alignment) => _inner.Allocate(size, alignment);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => _inner.Realloc(memory, size, alignment);
            public void RegisterAllocationToMetrics(int size) => _inner.RegisterAllocationToMetrics(size);
            public void RegisterFreeToMetrics(int size) => _inner.RegisterFreeToMetrics(size);

            public FlowtideMemory AllocateMemory(int size)
            {
                if (size >= 8192)
                {
                    FailureInjected = true;
                    throw new IOException("Injected compaction allocation failure.");
                }
                var memory = _inner.AllocateMemory(size);
                Interlocked.Add(ref _outstandingBytes, memory.Length);
                return memory;
            }

            public void Realloc(ref FlowtideMemory memory, int size)
            {
                if (size >= 8192)
                {
                    FailureInjected = true;
                    throw new IOException("Injected compaction allocation failure.");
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
