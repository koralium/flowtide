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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;

namespace FlowtideDotNet.Storage.Tests;

[Collection("NonParallel")]
public sealed class InternalNodeRebalanceFaultTests
{
    [Fact]
    public async Task InternalNodeRebalance_WhenLeftAppendThrows_DisposesPreparedRightContainers()
    {
        using var memory = new StreamMemoryManager("internal_rebalance_fault");
        AllocateProbe();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        Assert.NotEqual(-1, FinalizerProbe.ThreadId);
        var temporaryAllocator = new ThreadCountingAllocator(memory.CreateOperatorMemoryManager("temporary"), FinalizerProbe.ThreadId);
        await RunFault(memory, temporaryAllocator);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        Assert.Equal(0, temporaryAllocator.FinalizerFrees);
        Assert.Equal(0L, memory.GetAllocatedMemory());
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static async Task RunFault(StreamMemoryManager memory, ThreadCountingAllocator temporaryAllocator)
    {
        using var provider = new MemoryFileProvider();
        using var meter = new Meter("internal_rebalance_fault");
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider });
        using var manager = new StateManagerSync<object>(
            new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64 },
            NullLoggerFactory.Instance, meter, "internal_rebalance_fault", memory);
        await manager.InitializeAsync();
        var client = manager.GetOrCreateClient("node");
        var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
        {
            BucketSize = 256,
            UseByteBasedPageSizes = false,
            Comparer = new PrimitiveListComparer<long>(),
            KeySerializer = new PrimitiveListKeyContainerSerializer<long>(temporaryAllocator),
            ValueSerializer = new PrimitiveListValueContainerSerializer<long>(temporaryAllocator),
            MemoryAllocator = temporaryAllocator
        });
        var internalTree = Assert.IsType<BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(tree);
        var leftAllocator = new ThrowOnGrowthAllocator(memory.CreateOperatorMemoryManager("left"));
        using var left = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(101, new PrimitiveListKeyContainer<long>(leftAllocator), leftAllocator);
        using var right = new InternalNode<long, long, PrimitiveListKeyContainer<long>>(102, new PrimitiveListKeyContainer<long>(temporaryAllocator), temporaryAllocator);
        for (int i = 0; i < 64; i++)
        {
            left.keys.Add(i);
            left.children.Add(i);
        }
        left.children.Add(64);
        for (int i = 0; i < 192; i++)
        {
            right.keys.Add(1000 + i);
            right.children.Add(1000 + i);
        }
        right.children.Add(1192);

        leftAllocator.ThrowOnGrowth = true;
        Assert.Throws<InvalidOperationException>(() => internalTree.DistributeBetweenNodesInternal(left, right, 500));
        Assert.Equal(64, left.keys.Count);
        Assert.Equal(192, right.keys.Count);
    }

    private sealed class ThrowOnGrowthAllocator(IMemoryAllocator inner) : IMemoryAllocator
    {
        public bool ThrowOnGrowth { get; set; }
        public IMemoryOwner<byte> Allocate(int size, int alignment) => inner.Allocate(size, alignment);
        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => inner.Realloc(memory, size, alignment);
        public void Realloc(ref FlowtideMemory memory, int size)
        {
            if (ThrowOnGrowth)
            {
                throw new InvalidOperationException("injected left append growth failure");
            }
            inner.Realloc(ref memory, size);
        }
        public void RegisterAllocationToMetrics(int size) => inner.RegisterAllocationToMetrics(size);
        public void RegisterFreeToMetrics(int size) => inner.RegisterFreeToMetrics(size);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void AllocateProbe() => _ = new FinalizerProbe();

    private sealed class FinalizerProbe
    {
        public static volatile int ThreadId = -1;
        ~FinalizerProbe() => ThreadId = Environment.CurrentManagedThreadId;
    }

    private sealed class ThreadCountingAllocator(IMemoryAllocator inner, int finalizerThreadId) : IMemoryAllocator
    {
        private int _finalizerFrees;
        public int FinalizerFrees => Volatile.Read(ref _finalizerFrees);
        public IMemoryOwner<byte> Allocate(int size, int alignment) => inner.Allocate(size, alignment);
        public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => inner.Realloc(memory, size, alignment);
        public void RegisterAllocationToMetrics(int size) => inner.RegisterAllocationToMetrics(size);
        public void RegisterFreeToMetrics(int size)
        {
            if (Environment.CurrentManagedThreadId == finalizerThreadId)
            {
                Interlocked.Increment(ref _finalizerFrees);
            }
            inner.RegisterFreeToMetrics(size);
        }
    }
}
