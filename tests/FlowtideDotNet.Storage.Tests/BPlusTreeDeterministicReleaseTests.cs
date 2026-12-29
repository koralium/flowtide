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
using FlowtideDotNet.Storage.DataStructures;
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

namespace FlowtideDotNet.Storage.Tests
{
    [Collection("NonParallel")]
    public sealed class BPlusTreeDeterministicReleaseTests
    {
        [Fact]
        public async Task CountBasedInternalNodeRebalance_FreesChildrenDeterministicallyWithoutFinalizers()
        {
            int finalizerThreadId = FinalizerThreadId();
            using var memory = new StreamMemoryManager("bpt_rebalance_no_finalizer");
            using var provider = new MemoryFileProvider();
            using var meter = new Meter("bpt_rebalance_no_finalizer");
            var allocator = new FinalizerFreeCountingAllocator(memory.CreateOperatorMemoryManager("tree"), finalizerThreadId);

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 256 },
                NullLoggerFactory.Instance,
                meter,
                "bpt_rebalance_no_finalizer",
                memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");

                var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 8,
                    UseByteBasedPageSizes = false,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(allocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(allocator),
                    MemoryAllocator = allocator
                });

                for (long i = 0; i < 400; i++)
                {
                    await tree.Upsert(i, i * 10);
                }
                for (long i = 0; i < 350; i++)
                {
                    await tree.Delete(i);
                }
                for (long i = 400; i < 600; i++)
                {
                    await tree.Upsert(i, i * 10);
                }
                for (long i = 599; i >= 450; i--)
                {
                    await tree.Delete(i);
                }
                await tree.Commit();
                await manager.CheckpointAsync();
            }

            GC.Collect();
            GC.WaitForPendingFinalizers();
            Assert.Equal(0, allocator.FinalizerFrees);
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(1, 5)]
        [InlineData(5, 1)]
        public async Task DistributeBetweenNodesInternal_BothBranches_FreeChildrenDeterministicallyWithoutFinalizers(int leftKeyCount, int rightKeyCount)
        {
            int finalizerThreadId = FinalizerThreadId();
            using var memory = new StreamMemoryManager("bpt_internal_dist_both");
            using var provider = new MemoryFileProvider();
            using var meter = new Meter("bpt_internal_dist_both");
            var allocator = new FinalizerFreeCountingAllocator(memory.CreateOperatorMemoryManager("tree"), finalizerThreadId);

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64 },
                NullLoggerFactory.Instance,
                meter,
                "bpt_internal_dist_both",
                memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 8,
                    UseByteBasedPageSizes = false,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(allocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(allocator),
                    MemoryAllocator = allocator
                });
                var internalTree = Assert.IsType<BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(tree);

                var leftKeys = new FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>(allocator);
                var rightKeys = new FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>(allocator);
                var left = new InternalNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>(101, leftKeys, allocator);
                var right = new InternalNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>(102, rightKeys, allocator);

                for (int i = 0; i < leftKeyCount; i++)
                {
                    left.keys.Add(i * 10L);
                    left.children.Add(1000 + i);
                }
                left.children.Add(1000 + leftKeyCount);

                long parentKey = 500L;
                for (int i = 0; i < rightKeyCount; i++)
                {
                    right.keys.Add(600L + i * 10L);
                    right.children.Add(2000 + i);
                }
                right.children.Add(2000 + rightKeyCount);

                var (_, splitKeyDisposable) = internalTree.DistributeBetweenNodesInternal(left, right, parentKey);
                splitKeyDisposable.Dispose();
                left.Dispose();
                right.Dispose();
            }

            GC.Collect();
            GC.WaitForPendingFinalizers();
            Assert.Equal(0, allocator.FinalizerFrees);
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(1, 5)]
        [InlineData(5, 1)]
        public async Task DistributeBetweenNodesInternal_WhenChildCopyAllocationThrows_ReleasesWriteLocksAndFreesTemporaries(int leftKeyCount, int rightKeyCount)
        {
            int finalizerThreadId = FinalizerThreadId();
            using var memory = new StreamMemoryManager("bpt_internal_dist_fault");
            using var provider = new MemoryFileProvider();
            using var meter = new Meter("bpt_internal_dist_fault");
            var keyAllocator = new FinalizerFreeCountingAllocator(memory.CreateOperatorMemoryManager("keys"), finalizerThreadId);
            var childAllocator = new ArmedFaultAllocator(memory.CreateOperatorMemoryManager("children"));

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64 },
                NullLoggerFactory.Instance,
                meter,
                "bpt_internal_dist_fault",
                memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 8,
                    UseByteBasedPageSizes = false,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(keyAllocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(keyAllocator),
                    MemoryAllocator = childAllocator
                });
                var internalTree = Assert.IsType<BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(tree);

                var left = new InternalNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>(101, new FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>(keyAllocator), keyAllocator);
                var right = new InternalNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>(102, new FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>(keyAllocator), keyAllocator);
                for (int i = 0; i < leftKeyCount; i++)
                {
                    left.keys.Add(i * 10L);
                    left.children.Add(1000 + i);
                }
                left.children.Add(1000 + leftKeyCount);
                for (int i = 0; i < rightKeyCount; i++)
                {
                    right.keys.Add(600L + i * 10L);
                    right.children.Add(2000 + i);
                }
                right.children.Add(2000 + rightKeyCount);

                // Only the new right children list allocates from the tree allocator
                childAllocator.Armed = true;
                try
                {
                    Assert.Throws<InvalidOperationException>(() => { internalTree.DistributeBetweenNodesInternal(left, right, 500L); });
                }
                finally
                {
                    childAllocator.Armed = false;
                }

                Assert.Equal(rightKeyCount, right.keys.Count);
                Assert.Equal(rightKeyCount + 1, right.children.Count);
                if (leftKeyCount < (leftKeyCount + rightKeyCount) / 2)
                {
                    Assert.Equal(leftKeyCount, left.keys.Count);
                    Assert.Equal(leftKeyCount + 1, left.children.Count);
                }
                Assert.True(await IsMonitorFreeOnAnotherThread(left));
                Assert.True(await IsMonitorFreeOnAnotherThread(right));
                left.Dispose();
                right.Dispose();
            }

            GC.Collect();
            GC.WaitForPendingFinalizers();
            Assert.Equal(0, keyAllocator.FinalizerFrees);
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        private static Task<bool> IsMonitorFreeOnAnotherThread(object lockTarget)
        {
            int ownerThreadId = Environment.CurrentManagedThreadId;
            bool entered = false;
            int probeThreadId = -1;
            var thread = new Thread(() =>
            {
                probeThreadId = Environment.CurrentManagedThreadId;
                if (Monitor.TryEnter(lockTarget, 0))
                {
                    entered = true;
                    Monitor.Exit(lockTarget);
                }
            })
            {
                IsBackground = true
            };
            thread.Start();
            thread.Join();
            Assert.NotEqual(ownerThreadId, probeThreadId);
            return Task.FromResult(entered);
        }

        private static int FinalizerThreadId()
        {
            AllocateProbe();
            GC.Collect();
            GC.WaitForPendingFinalizers();
            Assert.NotEqual(-1, FinalizerThreadProbe.ThreadId);
            return FinalizerThreadProbe.ThreadId;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void AllocateProbe()
        {
            _ = new FinalizerThreadProbe();
        }

        private sealed class FinalizerThreadProbe
        {
            public static volatile int ThreadId = -1;

            ~FinalizerThreadProbe()
            {
                ThreadId = Environment.CurrentManagedThreadId;
            }
        }

        private sealed class FinalizerFreeCountingAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private readonly int _finalizerThreadId;
            private int _finalizerFrees;

            public FinalizerFreeCountingAllocator(IMemoryAllocator inner, int finalizerThreadId)
            {
                _inner = inner;
                _finalizerThreadId = finalizerThreadId;
            }

            public int FinalizerFrees => Volatile.Read(ref _finalizerFrees);

            public bool SupportsSlab => _inner.SupportsSlab;

            public IMemoryOwner<byte> Allocate(int size, int alignment)
                => _inner.Allocate(size, alignment);

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
                => _inner.Realloc(memory, size, alignment);

            public void RegisterAllocationToMetrics(int size)
                => _inner.RegisterAllocationToMetrics(size);

            public void RegisterFreeToMetrics(int size)
            {
                if (Environment.CurrentManagedThreadId == _finalizerThreadId)
                {
                    Interlocked.Increment(ref _finalizerFrees);
                }
                _inner.RegisterFreeToMetrics(size);
            }
        }

        private sealed class ArmedFaultAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;

            public ArmedFaultAllocator(IMemoryAllocator inner)
            {
                _inner = inner;
            }

            public bool Armed { get; set; }

            public bool SupportsSlab => false;

            public IMemoryOwner<byte> Allocate(int size, int alignment)
            {
                ThrowIfArmed();
                return _inner.Allocate(size, alignment);
            }

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
            {
                ThrowIfArmed();
                return _inner.Realloc(memory, size, alignment);
            }

            public FlowtideMemory AllocateMemory(int size)
            {
                ThrowIfArmed();
                return _inner.AllocateMemory(size);
            }

            public void RegisterAllocationToMetrics(int size)
                => _inner.RegisterAllocationToMetrics(size);

            public void RegisterFreeToMetrics(int size)
                => _inner.RegisterFreeToMetrics(size);

            private void ThrowIfArmed()
            {
                if (Armed)
                {
                    throw new InvalidOperationException("injected child copy allocation fault");
                }
            }
        }
    }
}
