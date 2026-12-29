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
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public sealed class BPlusTreeScopedReadAndSafetyTests
    {
        [Fact]
        public async Task ReadValueAndReadKey_ReturnLeafRentOnSyncAndGatedAsyncHitMissAndCallbackThrow()
        {
            using var memory = new StreamMemoryManager("bpt_scoped_read_rent");
            using var provider = new GatedMemoryFileProvider();
            using var meter = new Meter("bpt_scoped_read_rent");

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64, MinCachePageCount = 8 },
                NullLoggerFactory.Instance,
                meter,
                "bpt_scoped_read_rent",
                memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var allocator = memory.CreateOperatorMemoryManager("tree");

                var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, string, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, ListValueContainer<string>>
                {
                    BucketSize = 8,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(allocator),
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    MemoryAllocator = allocator
                });

                for (long i = 0; i < 64; i++)
                {
                    await tree.Upsert(i, $"val-{i}");
                }
                await tree.Commit();
                await manager.CheckpointAsync();

                var internalTree = Assert.IsType<BPlusTree<long, string, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, ListValueContainer<string>>>(tree);

                async Task<int> LeftmostRentCount()
                {
                    var leaf = (await internalTree.m_stateClient.GetValue(internalTree.m_stateClient.Metadata!.Left))!;
                    int count = ((BaseNode<long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>)leaf).RentCount;
                    leaf.Return();
                    return count;
                }

                ValueTask<TResult> StartHeld<TResult>(Func<ValueTask<TResult>> read)
                {
                    provider.Close();
                    try
                    {
                        var pending = read();
                        Assert.False(pending.IsCompleted);
                        return pending;
                    }
                    finally
                    {
                        provider.Open();
                    }
                }

                // Baseline rent on a freshly loaded leaf (cache rent + probe rent).
                await manager.InitializeAsync();
                int coldBaseline = await LeftmostRentCount();

                // Sync cache-hit hit, stateful hit, miss, and callback throw on the same leaf object.
                Assert.Equal("val-0", await tree.ReadValue(0L, static (found, v) => found ? v : null));
                Assert.Equal("val-0", (await tree.ReadValue(0L, "prefix:", static (p, found, v) => found ? p + v : null))![7..]);
                Assert.False(await tree.ReadValue(-1L, static (found, _) => found));
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await tree.ReadValue(0L, static string? (_, _) => throw new InvalidOperationException("reader fault")));
                Assert.Equal(coldBaseline, await LeftmostRentCount());

                Assert.Equal(0L, await tree.ReadKey(0L, static (found, k) => found ? k : -1L));
                Assert.Equal(0L, await tree.ReadKey(0L, -1L, static (fallback, found, k) => found ? k : fallback));
                Assert.False(await tree.ReadKey(-1L, static (found, _) => found));
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await tree.ReadKey(0L, static long (_, _) => throw new InvalidOperationException("reader fault")));
                Assert.Equal(coldBaseline, await LeftmostRentCount());

                // Gated async ReadValue slow path: hit, miss, callback throw.
                await manager.InitializeAsync();
                var asyncValueHit = StartHeld(() => tree.ReadValue(0L, static (found, v) => found ? v : null));
                Assert.Equal("val-0", await asyncValueHit);
                Assert.Equal(coldBaseline, await LeftmostRentCount());

                await manager.InitializeAsync();
                var asyncValueMiss = StartHeld(() => tree.ReadValue(-1L, static (found, _) => found));
                Assert.False(await asyncValueMiss);
                Assert.Equal(coldBaseline, await LeftmostRentCount());

                await manager.InitializeAsync();
                var asyncValueFault = StartHeld(() => tree.ReadValue(0L, static string? (_, _) => throw new InvalidOperationException("cold reader fault")));
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await asyncValueFault);
                Assert.Equal(coldBaseline, await LeftmostRentCount());

                // Gated async ReadKey slow path: hit, miss, callback throw.
                await manager.InitializeAsync();
                var asyncKeyHit = StartHeld(() => tree.ReadKey(0L, static (found, k) => found ? k : -1L));
                Assert.Equal(0L, await asyncKeyHit);
                Assert.Equal(coldBaseline, await LeftmostRentCount());

                await manager.InitializeAsync();
                var asyncKeyMiss = StartHeld(() => tree.ReadKey(-1L, static (found, _) => found));
                Assert.False(await asyncKeyMiss);
                Assert.Equal(coldBaseline, await LeftmostRentCount());

                await manager.InitializeAsync();
                var asyncKeyFault = StartHeld(() => tree.ReadKey(0L, static long (_, _) => throw new InvalidOperationException("cold reader fault")));
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await asyncKeyFault);
                Assert.Equal(coldBaseline, await LeftmostRentCount());
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void PrimitiveListSerializers_RejectCorruptHeadersAndTruncatedPayloadsWithoutAllocating()
        {
            using var memory = new StreamMemoryManager("primitive_list_serializer_validation");
            var allocator = new CountingMemoryAllocator(memory.CreateOperatorMemoryManager("ser"));
            var valueSerializer = new PrimitiveListValueContainerSerializer<int>(allocator);
            var keySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<int>(allocator);
            var dsKeySerializer = new FlowtideDotNet.Storage.DataStructures.PrimitiveListKeyContainerSerializer<int>(allocator);

            // Count/length mismatch (100 ints declared with only 4-byte length).
            var mismatch = new byte[12];
            BinaryPrimitives.WriteInt32LittleEndian(mismatch.AsSpan(0, 4), 100);
            BinaryPrimitives.WriteInt32LittleEndian(mismatch.AsSpan(4, 4), 4);
            BinaryPrimitives.WriteInt32LittleEndian(mismatch.AsSpan(8, 4), 123);

            allocator.Reset();
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(mismatch));
                using var _ = valueSerializer.Deserialize(ref reader);
            });
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(mismatch));
                using var _ = keySerializer.Deserialize(ref reader);
            });
            Assert.Equal(0, allocator.Allocations);
            Assert.Equal(0L, memory.GetAllocatedMemory());

            // Valid header claiming more bytes than remain must fail before calling AllocateMemory.
            var truncated = new byte[12];
            BinaryPrimitives.WriteInt32LittleEndian(truncated.AsSpan(0, 4), 1_000_000);
            BinaryPrimitives.WriteInt32LittleEndian(truncated.AsSpan(4, 4), 4_000_000);
            BinaryPrimitives.WriteInt32LittleEndian(truncated.AsSpan(8, 4), 42);
            var dsTruncated = new byte[8];
            BinaryPrimitives.WriteInt32LittleEndian(dsTruncated.AsSpan(0, 4), 4_000_000);
            BinaryPrimitives.WriteInt32LittleEndian(dsTruncated.AsSpan(4, 4), 42);

            allocator.Reset();
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(truncated));
                using var _ = valueSerializer.Deserialize(ref reader);
            });
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(truncated));
                using var _ = keySerializer.Deserialize(ref reader);
            });
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(dsTruncated));
                using var _ = dsKeySerializer.Deserialize(ref reader);
            });
            Assert.Equal(0, allocator.Allocations);
            Assert.Equal(0L, memory.GetAllocatedMemory());

            // Negative count/length (including element-aligned -4 for internal serializer) and misaligned byte length rejected.
            var negative = new byte[8];
            BinaryPrimitives.WriteInt32LittleEndian(negative.AsSpan(0, 4), -1);
            BinaryPrimitives.WriteInt32LittleEndian(negative.AsSpan(4, 4), -4);
            var dsNegativeAligned = new byte[4];
            BinaryPrimitives.WriteInt32LittleEndian(dsNegativeAligned.AsSpan(0, 4), -4);
            var misaligned = new byte[8];
            BinaryPrimitives.WriteInt32LittleEndian(misaligned.AsSpan(0, 4), 3);

            allocator.Reset();
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(negative));
                using var _ = valueSerializer.Deserialize(ref reader);
            });
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(negative));
                using var _ = keySerializer.Deserialize(ref reader);
            });
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(dsNegativeAligned));
                using var _ = dsKeySerializer.Deserialize(ref reader);
            });
            Assert.Throws<InvalidOperationException>(() =>
            {
                var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(misaligned));
                using var _ = dsKeySerializer.Deserialize(ref reader);
            });
            Assert.Equal(0, allocator.Allocations);
            Assert.Equal(0L, memory.GetAllocatedMemory());

            // Empty header produces an empty container with zero allocator calls.
            var empty = new byte[8];
            allocator.Reset();
            var emptyValReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(empty));
            using (var emptyVal = valueSerializer.Deserialize(ref emptyValReader))
            {
                Assert.Equal(0, emptyVal.Count);
            }
            var emptyKeyReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(empty));
            using (var emptyKey = keySerializer.Deserialize(ref emptyKeyReader))
            {
                Assert.Equal(0, emptyKey.Count);
            }
            var emptyDsReader = new SequenceReader<byte>(new ReadOnlySequence<byte>(empty));
            using (var emptyDs = dsKeySerializer.Deserialize(ref emptyDsReader))
            {
                Assert.Equal(0, emptyDs.Count);
            }
            Assert.Equal(0, allocator.Allocations);
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public void NativeList_CopyEmpty_ReturnsDefaultWithoutAllocating()
        {
            using var memory = new StreamMemoryManager("native_list_copy_empty");
            var allocator = new CountingMemoryAllocator(memory.CreateOperatorMemoryManager("list"));

            NativeList<long> empty = default;
            var copy = empty.Copy(allocator);
            try
            {
                Assert.Equal(0, copy.Count);
                Assert.Equal(0, allocator.Allocations);
                Assert.Equal(0L, memory.GetAllocatedMemory());
            }
            finally
            {
                copy.Dispose(allocator);
            }
        }

        [Fact]
        public async Task ReopenedCountBasedTree_ClearThenUpsertDoesNotRebuildBalancedSibling()
        {
            using var memory = new StreamMemoryManager("bpt_clear_count_threshold");
            using var provider = new MemoryFileProvider();
            using var meter = new Meter("bpt_clear_count_threshold");
            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64 },
                NullLoggerFactory.Instance, meter, "bpt_clear_count_threshold", memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var allocator = memory.CreateOperatorMemoryManager("tree");

                BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>> Options(int bucketSize) => new()
                {
                    BucketSize = bucketSize,
                    PageSizeBytes = 64 * 1024,
                    UseByteBasedPageSizes = false,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(allocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(allocator),
                    MemoryAllocator = allocator
                };

                var original = await client.GetOrCreateTree("t", Options(32));
                await original.Upsert(0L, 0L);
                await original.Commit();
                await manager.CheckpointAsync();
                await manager.InitializeAsync();

                var reopened = await client.GetOrCreateTree("t", Options(16));
                var tree = Assert.IsType<BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(reopened);
                Assert.Equal(32 / 3, tree.minSize);

                await reopened.Clear();
                Assert.Equal(16 / 3, tree.minSize);
                for (long i = 0; i < 16; i++)
                {
                    await reopened.Upsert(i, i);
                }

                var root = Assert.IsType<InternalNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>>(
                    await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root));
                long rightId;
                try
                {
                    Assert.Equal(2, root.children.Count);
                    rightId = root.children[1];
                }
                finally
                {
                    root.Return();
                }

                var right = Assert.IsType<LeafNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(
                    await tree.m_stateClient.GetValue(rightId));
                try
                {
                    Assert.Equal(8, right.keys.Count);
                    var rightKeys = right.keys;
                    var rightValues = right.values;
                    await reopened.Upsert(0L, 1L);
                    Assert.Same(rightKeys, right.keys);
                    Assert.Same(rightValues, right.values);
                }
                finally
                {
                    right.Return();
                }
            }
            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task BPlusTree_RestoreWithDifferentPageSizeOption_RecomputesByteMinSizeFromMetadata()
        {
            using var memory = new StreamMemoryManager("bpt_restore_byteminsize");
            using var provider = new MemoryFileProvider();
            using var meter1 = new Meter("bpt_restore_byteminsize_1");
            using var meter2 = new Meter("bpt_restore_byteminsize_2");

            // Keep storage1 open until after storage2 closes because disposing ReservoirPersistentStorage clears its FileProvider.
            using (var storage1 = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            {
                using (var manager1 = new StateManagerSync<object>(
                    new StateManagerOptions { PersistentStorage = storage1, CachePageCount = 64 },
                    NullLoggerFactory.Instance,
                    meter1,
                    "bpt_restore_byteminsize",
                    memory))
                {
                    await manager1.InitializeAsync();
                    var client1 = manager1.GetOrCreateClient("node");
                    var alloc1 = memory.CreateOperatorMemoryManager("tree1");
                    var tree1 = await client1.GetOrCreateTree("t", new BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        BucketSize = 32,
                        PageSizeBytes = 64 * 1024,
                        UseByteBasedPageSizes = true,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(alloc1),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(alloc1),
                        MemoryAllocator = alloc1
                    });
                    await tree1.Upsert(1, 100);
                    await tree1.Commit();
                    await manager1.CheckpointAsync();
                }

                using (var storage2 = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
                using (var manager2 = new StateManagerSync<object>(
                    new StateManagerOptions { PersistentStorage = storage2, CachePageCount = 64 },
                    NullLoggerFactory.Instance,
                    meter2,
                    "bpt_restore_byteminsize",
                    memory))
                {
                    await manager2.InitializeAsync();
                    var client2 = manager2.GetOrCreateClient("node");
                    var alloc2 = memory.CreateOperatorMemoryManager("tree2");
                    var tree2 = await client2.GetOrCreateTree("t", new BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        BucketSize = 16,
                        PageSizeBytes = 16 * 1024,
                        UseByteBasedPageSizes = true,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(alloc2),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(alloc2),
                        MemoryAllocator = alloc2
                    });

                    var internalTree = Assert.IsType<BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(tree2);
                    Assert.Equal(32, internalTree.m_stateClient.Metadata!.BucketLength);
                    Assert.Equal(32 / 3, internalTree.minSize);
                    Assert.Equal(64 * 1024, internalTree.m_stateClient.Metadata.PageSizeBytes);
                    Assert.Equal((64 * 1024) / 3, internalTree.byteMinSize);

                    await tree2.Clear();
                    Assert.Equal(16, internalTree.m_stateClient.Metadata.BucketLength);
                    Assert.Equal(16 / 3, internalTree.minSize);
                    Assert.Equal(16 * 1024, internalTree.m_stateClient.Metadata.PageSizeBytes);
                    Assert.Equal((16 * 1024) / 3, internalTree.byteMinSize);
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false, 2, 10, true)]
        [InlineData(false, 2, 10, false)]
        [InlineData(false, 10, 2, true)]
        [InlineData(false, 10, 2, false)]
        [InlineData(true, 2, 20, true)]
        [InlineData(true, 2, 20, false)]
        [InlineData(true, 20, 2, true)]
        [InlineData(true, 20, 2, false)]
        [InlineData(true, 2, 7, true)]
        [InlineData(true, 2, 7, false)]
        [InlineData(true, 7, 2, true)]
        [InlineData(true, 7, 2, false)]
        public async Task SplitBetweenNodes_WhenTemporaryCreationOrCopyThrows_DisposesTemporariesAndReleasesWriteLocks(
            bool byteBased,
            int leftCount,
            int rightCount,
            bool failCreateEmpty)
        {
            using var memory = new StreamMemoryManager("bpt_split_fault");
            using var provider = new MemoryFileProvider();
            using var meter = new Meter("bpt_split_fault");

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64 },
                NullLoggerFactory.Instance,
                meter,
                "bpt_split_fault",
                memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var allocator = memory.CreateOperatorMemoryManager("tree");
                var valueSerializer = new FaultingValueSerializer(allocator);

                var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FaultingValueContainer>
                {
                    BucketSize = 16,
                    PageSizeBytes = 256,
                    UseByteBasedPageSizes = byteBased,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(allocator),
                    ValueSerializer = valueSerializer,
                    MemoryAllocator = allocator
                });
                var internalTree = Assert.IsType<BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FaultingValueContainer>>(tree);

                var leftKeys = new FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>(allocator);
                var leftValues = new FaultingValueContainer(allocator);
                var rightKeys = new FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>(allocator);
                var rightValues = new FaultingValueContainer(allocator);
                for (int i = 0; i < leftCount; i++)
                {
                    leftKeys.Add(i);
                    leftValues.Add(i);
                }
                for (int i = 0; i < rightCount; i++)
                {
                    rightKeys.Add(100 + i);
                    rightValues.Add(100 + i);
                }

                var leftNode = new LeafNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FaultingValueContainer>(1001, leftKeys, leftValues);
                var rightNode = new LeafNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, FaultingValueContainer>(1002, rightKeys, rightValues);
                try
                {
                    valueSerializer.ResetTracking();
                    valueSerializer.FailCreateEmpty = failCreateEmpty;
                    valueSerializer.FailAddRangeFrom = !failCreateEmpty;

                    Assert.Throws<InvalidOperationException>(() =>
                    {
                        if (byteBased)
                        {
                            internalTree.SplitBetweenNodesByteBased(in leftNode, in rightNode);
                        }
                        else
                        {
                            internalTree.SplitBetweenNodes(leftNode, rightNode);
                        }
                    });

                    Assert.Equal(valueSerializer.CreatedCount, valueSerializer.DisposedCount);
                    Assert.Equal(leftCount, leftNode.keys.Count);
                    Assert.Equal(rightCount, rightNode.keys.Count);
                    Assert.True(await IsMonitorReleasedForOtherThread(leftNode));
                    Assert.True(await IsMonitorReleasedForOtherThread(rightNode));
                }
                finally
                {
                    leftNode.Dispose();
                    rightNode.Dispose();
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task LeafMutateFromBatch_WhenMutatorThrows_ReleasesLeafWriteLockForOtherThreads()
        {
            using var memory = new StreamMemoryManager("bpt_bulk_mutate_lock");
            using var provider = new MemoryFileProvider();
            using var meter = new Meter("bpt_bulk_mutate_lock");

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64 },
                NullLoggerFactory.Instance,
                meter,
                "bpt_bulk_mutate_lock",
                memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var allocator = memory.CreateOperatorMemoryManager("tree");

                var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 16,
                    PageSizeBytes = 256,
                    UseByteBasedPageSizes = true,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(allocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(allocator),
                    MemoryAllocator = allocator
                });

                await tree.Upsert(1L, 10L);
                var internalTree = Assert.IsType<BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(tree);
                var inserter = new BPlusTreeBulkInserter<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(internalTree);

                var keys = new[] { 1L, 2L };
                var values = new[] { 100L, 200L };
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await inserter.ApplyBatch(keys, values, 2, new ThrowingMutator(), 16));

                var leaf = (await internalTree.m_stateClient.GetValue(internalTree.m_stateClient.Metadata!.Root))!;
                try
                {
                    // Cache rent (1) + our GetValue rent (1) = 2.
                    Assert.Equal(2, ((BaseNode<long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>)leaf).RentCount);
                    Assert.True(await IsMonitorReleasedForOtherThread(leaf));
                }
                finally
                {
                    leaf.Return();
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        [Fact]
        public async Task NWaySplitAndMutate_WhenLeafMissingFromParent_ThrowsAndReturnsParentRent()
        {
            using var memory = new StreamMemoryManager("bpt_nway_missing_parent");
            using var provider = new MemoryFileProvider();
            using var meter = new Meter("bpt_nway_missing_parent");

            using (var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = provider }))
            using (var manager = new StateManagerSync<object>(
                new StateManagerOptions { PersistentStorage = storage, CachePageCount = 64 },
                NullLoggerFactory.Instance,
                meter,
                "bpt_nway_missing_parent",
                memory))
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var allocator = memory.CreateOperatorMemoryManager("tree");

                var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    BucketSize = 16,
                    PageSizeBytes = 128,
                    UseByteBasedPageSizes = true,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new FlowtideDotNet.Storage.Serializers.PrimitiveListKeyContainerSerializer<long>(allocator),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(allocator),
                    MemoryAllocator = allocator
                });

                // Build at least a 2-level tree (internal root with child leaves).
                for (long i = 0; i < 40; i++)
                {
                    await tree.Upsert(i * 100L, i);
                }

                var internalTree = Assert.IsType<BPlusTree<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(tree);
                var rootNode = Assert.IsType<InternalNode<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>>(
                    await internalTree.m_stateClient.GetValue(internalTree.m_stateClient.Metadata!.Root));
                long originalLeftChildId = rootNode.children[0];
                long[] expectedChildrenAfterCorruption;
                rootNode.Return();

                // Mutator removes leaf 0 from root.children right before NWaySplitAndMutate looks it up.
                bool corrupted = false;
                var mutator = new CallbackUpsertMutator(() =>
                {
                    if (!corrupted)
                    {
                        corrupted = true;
                        rootNode.children[0] = 999_999L;
                    }
                });

                const int batchSize = 32;
                var keys = new long[batchSize];
                var values = new long[batchSize];
                for (int i = 0; i < batchSize; i++)
                {
                    keys[i] = i + 1;
                    values[i] = i + 1;
                }

                var inserter = new BPlusTreeBulkInserter<long, long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(internalTree);
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await inserter.ApplyBatch(keys, values, batchSize, mutator, batchSize * 16));
                Assert.Contains("was not found in parent", ex.Message);

                // Verify parent children were not overwritten, rents returned to cache-only (1), and monitors are free.
                expectedChildrenAfterCorruption = new long[rootNode.children.Count];
                for (int i = 0; i < expectedChildrenAfterCorruption.Length; i++)
                {
                    expectedChildrenAfterCorruption[i] = rootNode.children[i];
                }
                Assert.Equal(999_999L, expectedChildrenAfterCorruption[0]);
                Assert.Equal(1, rootNode.RentCount);
                Assert.True(await IsMonitorReleasedForOtherThread(rootNode));

                var leaf = (await internalTree.m_stateClient.GetValue(originalLeftChildId))!;
                try
                {
                    Assert.Equal(2, ((BaseNode<long, FlowtideDotNet.Storage.Tree.PrimitiveListKeyContainer<long>>)leaf).RentCount);
                    Assert.True(await IsMonitorReleasedForOtherThread(leaf));
                }
                finally
                {
                    leaf.Return();
                }
            }

            Assert.Equal(0L, memory.GetAllocatedMemory());
        }

        private static Task<bool> IsMonitorReleasedForOtherThread(object lockTarget)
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

        private sealed class GatedMemoryFileProvider : MemoryFileProvider
        {
            private TaskCompletionSource? _gate;

            public void Close()
            {
                Volatile.Write(ref _gate, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            }

            public void Open()
            {
                Interlocked.Exchange(ref _gate, null)?.TrySetResult();
            }

            public override async ValueTask<T> ReadAsync<T>(ulong fileId, int offset, int length, uint crc32, IStateSerializer<T> stateSerializer, CancellationToken cancellationToken = default)
            {
                var gate = Volatile.Read(ref _gate);
                if (gate != null)
                {
                    await gate.Task;
                }
                return await base.ReadAsync(fileId, offset, length, crc32, stateSerializer, cancellationToken);
            }
        }

        private sealed class CountingMemoryAllocator : IMemoryAllocator
        {
            private readonly IMemoryAllocator _inner;
            private int _allocations;

            public CountingMemoryAllocator(IMemoryAllocator inner)
            {
                _inner = inner;
            }

            public int Allocations => Volatile.Read(ref _allocations);

            public void Reset() => Interlocked.Exchange(ref _allocations, 0);

            public bool SupportsSlab => _inner.SupportsSlab;

            public IMemoryOwner<byte> Allocate(int size, int alignment)
            {
                Interlocked.Increment(ref _allocations);
                return _inner.Allocate(size, alignment);
            }

            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment)
                => _inner.Realloc(memory, size, alignment);

            public FlowtideMemory AllocateMemory(int size)
            {
                Interlocked.Increment(ref _allocations);
                return _inner.AllocateMemory(size);
            }

            public void RegisterAllocationToMetrics(int size)
            {
                Interlocked.Increment(ref _allocations);
                _inner.RegisterAllocationToMetrics(size);
            }

            public void RegisterFreeToMetrics(int size)
                => _inner.RegisterFreeToMetrics(size);
        }

        private sealed class FaultingValueContainer : IValueContainer<long>
        {
            private readonly PrimitiveListValueContainer<long> _inner;
            private readonly FaultingValueSerializer? _owner;
            private bool _disposed;

            public FaultingValueContainer(IMemoryAllocator allocator, FaultingValueSerializer? owner = null)
            {
                _inner = new PrimitiveListValueContainer<long>(allocator);
                _owner = owner;
            }

            public int Count => _inner.Count;

            public void Add(long value) => _inner.Insert(_inner.Count, value);

            public void AddRangeFrom(IValueContainer<long> container, int start, int count)
            {
                if (_owner != null && _owner.FailAddRangeFrom)
                {
                    throw new InvalidOperationException("injected split value copy fault");
                }
                _inner.AddRangeFrom(((FaultingValueContainer)container)._inner, start, count);
            }

            public void DeleteBatch(ReadOnlySpan<int> positions) => _inner.DeleteBatch(positions);

            public void Dispose()
            {
                if (!_disposed)
                {
                    _disposed = true;
                    _owner?.OnContainerDisposed();
                    _inner.Dispose();
                }
            }

            public long Get(int index) => _inner.Get(index);

            public int GetByteSize() => _inner.GetByteSize();

            public int GetByteSize(int start, int end) => _inner.GetByteSize(start, end);

            public ref long GetRef(int index) => ref _inner.GetRef(index);

            public void Insert(int index, long value) => _inner.Insert(index, value);

            public void InsertFrom(long[] values, ReadOnlySpan<int> sortedIndices, ReadOnlySpan<int> targetPositions)
                => _inner.InsertFrom(values, sortedIndices, targetPositions);

            public void RemoveAt(int index) => _inner.RemoveAt(index);

            public void RemoveRange(int start, int count) => _inner.RemoveRange(start, count);

            public void Update(int index, long value) => _inner.Update(index, value);
        }

        private sealed class FaultingValueSerializer : IBplusTreeValueSerializer<long, FaultingValueContainer>
        {
            private readonly IMemoryAllocator _allocator;
            private readonly PrimitiveListValueContainerSerializer<long> _inner;

            public FaultingValueSerializer(IMemoryAllocator allocator)
            {
                _allocator = allocator;
                _inner = new PrimitiveListValueContainerSerializer<long>(allocator);
            }

            public bool FailCreateEmpty { get; set; }
            public bool FailAddRangeFrom { get; set; }
            public int CreatedCount { get; private set; }
            public int DisposedCount { get; private set; }

            public void ResetTracking()
            {
                CreatedCount = 0;
                DisposedCount = 0;
            }

            public void OnContainerDisposed() => DisposedCount++;

            public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => Task.CompletedTask;

            public FaultingValueContainer CreateEmpty()
            {
                if (FailCreateEmpty)
                {
                    throw new InvalidOperationException("injected CreateEmpty fault");
                }
                CreatedCount++;
                return new FaultingValueContainer(_allocator, this);
            }

            public FaultingValueContainer Deserialize(ref SequenceReader<byte> reader)
            {
                using var vals = _inner.Deserialize(ref reader);
                var container = new FaultingValueContainer(_allocator);
                for (int i = 0; i < vals.Count; i++)
                {
                    container.Add(vals.Get(i));
                }
                return container;
            }

            public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context) => Task.CompletedTask;

            public void Serialize(in IBufferWriter<byte> writer, in FaultingValueContainer values)
            {
                using var copy = new PrimitiveListValueContainer<long>(_allocator);
                for (int i = 0; i < values.Count; i++)
                {
                    copy.Insert(copy.Count, values.Get(i));
                }
                _inner.Serialize(in writer, in copy);
            }
        }

        private struct ThrowingMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = (i + 1) * 16;
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                throw new InvalidOperationException("injected mutator fault");
            }
        }

        private struct CallbackUpsertMutator : IRowMutator<long, long>
        {
            private readonly Action _onProcess;

            public CallbackUpsertMutator(Action onProcess)
            {
                _onProcess = onProcess;
            }

            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = (i + 1) * 16;
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
            {
                _onProcess();
                return GenericWriteOperation.Upsert;
            }
        }
    }
}
