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
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MergeJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnSeveralWaySplitCapacityTests
    {
        private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        [Fact]
        public async Task EarlierMovedCutKeepsEveryLaterPieceWithinCapacity()
        {
            const int count = 380;
            const int pageSize = 730;
            string directory = $"./data/temp/several_way_split_capacity_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("several_way_split_capacity");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "several_way_split_capacity", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var columns = new IColumn[]
                {
                    new Column(GlobalMemoryManager.Instance),
                    new Column(GlobalMemoryManager.Instance)
                };
                using var batch = new EventBatchData(columns);
                for (int i = 0; i < count; i++)
                {
                    columns[0].Add(new Int64Value(i < 86 ? 0 : i < 190 ? 1 : 2));
                    columns[1].Add(new Int64Value(1000 + i));
                }
                var keys = Enumerable.Range(0, count).Select(i => new ColumnRowReference
                {
                    referenceBatch = batch,
                    RowIndex = i
                }).ToArray();
                int totalBytes = batch.GetByteSize() + count * sizeof(int);
                Assert.Equal(count * 7 + 2 * ((count + 7) / 8), totalBytes);

                foreach (bool cutChoice in new[] { false, true })
                {
                    var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree($"tree_{cutChoice}",
                        new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                        {
                            Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                            SeparatorMode = SeparatorMode.Truncated,
                            SeparatorCutChoice = cutChoice,
                            KeySerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                            ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                            MemoryAllocator = GlobalMemoryManager.Instance,
                            UseByteBasedPageSizes = true,
                            PageSizeBytes = pageSize
                        });
                    await tree.CreateBulkInserter().ApplyBatch(keys, Enumerable.Repeat(1, count).ToArray(), count, new SetMutator(), totalBytes);

                    var pending = new Stack<long>();
                    var leaves = new List<(int rows, int bytes)>();
                    pending.Push(tree.m_stateClient.Metadata!.Root);
                    while (pending.Count > 0)
                    {
                        var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                        if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                        {
                            for (int i = inner.children.Count - 1; i >= 0; i--)
                            {
                                pending.Push(inner.children[i]);
                            }
                        }
                        else
                        {
                            var leaf = (LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)node;
                            leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                        }
                        node.Return();
                    }
                    Assert.Equal(count, leaves.Sum(x => x.rows));
                    Assert.True(leaves.All(x => x.rows >= 8 && x.bytes <= pageSize),
                        $"cutChoice={cutChoice}: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))}");
                }
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // One row too large for any chosen plan: the even plan takes over
        [Fact]
        public async Task AChosenPlanThatDoesNotFitFallsBackToTheEvenPlan()
        {
            const int count = 61;
            string directory = $"./data/temp/several_way_split_fallback_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("several_way_split_fallback");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "several_way_split_fallback", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var columns = new IColumn[]
                {
                    new Column(GlobalMemoryManager.Instance),
                    new Column(GlobalMemoryManager.Instance)
                };
                using var batch = new EventBatchData(columns);
                for (int i = 0; i < count; i++)
                {
                    columns[0].Add(new Int64Value(i / 20));
                    columns[1].Add(new StringValue(i == count - 1 ? new string('x', 2000) : $"s{i:D2}"));
                }
                var keys = Enumerable.Range(0, count).Select(i => new ColumnRowReference
                {
                    referenceBatch = batch,
                    RowIndex = i
                }).ToArray();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                        SeparatorMode = SeparatorMode.Truncated,
                        SeparatorCutChoice = true,
                        KeySerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = 1024
                    });

                await tree.CreateBulkInserter().ApplyBatch(keys, Enumerable.Range(0, count).ToArray(), count, new SetMutator(), batch.GetByteSize() + count * sizeof(int));

                var read = new List<(long group, string text, int value)>();
                using var iterator = tree.CreateIterator();
                await iterator.SeekFirst();
                await foreach (var page in iterator)
                {
                    foreach (var row in page)
                    {
                        read.Add((row.Key.referenceBatch.Columns[0].GetValueAt(row.Key.RowIndex, default).AsLong,
                            row.Key.referenceBatch.Columns[1].GetValueAt(row.Key.RowIndex, default).AsString.ToString(), row.Value));
                    }
                }
                Assert.Equal(count, read.Count);
                for (int i = 0; i < count; i++)
                {
                    Assert.Equal((long)(i / 20), read[i].group);
                    Assert.Equal(i, read[i].value);
                }
                Assert.Equal(2000, read[count - 1].text.Length);
                Assert.True(tree.m_stateClient.Metadata!.Depth >= 1, "The batch did not split the leaf.");
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        [Fact]
        public async Task MovedCutWithWideningIntegerColumnStillFitsPageSize()
        {
            const int oldCount = 100;
            const int newCount = 30;
            const int pageSize = 900;
            string directory = $"./data/temp/several_way_split_widen_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("several_way_split_widen");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "several_way_split_widen", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var oldCols = new IColumn[]
                {
                    new Column(GlobalMemoryManager.Instance),
                    new Column(GlobalMemoryManager.Instance)
                };
                using var oldBatch = new EventBatchData(oldCols);
                for (int i = 0; i < oldCount; i++)
                {
                    oldCols[0].Add(new Int64Value(i < 83 ? 0 : 1));
                    oldCols[1].Add(new Int64Value(i));
                }
                var oldKeys = Enumerable.Range(0, oldCount).Select(i => new ColumnRowReference
                {
                    referenceBatch = oldBatch,
                    RowIndex = i
                }).ToArray();
                int oldTotalBytes = oldBatch.GetByteSize() + oldCount * sizeof(int);

                var newCols = new IColumn[]
                {
                    new Column(GlobalMemoryManager.Instance),
                    new Column(GlobalMemoryManager.Instance)
                };
                using var newBatch = new EventBatchData(newCols);
                for (int i = 0; i < newCount; i++)
                {
                    newCols[0].Add(new Int64Value(i < 2 ? 0 : 1));
                    newCols[1].Add(new Int64Value((1L << 40) + i));
                }
                var newKeys = Enumerable.Range(0, newCount).Select(i => new ColumnRowReference
                {
                    referenceBatch = newBatch,
                    RowIndex = i
                }).ToArray();
                int newTotalBytes = newBatch.GetByteSize() + newCount * sizeof(int);

                foreach (bool cutChoice in new[] { false, true })
                {
                    var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree($"widen_{cutChoice}",
                        new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                        {
                            Comparer = new MergeJoinInsertComparer(new List<int> { 0, 1 }, 2),
                            SeparatorMode = SeparatorMode.Truncated,
                            SeparatorCutChoice = cutChoice,
                            KeySerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                            ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                            MemoryAllocator = GlobalMemoryManager.Instance,
                            UseByteBasedPageSizes = true,
                            PageSizeBytes = pageSize
                        });
                    var inserter = tree.CreateBulkInserter();
                    await inserter.ApplyBatch(oldKeys, Enumerable.Repeat(1, oldCount).ToArray(), oldCount, new SetMutator(), oldTotalBytes);
                    await inserter.ApplyBatch(newKeys, Enumerable.Repeat(1, newCount).ToArray(), newCount, new SetMutator(), newTotalBytes);

                    var pending = new Stack<long>();
                    var leaves = new List<(int rows, int bytes)>();
                    pending.Push(tree.m_stateClient.Metadata!.Root);
                    while (pending.Count > 0)
                    {
                        var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                        if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                        {
                            for (int i = inner.children.Count - 1; i >= 0; i--)
                            {
                                pending.Push(inner.children[i]);
                            }
                        }
                        else
                        {
                            var leaf = (LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)node;
                            leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                        }
                        node.Return();
                    }
                    Assert.Equal(oldCount + newCount, leaves.Sum(x => x.rows));
                    Assert.True(leaves.All(x => x.rows >= 8 && x.bytes <= pageSize),
                        $"cutChoice={cutChoice}: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))}");
                }
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }
    }
}
