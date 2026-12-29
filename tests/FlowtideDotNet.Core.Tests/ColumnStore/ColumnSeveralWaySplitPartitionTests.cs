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

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeveralWaySplitPartitionTests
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

    [Theory]
    [InlineData(275, 712, 213, 2, 152)]
    [InlineData(467, 32768, 270, 401, 2562)]
    public async Task RelativeTargetsMustRetainAFeasibleVariableSizePartition(int count, int pageSize, int largeRow, int shortLength, int longLength)
    {
        string directory = $"./data/temp/relative_cut_partition_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("relative_cut_partition");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "relative_cut_partition", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            using var batch = new EventBatchData(columns);
            for (int i = 0; i < count; i++)
            {
                columns[0].Add(new Int64Value(1000 + i));
                columns[1].Add(new StringValue(new string('x', i == largeRow ? longLength : shortLength)));
            }
            var keys = Enumerable.Range(0, count).Select(i => new ColumnRowReference { referenceBatch = batch, RowIndex = i }).ToArray();
            int totalBytes = batch.GetByteSize() + count * sizeof(int);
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
                var leaves = new List<(int rows, int bytes)>();
                var pending = new Stack<long>();
                pending.Push(tree.m_stateClient.Metadata!.Root);
                while (pending.Count > 0)
                {
                    var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                    if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                    {
                        for (int i = inner.children.Count - 1; i >= 0; i--) pending.Push(inner.children[i]);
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
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    // Big rows first: the first piece takes more than its share
    [Theory]
    [InlineData(false, 20, 5, 250)]
    [InlineData(true, 20, 5, 250)]
    [InlineData(false, 20, 5, 258)]
    [InlineData(true, 20, 5, 258)]
    [InlineData(false, 14, 1, 214)]
    [InlineData(true, 14, 1, 214)]
    public async Task EveryPieceKeepsTheRowFloorAfterAnOversharedFirstPiece(bool cutChoice, int firstLength, int secondLength, int pageSize)
    {
        string directory = $"./data/temp/several_way_row_floor_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("several_way_row_floor");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "several_way_row_floor", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            using var batch = new EventBatchData(columns);
            for (int i = 0; i < 24; i++)
            {
                columns[0].Add(new Int64Value(1000 + i));
                columns[1].Add(new StringValue(new string('x', i < 8 ? firstLength : i < 16 ? secondLength : i == 16 ? 1 : 10)));
            }
            var keys = Enumerable.Range(0, 24).Select(i => new ColumnRowReference { referenceBatch = batch, RowIndex = i }).ToArray();
            int totalBytes = batch.GetByteSize() + 24 * sizeof(int);
            Assert.Equal(3, (totalBytes + pageSize - 1) / pageSize);
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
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
            await tree.CreateBulkInserter().ApplyBatch(keys, Enumerable.Repeat(1, 24).ToArray(), 24, new SetMutator(), totalBytes);
            var leaves = new List<(int rows, int bytes)>();
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    for (int i = inner.children.Count - 1; i >= 0; i--) pending.Push(inner.children[i]);
                }
                else
                {
                    var leaf = (LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)node;
                    leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                }
                node.Return();
            }
            Assert.Equal(24, leaves.Sum(x => x.rows));
            Assert.True(leaves.All(x => x.rows >= 8 && x.bytes <= pageSize),
                $"cutChoice={cutChoice}: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))}");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
