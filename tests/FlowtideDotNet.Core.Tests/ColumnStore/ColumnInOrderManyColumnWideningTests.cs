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
using ColumnLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnInOrderManyColumnWideningTests
{
    private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
    {
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            => FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            => GenericWriteOperation.Upsert;
    }

    [Theory]
    [InlineData(SeparatorMode.FullKeys)]
    [InlineData(SeparatorMode.Truncated)]
    public async Task WideningManyColumnsKeepsTheTreeSound(SeparatorMode mode)
    {
        const int pageSize = 4096;
        const int columnCount = 25;
        const int seedCount = 65;
        const int appendCount = 20;
        string directory = $"./data/temp/many_column_widening_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("many_column_widening");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "many_column_widening", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, columnCount),
                    SeparatorMode = mode,
                    KeySerializer = new ColumnSeparatorStoreSerializer(columnCount, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = pageSize
                });
            using var seed = new EventBatchData(Enumerable.Range(0, columnCount).Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray());
            for (int i = 0; i < seedCount; i++)
            {
                foreach (var column in seed.Columns) column.Add(new Int64Value(i));
                await tree.Upsert(new ColumnRowReference { referenceBatch = seed, RowIndex = i }, 1);
            }
            var initial = (ColumnLeaf)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
            Assert.Equal(seedCount, initial.keys.Count);
            Assert.True(initial.GetByteSize() < pageSize);
            initial.Return();
            using var incoming = new EventBatchData(Enumerable.Range(0, columnCount).Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray());
            for (int i = 0; i < appendCount; i++)
            {
                foreach (var column in incoming.Columns) column.Add(new Int64Value((1L << 40) + i));
            }
            var keys = Enumerable.Range(0, appendCount).Select(i => new ColumnRowReference { referenceBatch = incoming, RowIndex = i }).ToArray();
            await tree.CreateBulkInserter().ApplyBatch(keys, Enumerable.Repeat(1, appendCount).ToArray(), appendCount, new SetMutator(), incoming.GetByteSize() + appendCount * sizeof(int));

            long next = tree.m_stateClient.Metadata.Left;
            var leaves = new List<(int rows, int bytes)>();
            while (next != 0)
            {
                var leaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(next))!;
                leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                next = leaf.next;
                leaf.Return();
            }
            Assert.Equal(seedCount + appendCount, leaves.Sum(x => x.rows));
            Assert.True(leaves.All(x => x.rows <= 16 || x.bytes <= pageSize),
                $"mode={mode}: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))}");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
