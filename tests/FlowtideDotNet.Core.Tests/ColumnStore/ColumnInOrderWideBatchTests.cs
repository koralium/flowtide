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

public class ColumnInOrderWideBatchTests
{
    private const int PageSize = 4096;

    private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
    {
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            => FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            => GenericWriteOperation.Upsert;
    }

    // The batch more than doubles the old rows
    [Theory]
    // In order the estimate counts the widening; the even plan does not
    [InlineData(true, SeparatorMode.FullKeys)]
    [InlineData(true, SeparatorMode.Truncated)]
    public async Task AppendThatMoreThanDoublesTheOldRowsKeepsEveryLeafInItsPage(bool inOrderSplits, SeparatorMode mode)
    {
        const int seedCount = 510;
        const int appendCount = 100;
        string directory = $"./data/temp/append_resplit_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("append_resplit");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "append_resplit", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                    SeparatorMode = mode,
                    InOrderSplits = inOrderSplits,
                    KeySerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = PageSize
                });
            using var seed = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
            for (int i = 0; i < seedCount; i++)
            {
                seed.Columns[0].Add(new Int64Value(i < 34 ? 0 : 1));
                seed.Columns[1].Add(new Int64Value(i));
                await tree.Upsert(new ColumnRowReference { referenceBatch = seed, RowIndex = i }, 1);
            }
            var initial = (ColumnLeaf)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
            int initialBytes = initial.GetByteSize();
            initial.Return();
            Assert.True(initialBytes <= PageSize, $"seed leaf {initialBytes} bytes");

            using var incoming = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
            for (int i = 0; i < appendCount; i++)
            {
                incoming.Columns[0].Add(new Int64Value((1L << 40) + i));
                incoming.Columns[1].Add(new Int64Value((1L << 40) + i));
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
            Assert.True(leaves.All(x => x.bytes <= PageSize),
                $"inOrderSplits={inOrderSplits}, mode={mode}, seed {initialBytes} bytes: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))}");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
    // Counts a row as a sixth of its size
    private readonly struct ShortMutator : IRowMutator<ColumnRowReference, int>
    {
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
        {
            FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            for (int i = 0; i < sizes.Length; i++)
            {
                sizes[i] /= 6;
            }
        }

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            => GenericWriteOperation.Upsert;
    }
}
