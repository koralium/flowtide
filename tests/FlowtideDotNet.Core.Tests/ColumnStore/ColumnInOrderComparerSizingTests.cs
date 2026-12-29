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

public class ColumnInOrderComparerSizingTests
{
    private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
    {
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            => FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            => GenericWriteOperation.Upsert;
    }

    [Theory]
    [InlineData(false, 450, 65, 10)]
    [InlineData(true, 450, 65, 10)]
    [InlineData(false, 4096, 400, 100)]
    [InlineData(true, 4096, 400, 100)]
    [InlineData(false, 32768, 3000, 1000)]
    [InlineData(true, 32768, 3000, 1000)]
    public async Task AppendWithOrdinaryColumnComparerKeepsLargePiecesWithinCapacity(bool inOrderSplits, int pageSize, int seedCount, int appendCount)
    {
        string directory = $"./data/temp/unestimated_comparer_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("unestimated_comparer");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "unestimated_comparer", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new ColumnComparer(2),
                    SeparatorMode = SeparatorMode.FullKeys,
                    InOrderSplits = inOrderSplits,
                    KeySerializer = new ColumnStoreSerializer(2, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    UsePreviousPointers = true,
                    PageSizeBytes = pageSize
                });

            var expected = new List<(long first, long second, int value)>();
            using var seed = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
            for (int i = 0; i < seedCount; i++)
            {
                long first = i < 34 ? 0 : 1;
                seed.Columns[0].Add(new Int64Value(first));
                seed.Columns[1].Add(new Int64Value(i));
                await tree.Upsert(new ColumnRowReference { referenceBatch = seed, RowIndex = i }, i + 1);
                expected.Add((first, i, i + 1));
            }
            var initial = (ColumnLeaf)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
            Assert.Equal(seedCount, initial.keys.Count);
            Assert.True(initial.GetByteSize() <= pageSize);
            initial.Return();

            using var incoming = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
            for (int i = 0; i < appendCount; i++)
            {
                incoming.Columns[0].Add(new Int64Value(1));
                incoming.Columns[1].Add(new Int64Value((1L << 40) + i));
                expected.Add((1, (1L << 40) + i, seedCount + i + 1));
            }
            var keys = Enumerable.Range(0, appendCount).Select(i => new ColumnRowReference { referenceBatch = incoming, RowIndex = i }).ToArray();
            var values = Enumerable.Range(seedCount + 1, appendCount).ToArray();
            await tree.CreateBulkInserter().ApplyBatch(keys, values, appendCount, new SetMutator(), incoming.GetByteSize() + appendCount * sizeof(int));

            var actual = new List<(long first, long second, int value)>();
            var leaves = new List<(int rows, int bytes)>();
            long next = tree.m_stateClient.Metadata.Left;
            long previous = 0;
            while (next != 0)
            {
                var leaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(next))!;
                Assert.Equal(previous, leaf.previous);
                for (int i = 0; i < leaf.keys.Count; i++)
                {
                    var row = leaf.keys.Get(i);
                    actual.Add((row.referenceBatch.Columns[0].GetValueAt(row.RowIndex, default).AsLong,
                        row.referenceBatch.Columns[1].GetValueAt(row.RowIndex, default).AsLong,
                        leaf.values.Get(i)));
                }
                leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                previous = leaf.Id;
                next = leaf.next;
                leaf.Return();
            }
            Assert.Equal(expected, actual);
            // A few percent of estimate drift is allowed.
            Assert.True(leaves.All(x => x.rows <= 16 || x.bytes <= pageSize * 1.05),
                $"inOrderSplits={inOrderSplits}, pageSize={pageSize}: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))}");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
