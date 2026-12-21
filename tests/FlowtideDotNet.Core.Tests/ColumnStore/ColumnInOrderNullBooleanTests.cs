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

public class ColumnInOrderNullBooleanTests
{
    private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
    {
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            => FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            => GenericWriteOperation.Upsert;
    }

    [Theory]
    [InlineData(false, 4096, 20, 680, 16, false)]
    [InlineData(true, 4096, 20, 680, 16, false)]
    [InlineData(false, 32768, 100, 5500, 16, false)]
    [InlineData(true, 32768, 100, 5500, 16, false)]
    [InlineData(false, 32768, 3000, 1100, 32, true)]
    [InlineData(true, 32768, 3000, 1100, 32, true)]
    public async Task AppendedNullFlagsKeepTheMixedLeafWithinCapacity(bool inOrderSplits, int pageSize, int seedCount, int appendCount, int flags, bool storedNull)
    {
        string directory = $"./data/temp/null_flags_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("null_flags");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "null_flags", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new ColumnComparer(flags + 1),
                    InOrderSplits = inOrderSplits,
                    KeySerializer = new ColumnStoreSerializer(flags + 1, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    UsePreviousPointers = true,
                    PageSizeBytes = pageSize
                });

            using var seed = new EventBatchData(Enumerable.Range(0, flags + 1).Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray());
            for (int i = 0; i < seedCount; i++)
            {
                seed.Columns[0].Add(new Int64Value(i));
                for (int f = 1; f <= flags; f++)
                {
                    if (storedNull) seed.Columns[f].Add(NullValue.Instance);
                    else seed.Columns[f].Add(new BoolValue(true));
                }
                await tree.Upsert(new ColumnRowReference { referenceBatch = seed, RowIndex = i }, i);
            }
            using var incoming = new EventBatchData(Enumerable.Range(0, flags + 1).Select(_ => (IColumn)new Column(GlobalMemoryManager.Instance)).ToArray());
            for (int i = 0; i < appendCount; i++)
            {
                incoming.Columns[0].Add(new Int64Value(seedCount + i));
                for (int f = 1; f <= flags; f++)
                {
                    if (storedNull) incoming.Columns[f].Add(new BoolValue(true));
                    else incoming.Columns[f].Add(NullValue.Instance);
                }
            }
            var keys = Enumerable.Range(0, appendCount).Select(i => new ColumnRowReference { referenceBatch = incoming, RowIndex = i }).ToArray();
            var values = Enumerable.Range(seedCount, appendCount).ToArray();
            await tree.CreateBulkInserter().ApplyBatch(keys, values, appendCount, new SetMutator(), incoming.GetByteSize() + appendCount * sizeof(int));

            var leaves = new List<(int rows, int bytes)>();
            int expected = 0;
            long previous = 0;
            long next = tree.m_stateClient.Metadata!.Left;
            while (next != 0)
            {
                var leaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(next))!;
                Assert.Equal(previous, leaf.previous);
                for (int i = 0; i < leaf.keys.Count; i++, expected++)
                {
                    var row = leaf.keys.Get(i);
                    Assert.Equal(expected, row.referenceBatch.Columns[0].GetValueAt(row.RowIndex, default).AsLong);
                    Assert.Equal(expected, leaf.values.Get(i));
                    for (int f = 1; f <= flags; f++)
                    {
                        var value = row.referenceBatch.Columns[f].GetValueAt(row.RowIndex, default);
                        bool isNull = (expected < seedCount) == storedNull;
                        Assert.Equal(isNull ? ArrowTypeId.Null : ArrowTypeId.Boolean, value.Type);
                        if (!isNull) Assert.True(value.AsBool);
                    }
                }
                leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                previous = leaf.Id;
                next = leaf.next;
                leaf.Return();
            }
            Assert.Equal(seedCount + appendCount, expected);
            Assert.True(leaves.All(x => x.rows <= 16 || x.bytes <= pageSize * 1.05),
                $"inOrderSplits={inOrderSplits}, pageSize={pageSize}: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))}");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
