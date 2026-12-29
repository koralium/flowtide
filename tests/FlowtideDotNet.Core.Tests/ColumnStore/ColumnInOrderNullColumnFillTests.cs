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
using Xunit.Abstractions;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using ColumnLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

// Rows in order with a column that is mostly null
public class ColumnInOrderNullColumnFillTests
{
    private readonly ITestOutputHelper _output;

    public ColumnInOrderNullColumnFillTests(ITestOutputHelper output)
    {
        _output = output;
    }

    private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
    {
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            => FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            => GenericWriteOperation.Upsert;
    }

    [Theory]
    [InlineData(false, 1)]
    [InlineData(true, 1)]
    [InlineData(true, 10)]
    [InlineData(true, 100)]
    public async Task RowsInOrderWithAMostlyNullColumnFillTheirLeaves(bool inOrderSplits, int batchSize)
    {
        string directory = $"./data/temp/null_fill_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("null_fill");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "null_fill", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new ColumnComparer(3),
                    InOrderSplits = inOrderSplits,
                    KeySerializer = new ColumnStoreSerializer(3, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = 32768
                });
            int total = 100_000;
            var inserter = tree.CreateBulkInserter();
            var batches = new List<EventBatchData>();
            for (int start = 0; start < total; start += batchSize)
            {
                var batch = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
                batches.Add(batch);
                for (int i = start; i < start + batchSize; i++)
                {
                    batch.Columns[0].Add(new Int64Value(i));
                    batch.Columns[1].Add(new Int64Value(i * 7));
                    // A value in one row of twenty
                    bool isNull = i % 20 != 0;
                    if (isNull)
                    {
                        batch.Columns[2].Add(NullValue.Instance);
                    }
                    else
                    {
                        batch.Columns[2].Add(new StringValue("some text of forty eight characters, roughly.."));
                    }
                }
                var keys = Enumerable.Range(0, batchSize).Select(i => new ColumnRowReference { referenceBatch = batch, RowIndex = i }).ToArray();
                await inserter.ApplyBatch(keys, Enumerable.Repeat(1, batchSize).ToArray(), batchSize, new SetMutator(), batch.GetByteSize() + batchSize * sizeof(int));
            }

            long next = tree.m_stateClient.Metadata!.Left;
            int leaves = 0;
            long bytes = 0;
            int over = 0;
            int maxBytes = 0;
            while (next != 0)
            {
                var leaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(next))!;
                leaves++;
                bytes += leaf.GetByteSize();
                if (leaf.GetByteSize() > 32768) over++;
                maxBytes = Math.Max(maxBytes, leaf.GetByteSize());
                next = leaf.next;
                leaf.Return();
            }
            double full = bytes / (leaves * 32768.0);
            _output.WriteLine($"inOrder={inOrderSplits} batch={batchSize}: {leaves} leaves, {100.0 * full:F1}% full, {over} over, max {maxBytes} B");
            Assert.Equal(0, over);
            if (inOrderSplits)
            {
                // Batches whose column is all null still fill their leaves
                Assert.True(full >= 0.85, $"{leaves} leaves, {100.0 * full:F1}% full");
            }
            foreach (var b in batches) b.Dispose();
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
