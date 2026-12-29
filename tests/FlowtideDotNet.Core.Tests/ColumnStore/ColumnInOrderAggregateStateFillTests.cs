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
using FlowtideDotNet.Core.Operators.Aggregate.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using Xunit.Abstractions;
using AggTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, FlowtideDotNet.Core.Operators.Aggregate.Column.ColumnAggregateStateReference, FlowtideDotNet.Core.Operators.Aggregate.Column.AggregateKeyStorageContainer, FlowtideDotNet.Core.Operators.Aggregate.Column.ColumnAggregateValueContainer>;
using AggLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, FlowtideDotNet.Core.Operators.Aggregate.Column.ColumnAggregateStateReference, FlowtideDotNet.Core.Operators.Aggregate.Column.AggregateKeyStorageContainer, FlowtideDotNet.Core.Operators.Aggregate.Column.ColumnAggregateValueContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

// Groups in key order in the aggregate's own tree layout
public class ColumnInOrderAggregateStateFillTests
{
    private const int PageSize = 32768;
    private readonly ITestOutputHelper _output;

    public ColumnInOrderAggregateStateFillTests(ITestOutputHelper output)
    {
        _output = output;
    }

    // Prices the group key only, as the aggregate's mutator does
    private readonly struct GroupMutator : IRowMutator<ColumnRowReference, ColumnAggregateStateReference>
    {
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
        {
            var columns = keys[indices[0]].referenceBatch.Columns;
            for (int i = 0; i < columns.Count; i++)
            {
                columns[i].GetPrefixSumByteSizes(indices, sizes);
            }
        }

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in ColumnAggregateStateReference existingData, ref ColumnAggregateStateReference incomingData, int sortedIndex)
            => GenericWriteOperation.Upsert;
    }

    // The first watermark after a load writes every previous value
    [Theory]
    [InlineData(false, 10)]
    [InlineData(true, 10)]
    [InlineData(false, 100)]
    [InlineData(true, 100)]
    public Task FirstWatermarkAfterALoadKeepsEveryLeafInItsPage(bool inOrderSplits, int batchSize)
    {
        return Load(inOrderSplits, batchSize, false, true);
    }

    [Theory]
    [InlineData(false, 10)]
    [InlineData(true, 10)]
    [InlineData(false, 100)]
    [InlineData(true, 100)]
    public Task WatermarkAfterEveryBatchKeepsEveryLeafInItsPage(bool inOrderSplits, int batchSize)
    {
        return Load(inOrderSplits, batchSize, true, false);
    }

    private async Task Load(bool inOrderSplits, int batchSize, bool watermarks, bool watermarkAtEnd)
    {
        string directory = $"./data/temp/agg_fill_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("agg_fill");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                InOrderLeafSplits = inOrderSplits
            }, NullLoggerFactory.Instance, meter, "agg_fill", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (AggTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, ColumnAggregateStateReference, AggregateKeyStorageContainer, ColumnAggregateValueContainer>
                {
                    KeySerializer = new AggregateKeySerializer(1, GlobalMemoryManager.Instance),
                    ValueSerializer = new ColumnAggregateValueSerializer(1, GlobalMemoryManager.Instance),
                    Comparer = new AggregateInsertComparer(1),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = PageSize
                });
            var inserter = tree.CreateBulkInserter();

            // The operator reuses its state columns: cleared and filled with nulls per batch
            var stateColumns = new Column[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            using var stateBatch = new EventBatchData(stateColumns);
            var groupBatches = new List<EventBatchData>();
            long lastLeaf = 0;
            int total = 100_000;
            for (int start = 0; start < total; start += batchSize)
            {
                var groups = new EventBatchData([new Column(GlobalMemoryManager.Instance)]);
                groupBatches.Add(groups);
                stateColumns[0].Clear();
                stateColumns[0].InsertNullRange(0, batchSize);
                stateColumns[1].Clear();
                stateColumns[1].InsertNullRange(0, batchSize);
                for (int i = 0; i < batchSize; i++)
                {
                    groups.Columns[0].Add(new Int64Value(start + i));
                    // A new group's state; its previous value stays null
                    stateColumns[0].UpdateAt(i, new Int64Value(1));
                }
                var keys = Enumerable.Range(0, batchSize).Select(i => new ColumnRowReference { referenceBatch = groups, RowIndex = i }).ToArray();
                var values = Enumerable.Range(0, batchSize).Select(i => new ColumnAggregateStateReference { referenceBatch = stateBatch, RowIndex = i, weight = 1 }).ToArray();
                await inserter.ApplyBatch(keys, values, batchSize, new GroupMutator(), groups.GetByteSize());

                if (watermarks || (watermarkAtEnd && start + batchSize >= total))
                {
                    // The watermark writes the sent value into every changed row
                    if (lastLeaf == 0) lastLeaf = tree.m_stateClient.Metadata!.Left;
                    long next = lastLeaf;
                    while (next != 0)
                    {
                        var leaf = (AggLeaf)(await tree.m_stateClient.GetValue(next))!;
                        leaf.EnterWriteLock();
                        var previous = leaf.values._eventBatch.GetColumn(1);
                        for (int c = 0; c < leaf.keys.Count; c++)
                        {
                            previous.UpdateAt(c, new Int64Value(1));
                        }
                        leaf.ExitWriteLock();
                        tree.m_stateClient.AddOrUpdate(leaf.Id, leaf);
                        lastLeaf = leaf.Id;
                        next = leaf.next;
                        leaf.Return();
                    }
                }
            }

            long id = tree.m_stateClient.Metadata!.Left;
            int leaves = 0;
            long bytes = 0;
            int over = 0;
            int maxBytes = 0;
            while (id != 0)
            {
                var leaf = (AggLeaf)(await tree.m_stateClient.GetValue(id))!;
                leaves++;
                bytes += leaf.GetByteSize();
                // The last leaf is split by the next write to it
                if (leaf.next != 0 && leaf.GetByteSize() > PageSize) over++;
                maxBytes = Math.Max(maxBytes, leaf.GetByteSize());
                id = leaf.next;
                leaf.Return();
            }
            double full = bytes / (leaves * (double)PageSize);
            _output.WriteLine($"inOrder={inOrderSplits} batch={batchSize} watermarks={watermarks} atEnd={watermarkAtEnd}: {leaves} leaves, {100.0 * full:F1}% full, {over} over, max {maxBytes} B");
            Assert.True(over == 0, $"{over} of {leaves} leaves over the page, max {maxBytes} B");
            foreach (var g in groupBatches) g.Dispose();
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
