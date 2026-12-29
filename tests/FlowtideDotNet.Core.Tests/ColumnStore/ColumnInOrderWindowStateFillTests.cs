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
using FlowtideDotNet.Core.Operators.Window;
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
using WindowTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, FlowtideDotNet.Core.Operators.Window.WindowValue, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Core.Operators.Window.WindowValueContainer>;
using WindowLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, FlowtideDotNet.Core.Operators.Window.WindowValue, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Core.Operators.Window.WindowValueContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

// Rows in order in the row mode window operator's tree layout
public class ColumnInOrderWindowStateFillTests
{
    private const int PageSize = 32768;
    private readonly ITestOutputHelper _output;

    public ColumnInOrderWindowStateFillTests(ITestOutputHelper output)
    {
        _output = output;
    }

    // The first watermark after a load writes every row's output
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FirstWatermarkAfterALoadKeepsEveryLeafInItsPage(bool inOrderSplits)
    {
        string directory = $"./data/temp/window_fill_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("window_fill");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory },
                InOrderLeafSplits = inOrderSplits
            }, NullLoggerFactory.Instance, meter, "window_fill", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            // The options of the row mode window operator's persistent tree
            var tree = (WindowTree)await manager.GetOrCreateClient("node").GetOrCreateTree("persistent",
                new BPlusTreeOptions<ColumnRowReference, WindowValue, ColumnKeyStorageContainer, WindowValueContainer>
                {
                    Comparer = new WindowInsertComparer(null, [0], [1]),
                    KeySerializer = new ColumnStoreSerializer(2, GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    ValueSerializer = new WindowValueContainerSerializer(1, GlobalMemoryManager.Instance),
                    UseByteBasedPageSizes = true,
                    // As the window operator sets it: its rows grow at the watermark
                    InOrderSplits = false,
                    PageSizeBytes = PageSize
                });

            // One partition, rows in key order, one at a time as the operator writes them
            using var batch = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
            batch.Columns[0].Add(new Int64Value(1));
            batch.Columns[1].Add(new Int64Value(0));
            int total = 100_000;
            for (int i = 0; i < total; i++)
            {
                batch.Columns[1].UpdateAt(0, new Int64Value(i));
                var key = new ColumnRowReference { referenceBatch = batch, RowIndex = 0 };
                await tree.RMWNoResult(in key, new WindowValue { weight = 1 }, (input, current, exist) =>
                {
                    if (exist)
                    {
                        current.weight += input.weight;
                        return (current, GenericWriteOperation.Upsert);
                    }
                    return (input, GenericWriteOperation.Upsert);
                });
            }

            // The watermark appends each new row's output in place, as WindowStateReference does
            long next = tree.m_stateClient.Metadata!.Left;
            while (next != 0)
            {
                var leaf = (WindowLeaf)(await tree.m_stateClient.GetValue(next))!;
                leaf.EnterWriteLock();
                var states = leaf.values._functionStates[0];
                for (int k = 0; k < leaf.keys.Count; k++)
                {
                    states.AppendToList(k, new Int64Value(1_000_000 + k));
                }
                leaf.ExitWriteLock();
                // SavePage(false): no size check
                tree.m_stateClient.AddOrUpdate(leaf.Id, leaf);
                next = leaf.next;
                leaf.Return();
            }

            long id = tree.m_stateClient.Metadata!.Left;
            int leaves = 0;
            long bytes = 0;
            int over = 0;
            int maxBytes = 0;
            while (id != 0)
            {
                var leaf = (WindowLeaf)(await tree.m_stateClient.GetValue(id))!;
                leaves++;
                bytes += leaf.GetByteSize();
                // The last leaf is split by the next write to it
                if (leaf.next != 0 && leaf.GetByteSize() > PageSize) over++;
                maxBytes = Math.Max(maxBytes, leaf.GetByteSize());
                id = leaf.next;
                leaf.Return();
            }
            double full = bytes / (leaves * (double)PageSize);
            _output.WriteLine($"inOrder={inOrderSplits}: {leaves} leaves, {100.0 * full:F1}% full, {over} over, max {maxBytes} B");
            Assert.True(over == 0, $"{over} of {leaves} leaves over the page, max {maxBytes} B");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
