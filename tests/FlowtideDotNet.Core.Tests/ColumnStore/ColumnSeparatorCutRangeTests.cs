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
using ColumnInner = FlowtideDotNet.Storage.Tree.Internal.InternalNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorCutRangeTests
{
    private readonly struct Rows(EventBatchData batch) : ICutRows<ColumnRowReference>
    {
        public ColumnRowReference Row(int index) => new() { referenceBatch = batch, RowIndex = index };

        public int BytesBetween(int from, int to) => from < to ? batch.GetByteSize(from, to - 1) + (to - from) * sizeof(int) : 0;
    }

    [Fact]
    public void AdjustKeepsItsByteBoundAcrossABitmapWordBoundary()
    {
        using var batch = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
        for (int i = 0; i < 66; i++)
        {
            batch.Columns[0].Add(new Int64Value(i < 34 ? 0 : 1));
            batch.Columns[1].Add(new Int64Value((1L << 20) + i));
        }
        var rows = new Rows(batch);
        IBPlusTreeCutComparer<ColumnRowReference> comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2);
        const int cut = 33;
        const int mostBytes = 314;
        int total = rows.BytesBetween(0, 66);
        Assert.Equal(618, total);
        Assert.Equal(305, rows.BytesBetween(0, cut));
        Assert.Equal(305, rows.BytesBetween(cut, 66));
        Assert.True(rows.BytesBetween(0, cut + 1) > mostBytes);

        int adjusted = SeparatorCut.Adjust(comparer, in rows, cut, 8, 58, total - mostBytes, mostBytes, total / 2);

        Assert.True(rows.BytesBetween(0, adjusted) <= mostBytes,
            $"cut {cut} moved to {adjusted}: {rows.BytesBetween(0, adjusted)} bytes exceeds {mostBytes}");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AScalarInsertThatWidensAColumnKeepsBothSplitLeavesWithinCapacity(bool cutChoice)
    {
        const int pageSize = 450;
        string directory = $"./data/temp/cut_bitmap_upsert_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("cut_bitmap_upsert");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "cut_bitmap_upsert", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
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
            using var batch = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
            for (int i = 0; i < 66; i++)
            {
                batch.Columns[0].Add(new Int64Value(i < 34 ? 0 : 1));
                batch.Columns[1].Add(new Int64Value(i == 65 ? 1L << 40 : i));
                if (i == 65)
                {
                    Assert.Equal(0, tree.m_stateClient.Metadata!.Depth);
                    var root = (ColumnLeaf)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata.Root))!;
                    Assert.Equal(406, root.GetByteSize());
                    root.Return();
                }
                await tree.Upsert(new ColumnRowReference { referenceBatch = batch, RowIndex = i }, 1);
            }
            Assert.Equal(1, tree.m_stateClient.Metadata!.Depth);
            using var iterator = tree.CreateIterator();
            await iterator.SeekFirst();
            await foreach (var page in iterator)
            {
                Assert.True(page.CurrentPage.GetByteSize() <= pageSize,
                    $"cutChoice={cutChoice}: {page.Count()} rows/{page.CurrentPage.GetByteSize()} bytes exceeds {pageSize}");
            }
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChosenLeafSplitKeepsCapacityAcrossABitmapWordBoundary(bool cutChoice)
    {
        const int pageSize = 314;
        string directory = $"./data/temp/cut_bitmap_boundary_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("cut_bitmap_boundary");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "cut_bitmap_boundary", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var serializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                    SeparatorMode = SeparatorMode.Truncated,
                    SeparatorCutChoice = cutChoice,
                    KeySerializer = serializer,
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = pageSize
                });
            using var child = new ColumnLeaf(tree.m_stateClient.GetNewPageId(), serializer.CreateEmpty(), new PrimitiveListValueContainer<int>(GlobalMemoryManager.Instance));
            using var parent = new ColumnInner(tree.m_stateClient.GetNewPageId(), tree.NewInternalKeys(), GlobalMemoryManager.Instance);
            parent.children.Add(child.Id);
            using var batch = new EventBatchData([new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance)]);
            for (int i = 0; i < 66; i++)
            {
                batch.Columns[0].Add(new Int64Value(i < 34 ? 0 : 1));
                batch.Columns[1].Add(new Int64Value((1L << 20) + i));
                child.keys.Add(new ColumnRowReference { referenceBatch = batch, RowIndex = i });
                child.values.Insert(i, 1);
            }
            int totalBytes = child.GetByteSize();
            Assert.Equal(618, totalBytes);
            var split = typeof(ColumnTree).GetMethod("SplitLeafNodeBasedOnBytes", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            using var right = (ColumnLeaf)split.Invoke(tree, new object[] { parent, 0, child, totalBytes, false })!;
            Assert.True(child.GetByteSize() <= pageSize && right.GetByteSize() <= pageSize,
                $"cutChoice={cutChoice}: left {child.keys.Count}/{child.GetByteSize()}, right {right.keys.Count}/{right.GetByteSize()}; pageSize={pageSize}");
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
