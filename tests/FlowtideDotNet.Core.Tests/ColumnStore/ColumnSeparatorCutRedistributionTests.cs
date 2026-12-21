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

public class ColumnSeparatorCutRedistributionTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChosenInternalPromotionKeepsBothDestinationsWithinTheirPage(bool cutChoice)
    {
        const int pageSize = 880;
        string directory = $"./data/temp/cut_internal_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("cut_internal");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "cut_internal", GlobalMemoryManager.Instance);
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
            using var child = new ColumnInner(tree.m_stateClient.GetNewPageId(), tree.NewInternalKeys(), GlobalMemoryManager.Instance);
            using var parent = new ColumnInner(tree.m_stateClient.GetNewPageId(), tree.NewInternalKeys(), GlobalMemoryManager.Instance);
            parent.children.Add(child.Id);
            for (int i = 0; i < 51; i++)
            {
                var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
                columns[0].Add(new Int64Value(0));
                columns[1].Add(new StringValue(i.ToString("D3") + (i == 18 ? new string('x', 570) : string.Empty)));
                using var batch = new EventBatchData(columns);
                child.keys.Add(new ColumnRowReference { referenceBatch = batch, RowIndex = 0 });
                child.children.Add(1000 + i);
            }
            child.children.Add(1051);
            int totalBytes = child.GetByteSize();
            Assert.True(totalBytes > pageSize);
            var split = typeof(ColumnTree).GetMethod("SplitInternalNodeBasedOnBytes", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            using var right = (ColumnInner)split.Invoke(tree, new object[] { parent, 0, child, totalBytes })!;
            Assert.True(child.keys.Count <= 16 || child.GetByteSize() <= pageSize,
                $"cutChoice={cutChoice}: left: {child.GetByteSize()} bytes, {child.keys.Count} keys; right: {right.GetByteSize()} bytes, {right.keys.Count} keys");
            Assert.True(right.keys.Count <= 16 || right.GetByteSize() <= pageSize);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    // The short separator sits at several distances from the cut by bytes
    [Theory]
    [InlineData(false, 36)]
    [InlineData(true, 36)]
    [InlineData(true, 37)]
    [InlineData(true, 38)]
    [InlineData(true, 42)]
    public async Task AChosenRedistributionCutPricesDestinationWidening(bool cutChoice, int edge)
    {
        const int pageSize = 645;
        string directory = $"./data/temp/cut_redistribution_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("cut_redistribution");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "cut_redistribution", GlobalMemoryManager.Instance);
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

            var left = new ColumnLeaf(tree.m_stateClient.GetNewPageId(), serializer.CreateEmpty(), new PrimitiveListValueContainer<int>(GlobalMemoryManager.Instance));
            var right = new ColumnLeaf(tree.m_stateClient.GetNewPageId(), serializer.CreateEmpty(), new PrimitiveListValueContainer<int>(GlobalMemoryManager.Instance));
            for (int i = 0; i < 80; i++)
            {
                Add(left, i < edge ? 0 : 1, i);
            }
            for (int i = 0; i < 8; i++)
            {
                Add(right, 1L << 40, i);
            }
            left.next = right.Id;
            var parent = new ColumnInner(tree.m_stateClient.GetNewPageId(), tree.NewInternalKeys(), GlobalMemoryManager.Instance);
            var leftMax = left.keys.Get(left.keys.Count - 1);
            tree.InsertBoundary(ref parent.keys, 0, in leftMax, right.keys, 0);
            parent.children.Add(left.Id);
            parent.children.Add(right.Id);
            tree.m_stateClient.AddOrUpdate(left.Id, left);
            tree.m_stateClient.AddOrUpdate(right.Id, right);
            tree.m_stateClient.AddOrUpdate(parent.Id, parent);
            var metadata = tree.m_stateClient.Metadata!;
            tree.PublishMetadata(BPlusTreeMetadata.Create(metadata.BucketLength, parent.Id, left.Id, pageSize, new List<long>(), new List<long>(), 1, metadata.SeparatorFingerprint));
            Assert.Equal(504, left.GetByteSize());
            Assert.Equal(112, right.GetByteSize());

            using var deleted = Row(1L << 40, 7);
            await tree.Delete(new ColumnRowReference { referenceBatch = deleted, RowIndex = 0 });

            var loadedLeft = (ColumnLeaf)(await tree.m_stateClient.GetValue(left.Id))!;
            var loadedRight = (ColumnLeaf)(await tree.m_stateClient.GetValue(right.Id))!;
            try
            {
                Assert.Equal(87, loadedLeft.keys.Count + loadedRight.keys.Count);
                Assert.True(loadedLeft.GetByteSize() <= pageSize, $"left: {loadedLeft.GetByteSize()} bytes, {loadedLeft.keys.Count} rows");
                Assert.True(loadedRight.GetByteSize() <= pageSize, $"cutChoice={cutChoice}: right: {loadedRight.GetByteSize()} bytes, {loadedRight.keys.Count} rows");
            }
            finally
            {
                loadedLeft.Return();
                loadedRight.Return();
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

    // Rows moving right to left widen in a wide left leaf
    [Theory]
    [InlineData(false, 0, 630)]
    [InlineData(true, 0, 630)]
    [InlineData(true, 1, 630)]
    [InlineData(true, 2, 630)]
    [InlineData(true, 3, 630)]
    [InlineData(true, 4, 630)]
    [InlineData(true, -4, 630)]
    public async Task ARedistributionIntoTheLeftPricesItsWidening(bool cutChoice, int edgeAfterCut, int pageSize)
    {
        string directory = $"./data/temp/cut_redistribution_left_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("cut_redistribution_left");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "cut_redistribution_left", GlobalMemoryManager.Instance);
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

            // By bytes alone 40 rows move left
            int edge = 40 + edgeAfterCut;
            var left = new ColumnLeaf(tree.m_stateClient.GetNewPageId(), serializer.CreateEmpty(), new PrimitiveListValueContainer<int>(GlobalMemoryManager.Instance));
            var right = new ColumnLeaf(tree.m_stateClient.GetNewPageId(), serializer.CreateEmpty(), new PrimitiveListValueContainer<int>(GlobalMemoryManager.Instance));
            for (int i = 0; i < 8; i++)
            {
                Add(left, -(1L << 40), i);
            }
            for (int i = 0; i < 80; i++)
            {
                Add(right, i < edge ? 0 : 1, i);
            }
            left.next = right.Id;
            var parent = new ColumnInner(tree.m_stateClient.GetNewPageId(), tree.NewInternalKeys(), GlobalMemoryManager.Instance);
            var leftMax = left.keys.Get(left.keys.Count - 1);
            tree.InsertBoundary(ref parent.keys, 0, in leftMax, right.keys, 0);
            parent.children.Add(left.Id);
            parent.children.Add(right.Id);
            tree.m_stateClient.AddOrUpdate(left.Id, left);
            tree.m_stateClient.AddOrUpdate(right.Id, right);
            tree.m_stateClient.AddOrUpdate(parent.Id, parent);
            var metadata = tree.m_stateClient.Metadata!;
            tree.PublishMetadata(BPlusTreeMetadata.Create(metadata.BucketLength, parent.Id, left.Id, pageSize, new List<long>(), new List<long>(), 1, metadata.SeparatorFingerprint));

            using var deleted = Row(-(1L << 40), 7);
            await tree.Delete(new ColumnRowReference { referenceBatch = deleted, RowIndex = 0 });

            var loadedLeft = (ColumnLeaf)(await tree.m_stateClient.GetValue(left.Id))!;
            var loadedRight = (ColumnLeaf)(await tree.m_stateClient.GetValue(right.Id))!;
            try
            {
                Assert.Equal(87, loadedLeft.keys.Count + loadedRight.keys.Count);
                Assert.True(loadedRight.GetByteSize() <= pageSize, $"right: {loadedRight.GetByteSize()} bytes, {loadedRight.keys.Count} rows");
                Assert.True(loadedLeft.GetByteSize() <= pageSize, $"cutChoice={cutChoice}: left: {loadedLeft.GetByteSize()} bytes, {loadedLeft.keys.Count} rows; right {loadedRight.keys.Count} rows");
            }
            finally
            {
                loadedLeft.Return();
                loadedRight.Return();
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

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SplitLeafCutRespectsBitmapBoundaryPageSize(bool cutChoice)
    {
        const int columnCount = 10;
        const int pageSize = 2896;
        string directory = $"./data/temp/cut_bitmap_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("cut_bitmap");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "cut_bitmap", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, columnCount),
                    SeparatorMode = SeparatorMode.Truncated,
                    SeparatorCutChoice = cutChoice,
                    KeySerializer = new ColumnSeparatorStoreSerializer(columnCount, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = pageSize
                });

            for (int i = 0; i < 65; i++)
            {
                using var row = WideRow(columnCount, i < 34 ? 0 : 1, i, 0);
                await tree.Upsert(new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, 1);
            }
            using (var wide = WideRow(columnCount, 1L << 40, 1L << 40, 1L << 40))
            {
                await tree.Upsert(new ColumnRowReference { referenceBatch = wide, RowIndex = 0 }, 1);
            }

            var pending = new Stack<long>();
            var leaves = new List<(int rows, int bytes)>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is ColumnInner inner)
                {
                    for (int i = inner.children.Count - 1; i >= 0; i--)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                else
                {
                    var leaf = (ColumnLeaf)node;
                    leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                }
                node.Return();
            }

            Assert.Equal(66, leaves.Sum(x => x.rows));
            Assert.Equal(2, leaves.Count);
            Assert.True(leaves.All(x => x.bytes <= pageSize),
                $"cutChoice={cutChoice}: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))} (pageSize={pageSize})");
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static EventBatchData WideRow(int columnCount, long first, long second, long rest)
    {
        var columns = new IColumn[columnCount];
        for (int c = 0; c < columnCount; c++)
        {
            columns[c] = new Column(GlobalMemoryManager.Instance);
            columns[c].Add(new Int64Value(c == 0 ? first : c == 1 ? second : rest));
        }
        return new EventBatchData(columns);
    }

    private static void Add(ColumnLeaf leaf, long first, long second)
    {
        using var row = Row(first, second);
        leaf.keys.Add(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
        leaf.values.Insert(leaf.values.Count, 1);
    }

    private static EventBatchData Row(long first, long second)
    {
        var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
        columns[0].Add(new Int64Value(first));
        columns[1].Add(new Int64Value(second));
        return new EventBatchData(columns);
    }
}
