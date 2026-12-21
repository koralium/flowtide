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

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnTruncatedSeparatorSizeTests
    {
        private sealed class CountingSeparatorSerializer(int columns)
            : ColumnSeparatorStoreSerializer(columns, GlobalMemoryManager.Instance),
              IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>,
              IBPlusTreeInternalKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
        {
            public int CreatedContainers { get; private set; }

            ColumnKeyStorageContainer IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>.CreateEmpty()
            {
                CreatedContainers++;
                return base.CreateEmpty();
            }

            ColumnKeyStorageContainer IBPlusTreeInternalKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>.CreateEmptyInternal()
            {
                CreatedContainers++;
                return base.CreateEmptyInternal();
            }
        }

        [Theory]
        [InlineData(300, SeparatorMode.Truncated, 1, 144)]
        [InlineData(282, SeparatorMode.FullKeys, 1, 144)]
        [InlineData(32768, SeparatorMode.Truncated, 234, 144)]
        [InlineData(32768, SeparatorMode.Truncated, 240, 144)]
        public async Task InternalMergePricesWidenedDestination(int pageSize, SeparatorMode mode, int integerColumns, int rowCount)
        {
            string directory = $"./data/temp/truncated_merge_width_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_merge_width");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 10000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_merge_width", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                int columnCount = integerColumns == 1 ? 1 : integerColumns + 1;
                var serializer = new CountingSeparatorSerializer(columnCount);
                var tree = (BPlusTree<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer, PrimitiveListValueContainer<(long, long, long, long)>>)
                    await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer, PrimitiveListValueContainer<(long, long, long, long)>>
                    {
                        Comparer = new MergeJoinInsertComparer(Enumerable.Range(0, integerColumns).ToList(), columnCount),
                        SeparatorMode = mode,
                        KeySerializer = serializer,
                        ValueSerializer = new PrimitiveListValueContainerSerializer<(long, long, long, long)>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = pageSize
                    });

                IColumn[] MakeColumns(int index)
                {
                    var columns = new IColumn[columnCount];
                    for (int c = 0; c < columnCount; c++)
                    {
                        columns[c] = new Column(GlobalMemoryManager.Instance);
                        if (integerColumns == 1)
                        {
                            columns[c].Add(new Int64Value(index < 72 ? -(1L << 40) + index : index - 72));
                        }
                        else if (c < integerColumns - 1)
                        {
                            columns[c].Add(new Int64Value(index < 72 ? -(1L << 40) : 0));
                        }
                        else if (c == integerColumns - 1)
                        {
                            columns[c].Add(new Int64Value(index < 72 ? index : index - 72));
                        }
                        else
                        {
                            columns[c].Add(new StringValue(new string('k', 2500)));
                        }
                    }
                    return columns;
                }

                for (int i = 0; i < rowCount; i++)
                {
                    using var row = new EventBatchData(MakeColumns(i));
                    await tree.Upsert(new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, (i, 0, 0, 0));
                }
                Assert.Equal(2, tree.m_stateClient.Metadata!.Depth);
                var root = (InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata.Root))!;
                int sourceBytes = root.keys.GetByteSize(0, 0);
                try
                {
                    Assert.Equal(1, root.keys.Count);
                    for (int i = 0; i < root.children.Count; i++)
                    {
                        var child = (InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer>)(await tree.m_stateClient.GetValue(root.children[i]))!;
                        try
                        {
                            Assert.Equal(8, child.keys.Count);
                            Assert.True(child.GetByteSize() < pageSize / 2,
                                $"Child {i} has {child.GetByteSize()} bytes on a {pageSize}-byte page.");
                            if (i == 1)
                            {
                                Assert.True(child.GetByteSize() <= pageSize / 3);
                            }
                            sourceBytes += child.GetByteSize();
                        }
                        finally
                        {
                            child.Return();
                        }
                    }
                    Assert.True(sourceBytes <= pageSize);
                }
                finally
                {
                    root.Return();
                }

                using var probe = new EventBatchData(MakeColumns(rowCount - 1));
                await tree.RMWNoResult(new ColumnRowReference { referenceBatch = probe, RowIndex = 0 }, default,
                    static (input, current, found) => (default, GenericWriteOperation.None));
                var finalRoot = (InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
                try
                {
                    Assert.True(finalRoot.keys.Count <= 16 || finalRoot.GetByteSize() <= pageSize,
                        $"Completed root has {finalRoot.keys.Count} separators and {finalRoot.GetByteSize()} bytes for a {pageSize}-byte page; source estimate was {sourceBytes}.");
                }
                finally
                {
                    finalRoot.Return();
                }

                // The pages stay: no write merges them again
                int depth = tree.m_stateClient.Metadata!.Depth;
                long nextPage = tree.m_stateClient.GetNewPageId();
                var keysBefore = await ChildKeys();
                int containersBefore = serializer.CreatedContainers;
                Assert.True(containersBefore > 0);
                for (int n = 0; n < 20; n++)
                {
                    await tree.RMWNoResult(new ColumnRowReference { referenceBatch = probe, RowIndex = 0 }, default,
                        static (input, current, found) => (default, GenericWriteOperation.None));
                    Assert.Equal(depth, tree.m_stateClient.Metadata!.Depth);
                }
                Assert.Equal(nextPage + 1, tree.m_stateClient.GetNewPageId());
                // Refused candidates must not be built again
                Assert.Equal(containersBefore, serializer.CreatedContainers);
                // A refused merge is not tried again: same containers
                var keysAfter = await ChildKeys();
                Assert.Equal(keysBefore.Count, keysAfter.Count);
                for (int c = 0; c < keysBefore.Count; c++)
                {
                    Assert.Same(keysBefore[c], keysAfter[c]);
                }

                async Task<List<object>> ChildKeys()
                {
                    var current = (InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
                    try
                    {
                        var keys = new List<object>();
                        for (int i = 0; i < current.children.Count; i++)
                        {
                            var child = (InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer>)(await tree.m_stateClient.GetValue(current.children[i]))!;
                            keys.Add(child.keys);
                            child.Return();
                        }
                        return keys;
                    }
                    finally
                    {
                        current.Return();
                    }
                }
                for (int i = 0; i < rowCount; i++)
                {
                    using var row = new EventBatchData(MakeColumns(i));
                    var (found, value) = await tree.GetValue(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                    Assert.True(found, $"row {i}");
                    Assert.Equal((i, 0L, 0L, 0L), value);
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

        private readonly struct OverwriteTupleMutator : IRowMutator<ColumnRowReference, (long, long, long, long)>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in (long, long, long, long) existingData, ref (long, long, long, long) incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        [Fact]
        public async Task RefusedInternalMergeSplitBackKeepsBothHalvesWithinPageSize()
        {
            const int pageSize = 32768;
            const int integerColumns = 240;
            const int columnCount = integerColumns + 1;
            string directory = $"./data/temp/refused_merge_splitback_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("refused_merge_splitback");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 10000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "refused_merge_splitback", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var tree = (BPlusTree<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer, PrimitiveListValueContainer<(long, long, long, long)>>)
                    await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer, PrimitiveListValueContainer<(long, long, long, long)>>
                    {
                        Comparer = new MergeJoinInsertComparer(Enumerable.Range(0, integerColumns).ToList(), columnCount),
                        SeparatorMode = SeparatorMode.Truncated,
                        KeySerializer = new ColumnSeparatorStoreSerializer(columnCount, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<(long, long, long, long)>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = pageSize
                    });

                IColumn[] MakeColumns(int index)
                {
                    var columns = new IColumn[columnCount];
                    for (int c = 0; c < columnCount; c++)
                    {
                        columns[c] = new Column(GlobalMemoryManager.Instance);
                        if (c < integerColumns - 1)
                        {
                            columns[c].Add(new Int64Value(index < 72 ? -(1L << 40) : 0));
                        }
                        else if (c == integerColumns - 1)
                        {
                            columns[c].Add(new Int64Value(index < 72 ? index : index - 72));
                        }
                        else
                        {
                            columns[c].Add(new StringValue(new string('k', 2500)));
                        }
                    }
                    return columns;
                }

                for (int i = 0; i < 144; i++)
                {
                    using var row = new EventBatchData(MakeColumns(i));
                    await tree.Upsert(new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, (i, 0, 0, 0));
                }

                // Grow the narrow right page in bulk, still under a third
                int extraCount = 260;
                var batchCols = new IColumn[columnCount];
                for (int c = 0; c < columnCount; c++)
                {
                    batchCols[c] = new Column(GlobalMemoryManager.Instance);
                }
                var batchRefs = new ColumnRowReference[extraCount];
                var batchVals = new (long, long, long, long)[extraCount];
                using (var batch = new EventBatchData(batchCols))
                {
                    for (int j = 0; j < extraCount; j++)
                    {
                        int idx = 144 + j;
                        for (int c = 0; c < integerColumns - 1; c++)
                        {
                            batchCols[c].Add(new Int64Value(0));
                        }
                        batchCols[integerColumns - 1].Add(new Int64Value(idx - 72));
                        batchCols[integerColumns].Add(new StringValue(new string('k', 2500)));
                        batchRefs[j] = new ColumnRowReference { referenceBatch = batch, RowIndex = j };
                        batchVals[j] = (idx, 0, 0, 0);
                    }
                    await tree.CreateBulkInserter().ApplyBatch(batchRefs, batchVals, extraCount, new OverwriteTupleMutator(), batch.GetByteSize() + extraCount * 32);
                }

                // The parts fit one page by their sum
                var rootBefore = (InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer>)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
                try
                {
                    Assert.Equal(1, rootBefore.keys.Count);
                    var leftBefore = (InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer>)(await tree.m_stateClient.GetValue(rootBefore.children[0]))!;
                    var rightBefore = (InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer>)(await tree.m_stateClient.GetValue(rootBefore.children[1]))!;
                    try
                    {
                        Assert.True(leftBefore.GetByteSize() < pageSize / 2, $"left={leftBefore.GetByteSize()}");
                        Assert.True(rightBefore.GetByteSize() <= pageSize / 3, $"right={rightBefore.GetByteSize()}, keys={rightBefore.keys.Count}");
                        Assert.True(leftBefore.GetByteSize() + rightBefore.GetByteSize() + rootBefore.keys.GetByteSize(0, 0) <= pageSize);
                        Assert.True(leftBefore.keys.Count + rightBefore.keys.Count + 1 >= 35, $"combined={leftBefore.keys.Count + rightBefore.keys.Count + 1}");
                    }
                    finally
                    {
                        leftBefore.Return();
                        rightBefore.Return();
                    }
                }
                finally
                {
                    rootBefore.Return();
                }

                // Both pages fit before this write
                using var probe = new EventBatchData(MakeColumns(144 + extraCount - 1));
                await tree.RMWNoResult(new ColumnRowReference { referenceBatch = probe, RowIndex = 0 }, default,
                    static (input, current, found) => (default, GenericWriteOperation.None));

                // Every internal page fits, or has 16 keys at most
                var pending = new Queue<long>();
                pending.Enqueue(tree.m_stateClient.Metadata!.Root);
                while (pending.Count > 0)
                {
                    var node = (await tree.m_stateClient.GetValue(pending.Dequeue()))!;
                    try
                    {
                        if (node is InternalNode<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer> inner)
                        {
                            Assert.True(inner.keys.Count <= 16 || inner.GetByteSize() <= pageSize,
                                $"Internal node {inner.Id} has {inner.keys.Count} separators and {inner.GetByteSize()} bytes for a {pageSize}-byte page.");
                            for (int i = 0; i < inner.children.Count; i++)
                            {
                                pending.Enqueue(inner.children[i]);
                            }
                        }
                    }
                    finally
                    {
                        node.Return();
                    }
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
        [InlineData(1024, 80, 2048, SeparatorMode.Truncated)]
        [InlineData(32768, 3500, 65536, SeparatorMode.Truncated)]
        [InlineData(1024, 80, 2048, SeparatorMode.FullKeys)]
        [InlineData(32768, 3500, 65536, SeparatorMode.FullKeys)]
        public Task InternalMergePricesItsParentSeparator(int pageSize, int normalLength, int giantLength, SeparatorMode mode)
        {
            return MergeTheInternalPages(pageSize, normalLength, giantLength, mode, lastChild: false);
        }

        // The last child takes from its left sibling
        [Theory]
        [InlineData(1024, 80, 2048, SeparatorMode.Truncated)]
        [InlineData(32768, 3500, 65536, SeparatorMode.Truncated)]
        [InlineData(1024, 80, 2048, SeparatorMode.FullKeys)]
        [InlineData(32768, 3500, 65536, SeparatorMode.FullKeys)]
        public Task InternalMergeIntoTheLeftSiblingPricesItsParentSeparator(int pageSize, int normalLength, int giantLength, SeparatorMode mode)
        {
            return MergeTheInternalPages(pageSize, normalLength, giantLength, mode, lastChild: true);
        }

        private static async Task MergeTheInternalPages(int pageSize, int normalLength, int giantLength, SeparatorMode mode, bool lastChild)
        {
            string directory = $"./data/temp/truncated_merge_size_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("truncated_merge_size");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 10000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "truncated_merge_size", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 3);
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = comparer,
                        SeparatorMode = mode,
                        // The pages below are laid out by splits in half
                        InOrderSplits = false,
                        KeySerializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = pageSize
                    });

                // Small prefixes surround one large full separator
                for (int l = 0; l < 18; l++)
                {
                    for (int r = 0; r < 8; r++)
                    {
                        var columns = new IColumn[]
                        {
                            new Column(GlobalMemoryManager.Instance),
                            new Column(GlobalMemoryManager.Instance),
                            new Column(GlobalMemoryManager.Instance)
                        };
                        using var row = new EventBatchData(columns);
                        columns[0].Add(new Int64Value(0));
                        columns[1].Add(new Int64Value(l < 9 ? l : l - 1));
                        string suffix = l == 8 && r == 7
                            ? new string('z', giantLength) + "a"
                            : l == 9 ? new string('z', giantLength) + (char)('b' + r) : new string('k', normalLength) + r;
                        columns[2].Add(new StringValue(suffix));
                        await tree.Upsert(new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, l * 8 + r);
                    }
                }
                Assert.Equal(2, tree.m_stateClient.Metadata!.Depth);
                var previousRoot = tree.m_stateClient.Metadata.Root;
                var root = (ColumnInner)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata.Root))!;
                ColumnRowReference first;
                var firstLeaf = (ColumnLeaf)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata.Left))!;
                try
                {
                    first = firstLeaf.keys.Get(0);
                    Assert.Equal(8, firstLeaf.keys.Count);
                    Assert.True(firstLeaf.GetByteSize() > pageSize / 3);
                    Assert.Equal(1, root.keys.Count);
                    if (mode == SeparatorMode.Truncated)
                    {
                        Assert.Equal(3, root.keys.SeparatorLengths!.GetLength(0));
                    }
                    for (int i = 0; i < root.children.Count; i++)
                    {
                        var child = (ColumnInner)(await tree.m_stateClient.GetValue(root.children[i]))!;
                        try
                        {
                            Assert.Equal(8, child.keys.Count);
                            if (mode == SeparatorMode.Truncated)
                            {
                                Assert.True(child.GetByteSize() <= pageSize / 3);
                            }
                        }
                        finally
                        {
                            child.Return();
                        }
                    }
                    if (lastChild)
                    {
                        // A write in the last leaf underflows the last child
                        var lastColumns = new IColumn[]
                        {
                            new Column(GlobalMemoryManager.Instance),
                            new Column(GlobalMemoryManager.Instance),
                            new Column(GlobalMemoryManager.Instance)
                        };
                        using var lastRow = new EventBatchData(lastColumns);
                        lastColumns[0].Add(new Int64Value(0));
                        lastColumns[1].Add(new Int64Value(16));
                        lastColumns[2].Add(new StringValue(new string('k', normalLength) + 7));
                        var (operation, found) = await tree.RMW(new ColumnRowReference { referenceBatch = lastRow, RowIndex = 0 }, default, static (input, current, found) => (current, GenericWriteOperation.None));
                        Assert.Equal(17 * 8 + 7, found);
                    }
                    else
                    {
                        await tree.RMWNoResult(first, default, static (input, current, found) => (default, GenericWriteOperation.None));
                    }
                }
                finally
                {
                    firstLeaf.Return();
                    root.Return();
                }

                if (mode == SeparatorMode.FullKeys)
                {
                    Assert.Equal(previousRoot, tree.m_stateClient.Metadata!.Root);
                    Assert.Equal(2, tree.m_stateClient.Metadata.Depth);
                }
                var finalRoot = (ColumnInner)(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root))!;
                try
                {
                    Assert.True(finalRoot.keys.Count <= 16 || finalRoot.GetByteSize() <= pageSize,
                        $"Completed root has {finalRoot.keys.Count} separators and {finalRoot.GetByteSize()} bytes for a {pageSize}-byte page.");
                }
                finally
                {
                    finalRoot.Return();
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
    }
}
