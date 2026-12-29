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

public class ColumnSeparatorCutPieceTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AChosenLeafCutChecksTheStandaloneRightPiece(bool cutChoice)
    {
        const int pageSize = 232;
        string directory = $"./data/temp/cut_standalone_right_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("cut_standalone_right");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "cut_standalone_right", GlobalMemoryManager.Instance);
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
            for (int i = 0; i < 72; i++)
            {
                batch.Columns[0].Add(new Int64Value(i < 35 ? 0 : 1));
                batch.Columns[1].Add(new Int64Value(i));
                child.keys.Add(new ColumnRowReference { referenceBatch = batch, RowIndex = i });
                child.values.Insert(i, 1);
            }
            int totalBytes = child.GetByteSize();
            Assert.Equal(456, totalBytes);
            Assert.Equal(pageSize, child.GetByteSize(0, 35));
            Assert.Equal(pageSize, child.GetByteSize(36, 71));
            Assert.InRange(child.GetByteSize(0, 34), totalBytes - pageSize, pageSize);
            Assert.Equal(238, child.GetByteSize(35, 71));

            var split = typeof(ColumnTree).GetMethod("SplitLeafNodeBasedOnBytes", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            using var right = (ColumnLeaf)split.Invoke(tree, new object[] { parent, 0, child, totalBytes, false })!;

            Assert.Equal(72, child.keys.Count + right.keys.Count);
            Assert.True(child.GetByteSize() <= pageSize && right.GetByteSize() <= pageSize,
                $"cutChoice={cutChoice}: left {child.keys.Count}/{child.GetByteSize()}, right {right.keys.Count}/{right.GetByteSize()}; pageSize={pageSize}");
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }
    }
}
