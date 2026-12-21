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
using System.Reflection;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using ColumnInner = FlowtideDotNet.Storage.Tree.Internal.InternalNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorWidenedMergeOutputTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RejectedMergeLeavesBothOutputsWithinTheirPageLimit(bool wideLeft)
    {
        const int pageSize = 32768;
        const int positions = 240;
        string directory = $"./data/temp/widened_merge_outputs_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            using var meter = new Meter("widened_merge_outputs");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 10000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "widened_merge_outputs", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var serializer = new ColumnSeparatorStoreSerializer(positions, GlobalMemoryManager.Instance);
            var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                {
                    Comparer = new MergeJoinInsertComparer(Enumerable.Range(0, positions).ToList(), positions),
                    SeparatorMode = SeparatorMode.Truncated,
                    KeySerializer = serializer,
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = pageSize
                });

            using var left = new ColumnInner(101, serializer.CreateEmptyInternal(), GlobalMemoryManager.Instance);
            using var right = new ColumnInner(102, serializer.CreateEmptyInternal(), GlobalMemoryManager.Instance);
            using var parent = new ColumnInner(103, serializer.CreateEmptyInternal(), GlobalMemoryManager.Instance);
            int leftCount = wideLeft ? 8 : 32;
            int rightCount = wideLeft ? 32 : 8;
            using var leftRows = MakeRows(leftCount, wideLeft ? -(1L << 40) : 0);
            using var rightRows = MakeRows(rightCount, wideLeft ? 0 : 1L << 40);
            for (int i = 0; i < leftCount; i++)
            {
                left.keys.Add(new ColumnRowReference { referenceBatch = leftRows, RowIndex = i });
                left.children.Add(1000 + i);
            }
            left.children.Add(1000 + leftCount);
            for (int i = 0; i < rightCount; i++)
            {
                right.keys.Add(new ColumnRowReference { referenceBatch = rightRows, RowIndex = i });
                right.children.Add(2000 + i);
            }
            right.children.Add(2000 + rightCount);
            var leftMax = new ColumnRowReference { referenceBatch = leftRows, RowIndex = leftCount - 1 };
            var rightMin = new ColumnRowReference { referenceBatch = rightRows, RowIndex = 0 };
            tree.InsertBoundary(ref parent.keys, 0, in leftMax, in rightMin);
            parent.children.Add(left.Id);
            parent.children.Add(right.Id);

            int originalLeftBytes = left.GetByteSize();
            int originalRightBytes = right.GetByteSize();
            int separatorBytes = parent.keys.GetByteSize(0, 0);
            Assert.True(Math.Min(originalLeftBytes, originalRightBytes) <= pageSize / 3);
            Assert.True(Math.Max(originalLeftBytes, originalRightBytes) < pageSize / 2);
            Assert.True(originalLeftBytes + originalRightBytes + separatorBytes < pageSize);
            tree.RebalanceInternalNodes(left, right, parent, 0, neighbour: originalLeftBytes > originalRightBytes ? left : right);

            // No key or child is lost, whatever was decided
            Assert.Equal(leftCount + rightCount + 1, left.keys.Count + parent.keys.Count + right.keys.Count);
            Assert.Equal(left.keys.Count + 1, left.children.Count);
            Assert.Equal(right.keys.Count + 1, right.children.Count);
            string trace = $"Before: left {leftCount} separators/{originalLeftBytes} B, right {rightCount} separators/{originalRightBytes} B, parent {separatorBytes} B. " +
                $"After: left {left.keys.Count} separators/{left.GetByteSize()} B, right {right.keys.Count} separators/{right.GetByteSize()} B, page {pageSize} B.";
            Assert.True(left.keys.Count <= 16 || left.GetByteSize() <= pageSize, trace);
            Assert.True(right.keys.Count <= 16 || right.GetByteSize() <= pageSize, trace);
        }
        finally
        {
            if (Directory.Exists(directory)) Directory.Delete(directory, true);
        }

        static EventBatchData MakeRows(int count, long prefix)
        {
            var columns = new IColumn[positions];
            for (int c = 0; c < positions; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < count; i++)
                    columns[c].Add(new Int64Value(c == positions - 1 ? i : prefix));
            }
            return new EventBatchData(columns);
        }
    }
}
