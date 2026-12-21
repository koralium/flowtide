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
using ColumnInner = FlowtideDotNet.Storage.Tree.Internal.InternalNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, long, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer>;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, long, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<long>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // A widened merge is refused, then keys move instead
    public class ColumnInternalRefusedMergeMemoTests
    {
        private const int Columns = 16;
        private const int WideColumns = 4;
        private const int PageSize = 2048;

        private sealed class CountingSerializer() : ColumnStoreSerializer(Columns, GlobalMemoryManager.Instance),
            IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
        {
            public int CreatedContainers { get; private set; }

            ColumnKeyStorageContainer IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>.CreateEmpty()
            {
                CreatedContainers++;
                return base.CreateEmpty();
            }
        }

        private static EventBatchData Row(long number, bool wide)
        {
            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
                columns[c].Add(new Int64Value(c == 0 ? (wide ? 0 : 1) : c == Columns - 1 ? number : wide && c <= WideColumns ? 1L << 40 : 1));
            }
            return new EventBatchData(columns);
        }

        private static ColumnInner Page(ColumnStoreSerializer serializer, long id, long first, int count, bool wide)
        {
            var page = new ColumnInner(id, serializer.CreateEmpty(), GlobalMemoryManager.Instance);
            for (int i = 0; i < count; i++)
            {
                using var row = Row(first + i, wide);
                page.keys.Add(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                page.children.Add(id * 1000 + i);
            }
            page.children.Add(id * 1000 + count);
            return page;
        }

        // Measured and refused once, the pair is not rebuilt
        [Fact]
        public async Task ARefusedMergeIsNotBuiltAgainAfterTheMoveThatFollows()
        {
            string directory = $"./data/temp/internal_refused_merge_memo_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("internal_refused_merge_memo");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "internal_refused_merge_memo", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var serializer = new CountingSerializer();
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, long, ColumnKeyStorageContainer, PrimitiveListValueContainer<long>>
                    {
                        Comparer = new MergeJoinInsertComparer(Enumerable.Range(0, Columns).ToList(), Columns),
                        KeySerializer = serializer,
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = PageSize
                    });

                // Three wide keys beside thirty-four narrow ones
                using var left = Page(serializer, 1, 0, 3, wide: true);
                using var parent = Page(serializer, 3, 500, 1, wide: true);
                using var right = Page(serializer, 2, 1000, 34, wide: false);
                Assert.True(left.GetByteSize() <= tree.byteMinSize);
                Assert.True(MergeMayFit(left, right, parent), Sizes(left, right));

                // The summed merge fits, the measured one does not
                tree.RebalanceInternalNodes(left, right, parent, 0, neighbour: right);
                Assert.Equal(1, parent.keys.Count);
                Assert.NotEqual(3, left.keys.Count);
                Assert.True(MergeMayFit(left, right, parent), $"the move left no summed fit: {Sizes(left, right)}");

                // Neither the merge nor a move is built again
                var leftKeys = left.keys;
                var rightKeys = right.keys;
                int created = serializer.CreatedContainers;
                for (int n = 0; n < 3; n++)
                {
                    tree.RebalanceInternalNodes(left, right, parent, 0, neighbour: right);
                }
                Assert.True(created == serializer.CreatedContainers, $"{serializer.CreatedContainers - created} containers built again: {Sizes(left, right)}");
                Assert.Same(leftKeys, left.keys);
                Assert.Same(rightKeys, right.keys);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        private static bool MergeMayFit(ColumnInner left, ColumnInner right, ColumnInner parent)
        {
            return right.GetByteSize() < PageSize / 2 && left.GetByteSize() + right.GetByteSize() + parent.keys.GetByteSize(0, 0) <= PageSize;
        }

        private static string Sizes(ColumnInner left, ColumnInner right)
        {
            return $"left {left.keys.Count} keys/{left.GetByteSize()} B, right {right.keys.Count}/{right.GetByteSize()} B";
        }
    }
}
