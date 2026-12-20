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
    // Beside narrow keys, wide ones make a move too large
    public class ColumnInternalRebalanceFallbackTests
    {
        private const int Columns = 16;
        private const int PageSize = 2048;

        private static EventBatchData Row(long number, bool wide)
        {
            var columns = new IColumn[Columns];
            for (int c = 0; c < Columns; c++)
            {
                columns[c] = new Column(GlobalMemoryManager.Instance);
                columns[c].Add(new Int64Value(c == 0 ? (wide ? 0 : 1) : c == Columns - 1 ? number : wide ? 1L << 40 : 1));
            }
            return new EventBatchData(columns);
        }

        private static async Task Run(Func<ColumnTree, ColumnStoreSerializer, Task> body)
        {
            string directory = $"./data/temp/internal_rebalance_fallback_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("internal_rebalance_fallback");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "internal_rebalance_fallback", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var serializer = new ColumnStoreSerializer(Columns, GlobalMemoryManager.Instance);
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
                await body(tree, serializer);
            }
            finally
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        private static ColumnInner Page(ColumnStoreSerializer serializer, long id, long first, int count, bool wide)
        {
            var page = new ColumnInner(id, serializer.CreateEmpty(), GlobalMemoryManager.Instance);
            for (int i = 0; i < count; i++)
            {
                using var row = Row(first + i, wide);
                page.keys.Add(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                page.children.Add(id * 100 + i);
            }
            page.children.Add(id * 100 + count);
            return page;
        }

        // Two wide keys cannot stay alone beside sixty narrow ones
        [Fact]
        public Task APageUnderFourKeysIsGivenEightWhenAMoveByBytesDoesNotFit() => Run((tree, serializer) =>
        {
            using var left = Page(serializer, 1, 0, 2, wide: true);
            using var right = Page(serializer, 2, 100, 60, wide: false);
            using var parent = Page(serializer, 3, 50, 1, wide: true);
            Assert.True(right.GetByteSize() >= PageSize / 2 && right.GetByteSize() <= PageSize, $"right {right.GetByteSize()} B");

            tree.RebalanceInternalNodes(left, right, parent, 0, neighbour: right);

            string pages = $"left {left.keys.Count} keys/{left.GetByteSize()} B, right {right.keys.Count}/{right.GetByteSize()} B";
            Assert.True(left.keys.Count >= 4, pages);
            Assert.True(left.keys.Count <= 16 || left.GetByteSize() <= PageSize, pages);
            Assert.True(right.keys.Count <= 16 || right.GetByteSize() <= PageSize, pages);
            Assert.Equal(63, left.keys.Count + parent.keys.Count + right.keys.Count);
            Assert.Equal(left.keys.Count + 1, left.children.Count);
            Assert.Equal(right.keys.Count + 1, right.children.Count);
            return Task.CompletedTask;
        });

        // The pair is not built again while both sizes hold
        [Fact]
        public Task APairThatStaysIsNotTriedAgainWhileBothSizesHold() => Run((tree, serializer) =>
        {
            using var left = Page(serializer, 1, 0, 5, wide: true);
            using var right = Page(serializer, 2, 100, 60, wide: false);
            using var parent = Page(serializer, 3, 50, 1, wide: true);
            var leftKeys = left.keys;
            var rightKeys = right.keys;

            tree.RebalanceInternalNodes(left, right, parent, 0, neighbour: right);
            string pages = $"left {left.keys.Count} keys/{left.GetByteSize()} B, right {right.keys.Count}/{right.GetByteSize()} B";
            Assert.True(ReferenceEquals(leftKeys, left.keys) && ReferenceEquals(rightKeys, right.keys), $"the pair moved: {pages}");

            // A larger page would merge; the pair is remembered
            var metadata = tree.m_stateClient.Metadata!;
            tree.m_stateClient.Metadata = BPlusTreeMetadata.Create(metadata.BucketLength, metadata.Root, metadata.Left, 4 * PageSize, metadata.KeyMetadataPages, metadata.ValueMetadataPages, metadata.Depth);
            tree.RebalanceInternalNodes(left, right, parent, 0, neighbour: right);
            Assert.Equal(1, parent.keys.Count);
            Assert.Same(leftKeys, left.keys);
            Assert.Same(rightKeys, right.keys);
            return Task.CompletedTask;
        });
    }
}
