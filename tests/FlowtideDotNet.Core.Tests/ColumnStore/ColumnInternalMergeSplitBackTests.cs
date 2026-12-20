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
using Xunit.Abstractions;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using ColumnLeaf = FlowtideDotNet.Storage.Tree.Internal.LeafNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;
using ColumnInner = FlowtideDotNet.Storage.Tree.Internal.InternalNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnInternalMergeSplitBackTests
    {
        private readonly ITestOutputHelper _output;

        public ColumnInternalMergeSplitBackTests(ITestOutputHelper output)
        {
            _output = output;
        }

        // A narrow page underflows next to a wide one
        [Theory]
        [InlineData(4096, 16, 50, 14)]
        [InlineData(2048, 16, 26, 7)]
        public async Task AMergeSplitBackLeavesNoPageOverItsSize(int pageSize, int columns, int narrowKeys, int wideKeys)
        {
            string directory = $"./data/temp/merge_split_back_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
                using var meter = new Meter("merge_split_back");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 10000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "merge_split_back", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                var serializer = new ColumnSeparatorStoreSerializer(columns, GlobalMemoryManager.Instance);
                var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                    new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
                    {
                        Comparer = new MergeJoinInsertComparer(Enumerable.Range(0, columns).ToList(), columns),
                        SeparatorMode = SeparatorMode.FullKeys,
                        KeySerializer = serializer,
                        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance,
                        UseByteBasedPageSizes = true,
                        PageSizeBytes = pageSize
                    });

                // Small values are stored narrow, 1 << 40 widens every column
                EventBatchData Row(long first, long last)
                {
                    var cols = new IColumn[columns];
                    for (int c = 0; c < columns; c++)
                    {
                        cols[c] = new Column(GlobalMemoryManager.Instance);
                        cols[c].Add(new Int64Value(c == columns - 1 ? last : first));
                    }
                    return new EventBatchData(cols);
                }
                void AddKey(ColumnKeyStorageContainer keys, long first, long last)
                {
                    using var batch = Row(first, last);
                    keys.Add(new ColumnRowReference { referenceBatch = batch, RowIndex = 0 });
                }

                // Hand-built: root over a narrow page and a wide page
                var rows = new List<(long First, long Last)>();
                for (int k = 0; k <= narrowKeys; k++)
                {
                    rows.Add((0, 2 * k));
                }
                for (int m = 0; m <= wideKeys; m++)
                {
                    rows.Add((1L << 40, 2 * m));
                }
                var leafIds = rows.Select(_ => tree.m_stateClient.GetNewPageId()).ToList();
                for (int i = 0; i < rows.Count; i++)
                {
                    var leaf = new ColumnLeaf(leafIds[i], serializer.CreateEmpty(), new PrimitiveListValueContainer<int>(GlobalMemoryManager.Instance));
                    AddKey(leaf.keys, rows[i].First, rows[i].Last);
                    leaf.values.Insert(0, i);
                    leaf.next = i + 1 < rows.Count ? leafIds[i + 1] : 0;
                    tree.m_stateClient.AddOrUpdate(leaf.Id, leaf);
                }
                var narrow = new ColumnInner(tree.m_stateClient.GetNewPageId(), tree.NewInternalKeys(), GlobalMemoryManager.Instance);
                for (int k = 0; k < narrowKeys; k++)
                {
                    AddKey(narrow.keys, 0, 2 * k);
                }
                for (int k = 0; k <= narrowKeys; k++)
                {
                    narrow.children.Add(leafIds[k]);
                }
                var wide = new ColumnInner(tree.m_stateClient.GetNewPageId(), tree.NewInternalKeys(), GlobalMemoryManager.Instance);
                for (int m = 0; m < wideKeys; m++)
                {
                    AddKey(wide.keys, 1L << 40, 2 * m);
                }
                for (int m = 0; m <= wideKeys; m++)
                {
                    wide.children.Add(leafIds[narrowKeys + 1 + m]);
                }
                var root = new ColumnInner(tree.m_stateClient.GetNewPageId(), tree.NewInternalKeys(), GlobalMemoryManager.Instance);
                AddKey(root.keys, 0, 2 * narrowKeys);
                root.children.Add(narrow.Id);
                root.children.Add(wide.Id);
                _output.WriteLine($"narrow {narrow.keys.Count} keys {narrow.GetByteSize()} B, wide {wide.keys.Count} keys {wide.GetByteSize()} B, page {pageSize}");
                tree.m_stateClient.AddOrUpdate(narrow.Id, narrow);
                tree.m_stateClient.AddOrUpdate(wide.Id, wide);
                tree.m_stateClient.AddOrUpdate(root.Id, root);
                tree.m_stateClient.Metadata = BPlusTreeMetadata.Create(tree.m_stateClient.Metadata!.BucketLength, root.Id, leafIds[0], pageSize, new List<long>(), new List<long>(), 2);

                // One write through the narrow page
                using (var probe = Row(0, 2))
                {
                    await tree.RMWNoResult(new ColumnRowReference { referenceBatch = probe, RowIndex = 0 }, default,
                        static (input, current, found) => (default, GenericWriteOperation.None));
                }

                var oversized = new List<string>();
                var pending = new Queue<long>();
                pending.Enqueue(tree.m_stateClient.Metadata!.Root);
                while (pending.Count > 0)
                {
                    var node = await tree.m_stateClient.GetValue(pending.Dequeue());
                    if (node is ColumnInner inner)
                    {
                        _output.WriteLine($"internal page {inner.Id}: {inner.keys.Count} keys, {inner.GetByteSize()} B");
                        if (inner.keys.Count > 16 && inner.GetByteSize() > pageSize)
                        {
                            oversized.Add($"page {inner.Id}: {inner.keys.Count} keys, {inner.GetByteSize()} B on a {pageSize}-byte page");
                        }
                        for (int i = 0; i < inner.children.Count; i++)
                        {
                            pending.Enqueue(inner.children[i]);
                        }
                    }
                    (node as BaseNode<ColumnRowReference, ColumnKeyStorageContainer>)?.Return();
                }
                Assert.True(oversized.Count == 0, string.Join("; ", oversized));

                for (int i = 0; i < rows.Count; i++)
                {
                    using var row = Row(rows[i].First, rows[i].Last);
                    var (found, value) = await tree.GetValue(new ColumnRowReference { referenceBatch = row, RowIndex = 0 });
                    Assert.True(found, $"row {i}");
                    Assert.Equal(i, value);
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
