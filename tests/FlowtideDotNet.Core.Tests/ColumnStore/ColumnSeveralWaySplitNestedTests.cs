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

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnSeveralWaySplitNestedTests
    {
        private readonly struct SetMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                return GenericWriteOperation.Upsert;
            }
        }

        [Theory]
        [InlineData(64, 512, 34, 8, 912)]
        [InlineData(1989, 32768, 996, 13, 65439)]
        public async Task AChosenBulkCutPricesEveryNestedValidityBitmap(int count, int pageSize, int edge, int fieldCount, int expectedTotalBytes)
        {
            string directory = $"./data/temp/several_way_nested_bitmap_{Guid.NewGuid():N}";
            try
            {
                using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                using var meter = new Meter("several_way_nested_bitmap");
                using var manager = new StateManagerSync<object>(new StateManagerOptions
                {
                    CachePageCount = 1000000,
                    PersistentStorage = storage,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
                }, NullLoggerFactory.Instance, meter, "several_way_nested_bitmap", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();

                var columns = new IColumn[]
                {
                    new Column(GlobalMemoryManager.Instance),
                    new Column(GlobalMemoryManager.Instance)
                };
                using var batch = new EventBatchData(columns);
                var header = StructHeader.Create(Enumerable.Range(0, fieldCount).Select(i => $"f{i}").ToArray());
                for (int i = 0; i < count; i++)
                {
                    columns[0].Add(new Int64Value(i < edge ? 0 : 1));
                    columns[1].Add(new StructValue(header, Enumerable.Repeat<IDataValue>(new Int64Value(i), fieldCount).ToArray()));
                }
                var keys = Enumerable.Range(0, count).Select(i => new ColumnRowReference
                {
                    referenceBatch = batch,
                    RowIndex = i
                }).ToArray();
                int totalBytes = batch.GetByteSize() + count * sizeof(int);
                Assert.Equal(expectedTotalBytes, totalBytes);

                foreach (bool cutChoice in new[] { false, true })
                {
                    var tree = (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree($"tree_{cutChoice}",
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
                    await tree.CreateBulkInserter().ApplyBatch(keys, Enumerable.Repeat(1, count).ToArray(), count, new SetMutator(), totalBytes);

                    var pending = new Stack<long>();
                    var leaves = new List<(int rows, int bytes)>();
                    var found = new List<long>();
                    pending.Push(tree.m_stateClient.Metadata!.Root);
                    while (pending.Count > 0)
                    {
                        var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                        if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                        {
                            for (int i = inner.children.Count - 1; i >= 0; i--)
                            {
                                pending.Push(inner.children[i]);
                            }
                        }
                        else
                        {
                            var leaf = (LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)node;
                            leaves.Add((leaf.keys.Count, leaf.GetByteSize()));
                            for (int i = 0; i < leaf.keys.Count; i++)
                            {
                                var row = leaf.keys.Get(i);
                                found.Add(row.referenceBatch.Columns[0].GetValueAt(row.RowIndex, default).AsLong);
                                var structure = row.referenceBatch.Columns[1].GetValueAt(row.RowIndex, default).AsStruct;
                                for (int field = 0; field < fieldCount; field++)
                                {
                                    found.Add(structure.GetAt(field).AsLong);
                                }
                                found.Add(leaf.values.Get(i));
                            }
                        }
                        node.Return();
                    }
                    Assert.Equal(count, leaves.Sum(x => x.rows));
                    Assert.Equal(Enumerable.Range(0, count).SelectMany(i =>
                        new[] { (long)(i < edge ? 0 : 1) }.Concat(Enumerable.Repeat((long)i, fieldCount)).Append(1L)), found);
                    Assert.Equal(2, leaves.Count);
                    Assert.True(leaves.All(x => x.rows >= 8 && x.bytes <= pageSize),
                        $"cutChoice={cutChoice}: {string.Join(", ", leaves.Select(x => $"{x.rows} rows/{x.bytes} bytes"))}");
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
