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
using BulkTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, (long, long, long, long), FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<(long, long, long, long)>>;
using BulkInner = FlowtideDotNet.Storage.Tree.Internal.InternalNode<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, (long, long, long, long), FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorBulkWidenedMergeTests(ITestOutputHelper output)
{
    private const int PageBytes = 32768;
    private const int IntegerColumns = 240;

    [Theory]
    [InlineData(224)]
    [InlineData(288)]
    [InlineData(352)]
    public async Task InternalMergeAfterBulkGrowthKeepsBothPagesWithinTheirSize(int batchCount)
    {
        string directory = $"./data/temp/bulk_merge_width_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            using var meter = new Meter("bulk_merge_width");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 10000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "bulk_merge_width", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (BulkTree)await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<ColumnRowReference, (long, long, long, long), ColumnKeyStorageContainer, PrimitiveListValueContainer<(long, long, long, long)>>
                {
                    Comparer = new MergeJoinInsertComparer(Enumerable.Range(0, IntegerColumns).ToList(), IntegerColumns + 1),
                    SeparatorMode = SeparatorMode.Truncated,
                    KeySerializer = new ColumnSeparatorStoreSerializer(IntegerColumns + 1, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<(long, long, long, long)>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance,
                    UseByteBasedPageSizes = true,
                    PageSizeBytes = PageBytes
                });

            for (int i = 0; i < 144; i++)
            {
                using var row = Rows(i, 1);
                await tree.Upsert(new ColumnRowReference { referenceBatch = row, RowIndex = 0 }, (i, 0, 0, 0));
            }
            Assert.Equal(2, tree.m_stateClient.Metadata!.Depth);

            using (var batch = Rows(144, batchCount))
            {
                var keys = Enumerable.Range(0, batchCount).Select(i => new ColumnRowReference { referenceBatch = batch, RowIndex = i }).ToArray();
                var values = Enumerable.Range(144, batchCount).Select(i => ((long)i, 0L, 0L, 0L)).ToArray();
                await tree.CreateBulkInserter().ApplyBatch(keys, values, keys.Length, new SetMutator(), batch.GetByteSize() + batchCount * 32);
            }

            var before = await InternalPages(tree);
            output.WriteLine("Before: " + string.Join("; ", before.Select(p => $"page {p.Id}: {p.Keys} keys, {p.Bytes} bytes")));
            Assert.All(before, p => Assert.True(p.Keys <= 16 || p.Bytes <= PageBytes));

            using var probe = Rows(144 + batchCount - 1, 1);
            await tree.RMWNoResult(new ColumnRowReference { referenceBatch = probe, RowIndex = 0 }, default,
                static (input, current, found) => (default, GenericWriteOperation.None));

            var after = await InternalPages(tree);
            output.WriteLine("After: " + string.Join("; ", after.Select(p => $"page {p.Id}: {p.Keys} keys, {p.Bytes} bytes")));
            Assert.All(after, p => Assert.True(p.Keys <= 16 || p.Bytes <= PageBytes,
                $"Completed page {p.Id} has {p.Keys} keys and {p.Bytes} bytes on a {PageBytes}-byte page."));
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static EventBatchData Rows(int first, int count)
    {
        var columns = new IColumn[IntegerColumns + 1];
        for (int c = 0; c < columns.Length; c++)
        {
            columns[c] = new Column(GlobalMemoryManager.Instance);
            for (int offset = 0; offset < count; offset++)
            {
                int index = first + offset;
                if (c < IntegerColumns - 1)
                {
                    columns[c].Add(new Int64Value(index < 72 ? -(1L << 40) : 0));
                }
                else if (c == IntegerColumns - 1)
                {
                    columns[c].Add(new Int64Value(index < 72 ? index : index - 72));
                }
                else
                {
                    columns[c].Add(new StringValue(new string('k', 2500)));
                }
            }
        }
        return new EventBatchData(columns);
    }

    private static async Task<List<(long Id, int Keys, int Bytes)>> InternalPages(BulkTree tree)
    {
        var result = new List<(long Id, int Keys, int Bytes)>();
        var pending = new Queue<long>();
        pending.Enqueue(tree.m_stateClient.Metadata!.Root);
        while (pending.TryDequeue(out var id))
        {
            var page = (await tree.m_stateClient.GetValue(id))!;
            try
            {
                if (page is BulkInner inner)
                {
                    result.Add((inner.Id, inner.keys.Count, inner.GetByteSize()));
                    Assert.Equal(inner.keys.Count + 1, inner.children.Count);
                    foreach (var child in inner.children)
                    {
                        pending.Enqueue(child);
                    }
                }
            }
            finally
            {
                page.Return();
            }
        }
        return result;
    }

    private readonly struct SetMutator : IRowMutator<ColumnRowReference, (long, long, long, long)>
    {
        public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
        {
            FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            for (int i = 0; i < indices.Length; i++)
            {
                sizes[i] += (32 - sizeof(int)) * (i + 1);
            }
        }

        public GenericWriteOperation Process(ColumnRowReference key, bool exists, in (long, long, long, long) existingData,
            ref (long, long, long, long) incomingData, int sortedIndex) => GenericWriteOperation.Upsert;
    }
}
