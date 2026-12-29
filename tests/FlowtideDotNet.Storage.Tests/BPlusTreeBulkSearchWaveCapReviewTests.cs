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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;

namespace FlowtideDotNet.Storage.Tests;

public class BPlusTreeBulkSearchWaveCapReviewTests
{
    [Fact]
    public async Task BPlusTreeBulkSearch_InitialColdWave_ReservesOneSlotAsRequired()
    {
        using var rawClient = new BPlusTreeBulkSearchRentCleanupReviewTests.PartialFailureClient(
            failBatch: false, maxHeldPages: 4, cachedLeafIds: []);
        var client = new RecordingClient(rawClient);
        var tree = BPlusTreeBulkSearchRentCleanupReviewTests.CreateTree(client);
        using var searcher = tree.CreateFirstMatchBulkSearcher(new PrimitiveListComparer<long>());
        long[] keys = [5, 15, 25, 35];
        await searcher.Start(keys, keys.Length);

        Assert.True(await searcher.MoveNextLeaf());
        int batchSize = Assert.Single(client.BatchSizes);
        Assert.True(batchSize <= client.MaxHeldPages - 1,
            $"Initial batch contains {batchSize} cold pages; brief caps it at {client.MaxHeldPages - 1}");
    }

    private sealed class RecordingClient(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner)
        : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>
    {
        public List<int> BatchSizes { get; } = new();
        public BPlusTreeMetadata? Metadata { get => inner.Metadata; set => inner.Metadata = value; }
        public int BPlusTreePageSize => inner.BPlusTreePageSize;
        public int BPlusTreePageSizeBytes => inner.BPlusTreePageSizeBytes;
        public long CacheMisses => inner.CacheMisses;
        public int MaxHeldPages => inner.MaxHeldPages;
        public bool HasSpilledPages => inner.HasSpilledPages;
        public long GetNewPageId() => inner.GetNewPageId();
        public bool AddOrUpdate(in long key, IBPlusTreeNode value) => inner.AddOrUpdate(key, value);
        public Task WaitForNotFullAsync() => inner.WaitForNotFullAsync();
        public ValueTask<IBPlusTreeNode?> GetValue(in long key) => inner.GetValue(key);
        public ValueTask Commit() => inner.Commit();
        public void Delete(in long key) => inner.Delete(key);
        public ValueTask Reset(bool clearMetadata) => inner.Reset(clearMetadata);
        public ValueTask<bool> PrepareClearAsync() => inner.PrepareClearAsync();
        public bool IsStored(long pageId) => inner.IsStored(pageId);
        public ValueTask ClearAsync(List<long>? storedPages) => inner.ClearAsync(storedPages);
        public Task InitializeSerializerAsync() => inner.InitializeSerializerAsync();
        public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value)
            => inner.TryGetCachedValue(key, out value);
        public ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results)
        {
            BatchSizes.Add(keys.Length);
            return inner.FetchUncachedBatchAsync(keys, results);
        }
    }
}
