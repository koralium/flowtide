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
using FlowtideDotNet.Core.Compute.Columnar.Functions.BulkAggregations.Stateful;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class BackwardGroupComparerTests
    {
        [Fact]
        public async Task ABackwardSeekWithTheMaxGroupComparerIsRefused()
        {
            const string name = "backward_max_comparer_refusal";
            using var storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}" });
            using var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = $"./data/temp/{name}_spill" }
            }, NullLoggerFactory.Instance, new Meter(name), name, GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree",
                new BPlusTreeOptions<BulkGroupValueRowReference, int, BulkGroupValueKeyContainer, PrimitiveListValueContainer<int>>()
                {
                    Comparer = new BulkMinInsertComparer(0),
                    KeySerializer = new BulkGroupValueKeyStorageSerializer(0, GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                    UseByteBasedPageSizes = true,
                    UsePreviousPointers = true,
                    MemoryAllocator = GlobalMemoryManager.Instance
                });

            var values = Column.Create(GlobalMemoryManager.Instance);
            values.Add(new Int64Value(1));
            values.Add(new Int64Value(2));
            using var batch = new EventBatchData(new Column[] { values });
            await tree.Upsert(new BulkGroupValueRowReference() { batch = batch, index = 0 }, 1);
            var probe = new BulkGroupValueRowReference() { batch = batch, index = 1 };
            await tree.Upsert(probe, 1);

            // This production comparer carries backwards, never forwards
            var comparer = new BulkMaxSearchComparer(0);
            Assert.False(comparer.SeekNextPageForValue);
            Assert.True(comparer.SeekPreviousPageForValue);
            using var iterator = tree.CreateBackwardIterator();
            await Assert.ThrowsAsync<NotSupportedException>(async () => await iterator.Seek(probe, comparer));
        }
    }
}
