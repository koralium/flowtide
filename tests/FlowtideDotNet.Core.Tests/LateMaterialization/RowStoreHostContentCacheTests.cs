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

using FlowtideDotNet.Core.Engine;
using FlowtideDotNet.Core.Operators.LateMaterialization;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Substrait.Relations;

namespace FlowtideDotNet.Core.Tests.LateMaterialization
{
    // A content host holds the cache pages the builder plans for
    public class RowStoreHostContentCacheTests
    {
        private static readonly List<int> Emit = [0, 1, 2, 3];

        private static Task<RowStoreHost> Host(RowHeapTests.Stream stream, RowStoreDefinition? rowStore, int queue)
        {
            var content = new RowStoreDefinition() { Name = "texts", StoredColumns = rowStore == null ? [2, 3] : [2] };
            var layout = RowStoreHost.ReadLayouts(rowStore, content, "t", 4, [0], Emit).Layout;
            var options = new RowStoreOptions() { Mode = RowStoreMode.Keyed, Heap = new RowHeapOptions() { WriteQueueCapacity = queue } };
            return RowStoreHost.CreateAsync(stream.Client, "keys", "rows", layout, options, GlobalMemoryManager.Instance);
        }

        [Fact]
        public async Task AReadWithOnlyAContentStoreHoldsThePagesOfOneStore()
        {
            using var stream = await RowHeapTests.Open();
            const int queue = 4;
            int before = stream.Manager.CacheTable.ReservedHeldPages;
            using var host = await Host(stream, null, queue);
            int held = stream.Manager.CacheTable.ReservedHeldPages - before;

            // Counted as one store: its queue and two pages
            Assert.True(held <= queue + 2, $"A read with one content store holds {held} pages, the builder plans {queue + 2}");
        }

        [Fact]
        public async Task AReadWithBothStoresHoldsThePagesOfTwoStores()
        {
            using var stream = await RowHeapTests.Open();
            const int queue = 4;
            int before = stream.Manager.CacheTable.ReservedHeldPages;
            using var host = await Host(stream, new RowStoreDefinition() { Name = "t", StoredColumns = [3] }, queue);
            int held = stream.Manager.CacheTable.ReservedHeldPages - before;

            Assert.True(held <= 2 * (queue + 2), $"A read with two stores holds {held} pages, the builder plans {2 * (queue + 2)}");
        }

        // The same budget holds a read with a row store alone
        private static Task<RowStoreHost> RowStoreAlone(RowHeapTests.Stream stream, int queue)
        {
            var layout = RowStoreHost.ReadLayout(new RowStoreDefinition() { Name = "t", StoredColumns = [2, 3] }, 4, [0], Emit)!;
            var options = new RowStoreOptions() { Mode = RowStoreMode.Keyed, Heap = new RowHeapOptions() { WriteQueueCapacity = queue } };
            return RowStoreHost.CreateAsync(stream.Client, "keys", "rows", layout, options, GlobalMemoryManager.Instance);
        }

        [Fact]
        public async Task AReadWithARowStoreHoldsThePagesOfOneStore()
        {
            using var stream = await RowHeapTests.Open();
            const int queue = 4;
            int before = stream.Manager.CacheTable.ReservedHeldPages;
            using var host = await RowStoreAlone(stream, queue);
            Assert.Equal(queue + 2, stream.Manager.CacheTable.ReservedHeldPages - before);
        }

        [Fact]
        public async Task ARowStoreReadStartsInTheCacheTheBuilderAccepts()
        {
            const int cachePages = 400;
            int queue = FlowtideBuilder.RowStoreWriteQueuePages(cachePages, 1, 1);
            using var stream = await RowHeapTests.Open(cachePages: cachePages);
            using var host = await RowStoreAlone(stream, queue);
            using var fetch = host.Store.CreateReader();
        }

        [Fact]
        public async Task AContentOnlyReadStartsInTheCacheTheBuilderAccepts()
        {
            // One content-only read and one fetch, the builder's minimum cache
            const int cachePages = 400;
            int queue = FlowtideBuilder.RowStoreWriteQueuePages(cachePages, 1, 1);
            Assert.True(queue >= 1);
            using var stream = await RowHeapTests.Open(cachePages: cachePages);
            using var host = await Host(stream, null, queue);
            using var fetch = host.Content!.Store.CreateReader();
        }
    }
}
