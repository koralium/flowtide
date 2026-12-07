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
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests
{
    public class TreeCensusBulkSplitFloorTests
    {
        private readonly struct UpsertMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 16 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
                => GenericWriteOperation.Upsert;
        }

        [Fact]
        public async Task BulkInsertAtItsSplitFloorIsReportedAsAnAllowedOverflow()
        {
            using var storage = new FileCachePersistentStorage(new FileCacheOptions
            {
                DirectoryPath = "./data/temp/census_bulk_floor"
            });
            using var meter = new Meter("census_bulk_floor");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000000,
                PersistentStorage = storage
            }, NullLoggerFactory.Instance, meter, "census_bulk_floor", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)
                await manager.GetOrCreateClient("node1").GetOrCreateTree("tree",
                    new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                    {
                        PageSizeBytes = 100,
                        UseByteBasedPageSizes = true,
                        Comparer = new PrimitiveListComparer<long>(),
                        KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                        ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

            for (long i = 0; i < 17; i++)
            {
                await tree.Upsert(i, i);
            }
            var keys = Enumerable.Range(17, 7).Select(x => (long)x).ToArray();
            await tree.CreateBulkInserter().ApplyBatch(keys, keys, keys.Length, new UpsertMutator(), keys.Length * 16);

            var root = Assert.IsType<InternalNode<long, long, PrimitiveListKeyContainer<long>>>(await tree.m_stateClient.GetValue(tree.m_stateClient.Metadata!.Root));
            var right = Assert.IsType<LeafNode<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>>(await tree.m_stateClient.GetValue(root.children[1]));
            Assert.Equal(16, right.keys.Count);
            Assert.True(right.GetByteSize() > tree.m_stateClient.Metadata.PageSizeBytes);
            right.Return();
            root.Return();

            var census = await tree.TakeCensusAsync("tree", false);

            Assert.Equal(24, census.Rows);
            Assert.Equal(2, census.Levels[0].PagesOverPageSize);
            Assert.Equal(2, census.Levels[0].PagesOverPageSizeWithFewKeys);
        }
    }
}
