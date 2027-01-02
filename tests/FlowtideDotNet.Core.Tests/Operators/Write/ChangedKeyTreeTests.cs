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

using FlowtideDotNet.Core.Operators.Write;
using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.Operators.Write
{
    public sealed class ChangedKeyTreeTests
    {
        [Theory]
        [InlineData(1000)]
        [InlineData(4)]
        public async Task ATreeHasKeysUntilTheLastOneIsGone(int cachePages)
        {
            const int Count = 2000;
            using var memory = new StreamMemoryManager("changed_keys");
            using var files = new MemoryFileProvider();
            using var meter = new Meter($"changed_keys_{Guid.NewGuid():N}");
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = files });
            using var stateManager = new StateManagerSync<object>(new StateManagerOptions()
            {
                PersistentStorage = storage,
                CachePageCount = cachePages,
                MinCachePageCount = 0,
                DefaultBPlusTreePageSize = 32
            }, NullLoggerFactory.Instance, meter, "changed_keys", memory);
            await stateManager.InitializeAsync();
            var allocator = memory.CreateOperatorMemoryManager("tree");
            var tree = await stateManager.GetOrCreateClient("node").GetOrCreateTree("t", new BPlusTreeOptions<long, int, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<int>>()
            {
                Comparer = new PrimitiveListComparer<long>(),
                KeySerializer = new PrimitiveListKeyContainerSerializer<long>(allocator),
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(allocator),
                MemoryAllocator = allocator
            });
            Assert.False(await tree.HasKeys());

            for (long i = 0; i < Count; i++)
            {
                await tree.Upsert(i, 0);
            }
            // From the front, the first pages empty first
            for (long i = 0; i < Count; i++)
            {
                if (i % 97 == 0 || i > Count - 3)
                {
                    Assert.True(await tree.HasKeys());
                }
                await tree.Delete(i);
            }
            Assert.False(await tree.HasKeys());

            await tree.Upsert(5, 0);
            Assert.True(await tree.HasKeys());
            await tree.Clear();
            Assert.False(await tree.HasKeys());
        }
    }
}
