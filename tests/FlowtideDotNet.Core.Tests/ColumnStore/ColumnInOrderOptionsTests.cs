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

using FlowtideDotNet.Storage;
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
using LongTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<long, string, FlowtideDotNet.Storage.Tree.ListKeyContainer<long>, FlowtideDotNet.Storage.Tree.ListValueContainer<string>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnInOrderOptionsTests
{
    [Fact]
    public async Task ReusedOptionsKeepEachManagersInOrderSetting()
    {
        string directory = $"./data/temp/in_order_options_{Guid.NewGuid():N}";
        try
        {
            using var storageA = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var storageB = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            using var meter = new Meter("in_order_options");
            using var managerA = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100,
                PersistentStorage = storageA,
                InOrderLeafSplits = true,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(directory, "a") }
            }, NullLoggerFactory.Instance, meter, "manager_a", GlobalMemoryManager.Instance);
            using var managerB = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100,
                PersistentStorage = storageB,
                InOrderLeafSplits = false,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(directory, "b") }
            }, NullLoggerFactory.Instance, meter, "manager_b", GlobalMemoryManager.Instance);
            await managerA.InitializeAsync();
            await managerB.InitializeAsync();

            var sharedOptions = new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
            {
                BucketSize = 1024,
                PageSizeBytes = 4096,
                UseByteBasedPageSizes = true,
                SeparatorMode = SeparatorMode.FullKeys,
                Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                MemoryAllocator = GlobalMemoryManager.Instance
            };

            var treeA = (LongTree)await managerA.GetOrCreateClient("node").GetOrCreateTree("tree", sharedOptions);
            Assert.True(treeA.m_inOrderSplits);

            var treeB = (LongTree)await managerB.GetOrCreateClient("node").GetOrCreateTree("tree", sharedOptions);
            Assert.False(treeB.m_inOrderSplits);
            Assert.True(treeA.m_inOrderSplits,
                "Opening another manager's tree changed the already-live tree's split policy.");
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
