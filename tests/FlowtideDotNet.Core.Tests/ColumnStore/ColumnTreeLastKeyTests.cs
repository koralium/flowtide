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
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    public class ColumnTreeLastKeyTests
    {
        private static EventBatchData Row(long number, string text)
        {
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            columns[0].Add(new Int64Value(number));
            columns[1].Add(new StringValue(text));
            return new EventBatchData(columns);
        }

        [Theory]
        [InlineData(SeparatorMode.FullKeys)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task TheLastKeyIsACopyThatOutlivesTheTreesRows(SeparatorMode mode)
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions() { FileProvider = new MemoryFileProvider() });
            using var manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000,
                PersistentStorage = storage
            }, NullLoggerFactory.Instance, new Meter("column_last_key"), "column_last_key", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
            {
                Comparer = new MergeJoinInsertComparer(new List<int> { 0 }, 2),
                SeparatorMode = mode,
                KeySerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UseByteBasedPageSizes = true,
                PageSizeBytes = 512
            });
            for (int i = 0; i < 500; i++)
            {
                using var row = Row(i, $"text {i}");
                await tree.Upsert(new ColumnRowReference() { referenceBatch = row, RowIndex = 0 }, i);
            }

            using var lastKey = await tree.GetLastKeyAsync();
            await tree.Clear();
            using var empty = await tree.GetLastKeyAsync();

            Assert.Equal(1, lastKey.Count);
            var key = lastKey.Get(0);
            Assert.Equal(499, key.referenceBatch.Columns[0].GetValueAt(key.RowIndex, default).AsLong);
            Assert.Equal("text 499", key.referenceBatch.Columns[1].GetValueAt(key.RowIndex, default).AsString.ToString());
            Assert.Equal(0, empty.Count);
        }
    }
}
