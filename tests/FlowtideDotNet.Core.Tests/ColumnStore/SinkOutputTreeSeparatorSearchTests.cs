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
using FlowtideDotNet.Core.Operators.Write.Column;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Substrait.Expressions;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore
{
    // The sink seeks its output tree with its own scalar comparer
    public class SinkOutputTreeSeparatorSearchTests : IDisposable
    {
        private readonly string _directory = $"./data/temp/sink_output_separator_{Guid.NewGuid():N}";
        private readonly FileCachePersistentStorage _storage;
        private StateManagerSync<object>? _manager;

        public SinkOutputTreeSeparatorSearchTests()
        {
            _storage = new FileCachePersistentStorage(new FileCacheOptions() { DirectoryPath = _directory });
        }

        public void Dispose()
        {
            _manager?.Dispose();
            _storage.Dispose();
            foreach (var directory in new[] { _directory, _directory + "_spill" })
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, true);
                }
            }
        }

        // The output tree as the sink builds it
        private async Task<ColumnTree> OutputTree(SeparatorMode mode)
        {
            _manager = new StateManagerSync<object>(new StateManagerOptions()
            {
                CachePageCount = 1000000,
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions() { DirectoryPath = _directory + "_spill" }
            }, NullLoggerFactory.Instance, new Meter("sink_output_separator"), "sink_output_separator", GlobalMemoryManager.Instance);
            await _manager.InitializeAsync();
            var tree = await _manager.GetOrCreateClient("node").GetOrCreateTree("output", new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
            {
                Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 3),
                SeparatorMode = mode,
                KeySerializer = new ColumnSeparatorStoreSerializer(3, GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UseByteBasedPageSizes = true,
                PageSizeBytes = 1024,
            });
            return (ColumnTree)tree;
        }

        [Theory]
        [InlineData(SeparatorMode.Lengths)]
        [InlineData(SeparatorMode.Truncated)]
        public async Task TheSinkSeekOnItsOutputTreeIsAccepted(SeparatorMode mode)
        {
            var tree = await OutputTree(mode);
            var columns = new IColumn[] { new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance), new Column(GlobalMemoryManager.Instance) };
            for (int i = 0; i < 3000; i++)
            {
                columns[0].Add(new Int64Value(i % 50));
                columns[1].Add(new Int64Value(i));
                columns[2].Add(new Int64Value(i * 3));
            }
            using (var rows = new EventBatchData(columns))
            {
                for (int i = 0; i < 3000; i++)
                {
                    await tree.Upsert(new ColumnRowReference() { referenceBatch = rows, RowIndex = i }, 1);
                }
            }

            // As ColumnGroupedWriteOperator builds m_writeTreeSearchComparer: tree key columns, no paths
            var search = new WriteTreeSearchComparer(
                new List<KeyValuePair<int, ReferenceSegment?>> { new KeyValuePair<int, ReferenceSegment?>(1, default) },
                new List<KeyValuePair<int, ReferenceSegment?>> { new KeyValuePair<int, ReferenceSegment?>(0, default) });
            var probeColumn = new Column(GlobalMemoryManager.Instance);
            probeColumn.Add(new Int64Value(1500));
            using var probe = new EventBatchData(new IColumn[] { probeColumn });

            using var iterator = tree.CreateIterator();
            await iterator.Seek(new ColumnRowReference() { referenceBatch = probe, RowIndex = 0 }, search);
            Assert.False(search.noMatch);
        }
    }
}
