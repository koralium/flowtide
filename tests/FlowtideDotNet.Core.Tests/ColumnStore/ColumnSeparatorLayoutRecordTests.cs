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
using FlowtideDotNet.Storage.Persistence.CacheStorage;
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
    // Pages with lengths are written only under a recorded layout
    public sealed class ColumnSeparatorLayoutRecordTests : IDisposable
    {
        private readonly string _directory = $"./data/temp/column_separator_layout_record_{Guid.NewGuid():N}";
        private readonly ReservoirPersistentStorage _storage = new(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        private readonly Meter _meter = new("column_separator_layout_record");
        private readonly List<StateManagerSync<object>> _managers = new();

        public void Dispose()
        {
            foreach (var manager in _managers)
            {
                manager.Dispose();
            }
            _storage.Dispose();
            _meter.Dispose();
            if (Directory.Exists(_directory))
            {
                Directory.Delete(_directory, true);
            }
        }

        // A kept handle's bulk split under a restored, unrecorded layout
        [Fact]
        public async Task PagesWrittenByAHandleKeptAcrossARestoreOpenAsFullKeys()
        {
            // Checkpoint 1: one leaf of full keys
            using (var seed = await Manager(register: false))
            {
                var plain = await Open(seed, SeparatorMode.FullKeys);
                using var few = Rows(1, 2, 3);
                for (int i = 0; i < 3; i++)
                {
                    await plain.Upsert(new ColumnRowReference() { referenceBatch = few, RowIndex = i }, i);
                }
                await plain.Commit();
                await seed.CheckpointAsync();
            }

            var manager = await Manager();
            var kept = await Open(manager, SeparatorMode.Lengths);
            await manager.InitializeAsync(checkpointVersion: 1);
            Assert.NotNull(kept.m_stateClient.Metadata);
            Assert.Null(kept.m_stateClient.Metadata!.SeparatorFingerprint);

            // A bulk batch splits the leaf under a new root
            var inserter = kept.CreateBulkInserter();
            var numbers = Enumerable.Range(10, 600).ToArray();
            using (var rows = Rows(numbers))
            {
                var keys = Enumerable.Range(0, numbers.Length).Select(i => new ColumnRowReference() { referenceBatch = rows, RowIndex = i }).ToArray();
                var weights = Enumerable.Repeat(1, numbers.Length).ToArray();
                await inserter.ApplyBatch(keys, weights, keys.Length, new SumMutator(), rows.GetByteSize() + keys.Length * sizeof(int));
            }
            Assert.True(kept.m_stateClient.Metadata!.Depth > 0);
            await kept.Commit();
            await manager.CheckpointAsync();
            _managers.Remove(manager);
            manager.Dispose();

            // The layout was recorded, or the pages read as full keys
            var again = await Open(await Manager(), SeparatorMode.FullKeys);
            Assert.Equal(603, await CountRows(again));
        }

        private async Task<StateManagerSync<object>> Manager(bool register = true)
        {
            var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 1000,
                PersistentStorage = _storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = _directory }
            }, NullLoggerFactory.Instance, _meter, "column_separator_layout_record", GlobalMemoryManager.Instance);
            if (register)
            {
                _managers.Add(manager);
            }
            await manager.InitializeAsync();
            return manager;
        }

        private static async Task<ColumnTree> Open(StateManagerSync<object> manager, SeparatorMode mode)
        {
            var tree = await manager.GetOrCreateClient("node").GetOrCreateTree("tree", new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>()
            {
                Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2),
                SeparatorMode = mode,
                KeySerializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance),
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UseByteBasedPageSizes = true,
                PageSizeBytes = 256,
            });
            return (ColumnTree)tree;
        }

        // Every page is read from storage on the way down
        private static async Task<int> CountRows(ColumnTree tree)
        {
            int rows = 0;
            var pending = new Stack<long>();
            pending.Push(tree.m_stateClient.Metadata!.Root);
            while (pending.Count > 0)
            {
                var node = (await tree.m_stateClient.GetValue(pending.Pop()))!;
                if (node is InternalNode<ColumnRowReference, int, ColumnKeyStorageContainer> inner)
                {
                    for (int i = 0; i < inner.children.Count; i++)
                    {
                        pending.Push(inner.children[i]);
                    }
                }
                else
                {
                    rows += ((LeafNode<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>)node).keys.Count;
                }
                node.Return();
            }
            return rows;
        }

        private static EventBatchData Rows(params int[] numbers)
        {
            var first = new Column(GlobalMemoryManager.Instance);
            var second = new Column(GlobalMemoryManager.Instance);
            foreach (var i in numbers)
            {
                first.Add(new Int64Value(i));
                second.Add(new Int64Value(i * 3));
            }
            return new EventBatchData(new IColumn[] { first, second });
        }

        // Sums weights; zero deletes the key
        private readonly struct SumMutator : IRowMutator<ColumnRowReference, int>
        {
            public void GetSizePrefixSum(ColumnRowReference[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                FlowtideDotNet.Core.Operators.Check.CheckKeySizes.GetSizePrefixSum(keys, indices, sizes);
            }

            public GenericWriteOperation Process(ColumnRowReference key, bool exists, in int existingData, ref int incomingData, int sortedIndex)
            {
                if (exists)
                {
                    incomingData += existingData;
                    return incomingData == 0 ? GenericWriteOperation.Delete : GenericWriteOperation.Upsert;
                }
                return incomingData == 0 ? GenericWriteOperation.None : GenericWriteOperation.Upsert;
            }
        }
    }
}
