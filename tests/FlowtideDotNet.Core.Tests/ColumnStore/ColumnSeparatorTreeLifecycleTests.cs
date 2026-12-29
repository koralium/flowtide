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
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using ColumnTree = FlowtideDotNet.Storage.Tree.Internal.BPlusTree<FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnRowReference, int, FlowtideDotNet.Core.ColumnStore.TreeStorage.ColumnKeyStorageContainer, FlowtideDotNet.Storage.Tree.PrimitiveListValueContainer<int>>;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

public class ColumnSeparatorTreeLifecycleTests
{
    [Fact]
    public async Task AKeySerializerInUseIsRefusedForAnotherTree()
    {
        string directory = $"./data/temp/shared_separator_serializer_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            using var meter = new Meter("shared_separator_serializer");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "shared_separator_serializer", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();

            var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var first = await Open(manager, "first", shared, SeparatorMode.Lengths);
            var left = new Column(GlobalMemoryManager.Instance);
            var right = new Column(GlobalMemoryManager.Instance);
            for (int i = 0; i < 128; i++)
            {
                left.Add(new Int64Value(i * 10));
                right.Add(new Int64Value(i));
            }
            using var rows = new EventBatchData(new IColumn[] { left, right });
            for (int i = 0; i < 128; i++)
            {
                await first.Upsert(new ColumnRowReference { referenceBatch = rows, RowIndex = i }, i);
            }
            Assert.True(first.m_stateClient.Metadata!.Depth > 0);

            // It holds the first tree's layout: refused at open
            var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => Open(manager, "second", shared, SeparatorMode.FullKeys));
            Assert.Contains("serves one tree", refusal.Message);
            Assert.Equal(4, shared.InternalPageType);
            // Refused again; a serializer of its own is taken
            await Assert.ThrowsAsync<InvalidOperationException>(() => Open(manager, "second", shared, SeparatorMode.FullKeys));
            var second = await Open(manager, "second", new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance), SeparatorMode.FullKeys);
            await first.Commit();
            await second.Commit();
            await manager.CheckpointAsync();

            // Recovery clears cached pages and reads the saved bytes.
            await manager.InitializeAsync();
            // After a restore the same serializer serves the same tree again
            var restored = await Open(manager, "first", shared, SeparatorMode.Lengths);
            var actual = await restored.GetValue(new ColumnRowReference { referenceBatch = rows, RowIndex = 0 });
            Assert.True(actual.found);
            Assert.Equal(0, actual.value);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    // Pages with lengths: checkpoint, census and restore
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ATreeWithLengthsIsCheckpointedCountedAndRestored(bool compressed)
    {
        string directory = $"./data/temp/separator_lengths_lifecycle_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            using var meter = new Meter("separator_lengths_lifecycle");
            var options = new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            };
            if (compressed)
            {
                options.SerializeOptions = new FlowtideDotNet.Storage.StateSerializeOptions
                {
                    CompressionType = FlowtideDotNet.Storage.CompressionType.Zstd,
                    CompressionMethod = FlowtideDotNet.Storage.CompressionMethod.Page
                };
            }
            using var manager = new StateManagerSync<object>(options, NullLoggerFactory.Instance, meter, "separator_lengths_lifecycle", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();

            var serializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var tree = await Open(manager, "tree", serializer, SeparatorMode.Lengths);
            var left = new Column(GlobalMemoryManager.Instance);
            var right = new Column(GlobalMemoryManager.Instance);
            for (int i = 0; i < 300; i++)
            {
                left.Add(new Int64Value(i * 10));
                right.Add(new Int64Value(i));
            }
            using var rows = new EventBatchData(new IColumn[] { left, right });
            for (int i = 0; i < 300; i++)
            {
                await tree.Upsert(new ColumnRowReference { referenceBatch = rows, RowIndex = i }, i);
            }
            Assert.True(tree.m_stateClient.Metadata!.Depth > 0);
            Assert.Equal(4, serializer.InternalPageType);
            await tree.Commit();
            await manager.CheckpointAsync();

            // The saved pages are read again, internal ones with their lengths
            await manager.InitializeAsync();
            var restored = await Open(manager, "tree", serializer, SeparatorMode.Lengths);
            var census = await restored.TakeCensusAsync("tree", false);
            Assert.NotNull(census);
            for (int i = 0; i < 300; i++)
            {
                var actual = await restored.GetValue(new ColumnRowReference { referenceBatch = rows, RowIndex = i });
                Assert.True(actual.found);
                Assert.Equal(i, actual.value);
            }
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    // An append tree cannot share a moded tree's serializer
    [Fact]
    public async Task AKeySerializerInUseIsRefusedForAnAppendTree()
    {
        string directory = $"./data/temp/shared_append_serializer_{Guid.NewGuid():N}";
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            using var meter = new Meter("shared_append_serializer");
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "shared_append_serializer", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();

            var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var first = await Open(manager, "first", shared, SeparatorMode.Lengths);
            Assert.Equal(4, shared.InternalPageType);

            // Sharing a bound serializer with an append tree must be refused
            await Assert.ThrowsAsync<InvalidOperationException>(() => OpenAppend(manager, "append", shared));
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static async Task<IAppendTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>> OpenAppend(StateManagerSync<object> manager, string name, ColumnSeparatorStoreSerializer serializer)
    {
        return await manager.GetOrCreateClient("node").GetOrCreateAppendTree(name,
            new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
            {
                BucketSize = 4,
                Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2),
                KeySerializer = serializer,
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance
            });
    }

    private static async Task<ColumnTree> Open(StateManagerSync<object> manager, string name, ColumnSeparatorStoreSerializer serializer, SeparatorMode mode)
    {
        return (ColumnTree)await manager.GetOrCreateClient("node").GetOrCreateTree(name,
            new BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>
            {
                Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2),
                SeparatorMode = mode,
                KeySerializer = serializer,
                ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
                MemoryAllocator = GlobalMemoryManager.Instance,
                UseByteBasedPageSizes = true,
                PageSizeBytes = 256
            });
    }
}
