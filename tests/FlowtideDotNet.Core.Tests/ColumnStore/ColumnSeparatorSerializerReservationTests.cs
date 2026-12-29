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

namespace FlowtideDotNet.Core.Tests.ColumnStore;

// A key serializer with a layout serves one live manager
public class ColumnSeparatorSerializerReservationTests
{
    [Fact]
    public async Task AnotherManagerIsRefusedUntilTheFirstIsDisposed()
    {
        string directory = $"./data/temp/reserved_serializer_{Guid.NewGuid():N}";
        using var meter = new Meter("reserved_serializer");
        using var firstStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        using var secondStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        StateManagerSync<object> Manager(ReservoirPersistentStorage storage, string name) => new(new StateManagerOptions
        {
            CachePageCount = 100000,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = $"{directory}/{name}" }
        }, NullLoggerFactory.Instance, meter, name, GlobalMemoryManager.Instance);
        try
        {
            var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var first = Manager(firstStorage, "first");
            await first.InitializeAsync();
            await first.GetOrCreateClient("node").GetOrCreateTree("tree", Options(shared, SeparatorMode.Lengths));
            Assert.Equal(4, shared.InternalPageType);

            using var second = Manager(secondStorage, "second");
            await second.InitializeAsync();
            // Same client and tree name, another manager: refused, layout kept
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await second.GetOrCreateClient("node").GetOrCreateTree("tree", Options(shared, SeparatorMode.FullKeys)));
            Assert.Equal(4, shared.InternalPageType);
            Assert.False(second.HasStateClient("node_tree"));

            // The first manager gone, its serializer is free
            first.Dispose();
            var tree = await second.GetOrCreateClient("node").GetOrCreateTree("tree", Options(shared, SeparatorMode.FullKeys));
            Assert.NotNull(tree);
            Assert.Equal(3, shared.InternalPageType);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    // A serializer freed by a disposed manager still holds its layout
    [Fact]
    public async Task AnAppendTreeGivenAFreedSerializerLeavesAReadableCheckpoint()
    {
        string directory = $"./data/temp/freed_serializer_append_{Guid.NewGuid():N}";
        using var meter = new Meter("freed_serializer_append");
        using var firstStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        using var secondStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        StateManagerSync<object> Manager(ReservoirPersistentStorage storage, string name) => new(new StateManagerOptions
        {
            CachePageCount = 100000,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = $"{directory}/{name}" }
        }, NullLoggerFactory.Instance, meter, name, GlobalMemoryManager.Instance);
        try
        {
            var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            using (var first = Manager(firstStorage, "first"))
            {
                await first.InitializeAsync();
                await first.GetOrCreateClient("node").GetOrCreateTree("tree", Options(shared, SeparatorMode.Lengths));
                Assert.Equal(4, shared.InternalPageType);
            }

            using (var second = Manager(secondStorage, "second"))
            {
                await second.InitializeAsync();
                var append = await second.GetOrCreateClient("node").GetOrCreateAppendTree("append", Options(shared, SeparatorMode.FullKeys));
                var left = new Column(GlobalMemoryManager.Instance);
                var right = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 128; i++)
                {
                    left.Add(new Int64Value(i));
                    right.Add(new Int64Value(i));
                }
                using var rows = new EventBatchData(new IColumn[] { left, right });
                for (int i = 0; i < 128; i++)
                {
                    await append.Append(new ColumnRowReference { referenceBatch = rows, RowIndex = i }, i);
                }
                await append.Commit();
                await second.CheckpointAsync();
            }

            using var restored = Manager(secondStorage, "restored");
            await restored.InitializeAsync();
            var reopened = await restored.GetOrCreateClient("node").GetOrCreateAppendTree("append",
                Options(new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance), SeparatorMode.FullKeys));
            Assert.NotNull(reopened);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    // A refused open leaves the serializer free for another name
    [Fact]
    public async Task AnOpenRefusedByTheStateLeavesItsSerializerFree()
    {
        string directory = $"./data/temp/refused_open_serializer_{Guid.NewGuid():N}";
        using var meter = new Meter("refused_open_serializer");
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
        StateManagerSync<object> Manager(string name) => new(new StateManagerOptions
        {
            CachePageCount = 100000,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = $"{directory}/{name}" }
        }, NullLoggerFactory.Instance, meter, name, GlobalMemoryManager.Instance);
        try
        {
            using (var first = Manager("first"))
            {
                await first.InitializeAsync();
                var tree = await first.GetOrCreateClient("node").GetOrCreateTree("persisted",
                    Options(new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance), SeparatorMode.FullKeys));
                var left = new Column(GlobalMemoryManager.Instance);
                var right = new Column(GlobalMemoryManager.Instance);
                left.Add(new Int64Value(1));
                right.Add(new Int64Value(1));
                using var rows = new EventBatchData(new IColumn[] { left, right });
                await tree.Upsert(new ColumnRowReference { referenceBatch = rows, RowIndex = 0 }, 1);
                await tree.Commit();
                await first.CheckpointAsync();
            }

            using var restored = Manager("restored");
            await restored.InitializeAsync();
            var serializer = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            // The state refuses it: persisted contents cannot open as ephemeral
            await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await restored.GetOrCreateClient("node").GetOrCreateEphemeralTree("persisted", Options(serializer, SeparatorMode.FullKeys)));
            Assert.False(restored.HasStateClient("node_persisted"));
            // A new name opens with the same serializer
            var renamed = await restored.GetOrCreateClient("node").GetOrCreateEphemeralTree("renamed", Options(serializer, SeparatorMode.FullKeys));
            Assert.NotNull(renamed);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    private static BPlusTreeOptions<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> Options(
        ColumnSeparatorStoreSerializer serializer, SeparatorMode mode) => new()
    {
        Comparer = new MergeJoinInsertComparer(new List<int> { 1 }, 2),
        SeparatorMode = mode,
        KeySerializer = serializer,
        ValueSerializer = new PrimitiveListValueContainerSerializer<int>(GlobalMemoryManager.Instance),
        MemoryAllocator = GlobalMemoryManager.Instance,
        UseByteBasedPageSizes = true,
        PageSizeBytes = 256,
        BucketSize = 8
    };
}
