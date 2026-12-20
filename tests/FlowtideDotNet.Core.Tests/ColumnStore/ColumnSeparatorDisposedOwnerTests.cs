// Licensed under the Apache License, Version 2.0.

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

public class ColumnSeparatorDisposedOwnerTests
{
    [Fact]
    public async Task ReusingDisposedTreesSerializerCannotMakeAppendCheckpointUnreadable()
    {
        string directory = $"./data/temp/disposed_separator_owner_{Guid.NewGuid():N}";
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        using var meter = new Meter("disposed_separator_owner");
        StateManagerSync<object> Manager() => new(new StateManagerOptions
        {
            CachePageCount = 100000,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
        }, NullLoggerFactory.Instance, meter, "disposed_separator_owner", GlobalMemoryManager.Instance);

        try
        {
            var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            using (var first = Manager())
            {
                await first.InitializeAsync();
                await first.GetOrCreateClient("node").GetOrCreateTree("tree", Options(shared, SeparatorMode.Lengths));
                Assert.Equal(4, shared.InternalPageType);
            }

            using (var manager = Manager())
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                IAppendTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> append;
                try
                {
                    append = await client.GetOrCreateAppendTree("append", Options(shared, SeparatorMode.FullKeys));
                }
                catch (InvalidOperationException)
                {
                    // Refusing a bound serializer preserves recoverability.
                    return;
                }

                var firstColumn = new Column(GlobalMemoryManager.Instance);
                var secondColumn = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 128; i++)
                {
                    firstColumn.Add(new Int64Value(i));
                    secondColumn.Add(new Int64Value(i));
                }
                using var rows = new EventBatchData(new IColumn[] { firstColumn, secondColumn });
                for (int i = 0; i < 128; i++)
                {
                    await append.Append(new ColumnRowReference { referenceBatch = rows, RowIndex = i }, i);
                }
                await append.Commit();
                await manager.CheckpointAsync();
            }

            using var restored = Manager();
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

    [Fact]
    public async Task LiveOwnerRefusesSharingAcrossManagersAndMetadataTypes()
    {
        string directory = $"./data/temp/cross_manager_separator_owner_{Guid.NewGuid():N}";
        using var firstStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        using var secondStorage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        using var firstMeter = new Meter("first_separator_owner");
        using var secondMeter = new Meter("second_separator_owner");
        try
        {
            using var first = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = firstStorage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "/first" }
            }, NullLoggerFactory.Instance, firstMeter, "first_separator_owner", GlobalMemoryManager.Instance);
            using var second = new StateManagerSync<string>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = secondStorage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory + "/second" }
            }, NullLoggerFactory.Instance, secondMeter, "second_separator_owner", GlobalMemoryManager.Instance);
            await first.InitializeAsync();
            await second.InitializeAsync();
            var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            await first.GetOrCreateClient("node").GetOrCreateTree("tree", Options(shared, SeparatorMode.Lengths));
            var otherClient = second.GetOrCreateClient("node");
            var failure = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                await otherClient.GetOrCreateTree("tree", Options(shared, SeparatorMode.FullKeys)));
            Assert.Contains("serves", failure.Message);
            Assert.Equal(4, shared.InternalPageType);
            var independent = await otherClient.GetOrCreateTree("tree",
                Options(new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance), SeparatorMode.FullKeys));
            Assert.NotNull(independent);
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
