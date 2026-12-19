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

public class ColumnSeparatorAppendTreeTests
{
    [Fact]
    public async Task RefusedConcurrentOpenCanBeRetriedWithAnIndependentSerializer()
    {
        string directory = $"./data/temp/concurrent_separator_open_{Guid.NewGuid():N}";
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        using var meter = new Meter("concurrent_separator_open");
        try
        {
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "concurrent_separator_open", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("node");
            var shared = new ParkedSerializer();
            var first = client.GetOrCreateTree("first", Options(shared, SeparatorMode.FullKeys)).AsTask();
            await shared.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Exception? secondFailure;
            try
            {
                secondFailure = await Record.ExceptionAsync(async () =>
                    await client.GetOrCreateTree("second", Options(shared, SeparatorMode.FullKeys)));
            }
            finally
            {
                shared.Release.TrySetResult();
            }
            var firstFailure = await Record.ExceptionAsync(async () => await first);
            Assert.True((firstFailure != null) ^ (secondFailure != null));
            string rejectedName = firstFailure != null ? "first" : "second";
            var retried = await client.GetOrCreateTree(rejectedName,
                Options(new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance), SeparatorMode.FullKeys));
            Assert.NotNull(retried);
        }
        finally
        {
            if (Directory.Exists(directory))
            {
                Directory.Delete(directory, true);
            }
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SharedSerializerCannotLeaveAnUnreadableAppendCheckpoint(bool appendFirst)
    {
        string directory = $"./data/temp/append_separator_open_{Guid.NewGuid():N}";
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        using var meter = new Meter("append_separator_open");
        StateManagerSync<object> Manager() => new(new StateManagerOptions
        {
            CachePageCount = 100000,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
        }, NullLoggerFactory.Instance, meter, "append_separator_open", GlobalMemoryManager.Instance);

        try
        {
            using (var manager = Manager())
            {
                await manager.InitializeAsync();
                var client = manager.GetOrCreateClient("node");
                var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
                IAppendTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>> append;
                try
                {
                    if (appendFirst)
                    {
                        append = await client.GetOrCreateAppendTree("append", Options(shared, SeparatorMode.FullKeys));
                        await client.GetOrCreateTree("tree", Options(shared, SeparatorMode.Lengths));
                    }
                    else
                    {
                        await client.GetOrCreateTree("tree", Options(shared, SeparatorMode.Lengths));
                        append = await client.GetOrCreateAppendTree("append", Options(shared, SeparatorMode.FullKeys));
                    }
                }
                catch (InvalidOperationException exception)
                {
                    // Refusing shared ownership also preserves durability.
                    Assert.Contains("serves", exception.Message);
                    return;
                }

                var first = new Column(GlobalMemoryManager.Instance);
                var second = new Column(GlobalMemoryManager.Instance);
                for (int i = 0; i < 128; i++)
                {
                    first.Add(new Int64Value(i));
                    second.Add(new Int64Value(i));
                }
                using var rows = new EventBatchData(new IColumn[] { first, second });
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

    private sealed class ParkedSerializer : ColumnSeparatorStoreSerializer,
        IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>
    {
        private int _initializations;
        public readonly TaskCompletionSource Entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public readonly TaskCompletionSource Release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ParkedSerializer() : base(2, GlobalMemoryManager.Instance)
        {
        }

        Task IBPlusTreeKeySerializer<ColumnRowReference, ColumnKeyStorageContainer>.InitializeAsync(
            IBPlusTreeSerializerInitializeContext context)
        {
            if (Interlocked.Increment(ref _initializations) != 1)
            {
                return Task.CompletedTask;
            }
            Entered.TrySetResult();
            return Release.Task;
        }
    }
}
