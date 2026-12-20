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
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.ColumnStore;

[CollectionDefinition("SerializerReservation", DisableParallelization = true)]
public class SerializerReservationCollection { }

[Collection("SerializerReservation")]
public class ColumnSeparatorInitializationFailureTests
{
    [Fact]
    public async Task CachedOpenDoesNotKeepItsUnusedSerializerReserved()
    {
        string directory = $"./data/temp/unused_serializer_{Guid.NewGuid():N}";
        using var meter = new Meter("unused_serializer");
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        try
        {
            using var manager = new StateManagerSync<object>(new StateManagerOptions
            {
                CachePageCount = 100000,
                PersistentStorage = storage,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = directory }
            }, NullLoggerFactory.Instance, meter, "unused_serializer", GlobalMemoryManager.Instance);
            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("node");
            var winner = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var unused = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var reservationLock = typeof(StateManagerSync).GetField("s_internalKeySerializers", BindingFlags.NonPublic | BindingFlags.Static)!.GetValue(null)!;
            Exception? openingException = null;
            bool opened = false;
            var secondOpen = new Thread(() =>
            {
                try
                {
                    client.GetOrCreateTree("same", Options(unused, SeparatorMode.Lengths)).GetAwaiter().GetResult();
                    opened = true;
                }
                catch (Exception e)
                {
                    openingException = e;
                }
            }) { IsBackground = true };

            bool parked;
            try
            {
                lock (reservationLock)
                {
                    secondOpen.Start();
                    parked = SpinWait.SpinUntil(() => (secondOpen.ThreadState & ThreadState.WaitSleepJoin) != 0, TimeSpan.FromSeconds(10));
                    Assert.True(parked);
                    Assert.False(manager.HasStateClient("node_same"));
                    // Bounded: an open that yields here fails, it does not hang
                    var winnerOpen = client.GetOrCreateTree("same", Options(winner, SeparatorMode.Lengths)).AsTask();
                    Assert.True(winnerOpen.Wait(TimeSpan.FromSeconds(10)), "The winner's open yielded under the reservation lock.");
                }
            }
            finally
            {
                Assert.True(secondOpen.Join(TimeSpan.FromSeconds(10)));
            }
            Assert.Null(openingException);
            Assert.True(opened);
            Assert.Equal(3, unused.InternalPageType);
            Assert.Equal(4, winner.InternalPageType);
            var next = await client.GetOrCreateTree("next", Options(unused, SeparatorMode.FullKeys));
            Assert.NotNull(next);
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
    public async Task FailedSerializerInitializationCannotFreeARegisteredStatesSerializer()
    {
        string directory = $"./data/temp/failed_serializer_init_{Guid.NewGuid():N}";
        using var meter = new Meter("failed_serializer_init");
        using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
        {
            FileProvider = new MemoryFileProvider()
        });
        StateManagerSync<object> Manager(string name) => new(new StateManagerOptions
        {
            CachePageCount = 100000,
            PersistentStorage = storage,
            TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = $"{directory}/{name}" }
        }, NullLoggerFactory.Instance, meter, name, GlobalMemoryManager.Instance);
        try
        {
            using var manager = Manager("first");
            await manager.InitializeAsync();
            var client = manager.GetOrCreateClient("node");
            var shared = new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance);
            var failedOptions = Options(shared, SeparatorMode.Lengths);
            failedOptions.ValueSerializer = new FailOnceValueSerializer();
            await Assert.ThrowsAsync<IOException>(async () =>
                await client.GetOrCreateTree("failed", failedOptions));
            Assert.True(manager.HasStateClient("node_failed"));

            IBPlusTree<ColumnRowReference, int, ColumnKeyStorageContainer, PrimitiveListValueContainer<int>>? other = null;
            var refusal = await Record.ExceptionAsync(async () =>
                other = await client.GetOrCreateTree("other", Options(shared, SeparatorMode.FullKeys)));
            if (refusal != null)
            {
                Assert.IsType<InvalidOperationException>(refusal);
                Assert.Contains("already serves", refusal.Message);
                Assert.False(manager.HasStateClient("node_other"));
                return;
            }
            Assert.NotNull(other);

            // The retained state rebinds the shared serializer.
            await client.GetOrCreateTree("failed", failedOptions);
            Assert.Equal(4, shared.InternalPageType);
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
                await other.Upsert(new ColumnRowReference { referenceBatch = rows, RowIndex = i }, i);
            }
            await other.Commit();
            await manager.CheckpointAsync();
            manager.Dispose();

            using var recovered = Manager("recovered");
            await recovered.InitializeAsync();
            var reopened = await recovered.GetOrCreateClient("node").GetOrCreateTree("other",
                Options(new ColumnSeparatorStoreSerializer(2, GlobalMemoryManager.Instance), SeparatorMode.FullKeys));
            var read = await reopened.GetValue(new ColumnRowReference { referenceBatch = rows, RowIndex = 127 });
            Assert.True(read.found);
            Assert.Equal(127, read.value);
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

    private sealed class FailOnceValueSerializer : IBplusTreeValueSerializer<int, PrimitiveListValueContainer<int>>
    {
        private readonly PrimitiveListValueContainerSerializer<int> _inner = new(GlobalMemoryManager.Instance);
        private bool _failed;

        public Task InitializeAsync(IBPlusTreeSerializerInitializeContext context)
        {
            if (!_failed)
            {
                _failed = true;
                throw new IOException("Transient serializer metadata read failure.");
            }
            return _inner.InitializeAsync(context);
        }

        public PrimitiveListValueContainer<int> CreateEmpty() => _inner.CreateEmpty();
        public PrimitiveListValueContainer<int> Deserialize(ref SequenceReader<byte> reader) => _inner.Deserialize(ref reader);
        public void Serialize(in IBufferWriter<byte> writer, in PrimitiveListValueContainer<int> values) => _inner.Serialize(in writer, in values);
        public Task CheckpointAsync(IBPlusTreeSerializerCheckpointContext context) => _inner.CheckpointAsync(context);
    }
}
