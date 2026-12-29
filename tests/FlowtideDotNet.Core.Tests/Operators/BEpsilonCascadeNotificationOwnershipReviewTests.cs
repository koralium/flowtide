using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Threading.Channels;

namespace FlowtideDotNet.Core.Tests.Operators;

public class BEpsilonCascadeNotificationOwnershipReviewTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task BEpsilon_CascadeCanceledRowsNotificationFailure_ReturnsSurvivingChunk(bool rejectNotification)
    {
        string runDir = Path.Combine(Path.GetTempPath(), $"review_cascade_notification_{Guid.NewGuid():N}");
        using var allocatorMemory = new StreamMemoryManager($"cascade_chunk_{Guid.NewGuid():N}");
        var alloc = allocatorMemory.CreateOperatorMemoryManager("stage");
        try
        {
            using (var storage = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "p") }))
            using (var smMemory = new StreamMemoryManager($"cascade_sm_{Guid.NewGuid():N}"))
            using (var meter = new Meter($"cascade_notification_{Guid.NewGuid():N}"))
            using (var sm = new StateManagerSync<object>(
                new StateManagerOptions
                {
                    PersistentStorage = storage,
                    CachePageCount = 256,
                    MinCachePageCount = 64,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") }
                }, NullLoggerFactory.Instance, meter, "cascade_notification", smMemory))
            {
                await sm.InitializeAsync();
                await using var stage = new BEpsilonTreeStage(
                    sm.GetOrCreateClient("op"), alloc, new List<int> { 0 }, 1, "cascade_notification",
                    keepZeroWeightTombstones: false, alignChunksToKeyOrder: false,
                    rootFlushBytes: 4096, l1FlushBytes: 4096, globalMaxBufferedBytes: 1024 * 1024,
                    bufferPageTargetBytes: 4096, scheduler: TaskScheduler.Default, emitChunkRows: 64);
                var ensureStores = typeof(BEpsilonTreeStage).GetMethod("EnsureBufferStoresAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
                var stores = await (ValueTask<MultiJoinTreeWriter[]>)ensureStores.Invoke(stage, new object[] { alloc })!;
                long page1 = StorePage(stores[0], alloc, new[] { (1L, 1), (2L, 1) });
                long page2 = StorePage(stores[0], alloc, new[] { (1L, -1) });
                var buckets = (BEpsilonSiblingBuckets)typeof(BEpsilonTreeStage).GetField("_buckets", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stage)!;
                buckets.EnqueueDirectItem(new BEpsilonInternalWorkItem(new() { new(page1, 0), new(page2, 0) }, 3, 4096, 2), true);

                var channel = Channel.CreateUnbounded<BEpsilonChunkResult>();
                if (rejectNotification) channel.Writer.TryComplete();
                var producer = stage.RunContinuousElevatorProducerAsync(channel.Writer, alloc, CancellationToken.None);
                if (rejectNotification)
                {
                    await Assert.ThrowsAsync<ChannelClosedException>(() => producer);
                }
                else
                {
                    await producer;
                    await foreach (var result in channel.Reader.ReadAllAsync()) result.Chunk?.Return();
                }
            }
            Assert.Equal(0, allocatorMemory.GetAllocatedMemory());
        }
        finally
        {
            if (Directory.Exists(runDir)) Directory.Delete(runDir, true);
        }
    }

    private static long StorePage(MultiJoinTreeWriter writer, IMemoryAllocator alloc, IReadOnlyList<(long Key, int Weight)> rows)
    {
        var column = Column.Create(alloc);
        var weights = new MultiJoinWeightContainer(alloc);
        for (int i = 0; i < rows.Count; i++)
        {
            column.Add(new Int64Value(rows[i].Key));
            weights.Insert(i, new MultiJoinWeight(rows[i].Weight));
        }
        var keys = new ColumnKeyStorageContainer(1, new EventBatchData(new IColumn[] { column }), rows.Count);
        return writer.Staging.StoreBufferPageDirect(keys, weights);
    }
}
