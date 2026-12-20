using FlowtideDotNet.Core.ColumnStore;
using FlowtideDotNet.Core.ColumnStore.DataValues;
using FlowtideDotNet.Core.ColumnStore.TreeStorage;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Core.Tests.Operators;

internal sealed class WindowsFactAttribute : FactAttribute
{
    public WindowsFactAttribute()
    {
        if (!OperatingSystem.IsWindows())
        {
            Skip = "Windows-only overlapped/synchronous handle test.";
        }
    }
}

public class BEpsilonHotPathReviewTests
{
    [WindowsFact]
    public void BEpsilonFileCacheHandleMustPreserveExistingWindowsReadAllocationBudget()
    {
        var buffer = new byte[4096];
        using var baseline = new FileStream(
            Path.Combine(Path.GetTempPath(), "review_filecache_baseline_" + Guid.NewGuid().ToString("N")),
            FileMode.Create, FileAccess.ReadWrite, FileShare.None, 0,
            FileOptions.DeleteOnClose | FileOptions.RandomAccess);
        RandomAccess.Write(baseline.SafeFileHandle, buffer, 0);
        for (int i = 0; i < 100; i++)
        {
            RandomAccess.Read(baseline.SafeFileHandle, buffer, 0);
        }
        long baselineBefore = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 1000; i++)
        {
            RandomAccess.Read(baseline.SafeFileHandle, buffer, 0);
        }
        long baselineAllocated = GC.GetAllocatedBytesForCurrentThread() - baselineBefore;
        Assert.Equal(0, baselineAllocated);

        using var writer = new FileCacheSegmentWriter(
            Path.Combine(Path.GetTempPath(), "review_filecache_" + Guid.NewGuid().ToString("N")),
            new FileCacheOptions());
        Assert.False(writer.SupportsAsyncOverlappedReads);
        Assert.False(writer.HasAsyncOverlappedHandleForTests);
        writer.Write(0, buffer);
        for (int i = 0; i < 100; i++)
        {
            writer.ReadInto(0, buffer);
        }

        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 1000; i++)
        {
            writer.ReadInto(0, buffer);
        }
        long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        Assert.Equal(0, allocated);
    }

    [WindowsFact]
    public async Task BEpsilon_OverlappedWindowsBufferReads_UseAsyncHandleAndPreserveOrdinarySyncHandle()
    {
        string runDir = Path.Combine(Path.GetTempPath(), "review_overlapped_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(runDir);
        try
        {
            // 1. Direct segment writer overlapped path: secondary async handle is enabled ONLY when opted in,
            //    supports concurrent overlapped ReadIntoAsync calls, and preserves 0-byte sync ReadInto.
            using (var overlapped = new FileCacheSegmentWriter(
                Path.Combine(runDir, "seg_overlapped.data"),
                new FileCacheOptions(),
                enableOverlappedReads: true))
            {
                Assert.True(overlapped.SupportsAsyncOverlappedReads);
                Assert.True(overlapped.HasAsyncOverlappedHandleForTests);

                const int pageCount = 16;
                const int pageBytes = 4096;
                for (int p = 0; p < pageCount; p++)
                {
                    var data = new byte[pageBytes];
                    Array.Fill(data, (byte)(p + 1));
                    overlapped.Write((long)p * pageBytes, data);
                }

                // Parallel overlapped reads across 8 concurrent tasks must return exact data.
                var readTasks = Enumerable.Range(0, 8).Select(async worker =>
                {
                    var buf = new byte[pageBytes];
                    for (int iter = 0; iter < 32; iter++)
                    {
                        int p = (worker + iter) % pageCount;
                        await overlapped.ReadIntoAsync((long)p * pageBytes, buf);
                        Assert.Equal((byte)(p + 1), buf[0]);
                        Assert.Equal((byte)(p + 1), buf[pageBytes - 1]);
                    }
                }).ToArray();
                await Task.WhenAll(readTasks);

                // Synchronous ReadInto on the primary handle remains 0-byte allocated.
                var syncBuf = new byte[pageBytes];
                for (int i = 0; i < 64; i++) overlapped.ReadInto(0, syncBuf);
                long syncBefore = GC.GetAllocatedBytesForCurrentThread();
                for (int i = 0; i < 256; i++) overlapped.ReadInto(0, syncBuf);
                Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - syncBefore);
            }

            // 2. Production B-epsilon ephemeral buffer store wiring: EphemeralSyncStateClient opens overlapped handles
            //    for parallel ReadAndFreeBufferPageDirectAsync, while ordinary SyncStateClient stays synchronous.
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
            });
            using var meter = new Meter($"overlapped_sm_{Guid.NewGuid():N}");
            using var sm = new StateManagerSync<object>(
                new StateManagerOptions
                {
                    PersistentStorage = storage,
                    CachePageCount = 256,
                    MinCachePageCount = 64,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") },
                    // Legacy FileCache overlapped-handle path.
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = false }
                },
                NullLoggerFactory.Instance,
                meter,
                "overlapped_sm",
                new StreamMemoryManager("overlapped_sm"));
            await sm.InitializeAsync();

            var client = sm.GetOrCreateClient("op");
            var alloc = GlobalMemoryManager.Instance;
            // Ordinary ephemeral tree (e.g. Delta sink catalog, MultiJoin pad table) must NOT open an overlapped handle.
            var ordinaryEphemeral = await MultiJoinInputState.CreateWriter(client, "pad_ephemeral", new List<int> { 0 }, 1, alloc, ephemeral: true, pageSizeBytes: 64 * 1024);
            {
                var ordCol = Column.Create(alloc);
                var ordW = new MultiJoinWeightContainer(alloc);
                ordCol.Add(new Int64Value(1));
                ordW.Insert(0, new MultiJoinWeight(1));
                long ordPageId = ordinaryEphemeral.Staging.StoreBufferPageDirect(new ColumnKeyStorageContainer(1, new EventBatchData(new IColumn[] { ordCol }), 1), ordW);
                var ordStateClient = ordinaryEphemeral.Tree.GetType().GetField("m_stateClient", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(ordinaryEphemeral.Tree)!;
                var ordFileCache = Assert.IsType<FileCache>(ordStateClient.GetType().GetProperty("FileCacheForTests", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!.GetValue(ordStateClient));
                Assert.False(ordFileCache.HasOverlappedReadHandleForTests, "Ordinary ephemeral trees must NOT opt into overlapped Windows read handles.");
                using var ordRead = await ordinaryEphemeral.Staging.ReadAndFreeBufferPageDirectAsync(ordPageId);
                Assert.Equal(1, ordRead.Keys.Count);
            }

            // B-epsilon buffer store explicitly opts into overlapped Windows reads via useOverlappedBufferReads: true.
            var ephemeralWriter = await MultiJoinInputState.CreateWriter(client, "beps_pages_0", new List<int> { 0 }, 1, alloc, ephemeral: true, pageSizeBytes: 64 * 1024, useOverlappedBufferReads: true);

            var pageIds = new long[12];
            for (int i = 0; i < pageIds.Length; i++)
            {
                var col = Column.Create(alloc);
                var weights = new MultiJoinWeightContainer(alloc);
                for (int r = 0; r < 64; r++)
                {
                    col.Add(new Int64Value(i * 1000L + r));
                    weights.Insert(r, new MultiJoinWeight(1));
                }
                var keys = new ColumnKeyStorageContainer(1, new EventBatchData(new IColumn[] { col }), 64);
                pageIds[i] = ephemeralWriter.Staging.StoreBufferPageDirect(keys, weights);
            }

            // Verify the ephemeral store's FileCache has an active Windows overlapped read handle.
            var stateClientField = ephemeralWriter.Tree.GetType().GetField("m_stateClient", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var stateClient = stateClientField.GetValue(ephemeralWriter.Tree)!;
            var fileCacheProp = stateClient.GetType().GetProperty("FileCacheForTests", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var fileCache = Assert.IsType<FileCache>(fileCacheProp.GetValue(stateClient));
            Assert.True(fileCache.HasOverlappedReadHandleForTests, "Ephemeral B-epsilon buffer store must use Windows overlapped read handles.");

            // Parallel ReadAndFreeBufferPageDirectAsync across all 12 pages must succeed with exact rows.
            var pages = await Task.WhenAll(pageIds.Select(id => ephemeralWriter.Staging.ReadAndFreeBufferPageDirectAsync(id).AsTask()));
            try
            {
                for (int i = 0; i < pages.Length; i++)
                {
                    Assert.Equal(64, pages[i].Keys.Count);
                    Assert.Equal(i * 1000L, pages[i].Keys._data.Columns[0].GetValueAt(0, default).AsLong);
                }
            }
            finally
            {
                for (int i = 0; i < pages.Length; i++)
                {
                    pages[i].Dispose();
                }
            }
        }
        finally
        {
            if (Directory.Exists(runDir))
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }
    }
}
