using FlowtideDotNet.Core.Operators;
using FlowtideDotNet.Core.Operators.Join.MultiJoin;
using FlowtideDotNet.Storage;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace FlowtideDotNet.Core.Tests.Operators;

public class BEpsilonReviewB4OverlappedRestartTests
{
    [Fact]
    public async Task BufferStore_AfterRestartCleanup_KeepsOverlappedReadOptIn()
    {
        string runDir = Path.Combine(Path.GetTempPath(), "review_b4_overlapped_restart_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(runDir);
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
            });
            var alloc = GlobalMemoryManager.Instance;
            var keyOrder = new List<int> { 0 };

            // First generation: BEpsilonTreeStage.EnsureBufferStoresAsync opens "{prefix}_beps_pages_0" with the opt-in.
            using (var meter1 = new Meter($"b4_restart_1_{Guid.NewGuid():N}"))
            {
                var sm1 = new StateManagerSync<object>(Options(storage, runDir), NullLoggerFactory.Instance, meter1, "b4_restart", new StreamMemoryManager("b4_restart_1"));
                try
                {
                    await sm1.InitializeAsync();
                    var client1 = sm1.GetOrCreateClient("op");
                    var first = await MultiJoinInputState.CreateWriter(client1, "stg0_beps_pages_0", keyOrder, 1, alloc, ephemeral: true, pageSizeBytes: 4096, useOverlappedBufferReads: true);
                    Assert.NotNull(OverlappedFileCache(first));
                    await sm1.CheckpointAsync();
                }
                finally
                {
                    sm1.Dispose();
                }
            }

            // Second generation after a restart: the name survives in the checkpointed client metadata.
            using var meter2 = new Meter($"b4_restart_2_{Guid.NewGuid():N}");
            using var sm2 = new StateManagerSync<object>(Options(storage, runDir), NullLoggerFactory.Instance, meter2, "b4_restart", new StreamMemoryManager("b4_restart_2"));
            await sm2.InitializeAsync();
            var client2 = sm2.GetOrCreateClient("op");
            Assert.True(client2.StateExists("stg0_beps_pages_0"));

            // StagedTreeCoordinator.InitializeOrRestore clears surviving stores first (StagedTree.InitializeAsync).
            await new StagedTree(keyOrder, 1, "stg0").InitializeAsync(client2, alloc);

            // Then BEpsilonTreeStage.EnsureBufferStoresAsync opens the same name with the opt-in.
            var store = await MultiJoinInputState.CreateWriter(client2, "stg0_beps_pages_0", keyOrder, 1, alloc, ephemeral: true, pageSizeBytes: 4096, useOverlappedBufferReads: true);
            Assert.True(OverlappedFileCache(store) != null, "A B-epsilon buffer store reopened after a restart must keep its overlapped read opt-in.");
        }
        finally
        {
            if (Directory.Exists(runDir))
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }
    }

    [Fact]
    public async Task SecondaryStageBufferStore_AfterRestartCleanup_KeepsOverlappedReadOptIn()
    {
        string runDir = Path.Combine(Path.GetTempPath(), "review_b4_sec_restart_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(runDir);
        try
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
            });
            var alloc = GlobalMemoryManager.Instance;
            var keyOrder = new List<int> { 0 };

            using (var meter1 = new Meter($"b4_sec_restart_1_{Guid.NewGuid():N}"))
            {
                var sm1 = new StateManagerSync<object>(Options(storage, runDir), NullLoggerFactory.Instance, meter1, "b4_sec_restart", new StreamMemoryManager("b4_sec_restart_1"));
                try
                {
                    await sm1.InitializeAsync();
                    var client1 = sm1.GetOrCreateClient("op");
                    var first = await MultiJoinInputState.CreateWriter(client1, "sec0_beps_pages_0", keyOrder, 1, alloc, ephemeral: true, pageSizeBytes: 4096, useOverlappedBufferReads: true);
                    Assert.NotNull(OverlappedFileCache(first));
                    await sm1.CheckpointAsync();
                }
                finally
                {
                    sm1.Dispose();
                }
            }

            using var meter2 = new Meter($"b4_sec_restart_2_{Guid.NewGuid():N}");
            using var sm2 = new StateManagerSync<object>(Options(storage, runDir), NullLoggerFactory.Instance, meter2, "b4_sec_restart", new StreamMemoryManager("b4_sec_restart_2"));
            await sm2.InitializeAsync();
            var client2 = sm2.GetOrCreateClient("op");
            Assert.True(client2.StateExists("sec0_beps_pages_0"));

            await MultiJoinSecondaryStage.CleanupEphemeralStoresAsync(client2, "sec0", keyOrder, 1, alloc);

            var store = await MultiJoinInputState.CreateWriter(client2, "sec0_beps_pages_0", keyOrder, 1, alloc, ephemeral: true, pageSizeBytes: 4096, useOverlappedBufferReads: true);
            Assert.True(OverlappedFileCache(store) != null, "A MultiJoin secondary B-epsilon buffer store reopened after restart cleanup must keep its overlapped read opt-in.");
        }
        finally
        {
            if (Directory.Exists(runDir))
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }
    }

    private static StateManagerOptions Options(ReservoirPersistentStorage storage, string runDir) => new StateManagerOptions
    {
        PersistentStorage = storage,
        CachePageCount = 256,
        MinCachePageCount = 64,
        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") },
        // Legacy FileCache overlapped-read opt-in path.
        SpillStoreOptions = new SpillStoreOptions { UseSpillStore = false }
    };

    private static object? OverlappedFileCache(MultiJoinTreeWriter writer)
    {
        var stateClient = writer.Tree.GetType().GetField("m_stateClient", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(writer.Tree)!;
        for (var type = stateClient.GetType(); type != null; type = type.BaseType)
        {
            var spillField = type.GetField("m_spillTree", BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.DeclaredOnly);
            if (spillField != null)
            {
                var spillTree = spillField.GetValue(stateClient)!;
                var overlappedField = spillTree.GetType().GetField("_overlappedFileCache", BindingFlags.Instance | BindingFlags.NonPublic);
                if (overlappedField != null)
                {
                    return overlappedField.GetValue(spillTree);
                }
            }
        }
        throw new InvalidOperationException("m_spillTree._overlappedFileCache not found");
    }
}
