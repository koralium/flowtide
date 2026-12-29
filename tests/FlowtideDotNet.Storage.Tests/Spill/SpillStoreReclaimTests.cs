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

using FlowtideDotNet.Storage.Comparers;
using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.LocalDisk;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.Tree;
using Microsoft.Extensions.Logging.Abstractions;
using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace FlowtideDotNet.Storage.Tests.Spill
{
    public sealed class SpillStoreReclaimTests
    {
        [Fact]
        public async Task ForcedSchedule_FlushVsReadOverwriteFreeAndReset_PreservesLatestAndReleasesDeadTiles()
        {
            using var streamMem = new StreamMemoryManager("spill_flush_race");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            var flushPaused = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var releaseFlush = new ManualResetEventSlim(false);
            int pauseOnce = 0;

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var treeA = store.CreateTreeHandle(SpillPlacementClass.Committing))
            using (var treeB = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                bool gateReleased = false;
                store.OnBeforeFlushChunkForTests = _ =>
                {
                    if (Interlocked.Exchange(ref pauseOnce, 1) == 0)
                    {
                        flushPaused.TrySetResult();
                        gateReleased = releaseFlush.Wait(TimeSpan.FromSeconds(10));
                    }
                };

                try
                {
                    byte[] k1v1 = SpillStoreTestHelpers.MakePattern(32 * 1024, 1, multiplier: 17);
                    byte[] k2v1 = SpillStoreTestHelpers.MakePattern(32 * 1024, 2, multiplier: 17);
                    byte[] k3v1 = SpillStoreTestHelpers.MakePattern(32 * 1024, 3, multiplier: 17);
                    byte[] b1v1 = SpillStoreTestHelpers.MakePattern(32 * 1024, 4, multiplier: 17);

                    treeA.Write(1, 1, new SerializableObject(new SpillTestPayload(k1v1), serializer));
                    treeA.Write(2, 1, new SerializableObject(new SpillTestPayload(k2v1), serializer));
                    treeA.Write(3, 1, new SerializableObject(new SpillTestPayload(k3v1), serializer));
                    treeB.Write(10, 1, new SerializableObject(new SpillTestPayload(b1v1), serializer));

                    // Start flushing chunk 0 and pause right before disk write.
                    var flushTask = store.FlushAllAsync();
                    await flushPaused.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    // While chunk 0 is paused in flusher:
                    // - Read k1 (taking a short chunk pin)
                    var readK1 = await treeA.ReadAsync(1, serializer);
                    Assert.Equal(k1v1, readK1.Data);

                    // - Overwrite k2 -> v2 (lands in new open chunk)
                    byte[] k2v2 = SpillStoreTestHelpers.MakePattern(32 * 1024, 22, multiplier: 17);
                    treeA.Write(2, 2, new SerializableObject(new SpillTestPayload(k2v2), serializer));

                    // - Free k3
                    treeA.Free(3);

                    // - Reset treeB completely
                    treeB.ResetTree();

                    // Let flusher resume and flush everything.
                    releaseFlush.Set();
                    await flushTask.WaitAsync(TimeSpan.FromSeconds(5));
                    await store.FlushAllAsync();
                    Assert.True(gateReleased, "Flush pause gate timed out before release.");

                    // Verify exact post-race state: k1=v1, k2=v2, k3=absent, treeB=empty.
                    Assert.Equal(k1v1, (await treeA.ReadAsync(1, serializer)).Data);
                    Assert.Equal(k2v2, (await treeA.ReadAsync(2, serializer)).Data);
                    Assert.False(treeA.ContainsKey(3));
                    Assert.False(treeB.ContainsKey(10));

                    // Free remaining live keys and verify all tiles and live packed bytes drop to exact zero.
                    treeA.Free(1);
                    treeA.Free(2);
                    Assert.Equal(0L, store.TileAllocator.InUseTiles);
                    Assert.Equal(0L, store.TileAllocator.LivePackedBytes);
                }
                finally
                {
                    releaseFlush.Set();
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task Collector_ReclaimsFragmentedPackedTilesIncludingPinnedVictim_AndSurvivesConcurrentMutation()
        {
            using var streamMem = new StreamMemoryManager("spill_collector_reclaim");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Write 60 × 32 KiB records (~8 per 256 KiB tile -> ~8 Packed tiles).
                var expected = new Dictionary<long, byte[]>();
                for (int i = 0; i < 60; i++)
                {
                    byte[] data = SpillStoreTestHelpers.MakePattern(32 * 1024, (byte)(i + 1), multiplier: 17);
                    expected[i] = data;
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(data), serializer));
                }
                await store.FlushAllAsync();

                long tilesBeforeFragment = store.TileAllocator.InUseTiles;
                Assert.True(tilesBeforeFragment >= 7, $"Expected >= 7 packed tiles, got {tilesBeforeFragment}");

                // Free 75% of records (keep only i % 4 == 0 -> 15 survivors of 32 KiB = 480 KiB -> fits in 2 tiles).
                for (int i = 0; i < 60; i++)
                {
                    if (i % 4 != 0)
                    {
                        handle.Free(i);
                        expected.Remove(i);
                    }
                }

                // Hold an active reader pin on survivor key 0's tile to verify pinned tiles can still be collected.
                Assert.True(handle.Table.TryGet(0, out var entry0));
                Assert.Equal(SpillLocationKind.LocalTile, entry0.LocationKind);
                uint pinnedTile = entry0.Location;
                Assert.True(store.TileAllocator.TryPinLiveTile(pinnedTile, out uint pinnedGen));

                // Inject concurrent mutation on key 4 (v1->v2) and delete of key 8 after scanning victims and right
                // before writing survivor tiles, exercising destination-tile rollback on concurrent updates.
                byte[] k4v2 = SpillStoreTestHelpers.MakePattern(32 * 1024, 240, multiplier: 17);
                int racedOnce = 0;
                store.OnBeforeCollectTileWriteForTests = _ =>
                {
                    if (Interlocked.Exchange(ref racedOnce, 1) == 0)
                    {
                        handle.Write(4, 2, new SerializableObject(new SpillTestPayload(k4v2), serializer));
                        expected[4] = k4v2;
                        handle.Free(8);
                        expected.Remove(8);
                    }
                };

                try
                {
                    int gain = store.RunCollectorPass(maxLiveBytesInclusive: SpillTileAllocator.MaxPackedTileUsableBytes * 65 / 100, maxCandidates: 32);
                    Assert.Equal(1, racedOnce);
                    Assert.True(gain > 0, $"Expected collector to reclaim fragmented tiles, got gain={gain}");
                    Assert.True(store.CollectedTilesTotal > 0);

                    // Pinned victim tile must now be RetiredPendingUnpin until unpinned.
                    var metaWhilePinned = store.TileAllocator.GetMetadataSnapshot(pinnedTile);
                    Assert.Equal(SpillTileState.RetiredPendingUnpin, metaWhilePinned.State);
                    Assert.True(store.TileAllocator.PinnedPendingReturnTiles >= 1);
                }
                finally
                {
                    store.OnBeforeCollectTileWriteForTests = null;
                    store.TileAllocator.UnpinTile(pinnedTile, pinnedGen);
                }

                // After unpin, pinned victim returns to Free and total in-use tiles is much smaller than before.
                Assert.Equal(0L, store.TileAllocator.PinnedPendingReturnTiles);
                await store.FlushAllAsync();
                Assert.True(store.TileAllocator.InUseTiles < tilesBeforeFragment,
                    $"Expected compacted tiles ({store.TileAllocator.InUseTiles}) < original ({tilesBeforeFragment}).");

                // Every surviving key (including mutated key 4 v2) reads back byte-for-byte exact; deleted key 8 is gone.
                Assert.False(handle.ContainsKey(8));
                foreach (var (k, bytes) in expected)
                {
                    var got = await handle.ReadAsync(k, serializer);
                    Assert.Equal(bytes, got.Data);
                }

                // Free every surviving key and verify zero stranded destination bytes or tiles.
                foreach (var k in expected.Keys)
                {
                    handle.Free(k);
                }
                Assert.Equal(0L, store.TileAllocator.InUseTiles);
                Assert.Equal(0L, store.TileAllocator.LivePackedBytes);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task EmergencyReserve_EnablesCollectionAndForwardProgressUnderTightMaxLocalDiskBytes()
        {
            using var streamMem = new StreamMemoryManager("spill_emergency_reserve");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            // 16 tiles total (8 normal + 8 emergency reserve).
            var opts = new SpillStoreOptions { MaxLocalDiskBytes = 16L * SpillLayout.TileSizeBytes };
            using (var store = new SpillStore(alloc, opts, spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Fill all 8 normal tiles with 32 KiB records (7 records per tile × 8 tiles = 56 records).
                for (int i = 0; i < 56; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(32 * 1024, (byte)i, multiplier: 17)), serializer));
                }
                await store.FlushAllAsync();
                Assert.Equal(8L, store.TileAllocator.InUseTiles);

                // Free ~75% of records (leaving <= 2 records live in every one of the 8 normal tiles — 0 free normal tiles).
                for (int i = 0; i < 56; i++)
                {
                    if (i % 4 != 0)
                    {
                        handle.Free(i);
                    }
                }
                Assert.Equal(8L, store.TileAllocator.InUseTiles);

                // Write 14 new 32 KiB records (needs 2 new tiles): flusher hits Declined on normal tiles,
                // invokes local collector using the emergency reserve, compacts the 8 fragmented tiles down to 2,
                // and flushes the new records cleanly without ever throwing SpillCapacityException.
                for (int i = 100; i < 114; i++)
                {
                    handle.Write(i, 1, new SerializableObject(new SpillTestPayload(SpillStoreTestHelpers.MakePattern(32 * 1024, (byte)(i - 100), multiplier: 17)), serializer));
                }
                await store.FlushAllAsync();
                Assert.Null(store.TerminalFailure);

                // Verify both surviving old keys and new keys read back intact.
                for (int i = 0; i < 56; i += 4)
                {
                    Assert.Equal(SpillStoreTestHelpers.MakePattern(32 * 1024, (byte)i, multiplier: 17), (await handle.ReadAsync(i, serializer)).Data);
                }
                for (int i = 100; i < 114; i++)
                {
                    Assert.Equal(SpillStoreTestHelpers.MakePattern(32 * 1024, (byte)(i - 100), multiplier: 17), (await handle.ReadAsync(i, serializer)).Data);
                }
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Fact]
        public async Task IdleDeepClean_TruncatesTrailingFreeExtentsBackToOs()
        {
            using var streamMem = new StreamMemoryManager("spill_idle_truncate");
            var alloc = streamMem.CreateOperatorMemoryManager("spill");
            var serializer = new SpillTestPayloadSerializer();
            var transport = new InMemoryFaultRawFileTransport(alignment: 4096, enforceAlignment: true);

            using (var store = new SpillStore(alloc, new SpillStoreOptions(), spillFilePath: null, transportOverride: transport))
            using (var handle = store.CreateTreeHandle(SpillPlacementClass.Committing))
            {
                // Write 260 × 240 KiB staging pages (> 1 full 256-tile extent -> grows to 2 extents = 512 tiles = 128 MiB).
                byte[] page = SpillStoreTestHelpers.MakePattern(240 * 1024, 3, multiplier: 17);
                for (int i = 0; i < 260; i++)
                {
                    handle.WriteDirect(i, new SerializableObject(new SpillTestPayload(page), serializer));
                }
                await store.FlushAllAsync();
                Assert.True(store.TileAllocator.TotalTiles >= 512);
                Assert.True(transport.Length >= 260L * SpillLayout.TileSizeBytes);

                // Free all pages and run IdleDeepClean -> must truncate all trailing free extents to 0.
                handle.ResetTree();
                Assert.Equal(0L, store.TileAllocator.InUseTiles);

                store.IdleDeepClean();
                Assert.Equal(0L, store.TileAllocator.TotalTiles);
                Assert.Equal(0L, transport.Length);
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task StateManagerSync_DualBackend_BPlusTreeEvictionCommitRecoveryAndDirectStaging(bool useSpillStore)
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_dual_spill_{useSpillStore}_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var streamMem = new StreamMemoryManager($"dual_{useSpillStore}");
                using var meter = new Meter($"dual_meter_{Guid.NewGuid():N}");
                using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                }))
                {
                    var options = new StateManagerOptions
                    {
                        PersistentStorage = persistent,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") },
                        CachePageCount = 32,
                        MinCachePageCount = 16,
                        DefaultBPlusTreePageSizeBytes = 1024,
                        SpillStoreOptions = new SpillStoreOptions
                        {
                            UseSpillStore = useSpillStore,
                            BufferBytes = 2L * 1024 * 1024
                        }
                    };

                    using (var sm = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, "dual_stream", streamMem))
                    {
                        await sm.InitializeAsync();
                        if (useSpillStore)
                        {
                            Assert.NotNull(sm.SpillStoreForTests);
                        }
                        else
                        {
                            Assert.Null(sm.SpillStoreForTests);
                        }

                        var client = sm.GetOrCreateClient("op1");
                        var treeAlloc = streamMem.CreateOperatorMemoryManager("op1");

                        // 1. Committed B+ tree under heavy eviction pressure (CachePageCount = 32, 1 KB pages, 2,000 keys).
                        var tree = await client.GetOrCreateTree("main", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
                        {
                            Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                            KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                            ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                            MemoryAllocator = treeAlloc,
                            UseByteBasedPageSizes = true
                        });

                        // 2. Ephemeral B+ tree under the same StateManagerSync.
                        var ephTree = await client.GetOrCreateEphemeralTree("eph", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
                        {
                            Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                            KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                            ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                            MemoryAllocator = treeAlloc,
                            UseByteBasedPageSizes = true
                        });

                        string pad = new string('x', 80);
                        for (long k = 0; k < 2000; k++)
                        {
                            await tree.Upsert(k, $"v1_{k}_{pad}");
                            await ephTree.Upsert(k, $"e1_{k}_{pad}");
                        }

                        // Overwrite half of the keys after eviction has spilled older versions.
                        for (long k = 0; k < 2000; k += 2)
                        {
                            await tree.Upsert(k, $"v2_{k}_{pad}");
                        }

                        // Verify ephemeral tree actually reads back spilled values intact.
                        for (long k = 0; k < 2000; k += 17)
                        {
                            var (ephFound, ephVal) = await ephTree.GetValue(k);
                            Assert.True(ephFound);
                            Assert.Equal($"e1_{k}_{pad}", ephVal);
                        }

                        if (useSpillStore)
                        {
                            // Exercise direct staging (WriteDirect -> disk flush -> ReadAndFreeDirectAsync) on the live SpillStore.
                            using var directHandle = sm.SpillStoreForTests!.CreateTreeHandle(SpillPlacementClass.Committing);
                            var directSerializer = new SpillTestPayloadSerializer();
                            byte[] stagedPayload = SpillStoreTestHelpers.MakePattern(64 * 1024, seed: 77, multiplier: 17);
                            directHandle.WriteDirect(999_001L, new SerializableObject(new SpillTestPayload(stagedPayload), directSerializer));
                            Assert.False(directHandle.HasSpilledPages);
                            await sm.SpillStoreForTests.FlushAllAsync();
                            Assert.True(sm.SpillStoreForTests.FlushedChunksTotal > 0, "Expected disk flushes under SpillStore.");
                            var directRead = await directHandle.ReadAndFreeDirectAsync(999_001L, directSerializer);
                            Assert.Equal(stagedPayload, directRead.Data);
                            Assert.False(directHandle.ContainsKey(999_001L));
                        }

                        // Commit & checkpoint.
                        await tree.Commit();
                        sm.Metadata = 42;
                        await sm.CheckpointAsync();

                        // Verify every key reads back exact after checkpoint.
                        for (long k = 0; k < 2000; k++)
                        {
                            var (found, val) = await tree.GetValue(k);
                            Assert.True(found);
                            Assert.Equal((k % 2 == 0 ? $"v2_{k}_{pad}" : $"v1_{k}_{pad}"), val);
                        }

                        // Write more uncommitted updates, then recover to checkpoint (resets spill trees & restores checkpointed state).
                        for (long k = 0; k < 500; k++)
                        {
                            await tree.Upsert(k, $"uncommitted_{k}_{pad}");
                        }

                        await sm.InitializeAsync(checkpointVersion: sm.LastCompletedCheckpointVersion);
                        Assert.Equal(42, sm.Metadata);

                        for (long k = 0; k < 500; k++)
                        {
                            var (found, val) = await tree.GetValue(k);
                            Assert.True(found);
                            Assert.Equal((k % 2 == 0 ? $"v2_{k}_{pad}" : $"v1_{k}_{pad}"), val);
                        }

                        // Verify IdleDeepClean runs cleanly after recovery.
                        sm.SpillStoreForTests?.IdleDeepClean();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Fact]
        public void SpillStoreOptions_ResolveUseSpillStore_DefaultsTrueAndRespectsExplicitValues()
        {
            Assert.Equal("Flowtide.UseSpillStore", SpillStoreOptions.UseSpillStoreSwitchName);
            Assert.True(new SpillStoreOptions().ResolveUseSpillStore());
            Assert.False(new SpillStoreOptions { UseSpillStore = false }.ResolveUseSpillStore());
            Assert.True(new SpillStoreOptions { UseSpillStore = true }.ResolveUseSpillStore());
        }

        [Fact]
        public async Task StateManagerSync_AppContextSwitchFalse_SelectsLegacyUnlessExplicitTrue()
        {
            const string childEnv = "FLOWTIDE_TEST_APPCONTEXT_SWITCH_CHILD";
            if (Environment.GetEnvironmentVariable(childEnv) == "1")
            {
                // Isolated child process: mutate the real process-wide AppContext switch safely.
                AppContext.SetSwitch(SpillStoreOptions.UseSpillStoreSwitchName, false);
                Assert.False(new SpillStoreOptions().ResolveUseSpillStore());
                Assert.True(new SpillStoreOptions { UseSpillStore = true }.ResolveUseSpillStore());

                string runDir = Path.Combine(Path.GetTempPath(), $"ft_spill_sw_{Guid.NewGuid():N}");
                Directory.CreateDirectory(runDir);
                try
                {
                    await VerifyBackendSelectionAndSpillRoundTripAsync(runDir, "unset", useSpillStore: null, expectSpillStore: false);
                    await VerifyBackendSelectionAndSpillRoundTripAsync(runDir, "explicit_true", useSpillStore: true, expectSpillStore: true);
                }
                finally
                {
                    try { Directory.Delete(runDir, recursive: true); } catch { }
                }
                return;
            }

            string assemblyPath = typeof(SpillStoreReclaimTests).Assembly.Location;
            string fqName = $"{typeof(SpillStoreReclaimTests).FullName}.{nameof(StateManagerSync_AppContextSwitchFalse_SelectsLegacyUnlessExplicitTrue)}";
            var psi = new ProcessStartInfo(Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") ?? "dotnet")
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false
            };
            psi.ArgumentList.Add("vstest");
            psi.ArgumentList.Add(assemblyPath);
            psi.ArgumentList.Add($"--TestCaseFilter:FullyQualifiedName={fqName}");
            psi.Environment[childEnv] = "1";
            psi.Environment["DOTNET_CLI_UI_LANGUAGE"] = "en";

            using var proc = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start isolated vstest child process.");
            var stdoutTask = proc.StandardOutput.ReadToEndAsync();
            var stderrTask = proc.StandardError.ReadToEndAsync();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            bool timedOut = false;
            try
            {
                await proc.WaitForExitAsync(timeout.Token);
            }
            catch (OperationCanceledException)
            {
                timedOut = true;
            }
            finally
            {
                if (!proc.HasExited)
                {
                    try { proc.Kill(entireProcessTree: true); } catch { }
                    try { await proc.WaitForExitAsync(); } catch { }
                }
            }
            string stdout = string.Empty;
            string stderr = string.Empty;
            try
            {
                await Task.WhenAll(stdoutTask, stderrTask).WaitAsync(TimeSpan.FromSeconds(5));
                stdout = await stdoutTask;
                stderr = await stderrTask;
            }
            catch
            {
            }
            Assert.False(timedOut, $"Isolated AppContext switch child timed out after 60 seconds.\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}");
            Assert.True(proc.ExitCode == 0, $"Isolated AppContext switch child failed (exit {proc.ExitCode}):\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}");
            Assert.Contains("Passed!", stdout, StringComparison.Ordinal);
        }

        private static async Task VerifyBackendSelectionAndSpillRoundTripAsync(string runDir, string label, bool? useSpillStore, bool expectSpillStore)
        {
            using var streamMem = new StreamMemoryManager($"sw_{label}_{Guid.NewGuid():N}");
            using var meter = new Meter($"sw_meter_{label}_{Guid.NewGuid():N}");
            using var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
            {
                FileProvider = new MemoryFileProvider()
            });
            var diagnostics = new FlowtideDotNet.Storage.Tree.Diagnostics.TreeDiagnosticsRecorder();
            var options = new StateManagerOptions
            {
                PersistentStorage = persistent,
                TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, label, "tmp") },
                CachePageCount = 0,
                MinCachePageCount = 0,
                TreeDiagnostics = diagnostics,
                SpillStoreOptions = new SpillStoreOptions { UseSpillStore = useSpillStore }
            };

            using (var sm = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, $"sw_{label}", streamMem))
            {
                await sm.InitializeAsync();
                // Pages leave the cache only when the test evicts them.
                await sm.CacheTable.StopCleanupTask();
                if (expectSpillStore)
                {
                    Assert.NotNull(sm.SpillStoreForTests);
                }
                else
                {
                    Assert.Null(sm.SpillStoreForTests);
                }

                var client = sm.GetOrCreateClient("op");
                var tree = await client.GetOrCreateTree("t", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
                {
                    BucketSize = 8,
                    Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                    KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                    ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                    MemoryAllocator = streamMem.CreateOperatorMemoryManager("op")
                });
                string pad = new string('z', 16);
                for (long k = 0; k < 200; k++)
                {
                    await tree.Upsert(k, $"{k}_{pad}");
                }
                for (int pass = 0; pass < 20 && sm.CacheTable.Count > 0; pass++)
                {
                    await sm.CacheTable.ForceCleanup();
                }
                Assert.Equal(0, sm.CacheTable.Count);
                for (long k = 0; k < 200; k++)
                {
                    var (found, val) = await tree.GetValue(k);
                    Assert.True(found);
                    Assert.Equal($"{k}_{pad}", val);
                }
                Assert.True(diagnostics.GetFetches().Sum(x => x.Leaf.SpillReads + x.Internal.SpillReads + x.Other.SpillReads) > 0, $"{label}: no page was read back from spill");
            }

            Assert.Equal(0L, streamMem.GetAllocatedMemory());
        }

        [Theory]
        [InlineData(null, false, false, true)]
        [InlineData(null, false, true, true)]
        [InlineData(false, false, false, false)]
        [InlineData(true, false, false, true)]
        [InlineData(null, true, false, false)]
        [InlineData(true, true, false, false)]
        public async Task StateManagerSync_SpillStoreSelection_DefaultOnOptOutAndCustomFactoryPrecedence(
            bool? useSpillStore,
            bool useCustomFileCacheFactory,
            bool nullSpillStoreOptions,
            bool expectSpillStore)
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_spill_sel_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var streamMem = new StreamMemoryManager($"sel_{Guid.NewGuid():N}");
                using var meter = new Meter($"sel_meter_{Guid.NewGuid():N}");
                using var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new LocalDiskProvider(Path.Combine(runDir, "p"))
                });
                var tmpOpts = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") };
                var options = new StateManagerOptions
                {
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = tmpOpts,
                    FileCacheFactory = useCustomFileCacheFactory ? new DefaultFileCacheFactory(tmpOpts) : null,
                    SpillStoreOptions = nullSpillStoreOptions ? null! : new SpillStoreOptions { UseSpillStore = useSpillStore }
                };

                // Verify both initial startup and same-instance Dispose -> re-InitializeAsync preserve backend selection cleanly.
                using (var sm = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, "sel_stream", streamMem))
                {
                    SpillStore? previous = null;
                    for (int cycle = 0; cycle < 2; cycle++)
                    {
                        await sm.InitializeAsync();
                        if (expectSpillStore)
                        {
                            Assert.NotNull(sm.SpillStoreForTests);
                            Assert.NotSame(previous, sm.SpillStoreForTests);
                            previous = sm.SpillStoreForTests;
                        }
                        else
                        {
                            Assert.Null(sm.SpillStoreForTests);
                        }
                        sm.Dispose();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Theory]
        [InlineData(null, true)]
        [InlineData(false, false)]
        public async Task StateManagerSync_SameInstanceStopStart_RecreatesBackendAndSpillsAfterRestart(bool? useSpillStore, bool expectSpillStore)
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_spill_restart_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                using var streamMem = new StreamMemoryManager($"rs_{Guid.NewGuid():N}");
                using var meter = new Meter($"rs_meter_{Guid.NewGuid():N}");
                using var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                var diagnostics = new FlowtideDotNet.Storage.Tree.Diagnostics.TreeDiagnosticsRecorder();
                var options = new StateManagerOptions
                {
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "tmp") },
                    CachePageCount = 0,
                    MinCachePageCount = 0,
                    TreeDiagnostics = diagnostics,
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = useSpillStore }
                };

                // Stop/start path: Dispose then InitializeAsync on the same instance.
                using (var sm = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, "rs_stream", streamMem))
                {
                    SpillStore? previous = null;
                    for (int cycle = 0; cycle < 2; cycle++)
                    {
                        await sm.InitializeAsync();
                        // Pages leave the cache only when the test evicts them.
                        await sm.CacheTable.StopCleanupTask();
                        if (expectSpillStore)
                        {
                            Assert.NotNull(sm.SpillStoreForTests);
                            Assert.NotSame(previous, sm.SpillStoreForTests);
                            previous = sm.SpillStoreForTests;
                        }
                        else
                        {
                            Assert.Null(sm.SpillStoreForTests);
                        }

                        long spillReadsBefore = diagnostics.GetFetches().Sum(x => x.Leaf.SpillReads + x.Internal.SpillReads + x.Other.SpillReads);
                        var client = sm.GetOrCreateClient("op");
                        var tree = await client.GetOrCreateTree($"t{cycle}", new BPlusTreeOptions<long, string, ListKeyContainer<long>, ListValueContainer<string>>
                        {
                            BucketSize = 8,
                            Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                            KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                            ValueSerializer = new ValueListSerializer<string>(new StringSerializer()),
                            MemoryAllocator = streamMem.CreateOperatorMemoryManager($"op{cycle}")
                        });
                        string pad = new string('z', 16);
                        for (long k = 0; k < 200; k++)
                        {
                            await tree.Upsert(k, $"{cycle}_{k}_{pad}");
                        }
                        for (int pass = 0; pass < 20 && sm.CacheTable.Count > 0; pass++)
                        {
                            await sm.CacheTable.ForceCleanup();
                        }
                        Assert.Equal(0, sm.CacheTable.Count);
                        for (long k = 0; k < 200; k++)
                        {
                            var (found, val) = await tree.GetValue(k);
                            Assert.True(found);
                            Assert.Equal($"{cycle}_{k}_{pad}", val);
                        }
                        long spillReadsAfter = diagnostics.GetFetches().Sum(x => x.Leaf.SpillReads + x.Internal.SpillReads + x.Other.SpillReads);
                        Assert.True(spillReadsAfter > spillReadsBefore, $"cycle {cycle}: no page was read back from spill");

                        sm.Dispose();
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Theory]
        [InlineData(null, false)]
        [InlineData(false, false)]
        [InlineData(null, true)]
        [InlineData(false, true)]
        public async Task StateManagerSync_LongStreamNameInitializesWithBothBackends(bool? useSpillStore, bool unicode)
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_ln_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                string longName = unicode
                    ? string.Concat(Enumerable.Repeat("αβγ🚀\x1b", 55))
                    : new string('a', 220);
                using var streamMem = new StreamMemoryManager($"ln_{Guid.NewGuid():N}");
                using var meter = new Meter($"ln_meter_{Guid.NewGuid():N}");
                using var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                });
                var options = new StateManagerOptions
                {
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(runDir, "t") },
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = useSpillStore }
                };

                using (var sm = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, longName, streamMem))
                {
                    await sm.InitializeAsync();
                    if (useSpillStore == false)
                    {
                        Assert.Null(sm.SpillStoreForTests);
                    }
                    else
                    {
                        Assert.NotNull(sm.SpillStoreForTests);
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(null, true)]
        public async Task StateManagerSync_UncreatableTemporaryDirectory_FailsFastWithSpillStoreAndDefersWithLegacy(
            bool? useSpillStore,
            bool expectStartupFailure)
        {
            string runDir = Path.Combine(Path.GetTempPath(), $"ft_spill_nodir_{Guid.NewGuid():N}");
            Directory.CreateDirectory(runDir);
            try
            {
                string blocker = Path.Combine(runDir, "blocker");
                File.WriteAllText(blocker, string.Empty);
                using var streamMem = new StreamMemoryManager($"nodir_{Guid.NewGuid():N}");
                using var meter = new Meter($"nodir_meter_{Guid.NewGuid():N}");
                using (var persistent = new ReservoirPersistentStorage(new ReservoirStorageOptions
                {
                    FileProvider = new MemoryFileProvider()
                }))
                {
                    var options = new StateManagerOptions
                    {
                        PersistentStorage = persistent,
                        TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(blocker, "tmp") },
                        SpillStoreOptions = new SpillStoreOptions { UseSpillStore = useSpillStore }
                    };

                    using (var sm = new StateManagerSync<int>(options, NullLoggerFactory.Instance, meter, "nodir_stream", streamMem))
                    {
                        if (expectStartupFailure)
                        {
                            await Assert.ThrowsAnyAsync<IOException>(() => sm.InitializeAsync());
                        }
                        else
                        {
                            await sm.InitializeAsync();
                            await sm.CheckpointAsync();
                        }
                    }
                }

                Assert.Equal(0L, streamMem.GetAllocatedMemory());
            }
            finally
            {
                try { Directory.Delete(runDir, recursive: true); } catch { }
            }
        }
    }
}
