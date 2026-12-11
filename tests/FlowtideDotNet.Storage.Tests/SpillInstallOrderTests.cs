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

using FlowtideDotNet.Storage.FileCache;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.Reservoir;
using FlowtideDotNet.Storage.Persistence.Reservoir.Internal;
using FlowtideDotNet.Storage.Persistence.Reservoir.MemoryDisk;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Buffers.Binary;
using System.Diagnostics.Metrics;
using Xunit;

namespace FlowtideDotNet.Storage.Tests
{
    public class SpillInstallOrderTests
    {
        private sealed class IntPage : TestPage
        {
            public IntPage(int value) : base(value) { }
        }

        private sealed class IntPageSerializer : IStateSerializer<IntPage>
        {
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void ClearTemporaryAllocations() { }
            public IntPage Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                var reader = new SequenceReader<byte>(bytes);
                if (!reader.TryReadLittleEndian(out int v))
                {
                    throw new InvalidOperationException("Corrupt test page.");
                }
                return new IntPage(v);
            }
            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);
            public void Dispose() { }
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata)
                where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void Serialize(in IBufferWriter<byte> bufferWriter, in IntPage value)
            {
                var span = bufferWriter.GetSpan(4);
                BinaryPrimitives.WriteInt32LittleEndian(span, value.Value);
                bufferWriter.Advance(4);
            }
            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(bufferWriter, (IntPage)value);
        }

        private sealed class EmptyMetadata : IStorageMetadata
        {
            public bool Updated { get; set; }
        }

        private sealed class BlockingWriteFileCache : IFileCache
        {
            private readonly IFileCache _inner;
            private readonly SemaphoreSlim _enteredWrite = new SemaphoreSlim(0);
            private ManualResetEventSlim? _gate;
            public int WriteCount;
            public long GatedWriteId = -1;

            public BlockingWriteFileCache(IFileCache inner) => _inner = inner;
            public IFileCache Inner => _inner;

            public void ArmWriteGate(ManualResetEventSlim gate) => Volatile.Write(ref _gate, gate);
            public Task WaitForWriteEnteredAsync() => _enteredWrite.WaitAsync();

            public void Write(long id, SerializableObject serializableObject)
            {
                Interlocked.Increment(ref WriteCount);
                var gate = Interlocked.Exchange(ref _gate, null);
                if (gate != null)
                {
                    Volatile.Write(ref GatedWriteId, id);
                    _enteredWrite.Release();
                    gate.Wait();
                }
                _inner.Write(id, serializableObject);
            }

            public ValueTask<ReadOnlyMemory<byte>> Read(long pageKey) => _inner.Read(pageKey);
            public ValueTask<T> Read<T>(long pageKey, IStateSerializer<T> serializer) where T : ICacheObject => _inner.Read(pageKey, serializer);
            public void Free(in long pageKey)
            {
                var freeGate = Interlocked.Exchange(ref _freeGate, null);
                if (freeGate != null)
                {
                    _freeEntered.Release();
                    freeGate.Wait();
                }
                _inner.Free(pageKey);
            }

            private readonly SemaphoreSlim _freeEntered = new SemaphoreSlim(0);
            private ManualResetEventSlim? _freeGate;
            public void ArmFreeGate(ManualResetEventSlim gate) => Volatile.Write(ref _freeGate, gate);
            public Task WaitForFreeEnteredAsync() => _freeEntered.WaitAsync();
            public void FreeAll(IEnumerable<long> keys) => _inner.FreeAll(keys);
            public void Flush() => _inner.Flush();
            public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
            public void Dispose() => _inner.Dispose();
        }

        private sealed class BlockingWriteFileCacheFactory : IFileCacheFactory
        {
            private readonly IFileCacheFactory _inner;
            public List<BlockingWriteFileCache> Created { get; } = new();

            public BlockingWriteFileCacheFactory(IFileCacheFactory inner) => _inner = inner;

            public IFileCache Create(string name, IMemoryAllocator memoryAllocator)
            {
                var cache = new BlockingWriteFileCache(_inner.Create(name, memoryAllocator));
                lock (Created) { Created.Add(cache); }
                return cache;
            }
        }

        [Fact]
        public async Task StaleEvictionCandidateDoesNotInstallBehindFastPathAddOrUpdate()
        {
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_install_fast_{Guid.NewGuid():N}");
            try
            {
                var factory = new BlockingWriteFileCacheFactory(new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = tempDir }));
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    new StateManagerOptions { PersistentStorage = storage, CachePageCount = 100, FileCacheFactory = factory },
                    NullLoggerFactory.Instance, new Meter("install_fast"), "install_fast", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = await manager.CreateClientAsync<IntPage, EmptyMetadata>(
                    "c1", new StateClientOptions<IntPage> { ValueSerializer = new IntPageSerializer() }, GlobalMemoryManager.Instance);
                var sync = (SyncStateClient<IntPage, EmptyMetadata>)client;

                var key = client.GetNewPageId();
                var page = new IntPage(10);
                client.AddOrUpdate(key, page);

                // Capture victim entry + version before fast-path AddOrUpdate bumps entry.Version.
                Assert.True(manager.TryPeekCacheEntry(key, out var entry));
                var staleVersion = entry!.Version;

                page.Value = 20;
                client.AddOrUpdate(key, page);
                Assert.True(entry.Version > staleVersion);

                // Evicting with the stale candidate version must NOT write or install any spill entry.
                var handled = await sync.Evict(new List<(S3FifoCacheEntry, long)> { (entry, staleVersion) }, isCleanup: false);
                Assert.Equal(1, handled);
                Assert.Equal(0, factory.Created.Single().WriteCount);
                Assert.False(sync.HasSpillVersionForTests(key));
            }
            finally
            {
                storage.Dispose();
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task AddOrUpdateReleasesPriorSpillOnBothFastAndSlowPaths()
        {
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_release_{Guid.NewGuid():N}");
            try
            {
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    new StateManagerOptions { PersistentStorage = storage, CachePageCount = 0, MinCachePageCount = 0, TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir } },
                    NullLoggerFactory.Instance, new Meter("release_test"), "release_test", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = await manager.CreateClientAsync<IntPage, EmptyMetadata>(
                    "c1", new StateClientOptions<IntPage> { ValueSerializer = new IntPageSerializer() }, GlobalMemoryManager.Instance);
                var sync = (SyncStateClient<IntPage, EmptyMetadata>)client;

                var key = client.GetNewPageId();
                client.AddOrUpdate(key, new IntPage(1));
                await manager.CacheTable.ForceCleanup();
                Assert.True(sync.HasSpillVersionForTests(key));

                // Reload into cache (read-back must NOT release the spill copy so unchanged re-eviction stays free).
                var loaded = await client.GetValue(key);
                Assert.NotNull(loaded);
                Assert.True(sync.HasSpillVersionForTests(key));

                // Slow-path AddOrUpdate (lookup slot was cleared by eviction and repopulated only on TryGetCacheValueFromCache, not GetValue_FromCache).
                loaded!.Value = 2;
                client.AddOrUpdate(key, loaded);
                loaded.Return();
                Assert.False(sync.HasSpillVersionForTests(key));

                // Re-evict at value 2, verify read-back, then fast-path AddOrUpdate releases spill again.
                await manager.CacheTable.ForceCleanup();
                Assert.True(sync.HasSpillVersionForTests(key));
                var loaded2 = await client.GetValue(key);
                Assert.Equal(2, loaded2!.Value);
                // Populate lookup table via GetValue hit and verify lookup hit counter increments before fast-path AddOrUpdate.
                var hitsBefore = sync.LookupTableHitsForTests;
                var hit = await client.GetValue(key);
                hit!.Return();
                var hit2 = await client.GetValue(key);
                hit2!.Return();
                Assert.True(sync.LookupTableHitsForTests > hitsBefore);

                loaded2.Value = 3;
                client.AddOrUpdate(key, loaded2);
                loaded2.Return();
                Assert.False(sync.HasSpillVersionForTests(key));

                // Commit reads value 3 from cache cleanly.
                await client.Commit();
                await manager.CheckpointAsync();
            }
            finally
            {
                storage.Dispose();
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task DeleteRacingInFlightEvictionInstallLeavesNoSpillEntry()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_del_race_{Guid.NewGuid():N}");
            try
            {
                var innerFactory = new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = tempDir });
                var factory = new BlockingWriteFileCacheFactory(innerFactory);
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    new StateManagerOptions { PersistentStorage = storage, CachePageCount = 0, MinCachePageCount = 0, FileCacheFactory = factory },
                    NullLoggerFactory.Instance, new Meter("del_race"), "del_race", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = await manager.CreateClientAsync<IntPage, EmptyMetadata>(
                    "c1", new StateClientOptions<IntPage> { ValueSerializer = new IntPageSerializer() }, GlobalMemoryManager.Instance);
                var sync = (SyncStateClient<IntPage, EmptyMetadata>)client;

                var key = client.GetNewPageId();
                client.AddOrUpdate(key, new IntPage(42));

                using var gate = new ManualResetEventSlim(false);
                var fc = factory.Created.Single();
                fc.ArmWriteGate(gate);

                var deleteContended = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                manager.CacheTable.DeleteContentionHookForTests = contendedKey =>
                {
                    if (contendedKey == key)
                    {
                        deleteContended.TrySetResult();
                    }
                };

                Task? evictTask = null;
                Task? deleteTask = null;
                try
                {
                    evictTask = Task.Run(() => manager.CacheTable.ForceCleanup());
                    await fc.WaitForWriteEnteredAsync().WaitAsync(TimeSpan.FromSeconds(5));

                    // Start Delete while eviction is inside FileCache.Write holding lock(entry).
                    deleteTask = Task.Run(() => client.Delete(key));
                    await deleteContended.Task.WaitAsync(TimeSpan.FromSeconds(5));
                }
                finally
                {
                    manager.CacheTable.DeleteContentionHookForTests = null;
                    gate.Set();
                }

                await Task.WhenAll(evictTask!, deleteTask!).WaitAsync(TimeSpan.FromSeconds(5));

                Assert.False(sync.HasSpillVersionForTests(key));
                Assert.False(sync.HasSpilledPages);
                Assert.Empty(((FlowtideDotNet.Storage.FileCache.FileCache)fc.Inner).GetLayoutForTests().Allocations);
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task FileCacheSpillTreeChecksVersionOnReadOwnedAndConditionalFree()
        {
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_spilltree_{Guid.NewGuid():N}");
            try
            {
                var serializer = new IntPageSerializer();
                using var fc = new FlowtideDotNet.Storage.FileCache.FileCache(new FileCacheOptions { DirectoryPath = tempDir }, "t", GlobalMemoryManager.Instance);
                using var spillTree = new FileCacheSpillTree(fc);

                spillTree.Write(100, version: 5, new SerializableObject(new IntPage(777), serializer));
                Assert.True(spillTree.HasVersion(100, 5));
                Assert.False(spillTree.HasVersion(100, 4));

                // ReadOwned rejects wrong expectedVersion.
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await spillTree.ReadOwnedAsync(100, expectedVersion: 4));

                // ReadOwned succeeds with exact version.
                using (var owned = await spillTree.ReadOwnedAsync(100, expectedVersion: 5))
                {
                    var decoded = serializer.Deserialize(new ReadOnlySequence<byte>(owned.Memory), owned.Length);
                    Assert.Equal(777, decoded.Value);
                }

                // Conditional Free with older writtenVersion preserves version 5.
                spillTree.Free(100, writtenVersion: 4);
                Assert.True(spillTree.HasVersion(100, 5));

                // Conditional Free with matching writtenVersion removes version 5.
                spillTree.Free(100, writtenVersion: 5);
                Assert.False(spillTree.ContainsKey(100));
                Assert.False(spillTree.HasSpilledPages);
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task DirectStagingBufferMethodsRoundTripAndDoNotPolluteSpillVersions()
        {
            var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_direct_{Guid.NewGuid():N}");
            try
            {
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    new StateManagerOptions { PersistentStorage = storage, TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = tempDir } },
                    NullLoggerFactory.Instance, new Meter("direct_test"), "direct_test", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = await manager.CreateClientAsync<IntPage, EmptyMetadata>(
                    "c1", new StateClientOptions<IntPage> { ValueSerializer = new IntPageSerializer() }, GlobalMemoryManager.Instance);
                var sync = (SyncStateClient<IntPage, EmptyMetadata>)client;

                var tempKey1 = client.AllocateTempPageId();
                var tempKey2 = client.AllocateTempPageId();
                client.WriteDirectToTempFileCache(tempKey1, new IntPage(1234));
                client.WriteDirectToTempFileCache(tempKey2, new IntPage(5678));

                Assert.Empty(sync.SpillVersionKeysForTests);

                var read1 = await client.ReadAndFreeFromTempFileCacheAsync(tempKey1);
                Assert.Equal(1234, read1.Value);

                client.FreeFromTempFileCache(tempKey2);
                Assert.Empty(sync.SpillVersionKeysForTests);
            }
            finally
            {
                storage.Dispose();
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task AddOrUpdateOnReloadedSpilledPageDoesNotBlockOnFileCacheFree()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_nonblock_release_{Guid.NewGuid():N}");
            try
            {
                var factory = new BlockingWriteFileCacheFactory(new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = tempDir }));
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    new StateManagerOptions { PersistentStorage = storage, CachePageCount = 0, MinCachePageCount = 0, FileCacheFactory = factory },
                    NullLoggerFactory.Instance, new Meter("nonblock_release"), "nonblock_release", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = await manager.CreateClientAsync<IntPage, EmptyMetadata>(
                    "c1", new StateClientOptions<IntPage> { ValueSerializer = new IntPageSerializer() }, GlobalMemoryManager.Instance);
                var sync = (SyncStateClient<IntPage, EmptyMetadata>)client;

                var key = client.GetNewPageId();
                client.AddOrUpdate(key, new IntPage(1));
                await manager.CacheTable.ForceCleanup();
                Assert.True(sync.HasSpillVersionForTests(key));

                var loaded = await client.GetValue(key);
                Assert.NotNull(loaded);

                using var freeGate = new ManualResetEventSlim(false);
                var fc = factory.Created.Single();
                fc.ArmFreeGate(freeGate);

                try
                {
                    loaded!.Value = 2;
                    var updateTask = Task.Run(() => client.AddOrUpdate(key, loaded));
                    // AddOrUpdate must NOT call FileCache.Free inline under m_lock (where Flush may hold FileCache.m_lock across fsync).
                    await updateTask.WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.False(sync.HasSpillVersionForTests(key));
                }
                finally
                {
                    freeGate.Set();
                    loaded?.Return();
                }

                // Verify deferred release physically removes the stale FileCache allocation on drain.
                var innerCache = (FlowtideDotNet.Storage.FileCache.FileCache)fc.Inner;
                var key2 = client.GetNewPageId();
                var p2 = new IntPage(10);
                client.AddOrUpdate(key2, p2);
                await manager.CacheTable.ForceCleanup();
                Assert.True(sync.HasSpillVersionForTests(key2));
                Assert.True(innerCache.GetLayoutForTests().Allocations.ContainsKey(key2));
                var loaded2 = await client.GetValue(key2);
                Assert.NotNull(loaded2);
                loaded2!.Value = 20;
                client.AddOrUpdate(key2, loaded2);
                Assert.False(sync.HasSpillVersionForTests(key2));
                try
                {
                    sync.SpillTreeForTests.OnEvictionPassEnded(wroteAny: false);
                    Assert.False(innerCache.GetLayoutForTests().Allocations.ContainsKey(key2));
                }
                finally
                {
                    loaded2.Return();
                }
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        private sealed class NoAllocationFileCache : IFileCache
        {
            public void Write(long key, SerializableObject value) { }
            public ValueTask<ReadOnlyMemory<byte>> Read(long key) => throw new NotSupportedException();
            public ValueTask<T> Read<T>(long key, IStateSerializer<T> serializer) where T : ICacheObject => throw new NotSupportedException();
            public void Free(in long key) { }
            public void FreeAll(IEnumerable<long> keys) { }
            public void Flush() { }
            public void ClearTemporaryAllocations() { }
            public void Dispose() { }
        }

        [Fact]
        public void WarmedDirectStagingTrackingDoesNotAllocatePerPage()
        {
            using var backend = new NoAllocationFileCache();
            using var tree = new FileCacheSpillTree(backend);
            var value = new SerializableObject(ReadOnlyMemory<byte>.Empty);
            for (long key = 0; key < 256; key++)
            {
                backend.Write(key, value);
                backend.Free(key);
                tree.WriteDirect(key, value);
                tree.FreeDirect(key);
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (long key = 0; key < 1000; key++)
            {
                backend.Write(key, value);
                backend.Free(key);
            }
            long backendAllocated = GC.GetAllocatedBytesForCurrentThread() - before;

            before = GC.GetAllocatedBytesForCurrentThread();
            for (long key = 0; key < 1000; key++)
            {
                tree.WriteDirect(key, value);
                tree.FreeDirect(key);
            }
            long adapterAllocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.True(adapterAllocated <= backendAllocated + 1024,
                $"1000 warmed staging round trips allocated {adapterAllocated} adapter bytes versus {backendAllocated} backend bytes.");
        }

        [Fact]
        public void WarmedDeferredReleaseDrainDoesNotAllocatePerRelease()
        {
            const int warmKeys = 256;
            const int measuredKeys = 1024;
            using var backend = new NoAllocationFileCache();
            using var tree = new FileCacheSpillTree(backend);
            var value = new SerializableObject(ReadOnlyMemory<byte>.Empty);
            tree.Write(-1, 1, value);
            for (long key = 0; key < warmKeys + measuredKeys; key++)
            {
                tree.Write(key, key + 2, value);
            }

            for (long key = 0; key < warmKeys; key++)
            {
                tree.ReleaseCurrent(key);
                if ((key & 7) == 7)
                {
                    tree.OnEvictionPassEnded(wroteAny: false);
                }
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            for (long key = warmKeys; key < warmKeys + measuredKeys; key++)
            {
                tree.ReleaseCurrent(key);
                if ((key & 7) == 7)
                {
                    tree.OnEvictionPassEnded(wroteAny: false);
                }
            }
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            Assert.True(allocated <= 1024,
                $"{measuredKeys} warmed release and drain cycles allocated {allocated} bytes.");
        }

        [Fact]
        public async Task DeleteOfAnotherPageDoesNotWaitForAnInFlightSpillWrite()
        {
            using var storage = new ReservoirPersistentStorage(new ReservoirStorageOptions { FileProvider = new MemoryFileProvider() });
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_delete_nowait_{Guid.NewGuid():N}");
            try
            {
                var factory = new BlockingWriteFileCacheFactory(new DefaultFileCacheFactory(new FileCacheOptions { DirectoryPath = tempDir }));
                using var manager = new StateManagerSync<StateManagerMetadata>(
                    new StateManagerOptions { PersistentStorage = storage, CachePageCount = 0, MinCachePageCount = 0, FileCacheFactory = factory },
                    NullLoggerFactory.Instance, new Meter("delete_nowait"), "delete_nowait", GlobalMemoryManager.Instance);
                await manager.InitializeAsync();
                await manager.CacheTable.StopCleanupTask();

                var client = await manager.CreateClientAsync<IntPage, EmptyMetadata>(
                    "c1", new StateClientOptions<IntPage> { ValueSerializer = new IntPageSerializer() }, GlobalMemoryManager.Instance);
                var k1 = client.GetNewPageId();
                var k2 = client.GetNewPageId();
                client.AddOrUpdate(k1, new IntPage(1));
                client.AddOrUpdate(k2, new IntPage(2));

                using var gate = new ManualResetEventSlim(false);
                var fc = factory.Created.Single();
                fc.ArmWriteGate(gate);

                Task? evictTask = null;
                try
                {
                    evictTask = Task.Run(() => manager.CacheTable.ForceCleanup());
                    await fc.WaitForWriteEnteredAsync().WaitAsync(TimeSpan.FromSeconds(15));
                    var other = Volatile.Read(ref fc.GatedWriteId) == k1 ? k2 : k1;

                    await Task.Run(() => client.Delete(other)).WaitAsync(TimeSpan.FromSeconds(15));
                }
                finally
                {
                    gate.Set();
                }
                await evictTask!.WaitAsync(TimeSpan.FromSeconds(15));
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }

        [Fact]
        public async Task SameKeyFreeAndResetWaitForInFlightWrite()
        {
            var tempDir = Path.Combine(Path.GetTempPath(), $"flowtide_inflight_wait_{Guid.NewGuid():N}");
            try
            {
                using var inner = new FlowtideDotNet.Storage.FileCache.FileCache(new FileCacheOptions { DirectoryPath = tempDir }, "c1", GlobalMemoryManager.Instance);
                using var blocking = new BlockingWriteFileCache(inner);
                using var tree = new FileCacheSpillTree(blocking);
                var serializer = new IntPageSerializer();

                // 1. Same-key Free must wait for an in-flight Write on that key.
                using (var gate = new ManualResetEventSlim(false))
                {
                    blocking.ArmWriteGate(gate);
                    var freeWaited = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    tree.InFlightWaitHookForTests = waitedKey =>
                    {
                        if (waitedKey == 100)
                        {
                            freeWaited.TrySetResult();
                        }
                    };

                    var writeTask = Task.Run(() => tree.Write(100, 1, new SerializableObject(new IntPage(1), serializer)));
                    Task? freeTask = null;
                    try
                    {
                        await blocking.WaitForWriteEnteredAsync().WaitAsync(TimeSpan.FromSeconds(15));
                        freeTask = Task.Run(() => tree.Free(100));
                        await freeWaited.Task.WaitAsync(TimeSpan.FromSeconds(15));
                        Assert.False(freeTask.IsCompleted);
                    }
                    finally
                    {
                        tree.InFlightWaitHookForTests = null;
                        gate.Set();
                    }
                    await Task.WhenAll(writeTask, freeTask!).WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.False(tree.HasSpillVersionForTests(100));
                }

                // 2. ResetTree must wait for any in-flight Write to finish before clearing state.
                using (var gate = new ManualResetEventSlim(false))
                {
                    blocking.ArmWriteGate(gate);
                    var resetWaited = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    tree.InFlightWaitHookForTests = waitedKey =>
                    {
                        if (waitedKey == -1)
                        {
                            resetWaited.TrySetResult();
                        }
                    };

                    var writeTask = Task.Run(() => tree.Write(200, 1, new SerializableObject(new IntPage(2), serializer)));
                    Task? resetTask = null;
                    try
                    {
                        await blocking.WaitForWriteEnteredAsync().WaitAsync(TimeSpan.FromSeconds(15));
                        resetTask = Task.Run(() => tree.ResetTree());
                        await resetWaited.Task.WaitAsync(TimeSpan.FromSeconds(15));
                        Assert.False(resetTask.IsCompleted);
                    }
                    finally
                    {
                        tree.InFlightWaitHookForTests = null;
                        gate.Set();
                    }
                    await Task.WhenAll(writeTask, resetTask!).WaitAsync(TimeSpan.FromSeconds(15));
                    Assert.False(tree.HasSpillVersionForTests(200));
                    Assert.False(tree.HasSpilledPages);
                }
            }
            finally
            {
                if (Directory.Exists(tempDir))
                {
                    try { Directory.Delete(tempDir, recursive: true); } catch { }
                }
            }
        }
    }
}
