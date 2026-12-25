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
using FlowtideDotNet.Storage.FileCache.Internal;
using FlowtideDotNet.Storage.FileCache.Internal.Unix;
using FlowtideDotNet.Storage.Memory;
using FlowtideDotNet.Storage.Persistence.CacheStorage;
using FlowtideDotNet.Storage.Serializers;
using FlowtideDotNet.Storage.Spill;
using FlowtideDotNet.Storage.StateManager;
using FlowtideDotNet.Storage.StateManager.Internal;
using FlowtideDotNet.Storage.StateManager.Internal.Sync;
using FlowtideDotNet.Storage.Tree;
using FlowtideDotNet.Storage.Tree.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using System.Buffers;
using System.Diagnostics.Metrics;
using System.Runtime.InteropServices;

namespace FlowtideDotNet.Storage.Tests
{
    [CollectionDefinition("FileCacheConcurrencySerial", DisableParallelization = true)]
    public sealed class FileCacheConcurrencySerialCollection { }

    [Collection("FileCacheConcurrencySerial")]
    public sealed class FileCacheConcurrencyTests
    {
        private sealed class BytePayload : ICacheObject
        {
            public readonly byte[] Data;
            private int _rentCount;
            private bool _removed;

            public BytePayload(byte[] data, int initialRent = 1)
            {
                Data = data;
                _rentCount = initialRent;
            }

            public int ByteSize => Data.Length;
            public int RentCount => Volatile.Read(ref _rentCount);
            public bool RemovedFromCache { get => _removed; set => _removed = value; }
            public void EnterWriteLock() { }
            public void ExitWriteLock() { }
            public void Return() => Interlocked.Decrement(ref _rentCount);
            public bool TryRent()
            {
                Interlocked.Increment(ref _rentCount);
                return true;
            }
            public bool TryReclaimForEviction()
            {
                _removed = true;
                return true;
            }
        }

        private sealed class BytePayloadSerializer : IStateSerializer<BytePayload>
        {
            public void ClearTemporaryAllocations() { }
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void Dispose() { }

            public BytePayload Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                if (bytes.Length != length)
                {
                    throw new InvalidOperationException($"Expected {length} bytes, got {bytes.Length}.");
                }
                var arr = new byte[length];
                bytes.CopyTo(arr);
                return new BytePayload(arr);
            }

            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);

            public void Serialize(in IBufferWriter<byte> bufferWriter, in BytePayload value)
            {
                var span = bufferWriter.GetSpan(value.Data.Length);
                value.Data.CopyTo(span);
                bufferWriter.Advance(value.Data.Length);
            }

            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => Serialize(in bufferWriter, (BytePayload)value);
        }

        private sealed class GatedMemoryWriter : IFileCacheWriter
        {
            private readonly object _storeLock = new object();
            private readonly Dictionary<long, byte[]> _written = new Dictionary<long, byte[]>();
            private volatile bool _disposed;

            public int DisposeCount;
            public bool ThrowOnNextWrite;
            public Action<long>? OnWriteStart;
            public Action<long>? OnReadStart;
            public readonly List<long> WritePositions = new List<long>();

            public void Write(long position, Memory<byte> data)
            {
                if (_disposed)
                {
                    throw new ObjectDisposedException(nameof(GatedMemoryWriter));
                }
                OnWriteStart?.Invoke(position);
                if (ThrowOnNextWrite)
                {
                    ThrowOnNextWrite = false;
                    throw new IOException("Injected segment write failure");
                }
                if (_disposed)
                {
                    throw new ObjectDisposedException(nameof(GatedMemoryWriter));
                }
                lock (_storeLock)
                {
                    WritePositions.Add(position);
                    _written[position] = data.ToArray();
                }
            }

            public ReadOnlyMemory<byte> Read(long position, int length)
            {
                if (_disposed)
                {
                    throw new ObjectDisposedException(nameof(GatedMemoryWriter));
                }
                OnReadStart?.Invoke(position);
                if (_disposed)
                {
                    throw new ObjectDisposedException(nameof(GatedMemoryWriter));
                }
                lock (_storeLock)
                {
                    return _written[position].AsMemory(0, length);
                }
            }

            public T Read<T>(long position, int length, IStateSerializer<T> serializer) where T : ICacheObject
            {
                var mem = Read(position, length);
                return serializer.Deserialize(new ReadOnlySequence<byte>(mem), length);
            }

            public void Flush() { }
            public void ClearTemporaryAllocations() { }

            public void Dispose()
            {
                _disposed = true;
                Interlocked.Increment(ref DisposeCount);
            }
        }

        [Fact]
        public async Task WriteDoesNotExposeUncommittedKeyAndSurvivesConcurrentFreeOnSameSegment()
        {
            var writer = new GatedMemoryWriter();
            var writeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            var dir = Path.Combine(Path.GetTempPath(), $"fc_conc_write_{Guid.NewGuid():N}");
            using var fc = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = dir, SegmentSize = 1024 * 1024 },
                "test",
                GlobalMemoryManager.Instance,
                _ => writer);

            var serializer = new BytePayloadSerializer();
            var payload1 = new BytePayload(new byte[] { 1, 2, 3, 4 });
            var payload2 = new BytePayload(new byte[] { 5, 6, 7, 8 });

            // Seed key 1 in segment 0 first.
            fc.Write(1L, new SerializableObject(payload1, serializer));

            // Gate Write(42) mid-I/O (outside m_lock, holding m_writeLock).
            writer.OnWriteStart = _ =>
            {
                writeEntered.TrySetResult();
                releaseWrite.Task.GetAwaiter().GetResult();
            };

            var writeTask = Task.Run(() => fc.Write(42L, new SerializableObject(payload2, serializer)));
            try
            {
                await writeEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Before disk write completes, key 42 must NOT be visible (F3) and GetLayoutForTests must skip sentinel (R2-F12).
                Assert.False(fc.Exists(42L));
                var midLayout = fc.GetLayoutForTests();
                Assert.Equal(1, midLayout.AllocatedNodeCount);
                Assert.DoesNotContain(long.MinValue, midLayout.Allocations.Keys);

                // Free(1) takes ONLY m_lock (does NOT block on m_writeLock) while Write(42) is active:
                // segment 0 must NOT be disposed because Write(42)'s reserved node & EnterIo keep it alive (F1).
                fc.Free(1L);
                Assert.False(fc.Exists(1L));
                Assert.Equal(0, Volatile.Read(ref writer.DisposeCount));
            }
            finally
            {
                releaseWrite.TrySetResult();
            }
            await writeTask.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.True(fc.Exists(42L));
            var readBack = await fc.Read(42L, serializer);
            Assert.Equal(payload2.Data, readBack.Data);

            fc.Free(42L);
            Assert.Equal(1, Volatile.Read(ref writer.DisposeCount));
        }

        [Fact]
        public void FailedWriteRollsBackReservedSlotWithoutPublishingKey()
        {
            var writer = new GatedMemoryWriter { ThrowOnNextWrite = true };
            var dir = Path.Combine(Path.GetTempPath(), $"fc_conc_fail_{Guid.NewGuid():N}");
            using var fc = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = dir, SegmentSize = 1024 * 1024 },
                "test",
                GlobalMemoryManager.Instance,
                _ => writer);

            var serializer = new BytePayloadSerializer();
            var payload = new BytePayload(new byte[] { 9, 8, 7, 6 });

            Assert.Throws<IOException>(() => fc.Write(99L, new SerializableObject(payload, serializer)));
            Assert.False(fc.Exists(99L));
            var layout = fc.GetLayoutForTests();
            Assert.Equal(0, layout.AllocatedNodeCount);
            Assert.Equal(0, layout.MemoryNodeCount);
            Assert.Equal(0, layout.FreeNodeCount);
            Assert.Equal(0, layout.FreeIndexCount);
        }

        [Fact]
        public async Task FreeDuringInFlightWriteDoesNotResurrectKey()
        {
            // F24 regression: Free(K) during an in-flight Write(K) must prevent Write(K) from publishing/resurrecting K.
            var writer = new GatedMemoryWriter();
            var writeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var dir = Path.Combine(Path.GetTempPath(), $"fc_free_race_{Guid.NewGuid():N}");
            using var fc = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = dir, SegmentSize = 1024 * 1024 },
                "test",
                GlobalMemoryManager.Instance,
                _ => writer);

            var serializer = new BytePayloadSerializer();
            var payload = new BytePayload(new byte[] { 1, 2, 3, 4 });
            writer.OnWriteStart = _ =>
            {
                writeEntered.TrySetResult();
                releaseWrite.Task.GetAwaiter().GetResult();
            };

            var writeTask = Task.Run(() => fc.Write(42L, new SerializableObject(payload, serializer)));
            try
            {
                await writeEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                fc.Free(42L);
            }
            finally
            {
                releaseWrite.TrySetResult();
            }
            await writeTask.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.False(fc.Exists(42L));
            Assert.Equal(0, fc.GetLayoutForTests().MemoryNodeCount);
        }

        [Fact]
        public async Task ReadDefersFreeSegmentDisposePreventsSlotReuseAndHandlesCowOverwrite()
        {
            var writer = new GatedMemoryWriter();
            var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var dir = Path.Combine(Path.GetTempPath(), $"fc_conc_read_{Guid.NewGuid():N}");
            using var fc = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = dir, SegmentSize = 1024 * 1024 },
                "test",
                GlobalMemoryManager.Instance,
                _ => writer);

            var serializer = new BytePayloadSerializer();
            var payload1 = new BytePayload(new byte[] { 11, 22, 33, 44 });
            var payload1New = new BytePayload(new byte[] { 99, 88, 77, 66 });
            var payload2 = new BytePayload(new byte[] { 55, 66, 77, 88 });
            fc.Write(1L, new SerializableObject(payload1, serializer));
            long pos1 = writer.WritePositions[^1];

            writer.OnReadStart = _ =>
            {
                readEntered.TrySetResult();
                releaseRead.Task.GetAwaiter().GetResult();
            };

            // Start gated Read<T>(1L), then COW-overwrite 1L while Read is in flight.
            var readTask = Task.Run(async () => await fc.Read(1L, serializer));
            try
            {
                await readEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                fc.Write(1L, new SerializableObject(payload1New, serializer));
                long pos1New = writer.WritePositions[^1];
                Assert.NotEqual(pos1, pos1New);

                // Free 1L (new slot) and write 2L: old pos1 must still NOT be overwritten while Read(1L) is active.
                fc.Free(1L);
                Assert.Equal(0, Volatile.Read(ref writer.DisposeCount));
                fc.Write(2L, new SerializableObject(payload2, serializer));
                Assert.NotEqual(pos1, writer.WritePositions[^1]);
            }
            finally
            {
                releaseRead.TrySetResult();
            }
            var readBack = await readTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(payload1.Data, readBack.Data);

            // After read finishes, old slot is reclaimed; freeing 2L empties and disposes segment 0.
            fc.Free(2L);
            Assert.Equal(1, Volatile.Read(ref writer.DisposeCount));
        }

        [Fact]
        public async Task OverlappingReadOnOneKeyDoesNotStarveFreeReclamationOnOtherKeysAndFullOverwriteSucceeds()
        {
            // R2-F4 & R2-F12 regression: tight 16 KiB segment (4 x 4 KiB slots).
            var writer = new GatedMemoryWriter();
            var readEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseRead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var dir = Path.Combine(Path.GetTempPath(), $"fc_no_starve_{Guid.NewGuid():N}");
            using var fc = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = dir, SegmentSize = 16384 },
                "test",
                GlobalMemoryManager.Instance,
                _ => writer);

            var serializer = new BytePayloadSerializer();
            var p = new BytePayload(new byte[3000]);
            fc.Write(1L, new SerializableObject(p, serializer));

            writer.OnReadStart = _ =>
            {
                readEntered.TrySetResult();
                releaseRead.Task.GetAwaiter().GetResult();
            };

            var readTask = Task.Run(async () => await fc.Read(1L, serializer));
            try
            {
                await readEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // While Read(1L) stays open continuously, churning 50 unrelated write+free pairs must reclaim immediately (R2-F4).
                for (long k = 10; k < 60; k++)
                {
                    fc.Write(k, new SerializableObject(p, serializer));
                    fc.Free(k);
                }
            }
            finally
            {
                releaseRead.TrySetResult();
            }
            await readTask.WaitAsync(TimeSpan.FromSeconds(5));

            // Fill all 4 slots (16 KiB) and overwrite key 1 with no active readers -> must succeed instead of "Cache is full" (R2-F12).
            fc.Write(2L, new SerializableObject(p, serializer));
            fc.Write(3L, new SerializableObject(p, serializer));
            fc.Write(4L, new SerializableObject(p, serializer));
            fc.Write(1L, new SerializableObject(p, serializer));
            Assert.Equal(4, fc.GetLayoutForTests().AllocatedNodeCount);

            // Attempting to overwrite key 1 with a payload exceeding SegmentSize (16 KiB) must throw WITHOUT deleting key 1 (R3-N2).
            var oversized = new BytePayload(new byte[20000]);
            Assert.Throws<InvalidOperationException>(() => fc.Write(1L, new SerializableObject(oversized, serializer)));
            Assert.True(fc.Exists(1L));
            Assert.Equal(4, fc.GetLayoutForTests().AllocatedNodeCount);
            writer.OnReadStart = null;
            var intact = await fc.Read(1L, serializer);
            Assert.Equal(p.Data.Length, intact.Data.Length);
        }

        [Fact]
        public async Task SyncStateClientFetchUncachedBatchHandlesDuplicateFileAndPersistentMissesWithoutLeak()
        {
            var baseDir = Path.Combine(Path.GetTempPath(), $"ssc_dup_prefetch_{Guid.NewGuid():N}");
            try
            {
                using var persist = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(baseDir, "persist") });
                using var meter = new Meter("dup_test");
                var options = new StateManagerOptions
                {
                    PersistentStorage = persist,
                    CachePageCount = 16,
                    MinCachePageCount = 16,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(baseDir, "tmp") },
                    // Legacy FileCache fault-injection path via FileCacheForTests.Free.
                    SpillStoreOptions = new SpillStoreOptions { UseSpillStore = false }
                };
                using var stateManager = new StateManagerSync<StateManagerMetadata>(options, NullLoggerFactory.Instance, meter, "dup_test", GlobalMemoryManager.Instance);
                await stateManager.InitializeAsync();
                var client = stateManager.GetOrCreateClient("dup_client");
                var tree = (BPlusTree<long, int, ListKeyContainer<long>, ListValueContainer<int>>)await client.GetOrCreateTree("t",
                    new BPlusTreeOptions<long, int, ListKeyContainer<long>, ListValueContainer<int>>
                    {
                        BucketSize = 8,
                        PageSizeBytes = 1024,
                        Comparer = new BPlusTreeListComparer<long>(new LongComparer()),
                        KeySerializer = new KeyListSerializer<long>(new LongSerializer()),
                        ValueSerializer = new ValueListSerializer<int>(new IntSerializer()),
                        MemoryAllocator = GlobalMemoryManager.Instance
                    });

                var syncClient = (SyncStateClient<IBPlusTreeNode, BPlusTreeMetadata>)tree.m_stateClient;

                // Insert enough rows to force multiple leaves to spill into FileCache.
                for (long i = 0; i < 400; i++)
                {
                    await tree.Upsert(i, (int)i);
                }

                var spilledKeys = syncClient.SpillVersionKeysForTests
                    .Where(k => !syncClient.TryGetCachedValue(k, out var cached) ? true : ReturnFalse(cached!))
                    .Take(2)
                    .ToList();
                Assert.True(spilledKeys.Count == 2, $"Expected >= 2 spilled uncached keys, got {spilledKeys.Count}");
                long k1 = spilledKeys[0];
                long k2 = spilledKeys[1];

                // Part 1: 2 distinct spilled keys duplicated -> hits parallel worker pool (n == 2) + dupFileSlots (F13).
                long missesBefore = syncClient.CacheMisses;
                var results = new IBPlusTreeNode?[4];
                await syncClient.FetchUncachedBatchAsync(new[] { k1, k2, k1, k2 }, results);

                Assert.Equal(missesBefore + 4, syncClient.CacheMisses);
                Assert.NotNull(results[0]);
                Assert.NotNull(results[1]);
                Assert.Same(results[0], results[2]);
                Assert.Same(results[1], results[3]);
                for (int i = 0; i < 4; i++) results[i]!.Return();

                // Part 2: Commit (moves pages to persistent storage & clears spills), evict, then fetch duplicated persistent misses (R2-F3).
                await tree.Commit();
                await stateManager.CheckpointAsync(false);

                // Force eviction of persisted keys k1, k2 (and spill new dirty pages so m_fileCacheVersion is non-empty, exercising persistMisses + dupPersistSlots).
                for (long i = 1000; i < 1400; i++)
                {
                    await tree.Upsert(i, (int)i);
                }
                Assert.NotEmpty(syncClient.SpillVersionKeysForTests);
                Assert.False(syncClient.HasSpillVersionForTests(k1));
                Assert.False(syncClient.HasSpillVersionForTests(k2));
                Assert.False(syncClient.TryGetCachedValue(k1, out _));
                Assert.False(syncClient.TryGetCachedValue(k2, out _));

                long missesBefore2 = syncClient.CacheMisses;
                await syncClient.FetchUncachedBatchAsync(new[] { k1, k2, k1, k2 }, results);
                Assert.Equal(missesBefore2 + 4, syncClient.CacheMisses);
                Assert.NotNull(results[0]);
                Assert.NotNull(results[1]);
                Assert.Same(results[0], results[2]);
                Assert.Same(results[1], results[3]);
                for (int i = 0; i < 4; i++) results[i]!.Return();

                // Assert caller rents returned cleanly (RentCount == 1 in cache) and test worker failure rollback (F43/F21).
                Assert.True(syncClient.TryGetCachedValue(k1, out var check1));
                Assert.Equal(2, ((BaseNode<long, ListKeyContainer<long>>)check1!).RentCount);
                check1!.Return();
                Assert.Equal(1, ((BaseNode<long, ListKeyContainer<long>>)check1!).RentCount);

                // Evict k1 and k2 to FileCache, free k2 directly in FileCache to inject worker read failure while k1 succeeds.
                for (long i = 0; i < 400; i++) await tree.Upsert(i, (int)i + 1);
                var spilled2 = syncClient.SpillVersionKeysForTests
                    .Where(k => !syncClient.TryGetCachedValue(k, out var c) ? true : ReturnFalse(c!))
                    .Take(2)
                    .ToList();
                Assert.True(spilled2.Count == 2);
                long okKey = spilled2[0];
                long failKey = spilled2[1];
                await stateManager.CacheTable.StopCleanupTask();
                syncClient.FileCacheForTests.Free(failKey);

                var failResults = new IBPlusTreeNode?[2];
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await syncClient.FetchUncachedBatchAsync(new[] { okKey, failKey }, failResults));
                Assert.Null(failResults[0]);
                Assert.Null(failResults[1]);
                Assert.True(syncClient.TryGetCachedValue(okKey, out var afterFail), "Expected surviving okKey to be cached after sibling read failure.");
                Assert.Equal(2, ((BaseNode<long, ListKeyContainer<long>>)afterFail!).RentCount);
                afterFail!.Return();
                Assert.Equal(1, ((BaseNode<long, ListKeyContainer<long>>)afterFail!).RentCount);
            }
            finally
            {
                if (Directory.Exists(baseDir))
                {
                    try { Directory.Delete(baseDir, true); } catch { }
                }
            }
        }

        [Fact]
        public async Task FetchUncachedBatch_CachePublicationFailure_ReturnsBothRentsAndRollsBackOtherSlots()
        {
            var baseDir = Path.Combine(Path.GetTempPath(), $"ft_pub_fail_{Guid.NewGuid():N}");
            Directory.CreateDirectory(baseDir);
            try
            {
                using var persistent = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(baseDir, "persist") });
                using var meter = new Meter($"ft_pub_fail_{Guid.NewGuid():N}");
                var options = new StateManagerOptions
                {
                    CachePageCount = 32,
                    MinCachePageCount = 0,
                    PersistentStorage = persistent,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(baseDir, "temp") }
                };

                using var stateManager = new StateManagerSync<StateManagerMetadata>(options, NullLoggerFactory.Instance, meter, "pub_fail", GlobalMemoryManager.Instance);
                await stateManager.InitializeAsync();
                await stateManager.CacheTable.StopCleanupTask();

                SyncStateClient<BytePayload, BPlusTreeMetadata>? syncClient = null;
                BytePayload? conflictingDeserialized = null;
                long conflictKey = -1;
                var innerSerializer = new BytePayloadSerializer();
                var interceptSerializer = new InterceptBytePayloadSerializer(innerSerializer, obj =>
                {
                    if (conflictKey >= 0 && obj.Data.Length == 64 && obj.Data[0] == 0xAA)
                    {
                        conflictingDeserialized = obj;
                        // Publish a competing entry under the same key so SyncStateClient's AddOrUpdate throws InvalidOperationException.
                        syncClient!.AddOrUpdate(conflictKey, new BytePayload(new byte[64]));
                    }
                });

                syncClient = (SyncStateClient<BytePayload, BPlusTreeMetadata>)await stateManager.CreateClientAsync<BytePayload, BPlusTreeMetadata>(
                    "op_payloads",
                    new StateClientOptions<BytePayload>
                    {
                        ValueSerializer = interceptSerializer
                    },
                    GlobalMemoryManager.Instance);

                long kConflict = syncClient.GetNewPageId();
                long kOk = syncClient.GetNewPageId();
                var dConflict = new byte[64];
                dConflict[0] = 0xAA;
                var dOk = new byte[64];
                dOk[0] = 0xBB;
                syncClient.AddOrUpdate(kConflict, new BytePayload(dConflict));
                syncClient.AddOrUpdate(kOk, new BytePayload(dOk));

                // Fill cache to evict both keys into FileCache.
                for (int i = 0; i < 120; i++)
                {
                    long k = syncClient.GetNewPageId();
                    syncClient.AddOrUpdate(k, new BytePayload(new byte[64]));
                    await stateManager.CacheTable.ForceCleanup();
                }
                Assert.False(syncClient.TryGetCachedValue(kConflict, out _));
                Assert.False(syncClient.TryGetCachedValue(kOk, out _));
                Assert.True(syncClient.HasSpillVersionForTests(kConflict));
                Assert.True(syncClient.HasSpillVersionForTests(kOk));

                // Arm the publication conflict on kConflict and run a multi-key batch fetch.
                conflictKey = kConflict;
                var results = new BytePayload?[2];
                await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await syncClient.FetchUncachedBatchAsync(new[] { kConflict, kOk }, results));

                Assert.NotNull(conflictingDeserialized);
                // Both initial deserialized rent (1) and TryRent() (2) must have been returned on AddOrUpdate failure.
                Assert.Equal(0, conflictingDeserialized!.RentCount);
                Assert.Null(results[0]);
                Assert.Null(results[1]);

                // If kOk's worker published before kConflict failed, its caller rent must also have been rolled back (RentCount == 1 in cache).
                if (syncClient.TryGetCachedValue(kOk, out var cachedOk))
                {
                    Assert.Equal(2, cachedOk!.RentCount);
                    cachedOk.Return();
                    Assert.Equal(1, cachedOk.RentCount);
                }
            }
            finally
            {
                if (Directory.Exists(baseDir))
                {
                    try { Directory.Delete(baseDir, true); } catch { }
                }
            }
        }

        private static bool ReturnFalse(IBPlusTreeNode node)
        {
            node.Return();
            return false;
        }

        [LinuxOnlyFact]
        public async Task UnixDirectWriterConcurrentReadWriteAndEofOnLinux()
        {
            var dir = Path.Combine(AppContext.BaseDirectory, $"unix_direct_{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                var path = Path.Combine(dir, "seg0.data");
                const int sector = 4096;
                var writer = new FileCacheUnixDirectWriter(path, sector, new FileCacheOptions { DirectoryPath = dir });
                try
                {
                    var serializer = new BytePayloadSerializer();
                    const int logicalLen = 123;

                    using (var buf = GlobalMemoryManager.Instance.Allocate(sector, sector))
                    {
                        for (int i = 0; i < logicalLen; i++)
                        {
                            buf.Memory.Span[i] = (byte)(i + 1);
                        }
                        writer.Write(0, buf.Memory);
                    }

                    // Non-sector-multiple payload length must deserialize exact slice (F14).
                    var first = writer.Read(0, logicalLen, serializer);
                    Assert.Equal(logicalLen, first.Data.Length);
                    Assert.Equal((byte)1, first.Data[0]);
                    Assert.Equal((byte)logicalLen, first.Data[logicalLen - 1]);

                    // Reading past written EOF must throw EndOfStreamException rather than returning stale pooled bytes (F4).
                    Assert.Throws<EndOfStreamException>(() => writer.Read(sector * 8L, logicalLen, serializer));

                    // Concurrent writes (disjoint offsets) + >16 concurrent readers + ClearTemporaryAllocations.
                    var writeTask = Task.Run(() =>
                    {
                        using var wbuf = GlobalMemoryManager.Instance.Allocate(sector, sector);
                        for (int s = 1; s <= 16; s++)
                        {
                            wbuf.Memory.Span[0] = (byte)s;
                            writer.Write(s * (long)sector, wbuf.Memory);
                        }
                    });
                    var readTasks = Enumerable.Range(0, 24).Select(_ => Task.Run(() =>
                    {
                        for (int r = 0; r < 20; r++)
                        {
                            var obj = writer.Read(0, logicalLen, serializer);
                            Assert.Equal(logicalLen, obj.Data.Length);
                            Assert.Equal((byte)logicalLen, obj.Data[logicalLen - 1]);
                        }
                    })).ToArray();
                    await Task.WhenAll(readTasks.Append(writeTask));
                    writer.ClearTemporaryAllocations();

                    // Deterministic deserialize-window overlap (F63): GatedBytePayloadSerializer blocks inside
                    // Read<T>() while holding a rented AlignedBuffer; ClearTemporaryAllocations() must not free it.
                    var inDeserialize = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseDeserialize = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var gatedSerializer = new GatedBytePayloadSerializer(serializer, () =>
                    {
                        inDeserialize.TrySetResult();
                        releaseDeserialize.Task.GetAwaiter().GetResult();
                    });
                    var overlapRead = Task.Run(() => writer.Read(0, logicalLen, gatedSerializer));
                    try
                    {
                        await inDeserialize.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        writer.ClearTemporaryAllocations();
                    }
                    finally
                    {
                        releaseDeserialize.TrySetResult();
                    }
                    var overlapReadResult = await overlapRead.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(logicalLen, overlapReadResult.Data.Length);

                    // Deterministic syscall-window overlap (F42): GatedPinMemoryManager.Pin() blocks INSIDE
                    // Write() AFTER EnterIo() and BEFORE pwrite(), so Dispose() overlaps the active fd I/O window.
                    var inWriteIo = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var releaseWriteIo = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    using var rawWriteBuf = GlobalMemoryManager.Instance.Allocate(sector, sector);
                    rawWriteBuf.Memory.Span[0] = 0x5A;
                    using var gatedWriteMem = new GatedPinMemoryManager(rawWriteBuf.Memory, () =>
                    {
                        inWriteIo.TrySetResult();
                        releaseWriteIo.Task.GetAwaiter().GetResult();
                    });
                    var overlapWrite = Task.Run(() => writer.Write(sector * 2L, gatedWriteMem.Memory));
                    try
                    {
                        await inWriteIo.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        // Dispose while Write() holds EnterIo() before pwrite(): must defer close(fd) until ExitIo().
                        writer.ClearTemporaryAllocations();
                        writer.Dispose();
                    }
                    finally
                    {
                        releaseWriteIo.TrySetResult();
                    }
                    await overlapWrite.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Throws<ObjectDisposedException>(() => writer.Read(0, logicalLen, serializer));
                }
                finally
                {
                    writer.Dispose();
                }
            }
            finally
            {
                if (Directory.Exists(dir))
                {
                    try { Directory.Delete(dir, true); } catch { }
                }
            }
        }

        [Fact]
        public async Task IdleOverwriteOnFullSegmentPreservesReadableKeyDuringWriteAndOnWriteFailure()
        {
            var writer = new GatedMemoryWriter();
            var writeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var dir = Path.Combine(Path.GetTempPath(), $"fc_idle_overwrite_cow_{Guid.NewGuid():N}");
            using var fc = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = dir, SegmentSize = 16384 },
                "test",
                GlobalMemoryManager.Instance,
                _ => writer);

            var serializer = new BytePayloadSerializer();
            var p1 = new BytePayload(Enumerable.Repeat((byte)0x11, 3000).ToArray());
            var pOther = new BytePayload(Enumerable.Repeat((byte)0x22, 3000).ToArray());
            var pNew = new BytePayload(Enumerable.Repeat((byte)0x33, 3000).ToArray());

            // Fill all 4 x 4 KiB slots in the 16 KiB segment.
            fc.Write(1L, new SerializableObject(p1, serializer));
            fc.Write(2L, new SerializableObject(pOther, serializer));
            fc.Write(3L, new SerializableObject(pOther, serializer));
            fc.Write(4L, new SerializableObject(pOther, serializer));

            // Gate overwrite of key 1 while segment is full (hits idle-overwrite path).
            writer.OnWriteStart = _ =>
            {
                writeEntered.TrySetResult();
                releaseWrite.Task.GetAwaiter().GetResult();
            };

            var overwriteTask = Task.Run(() => fc.Write(1L, new SerializableObject(pNew, serializer)));
            try
            {
                await writeEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                // Under COW, key 1 must remain visible and readable while overwrite I/O is in flight.
                Assert.True(fc.Exists(1L));
                var midRead = await fc.Read(1L, serializer);
                Assert.Equal(p1.Data, midRead.Data);
            }
            finally
            {
                releaseWrite.TrySetResult();
            }
            await overwriteTask.WaitAsync(TimeSpan.FromSeconds(5));
        }

        [Fact]
        public void WriteAfterDisposeDoesNotLeakBufferWriterMemory()
        {
            var writer = new GatedMemoryWriter();
            var dir = Path.Combine(Path.GetTempPath(), $"fc_post_dispose_{Guid.NewGuid():N}");
            long allocated = 0;
            var trackingAlloc = new TrackingFileCacheAllocator(delta => Interlocked.Add(ref allocated, delta));

            var fc = new FlowtideDotNet.Storage.FileCache.FileCache(
                new FileCacheOptions { DirectoryPath = dir, SegmentSize = 16384 },
                "test",
                trackingAlloc,
                _ => writer);

            fc.Dispose();
            Assert.Equal(0, Volatile.Read(ref allocated));

            var serializer = new BytePayloadSerializer();
            var payload = new BytePayload(new byte[] { 1, 2, 3, 4 });
            Assert.Throws<ObjectDisposedException>(() => fc.Write(1L, new SerializableObject(payload, serializer)));
            Assert.Equal(0, Volatile.Read(ref allocated));
        }

        [Fact]
        public async Task OrdinaryBulkInsertNeverCallsFetchUncachedBatchAsync()
        {
            // F2/F15 red test: ordinary non-escalated BPlusTree bulk inserts must not invoke FetchUncachedBatchAsync.
            var baseDir = Path.Combine(Path.GetTempPath(), $"ord_bulk_noprefetch_{Guid.NewGuid():N}");
            try
            {
                using var persist = new FileCachePersistentStorage(new FileCacheOptions { DirectoryPath = Path.Combine(baseDir, "persist") });
                using var meter = new Meter("ord_bulk_noprefetch");
                var options = new StateManagerOptions
                {
                    PersistentStorage = persist,
                    CachePageCount = 16,
                    MinCachePageCount = 16,
                    TemporaryStorageOptions = new FileCacheOptions { DirectoryPath = Path.Combine(baseDir, "tmp") }
                };
                using var stateManager = new StateManagerSync<StateManagerMetadata>(options, NullLoggerFactory.Instance, meter, "ord_bulk", GlobalMemoryManager.Instance);
                await stateManager.InitializeAsync();
                var client = stateManager.GetOrCreateClient("ord_client");
                var treeOpts = new BPlusTreeOptions<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>
                {
                    PageSizeBytes = 128,
                    UseByteBasedPageSizes = true,
                    Comparer = new PrimitiveListComparer<long>(),
                    KeySerializer = new PrimitiveListKeyContainerSerializer<long>(GlobalMemoryManager.Instance),
                    ValueSerializer = new PrimitiveListValueContainerSerializer<long>(GlobalMemoryManager.Instance),
                    MemoryAllocator = GlobalMemoryManager.Instance
                };
                var tree = (BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)await client.GetOrCreateTree("t", treeOpts);

                for (long i = 0; i < 400; i++)
                {
                    await tree.Upsert(i, i);
                }
                await tree.Commit();
                await stateManager.CheckpointAsync(false);

                var countingClient = new CountingStateClient(tree.m_stateClient);
                for (long i = 1000; i < 1400; i++)
                {
                    await tree.Upsert(i, i);
                }
                Assert.True(countingClient.HasSpilledPages);
                var wrappedTree = new BPlusTree<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>(countingClient, treeOpts);
                var inserter = wrappedTree.CreateBulkInserter();
                var keys = Enumerable.Range(0, 200).Select(x => (long)(x * 2)).ToArray();
                var vals = Enumerable.Range(0, 200).Select(x => (long)x).ToArray();
                long missesBefore = countingClient.CacheMisses;
                await inserter.ApplyBatch(keys, vals, keys.Length, new OverwriteLongMutator(), keys.Length * 16);

                Assert.True(countingClient.CacheMisses > missesBefore, $"Expected cold leaf misses during ordinary ApplyBatch, got delta {countingClient.CacheMisses - missesBefore}");
                Assert.True(countingClient.GetValueCalls >= 2, $"Expected at least 2 uncached reads, got {countingClient.GetValueCalls}");
                Assert.Equal(0, countingClient.FetchUncachedBatchCalls);

                // Evict pages again, then re-apply via ApplyBatchWithLeafPrefetch to prove the wave prefetch runs on opt-in.
                for (int i = 0; i < 400; i++)
                {
                    await stateManager.CacheTable.ForceCleanup();
                }
                var prefetchInserter = (IBPlusTreePrefetchBulkInserter<long, long, PrimitiveListKeyContainer<long>, PrimitiveListValueContainer<long>>)wrappedTree.CreateBulkInserter();
                var sortedIndices = Enumerable.Range(0, keys.Length).ToArray();
                var duplicateTags = Enumerable.Range(0, keys.Length).ToArray();
                await prefetchInserter.ApplyBatchWithLeafPrefetch(keys, vals, keys.Length, sortedIndices, duplicateTags, new OverwriteLongMutator(), keys.Length * 16);
                Assert.True(countingClient.FetchUncachedBatchCalls >= 1, "Leaf prefetch never ran via ApplyBatchWithLeafPrefetch");
            }
            finally
            {
                if (Directory.Exists(baseDir))
                {
                    try { Directory.Delete(baseDir, true); } catch { }
                }
            }
        }

        private readonly struct OverwriteLongMutator : IRowMutator<long, long>
        {
            public void GetSizePrefixSum(long[] keys, ReadOnlySpan<int> indices, Span<int> sizes)
            {
                for (int i = 0; i < indices.Length; i++)
                {
                    sizes[i] = 16 * (i + 1);
                }
            }

            public GenericWriteOperation Process(long key, bool exists, in long existingData, ref long incomingData, int sortedIndex)
                => GenericWriteOperation.Upsert;
        }

        private sealed class CountingStateClient : IStateClient<IBPlusTreeNode, BPlusTreeMetadata>
        {
            private readonly IStateClient<IBPlusTreeNode, BPlusTreeMetadata> _inner;
            public int FetchUncachedBatchCalls;
            public int StartPrefetchUncachedBatchCalls;
            public int ReadAndFreeBatchDirectCalls;
            public int GetValueCalls;

            public CountingStateClient(IStateClient<IBPlusTreeNode, BPlusTreeMetadata> inner) => _inner = inner;

            public BPlusTreeMetadata? Metadata { get => _inner.Metadata; set => _inner.Metadata = value; }
            public int BPlusTreePageSize => _inner.BPlusTreePageSize;
            public int BPlusTreePageSizeBytes => _inner.BPlusTreePageSizeBytes;
            public int MaxHeldPages => _inner.MaxHeldPages;
            public bool HasSpilledPages => _inner.HasSpilledPages;
            public bool SupportsBatchDirectRead => _inner.SupportsBatchDirectRead;
            public long CacheMisses => _inner.CacheMisses;
            public Task InitializeSerializerAsync() => _inner.InitializeSerializerAsync();
            public bool AddOrUpdate(in long key, IBPlusTreeNode value) => _inner.AddOrUpdate(in key, value);
            public ValueTask Commit() => _inner.Commit();
            public void Delete(in long key) => _inner.Delete(in key);
            public long GetNewPageId() => _inner.GetNewPageId();
            public ValueTask<IBPlusTreeNode?> GetValue(in long key)
            {
                Interlocked.Increment(ref GetValueCalls);
                return _inner.GetValue(in key);
            }
            public ValueTask Reset(bool clearMetadata) => _inner.Reset(clearMetadata);
            public ValueTask<bool> PrepareClearAsync() => _inner.PrepareClearAsync();
            public bool IsStored(long pageId) => _inner.IsStored(pageId);
            public ValueTask ClearAsync(List<long>? storedPages) => _inner.ClearAsync(storedPages);
            public bool TryGetCachedValue(in long key, out IBPlusTreeNode? value) => _inner.TryGetCachedValue(in key, out value);
            public Task WaitForNotFullAsync() => _inner.WaitForNotFullAsync();
            public long AllocateTempPageId() => _inner.AllocateTempPageId();
            public void WriteDirectToTempFileCache(in long key, IBPlusTreeNode value) => _inner.WriteDirectToTempFileCache(in key, value);
            public ValueTask<IBPlusTreeNode> ReadAndFreeFromTempFileCacheAsync(long key) => _inner.ReadAndFreeFromTempFileCacheAsync(key);
            public ValueTask ReadAndFreeBatchFromTempFileCacheAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results, CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref ReadAndFreeBatchDirectCalls);
                return _inner.ReadAndFreeBatchFromTempFileCacheAsync(keys, results, cancellationToken);
            }
            public void FreeFromTempFileCache(in long key) => _inner.FreeFromTempFileCache(in key);
            public ValueTask FetchUncachedBatchAsync(ReadOnlyMemory<long> keys, IBPlusTreeNode?[] results)
            {
                Interlocked.Increment(ref FetchUncachedBatchCalls);
                return _inner.FetchUncachedBatchAsync(keys, results);
            }
            public IStateBatchPrefetchHandle<IBPlusTreeNode>? StartPrefetchUncachedBatch(ReadOnlyMemory<long> keys)
            {
                Interlocked.Increment(ref StartPrefetchUncachedBatchCalls);
                return _inner.StartPrefetchUncachedBatch(keys);
            }
        }

        private sealed class InterceptBytePayloadSerializer : IStateSerializer<BytePayload>
        {
            private readonly BytePayloadSerializer _inner;
            private readonly Action<BytePayload> _onDeserialized;
            public InterceptBytePayloadSerializer(BytePayloadSerializer inner, Action<BytePayload> onDeserialized) { _inner = inner; _onDeserialized = onDeserialized; }
            public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void Dispose() => _inner.Dispose();
            public BytePayload Deserialize(ReadOnlySequence<byte> bytes, int length)
            {
                var obj = _inner.Deserialize(bytes, length);
                _onDeserialized(obj);
                return obj;
            }
            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);
            public void Serialize(in IBufferWriter<byte> bufferWriter, in BytePayload value) => _inner.Serialize(in bufferWriter, in value);
            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => _inner.Serialize(in bufferWriter, in value);
        }

        private sealed class GatedPinMemoryManager : MemoryManager<byte>
        {
            private readonly Memory<byte> _inner;
            private readonly Action _onPin;
            public GatedPinMemoryManager(Memory<byte> inner, Action onPin) { _inner = inner; _onPin = onPin; }
            public override Span<byte> GetSpan() => _inner.Span;
            public override MemoryHandle Pin(int elementIndex = 0)
            {
                _onPin();
                return _inner.Slice(elementIndex).Pin();
            }
            public override void Unpin() { }
            protected override void Dispose(bool disposing) { }
        }

        private sealed class GatedBytePayloadSerializer : IStateSerializer<BytePayload>
        {
            private readonly BytePayloadSerializer _inner;
            private readonly Action _onDeserialize;
            public GatedBytePayloadSerializer(BytePayloadSerializer inner, Action onDeserialize) { _inner = inner; _onDeserialize = onDeserialize; }
            public void ClearTemporaryAllocations() => _inner.ClearTemporaryAllocations();
            public Task CheckpointAsync<TMetadata>(IStateSerializerCheckpointWriter checkpointWriter, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public Task InitializeAsync<TMetadata>(IStateSerializerInitializeReader reader, StateClientMetadata<TMetadata> metadata) where TMetadata : IStorageMetadata => Task.CompletedTask;
            public void Dispose() => _inner.Dispose();
            public BytePayload Deserialize(ReadOnlySequence<byte> bytes, int length) { _onDeserialize(); return _inner.Deserialize(bytes, length); }
            public ICacheObject DeserializeCacheObject(ReadOnlySequence<byte> bytes, int length) => Deserialize(bytes, length);
            public void Serialize(in IBufferWriter<byte> bufferWriter, in BytePayload value) => _inner.Serialize(in bufferWriter, in value);
            public void Serialize(in IBufferWriter<byte> bufferWriter, in ICacheObject value) => _inner.Serialize(in bufferWriter, in value);
        }

        private sealed class TrackingFileCacheAllocator : IMemoryAllocator
        {
            private readonly Action<long> _onDelta;
            public TrackingFileCacheAllocator(Action<long> onDelta) => _onDelta = onDelta;

            private sealed class Owner : IMemoryOwner<byte>
            {
                private IMemoryOwner<byte> _inner;
                private readonly Action<long> _onDelta;
                private readonly int _len;
                private int _disposed;
                public Owner(IMemoryOwner<byte> inner, int len, Action<long> onDelta)
                {
                    _inner = inner;
                    _len = len;
                    _onDelta = onDelta;
                    _onDelta(len);
                }
                public Memory<byte> Memory => _inner.Memory;
                public void Dispose()
                {
                    if (Interlocked.Exchange(ref _disposed, 1) == 0)
                    {
                        _inner.Dispose();
                        _onDelta(-_len);
                    }
                }
            }

            public IMemoryOwner<byte> Allocate(int size, int alignment) =>
                new Owner(GlobalMemoryManager.Instance.Allocate(size, alignment), size, _onDelta);
            public IMemoryOwner<byte> Realloc(IMemoryOwner<byte> memory, int size, int alignment) => throw new NotImplementedException();
            public IntPtr Allocate(int size) => throw new NotImplementedException();
            public IntPtr Realloc(IntPtr ptr, int size) => throw new NotImplementedException();
            public void Free(IntPtr ptr) => throw new NotImplementedException();
            public FlowtideMemory AllocateMemory(int size) => throw new NotImplementedException();
            public void Realloc(ref FlowtideMemory memory, int size) => throw new NotImplementedException();
            public void Free(ref FlowtideMemory memory) => throw new NotImplementedException();
            public void RegisterAllocationToMetrics(int size) { }
            public void RegisterFreeToMetrics(int size) { }
            public long GetAllocatedMemory() => 0;
        }
    }
}
